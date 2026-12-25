//! `GET /metrics`: a hand-written Prometheus text exposition renderer over
//! counters Ravel already computes (ADR-0044 section 4).
//!
//! The renderer is written in this repository rather than pulled from the
//! `prometheus` or `metrics` crate. Every counter Ravel has is already a
//! snapshot struct with a fixed shape, and a registry abstraction would add a
//! second place where label sets are decided; keeping the renderer in-tree
//! means the label allowlist is enforced by the type system, not by
//! convention (ADR-0044, rejected alternative 3).
//!
//! # Label allowlist
//!
//! [`Label`] is the only way to attach a label to a rendered sample, and it
//! renders exactly twenty-nine label keys:
//! `tenant_hash`, `signal`, `mode`, `op`, `error_kind`, `workload_class`,
//! `level`, `reason`, `shard`, `cache`, `tier`, `intent`, `kind`, `outcome`,
//! `allocator`, `stat`, `component`, `class`, `carrier`, `gate`, `site`,
//! `worker`, `family`, `variant`, `phase`, `source`, `cause`, `stage`, and `ack_mode` (ADR-0044 section 4; `reason` added by ADR-0051 section 6 for the
//! admission-rejection family and reused by ADR-0059 section 2 for the scrub
//! seal-divergence family, `shard` added by ADR-1692 decision 2 as the ninth
//! key for the per-shard ingest-skew family, `cache` to split the read-cache
//! family into the fetcher and catalog byte caches, `tier` added by #97 to
//! split each of those into its RAM and local-disk tiers when a disk tier is
//! configured, `intent` to split the fetcher cache's RAM-tier hits and
//! served bytes by the access intent the lookup carried (ADR-3072 decision
//! 3a), `kind` added by ADR-0065 decision 4 to split the maintenance
//! merge-memory gauge into its transient and total high-water marks,
//! `outcome` added by #532 to split the alert-tick family by how one
//! evaluation tick ended, `allocator`/`stat` added by #1170 for the process
//! allocator gauges, `component` added by ADR-1170 decision 4 to split the
//! process memory budget's reserved-bytes gauge by which side reserved it,
//! `class` added by ADR-0071's admission disjointness deliverable (issue
//! #1722) to split the fragment in-flight gauge and admission-wait counters
//! into their `Pinned` and `Resolve` classes, `carrier` added by
//! ADR-0873 decision 2 to split the declared-statistics drop tally across
//! its four carriers, and `gate`, `site` and `worker` added by ADR-1702
//! decision 11 for the CPU gate and tokio runtime families, `family` added by
//! ADR-1746 for the format-floor families, `variant` added by ADR-2993
//! decision 3 for the IPCrypt values counter, and `phase` added
//! by issue #2374 for the SQL DDL store-cost families and rendered in every
//! build since issue #3533 for the logs phase histograms, and `source` added
//! by ADR-3541 decision 3 for the subject-drop counter, and `cause` added by
//! issue #3653 for the provisioning read-failure counter, and `stage` added by
//! issue #4819 for the PromQL stage histogram, and `ack_mode` added by ADR-5479
//! decision 2 for the acknowledgement counter). The keys come from
//! sixty-four `Label` variants, sixty-seven in a `sql` build (`DdlKind`,
//! `DdlOutcome` and `DdlPhase`) and sixty-eight in a `flight-sql` build,
//! which enables `sql`, because some variants share a
//! key: `RejectReason`, `ScrubReason`, `ScrubUnreadableReason`,
//! `AlertRetentionSkipReason`, `SupersededHeldReason`,
//! `CapabilityRejectReason`, `WorkerRecordRejectReason`,
//! `AuthSubjectDropReason` and, in a
//! `flight-sql` build,
//! `SliceRejectReason` all render `reason`,
//! `Level` (log/tracing
//! severity) and `ScrubLevel` (issue #1686, which part of the commit lineage
//! -- `l0`/`l1`/`rewrite` -- a scrub target came from) both render `level`,
//! `MergeMemoryKind`, `DeletedObjectKind` and, in a `sql` build, `DdlKind`
//! render `kind`, `AlertOutcome`, `IpcryptOutcome`, `HeadHoldOutcome`, `KeyIndexOutcome`,
//! `PromqlOutcome` and,
//! in a `sql` build,
//! `DdlOutcome` render `outcome`, `ReadGateSite`, `WriteGateSite` and `MemoryRefusalSite`
//! render `site`, and `FlushPhase`, `StrictAckPhase` and, in a `sql` build,
//! `DdlPhase` render `phase`, and `AuthSubjectSource` and `IngestModeSource`
//! render `source`. `Label::RuntimeWorker(u32)` is bounded like `Label::Shard`, by its
//! only constructor.
//! Every variant's payload is a closed enum
//! or [`TenantHash`]'s fixed-width hash, so there is no `String` or `&str`
//! anywhere on this path an unlisted label could travel through, and adding a
//! variant is a compile error everywhere this module matches on `Label`
//! exhaustively. A per-shard family is permitted when it carries no tenant
//! label and no operation label (ADR-1692 decision 1, narrowing ADR-0044
//! rejected alternative 6): `shard` is never combined with `tenant_hash` on
//! any sample, whatever `--metrics-tenant-labels` is set to, and the bare
//! `Label::Shard(u32)` payload is bounded by `MAX_SHARD_COUNT` so its own
//! cardinality cannot grow unbounded. Query text, metric names, label values
//! beyond the closed sets above, stream ids, trace ids, and object keys are
//! never labels.
//!
//! Every sample this module renders carries `mode`, so one Prometheus job can
//! scrape a fleet of `--mode` processes without their series colliding.
//!
//! # Extending with a new source
//!
//! Adding a new source such as per-query cost accounting on top of this
//! renderer means building a new snapshot-to-[`Label`] mapping and a new family
//! function beside [`render_store_family`]/[`render_ingest_family`], called
//! from [`render`]; it does not mean reshaping [`Label`] or the escaping and
//! line-writing helpers below. A few families (the CPU gate, the runtime, the
//! heartbeat age and the store control plane) read sources [`render`] does
//! not take and are appended by the `/metrics` handler after it, so
//! [`render`] alone does not produce the whole scrape body.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::get;
use ravel_cache::CacheMetricsSnapshot;
use ravel_catalog::Catalog;
use ravel_ingest::{
    AdmissionController, FlushPhase, HandBackReason, IngestMetricsSnapshot, IngestRouter,
    LatencyHistogramSnapshot, LogIngestMetricsSnapshot, LogIngestRouter, LogLatencySnapshot,
    ProvisioningReadCause, SpanIngestMetricsSnapshot, SpanIngestRouter, StrictAckPhase,
    TenantPutAttribution, TenantUsage,
};
use ravel_maintain::ScrubLevel;
use ravel_maintain::UnreadableReason;
use ravel_maintain::sweep::CatalogObjectKind;
use ravel_object_store::StoreMetrics;
use ravel_object_store::instrument::{
    ControlPlaneMetricsSnapshot, LATENCY_BUCKET_BOUNDS_MICROS, LATENCY_BUCKET_COUNT,
    StoreErrorClass, StoreMetricsSnapshot, StoreOp,
};
use ravel_query::http::MetadataCacheCounters;
use ravel_types::accounting::{
    CostEstimate, QueryAccountingSnapshot, QueryCostRecorder, QueryWorkloadClass,
};
use ravel_types::{Signal, TenantHash};

use crate::config::Mode;
use crate::query_diagnostics::{
    PROMQL_OUTCOME_COUNT, PROMQL_STAGE_COUNT, PromqlOutcome, PromqlStage, QUERY_STAGE_BUCKET_COUNT,
    stage_bucket, stage_bucket_le,
};

/// How a query reached the engine, the `workload_class` label on the
/// per-query cost family (ADR-0044 section 4). A closed set:
/// `interactive` is a client-driven HTTP or Flight query, `background` is an
/// internally scheduled query (alert-rule evaluation). Bounded like every
/// other label here, so it can dimension the query-cost series without
/// unbounding cardinality.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkloadClass {
    Interactive,
    Background,
}

impl WorkloadClass {
    /// The `workload_class` label value and the span-field spelling; public so
    /// query handlers can stamp the same bounded string on their request span
    /// (ADR-0044 section 5) that this module renders on `/metrics`.
    pub fn name(self) -> &'static str {
        match self {
            WorkloadClass::Interactive => "interactive",
            WorkloadClass::Background => "background",
        }
    }
}

/// Reserved for future level-dimensioned log series; no sample this module
/// renders uses it yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    fn name(self) -> &'static str {
        match self {
            Level::Trace => "trace",
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
        }
    }
}

/// The `reason` label on `ravel_admission_rejected_total` (ADR-0051 section
/// 6 and its amendments). ADR-0051 named a closed set of six reasons
/// `{body_size, byte_rate, series_rate, series_cap, skew, structural}`; its
/// 2026-08-13 amendment adds `clock`, for the receiver-clock floor, and its
/// resolved-label bytes amendment (ADR-2708 D2) adds `resolved_label_bytes`,
/// eight reasons in all. Seven are variants here. Four come from
/// `AdmissionController::usage_snapshot` (`ravel_ingest::TenantUsage`), which
/// covers the byte-rate and active-cap layers plus the receiver-clock floor.
/// The other three, `skew`, `structural` and `resolved_label_bytes`, come from
/// [`crate::normalize_reject_metrics::NormalizeRejectMetrics`]: the
/// normalization layer keeps no row in that snapshot, so the ingest surfaces
/// count its decisions where they observe them.
///
/// `body_size` is not a variant: it is enforced at the transport and still
/// keeps no per-tenant counter, so a variant for it would render samples no
/// data source can fill. It joins this enum when its counter does,
/// additively, the same way a new `Signal` variant joins `signal_name`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    ByteRate,
    SeriesRate,
    SeriesCap,
    /// The receiver's admission clock was implausible (below the 2020 floor or
    /// non-representable), so the whole request was rejected 503 / `UNAVAILABLE`
    /// (ADR-0051 amendment). The fault is the replica's, not the data's.
    Clock,
    /// A point, record, or span whose event timestamp fell outside the
    /// admissible window (too far in the future, or older than the maximum
    /// ingest lag). Counted per rejected datum, matching the count the same
    /// request reports back to the sender through OTLP partial success.
    Skew,
    /// A point, record, or span rejected by a structural bound in
    /// normalization: an unsupported metric type or aggregation temporality, a
    /// name or attribute over its limit, a malformed identifier, an
    /// inconsistent histogram. Counted per rejected datum, like `skew`.
    Structural,
    /// A point, record, or span whose request was rejected whole because its
    /// projected resolved-label bytes exceeded
    /// `max_resolved_label_bytes_per_request` (ADR-2708 D2). Counted per
    /// rejected datum, like `skew`.
    ResolvedLabelBytes,
}

impl RejectReason {
    /// Every reason with a counter, so the rejected family renders all seven
    /// series per (tenant, signal) even when some are zero (the same
    /// zero-is-not-absence discipline the other families keep).
    const ALL: [RejectReason; 7] = [
        RejectReason::ByteRate,
        RejectReason::SeriesRate,
        RejectReason::SeriesCap,
        RejectReason::Clock,
        RejectReason::Skew,
        RejectReason::Structural,
        RejectReason::ResolvedLabelBytes,
    ];

    fn name(self) -> &'static str {
        match self {
            RejectReason::ByteRate => "byte_rate",
            RejectReason::SeriesRate => "series_rate",
            RejectReason::SeriesCap => "series_cap",
            RejectReason::Clock => "clock",
            RejectReason::Skew => "skew",
            RejectReason::Structural => "structural",
            RejectReason::ResolvedLabelBytes => "resolved_label_bytes",
        }
    }
}

/// The `reason` label on `ravel_scrub_seal_divergence_total` (ADR-0059 decision
/// 2). A closed set of two values: `missing` (a sealed commit record
/// absent from the folded snapshot, an under-count) and `mismatched` (a
/// snapshot entry whose `content_hash` disagrees with the sealed record).
/// `orphaned` divergences (a snapshot entry with no surviving commit record) are
/// the expected retention-after-fold shape and deliberately have no label value:
/// they are never counted (see [`crate::scrub`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrubReason {
    Missing,
    Mismatched,
}

impl ScrubReason {
    /// Both reasons, so the family renders a series per (signal, reason) even at
    /// zero, the same zero-is-not-absence discipline every other family keeps.
    const ALL: [ScrubReason; 2] = [ScrubReason::Missing, ScrubReason::Mismatched];

    fn name(self) -> &'static str {
        match self {
            ScrubReason::Missing => "missing",
            ScrubReason::Mismatched => "mismatched",
        }
    }
}

/// A `tenant_hash` label value: either a configured tenant's fixed-width hash
/// or the `other` bucket every unconfigured tenant folds into (ADR-0044
/// section 4), so per-tenant cardinality is bounded by the configured tenant
/// count rather than by traffic. `StoreMetrics`, ingest metrics, and the
/// catalog anomaly counters stay process-global by design; the admission
/// usage family (ADR-0051 section 6) is the one family that renders real
/// `tenant_hash` values, and only when `--metrics-tenant-labels` is set --
/// otherwise it too folds into `other` like every other family here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TenantHashLabel {
    Hash(TenantHash),
    Other,
}

impl TenantHashLabel {
    fn value(&self) -> String {
        match self {
            TenantHashLabel::Hash(hash) => hash.to_hex(),
            TenantHashLabel::Other => "other".to_string(),
        }
    }
}

/// One label attached to a rendered sample. See the [module docs](self) for
/// why this exhaustive enum, not a `(&str, String)` pair, is the renderer's
/// only way to attach a label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Label {
    TenantHash(TenantHashLabel),
    Signal(Signal),
    Mode(Mode),
    Op(StoreOp),
    ErrorKind(StoreErrorClass),
    WorkloadClass(WorkloadClass),
    Level(Level),
    RejectReason(RejectReason),
    ScrubReason(ScrubReason),
    /// One shard index of the per-shard ingest-skew family (ADR-1692
    /// decision 2). The payload is a bare `u32`, not a closed enum, but stays
    /// within the closed-payload rule because [`Label::shard`] is the only
    /// constructor and refuses any index at or above
    /// [`ravel_catalog::MAX_SHARD_COUNT`], so the rendered cardinality is
    /// bounded by the same cap the accumulator is preallocated to
    /// (crates/ravel-ingest/src/metrics.rs). Never combined with
    /// [`Label::TenantHash`] on any sample (ADR-1692 decision 1).
    Shard(u32),
    /// Which commit-lineage part a scrub target came from (issue #1686):
    /// `l0`, `l1`, or `rewrite`. Shares the `level` key with [`Label::Level`]
    /// (log/tracing severity), the same shared-key discipline
    /// `RejectReason`/`ScrubReason` already use for `reason`.
    ScrubLevel(ScrubLevel),
    /// Why the scrub could not read an object or record at all:
    /// `access_denied`, `permanent`, or `retry_exhausted`. Shares the `reason`
    /// key with `RejectReason` and `ScrubReason`.
    ScrubUnreadableReason(UnreadableReason),
    /// Why the alert retention driver skipped a tenant (ADR-1688 decision 3):
    /// `absent`, `undecodable`, `unsupported_version`, `watermark_below_floor`,
    /// or `store_error`. Shares the `reason` key with `RejectReason`,
    /// `ScrubReason`, `ScrubUnreadableReason` and `SupersededHeldReason`.
    AlertRetentionSkipReason(crate::maintain::AlertRetentionSkipReason),
    /// Why rule 2 held a superseded input: `named`, `unreadable_head` or
    /// `pinned_window`.
    /// Shares the `reason` key with the other reason variants.
    SupersededHeldReason(crate::maintain::SupersededHeldReason),
    /// Why compaction left an input object out of its merge (issue #2554):
    /// `unwritable_stream_attrs`. Shares the `reason` key with the other
    /// reason variants.
    CompactionInputSkipReason(ravel_maintain::CompactionInputSkipReason),
    /// Which maintenance pass had a count-index LIST refused (issue #5464):
    /// `retention`, `sweep` or `gc`. Shares the `site` key with the gate and
    /// memory-refusal sites.
    CountIndexListSite(ravel_maintain::retention::CountIndexListSite),
    /// Why compaction refused a bucket before fetching any block (issue
    /// #3870): `geometry`. Shares the `reason` key with the other reason
    /// variants.
    CompactionRefusedReason(ravel_maintain::CompactionRefusedReason),
    /// Which lifetime checkpoint abandoned a compaction unit (issue #4927):
    /// `after_plan`, `estimate_after_plan`, `between_levels` or
    /// `before_part_put`. Shares the
    /// `reason` key with the other reason variants.
    DeadlineAbandonReason(ravel_maintain::compact::DeadlineAbandonReason),
    /// Why admission deferred a compaction unit to the next tick (issue
    /// #4927): `no_slots` or `estimate`. Shares the `reason` key with the
    /// other reason variants.
    AdmissionDeferReason(ravel_maintain::compact::AdmissionDeferReason),
    /// Why a flush handed its rows back instead of writing them:
    /// `retired_index` or `generation_mismatch`. A closed enum owned by
    /// `ravel_ingest`, which also owns the label spelling. Shares the `reason`
    /// key with the other reason variants.
    HandBackReason(HandBackReason),
    Cache(CacheFamily),
    /// Which catalog decoded-output cache: `part` or `postings`. Shares the
    /// `cache` key with [`Label::Cache`].
    DecodedCache(DecodedCacheKind),
    /// Which per-tenant record cache: `commit` or `compaction`. Shares the
    /// `cache` key with [`Label::Cache`].
    RecordCache(RecordCacheKind),
    /// Why a record cache evicted: `tenant_ceiling` or `process_budget`.
    /// Shares the `reason` key with the other reason labels.
    RecordCacheEvictionReason(RecordCacheEvictionReason),
    CacheTier(CacheTier),
    /// Which access intent a read-cache lookup carried: `interactive`,
    /// `bulk_scan` or `maintenance`. A closed enum owned by `ravel_cache`.
    CacheIntent(ravel_cache::AccessIntent),
    MergeMemoryKind(MergeMemoryKind),
    DeletedObjectKind(DeletedObjectKind),
    /// Which catalog object kind the unreferenced-catalog-object sweep deleted:
    /// `csnap`, `npost`, `cstat`, `kidx` or `other`. A closed enum owned by
    /// `ravel_maintain::sweep`. Shares the `kind` key with `DeletedObjectKind`.
    CatalogObjectKind(CatalogObjectKind),
    /// How one alert evaluation tick ended (issue #532). A closed enum owned by
    /// [`crate::alerting`], since the outcomes are the alerting loop's own, not
    /// a dimension this renderer invents.
    AlertOutcome(crate::alerting::AlertTickOutcome),
    /// Why the alert history fold skipped an object (ADR-2708 decision D6):
    /// `unsupported_version`. Shares the `reason` key with the other reason
    /// variants.
    AlertHistorySkipReason(crate::alerting::AlertHistorySkipReason),
    /// Which leading keyword routed a SQL DDL statement (issue #2374):
    /// `create` or `drop`. Shares the `kind` key with `MergeMemoryKind` and
    /// `DeletedObjectKind`.
    #[cfg(feature = "sql")]
    DdlKind(ravel_sql::DdlKind),
    /// How a SQL DDL statement ended: `created`, `dropped`, `noop` or
    /// `error`. Shares the `outcome` key with `AlertOutcome`.
    #[cfg(feature = "sql")]
    DdlOutcome(DdlStatementOutcome),
    /// Which phase of a SQL DDL statement issued a store request: `grant`,
    /// `probe`, `snapshot` or `write`.
    #[cfg(feature = "sql")]
    DdlPhase(ravel_sql::DdlPhase),
    /// The allocator this process runs under (#1170): `"jemalloc"` on every
    /// target this repo builds, or whatever [`crate::mem_stats::read`] names
    /// otherwise. A bare `&'static str` rather than a closed enum because the
    /// value is compile-time-fixed per target (never derived from request or
    /// tenant input), so there is no cardinality this label could blow up.
    Allocator(&'static str),
    AllocatorStat(AllocatorStat),
    /// Which side of the ADR-1170 process memory budget a
    /// `ravel_memory_reserved_bytes` sample is: `Sql` is
    /// `MemoryBudget::sql_reserved()` (the raw-counter API
    /// `TenantMemoryAccountant` uses), `Fetch` is
    /// `MemoryBudget::fetch_reserved()` (bytes held by a live `Reservation`,
    /// the catalog's decode reservations among them; that method's doc lists
    /// the other holders). The two counters are disjoint by
    /// construction (`ravel_memory::MemoryBudget` tracks fetch reservations
    /// separately from the total, so `sql_reserved` is the total minus
    /// `fetch_reserved`, never the total itself), so summing both samples
    /// equals `MemoryBudget::reserved()` with no double-count when no
    /// reservation is changing; while fetch reservations change during a
    /// scrape, the samples can be off by the summed sizes of the reservations
    /// that changed, in either direction. That total
    /// has no gauge of its own: `ravel_memory_budget_bytes` is the limit.
    /// See [`MemoryComponent`]'s doc comment.
    MemoryComponent(MemoryComponent),
    /// Which fragment admission class a `ravel_distrib_fragment_*`
    /// sample belongs to (issue #1722): `Pinned`
    /// (intra-cluster fan-out) or `Resolve` (cross-cluster federation). A
    /// closed enum owned by [`crate::distrib`], since the classes are the
    /// admission layer's own, not a dimension this renderer invents.
    AdmissionClass(crate::distrib::AdmissionClass),
    /// Why a worker refused a `Pinned` fragment capability (ADR-0071
    /// amendment, decision 2): `missing`, `bad_mac`, `expired`,
    /// `tenant_mismatch`, or `query_mismatch`. A closed enum owned by
    /// [`crate::distrib`], which also owns the label spelling. Shares the
    /// `reason` key with the other reason variants.
    CapabilityRejectReason(crate::distrib::CapabilityReject),
    /// Why a SQL slice capability was refused (ADR-1689 decision 2):
    /// `missing`, `bad_mac`, `expired`, or `wrong_surface`. A closed enum
    /// owned by `ravel_sql`, which also owns the label spelling. Shares the
    /// `reason` key with the other reason variants; present only in a
    /// `flight-sql` build, the only one with a Flight service to count.
    #[cfg(feature = "flight-sql")]
    SliceRejectReason(ravel_sql::SliceReject),
    /// Which ADR-0873 declared-statistics carrier a
    /// `ravel_declared_stats_drops_observed_total` sample counts drops under.
    /// A closed enum owned by [`ravel_commit::declared_stats`], which is also
    /// where the dashed label spelling lives, since "which writer do I look
    /// at" is the question a nonzero drop tally asks and the answer has to
    /// name the carrier the ADR names.
    StatCarrier(ravel_commit::declared_stats::StatCarrier),
    /// Which ADR-1702 CPU gate a `ravel_cpu_gate_*` sample belongs to:
    /// `read` or `write`. A closed enum owned by [`ravel_cpu_gate`].
    CpuGate(ravel_cpu_gate::GateKind),
    /// Which read-gate call site a per-site CPU gate sample counts. A closed
    /// enum owned by
    /// [`ravel_cpu_gate`]; shares the `site` key with [`Label::WriteGateSite`].
    ReadGateSite(ravel_cpu_gate::ReadSite),
    /// Which write-gate call site a per-site CPU gate sample counts. Shares the
    /// `site` key with [`Label::ReadGateSite`].
    WriteGateSite(ravel_cpu_gate::WriteSite),
    /// One tokio runtime worker index of
    /// `ravel_runtime_worker_busy_seconds_total` (ADR-1702 decision 11). A bare
    /// `u32` like [`Label::Shard`], bounded the same way: [`Label::runtime_worker`]
    /// is the only constructor and refuses any index at or above the runtime's
    /// worker count, which is fixed when the runtime is built.
    RuntimeWorker(u32),
    /// Which check site a memory refusal sample counts (ADR-2633 section 4):
    /// `admission`, `reserve` or `grow`. Shares the `site` key with
    /// [`Label::ReadGateSite`].
    MemoryRefusalSite(MemoryRefusalSite),
    /// Which format family a `ravel_format_floor_*` sample counts (ADR-1746):
    /// `rseg`, `rlog` or `rspan`. A closed enum owned by `ravel_ingest`, which
    /// also owns the spelling the provisioning record's floors use.
    FormatFamily(ravel_ingest::FormatFamily),
    /// Why an HTTP/1 ingest head refusal left the request body unread (issue
    /// #2926): `unauthenticated`, `over_cap`, `busy` or `timeout`. Shares the
    /// `reason` key with the other reason variants.
    HeadRefusalUndrainedReason(crate::ingest_admission::UndrainedReason),
    /// Which IPCrypt variant a ruled value was rendered under (ADR-2993
    /// decision 3): `deterministic` or `prefix`.
    IpcryptVariant(ravel_ipcrypt::policy::Variant),
    /// Whether a ruled value was stored `encrypted` or, not parsing as an
    /// address, `unparsed`. Shares the `outcome` key with `AlertOutcome`.
    IpcryptOutcome(ravel_ipcrypt::render::RenderOutcome),
    /// Why a live-set read rejected a sibling `sys/query/workers/` record
    /// (ADR-1918 decision 4) or `sys/maintain/workers/` record (ADR-3130
    /// decision 4): `missing_mac`, `bad_mac`, `oversize`, `malformed`, or
    /// `stale_stamp`. A closed enum owned by `ravel_fleet`, which also owns the
    /// label spelling and shares it between the two registries. Shares the
    /// `reason` key with the other reason variants.
    WorkerRecordRejectReason(ravel_fleet::record_auth::RecordReject),
    /// Which source dropped a subject on a
    /// `ravel_auth_subject_dropped_total` sample (ADR-3541 decision 3):
    /// `static_token`, `oidc` or `mtls`. A closed enum owned by
    /// `ravel_tenant_resolve`, which also owns the spelling.
    AuthSubjectSource(ravel_tenant_resolve::SubjectSource),
    /// Why a source dropped a subject on a
    /// `ravel_auth_subject_dropped_total` sample: `missing`, `not_string`,
    /// `empty`, `too_long` or `charset`. A closed enum owned by
    /// `ravel_tenant_resolve`. Shares the `reason` key with the other reason
    /// variants.
    AuthSubjectDropReason(ravel_tenant_resolve::SubjectDropReason),
    /// Which publication phase a `ravel_agents_store_*` sample counts:
    /// `resolve`, `build`, `store` or `publish`. A closed enum owned by
    /// `ravel_agents_store`; present only in an `agents` build. Shares the
    /// `phase` key with `DdlPhase`.
    #[cfg(feature = "agents")]
    AgentsStorePhase(ravel_agents_store::counters::Phase),
    /// Which listing a `ravel_agents_sweep_list_pages_total` sample counts:
    /// `wake` (the `_wake` hint buckets) or `dir` (the agent directory).
    /// Shares the `phase` key with `AgentsStorePhase`.
    #[cfg(feature = "agents")]
    AgentsSweepList(AgentsSweepList),
    /// Which agent list a `ravel_agents_index_fill_max_ratio` or
    /// `ravel_agents_agents_near_cap` sample measures: `receipts`, `results`,
    /// `events` or `timers` (`ravel_agents_runtime::FILL_LISTS`).
    #[cfg(feature = "agents")]
    AgentsFillList(&'static str),
    /// Which lifetime cap a `ravel_agents_budget_refusals_total` sample
    /// counts: a closed enum owned by `ravel_agents_core`.
    #[cfg(feature = "agents")]
    AgentsBudgetCap(ravel_agents_core::error::BudgetCap),
    /// Which logs flush phase a `ravel_ingest_flush_phase_seconds` sample
    /// measures (issue #3533). A closed enum owned by `ravel_ingest`, which
    /// also owns the spelling. Shares the `phase` key with `DdlPhase`.
    FlushPhase(FlushPhase),
    /// Which strict-ack phase a `ravel_ingest_strict_ack_seconds` sample
    /// measures: `queued`, `request` or `shard_skew` (issue #3533). Shares the
    /// `phase` key with `FlushPhase`.
    StrictAckPhase(StrictAckPhase),
    /// Why a provisioning-record read failed (issue #3653): `store` or
    /// `decode`. A closed enum owned by `ravel_ingest`, which also owns the
    /// spelling. The only variant with the `cause` key.
    ProvisioningReadCause(ProvisioningReadCause),
    /// How a request held at the head ended (ADR-3718): `admitted` or
    /// `refused`. Shares the `outcome` key with `AlertOutcome`.
    HeadHoldOutcome(crate::ingest_hold::HoldOutcome),
    /// How the key-index router settled one part (ADR-3692 decision 7):
    /// `covered`, `uncovered`, `over_tier_one`, `beyond_ceiling`, `rejected`,
    /// `reservation_refused` or `skipped_by_budget`. A closed enum owned by
    /// `ravel_query`, which also owns the spelling. Shares the `outcome` key
    /// with `AlertOutcome`.
    KeyIndexOutcome(ravel_query::key_index_route::KeyIndexPartOutcome),
    /// A `sys/compat` format family (ADR-4233 decision 3): one of the known
    /// families, or `other`. Shares the `family` key with `FormatFamily`.
    CompatFamily(crate::compat::CompatFamilyLabel),
    /// Why a writer refused a publish under the `sys/compat` write policy.
    /// Shares the `reason` key.
    CompatRefusalReason(crate::compat::CompatRefusalReason),
    /// Which stage of a PromQL query a `ravel_query_stage_seconds` sample
    /// measures (issue #4819): `admission`, `resolve`, `fetch`, `fold`,
    /// `evaluate`, `audit`, `encode` or `other`. A closed enum owned by
    /// [`crate::query_diagnostics`]. The only variant with the `stage` key.
    PromqlStage(PromqlStage),
    /// How a PromQL query ended: `ok`, `error`, `timeout` or `canceled`, its
    /// diagnostic record's status. Shares the `outcome` key with
    /// `AlertOutcome`.
    PromqlOutcome(PromqlOutcome),
    /// Why a `--logs-direct-decode` request fell back to the row path
    /// (ADR-5213): a walker bail reason, `shard_count_mismatch` or
    /// `piece_filter`. A closed set owned by [`crate::logs_direct`], whose
    /// bail labels `ravel_otlp` spells. Shares the `reason` key.
    LogsDirectFallbackReason(crate::logs_direct::FallbackReason),
    /// Why a shard refused buffered lines it could not hand to a waiting
    /// request (`ravel_ingest::LinesRefusedReason`). A closed enum owned by
    /// `ravel_ingest`, which also owns the spelling. Shares the `reason` key.
    LinesRefusedReason(ravel_ingest::LinesRefusedReason),
    /// The rule that refused a merge of small columnar pieces in a log shard
    /// buffer (`ravel_ingest::PieceMergeRefusal`). A closed enum owned by
    /// `ravel_ingest`, which also owns the spelling. Shares the `reason` key.
    PieceMergeRefusal(ravel_ingest::PieceMergeRefusal),
    /// How a `has_word` count's count-index read settled one output
    /// (ADR-5255 decision 12): `covered`, `erasure_pending`, or the reason
    /// it fell back to the scan. A closed enum owned by `ravel_query`, which
    /// also owns the spelling. Shares the `reason` key.
    CountIndexOutcome(ravel_query::count_index_read::CountIndexOutcome),
    /// The mode a `ravel_ingest_acknowledgements_total` sample's writes were
    /// acknowledged under (ADR-5479 decision 2): `buffered` or `strict`. Its
    /// key is `ack_mode` because `mode` is the process mode.
    AckMode(crate::ingest_mode::AckMode),
    /// Which rule chose that mode: `header`, `default`, `idempotency_key` or
    /// `unknown_value`. Shares the `source` key with `AuthSubjectSource`.
    IngestModeSource(crate::ingest_mode::ModeSource),
}

/// The closed `phase` set of `ravel_agents_sweep_list_pages_total`.
#[cfg(feature = "agents")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentsSweepList {
    Wake,
    Dir,
}

/// The closed `site` set of `ravel_memory_gate_refusals_total` and
/// `ravel_memory_budget_refusals_total` (ADR-2633 section 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryRefusalSite {
    Admission,
    Reserve,
    Grow,
}

impl MemoryRefusalSite {
    fn name(self) -> &'static str {
        match self {
            MemoryRefusalSite::Admission => "admission",
            MemoryRefusalSite::Reserve => "reserve",
            MemoryRefusalSite::Grow => "grow",
        }
    }
}

/// Which high-water mark a `ravel_maintain_rlog_merge_peak_bytes` sample is
/// (ADR-0065 decision 4): `transient` is the in-flight fetched-minus-released
/// block bytes at any instant during a k-way merge, `total` additionally
/// includes the writer's buffered output bytes. One family, split by this
/// `kind=` label, the same discipline `CacheFamily` above uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeMemoryKind {
    Transient,
    Total,
}

impl MergeMemoryKind {
    fn name(self) -> &'static str {
        match self {
            MergeMemoryKind::Transient => "transient",
            MergeMemoryKind::Total => "total",
        }
    }
}

/// Which `SweepReport` field a `ravel_maintain_objects_deleted_total` sample
/// counts (issue #1729): the four fields that represent an actual physical
/// object delete, never a move to quarantine
/// (`orphans_deleted`/`orphans_quarantined`, already covered by the
/// `signal`-labeled `ravel_maintain_orphans_quarantined_total`) or a
/// withheld/refused candidate. Named for the report field each counts,
/// verbatim, since a downstream rule-file task keys alerts on these exact
/// `kind=` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeletedObjectKind {
    QuarantineReaped,
    SupersededRecordsDeleted,
    SupersededDataDeleted,
    UnreferencedPartsDeleted,
}

impl DeletedObjectKind {
    fn name(self) -> &'static str {
        match self {
            DeletedObjectKind::QuarantineReaped => "quarantine_reaped",
            DeletedObjectKind::SupersededRecordsDeleted => "superseded_records_deleted",
            DeletedObjectKind::SupersededDataDeleted => "superseded_data_deleted",
            DeletedObjectKind::UnreferencedPartsDeleted => "unreferenced_parts_deleted",
        }
    }
}

/// Which ADR-0046 read cache a `ravel_cache_*` sample belongs to.
/// Both caches share one metric family and are told apart only by this
/// `cache=` label, the same discipline every other family here uses to split
/// one metric name across a closed dimension. `fetch` is the query fetchers'
/// RAM cache (`ravel_server::store::build_cache`); `catalog` is the catalog's
/// content-addressed byte cache (`ravel_catalog::Catalog`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheFamily {
    Fetch,
    Catalog,
}

impl CacheFamily {
    fn name(self) -> &'static str {
        match self {
            CacheFamily::Fetch => "fetch",
            CacheFamily::Catalog => "catalog",
        }
    }
}

/// Which of the catalog's decoded-output caches (ADR-1702 decision 6) a
/// `ravel_catalog_decoded_cache_reserved_bytes` sample belongs to: `part` is
/// the decoded snapshot-part cache, `postings` the decoded name-postings
/// cache. Shares the `cache` key with [`CacheFamily`] on a different family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodedCacheKind {
    Part,
    Postings,
}

impl DecodedCacheKind {
    fn name(self) -> &'static str {
        match self {
            DecodedCacheKind::Part => "part",
            DecodedCacheKind::Postings => "postings",
        }
    }
}

/// Which of the catalog's per-tenant record caches (ADR-3513 decision 2) a
/// `ravel_catalog_record_cache_*` sample belongs to: `commit` is the
/// commit-record cache, `compaction` the L1 compaction-record cache. Shares the
/// `cache` key with [`CacheFamily`] on a different family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordCacheKind {
    Commit,
    Compaction,
}

impl RecordCacheKind {
    fn name(self) -> &'static str {
        match self {
            RecordCacheKind::Commit => "commit",
            RecordCacheKind::Compaction => "compaction",
        }
    }
}

/// Why a record cache evicted an entry (ADR-3513, process-wide budget
/// amendment), the `reason` label of `ravel_catalog_record_cache_evictions_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordCacheEvictionReason {
    /// To hold one tenant inside its per-tenant entry and byte bound.
    TenantCeiling,
    /// To hold every tenant inside the process-wide budget.
    ProcessBudget,
}

impl RecordCacheEvictionReason {
    fn name(self) -> &'static str {
        match self {
            RecordCacheEvictionReason::TenantCeiling => "tenant_ceiling",
            RecordCacheEvictionReason::ProcessBudget => "process_budget",
        }
    }
}

/// Which ADR-0046 cache tier a `ravel_cache_*` sample belongs to (#97), the
/// second, orthogonal `tier=` label alongside `cache=`. Both caches (`fetch`,
/// `catalog`) may carry a RAM tier and, when `--cache-dir` is set, a local-disk
/// tier; this label tells the two tiers apart, the same one-name-split-by-a-
/// closed-dimension discipline [`MergeMemoryKind`] uses. A process with no disk
/// tier renders no `tier=` label at all (today's exact output); only when a
/// disk tier exists for a family does that family's RAM sample gain `tier=ram`
/// and its disk sample carry `tier=disk`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheTier {
    Ram,
    Disk,
}

impl CacheTier {
    fn name(self) -> &'static str {
        match self {
            CacheTier::Ram => "ram",
            CacheTier::Disk => "disk",
        }
    }
}

/// Which jemalloc-reported figure a `ravel_process_allocator_bytes` sample is
/// (#1170): `allocated` is bytes the application requested, `active` adds
/// page-rounding and thread-cache slop, `resident` additionally counts pages
/// jemalloc has not yet returned to the OS, `mapped` is the bytes in active
/// extents mapped by the allocator, and `retained` is virtual memory jemalloc
/// keeps mapped-out but reserved for reuse rather than unmapping. Separate
/// series, not one number, because a single process-RSS figure cannot say
/// which of these -- or which subsystem's cache -- grew, the exact ambiguity
/// that forced two published ClickBench memory claims to be retracted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllocatorStat {
    Allocated,
    Active,
    Resident,
    Mapped,
    Retained,
}

impl AllocatorStat {
    fn name(self) -> &'static str {
        match self {
            AllocatorStat::Allocated => "allocated",
            AllocatorStat::Active => "active",
            AllocatorStat::Resident => "resident",
            AllocatorStat::Mapped => "mapped",
            AllocatorStat::Retained => "retained",
        }
    }
}

/// Which side of the ADR-1170 process memory budget reserved a share of it:
/// `Sql` is the `SqlExecutor`'s per-tenant accountants
/// (`ravel_memory::TenantMemoryAccountant`), all sharing the one process
/// `MemoryBudget` through its raw `try_reserve`/`reserve_unchecked`/`release`
/// counter API; `Fetch` is every live `Reservation` against that same budget,
/// `MemoryBudget::fetch_reserved()` (that method's doc lists who holds them;
/// the catalog's snapshot-part and name-postings decodes hold some too).
/// `ravel_memory::MemoryBudget` tracks the fetch share in its own counter, so
/// the two never double-count (see [`Label::MemoryComponent`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryComponent {
    Sql,
    Fetch,
}

impl MemoryComponent {
    fn name(self) -> &'static str {
        match self {
            MemoryComponent::Sql => "sql",
            MemoryComponent::Fetch => "fetch",
        }
    }
}

impl Label {
    fn key(&self) -> &'static str {
        match self {
            Label::TenantHash(_) => "tenant_hash",
            Label::Signal(_) => "signal",
            Label::Mode(_) => "mode",
            Label::Op(_) => "op",
            Label::ErrorKind(_) => "error_kind",
            Label::WorkloadClass(_) => "workload_class",
            Label::Level(_) => "level",
            Label::RejectReason(_) => "reason",
            Label::ScrubReason(_) => "reason",
            Label::Shard(_) => "shard",
            Label::ScrubLevel(_) => "level",
            Label::ScrubUnreadableReason(_) => "reason",
            Label::AlertRetentionSkipReason(_) => "reason",
            Label::SupersededHeldReason(_) => "reason",
            Label::CompactionInputSkipReason(_) => "reason",
            Label::CountIndexListSite(_) => "site",
            Label::CompactionRefusedReason(_) => "reason",
            Label::DeadlineAbandonReason(_) => "reason",
            Label::AdmissionDeferReason(_) => "reason",
            Label::HandBackReason(_) => "reason",
            Label::Cache(_) => "cache",
            Label::DecodedCache(_) => "cache",
            Label::RecordCache(_) => "cache",
            Label::RecordCacheEvictionReason(_) => "reason",
            Label::CacheTier(_) => "tier",
            Label::CacheIntent(_) => "intent",
            Label::MergeMemoryKind(_) => "kind",
            Label::DeletedObjectKind(_) => "kind",
            Label::CatalogObjectKind(_) => "kind",
            Label::AlertOutcome(_) => "outcome",
            Label::AlertHistorySkipReason(_) => "reason",
            #[cfg(feature = "sql")]
            Label::DdlKind(_) => "kind",
            #[cfg(feature = "sql")]
            Label::DdlOutcome(_) => "outcome",
            #[cfg(feature = "sql")]
            Label::DdlPhase(_) => "phase",
            Label::Allocator(_) => "allocator",
            Label::AllocatorStat(_) => "stat",
            Label::MemoryComponent(_) => "component",
            Label::AdmissionClass(_) => "class",
            Label::CapabilityRejectReason(_) => "reason",
            #[cfg(feature = "flight-sql")]
            Label::SliceRejectReason(_) => "reason",
            Label::StatCarrier(_) => "carrier",
            Label::CpuGate(_) => "gate",
            Label::ReadGateSite(_) => "site",
            Label::WriteGateSite(_) => "site",
            Label::RuntimeWorker(_) => "worker",
            Label::MemoryRefusalSite(_) => "site",
            Label::FormatFamily(_) => "family",
            Label::HeadRefusalUndrainedReason(_) => "reason",
            Label::IpcryptVariant(_) => "variant",
            Label::IpcryptOutcome(_) => "outcome",
            Label::WorkerRecordRejectReason(_) => "reason",
            Label::AuthSubjectSource(_) => "source",
            Label::AuthSubjectDropReason(_) => "reason",
            #[cfg(feature = "agents")]
            Label::AgentsStorePhase(_) => "phase",
            #[cfg(feature = "agents")]
            Label::AgentsSweepList(_) => "phase",
            #[cfg(feature = "agents")]
            Label::AgentsFillList(_) => "list",
            #[cfg(feature = "agents")]
            Label::AgentsBudgetCap(_) => "cap",
            Label::FlushPhase(_) => "phase",
            Label::StrictAckPhase(_) => "phase",
            Label::ProvisioningReadCause(_) => "cause",
            Label::HeadHoldOutcome(_) => "outcome",
            Label::KeyIndexOutcome(_) => "outcome",
            Label::CompatFamily(_) => "family",
            Label::CompatRefusalReason(_) => "reason",
            Label::PromqlStage(_) => "stage",
            Label::PromqlOutcome(_) => "outcome",
            Label::LogsDirectFallbackReason(_) => "reason",
            Label::LinesRefusedReason(_) => "reason",
            Label::PieceMergeRefusal(_) => "reason",
            Label::CountIndexOutcome(_) => "reason",
            Label::AckMode(_) => "ack_mode",
            Label::IngestModeSource(_) => "source",
        }
    }

    fn value(&self) -> String {
        match self {
            Label::TenantHash(hash) => hash.value(),
            Label::Signal(signal) => signal_name(*signal).to_string(),
            Label::Mode(mode) => mode_name(*mode).to_string(),
            Label::Op(op) => op.name().to_string(),
            Label::ErrorKind(class) => class.name().to_string(),
            Label::WorkloadClass(class) => class.name().to_string(),
            Label::Level(level) => level.name().to_string(),
            Label::RejectReason(reason) => reason.name().to_string(),
            Label::ScrubReason(reason) => reason.name().to_string(),
            Label::Shard(index) => index.to_string(),
            Label::ScrubLevel(level) => level.as_str().to_string(),
            Label::ScrubUnreadableReason(reason) => reason.as_str().to_string(),
            Label::AlertRetentionSkipReason(reason) => reason.name().to_string(),
            Label::SupersededHeldReason(reason) => reason.name().to_string(),
            Label::CompactionInputSkipReason(reason) => reason.name().to_string(),
            Label::CountIndexListSite(site) => site.name().to_string(),
            Label::CompactionRefusedReason(reason) => reason.name().to_string(),
            Label::DeadlineAbandonReason(reason) => reason.name().to_string(),
            Label::AdmissionDeferReason(reason) => reason.name().to_string(),
            Label::HandBackReason(reason) => reason.label().to_string(),
            Label::Cache(family) => family.name().to_string(),
            Label::DecodedCache(kind) => kind.name().to_string(),
            Label::RecordCache(kind) => kind.name().to_string(),
            Label::RecordCacheEvictionReason(reason) => reason.name().to_string(),
            Label::CacheTier(tier) => tier.name().to_string(),
            Label::CacheIntent(intent) => cache_intent_name(*intent).to_string(),
            Label::MergeMemoryKind(kind) => kind.name().to_string(),
            Label::DeletedObjectKind(kind) => kind.name().to_string(),
            Label::CatalogObjectKind(kind) => kind.name().to_string(),
            Label::AlertOutcome(outcome) => alert_outcome_name(*outcome).to_string(),
            Label::AlertHistorySkipReason(reason) => reason.name().to_string(),
            #[cfg(feature = "sql")]
            Label::DdlKind(kind) => kind.name().to_string(),
            #[cfg(feature = "sql")]
            Label::DdlOutcome(outcome) => outcome.name().to_string(),
            #[cfg(feature = "sql")]
            Label::DdlPhase(phase) => phase.name().to_string(),
            Label::Allocator(name) => name.to_string(),
            Label::AllocatorStat(stat) => stat.name().to_string(),
            Label::MemoryComponent(component) => component.name().to_string(),
            Label::AdmissionClass(class) => admission_class_name(*class).to_string(),
            Label::CapabilityRejectReason(reason) => reason.reason().to_string(),
            #[cfg(feature = "flight-sql")]
            Label::SliceRejectReason(reason) => reason.reason().to_string(),
            Label::StatCarrier(carrier) => carrier.label().to_string(),
            Label::CpuGate(gate) => gate.name().to_string(),
            Label::ReadGateSite(site) => ravel_cpu_gate::GateSite::name(*site).to_string(),
            Label::WriteGateSite(site) => ravel_cpu_gate::GateSite::name(*site).to_string(),
            Label::RuntimeWorker(index) => index.to_string(),
            Label::MemoryRefusalSite(site) => site.name().to_string(),
            Label::FormatFamily(family) => family.as_str().to_string(),
            Label::HeadRefusalUndrainedReason(reason) => reason.as_str().to_string(),
            Label::IpcryptVariant(variant) => ipcrypt_variant_name(*variant).to_string(),
            Label::IpcryptOutcome(outcome) => ipcrypt_outcome_name(*outcome).to_string(),
            Label::WorkerRecordRejectReason(reason) => reason.reason().to_string(),
            Label::AuthSubjectSource(source) => source.as_str().to_string(),
            Label::AuthSubjectDropReason(reason) => reason.as_str().to_string(),
            #[cfg(feature = "agents")]
            Label::AgentsStorePhase(phase) => agents_store_phase_name(*phase).to_string(),
            #[cfg(feature = "agents")]
            Label::AgentsSweepList(AgentsSweepList::Wake) => "wake".to_string(),
            #[cfg(feature = "agents")]
            Label::AgentsSweepList(AgentsSweepList::Dir) => "dir".to_string(),
            #[cfg(feature = "agents")]
            Label::AgentsFillList(list) => (*list).to_string(),
            #[cfg(feature = "agents")]
            Label::AgentsBudgetCap(cap) => cap.code().to_string(),
            Label::FlushPhase(phase) => phase.name().to_string(),
            Label::StrictAckPhase(phase) => phase.name().to_string(),
            Label::ProvisioningReadCause(cause) => cause.label().to_string(),
            Label::HeadHoldOutcome(outcome) => outcome.name().to_string(),
            Label::KeyIndexOutcome(outcome) => outcome.as_str().to_string(),
            Label::CompatFamily(family) => family.as_str().to_string(),
            Label::CompatRefusalReason(reason) => reason.name().to_string(),
            Label::PromqlStage(stage) => stage.name().to_string(),
            Label::PromqlOutcome(outcome) => outcome.name().to_string(),
            Label::LogsDirectFallbackReason(reason) => reason.as_str().to_string(),
            Label::LinesRefusedReason(reason) => reason.as_str().to_string(),
            Label::PieceMergeRefusal(reason) => reason.as_str().to_string(),
            Label::CountIndexOutcome(outcome) => outcome.name().to_string(),
            Label::AckMode(mode) => mode.as_str().to_string(),
            Label::IngestModeSource(source) => source.as_str().to_string(),
        }
    }

    /// Bounded constructor for [`Label::Shard`] (ADR-1692 decision 2): refuses
    /// any index at or above [`ravel_catalog::MAX_SHARD_COUNT`] rather than
    /// rendering it, so a caller cannot smuggle an unbounded shard index onto
    /// the scrape.
    pub fn shard(index: u32) -> Option<Label> {
        (index < ravel_catalog::MAX_SHARD_COUNT).then_some(Label::Shard(index))
    }

    /// Bounded constructor for [`Label::RuntimeWorker`]: refuses any index at
    /// or above `workers`, the runtime's fixed worker count.
    pub fn runtime_worker(index: usize, workers: usize) -> Option<Label> {
        if index >= workers {
            return None;
        }
        u32::try_from(index).ok().map(Label::RuntimeWorker)
    }
}

/// Exhaustive: adding a [`Signal`] variant breaks this compile until it is
/// handled here, same discipline as `StoreErrorClass::of`.
pub(crate) fn signal_name(signal: Signal) -> &'static str {
    match signal {
        Signal::Metrics => "metrics",
        Signal::Logs => "logs",
        Signal::Spans => "spans",
        Signal::Profiles => "profiles",
        Signal::Alerts => "alerts",
        Signal::Audit => "audit",
    }
}

fn ipcrypt_variant_name(variant: ravel_ipcrypt::policy::Variant) -> &'static str {
    use ravel_ipcrypt::policy::Variant;
    match variant {
        Variant::Deterministic => "deterministic",
        Variant::Prefix => "prefix",
    }
}

fn ipcrypt_outcome_name(outcome: ravel_ipcrypt::render::RenderOutcome) -> &'static str {
    use ravel_ipcrypt::render::RenderOutcome;
    match outcome {
        RenderOutcome::Encrypted => "encrypted",
        RenderOutcome::Unparsed => "unparsed",
    }
}

/// Exhaustive: adding a [`ravel_cache::AccessIntent`] variant breaks the build
/// here rather than rendering an unnamed `intent` value.
fn cache_intent_name(intent: ravel_cache::AccessIntent) -> &'static str {
    match intent {
        ravel_cache::AccessIntent::Interactive => "interactive",
        ravel_cache::AccessIntent::BulkScan => "bulk_scan",
        ravel_cache::AccessIntent::Maintenance => "maintenance",
    }
}

/// Exhaustive: adding an [`crate::alerting::AlertTickOutcome`] variant breaks
/// this compile until it is handled here, so a new tick outcome cannot reach
/// `/metrics` without a spelling.
fn alert_outcome_name(outcome: crate::alerting::AlertTickOutcome) -> &'static str {
    use crate::alerting::AlertTickOutcome;
    match outcome {
        AlertTickOutcome::Evaluated => "evaluated",
        AlertTickOutcome::LeaseNotHeld => "lease_not_held",
        AlertTickOutcome::LeaseUnavailable => "lease_unavailable",
        AlertTickOutcome::HistoryUnavailable => "history_unavailable",
    }
}

/// Exhaustive: adding a [`crate::distrib::AdmissionClass`] variant breaks
/// this compile until it is handled here, so a new admission class cannot
/// reach `/metrics` without a spelling.
fn admission_class_name(class: crate::distrib::AdmissionClass) -> &'static str {
    use crate::distrib::AdmissionClass;
    match class {
        AdmissionClass::Pinned => "pinned",
        AdmissionClass::Resolve => "resolve",
    }
}

/// Exhaustive: adding a [`Mode`] variant breaks this compile until it is
/// handled here. Public so `Cli::otlp_export_config` (`config.rs`) can derive
/// the OTLP export `ravel.mode` resource attribute (ADR-0060 decision 5)
/// from this single spelling instead of a second, independently-derived
/// rendering.
pub fn mode_name(mode: Mode) -> &'static str {
    match mode {
        Mode::All => "all",
        Mode::Gateway => "gateway",
        Mode::Query => "query",
        Mode::Maintain => "maintain",
    }
}

/// Escape a label value per the Prometheus text exposition format. The
/// allowlist makes this nearly unreachable (every [`Label::value`] comes from
/// a closed enum or a hex string), but the format requires it regardless of
/// how unreachable a byte sequence is in practice.
fn escape_label_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

/// Writes `{k="v",...}`, plus one trailing `le="<le>"` pair when `le` is
/// `Some`. `le` is a Prometheus histogram-reserved label, not one of this
/// module's allowlisted keys: it is structural to the exposition format
/// itself (every histogram bucket carries it), not a Ravel-chosen dimension,
/// so it is threaded through separately rather than added to [`Label`].
fn write_labels(out: &mut String, labels: &[Label], le: Option<&str>) {
    if labels.is_empty() && le.is_none() {
        return;
    }
    out.push('{');
    for (i, label) in labels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(label.key());
        out.push_str("=\"");
        out.push_str(&escape_label_value(&label.value()));
        out.push('"');
    }
    if let Some(le) = le {
        if !labels.is_empty() {
            out.push(',');
        }
        out.push_str("le=\"");
        out.push_str(&escape_label_value(le));
        out.push('"');
    }
    out.push('}');
}

fn write_sample(out: &mut String, name: &str, labels: &[Label], value: u64) {
    out.push_str(name);
    write_labels(out, labels, None);
    out.push(' ');
    out.push_str(&value.to_string());
    out.push('\n');
}

fn write_sample_f64(out: &mut String, name: &str, labels: &[Label], value: f64) {
    out.push_str(name);
    write_labels(out, labels, None);
    out.push(' ');
    out.push_str(&value.to_string());
    out.push('\n');
}

fn write_histogram_bucket(out: &mut String, name: &str, labels: &[Label], le: &str, value: u64) {
    out.push_str(name);
    write_labels(out, labels, Some(le));
    out.push(' ');
    out.push_str(&value.to_string());
    out.push('\n');
}

fn write_header(out: &mut String, name: &str, help: &str, kind: &str) {
    out.push_str("# HELP ");
    out.push_str(name);
    out.push(' ');
    out.push_str(help);
    out.push('\n');
    out.push_str("# TYPE ");
    out.push_str(name);
    out.push(' ');
    out.push_str(kind);
    out.push('\n');
}

/// Cumulative bucket counts for a Prometheus histogram, computed from
/// `ravel_object_store::instrument`'s fixed per-bucket (non-cumulative)
/// counts: bucket `i` there counts only observations that landed exactly in
/// that bucket, while a Prometheus `_bucket{le}` series must be the count of
/// observations `<= le`, monotonically non-decreasing, with the last bucket
/// equal to `_count`.
fn cumulative_buckets(raw: &[u64; LATENCY_BUCKET_COUNT]) -> [u64; LATENCY_BUCKET_COUNT] {
    let mut cumulative = [0u64; LATENCY_BUCKET_COUNT];
    let mut running = 0u64;
    for (slot, count) in cumulative.iter_mut().zip(raw.iter()) {
        running = running.saturating_add(*count);
        *slot = running;
    }
    cumulative
}

/// One histogram bucket's `le` value: the bound in seconds for a real bound,
/// `+Inf` for the overflow bucket.
fn bucket_le(index: usize) -> String {
    match LATENCY_BUCKET_BOUNDS_MICROS.get(index) {
        Some(bound_micros) => (*bound_micros as f64 / 1_000_000.0).to_string(),
        None => "+Inf".to_string(),
    }
}

fn render_store_family(out: &mut String, mode: Mode, snapshot: &StoreMetricsSnapshot) {
    write_header(
        out,
        "ravel_store_calls_total",
        "Completed object-store calls, by operation.",
        "counter",
    );
    for op in StoreOp::ALL {
        write_sample(
            out,
            "ravel_store_calls_total",
            &[Label::Mode(mode), Label::Op(op)],
            snapshot.op(op).calls,
        );
    }

    write_header(
        out,
        "ravel_store_attempts_total",
        "Billed HTTP requests, by operation (issue #928). >= \
         ravel_store_calls_total when every store the call counter sees shares \
         this metrics handle, which the server wires up: the base S3 store and \
         every per-tenant KMS-routed store record attempts into one block. \
         Retries are one reason it exceeds the call count and not the only one: \
         a whole-object read and a multipart write each issue several HTTP \
         requests per logical call, so the difference is not a retry count. Zero \
         for a non-HTTP backend.",
        "counter",
    );
    for op in StoreOp::ALL {
        write_sample(
            out,
            "ravel_store_attempts_total",
            &[Label::Mode(mode), Label::Op(op)],
            snapshot.op(op).attempts,
        );
    }

    write_header(
        out,
        "ravel_store_ok_total",
        "Object-store calls that returned Ok, by operation.",
        "counter",
    );
    for op in StoreOp::ALL {
        write_sample(
            out,
            "ravel_store_ok_total",
            &[Label::Mode(mode), Label::Op(op)],
            snapshot.op(op).ok,
        );
    }

    write_header(
        out,
        "ravel_store_errors_total",
        "Object-store call failures, by operation and error kind.",
        "counter",
    );
    for op in StoreOp::ALL {
        let op_snapshot = snapshot.op(op);
        for class in StoreErrorClass::ALL {
            write_sample(
                out,
                "ravel_store_errors_total",
                &[Label::Mode(mode), Label::Op(op), Label::ErrorKind(class)],
                op_snapshot.error_count(class),
            );
        }
    }

    write_header(
        out,
        "ravel_store_bytes_total",
        "Bytes returned by a successful get or offered by a put, by operation.",
        "counter",
    );
    for op in StoreOp::ALL {
        write_sample(
            out,
            "ravel_store_bytes_total",
            &[Label::Mode(mode), Label::Op(op)],
            snapshot.op(op).bytes,
        );
    }

    write_header(
        out,
        "ravel_store_latency_seconds",
        "Object-store call latency, by operation.",
        "histogram",
    );
    for op in StoreOp::ALL {
        let op_snapshot = snapshot.op(op);
        let cumulative = cumulative_buckets(&op_snapshot.latency_micros_buckets);
        for (i, count) in cumulative.iter().enumerate() {
            write_histogram_bucket(
                out,
                "ravel_store_latency_seconds_bucket",
                &[Label::Mode(mode), Label::Op(op)],
                &bucket_le(i),
                *count,
            );
        }
        write_sample_f64(
            out,
            "ravel_store_latency_seconds_sum",
            &[Label::Mode(mode), Label::Op(op)],
            op_snapshot.latency_nanos_total as f64 / 1_000_000_000.0,
        );
        // `_count` must equal the `+Inf` bucket, so it is read from the same
        // cumulative array rather than from `op_snapshot.calls`. `snapshot()`
        // is a scrape, not a consistent cut: `OpMetrics::record` increments
        // `calls` before the latency bucket, and `snapshot()` loads the
        // buckets before `calls`, so a scrape concurrent with a call would
        // otherwise report `_count` greater than `+Inf` and violate the
        // exposition format.
        write_sample(
            out,
            "ravel_store_latency_seconds_count",
            &[Label::Mode(mode), Label::Op(op)],
            cumulative[LATENCY_BUCKET_COUNT - 1],
        );
    }

    // Store-wide, not per-op: only a full-object get can move it, so it carries
    // no `op` label.
    write_header(
        out,
        "ravel_store_get_unverified_total",
        "Full-object reads served without verifying the body against a stored checksum.",
        "counter",
    );
    write_sample(
        out,
        "ravel_store_get_unverified_total",
        &[Label::Mode(mode)],
        snapshot.get_unverified,
    );

    // Store-wide for the same reason: keys and prefixes a listing left out as
    // unaddressable (ADR-2637), whichever listing call skipped them.
    write_header(
        out,
        "ravel_store_list_unaddressable_total",
        "Listed keys and common prefixes skipped because no operation can address them.",
        "counter",
    );
    write_sample(
        out,
        "ravel_store_list_unaddressable_total",
        &[Label::Mode(mode)],
        snapshot.list_unaddressable,
    );
}

/// The bucket-protection control plane's read-only GETs, from
/// [`StoreMetrics::control_plane`]. Its own families with no `op` label: the
/// control plane is no [`StoreOp`], so none of its requests appear in the
/// per-op `ravel_store_*` families above.
fn render_store_control_plane_family(
    out: &mut String,
    mode: Mode,
    snapshot: &ControlPlaneMetricsSnapshot,
) {
    for (name, help, value) in [
        (
            "ravel_store_control_plane_requests_total",
            "Bucket-protection control-plane GETs sent, counted before dispatch.",
            snapshot.requests,
        ),
        (
            "ravel_store_control_plane_calls_total",
            "Bucket-protection control-plane GETs that got an HTTP response back, whatever its status.",
            snapshot.calls,
        ),
        (
            "ravel_store_control_plane_response_bytes_total",
            "Wire bytes of bucket-protection control-plane response bodies, as received.",
            snapshot.response_bytes,
        ),
    ] {
        write_header(out, name, help, "counter");
        write_sample(out, name, &[Label::Mode(mode)], value);
    }
}

/// One ingest pipeline's counters, normalized to one shape so metrics,
/// logs, and spans render under the same metric names split by the `signal`
/// label rather than as three separately named families (ADR-0044 section 4:
/// `signal` exists exactly for this). `collisions` is `None` for spans, which
/// derive no identity that could collide (`ravel_ingest::SpanWriteError`
/// module docs); this is a structural absence, not a zero, so the collisions
/// family simply has no `signal="spans"` sample.
pub struct IngestPipelineSnapshot {
    pub signal: Signal,
    pub flushes_by_size: u64,
    pub flushes_by_age: u64,
    /// Flushes opened on the sub-floor hold rather than on
    /// `max_flush_delay_idle`, because the buffer held fewer object bytes than
    /// `--idle-flush-byte-floor` (ADR-1737 decision 6). Carried for every
    /// signal, not `Option`-gated like `adaptive_flushes`: the floor is read
    /// by all three shard actors, so a logs- or spans-only process renders a
    /// real (zero, unless the flag is set) sample too.
    pub flushes_by_age_floor: u64,
    pub flushes_manual: u64,
    pub put_retries: u64,
    pub abandoned_retry_exhausted: u64,
    /// Flushes abandoned by their flush-open deadline while queued for a
    /// `max_inflight_flushes` permit, before any store call (issue #1739).
    /// Distinct from `abandoned_retry_exhausted`, which is a store failure.
    pub abandoned_queue_deadline: u64,
    /// Flushes abandoned without a PUT because their permit was granted past
    /// `end(pinned hour) + max_flush_lifetime` (ADR-2708 D3).
    pub abandoned_hour_bound: u64,
    /// Buffers dropped because their provisioning view stayed untrusted for
    /// `max_flush_lifetime` with no provisioning read succeeding, and then a
    /// read issued after the hold was spent failed, or `max_flush_lifetime`
    /// more passed with no read confirming the view, or a teardown drain did
    /// not confirm it (issue #4363).
    pub abandoned_stale_provisioning: u64,
    pub abandoned_input_rejected: u64,
    /// Flushes whose ADR-1702 write gate encode returned no result (the job
    /// panicked or was cancelled), answered `ShardUnavailable`. Not an
    /// `abandoned_*` cause, and not a shard death.
    pub flush_gate_faults: u64,
    pub buffered_bytes_total: u64,
    pub buffered_items_total: u64,
    pub acks_ok: u64,
    pub acks_err: u64,
    pub collisions: Option<u64>,
    pub shard_deaths: u64,
    /// Shards condemned and no longer accepting writes (issue #1299). Carried
    /// unconditionally, not as an `Option`: all three pipelines condemn and all
    /// three feed readiness, so the family renders a sample for every signal.
    /// The threshold differs by signal, not the presence of the counter: the
    /// metrics router condemns on the death that exhausts a shard's respawn
    /// budget, the log and span routers on the first shard-actor death
    /// (issue #1691).
    pub shards_condemned: u64,
    /// Multi-shard Strict writes that committed on at least one shard and
    /// then failed on a sibling: partial multi-shard commits, reported to the
    /// client as a retryable error carrying the durable tokens.
    pub partial_writes: u64,
    /// Flushes failed closed because the router's cached provisioning view for
    /// the tenant was older than the refresh interval `C` (ADR-0052 section 3),
    /// plus buffers whose flush stayed closed at flush open because the view
    /// was past its trust horizon, counted once per buffer per episode.
    pub stale_provisioning_flushes: u64,
    /// Flushes handed back instead of written, for either [`HandBackReason`]:
    /// a shard index outside the read-side scan set of their ingest hour,
    /// handed to the tenant's current shard generation, or an index inside it
    /// in an hour another generation owns alone, handed to the owning
    /// generation's shards. Not rendered on its own: each reason series reads
    /// its own field below.
    pub rerouted_flushes: u64,
    /// Hand-backs for [`HandBackReason::RetiredIndex`], from their own
    /// counter.
    pub rerouted_flushes_retired_index: u64,
    /// Hand-backs for [`HandBackReason::GenerationMismatch`], from their own
    /// counter.
    pub rerouted_flushes_generation_mismatch: u64,
    /// Hand-back episodes that kept rows in the source buffer for a later
    /// flush to retry: a retired-index target dead, condemned or closed, or a
    /// generation-mismatch target's mailbox full.
    pub hand_back_failures: u64,
    /// Buffers written in place under their own shard index in an hour another
    /// shard generation owns alone, after a generation-mismatch hand-back
    /// could not deliver.
    pub generation_mismatch_written_in_place: u64,
    /// Teardown flushes written in place under a shard index readers do not
    /// scan for their ingest hour.
    pub teardown_unscanned_writes: u64,
    /// Write-side POSTINGS counters (ADR-0049). `Some` only for the
    /// log pipeline; `None` for metrics and spans, which build no POSTINGS
    /// section, so the postings family renders no sample for them.
    pub postings: Option<PostingsCounters>,
    /// Metric metadata sink counters (ADR-0085 decision 1). `Some` only for
    /// the metrics pipeline: the sink and its record are metrics-only
    /// concepts, so logs and spans render no sample for this family, the
    /// same structural-absence convention `collisions` and `postings` use.
    pub metadata_sink: Option<MetadataSinkCounters>,
    /// Exemplar admission counters. `Some` only for the metrics pipeline:
    /// exemplars ride on metric points, so logs and spans render no sample
    /// for this family rather than a zero that would read as "the cap never
    /// engaged".
    pub exemplars: Option<ExemplarCounters>,
    /// Flushes routed on a last-known-good provisioning view inside the bounded
    /// grace window rather than failed closed (ADR-0052). Carried for every
    /// signal, the same as `stale_provisioning_flushes`: the metrics, logs, and
    /// spans ingest snapshots all expose it, and the two form the
    /// degraded-vs-failed pair for a stale provisioning view.
    pub grace_extended_stale_flushes: u64,
    /// Failed provisioning-record reads the router path issued (issue #3653),
    /// whose GET failed. Carried for every signal.
    pub provisioning_read_failures_store: u64,
    /// Failed provisioning-record reads whose record did not decode or failed
    /// its checked read. Carried for every signal.
    pub provisioning_read_failures_decode: u64,
    /// The metrics-pipeline-only adaptive-delay age-trigger counter ADR-0067
    /// added. `Some` only for the metrics pipeline; the log and span ingest
    /// snapshots expose no such figure, so logs and spans render no sample
    /// for this family, the same structural-absence convention `exemplars`
    /// uses.
    pub adaptive_flushes: Option<AdaptiveFlushCounters>,
    /// Flush tasks spawned but not yet acked, summed across shards at
    /// snapshot time (ADR-0067 decision 2 pipelining). A gauge, carried for
    /// every signal: unlike `adaptive_flushes` this is not metrics-only, so
    /// it is a flat field rather than `Option`-gated, and a logs- or
    /// spans-only process still renders a real (possibly zero) sample.
    pub in_flight_flushes_total: u64,
    /// Total nanoseconds every flush on this pipeline has spent waiting for a
    /// `max_inflight_flushes` permit (issue #865), summed across shards.
    /// Carried for every signal for the same reason `in_flight_flushes_total`
    /// is: it stays at zero unless a shard is actually asked for a second
    /// concurrent flush.
    pub flush_permit_wait_ns_total: u64,
    /// Flush tasks spawned and not yet reaped, summed across shards at
    /// snapshot time: the queue depth `--max-queued-flushes` caps per shard
    /// (issue #1740). A gauge, carried for every signal because the cap runs
    /// in all three ingest pipelines. It can read above
    /// `shard_count * max-queued-flushes`: a buffer over its memory backstop
    /// spawns past the cap, which is what `flush_trigger_deferred_total`
    /// staying flat under a rising depth distinguishes.
    pub flushes_queued_total: u64,
    /// Size and age flush triggers refused because their shard was already at
    /// `--max-queued-flushes`, summed across shards (issue #1740). Cumulative,
    /// and carried for every signal for the same reason
    /// `flushes_queued_total` is. A refusal is a deferral: the buffer rides
    /// back untouched and the next tick re-fires, so a rise means flush
    /// latency slipped past `--max-flush-delay`, not that anything was shed.
    pub flush_trigger_deferred_total: u64,
    /// Writes refused because a shard they route to had a flush deferred for
    /// the whole flush deferral cap, by the router before enqueue or by the
    /// shard on a strict append. Cumulative, carried for every signal.
    pub deferral_cap_refused_total: u64,
    /// Tenants a `DrainIntent::Teardown` flush left with buffered rows still
    /// unflushed, summed across shards (issue #1742). Those rows were already
    /// acknowledged in buffered mode (docs/consistency-model.md), so a
    /// nonzero count is data loss, not backpressure. Carried for every
    /// signal for the same reason `flushes_queued_total` is: all three
    /// pipelines run the same teardown path.
    pub flush_all_residue_tenants: u64,
    /// Flushes refused because the raw flush-open reading lagged the store's
    /// observed clock beyond the clock-skew allowance (ADR-1685). Carried for
    /// every signal: all three shard actors run the lag check.
    pub clock_lag_refused: u64,
    /// Flush-open attempts made before any store-clock observation, so the
    /// ADR-1685 lag check did not run.
    pub clock_lag_unchecked: u64,
    /// Flush-open attempts a teardown drain made with the ADR-1685 lag check
    /// bypassed on a lagging reading.
    pub clock_lag_bypassed_at_shutdown: u64,
    /// Per-shard ingest-skew figures (issue #865, ADR-1692), one entry per
    /// shard with recorded activity; an idle shard is simply absent here and
    /// the renderer fills it with zeros. Empty for a pipeline whose router is
    /// not configured on this process, the same structural-absence
    /// convention `postings` uses.
    pub shard_skew: Vec<(u32, ravel_ingest::ShardSkewStats)>,
    /// This pipeline's router's configured default shard count
    /// (`shard_count()`, which is `IngestConfig::shard_count`, not any
    /// tenant's live generation), the upper bound the renderer zero-fills up
    /// to (ADR-1692 decision 4). A shard index in `shard_skew` at or above
    /// this count renders only once it has recorded activity: a tenant
    /// resharded above the default, or a retiring generation (ADR-0052).
    pub active_shard_count: u32,
    /// Flushes a `WriteMode::StrictArrival` write opened, in its handler when
    /// the tenant had no flush in flight on the shard or on the reap of the
    /// in-flight one (ADR-2793 decision 2).
    /// Carried for every signal, flat rather than `Option`-gated: all three
    /// shard actors support the trigger, so a process running under
    /// `--strict-flush-policy aged` with no client sending `strict-arrival`
    /// still renders a real zero rather than an absent sample.
    pub flushes_by_arrival: u64,
    /// Strict-arrival writes that found their tenant's flush already in
    /// flight on the shard and marked the buffer pending for the reap
    /// instead of opening a flush (ADR-2793 decision 2). Carried for every
    /// signal, the same as
    /// `flushes_by_arrival`.
    pub arrival_coalesced: u64,
    /// The flush-phase and strict-ack-phase latency histograms (issue #3533).
    /// `Some` only for logs, the one pipeline that records them; metrics and
    /// spans render no sample of either family.
    pub log_latency: Option<LogLatencySnapshot>,
    /// Lines a shard buffer refused at merge with no waiter to answer, by
    /// reason (ADR-5213 decision 6). `Some` only for logs, the one pipeline
    /// whose buffers merge rows and columnar pieces.
    pub lines_refused_without_waiter: Option<ravel_ingest::LinesRefusedSnapshot>,
    /// Merges of small columnar pieces a shard buffer made and refused
    /// (issue #5304). `Some` only for logs, the one pipeline whose buffers
    /// merge pieces.
    pub piece_merges: Option<ravel_ingest::PieceMergesSnapshot>,
}

/// Exemplar admission counters, mirroring
/// [`ravel_ingest::IngestMetricsSnapshot`]'s two `exemplars_*` fields. Grouped
/// in one struct for the same reason [`MetadataSinkCounters`] is: they are
/// always present or always absent together, which `Option<Self>` says once
/// instead of twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExemplarCounters {
    pub written_total: u64,
    pub dropped_total: u64,
}

/// The metrics-pipeline-only flush figure from ADR-0067, mirroring
/// [`ravel_ingest::IngestMetricsSnapshot`]'s `flushes_by_age_adaptive`. A
/// single-field struct rather than a flat field on
/// [`IngestPipelineSnapshot`] because it exists only on the metrics
/// pipeline, which `Option<Self>` says directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AdaptiveFlushCounters {
    /// Monotonic total: flushes opened because the tenant buffer aged past a
    /// per-(shard, tenant) threshold computed within the adaptive-delay
    /// corridor rather than the fixed `max_flush_delay` (ADR-0067 decision 3).
    pub flushes_by_age_adaptive: u64,
}

/// Metric metadata sink counters (ADR-0085 decision 1), mirroring
/// [`ravel_ingest::IngestMetricsSnapshot`]'s four `metadata_*` fields. A
/// separate struct rather than four more flat fields on
/// [`IngestPipelineSnapshot`] because they are always present or always
/// absent together (one sink, one set of counters), which `Option<Self>`
/// says once instead of four times.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MetadataSinkCounters {
    pub flush_gets_total: u64,
    pub flush_puts_total: u64,
    pub flush_dropped_total: u64,
    pub entries_dropped_total: u64,
}

/// The log pipeline's write-side POSTINGS counters, cumulative over flushed
/// objects (ADR-0049 decision 4). Rendered without any per-field
/// label, which the ADR-0044 allowlist forbids: `distinct_values_total` over
/// `indexed_fields_total` is the mean distinct-per-field, and `bytes_total`
/// over `objects` the mean section bytes per indexed object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PostingsCounters {
    pub objects: u64,
    pub bytes_total: u64,
    pub indexed_fields_total: u64,
    pub distinct_values_total: u64,
    pub capped_fields_total: u64,
    /// Dynamic-column budget counters (ADR-0100 decision 1). `used_total` and
    /// `overflowed_total` are cumulative over flushed objects;
    /// `used_max` is a running maximum of one object's used count, so an
    /// operator sees budget pressure before any object crosses the cap.
    pub dynamic_columns_used_total: u64,
    pub dynamic_columns_overflowed_total: u64,
    pub dynamic_columns_used_max: u64,
}

impl IngestPipelineSnapshot {
    pub fn from_metrics(snapshot: IngestMetricsSnapshot) -> Self {
        IngestPipelineSnapshot {
            signal: Signal::Metrics,
            flushes_by_size: snapshot.flushes_by_size,
            flushes_by_age: snapshot.flushes_by_age,
            flushes_by_age_floor: snapshot.flushes_by_age_floor,
            flushes_manual: snapshot.flushes_manual,
            put_retries: snapshot.put_retries,
            abandoned_retry_exhausted: snapshot.abandoned_retry_exhausted,
            abandoned_queue_deadline: snapshot.abandoned_queue_deadline,
            abandoned_hour_bound: snapshot.abandoned_hour_bound,
            abandoned_stale_provisioning: snapshot.abandoned_stale_provisioning,
            abandoned_input_rejected: snapshot.abandoned_input_rejected,
            flush_gate_faults: snapshot.flush_gate_faults,
            buffered_bytes_total: snapshot.buffered_bytes_total,
            buffered_items_total: snapshot.buffered_points_total,
            acks_ok: snapshot.acks_ok,
            acks_err: snapshot.acks_err,
            collisions: Some(snapshot.series_id_collisions),
            shard_deaths: snapshot.shard_deaths,
            shards_condemned: snapshot.shards_condemned,
            partial_writes: snapshot.partial_writes,
            stale_provisioning_flushes: snapshot.stale_provisioning_flushes,
            rerouted_flushes: snapshot.rerouted_flushes,
            rerouted_flushes_retired_index: snapshot.rerouted_flushes_retired_index,
            rerouted_flushes_generation_mismatch: snapshot.rerouted_flushes_generation_mismatch,
            hand_back_failures: snapshot.hand_back_failures,
            generation_mismatch_written_in_place: snapshot.generation_mismatch_written_in_place,
            teardown_unscanned_writes: snapshot.teardown_unscanned_writes,
            postings: None,
            metadata_sink: Some(MetadataSinkCounters {
                flush_gets_total: snapshot.metadata_flush_gets_total,
                flush_puts_total: snapshot.metadata_flush_puts_total,
                flush_dropped_total: snapshot.metadata_flush_dropped_total,
                entries_dropped_total: snapshot.metadata_entries_dropped_total,
            }),
            exemplars: Some(ExemplarCounters {
                written_total: snapshot.exemplars_written_total,
                dropped_total: snapshot.exemplars_dropped_total,
            }),
            grace_extended_stale_flushes: snapshot.grace_extended_stale_flushes,
            provisioning_read_failures_store: snapshot.provisioning_read_failures_store,
            provisioning_read_failures_decode: snapshot.provisioning_read_failures_decode,
            adaptive_flushes: Some(AdaptiveFlushCounters {
                flushes_by_age_adaptive: snapshot.flushes_by_age_adaptive,
            }),
            in_flight_flushes_total: snapshot.in_flight_flushes_total,
            flush_permit_wait_ns_total: snapshot.flush_permit_wait_ns_total,
            flushes_queued_total: snapshot.flushes_queued_total,
            flush_trigger_deferred_total: snapshot.flush_trigger_deferred_total,
            deferral_cap_refused_total: snapshot.deferral_cap_refused,
            flush_all_residue_tenants: snapshot.flush_all_residue_tenants,
            clock_lag_refused: snapshot.clock_lag_refused,
            clock_lag_unchecked: snapshot.clock_lag_unchecked,
            clock_lag_bypassed_at_shutdown: snapshot.clock_lag_bypassed_at_shutdown,
            shard_skew: Vec::new(),
            active_shard_count: 0,
            flushes_by_arrival: snapshot.flushes_by_arrival,
            arrival_coalesced: snapshot.arrival_coalesced,
            log_latency: None,
            lines_refused_without_waiter: None,
            piece_merges: None,
        }
    }

    pub fn from_log_metrics(snapshot: LogIngestMetricsSnapshot) -> Self {
        IngestPipelineSnapshot {
            signal: Signal::Logs,
            flushes_by_size: snapshot.flushes_by_size,
            flushes_by_age: snapshot.flushes_by_age,
            flushes_by_age_floor: snapshot.flushes_by_age_floor,
            flushes_manual: snapshot.flushes_manual,
            put_retries: snapshot.put_retries,
            abandoned_retry_exhausted: snapshot.abandoned_retry_exhausted,
            abandoned_queue_deadline: snapshot.abandoned_queue_deadline,
            abandoned_hour_bound: snapshot.abandoned_hour_bound,
            abandoned_stale_provisioning: snapshot.abandoned_stale_provisioning,
            abandoned_input_rejected: snapshot.abandoned_input_rejected,
            flush_gate_faults: snapshot.flush_gate_faults,
            buffered_bytes_total: snapshot.buffered_bytes_total,
            buffered_items_total: snapshot.buffered_records_total,
            acks_ok: snapshot.acks_ok,
            acks_err: snapshot.acks_err,
            collisions: Some(snapshot.stream_id_collisions),
            shard_deaths: snapshot.shard_deaths,
            shards_condemned: snapshot.shards_condemned,
            partial_writes: snapshot.partial_writes,
            stale_provisioning_flushes: snapshot.stale_provisioning_flushes,
            rerouted_flushes: snapshot.rerouted_flushes,
            rerouted_flushes_retired_index: snapshot.rerouted_flushes_retired_index,
            rerouted_flushes_generation_mismatch: snapshot.rerouted_flushes_generation_mismatch,
            hand_back_failures: snapshot.hand_back_failures,
            generation_mismatch_written_in_place: snapshot.generation_mismatch_written_in_place,
            teardown_unscanned_writes: snapshot.teardown_unscanned_writes,
            postings: Some(PostingsCounters {
                objects: snapshot.postings_objects,
                bytes_total: snapshot.postings_bytes_total,
                indexed_fields_total: snapshot.postings_indexed_fields_total,
                distinct_values_total: snapshot.postings_distinct_values_total,
                capped_fields_total: snapshot.postings_capped_fields_total,
                dynamic_columns_used_total: snapshot.dynamic_columns_used_total,
                dynamic_columns_overflowed_total: snapshot.dynamic_columns_overflowed_total,
                dynamic_columns_used_max: snapshot.dynamic_columns_used_max,
            }),
            metadata_sink: None,
            exemplars: None,
            grace_extended_stale_flushes: snapshot.grace_extended_stale_flushes,
            provisioning_read_failures_store: snapshot.provisioning_read_failures_store,
            provisioning_read_failures_decode: snapshot.provisioning_read_failures_decode,
            adaptive_flushes: None,
            in_flight_flushes_total: snapshot.in_flight_flushes_total,
            flush_permit_wait_ns_total: snapshot.flush_permit_wait_ns_total,
            flushes_queued_total: snapshot.flushes_queued_total,
            flush_trigger_deferred_total: snapshot.flush_trigger_deferred_total,
            deferral_cap_refused_total: snapshot.deferral_cap_refused,
            flush_all_residue_tenants: snapshot.flush_all_residue_tenants,
            clock_lag_refused: snapshot.clock_lag_refused,
            clock_lag_unchecked: snapshot.clock_lag_unchecked,
            clock_lag_bypassed_at_shutdown: snapshot.clock_lag_bypassed_at_shutdown,
            shard_skew: Vec::new(),
            active_shard_count: 0,
            flushes_by_arrival: snapshot.flushes_by_arrival,
            arrival_coalesced: snapshot.arrival_coalesced,
            log_latency: Some(snapshot.latency),
            lines_refused_without_waiter: Some(snapshot.lines_refused_without_waiter),
            piece_merges: Some(snapshot.piece_merges),
        }
    }

    pub fn from_span_metrics(snapshot: SpanIngestMetricsSnapshot) -> Self {
        IngestPipelineSnapshot {
            signal: Signal::Spans,
            flushes_by_size: snapshot.flushes_by_size,
            flushes_by_age: snapshot.flushes_by_age,
            flushes_by_age_floor: snapshot.flushes_by_age_floor,
            flushes_manual: snapshot.flushes_manual,
            put_retries: snapshot.put_retries,
            abandoned_retry_exhausted: snapshot.abandoned_retry_exhausted,
            abandoned_queue_deadline: snapshot.abandoned_queue_deadline,
            abandoned_hour_bound: snapshot.abandoned_hour_bound,
            abandoned_stale_provisioning: snapshot.abandoned_stale_provisioning,
            abandoned_input_rejected: snapshot.abandoned_input_rejected,
            flush_gate_faults: snapshot.flush_gate_faults,
            buffered_bytes_total: snapshot.buffered_bytes_total,
            buffered_items_total: snapshot.buffered_spans_total,
            acks_ok: snapshot.acks_ok,
            acks_err: snapshot.acks_err,
            collisions: None,
            shard_deaths: snapshot.shard_deaths,
            shards_condemned: snapshot.shards_condemned,
            partial_writes: snapshot.partial_writes,
            stale_provisioning_flushes: snapshot.stale_provisioning_flushes,
            rerouted_flushes: snapshot.rerouted_flushes,
            rerouted_flushes_retired_index: snapshot.rerouted_flushes_retired_index,
            rerouted_flushes_generation_mismatch: snapshot.rerouted_flushes_generation_mismatch,
            hand_back_failures: snapshot.hand_back_failures,
            generation_mismatch_written_in_place: snapshot.generation_mismatch_written_in_place,
            teardown_unscanned_writes: snapshot.teardown_unscanned_writes,
            postings: None,
            metadata_sink: None,
            exemplars: None,
            grace_extended_stale_flushes: snapshot.grace_extended_stale_flushes,
            provisioning_read_failures_store: snapshot.provisioning_read_failures_store,
            provisioning_read_failures_decode: snapshot.provisioning_read_failures_decode,
            adaptive_flushes: None,
            in_flight_flushes_total: snapshot.in_flight_flushes_total,
            flush_permit_wait_ns_total: snapshot.flush_permit_wait_ns_total,
            flushes_queued_total: snapshot.flushes_queued_total,
            flush_trigger_deferred_total: snapshot.flush_trigger_deferred_total,
            deferral_cap_refused_total: snapshot.deferral_cap_refused,
            flush_all_residue_tenants: snapshot.flush_all_residue_tenants,
            clock_lag_refused: snapshot.clock_lag_refused,
            clock_lag_unchecked: snapshot.clock_lag_unchecked,
            clock_lag_bypassed_at_shutdown: snapshot.clock_lag_bypassed_at_shutdown,
            shard_skew: Vec::new(),
            active_shard_count: 0,
            flushes_by_arrival: snapshot.flushes_by_arrival,
            arrival_coalesced: snapshot.arrival_coalesced,
            log_latency: None,
            lines_refused_without_waiter: None,
            piece_merges: None,
        }
    }
}

/// `ravel_ingest_log_piece_merges_total`,
/// `ravel_ingest_log_piece_merge_inputs_total` and
/// `ravel_ingest_log_piece_merges_refused_total` (issue #5304), one sample per
/// pipeline that merges pieces, the last one per
/// [`ravel_ingest::PieceMergeRefusal`], zeros included.
fn render_log_piece_merge_families(
    out: &mut String,
    mode: Mode,
    pipelines: &[IngestPipelineSnapshot],
) {
    let with_merges: Vec<_> = pipelines
        .iter()
        .filter_map(|pipeline| pipeline.piece_merges.map(|m| (pipeline.signal, m)))
        .collect();
    if with_merges.is_empty() {
        return;
    }
    const MERGES: &str = "ravel_ingest_log_piece_merges_total";
    write_header(
        out,
        MERGES,
        "Merges a log shard buffer made of a run of small columnar pieces that reached a \
         coalesce mark, by signal. Only runs of submitted pieces are counted: pieces handed back \
         between shards form runs of their own, which merge but are not counted.",
        "counter",
    );
    for (signal, merges) in &with_merges {
        write_sample(
            out,
            MERGES,
            &[Label::Mode(mode), Label::Signal(*signal)],
            merges.merges,
        );
    }
    const INPUTS: &str = "ravel_ingest_log_piece_merge_inputs_total";
    write_header(
        out,
        INPUTS,
        "Columnar pieces folded into the merges ravel_ingest_log_piece_merges_total counts, by \
         signal; the ratio of the two is pieces per merge.",
        "counter",
    );
    for (signal, merges) in &with_merges {
        write_sample(
            out,
            INPUTS,
            &[Label::Mode(mode), Label::Signal(*signal)],
            merges.inputs,
        );
    }
    const REFUSED: &str = "ravel_ingest_log_piece_merges_refused_total";
    write_header(
        out,
        REFUSED,
        "Runs of small columnar pieces that reached a coalesce mark and were left unmerged, by \
         signal and the rule that refused the merge: dictionary (a piece carries column \
         dictionaries), two_blobs (two pieces give one stream id different attribute blobs), \
         directory_bytes (the merged batch would hold more column directory and bitmap bytes \
         than the pieces) or copy_cost (the merge would copy more rows and cells per removed \
         column instance than the copy budget). A run that never reaches a mark is not counted, \
         nor a run refused only for malformed input. Only runs of submitted pieces are counted: \
         pieces handed back between shards form runs of their own, which merge but are not \
         counted.",
        "counter",
    );
    for (signal, merges) in &with_merges {
        for reason in ravel_ingest::PieceMergeRefusal::ALL {
            write_sample(
                out,
                REFUSED,
                &[
                    Label::Mode(mode),
                    Label::Signal(*signal),
                    Label::PieceMergeRefusal(reason),
                ],
                merges.refused(reason),
            );
        }
    }
}

/// Every [`HandBackReason`], in render order. [`rerouted_flushes_for`] has no
/// wildcard arm, so a new variant fails to compile there until it gets a
/// series; list it here in the same change.
const HAND_BACK_REASONS: [HandBackReason; 2] = [
    HandBackReason::RetiredIndex,
    HandBackReason::GenerationMismatch,
];

/// The `ravel_ingest_rerouted_flushes_total` value for one reason, read from
/// that reason's own counter. Each is a counter on its own, never a
/// difference of two, so no series can read lower than the scrape before.
fn rerouted_flushes_for(pipeline: &IngestPipelineSnapshot, reason: HandBackReason) -> u64 {
    match reason {
        HandBackReason::RetiredIndex => pipeline.rerouted_flushes_retired_index,
        HandBackReason::GenerationMismatch => pipeline.rerouted_flushes_generation_mismatch,
    }
}

fn render_ingest_family(out: &mut String, mode: Mode, pipelines: &[IngestPipelineSnapshot]) {
    fn labels(mode: Mode, signal: Signal) -> [Label; 2] {
        [Label::Mode(mode), Label::Signal(signal)]
    }

    write_header(
        out,
        "ravel_ingest_flushes_by_size_total",
        "Flushes opened because the tenant buffer reached target_bytes, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_flushes_by_size_total",
            &labels(mode, pipeline.signal),
            pipeline.flushes_by_size,
        );
    }

    write_header(
        out,
        "ravel_ingest_flushes_by_age_total",
        "Flushes opened because the tenant buffer aged past max_flush_delay, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_flushes_by_age_total",
            &labels(mode, pipeline.signal),
            pipeline.flushes_by_age,
        );
    }

    // ADR-1737 decision 6: the sub-floor hold gets its own counter beside the
    // two age families, so an operator can see the floor holding buffers and
    // size the buffered-mode loss window they accepted by setting it. An
    // unconditional family, unlike the adaptive one below: all three actors
    // read the floor, so a logs- or spans-only process renders it too.
    write_header(
        out,
        "ravel_ingest_flushes_by_age_floor_total",
        "Flushes opened because the tenant buffer aged past the sub-floor hold, which a buffer \
         under --idle-flush-byte-floor waits for instead of max_flush_delay_idle, by signal. \
         Zero unless that flag is set; a rise means the floor is holding buffers, and those \
         buffers carry a buffered-mode loss window of up to max_flush_lifetime.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_flushes_by_age_floor_total",
            &labels(mode, pipeline.signal),
            pipeline.flushes_by_age_floor,
        );
    }

    // ADR-2793 decision 3: the arrival trigger, selectable by
    // --strict-flush-policy or the x-ravel-ingest-mode header. Unconditional,
    // the same as the floor family above: all three shard actors support the
    // trigger, so a process that never selects it still renders a real zero.
    write_header(
        out,
        "ravel_ingest_flushes_by_arrival_total",
        "Flushes a strict-arrival write opened, on arrival or when the tenant's \
         in-flight flush on the shard was reaped, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_flushes_by_arrival_total",
            &labels(mode, pipeline.signal),
            pipeline.flushes_by_arrival,
        );
    }

    write_header(
        out,
        "ravel_ingest_arrival_coalesced_total",
        "Strict-arrival writes that found the tenant's flush already in flight on the \
         shard and waited for its reap instead of opening one, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_arrival_coalesced_total",
            &labels(mode, pipeline.signal),
            pipeline.arrival_coalesced,
        );
    }

    write_header(
        out,
        "ravel_ingest_flushes_manual_total",
        "Flushes opened by an explicit, shutdown, or drop-path drain, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_flushes_manual_total",
            &labels(mode, pipeline.signal),
            pipeline.flushes_manual,
        );
    }

    write_header(
        out,
        "ravel_ingest_put_retries_total",
        "Retried PUT attempts on the data-object or commit-record path, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_put_retries_total",
            &labels(mode, pipeline.signal),
            pipeline.put_retries,
        );
    }

    write_header(
        out,
        "ravel_ingest_abandoned_retry_exhausted_total",
        "Flushes abandoned by retry-budget or lifetime exhaustion during their \
         own store calls, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_abandoned_retry_exhausted_total",
            &labels(mode, pipeline.signal),
            pipeline.abandoned_retry_exhausted,
        );
    }

    write_header(
        out,
        "ravel_ingest_abandoned_queue_deadline_total",
        "Flushes abandoned by their flush-open deadline while queued for a \
         permit or waiting on the write gate, before any store call, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_abandoned_queue_deadline_total",
            &labels(mode, pipeline.signal),
            pipeline.abandoned_queue_deadline,
        );
    }

    write_header(
        out,
        "ravel_ingest_abandoned_hour_bound_total",
        "Flushes abandoned without a PUT because their permit was granted past \
         the pinned hour's end plus the flush lifetime, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_abandoned_hour_bound_total",
            &labels(mode, pipeline.signal),
            pipeline.abandoned_hour_bound,
        );
    }

    write_header(
        out,
        "ravel_ingest_abandoned_stale_provisioning_total",
        "Buffers dropped unwritten because their flush stayed closed on a shard-generation \
         view the router cannot trust for the flush lifetime with no provisioning read \
         succeeding, and then a read issued after the hold was spent failed, or \
         max_flush_lifetime more passed with no read confirming the view, or a teardown \
         drain did not confirm it, by signal. Strict writers were answered 503 and their \
         bytes refunded; buffered-mode rows in them are lost.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_abandoned_stale_provisioning_total",
            &labels(mode, pipeline.signal),
            pipeline.abandoned_stale_provisioning,
        );
    }

    write_header(
        out,
        "ravel_ingest_abandoned_input_rejected_total",
        "Flushes abandoned because the input could not build a durable object, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_abandoned_input_rejected_total",
            &labels(mode, pipeline.signal),
            pipeline.abandoned_input_rejected,
        );
    }

    write_header(
        out,
        "ravel_ingest_flush_gate_faults_total",
        "Flushes whose write gate encode panicked or was cancelled, failing \
         their writes retryably with nothing stored, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_flush_gate_faults_total",
            &labels(mode, pipeline.signal),
            pipeline.flush_gate_faults,
        );
    }

    write_header(
        out,
        "ravel_ingest_buffered_bytes_total",
        "Bytes admitted into shard buffers at enqueue time, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_buffered_bytes_total",
            &labels(mode, pipeline.signal),
            pipeline.buffered_bytes_total,
        );
    }

    write_header(
        out,
        "ravel_ingest_buffered_items_total",
        "Samples, records, or spans admitted into shard buffers, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_buffered_items_total",
            &labels(mode, pipeline.signal),
            pipeline.buffered_items_total,
        );
    }

    write_header(
        out,
        "ravel_ingest_acks_ok_total",
        "Strict-mode waiters acked with a commit token, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_acks_ok_total",
            &labels(mode, pipeline.signal),
            pipeline.acks_ok,
        );
    }

    write_header(
        out,
        "ravel_ingest_acks_err_total",
        "Strict-mode waiters acked with a write error, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_acks_err_total",
            &labels(mode, pipeline.signal),
            pipeline.acks_err,
        );
    }

    let with_collisions: Vec<_> = pipelines
        .iter()
        .filter(|pipeline| pipeline.collisions.is_some())
        .collect();
    if !with_collisions.is_empty() {
        write_header(
            out,
            "ravel_ingest_collisions_total",
            "Batches rejected for a series or stream identity collision, by signal.",
            "counter",
        );
        for pipeline in with_collisions {
            write_sample(
                out,
                "ravel_ingest_collisions_total",
                &labels(mode, pipeline.signal),
                pipeline.collisions.unwrap_or_default(),
            );
        }
    }

    let with_lines_refused: Vec<_> = pipelines
        .iter()
        .filter_map(|pipeline| {
            pipeline
                .lines_refused_without_waiter
                .map(|refused| (pipeline.signal, refused))
        })
        .collect();
    if !with_lines_refused.is_empty() {
        const NAME: &str = "ravel_ingest_lines_refused_without_waiter_total";
        write_header(
            out,
            NAME,
            "Log lines a shard buffer refused at merge with no waiting request to answer (a \
             buffered-mode write, or records another shard handed back), by signal and reason: \
             stream_collision_within_rows, stream_collision_across_shapes or conversion_limit \
             (ADR-5213 decision 6). Those lines are dropped. A strict write refused the same \
             way is answered with the error and not counted here.",
            "counter",
        );
        for (signal, refused) in with_lines_refused {
            for reason in ravel_ingest::LinesRefusedReason::ALL {
                write_sample(
                    out,
                    NAME,
                    &[
                        Label::Mode(mode),
                        Label::Signal(signal),
                        Label::LinesRefusedReason(reason),
                    ],
                    refused.get(reason),
                );
            }
        }
    }

    render_log_piece_merge_families(out, mode, pipelines);

    write_header(
        out,
        "ravel_ingest_shard_deaths_total",
        "Shard-actor deaths observed by the router (issue #1299), by signal. The metrics router \
         respawns, so its figure counts each respawned incarnation and can exceed the shard \
         count; the log and span routers never respawn, so their deaths are counted once per \
         shard per live generation and each one also condemns that shard (issue #1691).",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_shard_deaths_total",
            &labels(mode, pipeline.signal),
            pipeline.shard_deaths,
        );
    }

    // Rendered for every signal: all three pipelines condemn. The condemnation
    // threshold differs by signal: the metrics router respawns a shard up to
    // its budget and condemns only on the death that exhausts it, while the log
    // and span routers do not respawn and condemn on the first shard death.
    write_header(
        out,
        "ravel_ingest_shards_condemned_total",
        "Shards condemned and no longer accepting writes (issue #1299), counted at most once \
         per shard per live generation (bounded by live_generations * shard_count under \
         resharding, not shard_count); the metrics router condemns after exhausting a shard's \
         respawn budget, logs and spans on the first shard death; any nonzero value makes the \
         process report /readyz 503, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_shards_condemned_total",
            &labels(mode, pipeline.signal),
            pipeline.shards_condemned,
        );
    }

    write_header(
        out,
        "ravel_ingest_partial_writes_total",
        "Multi-shard Strict writes that committed on some shards and failed on a sibling, by signal.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_partial_writes_total",
            &labels(mode, pipeline.signal),
            pipeline.partial_writes,
        );
    }

    write_header(
        out,
        "ravel_ingest_stale_provisioning_flushes_total",
        "Refusals on a shard-generation view the router cannot trust, by signal, counting two \
         cases: a write whose cached view was older than the refresh interval C, whose re-read \
         failed and that the grace window could not cover (ADR-0052 section 3), once per refused \
         write; and a buffer whose flush stays closed at flush open because its view is missing \
         or past its trust horizon, once per buffer until a re-read confirms the view.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_stale_provisioning_flushes_total",
            &labels(mode, pipeline.signal),
            pipeline.stale_provisioning_flushes,
        );
    }

    write_header(
        out,
        "ravel_ingest_grace_extended_stale_flushes_total",
        "Flushes routed on a last-known-good provisioning view inside the bounded grace window \
         because the provisioning re-read could not complete but the cached view's validity \
         horizon had not been crossed (ADR-0052), by signal. Degraded rather than failed, and \
         distinct from ravel_ingest_stale_provisioning_flushes_total, which counts a flush that \
         failed closed: a sustained rise means the store is slow and this router is \
         degraded-but-available.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_grace_extended_stale_flushes_total",
            &labels(mode, pipeline.signal),
            pipeline.grace_extended_stale_flushes,
        );
    }

    write_header(
        out,
        "ravel_ingest_provisioning_read_failures_total",
        "Provisioning-record reads issued by the ingest router that failed, by signal and \
         cause: store (the GET failed) or decode (the record did not decode or failed its \
         checked read). Counts reads, not refused writes: after a failed read the router \
         issues no read for that tenant until its backoff window (1 s, doubling to 30 s) \
         passes, so refused writes outnumber reads, and \
         ravel_ingest_stale_provisioning_flushes_total counts those.",
        "counter",
    );
    for pipeline in pipelines {
        for (cause, value) in [
            (
                ProvisioningReadCause::Store,
                pipeline.provisioning_read_failures_store,
            ),
            (
                ProvisioningReadCause::Decode,
                pipeline.provisioning_read_failures_decode,
            ),
        ] {
            write_sample(
                out,
                "ravel_ingest_provisioning_read_failures_total",
                &[
                    Label::Mode(mode),
                    Label::Signal(pipeline.signal),
                    Label::ProvisioningReadCause(cause),
                ],
                value,
            );
        }
    }

    write_header(
        out,
        "ravel_ingest_rerouted_flushes_total",
        "Flushes that handed their rows to other shards instead of writing them, by signal and \
         reason, counted once per flush attempt that delivered rows to at least one target, \
         under exactly one reason. reason=\"retired_index\": the flush would have written under \
         a shard index outside the read-side scan set of the ingest hour it pinned, and the \
         rows went to the tenant's current shard generation. reason=\"generation_mismatch\": \
         the index is inside the scan set, but another shard generation, routing at another \
         shard count, owns that hour alone, and the rows went to the owning generation's \
         shards.",
        "counter",
    );
    for pipeline in pipelines {
        for reason in HAND_BACK_REASONS {
            write_sample(
                out,
                "ravel_ingest_rerouted_flushes_total",
                &[
                    Label::Mode(mode),
                    Label::Signal(pipeline.signal),
                    Label::HandBackReason(reason),
                ],
                rerouted_flushes_for(pipeline, reason),
            );
        }
    }

    write_header(
        out,
        "ravel_ingest_hand_back_failures_total",
        "Hand-backs that kept their rows in the source shard's buffer for a later flush to \
         retry, by signal, counted once per buffer until a hand-back from it delivers: a \
         retired-index hand-back whose target shard was dead, condemned or closed, and a \
         generation-mismatch hand-back whose target's mailbox was full. A generation-mismatch \
         buffer is retried only until the flush deferral cap, or until a drain or a teardown \
         flushes it, and is then written in place; a generation-mismatch hand-back whose \
         target is dead, condemned or closed is not counted here and is written in place at \
         once. Both in-place writes count on \
         ravel_ingest_generation_mismatch_in_place_writes_total. A log or span target stays \
         condemned until restart, so a retired-index rise there means rows waiting for the \
         shutdown drain.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_hand_back_failures_total",
            &labels(mode, pipeline.signal),
            pipeline.hand_back_failures,
        );
    }

    write_header(
        out,
        "ravel_ingest_generation_mismatch_in_place_writes_total",
        "Buffers written under their own shard index in an ingest hour another shard generation \
         owns alone, because a generation-mismatch hand-back could not deliver, by signal. \
         Readers find the rows, but that hour stays eligible for distributed pushdown with a \
         series at two shard indices, so a distributed aggregate over it can differ from the \
         single-node answer, and objects are immutable, so it stays that way. Alert on any \
         increase.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_generation_mismatch_in_place_writes_total",
            &labels(mode, pipeline.signal),
            pipeline.generation_mismatch_written_in_place,
        );
    }

    write_header(
        out,
        "ravel_ingest_teardown_unscanned_writes_total",
        "Flushes a shutdown or channel-close drain wrote in place under a shard index readers do \
         not scan for their ingest hour, because no live target shard could take the rows, by \
         signal. Those rows are stored and returned by no query.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_teardown_unscanned_writes_total",
            &labels(mode, pipeline.signal),
            pipeline.teardown_unscanned_writes,
        );
    }

    // Metric metadata sink counters (ADR-0085 decision 1): only the metrics
    // pipeline builds this record, so `metadata_sink` is `Some` only there
    // (same structural-absence convention as `collisions` above), and the
    // family is empty in a logs- or spans-only process.
    let with_metadata_sink: Vec<_> = pipelines
        .iter()
        .filter_map(|pipeline| pipeline.metadata_sink.map(|counters| (pipeline, counters)))
        .collect();
    if !with_metadata_sink.is_empty() {
        write_header(
            out,
            "ravel_ingest_metadata_flush_gets_total",
            "Metric metadata record GETs issued by the flush window (ADR-0085 decision 1), by \
             signal.",
            "counter",
        );
        for (pipeline, counters) in &with_metadata_sink {
            write_sample(
                out,
                "ravel_ingest_metadata_flush_gets_total",
                &labels(mode, pipeline.signal),
                counters.flush_gets_total,
            );
        }

        write_header(
            out,
            "ravel_ingest_metadata_flush_puts_total",
            "Metric metadata record CAS PUTs attempted by the flush window (ADR-0085 decision \
             1), by signal. Counts attempts, so a conflicted-and-retried write counts more than \
             once.",
            "counter",
        );
        for (pipeline, counters) in &with_metadata_sink {
            write_sample(
                out,
                "ravel_ingest_metadata_flush_puts_total",
                &labels(mode, pipeline.signal),
                counters.flush_puts_total,
            );
        }

        write_header(
            out,
            "ravel_ingest_metadata_flush_dropped_total",
            "Flush windows whose metric metadata update was dropped: CAS retries exhausted, or \
             a read/write failure against the record (ADR-0085 decision 1), by signal. Never \
             fatal to an ingest request.",
            "counter",
        );
        for (pipeline, counters) in &with_metadata_sink {
            write_sample(
                out,
                "ravel_ingest_metadata_flush_dropped_total",
                &labels(mode, pipeline.signal),
                counters.flush_dropped_total,
            );
        }

        write_header(
            out,
            "ravel_ingest_metadata_entries_dropped_total",
            "Metric family names not stored in a tenant's metadata record because it was \
             already at the per-tenant entry cap (ADR-0085 decision 1), by signal. The points \
             themselves are still ingested and queryable.",
            "counter",
        );
        for (pipeline, counters) in &with_metadata_sink {
            write_sample(
                out,
                "ravel_ingest_metadata_entries_dropped_total",
                &labels(mode, pipeline.signal),
                counters.entries_dropped_total,
            );
        }
    }

    // Exemplars ride on metric points, so only the metrics pipeline sets
    // `exemplars` and the family is empty in a logs- or spans-only process.
    let with_exemplars: Vec<_> = pipelines
        .iter()
        .filter_map(|pipeline| pipeline.exemplars.map(|counters| (pipeline, counters)))
        .collect();
    if !with_exemplars.is_empty() {
        write_header(
            out,
            "ravel_ingest_exemplars_written_total",
            "Exemplars stored on flushed objects, by signal.",
            "counter",
        );
        for (pipeline, counters) in &with_exemplars {
            write_sample(
                out,
                "ravel_ingest_exemplars_written_total",
                &labels(mode, pipeline.signal),
                counters.written_total,
            );
        }

        write_header(
            out,
            "ravel_ingest_exemplars_dropped_total",
            "Exemplars discarded by the per-series admission cap, by signal. A rising figure \
             says the cap is engaging; the points themselves are still ingested.",
            "counter",
        );
        for (pipeline, counters) in &with_exemplars {
            write_sample(
                out,
                "ravel_ingest_exemplars_dropped_total",
                &labels(mode, pipeline.signal),
                counters.dropped_total,
            );
        }
    }

    // The adaptive-delay age trigger is metrics-pipeline-only (ADR-0067), so
    // `adaptive_flushes` is `Some` only there (the same structural-absence
    // convention as `exemplars` above), and the family is empty in a logs- or
    // spans-only process.
    let with_adaptive: Vec<_> = pipelines
        .iter()
        .filter_map(|pipeline| {
            pipeline
                .adaptive_flushes
                .map(|counters| (pipeline, counters))
        })
        .collect();
    if !with_adaptive.is_empty() {
        write_header(
            out,
            "ravel_ingest_flushes_by_age_adaptive_total",
            "Flushes opened because the tenant buffer aged past a per-(shard, tenant) threshold \
             computed within the adaptive-delay corridor rather than the fixed max_flush_delay \
             (ADR-0067 decision 3), by signal. Zero unless adaptive delay is enabled; a rise \
             means the corridor, not the fixed delay, is driving age flushes.",
            "counter",
        );
        for (pipeline, counters) in &with_adaptive {
            write_sample(
                out,
                "ravel_ingest_flushes_by_age_adaptive_total",
                &labels(mode, pipeline.signal),
                counters.flushes_by_age_adaptive,
            );
        }
    }

    // Unlike the adaptive-delay age trigger above, the in-flight-flush gauge
    // (ADR-0067 decision 2 pipelining) is not metrics-only: every pipeline's
    // permit-wait acquire runs off-actor (ADR-1642), so it is a flat field on
    // every signal's snapshot rather than `Option`-gated, and this family
    // renders a real sample for a logs- or spans-only process too.
    write_header(
        out,
        "ravel_ingest_in_flight_flushes",
        "Flush tasks spawned but not yet acked, summed across shards at scrape time \
         (ADR-0067 decision 2 pipelining), by signal. A gauge: it rises as flushes start and \
         falls as they finish, so a sustained high value means flushes are not keeping up \
         with the load.",
        "gauge",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_in_flight_flushes",
            &labels(mode, pipeline.signal),
            pipeline.in_flight_flushes_total,
        );
    }

    // Flush permit wait (issue #865): the same off-actor acquire the
    // in-flight gauge above measures, timed on the injected clock. Carried
    // for every signal for the same reason.
    write_header(
        out,
        "ravel_ingest_flush_permit_wait_seconds_total",
        "Total seconds every flush on this pipeline has spent waiting for a \
         max_inflight_flushes permit (issue #865), summed across shards, by signal. Zero unless \
         a shard is actually asked for a second concurrent flush; a rise means \
         max_inflight_flushes is the binding window.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample_f64(
            out,
            "ravel_ingest_flush_permit_wait_seconds_total",
            &labels(mode, pipeline.signal),
            pipeline.flush_permit_wait_ns_total as f64 / 1_000_000_000.0,
        );
    }

    // The queued-flush cap (issue #1740) and the refusals it produces. Both run
    // in all three pipelines, so both are flat fields rather than
    // `Option`-gated, the same as the two flush families above. The pair is
    // read together: `--max-queued-flushes`' help sends an operator to the
    // deferred counter, and the depth gauge is what says whether a flat
    // counter means a healthy queue or the backstop exemption spawning past
    // the cap.
    write_header(
        out,
        "ravel_ingest_queued_flushes",
        "Flush tasks spawned and not yet reaped, summed across shards at scrape time, by \
         signal: the per-shard queue --max-queued-flushes caps (issue #1740). A gauge. It can \
         exceed shard_count times the cap, because a tenant buffer over its memory backstop \
         spawns whatever the queue depth; that case is this gauge rising while \
         ravel_ingest_flush_trigger_deferred_total stays flat.",
        "gauge",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_queued_flushes",
            &labels(mode, pipeline.signal),
            pipeline.flushes_queued_total,
        );
    }

    write_header(
        out,
        "ravel_ingest_flush_trigger_deferred_total",
        "Size and age flush triggers refused because their shard was already holding \
         --max-queued-flushes spawned flush tasks (issue #1740) or their tenant already held \
         its --max-inflight-flushes-per-tenant share (ADR-2708 D3), summed across shards, by \
         signal. A refusal is a deferral, not a shed: the buffer rides back untouched and the \
         next tick re-fires once a flush has been reaped, so a rise means flush latency slipped \
         past --max-flush-delay and nothing was dropped.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_flush_trigger_deferred_total",
            &labels(mode, pipeline.signal),
            pipeline.flush_trigger_deferred_total,
        );
    }

    write_header(
        out,
        "ravel_ingest_deferral_cap_refused_total",
        "Writes refused with a retryable 429 / RESOURCE_EXHAUSTED because a shard they route \
         to had a flush deferred at --max-queued-flushes for the whole flush deferral cap, by \
         signal. Nothing of a refused write is buffered. A rise means a shard's flushes have \
         been stalled for most of the read-side slack, and the shard accepts again once they \
         open.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_deferral_cap_refused_total",
            &labels(mode, pipeline.signal),
            pipeline.deferral_cap_refused_total,
        );
    }

    write_header(
        out,
        "ravel_ingest_flush_all_residue_tenants_total",
        "Tenants a teardown drain (DrainIntent::Teardown) left with buffered rows still \
         unflushed, summed across shards, by signal (issue #1742). In buffered mode those rows \
         were already acknowledged (docs/consistency-model.md), so a nonzero count is data \
         loss, not backpressure. It counts TENANTS, and a residual buffer can also hold \
         strict-mode rows whose waiters were answered 503 and will retry, so the count is an \
         upper bound on tenants that lost acknowledged data. The same drain also logs an \
         ERROR per residual shard, \
         carrying that shard's tenant count. Cumulative across the process lifetime, so a \
         rise always means a new teardown lost rows, never that an old loss is still \
         outstanding.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_flush_all_residue_tenants_total",
            &labels(mode, pipeline.signal),
            pipeline.flush_all_residue_tenants,
        );
    }

    // ADR-1685: all three shard actors run the store-clock lag check, so the
    // three families render a sample for every signal.
    write_header(
        out,
        "ravel_ingest_clock_lag_refused_total",
        "Flushes refused because the writer's flush-open clock reading lagged the object \
         store's observed clock by more than the clock-skew allowance (ADR-1685), by signal. \
         The flush fails with a retryable error and its rows re-buffer; a rise means this \
         host's clock runs behind the store's and would publish into a sealed ingest hour: fix \
         the host clock.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_clock_lag_refused_total",
            &labels(mode, pipeline.signal),
            pipeline.clock_lag_refused,
        );
    }

    write_header(
        out,
        "ravel_ingest_clock_lag_unchecked_total",
        "Flush-open attempts that found no store-clock observation yet, so the ADR-1685 lag \
         check did not run and the flush proceeded unchecked, by signal. Cumulative: attempts \
         made before the first store response are expected, so the signal is a value still \
         growing past a process's first minute against a store that reports a clock.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_clock_lag_unchecked_total",
            &labels(mode, pipeline.signal),
            pipeline.clock_lag_unchecked,
        );
    }

    write_header(
        out,
        "ravel_ingest_clock_lag_bypassed_at_shutdown_total",
        "Flush-open attempts on a Shutdown or channel-close drain that found a lagging clock \
         reading and went on with the ADR-1685 lag check bypassed rather than strand \
         acknowledged buffered rows, by signal. Counts the bypass, not the publication. Those \
         rows may land in a sealed ingest hour, invisible to token-less reads until a catalog \
         HEAD rebuild.",
        "counter",
    );
    for pipeline in pipelines {
        write_sample(
            out,
            "ravel_ingest_clock_lag_bypassed_at_shutdown_total",
            &labels(mode, pipeline.signal),
            pipeline.clock_lag_bypassed_at_shutdown,
        );
    }

    render_logs_latency_families(out, mode, pipelines);
}

/// The logs strict-ack latency histograms (issue #3533): one series per phase
/// for every pipeline carrying `log_latency`, zero-count phases included, so
/// no series appears mid-run.
fn render_logs_latency_families(
    out: &mut String,
    mode: Mode,
    pipelines: &[IngestPipelineSnapshot],
) {
    write_header(
        out,
        "ravel_ingest_flush_phase_seconds",
        "Logs flush latency by phase, logs only, one observation per flush per phase reached, \
         on the injected clock. permit_wait: the wait for the tenant's flush share and the \
         shard's max_inflight_flushes permit. resolve: the tenant's indexed-field and layout \
         resolve. encode: the write gate encode, the CPU-gate wait and the RLOG encode together \
         (ravel_cpu_gate_wait_seconds pools every write-gate site, so it does not split this \
         phase). data_put: the \
         data object PUT, retries included. commit_build: the commit record build and its \
         declared-column stamps. commit_publish: the commit record publish, retries included. \
         total: from the flush task's spawn to the end of its ack fan-out, on every exit. A \
         step that fails still records; the steps after it do not.",
        "histogram",
    );
    for pipeline in pipelines {
        if let Some(latency) = &pipeline.log_latency {
            for phase in FlushPhase::ALL {
                write_phase_histogram(
                    out,
                    "ravel_ingest_flush_phase_seconds",
                    &[
                        Label::Mode(mode),
                        Label::Signal(pipeline.signal),
                        Label::FlushPhase(phase),
                    ],
                    latency.flush(phase),
                );
            }
        }
    }

    write_header(
        out,
        "ravel_ingest_strict_ack_seconds",
        "Logs strict-write acknowledgement latency by phase, logs only, on the injected clock. \
         queued: per strict waiter, from the shard actor taking its write to the spawn of the \
         flush that carries it. request: per strict request, from the router's submit to every \
         shard's ack received, or to the ack deadline. shard_skew: per strict request that \
         reached more than one shard, from the first shard ack received to the last.",
        "histogram",
    );
    for pipeline in pipelines {
        if let Some(latency) = &pipeline.log_latency {
            for phase in StrictAckPhase::ALL {
                write_phase_histogram(
                    out,
                    "ravel_ingest_strict_ack_seconds",
                    &[
                        Label::Mode(mode),
                        Label::Signal(pipeline.signal),
                        Label::StrictAckPhase(phase),
                    ],
                    latency.strict_ack(phase),
                );
            }
        }
    }
}

/// One histogram series on the fixed store latency bounds: a cumulative
/// `_bucket` per bound plus `+Inf`, `_sum` in seconds, and `_count` read from
/// the `+Inf` bucket so the two always agree.
fn write_phase_histogram(
    out: &mut String,
    name: &str,
    labels: &[Label],
    histogram: &LatencyHistogramSnapshot,
) {
    let cumulative = cumulative_buckets(&histogram.buckets);
    let bucket_name = format!("{name}_bucket");
    for (i, count) in cumulative.iter().enumerate() {
        write_histogram_bucket(out, &bucket_name, labels, &bucket_le(i), *count);
    }
    write_sample_f64(
        out,
        &format!("{name}_sum"),
        labels,
        histogram.sum_ns as f64 / 1_000_000_000.0,
    );
    write_sample(
        out,
        &format!("{name}_count"),
        labels,
        cumulative[LATENCY_BUCKET_COUNT - 1],
    );
}

/// Per-shard skew figures for one pipeline (ADR-1692 decision 4): every index
/// below the router's configured default shard count, in order, plus any index
/// at or above it that has recorded activity (a tenant resharded above the
/// default, or a retiring generation, ADR-0052). The accumulator is keyed by
/// shard index alone, so one index sums every generation's actor at it. A shard absent from `shard_skew` renders the zero
/// `ShardSkewStats::default()` rather than being omitted: an idle shard is
/// the finding this family exists to show.
fn shard_stats(pipeline: &IngestPipelineSnapshot) -> Vec<(u32, ravel_ingest::ShardSkewStats)> {
    let by_shard: HashMap<u32, ravel_ingest::ShardSkewStats> =
        pipeline.shard_skew.iter().copied().collect();
    let mut indices: Vec<u32> = (0..pipeline.active_shard_count).collect();
    for (shard, _) in &pipeline.shard_skew {
        if *shard >= pipeline.active_shard_count {
            indices.push(*shard);
        }
    }
    indices.sort_unstable();
    indices
        .into_iter()
        .map(|shard| (shard, by_shard.get(&shard).copied().unwrap_or_default()))
        .collect()
}

/// The per-shard ingest-skew family (ADR-1692): six samples per rendered
/// shard index, labelled `mode`, `signal`, `shard`, fed from each router's
/// `shard_skew_by_shard` and configured default shard count. No tenant and no operation
/// label ever joins `shard` on these samples (decision 1). An index at or
/// above `MAX_SHARD_COUNT` is refused by `Label::shard` rather than rendered;
/// `shard_stats` never produces one in practice, since the accumulator itself
/// is capped there, but the renderer stays defensive rather than trusting it.
fn render_ingest_shard_family(out: &mut String, mode: Mode, pipelines: &[IngestPipelineSnapshot]) {
    fn labels(mode: Mode, signal: Signal, shard: Label) -> [Label; 3] {
        [Label::Mode(mode), Label::Signal(signal), shard]
    }

    let per_pipeline: Vec<(Signal, Vec<(u32, ravel_ingest::ShardSkewStats)>)> = pipelines
        .iter()
        .map(|pipeline| (pipeline.signal, shard_stats(pipeline)))
        .collect();

    write_header(
        out,
        "ravel_ingest_shard_messages_enqueued_total",
        "Write messages the router sent into this shard index's channel, by signal and \
         shard (issue #865, ADR-1692). Shards 0 to the configured --shards count minus one \
         always render, idle ones at zero; a higher index renders once it has recorded \
         activity. One index sums every shard generation's actor at that index.",
        "counter",
    );
    for (signal, stats) in &per_pipeline {
        for (shard, s) in stats {
            let Some(label) = Label::shard(*shard) else {
                continue;
            };
            write_sample(
                out,
                "ravel_ingest_shard_messages_enqueued_total",
                &labels(mode, *signal, label),
                s.messages_enqueued,
            );
        }
    }

    write_header(
        out,
        "ravel_ingest_shard_messages_processed_total",
        "Write messages this shard's actor pulled off its channel and handled, by signal \
         and shard (issue #865, ADR-1692). messages_enqueued minus this, saturating at zero, \
         is the write messages still queued; flush and shutdown requests are not counted.",
        "counter",
    );
    for (signal, stats) in &per_pipeline {
        for (shard, s) in stats {
            let Some(label) = Label::shard(*shard) else {
                continue;
            };
            write_sample(
                out,
                "ravel_ingest_shard_messages_processed_total",
                &labels(mode, *signal, label),
                s.messages_processed,
            );
        }
    }

    write_header(
        out,
        "ravel_ingest_shard_queue_depth",
        "Write messages still queued for this shard index: messages_enqueued minus \
         messages_processed at scrape time, saturating at zero, by signal and shard (issue \
         #865, ADR-1692). Flush and shutdown requests in the channel are not counted. A \
         gauge.",
        "gauge",
    );
    for (signal, stats) in &per_pipeline {
        for (shard, s) in stats {
            let Some(label) = Label::shard(*shard) else {
                continue;
            };
            write_sample(
                out,
                "ravel_ingest_shard_queue_depth",
                &labels(mode, *signal, label),
                s.queue_depth,
            );
        }
    }

    write_header(
        out,
        "ravel_ingest_shard_on_actor_seconds_total",
        "Total seconds this shard's actor has spent handling write messages, excluding \
         both the flush-permit wait and the flush itself, by signal and shard (issue #865, \
         ADR-1692).",
        "counter",
    );
    for (signal, stats) in &per_pipeline {
        for (shard, s) in stats {
            let Some(label) = Label::shard(*shard) else {
                continue;
            };
            write_sample_f64(
                out,
                "ravel_ingest_shard_on_actor_seconds_total",
                &labels(mode, *signal, label),
                s.on_actor_ns as f64 / 1_000_000_000.0,
            );
        }
    }

    write_header(
        out,
        "ravel_ingest_shard_flush_permit_wait_seconds_total",
        "Total seconds flush tasks on this shard have spent waiting for a \
         max_inflight_flushes permit, by signal and shard (issue #865, ADR-1692). A sum \
         over concurrently waiting tasks, so it can exceed wall time (ADR-1642).",
        "counter",
    );
    for (signal, stats) in &per_pipeline {
        for (shard, s) in stats {
            let Some(label) = Label::shard(*shard) else {
                continue;
            };
            write_sample_f64(
                out,
                "ravel_ingest_shard_flush_permit_wait_seconds_total",
                &labels(mode, *signal, label),
                s.flush_permit_wait_ns as f64 / 1_000_000_000.0,
            );
        }
    }

    write_header(
        out,
        "ravel_ingest_shard_off_actor_seconds_total",
        "Total seconds this shard's flush tasks have spent flushing off the actor, by \
         signal and shard (issue #865, ADR-1692).",
        "counter",
    );
    for (signal, stats) in &per_pipeline {
        for (shard, s) in stats {
            let Some(label) = Label::shard(*shard) else {
                continue;
            };
            write_sample_f64(
                out,
                "ravel_ingest_shard_off_actor_seconds_total",
                &labels(mode, *signal, label),
                s.off_actor_ns as f64 / 1_000_000_000.0,
            );
        }
    }
}

/// Keyed log and span writes refused because an idempotency marker lookup
/// probe failed with a store error (issue #2462), read from the process-global
/// counters in [`crate::logs_ingest`], and the marker probe GETs those lookups
/// issued, read from [`ravel_ingest::idempotency_probe_gets`], and the keyed
/// writes refused because their marker was written by a newer build, read from
/// [`ravel_ingest::idempotency_newer_marker_refusals`]. Rendered only for the
/// logs and spans pipelines this process runs: metrics take no idempotency
/// key, so that sample is structurally absent, not zero.
fn render_idempotency_lookup_family(
    out: &mut String,
    mode: Mode,
    pipelines: &[IngestPipelineSnapshot],
) {
    const NAME: &str = "ravel_ingest_idempotency_lookup_failures_total";
    let signals: Vec<Signal> = pipelines
        .iter()
        .map(|pipeline| pipeline.signal)
        .filter(|signal| matches!(signal, Signal::Logs | Signal::Spans))
        .collect();
    if signals.is_empty() {
        return;
    }
    write_header(
        out,
        NAME,
        "Keyed log and span writes refused with a retryable 503 / UNAVAILABLE because their idempotency marker lookup failed, by signal: a GET of a marker key failed with a store error other than not-found, or the lookup was still running at half of the request's ack deadline, the share it may use. Each refusal also logs a WARN line naming the key and the store error, or the deadline.",
        "counter",
    );
    for &signal in &signals {
        write_sample(
            out,
            NAME,
            &[Label::Mode(mode), Label::Signal(signal)],
            crate::logs_ingest::idempotency_lookup_failures(signal),
        );
    }
    const PROBES: &str = "ravel_ingest_idempotency_probe_gets_total";
    write_header(
        out,
        PROBES,
        "Idempotency marker probe GETs issued by keyed log and span writes' marker lookups, by signal, hits and misses alike: a lookup that hits near the current hour costs 3, one that misses costs one per hour of the dedup window plus 2.",
        "counter",
    );
    for &signal in &signals {
        write_sample(
            out,
            PROBES,
            &[Label::Mode(mode), Label::Signal(signal)],
            ravel_ingest::idempotency_probe_gets(signal),
        );
    }
    const NEWER: &str = "ravel_ingest_idempotency_newer_marker_refusals_total";
    write_header(
        out,
        NEWER,
        "Keyed log and span writes refused with a retryable 503 / UNAVAILABLE because the newest idempotency marker found for the key was written by a newer build (marker version above the one this build reads), by signal. Not counted in ravel_ingest_idempotency_lookup_failures_total. None of the request's data is written.",
        "counter",
    );
    for &signal in &signals {
        write_sample(
            out,
            NEWER,
            &[Label::Mode(mode), Label::Signal(signal)],
            ravel_ingest::idempotency_newer_marker_refusals(signal),
        );
    }
}

/// The write-side POSTINGS counters (ADR-0049 decision 4): section
/// bytes and per-field distinct-value counts per indexed object, and the
/// cap-exceeded counter.
///
/// Only the pipelines that build POSTINGS (the log pipeline;
/// `IngestPipelineSnapshot::postings` is `Some`) render a sample, so the family
/// is empty in a metrics- or spans-only process. Every sample carries exactly
/// `{mode, signal}` and no more: the per-field distinct counts are summed into
/// `ravel_logs_postings_distinct_values_total` with the field count in
/// `ravel_logs_postings_indexed_fields_total`, so a scraper derives the mean
/// distinct-per-field without any field-name label, which the ADR-0044 label
/// allowlist forbids. The prune-selectivity metric is rendered separately, off
/// the query path's DataFusion counters.
///
/// The same family also carries the dynamic-column budget counters (ADR-0100
/// decision 1): `ravel_logs_dynamic_columns_used_total` and
/// `_overflowed_total` are cumulative, and `ravel_logs_dynamic_columns_used_max`
/// is a gauge (a running per-object maximum), all under the same `{mode, signal}`
/// labels with no per-field dimension.
fn render_logs_postings_family(out: &mut String, mode: Mode, pipelines: &[IngestPipelineSnapshot]) {
    fn labels(mode: Mode, signal: Signal) -> [Label; 2] {
        [Label::Mode(mode), Label::Signal(signal)]
    }

    // (metric name, HELP text, counter selector).
    type PostingsMetric = (&'static str, &'static str, fn(&PostingsCounters) -> u64);

    // Each metric is one header then one sample per pipeline that builds
    // postings, keeping the zero-is-not-absence discipline the other families
    // keep for a configured-but-idle pipeline.
    let metrics: [PostingsMetric; 7] = [
        (
            "ravel_logs_postings_objects_total",
            "Flushed log objects that carried a POSTINGS section, by signal (the denominator for average section bytes per indexed object).",
            |p| p.objects,
        ),
        (
            "ravel_logs_postings_bytes_total",
            "Cumulative encoded POSTINGS section bytes across flushed log objects, by signal.",
            |p| p.bytes_total,
        ),
        (
            "ravel_logs_postings_indexed_fields_total",
            "Cumulative count of indexed fields that emitted a posting list, summed over objects, by signal (the denominator for mean distinct-per-field).",
            |p| p.indexed_fields_total,
        ),
        (
            "ravel_logs_postings_distinct_values_total",
            "Cumulative distinct-value count across non-capped indexed fields, summed over objects, by signal.",
            |p| p.distinct_values_total,
        ),
        (
            "ravel_logs_postings_capped_fields_total",
            "Indexed fields dropped from POSTINGS for exceeding the per-field distinct-value cap (ADR-0049 decision 4), summed over objects, by signal.",
            |p| p.capped_fields_total,
        ),
        (
            "ravel_logs_dynamic_columns_used_total",
            "Distinct (name, type) attribute pairs that received a real dynamic column, summed over flushed log objects, by signal (ADR-0100 decision 1).",
            |p| p.dynamic_columns_used_total,
        ),
        (
            "ravel_logs_dynamic_columns_overflowed_total",
            "Distinct (name, type) attribute pairs that overflowed the max_dynamic_columns budget and folded into attrs_raw, summed over flushed log objects, by signal (ADR-0100 decision 1).",
            |p| p.dynamic_columns_overflowed_total,
        ),
    ];

    for (name, help, get) in metrics {
        write_header(out, name, help, "counter");
        for pipeline in pipelines {
            if let Some(postings) = &pipeline.postings {
                write_sample(out, name, &labels(mode, pipeline.signal), get(postings));
            }
        }
    }

    // The per-object maximum of dynamic_columns_used. A running maximum, not a
    // cumulative sum, so it is a gauge and its name carries no `_total` suffix
    // (ADR-0100 decision 1: it shows budget pressure before the cap is crossed,
    // which a total cannot).
    write_header(
        out,
        "ravel_logs_dynamic_columns_used_max",
        "Largest per-object dynamic-column count seen so far, by signal: the budget-pressure gauge that rises before any object overflows max_dynamic_columns (ADR-0100 decision 1).",
        "gauge",
    );
    for pipeline in pipelines {
        if let Some(postings) = &pipeline.postings {
            write_sample(
                out,
                "ravel_logs_dynamic_columns_used_max",
                &labels(mode, pipeline.signal),
                postings.dynamic_columns_used_max,
            );
        }
    }
}

/// One signal's fold-liveness figures. The fold runs as one independent task
/// per [`crate::fold::FOLD_SIGNALS`] entry, so these are per signal rather
/// than per process: a process-global set reads as healthy whenever any one
/// of those tasks is still running, which is the blind spot a dead signal
/// loop would otherwise sit in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogFoldCounters {
    /// The signal these figures belong to, carried in the entry rather than
    /// implied by its position, so the renderer cannot mislabel a series by
    /// iterating out of step with `FOLD_SIGNALS`.
    pub signal: Signal,
    /// `Catalog::fold` calls for this signal that returned `Ok`, no-op cycles
    /// included.
    pub cycles: u64,
    /// `Catalog::fold` calls for this signal that returned `Err`.
    pub failures: u64,
    /// `now_ns` of the most recent successful fold of this signal, or `0` when
    /// none has succeeded in this process. Carried in nanoseconds (the
    /// catalog's own unit, and an exact integer) and divided down to seconds
    /// only at the render below, so this struct stays `Eq`-comparable in
    /// tests.
    pub last_success_unix_ns: i64,
    /// Column-statistics dictionaries the successful folds of this signal
    /// dropped to fit the reader ceiling
    /// ([`ravel_catalog::Catalog::fold_column_stats_dictionaries_dropped`]).
    pub column_stats_dictionaries_dropped: u64,
}

impl CatalogFoldCounters {
    /// One zeroed entry per folded signal: the `Default` shape of the
    /// per-signal array, spelled here because [`Signal`] has no `Default` of
    /// its own and the entries must still name their signals.
    fn zeroed_per_signal() -> [CatalogFoldCounters; crate::fold::FOLD_SIGNALS.len()] {
        crate::fold::FOLD_SIGNALS.map(|signal| CatalogFoldCounters {
            signal,
            cycles: 0,
            failures: 0,
            last_success_unix_ns: 0,
            column_stats_dictionaries_dropped: 0,
        })
    }
}

/// The catalog anomaly and hard-failure counters
/// (`crates/ravel-catalog/src/catalog.rs`), decoupled from `Catalog` itself
/// so the renderer is testable with a plain struct literal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogCountersSnapshot {
    pub interlock_violations: u64,
    pub compaction_input_set_conflicts: u64,
    /// ADR-0050 §2 hard isolation-breach failures: a HEAD/postings
    /// tenant_hash mismatch or an out-of-prefix listing result. Unlike the
    /// two counters above, each of these also failed its query.
    pub isolation_breaches: u64,
    /// Column-statistics objects HEAD referenced that the reader refused to
    /// decode ([`ravel_catalog::Catalog::column_stats_decode_refusals`]).
    pub column_stats_decode_refusals: u64,
    /// Column-statistics part loads the memory budget refused, each part
    /// left uncovered for its query
    /// ([`ravel_catalog::Catalog::column_stats_budget_skips`]).
    pub column_stats_budget_skips: u64,
    /// Column-statistics decode jobs that panicked on the read CPU gate
    /// ([`ravel_catalog::Catalog::column_stats_decode_panics`]).
    pub column_stats_decode_panics: u64,
    /// Column-statistics cache refusals
    /// ([`ravel_catalog::Catalog::column_stats_cache_refusals`]).
    pub column_stats_cache_refusals: u64,
    /// Column-statistics cache evictions
    /// ([`ravel_catalog::Catalog::column_stats_cache_evictions`]).
    pub column_stats_cache_evictions: u64,
    /// Bytes the column-statistics cache holds now, a gauge
    /// ([`ravel_catalog::Catalog::column_stats_cache_held_bytes`]).
    pub column_stats_cache_held_bytes: u64,
    /// What the commit-record cache holds over every tenant, a gauge pair
    /// ([`ravel_catalog::Catalog::commit_record_cache_totals`]).
    pub commit_record_cache: ravel_catalog::RecordCacheTotals,
    /// What the L1 compaction-record cache holds over every tenant, a gauge
    /// pair ([`ravel_catalog::Catalog::compaction_record_cache_totals`]).
    pub compaction_record_cache: ravel_catalog::RecordCacheTotals,
    /// The commit-record cache's hits, misses and evictions, counters
    /// ([`ravel_catalog::Catalog::commit_record_cache_counters`]).
    pub commit_record_cache_counters: ravel_catalog::RecordCacheCounters,
    /// The L1 compaction-record cache's hits, misses and evictions, counters
    /// ([`ravel_catalog::Catalog::compaction_record_cache_counters`]).
    pub compaction_record_cache_counters: ravel_catalog::RecordCacheCounters,
    /// Admissions to the commit-record cache the shared memory budget
    /// declined, a counter
    /// ([`ravel_catalog::Catalog::commit_record_cache_declined`]).
    pub commit_record_cache_declined: u64,
    /// Admissions to the L1 compaction-record cache the shared memory budget
    /// declined, a counter
    /// ([`ravel_catalog::Catalog::compaction_record_cache_declined`]).
    pub compaction_record_cache_declined: u64,
    /// Decompressed body bytes of the column-statistics objects the catalog
    /// decoded ([`ravel_catalog::Catalog::column_stats_decoded_bytes`]).
    pub column_stats_decoded_bytes: u64,
    /// Bytes the decoded snapshot-part cache's entries reserve, a gauge
    /// ([`ravel_catalog::Catalog::decoded_part_cache_reserved_bytes`]).
    pub decoded_part_cache_reserved_bytes: u64,
    /// Bytes the decoded name-postings cache's entries reserve, a gauge
    /// ([`ravel_catalog::Catalog::decoded_postings_cache_reserved_bytes`]).
    pub decoded_postings_cache_reserved_bytes: u64,
    /// Decode reservations retried after an eviction pass
    /// ([`ravel_catalog::Catalog::decode_reserve_retries`]).
    pub decode_reserve_retries: u64,
    /// Decoded-output cache entries dropped by an eviction pass
    /// ([`ravel_catalog::Catalog::decoded_cache_memory_evictions`]).
    pub decoded_cache_memory_evictions: u64,
    /// Decoded-output cache entries dropped to stay within the caches' byte
    /// bound ([`ravel_catalog::Catalog::decoded_cache_byte_bound_evictions`]).
    pub decoded_cache_byte_bound_evictions: u64,
    /// Decoded parts and postings objects not cached because each alone
    /// exceeds the caches' byte bound
    /// ([`ravel_catalog::Catalog::decoded_cache_byte_bound_refusals`]).
    pub decoded_cache_byte_bound_refusals: u64,
    /// Fold liveness, one entry per signal the fold covers.
    pub fold: [CatalogFoldCounters; crate::fold::FOLD_SIGNALS.len()],
    /// Supervisor restarts of each signal's fold loop, in
    /// [`crate::fold::FOLD_SIGNALS`] order. Not a catalog counter: it is
    /// sourced from [`crate::fold::FoldLoopMetrics`], which the supervisor in
    /// `crate::fold` writes, so [`CatalogCountersSnapshot::from_catalog`]
    /// leaves it zeroed and the scrape handler fills it in through
    /// [`CatalogCountersSnapshot::with_fold_loop_restarts`].
    pub fold_loop_restarts: [u64; crate::fold::FOLD_SIGNALS.len()],
    /// Pairs the process's [`crate::fold::RefoldQueue`] evicted because it was
    /// full. Like `fold_loop_restarts`, left zeroed by
    /// [`CatalogCountersSnapshot::from_catalog`] and filled in by the scrape
    /// handler through [`CatalogCountersSnapshot::with_refold_requests_dropped`].
    pub fold_refold_requests_dropped: u64,
}

impl Default for CatalogCountersSnapshot {
    fn default() -> Self {
        CatalogCountersSnapshot {
            interlock_violations: 0,
            compaction_input_set_conflicts: 0,
            isolation_breaches: 0,
            column_stats_decode_refusals: 0,
            column_stats_budget_skips: 0,
            column_stats_decode_panics: 0,
            column_stats_cache_refusals: 0,
            column_stats_cache_evictions: 0,
            column_stats_cache_held_bytes: 0,
            commit_record_cache: ravel_catalog::RecordCacheTotals::default(),
            compaction_record_cache: ravel_catalog::RecordCacheTotals::default(),
            commit_record_cache_counters: ravel_catalog::RecordCacheCounters::default(),
            compaction_record_cache_counters: ravel_catalog::RecordCacheCounters::default(),
            commit_record_cache_declined: 0,
            compaction_record_cache_declined: 0,
            column_stats_decoded_bytes: 0,
            decoded_part_cache_reserved_bytes: 0,
            decoded_postings_cache_reserved_bytes: 0,
            decode_reserve_retries: 0,
            decoded_cache_memory_evictions: 0,
            decoded_cache_byte_bound_evictions: 0,
            decoded_cache_byte_bound_refusals: 0,
            fold: CatalogFoldCounters::zeroed_per_signal(),
            fold_loop_restarts: [0; crate::fold::FOLD_SIGNALS.len()],
            fold_refold_requests_dropped: 0,
        }
    }
}

impl CatalogCountersSnapshot {
    /// Read every counter off a live [`ravel_catalog::Catalog`]. The scrape
    /// handler calls this rather than listing the reads inline, so the
    /// catalog-to-exposition wiring is a function a test can call: a renderer
    /// driven only by struct literals proves the formatting and nothing about
    /// whether the numbers came from the catalog at all.
    pub fn from_catalog(catalog: &ravel_catalog::Catalog) -> Self {
        CatalogCountersSnapshot {
            interlock_violations: catalog.interlock_violations(),
            compaction_input_set_conflicts: catalog.compaction_input_set_conflicts(),
            isolation_breaches: catalog.isolation_breaches(),
            column_stats_decode_refusals: catalog.column_stats_decode_refusals(),
            column_stats_budget_skips: catalog.column_stats_budget_skips(),
            column_stats_decode_panics: catalog.column_stats_decode_panics(),
            column_stats_cache_refusals: catalog.column_stats_cache_refusals(),
            column_stats_cache_evictions: catalog.column_stats_cache_evictions(),
            column_stats_cache_held_bytes: catalog.column_stats_cache_held_bytes(),
            commit_record_cache: catalog.commit_record_cache_totals(),
            compaction_record_cache: catalog.compaction_record_cache_totals(),
            commit_record_cache_counters: catalog.commit_record_cache_counters(),
            compaction_record_cache_counters: catalog.compaction_record_cache_counters(),
            commit_record_cache_declined: catalog.commit_record_cache_declined(),
            compaction_record_cache_declined: catalog.compaction_record_cache_declined(),
            column_stats_decoded_bytes: catalog.column_stats_decoded_bytes(),
            decoded_part_cache_reserved_bytes: catalog.decoded_part_cache_reserved_bytes(),
            decoded_postings_cache_reserved_bytes: catalog.decoded_postings_cache_reserved_bytes(),
            decode_reserve_retries: catalog.decode_reserve_retries(),
            decoded_cache_memory_evictions: catalog.decoded_cache_memory_evictions(),
            decoded_cache_byte_bound_evictions: catalog.decoded_cache_byte_bound_evictions(),
            decoded_cache_byte_bound_refusals: catalog.decoded_cache_byte_bound_refusals(),
            fold: crate::fold::FOLD_SIGNALS.map(|signal| CatalogFoldCounters {
                signal,
                cycles: catalog.fold_cycles(signal),
                failures: catalog.fold_failures(signal),
                last_success_unix_ns: catalog.fold_last_success_unix_ns(signal),
                column_stats_dictionaries_dropped: catalog
                    .fold_column_stats_dictionaries_dropped(signal),
            }),
            fold_loop_restarts: [0; crate::fold::FOLD_SIGNALS.len()],
            fold_refold_requests_dropped: 0,
        }
    }

    /// Attaches the fold loops' supervisor restart tallies, which live on
    /// [`crate::fold::FoldLoopMetrics`] rather than on the catalog: a restart
    /// is a fact about the loop, not about any fold that ran.
    pub fn with_fold_loop_restarts(
        mut self,
        restarts: [u64; crate::fold::FOLD_SIGNALS.len()],
    ) -> Self {
        self.fold_loop_restarts = restarts;
        self
    }

    /// Attaches [`crate::fold::RefoldQueue::dropped_requests`].
    pub fn with_refold_requests_dropped(mut self, dropped: u64) -> Self {
        self.fold_refold_requests_dropped = dropped;
        self
    }
}

fn render_catalog_family(out: &mut String, mode: Mode, snapshot: &CatalogCountersSnapshot) {
    write_header(
        out,
        "ravel_catalog_interlock_violations_total",
        "Unlisted L0 commit records observed postdating a compaction record in their bucket.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_interlock_violations_total",
        &[Label::Mode(mode)],
        snapshot.interlock_violations,
    );

    write_header(
        out,
        "ravel_catalog_compaction_input_set_conflicts_total",
        "Buckets observed holding two compaction records with different input_set_hash.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_compaction_input_set_conflicts_total",
        &[Label::Mode(mode)],
        snapshot.compaction_input_set_conflicts,
    );

    write_header(
        out,
        "ravel_catalog_isolation_breach_total",
        "Isolation faults from a HEAD, snapshot part or postings tenant_hash mismatch or an out-of-prefix listing result (ADR-0050 section 2): each fails its query, fold tick or scrub check, except an on-demand fold entry comparison, which treats the snapshot as changed.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_isolation_breach_total",
        &[Label::Mode(mode)],
        snapshot.isolation_breaches,
    );

    write_header(
        out,
        "ravel_catalog_column_stats_decode_refusals_total",
        "Column-statistics objects HEAD referenced that the reader refused to decode; the tenant runs with no column statistics for them.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_column_stats_decode_refusals_total",
        &[Label::Mode(mode)],
        snapshot.column_stats_decode_refusals,
    );

    write_header(
        out,
        "ravel_catalog_column_stats_budget_skips_total",
        "Column-statistics part loads the process memory budget refused; the part is left uncovered and the query falls back to reading the data.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_column_stats_budget_skips_total",
        &[Label::Mode(mode)],
        snapshot.column_stats_budget_skips,
    );

    write_header(
        out,
        "ravel_catalog_column_stats_decode_panics_total",
        "Column-statistics decode jobs that panicked on the read CPU gate; the query falls back to reading the data.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_column_stats_decode_panics_total",
        &[Label::Mode(mode)],
        snapshot.column_stats_decode_panics,
    );

    write_header(
        out,
        "ravel_catalog_column_stats_cache_refusals_total",
        "Column-statistics cache inserts refused because one part's entry is larger than the whole column-statistics cache byte budget, served but not cached.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_column_stats_cache_refusals_total",
        &[Label::Mode(mode)],
        snapshot.column_stats_cache_refusals,
    );

    write_header(
        out,
        "ravel_catalog_column_stats_cache_evictions_total",
        "Column-statistics cache entries evicted to stay within the cache byte budget.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_column_stats_cache_evictions_total",
        &[Label::Mode(mode)],
        snapshot.column_stats_cache_evictions,
    );

    write_header(
        out,
        "ravel_catalog_column_stats_cache_held_bytes",
        "Bytes the column-statistics cache currently holds.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_catalog_column_stats_cache_held_bytes",
        &[Label::Mode(mode)],
        snapshot.column_stats_cache_held_bytes,
    );

    let record_caches = [
        (RecordCacheKind::Commit, snapshot.commit_record_cache),
        (
            RecordCacheKind::Compaction,
            snapshot.compaction_record_cache,
        ),
    ];
    write_header(
        out,
        "ravel_catalog_record_cache_held_bytes",
        "Bytes the commit-record (cache=\"commit\") or L1 compaction-record (cache=\"compaction\") cache charges across every tenant, the figure its per-tenant eviction is bounded by.",
        "gauge",
    );
    for (kind, totals) in record_caches {
        write_sample(
            out,
            "ravel_catalog_record_cache_held_bytes",
            &[Label::Mode(mode), Label::RecordCache(kind)],
            totals.charged_bytes,
        );
    }
    write_header(
        out,
        "ravel_catalog_record_cache_entries",
        "Entries the commit-record (cache=\"commit\") or L1 compaction-record (cache=\"compaction\") cache holds across every tenant.",
        "gauge",
    );
    for (kind, totals) in record_caches {
        write_sample(
            out,
            "ravel_catalog_record_cache_entries",
            &[Label::Mode(mode), Label::RecordCache(kind)],
            totals.entries,
        );
    }
    let record_cache_counters = [
        (
            RecordCacheKind::Commit,
            snapshot.commit_record_cache_counters,
        ),
        (
            RecordCacheKind::Compaction,
            snapshot.compaction_record_cache_counters,
        ),
    ];
    write_header(
        out,
        "ravel_catalog_record_cache_hits_total",
        "Lookups the commit-record (cache=\"commit\") or L1 compaction-record (cache=\"compaction\") cache answered, over every tenant.",
        "counter",
    );
    for (kind, counters) in record_cache_counters {
        write_sample(
            out,
            "ravel_catalog_record_cache_hits_total",
            &[Label::Mode(mode), Label::RecordCache(kind)],
            counters.hits,
        );
    }
    write_header(
        out,
        "ravel_catalog_record_cache_misses_total",
        "Lookups the commit-record (cache=\"commit\") or L1 compaction-record (cache=\"compaction\") cache could not answer, over every tenant; on the resolve path each is followed by one GET of the record. Misses per query that do not fall to the commits published since the previous query mean the unfolded tail is larger than the caches hold.",
        "counter",
    );
    for (kind, counters) in record_cache_counters {
        write_sample(
            out,
            "ravel_catalog_record_cache_misses_total",
            &[Label::Mode(mode), Label::RecordCache(kind)],
            counters.misses,
        );
    }
    write_header(
        out,
        "ravel_catalog_record_cache_evictions_total",
        "Entries the commit-record (cache=\"commit\") or L1 compaction-record (cache=\"compaction\") cache evicted, by reason: reason=\"tenant_ceiling\" holds one tenant inside its per-tenant bound, reason=\"process_budget\" holds every tenant inside the process-wide --catalog-record-cache-max-bytes. Tombstone invalidation and idle-tenant sweeps are not counted.",
        "counter",
    );
    for (kind, counters) in record_cache_counters {
        for (reason, value) in [
            (
                RecordCacheEvictionReason::TenantCeiling,
                counters.evictions_tenant_ceiling,
            ),
            (
                RecordCacheEvictionReason::ProcessBudget,
                counters.evictions_process_budget,
            ),
        ] {
            write_sample(
                out,
                "ravel_catalog_record_cache_evictions_total",
                &[
                    Label::Mode(mode),
                    Label::RecordCache(kind),
                    Label::RecordCacheEvictionReason(reason),
                ],
                value,
            );
        }
    }
    write_header(
        out,
        "ravel_catalog_record_cache_declined_total",
        "Admissions the commit-record (cache=\"commit\") or L1 compaction-record (cache=\"compaction\") cache declined because the shared memory budget (ravel_memory_budget_bytes) refused the bytes they would hold: the resolve used the record uncached and failed nothing. A commit entry's derivation declined this way counts too.",
        "counter",
    );
    for (kind, declined) in [
        (
            RecordCacheKind::Commit,
            snapshot.commit_record_cache_declined,
        ),
        (
            RecordCacheKind::Compaction,
            snapshot.compaction_record_cache_declined,
        ),
    ] {
        write_sample(
            out,
            "ravel_catalog_record_cache_declined_total",
            &[Label::Mode(mode), Label::RecordCache(kind)],
            declined,
        );
    }

    write_header(
        out,
        "ravel_catalog_column_stats_decoded_bytes_total",
        "Decompressed body bytes (not wire bytes) of column-statistics objects decoded by query loads; a cache hit adds nothing.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_column_stats_decoded_bytes_total",
        &[Label::Mode(mode)],
        snapshot.column_stats_decoded_bytes,
    );

    write_header(
        out,
        "ravel_catalog_decoded_cache_reserved_bytes",
        "Bytes the memory reservations of the catalog's cached decoded snapshot parts (cache=\"part\") or name postings (cache=\"postings\") carry, across every tenant; an entry leaves this figure when the cache drops it, even while a running query still holds it.",
        "gauge",
    );
    for (kind, bytes) in [
        (
            DecodedCacheKind::Part,
            snapshot.decoded_part_cache_reserved_bytes,
        ),
        (
            DecodedCacheKind::Postings,
            snapshot.decoded_postings_cache_reserved_bytes,
        ),
    ] {
        write_sample(
            out,
            "ravel_catalog_decoded_cache_reserved_bytes",
            &[Label::Mode(mode), Label::DecodedCache(kind)],
            bytes,
        );
    }

    write_header(
        out,
        "ravel_catalog_decode_reserve_retries_total",
        "Catalog decode reservations retried after the decoded-output caches dropped entries to make room; moves only when the shared ADR-1170 process memory budget refuses a catalog decode reservation that dropping cached entries could admit, so it reads 0 where that budget is unlimited (gateway mode, or an unknown host memory size with no --memory-budget-bytes) and never moves on a refusal the host-memory gate made.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_decode_reserve_retries_total",
        &[Label::Mode(mode)],
        snapshot.decode_reserve_retries,
    );

    write_header(
        out,
        "ravel_catalog_decoded_cache_memory_evictions_total",
        "Decoded snapshot-part and name-postings cache entries the catalog dropped for a reservation the shared ADR-1170 process memory budget refused: by the budget's pressure evictor, for a refusal from any consumer (a SQL scan, a fetcher, a live reader or a catalog decode) by the ledger limit or the host-memory gate, and by the catalog's own retry of a decode the ledger limit refused. The pressure evictor drops only entries no query holds and does not count a held entry it skips. Reads 0 where that budget is unlimited (gateway mode, or an unknown host memory size with no --memory-budget-bytes) unless the decoded column-block cache is on there and the host-memory gate refuses a reservation while unheld entries are cached.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_decoded_cache_memory_evictions_total",
        &[Label::Mode(mode)],
        snapshot.decoded_cache_memory_evictions,
    );

    write_header(
        out,
        "ravel_catalog_decoded_cache_byte_bound_evictions_total",
        "Decoded snapshot-part and name-postings cache entries the catalog dropped to stay within the caches' byte bound, 1% of the shared ADR-1170 process memory budget; reads 0 where that budget is unlimited (gateway mode, or an unknown host memory size with no --memory-budget-bytes), since no bound is set there.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_decoded_cache_byte_bound_evictions_total",
        &[Label::Mode(mode)],
        snapshot.decoded_cache_byte_bound_evictions,
    );

    write_header(
        out,
        "ravel_catalog_decoded_cache_byte_bound_refusals_total",
        "Decoded snapshot parts and name-postings objects the catalog did not cache because each alone is larger than the caches' byte bound, 1% of the shared ADR-1170 process memory budget; each is decoded again by the next query that needs it. Reads 0 where that budget is unlimited (gateway mode, or an unknown host memory size with no --memory-budget-bytes), since no bound is set there.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_decoded_cache_byte_bound_refusals_total",
        &[Label::Mode(mode)],
        snapshot.decoded_cache_byte_bound_refusals,
    );

    // The fold families carry a `signal` label because the fold is one
    // independent task per signal (`crate::fold::FOLD_SIGNALS`). Every folded
    // signal renders every cycle, whether or not its loop is still alive, so a
    // loop that has died leaves its own series standing and going stale
    // instead of vanishing into an aggregate its siblings keep fresh.
    //
    // The three counters render wherever a fold can run by either route
    // (`Mode::renders_fold_counters`), so an on-demand fold's cycles,
    // failures and dropped dictionaries are visible on `/metrics` in the process that served it: a
    // query process folds only through `POST /api/v1/admin/fold`, and
    // `Catalog::fold` moves these counters whichever route called it. A
    // gateway process folds by no route and renders no fold family at all.
    if !mode.renders_fold_counters() {
        return;
    }

    fn labels(mode: Mode, signal: Signal) -> [Label; 2] {
        [Label::Mode(mode), Label::Signal(signal)]
    }

    write_header(
        out,
        "ravel_catalog_fold_cycles_total",
        "Catalog folds that completed successfully, by signal, including the no-op folds that are the healthy steady state.",
        "counter",
    );
    for fold in &snapshot.fold {
        write_sample(
            out,
            "ravel_catalog_fold_cycles_total",
            &labels(mode, fold.signal),
            fold.cycles,
        );
    }

    write_header(
        out,
        "ravel_catalog_fold_failures_total",
        "Catalog folds that failed, by signal. A fold that fails every cycle leaves the unsealed ingest span growing without bound.",
        "counter",
    );
    for fold in &snapshot.fold {
        write_sample(
            out,
            "ravel_catalog_fold_failures_total",
            &labels(mode, fold.signal),
            fold.failures,
        );
    }

    write_header(
        out,
        "ravel_catalog_fold_column_stats_dictionaries_dropped_total",
        "Column-statistics dictionaries successful catalog folds dropped, by signal, to fit a part's statistics under the reader ceiling.",
        "counter",
    );
    for fold in &snapshot.fold {
        write_sample(
            out,
            "ravel_catalog_fold_column_stats_dictionaries_dropped_total",
            &labels(mode, fold.signal),
            fold.column_stats_dictionaries_dropped,
        );
    }

    // The liveness gauge, and the only figure here that moves when the fold
    // STOPS rather than when it runs. `0` means no fold of that signal has
    // succeeded since this process started, which is why the alert rule in
    // docs/guides/observability.md carries a `for:` long enough to cover a
    // freshly started process's first fold interval.
    //
    // Unlike the counters above it renders only where a fold runs on a
    // SCHEDULE (ADR-1693 decision 5). Nothing makes an on-demand fold recur,
    // so a gauge in a query process would age past the alert threshold on a
    // healthy fleet and page for a fold nobody asked for.
    if !mode.runs_scheduled_fold() {
        return;
    }

    write_header(
        out,
        "ravel_catalog_fold_last_success_timestamp_seconds",
        "Unix time of the last successful catalog fold of this signal in this process, 0 if none has succeeded yet. Its age is the fold-liveness signal.",
        "gauge",
    );
    for fold in &snapshot.fold {
        write_sample_f64(
            out,
            "ravel_catalog_fold_last_success_timestamp_seconds",
            &labels(mode, fold.signal),
            fold.last_success_unix_ns as f64 / 1e9,
        );
    }

    // The loops' own crash record, under the same gate as the gauge above: a
    // loop that is not scheduled cannot be restarted. Rendered beside the gauge
    // because it is the figure the gauge cannot produce under a partitioned
    // fold: a replica whose loop dies keeps heartbeating and so keeps its
    // pairs, while its peers' gauges stay fresh and hold `max by (signal)`
    // under the stalled threshold. Each sample is labelled from the same
    // carried signal the gauge labels itself from, so the two families cannot
    // disagree about which signal a sample belongs to.
    write_header(
        out,
        "ravel_catalog_fold_loop_restarts_total",
        "Fold loops the supervisor caught panicking and restarted in this process, by signal. Under a partitioned fold this is the only figure that moves while one replica's loop is crash-looping, because its peers keep the liveness gauge fresh.",
        "counter",
    );
    for (fold, restarts) in snapshot.fold.iter().zip(snapshot.fold_loop_restarts) {
        write_sample(
            out,
            "ravel_catalog_fold_loop_restarts_total",
            &labels(mode, fold.signal),
            restarts,
        );
    }

    // One queue per process serves every signal, so this counter has no
    // signal label.
    write_header(
        out,
        "ravel_catalog_fold_refold_requests_dropped_total",
        "Pending re-fold requests evicted from this process's in-memory queue because it already held its maximum of (tenant, signal) pairs, one per evicted pair. An evicted request is sent again by a later sweep pass that finds the hold.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_fold_refold_requests_dropped_total",
        &[Label::Mode(mode)],
        snapshot.fold_refold_requests_dropped,
    );
}

/// ADR-0873 declared-statistics observability: decision 2's per-carrier drop
/// tally, and the fold's stamp-coverage pair.
///
/// `drops` renders in every mode, one sample per carrier in
/// [`ravel_commit::declared_stats::StatCarrier::ALL`] whether or not that
/// carrier has moved, because the four carriers are read by four different
/// subsystems and no single mode covers them: ingest stamps commit records,
/// maintenance stamps compaction parts, ravel-sql reads `.cstat`, and the
/// fourth carrier, `snapshot-entry`, renders so the label set is visibly
/// closed even though nothing in the shipped tree increments it (see the
/// stamp-coverage section of docs/guides/observability.md). Gating this
/// family on folding would hide the compaction-part drops in the one mode
/// that compacts.
///
/// `coverage` is the fold's `(stamped_records, stamped_entries)` totals, and
/// is `None` when no fold can run in this process by either route -- neither
/// the background task nor `POST /api/v1/admin/fold` (see
/// [`MetricsState::can_fold`]): both fold families are then omitted
/// rather than rendered as zero, the same structural absence the ingest
/// families use. The absence is load-bearing for the alert rules in
/// docs/guides/observability.md. An old fold cannot emit a counter it does
/// not have, so the detectable signal is a divergence between the two
/// counters, or the fold-side family being absent while the ingest side
/// rises; a family always present at zero would make those two cases read
/// the same as a healthy idle fold. The gate asks whether this process can
/// fold at all, by the background task or the on-demand route, rather than
/// whether the mode permits one: a gateway process omits both families, and
/// `--mode all --disable-fold` still renders them, because the admin fold
/// route is mounted and a fold through it moves them. Those counters sit at
/// zero until someone calls that route, which is the honest reading of a
/// process that can fold and has not.
fn render_declared_stats_family(
    out: &mut String,
    mode: Mode,
    drops: &[(ravel_commit::declared_stats::StatCarrier, u64)],
    coverage: Option<(u64, u64)>,
) {
    write_header(
        out,
        "ravel_declared_stats_drops_observed_total",
        "Declared-column statistics entries a reader dropped as defective, by carrier. Counts observations, not distinct defects: one bad entry read by many queries counts many times.",
        "counter",
    );
    for (carrier, observed) in drops {
        write_sample(
            out,
            "ravel_declared_stats_drops_observed_total",
            &[Label::Mode(mode), Label::StatCarrier(*carrier)],
            *observed,
        );
    }

    let Some((stamped_records, stamped_entries)) = coverage else {
        return;
    };

    write_header(
        out,
        "ravel_catalog_fold_stamped_records_total",
        "Carriers of declared-column statistics that the fold read: L0 commit records and L1 compaction parts. The denominator of the fold's stamp coverage.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_fold_stamped_records_total",
        &[Label::Mode(mode)],
        stamped_records,
    );

    write_header(
        out,
        "ravel_catalog_fold_stamped_entries_total",
        "Snapshot entries the fold built carrying declared-column statistics, from either carrier. Below the records total means stamps are being read and not carried through.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_fold_stamped_entries_total",
        &[Label::Mode(mode)],
        stamped_entries,
    );
}

/// The fold's key-index leaf build figures (ADR-3692 decisions 5 and 7),
/// summed over every fold in this process that returned a report, a no-op
/// included. `None`
/// under the same `can_fold` gate as the stamp-coverage families, for the
/// same reason: absent where no fold can run, never pinned at zero.
const FOLD_KEY_INDEX_FAMILIES: [(&str, &str); 4] = [
    (
        "ravel_catalog_fold_key_index_sections_read_total",
        "KEY_IDX sections the fold's key-index leaf build read, one per entry per build pass. An entry carried from a previous part's leaves reads none.",
    ),
    (
        "ravel_catalog_fold_key_index_entries_carried_total",
        "Entries whose key-index pairs the fold carried from the leaves of the previous parts their part overlaps, matched by data object key, instead of reading their sections.",
    ),
    (
        "ravel_catalog_fold_key_index_build_passes_total",
        "Passes of the fold's key-index leaf build over disjoint key8 ranges: one per re-encoded part whose pairs fit the pair budget, one per key8 range above it, and the ranges of a field rebuilt after a pass found a new uncovered entry.",
    ),
    (
        "ravel_catalog_fold_key_index_leaf_gets_total",
        "GETs of previous parts' key-index leaves the fold issued to carry their pairs forward, one per (field, slice) a build fetches, and another when a field's rebuild fetches a released slice again.",
    ),
];

fn render_fold_key_index_family(
    out: &mut String,
    mode: Mode,
    totals: Option<ravel_catalog::FoldKeyIndexTotals>,
) {
    let Some(totals) = totals else {
        return;
    };
    let values = [
        totals.sections_read,
        totals.entries_carried,
        totals.build_passes,
        totals.leaf_gets,
    ];
    for ((name, help), value) in FOLD_KEY_INDEX_FAMILIES.iter().zip(values) {
        write_header(out, name, help, "counter");
        write_sample(out, name, &[Label::Mode(mode)], value);
    }
}

/// Tenancy adoption counter (ADR-0050 section 3). Counts buckets this process
/// pinned to `V1_UNKEYED` because they held `t/` data but no `sys/tenancy`
/// marker (a pre-ADR-0050 bucket adopted once, permanently). A nonzero value
/// is the visible signal that the one-time migration happened; it is a
/// process-global atomic read directly from [`crate::tenancy`], not a
/// snapshot struct, since it has a single source and no labels.
fn render_tenancy_family(out: &mut String, mode: Mode, v1_unkeyed_adoptions: u64) {
    write_header(
        out,
        "ravel_tenancy_v1_unkeyed_adoptions_total",
        "Buckets pinned to the unkeyed tenant hash on adoption of a pre-ADR-0050 bucket (t/ data present, sys/tenancy absent).",
        "counter",
    );
    write_sample(
        out,
        "ravel_tenancy_v1_unkeyed_adoptions_total",
        &[Label::Mode(mode)],
        v1_unkeyed_adoptions,
    );
}

/// Process-wide in-flight ingest-request shed counter. Mode-only
/// labeled like `render_tenancy_family` above: the controller is a single
/// semaphore shared across OTLP metrics/logs/traces and Remote Write, on
/// every listener and transport, with no per-signal breakdown to render.
fn render_ingest_concurrency_family(out: &mut String, mode: Mode, shed_total: u64) {
    write_header(
        out,
        "ravel_ingest_concurrency_shed_total",
        "Ingest requests rejected immediately by the process-wide in-flight concurrency ceiling (--max-inflight-ingest-requests).",
        "counter",
    );
    write_sample(
        out,
        "ravel_ingest_concurrency_shed_total",
        &[Label::Mode(mode)],
        shed_total,
    );
}

/// ADR-3718's flush-backlog head hold: held requests by outcome, time held,
/// and the congested flag, read off the same process-wide controller as
/// `render_ingest_concurrency_family` above.
fn render_ingest_hold_family(
    out: &mut String,
    mode: Mode,
    gate: &crate::ingest_hold::IngestHoldGate,
) {
    write_header(
        out,
        "ravel_ingest_head_hold_total",
        "Ingest requests held at the head while the node was congested (ADR-3718), by mode and outcome: admitted once congestion cleared, or refused at --ingest-hold-max-wait. Congested means any ingest router's queued flushes exceed its bound (its shard count times --max-queued-flushes, or --ingest-hold-queued-flushes when set) and at least 1 flush trigger was deferred across all routers over the last full second. A request that is not held is not counted.",
        "counter",
    );
    for outcome in crate::ingest_hold::HoldOutcome::ALL {
        write_sample(
            out,
            "ravel_ingest_head_hold_total",
            &[Label::Mode(mode), Label::HeadHoldOutcome(outcome)],
            gate.hold_total(outcome),
        );
    }
    write_header(
        out,
        "ravel_ingest_head_hold_seconds",
        "Time ingest requests spent held at the head while the node was congested (ADR-3718), by mode, admitted and refused alike.",
        "histogram",
    );
    write_phase_histogram(
        out,
        "ravel_ingest_head_hold_seconds",
        &[Label::Mode(mode)],
        &gate.held_seconds(),
    );
    write_header(
        out,
        "ravel_ingest_head_congested",
        "1 while the node is congested and admitted ingest requests are held at the head (ADR-3718), else 0, by mode. Congested means any ingest router's queued flushes exceed its bound (its shard count times --max-queued-flushes, or --ingest-hold-queued-flushes when set) and at least 1 flush trigger was deferred across all routers over the last full second. Always 0 with --ingest-hold-max-wait 0.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_ingest_head_congested",
        &[Label::Mode(mode)],
        u64::from(gate.should_hold()),
    );
}

/// The ingest signals a ruled value can be stored under.
const IPCRYPT_SIGNALS: [Signal; 3] = [Signal::Metrics, Signal::Logs, Signal::Spans];

/// `ravel_ingest_ipcrypt_values_total` (ADR-2993 decision 3), one sample per
/// signal, variant and outcome, zeros included, so an alert on `unparsed`
/// has a series before the first unparsed value. No `tenant_hash`: the
/// counter is process-wide.
fn render_ipcrypt_values_family(
    out: &mut String,
    mode: Mode,
    snapshot: &[crate::normalize_reject_metrics::IpcryptValues],
) {
    use ravel_ipcrypt::policy::Variant;
    use ravel_ipcrypt::render::RenderOutcome;
    const NAME: &str = "ravel_ingest_ipcrypt_values_total";
    write_header(
        out,
        NAME,
        "IPCrypt-ruled attribute and label values, one per ruled value stored, by signal, variant and outcome: encrypted, or unparsed (not an address, so stored as sent). Counted after the write is acknowledged; a batch the admission layer refuses in whole or in part counts nothing.",
        "counter",
    );
    for signal in IPCRYPT_SIGNALS {
        for variant in [Variant::Deterministic, Variant::Prefix] {
            for outcome in [RenderOutcome::Encrypted, RenderOutcome::Unparsed] {
                let total = snapshot
                    .iter()
                    .find(|row| {
                        row.signal == signal && row.variant == variant && row.outcome == outcome
                    })
                    .map_or(0, |row| row.total);
                write_sample(
                    out,
                    NAME,
                    &[
                        Label::Mode(mode),
                        Label::Signal(signal),
                        Label::IpcryptVariant(variant),
                        Label::IpcryptOutcome(outcome),
                    ],
                    total,
                );
            }
        }
    }
}

/// `ravel_ingest_logs_direct_decode_requests_total` and
/// `ravel_ingest_logs_direct_decode_fallbacks_total` (ADR-5213), the second
/// one sample per [`crate::logs_direct::FallbackReason`], zeros included.
/// Rendered under `--logs-direct-decode=false` too, where both stay at zero. No `tenant_hash`:
/// the counters are process-wide.
fn render_logs_direct_decode_families(
    out: &mut String,
    mode: Mode,
    direct: &crate::logs_direct::LogsDirectDecode,
) {
    const REQUESTS: &str = "ravel_ingest_logs_direct_decode_requests_total";
    write_header(
        out,
        REQUESTS,
        "OTLP/HTTP log requests --logs-direct-decode wrote as columnar pieces: counted when \
         the router accepted the pieces, before the write is acknowledged.",
        "counter",
    );
    write_sample(
        out,
        REQUESTS,
        &[Label::Mode(mode)],
        direct.direct_requests(),
    );
    const FALLBACKS: &str = "ravel_ingest_logs_direct_decode_fallbacks_total";
    write_header(
        out,
        FALLBACKS,
        "OTLP/HTTP log requests --logs-direct-decode handed to the row path, by reason: the \
         walker's bail reason, shard_count_mismatch (the tenant's shard count moved between \
         the walk and the submit) or piece_filter (the active-stream cap filter could not \
         rebuild a piece).",
        "counter",
    );
    for reason in crate::logs_direct::FallbackReason::all() {
        write_sample(
            out,
            FALLBACKS,
            &[Label::Mode(mode), Label::LogsDirectFallbackReason(reason)],
            direct.fallbacks(reason),
        );
    }
}

/// `ravel_ingest_acknowledgements_total{mode,signal,ack_mode,source}`
/// (ADR-5479 decision 2), one sample per combination, zeros included. No
/// `tenant_hash`: the counters are process-wide.
fn render_ingest_acknowledgements_family(
    out: &mut String,
    mode: Mode,
    acks: &crate::ingest_mode::IngestAcknowledgements,
) {
    use crate::ingest_mode::{ACK_SIGNALS, AckMode, Acknowledgement, ModeSource};

    const FAMILY: &str = "ravel_ingest_acknowledgements_total";
    write_header(
        out,
        FAMILY,
        "OTLP requests answered with success and OTAP batches answered OK, by signal, by the \
         mode the write was acknowledged under (ack_mode) and by the rule that chose it \
         (source). Prometheus Remote Write is not counted.",
        "counter",
    );
    for signal in ACK_SIGNALS {
        for ack_mode in AckMode::ALL {
            for source in ModeSource::ALL {
                write_sample(
                    out,
                    FAMILY,
                    &[
                        Label::Mode(mode),
                        Label::Signal(signal),
                        Label::AckMode(ack_mode),
                        Label::IngestModeSource(source),
                    ],
                    acks.count(
                        signal,
                        Acknowledgement {
                            mode: ack_mode,
                            source,
                        },
                    ),
                );
            }
        }
    }
}

/// HTTP/1 shed refusals answered with the request body unread (issue #2926),
/// one sample per reason, zeros included. Read from the same process-wide
/// controller as `render_ingest_concurrency_family` above.
fn render_head_refusal_undrained_family(
    out: &mut String,
    mode: Mode,
    drain: &crate::ingest_admission::HeadRefusalDrain,
) {
    write_header(
        out,
        "ravel_ingest_head_refusal_undrained_total",
        "HTTP/1 ingest requests shed by the in-flight ceiling and answered without reading their body, by reason: unauthenticated (credential did not resolve), over_cap (body above 1 MiB), busy (no drain slot free), timeout (body not complete within 1s). These carry Connection: close, which does not prevent the reset: closing with the body unread can still reach the client as a transport error.",
        "counter",
    );
    for reason in crate::ingest_admission::UndrainedReason::ALL {
        write_sample(
            out,
            "ravel_ingest_head_refusal_undrained_total",
            &[Label::Mode(mode), Label::HeadRefusalUndrainedReason(reason)],
            drain.undrained_total(reason),
        );
    }
}

/// The process-wide pending strict-ack family (ADR-2793 decision 4):
/// strict writes holding a pending-ack permit (a write the admission layer
/// admitted from its request head to its ack, any other caller from submit to
/// its ack), and the
/// cumulative refusals at `--max-pending-strict-acks`. Mode-only labeled like
/// `render_ingest_concurrency_family` above: one budget is shared across
/// metrics, logs and traces with no per-signal breakdown.
fn render_pending_strict_ack_family(
    out: &mut String,
    mode: Mode,
    snapshot: PendingStrictAckSnapshot,
) {
    write_header(
        out,
        "ravel_ingest_pending_strict_acks",
        "Strict ingest requests holding a pending-ack permit until their durability acknowledgement, counted from request-head admission for OTLP HTTP, Remote Write and unary OTLP gRPC and from submit for other callers (OTAP, ravel-cli load), process-wide.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_ingest_pending_strict_acks",
        &[Label::Mode(mode)],
        snapshot.pending_strict_acks,
    );
    write_header(
        out,
        "ravel_ingest_pending_ack_shed_total",
        "Strict ingest writes refused by the process-wide pending strict-acknowledgement ceiling (--max-pending-strict-acks).",
        "counter",
    );
    write_sample(
        out,
        "ravel_ingest_pending_ack_shed_total",
        &[Label::Mode(mode)],
        snapshot.shed_total,
    );
}

/// The process-wide ingest buffer byte budget family (ADR-0069 decision 1,
/// amended): the current gauge of estimated buffered bytes plus in-flight
/// OTLP HTTP gzip and Remote Write snappy decode state, the configured
/// ceiling, and the cumulative shed counter. Mode-only labeled like `render_ingest_concurrency_family`
/// above: the budget is a single gauge shared across metrics/logs/traces
/// with no per-signal breakdown.
///
/// `ravel_ingest_buffer_bytes_limit` is `0` when the ceiling is unlimited
/// (`--max-ingest-buffer-bytes 0`), matching the flag's own "0 = unlimited"
/// convention; a scraper reads a `0` limit as "no ceiling", not "reject
/// everything".
fn render_ingest_buffer_budget_family(
    out: &mut String,
    mode: Mode,
    in_flight_bytes: u64,
    ceiling: u64,
    shed_total: u64,
) {
    write_header(
        out,
        "ravel_ingest_buffer_bytes",
        "Estimated buffered ingest bytes currently held across all tenants and signals, plus in-flight OTLP HTTP gzip and Remote Write snappy decode state (the process-wide ingest byte budget gauge, ADR-0069).",
        "gauge",
    );
    write_sample(
        out,
        "ravel_ingest_buffer_bytes",
        &[Label::Mode(mode)],
        in_flight_bytes,
    );
    write_header(
        out,
        "ravel_ingest_buffer_bytes_limit",
        "Configured ingest buffer byte budget ceiling (--max-ingest-buffer-bytes); 0 means unlimited.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_ingest_buffer_bytes_limit",
        &[Label::Mode(mode)],
        ceiling,
    );
    write_header(
        out,
        "ravel_ingest_buffer_shed_total",
        "Ingest requests shed before buffering by the process-wide ingest byte budget ceiling (--max-ingest-buffer-bytes).",
        "counter",
    );
    write_sample(
        out,
        "ravel_ingest_buffer_shed_total",
        &[Label::Mode(mode)],
        shed_total,
    );
}

/// Clamps the exposed `ravel_memory_budget_bytes` reading to `u64::MAX` when
/// `is_fallback` is set (the budget was sized on an unmeasured host,
/// `config::PERF_SOURCE_FALLBACK`). On that path `raw_limit` is
/// `ravel_memory::MemoryBudget::limit()`'s actual value: `u64::MAX` minus
/// the three hard cache carves (`DEFAULT_CACHE_MAX_BYTES` for each byte cache
/// and `DEFAULT_COLUMN_STATS_CACHE_MAX_BYTES` for the column-statistics
/// cache), not `u64::MAX` itself, which would leave the "unlimited" doc
/// claim on `ravel_memory_budget_bytes` unmet and a `== u64::MAX` dashboard
/// check permanently unmatched.
fn exposed_memory_budget_limit(raw_limit: u64, is_fallback: bool) -> u64 {
    if is_fallback { u64::MAX } else { raw_limit }
}

/// The ADR-1170 decisions 3/4 process memory budget family: the derived
/// ceiling, the reserved share per component, and the tenant handoff overlap
/// the same one `ravel_memory::MemoryBudget` tracks. Unconditional, like
/// `render_ingest_buffer_budget_family` above: `MetricsState::process_memory_budget`
/// is always built (`crate::start`), regardless of the `sql` feature or mode,
/// so this family renders in every build even where nothing yet reserves
/// against the budget.
///
/// `ravel_memory_budget_bytes` is the POST-carve remainder, not the pre-carve
/// `memory_budget_bytes` the startup log names: `main.rs` sizes
/// `ServerConfig::process_memory_budget_bytes` from
/// `ResolvedPerformanceDefaults::memory_remainder_bytes`, and this gauge
/// renders that one instance's `limit()`. That is the right quantity for a
/// budget accountant gauge (it is what reservations are refused against), but
/// both names appear in the startup log with a multi-GB gap between them, so
/// the HELP string below says which one this is.
///
/// It is `u64::MAX` when the process was built with no derived budget
/// (matching `ravel_memory::MemoryBudget::unlimited`'s own convention), not
/// `0`: a `0` ceiling would misread as "everything refused."
/// [`exposed_memory_budget_limit`] clamps that path before it reaches this
/// family.
///
/// `ravel_memory_reserved_bytes{component="fetch"}` is
/// `MemoryBudget::fetch_reserved()`: bytes currently held by a live
/// `ravel_memory::Reservation` (that method's doc lists who holds them),
/// including the catalog's snapshot-part and name-postings decode
/// reservations, cached or in flight, since `crate::start` builds the
/// catalog with `Catalog::with_memory_budget` on this same budget.
/// `component="sql"`
/// is `MemoryBudget::sql_reserved()`, the total minus the fetch share, i.e.
/// `TenantMemoryAccountant`'s raw-counter reservations -- never the whole
/// budget total, so the two samples never double-count each other. Both
/// paths share the one process-wide instance: `crate::query::build_app_state`
/// and `crate::query::build_sql_state` are wired to the SAME
/// `Arc<ravel_memory::MemoryBudget>` (ADR-1170 decisions 1/3/4). See
/// [`Label::MemoryComponent`]'s doc comment.
///
/// `ravel_memory_handoff_overlap_bytes` is `MemoryBudget::handoff_overlap()`:
/// the summed sizes of live fetch `Reservation`s that a fetcher marked handed
/// off (`Reservation::mark_handed_off`) because the bytes they cover are
/// routed through the ADR-0046 read cache. Whenever a cache is configured the
/// fetchers mark every hit and every miss, whether or not the cache admitted
/// the missed bytes, so this is the part of the budget's `component="fetch"`
/// share the cache's own byte cap may also count: it over-states that
/// overlap by any miss the cache declined to keep. Each marked reservation
/// contributes its full size exactly once, from the mark until the
/// reservation drops; a cache eviction in between does not lower it, and the
/// drop clears it whether or not the cache still holds the bytes. It is a subset of
/// `component="fetch"`, never added to the reserved total: the budget counts
/// those bytes once, and this gauge says how many of them went through the
/// cache. It reads `0` when no read cache is configured.
fn render_memory_budget_family(out: &mut String, mode: Mode, budget: MemoryBudgetSnapshot) {
    write_header(
        out,
        "ravel_memory_budget_bytes",
        "Ceiling of the ADR-1170 shared SQL/fetch memory budget: the startup log's memory_remainder_bytes, which is memory_budget_bytes minus memory_hard_caps_bytes (the three resolved cache ceilings; the record caches charge this budget for what they hold instead of carving their own), NOT the pre-carve memory_budget_bytes that log line names; u64::MAX means unlimited.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_memory_budget_bytes",
        &[Label::Mode(mode)],
        budget.limit,
    );

    write_header(
        out,
        "ravel_memory_reserved_bytes",
        "Bytes currently reserved against the ADR-1170 process memory budget, by component. component=\"sql\" is TenantMemoryAccountant's raw-counter share, component=\"fetch\" is bytes held by a live Reservation (the fetchers and the catalog's snapshot-part and name-postings decodes among others; see MemoryBudget::fetch_reserved in ravel-memory for the list); the two are disjoint. They sum to the budget's reserved total when no reservation is changing; while fetch reservations change during a scrape, each figure can be off by the summed sizes of the reservations that changed.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_memory_reserved_bytes",
        &[
            Label::Mode(mode),
            Label::MemoryComponent(MemoryComponent::Sql),
        ],
        budget.sql_reserved,
    );
    write_sample(
        out,
        "ravel_memory_reserved_bytes",
        &[
            Label::Mode(mode),
            Label::MemoryComponent(MemoryComponent::Fetch),
        ],
        budget.fetch_reserved,
    );

    write_header(
        out,
        "ravel_memory_handoff_overlap_bytes",
        "Bytes of live fetch reservations marked handed off to the ADR-0046 read cache (Reservation::mark_handed_off): every cache hit and every cache miss while a cache is configured, whether or not the cache admitted the missed bytes, so an upper bound on what component=\"fetch\" and the cache's own byte cap both count; each counts at full size from the mark until the reservation drops, regardless of cache eviction. A subset of component=\"fetch\", not an addition to it; 0 when no read cache is configured.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_memory_handoff_overlap_bytes",
        &[Label::Mode(mode)],
        budget.handoff_overlap,
    );
}

/// Both ADR-1702 CPU gates' counters, read once per scrape.
#[derive(Debug, Clone)]
pub struct CpuGatesSnapshot {
    pub read: ravel_cpu_gate::CpuGateSnapshot<ravel_cpu_gate::ReadSite>,
    pub write: ravel_cpu_gate::CpuGateSnapshot<ravel_cpu_gate::WriteSite>,
}

impl CpuGatesSnapshot {
    pub fn from_gates(gates: &crate::cpu_gates::CpuGates) -> Self {
        CpuGatesSnapshot {
            read: gates.read.snapshot(),
            write: gates.write.snapshot(),
        }
    }
}

/// One gate's whole-gate figures, with its site samples already labelled, so
/// [`render_cpu_gate_family`] writes each family's header once and then one
/// sample per gate beneath it.
struct CpuGateRow {
    gate: Label,
    permits: u64,
    running: u64,
    queued: u64,
    wait_nanos_sum: u64,
    wait_count: u64,
    run_nanos_sum: u64,
    run_count: u64,
    abandoned: u64,
    sites: Vec<CpuGateSiteRow>,
}

/// One call site's per-site counters, with its `site` label.
struct CpuGateSiteRow {
    site: Label,
    jobs: u64,
    inline: u64,
    handoff_nanos_sum: u64,
    handoff_count: u64,
    return_nanos_sum: u64,
    return_count: u64,
}

/// Reads one whole-gate figure off a [`CpuGateRow`].
type GateFigure = fn(&CpuGateRow) -> u64;
/// Reads one summary's nanosecond sum and count off a [`CpuGateRow`].
type GateSumCount = fn(&CpuGateRow) -> (u64, u64);
/// Reads one per-site figure off a [`CpuGateSiteRow`].
type SiteFigure = fn(&CpuGateSiteRow) -> u64;
/// Reads one per-site summary's nanosecond sum and count off a
/// [`CpuGateSiteRow`].
type SiteSumCount = fn(&CpuGateSiteRow) -> (u64, u64);

impl CpuGateRow {
    fn new<S: ravel_cpu_gate::GateSite>(
        snapshot: &ravel_cpu_gate::CpuGateSnapshot<S>,
        site_label: fn(S) -> Label,
    ) -> Self {
        CpuGateRow {
            gate: Label::CpuGate(snapshot.gate),
            permits: u64::try_from(snapshot.permits).unwrap_or(u64::MAX),
            running: snapshot.running,
            queued: snapshot.queued,
            wait_nanos_sum: snapshot.wait_nanos_sum,
            wait_count: snapshot.wait_count,
            run_nanos_sum: snapshot.run_nanos_sum,
            run_count: snapshot.run_count,
            abandoned: snapshot.abandoned,
            sites: snapshot
                .sites
                .iter()
                .map(|site| CpuGateSiteRow {
                    site: site_label(site.site),
                    jobs: site.jobs,
                    inline: site.inline,
                    handoff_nanos_sum: site.handoff_nanos_sum,
                    handoff_count: site.handoff_count,
                    return_nanos_sum: site.return_nanos_sum,
                    return_count: site.return_count,
                })
                .collect(),
        }
    }
}

/// The ADR-1702 decision 11 CPU gate families. Every sample carries `{mode,
/// gate}`; the per-site counters and summaries add `site`, one sample for
/// every site in that gate's closed set, zero included. A rising mean wait
/// (`wait_seconds_sum / wait_seconds_count` over a window) with `running` at
/// `permits` means the node is CPU-bound on decode.
///
/// The wait and run pairs are summaries with no quantiles: `_sum` and
/// `_count` under one `summary` header, the shape Prometheus reads a mean
/// from. A wait is counted when it ends with a permit, so a waiter dropped in
/// the queue adds to neither. `abandoned_total` counts started jobs whose
/// waiter was gone when they returned.
///
/// The per-site `handoff_seconds` and `return_seconds` summaries (the ADR-1702
/// handoff and post-return amendment) time a gated job's trip onto the blocking
/// pool and back: from `spawn_blocking` to the job's first instruction, and
/// from its last instruction to the caller resuming. Inline jobs add to
/// neither.
fn render_cpu_gate_family(out: &mut String, mode: Mode, gates: &CpuGatesSnapshot) {
    let rows = [
        CpuGateRow::new(&gates.read, Label::ReadGateSite),
        CpuGateRow::new(&gates.write, Label::WriteGateSite),
    ];
    let nanos_to_seconds = |nanos: u64| nanos as f64 / 1_000_000_000.0;
    let gauges: [(&str, &str, GateFigure); 3] = [
        (
            "ravel_cpu_gate_permits",
            "Jobs this CPU gate may run at once (--cpu-gate-read-permits, --cpu-gate-write-permits).",
            |row| row.permits,
        ),
        (
            "ravel_cpu_gate_running",
            "Jobs holding a CPU gate permit right now, including a job whose waiter is gone.",
            |row| row.running,
        ),
        (
            "ravel_cpu_gate_queued",
            "Callers waiting for a CPU gate permit right now.",
            |row| row.queued,
        ),
    ];
    for (name, help, value) in gauges {
        write_header(out, name, help, "gauge");
        for row in &rows {
            write_sample(
                out,
                name,
                &[Label::Mode(mode), row.gate.clone()],
                value(row),
            );
        }
    }

    let summaries: [(&str, &str, GateSumCount); 2] = [
        (
            "ravel_cpu_gate_wait_seconds",
            "Time callers waited for a CPU gate permit, over waits that got one.",
            |row| (row.wait_nanos_sum, row.wait_count),
        ),
        (
            "ravel_cpu_gate_run_seconds",
            "Time CPU gate jobs ran on the blocking pool.",
            |row| (row.run_nanos_sum, row.run_count),
        ),
    ];
    for (name, help, value) in summaries {
        write_header(out, name, help, "summary");
        let sum_name = format!("{name}_sum");
        let count_name = format!("{name}_count");
        for row in &rows {
            let (nanos, count) = value(row);
            let labels = [Label::Mode(mode), row.gate.clone()];
            write_sample_f64(out, &sum_name, &labels, nanos_to_seconds(nanos));
            write_sample(out, &count_name, &labels, count);
        }
    }

    write_header(
        out,
        "ravel_cpu_gate_abandoned_total",
        "CPU gate jobs that ran to completion after their caller stopped waiting; the result was discarded.",
        "counter",
    );
    for row in &rows {
        write_sample(
            out,
            "ravel_cpu_gate_abandoned_total",
            &[Label::Mode(mode), row.gate.clone()],
            row.abandoned,
        );
    }

    let per_site: [(&str, &str, SiteFigure); 2] = [
        (
            "ravel_cpu_gate_jobs_total",
            "Jobs a call site ran on the blocking pool through a CPU gate permit.",
            |site| site.jobs,
        ),
        (
            "ravel_cpu_gate_inline_total",
            "Jobs a call site ran inline because they were below the CPU gate's inline floor.",
            |site| site.inline,
        ),
    ];
    for (name, help, value) in per_site {
        write_header(out, name, help, "counter");
        for row in &rows {
            for site in &row.sites {
                write_sample(
                    out,
                    name,
                    &[Label::Mode(mode), row.gate.clone(), site.site.clone()],
                    value(site),
                );
            }
        }
    }

    let per_site_summaries: [(&str, &str, SiteSumCount); 2] = [
        (
            "ravel_cpu_gate_handoff_seconds",
            "Time from handing a CPU gate job to the blocking pool to its first instruction there, per call site.",
            |site| (site.handoff_nanos_sum, site.handoff_count),
        ),
        (
            "ravel_cpu_gate_return_seconds",
            "Time from a CPU gate job's last instruction to its waiting caller resuming, per call site.",
            |site| (site.return_nanos_sum, site.return_count),
        ),
    ];
    for (name, help, value) in per_site_summaries {
        write_header(out, name, help, "summary");
        let sum_name = format!("{name}_sum");
        let count_name = format!("{name}_count");
        for row in &rows {
            for site in &row.sites {
                let (nanos, count) = value(site);
                let labels = [Label::Mode(mode), row.gate.clone(), site.site.clone()];
                write_sample_f64(out, &sum_name, &labels, nanos_to_seconds(nanos));
                write_sample(out, &count_name, &labels, count);
            }
        }
    }
}

/// The stable tokio `RuntimeMetrics` figures ADR-1702 decision 11 names, read
/// from the runtime serving the scrape. `worker_busy_nanos` is `None` on a
/// target without 64-bit atomics, where tokio does not provide it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeSnapshot {
    pub workers: usize,
    pub alive_tasks: usize,
    pub global_queue_depth: usize,
    pub worker_busy_nanos: Option<Vec<u64>>,
}

impl RuntimeSnapshot {
    /// The current runtime's figures, or `None` outside a runtime.
    pub fn current() -> Option<Self> {
        let metrics = tokio::runtime::Handle::try_current().ok()?.metrics();
        let workers = metrics.num_workers();
        #[cfg(target_has_atomic = "64")]
        let worker_busy_nanos = Some(
            (0..workers)
                .map(|worker| {
                    u64::try_from(metrics.worker_total_busy_duration(worker).as_nanos())
                        .unwrap_or(u64::MAX)
                })
                .collect(),
        );
        #[cfg(not(target_has_atomic = "64"))]
        let worker_busy_nanos = None;
        Some(RuntimeSnapshot {
            workers,
            alive_tasks: metrics.num_alive_tasks(),
            global_queue_depth: metrics.global_queue_depth(),
            worker_busy_nanos,
        })
    }
}

/// The ADR-1702 decision 11 tokio runtime families, all `{mode}` except the
/// per-worker busy counter, which adds a `worker` index bounded by the
/// runtime's worker count. Omitted when the scrape runs outside a runtime.
fn render_runtime_family(out: &mut String, mode: Mode, runtime: &RuntimeSnapshot) {
    let to_u64 = |value: usize| u64::try_from(value).unwrap_or(u64::MAX);
    for (name, help, value) in [
        (
            "ravel_runtime_workers",
            "Worker threads of the tokio runtime serving this process.",
            runtime.workers,
        ),
        (
            "ravel_runtime_alive_tasks",
            "Tasks alive on the tokio runtime right now.",
            runtime.alive_tasks,
        ),
        (
            "ravel_runtime_global_queue_depth",
            "Tasks waiting in the tokio runtime's global queue right now.",
            runtime.global_queue_depth,
        ),
    ] {
        write_header(out, name, help, "gauge");
        write_sample(out, name, &[Label::Mode(mode)], to_u64(value));
    }

    if let Some(busy) = &runtime.worker_busy_nanos {
        write_header(
            out,
            "ravel_runtime_worker_busy_seconds_total",
            "Time each tokio runtime worker spent busy, cumulative.",
            "counter",
        );
        for (index, nanos) in busy.iter().enumerate() {
            if let Some(worker) = Label::runtime_worker(index, runtime.workers) {
                write_sample_f64(
                    out,
                    "ravel_runtime_worker_busy_seconds_total",
                    &[Label::Mode(mode), worker],
                    *nanos as f64 / 1_000_000_000.0,
                );
            }
        }
    }
}

/// The decoded column-block cache's figures read at scrape time (ADR-3326).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodedCacheMetrics {
    pub resident_bytes: u64,
    pub max_bytes: u64,
    pub entries: u64,
    pub counters: ravel_logseg::decoded_cache::DecodedCacheSnapshot,
    pub pressure: ravel_logseg::decoded_cache::PressureSnapshot,
    pub expired_drops: u64,
}

impl DecodedCacheMetrics {
    pub fn of(cache: &ravel_logseg::decoded_cache::DecodedColumnCache) -> Self {
        DecodedCacheMetrics {
            resident_bytes: cache.resident_bytes(),
            max_bytes: cache.max_bytes(),
            entries: cache.len() as u64,
            counters: cache.process_counters(),
            pressure: cache.pressure_counters(),
            expired_drops: cache.expired_drops(),
        }
    }
}

/// The ADR-3326 decoded column-block cache families, `{mode}` only: occupancy
/// as gauges, and the process-wide hit, miss, admission, eviction, ghost-hit,
/// margin-skip, pressure-eviction and age-drop counts as counters.
fn render_decoded_cache_family(out: &mut String, mode: Mode, m: &DecodedCacheMetrics) {
    let gauges = [
        (
            "ravel_decoded_cache_resident_bytes",
            "Bytes of decoded columns the decoded column-block cache's index holds.",
            m.resident_bytes,
        ),
        (
            "ravel_decoded_cache_max_bytes",
            "The decoded column-block cache's ceiling (--decoded-cache-max-bytes).",
            m.max_bytes,
        ),
        (
            "ravel_decoded_cache_entries",
            "Decoded columns the decoded column-block cache's index holds.",
            m.entries,
        ),
    ];
    for (name, help, value) in gauges {
        write_header(out, name, help, "gauge");
        write_sample(out, name, &[Label::Mode(mode)], value);
    }
    let counters = [
        (
            "ravel_decoded_cache_hits_total",
            "Decoded columns served from the decoded column-block cache.",
            m.counters.hits,
        ),
        (
            "ravel_decoded_cache_misses_total",
            "Decoded-column lookups the decoded column-block cache could not serve.",
            m.counters.misses,
        ),
        (
            "ravel_decoded_cache_admissions_total",
            "Decoded columns admitted to the decoded column-block cache.",
            m.counters.admissions,
        ),
        (
            "ravel_decoded_cache_evictions_total",
            "Entries the decoded column-block cache's CLOCK evicted to make room for an admission.",
            m.counters.evictions,
        ),
        (
            "ravel_decoded_cache_ghost_hits_total",
            "Second touches by a bulk scan that found the column on the ghost list and admitted it.",
            m.counters.ghost_hits,
        ),
        (
            "ravel_decoded_cache_margin_skips_total",
            "Admissions skipped because reserving the entry would leave less than the admission margin unreserved.",
            m.counters.margin_skips,
        ),
        (
            "ravel_decoded_cache_pressure_evictions_total",
            "Entries the memory budget's evictor dropped to satisfy a refused reservation.",
            m.pressure.evictions,
        ),
        (
            "ravel_decoded_cache_expired_drops_total",
            "Entries dropped for exceeding the age bound, at access or by the periodic sweep.",
            m.expired_drops,
        ),
    ];
    for (name, help, value) in counters {
        write_header(out, name, help, "counter");
        write_sample(out, name, &[Label::Mode(mode)], value);
    }
}

/// The ADR-1702 decision 11 heartbeat age, `{mode}` only: time since the
/// heartbeat task on the main runtime last beat, rendered in every mode.
fn render_heartbeat_age_family(out: &mut String, mode: Mode, age: std::time::Duration) {
    write_header(
        out,
        "ravel_health_heartbeat_age_seconds",
        "Time since the main runtime's heartbeat task last ran. It beats every second; a growing value means the main runtime is not scheduling the heartbeat task.",
        "gauge",
    );
    write_sample_f64(
        out,
        "ravel_health_heartbeat_age_seconds",
        &[Label::Mode(mode)],
        age.as_secs_f64(),
    );
}

/// The key-index router's process totals (ADR-3692 decision 7), read from
/// `ravel_query::key_index_route`'s globals: parts per routed signal and
/// outcome, and leaf GETs per routed signal.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyIndexRouteTotals {
    parts: Vec<(
        Signal,
        ravel_query::key_index_route::KeyIndexPartOutcome,
        u64,
    )>,
    leaf_gets: Vec<(Signal, u64)>,
}

impl KeyIndexRouteTotals {
    fn read() -> Self {
        use ravel_query::key_index_route::{
            KeyIndexPartOutcome, key_index_leaf_gets_total, key_index_parts_total,
            key_index_routed_signals,
        };
        let signals = key_index_routed_signals();
        KeyIndexRouteTotals {
            parts: signals
                .iter()
                .flat_map(|signal| {
                    KeyIndexPartOutcome::ALL.iter().map(|outcome| {
                        (*signal, *outcome, key_index_parts_total(*signal, *outcome))
                    })
                })
                .collect(),
            leaf_gets: signals
                .iter()
                .map(|signal| (*signal, key_index_leaf_gets_total(*signal)))
                .collect(),
        }
    }
}

/// The key-index router family (ADR-3692 decision 7): every part a trace or
/// log key lookup, or a PromQL selector's equality value, routed, by the outcome that settled it, and the leaf GETs
/// the routing issued. Every routed signal and outcome renders, zeros
/// included, so a rate over `outcome="covered"` exists before the first
/// lookup. Labels are `{mode, signal}` and `outcome`, all closed sets.
fn render_key_index_route_family(out: &mut String, mode: Mode, totals: &KeyIndexRouteTotals) {
    write_header(
        out,
        "ravel_query_key_index_parts_total",
        "Catalog parts the key-index router settled for an exact-key lookup or a PromQL equality value, by signal and outcome: covered parts answered from their leaves; every other outcome sends the part's segments to the per-object probe.",
        "counter",
    );
    for (signal, outcome, parts) in &totals.parts {
        write_sample(
            out,
            "ravel_query_key_index_parts_total",
            &[
                Label::Mode(mode),
                Label::Signal(*signal),
                Label::KeyIndexOutcome(*outcome),
            ],
            *parts,
        );
    }
    write_header(
        out,
        "ravel_query_key_index_leaf_gets_total",
        "Key-index leaf GETs the router issued for exact-key lookups and PromQL equality values, by signal, including those of a routing pass dropped before it finished.",
        "counter",
    );
    for (signal, gets) in &totals.leaf_gets {
        write_sample(
            out,
            "ravel_query_key_index_leaf_gets_total",
            &[Label::Mode(mode), Label::Signal(*signal)],
            *gets,
        );
    }
}

/// The count-index family (ADR-5255 decision 12): outputs of `has_word`
/// counts answered with `--count-index-reads` on, cumulative, one sample per
/// outcome with zeros included. `covered` outputs were counted from the
/// index and `erasure_pending` ones verified against bodies; every other
/// `reason` names why that output fell back to the scan.
fn render_count_index_family(
    out: &mut String,
    mode: Mode,
    outputs: &[(ravel_query::count_index_read::CountIndexOutcome, u64)],
) {
    write_header(
        out,
        "ravel_logs_count_index_outputs_total",
        "Count-index outputs of has_word counts, by outcome: covered answered from the index, erasure_pending verified against bodies, any other reason fell back to the scan.",
        "counter",
    );
    for (outcome, n) in outputs {
        write_sample(
            out,
            "ravel_logs_count_index_outputs_total",
            &[
                Label::Mode(mode),
                Label::Signal(Signal::Logs),
                Label::CountIndexOutcome(*outcome),
            ],
            *n,
        );
    }
}

/// The logs prune-selectivity family (ADR-0049):
/// blocks the logs scans saw, survived, and pruned by postings, cumulative
/// across queries. Reads the `LogsScanExec` DataFusion counters that
/// `ravel-sql` surfaces on `SqlOutcome::stats`, folded into a process-global by
/// the SQL endpoint. Selectivity is `blocks_survived / blocks_total` (blocks
/// surviving over blocks total); the raw counters are exposed so a scraper
/// derives the ratio over any window. Every sample carries only `{mode,
/// signal}` (the ADR-0044 allowlist), and `signal` is always `logs`: only the
/// logs scan publishes these counters.
fn render_query_postings_family(out: &mut String, mode: Mode, blocks: (u64, u64, u64)) {
    let (total, survived, pruned_by_postings) = blocks;
    let labels = [Label::Mode(mode), Label::Signal(Signal::Logs)];

    write_header(
        out,
        "ravel_logs_prune_blocks_total",
        "Blocks the logs scans considered before postings pruning, cumulative (the denominator of prune selectivity).",
        "counter",
    );
    write_sample(out, "ravel_logs_prune_blocks_total", &labels, total);

    write_header(
        out,
        "ravel_logs_prune_blocks_survived_total",
        "Blocks that survived postings pruning and were scanned, cumulative (the numerator of prune selectivity: survived over total).",
        "counter",
    );
    write_sample(
        out,
        "ravel_logs_prune_blocks_survived_total",
        &labels,
        survived,
    );

    write_header(
        out,
        "ravel_logs_prune_blocks_pruned_by_postings_total",
        "Blocks dropped by the POSTINGS index before scanning, cumulative (ADR-0049).",
        "counter",
    );
    write_sample(
        out,
        "ravel_logs_prune_blocks_pruned_by_postings_total",
        &labels,
        pruned_by_postings,
    );
}

/// The declared-typed-attribute-column staleness family (ADR-0090 decision 2):
/// query-time resolutions of a tenant's declared `logs` columns that were
/// served from a stale cache entry, a backoff-suppressed read, a failed
/// `TenantConfig` read, or a malformed durable declaration, cumulative.
///
/// Nonzero means at least one query planned against a declaration that is not
/// the durable one: a newly written declaration is not in effect yet, and two
/// query replicas can disagree about a tenant's `logs` schema. A brief blip
/// after a config write is expected (the staleness horizon); a counter that
/// keeps climbing means the config object is unreadable and the operations
/// guide pages on it. Process-global atomic read from
/// [`crate::typed_attr_metrics`], single source, and `signal` is always `logs`:
/// declared typed attribute columns exist only on the `logs` table.
fn render_typed_attr_columns_family(out: &mut String, mode: Mode, stale_fallbacks: u64) {
    write_header(
        out,
        "ravel_typed_attr_columns_stale_fallback_total",
        "Declared typed attribute column resolutions served from a stale cache entry or a failed TenantConfig read, cumulative (ADR-0090 decision 2).",
        "counter",
    );
    write_sample(
        out,
        "ravel_typed_attr_columns_stale_fallback_total",
        &[Label::Mode(mode), Label::Signal(Signal::Logs)],
        stale_fallbacks,
    );
}

/// The per-process metric-metadata cache family (ADR-0085 decision 1 read
/// path), read at scrape time from
/// [`ravel_query::http::MetadataCache::counters`]. The cache serves
/// `/api/v1/metadata` at one GET per (tenant, refresh horizon, process); these
/// four cumulative counters expose its hit rate and refresh health so an
/// operator can see the cache is doing its job and that background refreshes are
/// not silently failing (a climbing `refresh_errors_total` means the record is
/// becoming unreadable while stale data is still served).
///
/// Every sample carries only `{mode}` (the ADR-0044 allowlist): the cache is one
/// process-global structure over every tenant it has answered for, with no
/// per-tenant or per-signal breakdown to render, the same mode-only shape as
/// [`render_durable_auth_family`]. Rendered only when the process built a cache
/// (a request-serving mode, `Mode::All`/`Mode::Query`); a process without one
/// omits the whole `query_metadata_cache_*` family. All four are cumulative
/// totals, so each name carries the `_total` suffix.
fn render_metadata_cache_family(out: &mut String, mode: Mode, counters: &MetadataCacheCounters) {
    write_header(
        out,
        "query_metadata_cache_hits_total",
        "Metric-metadata requests served from an already-cached tenant record, fresh or stale (ADR-0085 decision 1).",
        "counter",
    );
    write_sample(
        out,
        "query_metadata_cache_hits_total",
        &[Label::Mode(mode)],
        counters.hits,
    );

    write_header(
        out,
        "query_metadata_cache_misses_total",
        "Metric-metadata requests that found no cached record and did an inline fill GET (ADR-0085 decision 1).",
        "counter",
    );
    write_sample(
        out,
        "query_metadata_cache_misses_total",
        &[Label::Mode(mode)],
        counters.misses,
    );

    write_header(
        out,
        "query_metadata_cache_refreshes_total",
        "Background metric-metadata refreshes started by a past-horizon request that won the single-flight; includes refreshes that later errored (ADR-0085 decision 1).",
        "counter",
    );
    write_sample(
        out,
        "query_metadata_cache_refreshes_total",
        &[Label::Mode(mode)],
        counters.refreshes,
    );

    write_header(
        out,
        "query_metadata_cache_refresh_errors_total",
        "Background metric-metadata refreshes that failed their GET or decode; the stale record keeps being served and the client never sees the error (ADR-0085 decision 1).",
        "counter",
    );
    write_sample(
        out,
        "query_metadata_cache_refresh_errors_total",
        &[Label::Mode(mode)],
        counters.refresh_errors,
    );
}

/// The `shard_count` provisioning family (ADR-0050 section 5, EC5; ADR-0082).
///
/// `ravel_provisioning_shard_count_mismatch_total` counts hard provisioning
/// failures: an unreadable record (corrupt or a future format version), a
/// decodable record whose generation history fails structural validation
/// (`CorruptGenerations`: a scalar/generation-0 mismatch or a nonzero first
/// activation hour), or pre-ADR data a lower `shard_count` would hide, caught
/// on a dynamic tenant's first touch or on the maintain per-tenant loop. A
/// nonzero value means at least one tenant failed a hard provisioning check:
/// either an existing record could not be validated, or an adoption was
/// refused before any record was written; the operations guide pages on any
/// increase.
///
/// `ravel_provisioning_shard_count_drift_total` counts the ADR-0082 case: a
/// decodable record with a structurally valid generation history whose
/// recorded generation-0 `shard_count` differs from this process's live
/// `--shards` default (a `CorruptGenerations` record fails hard above and is
/// never counted here). That drift is tolerated (routing uses the
/// record's own generation history), so it is an informational signal, not a
/// failure. Both are process-global atomic reads with no labels beyond mode.
fn render_provisioning_family(
    out: &mut String,
    mode: Mode,
    shard_count_mismatches: u64,
    shard_count_drifts: u64,
) {
    write_header(
        out,
        "ravel_provisioning_shard_count_mismatch_total",
        "Provisioning checks that failed hard: an unreadable record, a decodable record with a structurally invalid generation history, or pre-ADR data a lower shard_count would hide (ADR-0050 section 5). A recorded shard_count that merely differs from the live default is tolerated and counted by ravel_provisioning_shard_count_drift_total instead.",
        "counter",
    );
    write_sample(
        out,
        "ravel_provisioning_shard_count_mismatch_total",
        &[Label::Mode(mode)],
        shard_count_mismatches,
    );
    write_header(
        out,
        "ravel_provisioning_shard_count_drift_total",
        "Provisioning validations where a decodable record with a structurally valid generation history had a recorded shard_count that differed from the live --shards default; the drift is tolerated and routing uses the record's own generation history (ADR-0082).",
        "counter",
    );
    write_sample(
        out,
        "ravel_provisioning_shard_count_drift_total",
        &[Label::Mode(mode)],
        shard_count_drifts,
    );
}

/// The erasure-dominance family (docs/catalog-and-mvcc.md step 3, #4449),
/// read from the process-global counters in [`ravel_catalog`] that every
/// bucket resolution in the process counts into.
///
/// `ravel_catalog_dominated_compaction_records_total` counts version 1
/// compaction records dropped because one live erasure rewrite covers every
/// input they name: a compaction that published beside the rewrite. Each such
/// record is counted once per resolution that drops it, so a record still
/// present is counted again by each later resolve until the sweep reclaims it.
/// The sweep's own dominance evaluation does not count.
///
/// `ravel_catalog_erasure_overlap_conflicts_total` counts compaction records of
/// either version, not dominated and named by no rewrite's chain, that share
/// inputs with a live rewrite that does not cover all of them, each
/// once per resolution however many rewrites it overlaps. Such a record is not dropped and the bucket may serve rows
/// the rewrite erased or serve rows twice; each pair is logged at WARN with the
/// bucket and both record keys, without repeating a recently logged pair.
fn render_erasure_dominance_family(
    out: &mut String,
    mode: Mode,
    dominated_records: u64,
    overlap_conflicts: u64,
) {
    write_header(
        out,
        "ravel_catalog_dominated_compaction_records_total",
        "Version 1 compaction records a bucket resolution dropped because one live erasure rewrite covers every input they name (#4449). Each record is counted once per resolution that drops it, so a record still present counts again on every later resolution.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_dominated_compaction_records_total",
        &[Label::Mode(mode)],
        dominated_records,
    );
    write_header(
        out,
        "ravel_catalog_erasure_overlap_conflicts_total",
        "Compaction records of either version, not dominated and named by no rewrite's chain, that a bucket resolution found sharing inputs with a live erasure rewrite that does not cover all of them. Each record is counted once per resolution that finds it, so a record still present counts again on every later resolution. The record is not dropped; each pair is logged at WARN without repeating a recently logged pair.",
        "counter",
    );
    write_sample(
        out,
        "ravel_catalog_erasure_overlap_conflicts_total",
        &[Label::Mode(mode)],
        overlap_conflicts,
    );
}

/// The ADR-1746 writer-policy family, one sample per format family under
/// `{mode, family}`: the startup gauge of buckets whose recorded floor is
/// above what this build writes, publishes refused below a floor, and
/// flushes and runs opened below one under `--write-below-format-floor`. Read from
/// the process-wide [`ravel_ingest::format_floor_metrics`], which every
/// writer role in the process counts into; zero in a mode that writes nothing.
fn render_format_floor_family(
    out: &mut String,
    mode: Mode,
    families: &[ravel_ingest::FormatFloorFamilySnapshot],
) {
    write_header(
        out,
        "ravel_format_floor_above_writer",
        "(tenant, signal) buckets the startup check found with a recorded format floor above the newest version this build writes, by format family (ADR-1746 decision 3). Set once at startup for the statically-known tenants.",
        "gauge",
    );
    for f in families {
        write_sample(
            out,
            "ravel_format_floor_above_writer",
            &[Label::Mode(mode), Label::FormatFamily(f.family)],
            f.above_writer,
        );
    }
    write_header(
        out,
        "ravel_format_floor_refused_total",
        "Publishes refused because the object's format version would be below the bucket's recorded floor for its family: ingest writes refused at admission, ingest flushes refused at flush open, and maintenance compactions and erasure rewrites refused before their claim (ADR-1746 decision 4). Format migrations and re-encodes run only in ravel-cli, which renders no /metrics, and are not counted here.",
        "counter",
    );
    for f in families {
        write_sample(
            out,
            "ravel_format_floor_refused_total",
            &[Label::Mode(mode), Label::FormatFamily(f.family)],
            f.refused,
        );
    }
    write_header(
        out,
        "ravel_format_floor_writes_below_total",
        "Ingest flushes opened, and maintenance compactions and erasure rewrites started, below the bucket's recorded format floor under --write-below-format-floor (ADR-1746 decision 5). Counted when the flush opens or the run passes its floor check, so one that then fails before its PUT still counts; each one that publishes contradicts the floor.",
        "counter",
    );
    for f in families {
        write_sample(
            out,
            "ravel_format_floor_writes_below_total",
            &[Label::Mode(mode), Label::FormatFamily(f.family)],
            f.writes_below,
        );
    }
}

/// Store-reachability probe family (ADR-0050 section 7, EC7; issue #1728):
/// the `ravel_store_reachable` gauge (1 = the background probe currently
/// reports the store reachable, 0 = unhealthy after `store_probe::K`
/// consecutive failures), the `ravel_store_probe_failures_total` counter
/// (every failed probe cycle, monotonic), and the
/// `ravel_store_probe_last_run_timestamp_seconds` liveness gauge (unix time
/// the probe task last completed a cycle, whatever its outcome). All three
/// are process-global atomic reads from [`crate::store_probe`], single source
/// and no labels, the same shape as the tenancy and provisioning families
/// above. Exported unconditionally so an operator sees a store outage, or a
/// dead probe task, on a metrics-only monitoring setup, even where nothing
/// consumes `/readyz`.
///
/// The first two gauges are only written while the probe task is alive: if
/// `tokio::spawn`'s task in [`crate::store_probe::spawn`] dies, they freeze at
/// their last values and `/readyz` keeps reading a stale-but-plausible
/// answer. The last-run gauge is the one signal here that answers "is the
/// probe still running", by its AGE rather than its value; see the alert in
/// docs/guides/observability.md.
fn render_store_probe_family(
    out: &mut String,
    mode: Mode,
    reachable: bool,
    failures_total: u64,
    last_run_unix_ns: i64,
) {
    write_header(
        out,
        "ravel_store_reachable",
        "Whether the background store probe currently reports the object store reachable (1) or unhealthy after K consecutive failed probes (0), with hysteresis (ADR-0050 section 7).",
        "gauge",
    );
    write_sample(
        out,
        "ravel_store_reachable",
        &[Label::Mode(mode)],
        u64::from(reachable),
    );

    write_header(
        out,
        "ravel_store_probe_failures_total",
        "Store-reachability probe cycles that failed to GET sys/tenancy, monotonic (ADR-0050 section 7). Increments on every failed probe, whether or not it crossed the readiness threshold.",
        "counter",
    );
    write_sample(
        out,
        "ravel_store_probe_failures_total",
        &[Label::Mode(mode)],
        failures_total,
    );

    write_header(
        out,
        "ravel_store_probe_last_run_timestamp_seconds",
        // claim-allow: store-probe-zero -- this HELP line ships in /metrics
        // output, where the reader has no link to follow, so it carries a
        // one-line summary of the three causes rather than a pointer.
        "Unix time of the background store probe's last completed cycle or of its spawn, whichever is later; a cycle stamps it whether it succeeded or failed. A reading of 0 has three causes: no probe task in this process, a scrape inside the startup window before the probe is spawned, or a pre-1970 host clock, which a live probe re-stamps as 0 every interval (see the What 0 means section of docs/guides/observability.md). Its age is the probe-liveness signal: unlike ravel_store_reachable and ravel_store_probe_failures_total, which only move while the probe task is alive, this stops advancing the moment the task itself dies.",
        "gauge",
    );
    write_sample_f64(
        out,
        "ravel_store_probe_last_run_timestamp_seconds",
        &[Label::Mode(mode)],
        last_run_unix_ns as f64 / 1e9,
    );
}

/// The `ravel_shutdown_drain_overrun_total` counter (issue #1742): graceful
/// shutdowns this process ran past `--shutdown-timeout`, single source, no
/// labels, the same shape as [`render_store_probe_family`]. See
/// `Running::shutdown`'s reachability note: the client-facing listener stops
/// accepting new connections at the top of that function, before the drain
/// this counter measures even starts, so a scrape landing after that point
/// cannot open a new connection to observe a value this counter changes to.
/// Exported anyway because it is still genuinely rendered on `/metrics` (a
/// scrape already in flight, or one landing before shutdown begins, reads it
/// correctly) and it is the only machine-readable form of the fact the
/// accompanying log line also carries.
fn render_shutdown_family(out: &mut String, mode: Mode, drain_overrun_total: u64) {
    write_header(
        out,
        "ravel_shutdown_drain_overrun_total",
        "Graceful shutdowns this process ran past --shutdown-timeout (issue #1742), monotonic. Set only on the branch where the drain's outer timeout elapsed, never unconditionally after it.",
        "counter",
    );
    write_sample(
        out,
        "ravel_shutdown_drain_overrun_total",
        &[Label::Mode(mode)],
        drain_overrun_total,
    );
}

/// The `ravel_log_lines_dropped_total` counter (ADR-3853 F2), read from the
/// process's diagnostic log queue. Rendered in every mode.
fn render_log_lines_dropped_family(out: &mut String, mode: Mode, lines_dropped_total: u64) {
    write_header(
        out,
        "ravel_log_lines_dropped_total",
        "Diagnostic log lines this process did not write to stdout, monotonic: the bounded log queue was full, stdout returned an error, or the drain at exit ran out of time. A dropped line can be of any level, ERROR included.",
        "counter",
    );
    write_sample(
        out,
        "ravel_log_lines_dropped_total",
        &[Label::Mode(mode)],
        lines_dropped_total,
    );
}

#[cfg(feature = "agents")]
fn agents_store_phase_name(phase: ravel_agents_store::counters::Phase) -> &'static str {
    use ravel_agents_store::counters::Phase;
    match phase {
        Phase::Resolve => "resolve",
        Phase::Build => "build",
        Phase::Store => "store",
        Phase::Publish => "publish",
    }
}

/// The Ravel Agents families (ADR-3331 decision 9): one gauge per budget and
/// quota flag plus whether the agents router is mounted, then the
/// coordinators' turn counters and their store requests by publication phase,
/// summed over every tenant this process served. Exists only in an `agents`
/// build.
#[cfg(feature = "agents")]
pub(crate) fn render_agents_families(
    out: &mut String,
    mode: Mode,
    runtime: &crate::agents::AgentsRuntime,
) {
    let settings = &runtime.settings;
    let as_u64 = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
    for (name, help, value) in [
        (
            "ravel_agents_enabled",
            "Whether this process mounted the Ravel Agents routes (1) or not (0): 1 only with --agents in --mode all or --mode query.",
            u64::from(runtime.enabled()),
        ),
        (
            "ravel_agents_activation_concurrency_limit",
            "The --agents-activation-concurrency setting: most agents requests outside the long-poll routes this process serves at once; one more is refused with 503.",
            as_u64(settings.activation_concurrency),
        ),
        (
            "ravel_agents_poll_concurrency_limit",
            "The --agents-poll-concurrency setting: most worker/poll, result and call requests this process holds open at once; one more is refused with 503.",
            as_u64(settings.poll_concurrency),
        ),
        (
            "ravel_agents_memory_budget_bytes",
            "The --agents-memory-budget setting in bytes. Reported only; no reservation is taken from the process memory budget in this release.",
            settings.memory_budget_bytes,
        ),
        (
            "ravel_agents_max_agents",
            "The --agents-max-agents setting: most live agents one tenant may hold. Reported only; not enforced in this release.",
            settings.max_agents,
        ),
        (
            "ravel_agents_max_mailbox",
            "The --agents-max-mailbox setting: most accepted inputs one agent's mailbox may hold; a send past it is refused mailbox_full.",
            settings.max_mailbox,
        ),
        (
            "ravel_agents_max_state_bytes",
            "The --agents-max-state-bytes setting: most bytes of objects one agent's root may reference. Reported only; not enforced in this release.",
            settings.max_state_bytes,
        ),
        (
            "ravel_agents_max_receipts",
            "The --agents-max-receipts setting: most idempotency receipts one agent retains, enforced by the agent kernel.",
            settings.max_receipts,
        ),
        (
            "ravel_agents_max_timers",
            "The --agents-max-timers setting: most pending timers one agent may hold, enforced by the agent kernel.",
            settings.max_timers,
        ),
        (
            "ravel_agents_sweep_interval_ms",
            "The agents.sweep_interval_ms setting: milliseconds between one tenant's timer and directory sweeps in this process, 0 for none. A tenant is swept once this process has served it.",
            settings.sweep_interval_ms,
        ),
    ] {
        write_header(out, name, help, "gauge");
        write_sample(out, name, &[Label::Mode(mode)], value);
    }

    let snapshot = runtime.metrics();
    let (result_parked, result_notified, result_expired) = runtime.result_waits.snapshot();
    for (name, help, kind, value) in [
        (
            "ravel_agents_loaded",
            "Agents whose root a coordinator in this process holds loaded in memory.",
            "gauge",
            snapshot.agents_loaded,
        ),
        (
            "ravel_agents_turns_active",
            "Loaded agents whose root records an active turn.",
            "gauge",
            snapshot.turns_active,
        ),
        (
            "ravel_agents_turns_committed_total",
            "Turn completions this process published, including a lost acknowledgement confirmed by re-reading HEAD.",
            "counter",
            snapshot.turns_committed,
        ),
        (
            "ravel_agents_turns_failed_total",
            "FailTurn publications this process made, retryable or final.",
            "counter",
            snapshot.turns_failed,
        ),
        (
            "ravel_agents_turns_dead_lettered_total",
            "Inputs this process dead-lettered after their last attempt.",
            "counter",
            snapshot.turns_dead_lettered,
        ),
        (
            "ravel_agents_takeovers_total",
            "Takeover commands this process published.",
            "counter",
            snapshot.takeovers,
        ),
        (
            "ravel_agents_ownership_lost_refusals_total",
            "Commits, failures, heartbeats and activations refused ownership_lost because the caller's ownership moved on.",
            "counter",
            snapshot.ownership_lost_refusals,
        ),
        (
            "ravel_agents_incompatible_handler_refusals_total",
            "Polls and commands refused incompatible_handler for a handler pin mismatch.",
            "counter",
            snapshot.incompatible_handler_refusals,
        ),
        (
            "ravel_agents_outcome_unknown_resolved_total",
            "outcome_unknown errors the coordinator settled into the caller's answer, counted once the settle succeeds.",
            "counter",
            snapshot.outcome_unknown_resolved,
        ),
        (
            "ravel_agents_polls_waited_total",
            "Worker polls that found no work at first and waited.",
            "counter",
            snapshot.polls_waited,
        ),
        (
            "ravel_agents_result_waits_total",
            "result and call long polls that found their operation not yet terminal and waited.",
            "counter",
            result_parked,
        ),
        (
            "ravel_agents_result_wakes_total",
            "Waiting result and call long polls woken by a commit or cancel through this process, rather than by their periodic HEAD re-read.",
            "counter",
            result_notified,
        ),
        (
            "ravel_agents_result_wait_expiries_total",
            "result and call long polls that reached their wait deadline with the operation not terminal.",
            "counter",
            result_expired,
        ),
        (
            "ravel_agents_evidence_dropped_total",
            "Late effect results the evidence index did not list, because every slot held an effect still in doubt or the effect already listed 16. The result is stored; GET /api/v1/agents/effects/{effect} does not name it.",
            "counter",
            runtime.evidence_dropped(),
        ),
    ] {
        write_header(out, name, help, kind);
        write_sample(out, name, &[Label::Mode(mode)], value);
    }

    render_agents_projection_family(out, mode, runtime);

    let sweep = runtime.sweep_metrics();
    for (name, help, value) in [
        (
            "ravel_agents_sweep_passes_total",
            "Sweep passes this process ran, failed ones included: the interval sweep, worker polls and POST /api/v1/agents/sweep alike.",
            sweep.passes,
        ),
        (
            "ravel_agents_sweep_head_gets_total",
            "HEAD reads sweep passes issued themselves; the store's own reads count under ravel_agents_store_gets_total.",
            sweep.head_gets,
        ),
        (
            "ravel_agents_sweep_hints_read_total",
            "_wake hints in a due bucket that sweep passes acted on.",
            sweep.hints_read,
        ),
        (
            "ravel_agents_sweep_hints_deleted_total",
            "_wake hints sweep passes deleted after HEAD showed their timer settled.",
            sweep.hints_deleted,
        ),
        (
            "ravel_agents_sweep_timers_fired_total",
            "TimerFired replies published by the FireTimer CASes of sweep passes.",
            sweep.timers_fired,
        ),
        (
            "ravel_agents_sweep_agents_loaded_total",
            "Agents with work that sweep passes added to the dispatch set.",
            sweep.agents_loaded,
        ),
        (
            "ravel_agents_sweep_dir_entries_repaired_total",
            "Missing _dir entries sweep passes wrote back.",
            sweep.dir_entries_repaired,
        ),
        (
            "ravel_agents_sweep_directory_cycles_total",
            "Directory cycles sweep passes completed. One cycle walks _dir/ from its first entry to the end of the listing and reads every agent's HEAD once, which bounds how late a pass reaches an agent given work through another process.",
            sweep.directory_cycles,
        ),
    ] {
        write_header(out, name, help, "counter");
        write_sample(out, name, &[Label::Mode(mode)], value);
    }
    let name = "ravel_agents_sweep_last_directory_cycle_ms";
    write_header(
        out,
        name,
        "Milliseconds the last full directory cycle took on the coordinator's clock, from the pass that started it to the pass that reached the end of _dir/, the largest over tenants; 0 before the first. One cycle reads every agent's HEAD once.",
        "gauge",
    );
    write_sample(
        out,
        name,
        &[Label::Mode(mode)],
        sweep.last_directory_cycle_ms,
    );
    let name = "ravel_agents_sweep_list_pages_total";
    write_header(
        out,
        name,
        "LISTs sweep passes issued, by listing: wake over _wake/ hints, dir over the _dir/ agent directory.",
        "counter",
    );
    for (list, value) in [
        (AgentsSweepList::Wake, sweep.wake_list_pages),
        (AgentsSweepList::Dir, sweep.dir_list_pages),
    ] {
        write_sample(
            out,
            name,
            &[Label::Mode(mode), Label::AgentsSweepList(list)],
            value,
        );
    }

    render_agents_capacity_families(out, mode, runtime);

    use ravel_agents_store::counters::{Phase, PhaseCounts};
    let phases = [
        (Phase::Resolve, snapshot.store.resolve),
        (Phase::Build, snapshot.store.build),
        (Phase::Store, snapshot.store.store),
        (Phase::Publish, snapshot.store.publish),
    ];
    type Family = (&'static str, &'static str, fn(&PhaseCounts) -> u64);
    let families: [Family; 7] = [
        (
            "ravel_agents_store_gets_total",
            "Object-store GETs and head probes the agents store issued, by publication phase.",
            |c| c.get,
        ),
        (
            "ravel_agents_store_puts_total",
            "Create-if-absent and advisory object-store PUTs the agents store issued, by publication phase; HEAD creation counts here under publish.",
            |c| c.put,
        ),
        (
            "ravel_agents_store_cas_total",
            "Compare-and-swap HEAD writes the agents store issued, by publication phase, refused ones included.",
            |c| c.cas,
        ),
        (
            "ravel_agents_store_lists_total",
            "Object-store LIST calls the agents store issued, by publication phase.",
            |c| c.list,
        ),
        (
            "ravel_agents_store_conflicts_total",
            "Conditional writes the object store refused, by publication phase: a moved HEAD under publish, an already-written dependency under store.",
            |c| c.conflict,
        ),
        (
            "ravel_agents_store_bytes_in_total",
            "GET body bytes the agents store received, by publication phase: object bodies as the store backend returned them, every retry included, no wire overhead.",
            |c| c.bytes_in,
        ),
        (
            "ravel_agents_store_bytes_out_total",
            "PUT and CAS body bytes the agents store sent, by publication phase: object bodies as handed to the store backend, every retry included, no wire overhead.",
            |c| c.bytes_out,
        ),
    ];
    for (name, help, field) in families {
        write_header(out, name, help, "counter");
        for (phase, counts) in &phases {
            write_sample(
                out,
                name,
                &[Label::Mode(mode), Label::AgentsStorePhase(*phase)],
                field(counts),
            );
        }
    }
}

/// How close agents are to their lifetime caps (issue #3454): the fill each
/// tenant's last completed directory cycle measured, the highest ratio over
/// tenants and the near-cap counts summed, all 0 before the first cycle;
/// then the kernel's budget refusals by cap. No tenant or agent label.
#[cfg(feature = "agents")]
fn render_agents_capacity_families(
    out: &mut String,
    mode: Mode,
    runtime: &crate::agents::AgentsRuntime,
) {
    use ravel_agents_runtime::FILL_LISTS;
    let capacity = runtime.capacity_metrics();
    let fill = capacity.fill.unwrap_or_default();
    let name = "ravel_agents_index_fill_max_ratio";
    write_header(
        out,
        name,
        "The highest fill of any agent at the end of the last directory sweep cycle, by list: receipts over the receipt cap, and sealed index pages over max_index_pages for results, events and timers; the largest over tenants, 0 before the first cycle. Receipts refuse a send at 1. A guarded publish is refused earlier for results and events, once the list's sealed pages plus the pages kept in reserve for queued inputs and pending effects would pass max_index_pages.",
        "gauge",
    );
    for (list, value) in FILL_LISTS.into_iter().zip(fill.max_ratio) {
        write_sample_f64(
            out,
            name,
            &[Label::Mode(mode), Label::AgentsFillList(list)],
            value,
        );
    }
    let name = "ravel_agents_head_bytes_max_ratio";
    write_header(
        out,
        name,
        "The largest encoded agent HEAD over max_head_bytes at the end of the last directory sweep cycle; the largest over tenants, 0 before the first cycle. A guarded publish such as a send is refused once HEAD plus the reserve (a fixed slack, 512 bytes per queued input, 132 per pending effect) would pass the cap, so at the default mailbox depth of 256 an agent with a full mailbox is refused near 0.5.",
        "gauge",
    );
    write_sample_f64(out, name, &[Label::Mode(mode)], fill.head_bytes_max_ratio);
    let name = "ravel_agents_agents_near_cap";
    write_header(
        out,
        name,
        "Agents at or above 75% of a list's cap at the end of the last directory sweep cycle, by list, summed over tenants; 0 before the first cycle.",
        "gauge",
    );
    for (list, value) in FILL_LISTS.into_iter().zip(fill.near_cap) {
        write_sample(
            out,
            name,
            &[Label::Mode(mode), Label::AgentsFillList(list)],
            value,
        );
    }
    let name = "ravel_agents_budget_refusals_total";
    write_header(
        out,
        name,
        "Commands the agent kernel refused for a lifetime cap, by cap: receipts, index_pages, head_bytes, mailbox or timers.",
        "counter",
    );
    for (cap, value) in ravel_agents_core::error::BudgetCap::ALL
        .into_iter()
        .zip(capacity.budget_refusals)
    {
        write_sample(
            out,
            name,
            &[Label::Mode(mode), Label::AgentsBudgetCap(cap)],
            value,
        );
    }
}

/// The projection of committed agent history into logs and traces, over every
/// tenant this process has served: the same figures as the `projection`
/// block of `GET /api/v1/agents/health`.
#[cfg(feature = "agents")]
fn render_agents_projection_family(
    out: &mut String,
    mode: Mode,
    runtime: &crate::agents::AgentsRuntime,
) {
    let projection = runtime.projection_metrics();
    let backlog_bound = u64::try_from(runtime.projection_plan().backlog).unwrap_or(u64::MAX);
    for (name, help, kind, value) in [
        (
            "ravel_agents_projection_lag_max",
            "Committed agent events not yet projected, the largest over every agent this process projects: committed event seq minus projected event seq.",
            "gauge",
            projection.lag_max,
        ),
        (
            "ravel_agents_projection_backlog",
            "Projection records read and not yet delivered, summed over tenants.",
            "gauge",
            projection.backlog,
        ),
        (
            "ravel_agents_projection_backlog_bound",
            "The --agents-projection-backlog setting: most records one tenant's projector holds read and undelivered.",
            "gauge",
            backlog_bound,
        ),
        (
            "ravel_agents_projection_events_projected_total",
            "Agent events delivered as log records, a retried batch counted once.",
            "counter",
            projection.events_projected,
        ),
        (
            "ravel_agents_projection_spans_projected_total",
            "Turn spans delivered.",
            "counter",
            projection.spans_projected,
        ),
        (
            "ravel_agents_projection_sink_failures_total",
            "Projection deliveries that failed and are retried under the same ids: an ingest refusal that may clear, a store error, or an unreachable endpoint.",
            "counter",
            projection.sink_failures,
        ),
        (
            "ravel_agents_projection_backlog_full_total",
            "Projection passes that left committed events unread because the backlog was at its bound.",
            "counter",
            projection.backlog_full,
        ),
        (
            "ravel_agents_projection_read_failures_total",
            "Agent store reads by the projector that failed; the events stay committed and are read on a later pass.",
            "counter",
            projection.read_failures,
        ),
        (
            "ravel_agents_projection_records_rejected_total",
            "Log records and spans ingest rejected for good, for example older than the ingest lag; the projector skips them and never retries.",
            "counter",
            projection.records_rejected,
        ),
    ] {
        write_header(out, name, help, kind);
        write_sample(out, name, &[Label::Mode(mode)], value);
    }
}

/// The three bucket-protection gauges (ADR-0072 decision 3, ADR-1727 decision
/// 5), from the last `--require-bucket-protection` startup check, all 0 when
/// the flag is off. Single source, no labels, the same shape as
/// [`render_store_probe_family`]; exported unconditionally so a fleet can
/// alarm on them from a metrics-only monitoring setup.
fn render_bucket_protection_family(
    out: &mut String,
    mode: Mode,
    gauges: crate::bucket_protection::BucketProtectionGauges,
) {
    for (name, help, value) in [
        (
            "ravel_bucket_protection_unknown",
            "Whether the --require-bucket-protection startup check could not determine at least one bucket-protection condition (1), or was off or determined every checked condition (0).",
            gauges.unknown,
        ),
        (
            "ravel_bucket_protection_conditions_failed",
            "Bucket-protection conditions the --require-bucket-protection startup check observed failed, 0 when the flag is off. A zero is evidence that the bucket passes the seven conditions the server checks only while ravel_bucket_protection_conditions_unknown is also 0.",
            gauges.conditions_failed,
        ),
        (
            "ravel_bucket_protection_conditions_unknown",
            "Bucket-protection conditions the --require-bucket-protection startup check could not determine, 0 when the flag is off.",
            gauges.conditions_unknown,
        ),
    ] {
        write_header(out, name, help, "gauge");
        write_sample(out, name, &[Label::Mode(mode)], value);
    }
}

/// The query-audit pipeline's write-failure and PUT-retry counters (ADR-0062
/// decisions 2c and 2b's amendment).
///
/// Rendered only by a process that installed a pipeline: `maintain` and
/// `gateway` serve no query surface, and a zero for a subsystem they never ran
/// would read as "no failures" rather than "not applicable".
pub struct AuditPipelineMetrics {
    /// Under `--audit-mode required` a failed write is returned to the query
    /// as a 503 and is not counted here, so any nonzero value is the
    /// best-effort posture reporting queries that were served with no durable
    /// audit record. It increments once per tenant group whose write fails
    /// within a flush, not once per flush. It carries no tenant label: that
    /// would disclose which tenant's writes failed on this unauthenticated
    /// route.
    pub write_failures: u64,
    /// Individual PUT attempts retried after a transient object-store error
    /// (ADR-0062 amendment, 2026-09-27), across every batch this pipeline has
    /// flushed. A nonzero count means the store is degraded even though
    /// `write_failures` may still be zero: the retries absorbed the errors
    /// before they reached a submitter.
    pub put_retries: u64,
}

/// The query-audit pipeline as `/metrics` sees it: its two counters and
/// nothing else. The pipeline is a private field and this type implements
/// neither `QueryAuditSink` nor `Deref`, so an embedder holding a
/// [`MetricsState`] cannot submit a record that skips the `--audit-text`
/// wrapper every query surface installs.
#[derive(Clone)]
pub struct AuditPipelineCounters(Arc<ravel_maintain::AuditPipeline>);

impl AuditPipelineCounters {
    pub fn new(pipeline: Arc<ravel_maintain::AuditPipeline>) -> Self {
        Self(pipeline)
    }

    /// Both counters, read now (atomic loads).
    pub fn snapshot(&self) -> AuditPipelineMetrics {
        AuditPipelineMetrics {
            write_failures: self.0.flush_failures(),
            put_retries: self.0.put_retries(),
        }
    }
}

// Fails to compile if `AuditPipelineCounters` or `MetricsState` ever
// implements `QueryAuditSink` or `Deref`: `Probe<_>` would then have two
// candidate impls and could not be inferred. The field type pin keeps the
// pipeline from coming back as the field itself.
const _: fn() = || {
    trait Probe<A> {
        fn probe() {}
    }
    impl<T: ?Sized> Probe<()> for T {}
    struct ViaSink;
    impl<T: ?Sized + ravel_maintain::QueryAuditSink> Probe<ViaSink> for T {}
    struct ViaDeref;
    impl<T: ?Sized + std::ops::Deref> Probe<ViaDeref> for T {}
    <AuditPipelineCounters as Probe<_>>::probe();
    <MetricsState as Probe<_>>::probe();
    let _: fn(&MetricsState) -> Option<&AuditPipelineCounters> = |s| s.audit_pipeline.as_ref();
};

fn render_audit_family(out: &mut String, mode: Mode, metrics: &AuditPipelineMetrics) {
    write_header(
        out,
        "ravel_audit_write_failures_total",
        "Query-audit writes that failed and were released anyway under --audit-mode best-effort. Each one is a query served with no durable audit record.",
        "counter",
    );
    write_sample(
        out,
        "ravel_audit_write_failures_total",
        &[Label::Mode(mode)],
        metrics.write_failures,
    );
    write_header(
        out,
        "ravel_audit_put_retries_total",
        "audit PUT attempts retried after a transient object-store error",
        "counter",
    );
    write_sample(
        out,
        "ravel_audit_put_retries_total",
        &[Label::Mode(mode)],
        metrics.put_retries,
    );
}

/// The durable auth (`sys/auth`) background-refresh loop's three counters
/// (ADR-0066 decision 6), decoupled from
/// [`crate::lifecycle_refresh::DurableAuthState`] so the renderer is testable
/// with a plain struct literal, matching [`CatalogCountersSnapshot`]. Rendered
/// only when the process built a `DurableAuthState` (a keyed deployment with
/// `--deployment-key`, in `Mode::All`/`Gateway`/`Query`); a process without one
/// (or `Mode::Maintain`) omits the whole `ravel_durable_auth_*` family.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DurableAuthCountersSnapshot {
    /// Background refreshes that failed to read or decode `sys/auth` (store,
    /// decode, wrong-key, or corruption error). The staleness gate is not
    /// advanced on a failure, so a sustained inability to refresh eventually
    /// drives the cached map hard-stale and fails auth closed. This is the
    /// credential-break early-warning signal: it climbs long before the
    /// hard-stale horizon, which is why an operator alerts on its increase.
    pub refresh_failures: u64,
    /// Off-horizon on-miss re-reads of `sys/auth` actually begun after the rate
    /// limiter, when the request path saw an unknown token.
    pub on_miss_rereads: u64,
    /// Bearer-token resolutions refused because the cached map was hard-stale
    /// (fail-closed, ADR-0066 decision 6).
    pub stale_fail_closed: u64,
}

const AUTH_SUBJECT_DROPPED: &str = "ravel_auth_subject_dropped_total";

/// `ravel_auth_subject_dropped_total{mode,source,reason}`: one sample per
/// (source, reason) pair in `snapshot`, zeros included, so the family is
/// present before the first drop
/// (`auth_subject_dropped_family_renders_each_source_and_reason_once`).
fn render_auth_subject_family(
    out: &mut String,
    mode: Mode,
    snapshot: &[(
        ravel_tenant_resolve::SubjectSource,
        ravel_tenant_resolve::SubjectDropReason,
        u64,
    )],
) {
    write_header(
        out,
        AUTH_SUBJECT_DROPPED,
        "Authenticated requests whose subject was left absent, by source and reason: the configured claim was missing, not a string, or outside the subject bound. The request still authenticated (ADR-3541 decision 3).",
        "counter",
    );
    for &(source, reason, count) in snapshot {
        write_sample(
            out,
            AUTH_SUBJECT_DROPPED,
            &[
                Label::Mode(mode),
                Label::AuthSubjectSource(source),
                Label::AuthSubjectDropReason(reason),
            ],
            count,
        );
    }
}

/// What `/metrics` renders of this process's `sys/compat` view (ADR-4233
/// decision 3), read at scrape time.
#[derive(Debug, Clone, PartialEq)]
pub struct CompatSnapshot {
    /// Seconds since the last successful read started; `None` before one.
    pub view_age_seconds: Option<f64>,
    /// The highest `compat_epoch` the view has seen.
    pub epoch: u64,
    /// Each family the view has seen, with the highest active write version
    /// seen for it, in [`ravel_catalog::compat::KNOWN_FAMILIES`] order and then
    /// `other`.
    pub active_write_versions: Vec<(crate::compat::CompatFamilyLabel, u32)>,
    pub refusals: Vec<(
        crate::compat::CompatFamilyLabel,
        crate::compat::CompatRefusalReason,
        u64,
    )>,
    pub refresh_failures: u64,
    /// Each class-A family whose `sys/compat` entry carries a certificate, in
    /// record order, as the view last read it (ADR-4233 decision 7).
    pub certificates: Vec<CompatCertificateGauges>,
}

/// One certified family's late-write and finalization state.
#[derive(Debug, Clone, PartialEq)]
pub struct CompatCertificateGauges {
    pub family: crate::compat::CompatFamilyLabel,
    pub state: crate::compat_maintain::CertificateState,
    /// The snapshot time minus the watermark, in seconds. Negative when the
    /// watermark is ahead of this process's clock.
    pub watermark_age_seconds: f64,
}

impl CompatSnapshot {
    /// Read `view` and the process-global compat counters at `now_unix_ns`.
    pub fn of(view: &ravel_catalog::compat::CompatView, now_unix_ns: i64) -> CompatSnapshot {
        let view_age_seconds = view
            .last_read_unix_ns()
            .map(|last| now_unix_ns.saturating_sub(last).max(0) as f64 / 1e9);
        let mut active: BTreeMap<crate::compat::CompatFamilyLabel, u32> = BTreeMap::new();
        let mut seen_names: Vec<String> = ravel_catalog::compat::KNOWN_FAMILIES
            .iter()
            .map(|f| (*f).to_string())
            .collect();
        let mut certificates = Vec::new();
        if let Some(record) = view.last_record() {
            certificates = record
                .families
                .iter()
                .filter(|f| crate::compat_maintain::CERTIFIED_FAMILIES.contains(&f.family.as_str()))
                .filter_map(|f| {
                    crate::compat_maintain::CertificateState::of(f).map(|state| {
                        CompatCertificateGauges {
                            family: crate::compat::CompatFamilyLabel::of(&f.family),
                            state,
                            watermark_age_seconds: now_unix_ns
                                .saturating_sub(state.watermark_unix_ns)
                                as f64
                                / 1e9,
                        }
                    })
                })
                .collect();
            seen_names.extend(record.families.into_iter().map(|f| f.family));
        }
        for name in seen_names {
            if let Some(seen) = view.seen_family(&name) {
                let label = crate::compat::CompatFamilyLabel::of(&name);
                let slot = active.entry(label).or_insert(0);
                *slot = (*slot).max(seen.active_write_version);
            }
        }
        let order = |label: &crate::compat::CompatFamilyLabel| {
            ravel_catalog::compat::KNOWN_FAMILIES
                .iter()
                .position(|known| *known == label.as_str())
                .unwrap_or(usize::MAX)
        };
        let mut active_write_versions: Vec<_> = active.into_iter().collect();
        active_write_versions.sort_by_key(|(label, _)| order(label));
        CompatSnapshot {
            view_age_seconds,
            epoch: view.seen_epoch(),
            active_write_versions,
            refusals: crate::compat::publish_refusals_snapshot(),
            refresh_failures: crate::compat::refresh_failures_total(),
            certificates,
        }
    }
}

/// The `sys/compat` families (ADR-4233 decision 3). Rendered only by a process
/// that installed a write policy, which needs a deployment key. The late-write
/// and finalization families render only where `runs_maintenance`, the
/// processes that run those units.
pub(crate) fn render_compat_family(
    out: &mut String,
    mode: Mode,
    runs_maintenance: bool,
    snapshot: &CompatSnapshot,
) {
    write_header(
        out,
        "ravel_compat_publish_refused_total",
        "Publishes a writer refused under the sys/compat write policy, by format family and reason (ADR-4233 decision 3). Every writer: view_stale (a view older than the 10 minute horizon, or one that never read sys/compat, unless the latest failed read, if any, was refused as access denied, no sys/compat object was seen and the bucket has compat_epoch 0), active_version_not_writable (an active version this build does not write), compat_record_missing (a missing record after an activation), fence_failed (bucket fence not established: CAS retries exhausted, deadline, or store error), publish_lifetime_above_compat (the writer's publish lifetime is above the record's max_publish_lifetime_ns). Ingest only: active_version_moved (the active version moved off the granted one mid-flush), no_bucket_view (reserved: no ingest path raises it, since every flush keeps its bucket's cached record). Maintenance only: target_not_active, compaction_record_not_active, publish_lifetime_expired, and other for a reason this build does not name.",
        "counter",
    );
    for (family, reason, count) in &snapshot.refusals {
        write_sample(
            out,
            "ravel_compat_publish_refused_total",
            &[
                Label::Mode(mode),
                Label::CompatFamily(*family),
                Label::CompatRefusalReason(*reason),
            ],
            *count,
        );
    }

    write_header(
        out,
        "ravel_compat_refresh_failures_total",
        "Reads of sys/compat that failed; the view keeps its last successful read (ADR-4233 decision 3).",
        "counter",
    );
    write_sample(
        out,
        "ravel_compat_refresh_failures_total",
        &[Label::Mode(mode)],
        snapshot.refresh_failures,
    );

    write_header(
        out,
        "ravel_compat_view_age_seconds",
        "Seconds since this process's last successful read of sys/compat started; +Inf before the first. Writers refuse at 600 and at +Inf, except that at +Inf, while the latest failed read, if any, was refused as access denied and no sys/compat object was seen, they still write to a bucket whose compat_epoch is 0.",
        "gauge",
    );
    match snapshot.view_age_seconds {
        Some(age) => write_sample_f64(
            out,
            "ravel_compat_view_age_seconds",
            &[Label::Mode(mode)],
            age,
        ),
        None => {
            out.push_str("ravel_compat_view_age_seconds");
            write_labels(out, &[Label::Mode(mode)], None);
            out.push_str(" +Inf\n");
        }
    }

    write_header(
        out,
        "ravel_compat_epoch",
        "The highest sys/compat compat_epoch this process has seen; 0 before any activation (ADR-4233 decision 3).",
        "gauge",
    );
    write_sample(
        out,
        "ravel_compat_epoch",
        &[Label::Mode(mode)],
        snapshot.epoch,
    );

    write_header(
        out,
        "ravel_compat_active_write_version",
        "The highest active write version this process has seen in sys/compat, per format family the record names (ADR-4233 decision 3).",
        "gauge",
    );
    for (family, version) in &snapshot.active_write_versions {
        write_sample(
            out,
            "ravel_compat_active_write_version",
            &[Label::Mode(mode), Label::CompatFamily(*family)],
            u64::from(*version),
        );
    }

    // The late-write and finalization units run only beside the maintenance
    // loop: `--mode maintain`, and `--mode all` unless the loop is off.
    if !runs_maintenance {
        return;
    }
    write_header(
        out,
        "ravel_compat_late_write_watermark_seconds",
        "Unix time in seconds through which the daily late-write pass has verified that no record below the certified version was written, per certified format family (ADR-4233 decision 7). The pass runs when the watermark is a day old, checked on an hourly tick, so more than 25 hours behind the clock means passes are not completing; a value at or below the certificate's certified time means no pass that started after certify has completed.",
        "gauge",
    );
    for certificate in &snapshot.certificates {
        write_sample_f64(
            out,
            "ravel_compat_late_write_watermark_seconds",
            &[Label::Mode(mode), Label::CompatFamily(certificate.family)],
            certificate.state.watermark_unix_ns as f64 / 1e9,
        );
    }
    write_header(
        out,
        "ravel_compat_late_write_watermark_age_seconds",
        "Seconds from the late-write watermark to the scrape: the scrape time minus ravel_compat_late_write_watermark_seconds, computed at scrape time, per certified format family (ADR-4233 decision 7 and its late-write budget correction). A completed pass sets the watermark to its own start time and the next pass runs once it is a day old, so a value above 25 hours means passes are not completing; a failed pass leaves the watermark, and the next tick reruns it from the start.",
        "gauge",
    );
    for certificate in &snapshot.certificates {
        write_sample_f64(
            out,
            "ravel_compat_late_write_watermark_age_seconds",
            &[Label::Mode(mode), Label::CompatFamily(certificate.family)],
            certificate.watermark_age_seconds,
        );
    }
    write_header(
        out,
        "ravel_compat_certificate_contradicted",
        "1 when the late-write pass found a record below the certified version after certify, so the certificate no longer holds and a reader that drops the old version must not start; 0 otherwise, per certified format family (ADR-4233 decision 7).",
        "gauge",
    );
    for certificate in &snapshot.certificates {
        write_sample(
            out,
            "ravel_compat_certificate_contradicted",
            &[Label::Mode(mode), Label::CompatFamily(certificate.family)],
            u64::from(certificate.state.contradicted),
        );
    }
    write_header(
        out,
        "ravel_compat_certify_finalization_pending",
        "1 when an uncontradicted certificate's watermark is not yet past its certified time, as this process last read sys/compat: no late-write pass that started after certify has completed, so the retired-reader gate refuses and certify's floor raises wait; 0 otherwise, per certified format family (ADR-4233 decision 7). It reads sys/compat only: 0 does not report that finalization has run, which the maintain unit logs.",
        "gauge",
    );
    for certificate in &snapshot.certificates {
        write_sample(
            out,
            "ravel_compat_certify_finalization_pending",
            &[Label::Mode(mode), Label::CompatFamily(certificate.family)],
            u64::from(certificate.state.finalization_pending),
        );
    }
}

/// The durable-auth refresh-loop counter family (ADR-0066 decision 6). Every
/// sample carries only `{mode}` (the ADR-0044 allowlist): the loop is
/// process-wide, one cached `sys/auth` map per deployment key, with no
/// per-tenant or per-signal breakdown to render. The same mode-only shape as
/// [`render_catalog_family`] and [`render_store_probe_family`] above. Rendered
/// only when a `DurableAuthState` exists, so a process with no keyed deployment
/// omits the whole family rather than exporting three permanent zeros.
fn render_durable_auth_family(
    out: &mut String,
    mode: Mode,
    snapshot: &DurableAuthCountersSnapshot,
) {
    write_header(
        out,
        "ravel_durable_auth_refresh_failures_total",
        "Durable auth (sys/auth) background refreshes that failed to read or decode the token map; the staleness gate is not advanced on a failure, so a sustained failure eventually fails auth closed (ADR-0066 decision 6).",
        "counter",
    );
    write_sample(
        out,
        "ravel_durable_auth_refresh_failures_total",
        &[Label::Mode(mode)],
        snapshot.refresh_failures,
    );

    write_header(
        out,
        "ravel_durable_auth_on_miss_rereads_total",
        "Off-horizon on-miss re-reads of sys/auth begun after the rate limiter, when the request path saw an unknown token (ADR-0066 decision 6).",
        "counter",
    );
    write_sample(
        out,
        "ravel_durable_auth_on_miss_rereads_total",
        &[Label::Mode(mode)],
        snapshot.on_miss_rereads,
    );

    write_header(
        out,
        "ravel_durable_auth_stale_fail_closed_total",
        "Bearer-token resolutions refused because the cached sys/auth map was hard-stale, failing closed (ADR-0066 decision 6).",
        "counter",
    );
    write_sample(
        out,
        "ravel_durable_auth_stale_fail_closed_total",
        &[Label::Mode(mode)],
        snapshot.stale_fail_closed,
    );
}

/// Storage-derived tenant discovery counters for the maintenance driver
/// (ADR-0048 decision 3), decoupled from
/// [`crate::tenant_discovery::TenantDiscoveryMetrics`] so the renderer is
/// testable with a plain struct literal, matching [`CatalogCountersSnapshot`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaintenanceDiscoverySnapshot {
    /// Tenant prefixes storage reported under `t/` on the last successful
    /// discovery cycle. Stays at its last known-good value across a failed
    /// cycle; never reset to zero by a failure.
    pub tenants_discovered: u64,
    /// Of `tenants_discovered`, the ones actually maintained this cycle
    /// (narrowed by a flag restriction, when one is configured). Equal to
    /// `tenants_discovered` when no restriction is configured.
    pub tenants_maintained: u64,
    /// Cycles where the discovery LIST itself failed and the whole cycle was
    /// skipped (never an empty-set fallback).
    pub tenant_discovery_failures: u64,
}

/// The alarm this family exists for (ADR-0048 decision 3 "What alarms"): a
/// prefix under `t/` holds data storage discovered, but nothing maintained
/// it this cycle. `tenants_maintained < tenants_discovered` is the flag-scoped
/// version of that condition (some discovered tenants were deliberately
/// excluded); `tenants_maintained == 0` while `tenants_discovered > 0` is the
/// version this task exists to make impossible outside a deliberate
/// exclusion, so an operator's alert rule should distinguish the two using
/// the excluded count logged alongside this gauge, not this snapshot alone.
fn render_maintain_family(out: &mut String, mode: Mode, snapshot: &MaintenanceDiscoverySnapshot) {
    write_header(
        out,
        "ravel_maintain_tenants_discovered",
        "Tenant prefixes storage reported under t/ on the last successful discovery cycle.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_maintain_tenants_discovered",
        &[Label::Mode(mode)],
        snapshot.tenants_discovered,
    );

    write_header(
        out,
        "ravel_maintain_tenants_maintained",
        "Discovered tenants actually maintained this cycle, after any flag restriction.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_maintain_tenants_maintained",
        &[Label::Mode(mode)],
        snapshot.tenants_maintained,
    );

    write_header(
        out,
        "ravel_maintain_tenant_discovery_failures_total",
        "Maintenance cycles skipped because tenant discovery itself failed.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_tenant_discovery_failures_total",
        &[Label::Mode(mode)],
        snapshot.tenant_discovery_failures,
    );
}

/// One signal's maintenance-safety counters for one scrape (ADR-0048
/// decisions 4 and 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceSafetySignalSnapshot {
    pub signal: Signal,
    /// Compaction publishes aborted by the record-count conservation gate
    /// (ADR-0048 decision 6): inputs and built parts disagreed on record
    /// count, so nothing was written.
    pub conservation_aborts: u64,
    /// Orphan-GC mass-orphan circuit breaker trips (ADR-0048 decision 4).
    /// Monotonic: a later pass that no longer trips (dilution or partial
    /// restoration) does not decrement this. An operator's alert
    /// rule must fire on the first trip (`increase(...) > 0`), never on a
    /// sustained "currently tripped" condition, because the condition can
    /// clear itself while the withheld data loss persists.
    pub orphan_breaker_trips: u64,
    /// Orphan candidates withheld by the most recent sweep pass. Drops to
    /// `0` the moment a pass no longer trips, even though
    /// `orphan_breaker_trips` still records that an earlier one did; this
    /// gauge alone must never be read as "the breaker cleared, so the data
    /// loss is resolved."
    pub orphans_withheld: u64,
    /// Orphan candidates the most recent sweep pass found, tripped or not
    /// (ADR-0058 decision 1): `orphans_deleted + orphans_withheld +
    /// orphans_quarantine_refused`. The third term is not optional: a
    /// candidate whose copy to `quarantine/` failed is left live, so it is
    /// still present, and it fails in exactly the store-fault case this gauge
    /// exists to surface. Nonzero
    /// for small-scale commit-record loss the breaker's ratio/count thresholds
    /// are deliberately too coarse to trip on, which is why it is a distinct
    /// gauge from `orphans_withheld` (that one stays `0` precisely when the
    /// breaker does not trip). Like `orphans_withheld` it reflects only the
    /// most recent pass and drops as candidates are deleted or their records
    /// restored; a drop is not "resolved," just this pass's count.
    pub orphans_present: u64,
    /// Orphan candidates moved to `quarantine/` since process start (ADR-0058
    /// amendment). A counter, unlike the two gauges above: quarantining is an
    /// event a later pass does not undo, and the pass-local figure
    /// `SweepReport` reports is summed on
    /// [`crate::maintain::MaintenanceSafetyMetrics`] rather than here.
    pub orphans_quarantined: u64,
    /// Orphan candidates whose copy to `quarantine/` failed since process
    /// start, so the live object was left in place (fail-closed: the delete
    /// never runs when its copy did not). The steady state is a flat line, so
    /// an alert reads `increase(...) > 0` like the breaker-trip counter.
    pub orphans_quarantine_refused: u64,
    /// Superseded-input deletes the store refused since process start. A
    /// refusal stops only its own supersession chain and the pass succeeds,
    /// so this counter is where it shows; the steady state is a flat line.
    pub superseded_deletes_refused: u64,
    /// Superseded objects rule 2 held because the live HEAD snapshot still
    /// names them, summed per pass since process start: a held object counts
    /// once for every pass that holds it. Backs
    /// `ravel_maintain_superseded_inputs_held_total{reason="named"}`.
    pub superseded_inputs_held_named: u64,
    /// Superseded objects rule 2 held because HEAD or a covering snapshot part
    /// could not be read, summed per pass since process start. Backs
    /// `ravel_maintain_superseded_inputs_held_total{reason="unreadable_head"}`.
    pub superseded_inputs_held_unreadable_head: u64,
    /// Superseded objects rule 2 held because HEAD no longer names them but
    /// their unnamed-since marker has not yet aged past the pinned-query
    /// window (ADR-1133), summed per pass since process start. Backs
    /// `ravel_maintain_superseded_inputs_held_total{reason="pinned_window"}`.
    pub superseded_inputs_held_pinned_window: u64,
    /// Supersession chain groups rule 2 skipped whole because a legal hold
    /// protects a key in them, summed per pass since process start. Backs
    /// `ravel_maintain_superseded_groups_held_by_legal_hold_total`.
    pub superseded_groups_held_by_legal_hold: u64,
    /// `.dreq`s the erasure-request sweep kept past their horizon because its
    /// own observing pass held a chain group naming the request, held a chain
    /// it could not walk to the end anywhere in the signal, found a live
    /// rewrite applying the request with a conflicting compaction record, or
    /// found a conflict whose rewrite chain is cut or whose bucket did not
    /// resolve (#4560), summed per tick since process start. Backs
    /// `ravel_maintain_dreq_held_by_superseded_inputs_total`.
    pub dreq_held_by_superseded_inputs: u64,
    /// Objects physically deleted from `quarantine/` past the quarantine
    /// horizon since process start. Read against `orphans_quarantined`: that
    /// one climbing while this one stays flat is a quarantine prefix filling
    /// and never being reaped.
    pub quarantine_reaped: u64,
    /// L0 commit records sitting sealed and still below
    /// `min_compaction_inputs` (issue #1729), summed over every tenant and
    /// shard this process maintains and republished once per maintenance
    /// cycle. A gauge, and a per-process, per-cycle total rather than one
    /// pass's count: a scrape mid-cycle reads the previous complete value.
    /// A bucket the interior memo skipped contributes its last-known count,
    /// which can be up to `interior_reverify_ns` old, so the figure is the
    /// whole pending population rather than only what this cycle re-read. A
    /// value that keeps rising means buckets for this signal are sealing
    /// faster than they cross the compaction threshold.
    pub l0_records_pending: u64,
    /// Bytes reclaimed for this signal since process start by the three sweep
    /// deletions whose object size is known without an extra request: the
    /// quarantine reaper and rule 3's unreferenced-part delete at their listed
    /// size (issue #1729), and rule 2's superseded data at the `object_size`
    /// its commit, compaction or rewrite record carries (issue #2073), a part
    /// on the pass that deletes the record naming it. A counter. Retention
    /// deletions are excluded; they delete by key without a known size, so
    /// counting them would need an extra request.
    pub bytes_reclaimed: u64,
    /// Retention lag for this signal, in nanoseconds, from the most recent
    /// completed maintenance cycle (issue #1729): for the oldest bucket that is
    /// expired yet still present, how far the clock is past its retention
    /// deadline. `0` when no still-present expired bucket was observed. A gauge
    /// and a per-cycle maximum over this process's units, rendered in seconds as
    /// `ravel_maintain_retention_lag_seconds`.
    pub retention_lag_ns: i64,
    /// Buckets of this signal waiting for compaction (issue #3853), summed
    /// over this process's units, each at the figure its most recent pass
    /// reported
    /// ([`crate::maintain::MaintenanceSafetyMetrics::compaction_backlog`]).
    /// A gauge, rendered as `ravel_maintain_compaction_backlog_buckets`.
    pub compaction_backlog_buckets: u64,
    /// How long the oldest of those buckets has been plannable at the
    /// instant [`MaintenanceSafetySnapshot::from_metrics`] was given, in
    /// nanoseconds; `0` with no backlog. Rendered in seconds as
    /// `ravel_maintain_compaction_backlog_oldest_age_seconds`.
    pub compaction_backlog_oldest_age_ns: i64,
    /// Units of this signal whose retention/compaction scan failed, or that a
    /// failed provisioning or shard-generation read skipped, in the most
    /// recent completed maintenance cycle (issue #2073). A gauge, rendered as
    /// `ravel_maintain_units_scan_failed`: a failed unit reports no retention
    /// lag, so a nonzero value means `retention_lag_ns` did not cover every
    /// unit.
    pub units_scan_failed: u64,
    /// Age in nanoseconds of the oldest erasure request of this signal the
    /// most recent completed maintenance cycle left pending (issue #1375): a
    /// gauge and a per-cycle maximum over the pairs whose erasure pass this
    /// process ran, rendered in seconds as
    /// `ravel_maintain_erasure_oldest_pending_request_age_seconds`.
    pub erasure_oldest_pending_age_ns: i64,
    /// Erasure requests of this signal that cycle left pending past the 72 h
    /// `erasure_rewrite_deadline`, summed over those pairs. A gauge, rendered
    /// as `ravel_maintain_erasure_requests_past_deadline`.
    pub erasure_requests_past_deadline: u64,
    /// Pending erasure requests of this signal the catalog HEAD check held in
    /// a bucket that cycle's passes judged (ADR-4747 decision (a)), summed
    /// over the pairs. A gauge, rendered as
    /// `ravel_maintain_erasure_requests_blocked_by_head`.
    pub erasure_requests_blocked_by_head: u64,
    /// Pending erasure requests of this signal that cycle held only for a
    /// newer catalog HEAD (ADR-4747, the fold race amendment), summed over the
    /// pairs. A gauge, rendered as
    /// `ravel_maintain_erasure_requests_waiting_for_newer_head`.
    pub erasure_requests_waiting_for_newer_head: u64,
    /// Requests of this signal counted on either gauge above by a pass whose
    /// tick had no refold route, since process start. A counter, rendered as
    /// `ravel_maintain_erasure_requests_without_refold_route_total`.
    pub erasure_requests_without_refold_route: u64,
    /// First sights of this signal held in memory after each pair's pass that
    /// cycle, summed over the pairs. A gauge, rendered as
    /// `ravel_maintain_erasure_first_sights`.
    pub erasure_first_sights: u64,
    /// Catalog objects of this signal the catalog sweep kept because of a
    /// legal hold, summed over the pairs swept that cycle. A gauge, rendered
    /// as `ravel_maintain_catalog_objects_held_by_legal_hold`.
    pub catalog_objects_held_by_legal_hold: u64,
    /// Claim acquisitions for this signal since process start, fresh or
    /// stolen (ADR-1029 decision 3, issue #1035). A counter, backing
    /// `ravel_maintain_claims_acquired_total`.
    pub claims_acquired: u64,
    /// Subset of `claims_acquired` above taken over from an expired holder
    /// rather than created fresh. Backs `ravel_maintain_claims_stolen_total`.
    pub claims_stolen: u64,
    /// Claims this process held and then lost before publishing (taken over
    /// after its lease expired; the run cancelled), since process start. Backs
    /// `ravel_maintain_claims_lost_total`.
    pub claims_lost: u64,
    /// Claim renewals that failed with a genuine object-store error rather
    /// than losing the claim, since process start. Backs
    /// `ravel_maintain_claim_renew_failures_total`.
    pub claim_renew_failures: u64,
    /// Bucket evaluations that did not compact, or erasure rewrites that backed
    /// off, because a claim held the bucket, one per pass while the hold
    /// lasts, since process start (the
    /// Consequences list's
    /// `claimed_buckets_skipped`). Backs
    /// `ravel_maintain_claims_skipped_total`.
    pub claims_skipped: u64,
}

/// One scrape's maintenance-safety counters (ADR-0048 decisions 1, 4, 6): the three safety controls that, before this issue, reached
/// an operator only through a `tracing` line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceSafetySnapshot {
    /// Legal-hold read failures (ADR-0048 decision 1). Not signal-scoped: a
    /// failed per-tick refresh skips every signal and shard of that tenant's
    /// tick at once, and a failed re-read before a delete batch skips that
    /// batch (ADR-0042, the delete-batch re-read amendment).
    pub legal_hold_refresh_failures: u64,
    /// Objects physically deleted from `quarantine/` past the quarantine
    /// horizon, summed over every sweep pass of every signal since process
    /// start. Not signal-scoped, unlike the per-signal
    /// `quarantine_reaped` on [`MaintenanceSafetySignalSnapshot`]: this is
    /// the `kind`-labeled `ravel_maintain_objects_deleted_total` series
    /// (issue #1729).
    pub objects_deleted_quarantine_reaped: u64,
    /// Superseded L0 commit records rule 2 physically deleted, summed over
    /// every sweep pass since process start.
    pub objects_deleted_superseded_records_deleted: u64,
    /// Superseded L0 data objects rule 2 physically deleted, summed over
    /// every sweep pass since process start.
    pub objects_deleted_superseded_data_deleted: u64,
    /// Unreferenced L1 parts rule 3 physically deleted, summed over every
    /// sweep pass since process start.
    pub objects_deleted_unreferenced_parts_deleted: u64,
    /// Catalog objects rule 5 (the unreferenced-catalog-object sweep)
    /// physically deleted, summed over every signal since process start: one
    /// entry per [`CatalogObjectKind::ALL`] member, in that order. Backs
    /// `ravel_maintain_catalog_objects_deleted_total`.
    pub catalog_objects_deleted: Vec<(CatalogObjectKind, u64)>,
    /// Tenant ticks whose alert retention sweep was skipped, by reason, since
    /// process start (ADR-1688 decision 3). One entry per
    /// [`crate::maintain::AlertRetentionSkipReason::ALL`] member, in that order.
    pub alert_retention_skipped: Vec<(crate::maintain::AlertRetentionSkipReason, u64)>,
    /// Mass-orphan breaker trips on the shards swept outside the maintained
    /// signals, one entry per [`crate::maintain::UNMAINTAINED_SWEPT_SIGNALS`]
    /// member, in that order. Rendered as further `signal` samples of
    /// `ravel_maintain_orphan_breaker_tripped_total`, after `signals`' own.
    pub unmaintained_orphan_breaker_trips: Vec<(Signal, u64)>,
    /// Rule 2's refusal and hold totals on those same shards, in the same
    /// order. Rendered as further `signal` samples of the superseded refusal
    /// and hold families, after `signals`' own.
    pub unmaintained_superseded: Vec<(Signal, crate::maintain::UnmaintainedSupersededCounts)>,
    /// Input objects compaction left out of its merge since process start,
    /// each counted once (issue #2554): one entry per
    /// [`ravel_maintain::COMPACTION_INPUT_SKIP_SIGNALS`] member and
    /// [`ravel_maintain::CompactionInputSkipReason::ALL`] member, signals
    /// outermost, in those orders.
    pub compaction_inputs_skipped: Vec<(Signal, ravel_maintain::CompactionInputSkipReason, u64)>,
    /// Input objects that blocked an erasure rewrite of their bucket since
    /// process start, each counted once (issue #2580): one entry per
    /// [`ravel_maintain::ERASURE_UNWRITABLE_SIGNALS`] member and
    /// [`ravel_maintain::CompactionInputSkipReason::ALL`] member, signals
    /// outermost, in those orders.
    pub erasure_unwritable_objects: Vec<(Signal, ravel_maintain::CompactionInputSkipReason, u64)>,
    /// [`ravel_maintain::retention::count_index_list_refused_total`] for every
    /// [`ravel_maintain::retention::COUNT_INDEX_LIST_SIGNALS`] signal and
    /// [`ravel_maintain::retention::CountIndexListSite::ALL`] site, signals outermost,
    /// in those orders (issue #5464).
    pub count_index_list_refused: Vec<(Signal, ravel_maintain::retention::CountIndexListSite, u64)>,
    /// [`ravel_maintain::late_commit_records_total`] for every maintained
    /// signal, in [`crate::maintain::MAINTAINED_SIGNALS`] order (ADR-4561 R8).
    pub late_commit_records: Vec<(Signal, u64)>,
    /// [`ravel_maintain::store_clock_unobserved_total`] for every maintained
    /// signal, in [`crate::maintain::MAINTAINED_SIGNALS`] order (ADR-4561 R3).
    pub store_clock_unobserved: Vec<(Signal, u64)>,
    /// [`ravel_maintain::all_inputs_late_buckets_total`] for every maintained
    /// signal, in [`crate::maintain::MAINTAINED_SIGNALS`] order (ADR-5060
    /// decision 5.1).
    pub all_inputs_late_buckets: Vec<(Signal, u64)>,
    /// [`ravel_maintain::retention::held_out_of_window_objects_total`], read at
    /// scrape time. Not signal-scoped: ravel-maintain keeps one total.
    pub retention_held_out_of_window_objects: u64,
    /// [`ravel_maintain::retention::held_by_lease_buckets_total`], read at
    /// scrape time. Not signal-scoped: ravel-maintain keeps one total.
    pub retention_held_by_lease_buckets: u64,
    /// [`ravel_maintain::retention::unaddressable_held_buckets_total`], read at
    /// scrape time. Not signal-scoped: ravel-maintain keeps one total.
    pub retention_unaddressable_held_buckets: u64,
    /// [`ravel_maintain::buckets_held_out_of_window_total`], read at scrape
    /// time. Not signal-scoped: ravel-maintain keeps one total.
    pub compaction_held_out_of_window_buckets: u64,
    /// [`ravel_maintain::buckets_held_unknown_section_total`], read at scrape
    /// time. Not signal-scoped: ravel-maintain keeps one total.
    pub compaction_held_unknown_section_buckets: u64,
    /// [`ravel_maintain::compaction_refused_total`] for every
    /// [`ravel_maintain::CompactionRefusedReason::ALL`] reason, read at scrape
    /// time. Not signal-scoped: ravel-maintain keeps one total per reason.
    pub compaction_refused: Vec<(ravel_maintain::CompactionRefusedReason, u64)>,
    /// [`ravel_maintain::compact::compaction_deadline_abandoned_total`] for
    /// every [`ravel_maintain::compact::DeadlineAbandonReason::ALL`] reason,
    /// read at scrape time. Not signal-scoped.
    pub compaction_deadline_abandoned: Vec<(ravel_maintain::compact::DeadlineAbandonReason, u64)>,
    /// [`ravel_maintain::compact::compaction_admission_deferred_total`] for
    /// every [`ravel_maintain::compact::AdmissionDeferReason::ALL`] reason,
    /// read at scrape time. Not signal-scoped.
    pub compaction_admission_deferred: Vec<(ravel_maintain::compact::AdmissionDeferReason, u64)>,
    /// [`ravel_maintain::compact::compaction_admission_granted_units`], read
    /// at scrape time.
    pub compaction_admission_granted_units: u64,
    /// [`ravel_maintain::compact::compaction_admission_granted_ceiling_bytes`],
    /// read at scrape time.
    pub compaction_admission_granted_ceiling_bytes: u64,
    /// [`ravel_maintain::compact::compaction_admission_granted_bytes`], read
    /// at scrape time.
    pub compaction_admission_granted_bytes: u64,
    /// [`ravel_maintain::compact::compaction_deadline_widened_total`], read at
    /// scrape time.
    pub compaction_deadline_widened: u64,
    pub signals: Vec<MaintenanceSafetySignalSnapshot>,
}

impl MaintenanceSafetySnapshot {
    /// Read every counter for every maintained signal at scrape time (atomic
    /// loads, no `.await`), like every other family's snapshot constructor.
    ///
    /// A constructor rather than a literal at the `/metrics` handler so a
    /// field added to the metrics struct and left out of the exposition is a
    /// failing render test rather than a series nobody notices is missing.
    ///
    /// `now_ns` is the scrape instant on the clock the maintenance passes
    /// read. Only the compaction backlog's oldest age uses it: that age is
    /// `now_ns` minus the instant the oldest waiting bucket became plannable,
    /// so it is computed here and not stored by a pass.
    pub fn from_metrics(metrics: &crate::maintain::MaintenanceSafetyMetrics, now_ns: i64) -> Self {
        MaintenanceSafetySnapshot {
            legal_hold_refresh_failures: metrics.legal_hold_refresh_failures(),
            objects_deleted_quarantine_reaped: metrics.objects_deleted_quarantine_reaped(),
            objects_deleted_superseded_records_deleted: metrics
                .objects_deleted_superseded_records_deleted(),
            objects_deleted_superseded_data_deleted: metrics
                .objects_deleted_superseded_data_deleted(),
            objects_deleted_unreferenced_parts_deleted: metrics
                .objects_deleted_unreferenced_parts_deleted(),
            catalog_objects_deleted: CatalogObjectKind::ALL
                .iter()
                .map(|&kind| (kind, metrics.catalog_objects_deleted(kind)))
                .collect(),
            alert_retention_skipped: crate::maintain::AlertRetentionSkipReason::ALL
                .iter()
                .map(|&reason| (reason, metrics.alert_retention_skipped(reason)))
                .collect(),
            unmaintained_orphan_breaker_trips: crate::maintain::UNMAINTAINED_SWEPT_SIGNALS
                .iter()
                .map(|&signal| (signal, metrics.unmaintained_orphan_breaker_trips(signal)))
                .collect(),
            unmaintained_superseded: crate::maintain::UNMAINTAINED_SWEPT_SIGNALS
                .iter()
                .map(|&signal| (signal, metrics.unmaintained_superseded(signal)))
                .collect(),
            compaction_inputs_skipped: compaction_inputs_skipped(),
            erasure_unwritable_objects: erasure_unwritable_objects(),
            count_index_list_refused: count_index_list_refused(),
            late_commit_records: crate::maintain::MAINTAINED_SIGNALS
                .iter()
                .map(|&signal| (signal, ravel_maintain::late_commit_records_total(signal)))
                .collect(),
            store_clock_unobserved: crate::maintain::MAINTAINED_SIGNALS
                .iter()
                .map(|&signal| (signal, ravel_maintain::store_clock_unobserved_total(signal)))
                .collect(),
            all_inputs_late_buckets: crate::maintain::MAINTAINED_SIGNALS
                .iter()
                .map(|&signal| {
                    (
                        signal,
                        ravel_maintain::all_inputs_late_buckets_total(signal),
                    )
                })
                .collect(),
            retention_held_out_of_window_objects:
                ravel_maintain::retention::held_out_of_window_objects_total(),
            retention_held_by_lease_buckets: ravel_maintain::retention::held_by_lease_buckets_total(
            ),
            retention_unaddressable_held_buckets:
                ravel_maintain::retention::unaddressable_held_buckets_total(),
            compaction_held_out_of_window_buckets: ravel_maintain::buckets_held_out_of_window_total(
            ),
            compaction_held_unknown_section_buckets:
                ravel_maintain::buckets_held_unknown_section_total(),
            compaction_refused: ravel_maintain::CompactionRefusedReason::ALL
                .iter()
                .map(|&reason| (reason, ravel_maintain::compaction_refused_total(reason)))
                .collect(),
            compaction_deadline_abandoned: ravel_maintain::compact::DeadlineAbandonReason::ALL
                .iter()
                .map(|&reason| {
                    (
                        reason,
                        ravel_maintain::compact::compaction_deadline_abandoned_total(reason),
                    )
                })
                .collect(),
            compaction_admission_deferred: ravel_maintain::compact::AdmissionDeferReason::ALL
                .iter()
                .map(|&reason| {
                    (
                        reason,
                        ravel_maintain::compact::compaction_admission_deferred_total(reason),
                    )
                })
                .collect(),
            compaction_admission_granted_units:
                ravel_maintain::compact::compaction_admission_granted_units(),
            compaction_admission_granted_ceiling_bytes:
                ravel_maintain::compact::compaction_admission_granted_ceiling_bytes(),
            compaction_admission_granted_bytes:
                ravel_maintain::compact::compaction_admission_granted_bytes(),
            compaction_deadline_widened: ravel_maintain::compact::compaction_deadline_widened_total(
            ),
            signals: crate::maintain::MAINTAINED_SIGNALS
                .iter()
                .map(|&signal| (signal, metrics.compaction_backlog(signal)))
                .map(|(signal, backlog)| MaintenanceSafetySignalSnapshot {
                    signal,
                    conservation_aborts: metrics.conservation_aborts(signal),
                    orphan_breaker_trips: metrics.orphan_breaker_trips(signal),
                    orphans_withheld: metrics.orphans_withheld(signal),
                    orphans_present: metrics.orphans_present(signal),
                    orphans_quarantined: metrics.orphans_quarantined(signal),
                    orphans_quarantine_refused: metrics.orphans_quarantine_refused(signal),
                    superseded_deletes_refused: metrics.superseded_deletes_refused(signal),
                    superseded_inputs_held_named: metrics.superseded_inputs_held(
                        signal,
                        crate::maintain::SupersededHeldReason::Named,
                    ),
                    superseded_inputs_held_unreadable_head: metrics.superseded_inputs_held(
                        signal,
                        crate::maintain::SupersededHeldReason::UnreadableHead,
                    ),
                    superseded_inputs_held_pinned_window: metrics.superseded_inputs_held(
                        signal,
                        crate::maintain::SupersededHeldReason::PinnedWindow,
                    ),
                    superseded_groups_held_by_legal_hold: metrics
                        .superseded_groups_held_by_legal_hold(signal),
                    dreq_held_by_superseded_inputs: metrics.dreq_held_by_superseded_inputs(signal),
                    quarantine_reaped: metrics.quarantine_reaped(signal),
                    l0_records_pending: metrics.l0_records_pending(signal),
                    bytes_reclaimed: metrics.bytes_reclaimed(signal),
                    retention_lag_ns: metrics.retention_lag_ns(signal),
                    compaction_backlog_buckets: backlog.buckets,
                    compaction_backlog_oldest_age_ns: backlog.oldest_age_ns(now_ns),
                    units_scan_failed: metrics.units_scan_failed(signal),
                    erasure_oldest_pending_age_ns: metrics.erasure_oldest_pending_age_ns(signal),
                    erasure_requests_past_deadline: metrics.erasure_requests_past_deadline(signal),
                    erasure_requests_blocked_by_head: metrics
                        .erasure_requests_blocked_by_head(signal),
                    erasure_requests_waiting_for_newer_head: metrics
                        .erasure_requests_waiting_for_newer_head(signal),
                    erasure_requests_without_refold_route: metrics
                        .erasure_requests_without_refold_route(signal),
                    erasure_first_sights: metrics.erasure_first_sights(signal),
                    catalog_objects_held_by_legal_hold: metrics
                        .catalog_objects_held_by_legal_hold(signal),
                    claims_acquired: metrics.claims_acquired(signal),
                    claims_stolen: metrics.claims_stolen(signal),
                    claims_lost: metrics.claims_lost(signal),
                    claim_renew_failures: metrics.claim_renew_failures(signal),
                    claims_skipped: metrics.claims_skipped(signal),
                })
                .collect(),
        }
    }
}

/// [`MaintenanceSafetySnapshot::compaction_inputs_skipped`], read from the
/// process-wide counter ravel-maintain's compaction keeps.
fn compaction_inputs_skipped() -> Vec<(Signal, ravel_maintain::CompactionInputSkipReason, u64)> {
    ravel_maintain::COMPACTION_INPUT_SKIP_SIGNALS
        .iter()
        .flat_map(|&signal| {
            ravel_maintain::CompactionInputSkipReason::ALL
                .iter()
                .map(move |&reason| {
                    (
                        signal,
                        reason,
                        ravel_maintain::compaction_inputs_skipped_total(signal, reason),
                    )
                })
        })
        .collect()
}

/// [`MaintenanceSafetySnapshot::erasure_unwritable_objects`], read from the
/// process-wide counter ravel-maintain's erasure rewrite keeps.
fn erasure_unwritable_objects() -> Vec<(Signal, ravel_maintain::CompactionInputSkipReason, u64)> {
    ravel_maintain::ERASURE_UNWRITABLE_SIGNALS
        .iter()
        .flat_map(|&signal| {
            ravel_maintain::CompactionInputSkipReason::ALL
                .iter()
                .map(move |&reason| {
                    (
                        signal,
                        reason,
                        ravel_maintain::erasure_unwritable_objects_total(signal, reason),
                    )
                })
        })
        .collect()
}

/// [`MaintenanceSafetySnapshot::count_index_list_refused`], read from the
/// process-wide counter ravel-maintain's retention and sweep passes keep.
fn count_index_list_refused() -> Vec<(Signal, ravel_maintain::retention::CountIndexListSite, u64)> {
    ravel_maintain::retention::COUNT_INDEX_LIST_SIGNALS
        .iter()
        .flat_map(|&signal| {
            ravel_maintain::retention::CountIndexListSite::ALL
                .iter()
                .map(move |&site| {
                    (
                        signal,
                        site,
                        ravel_maintain::retention::count_index_list_refused_total(signal, site),
                    )
                })
        })
        .collect()
}

/// No `tenant_hash` label on any series here. ADR-0048 decision 4 names
/// `tenant_hash` for the breaker-trip counter, but ADR-0044 section 4 blocks
/// any per-tenant series on this unauthenticated route pending an
/// authentication decision. ADR-0051's `--metrics-tenant-labels` flag now
/// exists, but it only applies to the admission usage family (ADR-0051
/// section 6); this maintenance-safety family is untouched by it. Adding a
/// raw tenant hash here would violate ADR-0044's safety precondition; see
/// [`crate::maintain::MaintenanceSafetyMetrics`] for the full contradiction.
fn render_maintain_safety_family(
    out: &mut String,
    mode: Mode,
    snapshot: &MaintenanceSafetySnapshot,
) {
    write_header(
        out,
        "ravel_maintain_legal_hold_refresh_failures_total",
        "Legal-hold read failures; a failed per-tick refresh skips that tenant's whole maintenance tick, and a failed re-read before a delete batch skips that batch.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_legal_hold_refresh_failures_total",
        &[Label::Mode(mode)],
        snapshot.legal_hold_refresh_failures,
    );

    write_header(
        out,
        "ravel_maintain_retention_held_out_of_window_objects_total",
        "Data objects the retention sweep declined to delete because their format version is \
         outside this build's reader window, counted once per object per pass, summed over \
         every signal since process start (ADR-0066). The whole bucket keeps its tombstone and \
         nothing in it is deleted that pass. A rising total means retention is holding data \
         past its window: finish the upgrade, complete maintain migrate, or roll back.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_retention_held_out_of_window_objects_total",
        &[Label::Mode(mode)],
        snapshot.retention_held_out_of_window_objects,
    );

    write_header(
        out,
        "ravel_maintain_retention_held_by_lease_buckets_total",
        "Tombstoned buckets the retention sweep declined to touch because a lease or legal hold \
         protects a key it would delete, counted once per bucket per pass, summed over every \
         signal since process start (ADR-0042). Rises for as long as a hold stands.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_retention_held_by_lease_buckets_total",
        &[Label::Mode(mode)],
        snapshot.retention_held_by_lease_buckets,
    );

    write_header(
        out,
        "ravel_maintain_retention_unaddressable_held_buckets_total",
        "Tombstoned buckets the retention sweep kept because its verifying listing found a key \
         under the bucket's commit or l1 prefix that the store cannot address, counted once per \
         bucket per pass, summed over every signal since process start (issue #4260). The \
         tombstone stays and the bucket is revisited next pass. Must not stay nonzero: inspect \
         the keys under the bucket's prefixes, which the sweep's warning names.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_retention_unaddressable_held_buckets_total",
        &[Label::Mode(mode)],
        snapshot.retention_unaddressable_held_buckets,
    );

    write_header(
        out,
        "ravel_maintain_buckets_held_out_of_window_total",
        "Buckets compaction left uncompacted because an input object's format version is outside \
         this build's reader window and its bytes match its commit record's content hash, \
         counted once per bucket per pass, summed over every signal since process start \
         (ADR-2708 D5b). Later hours still compact and the bucket is retried every pass. A \
         rising total means an upgrade is unfinished: the bucket compacts once a build that \
         reads the object runs here, or stops being retried once retention tombstones it. \
         Rolling back does not clear it.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_buckets_held_out_of_window_total",
        &[Label::Mode(mode)],
        snapshot.compaction_held_out_of_window_buckets,
    );

    write_header(
        out,
        "ravel_maintain_buckets_held_unknown_section_total",
        "Buckets compaction left uncompacted because an input object carries a section kind this \
         build does not know, which a re-encode would drop, counted once per bucket per pass, \
         summed over every signal since process start (ADR-4233 hazard H6). Nothing is written \
         for the bucket; later hours still compact and the bucket is retried every pass. A \
         rising total means a newer release wrote the object: the bucket compacts once a build \
         that knows the section kind runs here, or stops being retried once retention \
         tombstones it.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_buckets_held_unknown_section_total",
        &[Label::Mode(mode)],
        snapshot.compaction_held_unknown_section_buckets,
    );

    write_header(
        out,
        "ravel_maintain_compaction_refused_total",
        &format!(
            "Bucket compactions refused, by reason, summed over every signal since process start \
             (ADR-3853). reason=\"geometry\": with no --maintain-scratch-dir, a cursor-mode merge \
             whose predicted decoded rows exceed {} (MAX_CURSOR_DECODE_AMPLIFICATION) times the \
             bucket's record count and {} (MIN_GEOMETRY_PREDICTED_DECODED_ROWS) in all, which \
             happens when many L0 inputs each carry blocks spanning many streams; refused before \
             the first block GET. reason=\"two_level\": such a \
             bucket's two-level merge does not fit its unit's memory ceiling. \
             reason=\"scratch_headroom\": the scratch directory has less free than the two-level \
             merge needs, or a scratch write ran out of space. reason=\"scratch_locked\": another \
             process holds the scratch directory's lock. reason=\"scratch_root_changed\": the \
             default scratch directory this process established is no longer the directory it \
             created (removed, replaced, a symlink, or opened to other users); nothing is \
             created under it, and the process establishes a fresh one before its next pass, \
             which retries the bucket. Nothing is published, the claim is released and the L0 \
             inputs stay live; except for scratch_root_changed and a scratch_headroom refusal \
             caused only by this process's other merges, the server's in-memory maintain memo \
             stops retrying the bucket until restart. A warn log line names the bucket.",
            ravel_maintain::rlog::MAX_CURSOR_DECODE_AMPLIFICATION,
            ravel_maintain::rlog::MIN_GEOMETRY_PREDICTED_DECODED_ROWS
        ),
        "counter",
    );
    for &(reason, value) in &snapshot.compaction_refused {
        write_sample(
            out,
            "ravel_maintain_compaction_refused_total",
            &[Label::Mode(mode), Label::CompactionRefusedReason(reason)],
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_compaction_deadline_abandoned_total",
        "Compaction units abandoned because they crossed max_compaction_lifetime before \
         publish, or were estimated unable to publish inside it, by the checkpoint that caught \
         them, summed over every signal since process start (issue #4927). \
         reason=\"after_plan\": the run's input plan alone took the whole lifetime; no block \
         was fetched. reason=\"estimate_after_plan\": with admission on, a two-level merge's \
         elapsed time plus its wall-time estimate at the worker counts it settled passes the \
         lifetime; no level-1 run was written. reason=\"between_levels\": a two-level merge \
         crossed the deadline after level 1; no level-2 read or part PUT happened. \
         reason=\"before_part_put\": the merge crossed the deadline before a part PUT. Nothing \
         is published, the claim is released and the L0 inputs stay live for the next tick. A \
         warn log line names the bucket.",
        "counter",
    );
    for &(reason, value) in &snapshot.compaction_deadline_abandoned {
        write_sample(
            out,
            "ravel_maintain_compaction_deadline_abandoned_total",
            &[Label::Mode(mode), Label::DeadlineAbandonReason(reason)],
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_compaction_admission_deferred_total",
        "RLOG compaction units deferred to the next maintain tick by unit admission, by \
         reason, summed over every signal since process start (issue #4927). Admission grants \
         a unit 1/k of the merge budget and of the cores, for the largest k up to \
         --maintain-unit-concurrency at which its wall-time estimate stays within the admission \
         fraction of max_compaction_lifetime, and refuses nothing. reason=\"no_slots\": the \
         running units number --maintain-unit-concurrency, or leave less of the budget than \
         that grant. reason=\"estimate\": the unit fits at no k, even with the whole budget, \
         and other units are running; it starts alone once none is. A warn log line names the \
         bucket, the estimate and the limit.",
        "counter",
    );
    for &(reason, value) in &snapshot.compaction_admission_deferred {
        write_sample(
            out,
            "ravel_maintain_compaction_admission_deferred_total",
            &[Label::Mode(mode), Label::AdmissionDeferReason(reason)],
            value,
        );
    }

    for (family, help, value) in [
        (
            "ravel_maintain_compaction_admission_granted_units",
            "The k of the last RLOG compaction unit admission granted (issue #4927): the unit \
             merges with 1/k of the merge cursor budget as its resident ceiling and 1/k of the \
             cores, k at most --maintain-unit-concurrency. A smaller k gives a unit more level-2 \
             workers and a shorter run. 0 before the first admission.",
            snapshot.compaction_admission_granted_units,
        ),
        (
            "ravel_maintain_compaction_admission_granted_ceiling_bytes",
            "The resident ceiling, in bytes, of the last RLOG compaction unit admission granted: \
             the merge cursor budget over ravel_maintain_compaction_admission_granted_units. 0 \
             before the first admission.",
            snapshot.compaction_admission_granted_ceiling_bytes,
        ),
        (
            "ravel_maintain_compaction_admission_granted_bytes",
            "The resident ceilings, in bytes, the RLOG compaction units admitted and still \
             running hold, summed. Admission keeps it at or under the merge cursor budget; a unit \
             keeps its grant until it ends.",
            snapshot.compaction_admission_granted_bytes,
        ),
    ] {
        write_header(out, family, help, "gauge");
        write_sample(out, family, &[Label::Mode(mode)], value);
    }

    write_header(
        out,
        "ravel_maintain_compaction_deadline_widened_total",
        "RLOG compaction units planned past --maintain-cpu-share for their deadline, summed over \
         every signal since process start (issue #3853). Counted are units planned \
         deadline_widening: units whose wall-time estimate fits the admission limit at no grant \
         on the share's cores and that cannot take the scatter route. Each runs alone, with the \
         whole merge budget, on the least core count above the share at which it fits, or on \
         every usable core when it fits at none. Its plan line logs \
         cpu_share_reason=\"deadline_widening\" with the cores chosen and the share's cores, and \
         each admitted attempt is counted. A unit that can take the scatter route stays on the \
         share's cores (cpu_share_reason=\"share\" or \"share_route\") whether or not a count \
         above the share would fit, and is not counted; an attempt of its bucket planned \
         deadline_widening after a route refusal, or after a lifetime abandon of an attempt \
         planned share_route or priced by the route model, is counted. It does not move \
         in --mode maintain or for a unit planned while ingest is idle.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_compaction_deadline_widened_total",
        &[Label::Mode(mode)],
        snapshot.compaction_deadline_widened,
    );

    write_header(
        out,
        "ravel_alert_retention_skipped_total",
        "Tenant maintenance ticks whose alert retention sweep was skipped, by reason: an alert \
         state memo that was absent while that tenant had alert records, undecodable, of an \
         unsupported version, carrying a watermark below the expiry floor, or unreadable for a \
         store reason (ADR-1688 decision 3). Summed over every tenant this process maintains, \
         with no tenant dimension: a sustained nonzero rate says some tenant's alert history is \
         not being swept, not which one. For store_error the remedy is object-storage access \
         from this process; for every other reason it is on the alert evaluator, which is not \
         running or cannot write its memo.",
        "counter",
    );
    for &(reason, value) in &snapshot.alert_retention_skipped {
        write_sample(
            out,
            "ravel_alert_retention_skipped_total",
            &[Label::Mode(mode), Label::AlertRetentionSkipReason(reason)],
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_compaction_inputs_skipped_total",
        "Input objects compaction left out of its merge instead of failing on them, by signal \
         and reason, each object counted once per process since process start (issue #2554). \
         reason=\"unwritable_stream_attrs\": a log object carrying a stream_attrs blob the RLOG \
         writer refuses. The rest of the bucket is merged when at least min_compaction_inputs \
         inputs remain; the skipped object stays in storage and is not named by any compaction \
         record. A warn log line names its key. Resets on restart: alert on an increase.",
        "counter",
    );
    for &(signal, reason, value) in &snapshot.compaction_inputs_skipped {
        write_sample(
            out,
            "ravel_maintain_compaction_inputs_skipped_total",
            &[
                Label::Mode(mode),
                Label::Signal(signal),
                Label::CompactionInputSkipReason(reason),
            ],
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_erasure_unwritable_objects_total",
        "Input objects that blocked the selective-erasure rewrite of their bucket, by signal and \
         reason, each object counted once per process since process start (issue #2580). \
         reason=\"unwritable_stream_attrs\": a log object carrying a stream_attrs blob the RLOG \
         writer refuses. Nothing in the bucket is rewritten, so every live object in it, \
         healthy ones included, stays live and every erasure request whose window reaches any \
         of them stays pending; a request whose window reaches no live object of a blocked \
         bucket completes. A warn log line names its key. Resets on restart: alert on an increase.",
        "counter",
    );
    for &(signal, reason, value) in &snapshot.erasure_unwritable_objects {
        write_sample(
            out,
            "ravel_maintain_erasure_unwritable_objects_total",
            &[
                Label::Mode(mode),
                Label::Signal(signal),
                Label::CompactionInputSkipReason(reason),
            ],
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_count_index_list_refused_total",
        "Maintenance passes whose LIST of a count-index (cidx/) prefix the store refused with \
         access denied, by signal and site, counted once per pass per tenant, signal and shard \
         since process start (issue #5464). site=\"retention\" is the retention sweep, \
         site=\"sweep\" the unreferenced-part sweep; site=\"gc\" issues no LIST of its own and \
         reads 0. The pass deletes everything else; retention keeps the bucket's tombstone and \
         lists again on its next pass. Rising means this process's role lacks the count-index \
         grant: add it as in deploy/iam/maintain.json. A warn log line names the prefix.",
        "counter",
    );
    for &(signal, site, value) in &snapshot.count_index_list_refused {
        write_sample(
            out,
            "ravel_maintain_count_index_list_refused_total",
            &[
                Label::Mode(mode),
                Label::Signal(signal),
                Label::CountIndexListSite(site),
            ],
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_late_commit_records_total",
        "Commit records a compaction, migration or erasure rewrite plan left out because the \
         store stamped them at or after their bucket's late-commit cutoff (the hour's end plus \
         the seal margin), by signal, counted once per plan that left each one out, since \
         process start (ADR-4561). A record left out is still served, and the sweep keeps \
         it: it is never swept for being late, so a record that stays in its bucket is \
         counted again by every pass that plans the bucket. Each plan that leaves records \
         out logs one warn line for the bucket with their count; a debug line names each key. \
         Nonzero means a writer's commit PUT reached the store after the seal margin: check \
         writer flush times and clock skew.",
        "counter",
    );
    for &(signal, value) in &snapshot.late_commit_records {
        write_sample(
            out,
            "ravel_maintain_late_commit_records_total",
            &[Label::Mode(mode), Label::Signal(signal)],
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_all_inputs_late_buckets_total",
        "Buckets a maintenance pass did not compact because every commit record in them, at \
         least the compaction minimum, is stamped at or after the bucket's late-commit cutoff \
         (outcome AllInputsLate), by signal, counted each time a pass plans such a bucket, \
         since process start (ADR-4561, ADR-5060 decision 5.1). The maintain loop plans an \
         hour outside the head and retention-tail zones again once \
         --maintain-interior-reverify (6 h by default) has passed since its last plan, or \
         sooner after a restart or an erasure on it, so such a bucket is counted on the first \
         pass and then about once per re-verify interval. The fence is working as designed \
         and the records are still served. A store copied or restored by a path that \
         re-stamps objects, or a writer clock far behind the store's, leaves such buckets; see \
         the maintenance guide before switching the fence off.",
        "counter",
    );
    for &(signal, value) in &snapshot.all_inputs_late_buckets {
        write_sample(
            out,
            "ravel_maintain_all_inputs_late_buckets_total",
            &[Label::Mode(mode), Label::Signal(signal)],
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_store_clock_unobserved_total",
        "Compaction, migration and erasure rewrite plans that found no observation of the \
         object store's clock and so waited out the late-commit cutoff on this process's \
         clock alone, by signal, since process start (ADR-4561). Rising together with plans \
         means the store answers without a Date header; the fence then rests on this \
         process's clock not running ahead of the store's.",
        "counter",
    );
    for &(signal, value) in &snapshot.store_clock_unobserved {
        write_sample(
            out,
            "ravel_maintain_store_clock_unobserved_total",
            &[Label::Mode(mode), Label::Signal(signal)],
            value,
        );
    }

    fn labels(mode: Mode, signal: Signal) -> [Label; 2] {
        [Label::Mode(mode), Label::Signal(signal)]
    }

    write_header(
        out,
        "ravel_maintain_conservation_aborts_total",
        "Compaction publishes aborted by the record-count conservation gate, by signal.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_conservation_aborts_total",
            &labels(mode, signal.signal),
            signal.conservation_aborts,
        );
    }

    write_header(
        out,
        "ravel_maintain_orphan_breaker_tripped_total",
        "Orphan-GC mass-orphan circuit breaker trips, by signal, including the alerts and \
         query-audit shards (signal alerts and audit). Alert on increase() > 0, not on \
         sustained state: the condition can clear itself while the withheld data loss \
         persists.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_orphan_breaker_tripped_total",
            &labels(mode, signal.signal),
            signal.orphan_breaker_trips,
        );
    }
    for &(signal, value) in &snapshot.unmaintained_orphan_breaker_trips {
        write_sample(
            out,
            "ravel_maintain_orphan_breaker_tripped_total",
            &labels(mode, signal),
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_orphans_withheld",
        "Orphan candidates withheld by the most recent sweep pass, by signal. 0 does not mean \
         a prior trip was resolved; see ravel_maintain_orphan_breaker_tripped_total.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_orphans_withheld",
            &labels(mode, signal.signal),
            signal.orphans_withheld,
        );
    }

    write_header(
        out,
        "ravel_maintain_orphans_present",
        "Orphan candidates the most recent sweep pass found, by signal, whether or not the \
         mass-orphan breaker tripped. Nonzero flags small-scale commit-record loss the breaker's \
         thresholds are too coarse to catch (ADR-0058). A drop is not resolution, only this \
         pass's count.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_orphans_present",
            &labels(mode, signal.signal),
            signal.orphans_present,
        );
    }

    // The quarantine leg of orphan GC (ADR-0058 amendment). Counters, not
    // gauges like the two above: each counts what a pass did, which the next
    // pass does not undo, so the operator question they answer is a rate.
    write_header(
        out,
        "ravel_maintain_orphans_quarantined_total",
        "Orphan candidates moved from the live L0 set to the quarantine prefix, by signal. The \
         deletion orphan GC performs is a copy plus a delete, so this is the rate at which \
         record-less data objects are being taken out of the live set.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_orphans_quarantined_total",
            &labels(mode, signal.signal),
            signal.orphans_quarantined,
        );
    }

    write_header(
        out,
        "ravel_maintain_orphans_quarantine_refused_total",
        "Orphan candidates whose copy to the quarantine prefix failed, by signal; the live \
         object was left in place rather than deleted without a copy. The steady state is a \
         flat line, so alert on increase() > 0: a refusal means quarantine cannot make \
         progress, from a store fault or a permissions or capacity problem on that prefix.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_orphans_quarantine_refused_total",
            &labels(mode, signal.signal),
            signal.orphans_quarantine_refused,
        );
    }

    write_header(
        out,
        "ravel_maintain_superseded_deletes_refused_total",
        "Superseded-input deletes the store refused (access denied, a failed precondition, or a \
         permanent error), by signal, including the alerts and query-audit shards (signal alerts \
         and audit; the alerts sample reads zero today, since nothing compacts or rewrites that \
         shard). A refusal keeps the rest of its supersession chain for a \
         later pass and the pass still succeeds, so this is where a deny policy on part of the \
         keyspace shows. The steady state is a flat line, so alert on increase() > 0 over at \
         least the full-sweep interval (interior_reverify_ns, 6h by default), the only cadence \
         on which an interior hour is retried.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_superseded_deletes_refused_total",
            &labels(mode, signal.signal),
            signal.superseded_deletes_refused,
        );
    }
    for (signal, counts) in &snapshot.unmaintained_superseded {
        write_sample(
            out,
            "ravel_maintain_superseded_deletes_refused_total",
            &labels(mode, *signal),
            counts.deletes_refused,
        );
    }

    // Rule 2's holds. Each pass counts what it held again, so these are
    // counters of per-pass holds. An interior hour is swept only on the
    // full-sweep cadence, so the question is whether they grow over at least
    // that interval, not their rate or the running total.
    write_header(
        out,
        "ravel_maintain_superseded_inputs_held_total",
        "Superseded objects the superseded-input sweep held rather than deleted, by signal and \
         reason, including the alerts and query-audit shards (the alerts sample reads zero \
         today, since nothing compacts or rewrites that shard), counted once per pass that \
         holds them. Objects a legal hold protects are not counted here: \
         ravel_maintain_superseded_groups_held_by_legal_hold_total counts them, in chain \
         groups. Tail hours and the query-audit shard count on every tick; interior hours \
         count only on the full sweep (interior_reverify_ns, 6h by default), so read \
         increase() over at least that interval, not rate(). reason=named: the live catalog \
         HEAD snapshot still names the object, which clears once the fold reconciles its hour \
         or HEAD is rebuilt. reason=unreadable_head: HEAD or a covering snapshot part is \
         present and cannot be read, so the sweep holds fail-closed; any sustained growth there \
         needs an operator. reason=pinned_window: HEAD no longer names the object, but the \
         sweep first saw it unnamed less than max_query_duration + head_cache_ttl + 4 * \
         clock_skew_allowance ago, so a query that pinned an earlier HEAD could still be reading \
         it; this clears on its own once that window passes and needs no operator action unless \
         it never clears.",
        "counter",
    );
    for signal in &snapshot.signals {
        for (reason, value) in [
            (
                crate::maintain::SupersededHeldReason::Named,
                signal.superseded_inputs_held_named,
            ),
            (
                crate::maintain::SupersededHeldReason::UnreadableHead,
                signal.superseded_inputs_held_unreadable_head,
            ),
            (
                crate::maintain::SupersededHeldReason::PinnedWindow,
                signal.superseded_inputs_held_pinned_window,
            ),
        ] {
            write_sample(
                out,
                "ravel_maintain_superseded_inputs_held_total",
                &[
                    Label::Mode(mode),
                    Label::Signal(signal.signal),
                    Label::SupersededHeldReason(reason),
                ],
                value,
            );
        }
    }
    for (signal, counts) in &snapshot.unmaintained_superseded {
        for (reason, value) in [
            (
                crate::maintain::SupersededHeldReason::Named,
                counts.held_named,
            ),
            (
                crate::maintain::SupersededHeldReason::UnreadableHead,
                counts.held_unreadable_head,
            ),
            (
                crate::maintain::SupersededHeldReason::PinnedWindow,
                counts.held_pinned_window,
            ),
        ] {
            write_sample(
                out,
                "ravel_maintain_superseded_inputs_held_total",
                &[
                    Label::Mode(mode),
                    Label::Signal(*signal),
                    Label::SupersededHeldReason(reason),
                ],
                value,
            );
        }
    }

    write_header(
        out,
        "ravel_maintain_superseded_groups_held_by_legal_hold_total",
        "Supersession chain groups the superseded-input sweep skipped whole because a legal hold \
         protects at least one key in them, by signal, including the alerts and query-audit \
         shards (the alerts sample reads zero today), counted once per pass that skips them, \
         on the same cadence as ravel_maintain_superseded_inputs_held_total. \
         Expected while a hold is in force; it stops growing when the hold is lifted.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_superseded_groups_held_by_legal_hold_total",
            &labels(mode, signal.signal),
            signal.superseded_groups_held_by_legal_hold,
        );
    }
    for (signal, counts) in &snapshot.unmaintained_superseded {
        write_sample(
            out,
            "ravel_maintain_superseded_groups_held_by_legal_hold_total",
            &labels(mode, *signal),
            counts.groups_held_by_legal_hold,
        );
    }

    write_header(
        out,
        "ravel_maintain_dreq_held_by_superseded_inputs_total",
        "Erasure requests (.dreq) kept past their protection horizon, by signal, counted once \
         per tick that keeps them. The erasure-request sweep's own observing pass of the \
         superseded-input sweep, over every hour and chains of any age, held a chain group \
         naming the request, or held a chain it could not walk to the end anywhere in the \
         signal, which keeps every such .dreq. It also keeps a request applied by a live \
         rewrite that a compaction record conflicts with, and every .dreq of the signal while \
         a conflict's rewrite chain is cut or a bucket's conflicts cannot be resolved (#4560), \
         and a request while a commit record stamped after its bucket's late-commit cutoff \
         may hold its subject (#4561). The query-time exclusion filter stays in force \
         meanwhile. This can grow while the superseded hold counters stay flat.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_dreq_held_by_superseded_inputs_total",
            &labels(mode, signal.signal),
            signal.dreq_held_by_superseded_inputs,
        );
    }

    write_header(
        out,
        "ravel_maintain_quarantine_reaped_total",
        "Objects physically deleted from the quarantine prefix past the quarantine horizon, by \
         signal. The only place orphan-GC'd data is ever physically removed. Read it against \
         ravel_maintain_orphans_quarantined_total: that one climbing while this one stays flat \
         is a quarantine prefix that fills and is never reaped.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_quarantine_reaped_total",
            &labels(mode, signal.signal),
            signal.quarantine_reaped,
        );
    }

    write_header(
        out,
        "ravel_maintain_l0_records_pending",
        "L0 commit records sitting sealed and still below min_compaction_inputs, by signal, \
         summed over every tenant and shard this process maintains and republished once per \
         maintenance cycle. A gauge, not a running total, and a per-process total rather than \
         one pass or one unit: a mid-cycle scrape reads the previous cycle's complete value, and \
         a bucket the interior memo skipped contributes its last-known count. A steadily rising \
         value means buckets for that signal are sealing faster than they cross the compaction \
         threshold; see the troubleshooting guide.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_l0_records_pending",
            &labels(mode, signal.signal),
            signal.l0_records_pending,
        );
    }

    // Throughput of the GC work, the counterpart to the pending/backlog gauges
    // above (issue #1729): bytes reclaimed and how far retention has fallen
    // behind. Both by signal, both under the same mode gate.
    write_header(
        out,
        "ravel_maintain_bytes_reclaimed_total",
        "Bytes of deleted objects reclaimed by the GC sweeper, by signal, summed since process \
         start. Object sizes, not wire bytes: the quarantine reaper and rule 3's unreferenced-part \
         delete count each object at the size their listing returned, and the superseded-input \
         sweep counts each superseded data object and part at the object_size its commit, \
         compaction or rewrite record carries, a part on the pass that deletes the record naming \
         it, so each is counted once. Retention deletions are excluded because they \
         delete by key without a known size, so this undercounts the bytes reclaimed, except \
         that two replicas sweeping one unit during an ownership handoff can each count the \
         same object. Per process: sum across maintain replicas for the fleet.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_bytes_reclaimed_total",
            &labels(mode, signal.signal),
            signal.bytes_reclaimed,
        );
    }

    write_header(
        out,
        "ravel_maintain_retention_lag_seconds",
        "How far past its retention deadline the oldest still-present expired bucket is, by \
         signal, as observed by this process's most recent completed maintenance cycle. 0 when no \
         expired bucket is still present. A gauge and a per-cycle maximum over this process's \
         units: it names the single worst bucket, not a sum. The deadline is exact, the \
         bucket's newest event plus the retention window, when this process tombstoned the \
         bucket itself; otherwise the earlier of its ingest hour's end plus the window and its \
         tombstone time, which under-reads by up to one hour plus max_ingest_lag (three hours at \
         the defaults) and over-reads by at most the allowed future clock skew, except \
         transiently after a physical sweep that stopped partway; and for a \
         tombstoned bucket holding a rewrite record with no parts, its tombstone time alone, \
         which never over-reads and under-reads by however late the tombstone was written. A \
         unit whose scan failed, or that a failed provisioning read skipped, contributes \
         nothing, so read this beside ravel_maintain_units_scan_failed. A value that keeps \
         climbing means retention's physical sweep is not keeping pace; see the troubleshooting \
         guide.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample_f64(
            out,
            "ravel_maintain_retention_lag_seconds",
            &labels(mode, signal.signal),
            signal.retention_lag_ns as f64 / 1e9,
        );
    }

    // How far compaction is behind (issue #3853), beside the retention lag.
    write_header(
        out,
        "ravel_maintain_compaction_backlog_buckets",
        "Shard-hour buckets this process's maintenance passes left waiting for compaction, by \
         signal: a count of buckets, summed over the units this process scans, each unit at the \
         figure its most recent pass reported. Counted: a bucket a pass evaluated, past the \
         instant a pass may plan it, whose \
         compaction admission deferred, whose run abandoned at max_compaction_lifetime or on a \
         changed record set, or whose claim another attempt holds or took. \
         Not counted: a bucket not sealed yet, compacted in that pass, already compacted, below \
         min_compaction_inputs, with every input late, held for an input outside the reader \
         window or an unknown section kind, refused for its geometry or a reader bound, or \
         expired under retention; and an hour a pass did not read because admission deferred an \
         earlier hour of its shard. The count leaves out the waiting hours behind a deferred \
         one, so while a deferral stops a shard's pass early it is a lower bound on what that \
         pass would have counted had it gone on to those hours. Alert on \
         ravel_maintain_compaction_backlog_oldest_age_seconds, which those hours do not change. \
         A gauge taken from each pass's own outcomes, with no store request of its own. It \
         updates when a unit's pass returns, not when the maintenance cycle ends: a bucket a \
         pass compacted stays counted until that pass returns, and a unit the cycle in progress \
         has not reached keeps the count its pass in the previous cycle reported, so no unit's \
         count is older than that. A unit \
         whose scan failed, or that this process stopped owning, keeps its last count until the \
         cycle ends and contributes nothing after. Per process: sum across maintain replicas \
         for the fleet.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_compaction_backlog_buckets",
            &labels(mode, signal.signal),
            signal.compaction_backlog_buckets,
        );
    }

    write_header(
        out,
        "ravel_maintain_compaction_backlog_oldest_age_seconds",
        "Seconds the oldest bucket counted by ravel_maintain_compaction_backlog_buckets has been \
         plannable, by signal: the clock at the scrape minus the instant a \
         pass may first plan the bucket, which is the end of its ingest hour plus \
         max_flush_lifetime plus clock_skew_allowance, and under the late-commit fence that sum \
         truncated to a whole second plus 60 seconds. 0 when the backlog is empty. A gauge over \
         this process's units: it names the single oldest bucket, not a sum. The age is computed \
         at each scrape, so it advances between maintenance passes. Which bucket is the oldest \
         updates when a unit's pass returns, as the count does: after a pass compacts the oldest \
         bucket the gauge goes on ageing that bucket until the pass returns, at most the length \
         of one unit's pass, and an hour no pass has evaluated yet does not set the age.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample_f64(
            out,
            "ravel_maintain_compaction_backlog_oldest_age_seconds",
            &labels(mode, signal.signal),
            signal.compaction_backlog_oldest_age_ns as f64 / 1e9,
        );
    }

    write_header(
        out,
        "ravel_maintain_units_scan_failed",
        "Units (tenant, shard) of this signal whose retention and compaction scan returned an \
         error in this process's most recent completed maintenance cycle, or that were skipped \
         unscanned because their provisioning check or shard-generation read failed, by signal. \
         A gauge. A failed unit reports no retention lag, so while this is nonzero \
         ravel_maintain_retention_lag_seconds does not cover every unit and can read 0 for a \
         signal whose sweep is stuck. Per process: sum across maintain replicas for the fleet.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_units_scan_failed",
            &labels(mode, signal.signal),
            signal.units_scan_failed,
        );
    }

    // Erasure deadline gauges (issue #1375, ADR-0064 section 4): the alarm a
    // blocked `.done` relies on as its safe failure.
    write_header(
        out,
        "ravel_maintain_erasure_oldest_pending_request_age_seconds",
        "Age of the oldest selective-erasure request this process left pending in its most \
         recent completed maintenance cycle, by signal: the maintenance clock, read once after \
         the completion step, less the request's acknowledgement time (created_unix_ns), floored \
         at 0. A request whose .done that pass wrote or found present is not pending; one that \
         is held, deferred, catalog-blocked, or whose .done write failed is. 0 when none is \
         pending. A gauge and a per-cycle maximum over the (tenant, signal) pairs whose erasure \
         pass this process ran, which is the process owning shard 0 of the pair: take the max \
         across maintain replicas for the fleet. A failed pending-request listing contributes \
         nothing that cycle, so this can read low while it fails; the WARN line \"pending \
         erasure request listing failed\" is the signal then. The deadline is the fixed 72h \
         erasure_rewrite_deadline; ravel_maintain_erasure_requests_past_deadline counts the \
         requests older than it.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample_f64(
            out,
            "ravel_maintain_erasure_oldest_pending_request_age_seconds",
            &labels(mode, signal.signal),
            signal.erasure_oldest_pending_age_ns as f64 / 1e9,
        );
    }

    write_header(
        out,
        "ravel_maintain_erasure_requests_past_deadline",
        "Selective-erasure requests this process left pending older than the fixed 72h \
         erasure_rewrite_deadline in its most recent completed maintenance cycle, by signal, \
         counted as for ravel_maintain_erasure_oldest_pending_request_age_seconds: held, \
         deferred, catalog-blocked and failed-.done requests count, one whose .done that pass \
         wrote or found present does not. A gauge, summed over the (tenant, signal) pairs whose \
         erasure pass this process ran: sum across maintain replicas for the fleet. A failed \
         pending-request listing contributes nothing that cycle, so this can read low while it \
         fails. Above 0 means an erasure is overdue; see the troubleshooting guide, Erasure \
         request past its deadline.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_erasure_requests_past_deadline",
            &labels(mode, signal.signal),
            signal.erasure_requests_past_deadline,
        );
    }

    // Catalog waits of an erasure request's .done (ADR-4747 decision (a) and
    // the fold race amendment's decision point 6). The deadline gauges above
    // page for any of them past 72 h; these say which wait holds it.
    write_header(
        out,
        "ravel_maintain_erasure_requests_blocked_by_head",
        "Pending selective-erasure requests whose .done the catalog HEAD check withheld in \
         this process's most recent completed maintenance cycle, by signal: the HEAD the check \
         read still names an object the request's rewrites superseded, or HEAD or a part it \
         names could not be read, in at least one bucket the pass judged. The pass queues the \
         hours whose HEAD entries name such an object for the scheduled fold of the pair, or, \
         in a process with no scheduled fold, logs them in a WARN line containing \
         \"no refold route\". A gauge, summed over the \
         (tenant, signal) pairs whose erasure pass this process ran: sum across maintain \
         replicas for the fleet. Recorded on every pass that listed pending requests, deferred \
         or not, from the buckets it judged, so a deferred pass can miss a request held in a \
         bucket it did not judge. A failed pending-request listing contributes nothing that \
         cycle.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_erasure_requests_blocked_by_head",
            &labels(mode, signal.signal),
            signal.erasure_requests_blocked_by_head,
        );
    }

    write_header(
        out,
        "ravel_maintain_erasure_requests_waiting_for_newer_head",
        "Pending selective-erasure requests held only for a newer catalog HEAD in this \
         process's most recent completed maintenance cycle, by signal: no HEAD read since this \
         process first listed the request's rewrite records is at another version yet, and no \
         judged bucket's served set or HEAD check blocks the request. These are the request \
         ids of the INFO line \"erasure completion held for a newer catalog HEAD\"; a fold of \
         the pair that publishes a new HEAD ends this wait. A gauge, summed over the (tenant, \
         signal) pairs whose erasure pass this process ran: sum across maintain replicas for \
         the fleet. Recorded on every pass that listed pending requests, deferred or not, from \
         the buckets it judged, so a deferred pass can miss a request, and can count here one \
         that a bucket it did not judge blocks. A failed pending-request listing contributes \
         nothing that cycle.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_erasure_requests_waiting_for_newer_head",
            &labels(mode, signal.signal),
            signal.erasure_requests_waiting_for_newer_head,
        );
    }

    write_header(
        out,
        "ravel_maintain_erasure_requests_without_refold_route_total",
        "One per request per pass, deferred or not, for each selective-erasure request counted \
         on ravel_maintain_erasure_requests_blocked_by_head or \
         ravel_maintain_erasure_requests_waiting_for_newer_head by a pass in a process with no \
         scheduled fold (--disable-fold), by signal, since process start. Most such requests \
         wait for a fold run elsewhere (for a HEAD-blocked hour, ravel-cli catalog fold with \
         --refold-from-hour and --refold-to-hour); one blocked because HEAD or a snapshot part \
         could not be read, or because a chain walk was refused, waits for that cause to \
         clear. Moves only in a process with no scheduled fold. Per \
         process: sum across maintain replicas for the fleet. A tenant the --maintain-tenant \
         or --tenant-token restriction leaves out gets no maintenance pass, so no erasure \
         series counts its requests; ravel_maintain_tenants_maintained below \
         ravel_maintain_tenants_discovered shows it.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_erasure_requests_without_refold_route_total",
            &labels(mode, signal.signal),
            signal.erasure_requests_without_refold_route,
        );
    }

    write_header(
        out,
        "ravel_maintain_erasure_first_sights",
        "First sights the erasure pass holds in memory (ADR-4747: one catalog HEAD version per \
         live rewrite record heading a chain it gathered), by signal, read after each (tenant, \
         signal) pair's pass in this process's most recent completed maintenance cycle and \
         summed over the pairs whose pass ran: sum across maintain replicas for the fleet. A \
         size for diagnosis. It reads low for a pair whose tick did not reach its erasure pass \
         (a failed legal-hold refresh, a failed provisioning or shard-generation read), and it \
         does not count the state still held for a tenant that left the maintained set.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_erasure_first_sights",
            &labels(mode, signal.signal),
            signal.erasure_first_sights,
        );
    }

    write_header(
        out,
        "ravel_maintain_catalog_objects_held_by_legal_hold",
        "Catalog objects (snapshot parts and index objects under the catalog's snap/ and idx/ \
         prefixes) that the catalog HEAD does not name, older than the protection horizon, \
         that the catalog sweep kept because of a legal hold, by signal, summed over the \
         (tenant, signal) pairs swept in this process's most recent completed maintenance \
         cycle: sum across maintain replicas for the fleet. A pair with no catalog HEAD adds \
         0. A pair whose sweep failed, or whose tick did not reach the sweep (a failed \
         legal-hold refresh), adds nothing that cycle. A hold scoped to catalog keys only \
         pauses neither the erasure rewrite, the refold nor the request's .done; a hold \
         that also covers the bucket's commit records, as a whole-tenant scope does, \
         pauses the rewrite and the .done. The sweep's INFO line gives the figure per \
         tenant.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_catalog_objects_held_by_legal_hold",
            &labels(mode, signal.signal),
            signal.catalog_objects_held_by_legal_hold,
        );
    }

    // Bucket claim counters (ADR-1029 decision 3, issue #1035). Between two
    // compactions a claim only saves work; between a compaction and an
    // erasure rewrite of the same bucket it fences the publishes (the
    // 2026-10-03 amendment). These size the lease and diagnose contention;
    // they prove nothing about that fence.
    write_header(
        out,
        "ravel_maintain_claims_acquired_total",
        "Bucket claims this process acquired for a compaction or an erasure rewrite, by signal, \
         since process start, fresh or taken over from an expired claim. Counted from shard \
         passes that complete: a pass that ends in an error drops the claim counts it had \
         gathered.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_claims_acquired_total",
            &labels(mode, signal.signal),
            signal.claims_acquired,
        );
    }

    write_header(
        out,
        "ravel_maintain_claims_stolen_total",
        "Subset of ravel_maintain_claims_acquired_total taken over from an expired claim \
         rather than created fresh, by signal, since process start. An expired claim is also \
         what a crash, a restart or a failed run leaves behind, so a steal alone does not mean \
         the lease is too short.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_claims_stolen_total",
            &labels(mode, signal.signal),
            signal.claims_stolen,
        );
    }

    write_header(
        out,
        "ravel_maintain_claims_lost_total",
        "Claims this process held and then lost before publishing, by signal, since process \
         start: another process took the claim over after its lease expired, or the claim \
         object was deleted, and this run cancelled at its next checkpoint. A sustained rate \
         means the lease is shorter than this deployment's merges; see the operations guide. \
         Counted from shard passes that complete.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_claims_lost_total",
            &labels(mode, signal.signal),
            signal.claims_lost,
        );
    }

    write_header(
        out,
        "ravel_maintain_claim_renew_failures_total",
        "Compaction claim renewals that failed with a genuine object-store error rather than \
         losing the claim, by signal, since process start.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_claim_renew_failures_total",
            &labels(mode, signal.signal),
            signal.claim_renew_failures,
        );
    }

    write_header(
        out,
        "ravel_maintain_claims_skipped_total",
        "Bucket evaluations in which this process did not compact, or did not publish an \
         erasure rewrite, because it could not take the bucket's claim, by signal, since process \
         start. The skip log line names the reason: held_by_another (an unexpired claim held \
         the bucket), steal_lost (another contender won the steal), unreadable_claim (the claim \
         could not be read), version_protected_claim (its format_version is 0 or above this \
         build's known version, so it is never stolen at any age, ADR-4233 decision 4, H8), or \
         vanished_twice. A claim lost mid-run counts on ravel_maintain_claims_lost_total \
         instead, and an erasure rewrite stopped by its pre-publish re-list or its deadline \
         counts on neither. A held bucket adds one per maintenance pass until its claim \
         expires; a version_protected_claim bucket adds one per pass with no expiry. Counted \
         from shard passes that complete.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_maintain_claims_skipped_total",
            &labels(mode, signal.signal),
            signal.claims_skipped,
        );
    }

    // The kind-labeled deleted-objects family (issue #1729): the four
    // SweepReport fields that represent an actual physical delete, summed
    // across every signal and shard since process start, not split by
    // signal like the counters above.
    fn kind_labels(mode: Mode, kind: DeletedObjectKind) -> [Label; 2] {
        [Label::Mode(mode), Label::DeletedObjectKind(kind)]
    }

    write_header(
        out,
        "ravel_maintain_objects_deleted_total",
        "Objects physically deleted by the GC sweeper, by kind, named for the SweepReport field \
         each counts: quarantine_reaped, superseded_records_deleted, superseded_data_deleted, or \
         unreferenced_parts_deleted. Not signal-scoped: summed across every signal and shard \
         this process has swept.",
        "counter",
    );
    for (kind, value) in [
        (
            DeletedObjectKind::QuarantineReaped,
            snapshot.objects_deleted_quarantine_reaped,
        ),
        (
            DeletedObjectKind::SupersededRecordsDeleted,
            snapshot.objects_deleted_superseded_records_deleted,
        ),
        (
            DeletedObjectKind::SupersededDataDeleted,
            snapshot.objects_deleted_superseded_data_deleted,
        ),
        (
            DeletedObjectKind::UnreferencedPartsDeleted,
            snapshot.objects_deleted_unreferenced_parts_deleted,
        ),
    ] {
        write_sample(
            out,
            "ravel_maintain_objects_deleted_total",
            &kind_labels(mode, kind),
            value,
        );
    }

    write_header(
        out,
        "ravel_maintain_catalog_objects_deleted_total",
        "Unreferenced catalog objects the catalog sweep physically deleted past the protection \
         horizon, by kind: csnap (snapshot parts), npost (name postings), cstat (column \
         statistics), kidx (key-index leaves) or other (any other key under the snap/ and idx/ \
         prefixes). Not signal-scoped: summed across every signal this process has swept. kidx \
         also counts the leaves a fold superseded by re-encoding their part, so it rises in \
         normal operation; rising while HEAD's logs or spans parts carry no key_index refs \
         (ravel-cli catalog inspect) is the signature of a fold or sweeper that predates \
         key-index leaves.",
        "counter",
    );
    for (kind, value) in &snapshot.catalog_objects_deleted {
        write_sample(
            out,
            "ravel_maintain_catalog_objects_deleted_total",
            &[Label::Mode(mode), Label::CatalogObjectKind(*kind)],
            *value,
        );
    }
}

/// One scrape's ADR-0065 stuck-owner mitigation counters: how
/// many in-process workers are live, how many units this process currently
/// owns, how many warm-started from a durable memo snapshot, how many full
/// (unscoped) sweep passes have run, and how many owned units are stalled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MaintenanceOwnershipSnapshot {
    pub workers_live: u64,
    pub units_owned: u64,
    /// Bucket merges started and not yet finished in this process.
    pub compactions_in_flight: u64,
    pub units_stalled: u64,
    pub memo_warm_start_units: u64,
    pub full_sweep_passes_total: u64,
    /// Unix nanoseconds the supervised maintenance loop last completed a cycle,
    /// `0` if none has completed yet. Rendered as
    /// `ravel_maintain_last_cycle_completed_timestamp_seconds`; its age is the
    /// maintain-liveness signal (issue #1683).
    pub last_cycle_completed_unix_ns: i64,
    /// Panics the supervisor caught in the loop body and restarted after.
    pub loop_panics_total: u64,
    /// Sibling `sys/maintain/workers/` records the heartbeat task's and
    /// scrub's live-set reads rejected, indexed in `RecordReject::ALL` order
    /// (ADR-3130 decision 4).
    pub worker_record_rejects: [u64; ravel_fleet::record_auth::RecordReject::ALL.len()],
}

impl MaintenanceOwnershipSnapshot {
    /// Read a scrape from the live [`crate::maintain::MaintenanceOwnershipMetrics`],
    /// the mapping the `/metrics` handler uses, shared with the tests.
    pub fn from_metrics(metrics: &crate::maintain::MaintenanceOwnershipMetrics) -> Self {
        MaintenanceOwnershipSnapshot {
            workers_live: metrics.workers_live(),
            units_owned: metrics.units_owned(),
            compactions_in_flight: metrics.compactions_in_flight(),
            units_stalled: metrics.units_stalled(),
            memo_warm_start_units: metrics.memo_warm_start_units(),
            full_sweep_passes_total: metrics.full_sweep_passes_total(),
            last_cycle_completed_unix_ns: metrics.last_cycle_completed_unix_ns(),
            loop_panics_total: metrics.loop_panics_total(),
            worker_record_rejects: metrics
                .worker_record_rejects()
                .by_reason()
                .map(|(_, count)| count),
        }
    }
}

/// No `tenant_hash` label on any series here (ADR-0044 section 4): every
/// sample is process-wide, not per-tenant, so the closed-label-set rule this
/// unauthenticated route enforces is satisfied trivially -- there is no
/// tenant dimension to add in the first place.
fn render_maintain_ownership_family(
    out: &mut String,
    mode: Mode,
    snapshot: &MaintenanceOwnershipSnapshot,
) {
    write_header(
        out,
        "ravel_maintain_workers_live",
        "In-process maintenance workers this supervisor currently sees as live \
         (ADR-0065 decision 1).",
        "gauge",
    );
    write_sample(
        out,
        "ravel_maintain_workers_live",
        &[Label::Mode(mode)],
        snapshot.workers_live,
    );

    write_header(
        out,
        "ravel_maintain_units_owned",
        "Owned (tenant, signal, shard) units this process is currently maintaining \
         (ADR-0065 decision 2).",
        "gauge",
    );
    write_sample(
        out,
        "ravel_maintain_units_owned",
        &[Label::Mode(mode)],
        snapshot.units_owned,
    );

    write_header(
        out,
        "ravel_maintain_compactions_in_flight",
        "Bucket merges this process has started and not yet published, failed, or \
         abandoned. A merge starts once its bucket has passed its gates and, for a \
         run that takes a claim, its claim is held, before its first catalog or \
         block read.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_maintain_compactions_in_flight",
        &[Label::Mode(mode)],
        snapshot.compactions_in_flight,
    );

    write_header(
        out,
        "ravel_maintain_units_stalled",
        "Owned units with consecutive failing ticks past the configured threshold \
         (ADR-0065 decision 2's stuck-owner mitigation). Alert on a sustained nonzero \
         value, not on any single scrape.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_maintain_units_stalled",
        &[Label::Mode(mode)],
        snapshot.units_stalled,
    );

    write_header(
        out,
        "ravel_maintain_memo_warm_start_units_total",
        "Units seeded from a durable memo snapshot on handoff or startup, instead of \
         rescanning cold (ADR-0065 decision 3).",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_memo_warm_start_units_total",
        &[Label::Mode(mode)],
        snapshot.memo_warm_start_units,
    );

    write_header(
        out,
        "ravel_maintain_full_sweep_passes_total",
        "Full (unscoped) sweep passes run, as opposed to a zone-scoped sweep \
         (ADR-0065 decision 3).",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_full_sweep_passes_total",
        &[Label::Mode(mode)],
        snapshot.full_sweep_passes_total,
    );

    // The liveness gauge, and the only figure in this family that moves when the
    // loop STOPS rather than when it runs. Every other maintenance gauge is
    // written at the end of a cycle that completed, so a dead loop freezes them
    // at their last healthy values; this one's age keeps growing. `0` means no
    // cycle has completed since this process started, which is why the alert
    // rule in docs/guides/observability.md carries a `for:` long enough to
    // cover a freshly started process's first interval (issue #1683, mirroring
    // ravel_catalog_fold_last_success_timestamp_seconds).
    write_header(
        out,
        "ravel_maintain_last_cycle_completed_timestamp_seconds",
        "Unix time the maintenance loop last completed a cycle in this process, 0 if none has completed yet. Its age is the maintain-liveness signal.",
        "gauge",
    );
    write_sample_f64(
        out,
        "ravel_maintain_last_cycle_completed_timestamp_seconds",
        &[Label::Mode(mode)],
        snapshot.last_cycle_completed_unix_ns as f64 / 1e9,
    );

    write_header(
        out,
        "ravel_maintain_loop_panics_total",
        "Panics caught in the maintenance loop body and restarted by the supervisor. \
         The loop's only crash record: the supervisor keeps the pod up, so an \
         increase() here is the signal that the loop is crash-looping.",
        "counter",
    );
    write_sample(
        out,
        "ravel_maintain_loop_panics_total",
        &[Label::Mode(mode)],
        snapshot.loop_panics_total,
    );

    write_header(
        out,
        "ravel_maintain_worker_record_rejects_total",
        "Sibling sys/maintain/workers/ records this process's live-set reads (the heartbeat \
         task's and scrub's) rejected, by reason (ADR-3130 decision 4). A key whose \
         modification time is past the liveness window is skipped before the read, uncounted; \
         a verified record whose stamp is past the window is stale_stamp.",
        "counter",
    );
    for (reason, count) in ravel_fleet::record_auth::RecordReject::ALL
        .into_iter()
        .zip(snapshot.worker_record_rejects)
    {
        write_sample(
            out,
            "ravel_maintain_worker_record_rejects_total",
            &[Label::Mode(mode), Label::WorkerRecordRejectReason(reason)],
            count,
        );
    }
}

/// One scrape's RLOG k-way merge peak-bytes gauge (ADR-0065 decision 4),
/// sourced from `ravel_maintain::MergeMemoryTracker`. No `tenant_hash`: the
/// tracker is one process-wide handle shared across every tenant's merges.
fn render_merge_memory_family(
    out: &mut String,
    mode: Mode,
    tracker: &ravel_maintain::MergeMemoryTracker,
) {
    write_header(
        out,
        "ravel_maintain_rlog_merge_peak_bytes",
        "High-water mark of RLOG k-way merge memory, by kind: transient (in-flight \
         fetched-minus-released block bytes) or total (transient plus buffered writer \
         output) (ADR-0065 decision 4).",
        "gauge",
    );
    write_sample(
        out,
        "ravel_maintain_rlog_merge_peak_bytes",
        &[
            Label::Mode(mode),
            Label::MergeMemoryKind(MergeMemoryKind::Transient),
        ],
        tracker.peak_transient_bytes(),
    );
    write_sample(
        out,
        "ravel_maintain_rlog_merge_peak_bytes",
        &[
            Label::Mode(mode),
            Label::MergeMemoryKind(MergeMemoryKind::Total),
        ],
        tracker.peak_total_bytes(),
    );
}

/// One scrape's alert-evaluation counters (issue #532), folded across every
/// tenant this process evaluates, plus the loop's liveness gauge.
///
/// Decoupled from [`crate::alerting::AlertMetrics`] so the renderer is testable
/// with a plain struct literal, matching [`MaintenanceOwnershipSnapshot`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AlertSnapshot {
    pub rules_evaluated: u64,
    pub rules_failed: u64,
    pub records_written: u64,
    pub repeats_queued: u64,
    pub notifications_delivered: u64,
    pub notifications_failed: u64,
    /// Notifications deferred to a later tick because the per-tick delivery
    /// deadline elapsed first. A counter, rendered as
    /// `ravel_alert_notifications_deferred_total`.
    pub notifications_deferred: u64,
    /// Notifications waiting for every sink to accept them right now, summed
    /// over this process's evaluators. A gauge, rendered as
    /// `ravel_alert_undelivered_notifications`.
    pub undelivered_notifications: u64,
    /// Ticks that held the lease and evaluated every rule.
    pub ticks_evaluated: u64,
    /// Ticks that skipped evaluation because a peer replica held the lease.
    /// Healthy, and the steady state of every non-holding replica.
    pub ticks_lease_not_held: u64,
    /// Ticks that skipped evaluation because the lease read or write failed.
    pub ticks_lease_unavailable: u64,
    /// Ticks that evaluated nothing because the alert history was unreadable.
    pub ticks_history_unavailable: u64,
    /// Alert history objects the fold skipped because their RLOG version is
    /// older than this build reads (ADR-2708 decision D6). Rendered as
    /// `ravel_alert_history_records_skipped_total{reason="unsupported_version"}`.
    pub history_skipped_unsupported_version: u64,
    /// Ticks the alert evaluator refused because an alert history object's RLOG
    /// version is newer than this build reads (ADR-4233 decision 4, hazard H3).
    /// Rendered as `ravel_alert_history_newer_version_refusals_total`.
    pub history_newer_version_refusals: u64,
    /// Unix nanoseconds the alert loop last completed a tick, `0` if none has
    /// completed yet. Rendered as
    /// `ravel_alert_last_tick_completed_timestamp_seconds`; its age is the
    /// alert-loop liveness signal.
    pub last_tick_completed_unix_ns: i64,
}

impl AlertSnapshot {
    /// This scrape's tick count for one outcome. Exhaustive, so adding an
    /// outcome breaks the compile here rather than rendering a silent zero.
    fn ticks(&self, outcome: crate::alerting::AlertTickOutcome) -> u64 {
        use crate::alerting::AlertTickOutcome;
        match outcome {
            AlertTickOutcome::Evaluated => self.ticks_evaluated,
            AlertTickOutcome::LeaseNotHeld => self.ticks_lease_not_held,
            AlertTickOutcome::LeaseUnavailable => self.ticks_lease_unavailable,
            AlertTickOutcome::HistoryUnavailable => self.ticks_history_unavailable,
        }
    }
}

/// No `tenant_hash` label on any series here (ADR-0044 section 4): one process
/// runs one evaluator per tenant that has rules, and every counter below is the
/// sum across them. A per-tenant breakdown would put a raw tenant hash on this
/// unauthenticated route, which that section blocks.
///
/// Rendered only when this process built at least one evaluator
/// ([`crate::alerting::active_alert_metrics`]). A deployment that configured no
/// alert rules therefore carries none of these series at all, rather than a row
/// of permanent zeros an alert rule would have to special-case.
pub(crate) fn render_alert_family(out: &mut String, mode: Mode, snapshot: &AlertSnapshot) {
    write_header(
        out,
        "ravel_alert_rules_evaluated_total",
        "Alert rules whose query ran and whose condition was decided, cumulative across ticks and tenants.",
        "counter",
    );
    write_sample(
        out,
        "ravel_alert_rules_evaluated_total",
        &[Label::Mode(mode)],
        snapshot.rules_evaluated,
    );

    write_header(
        out,
        "ravel_alert_rules_failed_total",
        "Alert rules skipped because the query, the condition, or the write failed. Every one is logged; the rule is retried next tick.",
        "counter",
    );
    write_sample(
        out,
        "ravel_alert_rules_failed_total",
        &[Label::Mode(mode)],
        snapshot.rules_failed,
    );

    write_header(
        out,
        "ravel_alert_records_written_total",
        "Alert transition records durably written.",
        "counter",
    );
    write_sample(
        out,
        "ravel_alert_records_written_total",
        &[Label::Mode(mode)],
        snapshot.records_written,
    );

    write_header(
        out,
        "ravel_alert_repeats_queued_total",
        "Repeat notifications queued for a still-firing alert. A repeat re-sends the folded latest record with no new durable write, so it advances this counter and then ravel_alert_notifications_delivered_total, never ravel_alert_records_written_total.",
        "counter",
    );
    write_sample(
        out,
        "ravel_alert_repeats_queued_total",
        &[Label::Mode(mode)],
        snapshot.repeats_queued,
    );

    write_header(
        out,
        "ravel_alert_notifications_delivered_total",
        "Notifications delivered to every configured sink, including ones carried over from an earlier tick's failure.",
        "counter",
    );
    write_sample(
        out,
        "ravel_alert_notifications_delivered_total",
        &[Label::Mode(mode)],
        snapshot.notifications_delivered,
    );

    write_header(
        out,
        "ravel_alert_notifications_failed_total",
        "Notifications attempted but not accepted by every configured sink, counted once per tick per notification, so one stuck notification keeps advancing this while it is retried.",
        "counter",
    );
    write_sample(
        out,
        "ravel_alert_notifications_failed_total",
        &[Label::Mode(mode)],
        snapshot.notifications_failed,
    );

    write_header(
        out,
        "ravel_alert_notifications_deferred_total",
        "Notifications not attempted in a tick because the per-tick delivery deadline (half the evaluation interval) elapsed first, counted once per notification per tick: a notification deferred again on the next tick is counted again. They keep their place at the front of the queue. A rising value has two causes: a sink too slow to drain the queue within a tick, or a tick whose work before delivery (history fold, rule evaluation, memo write) already ran past the deadline, in which case every notification after the first is deferred even when every sink answers at once.",
        "counter",
    );
    write_sample(
        out,
        "ravel_alert_notifications_deferred_total",
        &[Label::Mode(mode)],
        snapshot.notifications_deferred,
    );

    write_header(
        out,
        "ravel_alert_undelivered_notifications",
        "Notifications not yet accepted by every configured sink, at most one per alert identity. While a sink keeps failing it grows without bound, by one for every identity that transitions.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_alert_undelivered_notifications",
        &[Label::Mode(mode)],
        snapshot.undelivered_notifications,
    );

    // One counter split by a closed outcome, not three independent flags. The
    // outcomes are mutually exclusive per tick, and `lease_not_held` is the
    // healthy steady state of every replica that is not the lease holder, so it
    // has to be countable without being failure: an alert rule that sums it
    // with the two store-failure outcomes turns a normal multi-replica
    // deployment into a permanent alarm.
    write_header(
        out,
        "ravel_alert_ticks_total",
        "Alert evaluation ticks by outcome: evaluated (this replica held the tenant lease and evaluated every rule), lease_not_held (a peer held it, the healthy multi-replica steady state), lease_unavailable (the lease read or write failed), history_unavailable (the alert history was unreadable, so nothing was evaluated).",
        "counter",
    );
    for outcome in crate::alerting::AlertTickOutcome::ALL {
        write_sample(
            out,
            "ravel_alert_ticks_total",
            &[Label::Mode(mode), Label::AlertOutcome(outcome)],
            snapshot.ticks(outcome),
        );
    }

    write_header(
        out,
        "ravel_alert_history_records_skipped_total",
        "Alert history objects (one transition record each) the alert evaluator's history fold skipped instead of aborting, by reason, counted once per fold that read one, so an object still in the fold's tail is counted again on each tick until the state memo's watermark passes its hour (ADR-2708 decision D6). reason=\"unsupported_version\": an RLOG object whose format version is older than this build reads and whose bytes match its commit record's content hash. An object newer than this build reads is not skipped: it refuses the tick and is counted in ravel_alert_history_newer_version_refusals_total (ADR-4233 decision 4). A skipped record's alert keeps its state memo copy, or on a full fold is treated as absent, so a still-live condition can notify once more. A warn log line names the tenant and object key.",
        "counter",
    );
    for reason in crate::alerting::AlertHistorySkipReason::ALL {
        let value = match reason {
            crate::alerting::AlertHistorySkipReason::UnsupportedVersion => {
                snapshot.history_skipped_unsupported_version
            }
        };
        write_sample(
            out,
            "ravel_alert_history_records_skipped_total",
            &[Label::Mode(mode), Label::AlertHistorySkipReason(reason)],
            value,
        );
    }

    write_header(
        out,
        "ravel_alert_history_newer_version_refusals_total",
        "Alert evaluation ticks the history fold refused because an alert history object carries an RLOG format version newer than this build reads and its bytes match its commit record's content hash (ADR-4233 decision 4, hazard H3), counted once per refused fold. The tick reports outcome=\"history_unavailable\", keeps the previous durable state, and writes no transition and no state memo, so the object stays in every later fold and this rises on every tick that folds that history until the evaluator runs a build whose RLOG reader window includes that version. An object that reads as an out-of-window version but does not match that hash is corrupt and fails the tick without moving this counter. A warn log line names the tenant and object key.",
        "counter",
    );
    write_sample(
        out,
        "ravel_alert_history_newer_version_refusals_total",
        &[Label::Mode(mode)],
        snapshot.history_newer_version_refusals,
    );

    // The liveness gauge, and the only figure in this family that moves when
    // the loop STOPS rather than when it runs. Every counter above is
    // cumulative, so a dead evaluator leaves them frozen and indistinguishable
    // from a healthy deployment whose rules never fire; this one's age keeps
    // growing. `0` means no tick has completed since this process started,
    // which is why the alert rule in docs/guides/observability.md carries a
    // `for:` long enough to cover a freshly started process's first interval
    // (the same shape as ravel_maintain_last_cycle_completed_timestamp_seconds).
    // A tick that ended in lease_not_held stamps it: a standby replica is
    // alive, and holding it back would alarm on the steady state.
    write_header(
        out,
        "ravel_alert_last_tick_completed_timestamp_seconds",
        "Unix time the alert evaluation loop last completed a tick in this process, 0 if none has completed yet. Its age is the alert-loop liveness signal.",
        "gauge",
    );
    write_sample_f64(
        out,
        "ravel_alert_last_tick_completed_timestamp_seconds",
        &[Label::Mode(mode)],
        snapshot.last_tick_completed_unix_ns as f64 / 1e9,
    );
}

/// Per-level breakdown of one signal's `checksum_mismatch` counter (issue
/// #1686): which commit-lineage part -- `l0`, `l1`, or `rewrite` -- the
/// scrub corpus found the corruption in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScrubLevelCounts {
    pub l0: u64,
    pub l1: u64,
    pub rewrite: u64,
}

/// One signal's `ravel_scrub_unreadable_total`, per reason and level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScrubUnreadableCounts {
    pub access_denied: ScrubLevelCounts,
    pub permanent: ScrubLevelCounts,
    pub retry_exhausted: ScrubLevelCounts,
}

impl ScrubUnreadableCounts {
    fn get(&self, reason: UnreadableReason, level: ScrubLevel) -> u64 {
        let by_level = match reason {
            UnreadableReason::AccessDenied => &self.access_denied,
            UnreadableReason::Permanent => &self.permanent,
            UnreadableReason::RetryExhausted => &self.retry_exhausted,
        };
        match level {
            ScrubLevel::L0 => by_level.l0,
            ScrubLevel::L1 => by_level.l1,
            ScrubLevel::Rewrite => by_level.rewrite,
        }
    }
}

/// One signal's at-rest scrubber counters for one scrape (ADR-0059 decisions
/// 1, 3).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScrubSignalSnapshot {
    pub signal: Signal,
    /// Objects that failed at-rest integrity re-verification for this signal:
    /// a whole-object blake3 mismatch against the recorded content hash (bit
    /// rot / partial write) or a footer/section crc failure. Both are
    /// data-object corruption, so both increment this one counter, broken
    /// down by which commit-lineage part (`l0`, `l1`, `rewrite`) it came from
    /// (issue #1686).
    pub checksum_mismatch: ScrubLevelCounts,
    /// Objects and records the scrub could not read at all for this signal,
    /// by reason and level: `ravel_scrub_unreadable_total`.
    pub unreadable: ScrubUnreadableCounts,
    /// Objects where the covering name-postings object omitted a `__name__`
    /// the object really carries (a false negative). Wired but only
    /// nonzero once covering-postings resolution lands in the scrub task.
    pub postings_disagreement: u64,
    /// Sealed commit records absent from the folded snapshot for this signal
    /// (an under-count): `ravel_scrub_seal_divergence_total{reason="missing"}`
    /// (ADR-0059 decision 2).
    pub seal_divergence_missing: u64,
    /// Snapshot entries whose `content_hash` disagreed with the sealed commit
    /// record for this signal:
    /// `ravel_scrub_seal_divergence_total{reason="mismatched"}`.
    pub seal_divergence_mismatched: u64,
    /// Fraction of the current rotation's listing entries the content-tier
    /// cursor has consumed so far for this signal, in `[0.0, 1.0]` (operator
    /// visibility into cadence).
    pub cursor_position: f64,
    /// Shard ticks whose rotation could not finish inside its allotted window
    /// at the catch-up ceiling for this signal: `ravel_scrub_behind_total`
    /// (ADR-1686 amendment).
    pub rotation_behind: u64,
    /// Consecutive ticks the worst shard of this signal has held its marker
    /// on one unit whose GETs fail retryably, as of the last scrub cycle:
    /// `ravel_scrub_marker_held_ticks`.
    pub marker_held_ticks: u64,
}

/// One scrape's at-rest scrubber counters (ADR-0059 decisions 1, 3), per
/// signal. `Some` only where the maintenance loop, and so the scrubber, runs
/// ([`crate::ServerConfig::runs_maintenance`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ScrubSnapshot {
    pub signals: Vec<ScrubSignalSnapshot>,
}

/// The at-rest scrubber family (ADR-0059 decision 3). Follows
/// [`render_maintain_safety_family`]'s conventions exactly: per-signal series
/// under `{mode, signal}` and deliberately no `tenant_hash` label (ADR-0044
/// section 4 blocks any per-tenant series on this unauthenticated route). The
/// two anomaly counters carry the same zero-is-not-absence discipline every
/// other family keeps (a series per maintained signal even at zero), so an
/// alert can fire on `increase(...) > 0`; `cursor_position` is a gauge.
fn render_scrub_family(out: &mut String, mode: Mode, snapshot: &ScrubSnapshot) {
    fn labels(mode: Mode, signal: Signal) -> [Label; 2] {
        [Label::Mode(mode), Label::Signal(signal)]
    }

    write_header(
        out,
        "ravel_scrub_checksum_mismatch_total",
        "Data objects that failed at-rest integrity re-verification (whole-object blake3 mismatch \
         or footer/section crc failure), by signal and level (ADR-0059, issue #1686): \
         level=\"l0\" is an original ingested segment, level=\"l1\" a compaction output part, \
         level=\"rewrite\" a selective-erasure rewrite output part. Alert on increase() > 0: there \
         is no redundant copy to repair from, so a nonzero increase is corruption an operator \
         must investigate, with one caveat on level=\"l0\" only: an L0 segment a live compaction \
         has already folded into an l1 part is scrubbed anyway, so check whether the hour is \
         compacted before treating an l0 mismatch as unrecoverable.",
        "counter",
    );
    for signal in &snapshot.signals {
        for level in [ScrubLevel::L0, ScrubLevel::L1, ScrubLevel::Rewrite] {
            let value = match level {
                ScrubLevel::L0 => signal.checksum_mismatch.l0,
                ScrubLevel::L1 => signal.checksum_mismatch.l1,
                ScrubLevel::Rewrite => signal.checksum_mismatch.rewrite,
            };
            write_sample(
                out,
                "ravel_scrub_checksum_mismatch_total",
                &[
                    Label::Mode(mode),
                    Label::Signal(signal.signal),
                    Label::ScrubLevel(level),
                ],
                value,
            );
        }
    }

    write_header(
        out,
        "ravel_scrub_unreadable_total",
        "Objects and records the content-tier scrub could not read, and so could not verify, by \
         signal, level and reason (ADR-1686 amendment). Not corruption: the bytes were never \
         read, and ravel_scrub_checksum_mismatch_total counts only bytes that were read and did \
         not match. reason=\"access_denied\" is a GET the store refused as access denied (a \
         bucket or key policy, or a credential fault); reason=\"permanent\" is any other GET \
         error retrying cannot clear, or a record whose bytes do not decode; \
         reason=\"retry_exhausted\" is a GET that still failed with a retryable error after its \
         unit held the marker for the maximum number of ticks (see \
         ravel_scrub_marker_held_ticks), so the scrub moved past it. An object counts \
         once at its own level; a record counts once at the record's own level (l0 a commit \
         record, l1 a compaction record, rewrite a rewrite record) however many objects it \
         names, and those objects go unverified this rotation. An object or record deleted after \
         it was listed is not counted. Alert on increase() > 0: what it counts stays unverified \
         until a later rotation reads it, and an access denial recurs every rotation until the \
         policy or credential is fixed.",
        "counter",
    );
    for signal in &snapshot.signals {
        for level in [ScrubLevel::L0, ScrubLevel::L1, ScrubLevel::Rewrite] {
            for reason in UnreadableReason::ALL {
                write_sample(
                    out,
                    "ravel_scrub_unreadable_total",
                    &[
                        Label::Mode(mode),
                        Label::Signal(signal.signal),
                        Label::ScrubLevel(level),
                        Label::ScrubUnreadableReason(reason),
                    ],
                    signal.unreadable.get(reason, level),
                );
            }
        }
    }

    write_header(
        out,
        "ravel_scrub_postings_disagreement_total",
        "Objects whose covering name-postings object omitted a __name__ the object really carries \
         (a false negative), by signal (ADR-0059).",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_scrub_postings_disagreement_total",
            &labels(mode, signal.signal),
            signal.postings_disagreement,
        );
    }

    write_header(
        out,
        "ravel_scrub_seal_divergence_total",
        "Divergences between the folded snapshot and the re-listed sealed commit history, by \
         signal and reason (ADR-0059 decision 2): reason=\"missing\" is a sealed commit record \
         absent from the snapshot (an under-count), reason=\"mismatched\" a snapshot entry \
         whose content_hash disagrees with the sealed record. Orphaned entries (a snapshot entry \
         with no surviving commit record) are the expected retention-after-fold shape and are \
         never counted. Alert on increase() > 0.",
        "counter",
    );
    for signal in &snapshot.signals {
        for reason in ScrubReason::ALL {
            let value = match reason {
                ScrubReason::Missing => signal.seal_divergence_missing,
                ScrubReason::Mismatched => signal.seal_divergence_mismatched,
            };
            write_sample(
                out,
                "ravel_scrub_seal_divergence_total",
                &[
                    Label::Mode(mode),
                    Label::Signal(signal.signal),
                    Label::ScrubReason(reason),
                ],
                value,
            );
        }
    }

    write_header(
        out,
        "ravel_scrub_cursor_position",
        "Fraction of the current scrub rotation's commit shard listing entries the content-tier \
         cursor has consumed so far, by signal, in [0,1] (ADR-0059 decision 3, ADR-1686). A \
         rotation completes within --scrub-period P, or half the tenant's retention window when \
         that is shorter; a value stuck near 0 means scrubbing is not keeping pace.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample_f64(
            out,
            "ravel_scrub_cursor_position",
            &labels(mode, signal.signal),
            signal.cursor_position,
        );
    }

    write_header(
        out,
        "ravel_scrub_behind_total",
        "Shard ticks whose content-tier rotation cannot finish inside its window, by signal \
         (ADR-1686 amendment): the entries the tick needed to reach the end of the listing by the \
         deadline exceeded four times the rotation's sustained rate, the most one tick may take. \
         The window is --scrub-period P, capped at half the tenant's retention window. Causes: a \
         shard whose sustained commit rate is above four times the measured sustained rate, or \
         scrub cycles that take longer than a tick, so fewer ticks run than the window allows. \
         Changing P does not help with the first, since the needed rate and the ceiling both \
         scale with 1/window. A marker held on a unit whose GETs keep failing retryably \
         increments this only once the lost ticks push the needed rate past the ceiling, so it \
         is not the signal for a held marker: ravel_scrub_marker_held_ticks is. A nonzero \
         increase means some objects may expire before they are verified; the log line beside \
         it names the entries per tick needed and allowed, the window, and P.",
        "counter",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_scrub_behind_total",
            &labels(mode, signal.signal),
            signal.rotation_behind,
        );
    }

    write_header(
        out,
        "ravel_scrub_marker_held_ticks",
        "Consecutive scrub ticks the worst shard of this signal has held its content-tier marker \
         on one unit because a GET of it failed with a retryable error (throttled, timeout, \
         transient), as of the last scrub cycle (ADR-1686 amendment). 0 when no shard is held. \
         After 6 held ticks, six hours of tick cadence at the default one-hour tick, the next \
         tick moves past the unit and counts each of its records and objects that still fail \
         on ravel_scrub_unreadable_total{reason=\"retry_exhausted\"}. A value that keeps \
         returning to 6 means the store keeps failing that shard's reads.",
        "gauge",
    );
    for signal in &snapshot.signals {
        write_sample(
            out,
            "ravel_scrub_marker_held_ticks",
            &labels(mode, signal.signal),
            signal.marker_held_ticks,
        );
    }
}

/// The ADR-0046 read caches' counters. Two caches
/// share this one family: the query fetchers' RAM cache (`fetch`) and the
/// catalog's content-addressed byte cache (`catalog`), told apart by the
/// `cache=` label, the same one-name-split-by-a-closed-dimension discipline
/// every other family here uses. There is no `signal` split. Request hit rate
/// is `hits / (hits + misses)` and byte hit rate is `bytes_served /
/// (bytes_served plus bytes_admitted)`; both are left for PromQL to compute per
/// `cache` from the raw counters, not baked in here. The family deliberately
/// omits `single_flight_collapses` because that is a separate fleet-wide
/// collapse-rate metric, not this one, and this family must not preempt that
/// decision by shipping a shape it did not choose.
///
/// Each cache is rendered only when it is attached (`Some`): a `--disable-cache`
/// process passes `None` for both and this family is skipped entirely (see
/// [`render`]); a process with the fetcher cache off but the catalog byte cache
/// on, or vice versa, renders only the family that exists. Every metric name's
/// header is written once even when both caches are present, so the exposition
/// stays well-formed (one HELP/TYPE line per name, then its samples).
fn render_cache_family(
    out: &mut String,
    mode: Mode,
    fetch: Option<&CacheMetricsSnapshot>,
    fetch_disk: Option<&CacheMetricsSnapshot>,
    catalog: Option<&CacheMetricsSnapshot>,
    catalog_disk: Option<&CacheMetricsSnapshot>,
) {
    // Per family: (cache label, RAM-tier snapshot, disk-tier snapshot). The disk
    // snapshot is `Some` only when `--cache-dir` attached a disk tier to that
    // family (#97).
    let families = [
        (CacheFamily::Fetch, fetch, fetch_disk),
        (CacheFamily::Catalog, catalog, catalog_disk),
    ];

    // One metric name at a time: header once, then a sample per attached tier.
    // With NO disk tier for a family, its RAM sample carries only the `cache=`
    // label, byte-for-byte the pre-#97 output. With a disk tier present, the RAM
    // sample gains `tier=ram` and the disk sample carries `tier=disk`, so the two
    // orthogonal labels (`cache=`, `tier=`) split the family. `field` picks the
    // counter this metric renders.
    let mut emit = |name: &str, help: &str, field: fn(&CacheMetricsSnapshot) -> u64| {
        write_header(out, name, help, "counter");
        for (family, ram, disk) in families {
            if let Some(ram) = ram {
                if disk.is_some() {
                    write_sample(
                        out,
                        name,
                        &[
                            Label::Mode(mode),
                            Label::Cache(family),
                            Label::CacheTier(CacheTier::Ram),
                        ],
                        field(ram),
                    );
                } else {
                    write_sample(
                        out,
                        name,
                        &[Label::Mode(mode), Label::Cache(family)],
                        field(ram),
                    );
                }
            }
            if let Some(disk) = disk {
                write_sample(
                    out,
                    name,
                    &[
                        Label::Mode(mode),
                        Label::Cache(family),
                        Label::CacheTier(CacheTier::Disk),
                    ],
                    field(disk),
                );
            }
        }
    };

    emit(
        "ravel_cache_hits_total",
        "Read-cache lookups served from the cache.",
        |s| s.hits,
    );
    emit(
        "ravel_cache_misses_total",
        "Read-cache lookups not found in the cache.",
        |s| s.misses,
    );
    emit(
        "ravel_cache_bytes_served_total",
        "Bytes served from the cache on a hit.",
        |s| s.bytes_served,
    );
    emit(
        "ravel_cache_bytes_admitted_total",
        "Bytes admitted into the cache after a miss.",
        |s| s.bytes_admitted,
    );
    emit(
        "ravel_cache_evictions_total",
        "Entries evicted from the read cache by its S3-FIFO policy.",
        |s| s.evictions,
    );
    emit(
        "ravel_cache_disk_errors_degraded_to_misses_total",
        "Disk-tier reads that found an entry at its canonical path but discarded it (short \
         read, bad header, key mismatch, or a failed crc32c check) rather than a clean miss. \
         Nonzero here means the disk tier is unhealthy, not merely cold.",
        |s| s.disk_errors_degraded_to_misses,
    );
    emit(
        "ravel_cache_disk_entries_expired_max_age_total",
        "Disk-tier entries dropped because their stamped write time aged past the configured \
         max-age (ADR-0064), by a read, the startup scan, or the periodic sweep. This is an \
         expiry, not corruption: the bytes of an erased subject are physically removed from \
         local disk within the max-age bound.",
        |s| s.disk_entries_expired_max_age,
    );
}

/// The fetcher cache's RAM-tier hits and served bytes split by the access
/// intent each lookup carried (ADR-3072 decision 3a), as two families of their
/// own so [`render_cache_family`]'s label sets stay as they are. One sample per
/// intent, all three always rendered; the three `hits` samples sum to that
/// tier's `ravel_cache_hits_total`. The cache counts misses and admitted bytes
/// cache-wide, not per intent, so neither has an intent family. Skipped when
/// the fetcher cache is off.
fn render_cache_intent_family(
    out: &mut String,
    mode: Mode,
    intents: Option<&ravel_cache::IntentMetricsSnapshot>,
) {
    let Some(intents) = intents else {
        return;
    };
    let mut emit = |name: &str, help: &str, field: fn(&ravel_cache::IntentCounters) -> u64| {
        write_header(out, name, help, "counter");
        for intent in [
            ravel_cache::AccessIntent::Interactive,
            ravel_cache::AccessIntent::BulkScan,
            ravel_cache::AccessIntent::Maintenance,
        ] {
            write_sample(
                out,
                name,
                &[
                    Label::Mode(mode),
                    Label::Cache(CacheFamily::Fetch),
                    Label::CacheIntent(intent),
                ],
                field(&intents.for_intent(intent)),
            );
        }
    };
    emit(
        "ravel_cache_intent_hits_total",
        "Fetcher RAM-cache lookups served from the cache, by the access intent of the read.",
        |c| c.hits,
    );
    emit(
        "ravel_cache_intent_bytes_served_total",
        "Bytes the fetcher RAM cache served on a hit, by the access intent of the read.",
        |c| c.bytes_served,
    );
}

/// Live (not cumulative) resident bytes and entry count for both ADR-0046
/// read caches' tiers -- the query fetchers' RAM cache (`fetch`) and the
/// catalog's content-addressed byte cache (`catalog`) -- plus each cache's
/// resolved startup byte ceiling, so an operator can compare
/// held-vs-budgeted (#1170) without deriving it from a cumulative counter
/// that cannot answer "what is resident right now" -- [`render_cache_family`]
/// above renders that other, cumulative half of the picture (hits, misses,
/// evictions).
///
/// Each cache's residency is rendered only when it is attached (`Some`), the
/// same per-family presence discipline `render_cache_family` uses, and every
/// metric name's header is written once even when both caches are present.
#[allow(clippy::too_many_arguments)]
fn render_cache_residency_family(
    out: &mut String,
    mode: Mode,
    fetch_ram: Option<(usize, u64)>,
    fetch_disk: Option<(usize, u64)>,
    fetch_max_bytes: Option<u64>,
    catalog_ram: Option<(usize, u64)>,
    catalog_disk: Option<(usize, u64)>,
    catalog_max_bytes: Option<u64>,
) {
    // Per family: (cache label, RAM-tier (entries, bytes), disk-tier (entries,
    // bytes)). The disk reading is `Some` only when `--cache-dir` attached a
    // disk tier to that family (#97).
    let families = [
        (CacheFamily::Fetch, fetch_ram, fetch_disk),
        (CacheFamily::Catalog, catalog_ram, catalog_disk),
    ];

    // One metric name at a time: header once, then a sample per attached
    // tier of each family. Same disk-tier-present-or-not label discipline
    // `render_cache_family` uses: with no disk tier, the RAM sample carries
    // only `cache=`; with one, the RAM sample gains `tier="ram"` and the disk
    // sample carries `tier="disk"`. `field` picks entries vs. bytes out of
    // each tier's `(len, bytes)` reading.
    let mut emit = |name: &str, help: &str, field: fn((usize, u64)) -> u64| {
        write_header(out, name, help, "gauge");
        for (family, ram, disk) in families {
            if let Some(ram) = ram {
                if disk.is_some() {
                    write_sample(
                        out,
                        name,
                        &[
                            Label::Mode(mode),
                            Label::Cache(family),
                            Label::CacheTier(CacheTier::Ram),
                        ],
                        field(ram),
                    );
                } else {
                    write_sample(
                        out,
                        name,
                        &[Label::Mode(mode), Label::Cache(family)],
                        field(ram),
                    );
                }
            }
            if let Some(disk) = disk {
                write_sample(
                    out,
                    name,
                    &[
                        Label::Mode(mode),
                        Label::Cache(family),
                        Label::CacheTier(CacheTier::Disk),
                    ],
                    field(disk),
                );
            }
        }
    };

    emit(
        "ravel_cache_resident_entries",
        "Entries currently held in this read-cache tier (ADR-0046), live rather than cumulative.",
        |(len, _)| len as u64,
    );
    emit(
        "ravel_cache_resident_bytes",
        "Payload bytes currently held in this read-cache tier (ADR-0046), live rather than cumulative.",
        |(_, bytes)| bytes,
    );

    write_header(
        out,
        "ravel_cache_max_bytes",
        "The resolved startup byte ceiling for this cache, shared by its RAM and disk tiers, for \
         comparing held-vs-budgeted.",
        "gauge",
    );
    if let Some(max_bytes) = fetch_max_bytes {
        write_sample(
            out,
            "ravel_cache_max_bytes",
            &[Label::Mode(mode), Label::Cache(CacheFamily::Fetch)],
            max_bytes,
        );
    }
    if let Some(max_bytes) = catalog_max_bytes {
        write_sample(
            out,
            "ravel_cache_max_bytes",
            &[Label::Mode(mode), Label::Cache(CacheFamily::Catalog)],
            max_bytes,
        );
    }
}

/// The ADR-2633 memory gate families, as amended for issues #2806 and
/// #2838. The available reading and the close floor are the budget's own
/// gate figures, the resident reading and the purge floor the sampler's;
/// only the sampler writes any of them, so all four read 0 when the gate is
/// off. The `admission` and `grow` refusal sites render 0: their checks are
/// ADR-2633 task 3.
fn render_memory_gate_family(
    out: &mut String,
    mode: Mode,
    budget: &ravel_memory::MemoryBudget,
    stats: &crate::memory_gate::MemoryGateStatsSnapshot,
) {
    let nanos_to_seconds = |nanos: u64| nanos as f64 / 1_000_000_000.0;
    let labels = [Label::Mode(mode)];
    let scalars: [(&str, &str, &str, u64); 7] = [
        (
            "ravel_memory_gate_available_bytes",
            "Host available memory as the memory gate sampler last read it, after the forced \
             purge when one ran: MemAvailable, or under a finite cgroup memory limit the smaller \
             of MemAvailable and the limit minus its usage plus its inactive file cache; written \
             on every sample, so it shows a dip below the close floor while the gate is still \
             open; 0 when the gate is off or before its first sample.",
            "gauge",
            budget.gate_available(),
        ),
        (
            "ravel_memory_gate_available_floor_bytes",
            "The memory gate's close floor (--memory-gate-min-available-bytes): the gate closes \
             once --memory-gate-close-after-samples consecutive available readings are below it \
             and reopens on the first reading at or above it; 0 when the gate is off or before \
             its first sample.",
            "gauge",
            budget.gate_floor(),
        ),
        (
            "ravel_memory_gate_purge_floor_bytes",
            "The memory gate's purge floor (--memory-gate-purge-available-bytes): a forced purge \
             runs while the available reading is below it, spaced by \
             --memory-gate-purge-min-interval-ms; 0 when the gate is off.",
            "gauge",
            stats.purge_floor_bytes,
        ),
        (
            "ravel_memory_gate_resident_bytes",
            "jemalloc stats.resident as the memory gate sampler last read it, after the forced purge \
             when one ran; 0 when the gate is off or before its first reading.",
            "gauge",
            stats.resident_bytes,
        ),
        (
            "ravel_memory_gate_purges_total",
            "Forced jemalloc purges the memory gate sampler ran, at most one per \
             --memory-gate-purge-min-interval-ms while the available reading is below the purge \
             floor.",
            "counter",
            stats.purges,
        ),
        (
            "ravel_memory_gate_samples_total",
            "Memory gate samples that read host available memory.",
            "counter",
            stats.samples,
        ),
        (
            "ravel_memory_gate_samples_below_floor_total",
            "Memory gate samples whose available reading was below the close floor, whether or \
             not the sample closed the gate: the gate closes only after \
             --memory-gate-close-after-samples consecutive ones, so this moving while \
             ravel_memory_gate_refusals_total does not is a dip too short to close it.",
            "counter",
            stats.samples_below_floor,
        ),
    ];
    for (name, help, kind, value) in scalars {
        write_header(out, name, help, kind);
        write_sample(out, name, &labels, value);
    }

    write_header(
        out,
        "ravel_memory_gate_epoch_refresh_seconds_total",
        "Wall time the memory gate sampler spent reading host available memory, refreshing the \
         jemalloc stats epoch and reading stats.resident, the post-purge re-read included; the \
         forced purge is not counted here.",
        "counter",
    );
    write_sample_f64(
        out,
        "ravel_memory_gate_epoch_refresh_seconds_total",
        &labels,
        nanos_to_seconds(stats.epoch_refresh_nanos),
    );

    write_header(
        out,
        "ravel_memory_gate_purge_seconds",
        "Wall time of each forced jemalloc purge, on the memory gate sampler thread.",
        "histogram",
    );
    let mut cumulative = 0u64;
    for (index, count) in stats.purge_buckets.iter().enumerate() {
        cumulative = cumulative.saturating_add(*count);
        let le = match crate::memory_gate::PURGE_BUCKET_BOUNDS_MICROS.get(index) {
            Some(bound) => (*bound as f64 / 1_000_000.0).to_string(),
            None => "+Inf".to_string(),
        };
        write_histogram_bucket(
            out,
            "ravel_memory_gate_purge_seconds_bucket",
            &labels,
            &le,
            cumulative,
        );
    }
    write_sample_f64(
        out,
        "ravel_memory_gate_purge_seconds_sum",
        &labels,
        nanos_to_seconds(stats.purge_nanos),
    );
    // The `+Inf` bucket, so `_count` can never exceed the last bucket.
    write_sample(
        out,
        "ravel_memory_gate_purge_seconds_count",
        &labels,
        cumulative,
    );

    let gate_sites: &[(MemoryRefusalSite, u64)] = &[
        (MemoryRefusalSite::Admission, 0),
        (MemoryRefusalSite::Reserve, budget.gate_refusals()),
        (MemoryRefusalSite::Grow, 0),
    ];
    let budget_sites: &[(MemoryRefusalSite, u64)] = &[
        (MemoryRefusalSite::Reserve, budget.accounted_refusals()),
        (MemoryRefusalSite::Grow, 0),
    ];
    let refusals = [
        (
            "ravel_memory_gate_refusals_total",
            "Memory reservations refused because the memory gate was closed on host available \
             memory, by check site. Not counted: a refused PromQL range-query selector-cache \
             entry, which fails nothing and is reported in the query's info annotation.",
            gate_sites,
        ),
        (
            "ravel_memory_budget_refusals_total",
            "Memory reservations refused because the process memory budget's ledger was full, by \
             check site. Not counted: a refused PromQL range-query selector-cache entry, which \
             fails nothing and is reported in the query's info annotation.",
            budget_sites,
        ),
    ];
    for (name, help, sites) in refusals {
        write_header(out, name, help, "counter");
        for (site, value) in sites {
            write_sample(
                out,
                name,
                &[Label::Mode(mode), Label::MemoryRefusalSite(*site)],
                *value,
            );
        }
    }
}

/// This process's own allocator-reported figures (#1170), read live at
/// scrape time via [`crate::mem_stats::read`]: a whole-process RSS number
/// cannot say which subsystem grew, so this surfaces the allocator's own
/// breakdown -- or names the allocator plainly when it is not jemalloc,
/// rather than reporting zeros for stats an allocator that isn't jemalloc
/// does not expose.
fn render_allocator_family(
    out: &mut String,
    mode: Mode,
    allocator: crate::mem_stats::AllocatorStats,
) {
    match allocator {
        crate::mem_stats::AllocatorStats::Jemalloc {
            allocated,
            active,
            resident,
            mapped,
            retained,
            background_thread,
        } => {
            write_header(
                out,
                "ravel_process_allocator_bytes",
                "This process's jemalloc-reported byte figures, split by stat= \
                 (allocated/active/resident/mapped/retained).",
                "gauge",
            );
            for (stat, value) in [
                (AllocatorStat::Allocated, allocated),
                (AllocatorStat::Active, active),
                (AllocatorStat::Resident, resident),
                (AllocatorStat::Mapped, mapped),
                (AllocatorStat::Retained, retained),
            ] {
                write_sample(
                    out,
                    "ravel_process_allocator_bytes",
                    &[
                        Label::Mode(mode),
                        Label::Allocator("jemalloc"),
                        Label::AllocatorStat(stat),
                    ],
                    value,
                );
            }
            write_header(
                out,
                "ravel_process_allocator_background_thread",
                "1 when jemalloc's background purge thread is enabled, 0 when it is not, read \
                 from the allocator at scrape time; 0 for the life of the process once the \
                 server has failed to start the thread.",
                "gauge",
            );
            write_sample(
                out,
                "ravel_process_allocator_background_thread",
                &[Label::Mode(mode), Label::Allocator("jemalloc")],
                u64::from(background_thread),
            );
        }
        crate::mem_stats::AllocatorStats::Other { name } => {
            write_header(
                out,
                "ravel_process_allocator_info",
                "Which allocator this process runs under, when it is not jemalloc: a 1-valued info series \
                 naming it, never a stand-in zero for figures this allocator does not expose.",
                "gauge",
            );
            write_sample(
                out,
                "ravel_process_allocator_info",
                &[Label::Mode(mode), Label::Allocator(name)],
                1,
            );
        }
    }
}

/// The per-(tenant, signal) admission counters (ADR-0051 section 6), read
/// from [`AdmissionController::usage_snapshot`] at scrape time and paired with
/// the `--metrics-tenant-labels` decision, matching every other family's
/// snapshot-plus-config shape ([`CatalogCountersSnapshot`]). `tenant_labels`
/// off (the default) folds every tenant's row into `tenant_hash="other"` and
/// sums, so the exposition's cardinality is bounded by the closed [`Signal`]
/// and [`RejectReason`] enums alone, regardless of tenant count; on, each
/// observed tenant keeps its own `tenant_hash`, one set of counters per
/// (tenant, signal). The fold is the same bounded-cardinality mechanism
/// [`TenantHashLabel`] provides everywhere else, and the flag is the opt-in
/// ADR-0044 section 4 blocked per-tenant series on: turned on only where the
/// operator attests the scrape network is trusted (ADR-0051 section 6).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AdmissionCountersSnapshot {
    pub usage: Vec<TenantUsage>,
    pub tenant_labels: bool,
    /// Per-tenant wire (compressed) request-body bytes (ADR-0084 decision 5),
    /// rendered as `ravel_ingest_wire_bytes_total` alongside this family's
    /// charged-bytes counter. Sourced from
    /// [`crate::ingest_byte_metrics::IngestByteMetrics`], not the admission
    /// `usage_snapshot`: the byte-rate bucket charges the decompressed size for
    /// a compressed request, so the wire quantity has no home in that snapshot.
    /// Folded by the same `tenant_labels` gate as `usage`.
    pub wire_bytes: Vec<crate::ingest_byte_metrics::TenantWireBytes>,
    /// Per-tenant normalization-layer decisions (ADR-0051 section 3, layer 3),
    /// rendered as the `skew` and `structural` reasons of this family's
    /// rejection counter plus the separate body-conversion counter. Sourced
    /// from [`crate::normalize_reject_metrics::NormalizeRejectMetrics`], not
    /// the admission `usage_snapshot`: the controller enforces layers 2 and 4
    /// and keeps no row for a decision normalization made. Folded by the same
    /// `tenant_labels` gate as `usage`.
    pub normalize_rejects: Vec<crate::normalize_reject_metrics::TenantNormalizeRejects>,
    /// What the last completed fleet-reconciliation cycle cost and saw
    /// (ADR-0057). Process-global, not per (tenant, signal): one cycle covers
    /// every tenant this process tracks, so its series carry `mode` alone.
    /// All-zero before the first cycle, and in a mode that runs no
    /// reconciliation loop at all.
    pub reconcile_cycle: ReconcileCycleSnapshot,
}

/// The reconciliation cycle figures for one scrape (ADR-0057), assembled from
/// the two places they live: the controller publishes the last cycle's own
/// figures, and the exporter-side accumulator keeps the running reaped total
/// the controller deliberately does not.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReconcileCycleSnapshot {
    /// Last cycle's duration in nanoseconds, measured on the controller's
    /// injected clock. Rendered in seconds.
    pub cycle_duration_ns: i64,
    /// Distinct non-stale sibling processes the last cycle saw, which is the
    /// live fleet size this process reconciled against.
    pub siblings_observed: u64,
    /// Listed keys the last cycle did not GET because the LIST already showed
    /// them past the staleness window.
    pub stale_keys_skipped: u64,
    /// Keys past the reap horizon deleted by every cycle since process start.
    /// A running total, unlike the three figures above: see
    /// [`crate::admission_reconcile::ReconcileCycleMetrics`] for why the
    /// per-cycle count cannot carry the `_total` name itself.
    pub keys_reaped_total: u64,
}

impl ReconcileCycleSnapshot {
    /// Pair the controller's last-cycle copy with the exporter's running
    /// reaped total, the two reads the `/metrics` handler makes.
    pub fn from_parts(
        last_cycle: ravel_ingest::ReconcileCycleStats,
        keys_reaped_total: u64,
    ) -> Self {
        ReconcileCycleSnapshot {
            cycle_duration_ns: last_cycle.cycle_duration_ns,
            siblings_observed: last_cycle.siblings_observed,
            stale_keys_skipped: last_cycle.stale_keys_skipped,
            keys_reaped_total,
        }
    }
}

/// The counters this family sums per rendered series. Split out so the fold
/// (many tenants into `other`) and the per-tenant case share one accumulator;
/// summing the active-series gauge across folded tenants is correct, it is the
/// fleet-total active count for that signal.
#[derive(Debug, Clone, Copy, Default)]
struct AdmissionAcc {
    active: u64,
    requests_admitted: u64,
    bytes_admitted: u64,
    rejected_byte_rate: u64,
    rejected_series_rate: u64,
    rejected_series_cap: u64,
    rejected_clock: u64,
    rejected_skew: u64,
    rejected_structural: u64,
    rejected_resolved_label_bytes: u64,
    body_conversions: u64,
    resource_attrs_dropped: u64,
    reconciliation_failures: u64,
}

impl AdmissionAcc {
    fn rejected(&self, reason: RejectReason) -> u64 {
        match reason {
            RejectReason::ByteRate => self.rejected_byte_rate,
            RejectReason::SeriesRate => self.rejected_series_rate,
            RejectReason::SeriesCap => self.rejected_series_cap,
            RejectReason::Clock => self.rejected_clock,
            RejectReason::Skew => self.rejected_skew,
            RejectReason::Structural => self.rejected_structural,
            RejectReason::ResolvedLabelBytes => self.rejected_resolved_label_bytes,
        }
    }
}

/// `Some(hash)` renders that tenant's real hash; `None` renders `other`.
fn tenant_label(hash: Option<TenantHash>) -> TenantHashLabel {
    match hash {
        Some(hash) => TenantHashLabel::Hash(hash),
        None => TenantHashLabel::Other,
    }
}

fn render_admission_family(out: &mut String, mode: Mode, snapshot: &AdmissionCountersSnapshot) {
    // Fold to (tenant_hash key, signal). With tenant labels off every row keys
    // to `None` (rendered `tenant_hash="other"`) and its counters sum, so N
    // tenants collapse to one series per signal and the exposition's
    // cardinality never grows with tenant count; with them on each observed
    // tenant keeps its own hash, one series set per (tenant, signal).
    let mut rows: std::collections::HashMap<(Option<TenantHash>, Signal), AdmissionAcc> =
        std::collections::HashMap::new();
    for row in &snapshot.usage {
        let key = (
            snapshot.tenant_labels.then_some(row.tenant_hash),
            row.signal,
        );
        let acc = rows.entry(key).or_default();
        acc.active = acc.active.saturating_add(row.active_series);
        acc.requests_admitted = acc
            .requests_admitted
            .saturating_add(row.requests_admitted_total);
        acc.bytes_admitted = acc.bytes_admitted.saturating_add(row.bytes_admitted_total);
        acc.rejected_byte_rate = acc
            .rejected_byte_rate
            .saturating_add(row.requests_rejected_byte_rate_total);
        acc.rejected_series_rate = acc
            .rejected_series_rate
            .saturating_add(row.requests_rejected_series_rate_total);
        acc.rejected_series_cap = acc
            .rejected_series_cap
            .saturating_add(row.series_rejected_cap_total);
        acc.rejected_clock = acc
            .rejected_clock
            .saturating_add(row.requests_rejected_clock_total);
        acc.reconciliation_failures = acc
            .reconciliation_failures
            .saturating_add(row.reconciliation_failures_total);
    }

    // Normalization-layer decisions fold into the same rows, under the same
    // tenant-label gate. A (tenant, signal) that has only these and no
    // admission-controller usage still gets a full row: every other counter
    // renders zero, which is what it is, and the rejection reasons the sender
    // was told about are visible rather than absent.
    for row in &snapshot.normalize_rejects {
        let key = (
            snapshot.tenant_labels.then_some(row.tenant_hash),
            row.signal,
        );
        let acc = rows.entry(key).or_default();
        acc.rejected_skew = acc.rejected_skew.saturating_add(row.skew_total);
        acc.rejected_structural = acc.rejected_structural.saturating_add(row.structural_total);
        acc.rejected_resolved_label_bytes = acc
            .rejected_resolved_label_bytes
            .saturating_add(row.resolved_label_bytes_total);
        acc.body_conversions = acc
            .body_conversions
            .saturating_add(row.body_conversions_total);
        acc.resource_attrs_dropped = acc
            .resource_attrs_dropped
            .saturating_add(row.resource_attrs_dropped_total);
    }

    // A HashMap iterates in an unspecified order; Prometheus does not require
    // sorted output, but a stable render keeps scrapes and test assertions
    // diffable. Order by tenant label then signal name.
    let mut ordered: Vec<((Option<TenantHash>, Signal), AdmissionAcc)> = rows.into_iter().collect();
    ordered.sort_by(|(a_key, _), (b_key, _)| {
        tenant_label(a_key.0)
            .value()
            .cmp(&tenant_label(b_key.0).value())
            .then_with(|| signal_name(a_key.1).cmp(signal_name(b_key.1)))
    });

    // Every sample carries `mode` like every other family here (the module
    // docs' invariant), in addition to the {tenant_hash, signal[, reason]}
    // dimensions ADR-0051 section 6 names.
    fn labels(mode: Mode, hash: Option<TenantHash>, signal: Signal) -> [Label; 3] {
        [
            Label::Mode(mode),
            Label::TenantHash(tenant_label(hash)),
            Label::Signal(signal),
        ]
    }

    write_header(
        out,
        "ravel_admission_active_series",
        "Active series (metrics) or streams (logs) tracked for the active-cap, by tenant and \
         signal.",
        "gauge",
    );
    for ((hash, signal), acc) in &ordered {
        write_sample(
            out,
            "ravel_admission_active_series",
            &labels(mode, *hash, *signal),
            acc.active,
        );
    }

    write_header(
        out,
        "ravel_admission_admitted_total",
        "Requests admitted past the ingest byte-rate layer, by tenant and signal.",
        "counter",
    );
    for ((hash, signal), acc) in &ordered {
        write_sample(
            out,
            "ravel_admission_admitted_total",
            &labels(mode, *hash, *signal),
            acc.requests_admitted,
        );
    }

    write_header(
        out,
        "ravel_admission_admitted_bytes_total",
        "Bytes charged against the ingest byte-rate layer for admitted requests, by tenant and \
         signal. For a gzip-compressed OTLP request this is the decompressed size (ADR-0084 \
         decision 4); for an uncompressed request it equals the wire size. Compare with \
         ravel_ingest_wire_bytes_total to distinguish a tenant that increased telemetry from one \
         that turned compression off.",
        "counter",
    );
    for ((hash, signal), acc) in &ordered {
        write_sample(
            out,
            "ravel_admission_admitted_bytes_total",
            &labels(mode, *hash, *signal),
            acc.bytes_admitted,
        );
    }

    // Wire (compressed) request-body bytes per tenant/signal (ADR-0084 decision
    // 5), sourced from `IngestByteMetrics`, not the admission usage snapshot.
    // Folded by the same `tenant_labels` gate as the counters above so its
    // cardinality is bounded identically. Its ratio to
    // `ravel_admission_admitted_bytes_total` is a tenant's effective
    // compression factor.
    let mut wire_rows: std::collections::HashMap<(Option<TenantHash>, Signal), u64> =
        std::collections::HashMap::new();
    for row in &snapshot.wire_bytes {
        let key = (
            snapshot.tenant_labels.then_some(row.tenant_hash),
            row.signal,
        );
        let acc = wire_rows.entry(key).or_default();
        *acc = acc.saturating_add(row.wire_bytes_total);
    }
    let mut wire_ordered: Vec<((Option<TenantHash>, Signal), u64)> =
        wire_rows.into_iter().collect();
    wire_ordered.sort_by(|(a_key, _), (b_key, _)| {
        tenant_label(a_key.0)
            .value()
            .cmp(&tenant_label(b_key.0).value())
            .then_with(|| signal_name(a_key.1).cmp(signal_name(b_key.1)))
    });
    write_header(
        out,
        "ravel_ingest_wire_bytes_total",
        "Wire (on-the-wire, compressed when the client compressed) OTLP request body bytes \
         admitted, by tenant and signal (ADR-0084 decision 5). Divide \
         ravel_admission_admitted_bytes_total by this to read a tenant's effective compression \
         factor.",
        "counter",
    );
    for ((hash, signal), wire_bytes) in &wire_ordered {
        write_sample(
            out,
            "ravel_ingest_wire_bytes_total",
            &labels(mode, *hash, *signal),
            *wire_bytes,
        );
    }

    write_header(
        out,
        "ravel_admission_rejected_total",
        "Admission rejections by tenant, signal, and reason (byte_rate, series_rate, series_cap, \
         clock, skew, structural, resolved_label_bytes). byte_rate and clock count whole \
         requests; series_rate and series_cap count series; skew, structural and \
         resolved_label_bytes count individual data points, log records, or spans rejected in \
         normalization, matching what the sender is told through OTLP partial success.",
        "counter",
    );
    for ((hash, signal), acc) in &ordered {
        for reason in RejectReason::ALL {
            let mut sample_labels = labels(mode, *hash, *signal).to_vec();
            sample_labels.push(Label::RejectReason(reason));
            write_sample(
                out,
                "ravel_admission_rejected_total",
                &sample_labels,
                acc.rejected(reason),
            );
        }
    }

    // Structured log bodies converted rather than rejected. Deliberately its
    // own family and not a `reason` on the counter above: a conversion is not
    // a rejection, so an operator alerting on rejection reasons must see
    // nothing from them.
    write_header(
        out,
        "ravel_ingest_body_conversions_total",
        "Log records whose structured (array or kvlist) body was converted to its canonical JSON \
         form at normalization, by tenant and signal. Not a rejection, and not a count of stored \
         records: it is counted before the active-stream cap and before the write. Read it as a \
         conversion rate. A sustained rate means a sender is emitting structured bodies, which \
         query paths see as JSON text.",
        "counter",
    );
    for ((hash, signal), acc) in &ordered {
        write_sample(
            out,
            "ravel_ingest_body_conversions_total",
            &labels(mode, *hash, *signal),
            acc.body_conversions,
        );
    }

    // Resource attributes outside the allowlist, dropped rather than turned
    // into labels. Its own family for the same reason body-conversions is:
    // this is not a rejection, counted before the series cap and the write,
    // so not a count of stored points. Key names are caller-controlled and
    // unbounded, a cardinality hazard as a label, so this counts drops,
    // never names them; see `crate::normalize_reject_metrics` and the crate
    // docs on `Rejection::ResourceAttributesDropped` for the full reasoning.
    // Metrics-only: OTLP HTTP, OTLP gRPC and OTAP build resource labels this
    // way, and logs/traces never call the recorder, so a logs or spans row
    // would always render 0. Skip them rather than render a figure that can never
    // be anything else.
    write_header(
        out,
        "ravel_ingest_resource_attrs_dropped_total",
        "Metric resource attributes outside the configured allowlist, dropped rather than turned \
         into labels, by tenant, for the metrics signal only. Not a rejection: counted before the \
         series cap and the write, so not a count of stored points. Covers OTLP HTTP, OTLP \
         gRPC and OTAP ingest. OTAP counts no drops for a resource whose only points are \
         exponential histograms, which it rejects as unsupported; OTLP counts them. The \
         allowlist is not configurable today. This counter only makes an existing silent drop \
         visible, including the case where two resources differing only in a dropped attribute \
         collapse into one series.",
        "counter",
    );
    for ((hash, signal), acc) in &ordered {
        if *signal != Signal::Metrics {
            continue;
        }
        write_sample(
            out,
            "ravel_ingest_resource_attrs_dropped_total",
            &labels(mode, *hash, *signal),
            acc.resource_attrs_dropped,
        );
    }

    // Fleet-global reconciliation read failures (ADR-0057 section 3). Same
    // {mode, tenant_hash, signal} labels as the rest of this family. A sustained
    // nonzero rate means a process is repeatedly unable to read its siblings'
    // snapshots and is falling back to its last-computed soft threshold rather
    // than a fresh fleet view; admission never fails closed on it, so this is
    // the signal that fleet-wide accuracy is degrading, not that ingest is down.
    write_header(
        out,
        "ravel_admission_reconciliation_failures_total",
        "Fleet-admission reconciliation cycles whose sibling-snapshot read (LIST or GET) failed, \
         by tenant and signal; the last-known soft threshold stays in force (ADR-0057 section 3).",
        "counter",
    );
    for ((hash, signal), acc) in &ordered {
        write_sample(
            out,
            "ravel_admission_reconciliation_failures_total",
            &labels(mode, *hash, *signal),
            acc.reconciliation_failures,
        );
    }

    // The cycle itself, beside the failure counter above. `mode` alone, no
    // {tenant_hash, signal}: one cycle reconciles every tenant this process
    // tracks, so there is no per-tenant figure to label. The failure counter
    // keeps its tenant dimension because a read failure is per (tenant,
    // signal); nothing here is.
    //
    // The three per-cycle figures are gauges. Each is the last completed
    // cycle's value and each can fall (a fleet that shrinks, a cycle that
    // finishes faster), so none of them takes a `_total` name. Only the reaped
    // keys accumulate, on the exporter side, and only that one is a counter.
    let cycle = &snapshot.reconcile_cycle;
    write_header(
        out,
        "ravel_admission_reconciliation_cycle_duration_seconds",
        "Duration of the last completed fleet-admission reconciliation cycle. A cycle \
         approaching the 2R staleness window (twice the reconciliation interval) makes every \
         sibling snapshot read as stale, at which point each process starts enforcing the whole \
         fleet cap alone while no failure counter moves.",
        "gauge",
    );
    write_sample_f64(
        out,
        "ravel_admission_reconciliation_cycle_duration_seconds",
        &[Label::Mode(mode)],
        // The cycle saturates at zero rather than going negative if the clock
        // steps backwards mid-cycle; clamp anyway, since a negative duration
        // here would be a silently nonsensical sample rather than an error.
        cycle.cycle_duration_ns.max(0) as f64 / 1_000_000_000.0,
    );

    write_header(
        out,
        "ravel_admission_reconciliation_siblings_observed",
        "Distinct non-stale sibling processes the last completed reconciliation cycle saw, the \
         live fleet size this process reconciled its share of each tenant's cap against. It \
         falling to 0 while replicas are up means this process is reading no sibling as live.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_admission_reconciliation_siblings_observed",
        &[Label::Mode(mode)],
        cycle.siblings_observed,
    );

    write_header(
        out,
        "ravel_admission_reconciliation_stale_keys_skipped",
        "Snapshot keys the last completed reconciliation cycle skipped reading because the LIST \
         already showed them past the staleness window. Sustained growth alongside a flat \
         siblings_observed is a control-plane prefix filling with dead processes' keys.",
        "gauge",
    );
    write_sample(
        out,
        "ravel_admission_reconciliation_stale_keys_skipped",
        &[Label::Mode(mode)],
        cycle.stale_keys_skipped,
    );

    write_header(
        out,
        "ravel_admission_reconciliation_keys_reaped_total",
        "Snapshot keys past the reap horizon deleted by reconciliation cycles since process \
         start. A rate at zero while stale_keys_skipped climbs means the prefix is filling \
         faster than it is being cleared.",
        "counter",
    );
    write_sample(
        out,
        "ravel_admission_reconciliation_keys_reaped_total",
        &[Label::Mode(mode)],
        cycle.keys_reaped_total,
    );
}

/// One (tenant bucket, workload class) row's accumulated per-query cost
/// counters (ADR-0044 section 1 and 3). Both the actuals summed
/// from each query's [`QueryAccountingSnapshot`] and the estimates summed from
/// each query's [`CostEstimate`] live here side by side, but they render as
/// separate metric families ([`render_query_family`]): the estimate never
/// replaces the actual, so their divergence stays directly measurable (ADR-0044
/// section 3, "the estimate's accuracy is itself a measurable quantity").
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueryCostCounters {
    /// Queries that recorded accounting into this row (the denominator an
    /// operator divides the sums by for a per-query average).
    pub queries: u64,
    pub s3_requests: u64,
    pub s3_bytes: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub decompressed_bytes: u64,
    pub estimated_requests: u64,
    pub estimated_store_bytes: u64,
    pub estimated_decompressed_bytes: u64,
}

impl QueryCostCounters {
    /// Fold one query's cost into this row.
    ///
    /// Both the workload-class family and the outcome-status family accumulate
    /// the identical set of counters and differ only in which map and key they
    /// select, so the arithmetic lives here once. Adding a field to this struct
    /// and not to this method under-reports it in BOTH families rather than
    /// silently in one, which is the failure mode the duplicated version had.
    fn fold(&mut self, accounting: &QueryAccountingSnapshot, estimate: &CostEstimate) {
        self.queries = self.queries.saturating_add(1);
        self.s3_requests = self
            .s3_requests
            .saturating_add(accounting.total_s3_requests());
        self.s3_bytes = self.s3_bytes.saturating_add(accounting.total_s3_bytes());
        self.cache_hits = self.cache_hits.saturating_add(accounting.cache_hits);
        self.cache_misses = self.cache_misses.saturating_add(accounting.cache_misses);
        self.decompressed_bytes = self
            .decompressed_bytes
            .saturating_add(accounting.decompressed_bytes);
        self.estimated_requests = self
            .estimated_requests
            .saturating_add(estimate.estimated_requests);
        self.estimated_store_bytes = self
            .estimated_store_bytes
            .saturating_add(estimate.estimated_store_bytes);
        self.estimated_decompressed_bytes = self
            .estimated_decompressed_bytes
            .saturating_add(estimate.estimated_decompressed_bytes);
    }
}

/// One rendered row of the per-query cost family: the (tenant bucket, workload
/// class) key plus its accumulated [`QueryCostCounters`]. `tenant` is `None`
/// for the folded `other` bucket and `Some(hash)` for a configured tenant, the
/// same convention [`tenant_label`] renders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryAccountingRow {
    pub tenant: Option<TenantHash>,
    pub workload_class: WorkloadClass,
    pub counters: QueryCostCounters,
}

/// The final disposition of one query, recorded alongside its cost so a total
/// can be split by outcome (issue #809). A closed set of four: every query
/// exits as exactly one of these, never a fifth kind invented to describe an
/// exit these do not cover.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryOutcomeStatus {
    Success,
    Error,
    Timeout,
    Canceled,
}

impl QueryOutcomeStatus {
    pub fn name(self) -> &'static str {
        match self {
            QueryOutcomeStatus::Success => "success",
            QueryOutcomeStatus::Error => "error",
            QueryOutcomeStatus::Timeout => "timeout",
            QueryOutcomeStatus::Canceled => "canceled",
        }
    }
}

/// One rendered row of the per-query outcome-status split (issue #809): the
/// (tenant bucket, status) key plus its accumulated [`QueryCostCounters`].
/// `tenant` follows the same `None`-is-`other` convention as
/// [`QueryAccountingRow`]. Kept as an independent map from `rows` rather than
/// widening the existing `ravel_query_*` family's key by a `status` label: the
/// existing family is fed only on success today (issue #680's stale-comment
/// finding aside, error/timeout/canceled queries have never folded into it),
/// and giving `render_query_family` a new label dimension would multiply its
/// series count for a rendering path this ticket does not require. This row
/// is queryable via [`QueryAccountingMetrics::outcome_snapshot`]; it does not
/// (yet) render on `/metrics`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryOutcomeRow {
    pub tenant: Option<TenantHash>,
    pub status: QueryOutcomeStatus,
    pub counters: QueryCostCounters,
}

/// How one SQL DDL statement ended, the `outcome` label on
/// `ravel_sql_ddl_statements_total`. `Error` covers every refusal and
/// failure, from the missing `ddl` capability to a failed manifest write.
#[cfg(feature = "sql")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DdlStatementOutcome {
    Created,
    Dropped,
    NoOp,
    Error,
}

#[cfg(feature = "sql")]
impl DdlStatementOutcome {
    pub fn of(outcome: &ravel_sql::DdlOutcome) -> Self {
        match outcome {
            ravel_sql::DdlOutcome::Created { .. } => DdlStatementOutcome::Created,
            ravel_sql::DdlOutcome::Dropped { .. } => DdlStatementOutcome::Dropped,
            ravel_sql::DdlOutcome::NoOp { .. } => DdlStatementOutcome::NoOp,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            DdlStatementOutcome::Created => "created",
            DdlStatementOutcome::Dropped => "dropped",
            DdlStatementOutcome::NoOp => "noop",
            DdlStatementOutcome::Error => "error",
        }
    }
}

/// One tenant bucket's summed DDL store cost, indexed by
/// [`ravel_sql::DdlPhase::index`] and then [`StoreOp::index`].
#[cfg(feature = "sql")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct DdlCostCounters {
    requests: [[u64; ravel_object_store::instrument::STORE_OP_COUNT]; ravel_sql::DDL_PHASE_COUNT],
    bytes: [u64; ravel_sql::DDL_PHASE_COUNT],
}

#[cfg(feature = "sql")]
#[derive(Debug, Default)]
struct DdlAccounting {
    statements: HashMap<(Option<TenantHash>, ravel_sql::DdlKind, DdlStatementOutcome), u64>,
    cost: HashMap<Option<TenantHash>, DdlCostCounters>,
}

/// One (tenant bucket, kind, outcome) row of `ravel_sql_ddl_statements_total`.
#[cfg(feature = "sql")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DdlStatementRow {
    pub tenant: Option<TenantHash>,
    pub kind: ravel_sql::DdlKind,
    pub outcome: DdlStatementOutcome,
    pub statements: u64,
}

/// One tenant bucket's rows of the two DDL store-cost families, indexed by
/// [`ravel_sql::DdlPhase::index`] and then [`StoreOp::index`].
#[cfg(feature = "sql")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DdlCostRow {
    pub tenant: Option<TenantHash>,
    pub requests:
        [[u64; ravel_object_store::instrument::STORE_OP_COUNT]; ravel_sql::DDL_PHASE_COUNT],
    pub bytes: [u64; ravel_sql::DDL_PHASE_COUNT],
}

/// What [`QueryAccountingMetrics::ddl_snapshot`] returns.
#[cfg(feature = "sql")]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DdlCostSnapshot {
    pub statements: Vec<DdlStatementRow>,
    pub cost: Vec<DdlCostRow>,
}

/// The SQL DDL families (issue #2374): statements by `kind` and `outcome`,
/// and their store requests by `phase` and `op` and bytes by `phase`, each
/// beside `mode` and `tenant_hash` (folded as [`QueryAccountingMetrics`]
/// folds). A tenant bucket that has run a statement renders every
/// (phase, op) and every phase, zeros included. DDL cost never enters the
/// `ravel_query_*` family.
#[cfg(feature = "sql")]
fn render_sql_ddl_family(out: &mut String, mode: Mode, snapshot: &DdlCostSnapshot) {
    write_header(
        out,
        "ravel_sql_ddl_statements_total",
        "SQL DDL statements handled by POST /api/v1/sql, by tenant, leading keyword and outcome.",
        "counter",
    );
    for row in &snapshot.statements {
        write_sample(
            out,
            "ravel_sql_ddl_statements_total",
            &[
                Label::Mode(mode),
                Label::TenantHash(tenant_label(row.tenant)),
                Label::DdlKind(row.kind),
                Label::DdlOutcome(row.outcome),
            ],
            row.statements,
        );
    }

    write_header(
        out,
        "ravel_sql_ddl_store_requests_total",
        "Object-store requests issued by SQL DDL statements, counted when issued whether they \
         succeed or fail, by tenant, phase and operation.",
        "counter",
    );
    for row in &snapshot.cost {
        for phase in ravel_sql::DdlPhase::ALL {
            for op in StoreOp::ALL {
                write_sample(
                    out,
                    "ravel_sql_ddl_store_requests_total",
                    &[
                        Label::Mode(mode),
                        Label::TenantHash(tenant_label(row.tenant)),
                        Label::DdlPhase(phase),
                        Label::Op(op),
                    ],
                    row.requests[phase.index()][op.index()],
                );
            }
        }
    }

    write_header(
        out,
        "ravel_sql_ddl_store_bytes_total",
        &format!(
            "Object-store bytes read by SQL DDL statements, by tenant and phase. {}.",
            ravel_sql::DDL_COST_BYTES
        ),
        "counter",
    );
    for row in &snapshot.cost {
        for phase in ravel_sql::DdlPhase::ALL {
            write_sample(
                out,
                "ravel_sql_ddl_store_bytes_total",
                &[
                    Label::Mode(mode),
                    Label::TenantHash(tenant_label(row.tenant)),
                    Label::DdlPhase(phase),
                ],
                row.bytes[phase.index()],
            );
        }
    }
}

/// `ravel_query_stage_seconds` (issue #4819, ADR-4802 decision 1): every
/// (stage, outcome) pair, zeros included, as cumulative buckets, `_sum` in
/// seconds and `_count`. [`metrics_handler`] calls it only in the modes
/// [`Mode::installs_query_audit_pipeline`] names.
pub(crate) fn render_query_stage_family(
    out: &mut String,
    mode: Mode,
    snapshot: &QueryStageSnapshot,
) {
    const NAME: &str = "ravel_query_stage_seconds";
    write_header(
        out,
        NAME,
        "Wall time of each stage of a PromQL query on /api/v1/query or \
         /api/v1/query_range that passed admission, from its diagnostic record, by stage and \
         by how the query ended. Every such query observes all eight stages once; a stage it \
         did not reach observes 0. stage other is the request time outside the seven named \
         stages.",
        "histogram",
    );
    for stage in PromqlStage::ALL {
        for outcome in PromqlOutcome::ALL {
            let labels = [
                Label::Mode(mode),
                Label::PromqlStage(stage),
                Label::PromqlOutcome(outcome),
            ];
            let raw = snapshot
                .buckets
                .get(outcome.index())
                .and_then(|stages| stages.get(stage.index()))
                .copied()
                .unwrap_or_default();
            let sum_nanos = snapshot
                .sum_nanos
                .get(outcome.index())
                .and_then(|sums| sums.get(stage.index()))
                .copied()
                .unwrap_or_default();
            let mut running = 0u64;
            for (index, count) in raw.iter().enumerate() {
                running = running.saturating_add(*count);
                write_histogram_bucket(
                    out,
                    "ravel_query_stage_seconds_bucket",
                    &labels,
                    &stage_bucket_le(index),
                    running,
                );
            }
            write_sample_f64(
                out,
                "ravel_query_stage_seconds_sum",
                &labels,
                sum_nanos as f64 / 1_000_000_000.0,
            );
            write_sample(out, "ravel_query_stage_seconds_count", &labels, running);
        }
    }
}

/// Process-global aggregator for per-query cost accounting (ADR-0044 section
/// 4), written once per completed query by every query handler and read at
/// scrape time by [`metrics_handler`]. One instance per process, shared with
/// each query path's handler state, so it is the query analogue of the
/// process-global `StoreMetrics`.
///
/// # Bounded cardinality by a record-time fold
///
/// The `configured` set is the per-tenant allowlist ADR-0044 section 4 names:
/// a query for a tenant in it records under that tenant's real `tenant_hash`;
/// every other tenant folds into the shared `other` bucket *at record time*,
/// so an unconfigured tenant can never allocate a new row no matter how much
/// traffic it drives. Cardinality is therefore bounded by
/// `(configured.len() + 1) * WorkloadClass` regardless of how many distinct
/// tenants query, which is the whole point of the allowlist. The set is empty
/// unless `--metrics-tenant-labels` is set (ADR-0051 section 6): on this
/// unauthenticated route a real `tenant_hash` discloses one tenant's query
/// volumes, so per-tenant query series are gated on the same operator opt-in
/// the admission family's are (ADR-0044 consequences, "blocked on an
/// authentication decision").
#[derive(Debug)]
pub struct QueryAccountingMetrics {
    configured: HashSet<TenantHash>,
    rows: parking_lot::Mutex<HashMap<(Option<TenantHash>, WorkloadClass), QueryCostCounters>>,
    /// The outcome-status split (issue #809), independent of `rows` above;
    /// see [`QueryOutcomeRow`] for why it is a separate map.
    outcomes:
        parking_lot::Mutex<HashMap<(Option<TenantHash>, QueryOutcomeStatus), QueryCostCounters>>,
    /// SQL DDL statements and their store cost (issue #2374). Kept here, not
    /// in a struct of its own, so it folds tenants by this same `configured`
    /// allowlist and reaches both the SQL handler and the `/metrics` route
    /// through the handle they already share. Never read by the
    /// `ravel_query_*` renderer.
    #[cfg(feature = "sql")]
    ddl: parking_lot::Mutex<DdlAccounting>,
    /// `ravel_query_stage_seconds` (issue #4819), observed by the PromQL
    /// diagnostic sink. Process-global: it carries no tenant.
    stages: QueryStageHistograms,
}

/// Per (outcome, stage): a non-cumulative count per bucket and a nanosecond
/// sum, all relaxed atomics, so an observation takes no lock and allocates
/// nothing.
#[derive(Debug)]
struct QueryStageHistograms {
    buckets: [[[AtomicU64; QUERY_STAGE_BUCKET_COUNT]; PROMQL_STAGE_COUNT]; PROMQL_OUTCOME_COUNT],
    sum_nanos: [[AtomicU64; PROMQL_STAGE_COUNT]; PROMQL_OUTCOME_COUNT],
}

impl QueryStageHistograms {
    fn new() -> QueryStageHistograms {
        QueryStageHistograms {
            buckets: std::array::from_fn(|_| {
                std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0)))
            }),
            sum_nanos: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
        }
    }
}

/// A copy of `ravel_query_stage_seconds`, indexed by
/// [`PromqlOutcome::index`] then [`PromqlStage::index`]: the non-cumulative
/// count per bucket and the nanosecond sum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryStageSnapshot {
    pub buckets: [[[u64; QUERY_STAGE_BUCKET_COUNT]; PROMQL_STAGE_COUNT]; PROMQL_OUTCOME_COUNT],
    pub sum_nanos: [[u64; PROMQL_STAGE_COUNT]; PROMQL_OUTCOME_COUNT],
}

impl QueryAccountingMetrics {
    /// A new aggregator whose per-tenant allowlist is `configured`; every
    /// tenant outside it folds into `other`. Pass an empty set for the
    /// cardinality-safe default (every tenant folds).
    pub fn new(configured: HashSet<TenantHash>) -> Self {
        QueryAccountingMetrics {
            configured,
            rows: parking_lot::Mutex::new(HashMap::new()),
            outcomes: parking_lot::Mutex::new(HashMap::new()),
            #[cfg(feature = "sql")]
            ddl: parking_lot::Mutex::new(DdlAccounting::default()),
            stages: QueryStageHistograms::new(),
        }
    }

    /// Observe one PromQL query's eight stage times, in nanoseconds in
    /// [`PromqlStage::ALL`] order, under `outcome`. Called once per
    /// diagnostic record by [`crate::query_diagnostics::QueryDiagnostics`].
    pub fn observe_promql_stages(&self, outcome: PromqlOutcome, nanos: &[u64; PROMQL_STAGE_COUNT]) {
        let (Some(buckets), Some(sums)) = (
            self.stages.buckets.get(outcome.index()),
            self.stages.sum_nanos.get(outcome.index()),
        ) else {
            return;
        };
        for ((stage_buckets, sum), value) in buckets.iter().zip(sums).zip(nanos) {
            if let Some(bucket) = stage_buckets.get(stage_bucket(*value)) {
                bucket.fetch_add(1, Ordering::Relaxed);
            }
            sum.fetch_add(*value, Ordering::Relaxed);
        }
    }

    /// A copy of `ravel_query_stage_seconds`, for rendering.
    pub fn query_stage_snapshot(&self) -> QueryStageSnapshot {
        let load = |cell: &AtomicU64| cell.load(Ordering::Relaxed);
        QueryStageSnapshot {
            buckets: self.stages.buckets.each_ref().map(|stages| {
                stages
                    .each_ref()
                    .map(|buckets| buckets.each_ref().map(load))
            }),
            sum_nanos: self
                .stages
                .sum_nanos
                .each_ref()
                .map(|sums| sums.each_ref().map(load)),
        }
    }

    /// Fold one SQL DDL statement into its (tenant bucket, kind, outcome)
    /// count and its tenant bucket's per-phase store cost, with the same
    /// record-time tenant fold as [`QueryAccountingMetrics::record`]. Called
    /// once per statement by `sql::run_ddl`, refused or executed alike.
    #[cfg(feature = "sql")]
    pub fn record_ddl(
        &self,
        tenant_hash: TenantHash,
        kind: ravel_sql::DdlKind,
        outcome: DdlStatementOutcome,
        cost: &ravel_sql::DdlCost,
    ) {
        let bucket = self
            .configured
            .contains(&tenant_hash)
            .then_some(tenant_hash);
        let mut ddl = self.ddl.lock();
        let statements = ddl.statements.entry((bucket, kind, outcome)).or_default();
        *statements = statements.saturating_add(1);
        let row = ddl.cost.entry(bucket).or_default();
        for phase in ravel_sql::DdlPhase::ALL {
            let phase_cost = cost.phase(phase);
            for op in StoreOp::ALL {
                let slot = &mut row.requests[phase.index()][op.index()];
                *slot = slot.saturating_add(phase_cost.requests(op));
            }
            let slot = &mut row.bytes[phase.index()];
            *slot = slot.saturating_add(phase_cost.bytes());
        }
    }

    /// A stable-ordered copy of the DDL rows, for rendering: statements by
    /// tenant label, kind and outcome; cost by tenant label.
    #[cfg(feature = "sql")]
    pub fn ddl_snapshot(&self) -> DdlCostSnapshot {
        let ddl = self.ddl.lock();
        let mut statements: Vec<DdlStatementRow> = ddl
            .statements
            .iter()
            .map(|((tenant, kind, outcome), statements)| DdlStatementRow {
                tenant: *tenant,
                kind: *kind,
                outcome: *outcome,
                statements: *statements,
            })
            .collect();
        statements.sort_by(|a, b| {
            tenant_label(a.tenant)
                .value()
                .cmp(&tenant_label(b.tenant).value())
                .then_with(|| a.kind.name().cmp(b.kind.name()))
                .then_with(|| a.outcome.name().cmp(b.outcome.name()))
        });
        let mut cost: Vec<DdlCostRow> = ddl
            .cost
            .iter()
            .map(|(tenant, counters)| DdlCostRow {
                tenant: *tenant,
                requests: counters.requests,
                bytes: counters.bytes,
            })
            .collect();
        cost.sort_by_key(|row| tenant_label(row.tenant).value());
        DdlCostSnapshot { statements, cost }
    }

    /// Fold one completed query's actual counters and its pre-execution
    /// estimate into the (tenant bucket, workload class) row. Called once per
    /// query, off the hot per-store-call path, so a plain mutex is cheaper
    /// than a fixed atomic block that could not key on an open tenant set.
    pub fn record(
        &self,
        tenant_hash: TenantHash,
        workload_class: WorkloadClass,
        accounting: &QueryAccountingSnapshot,
        estimate: &CostEstimate,
    ) {
        // The fold that bounds cardinality: a non-configured tenant keys to
        // `None` (the `other` bucket) here, at record time, so it never
        // allocates a row of its own.
        let bucket = self
            .configured
            .contains(&tenant_hash)
            .then_some(tenant_hash);
        let mut rows = self.rows.lock();
        let acc = rows.entry((bucket, workload_class)).or_default();
        acc.fold(accounting, estimate);
    }

    /// A stable-ordered copy of every observed row, for rendering. Order by
    /// tenant label then workload class name so scrapes and test assertions
    /// stay diffable (a `HashMap` iterates in an unspecified order), matching
    /// [`render_admission_family`]'s discipline.
    pub fn snapshot(&self) -> Vec<QueryAccountingRow> {
        let rows = self.rows.lock();
        let mut out: Vec<QueryAccountingRow> = rows
            .iter()
            .map(|((tenant, workload_class), counters)| QueryAccountingRow {
                tenant: *tenant,
                workload_class: *workload_class,
                counters: *counters,
            })
            .collect();
        out.sort_by(|a, b| {
            tenant_label(a.tenant)
                .value()
                .cmp(&tenant_label(b.tenant).value())
                .then_with(|| a.workload_class.name().cmp(b.workload_class.name()))
        });
        out
    }

    /// Fold one completed query's actual counters and its pre-execution
    /// estimate into the (tenant bucket, status) row (issue #809). Same
    /// cardinality-bounding fold and `saturating_add` discipline as
    /// [`QueryAccountingMetrics::record`], into the independent `outcomes`
    /// map so this never changes what the existing `ravel_query_*` family
    /// reports.
    pub fn record_outcome(
        &self,
        tenant_hash: TenantHash,
        status: QueryOutcomeStatus,
        accounting: &QueryAccountingSnapshot,
        estimate: &CostEstimate,
    ) {
        let bucket = self
            .configured
            .contains(&tenant_hash)
            .then_some(tenant_hash);
        let mut outcomes = self.outcomes.lock();
        let acc = outcomes.entry((bucket, status)).or_default();
        acc.fold(accounting, estimate);
    }

    /// A stable-ordered copy of every observed outcome-status row, mirroring
    /// [`QueryAccountingMetrics::snapshot`]'s sort discipline (tenant label,
    /// then a secondary key -- here the status name).
    pub fn outcome_snapshot(&self) -> Vec<QueryOutcomeRow> {
        let outcomes = self.outcomes.lock();
        let mut out: Vec<QueryOutcomeRow> = outcomes
            .iter()
            .map(|((tenant, status), counters)| QueryOutcomeRow {
                tenant: *tenant,
                status: *status,
                counters: *counters,
            })
            .collect();
        out.sort_by(|a, b| {
            tenant_label(a.tenant)
                .value()
                .cmp(&tenant_label(b.tenant).value())
                .then_with(|| a.status.name().cmp(b.status.name()))
        });
        out
    }
}

/// The recorder seam (ADR-0044 section 4): this is what lets the
/// Prometheus-shaped query handlers in `ravel-query` and the Flight SQL path in
/// `ravel-sql` fold their per-query cost into this process-global aggregator
/// without depending on `services/ravel-server`. Both hold an
/// `Arc<dyn QueryCostRecorder>`; a deployment hands them this type, so all four
/// read surfaces (PromQL instant/range, PromQL labels/series, Flight SQL, and
/// the HTTP SQL and analytics paths wired in `sql.rs`/`analytics.rs`) sum into
/// one `ravel_query_*` family.
///
/// The fold is bounded and non-blocking, as the trait requires: it maps the
/// bounded workload class and takes the row mutex briefly in
/// [`QueryAccountingMetrics::record`].
impl QueryCostRecorder for QueryAccountingMetrics {
    fn record(
        &self,
        accounting: &QueryAccountingSnapshot,
        estimate: &CostEstimate,
        tenant_hash: TenantHash,
        workload_class: QueryWorkloadClass,
    ) {
        let workload = match workload_class {
            QueryWorkloadClass::Interactive => WorkloadClass::Interactive,
            QueryWorkloadClass::Background => WorkloadClass::Background,
        };
        // Fully qualified so this resolves to the inherent fold method, not this
        // very trait method, which shares its name.
        QueryAccountingMetrics::record(self, tenant_hash, workload, accounting, estimate);
    }
}

/// The per-query cost family (ADR-0044 section 4). Every sample
/// carries `mode`, `tenant_hash`, and `workload_class`, all closed or
/// allowlist-bounded (see [`QueryAccountingMetrics`] for the tenant fold). The
/// estimate series (`*_estimated_*`) render beside the actuals under distinct
/// names, never in place of them, so `estimated_requests / s3_requests` and the
/// like are computable in PromQL: ADR-0044 section 3 asks for both precisely so
/// the estimate's divergence from the actual is measurable before a later ADR
/// enforces on it.
fn render_query_family(out: &mut String, mode: Mode, rows: &[QueryAccountingRow]) {
    fn labels(mode: Mode, row: &QueryAccountingRow) -> [Label; 3] {
        [
            Label::Mode(mode),
            Label::TenantHash(tenant_label(row.tenant)),
            Label::WorkloadClass(row.workload_class),
        ]
    }

    write_header(
        out,
        "ravel_query_queries_total",
        "Completed queries that reported cost accounting, by tenant and workload class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_queries_total",
            &labels(mode, row),
            row.counters.queries,
        );
    }

    write_header(
        out,
        "ravel_query_s3_requests_total",
        "Actual object-store requests issued by accounted queries, by tenant and workload class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_s3_requests_total",
            &labels(mode, row),
            row.counters.s3_requests,
        );
    }

    write_header(
        out,
        "ravel_query_s3_bytes_total",
        "Actual object-store bytes transferred by accounted queries, by tenant and workload class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_s3_bytes_total",
            &labels(mode, row),
            row.counters.s3_bytes,
        );
    }

    write_header(
        out,
        "ravel_query_cache_hits_total",
        "In-process read-cache hits attributed to accounted queries, by tenant and workload class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_cache_hits_total",
            &labels(mode, row),
            row.counters.cache_hits,
        );
    }

    write_header(
        out,
        "ravel_query_cache_misses_total",
        "In-process read-cache misses attributed to accounted queries, by tenant and workload \
         class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_cache_misses_total",
            &labels(mode, row),
            row.counters.cache_misses,
        );
    }

    write_header(
        out,
        "ravel_query_decompressed_bytes_total",
        "Actual decompressed sample bytes decoded by accounted queries, by tenant and workload \
         class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_decompressed_bytes_total",
            &labels(mode, row),
            row.counters.decompressed_bytes,
        );
    }

    // The estimate families: separate names from the actuals above, per
    // ADR-0044 section 3. An estimate that silently replaced the actual would
    // defeat the reason the ADR records both.
    write_header(
        out,
        "ravel_query_estimated_requests_total",
        "Pre-execution upper-envelope estimate of object-store requests, summed over accounted \
         queries, by tenant and workload class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_estimated_requests_total",
            &labels(mode, row),
            row.counters.estimated_requests,
        );
    }

    write_header(
        out,
        "ravel_query_estimated_store_bytes_total",
        "Pre-execution upper-envelope estimate of object-store bytes, summed over accounted \
         queries, by tenant and workload class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_estimated_store_bytes_total",
            &labels(mode, row),
            row.counters.estimated_store_bytes,
        );
    }

    write_header(
        out,
        "ravel_query_estimated_decompressed_bytes_total",
        "Pre-execution upper-envelope estimate of decompressed sample bytes, summed over accounted \
         queries, by tenant and workload class.",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_query_estimated_decompressed_bytes_total",
            &labels(mode, row),
            row.counters.estimated_decompressed_bytes,
        );
    }
}

/// One rendered row of the per-tenant PUT attribution family: the (signal,
/// tenant bucket) key plus the accounted PUT count. `tenant` is `None` for the
/// folded `other` bucket and `Some(hash)` for an allowlisted tenant, the same
/// convention [`tenant_label`] renders everywhere else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantAttributionRow {
    pub signal: Signal,
    pub tenant: Option<TenantHash>,
    pub puts: u64,
}

/// Fold one signal's [`TenantPutAttribution::top_n`] snapshot into rendered
/// rows, bounded the same way [`QueryAccountingMetrics`] bounds the per-query
/// family: `allowlist` is the `--metrics-tenant-labels` (ADR-0051 section 6)
/// per-tenant set built from `config.limits.tenants` at server start, shared
/// with `query_accounting`. A tenant outside it folds into the shared `other`
/// bucket for this signal, summing its PUTs rather than allocating a series of
/// its own. `TenantPutAttribution` already bounds its own tracked set to
/// `MAX_TRACKED_TENANTS` (ADR-0076 decision 2); this fold is the second,
/// narrower bound the unauthenticated `/metrics` route needs on top of that,
/// matching every other tenant-labeled family here (ADR-0076: "never an
/// unbounded per-tenant Prometheus label").
pub fn attribution_rows(
    signal: Signal,
    attribution: &TenantPutAttribution,
    allowlist: &HashSet<TenantHash>,
) -> Vec<TenantAttributionRow> {
    let mut folded: HashMap<Option<TenantHash>, u64> = HashMap::new();
    // usize::MAX, not tracked_len(): a separate lock-then-len() call here would
    // race a growing table between the two locks and silently drop the newest
    // entries from the fold instead of all of them.
    for entry in attribution.top_n(usize::MAX) {
        let bucket = allowlist.contains(&entry.tenant).then_some(entry.tenant);
        *folded.entry(bucket).or_default() += entry.puts;
    }
    let mut rows: Vec<TenantAttributionRow> = folded
        .into_iter()
        .map(|(tenant, puts)| TenantAttributionRow {
            signal,
            tenant,
            puts,
        })
        .collect();
    rows.sort_by(|a, b| {
        tenant_label(a.tenant)
            .value()
            .cmp(&tenant_label(b.tenant).value())
    });
    rows
}

/// The per-tenant PUT attribution family (ADR-0076 decision 2 / T3): answers
/// "which tenant is generating the PUT bill" per signal, the gap the ADR names
/// as blocking a per-tenant shard-count cost lever. `rows` already folded
/// unconfigured tenants into `other` in [`attribution_rows`], so this function
/// only renders whatever it is handed, the same discipline
/// [`render_query_family`] follows.
fn render_attribution_family(out: &mut String, mode: Mode, rows: &[TenantAttributionRow]) {
    fn labels(mode: Mode, row: &TenantAttributionRow) -> [Label; 3] {
        [
            Label::Mode(mode),
            Label::TenantHash(tenant_label(row.tenant)),
            Label::Signal(row.signal),
        ]
    }

    write_header(
        out,
        "ravel_ingest_attribution_puts_total",
        "Object-store PUT requests attributed to completed ingest flushes, by tenant and \
         signal (ADR-0076 decision 2). Tenants outside --metrics-tenant-labels' allowlist fold \
         into tenant_hash=\"other\".",
        "counter",
    );
    for row in rows {
        write_sample(
            out,
            "ravel_ingest_attribution_puts_total",
            &labels(mode, row),
            row.puts,
        );
    }
}

/// One scrape's ADR-0071 distributed read fan-out counters. Read
/// at scrape time from [`crate::distrib::FragmentMetrics`]; `Some` only when the
/// process serves queries with `--distributed-query` on. Carries no per-shard,
/// per-worker, or per-tenant field: the `ravel_distrib_*` family renders under
/// the closed `{mode}` label, plus the closed `class` or `reason` label on the
/// per-class and per-reason series (ADR-0044 section 4).
#[derive(Debug, Clone)]
pub struct DistribSnapshot {
    pub fragment_requests_total: u64,
    pub fragment_auth_failures_total: u64,
    /// Refused `Pinned` fragment capabilities per reason, every reason
    /// present (ADR-0071 amendment, decision 2).
    pub fragment_capability_rejects_by_reason: [(crate::distrib::CapabilityReject, u64); 5],
    /// In-flight fragment requests per fragment admission class
    /// (`Pinned`, `Resolve`; issue #1722).
    pub fragment_inflight_by_class: [(crate::distrib::AdmissionClass, u64); 2],
    /// Cumulative admission-queue waits per class (issue #1722).
    pub fragment_admission_waits_by_class: [(crate::distrib::AdmissionClass, u64); 2],
    /// Admitted slices stopped mid-run at their query's deadline, cumulative,
    /// per class (issue #2385).
    pub fragment_deadline_stops_by_class: [(crate::distrib::AdmissionClass, u64); 2],
    /// Record GETs this worker's pinned resolves issued, cumulative (ADR-0071
    /// record-GET counter amendment). Not part of any query's accounting.
    pub fragment_record_get_requests_total: u64,
    /// Bytes those record GETs transferred, cumulative. Wire bytes as served.
    pub fragment_record_get_bytes_total: u64,
    pub slices_local_total: u64,
    pub slices_remote_total: u64,
    pub slices_redispatched_total: u64,
    pub slices_fallback_total: u64,
    pub slice_fetch_micros_buckets: [u64; LATENCY_BUCKET_COUNT],
    pub slice_fetch_nanos_total: u64,
    /// Dead-endpoint quarantine marks, cumulative (ADR-0071 amendment "dead-
    /// endpoint quarantine", decision 3). A counter.
    pub quarantine_marks_total: u64,
    /// Dead-endpoint quarantine readmits, cumulative (ADR-0071 amendment
    /// decision 3). A counter.
    pub quarantine_readmits_total: u64,
    /// Endpoints currently held in the coordinator's quarantine map (ADR-0071
    /// amendment decision 3). A currently-N value, so a gauge.
    pub quarantine_current: u64,
    /// Sibling query-worker records this process's live-set reads rejected,
    /// per reason, every reason present (ADR-1918 decision 4).
    pub query_worker_record_rejects_by_reason: [(ravel_fleet::query_workers::RecordReject, u64);
        ravel_fleet::query_workers::RecordReject::ALL.len()],
}

impl DistribSnapshot {
    /// Read a scrape from the live [`crate::distrib::FragmentMetrics`], the same
    /// atomic-load mapping the `/metrics` handler uses. Kept beside the snapshot
    /// so the handler and the tests share one definition of which counter feeds
    /// which field, rather than two copies that can drift.
    pub fn from_metrics(metrics: &crate::distrib::FragmentMetrics) -> Self {
        DistribSnapshot {
            fragment_requests_total: metrics.fragment_requests_total(),
            fragment_auth_failures_total: metrics.fragment_auth_failures_total(),
            fragment_capability_rejects_by_reason: metrics.capability_rejects_by_reason(),
            fragment_inflight_by_class: metrics.fragment_inflight_by_class(),
            fragment_admission_waits_by_class: metrics.fragment_admission_waits_by_class(),
            fragment_deadline_stops_by_class: metrics.fragment_deadline_stops_by_class(),
            fragment_record_get_requests_total: metrics.fragment_record_get_requests_total(),
            fragment_record_get_bytes_total: metrics.fragment_record_get_bytes_total(),
            slices_local_total: metrics.slices_local_total(),
            slices_remote_total: metrics.slices_remote_total(),
            slices_redispatched_total: metrics.slices_redispatched_total(),
            slices_fallback_total: metrics.slices_fallback_total(),
            slice_fetch_micros_buckets: metrics.slice_fetch_buckets(),
            slice_fetch_nanos_total: metrics.slice_fetch_nanos_total(),
            quarantine_marks_total: metrics.quarantine_marks_total(),
            quarantine_readmits_total: metrics.quarantine_readmits_total(),
            quarantine_current: metrics.quarantine_current(),
            query_worker_record_rejects_by_reason: metrics
                .query_worker_record_rejects()
                .by_reason(),
        }
    }
}

/// The ADR-0071 distributed read fan-out family. Follows the store
/// and maintenance families exactly: every series carries `{mode}` (plus the
/// closed `class` on the admission series and `reason` on the capability
/// reject counter), and the three slice-routing outcomes are distinct metric
/// names rather than one metric with a `route` label, so no label outside the
/// closed [`Label`] allowlist is introduced. The slice-fetch histogram reuses
/// the store-latency bucket layout (`LATENCY_BUCKET_BOUNDS_MICROS`).
fn render_distrib_family(out: &mut String, mode: Mode, snapshot: &DistribSnapshot) {
    write_header(
        out,
        "ravel_distrib_fragment_requests_total",
        "Inbound fragment SeriesFetch requests served after capability auth and admission.",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_fragment_requests_total",
        &[Label::Mode(mode)],
        snapshot.fragment_requests_total,
    );

    write_header(
        out,
        "ravel_distrib_fragment_auth_failures_total",
        "Inbound Resolve-scope federation requests whose credential did not resolve to a tenant.",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_fragment_auth_failures_total",
        &[Label::Mode(mode)],
        snapshot.fragment_auth_failures_total,
    );

    write_header(
        out,
        "ravel_distrib_fragment_capability_rejects_total",
        "Inbound Pinned fragment requests refused at fragment capability verification, by \
         reason (ADR-0071 amendment, decision 2).",
        "counter",
    );
    for (reason, count) in snapshot.fragment_capability_rejects_by_reason {
        write_sample(
            out,
            "ravel_distrib_fragment_capability_rejects_total",
            &[Label::Mode(mode), Label::CapabilityRejectReason(reason)],
            count,
        );
    }

    write_header(
        out,
        "ravel_query_worker_record_rejects_total",
        "Sibling sys/query/workers/ records this process's live-set reads rejected, by reason \
         (ADR-1918 decision 4). A key whose modification time is past the liveness window is \
         skipped before the read and a drained record is skipped, both uncounted; a verified \
         record with any other stamp past the window is stale_stamp.",
        "counter",
    );
    for (reason, count) in snapshot.query_worker_record_rejects_by_reason {
        write_sample(
            out,
            "ravel_query_worker_record_rejects_total",
            &[Label::Mode(mode), Label::WorkerRecordRejectReason(reason)],
            count,
        );
    }

    write_header(
        out,
        "ravel_distrib_fragment_inflight",
        "Fragment requests currently holding an admission permit, by ADR-0071 admission \
         class (`pinned` for intra-cluster fan-out, `resolve` for cross-cluster \
         federation; issue #1722).",
        "gauge",
    );
    for (class, inflight) in snapshot.fragment_inflight_by_class {
        write_sample(
            out,
            "ravel_distrib_fragment_inflight",
            &[Label::Mode(mode), Label::AdmissionClass(class)],
            inflight,
        );
    }

    write_header(
        out,
        "ravel_distrib_fragment_admission_waits_total",
        "Fragment requests that found their admission class's semaphore saturated and had \
         to queue, by ADR-0071 admission class (issue #1722).",
        "counter",
    );
    for (class, waits) in snapshot.fragment_admission_waits_by_class {
        write_sample(
            out,
            "ravel_distrib_fragment_admission_waits_total",
            &[Label::Mode(mode), Label::AdmissionClass(class)],
            waits,
        );
    }

    write_header(
        out,
        "ravel_distrib_fragment_deadline_stops_total",
        "Admitted fragment slices this worker stopped mid-run because their query's \
         deadline passed while they read, by ADR-0071 admission class (issue #2385). A \
         slice refused at its deadline before it ran is not counted here.",
        "counter",
    );
    for (class, stops) in snapshot.fragment_deadline_stops_by_class {
        write_sample(
            out,
            "ravel_distrib_fragment_deadline_stops_total",
            &[Label::Mode(mode), Label::AdmissionClass(class)],
            stops,
        );
    }

    write_header(
        out,
        "ravel_distrib_fragment_record_get_requests_total",
        "Object-store GETs this worker's pinned resolves issued to read each pinned \
         segment's own commit, compaction, or rewrite record (ADR-0071 record-GET \
         counter amendment). Outside every query's accounting and absent from the slice \
         summary, so this is the only report of the resolve phase's request cost.",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_fragment_record_get_requests_total",
        &[Label::Mode(mode)],
        snapshot.fragment_record_get_requests_total,
    );

    write_header(
        out,
        "ravel_distrib_fragment_record_get_bytes_total",
        "Bytes those record GETs transferred, as the store served them (a GET that \
         missed transferred none).",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_fragment_record_get_bytes_total",
        &[Label::Mode(mode)],
        snapshot.fragment_record_get_bytes_total,
    );

    write_header(
        out,
        "ravel_distrib_slices_local_total",
        "Query slices this coordinator executed locally with no network hop.",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_slices_local_total",
        &[Label::Mode(mode)],
        snapshot.slices_local_total,
    );

    write_header(
        out,
        "ravel_distrib_slices_remote_total",
        "Query slices this coordinator dispatched to a remote worker successfully.",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_slices_remote_total",
        &[Label::Mode(mode)],
        snapshot.slices_remote_total,
    );

    write_header(
        out,
        "ravel_distrib_slices_redispatched_total",
        "Query slices re-dispatched once to the next rendezvous worker after a lost or unavailable first attempt.",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_slices_redispatched_total",
        &[Label::Mode(mode)],
        snapshot.slices_redispatched_total,
    );

    write_header(
        out,
        "ravel_distrib_slices_fallback_total",
        "Query slices whose remote dispatch failed at transport and fell back to local.",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_slices_fallback_total",
        &[Label::Mode(mode)],
        snapshot.slices_fallback_total,
    );

    write_header(
        out,
        "ravel_distrib_slice_fetch_seconds",
        "Per-slice fetch latency, local and remote alike.",
        "histogram",
    );
    let cumulative = cumulative_buckets(&snapshot.slice_fetch_micros_buckets);
    for (i, count) in cumulative.iter().enumerate() {
        write_histogram_bucket(
            out,
            "ravel_distrib_slice_fetch_seconds_bucket",
            &[Label::Mode(mode)],
            &bucket_le(i),
            *count,
        );
    }
    write_sample_f64(
        out,
        "ravel_distrib_slice_fetch_seconds_sum",
        &[Label::Mode(mode)],
        snapshot.slice_fetch_nanos_total as f64 / 1_000_000_000.0,
    );
    write_sample(
        out,
        "ravel_distrib_slice_fetch_seconds_count",
        &[Label::Mode(mode)],
        cumulative[LATENCY_BUCKET_COUNT - 1],
    );

    // Dead-endpoint quarantine (ADR-0071 amendment decision 3). The two totals
    // are cumulative counters; the currently-quarantined count is a gauge (a
    // present-value, no `_total` suffix), kept in step with the coordinator's
    // quarantine map after every mark, readmit, and prune. Same `{mode}`-only
    // label as the rest of the family.
    write_header(
        out,
        "ravel_distrib_quarantine_marks_total",
        "Dead fragment endpoints marked into the coordinator's quarantine map after a re-dispatchable dispatch failure (transport loss or an Unavailable summary), cumulative (ADR-0071 amendment decision 3).",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_quarantine_marks_total",
        &[Label::Mode(mode)],
        snapshot.quarantine_marks_total,
    );

    write_header(
        out,
        "ravel_distrib_quarantine_readmits_total",
        "Quarantined fragment endpoints readmitted by a strictly newer worker heartbeat stamp (the half-open probe), cumulative (ADR-0071 amendment decision 3).",
        "counter",
    );
    write_sample(
        out,
        "ravel_distrib_quarantine_readmits_total",
        &[Label::Mode(mode)],
        snapshot.quarantine_readmits_total,
    );

    write_header(
        out,
        "ravel_distrib_quarantine_current",
        "Fragment endpoints currently held in the coordinator's quarantine map (ADR-0071 amendment decision 3).",
        "gauge",
    );
    write_sample(
        out,
        "ravel_distrib_quarantine_current",
        &[Label::Mode(mode)],
        snapshot.quarantine_current,
    );
}

/// One scrape's refused SQL slice capabilities (ADR-1689 decision 2), read at
/// scrape time from the [`ravel_sql::SliceRejectCounters`] the Flight service
/// counts into on every listener. Carries every reason, zero included.
#[cfg(feature = "flight-sql")]
#[derive(Debug, Clone)]
pub struct SqlSliceRejectSnapshot {
    pub by_reason: [(ravel_sql::SliceReject, u64); 4],
}

#[cfg(feature = "flight-sql")]
impl SqlSliceRejectSnapshot {
    pub fn from_counters(counters: &ravel_sql::SliceRejectCounters) -> Self {
        SqlSliceRejectSnapshot {
            by_reason: ravel_sql::SliceReject::ALL.map(|reason| (reason, counters.get(reason))),
        }
    }
}

/// The ADR-1689 slice reject counter. Not a `ravel_distrib_*` series: it
/// renders whenever the process built the Flight service, with or without
/// `--distributed-query`, and carries `reason` beside `mode`. `None` (no
/// Flight service in this process) renders nothing.
#[cfg(feature = "flight-sql")]
fn render_sql_slice_reject_family(
    out: &mut String,
    mode: Mode,
    snapshot: Option<&SqlSliceRejectSnapshot>,
) {
    let Some(snapshot) = snapshot else {
        return;
    };
    write_header(
        out,
        "ravel_sql_slice_rejects_total",
        "Inbound SQL slice DoGet requests refused at slice capability verification, by \
         reason (ADR-1689 decision 2).",
        "counter",
    );
    for (reason, count) in snapshot.by_reason {
        write_sample(
            out,
            "ravel_sql_slice_rejects_total",
            &[Label::Mode(mode), Label::SliceRejectReason(reason)],
            count,
        );
    }
}

/// The ADR-1689 decision 1 SQL slice TLS dial counter: one sample under
/// `mode`, rendered whenever the process built the Flight service, zero until
/// its coordinator fans a slice out. `None` (no Flight service in this
/// process) renders nothing.
#[cfg(feature = "flight-sql")]
fn render_sql_slice_tls_dial_family(out: &mut String, mode: Mode, dials: Option<u64>) {
    let Some(dials) = dials else {
        return;
    };
    write_header(
        out,
        "ravel_sql_slice_tls_dials_total",
        "Outbound SQL slice DoGet fetches this coordinator dialed with its client TLS \
         configuration to a worker's dedicated fragment listener (ADR-1689 decision 1). \
         The server dials https only, so each is a TLS dial.",
        "counter",
    );
    write_sample(
        out,
        "ravel_sql_slice_tls_dials_total",
        &[Label::Mode(mode)],
        dials,
    );
}

// One argument per metric source, each a distinct snapshot type: bundling
// them into one struct would only move the same list behind a name without
// removing a caller's need to build every field, so the sources stay
// positional and this lint is allowed here rather than worked around.
/// Render every source this module's arguments carry into one Prometheus text
/// exposition document. The `/metrics` handler appends the CPU gate, runtime,
/// heartbeat age and store control-plane families after this, so this output
/// alone is not the whole scrape body. `ingest` is empty in a mode that builds no ingest
/// router (`Mode::Query`, `Mode::Maintain`): those families are omitted
/// entirely rather than rendered with no samples, since the pipelines
/// structurally do not exist in that mode. `store` and `catalog` are always
/// present: the store and the catalog are built in every mode. `maintain` is
/// `Some` only in a process that runs [`crate::maintain::spawn`]
/// ([`crate::ServerConfig::runs_maintenance`]: [`Mode::Maintain`], and
/// [`Mode::All`] without `--disable-maintenance`). `admission` is always
/// present: the controller is built in every mode (ADR-0051), and renders no
/// per-tenant samples in a mode that serves no ingest.
#[allow(clippy::too_many_arguments)]
pub fn render(
    mode: Mode,
    store: &StoreMetricsSnapshot,
    ingest: &[IngestPipelineSnapshot],
    catalog: &CatalogCountersSnapshot,
    maintain: Option<&MaintenanceDiscoverySnapshot>,
    maintain_safety: Option<&MaintenanceSafetySnapshot>,
    maintain_ownership: Option<&MaintenanceOwnershipSnapshot>,
    merge_memory: Option<&ravel_maintain::MergeMemoryTracker>,
    scrub: Option<&ScrubSnapshot>,
    cache: Option<&CacheMetricsSnapshot>,
    cache_disk: Option<&CacheMetricsSnapshot>,
    catalog_cache: Option<&CacheMetricsSnapshot>,
    catalog_cache_disk: Option<&CacheMetricsSnapshot>,
    admission: &AdmissionCountersSnapshot,
    query_accounting: &[QueryAccountingRow],
    ingest_concurrency_shed_total: u64,
    ingest_buffer_budget: IngestBufferBudgetSnapshot,
    pending_strict_acks: PendingStrictAckSnapshot,
    distrib: Option<&DistribSnapshot>,
    durable_auth: Option<&DurableAuthCountersSnapshot>,
    attribution: &[TenantAttributionRow],
    metadata_cache: Option<&MetadataCacheCounters>,
    allocator: crate::mem_stats::AllocatorStats,
    cache_ram_residency: Option<(usize, u64)>,
    cache_disk_residency: Option<(usize, u64)>,
    cache_max_bytes: Option<u64>,
    catalog_cache_max_bytes: Option<u64>,
    catalog_ram_residency: Option<(usize, u64)>,
    catalog_disk_residency: Option<(usize, u64)>,
    audit_pipeline_metrics: Option<&AuditPipelineMetrics>,
    memory_budget: MemoryBudgetSnapshot,
    can_fold: bool,
) -> String {
    let mut out = String::new();
    render_allocator_family(&mut out, mode, allocator);
    render_store_family(&mut out, mode, store);
    if !ingest.is_empty() {
        render_ingest_family(&mut out, mode, ingest);
        render_ingest_shard_family(&mut out, mode, ingest);
        render_logs_postings_family(&mut out, mode, ingest);
        render_idempotency_lookup_family(&mut out, mode, ingest);
    }
    render_catalog_family(&mut out, mode, catalog);
    // Process-global reads, like `crate::tenancy::v1_unkeyed_adoption_count`
    // below: the drop tally is incremented by every reader in the process
    // (ravel-commit and ravel-sql), and the fold totals are accumulated by
    // `ravel_catalog::fold` as each fold attempt commits its HEAD, so neither
    // has a snapshot struct the `/metrics` route is handed. The fold totals
    // are read only when `can_fold` says a fold can run in this process by
    // either route (`MetricsState::can_fold`'s doc comment has the exact
    // gate): a mode that merely permits a fold is not the same as a process
    // that can run one, so the two fold families are omitted rather than
    // pinned at zero on a process that can fold by neither route.
    render_declared_stats_family(
        &mut out,
        mode,
        &ravel_commit::declared_stats::declared_stat_drops_observed_all(),
        can_fold.then(|| {
            (
                ravel_catalog::fold_stamped_records_total(),
                ravel_catalog::fold_stamped_entries_total(),
            )
        }),
    );
    render_fold_key_index_family(
        &mut out,
        mode,
        can_fold.then(ravel_catalog::fold_key_index_totals),
    );
    render_tenancy_family(&mut out, mode, crate::tenancy::v1_unkeyed_adoption_count());
    render_provisioning_family(
        &mut out,
        mode,
        crate::provisioning::shard_count_mismatch_count(),
        ravel_catalog::shard_count_drift_count(),
    );
    render_erasure_dominance_family(
        &mut out,
        mode,
        ravel_catalog::dominated_compaction_records_total(),
        ravel_catalog::erasure_overlap_conflicts_total(),
    );
    render_format_floor_family(
        &mut out,
        mode,
        &ravel_ingest::format_floor_metrics().snapshot(),
    );
    render_store_probe_family(
        &mut out,
        mode,
        crate::store_probe::store_reachable(),
        crate::store_probe::probe_failures_total(),
        crate::store_probe::probe_last_run_unix_ns(),
    );
    render_shutdown_family(&mut out, mode, crate::drain_overrun_total());
    render_log_lines_dropped_family(&mut out, mode, crate::diagnostic_log::lines_dropped_total());
    render_bucket_protection_family(
        &mut out,
        mode,
        crate::bucket_protection::bucket_protection_gauges(),
    );
    if let Some(snapshot) = durable_auth {
        render_durable_auth_family(&mut out, mode, snapshot);
    }
    // Every mode but `Maintain` serves a route behind the tenant resolver,
    // whose counters are process-global like `crate::drain_overrun_total`.
    if !matches!(mode, Mode::Maintain) {
        render_auth_subject_family(
            &mut out,
            mode,
            &crate::tenant::subject_drop_counters().snapshot(),
        );
    }
    if let Some(metrics) = audit_pipeline_metrics {
        render_audit_family(&mut out, mode, metrics);
    }
    render_query_postings_family(&mut out, mode, crate::query_postings_metrics::snapshot());
    render_count_index_family(&mut out, mode, &crate::count_index_metrics::snapshot());
    render_key_index_route_family(&mut out, mode, &KeyIndexRouteTotals::read());
    render_typed_attr_columns_family(&mut out, mode, crate::typed_attr_metrics::stale_fallbacks());
    if let Some(counters) = metadata_cache {
        render_metadata_cache_family(&mut out, mode, counters);
    }
    if let Some(snapshot) = maintain {
        render_maintain_family(&mut out, mode, snapshot);
    }
    if let Some(snapshot) = maintain_safety {
        render_maintain_safety_family(&mut out, mode, snapshot);
    }
    if let Some(snapshot) = maintain_ownership {
        render_maintain_ownership_family(&mut out, mode, snapshot);
    }
    if let Some(tracker) = merge_memory {
        render_merge_memory_family(&mut out, mode, tracker);
    }
    // Read from the process-global alerting handle rather than an argument,
    // like `crate::query_postings_metrics::snapshot` and
    // `crate::store_probe::store_reachable` above: the evaluator is spawned per
    // tenant from `crate::alerting::spawn` and holds no router or state struct
    // the `/metrics` route is given. `None` when this process built no
    // evaluator, which omits the family.
    //
    // That omission is load-bearing: every alert rule in
    // `docs/guides/observability.md` relies on the family being absent, not
    // zero, on a deployment that configured no alerting, since an expression
    // over an absent series is the empty vector. It is deliberately not
    // covered by a `render`-level test. The handle is a process-global
    // `OnceLock`, so a test asserting absence passes or fails on whether some
    // other test in the same binary spawned an evaluator first, and a test
    // that depends on binary-internal ordering is worse than none.
    // `render_alert_family`'s own test covers the present case.
    if let Some(metrics) = crate::alerting::active_alert_metrics() {
        use crate::alerting::AlertTickOutcome;
        render_alert_family(
            &mut out,
            mode,
            &AlertSnapshot {
                rules_evaluated: metrics.rules_evaluated(),
                rules_failed: metrics.rules_failed(),
                records_written: metrics.records_written(),
                repeats_queued: metrics.repeats_queued(),
                notifications_delivered: metrics.notifications_delivered(),
                notifications_failed: metrics.notifications_failed(),
                notifications_deferred: metrics.notifications_deferred(),
                undelivered_notifications: metrics.undelivered_notifications(),
                ticks_evaluated: metrics.ticks(AlertTickOutcome::Evaluated),
                ticks_lease_not_held: metrics.ticks(AlertTickOutcome::LeaseNotHeld),
                ticks_lease_unavailable: metrics.ticks(AlertTickOutcome::LeaseUnavailable),
                ticks_history_unavailable: metrics.ticks(AlertTickOutcome::HistoryUnavailable),
                history_skipped_unsupported_version: metrics.history_records_skipped(
                    crate::alerting::AlertHistorySkipReason::UnsupportedVersion,
                ),
                history_newer_version_refusals: metrics.history_newer_version_refusals(),
                last_tick_completed_unix_ns: metrics.last_tick_completed_unix_ns(),
            },
        );
    }
    if let Some(snapshot) = scrub {
        render_scrub_family(&mut out, mode, snapshot);
    }
    if cache.is_some()
        || cache_disk.is_some()
        || catalog_cache.is_some()
        || catalog_cache_disk.is_some()
    {
        render_cache_family(
            &mut out,
            mode,
            cache,
            cache_disk,
            catalog_cache,
            catalog_cache_disk,
        );
    }
    render_admission_family(&mut out, mode, admission);
    render_query_family(&mut out, mode, query_accounting);
    render_attribution_family(&mut out, mode, attribution);
    render_ingest_concurrency_family(&mut out, mode, ingest_concurrency_shed_total);
    render_ingest_buffer_budget_family(
        &mut out,
        mode,
        ingest_buffer_budget.in_flight_bytes,
        ingest_buffer_budget.ceiling,
        ingest_buffer_budget.shed_total,
    );
    render_pending_strict_ack_family(&mut out, mode, pending_strict_acks);
    if let Some(snapshot) = distrib {
        render_distrib_family(&mut out, mode, snapshot);
    }
    if cache_ram_residency.is_some()
        || cache_disk_residency.is_some()
        || cache_max_bytes.is_some()
        || catalog_cache_max_bytes.is_some()
        || catalog_ram_residency.is_some()
        || catalog_disk_residency.is_some()
    {
        render_cache_residency_family(
            &mut out,
            mode,
            cache_ram_residency,
            cache_disk_residency,
            cache_max_bytes,
            catalog_ram_residency,
            catalog_disk_residency,
            catalog_cache_max_bytes,
        );
    }
    render_memory_budget_family(&mut out, mode, memory_budget);
    out
}

/// The three process-wide ingest byte budget readings the `/metrics` handler
/// snapshots from [`ravel_ingest::IngestByteBudget`] at scrape time (ADR-0069).
/// `ceiling` is `0` for unlimited, matching the flag's convention.
#[derive(Debug, Clone, Copy, Default)]
pub struct IngestBufferBudgetSnapshot {
    pub in_flight_bytes: u64,
    pub ceiling: u64,
    pub shed_total: u64,
}

/// The process-wide pending strict-ack budget readings (ADR-2793 decision 4),
/// read once from a router's `metrics_snapshot()`: the three routers share
/// one budget, so any one of them reports the process-wide figures.
#[derive(Debug, Clone, Copy, Default)]
pub struct PendingStrictAckSnapshot {
    pub pending_strict_acks: u64,
    pub shed_total: u64,
}

/// The ADR-1170 process memory budget readings the `/metrics` handler
/// snapshots from [`ravel_memory::MemoryBudget`] at scrape time (atomic
/// loads). `Default` (all zero) is the reading of an unpopulated test
/// snapshot, not a real process's; a real process's `limit` is never `0`
/// (see [`render_memory_budget_family`]'s doc comment on the `u64::MAX`
/// unlimited convention). `sql_reserved` and `fetch_reserved` are disjoint
/// (`MemoryBudget::sql_reserved()`/`fetch_reserved()`); they sum to the
/// budget's reserved total when no reservation is changing; while fetch
/// reservations change during a snapshot, each figure can be off by the
/// summed sizes of the reservations that changed. There is no separate `reserved` field to keep in
/// sync with them.
#[derive(Debug, Clone, Copy, Default)]
pub struct MemoryBudgetSnapshot {
    pub limit: u64,
    pub sql_reserved: u64,
    pub fetch_reserved: u64,
    pub handoff_overlap: u64,
}

/// Router state for `GET /metrics`. Every field is a handle already built by
/// [`crate::start`]; the handler below reads through them at scrape time
/// (atomic loads only) rather than baking a snapshot in at construction.
#[derive(Clone)]
pub struct MetricsState {
    pub mode: Mode,
    pub store_metrics: Arc<StoreMetrics>,
    pub ingest_router: Option<Arc<IngestRouter>>,
    pub log_ingest_router: Option<Arc<LogIngestRouter>>,
    pub span_ingest_router: Option<Arc<SpanIngestRouter>>,
    pub catalog: Arc<Catalog>,
    /// `Some` only where [`crate::maintain::spawn`] runs
    /// ([`crate::ServerConfig::runs_maintenance`]), the processes that have
    /// tenant discovery counters to render (ADR-0048 decision 3).
    pub tenant_discovery: Option<Arc<crate::tenant_discovery::TenantDiscoveryMetrics>>,
    /// `Some` exactly where `tenant_discovery` above is (ADR-0048 decisions 1,
    /// 4, 6).
    pub maintenance_safety: Option<Arc<crate::maintain::MaintenanceSafetyMetrics>>,
    /// `Some` exactly where `maintenance_safety` above is: ADR-0065's
    /// stuck-owner mitigation counters.
    pub maintenance_ownership: Option<Arc<crate::maintain::MaintenanceOwnershipMetrics>>,
    /// `Some` exactly where `maintenance_safety` above is: the ADR-0065
    /// decision 4 RLOG k-way
    /// merge peak-bytes tracker, the same handle `ravel_maintain::rlog`'s real
    /// merge call sites record into.
    pub merge_memory: Option<ravel_maintain::MergeMemoryTracker>,
    /// `Some` exactly where `maintenance_safety` above is, the processes that
    /// spawn the at-rest scrubber (ADR-0059).
    pub scrub: Option<Arc<crate::scrub::ScrubMetrics>>,
    /// The ADR-0046 fetcher cache's RAM-tier counters handle, or
    /// `None` when `--disable-cache` leaves no fetcher cache constructed at all.
    /// Rendered under `cache="fetch"` (with `tier="ram"` when a disk tier
    /// coexists). Sourced from [`ravel_query::ReadCache::ram_metrics`].
    pub cache_metrics: Option<Arc<ravel_cache::CacheMetrics>>,
    /// The ADR-0046 fetcher cache's disk-tier counters handle (#97), or `None`
    /// when the fetcher cache is RAM-only (no `--cache-dir`) or disabled.
    /// Rendered under `cache="fetch",tier="disk"`. Sourced from
    /// [`ravel_query::ReadCache::disk_metrics`].
    pub cache_disk_metrics: Option<Arc<ravel_cache::CacheMetrics>>,
    /// The ADR-0046 catalog byte cache's RAM-tier counters handle, or
    /// `None` when `--disable-cache` leaves no catalog byte cache constructed
    /// at all. Rendered under `cache="catalog"` (with `tier="ram"` when a disk
    /// tier coexists), the same family as the fetcher
    /// cache above, so the documented hit-rate formula covers every ADR-0046
    /// cache in the process, not just the fetcher one. Sourced from
    /// [`ravel_catalog::Catalog::byte_cache_metrics`].
    pub catalog_cache_metrics: Option<Arc<ravel_cache::CacheMetrics>>,
    /// The ADR-0046 catalog byte cache's disk-tier counters handle (#97), or
    /// `None` when the catalog byte cache is RAM-only (no `--cache-dir`) or
    /// disabled. Rendered under `cache="catalog",tier="disk"`. Sourced from
    /// [`ravel_catalog::Catalog::byte_cache_disk_metrics`].
    pub catalog_cache_disk_metrics: Option<Arc<ravel_cache::CacheMetrics>>,
    /// The fetcher cache handle itself (as distinct from `cache_metrics`'s
    /// cumulative counters), for the live resident-bytes/entry-count gauges
    /// (#1170): `Cache::len`/`total_bytes` or, tiered, `TieredCache::ram_len`/
    /// `ram_total_bytes`/`disk_len`/`disk_total_bytes`. `None` under exactly
    /// the same condition as `cache_metrics` (`--disable-cache`).
    pub cache: Option<ravel_query::ReadCache>,
    /// The resolved startup byte ceiling for the fetcher cache
    /// (`ravel_server::store::build_cache`'s `cache_max_bytes`), rendered
    /// under `cache="fetch"` alongside the live residency gauges above so an
    /// operator can compare held-vs-budgeted. Meaningful only when
    /// `cache_metrics` is `Some`; the value is otherwise whatever
    /// `ServerConfig` resolved regardless of use.
    pub cache_max_bytes: u64,
    /// The resolved startup byte ceiling for the catalog byte cache
    /// (`ravel_server::query::build_catalog`'s `cache_max_bytes`, a SEPARATE
    /// ceiling from `cache_max_bytes` above), rendered under
    /// `cache="catalog"`. Meaningful only when `catalog_cache_metrics` is
    /// `Some`. The catalog cache's live residency gauges (#2488) are read
    /// straight off `catalog` above via
    /// [`ravel_catalog::Catalog::byte_cache_ram_residency`]/
    /// [`byte_cache_disk_residency`](ravel_catalog::Catalog::byte_cache_disk_residency)
    /// at scrape time, not stored on this struct.
    pub catalog_cache_max_bytes: u64,
    /// The one process-wide admission controller (ADR-0051), shared with every
    /// ingest path. Always present (built in every mode); in a mode that
    /// serves no ingest its `usage_snapshot` is simply empty, so the admission
    /// family renders its headers with no per-tenant samples.
    pub admission: Arc<AdmissionController>,
    /// The exporter-side running total of reaped snapshot keys, shared with
    /// [`crate::admission_reconcile`]'s loop. Always present; it stays at zero
    /// in a mode that spawns no reconciliation loop, which is the same reading
    /// as a loop that has reaped nothing. The last cycle's other figures come
    /// straight off `admission` above.
    pub reconcile_cycle: Arc<crate::admission_reconcile::ReconcileCycleMetrics>,
    /// `--metrics-tenant-labels` (ADR-0051 section 6, default off): off folds
    /// every tenant's admission counters into `tenant_hash="other"`; on renders
    /// each observed tenant's real hash. Off keeps the exposition's cardinality
    /// bounded regardless of tenant count, which is why it is opt-in.
    pub metrics_tenant_labels: bool,
    /// The process-global per-query cost aggregator (ADR-0044
    /// section 4), written by every query handler and read here at scrape time.
    /// Always present; renders no samples until a query records into it.
    pub query_accounting: Arc<QueryAccountingMetrics>,
    /// The per-tenant allowlist the PUT attribution family (ADR-0076 decision
    /// 2) folds against, same set and same `--metrics-tenant-labels` gate as
    /// `query_accounting`'s `configured` set: empty unless the flag is on, in
    /// which case it is `config.limits.tenants.keys()`. A tenant outside it
    /// folds into `tenant_hash="other"` at render time.
    pub metrics_tenant_allowlist: Arc<HashSet<TenantHash>>,
    /// The process-wide in-flight ingest-request ceiling, shared
    /// with every OTLP HTTP/gRPC service and Remote Write on both the public
    /// and mTLS listeners. Always present; its `shed_total` is simply `0`
    /// until the ceiling first rejects a request.
    pub ingest_concurrency: Arc<crate::ingest_concurrency::IngestConcurrencyController>,
    /// The process-wide ingest buffer byte budget (ADR-0069 decision 1), read
    /// at scrape time for the `ravel_ingest_buffer_bytes` gauge, its limit, and
    /// the `ravel_ingest_buffer_shed_total` counter.
    pub ingest_buffer_budget: Arc<ravel_ingest::IngestByteBudget>,
    /// The ADR-0071 distributed read fan-out counters. `Some` only
    /// when the process serves queries with `--distributed-query` on; `None`
    /// otherwise leaves the whole `ravel_distrib_*` family off the exposition.
    pub distrib: Option<Arc<crate::distrib::FragmentMetrics>>,
    /// Refused SQL slice capabilities by reason (ADR-1689 decision 2), the
    /// counters the Flight service shares across every listener. `Some` only
    /// when the process built the Flight service; `None` leaves
    /// `ravel_sql_slice_rejects_total` off the exposition.
    #[cfg(feature = "flight-sql")]
    pub sql_slice_rejects: Option<ravel_sql::SliceRejectCounters>,
    /// SQL slice fetches this coordinator dialed over TLS (ADR-1689 decision
    /// 1), the counter the Flight service records into. `Some` only when the
    /// process built the Flight service; `None` leaves
    /// `ravel_sql_slice_tls_dials_total` off the exposition.
    #[cfg(feature = "flight-sql")]
    pub sql_slice_tls_dials: Option<ravel_sql::SliceTlsDialCounter>,
    /// The Ravel Agents settings and mount flag (ADR-3331 decision 9) behind
    /// the `ravel_agents_*` families. `crate::start` always sets it in an
    /// `agents` build; `None` leaves the families off the exposition.
    #[cfg(feature = "agents")]
    pub agents: Option<Arc<crate::agents::AgentsRuntime>>,
    /// The durable `sys/auth` background-refresh state (ADR-0066 decision 6),
    /// read at scrape time for its three refresh-loop counters. `Some` only
    /// when `--deployment-key` is set in a request-serving mode
    /// (`Mode::All`/`Gateway`/`Query`); `None` otherwise leaves the whole
    /// `ravel_durable_auth_*` family off the exposition.
    pub durable_auth: Option<Arc<crate::lifecycle_refresh::DurableAuthState>>,
    /// Per-tenant wire (compressed) request-body bytes (ADR-0084 decision 5),
    /// rendered alongside the admission family's charged (decompressed) bytes so
    /// the two together distinguish a tenant that increased telemetry from one
    /// that turned compression off. Always present; empty until an OTLP request
    /// is admitted. Folded by the same `--metrics-tenant-labels` gate.
    pub ingest_byte_metrics: Arc<crate::ingest_byte_metrics::IngestByteMetrics>,
    /// Per-tenant normalization-layer decisions (ADR-0051 section 3, layer 3),
    /// rendered as the admission family's `skew` and `structural` reasons and
    /// its body-conversion counter. The same `Arc` every ingest surface holds.
    /// Always present; empty until a request is normalized. Folded by the same
    /// `--metrics-tenant-labels` gate.
    pub normalize_reject_metrics: Arc<crate::normalize_reject_metrics::NormalizeRejectMetrics>,
    /// The per-process metric-metadata cache (ADR-0085 decision 1), read at
    /// scrape time for its four `query_metadata_cache_*` counters. `Some` only
    /// in a request-serving mode that built one (`Mode::All`/`Mode::Query`);
    /// `None` otherwise leaves the whole family off the exposition.
    pub metadata_cache: Option<Arc<ravel_query::http::MetadataCache>>,
    /// The write-failure and put-retry counters of the process's one
    /// query-audit pipeline (ADR-0062 decision 2b), read at scrape time. A
    /// counters handle, not the pipeline, so nothing here can submit a record.
    /// `Some` only in a mode that installed one (`Mode::All`/`Mode::Query`);
    /// `None` otherwise leaves the `ravel_audit_write_failures_total` and
    /// `ravel_audit_put_retries_total` families off the exposition.
    pub audit_pipeline: Option<AuditPipelineCounters>,
    /// The ADR-1170 decisions 1/3/4 process-wide memory accountant, the SAME
    /// instance installed on the `sql`-featured `SqlExecutor` via
    /// `SqlExecutor::with_process_memory_budget` (when `sql` is compiled in
    /// and the mode serves queries) so a tenant's SQL reservation and this
    /// gauge read one counter, not two independently drifting ones. Always
    /// present: `crate::start` builds it in every mode from
    /// `ServerConfig::process_memory_budget_bytes`, unconditionally of the
    /// `sql` feature, so the gauge family renders in every build.
    pub process_memory_budget: Arc<ravel_memory::MemoryBudget>,
    /// `ServerConfig::process_memory_budget_is_fallback`: whether the budget
    /// above was sized with the host's memory unknown, so the scrape handler
    /// clamps the exposed `ravel_memory_budget_bytes` gauge to `u64::MAX`
    /// rather than the raw near-miss remainder. See
    /// [`exposed_memory_budget_limit`].
    pub process_memory_budget_is_fallback: bool,
    /// The ADR-1702 read and write CPU gates, the same handles every gated
    /// call site holds. Always present: `crate::start` builds both in every
    /// mode, so the `ravel_cpu_gate_*` families render in every mode.
    pub cpu_gates: crate::cpu_gates::CpuGates,
    /// Whether a catalog fold can run in this process at all, by either
    /// route: the background fold task, or the on-demand
    /// `POST /api/v1/admin/fold` route. Computed by
    /// [`crate::ServerConfig::folds_in_process`], which is where the two
    /// spawn/mount gates are stated, rather than re-derived from `mode`
    /// here.
    ///
    /// Gates the `ravel_catalog_fold_stamped_records_total` /
    /// `ravel_catalog_fold_stamped_entries_total` pair and the four
    /// `ravel_catalog_fold_key_index_*_total` families. Both routes fold
    /// into the same process-global totals, so either one opens the gate and
    /// only a process with neither omits the pair. Each single-route gate
    /// gets a different config wrong: following the mode alone leaves
    /// `--mode maintain --disable-fold`, which can fold by neither route,
    /// rendering both at a zero that never moves, reading as steady coverage
    /// instead of no fold at all; following the background task alone leaves
    /// `--mode all --disable-fold` rendering no family while an operator
    /// drives real coverage through the route it still mounts.
    pub can_fold: bool,
    /// The process's one [`crate::fold::FoldLoopMetrics`], the same handle
    /// `crate::fold::spawn` gives each signal's supervisor. Always present:
    /// `crate::start` builds it in every mode, and in a mode that schedules no
    /// fold it simply stays at zero. Read at scrape time for
    /// `ravel_catalog_fold_loop_restarts_total`, which renders under the same
    /// `Mode::runs_scheduled_fold` gate as the liveness gauge.
    pub fold_loop: Arc<crate::fold::FoldLoopMetrics>,
    /// The process's one [`crate::fold::RefoldQueue`], the same handle the
    /// fold and maintain loops share. Always present, like `fold_loop`. Read at
    /// scrape time for `ravel_catalog_fold_refold_requests_dropped_total`.
    pub refold: Arc<crate::fold::RefoldQueue>,
    /// The ADR-1702 runtime heartbeat, the same one the `--listen-health`
    /// listener reads when it is bound. Always present: `crate::start` builds
    /// and beats one in every mode. Read at scrape time for
    /// `ravel_health_heartbeat_age_seconds`.
    pub heartbeat: crate::health_listener::Heartbeat,
    /// The ADR-3326 decoded column-block cache, the same instance the SQL
    /// executor's logs fetcher reads through. `Some` only when
    /// `--decoded-cache-max-bytes` is nonzero in a `sql` build that serves
    /// queries; `None` leaves the `ravel_decoded_cache_*` families off.
    pub decoded_cache: Option<Arc<ravel_logseg::decoded_cache::DecodedColumnCache>>,
}

/// `GET /metrics`, mounted in every mode (ADR-0044 section 4). Reads only
/// in-memory atomics: no object-store call, unlike `/readyz`'s deliberate
/// avoidance of one for the same underlying reason (probe cost and blast
/// radius).
async fn metrics_handler(State(state): State<MetricsState>) -> impl IntoResponse {
    let store_snapshot = state.store_metrics.snapshot();

    let mut pipelines = Vec::new();
    if let Some(router) = &state.ingest_router {
        let mut pipeline = IngestPipelineSnapshot::from_metrics(router.metrics().snapshot());
        pipeline.shard_skew = router.metrics().shard_skew_by_shard();
        pipeline.active_shard_count = router.shard_count();
        pipelines.push(pipeline);
    }
    if let Some(router) = &state.log_ingest_router {
        let mut pipeline = IngestPipelineSnapshot::from_log_metrics(router.metrics().snapshot());
        pipeline.shard_skew = router.metrics().shard_skew_by_shard();
        pipeline.active_shard_count = router.shard_count();
        pipelines.push(pipeline);
    }
    if let Some(router) = &state.span_ingest_router {
        let mut pipeline = IngestPipelineSnapshot::from_span_metrics(router.metrics().snapshot());
        pipeline.shard_skew = router.metrics().shard_skew_by_shard();
        pipeline.active_shard_count = router.shard_count();
        pipelines.push(pipeline);
    }

    let catalog_snapshot = CatalogCountersSnapshot::from_catalog(state.catalog.as_ref())
        .with_fold_loop_restarts(state.fold_loop.restarts())
        .with_refold_requests_dropped(state.refold.dropped_requests());

    let maintain_snapshot =
        state
            .tenant_discovery
            .as_ref()
            .map(|metrics| MaintenanceDiscoverySnapshot {
                tenants_discovered: metrics.tenants_discovered(),
                tenants_maintained: metrics.tenants_maintained(),
                tenant_discovery_failures: metrics.discovery_failures(),
            });

    let maintain_safety_snapshot = state.maintenance_safety.as_ref().map(|metrics| {
        // The wall clock the running service's maintenance loop reads.
        MaintenanceSafetySnapshot::from_metrics(
            metrics,
            ravel_maintain::Clock::now_ns(&crate::maintain::WallClock),
        )
    });

    let maintain_ownership_snapshot = state
        .maintenance_ownership
        .as_ref()
        .map(|metrics| MaintenanceOwnershipSnapshot::from_metrics(metrics));

    let scrub_snapshot = state.scrub.as_ref().map(|metrics| ScrubSnapshot {
        signals: crate::maintain::MAINTAINED_SIGNALS
            .iter()
            .map(|&signal| ScrubSignalSnapshot {
                signal,
                checksum_mismatch: ScrubLevelCounts {
                    l0: metrics.checksum_mismatch(signal, ScrubLevel::L0),
                    l1: metrics.checksum_mismatch(signal, ScrubLevel::L1),
                    rewrite: metrics.checksum_mismatch(signal, ScrubLevel::Rewrite),
                },
                unreadable: {
                    let by_level = |reason| ScrubLevelCounts {
                        l0: metrics.unreadable(signal, ScrubLevel::L0, reason),
                        l1: metrics.unreadable(signal, ScrubLevel::L1, reason),
                        rewrite: metrics.unreadable(signal, ScrubLevel::Rewrite, reason),
                    };
                    ScrubUnreadableCounts {
                        access_denied: by_level(UnreadableReason::AccessDenied),
                        permanent: by_level(UnreadableReason::Permanent),
                        retry_exhausted: by_level(UnreadableReason::RetryExhausted),
                    }
                },
                postings_disagreement: metrics.postings_disagreement(signal),
                seal_divergence_missing: metrics.seal_divergence_missing(signal),
                seal_divergence_mismatched: metrics.seal_divergence_mismatched(signal),
                cursor_position: metrics.cursor_position(signal),
                rotation_behind: metrics.rotation_behind(signal),
                marker_held_ticks: metrics.marker_held_ticks(signal),
            })
            .collect(),
    });

    let cache_snapshot = state
        .cache_metrics
        .as_ref()
        .map(|metrics| metrics.snapshot());
    let cache_disk_snapshot = state
        .cache_disk_metrics
        .as_ref()
        .map(|metrics| metrics.snapshot());
    let catalog_cache_snapshot = state
        .catalog_cache_metrics
        .as_ref()
        .map(|metrics| metrics.snapshot());
    let catalog_cache_disk_snapshot = state
        .catalog_cache_disk_metrics
        .as_ref()
        .map(|metrics| metrics.snapshot());

    // Live (not cumulative) resident bytes/entries for the fetcher cache's
    // tiers (#1170), read straight off the S3-FIFO structures via
    // `ravel_query::ReadCache`'s two variants rather than `cache_metrics`'s
    // cumulative counters, which cannot answer "what is resident right now."
    let cache_ram_residency = state.cache.as_ref().map(|cache| match cache {
        ravel_query::ReadCache::Ram(ram) => (ram.len(), ram.total_bytes()),
        ravel_query::ReadCache::Tiered(tiered) => (tiered.ram_len(), tiered.ram_total_bytes()),
    });
    let cache_disk_residency = state.cache.as_ref().and_then(|cache| match cache {
        ravel_query::ReadCache::Ram(_) => None,
        ravel_query::ReadCache::Tiered(tiered) => {
            Some((tiered.disk_len(), tiered.disk_total_bytes()))
        }
    });
    let cache_max_bytes = state
        .cache_metrics
        .is_some()
        .then_some(state.cache_max_bytes);
    let catalog_cache_max_bytes = state
        .catalog_cache_metrics
        .is_some()
        .then_some(state.catalog_cache_max_bytes);
    // Live (not cumulative) resident bytes/entries for the catalog byte
    // cache's tiers (#1170, #2488), the same live-residency reading as
    // `cache_ram_residency`/`cache_disk_residency` above but through
    // `ravel_catalog::Catalog`'s own accessors rather than
    // `ravel_query::ReadCache`'s.
    let catalog_ram_residency = state.catalog.byte_cache_ram_residency();
    let catalog_disk_residency = state.catalog.byte_cache_disk_residency();

    // This process's own allocator figures (#1170), read live via mallctl
    // (or named plainly when the allocator is not jemalloc) rather than
    // relying on whole-process RSS to say which subsystem grew.
    let allocator_stats = crate::mem_stats::read();

    // Read the admission counters at scrape time (a lock-and-copy, no
    // `.await`), like every other family, rather than baking a snapshot in at
    // construction.
    let admission_snapshot = AdmissionCountersSnapshot {
        usage: state.admission.usage_snapshot(),
        tenant_labels: state.metrics_tenant_labels,
        wire_bytes: state.ingest_byte_metrics.snapshot(),
        normalize_rejects: state.normalize_reject_metrics.snapshot(),
        reconcile_cycle: ReconcileCycleSnapshot::from_parts(
            state.admission.last_reconcile_cycle_stats(),
            state.reconcile_cycle.keys_reaped_total(),
        ),
    };

    // Per-query cost rows, read at scrape time like every other family (a
    // lock-and-copy, no `.await`).
    let query_rows = state.query_accounting.snapshot();

    let ingest_concurrency_shed_total = state.ingest_concurrency.shed_total();

    let ingest_buffer_budget = IngestBufferBudgetSnapshot {
        in_flight_bytes: state.ingest_buffer_budget.in_flight_bytes(),
        ceiling: state.ingest_buffer_budget.ceiling().unwrap_or(0),
        shed_total: state.ingest_buffer_budget.shed_total(),
    };

    // The three routers share one pending-ack budget, so the first present
    // router's snapshot is the process-wide figure; summing would count it
    // once per signal.
    let pending_strict_acks = if let Some(router) = &state.ingest_router {
        let snapshot = router.metrics_snapshot();
        PendingStrictAckSnapshot {
            pending_strict_acks: snapshot.pending_strict_acks,
            shed_total: snapshot.pending_ack_shed,
        }
    } else if let Some(router) = &state.log_ingest_router {
        let snapshot = router.metrics_snapshot();
        PendingStrictAckSnapshot {
            pending_strict_acks: snapshot.pending_strict_acks,
            shed_total: snapshot.pending_ack_shed,
        }
    } else if let Some(router) = &state.span_ingest_router {
        let snapshot = router.metrics_snapshot();
        PendingStrictAckSnapshot {
            pending_strict_acks: snapshot.pending_strict_acks,
            shed_total: snapshot.pending_ack_shed,
        }
    } else {
        PendingStrictAckSnapshot::default()
    };

    let distrib_snapshot = state
        .distrib
        .as_ref()
        .map(|metrics| DistribSnapshot::from_metrics(metrics));

    // Metric-metadata cache counters (ADR-0085 decision 1), read at scrape time
    // (atomic loads). `None` when this process built no cache (a non-request
    // mode), which omits the whole `query_metadata_cache_*` family.
    let metadata_cache_snapshot = state.metadata_cache.as_ref().map(|cache| cache.counters());

    // Read the durable-auth refresh-loop counters at scrape time (atomic loads),
    // like every other family. `None` when this process built no
    // `DurableAuthState`, which omits the whole family.
    let durable_auth_snapshot =
        state
            .durable_auth
            .as_ref()
            .map(|auth| DurableAuthCountersSnapshot {
                refresh_failures: auth.refresh_failures(),
                on_miss_rereads: auth.on_miss_rereads(),
                stale_fail_closed: auth.stale_fail_closed(),
            });

    // Per-tenant PUT attribution (ADR-0076 decision 2), read at scrape time
    // from each present router's `TenantPutAttribution` and folded through the
    // same allowlist `query_accounting` uses. One signal's router missing
    // (`Mode::Query`/`Mode::Maintain` build none) simply contributes no rows.
    let mut attribution = Vec::new();
    if let Some(router) = &state.ingest_router {
        attribution.extend(attribution_rows(
            Signal::Metrics,
            router.metrics().tenant_put_attribution(),
            &state.metrics_tenant_allowlist,
        ));
    }
    if let Some(router) = &state.log_ingest_router {
        attribution.extend(attribution_rows(
            Signal::Logs,
            router.metrics().tenant_put_attribution(),
            &state.metrics_tenant_allowlist,
        ));
    }
    if let Some(router) = &state.span_ingest_router {
        attribution.extend(attribution_rows(
            Signal::Spans,
            router.metrics().tenant_put_attribution(),
            &state.metrics_tenant_allowlist,
        ));
    }

    // The query-audit pipeline's failure and retry counters, read at scrape
    // time (atomic loads). `None` in a mode that installed no pipeline.
    let audit_pipeline_metrics = state
        .audit_pipeline
        .as_ref()
        .map(AuditPipelineCounters::snapshot);
    // The ADR-1170 process memory budget readings (atomic loads), like every
    // other family, rather than baking a snapshot in at construction.
    let memory_budget_snapshot = MemoryBudgetSnapshot {
        limit: exposed_memory_budget_limit(
            state.process_memory_budget.limit(),
            state.process_memory_budget_is_fallback,
        ),
        sql_reserved: state.process_memory_budget.sql_reserved(),
        fetch_reserved: state.process_memory_budget.fetch_reserved(),
        handoff_overlap: state.process_memory_budget.handoff_overlap(),
    };

    let mut body = render(
        state.mode,
        &store_snapshot,
        &pipelines,
        &catalog_snapshot,
        maintain_snapshot.as_ref(),
        maintain_safety_snapshot.as_ref(),
        maintain_ownership_snapshot.as_ref(),
        state.merge_memory.as_ref(),
        scrub_snapshot.as_ref(),
        cache_snapshot.as_ref(),
        cache_disk_snapshot.as_ref(),
        catalog_cache_snapshot.as_ref(),
        catalog_cache_disk_snapshot.as_ref(),
        &admission_snapshot,
        &query_rows,
        ingest_concurrency_shed_total,
        ingest_buffer_budget,
        pending_strict_acks,
        distrib_snapshot.as_ref(),
        durable_auth_snapshot.as_ref(),
        &attribution,
        metadata_cache_snapshot.as_ref(),
        allocator_stats,
        cache_ram_residency,
        cache_disk_residency,
        cache_max_bytes,
        catalog_cache_max_bytes,
        catalog_ram_residency,
        catalog_disk_residency,
        audit_pipeline_metrics.as_ref(),
        memory_budget_snapshot,
        state.can_fold,
    );
    // Appended after `render` like the families below: the counters exist only
    // in a `flight-sql` build, and `render`'s signature is feature-independent.
    #[cfg(feature = "flight-sql")]
    render_sql_slice_reject_family(
        &mut body,
        state.mode,
        state
            .sql_slice_rejects
            .as_ref()
            .map(SqlSliceRejectSnapshot::from_counters)
            .as_ref(),
    );
    #[cfg(feature = "flight-sql")]
    render_sql_slice_tls_dial_family(
        &mut body,
        state.mode,
        state
            .sql_slice_tls_dials
            .as_ref()
            .map(ravel_sql::SliceTlsDialCounter::get),
    );
    // Appended for the same reason: the agents surface exists only in an
    // `agents` build.
    #[cfg(feature = "agents")]
    if let Some(snapshot) = &state.agents {
        render_agents_families(&mut body, state.mode, snapshot);
    }
    // Appended for the same reason: DDL exists only in a `sql` build.
    #[cfg(feature = "sql")]
    render_sql_ddl_family(
        &mut body,
        state.mode,
        &state.query_accounting.ddl_snapshot(),
    );
    // Only the modes that install the PromQL diagnostic sink can move the family.
    if state.mode.installs_query_audit_pipeline() {
        render_query_stage_family(
            &mut body,
            state.mode,
            &state.query_accounting.query_stage_snapshot(),
        );
    }
    // Appended after `render` rather than threaded through it: the CPU gate
    // and runtime figures are read here, at scrape time, like every other
    // family, and `render`'s positional signature is shared by every render
    // test in this module.
    render_cpu_gate_family(
        &mut body,
        state.mode,
        &CpuGatesSnapshot::from_gates(&state.cpu_gates),
    );
    if let Some(runtime) = RuntimeSnapshot::current() {
        render_runtime_family(&mut body, state.mode, &runtime);
    }
    render_cache_intent_family(
        &mut body,
        state.mode,
        state
            .cache_metrics
            .as_ref()
            .map(|metrics| metrics.intent_snapshot())
            .as_ref(),
    );
    render_heartbeat_age_family(&mut body, state.mode, state.heartbeat.age());
    if let Some(view) = state.catalog.compat_policy() {
        use ravel_catalog::compat::CompatClock as _;
        use ravel_catalog::compat::{FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN};
        let mut snapshot = CompatSnapshot::of(view, crate::compat::SystemCompatClock.now_unix_ns());
        // The ingest routers count their refusals in their own IngestMetrics,
        // apart from the server static and ravel-maintain, so sum them into the
        // rendered series here (ADR-4233, #4301).
        for (router_family, refused) in [
            (
                FAMILY_RSEG,
                state
                    .ingest_router
                    .as_ref()
                    .map(|r| r.metrics().snapshot().compat_publish_refused),
            ),
            (
                FAMILY_RLOG,
                state
                    .log_ingest_router
                    .as_ref()
                    .map(|r| r.metrics().snapshot().compat_publish_refused),
            ),
            (
                FAMILY_RSPAN,
                state
                    .span_ingest_router
                    .as_ref()
                    .map(|r| r.metrics().snapshot().compat_publish_refused),
            ),
        ] {
            if let Some(refused) = refused {
                crate::compat::CompatRefusalReason::merge_ingest_refusals(
                    &mut snapshot.refusals,
                    router_family,
                    &refused,
                );
            }
        }
        // `maintenance_ownership` is `Some` exactly where `start` runs the
        // maintenance loop (`ServerConfig::runs_maintenance`).
        render_compat_family(
            &mut body,
            state.mode,
            state.maintenance_ownership.is_some(),
            &snapshot,
        );
    }
    if let Some(cache) = &state.decoded_cache {
        render_decoded_cache_family(&mut body, state.mode, &DecodedCacheMetrics::of(cache));
    }
    render_memory_gate_family(
        &mut body,
        state.mode,
        &state.process_memory_budget,
        &crate::memory_gate::STATS.snapshot(),
    );
    render_store_control_plane_family(&mut body, state.mode, &state.store_metrics.control_plane());
    render_ipcrypt_values_family(
        &mut body,
        state.mode,
        &state.normalize_reject_metrics.ipcrypt_snapshot(),
    );
    render_logs_direct_decode_families(
        &mut body,
        state.mode,
        state.normalize_reject_metrics.logs_direct(),
    );
    render_ingest_acknowledgements_family(
        &mut body,
        state.mode,
        state.normalize_reject_metrics.acknowledgements(),
    );
    render_head_refusal_undrained_family(
        &mut body,
        state.mode,
        state.ingest_concurrency.head_refusal_drain(),
    );
    render_ingest_hold_family(
        &mut body,
        state.mode,
        state.ingest_concurrency.ingest_hold(),
    );
    (
        StatusCode::OK,
        [(CONTENT_TYPE, "text/plain; version=0.0.4")],
        body,
    )
}

/// Router carrying `GET /metrics`, mirroring [`crate::health::router`]'s
/// pattern of baking its state in with `with_state` so the returned `Router`
/// merges into the main router like every other mode's routes.
pub fn router(state: MetricsState) -> Router {
    Router::new()
        .route("/metrics", get(metrics_handler))
        .with_state(state)
}

/// A scrape of the real `/metrics` handler for tests elsewhere in the crate
/// that need a rendered family after driving an ingest handler.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(crate) mod scrape_test_support {
    use std::collections::HashSet;
    use std::sync::Arc;

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::response::IntoResponse as _;
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_ingest::{AdmissionController, AdmissionLimits, LogIngestRouter, SpanIngestRouter};
    use ravel_ingest::{IngestByteBudget, IngestByteBudgetLimit, SystemClock};
    use ravel_memory::MemoryBudget;
    use ravel_object_store::StoreMetrics;
    use ravel_object_store::memory::MemoryStore;

    use super::{MetricsState, QueryAccountingMetrics, metrics_handler};
    use crate::config::Mode;

    /// The `/metrics` body of a gateway process whose log and span pipelines
    /// are `logs` and `spans`, every other source left absent.
    pub(crate) async fn scrape_gateway(
        logs: Arc<LogIngestRouter>,
        spans: Arc<SpanIngestRouter>,
    ) -> String {
        let catalog = Arc::new(
            Catalog::new(Arc::new(MemoryStore::new()), CatalogConfig::default()).expect("catalog"),
        );
        scrape(
            Mode::Gateway,
            catalog,
            Some(logs),
            Some(spans),
            Arc::new(crate::normalize_reject_metrics::NormalizeRejectMetrics::new()),
        )
        .await
    }

    /// [`scrape_gateway`] reading `normalize`, the process-wide counters a
    /// test's ingest handlers recorded into, instead of fresh ones.
    pub(crate) async fn scrape_gateway_with(
        logs: Arc<LogIngestRouter>,
        spans: Arc<SpanIngestRouter>,
        normalize: Arc<crate::normalize_reject_metrics::NormalizeRejectMetrics>,
    ) -> String {
        let catalog = Arc::new(
            Catalog::new(Arc::new(MemoryStore::new()), CatalogConfig::default()).expect("catalog"),
        );
        scrape(Mode::Gateway, catalog, Some(logs), Some(spans), normalize).await
    }

    /// The `/metrics` body of a `mode` process over `catalog`, with no ingest
    /// pipeline and every other source left absent.
    pub(crate) async fn scrape_catalog(mode: Mode, catalog: Arc<Catalog>) -> String {
        scrape(
            mode,
            catalog,
            None,
            None,
            Arc::new(crate::normalize_reject_metrics::NormalizeRejectMetrics::new()),
        )
        .await
    }

    async fn scrape(
        mode: Mode,
        catalog: Arc<Catalog>,
        logs: Option<Arc<LogIngestRouter>>,
        spans: Option<Arc<SpanIngestRouter>>,
        normalize_reject_metrics: Arc<crate::normalize_reject_metrics::NormalizeRejectMetrics>,
    ) -> String {
        let state = MetricsState {
            mode,
            store_metrics: Arc::new(StoreMetrics::default()),
            ingest_router: None,
            log_ingest_router: logs,
            span_ingest_router: spans,
            catalog,
            tenant_discovery: None,
            maintenance_safety: None,
            // `Some` where `start` runs the maintenance loop, as a maintain
            // process does.
            maintenance_ownership: (mode == Mode::Maintain)
                .then(|| Arc::new(crate::maintain::MaintenanceOwnershipMetrics::new(3))),
            merge_memory: None,
            scrub: None,
            cache_metrics: None,
            cache_disk_metrics: None,
            catalog_cache_metrics: None,
            catalog_cache_disk_metrics: None,
            admission: Arc::new(AdmissionController::new(
                Arc::new(SystemClock),
                AdmissionLimits::default(),
            )),
            reconcile_cycle: Arc::new(crate::admission_reconcile::ReconcileCycleMetrics::default()),
            metrics_tenant_labels: false,
            metrics_tenant_allowlist: Arc::new(HashSet::new()),
            query_accounting: Arc::new(QueryAccountingMetrics::new(HashSet::new())),
            ingest_concurrency: crate::ingest_concurrency::IngestConcurrencyController::shared(
                crate::ingest_concurrency::IngestConcurrencyLimit::Unlimited,
            ),
            ingest_buffer_budget: IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited),
            distrib: None,
            #[cfg(feature = "flight-sql")]
            sql_slice_rejects: None,
            #[cfg(feature = "flight-sql")]
            sql_slice_tls_dials: None,
            #[cfg(feature = "agents")]
            agents: None,
            durable_auth: None,
            ingest_byte_metrics: Arc::new(crate::ingest_byte_metrics::IngestByteMetrics::new()),
            normalize_reject_metrics,
            metadata_cache: None,
            cache: None,
            cache_max_bytes: 0,
            catalog_cache_max_bytes: 0,
            audit_pipeline: None,
            process_memory_budget: Arc::new(MemoryBudget::unlimited()),
            process_memory_budget_is_fallback: false,
            cpu_gates: crate::cpu_gates::CpuGates::new(Default::default()),
            can_fold: false,
            fold_loop: Default::default(),
            refold: Arc::new(crate::fold::RefoldQueue::new(1)),
            heartbeat: crate::health_listener::Heartbeat::new(Arc::new(SystemClock)),
            decoded_cache: None,
        };
        let response = metrics_handler(State(state)).await.into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        String::from_utf8(bytes.to_vec()).expect("metrics body is utf8")
    }

    /// The value of the one sample whose line starts with `series` followed
    /// by a space; panics unless exactly one such line exists.
    pub(crate) fn sample_value(body: &str, series: &str) -> u64 {
        let prefix = format!("{series} ");
        let values: Vec<u64> = body
            .lines()
            .filter_map(|line| line.strip_prefix(&prefix))
            .map(|value| value.parse().expect("integer sample"))
            .collect();
        assert_eq!(
            values.len(),
            1,
            "{series} must render exactly once:\n{body}"
        );
        values[0]
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::collections::HashSet;

    use ravel_ingest::PendingAckBudget;
    use ravel_object_store::instrument::{OpMetricsSnapshot, STORE_ERROR_CLASS_COUNT};

    use super::*;

    fn populated_store_snapshot() -> StoreMetricsSnapshot {
        let mut errors = [0u64; STORE_ERROR_CLASS_COUNT];
        errors[StoreErrorClass::NotFound.index()] = 2;
        let mut latency_micros_buckets = [0u64; LATENCY_BUCKET_COUNT];
        latency_micros_buckets[0] = 3;
        latency_micros_buckets[2] = 4;
        let get = OpMetricsSnapshot {
            calls: 7,
            ok: 5,
            errors,
            bytes: 4096,
            // Above calls: the retry (billed) overhead #928 exposes.
            attempts: 9,
            latency_micros_buckets,
            latency_nanos_total: 900_000,
        };
        StoreMetricsSnapshot {
            get,
            ..StoreMetricsSnapshot::default()
        }
    }

    /// Pins the exact near-miss value `ravel_memory::MemoryBudget::limit()`
    /// reads on a fallback (unmeasured-host) build: `u64::MAX` minus the two
    /// hard cache carves, each `crate::config::DEFAULT_CACHE_MAX_BYTES`. This
    /// is the value the fallback gauge clamp must catch; asserting the exact
    /// number, not `> 0` or "large", so a change to `DEFAULT_CACHE_MAX_BYTES`
    /// or to the clamp logic surfaces here rather than only in production.
    #[test]
    fn memory_budget_gauge_clamps_fallback_near_miss_to_u64_max() {
        let raw_near_miss = u64::MAX - 2 * crate::config::DEFAULT_CACHE_MAX_BYTES;
        assert_eq!(raw_near_miss, 18_446_744_073_172_680_703);
        assert_eq!(exposed_memory_budget_limit(raw_near_miss, true), u64::MAX);
    }

    /// The non-fallback path exposes the raw limit unchanged: a derived
    /// budget's ceiling is meaningful and must not be clamped away.
    #[test]
    fn memory_budget_gauge_exposes_raw_limit_when_not_fallback() {
        assert_eq!(
            exposed_memory_budget_limit(21_045_339_751, false),
            21_045_339_751
        );
    }

    /// Every sample line of `name` (the bare family name, no suffix) in `body`.
    fn family_samples<'a>(body: &'a str, name: &str) -> Vec<&'a str> {
        body.lines()
            .filter(|line| {
                line.strip_prefix(name)
                    .is_some_and(|rest| rest.starts_with('{') || rest.starts_with(' '))
            })
            .collect()
    }

    /// The three bucket-protection gauges each render their own field once,
    /// typed gauge, with `mode` and no other label. Distinct values, so a
    /// gauge rendering another's field fails.
    #[test]
    fn bucket_protection_family_renders_each_gauge_exactly() {
        let mut body = String::new();
        render_bucket_protection_family(
            &mut body,
            Mode::Query,
            crate::bucket_protection::BucketProtectionGauges {
                unknown: 1,
                conditions_failed: 2,
                conditions_unknown: 5,
            },
        );
        for (name, value) in [
            ("ravel_bucket_protection_unknown", 1),
            ("ravel_bucket_protection_conditions_failed", 2),
            ("ravel_bucket_protection_conditions_unknown", 5),
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {name} gauge\n")).count(),
                1,
                "{body}"
            );
            assert_eq!(
                body.matches(&format!("# HELP {name} ")).count(),
                1,
                "{body}"
            );
            assert_eq!(
                family_samples(&body, name),
                vec![format!("{name}{{mode=\"query\"}} {value}")],
                "{body}"
            );
        }
    }

    /// The three ADR-1746 families each render one header and one sample per
    /// format family under `{mode, family}`, each from its own snapshot field.
    /// Every figure is distinct, so a sample reading another field fails.
    #[test]
    fn format_floor_family_renders_each_field_per_family() {
        use ravel_ingest::{FormatFamily, FormatFloorFamilySnapshot};
        let families = [
            (FormatFamily::Rseg, 1, 2, 3),
            (FormatFamily::Rlog, 4, 5, 6),
            (FormatFamily::Rspan, 7, 8, 9),
        ]
        .map(
            |(family, above_writer, refused, writes_below)| FormatFloorFamilySnapshot {
                family,
                refused,
                writes_below,
                above_writer,
            },
        );
        let mut body = String::new();
        render_format_floor_family(&mut body, Mode::Maintain, &families);
        for (name, kind, values) in [
            ("ravel_format_floor_above_writer", "gauge", [1, 4, 7]),
            ("ravel_format_floor_refused_total", "counter", [2, 5, 8]),
            (
                "ravel_format_floor_writes_below_total",
                "counter",
                [3, 6, 9],
            ),
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {name} {kind}\n")).count(),
                1,
                "{body}"
            );
            assert_eq!(
                family_samples(&body, name),
                ["rseg", "rlog", "rspan"]
                    .iter()
                    .zip(values)
                    .map(|(family, value)| format!(
                        "{name}{{mode=\"maintain\",family=\"{family}\"}} {value}"
                    ))
                    .collect::<Vec<_>>(),
                "{body}"
            );
        }
    }

    /// `ravel_store_get_unverified_total` renders the recorded count exactly
    /// once, with `mode` and no `op` label.
    #[test]
    fn store_family_renders_get_unverified_as_one_store_wide_sample() {
        let metrics = StoreMetrics::default();
        for _ in 0..3 {
            metrics.record_get_unverified();
        }
        let mut body = String::new();
        render_store_family(&mut body, Mode::All, &metrics.snapshot());
        assert_eq!(
            body.matches("# TYPE ravel_store_get_unverified_total counter\n")
                .count(),
            1
        );
        assert_eq!(
            family_samples(&body, "ravel_store_get_unverified_total"),
            vec!["ravel_store_get_unverified_total{mode=\"all\"} 3"]
        );
    }

    /// `ravel_store_list_unaddressable_total` renders the recorded count
    /// exactly once, with `mode` and no `op` label, from its own field.
    #[test]
    fn store_family_renders_list_unaddressable_as_one_store_wide_sample() {
        let metrics = StoreMetrics::default();
        metrics.record_list_unaddressable(2);
        metrics.record_list_unaddressable(3);
        metrics.record_get_unverified();
        let mut body = String::new();
        render_store_family(&mut body, Mode::All, &metrics.snapshot());
        assert_eq!(
            body.matches("# TYPE ravel_store_list_unaddressable_total counter\n")
                .count(),
            1
        );
        assert_eq!(
            family_samples(&body, "ravel_store_list_unaddressable_total"),
            vec!["ravel_store_list_unaddressable_total{mode=\"all\"} 5"]
        );
    }

    /// The three control-plane counters each render their own snapshot field,
    /// with `mode` and no `op` label, and the per-op `ravel_store_*` families
    /// carry no control-plane series.
    #[test]
    fn control_plane_family_renders_each_field_under_its_own_name() {
        let snapshot = ControlPlaneMetricsSnapshot {
            requests: 7,
            calls: 5,
            response_bytes: 1348,
        };
        let mut body = String::new();
        render_store_control_plane_family(&mut body, Mode::Query, &snapshot);
        for (name, value) in [
            ("ravel_store_control_plane_requests_total", 7),
            ("ravel_store_control_plane_calls_total", 5),
            ("ravel_store_control_plane_response_bytes_total", 1348),
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {name} counter\n")).count(),
                1,
                "{name} TYPE line:\n{body}"
            );
            assert_eq!(
                family_samples(&body, name),
                vec![format!("{name}{{mode=\"query\"}} {value}")],
                "{name} sample:\n{body}"
            );
        }
        assert!(!body.contains("op=\""), "no op label:\n{body}");

        let mut store = String::new();
        render_store_family(&mut store, Mode::Query, &StoreMetricsSnapshot::default());
        assert!(!store.contains("control_plane"), "{store}");
    }

    /// The erasure-dominance family renders both counters under `{mode}` with
    /// the values it is given, and the full exposition carries both, read
    /// from the catalog's process-global counters.
    #[test]
    fn exposition_renders_the_erasure_dominance_counters() {
        let mut out = String::new();
        render_erasure_dominance_family(&mut out, Mode::Maintain, 3, 2);
        assert!(
            out.contains("ravel_catalog_dominated_compaction_records_total{mode=\"maintain\"} 3"),
            "{out}"
        );
        assert!(
            out.contains("ravel_catalog_erasure_overlap_conflicts_total{mode=\"maintain\"} 2"),
            "{out}"
        );

        let body = render(
            Mode::All,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );
        for name in [
            "ravel_catalog_dominated_compaction_records_total",
            "ravel_catalog_erasure_overlap_conflicts_total",
        ] {
            assert_eq!(
                body.matches(&format!("{name}{{mode=\"all\"}} ")).count(),
                1,
                "{name} sample present exactly once:\n{body}"
            );
        }
    }

    /// The acceptance test for the exposition renderer. Proves both halves: a populated
    /// `StoreMetrics` snapshot renders to well-formed exposition text with the
    /// expected sample names and values, and the renderer's label API cannot
    /// express a label outside ADR-0044 section 4's allowlist.
    #[test]
    fn exposition_renders_store_metrics_and_rejects_unlisted_labels() {
        let snapshot = populated_store_snapshot();
        let body = render(
            Mode::All,
            &snapshot,
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains("ravel_store_calls_total{mode=\"all\",op=\"get\"} 7"),
            "missing calls sample:\n{body}"
        );
        assert!(
            body.contains("ravel_store_attempts_total{mode=\"all\",op=\"get\"} 9"),
            "missing attempts sample (billed requests incl. retries, #928):\n{body}"
        );
        assert!(
            body.contains("ravel_store_ok_total{mode=\"all\",op=\"get\"} 5"),
            "missing ok sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_store_errors_total{mode=\"all\",op=\"get\",error_kind=\"not_found\"} 2"
            ),
            "missing errors sample:\n{body}"
        );
        assert!(
            body.contains("ravel_store_bytes_total{mode=\"all\",op=\"get\"} 4096"),
            "missing bytes sample:\n{body}"
        );
        assert!(
            body.contains("ravel_store_latency_seconds_count{mode=\"all\",op=\"get\"} 7"),
            "missing histogram count sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_store_latency_seconds_bucket{mode=\"all\",op=\"get\",le=\"+Inf\"} 7"
            ),
            "overflow bucket must equal the count:\n{body}"
        );

        // Half two: the label API makes an unlisted label unrepresentable.
        // This match has no wildcard arm, so a new `Label` variant fails this
        // compile until a case is added here, and the fixed array below then
        // fails the length assertion until it is extended too -- two
        // independent breaks for one added variant, by design. `reason` is the
        // eighth, added by ADR-0051 section 6 for the admission family;
        // `shard` is the ninth, added by ADR-1692 decision 2 for the
        // per-shard ingest skew family; `cache`
        // is the tenth, added to split the read-cache family into
        // the fetcher and catalog byte caches; `kind` is the eleventh, added by
        // ADR-0065 decision 4 for the RLOG merge-memory gauge; `tier` is the
        // twelfth, added by #97 to split each read cache into its RAM and
        // local-disk tiers; `allocator` and `stat` are the thirteenth and
        // fourteenth, added by #1170 for the process allocator gauges;
        // `outcome` is the fifteenth, added by #532 to split the alert
        // evaluation tick counter; `component` is the sixteenth, added by
        // ADR-1170 decision 4 for the process memory budget's reserved-bytes
        // gauge; `class` is the seventeenth, added by ADR-0071's admission
        // disjointness deliverable (issue #1722) to split the fragment
        // in-flight gauge and admission-wait counters into their `Pinned`
        // and `Resolve` classes; `carrier` is the eighteenth, added by
        // ADR-0873 decision 2 to split the declared-statistics drop tally
        // across its four carriers; `gate`, `site` and `worker` are the
        // nineteenth to twenty-first, added by ADR-1702 decision 11 for the
        // CPU gate and tokio runtime families; `family` is the twenty-second,
        // added by ADR-1746 for the format-floor families. The list is the variants every
        // build has: the `sql`-only `DdlKind`, `DdlOutcome` and `DdlPhase`
        // (issue #2374, which add the `phase` key and reuse `kind` and
        // `outcome`) and the `flight-sql`-only `SliceRejectReason` are not in
        // it.
        let one_of_each = [
            Label::TenantHash(TenantHashLabel::Other),
            Label::Signal(Signal::Metrics),
            Label::Mode(Mode::All),
            Label::Op(StoreOp::Get),
            Label::ErrorKind(StoreErrorClass::NotFound),
            Label::WorkloadClass(WorkloadClass::Interactive),
            Label::Level(Level::Info),
            Label::RejectReason(RejectReason::ByteRate),
            Label::ScrubReason(ScrubReason::Missing),
            Label::Shard(0),
            Label::ScrubLevel(ScrubLevel::L0),
            Label::ScrubUnreadableReason(UnreadableReason::AccessDenied),
            Label::AlertRetentionSkipReason(crate::maintain::AlertRetentionSkipReason::Absent),
            Label::SupersededHeldReason(crate::maintain::SupersededHeldReason::Named),
            Label::CompactionInputSkipReason(
                ravel_maintain::CompactionInputSkipReason::UnwritableStreamAttrs,
            ),
            Label::CountIndexListSite(ravel_maintain::retention::CountIndexListSite::Retention),
            Label::CompactionRefusedReason(ravel_maintain::CompactionRefusedReason::Geometry),
            Label::DeadlineAbandonReason(ravel_maintain::compact::DeadlineAbandonReason::AfterPlan),
            Label::AdmissionDeferReason(ravel_maintain::compact::AdmissionDeferReason::NoSlots),
            Label::HandBackReason(HandBackReason::RetiredIndex),
            Label::Cache(CacheFamily::Fetch),
            Label::DecodedCache(DecodedCacheKind::Part),
            Label::RecordCache(RecordCacheKind::Commit),
            Label::RecordCacheEvictionReason(RecordCacheEvictionReason::ProcessBudget),
            Label::CacheTier(CacheTier::Ram),
            Label::CacheIntent(ravel_cache::AccessIntent::BulkScan),
            Label::MergeMemoryKind(MergeMemoryKind::Transient),
            Label::DeletedObjectKind(DeletedObjectKind::QuarantineReaped),
            Label::CatalogObjectKind(CatalogObjectKind::Kidx),
            Label::AlertOutcome(crate::alerting::AlertTickOutcome::Evaluated),
            Label::AlertHistorySkipReason(
                crate::alerting::AlertHistorySkipReason::UnsupportedVersion,
            ),
            Label::Allocator("jemalloc"),
            Label::AllocatorStat(AllocatorStat::Allocated),
            Label::MemoryComponent(MemoryComponent::Sql),
            Label::AdmissionClass(crate::distrib::AdmissionClass::Pinned),
            Label::CapabilityRejectReason(crate::distrib::CapabilityReject::Missing),
            Label::StatCarrier(ravel_commit::declared_stats::StatCarrier::CommitRecord),
            Label::CpuGate(ravel_cpu_gate::GateKind::Read),
            Label::ReadGateSite(ravel_cpu_gate::ReadSite::CatalogPart),
            Label::WriteGateSite(ravel_cpu_gate::WriteSite::MetricsFlush),
            Label::RuntimeWorker(0),
            Label::MemoryRefusalSite(MemoryRefusalSite::Reserve),
            Label::FormatFamily(ravel_ingest::FormatFamily::Rseg),
            Label::HeadRefusalUndrainedReason(
                crate::ingest_admission::UndrainedReason::Unauthenticated,
            ),
            Label::IpcryptVariant(ravel_ipcrypt::policy::Variant::Deterministic),
            Label::IpcryptOutcome(ravel_ipcrypt::render::RenderOutcome::Encrypted),
            Label::WorkerRecordRejectReason(ravel_fleet::query_workers::RecordReject::MissingMac),
            Label::AuthSubjectSource(ravel_tenant_resolve::SubjectSource::Oidc),
            Label::AuthSubjectDropReason(ravel_tenant_resolve::SubjectDropReason::Missing),
            Label::FlushPhase(FlushPhase::Total),
            Label::StrictAckPhase(StrictAckPhase::Request),
            Label::ProvisioningReadCause(ProvisioningReadCause::Store),
            Label::HeadHoldOutcome(crate::ingest_hold::HoldOutcome::Refused),
            Label::KeyIndexOutcome(ravel_query::key_index_route::KeyIndexPartOutcome::Covered),
            Label::CompatFamily(crate::compat::CompatFamilyLabel::of("rlog")),
            Label::CompatRefusalReason(crate::compat::CompatRefusalReason::ViewStale),
            Label::PromqlStage(PromqlStage::Fetch),
            Label::PromqlOutcome(PromqlOutcome::Timeout),
            Label::LogsDirectFallbackReason(crate::logs_direct::FallbackReason::ShardCountMismatch),
            Label::LinesRefusedReason(ravel_ingest::LinesRefusedReason::ALL[0]),
            Label::PieceMergeRefusal(ravel_ingest::PieceMergeRefusal::ALL[0]),
            Label::CountIndexOutcome(ravel_query::count_index_read::CountIndexOutcome::Covered),
            Label::AckMode(crate::ingest_mode::AckMode::Buffered),
            Label::IngestModeSource(crate::ingest_mode::ModeSource::Default),
        ];
        let keys: Vec<&'static str> = one_of_each
            .iter()
            .map(|label| match label {
                Label::TenantHash(_) => "tenant_hash",
                Label::Signal(_) => "signal",
                Label::Mode(_) => "mode",
                Label::Op(_) => "op",
                Label::ErrorKind(_) => "error_kind",
                Label::WorkloadClass(_) => "workload_class",
                Label::Level(_) => "level",
                Label::RejectReason(_) => "reason",
                Label::ScrubReason(_) => "reason",
                Label::Shard(_) => "shard",
                Label::ScrubLevel(_) => "level",
                Label::ScrubUnreadableReason(_) => "reason",
                Label::AlertRetentionSkipReason(_) => "reason",
                Label::SupersededHeldReason(_) => "reason",
                Label::CompactionInputSkipReason(_) => "reason",
                Label::CountIndexListSite(_) => "site",
                Label::CompactionRefusedReason(_) => "reason",
                Label::DeadlineAbandonReason(_) => "reason",
                Label::AdmissionDeferReason(_) => "reason",
                Label::HandBackReason(_) => "reason",
                Label::Cache(_) => "cache",
                Label::DecodedCache(_) => "cache",
                Label::RecordCache(_) => "cache",
                Label::RecordCacheEvictionReason(_) => "reason",
                Label::CacheTier(_) => "tier",
                Label::CacheIntent(_) => "intent",
                Label::MergeMemoryKind(_) => "kind",
                Label::DeletedObjectKind(_) => "kind",
                Label::CatalogObjectKind(_) => "kind",
                Label::AlertOutcome(_) => "outcome",
                Label::AlertHistorySkipReason(_) => "reason",
                // Asserted by `sql_ddl_family_renders_exact_samples`, since
                // `one_of_each` is the default build's set.
                #[cfg(feature = "sql")]
                Label::DdlKind(_) => "kind",
                #[cfg(feature = "sql")]
                Label::DdlOutcome(_) => "outcome",
                #[cfg(feature = "sql")]
                Label::DdlPhase(_) => "phase",
                Label::Allocator(_) => "allocator",
                Label::AllocatorStat(_) => "stat",
                Label::MemoryComponent(_) => "component",
                Label::AdmissionClass(_) => "class",
                Label::CapabilityRejectReason(_) => "reason",
                // Asserted by `sql_slice_reject_family_renders_each_reason_exactly`,
                // since `one_of_each` is the default build's set.
                #[cfg(feature = "flight-sql")]
                Label::SliceRejectReason(_) => "reason",
                Label::StatCarrier(_) => "carrier",
                Label::CpuGate(_) => "gate",
                Label::ReadGateSite(_) => "site",
                Label::WriteGateSite(_) => "site",
                Label::RuntimeWorker(_) => "worker",
                Label::MemoryRefusalSite(_) => "site",
                Label::FormatFamily(_) => "family",
                Label::HeadRefusalUndrainedReason(_) => "reason",
                Label::IpcryptVariant(_) => "variant",
                Label::IpcryptOutcome(_) => "outcome",
                Label::WorkerRecordRejectReason(_) => "reason",
                Label::AuthSubjectSource(_) => "source",
                Label::AuthSubjectDropReason(_) => "reason",
                #[cfg(feature = "agents")]
                Label::AgentsStorePhase(_) => "phase",
                #[cfg(feature = "agents")]
                Label::AgentsSweepList(_) => "phase",
                #[cfg(feature = "agents")]
                Label::AgentsFillList(_) => "list",
                #[cfg(feature = "agents")]
                Label::AgentsBudgetCap(_) => "cap",
                Label::FlushPhase(_) => "phase",
                Label::StrictAckPhase(_) => "phase",
                Label::ProvisioningReadCause(_) => "cause",
                Label::HeadHoldOutcome(_) => "outcome",
                Label::KeyIndexOutcome(_) => "outcome",
                Label::CompatFamily(_) => "family",
                Label::CompatRefusalReason(_) => "reason",
                Label::PromqlStage(_) => "stage",
                Label::PromqlOutcome(_) => "outcome",
                Label::LogsDirectFallbackReason(_) => "reason",
                Label::LinesRefusedReason(_) => "reason",
                Label::PieceMergeRefusal(_) => "reason",
                Label::CountIndexOutcome(_) => "reason",
                Label::AckMode(_) => "ack_mode",
                Label::IngestModeSource(_) => "source",
            })
            .collect();
        assert_eq!(
            keys,
            vec![
                "tenant_hash",
                "signal",
                "mode",
                "op",
                "error_kind",
                "workload_class",
                "level",
                "reason",
                // ScrubReason (ADR-0059 section 2) reuses the `reason` key, so
                // the allowlist of distinct keys is unchanged; two variants map
                // to it.
                "reason",
                // Shard (ADR-1692 decision 2) is the ninth key, for the
                // per-shard ingest skew family only; never combined with
                // tenant_hash.
                "shard",
                // ScrubLevel (issue #1686) reuses the `level` key, so the
                // allowlist of distinct keys is unchanged; two variants map to
                // it.
                "level",
                // ScrubUnreadableReason (ADR-1686 amendment) reuses the
                // `reason` key, so the allowlist of distinct keys is unchanged.
                "reason",
                // AlertRetentionSkipReason (ADR-1688 decision 3) reuses the
                // `reason` key too.
                "reason",
                // SupersededHeldReason (issue #2221) reuses the `reason` key.
                "reason",
                // CompactionInputSkipReason (issue #2554) reuses the `reason`
                // key.
                "reason",
                // CountIndexListSite (issue #5464) reuses the `site` key.
                "site",
                // CompactionRefusedReason (issue #3870) reuses the `reason`
                // key.
                "reason",
                // DeadlineAbandonReason and AdmissionDeferReason (issue
                // #4927) reuse the `reason` key.
                "reason",
                "reason",
                // HandBackReason (issue #2600) reuses the `reason` key.
                "reason",
                "cache",
                // DecodedCache (issue #3244) reuses the `cache` key.
                "cache",
                // RecordCache (ADR-3513 decision 2) reuses the `cache` key.
                "cache",
                // RecordCacheEvictionReason (ADR-3513, process-wide budget
                // amendment) reuses the `reason` key.
                "reason",
                "tier",
                // CacheIntent (ADR-3072 decision 3a) is a new key, for the
                // fetcher cache's per-intent hit families only.
                "intent",
                "kind",
                // DeletedObjectKind (issue #1729) reuses the `kind` key, so the
                // allowlist of distinct keys is unchanged; two variants map to
                // it.
                "kind",
                // CatalogObjectKind (ADR-2707 decision 4) reuses the `kind` key.
                "kind",
                "outcome",
                // AlertHistorySkipReason (ADR-2708 decision D6) reuses the
                // `reason` key.
                "reason",
                "allocator",
                "stat",
                "component",
                "class",
                // CapabilityRejectReason (issue #2314) reuses the `reason` key.
                "reason",
                "carrier",
                "gate",
                "site",
                // WriteGateSite (ADR-1702 decision 11) reuses the `site` key,
                // so two variants map to it.
                "site",
                "worker",
                // MemoryRefusalSite (ADR-2633 section 4) reuses the `site` key.
                "site",
                // FormatFamily (ADR-1746) is the twenty-second key, for the
                // format-floor families.
                "family",
                // HeadRefusalUndrainedReason (issue #2926) reuses the `reason`
                // key.
                "reason",
                // IpcryptVariant (ADR-2993 decision 3) is the twenty-third key,
                // for the IPCrypt values counter only.
                "variant",
                // IpcryptOutcome reuses the `outcome` key.
                "outcome",
                // WorkerRecordRejectReason (ADR-1918 decision 4) reuses
                // the `reason` key.
                "reason",
                // AuthSubjectSource (ADR-3541 decision 3) is the
                // twenty-sixth key.
                "source",
                // AuthSubjectDropReason reuses the `reason` key.
                "reason",
                // FlushPhase (issue #3533) puts the `phase` key in the default
                // build, for the logs flush-phase histogram.
                "phase",
                // StrictAckPhase (issue #3533) reuses the `phase` key.
                "phase",
                // ProvisioningReadCause (issue #3653) is the twenty-seventh
                // key, for the provisioning read-failure counter only.
                "cause",
                // HeadHoldOutcome (ADR-3718) reuses the `outcome` key.
                "outcome",
                // KeyIndexOutcome (ADR-3692 decision 7) reuses the `outcome`
                // key.
                "outcome",
                // CompatFamily (ADR-4233 decision 3) reuses the `family` key.
                "family",
                // CompatRefusalReason reuses the `reason` key.
                "reason",
                // PromqlStage (issue #4819) is the twenty-eighth key, for the
                // PromQL stage histogram only.
                "stage",
                // PromqlOutcome reuses the `outcome` key.
                "outcome",
                // LogsDirectFallbackReason (ADR-5213) reuses the `reason` key.
                "reason",
                // LinesRefusedReason (issue #5223) reuses the `reason` key.
                "reason",
                // PieceMergeRefusal (issue #5304) reuses the `reason` key.
                "reason",
                // CountIndexOutcome (ADR-5255 decision 12) reuses the `reason`
                // key.
                "reason",
                // AckMode (ADR-5479 decision 2) is the twenty-ninth key, for
                // the acknowledgement counter only.
                "ack_mode",
                // IngestModeSource reuses the `source` key.
                "source",
            ],
            "ADR-0044 section 4's allowlist plus ADR-0051 section 6's `reason` (also reused by \
             ADR-0059 section 2's scrub seal-divergence family), ADR-1692 decision 2's `shard` \
             for the per-shard ingest skew family, the `cache` label, #97's `tier` \
             label, ADR-3072 decision 3a's `intent`, ADR-0065 decision 4's `kind` (also \
             reused by issue #1729's deleted-objects \
             family), #532's `outcome`, #1170's `allocator`/`stat`, ADR-1170 decision 4's \
             `component`, ADR-0071's `class` (issue #1722), ADR-0873 decision 2's `carrier`, \
             ADR-1702 decision 11's `gate`/`site`/`worker`, ADR-1746's `family`, ADR-2993's \
             `variant`, issue #3533's `phase`, ADR-3541's `source`, issue #3653's `cause`, \
             issue #4819's `stage`, ADR-5479's `ack_mode`, and issue #1686's `level` reuse by `ScrubLevel`"
        );
        assert_eq!(
            one_of_each.len(),
            64,
            "exactly 64 label variants every build has, 29 distinct keys (sql adds DdlKind, \
             DdlOutcome and DdlPhase; flight-sql adds SliceRejectReason)"
        );
        assert_eq!(
            keys.iter().collect::<HashSet<_>>().len(),
            29,
            "exactly 29 distinct keys"
        );
    }

    /// Every ADR-1702 decision 11 family renders exactly one header, and each
    /// sample carries the figure of the snapshot field it names under exactly
    /// `{mode, gate}` (plus `site`, or `worker` for the runtime busy counter).
    #[test]
    fn cpu_gate_and_runtime_families_render_each_name_once() {
        let gates = crate::cpu_gates::CpuGates::new(crate::config::CpuGatePermits {
            read: 7,
            write: 3,
            ..Default::default()
        });
        let mut snapshot = CpuGatesSnapshot::from_gates(&gates);
        snapshot.read.running = 5;
        snapshot.read.queued = 2;
        snapshot.read.wait_nanos_sum = 1_500_000_000;
        snapshot.read.wait_count = 4;
        snapshot.read.abandoned = 1;
        snapshot.read.sites[0].jobs = 9;
        snapshot.read.sites[0].inline = 6;
        snapshot.write.run_nanos_sum = 250_000_000;
        snapshot.write.run_count = 2;
        snapshot.write.sites[5].jobs = 8;
        snapshot.read.sites[0].handoff_nanos_sum = 3_000_000;
        snapshot.read.sites[0].handoff_count = 3;
        snapshot.write.sites[5].return_nanos_sum = 500_000;
        snapshot.write.sites[5].return_count = 2;
        let runtime = RuntimeSnapshot {
            workers: 2,
            alive_tasks: 11,
            global_queue_depth: 4,
            worker_busy_nanos: Some(vec![500_000_000, 2_000_000_000]),
        };

        let mut body = String::new();
        render_cpu_gate_family(&mut body, Mode::All, &snapshot);
        render_runtime_family(&mut body, Mode::All, &runtime);

        for (family, kind) in [
            ("ravel_cpu_gate_permits", "gauge"),
            ("ravel_cpu_gate_running", "gauge"),
            ("ravel_cpu_gate_queued", "gauge"),
            ("ravel_cpu_gate_wait_seconds", "summary"),
            ("ravel_cpu_gate_run_seconds", "summary"),
            ("ravel_cpu_gate_abandoned_total", "counter"),
            ("ravel_cpu_gate_jobs_total", "counter"),
            ("ravel_cpu_gate_inline_total", "counter"),
            ("ravel_cpu_gate_handoff_seconds", "summary"),
            ("ravel_cpu_gate_return_seconds", "summary"),
            ("ravel_runtime_workers", "gauge"),
            ("ravel_runtime_alive_tasks", "gauge"),
            ("ravel_runtime_global_queue_depth", "gauge"),
            ("ravel_runtime_worker_busy_seconds_total", "counter"),
        ] {
            let header = format!("# TYPE {family} {kind}\n");
            assert_eq!(
                body.matches(&header).count(),
                1,
                "{header:?} must appear exactly once:\n{body}"
            );
        }

        for line in [
            "ravel_cpu_gate_permits{mode=\"all\",gate=\"read\"} 7",
            "ravel_cpu_gate_permits{mode=\"all\",gate=\"write\"} 3",
            "ravel_cpu_gate_running{mode=\"all\",gate=\"read\"} 5",
            "ravel_cpu_gate_running{mode=\"all\",gate=\"write\"} 0",
            "ravel_cpu_gate_queued{mode=\"all\",gate=\"read\"} 2",
            "ravel_cpu_gate_wait_seconds_sum{mode=\"all\",gate=\"read\"} 1.5",
            "ravel_cpu_gate_wait_seconds_count{mode=\"all\",gate=\"read\"} 4",
            "ravel_cpu_gate_run_seconds_sum{mode=\"all\",gate=\"write\"} 0.25",
            "ravel_cpu_gate_run_seconds_count{mode=\"all\",gate=\"write\"} 2",
            "ravel_cpu_gate_abandoned_total{mode=\"all\",gate=\"read\"} 1",
            "ravel_cpu_gate_abandoned_total{mode=\"all\",gate=\"write\"} 0",
            "ravel_cpu_gate_jobs_total{mode=\"all\",gate=\"read\",site=\"catalog_part\"} 9",
            "ravel_cpu_gate_inline_total{mode=\"all\",gate=\"read\",site=\"catalog_part\"} 6",
            "ravel_cpu_gate_jobs_total{mode=\"all\",gate=\"write\",site=\"remote_write_snappy\"} 8",
            "ravel_cpu_gate_inline_total{mode=\"all\",gate=\"write\",site=\"remote_write_snappy\"} 0",
            "ravel_cpu_gate_handoff_seconds_sum{mode=\"all\",gate=\"read\",site=\"catalog_part\"} 0.003",
            "ravel_cpu_gate_handoff_seconds_count{mode=\"all\",gate=\"read\",site=\"catalog_part\"} 3",
            "ravel_cpu_gate_return_seconds_sum{mode=\"all\",gate=\"read\",site=\"catalog_part\"} 0",
            "ravel_cpu_gate_return_seconds_sum{mode=\"all\",gate=\"write\",site=\"remote_write_snappy\"} 0.0005",
            "ravel_cpu_gate_return_seconds_count{mode=\"all\",gate=\"write\",site=\"remote_write_snappy\"} 2",
            "ravel_runtime_workers{mode=\"all\"} 2",
            "ravel_runtime_alive_tasks{mode=\"all\"} 11",
            "ravel_runtime_global_queue_depth{mode=\"all\"} 4",
            "ravel_runtime_worker_busy_seconds_total{mode=\"all\",worker=\"0\"} 0.5",
            "ravel_runtime_worker_busy_seconds_total{mode=\"all\",worker=\"1\"} 2",
        ] {
            assert_eq!(
                body.lines().filter(|rendered| *rendered == line).count(),
                1,
                "{line:?} must render exactly once:\n{body}"
            );
        }

        use ravel_cpu_gate::GateSite;
        let sites = ravel_cpu_gate::ReadSite::ALL.len() + ravel_cpu_gate::WriteSite::ALL.len();
        for family in [
            "ravel_cpu_gate_jobs_total{",
            "ravel_cpu_gate_inline_total{",
            "ravel_cpu_gate_handoff_seconds_sum{",
            "ravel_cpu_gate_handoff_seconds_count{",
            "ravel_cpu_gate_return_seconds_sum{",
            "ravel_cpu_gate_return_seconds_count{",
        ] {
            assert_eq!(
                body.lines().filter(|line| line.starts_with(family)).count(),
                sites,
                "{family} renders one sample per site of each gate's closed set"
            );
        }
        for family in [
            "ravel_cpu_gate_permits{",
            "ravel_cpu_gate_wait_seconds_sum{",
            "ravel_cpu_gate_run_seconds_count{",
        ] {
            assert_eq!(
                body.lines().filter(|line| line.starts_with(family)).count(),
                2,
                "{family} renders one sample per gate"
            );
        }
    }

    /// The memory gate families carry the budget's gate figures and refusal
    /// counters and the sampler's stats, and all four gauges read 0 on a
    /// budget whose gate was never set.
    #[test]
    fn memory_gate_families_render_the_budget_and_sampler_figures() {
        let samples = |body: &str| -> Vec<String> {
            body.lines()
                .filter(|line| line.starts_with("ravel_memory_"))
                .map(str::to_string)
                .collect()
        };

        let off = ravel_memory::MemoryBudget::new(1_000);
        let mut body = String::new();
        render_memory_gate_family(
            &mut body,
            Mode::Query,
            &off,
            &crate::memory_gate::MemoryGateStatsSnapshot::default(),
        );
        assert!(off.gate_open());
        let off_samples = samples(&body);
        for gauge in [
            "ravel_memory_gate_available_bytes",
            "ravel_memory_gate_available_floor_bytes",
            "ravel_memory_gate_purge_floor_bytes",
            "ravel_memory_gate_resident_bytes",
        ] {
            assert!(
                off_samples.contains(&format!("{gauge}{{mode=\"query\"}} 0")),
                "{body}"
            );
        }

        let budget = ravel_memory::MemoryBudget::new(1_000);
        assert!(budget.try_reserve(600).is_ok());
        assert!(budget.try_reserve(600).is_err());
        budget.set_host_memory_gate(false, 700, 800);
        assert!(budget.try_reserve(1).is_err());
        assert!(budget.try_reserve(1).is_err());
        let mut purge_buckets = [0; crate::memory_gate::PURGE_BUCKET_COUNT];
        purge_buckets[0] = 1;
        purge_buckets[3] = 2;
        let stats = crate::memory_gate::MemoryGateStatsSnapshot {
            samples: 5,
            samples_below_floor: 4,
            epoch_refresh_nanos: 1_500_000_000,
            purges: 3,
            purge_nanos: 2_000_000,
            purge_buckets,
            resident_bytes: 900,
            purge_floor_bytes: 1_600,
        };
        let mut body = String::new();
        render_memory_gate_family(&mut body, Mode::Query, &budget, &stats);

        for (name, kind, mentions) in [
            (
                "ravel_memory_gate_available_bytes",
                "gauge",
                "the smaller of MemAvailable and the limit minus its usage plus its inactive \
                 file cache",
            ),
            (
                "ravel_memory_gate_available_floor_bytes",
                "gauge",
                "close floor (--memory-gate-min-available-bytes)",
            ),
            (
                "ravel_memory_gate_purge_floor_bytes",
                "gauge",
                "purge floor (--memory-gate-purge-available-bytes)",
            ),
            (
                "ravel_memory_gate_resident_bytes",
                "gauge",
                "jemalloc stats.resident",
            ),
            (
                "ravel_memory_gate_purges_total",
                "counter",
                "at most one per --memory-gate-purge-min-interval-ms",
            ),
            (
                "ravel_memory_gate_samples_total",
                "counter",
                "samples that read host available memory",
            ),
            (
                "ravel_memory_gate_samples_below_floor_total",
                "counter",
                "whether or not the sample closed the gate",
            ),
            (
                "ravel_memory_gate_epoch_refresh_seconds_total",
                "counter",
                "reading host available memory, refreshing the jemalloc stats epoch",
            ),
            (
                "ravel_memory_gate_purge_seconds",
                "histogram",
                "Wall time of each forced jemalloc purge",
            ),
            (
                "ravel_memory_gate_refusals_total",
                "counter",
                "closed on host available memory, by check site",
            ),
            (
                "ravel_memory_budget_refusals_total",
                "counter",
                "ledger was full, by check site",
            ),
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {name} {kind}\n")).count(),
                1,
                "{body}"
            );
            // One HELP line per family, naming what the family measures, and
            // directly above its TYPE line.
            let help_prefix = format!("# HELP {name} ");
            let help_lines: Vec<&str> = body
                .lines()
                .filter_map(|line| line.strip_prefix(&help_prefix))
                .collect();
            assert_eq!(help_lines.len(), 1, "{name} HELP in {body}");
            assert!(
                help_lines[0].contains(mentions),
                "{name} HELP {:?} does not mention {mentions:?}",
                help_lines[0]
            );
            assert!(
                body.contains(&format!(
                    "{help_prefix}{}\n# TYPE {name} {kind}\n",
                    help_lines[0]
                )),
                "{name} HELP is not directly above its TYPE line in {body}"
            );
        }
        let expected = [
            "ravel_memory_gate_available_bytes{mode=\"query\"} 700",
            "ravel_memory_gate_available_floor_bytes{mode=\"query\"} 800",
            "ravel_memory_gate_purge_floor_bytes{mode=\"query\"} 1600",
            "ravel_memory_gate_resident_bytes{mode=\"query\"} 900",
            "ravel_memory_gate_purges_total{mode=\"query\"} 3",
            "ravel_memory_gate_samples_total{mode=\"query\"} 5",
            "ravel_memory_gate_samples_below_floor_total{mode=\"query\"} 4",
            "ravel_memory_gate_epoch_refresh_seconds_total{mode=\"query\"} 1.5",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.0001\"} 1",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.00025\"} 1",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.0005\"} 1",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.001\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.0025\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.005\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.01\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.025\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.05\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.1\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"0.25\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"1\"} 3",
            "ravel_memory_gate_purge_seconds_bucket{mode=\"query\",le=\"+Inf\"} 3",
            "ravel_memory_gate_purge_seconds_sum{mode=\"query\"} 0.002",
            "ravel_memory_gate_purge_seconds_count{mode=\"query\"} 3",
            "ravel_memory_gate_refusals_total{mode=\"query\",site=\"admission\"} 0",
            "ravel_memory_gate_refusals_total{mode=\"query\",site=\"reserve\"} 2",
            "ravel_memory_gate_refusals_total{mode=\"query\",site=\"grow\"} 0",
            "ravel_memory_budget_refusals_total{mode=\"query\",site=\"reserve\"} 1",
            "ravel_memory_budget_refusals_total{mode=\"query\",site=\"grow\"} 0",
        ];
        assert_eq!(samples(&body), expected, "{body}");
    }

    /// `ravel_health_heartbeat_age_seconds` reads the heartbeat's injected
    /// clock: it grows while the clock advances with no beat, and a beat
    /// resets it to zero.
    #[test]
    fn heartbeat_age_gauge_grows_while_the_heartbeat_is_stopped() {
        use std::sync::atomic::{AtomicI64, Ordering};

        struct StepClock(AtomicI64);
        impl ravel_ingest::Clock for StepClock {
            fn now_ns(&self) -> i64 {
                self.0.load(Ordering::SeqCst)
            }
        }

        let clock = Arc::new(StepClock(AtomicI64::new(1_800_000_000_000_000_000)));
        let heartbeat = crate::health_listener::Heartbeat::new(clock.clone());
        let render = || {
            let mut body = String::new();
            render_heartbeat_age_family(&mut body, Mode::Query, heartbeat.age());
            body
        };
        let sample = |body: &str| {
            let lines: Vec<&str> = body
                .lines()
                .filter(|line| line.starts_with("ravel_health_heartbeat_age_seconds{"))
                .collect();
            assert_eq!(lines.len(), 1, "one sample:\n{body}");
            lines[0].to_string()
        };

        let body = render();
        assert_eq!(
            body.matches("# TYPE ravel_health_heartbeat_age_seconds gauge\n")
                .count(),
            1,
            "{body}"
        );
        assert_eq!(
            sample(&body),
            "ravel_health_heartbeat_age_seconds{mode=\"query\"} 0"
        );

        clock.0.fetch_add(2_500_000_000, Ordering::SeqCst);
        assert_eq!(
            sample(&render()),
            "ravel_health_heartbeat_age_seconds{mode=\"query\"} 2.5"
        );
        clock.0.fetch_add(60_000_000_000, Ordering::SeqCst);
        assert_eq!(
            sample(&render()),
            "ravel_health_heartbeat_age_seconds{mode=\"query\"} 62.5",
            "the age keeps growing while nothing beats"
        );

        heartbeat.beat();
        assert_eq!(
            sample(&render()),
            "ravel_health_heartbeat_age_seconds{mode=\"query\"} 0"
        );
    }

    /// The POSTINGS family renders one sample per metric for the
    /// log pipeline, each carrying exactly the labels the ADR-0044 allowlist
    /// permits for it: `{mode, signal}` and nothing else. The label *set* is
    /// asserted, not just the values, so a future stray label (a field name,
    /// say) fails here loudly rather than silently unbounding `/metrics`
    /// cardinality. Metrics and spans build no POSTINGS, so they render no
    /// sample in this family.
    #[test]
    fn postings_family_carries_only_allowlisted_labels() {
        let ingest = vec![
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                postings_objects: 3,
                postings_bytes_total: 900,
                postings_indexed_fields_total: 6,
                postings_distinct_values_total: 42,
                postings_capped_fields_total: 1,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        let body = render(
            Mode::Gateway,
            &populated_store_snapshot(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let postings_lines: Vec<&str> = body
            .lines()
            .filter(|l| l.starts_with("ravel_logs_postings_"))
            .collect();
        // Five metrics, one sample each (only the log pipeline has postings).
        assert_eq!(
            postings_lines.len(),
            5,
            "one sample per postings metric, log pipeline only:\n{body}"
        );

        for line in &postings_lines {
            let labels = line
                .split_once('{')
                .and_then(|(_, rest)| rest.split_once('}'))
                .map(|(inner, _)| inner)
                .expect("sample carries a label block");
            let keys: HashSet<&str> = labels
                .split(',')
                .map(|kv| kv.split_once('=').expect("label is key=value").0)
                .collect();
            assert_eq!(
                keys,
                HashSet::from(["mode", "signal"]),
                "postings sample must carry only {{mode, signal}}: {line}"
            );
            // And the sample is the logs signal, not metrics or spans.
            assert!(
                line.contains("signal=\"logs\""),
                "postings is a log-only family: {line}"
            );
        }
    }

    /// Issue #5304: the three log piece merge families render from the log
    /// snapshot with their HELP and TYPE lines, `{mode, signal}` on the two
    /// merge counters and `reason` besides on the refusals, all four reasons
    /// rendered, zeros included. Metrics and spans merge no pieces and render
    /// no sample.
    #[test]
    fn log_piece_merge_families_render_from_the_log_snapshot() {
        let ingest = vec![
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                piece_merges: ravel_ingest::PieceMergesSnapshot {
                    merges: 3,
                    inputs: 27,
                    refused_dictionary: 0,
                    refused_two_blobs: 0,
                    refused_directory_bytes: 2,
                    refused_copy_cost: 5,
                },
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        let body = render(
            Mode::Gateway,
            &populated_store_snapshot(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let family = |name: &str| -> Vec<&str> {
            body.lines()
                .filter(|l| {
                    l.starts_with(&format!("{name}{{"))
                        || l.starts_with(&format!("# HELP {name} "))
                        || l.starts_with(&format!("# TYPE {name} "))
                })
                .collect()
        };
        let help = |name: &str| -> String {
            family(name)
                .iter()
                .find(|l| l.starts_with("# HELP "))
                .map(|l| (*l).to_string())
                .expect("a HELP line")
        };
        assert_eq!(
            family("ravel_ingest_log_piece_merges_total"),
            vec![
                help("ravel_ingest_log_piece_merges_total").as_str(),
                "# TYPE ravel_ingest_log_piece_merges_total counter",
                "ravel_ingest_log_piece_merges_total{mode=\"gateway\",signal=\"logs\"} 3",
            ]
        );
        assert_eq!(
            family("ravel_ingest_log_piece_merge_inputs_total"),
            vec![
                help("ravel_ingest_log_piece_merge_inputs_total").as_str(),
                "# TYPE ravel_ingest_log_piece_merge_inputs_total counter",
                "ravel_ingest_log_piece_merge_inputs_total{mode=\"gateway\",signal=\"logs\"} 27",
            ]
        );
        assert_eq!(
            family("ravel_ingest_log_piece_merges_refused_total"),
            vec![
                help("ravel_ingest_log_piece_merges_refused_total").as_str(),
                "# TYPE ravel_ingest_log_piece_merges_refused_total counter",
                "ravel_ingest_log_piece_merges_refused_total{mode=\"gateway\",signal=\"logs\",reason=\"dictionary\"} 0",
                "ravel_ingest_log_piece_merges_refused_total{mode=\"gateway\",signal=\"logs\",reason=\"two_blobs\"} 0",
                "ravel_ingest_log_piece_merges_refused_total{mode=\"gateway\",signal=\"logs\",reason=\"directory_bytes\"} 2",
                "ravel_ingest_log_piece_merges_refused_total{mode=\"gateway\",signal=\"logs\",reason=\"copy_cost\"} 5",
            ]
        );
        for name in [
            "ravel_ingest_log_piece_merges_total",
            "ravel_ingest_log_piece_merge_inputs_total",
            "ravel_ingest_log_piece_merges_refused_total",
        ] {
            assert_eq!(
                family(name).len() - 2,
                body.matches(&format!("\n{name}{{")).count()
            );
        }
        assert!(
            help("ravel_ingest_log_piece_merges_refused_total")
                .contains("A run that never reaches a mark is not counted"),
        );
        for name in [
            "ravel_ingest_log_piece_merges_total",
            "ravel_ingest_log_piece_merges_refused_total",
        ] {
            assert!(
                help(name).contains(
                    "Only runs of submitted pieces are counted: pieces handed back between \
                     shards form runs of their own, which merge but are not counted."
                ),
                "{name}"
            );
        }
    }

    /// The dynamic-column budget family (ADR-0100 decision 1) renders its three
    /// samples, each labelled with exactly `{mode, signal="logs"}`.
    ///
    /// A sibling of `postings_family_carries_only_allowlisted_labels` rather
    /// than an addition to it: that test filters the `ravel_logs_postings_`
    /// prefix and asserts an exact sample count, so these three names fall
    /// outside its net entirely. Without this, a stray per-attribute-name label
    /// on the budget family would violate the ADR-0044 allowlist with no test
    /// failing.
    #[test]
    fn dynamic_columns_family_carries_only_allowlisted_labels() {
        let ingest = vec![
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                dynamic_columns_used_total: 13,
                dynamic_columns_overflowed_total: 5,
                dynamic_columns_used_max: 8,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        let body = render(
            Mode::Gateway,
            &populated_store_snapshot(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let lines: Vec<&str> = body
            .lines()
            .filter(|l| l.starts_with("ravel_logs_dynamic_columns_"))
            .collect();
        // Three metrics, one sample each: only the log pipeline carries them.
        assert_eq!(
            lines.len(),
            3,
            "one sample per dynamic-column metric, log pipeline only:\n{body}"
        );

        for line in &lines {
            let labels = line
                .split_once('{')
                .and_then(|(_, rest)| rest.split_once('}'))
                .map(|(inner, _)| inner)
                .expect("sample carries a label block");
            let keys: HashSet<&str> = labels
                .split(',')
                .map(|kv| kv.split_once('=').expect("label is key=value").0)
                .collect();
            assert_eq!(
                keys,
                HashSet::from(["mode", "signal"]),
                "a dynamic-column sample must carry only {{mode, signal}}, never an \
                 attribute key (ADR-0044): {line}"
            );
            assert!(
                line.contains("signal=\"logs\""),
                "the dynamic-column budget is a log-only family: {line}"
            );
        }
    }

    /// The key-index router family renders one header per family, a parts
    /// sample for every routed signal and every one of the seven outcomes, and a
    /// leaf-GET sample per routed signal, each carrying its own figure.
    #[test]
    fn key_index_route_family_renders_every_signal_and_outcome() {
        use ravel_query::key_index_route::KeyIndexPartOutcome;
        let signals = ravel_query::key_index_route::key_index_routed_signals();
        let mut figure = 0;
        let totals = KeyIndexRouteTotals {
            parts: signals
                .iter()
                .flat_map(|signal| KeyIndexPartOutcome::ALL.map(|outcome| (*signal, outcome)))
                .map(|(signal, outcome)| {
                    figure += 1;
                    (signal, outcome, figure)
                })
                .collect(),
            leaf_gets: signals.iter().map(|signal| (*signal, 900)).collect(),
        };
        let mut out = String::new();
        render_key_index_route_family(&mut out, Mode::Query, &totals);
        for (name, kind) in [
            ("ravel_query_key_index_parts_total", "counter"),
            ("ravel_query_key_index_leaf_gets_total", "counter"),
        ] {
            assert_eq!(
                out.matches(&format!("# TYPE {name} {kind}\n")).count(),
                1,
                "{out}"
            );
        }
        assert_eq!(totals.parts.len(), 21, "three signals by seven outcomes");
        for (signal, outcome, parts) in &totals.parts {
            let line = format!(
                "ravel_query_key_index_parts_total{{mode=\"query\",signal=\"{}\",outcome=\"{}\"}} {parts}\n",
                Label::Signal(*signal).value(),
                outcome.as_str(),
            );
            assert_eq!(out.matches(&line).count(), 1, "{line} in:\n{out}");
        }
        for signal in ["spans", "logs", "metrics"] {
            let line = format!(
                "ravel_query_key_index_leaf_gets_total{{mode=\"query\",signal=\"{signal}\"}} 900\n"
            );
            assert_eq!(out.matches(&line).count(), 1, "{line} in:\n{out}");
        }
        assert_eq!(
            out.lines().filter(|l| !l.starts_with('#')).count(),
            24,
            "{out}"
        );
    }

    /// The prune-selectivity family renders its three counters,
    /// each labelled with exactly `{mode, signal="logs"}` and nothing more.
    /// Rendered directly rather than through the process-global so the values
    /// are deterministic and do not race another test's queries.
    #[test]
    fn prune_selectivity_family_carries_only_allowlisted_labels() {
        let mut out = String::new();
        // total=100, survived=12, pruned=88.
        render_query_postings_family(&mut out, Mode::Query, (100, 12, 88));

        let sample_lines: Vec<&str> = out
            .lines()
            .filter(|l| l.starts_with("ravel_logs_prune_"))
            .collect();
        assert_eq!(
            sample_lines.len(),
            3,
            "three counters, one sample each:\n{out}"
        );

        for line in &sample_lines {
            let labels = line
                .split_once('{')
                .and_then(|(_, rest)| rest.split_once('}'))
                .map(|(inner, _)| inner)
                .expect("sample carries a label block");
            let keys: HashSet<&str> = labels
                .split(',')
                .map(|kv| kv.split_once('=').expect("label is key=value").0)
                .collect();
            assert_eq!(
                keys,
                HashSet::from(["mode", "signal"]),
                "prune sample must carry only {{mode, signal}}: {line}"
            );
            assert!(line.contains("signal=\"logs\""), "logs-only family: {line}");
        }
        // The survived (numerator) and total (denominator) both render, so a
        // scraper can form the ratio.
        assert!(out.contains("ravel_logs_prune_blocks_total{mode=\"query\",signal=\"logs\"} 100"));
        assert!(
            out.contains(
                "ravel_logs_prune_blocks_survived_total{mode=\"query\",signal=\"logs\"} 12"
            )
        );
    }

    /// Every non-comment line is `name{labels} value`, every `# TYPE`
    /// precedes its samples, and histogram buckets are non-decreasing with
    /// the last bucket equal to `_count`.
    #[test]
    fn exposition_output_parses_as_valid_text() {
        let store = populated_store_snapshot();
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                flushes_by_size: 1,
                buffered_points_total: 10,
                series_id_collisions: 1,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                flushes_by_age: 2,
                buffered_records_total: 20,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                flushes_manual: 3,
                buffered_spans_total: 30,
                ..Default::default()
            }),
        ];
        let catalog = CatalogCountersSnapshot {
            interlock_violations: 1,
            compaction_input_set_conflicts: 2,
            isolation_breaches: 3,
            ..Default::default()
        };
        let body = render(
            Mode::Gateway,
            &store,
            &ingest,
            &catalog,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let mut declared_types: HashSet<String> = HashSet::new();
        let mut bucket_state: std::collections::HashMap<String, (Vec<u64>, u64)> =
            std::collections::HashMap::new();
        let mut count_state: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();

        for line in body.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let name = rest
                    .split_whitespace()
                    .next()
                    .expect("TYPE line names a metric");
                declared_types.insert(name.to_string());
                continue;
            }
            if line.starts_with('#') {
                continue;
            }
            if line.is_empty() {
                continue;
            }

            let (head, value) = line.rsplit_once(' ').expect("sample has a value token");
            value.parse::<f64>().expect("value token is numeric");

            let (name, labels) = match head.find('{') {
                Some(brace) => {
                    assert!(head.ends_with('}'), "unterminated label block: {line}");
                    (&head[..brace], Some(&head[brace + 1..head.len() - 1]))
                }
                None => (head, None),
            };
            assert!(!name.is_empty(), "sample line has no metric name: {line}");

            let base_name = name
                .strip_suffix("_bucket")
                .or_else(|| name.strip_suffix("_sum"))
                .or_else(|| name.strip_suffix("_count"))
                .unwrap_or(name);
            assert!(
                declared_types.contains(base_name) || declared_types.contains(name),
                "sample {name} rendered before its # TYPE line"
            );

            let mut le = None;
            // The series key for a histogram is its label set with `le`
            // removed, so every bucket of one series lands in one entry. It is
            // built from the parsed pairs, never by string-replacing a Debug
            // rendering of them: an earlier version did that, never matched,
            // gave every bucket its own entry, and made the non-decreasing
            // assertion below unreachable.
            let mut series_key_pairs: Vec<&str> = Vec::new();
            if let Some(labels) = labels {
                assert!(!labels.is_empty(), "empty label block: {line}");
                for pair in labels.split(',') {
                    let (key, quoted) = pair.split_once('=').expect("label is key=value");
                    assert!(!key.is_empty(), "empty label key: {line}");
                    if key != "le" {
                        series_key_pairs.push(pair);
                    }
                    assert!(
                        quoted.starts_with('"') && quoted.ends_with('"') && quoted.len() >= 2,
                        "label value not quoted: {line}"
                    );
                    if key == "le" {
                        le = Some(quoted[1..quoted.len() - 1].to_string());
                    }
                }
            }

            if name.ends_with("_bucket") {
                let le = le.expect("a _bucket sample carries le");
                let entry = bucket_state
                    .entry(format!("{name}{{{}}}", series_key_pairs.join(",")))
                    .or_insert_with(|| (Vec::new(), 0));
                let value: u64 = value.parse().expect("bucket value is an integer");
                if let Some(last) = entry.0.last() {
                    assert!(
                        value >= *last,
                        "histogram buckets must be non-decreasing: {line}"
                    );
                }
                entry.0.push(value);
                if le == "+Inf" {
                    entry.1 = value;
                }
            }

            if name.ends_with("_count") {
                let key = format!(
                    "{}_bucket{{{}}}",
                    name.trim_end_matches("_count"),
                    series_key_pairs.join(",")
                );
                count_state.insert(key, value.parse::<u64>().expect("count is an integer"));
            }
        }

        assert!(
            declared_types.contains("ravel_store_latency_seconds"),
            "histogram TYPE line missing"
        );

        // Every histogram series must have been seen, and its `+Inf` bucket
        // must equal its `_count`. Prometheus requires this, and reading
        // `_count` from a different field than the bucket array is how it
        // gets violated under a concurrent scrape.
        assert!(
            !bucket_state.is_empty(),
            "no histogram series parsed; the series key is wrong and every \
             assertion below it is unreachable"
        );
        for (series, (values, inf)) in &bucket_state {
            assert!(
                values.len() > 1,
                "series {series} has {} bucket(s): the series key is not \
                 grouping buckets, so the non-decreasing check is vacuous",
                values.len()
            );
            let count = count_state
                .get(series)
                .unwrap_or_else(|| panic!("no _count sample for histogram series {series}"));
            assert_eq!(
                *inf, *count,
                "+Inf bucket must equal _count for series {series}"
            );
        }
    }

    /// The four metric metadata sink counters (ADR-0085 decision 1) render
    /// for the metrics pipeline, carrying the driven values, and render
    /// nothing for logs/spans pipelines -- `metadata_sink` is a
    /// metrics-only concept, the same structural-absence convention
    /// `collisions` and `postings` use, checked here so a future edit
    /// cannot silently stop exporting them the way this family started out
    /// (ADR-0085's own doc comments claimed "Exported as ..." for a build
    /// that rendered nothing).
    #[test]
    fn metadata_sink_counters_render_for_metrics_only() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                metadata_flush_gets_total: 7,
                metadata_flush_puts_total: 3,
                metadata_flush_dropped_total: 1,
                metadata_entries_dropped_total: 42,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(body.contains(
            "ravel_ingest_metadata_flush_gets_total{mode=\"gateway\",signal=\"metrics\"} 7"
        ));
        assert!(body.contains(
            "ravel_ingest_metadata_flush_puts_total{mode=\"gateway\",signal=\"metrics\"} 3"
        ));
        assert!(body.contains(
            "ravel_ingest_metadata_flush_dropped_total{mode=\"gateway\",signal=\"metrics\"} 1"
        ));
        assert!(body.contains(
            "ravel_ingest_metadata_entries_dropped_total{mode=\"gateway\",signal=\"metrics\"} 42"
        ));
        assert!(
            !body.contains(
                "ravel_ingest_metadata_flush_gets_total{mode=\"gateway\",signal=\"logs\""
            ),
            "logs pipeline must render no metadata_sink sample"
        );
        assert!(
            !body.contains(
                "ravel_ingest_metadata_flush_gets_total{mode=\"gateway\",signal=\"spans\""
            ),
            "spans pipeline must render no metadata_sink sample"
        );
    }

    /// `shards_condemned` renders one sample per signal (metrics, logs, spans)
    /// with each pipeline's own driven value (issue #1299). The distinct counts
    /// catch cross-pipeline miswiring: a `from_log_metrics` that read the span
    /// snapshot's field, or a render that labelled all three the same, would
    /// fail here. A family that stopped rendering for any signal would silently disarm the
    /// `shards_condemned > 0` alert docs/guides/observability.md tells operators
    /// to set.
    #[test]
    fn shards_condemned_counters_render_for_every_signal() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                shards_condemned: 2,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                shards_condemned: 1,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                shards_condemned: 3,
                ..Default::default()
            }),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains(
                "ravel_ingest_shards_condemned_total{mode=\"gateway\",signal=\"metrics\"} 2"
            ),
            "the metrics pipeline must render its driven condemned count"
        );
        assert!(
            body.contains(
                "ravel_ingest_shards_condemned_total{mode=\"gateway\",signal=\"logs\"} 1"
            ),
            "the logs pipeline must render its driven condemned count"
        );
        assert!(
            body.contains(
                "ravel_ingest_shards_condemned_total{mode=\"gateway\",signal=\"spans\"} 3"
            ),
            "the spans pipeline must render its driven condemned count"
        );
    }

    /// Issue #2600: each pipeline's hand-back count renders split by reason,
    /// each series read from its own snapshot field, and the in-place
    /// mismatch writes render as their own family. Every figure is distinct,
    /// so a series reading another field, another signal's snapshot, or the
    /// unsplit total fails here.
    ///
    /// Prove-the-test: in `rerouted_flushes_for`, render
    /// `pipeline.rerouted_flushes.saturating_sub(pipeline.rerouted_flushes_generation_mismatch)`
    /// for `RetiredIndex` and the metrics `retired_index` sample reads 4
    /// against the expected 1; delete the
    /// `ravel_ingest_generation_mismatch_in_place_writes_total` `write_sample`
    /// and its sample list is empty against the expected three lines.
    #[test]
    fn hand_back_reason_and_in_place_writes_render_exact_samples() {
        // The retired-index figures are deliberately NOT the total less the
        // mismatch figure (1 vs 7 - 3, 10 vs 16 - 5, 12 vs 29 - 9): the
        // snapshot fields are independent counters, and a renderer that
        // derives one series by subtraction fails on every signal.
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                rerouted_flushes: 7,
                rerouted_flushes_retired_index: 1,
                rerouted_flushes_generation_mismatch: 3,
                hand_back_failures: 13,
                generation_mismatch_written_in_place: 2,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                rerouted_flushes: 16,
                rerouted_flushes_retired_index: 10,
                rerouted_flushes_generation_mismatch: 5,
                hand_back_failures: 17,
                generation_mismatch_written_in_place: 6,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                rerouted_flushes: 29,
                rerouted_flushes_retired_index: 12,
                rerouted_flushes_generation_mismatch: 9,
                hand_back_failures: 19,
                generation_mismatch_written_in_place: 8,
                ..Default::default()
            }),
        ];
        let mut body = String::new();
        render_ingest_family(&mut body, Mode::Gateway, &ingest);

        assert_eq!(
            family_samples(&body, "ravel_ingest_rerouted_flushes_total"),
            vec![
                "ravel_ingest_rerouted_flushes_total{mode=\"gateway\",signal=\"metrics\",reason=\"retired_index\"} 1",
                "ravel_ingest_rerouted_flushes_total{mode=\"gateway\",signal=\"metrics\",reason=\"generation_mismatch\"} 3",
                "ravel_ingest_rerouted_flushes_total{mode=\"gateway\",signal=\"logs\",reason=\"retired_index\"} 10",
                "ravel_ingest_rerouted_flushes_total{mode=\"gateway\",signal=\"logs\",reason=\"generation_mismatch\"} 5",
                "ravel_ingest_rerouted_flushes_total{mode=\"gateway\",signal=\"spans\",reason=\"retired_index\"} 12",
                "ravel_ingest_rerouted_flushes_total{mode=\"gateway\",signal=\"spans\",reason=\"generation_mismatch\"} 9",
            ],
            "{body}"
        );
        assert_eq!(
            family_samples(
                &body,
                "ravel_ingest_generation_mismatch_in_place_writes_total"
            ),
            vec![
                "ravel_ingest_generation_mismatch_in_place_writes_total{mode=\"gateway\",signal=\"metrics\"} 2",
                "ravel_ingest_generation_mismatch_in_place_writes_total{mode=\"gateway\",signal=\"logs\"} 6",
                "ravel_ingest_generation_mismatch_in_place_writes_total{mode=\"gateway\",signal=\"spans\"} 8",
            ],
            "{body}"
        );
        assert_eq!(
            family_samples(&body, "ravel_ingest_hand_back_failures_total"),
            vec![
                "ravel_ingest_hand_back_failures_total{mode=\"gateway\",signal=\"metrics\"} 13",
                "ravel_ingest_hand_back_failures_total{mode=\"gateway\",signal=\"logs\"} 17",
                "ravel_ingest_hand_back_failures_total{mode=\"gateway\",signal=\"spans\"} 19",
            ],
            "the hand-back failures family keeps its labels and values"
        );
        for family in [
            "ravel_ingest_rerouted_flushes_total",
            "ravel_ingest_generation_mismatch_in_place_writes_total",
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {family} counter\n")).count(),
                1,
                "{family} is declared once, as a counter"
            );
        }
    }

    /// Every series issue #2600 adds renders, at `0`, before anything was
    /// handed back, in each mode the renderer is handed pipelines for, so an
    /// `increase()` alert on either has a series to evaluate from the first
    /// scrape. Which modes build ingest pipelines at all is pinned by
    /// `tests/metrics_endpoint.rs`.
    #[test]
    fn hand_back_reason_and_in_place_series_render_from_zero() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        for (mode, mode_label) in [
            (Mode::All, "all"),
            (Mode::Gateway, "gateway"),
            (Mode::Query, "query"),
            (Mode::Maintain, "maintain"),
        ] {
            let mut body = String::new();
            render_ingest_family(&mut body, mode, &ingest);
            let mut expected_rerouted = Vec::new();
            let mut expected_in_place = Vec::new();
            for signal in ["metrics", "logs", "spans"] {
                for reason in ["retired_index", "generation_mismatch"] {
                    expected_rerouted.push(format!(
                        "ravel_ingest_rerouted_flushes_total{{mode=\"{mode_label}\",signal=\"{signal}\",reason=\"{reason}\"}} 0"
                    ));
                }
                expected_in_place.push(format!(
                    "ravel_ingest_generation_mismatch_in_place_writes_total{{mode=\"{mode_label}\",signal=\"{signal}\"}} 0"
                ));
            }
            assert_eq!(
                family_samples(&body, "ravel_ingest_rerouted_flushes_total"),
                expected_rerouted,
                "{mode:?}"
            );
            assert_eq!(
                family_samples(
                    &body,
                    "ravel_ingest_generation_mismatch_in_place_writes_total"
                ),
                expected_in_place,
                "{mode:?}"
            );
        }
    }

    /// The idempotency lookup-failure and probe-GET counters each render one
    /// sample per marker signal the process ingests, and none for metrics,
    /// which takes no key. Values are process-global, so this pins the shape,
    /// not the count; the logs and traces ingest tests pin the failure count
    /// and `ravel-ingest`'s idempotency tests pin the probe count.
    #[test]
    fn idempotency_lookup_failures_render_for_logs_and_spans_only() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        let mut body = String::new();
        render_idempotency_lookup_family(&mut body, Mode::Gateway, &ingest);

        for name in [
            "ravel_ingest_idempotency_lookup_failures_total",
            "ravel_ingest_idempotency_probe_gets_total",
            "ravel_ingest_idempotency_newer_marker_refusals_total",
        ] {
            assert_eq!(body.matches(&format!("# TYPE {name} counter")).count(), 1);
            for signal in ["logs", "spans"] {
                let sample = format!("{name}{{mode=\"gateway\",signal=\"{signal}\"}} ");
                assert_eq!(body.matches(&sample).count(), 1, "{signal}:\n{body}");
            }
        }
        assert!(
            body.contains(
                "# HELP ravel_ingest_idempotency_probe_gets_total Idempotency marker probe GETs"
            ),
            "{body}"
        );
        assert!(!body.contains("signal=\"metrics\""), "{body}");

        let mut metrics_only = String::new();
        render_idempotency_lookup_family(&mut metrics_only, Mode::Gateway, &ingest[..1]);
        assert_eq!(metrics_only, "");
    }

    /// The two exemplar counters render one sample each, with the family's
    /// `{mode, signal}` labels and the driven values. Built by setting
    /// `exemplars` directly, so this test pins the rendering alone; the
    /// conversion from the ingest crate's snapshot is pinned by
    /// `exemplar_counters_survive_conversion_from_ingest_snapshot` below.
    #[test]
    fn exemplar_counters_render_under_the_ingest_family() {
        let mut pipeline = IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot::default());
        pipeline.exemplars = Some(ExemplarCounters {
            written_total: 7,
            dropped_total: 3,
        });
        let ingest = vec![
            pipeline,
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let written = "ravel_ingest_exemplars_written_total{mode=\"gateway\",signal=\"metrics\"} 7";
        let dropped = "ravel_ingest_exemplars_dropped_total{mode=\"gateway\",signal=\"metrics\"} 3";
        assert_eq!(
            body.matches(written).count(),
            1,
            "written counter must render exactly once:\n{body}"
        );
        assert_eq!(
            body.matches(dropped).count(),
            1,
            "dropped counter must render exactly once:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_ingest_exemplars_written_total counter"),
            "written counter must carry a TYPE line:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_ingest_exemplars_dropped_total counter"),
            "dropped counter must carry a TYPE line:\n{body}"
        );
        assert!(
            !body.contains("ravel_ingest_exemplars_written_total{mode=\"gateway\",signal=\"logs\""),
            "logs pipeline must render no exemplar sample:\n{body}"
        );
        assert!(
            !body
                .contains("ravel_ingest_exemplars_dropped_total{mode=\"gateway\",signal=\"spans\""),
            "spans pipeline must render no exemplar sample:\n{body}"
        );
    }

    /// The values travel from the ingest crate's counters to the rendered
    /// text: a constructor that leaves `exemplars` at zero (or `None`) while
    /// the source snapshot carries them fails here, not in the render test
    /// above.
    #[test]
    fn exemplar_counters_survive_conversion_from_ingest_snapshot() {
        let ingest = vec![IngestPipelineSnapshot::from_metrics(
            IngestMetricsSnapshot {
                exemplars_written_total: 7,
                exemplars_dropped_total: 3,
                ..Default::default()
            },
        )];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains(
                "ravel_ingest_exemplars_written_total{mode=\"gateway\",signal=\"metrics\"} 7"
            ),
            "conversion must carry the written count, not zero:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_exemplars_dropped_total{mode=\"gateway\",signal=\"metrics\"} 3"
            ),
            "conversion must carry the dropped count, not zero:\n{body}"
        );
    }

    /// The three remaining flush figures render one sample each with the
    /// family's `{mode, signal}` labels and the right TYPE. `grace_extended`
    /// and `in_flight_flushes_total` are carried for every signal (all three
    /// ingest snapshots expose them), so logs and spans render them too; the
    /// metrics-only ADR-0067 adaptive-age figure renders no logs or spans
    /// sample. Built by setting the fields directly, so this pins the
    /// rendering alone; the conversion is pinned by
    /// `flush_counters_survive_conversion_from_ingest_snapshot` below.
    #[test]
    fn flush_counters_render_under_the_ingest_family() {
        let mut metrics = IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot::default());
        metrics.grace_extended_stale_flushes = 3;
        metrics.adaptive_flushes = Some(AdaptiveFlushCounters {
            flushes_by_age_adaptive: 7,
        });
        metrics.in_flight_flushes_total = 2;
        let ingest = vec![
            metrics,
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let adaptive =
            "ravel_ingest_flushes_by_age_adaptive_total{mode=\"gateway\",signal=\"metrics\"} 7";
        let grace = "ravel_ingest_grace_extended_stale_flushes_total{mode=\"gateway\",signal=\"metrics\"} 3";
        let in_flight = "ravel_ingest_in_flight_flushes{mode=\"gateway\",signal=\"metrics\"} 2";
        assert_eq!(
            body.matches(adaptive).count(),
            1,
            "adaptive-age counter must render exactly once:\n{body}"
        );
        assert_eq!(
            body.matches(grace).count(),
            1,
            "grace-extended counter must render exactly once:\n{body}"
        );
        assert_eq!(
            body.matches(in_flight).count(),
            1,
            "in-flight gauge must render exactly once:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_ingest_flushes_by_age_adaptive_total counter"),
            "adaptive-age figure must be a counter:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_ingest_grace_extended_stale_flushes_total counter"),
            "grace-extended figure must be a counter:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_ingest_in_flight_flushes gauge"),
            "in-flight figure must be a gauge:\n{body}"
        );
        // `grace_extended` is carried for every signal, so logs render it (at
        // zero here), proving it is not gated to the metrics pipeline.
        assert!(
            body.contains(
                "ravel_ingest_grace_extended_stale_flushes_total{mode=\"gateway\",signal=\"logs\"} 0"
            ),
            "logs pipeline must render the grace-extended counter:\n{body}"
        );
        // The adaptive-age figure is metrics-only, so logs and spans render
        // neither. (The in-flight gauge is NOT metrics-only; its logs/spans
        // rendering with real nonzero values is pinned by
        // `logs_only_process_renders_the_in_flight_gauge` and
        // `flush_counters_survive_conversion_from_ingest_snapshot` below,
        // since asserting a hardcoded zero here would pass vacuously.)
        assert!(
            !body.contains(
                "ravel_ingest_flushes_by_age_adaptive_total{mode=\"gateway\",signal=\"logs\""
            ),
            "logs pipeline must render no adaptive-age sample:\n{body}"
        );
        assert!(
            !body.contains(
                "ravel_ingest_flushes_by_age_adaptive_total{mode=\"gateway\",signal=\"spans\""
            ),
            "spans pipeline must render no adaptive-age sample:\n{body}"
        );
    }

    /// ADR-1737 decision 6: the sub-floor hold's counter renders under the
    /// ingest family for every signal, carrying the family's `{mode, signal}`
    /// labels and a `counter` TYPE, with one header and one sample per signal.
    ///
    /// The three values are distinct (11, 5, 2) and come from the ingest
    /// crate's own snapshots rather than being set on the rendered struct, so
    /// a conversion that dropped the field, or fed one pipeline's figure to
    /// another's sample, fails here instead of passing on a shared zero.
    /// Unlike the adaptive-age family above this one is NOT metrics-only: the
    /// floor is read by all three shard actors, so the logs and spans samples
    /// must be present, which is why they carry real nonzero figures here.
    #[test]
    fn floor_age_flush_counter_renders_for_every_signal() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                flushes_by_age_floor: 11,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                flushes_by_age_floor: 5,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                flushes_by_age_floor: 2,
                ..Default::default()
            }),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert_eq!(
            body.matches("# TYPE ravel_ingest_flushes_by_age_floor_total counter")
                .count(),
            1,
            "the floor family must declare exactly one counter header:\n{body}"
        );
        for (signal, value) in [("metrics", 11), ("logs", 5), ("spans", 2)] {
            let sample = format!(
                "ravel_ingest_flushes_by_age_floor_total{{mode=\"gateway\",signal=\"{signal}\"}} \
                 {value}\n"
            );
            assert_eq!(
                body.matches(&sample).count(),
                1,
                "the {signal} pipeline must render {sample:?} exactly once:\n{body}"
            );
        }
        assert_eq!(
            body.matches("ravel_ingest_flushes_by_age_floor_total{")
                .count(),
            3,
            "the floor family must carry one sample per signal and no other \
             label set:\n{body}"
        );
    }

    /// Issue #4363: a buffer dropped after `max_flush_lifetime` on an
    /// untrusted provisioning view renders on its own counter for every
    /// signal, with distinct per-signal figures taken from the ingest crate's
    /// snapshots, so a conversion that dropped the field or swapped two
    /// signals fails here. The HELP text is pinned whole: one that still says
    /// the drop follows the flush lifetime alone, without the read issued
    /// after the hold was spent, that drops the no-successful-read
    /// condition, or that leaves out the teardown drain, fails too.
    #[test]
    fn abandoned_stale_provisioning_counter_renders_for_every_signal() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                abandoned_stale_provisioning: 7,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                abandoned_stale_provisioning: 4,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                abandoned_stale_provisioning: 1,
                ..Default::default()
            }),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let family = "ravel_ingest_abandoned_stale_provisioning_total";
        let help = "Buffers dropped unwritten because their flush stayed closed on a \
                    shard-generation view the router cannot trust for the flush lifetime with \
                    no provisioning read succeeding, and then a read issued after the hold \
                    was spent failed, or max_flush_lifetime more passed with no read \
                    confirming the view, or a teardown drain did not confirm it, by signal. \
                    Strict writers were answered 503 and their bytes refunded; \
                    buffered-mode rows in them are lost.";
        assert_eq!(
            body.matches(&format!("# HELP {family} {help}\n")).count(),
            1,
            "{body}"
        );
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter\n")).count(),
            1,
            "{body}"
        );
        for (signal, value) in [("metrics", 7), ("logs", 4), ("spans", 1)] {
            let sample = format!("{family}{{mode=\"gateway\",signal=\"{signal}\"}} {value}\n");
            assert_eq!(
                body.matches(&sample).count(),
                1,
                "the {signal} pipeline must render {sample:?} exactly once:\n{body}"
            );
        }
        assert_eq!(body.matches(&format!("{family}{{")).count(), 3, "{body}");
    }

    /// The values travel from the ingest crate's counters to the rendered text:
    /// a constructor that drops any of the three fields while the source
    /// snapshot carries them fails here, not in the render test above. The
    /// log and span in-flight totals are distinct nonzero values (3 and 5,
    /// not each other's and not the metrics pipeline's 2) so a constructor
    /// that mixed up which snapshot's field feeds which pipeline's sample
    /// would be caught here rather than passing on a shared placeholder.
    #[test]
    fn flush_counters_survive_conversion_from_ingest_snapshot() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                flushes_by_age_adaptive: 7,
                grace_extended_stale_flushes: 3,
                in_flight_flushes_total: 2,
                flush_permit_wait_ns_total: 11_500_000_000,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                in_flight_flushes_total: 3,
                flush_permit_wait_ns_total: 4_250_000_000,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                in_flight_flushes_total: 5,
                flush_permit_wait_ns_total: 6_750_000_000,
                ..Default::default()
            }),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains(
                "ravel_ingest_flushes_by_age_adaptive_total{mode=\"gateway\",signal=\"metrics\"} 7"
            ),
            "conversion must carry the adaptive-age count, not zero:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_grace_extended_stale_flushes_total{mode=\"gateway\",signal=\"metrics\"} 3"
            ),
            "conversion must carry the grace-extended count, not zero:\n{body}"
        );
        assert!(
            body.contains("ravel_ingest_in_flight_flushes{mode=\"gateway\",signal=\"metrics\"} 2"),
            "conversion must carry the in-flight gauge, not zero:\n{body}"
        );
        assert!(
            body.contains("ravel_ingest_in_flight_flushes{mode=\"gateway\",signal=\"logs\"} 3"),
            "conversion must carry the log pipeline's own in-flight gauge, not the metrics \
             pipeline's:\n{body}"
        );
        assert!(
            body.contains("ravel_ingest_in_flight_flushes{mode=\"gateway\",signal=\"spans\"} 5"),
            "conversion must carry the span pipeline's own in-flight gauge, not another \
             pipeline's:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_ingest_flush_permit_wait_seconds_total counter\n"),
            "permit-wait family must declare its TYPE as a counter:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_flush_permit_wait_seconds_total{mode=\"gateway\",signal=\"metrics\"} 11.5\n"
            ),
            "conversion must carry the metrics pipeline's permit-wait total in seconds, not a \
             wrong divisor:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_flush_permit_wait_seconds_total{mode=\"gateway\",signal=\"logs\"} 4.25\n"
            ),
            "conversion must carry the log pipeline's own permit-wait total, not another \
             pipeline's or a wrong divisor:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_flush_permit_wait_seconds_total{mode=\"gateway\",signal=\"spans\"} 6.75\n"
            ),
            "conversion must carry the span pipeline's own permit-wait total, not another \
             pipeline's or a wrong divisor:\n{body}"
        );
    }

    /// Issue #3533: both logs latency families render as Prometheus
    /// histograms for the logs pipeline only, one series per phase with every
    /// bound plus `+Inf`, `_sum` in seconds and `_count`, and carry the exact
    /// counts of the ingest snapshot through the conversion. Each phase gets a
    /// distinct count, so a phase rendered from its neighbour's histogram
    /// fails, and `shard_skew` stays at zero observations to pin that an empty
    /// phase still renders.
    #[test]
    fn log_latency_histograms_survive_conversion_from_ingest_snapshot() {
        let mut latency = LogLatencySnapshot::default();
        for (i, phase) in FlushPhase::ALL.into_iter().enumerate() {
            for _ in 0..=i {
                latency.flush_mut(phase).record(2_000_000);
            }
        }
        latency
            .strict_ack_mut(StrictAckPhase::Queued)
            .record(3_000_000);
        latency
            .strict_ack_mut(StrictAckPhase::Queued)
            .record(700_000_000);
        latency
            .strict_ack_mut(StrictAckPhase::Request)
            .record(660_000_000);
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot::default()),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                latency,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot::default()),
        ];
        let mut body = String::new();
        render_ingest_family(&mut body, Mode::Gateway, &ingest);

        for family in [
            "ravel_ingest_flush_phase_seconds",
            "ravel_ingest_strict_ack_seconds",
        ] {
            assert!(
                body.contains(&format!("# TYPE {family} histogram\n")),
                "{family} must declare its TYPE as a histogram:\n{body}"
            );
            for signal in ["metrics", "spans"] {
                assert!(
                    !body.contains(&format!(
                        "{family}_count{{mode=\"gateway\",signal=\"{signal}\""
                    )),
                    "{family} is logs only:\n{body}"
                );
            }
        }

        let mut expected: Vec<(&str, &str, u64, u64)> = FlushPhase::ALL
            .into_iter()
            .enumerate()
            .map(|(i, phase)| {
                let count = i as u64 + 1;
                (
                    "ravel_ingest_flush_phase_seconds",
                    phase.name(),
                    count,
                    count * 2_000_000,
                )
            })
            .collect();
        expected.push(("ravel_ingest_strict_ack_seconds", "queued", 2, 703_000_000));
        expected.push(("ravel_ingest_strict_ack_seconds", "request", 1, 660_000_000));
        expected.push(("ravel_ingest_strict_ack_seconds", "shard_skew", 0, 0));
        for (family, phase, count, sum_ns) in expected {
            let labels = format!("{{mode=\"gateway\",signal=\"logs\",phase=\"{phase}\"");
            let bucket_prefix = format!("{family}_bucket{labels},le=\"");
            let buckets: Vec<&str> = body
                .lines()
                .filter(|line| line.starts_with(&bucket_prefix))
                .collect();
            assert_eq!(
                buckets.len(),
                LATENCY_BUCKET_COUNT,
                "{family} {phase}: one bucket per bound plus +Inf:\n{body}"
            );
            for (i, bound) in LATENCY_BUCKET_BOUNDS_MICROS.iter().enumerate() {
                let le = (*bound as f64 / 1_000_000.0).to_string();
                assert!(
                    buckets[i].starts_with(&format!("{bucket_prefix}{le}\"}} ")),
                    "{family} {phase}: bucket {i} must carry le={le}: {}",
                    buckets[i]
                );
            }
            assert_eq!(
                buckets[LATENCY_BUCKET_COUNT - 1],
                format!("{bucket_prefix}+Inf\"}} {count}"),
            );
            let sum = (sum_ns as f64 / 1_000_000_000.0).to_string();
            assert!(
                body.contains(&format!("{family}_sum{labels}}} {sum}\n")),
                "{family} {phase}: _sum must be {sum} seconds:\n{body}"
            );
            assert!(
                body.contains(&format!("{family}_count{labels}}} {count}\n")),
                "{family} {phase}: _count must be {count}:\n{body}"
            );
        }
    }

    /// Issue #1742: `ravel_ingest_flush_all_residue_tenants_total` must render
    /// for all three ingest signals, each carrying its OWN pipeline's count.
    /// The three values (4, 6, 9) are distinct from each other and from every
    /// other counter this fixture sets, so a constructor that exported the
    /// residue count for the metrics pipeline only (leaving logs/spans at the
    /// snapshot default of 0) or that mixed up which snapshot's field feeds
    /// which pipeline's sample fails here, not silently.
    #[test]
    fn flush_all_residue_renders_distinctly_for_every_signal() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                flush_all_residue_tenants: 4,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                flush_all_residue_tenants: 6,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                flush_all_residue_tenants: 9,
                ..Default::default()
            }),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains("# TYPE ravel_ingest_flush_all_residue_tenants_total counter\n"),
            "residue family must declare its TYPE as a counter:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_flush_all_residue_tenants_total{mode=\"gateway\",signal=\"metrics\"} 4\n"
            ),
            "conversion must carry the metrics pipeline's own residue count:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_flush_all_residue_tenants_total{mode=\"gateway\",signal=\"logs\"} 6\n"
            ),
            "conversion must carry the log pipeline's own residue count, not the metrics \
             pipeline's or zero:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_flush_all_residue_tenants_total{mode=\"gateway\",signal=\"spans\"} 9\n"
            ),
            "conversion must carry the span pipeline's own residue count, not another \
             pipeline's or zero:\n{body}"
        );
    }

    /// ADR-1685 task 3: the three clock-lag counters render in the ingest
    /// family for all three signals, each sample carrying its own pipeline's
    /// own field. The nine values are pairwise distinct, so a swapped field
    /// (refused rendered from unchecked, say) or a pipeline fed from another
    /// pipeline's snapshot fails on the exact sample line.
    #[test]
    fn clock_lag_counters_render_exactly_once_per_signal_with_their_own_value() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                clock_lag_refused: 11,
                clock_lag_unchecked: 12,
                clock_lag_bypassed_at_shutdown: 13,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                clock_lag_refused: 21,
                clock_lag_unchecked: 22,
                clock_lag_bypassed_at_shutdown: 23,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                clock_lag_refused: 31,
                clock_lag_unchecked: 32,
                clock_lag_bypassed_at_shutdown: 33,
                ..Default::default()
            }),
        ];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let families = [
            ("ravel_ingest_clock_lag_refused_total", [11, 21, 31]),
            ("ravel_ingest_clock_lag_unchecked_total", [12, 22, 32]),
            (
                "ravel_ingest_clock_lag_bypassed_at_shutdown_total",
                [13, 23, 33],
            ),
        ];
        for (name, values) in families {
            assert_eq!(
                body.matches(&format!("# TYPE {name} counter\n")).count(),
                1,
                "{name} must declare its TYPE exactly once, as a counter:\n{body}"
            );
            assert_eq!(
                body.lines()
                    .filter(|line| line.starts_with(&format!("# HELP {name} ")))
                    .count(),
                1,
                "{name} must carry exactly one HELP line:\n{body}"
            );
            let samples: Vec<&str> = body
                .lines()
                .filter(|line| line.starts_with(&format!("{name}{{")))
                .collect();
            let expected: Vec<String> = ["metrics", "logs", "spans"]
                .iter()
                .zip(values)
                .map(|(signal, value)| {
                    format!("{name}{{mode=\"gateway\",signal=\"{signal}\"}} {value}")
                })
                .collect();
            assert_eq!(
                samples, expected,
                "{name} must render one sample per signal, each with its own pipeline's value"
            );
        }
    }

    /// Issue #1741: `ravel_ingest_in_flight_flushes` must render for a
    /// logs-only process. Before the fix, the render loop lived inside the
    /// `with_adaptive` block, which is empty whenever no pipeline sets
    /// `adaptive_flushes` -- true of a logs-only process, since that field is
    /// `Some` only for the metrics pipeline. A logs-only scrape therefore
    /// rendered neither the TYPE header nor any sample for this family.
    ///
    /// Prove-the-test: this exact assertion fails against the pre-fix
    /// renderer, where both the header and sample below are absent for a
    /// pipeline list that contains no metrics signal at all.
    #[test]
    fn logs_only_process_renders_the_in_flight_gauge() {
        let ingest = vec![IngestPipelineSnapshot::from_log_metrics(
            LogIngestMetricsSnapshot {
                in_flight_flushes_total: 4,
                flush_permit_wait_ns_total: 2_500_000_000,
                ..Default::default()
            },
        )];
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains("# TYPE ravel_ingest_in_flight_flushes gauge"),
            "a logs-only process must still declare the in-flight gauge's TYPE:\n{body}"
        );
        assert!(
            body.contains("ravel_ingest_in_flight_flushes{mode=\"gateway\",signal=\"logs\"} 4"),
            "a logs-only process must render its own in-flight gauge sample:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_ingest_flush_permit_wait_seconds_total counter\n"),
            "a logs-only process must still declare the permit-wait family's TYPE:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_ingest_flush_permit_wait_seconds_total{mode=\"gateway\",signal=\"logs\"} 2.5\n"
            ),
            "a logs-only process must render its own permit-wait sample:\n{body}"
        );
    }

    #[test]
    fn isolation_breach_counter_renders_at_metrics() {
        let catalog = CatalogCountersSnapshot {
            interlock_violations: 0,
            compaction_input_set_conflicts: 0,
            isolation_breaches: 5,
            ..Default::default()
        };
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &catalog,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains("ravel_catalog_isolation_breach_total{mode=\"gateway\"} 5"),
            "isolation-breach counter must render its current value:\n{body}"
        );
    }

    /// The column-statistics decode refusal, budget skip and panic counters
    /// render under their own names, each with its own value, in a mode that
    /// runs no fold.
    #[test]
    fn column_stats_decode_counters_render_at_metrics() {
        let catalog = CatalogCountersSnapshot {
            column_stats_decode_refusals: 6,
            column_stats_budget_skips: 1,
            column_stats_decode_panics: 7,
            ..Default::default()
        };
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &catalog,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        for expected in [
            "# TYPE ravel_catalog_column_stats_decode_refusals_total counter",
            "ravel_catalog_column_stats_decode_refusals_total{mode=\"gateway\"} 6",
            "# TYPE ravel_catalog_column_stats_budget_skips_total counter",
            "ravel_catalog_column_stats_budget_skips_total{mode=\"gateway\"} 1",
            "# TYPE ravel_catalog_column_stats_decode_panics_total counter",
            "ravel_catalog_column_stats_decode_panics_total{mode=\"gateway\"} 7",
        ] {
            assert_eq!(
                body.lines().filter(|line| *line == expected).count(),
                1,
                "expected exactly one `{expected}` line:\n{body}"
            );
        }
    }

    /// Issue #3244: the column-statistics cache, decoded-bytes and
    /// fold-dictionary-drop series render under their own names with the
    /// HELP, TYPE and value each was driven with. Every field carries a
    /// distinct value, and so does each signal's drop count, so a renderer
    /// that read one field into another's series, or paired a drop count with
    /// the wrong signal, fails here. The fold-drop family renders only where a
    /// fold can run: a query process, which folds on demand, renders it, and a
    /// gateway renders the four process-wide series and no fold-drop family.
    #[test]
    fn column_stats_cache_and_fold_drop_series_render_at_metrics() {
        let mut catalog = CatalogCountersSnapshot {
            column_stats_cache_refusals: 11,
            column_stats_cache_evictions: 12,
            column_stats_cache_held_bytes: 13,
            column_stats_decoded_bytes: 14,
            ..Default::default()
        };
        for (fold, dropped) in catalog.fold.iter_mut().zip([21, 22, 23]) {
            fold.column_stats_dictionaries_dropped = dropped;
        }
        assert_eq!(
            catalog.fold.map(|fold| fold.signal),
            [Signal::Metrics, Signal::Logs, Signal::Spans],
            "the drop counts above are assigned in this signal order"
        );
        let render_in = |mode| {
            render(
                mode,
                &StoreMetricsSnapshot::default(),
                &[],
                &catalog,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                &AdmissionCountersSnapshot::default(),
                &[],
                0,
                IngestBufferBudgetSnapshot::default(),
                PendingStrictAckSnapshot::default(),
                None,
                None,
                &[],
                None,
                crate::mem_stats::AllocatorStats::Other { name: "test" },
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                MemoryBudgetSnapshot::default(),
                true,
            )
        };

        let body = render_in(Mode::All);
        for expected in [
            "# HELP ravel_catalog_column_stats_cache_refusals_total Column-statistics cache inserts refused because one part's entry is larger than the whole column-statistics cache byte budget, served but not cached.",
            "# TYPE ravel_catalog_column_stats_cache_refusals_total counter",
            "ravel_catalog_column_stats_cache_refusals_total{mode=\"all\"} 11",
            "# HELP ravel_catalog_column_stats_cache_evictions_total Column-statistics cache entries evicted to stay within the cache byte budget.",
            "# TYPE ravel_catalog_column_stats_cache_evictions_total counter",
            "ravel_catalog_column_stats_cache_evictions_total{mode=\"all\"} 12",
            "# HELP ravel_catalog_column_stats_cache_held_bytes Bytes the column-statistics cache currently holds.",
            "# TYPE ravel_catalog_column_stats_cache_held_bytes gauge",
            "ravel_catalog_column_stats_cache_held_bytes{mode=\"all\"} 13",
            "# HELP ravel_catalog_column_stats_decoded_bytes_total Decompressed body bytes (not wire bytes) of column-statistics objects decoded by query loads; a cache hit adds nothing.",
            "# TYPE ravel_catalog_column_stats_decoded_bytes_total counter",
            "ravel_catalog_column_stats_decoded_bytes_total{mode=\"all\"} 14",
            "# HELP ravel_catalog_fold_column_stats_dictionaries_dropped_total Column-statistics dictionaries successful catalog folds dropped, by signal, to fit a part's statistics under the reader ceiling.",
            "# TYPE ravel_catalog_fold_column_stats_dictionaries_dropped_total counter",
            "ravel_catalog_fold_column_stats_dictionaries_dropped_total{mode=\"all\",signal=\"metrics\"} 21",
            "ravel_catalog_fold_column_stats_dictionaries_dropped_total{mode=\"all\",signal=\"logs\"} 22",
            "ravel_catalog_fold_column_stats_dictionaries_dropped_total{mode=\"all\",signal=\"spans\"} 23",
        ] {
            assert_eq!(
                body.lines().filter(|line| *line == expected).count(),
                1,
                "expected exactly one `{expected}` line:\n{body}"
            );
        }
        let drop_samples = body
            .lines()
            .filter(|line| {
                line.starts_with("ravel_catalog_fold_column_stats_dictionaries_dropped_total")
            })
            .count();
        assert_eq!(
            drop_samples, 3,
            "one drop series per folded signal:\n{body}"
        );

        let query = render_in(Mode::Query);
        assert_eq!(
            query
                .lines()
                .filter(|line| *line
                    == "ravel_catalog_fold_column_stats_dictionaries_dropped_total{mode=\"query\",signal=\"logs\"} 22")
                .count(),
            1,
            "a query process folds on demand and renders the drop counter:\n{query}"
        );

        let gateway = render_in(Mode::Gateway);
        for expected in [
            "ravel_catalog_column_stats_cache_refusals_total{mode=\"gateway\"} 11",
            "ravel_catalog_column_stats_cache_evictions_total{mode=\"gateway\"} 12",
            "ravel_catalog_column_stats_cache_held_bytes{mode=\"gateway\"} 13",
            "ravel_catalog_column_stats_decoded_bytes_total{mode=\"gateway\"} 14",
        ] {
            assert_eq!(
                gateway.lines().filter(|line| *line == expected).count(),
                1,
                "expected exactly one `{expected}` line:\n{gateway}"
            );
        }
        assert!(
            !gateway.contains("ravel_catalog_fold_column_stats_dictionaries_dropped_total"),
            "a gateway folds by no route and renders no fold family:\n{gateway}"
        );
    }

    /// The fold-liveness family reaches `/metrics` as one series per folded
    /// signal, each carrying the values it was driven with (issue #1306),
    /// following [`metadata_sink_counters_render_for_metrics_only`]: a family
    /// whose doc comments describe it but whose renderer emits nothing is
    /// exactly the defect that test exists for. The gauge is asserted as the
    /// exact rendered string, so a unit slip (nanoseconds emitted where
    /// seconds are declared) fails here rather than reading as a 54-year-old
    /// fold.
    ///
    /// The three signals are driven with three DIFFERENT values, and each is
    /// asserted against its own label set. A renderer that emitted one signal
    /// three times, or that paired the values with the wrong signals, passes
    /// an assertion that only checks that three series exist; it fails here.
    /// The series count is pinned exactly too, so a fourth signal cannot
    /// appear unnoticed.
    #[test]
    fn catalog_fold_liveness_family_renders_one_series_per_signal() {
        // 1_758_000_123_500_000_000 ns is 1758000123.5 s: a value with a
        // fractional second, so a renderer that truncated to whole seconds
        // would not match.
        let catalog = CatalogCountersSnapshot {
            fold: [
                CatalogFoldCounters {
                    signal: Signal::Metrics,
                    cycles: 41,
                    failures: 3,
                    last_success_unix_ns: 1_758_000_123_500_000_000,
                    column_stats_dictionaries_dropped: 0,
                },
                CatalogFoldCounters {
                    signal: Signal::Logs,
                    cycles: 17,
                    failures: 0,
                    last_success_unix_ns: 1_700_000_000_500_000_000,
                    column_stats_dictionaries_dropped: 0,
                },
                CatalogFoldCounters {
                    signal: Signal::Spans,
                    cycles: 0,
                    failures: 9,
                    last_success_unix_ns: 0,
                    column_stats_dictionaries_dropped: 0,
                },
            ],
            ..Default::default()
        };
        let body = render(
            Mode::All,
            &StoreMetricsSnapshot::default(),
            &[],
            &catalog,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains("# TYPE ravel_catalog_fold_cycles_total counter"),
            "the cycle counter must declare its type:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_catalog_fold_last_success_timestamp_seconds gauge"),
            "the liveness timestamp is a gauge, not a counter:\n{body}"
        );

        // Exact label sets and exact values, per signal. Every sample line the
        // renderer must emit is named here in full.
        for expected in [
            "ravel_catalog_fold_cycles_total{mode=\"all\",signal=\"metrics\"} 41",
            "ravel_catalog_fold_cycles_total{mode=\"all\",signal=\"logs\"} 17",
            "ravel_catalog_fold_cycles_total{mode=\"all\",signal=\"spans\"} 0",
            "ravel_catalog_fold_failures_total{mode=\"all\",signal=\"metrics\"} 3",
            "ravel_catalog_fold_failures_total{mode=\"all\",signal=\"logs\"} 0",
            "ravel_catalog_fold_failures_total{mode=\"all\",signal=\"spans\"} 9",
            "ravel_catalog_fold_last_success_timestamp_seconds{mode=\"all\",signal=\"metrics\"} 1758000123.5",
            "ravel_catalog_fold_last_success_timestamp_seconds{mode=\"all\",signal=\"logs\"} 1700000000.5",
            "ravel_catalog_fold_last_success_timestamp_seconds{mode=\"all\",signal=\"spans\"} 0",
        ] {
            assert_eq!(
                body.lines().filter(|line| *line == expected).count(),
                1,
                "expected exactly one `{expected}` sample line:\n{body}"
            );
        }

        // Exactly three series per family: an unlabelled process-global series
        // rendered alongside the per-signal ones, or a fourth signal, fails
        // here rather than at the alert.
        for family in [
            "ravel_catalog_fold_cycles_total",
            "ravel_catalog_fold_failures_total",
            "ravel_catalog_fold_last_success_timestamp_seconds",
        ] {
            let samples = body
                .lines()
                .filter(|line| {
                    // `{` catches a labelled series, ` ` an unlabelled one, so
                    // a process-global sample counts here instead of slipping
                    // past a labelled-only match. `#` lines are HELP and TYPE.
                    line.strip_prefix(family)
                        .is_some_and(|rest| rest.starts_with('{') || rest.starts_with(' '))
                })
                .count();
            assert_eq!(
                samples, 3,
                "{family} must render one series per folded signal and no other:\n{body}"
            );
        }
    }

    /// The liveness gauge renders exactly in the modes that run the scheduled
    /// fold (ADR-1693 decision 5): a gateway or query process folds only when
    /// someone calls the on-demand route, so a gauge there is stale by
    /// construction and its age fires the fold-liveness alert on a healthy
    /// fleet. The two counters render one mode wider, wherever a fold can run
    /// by either route, so an on-demand fold's failures are visible on
    /// `/metrics` in the process that served it. A gateway folds by no route
    /// and renders nothing. The same snapshot is rendered in all four modes
    /// and the series count is pinned per family per mode, so gating that
    /// dropped a mode that does fold fails here too.
    #[test]
    fn fold_families_render_only_in_the_modes_that_fold() {
        let snapshot = CatalogCountersSnapshot {
            fold: [
                CatalogFoldCounters {
                    signal: Signal::Metrics,
                    cycles: 41,
                    failures: 3,
                    last_success_unix_ns: 1_758_000_123_500_000_000,
                    column_stats_dictionaries_dropped: 0,
                },
                CatalogFoldCounters {
                    signal: Signal::Logs,
                    cycles: 17,
                    failures: 0,
                    last_success_unix_ns: 1_700_000_000_500_000_000,
                    column_stats_dictionaries_dropped: 0,
                },
                CatalogFoldCounters {
                    signal: Signal::Spans,
                    cycles: 0,
                    failures: 9,
                    last_success_unix_ns: 0,
                    column_stats_dictionaries_dropped: 0,
                },
            ],
            ..Default::default()
        };

        for (mode, expected_counters, expected_gauge) in [
            (Mode::All, 3, 3),
            (Mode::Maintain, 3, 3),
            (Mode::Query, 3, 0),
            (Mode::Gateway, 0, 0),
        ] {
            let mut out = String::new();
            render_catalog_family(&mut out, mode, &snapshot);
            for (family, expected_series) in [
                ("ravel_catalog_fold_cycles_total", expected_counters),
                ("ravel_catalog_fold_failures_total", expected_counters),
                (
                    "ravel_catalog_fold_last_success_timestamp_seconds",
                    expected_gauge,
                ),
            ] {
                let samples = out
                    .lines()
                    .filter(|line| {
                        line.strip_prefix(family)
                            .is_some_and(|rest| rest.starts_with('{') || rest.starts_with(' '))
                    })
                    .count();
                assert_eq!(
                    samples, expected_series,
                    "{family} must render {expected_series} series in {mode:?}:\n{out}"
                );
                assert_eq!(
                    out.lines()
                        .filter(|line| line.starts_with(&format!("# TYPE {family} ")))
                        .count(),
                    usize::from(expected_series > 0),
                    "{family} must declare its TYPE only where it renders samples, in {mode:?}:\n{out}"
                );
            }

            // The families ABOVE the fold block are mode-independent: the gate
            // must skip only the fold families, not truncate the whole catalog
            // block.
            assert!(
                out.contains("ravel_catalog_isolation_breach_total{"),
                "the non-fold catalog families render in every mode, including {mode:?}:\n{out}"
            );
        }
    }

    /// The maintenance-liveness gauge and panic counter render on `/metrics`
    /// with the right TYPE lines and values (issue #1683), mirroring the fold
    /// liveness family test above. The timestamp is driven with a fractional
    /// second, so a renderer emitting nanoseconds where seconds are declared
    /// (or truncating to whole seconds) fails here rather than reading as a
    /// 54-year-old cycle at the alert.
    #[test]
    fn maintain_liveness_family_renders_the_gauge_and_panic_counter() {
        let snapshot = MaintenanceOwnershipSnapshot {
            workers_live: 1,
            units_owned: 4,
            compactions_in_flight: 3,
            units_stalled: 0,
            memo_warm_start_units: 0,
            full_sweep_passes_total: 7,
            // 1_758_000_123_500_000_000 ns is 1758000123.5 s.
            last_cycle_completed_unix_ns: 1_758_000_123_500_000_000,
            loop_panics_total: 2,
            worker_record_rejects: [0; 5],
        };
        let mut out = String::new();
        render_maintain_ownership_family(&mut out, Mode::All, &snapshot);

        assert!(
            out.contains("# TYPE ravel_maintain_last_cycle_completed_timestamp_seconds gauge"),
            "the liveness timestamp is a gauge, not a counter:\n{out}"
        );
        assert!(
            out.contains("# TYPE ravel_maintain_loop_panics_total counter"),
            "the panic tally is a counter:\n{out}"
        );

        for expected in [
            "ravel_maintain_last_cycle_completed_timestamp_seconds{mode=\"all\"} 1758000123.5",
            "ravel_maintain_loop_panics_total{mode=\"all\"} 2",
            "ravel_maintain_full_sweep_passes_total{mode=\"all\"} 7",
            "ravel_maintain_compactions_in_flight{mode=\"all\"} 3",
        ] {
            assert_eq!(
                out.lines().filter(|line| *line == expected).count(),
                1,
                "expected exactly one `{expected}` sample line:\n{out}"
            );
        }
    }

    /// ADR-3130 decision 4: the maintain-worker record reject counter renders
    /// one sample per reason under exactly `{mode, reason}`, every reason
    /// present at zero before any read. The counts are the ones a real
    /// `WorkerSet` live-set read wrote through a membership sharing the
    /// process's `MaintenanceOwnershipMetrics` handle, read the way the
    /// `/metrics` handler reads them.
    #[tokio::test]
    async fn maintain_worker_record_reject_family_renders_each_reason_exactly() {
        use prost::Message;
        use ravel_maintain::worker_set::{
            MaintainMembership, MaintainRecordKeys, WorkerSet, heartbeat_key,
        };
        use ravel_object_store::memory::MemoryStore;
        use ravel_object_store::{ObjectStoreBackend, PutMode, PutOptions};

        let family = "ravel_maintain_worker_record_rejects_total";
        let samples_of = |body: &str| -> Vec<String> {
            body.lines()
                .filter(|l| l.starts_with(&format!("{family}{{")))
                .map(str::to_string)
                .collect()
        };
        let ownership = crate::maintain::MaintenanceOwnershipMetrics::new(3);

        let mut zero = String::new();
        render_maintain_ownership_family(
            &mut zero,
            Mode::Maintain,
            &MaintenanceOwnershipSnapshot::from_metrics(&ownership),
        );
        assert_eq!(
            samples_of(&zero),
            vec![
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"missing_mac\"} 0",
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"bad_mac\"} 0",
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"oversize\"} 0",
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"malformed\"} 0",
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"stale_stamp\"} 0",
            ],
        );

        // One unsigned version-2 record and one empty object: a missing_mac
        // and a malformed reject.
        let store = MemoryStore::new();
        let now_ns = 1_000_000_000_000;
        let forged = uuid::Uuid::new_v4();
        let unsigned = ravel_proto::sys::v1::WorkerHeartbeat {
            format_version: 2,
            process_id: forged.as_bytes().to_vec(),
            started_unix_ns: now_ns,
            heartbeat_unix_ns: now_ns,
            mac: Vec::new(),
        };
        let opts = || PutOptions {
            mode: PutMode::Overwrite,
            checksum: None,
        };
        store
            .put(
                &heartbeat_key(&forged),
                unsigned.encode_to_vec().into(),
                opts(),
            )
            .await
            .expect("put unsigned");
        store
            .put(
                &heartbeat_key(&uuid::Uuid::new_v4()),
                Vec::new().into(),
                opts(),
            )
            .await
            .expect("put empty");
        let membership = MaintainMembership::new(
            MaintainRecordKeys::from_file_keys(&[[3; 32]]).expect("one key"),
        )
        .with_record_rejects(Arc::clone(ownership.worker_record_rejects()));
        let reader = WorkerSet::new(
            now_ns,
            std::time::Duration::from_secs(60),
            3,
            ravel_maintain::worker_set::DEFAULT_UNIT_CONCURRENCY,
        );
        let live = reader
            .live_set(&store, &membership, now_ns)
            .await
            .expect("live set");
        assert_eq!(live, vec![reader.process_id()], "only the reader is live");

        let mut body = String::new();
        render_maintain_ownership_family(
            &mut body,
            Mode::Maintain,
            &MaintenanceOwnershipSnapshot::from_metrics(&ownership),
        );
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter\n")).count(),
            1,
            "exactly one counter TYPE header:\n{body}"
        );
        assert_eq!(
            samples_of(&body),
            vec![
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"missing_mac\"} 1",
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"bad_mac\"} 0",
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"oversize\"} 0",
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"malformed\"} 1",
                "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"stale_stamp\"} 0",
            ],
        );
    }

    /// The alerting family renders every `AlertEvalReport` figure with the
    /// right TYPE lines and values (issue #532). Each counter gets a distinct
    /// value, so a renderer that wires two headers to one snapshot field fails
    /// here rather than reading as a healthy pipeline. The timestamp is driven
    /// with a fractional second, so a renderer emitting nanoseconds where
    /// seconds are declared reads as a 54-year-old tick at the alert and fails
    /// here instead.
    #[test]
    fn alert_family_renders_every_counter_and_the_liveness_gauge() {
        let snapshot = AlertSnapshot {
            rules_evaluated: 11,
            rules_failed: 2,
            records_written: 3,
            repeats_queued: 4,
            notifications_delivered: 5,
            notifications_failed: 6,
            notifications_deferred: 13,
            undelivered_notifications: 12,
            ticks_evaluated: 7,
            ticks_lease_not_held: 8,
            ticks_lease_unavailable: 9,
            ticks_history_unavailable: 10,
            history_skipped_unsupported_version: 14,
            history_newer_version_refusals: 15,
            // 1_758_000_123_500_000_000 ns is 1758000123.5 s.
            last_tick_completed_unix_ns: 1_758_000_123_500_000_000,
        };
        let mut out = String::new();
        render_alert_family(&mut out, Mode::Query, &snapshot);

        for expected_type in [
            "# TYPE ravel_alert_rules_evaluated_total counter",
            "# TYPE ravel_alert_rules_failed_total counter",
            "# TYPE ravel_alert_records_written_total counter",
            "# TYPE ravel_alert_repeats_queued_total counter",
            "# TYPE ravel_alert_notifications_delivered_total counter",
            "# TYPE ravel_alert_notifications_failed_total counter",
            "# TYPE ravel_alert_notifications_deferred_total counter",
            "# TYPE ravel_alert_undelivered_notifications gauge",
            "# TYPE ravel_alert_ticks_total counter",
            "# TYPE ravel_alert_history_records_skipped_total counter",
            "# TYPE ravel_alert_history_newer_version_refusals_total counter",
            "# TYPE ravel_alert_last_tick_completed_timestamp_seconds gauge",
        ] {
            assert_eq!(
                out.lines().filter(|line| *line == expected_type).count(),
                1,
                "expected exactly one `{expected_type}` line:\n{out}"
            );
        }

        for expected in [
            "ravel_alert_rules_evaluated_total{mode=\"query\"} 11",
            "ravel_alert_rules_failed_total{mode=\"query\"} 2",
            "ravel_alert_records_written_total{mode=\"query\"} 3",
            "ravel_alert_repeats_queued_total{mode=\"query\"} 4",
            "ravel_alert_notifications_delivered_total{mode=\"query\"} 5",
            "ravel_alert_notifications_failed_total{mode=\"query\"} 6",
            "ravel_alert_notifications_deferred_total{mode=\"query\"} 13",
            "ravel_alert_undelivered_notifications{mode=\"query\"} 12",
            "ravel_alert_ticks_total{mode=\"query\",outcome=\"evaluated\"} 7",
            "ravel_alert_ticks_total{mode=\"query\",outcome=\"lease_not_held\"} 8",
            "ravel_alert_ticks_total{mode=\"query\",outcome=\"lease_unavailable\"} 9",
            "ravel_alert_ticks_total{mode=\"query\",outcome=\"history_unavailable\"} 10",
            "ravel_alert_history_records_skipped_total{mode=\"query\",reason=\"unsupported_version\"} 14",
            "ravel_alert_history_newer_version_refusals_total{mode=\"query\"} 15",
            "ravel_alert_last_tick_completed_timestamp_seconds{mode=\"query\"} 1758000123.5",
        ] {
            assert_eq!(
                out.lines().filter(|line| *line == expected).count(),
                1,
                "expected exactly one `{expected}` sample line:\n{out}"
            );
        }

        // Four outcomes and no fifth: an outcome that renders no series on a
        // scrape where it has not happened yet would make an alert rule's
        // `increase()` silently undefined until the first occurrence.
        let tick_samples = out
            .lines()
            .filter(|line| line.starts_with("ravel_alert_ticks_total{"))
            .count();
        assert_eq!(tick_samples, 4, "one series per outcome, always:\n{out}");
    }

    /// The history skip and refusal counters render their zero before any skip
    /// or refusal, so an alert rule's `increase()` over either is defined from
    /// the first scrape.
    #[test]
    fn alert_history_skip_counter_renders_zero_before_any_skip() {
        let mut out = String::new();
        render_alert_family(&mut out, Mode::All, &AlertSnapshot::default());
        for expected in [
            "ravel_alert_history_records_skipped_total{mode=\"all\",reason=\"unsupported_version\"} 0",
            "ravel_alert_history_newer_version_refusals_total{mode=\"all\"} 0",
        ] {
            assert_eq!(
                out.lines().filter(|line| *line == expected).count(),
                1,
                "expected exactly one `{expected}` sample line:\n{out}"
            );
        }
    }

    /// The scrape path reads the fold figures off the live `Catalog`, not off
    /// a zero placeholder. The two render tests above drive a struct literal,
    /// so on their own they would still pass if the handler never asked the
    /// catalog anything; this drives a real fold through a real catalog and
    /// asserts the snapshot carries what that fold left behind.
    #[tokio::test]
    async fn catalog_fold_snapshot_reads_the_live_catalog() {
        use ravel_catalog::{Catalog, CatalogConfig};
        use ravel_object_store::memory::MemoryStore;
        use ravel_types::{Signal, TenantId};

        /// The snapshot entry for one signal, by the signal it names rather
        /// than by its position in the array.
        fn entry(
            snapshot: &CatalogCountersSnapshot,
            signal: Signal,
        ) -> &super::CatalogFoldCounters {
            snapshot
                .fold
                .iter()
                .find(|fold| fold.signal == signal)
                .expect("every folded signal has a snapshot entry")
        }

        let store = std::sync::Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store, CatalogConfig::default()).expect("catalog");
        let before = CatalogCountersSnapshot::from_catalog(&catalog);
        assert_eq!(entry(&before, Signal::Metrics).cycles, 0);
        assert_eq!(entry(&before, Signal::Metrics).last_success_unix_ns, 0);

        // A fold over an empty store: the watermark advances over hours that
        // hold nothing, so it publishes a first HEAD naming no entry at all.
        // That is exactly the shape of a healthy cycle on a quiet tenant, and
        // the cycle counter has to count it.
        let tenant = TenantId::new("metrics-fold-snapshot").hash();
        let now_ns = 1_758_000_123_500_000_000;
        let report = catalog
            .fold(
                &tenant,
                Signal::Metrics,
                uuid::Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold over an empty store succeeds");
        assert_eq!(report.entry_count, 0, "an empty store folds no entry");

        let after = CatalogCountersSnapshot::from_catalog(&catalog);
        assert_eq!(entry(&after, Signal::Metrics).cycles, 1);
        assert_eq!(entry(&after, Signal::Metrics).failures, 0);
        assert_eq!(
            entry(&after, Signal::Metrics).last_success_unix_ns,
            now_ns,
            "the snapshot carries the catalog's own stamp, not a placeholder"
        );

        // The snapshot reads each signal's own slot: the two signals that were
        // not folded are still at zero, so a `from_catalog` that read one
        // signal's counters into every entry fails here.
        for untouched in [Signal::Logs, Signal::Spans] {
            assert_eq!(
                entry(&after, untouched).cycles,
                0,
                "{untouched:?} was not folded"
            );
            assert_eq!(
                entry(&after, untouched).last_success_unix_ns,
                0,
                "{untouched:?} was not folded"
            );
        }
    }

    /// The two column-statistics decode counters are read off the live
    /// `Catalog` into their own fields. A folded HEAD points one part's
    /// statistics at an object whose bytes match the HEAD's blake3 but carry
    /// no column-statistics header, so every load refuses it: three loads move
    /// `column_stats_decode_refusals` to 3 and leave
    /// `column_stats_decode_panics` at 0, and the snapshot must read 3 and 0.
    /// A real decode panic cannot be produced from this crate (the catalog's
    /// panicking-job fault is `cfg(test)` inside `ravel-catalog`), so a
    /// `from_catalog` that read the panic counter as a constant 0 would still
    /// pass; one that swapped the two reads, or read the refusals as 0, fails.
    ///
    /// Prove-the-test: swap the two `catalog.column_stats_decode_*()` calls in
    /// `from_catalog` and `refusals` reads 0 against the expected 3.
    #[tokio::test]
    async fn catalog_decode_counters_read_the_live_catalog() {
        use bytes::Bytes;
        use ravel_catalog::{Catalog, CatalogConfig};
        use ravel_object_store::memory::MemoryStore;
        use ravel_object_store::{ObjectStoreBackend, PutOptions};
        use ravel_proto::catalog::v1::{SnapshotColumnStatsPartRef, SnapshotHead, SnapshotPartRef};
        use ravel_types::accounting::QueryAccounting;
        use ravel_types::{Signal, TenantId, TimeRange};

        const NS_PER_HOUR: i64 = 3_600_000_000_000;
        let store = std::sync::Arc::new(MemoryStore::new());
        let tenant = TenantId::new("decode-counter-snapshot").hash();
        let signal = Signal::Logs;
        let prefix = signal.key_prefix();
        let stats_bytes = Bytes::from_static(b"not a column-statistics object");
        let stats_key = format!("t/{}/catalog/{prefix}/cstat/refused.cstat", tenant.to_hex());
        store
            .put(&stats_key, stats_bytes.clone(), PutOptions::default())
            .await
            .expect("put stats object");
        let part_hash = *blake3::hash(b"decode-counter-part").as_bytes();
        let head = SnapshotHead {
            format_version: ravel_catalog::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant.0.to_vec(),
            signal: ravel_commit::signal::to_proto(signal) as u32,
            shard_count: 1,
            watermark_hour: 10,
            parts: vec![SnapshotPartRef {
                key: format!("t/{}/catalog/{prefix}/snap/empty.csnap", tenant.to_hex()),
                blake3: part_hash.to_vec(),
                size: 1,
                entry_count: 0,
                watermark_hour: 10,
                min_hour: 0,
                column_stats: Some(SnapshotColumnStatsPartRef {
                    key: stats_key,
                    blake3: blake3::hash(&stats_bytes).as_bytes().to_vec(),
                    size: stats_bytes.len() as u64,
                    segment_count: 0,
                    part_blake3: vec![part_hash.to_vec()],
                }),
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            }],
            folder_id: uuid::Uuid::new_v4().into_bytes().to_vec(),
            shard_generation_count: 1,
            ..Default::default()
        };
        store
            .put(
                &format!("t/{}/catalog/{prefix}/HEAD", tenant.to_hex()),
                Bytes::from(ravel_catalog::encode_head(&head).expect("encode head")),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let catalog = Catalog::new(store, CatalogConfig::default()).expect("catalog");
        let before = CatalogCountersSnapshot::from_catalog(&catalog);
        assert_eq!(
            (
                before.column_stats_decode_refusals,
                before.column_stats_decode_panics
            ),
            (0, 0)
        );

        let range = TimeRange {
            start_ns: 0,
            end_ns: 50 * NS_PER_HOUR,
        };
        for _ in 0..3 {
            let loaded = catalog
                .load_column_stats(
                    &tenant,
                    signal,
                    range,
                    50 * NS_PER_HOUR,
                    &ravel_catalog::ColumnStatsRequest::summary_only(),
                    &QueryAccounting::new(),
                )
                .await
                .expect("a refused decode degrades rather than failing the load");
            assert!(loaded.is_none(), "the refused object covers nothing");
        }
        assert_eq!(
            (
                catalog.column_stats_decode_refusals(),
                catalog.column_stats_decode_panics()
            ),
            (3, 0),
            "the fixture refuses on every load and never panics"
        );

        let after = CatalogCountersSnapshot::from_catalog(&catalog);
        assert_eq!(
            after.column_stats_decode_refusals, 3,
            "refusals read from the catalog's refusal counter"
        );
        assert_eq!(
            after.column_stats_decode_panics, 0,
            "panics read from the catalog's panic counter"
        );
        assert_eq!(
            after.column_stats_decoded_bytes, 0,
            "an object the reader refused to decode adds no decoded bytes"
        );
    }

    /// Issue #3244: a column-statistics load the memory budget refuses is
    /// read off the live `Catalog` as a budget skip, not as a decode refusal.
    /// Under a zero budget a real `.cstat` cannot reserve its one segment, so
    /// the load leaves the part uncovered and the snapshot reads 1 and 0.
    ///
    /// Prove-the-test: read `column_stats_decode_refusals()` into
    /// `column_stats_budget_skips` in `from_catalog` and the skip count reads
    /// 0 against the expected 1.
    #[tokio::test]
    async fn column_stats_budget_skips_read_the_live_catalog() {
        use ravel_catalog::{Catalog, CatalogConfig};
        use ravel_object_store::memory::MemoryStore;
        use ravel_types::accounting::QueryAccounting;
        use ravel_types::{TenantId, TimeRange};

        const NS_PER_HOUR: i64 = 3_600_000_000_000;
        let tenant = TenantId::new("column-stats-budget-skip").hash();
        let store = std::sync::Arc::new(MemoryStore::new());
        install_real_column_stats(&store, tenant).await;
        let budget = std::sync::Arc::new(ravel_memory::MemoryBudget::new(0));
        let catalog = Catalog::new(std::sync::Arc::clone(&store) as _, CatalogConfig::default())
            .expect("catalog")
            .with_memory_budget(std::sync::Arc::clone(&budget));
        assert_eq!(
            CatalogCountersSnapshot::from_catalog(&catalog).column_stats_budget_skips,
            0
        );

        let loaded = catalog
            .load_column_stats(
                &tenant,
                Signal::Logs,
                TimeRange {
                    start_ns: 0,
                    end_ns: 50 * NS_PER_HOUR,
                },
                50 * NS_PER_HOUR,
                &ravel_catalog::ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("a refused reservation degrades rather than failing the load");
        assert!(loaded.is_none(), "the refused part is left uncovered");

        let after = CatalogCountersSnapshot::from_catalog(&catalog);
        assert_eq!(after.column_stats_budget_skips, 1);
        assert_eq!(after.column_stats_decode_refusals, 0);
        assert_eq!(after.column_stats_decoded_bytes, 0);
        assert_eq!(budget.reserved(), 0);
    }

    /// Write a folded `Signal::Logs` HEAD for `tenant` whose one part points
    /// at a real per-part v3 `.cstat` object, built by the public encoder.
    /// Returns the object's declared `body_uncompressed_len` and its wire
    /// length, which differ, so a counter fed the wrong one is caught.
    async fn install_real_column_stats(
        store: &ravel_object_store::memory::MemoryStore,
        tenant: ravel_types::TenantHash,
    ) -> (u64, u64) {
        use bytes::Bytes;
        use ravel_object_store::{ObjectStoreBackend, PutOptions};
        use ravel_proto::catalog::v1::{
            ColumnStat, ColumnStatsSegment, ColumnValue, DictEntry, SnapshotColumnStatsPartRef,
            SnapshotHead, SnapshotPartRef, column_value::Kind,
        };

        let signal = Signal::Logs;
        let signal_num = ravel_commit::signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();
        let part_hash = *blake3::hash(b"decoded-bytes-part").as_bytes();
        let i64_value = |value: i64| ColumnValue {
            kind: Some(Kind::I64(value)),
        };
        let segments = vec![ColumnStatsSegment {
            ingest_hour_bucket: 1,
            shard: 0,
            writer_id: part_hash.to_vec(),
            writer_epoch: 1,
            writer_seq: 1,
            columns: vec![ColumnStat {
                name: "status".to_string(),
                declared_type: 2,
                non_null_count: 4,
                null_count: 0,
                min: Some(i64_value(200)),
                max: Some(i64_value(503)),
                dictionary_present: true,
                dictionary: [200, 404, 500, 503]
                    .into_iter()
                    .map(|value| DictEntry {
                        value: Some(i64_value(value)),
                        count: 1,
                    })
                    .collect(),
                sum: Some(1607),
            }],
        }];
        let stats_bytes = ravel_catalog::encode_column_stats_v3(
            tenant.0,
            signal_num,
            part_hash,
            &segments,
            ravel_catalog::DEFAULT_MAX_COLUMN_STATS_BYTES,
        )
        .expect("encode v3 column stats");
        let stats_key = format!("t/{}/catalog/{prefix}/cstat/real.cstat", tenant.to_hex());
        store
            .put(
                &stats_key,
                Bytes::from(stats_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put stats object");
        let head = SnapshotHead {
            format_version: ravel_catalog::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant.0.to_vec(),
            signal: signal_num,
            shard_count: 1,
            watermark_hour: 10,
            parts: vec![SnapshotPartRef {
                key: format!("t/{}/catalog/{prefix}/snap/empty.csnap", tenant.to_hex()),
                blake3: part_hash.to_vec(),
                size: 1,
                entry_count: 0,
                watermark_hour: 10,
                min_hour: 0,
                column_stats: Some(SnapshotColumnStatsPartRef {
                    key: stats_key,
                    blake3: blake3::hash(&stats_bytes).as_bytes().to_vec(),
                    size: stats_bytes.len() as u64,
                    segment_count: 1,
                    part_blake3: vec![part_hash.to_vec()],
                }),
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            }],
            folder_id: uuid::Uuid::new_v4().into_bytes().to_vec(),
            shard_generation_count: 1,
            ..Default::default()
        };
        store
            .put(
                &format!("t/{}/catalog/{prefix}/HEAD", tenant.to_hex()),
                Bytes::from(ravel_catalog::encode_head(&head).expect("encode head")),
                PutOptions::default(),
            )
            .await
            .expect("put head");
        let body_uncompressed_len = ravel_catalog::decode_column_stats_header(&stats_bytes)
            .expect("the object just written has a readable header")
            .header
            .body_uncompressed_len;
        (body_uncompressed_len, stats_bytes.len() as u64)
    }

    const DECODED_CACHE_NS_PER_HOUR: i64 = 3_600_000_000_000;
    const DECODED_CACHE_SEALED_HOUR: u32 = 500_000;

    /// A `now_ns` at which [`DECODED_CACHE_SEALED_HOUR`] is sealed under the
    /// default fold margins.
    fn decoded_cache_now_ns() -> i64 {
        (i64::from(DECODED_CACHE_SEALED_HOUR) + 1) * DECODED_CACHE_NS_PER_HOUR
            + ravel_catalog::DEFAULT_MAX_FLUSH_LIFETIME_NS
            + ravel_catalog::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
            + ravel_catalog::DEFAULT_FOLD_SAFETY_MARGIN_NS
    }

    fn decoded_cache_range() -> ravel_types::TimeRange {
        ravel_types::TimeRange {
            start_ns: i64::from(DECODED_CACHE_SEALED_HOUR) * DECODED_CACHE_NS_PER_HOUR,
            end_ns: (i64::from(DECODED_CACHE_SEALED_HOUR) + 1) * DECODED_CACHE_NS_PER_HOUR - 1,
        }
    }

    /// Publish `segments` metrics flushes for `tenant` in
    /// [`DECODED_CACHE_SEALED_HOUR`], one commit record each, unfolded.
    async fn publish_decoded_cache_segments(
        store: &std::sync::Arc<ravel_object_store::memory::MemoryStore>,
        tenant: ravel_types::TenantHash,
        segments: u64,
    ) {
        use bytes::Bytes;
        use ravel_commit::publish::{self, RetryPolicy};
        use ravel_commit::record::{self, NewCommitRecord};

        let created =
            (i64::from(DECODED_CACHE_SEALED_HOUR) + 1) * DECODED_CACHE_NS_PER_HOUR - 1_000;
        for seq in 1..=segments {
            let writer_id = uuid::Uuid::new_v4();
            let payload = format!("segment-{seq}-{writer_id}").into_bytes();
            let commit = record::build(NewCommitRecord {
                tenant_hash: tenant,
                signal: Signal::Metrics,
                shard: 0,
                writer_id,
                writer_epoch: 1,
                writer_seq: seq,
                object_size: payload.len() as u64,
                content_hash: *blake3::hash(&payload).as_bytes(),
                sample_count: 1,
                series_count: 1,
                min_event_ts_ns: created - 1_000,
                max_event_ts_ns: created,
                min_ingest_ts_ns: created - 1_000,
                max_ingest_ts_ns: created,
                segment_format_version: 1,
                created_unix_ns: created,
                ingest_hour_bucket: DECODED_CACHE_SEALED_HOUR,
            })
            .expect("valid commit record");
            let data_key =
                ravel_commit::keys::reconstruct_data_key(&commit).expect("data object key");
            publish::put_data_object(store.as_ref(), &data_key, Bytes::from(payload))
                .await
                .expect("put data object");
            publish::publish(store.as_ref(), &commit, &RetryPolicy::default())
                .await
                .expect("publish commit record");
        }
    }

    /// [`publish_decoded_cache_segments`], then fold them into a one-part
    /// snapshot. Returns the part's declared `entries_uncompressed_len`, the
    /// bytes a resolve's decode reserves for it, read off the stored object.
    async fn fold_decoded_cache_part(
        store: &std::sync::Arc<ravel_object_store::memory::MemoryStore>,
        tenant: ravel_types::TenantHash,
        segments: u64,
    ) -> u64 {
        use ravel_object_store::{GetRange, ObjectStoreBackend};

        publish_decoded_cache_segments(store, tenant, segments).await;
        ravel_catalog::Catalog::new(
            std::sync::Arc::clone(store) as _,
            ravel_catalog::CatalogConfig {
                shard_count: 1,
                ..ravel_catalog::CatalogConfig::default()
            },
        )
        .expect("fold catalog")
        .fold(
            &tenant,
            Signal::Metrics,
            uuid::Uuid::new_v4(),
            decoded_cache_now_ns(),
            &[],
            None,
        )
        .await
        .expect("fold produces a snapshot HEAD");

        let head_bytes = store
            .get(
                &crate::fold::head_key(&tenant, Signal::Metrics),
                GetRange::Full,
            )
            .await
            .expect("HEAD present")
            .data;
        let head = ravel_catalog::decode_head(&head_bytes).expect("HEAD decodes");
        assert_eq!(head.parts.len(), 1, "the fixture folds exactly one part");
        let part_bytes = store
            .get(&head.parts[0].key, GetRange::Full)
            .await
            .expect("part present")
            .data;
        ravel_catalog::decode_part(&part_bytes, &ravel_catalog::PartLimits::default())
            .expect("part decodes")
            .header
            .entries_uncompressed_len
    }

    /// Bind a postings object (one name, `any_metric`, over the part's one
    /// entry) to `tenant`'s one folded part and re-point its HEAD at it, so a
    /// pruned resolve for `any_metric` decodes it. Returns its declared
    /// `body_uncompressed_len`.
    async fn install_decoded_cache_postings(
        store: &ravel_object_store::memory::MemoryStore,
        tenant: ravel_types::TenantHash,
    ) -> u64 {
        use bytes::Bytes;
        use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};

        let head_key = crate::fold::head_key(&tenant, Signal::Metrics);
        let head_bytes = store
            .get(&head_key, GetRange::Full)
            .await
            .expect("HEAD present")
            .data;
        let mut head = ravel_catalog::decode_head(&head_bytes).expect("HEAD decodes");
        let part_blake3: [u8; 32] = head.parts[0]
            .blake3
            .clone()
            .try_into()
            .expect("32-byte part blake3");
        let postings_bytes = ravel_catalog::encode_postings(
            tenant.0,
            ravel_commit::signal::to_proto(Signal::Metrics) as u32,
            &[part_blake3],
            1,
            &[ravel_catalog::NamePostings {
                name: "any_metric".to_string(),
                ordinals: vec![0],
            }],
        )
        .expect("encode postings");
        let postings_len = ravel_catalog::decode_postings(
            &postings_bytes,
            &ravel_catalog::PostingsLimits::default(),
            &[part_blake3],
        )
        .expect("postings decode")
        .header
        .body_uncompressed_len;
        let postings_key = format!("postings-decoded-cache-{}", tenant.to_hex());
        store
            .put(
                &postings_key,
                Bytes::from(postings_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put postings");
        head.postings = Some(ravel_proto::catalog::v1::SnapshotPostingsRef {
            key: postings_key,
            blake3: blake3::hash(&postings_bytes).as_bytes().to_vec(),
            size: postings_bytes.len() as u64,
            name_count: 1,
            part_blake3: vec![part_blake3.to_vec()],
        });
        store
            .put(
                &head_key,
                Bytes::from(ravel_catalog::encode_head(&head).expect("encode head")),
                PutOptions::default(),
            )
            .await
            .expect("put head");
        postings_len
    }

    /// The `ravel_catalog_` lines `render_catalog_family` writes for
    /// `catalog` in `Mode::Query`.
    fn rendered_catalog_lines(catalog: &ravel_catalog::Catalog) -> Vec<String> {
        let mut out = String::new();
        render_catalog_family(
            &mut out,
            Mode::Query,
            &CatalogCountersSnapshot::from_catalog(catalog),
        );
        out.lines().map(str::to_string).collect()
    }

    /// The lines of `lines` that are samples of `family`, header lines
    /// excluded.
    fn samples_of(lines: &[String], family: &str) -> Vec<String> {
        let prefix = format!("{family}{{");
        lines
            .iter()
            .filter(|line| line.starts_with(&prefix))
            .cloned()
            .collect()
    }

    /// Publish `l0s` metrics flushes for `tenant` in ingest hour `hour`, one
    /// commit record each, unfolded, and, when `compacted` is above 0, an L1
    /// compaction record in the same bucket naming the first `compacted` of
    /// them as its inputs.
    async fn publish_record_cache_bucket(
        store: &ravel_object_store::memory::MemoryStore,
        tenant: ravel_types::TenantHash,
        hour: u32,
        l0s: u64,
        compacted: usize,
    ) {
        use prost::Message as _;
        use ravel_commit::publish::{self, RetryPolicy};
        use ravel_commit::record::{self, NewCommitRecord};
        use ravel_object_store::{ObjectStoreBackend as _, PutOptions};
        use ravel_proto::commit::v1::{CompactionInputIdentity, CompactionPart, CompactionRecord};

        let start = i64::from(hour) * DECODED_CACHE_NS_PER_HOUR;
        let mut inputs = Vec::new();
        for seq in 1..=l0s {
            let created = start + DECODED_CACHE_NS_PER_HOUR / 2 + i64::try_from(seq).expect("seq");
            let writer_id = uuid::Uuid::new_v4();
            let payload = format!("segment-{hour}-{seq}-{writer_id}").into_bytes();
            let commit = record::build(NewCommitRecord {
                tenant_hash: tenant,
                signal: Signal::Metrics,
                shard: 0,
                writer_id,
                writer_epoch: 1,
                writer_seq: seq,
                object_size: payload.len() as u64,
                content_hash: *blake3::hash(&payload).as_bytes(),
                sample_count: 1,
                series_count: 1,
                min_event_ts_ns: created - 1_000,
                max_event_ts_ns: created,
                min_ingest_ts_ns: created - 1_000,
                max_ingest_ts_ns: created,
                segment_format_version: 1,
                created_unix_ns: created,
                ingest_hour_bucket: hour,
            })
            .expect("valid commit record");
            publish::publish(store, &commit, &RetryPolicy::default())
                .await
                .expect("publish commit record");
            inputs.push(commit);
        }
        if compacted == 0 {
            return;
        }
        let compaction = CompactionRecord {
            format_version: 1,
            tenant_hash: tenant.0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            shard: 0,
            ingest_hour_bucket: hour,
            level: 1,
            inputs: inputs
                .iter()
                .take(compacted)
                .map(|commit| CompactionInputIdentity {
                    writer_id: commit.writer_id.clone(),
                    writer_epoch: commit.writer_epoch,
                    writer_seq: commit.writer_seq,
                })
                .collect(),
            input_set_hash: vec![0x3c; 32],
            parts: vec![CompactionPart {
                part_index: 0,
                first_series_id: vec![0u8; 16],
                last_series_id: vec![0xff; 16],
                content_hash: vec![0x5d; 32],
                object_size: 4096,
                sample_count: 2,
                series_count: 1,
                run_count: 2,
                min_event_ts_ns: inputs[0].min_event_ts_ns,
                max_event_ts_ns: inputs[compacted - 1].max_event_ts_ns,
                segment_format_version: 1,
                declared_column_stats: Vec::new(),
            }],
            created_unix_ns: start + DECODED_CACHE_NS_PER_HOUR - 1,
            superseded_record_key: String::new(),
            count_index: None,
        };
        let key = ravel_commit::keys::compaction_record_key_for(&compaction)
            .expect("compaction record key");
        store
            .put(
                &key,
                compaction.encode_to_vec().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put compaction record");
    }

    /// The range covering ingest hour `hour`.
    fn record_cache_hour_range(hour: u32) -> ravel_types::TimeRange {
        ravel_types::TimeRange {
            start_ns: i64::from(hour) * DECODED_CACHE_NS_PER_HOUR,
            end_ns: (i64::from(hour) + 1) * DECODED_CACHE_NS_PER_HOUR - 1,
        }
    }

    /// Issue #3244: after one pruned resolve on the server's default
    /// (unlimited) catalog budget, `/metrics` renders exactly one
    /// `ravel_catalog_decoded_cache_reserved_bytes` sample per cache, each
    /// the declared uncompressed length of the one object that cache holds,
    /// and both reservation counters at 0.
    ///
    /// Prove-the-test: render `decoded_part_cache_reserved_bytes` under the
    /// `cache="postings"` label too and the postings line reads the part's
    /// 99 bytes against the postings object's 13.
    #[tokio::test]
    async fn decoded_cache_reserved_bytes_render_one_line_per_cache() {
        let tenant = ravel_types::TenantHash([0x51; 16]);
        let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
        let part_len = fold_decoded_cache_part(&store, tenant, 1).await;
        let postings_len = install_decoded_cache_postings(&store, tenant).await;
        assert_ne!(
            part_len, postings_len,
            "the fixture tells the two caches' figures apart"
        );
        let catalog = ravel_catalog::Catalog::new(
            std::sync::Arc::clone(&store) as _,
            ravel_catalog::CatalogConfig {
                shard_count: 1,
                ..ravel_catalog::CatalogConfig::default()
            },
        )
        .expect("catalog");
        let family = "ravel_catalog_decoded_cache_reserved_bytes";
        assert_eq!(
            samples_of(&rendered_catalog_lines(&catalog), family),
            vec![
                format!("{family}{{mode=\"query\",cache=\"part\"}} 0"),
                format!("{family}{{mode=\"query\",cache=\"postings\"}} 0"),
            ]
        );

        let snapshot = catalog
            .resolve_pruned(
                &tenant,
                Signal::Metrics,
                decoded_cache_range(),
                &[],
                decoded_cache_now_ns(),
                Some("any_metric"),
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1);

        let lines = rendered_catalog_lines(&catalog);
        assert_eq!(
            samples_of(&lines, family),
            vec![
                format!("{family}{{mode=\"query\",cache=\"part\"}} {part_len}"),
                format!("{family}{{mode=\"query\",cache=\"postings\"}} {postings_len}"),
            ]
        );
        assert_eq!(
            lines
                .iter()
                .filter(|line| *line == &format!("# TYPE {family} gauge"))
                .count(),
            1
        );
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.starts_with(&format!("# HELP {family} ")))
                .count(),
            1
        );
        assert_eq!(
            samples_of(&lines, "ravel_catalog_decode_reserve_retries_total"),
            vec!["ravel_catalog_decode_reserve_retries_total{mode=\"query\"} 0".to_string()]
        );
        assert_eq!(
            samples_of(&lines, "ravel_catalog_decoded_cache_memory_evictions_total"),
            vec![
                "ravel_catalog_decoded_cache_memory_evictions_total{mode=\"query\"} 0".to_string()
            ]
        );
    }

    /// Issue #3513: after a resolve over `RECORDS` unfolded commit records and
    /// an L1 compaction record over two of them, `/metrics` renders the
    /// record-cache gauges from the live catalog: the commit cache holds
    /// `RECORDS` entries charged 896 bytes each (864 for the record, 32 for
    /// its derivation slot), and the compaction cache holds the one L1 record,
    /// charged 902 bytes.
    ///
    /// Prove-the-test: render `entries * RECORD_CACHE_ENTRY_BYTES` as the held
    /// bytes and the commit line reads 5400 against 5376, the compaction line
    /// 900 against 902.
    #[tokio::test]
    async fn record_cache_gauges_render_the_live_catalogs_charged_bytes() {
        const RECORDS: u64 = 6;
        const COMPACTION_CHARGE: u64 = 902;
        let tenant = ravel_types::TenantHash([0x71; 16]);
        let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
        publish_record_cache_bucket(&store, tenant, DECODED_CACHE_SEALED_HOUR, RECORDS, 2).await;
        let catalog = ravel_catalog::Catalog::new(
            std::sync::Arc::clone(&store) as _,
            ravel_catalog::CatalogConfig {
                shard_count: 1,
                ..ravel_catalog::CatalogConfig::default()
            },
        )
        .expect("catalog");
        let held = "ravel_catalog_record_cache_held_bytes";
        let entries = "ravel_catalog_record_cache_entries";
        let lines = rendered_catalog_lines(&catalog);
        for family in [held, entries] {
            assert_eq!(
                samples_of(&lines, family),
                vec![
                    format!("{family}{{mode=\"query\",cache=\"commit\"}} 0"),
                    format!("{family}{{mode=\"query\",cache=\"compaction\"}} 0"),
                ]
            );
        }

        let snapshot = catalog
            .resolve(
                &tenant,
                Signal::Metrics,
                decoded_cache_range(),
                &[],
                decoded_cache_now_ns(),
            )
            .await
            .expect("resolve");
        assert_eq!(
            snapshot.segments.len(),
            RECORDS as usize - 1,
            "the L1 part replaces its two inputs"
        );

        let charged = 896 * RECORDS;
        assert_ne!(
            charged,
            RECORDS * ravel_catalog::RECORD_CACHE_ENTRY_BYTES,
            "the fixture tells charged bytes from the planning rate"
        );
        assert_ne!(
            COMPACTION_CHARGE,
            ravel_catalog::RECORD_CACHE_ENTRY_BYTES,
            "the fixture tells the compaction charge from the planning rate"
        );
        let lines = rendered_catalog_lines(&catalog);
        assert_eq!(
            samples_of(&lines, held),
            vec![
                format!("{held}{{mode=\"query\",cache=\"commit\"}} {charged}"),
                format!("{held}{{mode=\"query\",cache=\"compaction\"}} {COMPACTION_CHARGE}"),
            ]
        );
        assert_eq!(
            samples_of(&lines, entries),
            vec![
                format!("{entries}{{mode=\"query\",cache=\"commit\"}} {RECORDS}"),
                format!("{entries}{{mode=\"query\",cache=\"compaction\"}} 1"),
            ]
        );
        for family in [held, entries] {
            for header in [
                format!("# TYPE {family} gauge"),
                format!("# HELP {family} "),
            ] {
                assert_eq!(
                    lines
                        .iter()
                        .filter(|line| line.starts_with(header.as_str()))
                        .count(),
                    1,
                    "exactly one `{header}` line"
                );
            }
        }
    }

    /// The `ravel_catalog_record_cache_{hits,misses,evictions}_total` samples
    /// `render_catalog_family` writes in `Mode::Query`, in render order, for
    /// each cache's `[hits, misses, tenant_ceiling evictions, process_budget
    /// evictions]`.
    fn record_cache_counter_samples(commit: [u64; 4], compaction: [u64; 4]) -> Vec<String> {
        let caches = [("commit", commit), ("compaction", compaction)];
        let mut lines = Vec::new();
        for (family, at) in [("hits", 0), ("misses", 1)] {
            for (cache, values) in caches {
                lines.push(format!(
                    "ravel_catalog_record_cache_{family}_total{{mode=\"query\",cache=\"{cache}\"}} {}",
                    values[at]
                ));
            }
        }
        for (cache, values) in caches {
            for (reason, at) in [("tenant_ceiling", 2), ("process_budget", 3)] {
                lines.push(format!(
                    "ravel_catalog_record_cache_evictions_total{{mode=\"query\",cache=\"{cache}\",\
                     reason=\"{reason}\"}} {}",
                    values[at]
                ));
            }
        }
        lines
    }

    /// ADR-3513, process-wide budget amendment: the record caches' hit, miss
    /// and eviction counters render from the live catalog. Within each cache
    /// the four samples differ, and each family's two caches differ, so a
    /// sample read off the wrong counter, the wrong cache or the wrong reason
    /// does not match.
    ///
    /// The catalog holds each tenant's caches to 3 entries and 2,700 bytes
    /// apiece (a commit entry here is charged 896 bytes, so the commit cache
    /// holds 3; a compaction entry over two inputs 902, so the compaction
    /// cache holds 2), under a process budget of 4,492 bytes with a 1-byte
    /// floor, so a cache holding two entries or more can give one up to the
    /// budget. With no ingest lag a resolve lists no hour before its own, and
    /// each hour is published just before its first resolve, so each resolve
    /// lists one bucket of one tenant. It looks every listed commit record up
    /// once and every compaction record up twice; on a cold bucket the second
    /// lookup is a hit.
    ///
    /// - Tenant A, hour 1: 4 commit records and a compaction record over two
    ///   of them. Commit: 4 misses, 1 eviction to the ceiling. Compaction: 1
    ///   miss, 1 hit.
    /// - Tenant A, hours 2 to 5: 2 commit records and a compaction record over
    ///   both, each hour. Commit: 2 misses and 2 ceiling evictions an hour.
    ///   Compaction: 1 miss and 1 hit an hour, and from hour 3 on a third
    ///   record evicts the oldest to the ceiling. Tenant A then holds
    ///   3 × 896 + 2 × 902 = 4,492 bytes, the whole budget.
    /// - Tenant A, hour 5 again: 2 commit hits, 2 compaction hits.
    /// - Tenant B: 3 commit records, 3 misses. Each admission takes the
    ///   process total over the budget and evicts the least recently used
    ///   entry of a cache that can give one up: A's hour-4 commit record, then
    ///   A's hour-4 compaction record, then one of A's hour-5 commit records.
    /// - Tenant B again: 3 commit hits.
    #[tokio::test]
    async fn record_cache_counters_render_the_live_catalogs_lookups() {
        let a = ravel_types::TenantHash([0x72; 16]);
        let b = ravel_types::TenantHash([0x73; 16]);
        let last = DECODED_CACHE_SEALED_HOUR;
        let first = last - 4;
        let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
        let catalog = ravel_catalog::Catalog::new(
            std::sync::Arc::clone(&store) as _,
            ravel_catalog::CatalogConfig {
                shard_count: 1,
                max_ingest_lag_ns: 0,
                cache_capacity_per_tenant: 3,
                record_cache_budget: Some(ravel_catalog::RecordCacheBudget {
                    process_max_bytes: 4_492,
                    floor_bytes_per_cache: 1,
                    per_tenant_ceiling: true,
                }),
                ..ravel_catalog::CatalogConfig::default()
            },
        )
        .expect("catalog");
        let resolve = |tenant: ravel_types::TenantHash, hour: u32| {
            let catalog = &catalog;
            async move {
                catalog
                    .resolve(
                        &tenant,
                        Signal::Metrics,
                        record_cache_hour_range(hour),
                        &[],
                        decoded_cache_now_ns(),
                    )
                    .await
                    .expect("resolve")
                    .segments
                    .len()
            }
        };
        let counters = |lines: &[String]| {
            [
                "ravel_catalog_record_cache_hits_total",
                "ravel_catalog_record_cache_misses_total",
                "ravel_catalog_record_cache_evictions_total",
            ]
            .iter()
            .flat_map(|family| samples_of(lines, family))
            .collect::<Vec<_>>()
        };

        publish_record_cache_bucket(&store, a, first, 4, 2).await;
        assert_eq!(resolve(a, first).await, 3, "one L1 part and 2 L0s");
        for hour in first + 1..=last {
            publish_record_cache_bucket(&store, a, hour, 2, 2).await;
            assert_eq!(resolve(a, hour).await, 1, "the L1 part alone");
        }
        let lines = rendered_catalog_lines(&catalog);
        assert_eq!(
            counters(&lines),
            record_cache_counter_samples([0, 12, 9, 0], [5, 5, 3, 0])
        );
        assert_eq!(
            samples_of(&lines, "ravel_catalog_record_cache_held_bytes"),
            vec![
                "ravel_catalog_record_cache_held_bytes{mode=\"query\",cache=\"commit\"} 2688",
                "ravel_catalog_record_cache_held_bytes{mode=\"query\",cache=\"compaction\"} 1804",
            ],
            "tenant A fills the 4,492-byte budget"
        );

        assert_eq!(resolve(a, last).await, 1);
        assert_eq!(
            counters(&rendered_catalog_lines(&catalog)),
            record_cache_counter_samples([2, 12, 9, 0], [7, 5, 3, 0])
        );

        publish_record_cache_bucket(&store, b, last, 3, 0).await;
        assert_eq!(resolve(b, last).await, 3);
        assert_eq!(
            counters(&rendered_catalog_lines(&catalog)),
            record_cache_counter_samples([2, 15, 9, 2], [7, 5, 3, 1])
        );

        assert_eq!(resolve(b, last).await, 3);
        let lines = rendered_catalog_lines(&catalog);
        assert_eq!(
            counters(&lines),
            record_cache_counter_samples([5, 15, 9, 2], [7, 5, 3, 1])
        );
        for family in [
            "ravel_catalog_record_cache_hits_total",
            "ravel_catalog_record_cache_misses_total",
            "ravel_catalog_record_cache_evictions_total",
        ] {
            for header in [
                format!("# TYPE {family} counter"),
                format!("# HELP {family} "),
            ] {
                assert_eq!(
                    lines
                        .iter()
                        .filter(|line| line.starts_with(header.as_str()))
                        .count(),
                    1,
                    "exactly one `{header}` line"
                );
            }
        }
    }

    /// ADR-3513, record-cache charge amendment: the declined counter renders
    /// from the live catalog, one sample per cache. The catalog's memory
    /// budget has no room left, so each of tenant A's 3 commit records is
    /// declined; no compaction record is resolved, so that cache reads 0.
    ///
    /// RED: leave the `ravel_catalog_record_cache_declined_total` family out
    /// of `render_catalog_family` and no sample renders; read the commit
    /// counter for both caches and the compaction sample reads 3.
    #[tokio::test]
    async fn record_cache_declined_counter_renders_from_the_live_catalog() {
        let a = ravel_types::TenantHash([0x74; 16]);
        let last = DECODED_CACHE_SEALED_HOUR;
        let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
        let budget = std::sync::Arc::new(ravel_memory::MemoryBudget::new(1_000));
        let _holder = budget.reserve(1_000).expect("fills the budget");
        let catalog = ravel_catalog::Catalog::new(
            std::sync::Arc::clone(&store) as _,
            ravel_catalog::CatalogConfig {
                shard_count: 1,
                max_ingest_lag_ns: 0,
                ..ravel_catalog::CatalogConfig::default()
            },
        )
        .expect("catalog")
        .with_memory_budget(std::sync::Arc::clone(&budget));
        publish_record_cache_bucket(&store, a, last, 3, 0).await;
        let resolved = catalog
            .resolve(
                &a,
                Signal::Metrics,
                record_cache_hour_range(last),
                &[],
                decoded_cache_now_ns(),
            )
            .await
            .expect("a declined admission fails nothing");
        assert_eq!(resolved.segments.len(), 3);

        let lines = rendered_catalog_lines(&catalog);
        let family = "ravel_catalog_record_cache_declined_total";
        assert_eq!(
            samples_of(&lines, family),
            vec![
                format!("{family}{{mode=\"query\",cache=\"commit\"}} 3"),
                format!("{family}{{mode=\"query\",cache=\"compaction\"}} 0"),
            ]
        );
        for header in [
            format!("# TYPE {family} counter"),
            format!("# HELP {family} "),
        ] {
            assert_eq!(
                lines
                    .iter()
                    .filter(|line| line.starts_with(header.as_str()))
                    .count(),
                1,
                "exactly one `{header}` line"
            );
        }
    }

    /// Issue #3244: one eviction pass on a finite catalog budget reaches the
    /// rendered text. Tenants A and B each fold a one-segment part and C a
    /// two-segment one, under a budget that holds A and B together, or C
    /// alone, but not C beside either. C's resolve is refused, its one pass
    /// drops both A's and B's parts, and the one retry admits it: evictions
    /// 2, retries 1, and the part gauge holds C's part alone.
    ///
    /// Prove-the-test: render `decode_reserve_retries` for the evictions
    /// counter as well and it reads 1 against 2.
    #[tokio::test]
    async fn decoded_cache_eviction_counters_render_one_pass() {
        let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
        let a = ravel_types::TenantHash([0x61; 16]);
        let b = ravel_types::TenantHash([0x62; 16]);
        let c = ravel_types::TenantHash([0x63; 16]);
        let a_len = fold_decoded_cache_part(&store, a, 1).await;
        let b_len = fold_decoded_cache_part(&store, b, 1).await;
        let c_len = fold_decoded_cache_part(&store, c, 2).await;
        assert!(
            c_len > a_len && c_len > b_len,
            "the two-segment part is the larger: {a_len} {b_len} {c_len}"
        );

        let limit = (a_len + b_len).max(c_len);
        let budget = std::sync::Arc::new(ravel_memory::MemoryBudget::new(limit));
        let catalog = ravel_catalog::Catalog::new(
            std::sync::Arc::clone(&store) as _,
            ravel_catalog::CatalogConfig {
                shard_count: 1,
                ..ravel_catalog::CatalogConfig::default()
            },
        )
        .expect("catalog")
        .with_memory_budget(std::sync::Arc::clone(&budget));
        for (tenant, segments) in [(a, 1), (b, 1), (c, 2)] {
            let snapshot = catalog
                .resolve(
                    &tenant,
                    Signal::Metrics,
                    decoded_cache_range(),
                    &[],
                    decoded_cache_now_ns(),
                )
                .await
                .expect("every tenant resolves within the budget");
            assert_eq!(snapshot.segments.len(), segments);
        }
        assert_eq!(budget.reserved(), c_len);

        let lines = rendered_catalog_lines(&catalog);
        assert_eq!(
            samples_of(&lines, "ravel_catalog_decoded_cache_memory_evictions_total"),
            vec![
                "ravel_catalog_decoded_cache_memory_evictions_total{mode=\"query\"} 2".to_string()
            ]
        );
        assert_eq!(
            samples_of(&lines, "ravel_catalog_decode_reserve_retries_total"),
            vec!["ravel_catalog_decode_reserve_retries_total{mode=\"query\"} 1".to_string()]
        );
        assert_eq!(
            samples_of(&lines, "ravel_catalog_decoded_cache_reserved_bytes"),
            vec![
                format!(
                    "ravel_catalog_decoded_cache_reserved_bytes{{mode=\"query\",cache=\"part\"}} {c_len}"
                ),
                "ravel_catalog_decoded_cache_reserved_bytes{mode=\"query\",cache=\"postings\"} 0"
                    .to_string(),
            ]
        );
    }

    /// Issue #3244: the column-statistics cache and decoded-bytes figures are
    /// read off the live `Catalog`. Under a 1-byte cache budget a real `.cstat`
    /// decodes and is refused admission, so refusals goes 0 to 1 and decoded
    /// bytes rises by exactly the object's `body_uncompressed_len`. Under the
    /// default budget the same object is admitted: the first load decodes it,
    /// the second is a cache hit and leaves decoded bytes where the first put
    /// it, and held bytes equals the cached entry's `heap_bytes`.
    ///
    /// Prove-the-test: adding the cached entry's `heap_bytes` on the cache-hit
    /// return in `Catalog::load_column_stats` reads 243 against 106 after the
    /// second load; feeding the object's wire length in place of
    /// `body_uncompressed_len` reads 192 against 106 after the first.
    #[tokio::test]
    async fn column_stats_cache_and_decoded_bytes_read_the_live_catalog() {
        use ravel_catalog::{Catalog, CatalogConfig};
        use ravel_object_store::memory::MemoryStore;
        use ravel_types::accounting::QueryAccounting;
        use ravel_types::{TenantId, TimeRange};

        const NS_PER_HOUR: i64 = 3_600_000_000_000;
        let range = TimeRange {
            start_ns: 0,
            end_ns: 50 * NS_PER_HOUR,
        };
        let tenant = TenantId::new("column-stats-cache-snapshot").hash();
        let store = std::sync::Arc::new(MemoryStore::new());
        let (body_len, wire_len) = install_real_column_stats(&store, tenant).await;
        assert_ne!(
            body_len, wire_len,
            "the fixture tells the two byte kinds apart"
        );

        let refusing = Catalog::new(
            std::sync::Arc::clone(&store) as _,
            CatalogConfig {
                column_stats_cache_max_bytes: 1,
                ..CatalogConfig::default()
            },
        )
        .expect("catalog");
        let before = CatalogCountersSnapshot::from_catalog(&refusing);
        assert_eq!(
            (
                before.column_stats_cache_refusals,
                before.column_stats_decoded_bytes
            ),
            (0, 0)
        );
        refusing
            .load_column_stats(
                &tenant,
                Signal::Logs,
                range,
                50 * NS_PER_HOUR,
                &ravel_catalog::ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load")
            .expect("the real object covers the window");
        let after = CatalogCountersSnapshot::from_catalog(&refusing);
        assert_eq!(after.column_stats_cache_refusals, 1);
        assert_eq!(after.column_stats_cache_evictions, 0);
        assert_eq!(after.column_stats_cache_held_bytes, 0);
        assert_eq!(after.column_stats_decoded_bytes, body_len);

        let admitting = Catalog::new(std::sync::Arc::clone(&store) as _, CatalogConfig::default())
            .expect("catalog");
        let first = admitting
            .load_column_stats(
                &tenant,
                Signal::Logs,
                range,
                50 * NS_PER_HOUR,
                &ravel_catalog::ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load")
            .expect("the real object covers the window");
        assert_eq!(
            CatalogCountersSnapshot::from_catalog(&admitting).column_stats_decoded_bytes,
            body_len,
            "the first load decodes the object once"
        );
        let second = admitting
            .load_column_stats(
                &tenant,
                Signal::Logs,
                range,
                50 * NS_PER_HOUR,
                &ravel_catalog::ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load")
            .expect("the cached object covers the window");
        // Each load assembles its own carrier over the cached part entries, so
        // a cache hit shows as the second load's records being the first's.
        let records = |loaded: &ravel_catalog::LoadedColumnStats| {
            let mut records: Vec<_> = loaded
                .content_hash_segments()
                .map(|(hash, segment)| (*hash, std::ptr::from_ref(segment)))
                .collect();
            records.sort_unstable();
            records
        };
        assert!(!records(&first).is_empty(), "the load holds records");
        assert_eq!(
            records(&first),
            records(&second),
            "the second load is served from the cache"
        );
        let cached = CatalogCountersSnapshot::from_catalog(&admitting);
        assert_eq!(
            cached.column_stats_decoded_bytes, body_len,
            "a cache hit decodes nothing and adds nothing"
        );
        assert_eq!(cached.column_stats_cache_refusals, 0);
        assert_eq!(cached.column_stats_cache_evictions, 0);
        assert_eq!(cached.column_stats_cache_held_bytes, first.heap_bytes());
    }

    /// A process that has never folded successfully still renders the gauge,
    /// at `0`, rather than omitting the series. An absent series cannot be
    /// alerted on with the `time() - gauge` expression the observability
    /// guide publishes: the alert would simply never fire for the process
    /// whose fold never worked at all.
    #[test]
    fn catalog_fold_liveness_gauge_renders_zero_before_any_successful_fold() {
        let body = render(
            Mode::All,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        for signal in ["metrics", "logs", "spans"] {
            assert!(
                body.contains(&format!(
                    "ravel_catalog_fold_last_success_timestamp_seconds{{mode=\"all\",signal=\"{signal}\"}} 0"
                )),
                "the {signal} liveness gauge must render its zero sentinel, not be omitted:\n{body}"
            );
            assert!(
                body.contains(&format!(
                    "ravel_catalog_fold_cycles_total{{mode=\"all\",signal=\"{signal}\"}} 0"
                )),
                "a zero {signal} cycle counter must render, not be omitted:\n{body}"
            );
            assert!(
                body.contains(&format!(
                    "ravel_catalog_fold_failures_total{{mode=\"all\",signal=\"{signal}\"}} 0"
                )),
                "a zero {signal} failure counter must render, not be omitted:\n{body}"
            );
        }
    }

    /// Every carrier is driven with a DIFFERENT drop count and asserted
    /// against its own label, so a renderer that paired the values with the
    /// wrong carriers, or emitted one carrier four times, fails here. The
    /// fold pair is likewise asserted at two different values, since a
    /// renderer that read the records total for both samples matches any
    /// assertion that only checks both names appear.
    #[test]
    fn declared_stats_family_renders_every_carrier_and_the_fold_coverage_pair() {
        use ravel_commit::declared_stats::StatCarrier;

        let mut out = String::new();
        render_declared_stats_family(
            &mut out,
            Mode::All,
            &[
                (StatCarrier::CommitRecord, 11),
                (StatCarrier::CompactionPart, 22),
                (StatCarrier::SnapshotEntry, 33),
                (StatCarrier::Cstat, 44),
            ],
            Some((907, 903)),
        );

        for (carrier, observed) in [
            ("commit-record", 11),
            ("compaction-part", 22),
            ("snapshot-entry", 33),
            ("cstat", 44),
        ] {
            let sample = format!(
                "ravel_declared_stats_drops_observed_total{{mode=\"all\",carrier=\"{carrier}\"}} {observed}\n"
            );
            assert_eq!(
                out.matches(&sample).count(),
                1,
                "the {carrier} drop tally must render exactly once at {observed}:\n{out}"
            );
        }
        assert_eq!(
            out.matches("ravel_declared_stats_drops_observed_total{")
                .count(),
            4,
            "exactly the four ADR-0873 carriers may render:\n{out}"
        );
        assert_eq!(
            out.matches("ravel_catalog_fold_stamped_records_total{mode=\"all\"} 907\n")
                .count(),
            1,
            "the stamped-records total must render exactly once at 907:\n{out}"
        );
        assert_eq!(
            out.matches("ravel_catalog_fold_stamped_entries_total{mode=\"all\"} 903\n")
                .count(),
            1,
            "the stamped-entries total must render exactly once at 903:\n{out}"
        );
        assert!(
            out.contains("# TYPE ravel_catalog_fold_stamped_records_total counter")
                && out.contains("# TYPE ravel_catalog_fold_stamped_entries_total counter")
                && out.contains("# TYPE ravel_declared_stats_drops_observed_total counter"),
            "each family must declare its type:\n{out}"
        );
    }

    /// A mode that runs no fold task omits the coverage pair entirely instead
    /// of rendering it at zero, while the drop tally still renders: the
    /// shortfall alert reads absence as "this process does not fold", which a
    /// zero sample would make indistinguishable from an idle fold. The drop
    /// tally is not gated the same way, because the compaction-part drops are
    /// observed in exactly the mode that folds nothing.
    #[test]
    fn declared_stats_fold_coverage_is_absent_when_the_mode_runs_no_fold() {
        use ravel_commit::declared_stats::StatCarrier;

        let mut out = String::new();
        render_declared_stats_family(
            &mut out,
            Mode::Maintain,
            &[
                (StatCarrier::CommitRecord, 0),
                (StatCarrier::CompactionPart, 5),
                (StatCarrier::SnapshotEntry, 0),
                (StatCarrier::Cstat, 0),
            ],
            None,
        );

        assert_eq!(
            out.matches(
                "ravel_declared_stats_drops_observed_total{mode=\"maintain\",carrier=\"compaction-part\"} 5\n"
            )
            .count(),
            1,
            "the compaction-part drop tally must still render in maintain mode:\n{out}"
        );
        assert!(
            !out.contains("ravel_catalog_fold_stamped_records_total"),
            "a mode that runs no fold must omit the stamped-records family:\n{out}"
        );
        assert!(
            !out.contains("ravel_catalog_fold_stamped_entries_total"),
            "a mode that runs no fold must omit the stamped-entries family:\n{out}"
        );
    }

    /// Drives the real [`render`] entry point (not [`render_declared_stats_family`]
    /// directly) with a mode that PERMITS folding (`Mode::All`) but
    /// `can_fold: false`: a mode check alone cannot tell a folding process
    /// from a non-folding one, so before this flag was threaded through,
    /// `render` derived the pair from `!matches!(mode, Mode::Maintain)` alone
    /// and rendered both families at zero forever, a false all-clear no alert
    /// on the shortfall would ever catch. Which configurations set the flag
    /// is [`crate::ServerConfig::folds_in_process`]'s question, pinned by the
    /// mode/flag table in `services/ravel-server/tests/metrics_endpoint.rs`
    /// and by `services/ravel-server/tests/fold_on_demand_stamp_coverage.rs`;
    /// this one pins what the renderer does with the answer.
    #[test]
    fn a_process_that_cannot_fold_renders_neither_stamp_coverage_family() {
        let body = render_with_can_fold(Mode::All, false);
        assert!(
            !body.contains("ravel_catalog_fold_stamped_records_total"),
            "a process that can fold by neither route must omit the \
             stamped-records family, not render it at zero:\n{body}"
        );
        assert!(
            !body.contains("ravel_catalog_fold_stamped_entries_total"),
            "a process that can fold by neither route must omit the \
             stamped-entries family, not render it at zero:\n{body}"
        );
    }

    /// The counterpart to the test above: a process that can fold renders
    /// both families exactly once, not omitted and not duplicated. The sample
    /// values themselves are read from the real process-global counters
    /// (shared with every other test in this binary), so this asserts
    /// presence and cardinality, not a value.
    #[test]
    fn a_process_that_can_fold_renders_both_stamp_coverage_families_exactly_once() {
        let body = render_with_can_fold(Mode::All, true);
        assert_eq!(
            body.matches("ravel_catalog_fold_stamped_records_total{mode=\"all\"} ")
                .count(),
            1,
            "a folding process must render the stamped-records sample exactly once:\n{body}"
        );
        assert_eq!(
            body.matches("ravel_catalog_fold_stamped_entries_total{mode=\"all\"} ")
                .count(),
            1,
            "a folding process must render the stamped-entries sample exactly once:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_catalog_fold_stamped_records_total counter")
                && body.contains("# TYPE ravel_catalog_fold_stamped_entries_total counter"),
            "both fold-coverage families must declare their type:\n{body}"
        );
    }

    /// Shared arg list for the two `can_fold` tests above: every other
    /// source left at its "not built in this mode" `None`/empty value, since
    /// only the fold-coverage pair is under test.
    fn render_with_can_fold(mode: Mode, can_fold: bool) -> String {
        render(
            mode,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            can_fold,
        )
    }

    #[test]
    fn zero_valued_snapshot_renders_valid_output_not_omitted() {
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );

        assert!(!body.is_empty(), "a zero snapshot must still render text");
        assert!(
            body.contains("ravel_store_calls_total{mode=\"maintain\",op=\"get\"} 0"),
            "zero store counters must render, not be omitted:\n{body}"
        );
        assert!(
            body.contains("ravel_catalog_interlock_violations_total{mode=\"maintain\"} 0"),
            "zero catalog counters must render, not be omitted:\n{body}"
        );
        assert!(
            body.contains("ravel_catalog_isolation_breach_total{mode=\"maintain\"} 0"),
            "zero isolation-breach counter must render, not be omitted:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_store_latency_seconds_bucket{mode=\"maintain\",op=\"get\",le=\"+Inf\"} 0"
            ),
            "zero histogram must still render every bucket:\n{body}"
        );
        assert!(
            !body.contains("ravel_maintain_tenants_discovered"),
            "the maintain family must be omitted entirely when no snapshot is passed, \
             not rendered with zeroes: a mode without tenant discovery has no counters to zero"
        );
        assert!(
            !body.contains("ravel_maintain_conservation_aborts_total"),
            "the maintain safety family must be omitted entirely when no snapshot is passed"
        );
    }

    /// ADR-0048 decision 3: the tenant discovery gauges and
    /// failure counter render through this same closed-label renderer, no
    /// second registry, exactly like every other family here.
    #[test]
    fn maintain_family_renders_tenant_discovery_gauges_and_failure_counter() {
        let snapshot = MaintenanceDiscoverySnapshot {
            tenants_discovered: 5,
            tenants_maintained: 3,
            tenant_discovery_failures: 2,
        };
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            Some(&snapshot),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );

        assert!(
            body.contains("ravel_maintain_tenants_discovered{mode=\"maintain\"} 5"),
            "missing tenants_discovered sample:\n{body}"
        );
        assert!(
            body.contains("ravel_maintain_tenants_maintained{mode=\"maintain\"} 3"),
            "missing tenants_maintained sample:\n{body}"
        );
        assert!(
            body.contains("ravel_maintain_tenant_discovery_failures_total{mode=\"maintain\"} 2"),
            "missing tenant_discovery_failures sample:\n{body}"
        );
    }

    #[test]
    fn ingest_families_share_one_metric_name_split_by_signal() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                flushes_by_size: 5,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                flushes_by_size: 6,
                ..Default::default()
            }),
        ];
        let body = render(
            Mode::All,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            body.contains("ravel_ingest_flushes_by_size_total{mode=\"all\",signal=\"metrics\"} 5")
        );
        assert!(
            body.contains("ravel_ingest_flushes_by_size_total{mode=\"all\",signal=\"logs\"} 6")
        );
        // Spans derive no collision-prone identity, so a span pipeline
        // present in `ingest` still yields no `signal="spans"` collisions
        // sample; not exercised further here since no span pipeline was
        // constructed in this test.
    }

    /// Each pipeline's `flush_gate_faults` reaches its own `signal` sample of
    /// `ravel_ingest_flush_gate_faults_total`, under one declaration. The
    /// three values differ, so a snapshot mapping that drops or swaps the
    /// field fails.
    #[test]
    fn flush_gate_faults_render_per_signal() {
        let ingest = vec![
            IngestPipelineSnapshot::from_metrics(IngestMetricsSnapshot {
                flush_gate_faults: 2,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
                flush_gate_faults: 3,
                ..Default::default()
            }),
            IngestPipelineSnapshot::from_span_metrics(SpanIngestMetricsSnapshot {
                flush_gate_faults: 7,
                ..Default::default()
            }),
        ];
        let mut body = String::new();
        render_ingest_family(&mut body, Mode::Gateway, &ingest);

        assert_eq!(
            body.matches("# TYPE ravel_ingest_flush_gate_faults_total counter\n")
                .count(),
            1,
            "{body}"
        );
        for (signal, value) in [("metrics", 2), ("logs", 3), ("spans", 7)] {
            let sample = format!(
                "ravel_ingest_flush_gate_faults_total{{mode=\"gateway\",signal=\"{signal}\"}} {value}\n"
            );
            assert_eq!(body.matches(&sample).count(), 1, "{sample}:\n{body}");
        }
    }

    /// EC7 (ADR-0050 section 7): the store-reachability family renders on this
    /// same closed-label endpoint, in every mode, so a metrics-only monitoring
    /// setup sees an outage even where nothing consumes `/readyz`. No probe runs
    /// in this unit test, so the reachability flag reads its default (healthy).
    #[test]
    fn render_includes_store_probe_family() {
        let body = render(
            Mode::All,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );
        // Default reachability is healthy (1); the process runs no probe here.
        assert!(
            body.contains("ravel_store_reachable{mode=\"all\"} 1"),
            "missing store-reachable gauge:\n{body}"
        );
        assert!(
            body.contains("ravel_store_probe_failures_total{mode=\"all\"} 0"),
            "missing store-probe failure counter:\n{body}"
        );
        // This renderer runs no probe, so the liveness gauge reads its
        // unstamped 0 (issue #1728). For the causes a 0 reading has in a real
        // process, see the "What `0` means" section of
        // docs/guides/observability.md.
        assert!(
            body.contains("ravel_store_probe_last_run_timestamp_seconds{mode=\"all\"} 0"),
            "missing store-probe last-run gauge:\n{body}"
        );
        // All three carry the standard TYPE headers.
        assert!(body.contains("# TYPE ravel_store_reachable gauge"));
        assert!(body.contains("# TYPE ravel_store_probe_failures_total counter"));
        assert!(body.contains("# TYPE ravel_store_probe_last_run_timestamp_seconds gauge"));
    }

    /// Proves all three durable-auth refresh-loop counters reach `/metrics`
    /// and carry the real values their underlying conditions produced, not
    /// zero placeholders. Each of the three is driven by its genuine trigger
    /// on a real [`DurableAuthState`] -- a failed refresh (a faulting
    /// sys/auth GET), an on-miss re-read, and a hard-stale fail-closed
    /// resolution -- then that state's counters are snapshotted and rendered
    /// exactly as the `/metrics` handler does, so the full
    /// condition->counter->exposition chain is asserted end to end.
    #[tokio::test]
    async fn render_includes_durable_auth_counters_that_incremented() {
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::fault::{FaultPlan, Op, Rule, ScriptedFault};
        use ravel_object_store::memory::MemoryStore;

        use crate::lifecycle_refresh::{AuthResolution, DurableAuthState};

        const KEY: [u8; 32] = [0x42u8; 32];
        let horizon_ns: i64 = 60_000_000_000;
        let hard_multiple: i64 = 3;
        let on_miss_ns: i64 = 1_000_000_000;
        let t0 = 1_000 * horizon_ns;

        // A store that fails every sys/auth GET, so the background refresh can
        // never succeed and never advances the staleness gate off its t0 seed.
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Transient("auth store down".into()))
                .with_key_contains("sys/auth"),
        );
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(
            ravel_object_store::fault::FaultStore::new(MemoryStore::new(), plan),
        );
        let state = DurableAuthState::new(store, KEY, horizon_ns, hard_multiple, on_miss_ns, t0);

        // Condition 1: a refresh that genuinely cannot read sys/auth.
        assert!(
            state.refresh(t0).await.is_err(),
            "a faulting sys/auth GET must fail the refresh"
        );
        // Condition 2: an on-miss re-read begun after the rate-limit window.
        assert!(
            state.try_begin_on_miss_reread(t0),
            "the first on-miss re-read is allowed"
        );
        // Condition 3: a resolution one ns past the hard staleness bound fails
        // closed (the gate was never advanced past its t0 seed).
        assert_eq!(
            state.resolve_token(b"tok", t0 + horizon_ns * hard_multiple + 1),
            AuthResolution::StaleFailClosed,
            "past the hard bound the resolver must fail closed"
        );

        // Each counter observed its condition exactly once; the family is not a
        // zero placeholder.
        assert_eq!(state.refresh_failures(), 1);
        assert_eq!(state.on_miss_rereads(), 1);
        assert_eq!(state.stale_fail_closed(), 1);

        // Snapshot exactly as the /metrics handler does, then render.
        let snapshot = DurableAuthCountersSnapshot {
            refresh_failures: state.refresh_failures(),
            on_miss_rereads: state.on_miss_rereads(),
            stale_fail_closed: state.stale_fail_closed(),
        };
        let body = render(
            Mode::Query,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            Some(&snapshot),
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        // All three counters appear, mode-labeled, carrying the driven value.
        assert!(
            body.contains("ravel_durable_auth_refresh_failures_total{mode=\"query\"} 1"),
            "missing refresh-failures counter:\n{body}"
        );
        assert!(
            body.contains("ravel_durable_auth_on_miss_rereads_total{mode=\"query\"} 1"),
            "missing on-miss-rereads counter:\n{body}"
        );
        assert!(
            body.contains("ravel_durable_auth_stale_fail_closed_total{mode=\"query\"} 1"),
            "missing stale-fail-closed counter:\n{body}"
        );
        // Each carries a counter TYPE header.
        assert!(body.contains("# TYPE ravel_durable_auth_refresh_failures_total counter"));
        assert!(body.contains("# TYPE ravel_durable_auth_on_miss_rereads_total counter"));
        assert!(body.contains("# TYPE ravel_durable_auth_stale_fail_closed_total counter"));
    }

    /// The `ravel_durable_auth_*` family is omitted entirely when the process
    /// built no `DurableAuthState` (no `--deployment-key`, or `Mode::Maintain`),
    /// the same omission discipline every optional family here keeps rather than
    /// exporting three permanent zeros.
    #[test]
    fn render_omits_durable_auth_family_when_absent() {
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );
        assert!(
            !body.contains("ravel_durable_auth_"),
            "durable-auth family must be absent when no DurableAuthState exists:\n{body}"
        );
    }

    /// the three maintenance safety controls (ADR-0048 decisions
    /// 1, 4, 6) render on this same closed-label endpoint, no second
    /// registry, exactly like every other family here.
    #[test]
    fn render_includes_maintain_safety_counters() {
        let snapshot = MaintenanceSafetySnapshot {
            legal_hold_refresh_failures: 3,
            objects_deleted_quarantine_reaped: 10,
            objects_deleted_superseded_records_deleted: 11,
            objects_deleted_superseded_data_deleted: 12,
            objects_deleted_unreferenced_parts_deleted: 13,
            catalog_objects_deleted: vec![
                (CatalogObjectKind::Csnap, 40),
                (CatalogObjectKind::Npost, 41),
                (CatalogObjectKind::Cstat, 42),
                (CatalogObjectKind::Kidx, 43),
                (CatalogObjectKind::Other, 0),
            ],
            alert_retention_skipped: Vec::new(),
            unmaintained_orphan_breaker_trips: vec![(Signal::Alerts, 14), (Signal::Audit, 0)],
            unmaintained_superseded: Vec::new(),
            compaction_inputs_skipped: Vec::new(),
            erasure_unwritable_objects: Vec::new(),
            count_index_list_refused: vec![(
                Signal::Logs,
                ravel_maintain::retention::CountIndexListSite::Sweep,
                44,
            )],
            late_commit_records: vec![(Signal::Metrics, 37)],
            store_clock_unobserved: vec![(Signal::Logs, 38)],
            all_inputs_late_buckets: vec![(Signal::Spans, 39)],
            retention_held_out_of_window_objects: 15,
            retention_held_by_lease_buckets: 16,
            retention_unaddressable_held_buckets: 36,
            compaction_held_out_of_window_buckets: 31,
            compaction_held_unknown_section_buckets: 37,
            compaction_refused: vec![
                (ravel_maintain::CompactionRefusedReason::Geometry, 32),
                (ravel_maintain::CompactionRefusedReason::TwoLevel, 33),
                (ravel_maintain::CompactionRefusedReason::ScratchHeadroom, 34),
                (ravel_maintain::CompactionRefusedReason::ScratchLocked, 35),
                (
                    ravel_maintain::CompactionRefusedReason::ScratchRootChanged,
                    39,
                ),
            ],
            compaction_deadline_abandoned: vec![
                (
                    ravel_maintain::compact::DeadlineAbandonReason::AfterPlan,
                    41,
                ),
                (
                    ravel_maintain::compact::DeadlineAbandonReason::EstimateAfterPlan,
                    46,
                ),
                (
                    ravel_maintain::compact::DeadlineAbandonReason::BetweenLevels,
                    42,
                ),
                (
                    ravel_maintain::compact::DeadlineAbandonReason::BeforePartPut,
                    43,
                ),
            ],
            compaction_admission_deferred: vec![
                (ravel_maintain::compact::AdmissionDeferReason::NoSlots, 44),
                (ravel_maintain::compact::AdmissionDeferReason::Estimate, 45),
            ],
            compaction_admission_granted_units: 2,
            compaction_admission_granted_ceiling_bytes: 10_737_418_240,
            compaction_admission_granted_bytes: 21_474_836_480,
            compaction_deadline_widened: 47,
            signals: vec![
                MaintenanceSafetySignalSnapshot {
                    signal: Signal::Metrics,
                    conservation_aborts: 1,
                    orphan_breaker_trips: 2,
                    orphans_withheld: 7,
                    orphans_present: 9,
                    orphans_quarantined: 4,
                    orphans_quarantine_refused: 5,
                    superseded_deletes_refused: 20,
                    superseded_inputs_held_named: 21,
                    superseded_inputs_held_unreadable_head: 22,
                    superseded_inputs_held_pinned_window: 25,
                    superseded_groups_held_by_legal_hold: 23,
                    dreq_held_by_superseded_inputs: 24,
                    quarantine_reaped: 6,
                    l0_records_pending: 8,
                    bytes_reclaimed: 4096,
                    retention_lag_ns: 90_000_000_000,
                    compaction_backlog_buckets: 13,
                    compaction_backlog_oldest_age_ns: 4_020_000_000_000,
                    units_scan_failed: 2,
                    erasure_oldest_pending_age_ns: 0,
                    erasure_requests_past_deadline: 0,
                    erasure_requests_blocked_by_head: 0,
                    erasure_requests_waiting_for_newer_head: 0,
                    erasure_requests_without_refold_route: 0,
                    erasure_first_sights: 0,
                    catalog_objects_held_by_legal_hold: 0,
                    claims_acquired: 15,
                    claims_stolen: 14,
                    claims_lost: 17,
                    claim_renew_failures: 18,
                    claims_skipped: 19,
                },
                MaintenanceSafetySignalSnapshot {
                    signal: Signal::Logs,
                    conservation_aborts: 0,
                    orphan_breaker_trips: 0,
                    orphans_withheld: 0,
                    orphans_present: 0,
                    orphans_quarantined: 0,
                    orphans_quarantine_refused: 0,
                    superseded_deletes_refused: 0,
                    superseded_inputs_held_named: 0,
                    superseded_inputs_held_unreadable_head: 0,
                    superseded_inputs_held_pinned_window: 0,
                    superseded_groups_held_by_legal_hold: 0,
                    dreq_held_by_superseded_inputs: 0,
                    quarantine_reaped: 0,
                    l0_records_pending: 0,
                    bytes_reclaimed: 0,
                    retention_lag_ns: 0,
                    compaction_backlog_buckets: 0,
                    compaction_backlog_oldest_age_ns: 0,
                    units_scan_failed: 0,
                    erasure_oldest_pending_age_ns: 0,
                    erasure_requests_past_deadline: 0,
                    erasure_requests_blocked_by_head: 0,
                    erasure_requests_waiting_for_newer_head: 0,
                    erasure_requests_without_refold_route: 0,
                    erasure_first_sights: 0,
                    catalog_objects_held_by_legal_hold: 0,
                    claims_acquired: 0,
                    claims_stolen: 0,
                    claims_lost: 0,
                    claim_renew_failures: 0,
                    claims_skipped: 0,
                },
            ],
        };
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            Some(&snapshot),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );

        assert!(
            body.contains("ravel_maintain_legal_hold_refresh_failures_total{mode=\"maintain\"} 3"),
            "missing legal_hold_refresh_failures sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_retention_held_out_of_window_objects_total{mode=\"maintain\"} 15\n"
            ),
            "missing retention_held_out_of_window_objects sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_retention_held_by_lease_buckets_total{mode=\"maintain\"} 16\n"
            ),
            "missing retention_held_by_lease_buckets sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_retention_unaddressable_held_buckets_total{mode=\"maintain\"} 36\n"
            ),
            "missing retention_unaddressable_held_buckets sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_count_index_list_refused_total{mode=\"maintain\",signal=\"logs\",site=\"sweep\"} 44\n"
            ),
            "missing count_index_list_refused sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_late_commit_records_total{mode=\"maintain\",signal=\"metrics\"} 37\n"
            ),
            "missing late_commit_records sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_store_clock_unobserved_total{mode=\"maintain\",signal=\"logs\"} 38\n"
            ),
            "missing store_clock_unobserved sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_all_inputs_late_buckets_total{mode=\"maintain\",signal=\"spans\"} 39\n"
            ),
            "missing all_inputs_late_buckets sample:\n{body}"
        );
        assert!(
            body.contains(
                "# TYPE ravel_maintain_retention_unaddressable_held_buckets_total counter\n"
            ),
            "missing retention_unaddressable_held_buckets TYPE line:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_buckets_held_out_of_window_total{mode=\"maintain\"} 31\n"
            ),
            "missing compaction_held_out_of_window_buckets sample:\n{body}"
        );
        assert!(
            body.contains(
                "# HELP ravel_maintain_buckets_held_unknown_section_total Buckets compaction left \
                 uncompacted because an input object carries a section kind this build does not \
                 know, which a re-encode would drop, counted once per bucket per pass, summed over \
                 every signal since process start (ADR-4233 hazard H6). Nothing is written for \
                 the bucket; later hours still compact and the bucket is retried every pass. A \
                 rising total means a newer release wrote the object: the bucket compacts once a \
                 build that knows the section kind runs here, or stops being retried once \
                 retention tombstones it.\n\
                 # TYPE ravel_maintain_buckets_held_unknown_section_total counter\n\
                 ravel_maintain_buckets_held_unknown_section_total{mode=\"maintain\"} 37\n"
            ),
            "missing compaction_held_unknown_section_buckets family:\n{body}"
        );
        for (reason, value) in [
            ("geometry", 32),
            ("two_level", 33),
            ("scratch_headroom", 34),
            ("scratch_locked", 35),
            ("scratch_root_changed", 39),
        ] {
            let sample = format!(
                "ravel_maintain_compaction_refused_total{{mode=\"maintain\",reason=\"{reason}\"}} \
                 {value}\n"
            );
            assert!(body.contains(&sample), "missing {sample}in:\n{body}");
        }
        for (family, help_start, samples) in [
            (
                "ravel_maintain_compaction_deadline_abandoned_total",
                "Compaction units abandoned because they crossed max_compaction_lifetime",
                &[
                    ("after_plan", 41),
                    ("estimate_after_plan", 46),
                    ("between_levels", 42),
                    ("before_part_put", 43),
                ][..],
            ),
            (
                "ravel_maintain_compaction_admission_deferred_total",
                "RLOG compaction units deferred to the next maintain tick",
                &[("no_slots", 44), ("estimate", 45)][..],
            ),
        ] {
            let help = format!("# HELP {family} {help_start}");
            assert!(body.contains(&help), "missing {help} in:\n{body}");
            let type_line = format!("# TYPE {family} counter\n");
            assert!(body.contains(&type_line), "missing {type_line}in:\n{body}");
            for (reason, value) in samples {
                let sample = format!("{family}{{mode=\"maintain\",reason=\"{reason}\"}} {value}\n");
                assert!(body.contains(&sample), "missing {sample}in:\n{body}");
            }
        }
        // Issue #4927: the grant admission last made and what the running
        // units hold, each a gauge with its own HELP line.
        for (family, help_start, value) in [
            (
                "ravel_maintain_compaction_admission_granted_units",
                "The k of the last RLOG compaction unit admission granted",
                2u64,
            ),
            (
                "ravel_maintain_compaction_admission_granted_ceiling_bytes",
                "The resident ceiling, in bytes, of the last RLOG compaction unit admission granted",
                10_737_418_240,
            ),
            (
                "ravel_maintain_compaction_admission_granted_bytes",
                "The resident ceilings, in bytes, the RLOG compaction units admitted and still running hold",
                21_474_836_480,
            ),
        ] {
            let help = format!("# HELP {family} {help_start}");
            assert!(body.contains(&help), "missing {help} in:\n{body}");
            let type_line = format!("# TYPE {family} gauge\n");
            assert!(body.contains(&type_line), "missing {type_line}in:\n{body}");
            let sample = format!("{family}{{mode=\"maintain\"}} {value}\n");
            assert!(body.contains(&sample), "missing {sample}in:\n{body}");
        }
        // Issue #3853: units planned past the CPU share for their deadline.
        assert!(body.contains(
            "# HELP ravel_maintain_compaction_deadline_widened_total RLOG compaction units planned \
             past --maintain-cpu-share for their deadline"
        ));
        // Issue #5325: only a unit that cannot take the scatter route is
        // widened and counted.
        assert!(body.contains(
            "Counted are units planned deadline_widening: units whose wall-time estimate fits \
             the admission limit at no grant on the share's cores and that cannot take the \
             scatter route."
        ));
        assert!(body.contains(
            "A unit that can take the scatter route stays on the share's cores \
             (cpu_share_reason=\"share\" or \"share_route\") whether or not a count above the \
             share would fit, and is not counted; an attempt of its bucket planned \
             deadline_widening after a route refusal, or after a lifetime abandon of an attempt \
             planned share_route or priced by the route model, is counted."
        ));
        assert!(body.contains("# TYPE ravel_maintain_compaction_deadline_widened_total counter\n"));
        assert!(
            body.contains(
                "ravel_maintain_compaction_deadline_widened_total{mode=\"maintain\"} 47\n"
            )
        );
        assert!(
            body.contains(
                "ravel_maintain_conservation_aborts_total{mode=\"maintain\",signal=\"metrics\"} 1"
            ),
            "missing conservation_aborts sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_orphan_breaker_tripped_total{mode=\"maintain\",signal=\"metrics\"} 2"
            ),
            "missing orphan_breaker_tripped sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_orphans_withheld{mode=\"maintain\",signal=\"metrics\"} 7"
            ),
            "missing orphans_withheld sample:\n{body}"
        );
        assert!(
            body.contains("ravel_maintain_orphans_present{mode=\"maintain\",signal=\"metrics\"} 9"),
            "missing orphans_present sample:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_maintain_orphans_present gauge"),
            "orphans_present must carry a gauge TYPE header:\n{body}"
        );
        // The zero-valued signal (logs) still renders, not omitted, matching
        // every other family's zero-is-not-absence discipline.
        assert!(
            body.contains(
                "ravel_maintain_orphan_breaker_tripped_total{mode=\"maintain\",signal=\"logs\"} 0"
            ),
            "a zero-valued signal must still render:\n{body}"
        );
        // The alerts and query-audit shards' trips share the family, so the one
        // alert rule over it pages on them too.
        assert!(
            body.contains(
                "ravel_maintain_orphan_breaker_tripped_total{mode=\"maintain\",signal=\"alerts\"} 14"
            ),
            "missing the alerts shard's orphan_breaker_tripped sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_orphan_breaker_tripped_total{mode=\"maintain\",signal=\"audit\"} 0"
            ),
            "missing the query-audit shard's orphan_breaker_tripped sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_l0_records_pending{mode=\"maintain\",signal=\"metrics\"} 8"
            ),
            "missing l0_records_pending sample:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_maintain_l0_records_pending gauge"),
            "l0_records_pending must carry a gauge TYPE header:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_maintain_objects_deleted_total counter"),
            "objects_deleted_total must carry a counter TYPE header:\n{body}"
        );
        for (kind, value) in [
            ("quarantine_reaped", 10),
            ("superseded_records_deleted", 11),
            ("superseded_data_deleted", 12),
            ("unreferenced_parts_deleted", 13),
        ] {
            let sample = format!(
                "ravel_maintain_objects_deleted_total{{mode=\"maintain\",kind=\"{kind}\"}} {value}"
            );
            assert!(
                body.contains(&sample),
                "missing objects_deleted_total sample {sample}:\n{body}"
            );
        }
        assert!(
            body.contains("# TYPE ravel_maintain_catalog_objects_deleted_total counter"),
            "catalog_objects_deleted_total must carry a counter TYPE header:\n{body}"
        );
        assert!(
            body.contains("# HELP ravel_maintain_catalog_objects_deleted_total "),
            "catalog_objects_deleted_total must carry HELP text:\n{body}"
        );
        for (kind, value) in [
            ("csnap", 40),
            ("npost", 41),
            ("cstat", 42),
            ("kidx", 43),
            ("other", 0),
        ] {
            let sample = format!(
                "ravel_maintain_catalog_objects_deleted_total{{mode=\"maintain\",kind=\"{kind}\"}} {value}"
            );
            assert!(
                body.contains(&sample),
                "missing catalog_objects_deleted_total sample {sample}:\n{body}"
            );
        }
        assert!(
            body.contains("# TYPE ravel_maintain_bytes_reclaimed_total counter"),
            "bytes_reclaimed_total must carry a counter TYPE header:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_bytes_reclaimed_total{mode=\"maintain\",signal=\"metrics\"} 4096"
            ),
            "missing bytes_reclaimed_total sample:\n{body}"
        );
        // A zero-valued signal still renders, not omitted.
        assert!(
            body.contains(
                "ravel_maintain_bytes_reclaimed_total{mode=\"maintain\",signal=\"logs\"} 0"
            ),
            "a zero-valued signal must still render:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_maintain_retention_lag_seconds gauge"),
            "retention_lag_seconds must carry a gauge TYPE header:\n{body}"
        );
        // 90_000_000_000 ns renders as 90 seconds.
        assert!(
            body.contains(
                "ravel_maintain_retention_lag_seconds{mode=\"maintain\",signal=\"metrics\"} 90"
            ),
            "missing retention_lag_seconds sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_retention_lag_seconds{mode=\"maintain\",signal=\"logs\"} 0"
            ),
            "a zero-valued signal must still render:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_maintain_units_scan_failed gauge"),
            "units_scan_failed must carry a gauge TYPE header:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_maintain_units_scan_failed{mode=\"maintain\",signal=\"metrics\"} 2"
            ),
            "missing units_scan_failed sample:\n{body}"
        );
        assert!(
            body.contains("ravel_maintain_units_scan_failed{mode=\"maintain\",signal=\"logs\"} 0"),
            "a zero-valued signal must still render:\n{body}"
        );
        // Advisory compaction claim counters (ADR-1029 decision 3, #1035): all
        // five families, each a counter, each rendering the zero-valued signal.
        for (family, kind, ty) in [
            (
                "ravel_maintain_claims_acquired_total",
                ("metrics", 15),
                "counter",
            ),
            (
                "ravel_maintain_claims_stolen_total",
                ("metrics", 14),
                "counter",
            ),
            (
                "ravel_maintain_claims_lost_total",
                ("metrics", 17),
                "counter",
            ),
            (
                "ravel_maintain_claim_renew_failures_total",
                ("metrics", 18),
                "counter",
            ),
            (
                "ravel_maintain_claims_skipped_total",
                ("metrics", 19),
                "counter",
            ),
        ] {
            let (signal, value) = kind;
            assert!(
                body.contains(&format!("# TYPE {family} {ty}")),
                "{family} must carry a {ty} TYPE header:\n{body}"
            );
            assert!(
                body.contains(&format!(
                    "{family}{{mode=\"maintain\",signal=\"{signal}\"}} {value}"
                )),
                "missing {family} sample:\n{body}"
            );
        }
        assert!(
            body.contains(
                "ravel_maintain_claims_acquired_total{mode=\"maintain\",signal=\"logs\"} 0"
            ),
            "a zero-valued signal must still render for claims_acquired:\n{body}"
        );
    }

    /// The ADR-0071 distributed read fan-out family renders under
    /// the new `ravel_distrib_*` names, and every one of its series carries only
    /// the closed `{mode}` label, except the per-class fragment in-flight gauge,
    /// admission-wait counter and deadline-stop counter, which also carry
    /// `class` (ADR-0044 section 4; `class` added for the fragment admission
    /// classes, issue #1722, and the deadline-stop counter, issue #2385): no
    /// per-shard, per-worker, or per-tenant label. Both classes render, a zero
    /// one included. Also asserts the
    /// family is absent entirely when the snapshot is `None`, matching the "off
    /// unless --distributed-query" wiring.
    #[test]
    fn render_includes_distrib_family_with_only_allowlisted_labels() {
        let mut buckets = [0u64; LATENCY_BUCKET_COUNT];
        buckets[0] = 5;
        buckets[2] = 3;
        let snapshot = DistribSnapshot {
            fragment_requests_total: 11,
            fragment_auth_failures_total: 2,
            fragment_capability_rejects_by_reason: crate::distrib::FragmentMetrics::new()
                .capability_rejects_by_reason(),
            query_worker_record_rejects_by_reason: crate::distrib::FragmentMetrics::new()
                .query_worker_record_rejects()
                .by_reason(),
            fragment_inflight_by_class: [
                (crate::distrib::AdmissionClass::Pinned, 1),
                (crate::distrib::AdmissionClass::Resolve, 4),
            ],
            fragment_admission_waits_by_class: [
                (crate::distrib::AdmissionClass::Pinned, 0),
                (crate::distrib::AdmissionClass::Resolve, 9),
            ],
            fragment_deadline_stops_by_class: [
                (crate::distrib::AdmissionClass::Pinned, 3),
                (crate::distrib::AdmissionClass::Resolve, 0),
            ],
            fragment_record_get_requests_total: 13,
            fragment_record_get_bytes_total: 4_096,
            slices_local_total: 7,
            slices_remote_total: 4,
            slices_redispatched_total: 2,
            slices_fallback_total: 1,
            slice_fetch_micros_buckets: buckets,
            slice_fetch_nanos_total: 123_000,
            quarantine_marks_total: 0,
            quarantine_readmits_total: 0,
            quarantine_current: 0,
        };
        let body = render(
            Mode::Query,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            Some(&snapshot),
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        for expected in [
            "ravel_distrib_fragment_requests_total{mode=\"query\"} 11",
            "ravel_distrib_fragment_auth_failures_total{mode=\"query\"} 2",
            "ravel_distrib_fragment_inflight{mode=\"query\",class=\"pinned\"} 1",
            "ravel_distrib_fragment_inflight{mode=\"query\",class=\"resolve\"} 4",
            "ravel_distrib_fragment_admission_waits_total{mode=\"query\",class=\"pinned\"} 0",
            "ravel_distrib_fragment_admission_waits_total{mode=\"query\",class=\"resolve\"} 9",
            "ravel_distrib_fragment_deadline_stops_total{mode=\"query\",class=\"pinned\"} 3",
            "ravel_distrib_fragment_deadline_stops_total{mode=\"query\",class=\"resolve\"} 0",
            "ravel_distrib_fragment_record_get_requests_total{mode=\"query\"} 13",
            "ravel_distrib_fragment_record_get_bytes_total{mode=\"query\"} 4096",
            "ravel_distrib_slices_local_total{mode=\"query\"} 7",
            "ravel_distrib_slices_remote_total{mode=\"query\"} 4",
            "ravel_distrib_slices_redispatched_total{mode=\"query\"} 2",
            "ravel_distrib_slices_fallback_total{mode=\"query\"} 1",
        ] {
            assert!(body.contains(expected), "missing `{expected}`:\n{body}");
        }
        assert_eq!(
            body.matches("ravel_distrib_fragment_inflight{mode=")
                .count(),
            2,
            "exactly one in-flight sample per admission class:\n{body}"
        );
        // The histogram: cumulative buckets, a `_sum` in seconds, and a `_count`
        // equal to the `+Inf` bucket (5 + 3 = 8 observations).
        assert!(
            body.contains("ravel_distrib_slice_fetch_seconds_bucket{mode=\"query\",le=\"+Inf\"} 8"),
            "histogram +Inf bucket must total every observation:\n{body}"
        );
        assert!(
            body.contains("ravel_distrib_slice_fetch_seconds_count{mode=\"query\"} 8"),
            "histogram _count must equal the +Inf bucket:\n{body}"
        );
        assert!(
            body.contains("ravel_distrib_slice_fetch_seconds_sum{mode=\"query\"} 0.000123"),
            "histogram _sum must render seconds:\n{body}"
        );

        // Every ravel_distrib_ series line carries exactly the `{mode}` label
        // (plus `le` on histogram buckets, and `class` on the per-admission-class
        // fragment in-flight gauge and admission-wait counter, ADR-0071 issue
        // #1722, and `reason` on the capability reject counter alone, issue
        // #2314); no other label leaks in.
        for line in body.lines() {
            if !line.starts_with("ravel_distrib_") {
                continue;
            }
            let labels = line
                .split_once('{')
                .and_then(|(_, rest)| rest.split_once('}'))
                .map(|(labels, _)| labels)
                .unwrap_or("");
            let capability_reject =
                line.starts_with("ravel_distrib_fragment_capability_rejects_total{");
            for pair in labels.split(',').filter(|p| !p.is_empty()) {
                let key = pair.split('=').next().unwrap_or(pair);
                assert!(
                    key == "mode"
                        || key == "le"
                        || key == "class"
                        || (capability_reject && key == "reason"),
                    "disallowed label `{key}` on ravel_distrib series: {line}"
                );
            }
        }

        // Absent entirely when the process is not distributing.
        let off = render(
            Mode::Query,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );
        assert!(
            !off.contains("ravel_distrib_"),
            "the distrib family must be absent without --distributed-query:\n{off}"
        );
    }

    /// Issue #2314: the fragment capability reject counter renders one sample
    /// per `CapabilityReject` reason under exactly `{mode, reason}`, each
    /// carrying its own reason's count, every reason present at zero, and
    /// nothing at all for a process that does not serve the fragment lane.
    #[test]
    fn distrib_capability_reject_family_renders_each_reason_exactly() {
        use crate::distrib::{CapabilityReject, FragmentMetrics};

        let mut snapshot = DistribSnapshot::from_metrics(&FragmentMetrics::new());
        snapshot.fragment_capability_rejects_by_reason = [
            (CapabilityReject::Missing, 2),
            (CapabilityReject::BadMac, 3),
            (CapabilityReject::Expired, 5),
            (CapabilityReject::TenantMismatch, 7),
            (CapabilityReject::QueryMismatch, 11),
        ];
        let family = "ravel_distrib_fragment_capability_rejects_total";
        let samples_of = |body: &str| -> Vec<String> {
            body.lines()
                .filter(|l| l.starts_with(&format!("{family}{{")))
                .map(str::to_string)
                .collect()
        };

        let body = render_distrib_and_metadata(Mode::Query, Some(&snapshot), None);
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter\n")).count(),
            1,
            "exactly one counter TYPE header:\n{body}"
        );
        assert_eq!(
            samples_of(&body),
            vec![
                "ravel_distrib_fragment_capability_rejects_total{mode=\"query\",reason=\"missing\"} 2",
                "ravel_distrib_fragment_capability_rejects_total{mode=\"query\",reason=\"bad_mac\"} 3",
                "ravel_distrib_fragment_capability_rejects_total{mode=\"query\",reason=\"expired\"} 5",
                "ravel_distrib_fragment_capability_rejects_total{mode=\"query\",reason=\"tenant_mismatch\"} 7",
                "ravel_distrib_fragment_capability_rejects_total{mode=\"query\",reason=\"query_mismatch\"} 11",
            ],
        );
        assert_eq!(
            Label::CapabilityRejectReason(CapabilityReject::Missing).key(),
            "reason"
        );

        // Fresh counters, read the way the handler reads them, render all five
        // reasons at zero.
        let zero = render_distrib_and_metadata(
            Mode::All,
            Some(&DistribSnapshot::from_metrics(&FragmentMetrics::new())),
            None,
        );
        assert_eq!(
            samples_of(&zero),
            vec![
                "ravel_distrib_fragment_capability_rejects_total{mode=\"all\",reason=\"missing\"} 0",
                "ravel_distrib_fragment_capability_rejects_total{mode=\"all\",reason=\"bad_mac\"} 0",
                "ravel_distrib_fragment_capability_rejects_total{mode=\"all\",reason=\"expired\"} 0",
                "ravel_distrib_fragment_capability_rejects_total{mode=\"all\",reason=\"tenant_mismatch\"} 0",
                "ravel_distrib_fragment_capability_rejects_total{mode=\"all\",reason=\"query_mismatch\"} 0",
            ],
        );

        // No fragment lane: no header and no sample.
        let off = render_distrib_and_metadata(Mode::Query, None, None);
        assert!(
            !off.contains(family),
            "a process not serving the fragment lane must render no capability reject family:\n{off}"
        );
    }

    /// ADR-1918 decision 4: the query-worker record reject counter renders one
    /// sample per `RecordReject` reason under exactly `{mode, reason}`, right
    /// after the capability reject family, every reason present at zero, and
    /// nothing for a process that does not distribute. The counts are the ones
    /// a real `QueryWorkers` live-set read wrote into the process's
    /// `FragmentMetrics`, read the way the `/metrics` handler reads them.
    #[tokio::test]
    async fn query_worker_record_reject_family_renders_each_reason_exactly() {
        use crate::distrib::FragmentMetrics;
        use ravel_fleet::query_workers::{
            QueryWorkerRecord, QueryWorkers, RecordKeys, query_worker_key,
        };
        use ravel_object_store::memory::MemoryStore;
        use ravel_object_store::{ObjectStoreBackend, PutMode, PutOptions};

        let family = "ravel_query_worker_record_rejects_total";
        let samples_of = |body: &str| -> Vec<String> {
            body.lines()
                .filter(|l| l.starts_with(&format!("{family}{{")))
                .map(str::to_string)
                .collect()
        };

        let metrics = FragmentMetrics::new();
        let zero = render_distrib_and_metadata(
            Mode::All,
            Some(&DistribSnapshot::from_metrics(&metrics)),
            None,
        );
        assert_eq!(
            samples_of(&zero),
            vec![
                "ravel_query_worker_record_rejects_total{mode=\"all\",reason=\"missing_mac\"} 0",
                "ravel_query_worker_record_rejects_total{mode=\"all\",reason=\"bad_mac\"} 0",
                "ravel_query_worker_record_rejects_total{mode=\"all\",reason=\"oversize\"} 0",
                "ravel_query_worker_record_rejects_total{mode=\"all\",reason=\"malformed\"} 0",
                "ravel_query_worker_record_rejects_total{mode=\"all\",reason=\"stale_stamp\"} 0",
            ],
        );

        // One unsigned record, one empty object and one verified record stamped
        // past the window under the prefix: a missing_mac, a malformed and a
        // stale_stamp reject. The oracle reports no modification time, so the
        // stale record is fetched.
        let store = MemoryStore::new();
        let now_ns = 1_000_000_000_000;
        let unsigned = QueryWorkerRecord {
            process_id: uuid::Uuid::new_v4().to_string(),
            fragment_endpoint: "10.9.9.9:9443".to_string(),
            protocol_version: 5,
            started_unix_ns: now_ns,
        };
        let opts = || PutOptions {
            mode: PutMode::Overwrite,
            checksum: None,
        };
        store
            .put(
                &query_worker_key(&unsigned.process_id),
                unsigned.encode().expect("encode").into(),
                opts(),
            )
            .await
            .expect("put unsigned");
        store
            .put(
                &query_worker_key(&uuid::Uuid::new_v4().to_string()),
                Vec::new().into(),
                opts(),
            )
            .await
            .expect("put empty");
        let keys = || RecordKeys::from_file_keys(&[[3; 32]]).expect("one key");
        QueryWorkers::with_defaults("127.0.0.1:2", 5, keys())
            .write_heartbeat(
                &store,
                now_ns - ravel_fleet::query_workers::default_liveness_window_ns() - 1,
            )
            .await
            .expect("put stale signed record");
        let reader = QueryWorkers::with_defaults("127.0.0.1:1", 5, keys())
            .with_record_rejects(metrics.query_worker_record_rejects().clone());
        let live = reader.live_set(&store, now_ns).await.expect("live set");
        assert_eq!(live.len(), 1, "only the reader itself is live");

        let body = render_distrib_and_metadata(
            Mode::Query,
            Some(&DistribSnapshot::from_metrics(&metrics)),
            None,
        );
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter\n")).count(),
            1,
            "exactly one counter TYPE header:\n{body}"
        );
        assert_eq!(
            samples_of(&body),
            vec![
                "ravel_query_worker_record_rejects_total{mode=\"query\",reason=\"missing_mac\"} 1",
                "ravel_query_worker_record_rejects_total{mode=\"query\",reason=\"bad_mac\"} 0",
                "ravel_query_worker_record_rejects_total{mode=\"query\",reason=\"oversize\"} 0",
                "ravel_query_worker_record_rejects_total{mode=\"query\",reason=\"malformed\"} 1",
                "ravel_query_worker_record_rejects_total{mode=\"query\",reason=\"stale_stamp\"} 1",
            ],
        );
        let lines: Vec<&str> = body.lines().collect();
        let last_capability = lines
            .iter()
            .rposition(|l| l.starts_with("ravel_distrib_fragment_capability_rejects_total{"))
            .expect("capability reject samples rendered");
        assert!(
            lines[last_capability + 1..]
                .iter()
                .take(2)
                .any(|l| l.starts_with(&format!("# TYPE {family} "))),
            "the record reject family renders beside the capability reject family:\n{body}"
        );

        let off = render_distrib_and_metadata(Mode::Query, None, None);
        assert!(
            !off.contains(family),
            "a process not distributing must render no record reject family:\n{off}"
        );
    }

    /// ADR-1689 decision 2: the slice reject counter renders one sample per
    /// `SliceReject` reason under exactly `{mode, reason}`, each carrying its
    /// own reason's count, every reason present at zero, and nothing at all
    /// for a process that built no Flight service.
    #[cfg(feature = "flight-sql")]
    #[test]
    fn sql_slice_reject_family_renders_each_reason_exactly() {
        use ravel_sql::SliceReject;

        let snapshot = SqlSliceRejectSnapshot {
            by_reason: [
                (SliceReject::Missing, 3),
                (SliceReject::BadMac, 5),
                (SliceReject::Expired, 7),
                (SliceReject::WrongSurface, 11),
            ],
        };
        let mut body = String::new();
        render_sql_slice_reject_family(&mut body, Mode::Query, Some(&snapshot));
        assert_eq!(
            body.matches("# TYPE ravel_sql_slice_rejects_total counter\n")
                .count(),
            1,
            "exactly one counter TYPE header:\n{body}"
        );
        let samples: Vec<&str> = body.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(
            samples,
            vec![
                "ravel_sql_slice_rejects_total{mode=\"query\",reason=\"missing\"} 3",
                "ravel_sql_slice_rejects_total{mode=\"query\",reason=\"bad_mac\"} 5",
                "ravel_sql_slice_rejects_total{mode=\"query\",reason=\"expired\"} 7",
                "ravel_sql_slice_rejects_total{mode=\"query\",reason=\"wrong_surface\"} 11",
            ],
        );
        assert_eq!(
            Label::SliceRejectReason(SliceReject::Missing).key(),
            "reason"
        );

        // A fresh set of counters, read the way the handler reads it, renders
        // all four reasons at zero.
        let mut zero = String::new();
        render_sql_slice_reject_family(
            &mut zero,
            Mode::All,
            Some(&SqlSliceRejectSnapshot::from_counters(
                &ravel_sql::SliceRejectCounters::default(),
            )),
        );
        let zero_samples: Vec<&str> = zero.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(
            zero_samples,
            vec![
                "ravel_sql_slice_rejects_total{mode=\"all\",reason=\"missing\"} 0",
                "ravel_sql_slice_rejects_total{mode=\"all\",reason=\"bad_mac\"} 0",
                "ravel_sql_slice_rejects_total{mode=\"all\",reason=\"expired\"} 0",
                "ravel_sql_slice_rejects_total{mode=\"all\",reason=\"wrong_surface\"} 0",
            ],
        );

        // No Flight service: no header and no sample.
        let mut off = String::new();
        render_sql_slice_reject_family(&mut off, Mode::Query, None);
        assert_eq!(off, "", "no Flight service must render no family");
    }

    /// ADR-1689 decision 1: the SQL slice TLS dial counter renders one sample
    /// under exactly `{mode}` carrying the count, and nothing at all for a
    /// process that built no Flight service.
    #[cfg(feature = "flight-sql")]
    #[test]
    fn sql_slice_tls_dial_family_renders_one_sample() {
        let mut body = String::new();
        render_sql_slice_tls_dial_family(&mut body, Mode::Query, Some(13));
        assert_eq!(
            body.matches("# TYPE ravel_sql_slice_tls_dials_total counter\n")
                .count(),
            1,
            "exactly one counter TYPE header:\n{body}"
        );
        let samples: Vec<&str> = body.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(
            samples,
            vec!["ravel_sql_slice_tls_dials_total{mode=\"query\"} 13"]
        );

        let mut off = String::new();
        render_sql_slice_tls_dial_family(&mut off, Mode::Query, None);
        assert_eq!(off, "", "no Flight service must render no family");
    }

    /// The three DDL families (issue #2374): one counter header each, the
    /// bytes HELP carrying `DDL_COST_BYTES` word for word, each statement row
    /// under `{mode, tenant_hash, kind, outcome}`, and every (phase, op) and
    /// every phase of a tenant bucket rendered with its own figure, zeros
    /// included.
    #[cfg(feature = "sql")]
    #[test]
    fn sql_ddl_family_renders_exact_samples() {
        use ravel_sql::{DdlKind, DdlPhase};

        let mut requests =
            [[0u64; ravel_object_store::instrument::STORE_OP_COUNT]; ravel_sql::DDL_PHASE_COUNT];
        requests[DdlPhase::Grant.index()][StoreOp::Get.index()] = 1;
        requests[DdlPhase::Probe.index()][StoreOp::Head.index()] = 2;
        requests[DdlPhase::Snapshot.index()][StoreOp::List.index()] = 3;
        requests[DdlPhase::Write.index()][StoreOp::Put.index()] = 4;
        let snapshot = DdlCostSnapshot {
            statements: vec![
                DdlStatementRow {
                    tenant: None,
                    kind: DdlKind::Create,
                    outcome: DdlStatementOutcome::Created,
                    statements: 5,
                },
                DdlStatementRow {
                    tenant: None,
                    kind: DdlKind::Drop,
                    outcome: DdlStatementOutcome::Error,
                    statements: 6,
                },
            ],
            cost: vec![DdlCostRow {
                tenant: None,
                requests,
                bytes: [7, 8, 9, 10],
            }],
        };
        let mut body = String::new();
        render_sql_ddl_family(&mut body, Mode::Query, &snapshot);
        for name in [
            "ravel_sql_ddl_statements_total",
            "ravel_sql_ddl_store_requests_total",
            "ravel_sql_ddl_store_bytes_total",
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {name} counter\n")).count(),
                1,
                "exactly one counter TYPE header for {name}:\n{body}"
            );
        }
        assert!(
            body.contains(&format!(
                "# HELP ravel_sql_ddl_store_bytes_total Object-store bytes read by SQL DDL \
                 statements, by tenant and phase. {}.\n",
                ravel_sql::DDL_COST_BYTES
            )),
            "{body}"
        );

        let samples: Vec<&str> = body.lines().filter(|l| !l.starts_with('#')).collect();
        let statements: Vec<&str> = samples
            .iter()
            .copied()
            .filter(|l| l.starts_with("ravel_sql_ddl_statements_total"))
            .collect();
        assert_eq!(
            statements,
            vec![
                "ravel_sql_ddl_statements_total{mode=\"query\",tenant_hash=\"other\",kind=\"create\",outcome=\"created\"} 5",
                "ravel_sql_ddl_statements_total{mode=\"query\",tenant_hash=\"other\",kind=\"drop\",outcome=\"error\"} 6",
            ],
        );
        let request_samples: Vec<&str> = samples
            .iter()
            .copied()
            .filter(|l| l.starts_with("ravel_sql_ddl_store_requests_total"))
            .collect();
        assert_eq!(
            request_samples.len(),
            ravel_sql::DDL_PHASE_COUNT * ravel_object_store::instrument::STORE_OP_COUNT
        );
        for (phase, op, value) in [
            ("grant", "get", 1),
            ("probe", "head", 2),
            ("snapshot", "list", 3),
            ("write", "put", 4),
            ("write", "get", 0),
            ("grant", "list_delimited", 0),
        ] {
            let line = format!(
                "ravel_sql_ddl_store_requests_total{{mode=\"query\",tenant_hash=\"other\",\
                 phase=\"{phase}\",op=\"{op}\"}} {value}"
            );
            assert!(request_samples.contains(&line.as_str()), "{line}\n{body}");
        }
        let byte_samples: Vec<&str> = samples
            .iter()
            .copied()
            .filter(|l| l.starts_with("ravel_sql_ddl_store_bytes_total"))
            .collect();
        assert_eq!(
            byte_samples,
            vec![
                "ravel_sql_ddl_store_bytes_total{mode=\"query\",tenant_hash=\"other\",phase=\"grant\"} 7",
                "ravel_sql_ddl_store_bytes_total{mode=\"query\",tenant_hash=\"other\",phase=\"probe\"} 8",
                "ravel_sql_ddl_store_bytes_total{mode=\"query\",tenant_hash=\"other\",phase=\"snapshot\"} 9",
                "ravel_sql_ddl_store_bytes_total{mode=\"query\",tenant_hash=\"other\",phase=\"write\"} 10",
            ],
        );
        assert_eq!(Label::DdlKind(DdlKind::Drop).key(), "kind");
        assert_eq!(
            Label::DdlOutcome(DdlStatementOutcome::NoOp).key(),
            "outcome"
        );
        assert_eq!(Label::DdlPhase(DdlPhase::Probe).key(), "phase");

        // Nothing recorded: the three headers and no sample.
        let mut empty = String::new();
        render_sql_ddl_family(&mut empty, Mode::Query, &DdlCostSnapshot::default());
        assert_eq!(empty.lines().filter(|l| !l.starts_with('#')).count(), 0);
    }

    /// `record_ddl` folds tenants by the same allowlist as `record`: a
    /// configured tenant keeps its own `tenant_hash`, every other tenant sums
    /// into `other`, and each call counts one statement.
    #[cfg(feature = "sql")]
    #[test]
    fn record_ddl_folds_tenants_and_counts_each_statement_once() {
        use ravel_sql::{DdlCost, DdlKind};
        use ravel_types::TenantId;

        let configured = TenantId::new("ddl-configured").hash();
        let metrics = QueryAccountingMetrics::new(HashSet::from([configured]));
        let cost = DdlCost::default();
        metrics.record_ddl(
            configured,
            DdlKind::Create,
            DdlStatementOutcome::Created,
            &cost,
        );
        for name in ["ddl-folded-a", "ddl-folded-b"] {
            metrics.record_ddl(
                TenantId::new(name).hash(),
                DdlKind::Create,
                DdlStatementOutcome::Created,
                &cost,
            );
        }
        metrics.record_ddl(configured, DdlKind::Drop, DdlStatementOutcome::NoOp, &cost);

        let snapshot = metrics.ddl_snapshot();
        let mut statements: Vec<(Option<TenantHash>, &str, &str, u64)> = snapshot
            .statements
            .iter()
            .map(|row| {
                (
                    row.tenant,
                    row.kind.name(),
                    row.outcome.name(),
                    row.statements,
                )
            })
            .collect();
        statements.sort_by_key(|row| (row.0.is_none(), row.1, row.2));
        assert_eq!(
            statements,
            vec![
                (Some(configured), "create", "created", 1),
                (Some(configured), "drop", "noop", 1),
                (None, "create", "created", 2),
            ]
        );
        assert_eq!(snapshot.cost.len(), 2, "one cost row per tenant bucket");
        assert!(
            metrics.snapshot().is_empty(),
            "DDL never adds a ravel_query_* row"
        );
        assert!(metrics.outcome_snapshot().is_empty());
    }

    #[test]
    fn render_includes_scrub_family() {
        let snapshot = ScrubSnapshot {
            signals: vec![
                ScrubSignalSnapshot {
                    signal: Signal::Metrics,
                    checksum_mismatch: ScrubLevelCounts {
                        l0: 2,
                        l1: 5,
                        rewrite: 0,
                    },
                    unreadable: ScrubUnreadableCounts {
                        access_denied: ScrubLevelCounts {
                            l0: 0,
                            l1: 6,
                            rewrite: 0,
                        },
                        permanent: ScrubLevelCounts {
                            l0: 8,
                            l1: 0,
                            rewrite: 0,
                        },
                        retry_exhausted: ScrubLevelCounts {
                            l0: 0,
                            l1: 0,
                            rewrite: 9,
                        },
                    },
                    postings_disagreement: 1,
                    seal_divergence_missing: 3,
                    seal_divergence_mismatched: 4,
                    cursor_position: 0.5,
                    rotation_behind: 7,
                    marker_held_ticks: 3,
                },
                ScrubSignalSnapshot {
                    signal: Signal::Logs,
                    checksum_mismatch: ScrubLevelCounts::default(),
                    unreadable: ScrubUnreadableCounts::default(),
                    postings_disagreement: 0,
                    seal_divergence_missing: 0,
                    seal_divergence_mismatched: 0,
                    cursor_position: 0.0,
                    rotation_behind: 0,
                    marker_held_ticks: 0,
                },
            ],
        };
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            Some(&snapshot),
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );

        assert!(
            body.contains(
                "ravel_scrub_checksum_mismatch_total{mode=\"maintain\",signal=\"metrics\",level=\"l0\"} 2"
            ),
            "missing checksum_mismatch l0 sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_scrub_checksum_mismatch_total{mode=\"maintain\",signal=\"metrics\",level=\"l1\"} 5"
            ),
            "missing checksum_mismatch l1 sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_scrub_checksum_mismatch_total{mode=\"maintain\",signal=\"metrics\",level=\"rewrite\"} 0"
            ),
            "missing checksum_mismatch rewrite sample:\n{body}"
        );
        for (level, reason, value) in [
            ("l1", "access_denied", 6),
            ("l0", "permanent", 8),
            ("rewrite", "retry_exhausted", 9),
            ("l0", "access_denied", 0),
        ] {
            let line = format!(
                "ravel_scrub_unreadable_total{{mode=\"maintain\",signal=\"metrics\",level=\
                 \"{level}\",reason=\"{reason}\"}} {value}"
            );
            assert_eq!(
                body.lines().filter(|l| *l == line).count(),
                1,
                "expected exactly one {line}:\n{body}"
            );
        }
        assert_eq!(
            body.lines()
                .filter(|l| l.starts_with("ravel_scrub_unreadable_total{"))
                .count(),
            18,
            "two signals by three levels by three reasons, zeros included"
        );
        assert!(
            body.contains("ravel_scrub_marker_held_ticks{mode=\"maintain\",signal=\"metrics\"} 3"),
            "missing marker_held_ticks gauge sample:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_scrub_marker_held_ticks gauge"),
            "marker_held_ticks must carry a gauge TYPE header:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_scrub_postings_disagreement_total{mode=\"maintain\",signal=\"metrics\"} 1"
            ),
            "missing postings_disagreement sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_scrub_seal_divergence_total{mode=\"maintain\",signal=\"metrics\",reason=\"missing\"} 3"
            ),
            "missing seal_divergence missing sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_scrub_seal_divergence_total{mode=\"maintain\",signal=\"metrics\",reason=\"mismatched\"} 4"
            ),
            "missing seal_divergence mismatched sample:\n{body}"
        );
        // Zero-valued signal still renders both reasons (zero-is-not-absence).
        assert!(
            body.contains(
                "ravel_scrub_seal_divergence_total{mode=\"maintain\",signal=\"logs\",reason=\"missing\"} 0"
            ),
            "a zero-valued signal must still render both seal-divergence reasons:\n{body}"
        );
        assert!(
            body.contains("ravel_scrub_cursor_position{mode=\"maintain\",signal=\"metrics\"} 0.5"),
            "missing cursor_position gauge sample:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_scrub_cursor_position gauge"),
            "cursor_position must carry a gauge TYPE header:\n{body}"
        );
        // Zero-valued signal (logs) still renders every level: zero-is-not-absence.
        assert!(
            body.contains(
                "ravel_scrub_checksum_mismatch_total{mode=\"maintain\",signal=\"logs\",level=\"l0\"} 0"
            ),
            "a zero-valued signal must still render every level:\n{body}"
        );
        // No tenant_hash label on this unauthenticated route (ADR-0044 §4).
        for line in body.lines().filter(|l| l.starts_with("ravel_scrub_")) {
            assert!(
                !line.contains("tenant_hash"),
                "scrub family must never render a tenant_hash label: {line}"
            );
        }
    }

    /// A `None` scrub snapshot (every process that runs no maintenance loop)
    /// renders no scrub series at all, matching the other maintenance
    /// families' gating.
    #[test]
    fn render_omits_scrub_family_when_absent() {
        let body = render(
            Mode::Query,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );
        assert!(
            !body.contains("ravel_scrub_"),
            "no scrub series should render when the snapshot is absent:\n{body}"
        );
    }

    /// A real cycle's figures reach `/metrics`, not just hand-built ones: run
    /// `reconcile_once`, read the copy it published on the controller, and
    /// render that. The duration is deterministic because the cycle measures
    /// itself on the controller's injected clock, so a fixed step gives a
    /// fixed rendered value and nothing here reads wall time.
    ///
    /// `render_includes_reconcile_cycle_series` below asserts the other three
    /// figures against distinct values; this one pins that the chain from the
    /// producing path to the exposition is connected at all.
    #[tokio::test]
    async fn reconcile_cycle_figures_reach_metrics_from_the_controller() {
        use ravel_ingest::{AdmissionController, AdmissionLimits, Clock};
        use ravel_object_store::memory::MemoryStore;
        use std::sync::atomic::{AtomicI64, Ordering};

        /// Advances a fixed step on every reading and returns the value before
        /// the step, so a cycle that takes one end stamp measures exactly one
        /// step. No wall-clock read enters the figure.
        struct SteppingClock {
            now_ns: AtomicI64,
            step_ns: i64,
        }

        impl Clock for SteppingClock {
            fn now_ns(&self) -> i64 {
                self.now_ns.fetch_add(self.step_ns, Ordering::Relaxed)
            }
        }

        const STEP_NS: i64 = 250_000;
        let clock = std::sync::Arc::new(SteppingClock {
            now_ns: AtomicI64::new(1_700_000_000_000_000_000),
            step_ns: STEP_NS,
        });
        let controller = AdmissionController::new(clock.clone(), AdmissionLimits::default());
        let store = MemoryStore::new();

        let start_ns = clock.now_ns();
        let stats = ravel_ingest::reconcile_once(
            &controller,
            &store,
            std::time::Duration::from_secs(30),
            start_ns,
        )
        .await;
        let cycle_metrics = crate::admission_reconcile::ReconcileCycleMetrics::default();
        cycle_metrics.record_cycle(&stats);

        let admission = AdmissionCountersSnapshot {
            reconcile_cycle: ReconcileCycleSnapshot::from_parts(
                controller.last_reconcile_cycle_stats(),
                cycle_metrics.keys_reaped_total(),
            ),
            ..Default::default()
        };
        let body = render(
            Mode::All,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &admission,
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert_eq!(
            stats.cycle_duration_ns, STEP_NS,
            "the cycle measures one step of the injected clock"
        );
        assert!(
            body.contains(
                "ravel_admission_reconciliation_cycle_duration_seconds{mode=\"all\"} 0.00025"
            ),
            "the cycle's own duration must render, in seconds:\n{body}"
        );
    }

    /// The reconciliation cycle figures reach `/metrics` (ADR-0057). Every
    /// value asserted, and each field given a different one: a renderer that
    /// read the wrong field, or wrote a constant, passes a presence-only test
    /// and fails this one.
    ///
    /// `keys_reaped_total` is the accumulated total from
    /// `admission_reconcile::ReconcileCycleMetrics`, not the last cycle's
    /// count, which is why it comes in through `from_parts` separately from
    /// the controller's per-cycle copy.
    #[test]
    fn render_includes_reconcile_cycle_series() {
        let admission = AdmissionCountersSnapshot {
            reconcile_cycle: ReconcileCycleSnapshot::from_parts(
                ravel_ingest::ReconcileCycleStats {
                    cycle_duration_ns: 1_250_000_000,
                    siblings_observed: 4,
                    stale_keys_skipped: 6,
                    keys_reaped: 2,
                },
                9,
            ),
            ..Default::default()
        };
        let body = render(
            Mode::All,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &admission,
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        for (header, sample) in [
            (
                "# TYPE ravel_admission_reconciliation_cycle_duration_seconds gauge",
                "ravel_admission_reconciliation_cycle_duration_seconds{mode=\"all\"} 1.25",
            ),
            (
                "# TYPE ravel_admission_reconciliation_siblings_observed gauge",
                "ravel_admission_reconciliation_siblings_observed{mode=\"all\"} 4",
            ),
            (
                "# TYPE ravel_admission_reconciliation_stale_keys_skipped gauge",
                "ravel_admission_reconciliation_stale_keys_skipped{mode=\"all\"} 6",
            ),
            (
                "# TYPE ravel_admission_reconciliation_keys_reaped_total counter",
                "ravel_admission_reconciliation_keys_reaped_total{mode=\"all\"} 9",
            ),
        ] {
            assert!(body.contains(header), "missing TYPE line {header}:\n{body}");
            assert!(body.contains(sample), "missing sample {sample}:\n{body}");
        }
    }

    /// The catalog sweep's per-kind deletes reach `/metrics` through the chain
    /// the maintenance tick drives: `CatalogSweepOutcome` to
    /// `record_catalog_sweep` to `from_metrics` to the rendered family. Two
    /// passes are recorded, so each sample is their sum, and every kind has a
    /// distinct value, so a renderer reading another kind's count fails.
    #[test]
    fn render_includes_catalog_objects_deleted_by_kind() {
        let safety = crate::maintain::MaintenanceSafetyMetrics::default();
        for _ in 0..2 {
            safety.record_catalog_sweep(
                Signal::Metrics,
                &ravel_maintain::CatalogSweepOutcome {
                    deleted: 15,
                    kept: 99,
                    deleted_csnap: 1,
                    deleted_npost: 2,
                    deleted_cstat: 3,
                    deleted_kidx: 4,
                    deleted_other: 5,
                    held_by_legal_hold: 0,
                },
            );
        }
        let snapshot = MaintenanceSafetySnapshot::from_metrics(&safety, 0);
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            Some(&snapshot),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );
        assert_eq!(
            body.matches("# TYPE ravel_maintain_catalog_objects_deleted_total counter\n")
                .count(),
            1,
            "exactly one TYPE header:\n{body}"
        );
        let samples: Vec<&str> = body
            .lines()
            .filter(|line| line.starts_with("ravel_maintain_catalog_objects_deleted_total{"))
            .collect();
        assert_eq!(
            samples,
            vec![
                "ravel_maintain_catalog_objects_deleted_total{mode=\"maintain\",kind=\"csnap\"} 2",
                "ravel_maintain_catalog_objects_deleted_total{mode=\"maintain\",kind=\"npost\"} 4",
                "ravel_maintain_catalog_objects_deleted_total{mode=\"maintain\",kind=\"cstat\"} 6",
                "ravel_maintain_catalog_objects_deleted_total{mode=\"maintain\",kind=\"kidx\"} 8",
                "ravel_maintain_catalog_objects_deleted_total{mode=\"maintain\",kind=\"other\"} 10",
            ]
        );
    }

    /// The catalog sweep's held count reaches `/metrics` per signal: the
    /// passes recorded in one cycle add up per signal, and a signal with no
    /// pass renders 0.
    #[test]
    fn catalog_objects_held_by_legal_hold_renders_per_signal() {
        let safety = crate::maintain::MaintenanceSafetyMetrics::default();
        safety.begin_scan_cycle();
        for (signal, held) in [
            (Signal::Metrics, 5),
            (Signal::Metrics, 2),
            (Signal::Logs, 3),
        ] {
            safety.record_catalog_sweep(
                signal,
                &ravel_maintain::CatalogSweepOutcome {
                    kept: held,
                    held_by_legal_hold: held,
                    ..ravel_maintain::CatalogSweepOutcome::default()
                },
            );
        }
        safety.publish_scan_cycle();
        let snapshot = MaintenanceSafetySnapshot::from_metrics(&safety, 0);
        let mut body = String::new();
        render_maintain_safety_family(&mut body, Mode::Maintain, &snapshot);

        let name = "ravel_maintain_catalog_objects_held_by_legal_hold";
        assert_eq!(
            body.lines()
                .filter(|l| *l == format!("# TYPE {name} gauge"))
                .count(),
            1,
            "exactly one TYPE line:\n{body}"
        );
        let samples: Vec<&str> = body
            .lines()
            .filter(|line| line.starts_with(&format!("{name}{{")))
            .collect();
        assert_eq!(
            samples,
            vec![
                "ravel_maintain_catalog_objects_held_by_legal_hold{mode=\"maintain\",signal=\"metrics\"} 7",
                "ravel_maintain_catalog_objects_held_by_legal_hold{mode=\"maintain\",signal=\"logs\"} 3",
                "ravel_maintain_catalog_objects_held_by_legal_hold{mode=\"maintain\",signal=\"spans\"} 0",
            ]
        );
    }

    /// The quarantine leg of orphan GC reaches `/metrics` (ADR-0058
    /// amendment), through the same `MaintenanceSafetyMetrics` the server
    /// already feeds every `SweepReport` into. The report is what a sweep pass
    /// returns, so this covers the whole chain the figures were stopping one
    /// step short of: `SweepReport` to counter to rendered sample. Rule 2's
    /// superseded-delete refusal and hold counters ride the same chain, and
    /// so does the erasure-request sweep's `.dreq` hold, through
    /// `record_erasure_sweep`. The query-audit shard's report goes through
    /// `record_unmaintained_superseded` and renders under `signal="audit"`.
    ///
    /// Every value distinct and every sample matched as a whole line: a
    /// renderer reading the wrong field of the snapshot renders a plausible
    /// number and fails here.
    #[test]
    fn render_includes_orphan_quarantine_series() {
        let safety = crate::maintain::MaintenanceSafetyMetrics::default();
        safety.record_sweep(
            Signal::Metrics,
            &ravel_maintain::SweepReport {
                orphans_deleted: 5,
                orphans_quarantined: 5,
                orphans_quarantine_refused: 2,
                quarantine_reaped: 3,
                superseded_deletes_refused: 4,
                superseded_held_by_snapshot: 7,
                superseded_held_by_unreadable_head: 8,
                superseded_held_by_pinned_window: 25,
                superseded_groups_held_by_legal_hold: 9,
                ..Default::default()
            },
        );
        safety.record_erasure_sweep(
            Signal::Metrics,
            &ravel_maintain::ErasureRequestSweepOutcome {
                deleted: 1,
                kept: 12,
                held_by_superseded_inputs: 11,
                refold_hours: std::collections::BTreeSet::new(),
            },
        );
        safety.record_unmaintained_superseded(
            Signal::Audit,
            &ravel_maintain::SweepReport {
                superseded_deletes_refused: 13,
                superseded_held_by_snapshot: 14,
                superseded_held_by_unreadable_head: 15,
                superseded_held_by_pinned_window: 26,
                superseded_groups_held_by_legal_hold: 16,
                ..Default::default()
            },
        );
        let snapshot = MaintenanceSafetySnapshot::from_metrics(&safety, 0);
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            Some(&snapshot),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );
        for (header, sample) in [
            (
                "# TYPE ravel_maintain_orphans_quarantined_total counter",
                "ravel_maintain_orphans_quarantined_total{mode=\"maintain\",signal=\"metrics\"} 5",
            ),
            (
                "# TYPE ravel_maintain_orphans_quarantine_refused_total counter",
                "ravel_maintain_orphans_quarantine_refused_total{mode=\"maintain\",\
                 signal=\"metrics\"} 2",
            ),
            (
                "# TYPE ravel_maintain_quarantine_reaped_total counter",
                "ravel_maintain_quarantine_reaped_total{mode=\"maintain\",signal=\"metrics\"} 3",
            ),
            (
                "# TYPE ravel_maintain_superseded_deletes_refused_total counter",
                "ravel_maintain_superseded_deletes_refused_total{mode=\"maintain\",\
                 signal=\"metrics\"} 4",
            ),
            (
                "# TYPE ravel_maintain_superseded_inputs_held_total counter",
                "ravel_maintain_superseded_inputs_held_total{mode=\"maintain\",\
                 signal=\"metrics\",reason=\"named\"} 7",
            ),
            (
                "# TYPE ravel_maintain_superseded_inputs_held_total counter",
                "ravel_maintain_superseded_inputs_held_total{mode=\"maintain\",\
                 signal=\"metrics\",reason=\"unreadable_head\"} 8",
            ),
            (
                "# TYPE ravel_maintain_superseded_inputs_held_total counter",
                "ravel_maintain_superseded_inputs_held_total{mode=\"maintain\",\
                 signal=\"metrics\",reason=\"pinned_window\"} 25",
            ),
            (
                "# TYPE ravel_maintain_superseded_groups_held_by_legal_hold_total counter",
                "ravel_maintain_superseded_groups_held_by_legal_hold_total{mode=\"maintain\",\
                 signal=\"metrics\"} 9",
            ),
            (
                "# TYPE ravel_maintain_dreq_held_by_superseded_inputs_total counter",
                "ravel_maintain_dreq_held_by_superseded_inputs_total{mode=\"maintain\",\
                 signal=\"metrics\"} 11",
            ),
            (
                "# TYPE ravel_maintain_superseded_deletes_refused_total counter",
                "ravel_maintain_superseded_deletes_refused_total{mode=\"maintain\",\
                 signal=\"audit\"} 13",
            ),
            (
                "# TYPE ravel_maintain_superseded_inputs_held_total counter",
                "ravel_maintain_superseded_inputs_held_total{mode=\"maintain\",\
                 signal=\"audit\",reason=\"named\"} 14",
            ),
            (
                "# TYPE ravel_maintain_superseded_inputs_held_total counter",
                "ravel_maintain_superseded_inputs_held_total{mode=\"maintain\",\
                 signal=\"audit\",reason=\"unreadable_head\"} 15",
            ),
            (
                "# TYPE ravel_maintain_superseded_inputs_held_total counter",
                "ravel_maintain_superseded_inputs_held_total{mode=\"maintain\",\
                 signal=\"audit\",reason=\"pinned_window\"} 26",
            ),
            (
                "# TYPE ravel_maintain_superseded_groups_held_by_legal_hold_total counter",
                "ravel_maintain_superseded_groups_held_by_legal_hold_total{mode=\"maintain\",\
                 signal=\"audit\"} 16",
            ),
        ] {
            assert!(body.contains(header), "missing TYPE line {header}:\n{body}");
            assert!(
                body.lines().any(|line| line == sample),
                "missing sample {sample}:\n{body}"
            );
        }

        // The alerts shard shares the families and nothing was recorded for
        // it, so it renders at zero rather than borrowing the audit counts.
        assert!(
            body.lines().any(|line| line
                == "ravel_maintain_superseded_deletes_refused_total{mode=\"maintain\",\
                    signal=\"alerts\"} 0"),
            "the alerts shard's refusal sample must render at zero:\n{body}"
        );

        // A signal the pass never touched still renders, at zero, like every
        // other series in this family.
        assert!(
            body.contains(
                "ravel_maintain_orphans_quarantined_total{mode=\"maintain\",\
                           signal=\"logs\"} 0"
            ),
            "an untouched signal must still render:\n{body}"
        );
    }

    /// ADR-0044 section 4's allowlist is closed at the `Label` type (see
    /// `exposition_renders_store_metrics_and_rejects_unlisted_labels`), but
    /// that only proves a label *could* be constructed safely, not that this
    /// family declines to construct the unsafe one. ADR-0048 names
    /// `tenant_hash` for these counters; ADR-0044 blocks any per-tenant
    /// series on this unauthenticated route until ADR-0051's opt-in flag
    /// exists, and it does not exist in this codebase today (see
    /// `crate::maintain::MaintenanceSafetyMetrics`'s doc comment). This test
    /// pins the resulting decision -- `mode` and `signal` only, never
    /// `tenant_hash` -- so a later change cannot reintroduce it silently.
    #[test]
    fn maintain_safety_family_never_renders_a_tenant_hash_label() {
        let snapshot = MaintenanceSafetySnapshot {
            legal_hold_refresh_failures: 1,
            objects_deleted_quarantine_reaped: 1,
            objects_deleted_superseded_records_deleted: 1,
            objects_deleted_superseded_data_deleted: 1,
            objects_deleted_unreferenced_parts_deleted: 1,
            catalog_objects_deleted: CatalogObjectKind::ALL
                .iter()
                .map(|&kind| (kind, 1))
                .collect(),
            alert_retention_skipped: Vec::new(),
            unmaintained_orphan_breaker_trips: vec![(Signal::Alerts, 1), (Signal::Audit, 1)],
            unmaintained_superseded: [Signal::Alerts, Signal::Audit]
                .into_iter()
                .map(|signal| {
                    (
                        signal,
                        crate::maintain::UnmaintainedSupersededCounts {
                            deletes_refused: 1,
                            held_named: 1,
                            held_unreadable_head: 1,
                            held_pinned_window: 1,
                            groups_held_by_legal_hold: 1,
                        },
                    )
                })
                .collect(),
            compaction_inputs_skipped: vec![
                (
                    Signal::Logs,
                    ravel_maintain::CompactionInputSkipReason::UnwritableStreamAttrs,
                    1,
                ),
                (
                    Signal::Audit,
                    ravel_maintain::CompactionInputSkipReason::UnwritableStreamAttrs,
                    1,
                ),
            ],
            erasure_unwritable_objects: vec![(
                Signal::Logs,
                ravel_maintain::CompactionInputSkipReason::UnwritableStreamAttrs,
                1,
            )],
            count_index_list_refused: vec![(
                Signal::Logs,
                ravel_maintain::retention::CountIndexListSite::Retention,
                1,
            )],
            late_commit_records: vec![(Signal::Logs, 1)],
            store_clock_unobserved: vec![(Signal::Logs, 1)],
            all_inputs_late_buckets: vec![(Signal::Logs, 1)],
            retention_held_out_of_window_objects: 1,
            retention_held_by_lease_buckets: 1,
            retention_unaddressable_held_buckets: 1,
            compaction_held_out_of_window_buckets: 1,
            compaction_held_unknown_section_buckets: 1,
            compaction_refused: ravel_maintain::CompactionRefusedReason::ALL
                .iter()
                .map(|&reason| (reason, 1))
                .collect(),
            compaction_deadline_abandoned: ravel_maintain::compact::DeadlineAbandonReason::ALL
                .iter()
                .map(|&reason| (reason, 1))
                .collect(),
            compaction_admission_deferred: ravel_maintain::compact::AdmissionDeferReason::ALL
                .iter()
                .map(|&reason| (reason, 1))
                .collect(),
            compaction_admission_granted_units: 1,
            compaction_admission_granted_ceiling_bytes: 1,
            compaction_admission_granted_bytes: 1,
            compaction_deadline_widened: 1,
            signals: vec![MaintenanceSafetySignalSnapshot {
                signal: Signal::Metrics,
                conservation_aborts: 1,
                orphan_breaker_trips: 1,
                orphans_withheld: 1,
                orphans_present: 1,
                orphans_quarantined: 1,
                orphans_quarantine_refused: 1,
                superseded_deletes_refused: 1,
                superseded_inputs_held_named: 1,
                superseded_inputs_held_unreadable_head: 1,
                superseded_inputs_held_pinned_window: 1,
                superseded_groups_held_by_legal_hold: 1,
                dreq_held_by_superseded_inputs: 1,
                quarantine_reaped: 1,
                l0_records_pending: 1,
                bytes_reclaimed: 1,
                retention_lag_ns: 1,
                compaction_backlog_buckets: 1,
                compaction_backlog_oldest_age_ns: 1,
                units_scan_failed: 1,
                erasure_oldest_pending_age_ns: 1,
                erasure_requests_past_deadline: 1,
                erasure_requests_blocked_by_head: 1,
                erasure_requests_waiting_for_newer_head: 1,
                erasure_requests_without_refold_route: 1,
                erasure_first_sights: 1,
                catalog_objects_held_by_legal_hold: 1,
                claims_acquired: 1,
                claims_stolen: 1,
                claims_lost: 1,
                claim_renew_failures: 1,
                claims_skipped: 1,
            }],
        };
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            Some(&snapshot),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );

        for line in body.lines() {
            let expected_keys = if line
                .starts_with("ravel_maintain_legal_hold_refresh_failures_total")
                || line.starts_with("ravel_maintain_retention_held_")
            {
                vec!["mode"]
            } else if line.starts_with("ravel_maintain_conservation_aborts_total")
                || line.starts_with("ravel_maintain_orphan_breaker_tripped_total")
                || line.starts_with("ravel_maintain_orphans_withheld")
                || line.starts_with("ravel_maintain_orphans_present")
                || line.starts_with("ravel_maintain_orphans_quarantined_total")
                || line.starts_with("ravel_maintain_orphans_quarantine_refused_total")
                || line.starts_with("ravel_maintain_superseded_deletes_refused_total")
                || line.starts_with("ravel_maintain_superseded_groups_held_by_legal_hold_total")
                || line.starts_with("ravel_maintain_dreq_held_by_superseded_inputs_total")
                || line.starts_with("ravel_maintain_quarantine_reaped_total")
                || line.starts_with("ravel_maintain_l0_records_pending")
                || line.starts_with("ravel_maintain_bytes_reclaimed_total")
                || line.starts_with("ravel_maintain_retention_lag_seconds")
                || line.starts_with("ravel_maintain_compaction_backlog_buckets")
                || line.starts_with("ravel_maintain_compaction_backlog_oldest_age_seconds")
                || line.starts_with("ravel_maintain_units_scan_failed")
                || line.starts_with("ravel_maintain_erasure_oldest_pending_request_age_seconds")
                || line.starts_with("ravel_maintain_erasure_requests_past_deadline")
                || line.starts_with("ravel_maintain_erasure_requests_blocked_by_head")
                || line.starts_with("ravel_maintain_erasure_requests_waiting_for_newer_head")
                || line.starts_with("ravel_maintain_erasure_requests_without_refold_route_total")
                || line.starts_with("ravel_maintain_erasure_first_sights")
                || line.starts_with("ravel_maintain_catalog_objects_held_by_legal_hold")
                || line.starts_with("ravel_maintain_late_commit_records_total")
                || line.starts_with("ravel_maintain_store_clock_unobserved_total")
                || line.starts_with("ravel_maintain_all_inputs_late_buckets_total")
            {
                vec!["mode", "signal"]
            } else if line.starts_with("ravel_maintain_superseded_inputs_held_total")
                || line.starts_with("ravel_maintain_compaction_inputs_skipped_total")
                || line.starts_with("ravel_maintain_erasure_unwritable_objects_total")
            {
                vec!["mode", "signal", "reason"]
            } else if line.starts_with("ravel_maintain_count_index_list_refused_total") {
                vec!["mode", "signal", "site"]
            } else if line.starts_with("ravel_maintain_objects_deleted_total")
                || line.starts_with("ravel_maintain_catalog_objects_deleted_total")
            {
                vec!["mode", "kind"]
            } else {
                continue;
            };
            let brace = line.find('{').expect("sample line carries labels");
            let labels = &line[brace + 1..line.find('}').expect("closed label block")];
            let keys: Vec<&str> = labels
                .split(',')
                .map(|pair| pair.split_once('=').expect("label is key=value").0)
                .collect();
            assert_eq!(
                keys, expected_keys,
                "maintain-safety sample carries an unexpected label set: {line}"
            );
        }
    }

    /// A fresh maintain process renders both erasure deadline gauges (issue
    /// #1375) and the four ADR-4747 catalog-wait series at 0 for every
    /// maintained signal before its first cycle, so a rule reads 0 rather than
    /// nothing.
    #[test]
    fn erasure_deadline_gauges_render_zero_from_process_start() {
        let safety = crate::maintain::MaintenanceSafetyMetrics::default();
        let snapshot = MaintenanceSafetySnapshot::from_metrics(&safety, 0);
        let body = render(
            Mode::Maintain,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            Some(&snapshot),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            false,
        );
        for (name, kind) in [
            (
                "ravel_maintain_erasure_oldest_pending_request_age_seconds",
                "gauge",
            ),
            ("ravel_maintain_erasure_requests_past_deadline", "gauge"),
            ("ravel_maintain_erasure_requests_blocked_by_head", "gauge"),
            (
                "ravel_maintain_erasure_requests_waiting_for_newer_head",
                "gauge",
            ),
            (
                "ravel_maintain_erasure_requests_without_refold_route_total",
                "counter",
            ),
            ("ravel_maintain_erasure_first_sights", "gauge"),
            ("ravel_maintain_catalog_objects_held_by_legal_hold", "gauge"),
        ] {
            assert_eq!(
                body.lines()
                    .filter(|l| *l == format!("# TYPE {name} {kind}"))
                    .count(),
                1,
                "{name} TYPE line:\n{body}"
            );
            assert_eq!(
                body.lines()
                    .filter(|l| l.starts_with(&format!("# HELP {name} ")))
                    .count(),
                1,
                "{name} HELP line:\n{body}"
            );
            for signal in ["metrics", "logs", "spans"] {
                let line = format!("{name}{{mode=\"maintain\",signal=\"{signal}\"}} 0");
                assert_eq!(
                    body.lines().filter(|l| *l == line).count(),
                    1,
                    "expected exactly one sample line {line}:\n{body}"
                );
            }
        }
    }

    /// `ravel_alert_retention_skipped_total` renders one sample per member of
    /// its closed reason set, each carrying the count recorded under that
    /// reason and no other label than `mode` and `reason` (ADR-1688 decision 3).
    #[test]
    fn alert_retention_skipped_renders_each_reason_with_its_own_count() {
        use crate::maintain::AlertRetentionSkipReason as Reason;
        let metrics = crate::maintain::MaintenanceSafetyMetrics::default();
        for (reason, times) in [
            (Reason::Absent, 1),
            (Reason::Undecodable, 2),
            (Reason::UnsupportedVersion, 3),
            (Reason::WatermarkBelowFloor, 4),
            (Reason::StoreError, 5),
        ] {
            for _ in 0..times {
                metrics.record_alert_retention_skipped(reason);
            }
        }
        let snapshot = MaintenanceSafetySnapshot::from_metrics(&metrics, 0);
        let mut body = String::new();
        render_maintain_safety_family(&mut body, Mode::Maintain, &snapshot);

        let family = "ravel_alert_retention_skipped_total";
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter\n")).count(),
            1,
            "{body}"
        );
        let help = body
            .lines()
            .find(|line| line.starts_with(&format!("# HELP {family} ")))
            .expect("help line");
        // The family carries no tenant label, so the help text must not read as
        // a statement about one tenant, and its remedy must be true for every
        // reason: store_error is an object-storage problem, not the evaluator's.
        assert!(
            help.contains(
                "a sustained nonzero rate says some tenant's alert history is not being swept, \
                 not which one. For store_error the remedy is object-storage access from this \
                 process; for every other reason it is on the alert evaluator, which is not \
                 running or cannot write its memo."
            ),
            "{help}"
        );
        assert!(!help.contains("the remedy is on the evaluator"), "{help}");
        let samples: Vec<&str> = body
            .lines()
            .filter(|line| line.starts_with(&format!("{family}{{")))
            .collect();
        assert_eq!(
            samples,
            vec![
                "ravel_alert_retention_skipped_total{mode=\"maintain\",reason=\"absent\"} 1",
                "ravel_alert_retention_skipped_total{mode=\"maintain\",reason=\"undecodable\"} 2",
                "ravel_alert_retention_skipped_total{mode=\"maintain\",reason=\"unsupported_version\"} 3",
                "ravel_alert_retention_skipped_total{mode=\"maintain\",reason=\"watermark_below_floor\"} 4",
                "ravel_alert_retention_skipped_total{mode=\"maintain\",reason=\"store_error\"} 5",
            ]
        );
    }

    /// `ravel_maintain_compaction_inputs_skipped_total` renders one sample per
    /// signal whose compaction can skip an input and per reason, each from
    /// zero, carrying exactly `mode`, `signal` and `reason` (issue #2554). The
    /// snapshot constructor reads the process-wide counter ravel-maintain
    /// keeps, and on a process that skipped nothing every sample is 0.
    #[test]
    fn compaction_inputs_skipped_renders_each_signal_and_reason() {
        use ravel_maintain::CompactionInputSkipReason as Reason;
        let from_process = MaintenanceSafetySnapshot::from_metrics(
            &crate::maintain::MaintenanceSafetyMetrics::default(),
            0,
        );
        assert_eq!(
            from_process.compaction_inputs_skipped,
            vec![
                (Signal::Logs, Reason::UnwritableStreamAttrs, 0),
                (Signal::Audit, Reason::UnwritableStreamAttrs, 0),
            ]
        );

        let snapshot = MaintenanceSafetySnapshot {
            compaction_inputs_skipped: vec![
                (Signal::Logs, Reason::UnwritableStreamAttrs, 3),
                (Signal::Audit, Reason::UnwritableStreamAttrs, 0),
            ],
            ..from_process
        };
        let mut body = String::new();
        render_maintain_safety_family(&mut body, Mode::Maintain, &snapshot);

        let family = "ravel_maintain_compaction_inputs_skipped_total";
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter\n")).count(),
            1,
            "{body}"
        );
        assert_eq!(
            body.matches(&format!("# HELP {family} ")).count(),
            1,
            "{body}"
        );
        let samples: Vec<&str> = body
            .lines()
            .filter(|line| line.starts_with(&format!("{family}{{")))
            .collect();
        assert_eq!(
            samples,
            vec![
                "ravel_maintain_compaction_inputs_skipped_total{mode=\"maintain\",signal=\"logs\",reason=\"unwritable_stream_attrs\"} 3",
                "ravel_maintain_compaction_inputs_skipped_total{mode=\"maintain\",signal=\"audit\",reason=\"unwritable_stream_attrs\"} 0",
            ]
        );
    }

    /// `ravel_maintain_erasure_unwritable_objects_total` renders one sample per
    /// signal whose erasure rewrite can be blocked by an unwritable object and
    /// per reason, carrying exactly `mode`, `signal` and `reason` (issue
    /// #2580). The snapshot constructor lists the logs signal and every reason
    /// whatever the counter holds, so the series exists from zero. The value
    /// read from the process is not pinned here: the erasure tests in
    /// `maintain` move the same process-wide counter.
    #[test]
    fn erasure_unwritable_objects_renders_each_signal_and_reason() {
        use ravel_maintain::CompactionInputSkipReason as Reason;
        let from_process = MaintenanceSafetySnapshot::from_metrics(
            &crate::maintain::MaintenanceSafetyMetrics::default(),
            0,
        );
        let shape: Vec<(Signal, Reason)> = from_process
            .erasure_unwritable_objects
            .iter()
            .map(|&(signal, reason, _)| (signal, reason))
            .collect();
        assert_eq!(shape, vec![(Signal::Logs, Reason::UnwritableStreamAttrs)]);

        let family = "ravel_maintain_erasure_unwritable_objects_total";
        for value in [0, 2] {
            let snapshot = MaintenanceSafetySnapshot {
                erasure_unwritable_objects: vec![(
                    Signal::Logs,
                    Reason::UnwritableStreamAttrs,
                    value,
                )],
                ..from_process.clone()
            };
            let mut body = String::new();
            render_maintain_safety_family(&mut body, Mode::Maintain, &snapshot);
            assert_eq!(
                body.matches(&format!("# TYPE {family} counter\n")).count(),
                1,
                "{body}"
            );
            assert_eq!(
                body.matches(&format!("# HELP {family} ")).count(),
                1,
                "{body}"
            );
            let samples: Vec<&str> = body
                .lines()
                .filter(|line| line.starts_with(&format!("{family}{{")))
                .collect();
            assert_eq!(
                samples,
                vec![format!(
                    "{family}{{mode=\"maintain\",signal=\"logs\",reason=\"unwritable_stream_attrs\"}} {value}"
                )]
            );
        }
    }

    /// The three late-commit fence families (ADR-4561 R3, R8, ADR-5060
    /// decision 5.1) each render one
    /// sample per maintained signal carrying exactly `mode` and `signal`, with
    /// the snapshot's own count, from zero. The values read from the process
    /// are not pinned here: the fence tests move the same counters.
    #[test]
    fn late_commit_fence_families_render_each_maintained_signal() {
        let from_process = MaintenanceSafetySnapshot::from_metrics(
            &crate::maintain::MaintenanceSafetyMetrics::default(),
            0,
        );
        let signals = |pairs: &[(Signal, u64)]| pairs.iter().map(|&(s, _)| s).collect::<Vec<_>>();
        assert_eq!(
            signals(&from_process.late_commit_records),
            crate::maintain::MAINTAINED_SIGNALS.to_vec()
        );
        assert_eq!(
            signals(&from_process.store_clock_unobserved),
            crate::maintain::MAINTAINED_SIGNALS.to_vec()
        );
        assert_eq!(
            signals(&from_process.all_inputs_late_buckets),
            crate::maintain::MAINTAINED_SIGNALS.to_vec()
        );
        let snapshot = MaintenanceSafetySnapshot {
            late_commit_records: vec![(Signal::Metrics, 0), (Signal::Logs, 4), (Signal::Spans, 0)],
            store_clock_unobserved: vec![
                (Signal::Metrics, 7),
                (Signal::Logs, 0),
                (Signal::Spans, 1),
            ],
            all_inputs_late_buckets: vec![
                (Signal::Metrics, 0),
                (Signal::Logs, 3),
                (Signal::Spans, 0),
            ],
            ..from_process.clone()
        };
        let mut body = String::new();
        render_maintain_safety_family(&mut body, Mode::Maintain, &snapshot);
        for (family, expected) in [
            (
                "ravel_maintain_late_commit_records_total",
                [("metrics", 0), ("logs", 4), ("spans", 0)],
            ),
            (
                "ravel_maintain_store_clock_unobserved_total",
                [("metrics", 7), ("logs", 0), ("spans", 1)],
            ),
            (
                "ravel_maintain_all_inputs_late_buckets_total",
                [("metrics", 0), ("logs", 3), ("spans", 0)],
            ),
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {family} counter\n")).count(),
                1,
                "{body}"
            );
            assert_eq!(
                body.matches(&format!("# HELP {family} ")).count(),
                1,
                "{body}"
            );
            let samples: Vec<&str> = body
                .lines()
                .filter(|line| line.starts_with(&format!("{family}{{")))
                .collect();
            let want: Vec<String> = expected
                .iter()
                .map(|(signal, value)| {
                    format!("{family}{{mode=\"maintain\",signal=\"{signal}\"}} {value}")
                })
                .collect();
            assert_eq!(samples, want);
        }
    }

    /// A maintain-safety snapshot with `set` applied to every signal's entry,
    /// for the per-family render tests below.
    fn safety_snapshot_with(
        set: impl Fn(&mut MaintenanceSafetySignalSnapshot),
    ) -> MaintenanceSafetySnapshot {
        let mut snapshot = MaintenanceSafetySnapshot::from_metrics(
            &crate::maintain::MaintenanceSafetyMetrics::default(),
            0,
        );
        for signal in &mut snapshot.signals {
            set(signal);
        }
        snapshot
    }

    /// Asserts `family` renders, in every mode, exactly one `# HELP` and one
    /// `# TYPE <family> <kind>` header and exactly `expected` as its sample
    /// lines, in that order. `expected` is given per signal as the value
    /// string; the label block is built here from the mode and the signal, so
    /// a sample with an extra, missing or reordered label fails.
    fn assert_safety_family_renders(
        snapshot: &MaintenanceSafetySnapshot,
        family: &str,
        kind: &str,
        expected: &[(Signal, &str)],
    ) {
        for mode in [Mode::All, Mode::Gateway, Mode::Query, Mode::Maintain] {
            let mut body = String::new();
            render_maintain_safety_family(&mut body, mode, snapshot);
            assert_eq!(
                body.matches(&format!("# HELP {family} ")).count(),
                1,
                "{family} must carry exactly one HELP header in mode {mode:?}:\n{body}"
            );
            assert_eq!(
                body.matches(&format!("# TYPE {family} {kind}\n")).count(),
                1,
                "{family} must carry exactly one `{kind}` TYPE header in mode {mode:?}:\n{body}"
            );
            let samples: Vec<&str> = body
                .lines()
                .filter(|line| line.starts_with(&format!("{family}{{")))
                .collect();
            let want: Vec<String> = expected
                .iter()
                .map(|(signal, value)| {
                    format!(
                        "{family}{{mode=\"{}\",signal=\"{}\"}} {value}",
                        mode_name(mode),
                        signal_name(*signal)
                    )
                })
                .collect();
            assert_eq!(
                samples, want,
                "{family} samples in mode {mode:?} must be exactly one per signal, labelled \
                 {{mode, signal}} and nothing else"
            );
        }
    }

    /// `ravel_maintain_bytes_reclaimed_total` (issue #1729): a counter, one
    /// header in every mode, one `{mode, signal}` sample per maintained signal
    /// carrying that signal's own figure.
    #[test]
    fn bytes_reclaimed_family_pins_name_type_and_labels() {
        let snapshot = safety_snapshot_with(|s| {
            s.bytes_reclaimed = match s.signal {
                Signal::Metrics => 4096,
                Signal::Logs => 7,
                _ => 0,
            };
        });
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_bytes_reclaimed_total",
            "counter",
            &[
                (Signal::Metrics, "4096"),
                (Signal::Logs, "7"),
                (Signal::Spans, "0"),
            ],
        );
    }

    /// `ravel_maintain_retention_lag_seconds` (issue #1729): a gauge, one
    /// header in every mode, one `{mode, signal}` sample per maintained signal,
    /// converted from the snapshot's nanoseconds to seconds.
    #[test]
    fn retention_lag_family_pins_name_type_labels_and_unit() {
        let snapshot = safety_snapshot_with(|s| {
            s.retention_lag_ns = match s.signal {
                Signal::Metrics => 84_600_000_000_000,
                Signal::Logs => 1_500_000_000,
                _ => 0,
            };
        });
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_retention_lag_seconds",
            "gauge",
            &[
                (Signal::Metrics, "84600"),
                (Signal::Logs, "1.5"),
                (Signal::Spans, "0"),
            ],
        );
    }

    /// `ravel_maintain_compaction_backlog_buckets` and
    /// `ravel_maintain_compaction_backlog_oldest_age_seconds` (issue #3853):
    /// gauges, one header each in every mode, one `{mode, signal}` sample per
    /// maintained signal, the age converted from the snapshot's nanoseconds to
    /// seconds.
    #[test]
    fn compaction_backlog_families_pin_name_type_labels_and_unit() {
        let snapshot = safety_snapshot_with(|s| {
            (
                s.compaction_backlog_buckets,
                s.compaction_backlog_oldest_age_ns,
            ) = match s.signal {
                Signal::Logs => (6, 4_164_400_000_000),
                Signal::Metrics => (3, 11_220_000_000_000),
                _ => (0, 0),
            };
        });
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_compaction_backlog_buckets",
            "gauge",
            &[
                (Signal::Metrics, "3"),
                (Signal::Logs, "6"),
                (Signal::Spans, "0"),
            ],
        );
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_compaction_backlog_oldest_age_seconds",
            "gauge",
            &[
                (Signal::Metrics, "11220"),
                (Signal::Logs, "4164.4"),
                (Signal::Spans, "0"),
            ],
        );
    }

    /// `ravel_maintain_claims_acquired_total` (ADR-1029 decision 3, #1035): a
    /// counter, one header in every mode, one `{mode, signal}` sample per
    /// maintained signal, fresh acquisitions and steals both counted.
    #[test]
    fn claims_acquired_family_pins_name_type_and_labels() {
        let snapshot = safety_snapshot_with(|s| {
            s.claims_acquired = match s.signal {
                Signal::Metrics => 5,
                Signal::Logs => 2,
                _ => 0,
            };
        });
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_claims_acquired_total",
            "counter",
            &[
                (Signal::Metrics, "5"),
                (Signal::Logs, "2"),
                (Signal::Spans, "0"),
            ],
        );
    }

    /// `ravel_maintain_claims_stolen_total` (ADR-1029 decision 3, #1035): a
    /// counter, always a subset of `ravel_maintain_claims_acquired_total`, one
    /// header in every mode, one `{mode, signal}` sample per maintained signal.
    #[test]
    fn claims_stolen_family_pins_name_type_and_labels() {
        let snapshot = safety_snapshot_with(|s| {
            s.claims_stolen = match s.signal {
                Signal::Metrics => 3,
                Signal::Logs => 0,
                _ => 0,
            };
        });
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_claims_stolen_total",
            "counter",
            &[
                (Signal::Metrics, "3"),
                (Signal::Logs, "0"),
                (Signal::Spans, "0"),
            ],
        );
    }

    /// `ravel_maintain_claims_lost_total` (ADR-1029 decision 3, #1035): a
    /// counter, one header in every mode, one `{mode, signal}` sample per
    /// maintained signal.
    #[test]
    fn claims_lost_family_pins_name_type_and_labels() {
        let snapshot = safety_snapshot_with(|s| {
            s.claims_lost = match s.signal {
                Signal::Metrics => 4,
                Signal::Logs => 1,
                _ => 0,
            };
        });
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_claims_lost_total",
            "counter",
            &[
                (Signal::Metrics, "4"),
                (Signal::Logs, "1"),
                (Signal::Spans, "0"),
            ],
        );
    }

    /// `ravel_maintain_claim_renew_failures_total` (ADR-1029 decision 3,
    /// #1035): a counter, distinct from `ravel_maintain_claims_lost_total`
    /// (a store-error renewal is not a lost claim), one header in every mode,
    /// one `{mode, signal}` sample per maintained signal.
    #[test]
    fn claim_renew_failures_family_pins_name_type_and_labels() {
        let snapshot = safety_snapshot_with(|s| {
            s.claim_renew_failures = match s.signal {
                Signal::Metrics => 6,
                Signal::Logs => 0,
                _ => 0,
            };
        });
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_claim_renew_failures_total",
            "counter",
            &[
                (Signal::Metrics, "6"),
                (Signal::Logs, "0"),
                (Signal::Spans, "0"),
            ],
        );
    }

    /// `ravel_maintain_claims_skipped_total` (ADR-1029 decision 3, #1035): a
    /// counter, one header in every mode, one `{mode, signal}` sample per
    /// maintained signal.
    #[test]
    fn claims_skipped_family_pins_name_type_and_labels() {
        let snapshot = safety_snapshot_with(|s| {
            s.claims_skipped = match s.signal {
                Signal::Metrics => 9,
                Signal::Logs => 0,
                _ => 0,
            };
        });
        assert_safety_family_renders(
            &snapshot,
            "ravel_maintain_claims_skipped_total",
            "counter",
            &[
                (Signal::Metrics, "9"),
                (Signal::Logs, "0"),
                (Signal::Spans, "0"),
            ],
        );
    }

    /// `ravel_maintain_claims_skipped_total`'s HELP text names every claim
    /// skip reason by the name its skip log line prints, version_protected_claim
    /// (ADR-4233 decision 4, H8) with the others. The family carries no
    /// per-reason label, so this text is where `/metrics` says which reasons
    /// it counts and that a version-protected claim is never stolen.
    #[test]
    fn claims_skipped_help_text_names_the_version_protected_reason() {
        use ravel_maintain::ClaimSkipReason;

        let snapshot = safety_snapshot_with(|_| {});
        let mut body = String::new();
        render_maintain_safety_family(&mut body, Mode::All, &snapshot);
        let help_line = body
            .lines()
            .find(|line| line.starts_with("# HELP ravel_maintain_claims_skipped_total "))
            .expect("claims_skipped HELP header present");
        for reason in [
            ClaimSkipReason::HeldByAnother,
            ClaimSkipReason::StealLost,
            ClaimSkipReason::UnreadableClaim,
            ClaimSkipReason::VersionProtectedClaim,
            ClaimSkipReason::VanishedTwice,
        ] {
            assert!(
                help_line.contains(reason.name()),
                "HELP text must name the {} reason:\n{help_line}",
                reason.name()
            );
        }
        assert!(
            help_line.contains("never stolen at any age"),
            "HELP text must say a version-protected claim is never stolen:\n{help_line}"
        );
    }

    #[test]
    fn cache_family_renders_both_caches_labeled_distinctly_and_omits_single_flight_collapses() {
        // the fetcher cache (cache="fetch") and the catalog byte
        // cache (cache="catalog") share this family, told apart by the `cache`
        // label, so the documented hit-rate formula covers every ADR-0046
        // cache. Distinct values per cache so a mislabeled sample is caught.
        let fetch = CacheMetricsSnapshot {
            hits: 10,
            misses: 4,
            bytes_served: 2048,
            bytes_admitted: 1024,
            admissions_rejected_size: 1,
            evictions: 2,
            single_flight_collapses: 99,
            disk_errors_degraded_to_misses: 3,
            disk_entries_expired_max_age: 7,
        };
        let catalog = CacheMetricsSnapshot {
            hits: 70,
            misses: 5,
            bytes_served: 4096,
            bytes_admitted: 8192,
            admissions_rejected_size: 0,
            evictions: 6,
            single_flight_collapses: 11,
            disk_errors_degraded_to_misses: 0,
            disk_entries_expired_max_age: 0,
        };
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            Some(&fetch),
            None,
            Some(&catalog),
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        // Fetcher cache, labeled cache="fetch".
        assert!(
            body.contains("ravel_cache_hits_total{mode=\"gateway\",cache=\"fetch\"} 10"),
            "missing fetch cache hits sample:\n{body}"
        );
        assert!(
            body.contains("ravel_cache_misses_total{mode=\"gateway\",cache=\"fetch\"} 4"),
            "missing fetch cache misses sample:\n{body}"
        );
        assert!(
            body.contains("ravel_cache_bytes_served_total{mode=\"gateway\",cache=\"fetch\"} 2048"),
            "missing fetch cache bytes_served sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_cache_bytes_admitted_total{mode=\"gateway\",cache=\"fetch\"} 1024"
            ),
            "missing fetch cache bytes_admitted sample:\n{body}"
        );
        assert!(
            body.contains("ravel_cache_evictions_total{mode=\"gateway\",cache=\"fetch\"} 2"),
            "missing fetch cache evictions sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_cache_disk_errors_degraded_to_misses_total{mode=\"gateway\",cache=\"fetch\"} 3"
            ),
            "missing fetch cache disk_errors_degraded_to_misses sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_cache_disk_entries_expired_max_age_total{mode=\"gateway\",cache=\"fetch\"} 7"
            ),
            "missing fetch cache disk_entries_expired_max_age sample:\n{body}"
        );

        // Catalog byte cache, labeled cache="catalog", same metric names.
        assert!(
            body.contains("ravel_cache_hits_total{mode=\"gateway\",cache=\"catalog\"} 70"),
            "missing catalog cache hits sample:\n{body}"
        );
        assert!(
            body.contains("ravel_cache_misses_total{mode=\"gateway\",cache=\"catalog\"} 5"),
            "missing catalog cache misses sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_cache_bytes_served_total{mode=\"gateway\",cache=\"catalog\"} 4096"
            ),
            "missing catalog cache bytes_served sample:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_cache_bytes_admitted_total{mode=\"gateway\",cache=\"catalog\"} 8192"
            ),
            "missing catalog cache bytes_admitted sample:\n{body}"
        );
        assert!(
            body.contains("ravel_cache_evictions_total{mode=\"gateway\",cache=\"catalog\"} 6"),
            "missing catalog cache evictions sample:\n{body}"
        );

        // Each metric name still carries exactly one HELP/TYPE header even with
        // both caches present (Prometheus requires one per name).
        assert_eq!(
            body.matches("# TYPE ravel_cache_hits_total counter")
                .count(),
            1,
            "each cache metric name must declare its TYPE exactly once:\n{body}"
        );

        assert!(
            !body.contains("single_flight_collapse"),
            "fleet-wide single-flight collapse rate must never be \
             emitted on /metrics, found in:\n{body}"
        );
    }

    /// The per-intent families render one sample per intent under their own
    /// names, `mode`/`cache`/`intent` and nothing else, and nothing at all
    /// without a fetcher cache.
    #[test]
    fn cache_intent_family_renders_one_sample_per_intent_byte_for_byte() {
        let intents = ravel_cache::IntentMetricsSnapshot {
            interactive: ravel_cache::IntentCounters {
                hits: 5,
                bytes_served: 500,
            },
            bulk_scan: ravel_cache::IntentCounters {
                hits: 2,
                bytes_served: 4096,
            },
            maintenance: ravel_cache::IntentCounters {
                hits: 1,
                bytes_served: 9,
            },
            bulk_bookkeeping_bytes: 77,
        };
        let mut out = String::new();
        render_cache_intent_family(&mut out, Mode::Query, Some(&intents));
        assert_eq!(
            out,
            "# HELP ravel_cache_intent_hits_total Fetcher RAM-cache lookups served from the \
             cache, by the access intent of the read.\n\
             # TYPE ravel_cache_intent_hits_total counter\n\
             ravel_cache_intent_hits_total{mode=\"query\",cache=\"fetch\",intent=\"interactive\"} 5\n\
             ravel_cache_intent_hits_total{mode=\"query\",cache=\"fetch\",intent=\"bulk_scan\"} 2\n\
             ravel_cache_intent_hits_total{mode=\"query\",cache=\"fetch\",intent=\"maintenance\"} 1\n\
             # HELP ravel_cache_intent_bytes_served_total Bytes the fetcher RAM cache served on \
             a hit, by the access intent of the read.\n\
             # TYPE ravel_cache_intent_bytes_served_total counter\n\
             ravel_cache_intent_bytes_served_total{mode=\"query\",cache=\"fetch\",intent=\"interactive\"} 500\n\
             ravel_cache_intent_bytes_served_total{mode=\"query\",cache=\"fetch\",intent=\"bulk_scan\"} 4096\n\
             ravel_cache_intent_bytes_served_total{mode=\"query\",cache=\"fetch\",intent=\"maintenance\"} 9\n"
        );
        let mut none = String::new();
        render_cache_intent_family(&mut none, Mode::Query, None);
        assert_eq!(none, "");
    }

    /// #97: with NO disk tier configured for either cache, the `ravel_cache_*`
    /// family renders byte-for-byte the pre-#97 output -- every sample carries
    /// only `mode=`/`cache=`, and no `tier=` label appears anywhere. Pinned as a
    /// byte-for-byte fixture so an accidental unconditional `tier=` label (or any
    /// other shape drift) breaks this compile-independent contract loudly.
    #[test]
    fn no_disk_tier_renders_pre_task_output_byte_for_byte() {
        let fetch = CacheMetricsSnapshot {
            hits: 10,
            misses: 4,
            bytes_served: 2048,
            bytes_admitted: 1024,
            evictions: 2,
            disk_errors_degraded_to_misses: 3,
            disk_entries_expired_max_age: 7,
            ..Default::default()
        };
        let catalog = CacheMetricsSnapshot {
            hits: 70,
            misses: 5,
            bytes_served: 4096,
            bytes_admitted: 8192,
            evictions: 6,
            ..Default::default()
        };
        let mut out = String::new();
        // No disk snapshot for either family: the pre-#97 shape.
        render_cache_family(
            &mut out,
            Mode::Gateway,
            Some(&fetch),
            None,
            Some(&catalog),
            None,
        );

        const EXPECTED: &str = "\
# HELP ravel_cache_hits_total Read-cache lookups served from the cache.
# TYPE ravel_cache_hits_total counter
ravel_cache_hits_total{mode=\"gateway\",cache=\"fetch\"} 10
ravel_cache_hits_total{mode=\"gateway\",cache=\"catalog\"} 70
# HELP ravel_cache_misses_total Read-cache lookups not found in the cache.
# TYPE ravel_cache_misses_total counter
ravel_cache_misses_total{mode=\"gateway\",cache=\"fetch\"} 4
ravel_cache_misses_total{mode=\"gateway\",cache=\"catalog\"} 5
# HELP ravel_cache_bytes_served_total Bytes served from the cache on a hit.
# TYPE ravel_cache_bytes_served_total counter
ravel_cache_bytes_served_total{mode=\"gateway\",cache=\"fetch\"} 2048
ravel_cache_bytes_served_total{mode=\"gateway\",cache=\"catalog\"} 4096
# HELP ravel_cache_bytes_admitted_total Bytes admitted into the cache after a miss.
# TYPE ravel_cache_bytes_admitted_total counter
ravel_cache_bytes_admitted_total{mode=\"gateway\",cache=\"fetch\"} 1024
ravel_cache_bytes_admitted_total{mode=\"gateway\",cache=\"catalog\"} 8192
# HELP ravel_cache_evictions_total Entries evicted from the read cache by its S3-FIFO policy.
# TYPE ravel_cache_evictions_total counter
ravel_cache_evictions_total{mode=\"gateway\",cache=\"fetch\"} 2
ravel_cache_evictions_total{mode=\"gateway\",cache=\"catalog\"} 6
# HELP ravel_cache_disk_errors_degraded_to_misses_total Disk-tier reads that found an entry at its canonical path but discarded it (short read, bad header, key mismatch, or a failed crc32c check) rather than a clean miss. Nonzero here means the disk tier is unhealthy, not merely cold.
# TYPE ravel_cache_disk_errors_degraded_to_misses_total counter
ravel_cache_disk_errors_degraded_to_misses_total{mode=\"gateway\",cache=\"fetch\"} 3
ravel_cache_disk_errors_degraded_to_misses_total{mode=\"gateway\",cache=\"catalog\"} 0
# HELP ravel_cache_disk_entries_expired_max_age_total Disk-tier entries dropped because their stamped write time aged past the configured max-age (ADR-0064), by a read, the startup scan, or the periodic sweep. This is an expiry, not corruption: the bytes of an erased subject are physically removed from local disk within the max-age bound.
# TYPE ravel_cache_disk_entries_expired_max_age_total counter
ravel_cache_disk_entries_expired_max_age_total{mode=\"gateway\",cache=\"fetch\"} 7
ravel_cache_disk_entries_expired_max_age_total{mode=\"gateway\",cache=\"catalog\"} 0
";
        assert_eq!(
            out, EXPECTED,
            "with no disk tier the cache family must render byte-for-byte its pre-#97 shape, with \
             no tier= label anywhere"
        );
        assert!(
            !out.contains("tier="),
            "no --cache-dir means no tier= label on any cache sample:\n{out}"
        );
    }

    /// #97: once a disk tier exists for a family, that family's RAM sample gains
    /// `tier="ram"` and its disk sample carries `tier="disk"`, the two orthogonal
    /// labels splitting the family. The counterpart to the pinned no-disk fixture
    /// above: this is the shape the `tier=` label is allowed to appear in.
    #[test]
    fn disk_tier_present_splits_the_family_by_tier_label() {
        let fetch = CacheMetricsSnapshot {
            hits: 10,
            ..Default::default()
        };
        let fetch_disk = CacheMetricsSnapshot {
            hits: 3,
            ..Default::default()
        };
        let mut out = String::new();
        render_cache_family(
            &mut out,
            Mode::Gateway,
            Some(&fetch),
            Some(&fetch_disk),
            None,
            None,
        );
        assert!(
            out.contains(
                "ravel_cache_hits_total{mode=\"gateway\",cache=\"fetch\",tier=\"ram\"} 10"
            ),
            "the RAM sample must carry tier=ram when a disk tier coexists:\n{out}"
        );
        assert!(
            out.contains(
                "ravel_cache_hits_total{mode=\"gateway\",cache=\"fetch\",tier=\"disk\"} 3"
            ),
            "the disk sample must carry tier=disk:\n{out}"
        );
    }

    #[test]
    fn only_the_attached_cache_family_renders() {
        // The fetcher cache is off (None) but the catalog byte cache is on:
        // only cache="catalog" renders, no cache="fetch" phantom sample.
        let catalog = CacheMetricsSnapshot {
            hits: 7,
            ..Default::default()
        };
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(&catalog),
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );
        assert!(
            body.contains("ravel_cache_hits_total{mode=\"gateway\",cache=\"catalog\"} 7"),
            "catalog cache must render when it is the only cache attached:\n{body}"
        );
        assert!(
            !body.contains("cache=\"fetch\""),
            "no fetch cache sample when the fetcher cache is off:\n{body}"
        );
    }

    #[test]
    fn cache_family_omitted_entirely_when_no_cache_is_attached() {
        // A `--disable-cache` process attaches neither the fetcher cache nor
        // the catalog byte cache, so the whole family is absent.
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert!(
            !body.contains("ravel_cache_"),
            "a server run with --disable-cache must not render any cache \
             family at all, neither fetch nor catalog:\n{body}"
        );
    }

    /// Exact figures (#1170), not `> 0`: on a jemalloc build `allocated`,
    /// `active` and `resident` render as distinct samples under their own
    /// `stat=` label, with the values passed straight through, and the
    /// allocator-name info series does not also render. `mapped` and
    /// `retained` are pinned by
    /// `allocator_family_renders_each_of_five_stats_exactly_once`.
    #[test]
    fn allocator_family_renders_jemalloc_exact_figures() {
        let mut out = String::new();
        render_allocator_family(
            &mut out,
            Mode::Query,
            crate::mem_stats::AllocatorStats::Jemalloc {
                allocated: 111,
                active: 222,
                resident: 333,
                mapped: 444,
                retained: 555,
                background_thread: true,
            },
        );
        assert!(out.contains(
            "ravel_process_allocator_background_thread{mode=\"query\",allocator=\"jemalloc\"} 1"
        ));
        assert!(out.contains(
            "ravel_process_allocator_bytes{mode=\"query\",allocator=\"jemalloc\",stat=\"allocated\"} 111"
        ));
        assert!(out.contains(
            "ravel_process_allocator_bytes{mode=\"query\",allocator=\"jemalloc\",stat=\"active\"} 222"
        ));
        assert!(out.contains(
            "ravel_process_allocator_bytes{mode=\"query\",allocator=\"jemalloc\",stat=\"resident\"} 333"
        ));
        assert!(
            !out.contains("ravel_process_allocator_info"),
            "a jemalloc build renders the byte figures, never the named-allocator \
             fallback series:\n{out}"
        );

        let mut out = String::new();
        render_allocator_family(
            &mut out,
            Mode::Query,
            crate::mem_stats::AllocatorStats::Jemalloc {
                allocated: 111,
                active: 222,
                resident: 333,
                mapped: 444,
                retained: 555,
                background_thread: false,
            },
        );
        assert!(out.contains(
            "ravel_process_allocator_background_thread{mode=\"query\",allocator=\"jemalloc\"} 0"
        ));
    }

    /// All five jemalloc stats render as exactly one sample each, carrying
    /// its own figure: no stat is missing, duplicated, or given another's
    /// value.
    #[test]
    fn allocator_family_renders_each_of_five_stats_exactly_once() {
        let mut out = String::new();
        render_allocator_family(
            &mut out,
            Mode::Query,
            crate::mem_stats::AllocatorStats::Jemalloc {
                allocated: 101,
                active: 202,
                resident: 303,
                mapped: 404,
                retained: 505,
                background_thread: true,
            },
        );
        let samples: Vec<&str> = out
            .lines()
            .filter(|line| line.starts_with("ravel_process_allocator_bytes{"))
            .collect();
        assert_eq!(samples.len(), 5, "got:\n{out}");
        for (stat, value) in [
            ("allocated", 101),
            ("active", 202),
            ("resident", 303),
            ("mapped", 404),
            ("retained", 505),
        ] {
            let prefix = format!(
                "ravel_process_allocator_bytes{{mode=\"query\",allocator=\"jemalloc\",stat=\"{stat}\"}} "
            );
            let matching: Vec<&&str> = samples
                .iter()
                .filter(|line| line.starts_with(&prefix))
                .collect();
            assert_eq!(matching.len(), 1, "stat={stat} must render once:\n{out}");
            assert_eq!(
                matching[0].strip_prefix(&prefix),
                Some(value.to_string().as_str()),
                "stat={stat} must carry its own figure:\n{out}"
            );
        }
    }

    /// On a non-jemalloc build there are no allocated/active/resident figures
    /// to report: the fallback is a single 1-valued info series naming the
    /// allocator, never a stand-in zero for stats jemalloc alone exposes.
    #[test]
    fn allocator_family_renders_named_allocator_when_not_jemalloc() {
        let mut out = String::new();
        render_allocator_family(
            &mut out,
            Mode::Query,
            crate::mem_stats::AllocatorStats::Other { name: "system" },
        );
        assert!(
            out.contains("ravel_process_allocator_info{mode=\"query\",allocator=\"system\"} 1")
        );
        assert!(
            !out.contains("ravel_process_allocator_bytes"),
            "a non-jemalloc build must never report the jemalloc-only byte \
             figures:\n{out}"
        );
        assert!(
            !out.contains("ravel_process_allocator_background_thread"),
            "a non-jemalloc build has no jemalloc background thread to report:\n{out}"
        );
    }

    /// An empty fetcher cache (no tiered disk cache attached) must report
    /// valid zeros, not omit the family: a reader scraping right after
    /// startup needs to see `0`, not a missing series it cannot distinguish
    /// from a scrape error.
    #[test]
    fn cache_residency_family_reports_valid_zeros_on_empty_cache() {
        let mut out = String::new();
        render_cache_residency_family(
            &mut out,
            Mode::Query,
            Some((0, 0)),
            None,
            Some(1000),
            None,
            None,
            None,
        );
        assert!(out.contains("ravel_cache_resident_entries{mode=\"query\",cache=\"fetch\"} 0"));
        assert!(out.contains("ravel_cache_resident_bytes{mode=\"query\",cache=\"fetch\"} 0"));
        assert!(out.contains("ravel_cache_max_bytes{mode=\"query\",cache=\"fetch\"} 1000"));
        assert!(
            !out.contains("tier="),
            "a RAM-only cache (no disk tier) must render without a tier label:\n{out}"
        );
    }

    /// A tiered cache with both tiers populated renders each tier's exact
    /// entry count and byte total under its own `tier=` label, plus each
    /// cache's resolved ceiling -- the held-vs-budgeted comparison this
    /// family exists for.
    #[test]
    fn cache_residency_family_reports_exact_figures_for_both_tiers() {
        let mut out = String::new();
        render_cache_residency_family(
            &mut out,
            Mode::Query,
            Some((3, 300)),
            Some((5, 500)),
            Some(1_000),
            None,
            None,
            Some(2_000),
        );
        assert!(out.contains(
            "ravel_cache_resident_entries{mode=\"query\",cache=\"fetch\",tier=\"ram\"} 3"
        ));
        assert!(out.contains(
            "ravel_cache_resident_bytes{mode=\"query\",cache=\"fetch\",tier=\"ram\"} 300"
        ));
        assert!(out.contains(
            "ravel_cache_resident_entries{mode=\"query\",cache=\"fetch\",tier=\"disk\"} 5"
        ));
        assert!(out.contains(
            "ravel_cache_resident_bytes{mode=\"query\",cache=\"fetch\",tier=\"disk\"} 500"
        ));
        assert!(out.contains("ravel_cache_max_bytes{mode=\"query\",cache=\"fetch\"} 1000"));
        assert!(out.contains("ravel_cache_max_bytes{mode=\"query\",cache=\"catalog\"} 2000"));
    }

    /// The catalog byte cache's residency (#2488), RAM-only (no `--cache-dir`
    /// disk tier attached): its `ravel_cache_resident_entries`/
    /// `ravel_cache_resident_bytes` rows render under `cache="catalog"` with
    /// no `tier=` label, same as a RAM-only fetcher cache does.
    #[test]
    fn cache_residency_family_reports_catalog_rows_for_ram_only_cache() {
        let mut out = String::new();
        render_cache_residency_family(
            &mut out,
            Mode::Query,
            None,
            None,
            None,
            Some((2, 200)),
            None,
            Some(500),
        );
        assert!(out.contains("ravel_cache_resident_entries{mode=\"query\",cache=\"catalog\"} 2"));
        assert!(out.contains("ravel_cache_resident_bytes{mode=\"query\",cache=\"catalog\"} 200"));
        assert!(out.contains("ravel_cache_max_bytes{mode=\"query\",cache=\"catalog\"} 500"));
        assert!(
            !out.contains("tier="),
            "a RAM-only catalog cache (no disk tier) must render without a tier label:\n{out}"
        );
    }

    /// The catalog byte cache's residency, tiered (RAM over `--cache-dir`
    /// disk): each tier's exact entry count and byte total render under its
    /// own `tier=` label, under `cache="catalog"`, the same split
    /// `render_cache_family`'s cumulative counters use for the fetcher cache.
    #[test]
    fn cache_residency_family_reports_catalog_rows_for_tiered_cache() {
        let mut out = String::new();
        render_cache_residency_family(
            &mut out,
            Mode::Query,
            None,
            None,
            None,
            Some((3, 300)),
            Some((5, 500)),
            Some(2_000),
        );
        assert!(out.contains(
            "ravel_cache_resident_entries{mode=\"query\",cache=\"catalog\",tier=\"ram\"} 3"
        ));
        assert!(out.contains(
            "ravel_cache_resident_bytes{mode=\"query\",cache=\"catalog\",tier=\"ram\"} 300"
        ));
        assert!(out.contains(
            "ravel_cache_resident_entries{mode=\"query\",cache=\"catalog\",tier=\"disk\"} 5"
        ));
        assert!(out.contains(
            "ravel_cache_resident_bytes{mode=\"query\",cache=\"catalog\",tier=\"disk\"} 500"
        ));
        assert!(out.contains("ravel_cache_max_bytes{mode=\"query\",cache=\"catalog\"} 2000"));
    }

    /// The `/metrics` handler's catalog residency wiring itself (#2488): every
    /// `render_cache_residency_family` test above feeds it hand-built tuples,
    /// so replacing the real accessor calls in [`metrics_handler`]
    /// (`state.catalog.byte_cache_ram_residency()` /
    /// `byte_cache_disk_residency()`) with `None` survives every one of them.
    /// This drives the real handler over a real, byte-cache-enabled
    /// [`Catalog`] (`CatalogConfig::default()`, RAM tier only, no
    /// `--cache-dir`), so the `cache="catalog"` rows asserted on below came
    /// from the live accessor chain, not a synthetic tuple. The cache is
    /// empty (`Some((0, 0))`), which is still a real, non-`None` reading
    /// distinct from a disabled cache's `None`: what this test proves is that
    /// the reading reaches the response at all, not a specific byte count
    /// (the accessors' own RAM/disk arithmetic, which an empty RAM-only cache
    /// cannot exercise, is pinned separately by
    /// `byte_cache_tiered_residency_reports_ram_and_disk_separately` in
    /// `ravel-catalog`).
    ///
    /// Prove-the-test: replace the two accessor calls feeding
    /// `catalog_ram_residency`/`catalog_disk_residency` in
    /// [`metrics_handler`] with `None` and this test fails, since the
    /// `cache="catalog"` resident-entry/byte rows stop rendering entirely.
    #[tokio::test]
    async fn metrics_handler_renders_catalog_residency_from_a_real_catalog() {
        use ravel_catalog::CatalogConfig;
        use ravel_ingest::{AdmissionLimits, SystemClock};
        use ravel_memory::MemoryBudget;
        use ravel_object_store::memory::MemoryStore;

        let catalog = Arc::new(
            Catalog::new(Arc::new(MemoryStore::new()), CatalogConfig::default()).expect("catalog"),
        );
        let catalog_cache_metrics = catalog.byte_cache_metrics();
        assert!(
            catalog_cache_metrics.is_some(),
            "CatalogConfig::default() must build with the byte cache enabled \
             for this test to exercise the enabled path"
        );

        let state = MetricsState {
            mode: Mode::All,
            store_metrics: Arc::new(StoreMetrics::default()),
            ingest_router: None,
            log_ingest_router: None,
            span_ingest_router: None,
            catalog,
            tenant_discovery: None,
            maintenance_safety: None,
            maintenance_ownership: None,
            merge_memory: None,
            scrub: None,
            cache_metrics: None,
            cache_disk_metrics: None,
            catalog_cache_metrics,
            catalog_cache_disk_metrics: None,
            admission: Arc::new(AdmissionController::new(
                Arc::new(SystemClock),
                AdmissionLimits::default(),
            )),
            reconcile_cycle: Arc::new(crate::admission_reconcile::ReconcileCycleMetrics::default()),
            metrics_tenant_labels: false,
            metrics_tenant_allowlist: Arc::new(HashSet::new()),
            query_accounting: Arc::new(QueryAccountingMetrics::new(HashSet::new())),
            ingest_concurrency: crate::ingest_concurrency::IngestConcurrencyController::shared(
                crate::ingest_concurrency::IngestConcurrencyLimit::Bounded(1024),
            ),
            ingest_buffer_budget: ravel_ingest::IngestByteBudget::shared(
                ravel_ingest::IngestByteBudgetLimit::Unlimited,
            ),
            distrib: None,
            #[cfg(feature = "flight-sql")]
            sql_slice_rejects: None,
            #[cfg(feature = "flight-sql")]
            sql_slice_tls_dials: None,
            #[cfg(feature = "agents")]
            agents: None,
            durable_auth: None,
            ingest_byte_metrics: Arc::new(crate::ingest_byte_metrics::IngestByteMetrics::new()),
            normalize_reject_metrics: Arc::new(
                crate::normalize_reject_metrics::NormalizeRejectMetrics::new(),
            ),
            metadata_cache: None,
            cache: None,
            cache_max_bytes: 0,
            catalog_cache_max_bytes: 0,
            audit_pipeline: None,
            process_memory_budget: Arc::new(MemoryBudget::unlimited()),
            process_memory_budget_is_fallback: false,
            cpu_gates: crate::cpu_gates::CpuGates::new(Default::default()),
            can_fold: true,
            fold_loop: Default::default(),
            refold: refold_queue_with_one_eviction(),
            heartbeat: crate::health_listener::Heartbeat::new(Arc::new(SystemClock)),
            decoded_cache: None,
        };

        let response = metrics_handler(State(state)).await.into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let body = String::from_utf8(bytes.to_vec()).expect("metrics body is utf8");

        // The same real handler reads the queue's eviction count: replace
        // `state.refold.dropped_requests()` in [`metrics_handler`] with `0`
        // and this fails.
        assert_eq!(
            body.matches("ravel_catalog_fold_refold_requests_dropped_total{mode=\"all\"} 1\n")
                .count(),
            1,
            "the handler must render the queue's one eviction:\n{body}"
        );

        assert!(
            body.contains("ravel_cache_resident_entries{mode=\"all\",cache=\"catalog\"} 0"),
            "an enabled, empty catalog byte cache must render its real (zero) \
             residency, not be silently absent:\n{body}"
        );
        assert!(
            body.contains("ravel_cache_resident_bytes{mode=\"all\",cache=\"catalog\"} 0"),
            "an enabled, empty catalog byte cache must render its real (zero) \
             residency, not be silently absent:\n{body}"
        );
        assert!(
            !body.contains("cache=\"catalog\",tier="),
            "a RAM-only catalog cache must render with no tier label:\n{body}"
        );
    }

    /// Issue #3653: the provisioning read-failure family renders on the real
    /// `/metrics` handler, read from a real router whose provisioning GET
    /// failed, with its HELP text, `{mode, signal, cause}` labels and one
    /// sample per cause, next to the stale-flush family. Three writes refused
    /// inside one backoff window are three stale flushes and one failed read.
    #[tokio::test]
    async fn metrics_handler_renders_provisioning_read_failures_from_a_real_router() {
        use ravel_catalog::CatalogConfig;
        use ravel_ingest::{
            AdmissionLimits, IngestConfig, PendingAckBudget, SystemClock, WriteError, WriteMode,
        };
        use ravel_memory::MemoryBudget;
        use ravel_object_store::fault::{
            FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault,
        };
        use ravel_object_store::memory::MemoryStore;
        use ravel_types::{Label as SeriesLabel, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId};

        let tenant = ravel_types::TenantId::new("acme");
        let key = ravel_catalog::provisioning_key(&tenant.hash(), Signal::Metrics);
        let store = Arc::new(FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::Transient("unreadable".into()))
                    .with_key_contains(key),
            ),
        ));
        // A clock frozen at one instant keeps all three writes in the first
        // backoff window.
        struct Frozen(i64);
        impl ravel_ingest::Clock for Frozen {
            fn now_ns(&self) -> i64 {
                self.0
            }
        }
        let now = 1_700_000_000_000_000_000;
        let router = Arc::new(IngestRouter::new(
            IngestConfig::default(),
            store.clone(),
            Signal::Metrics,
            Arc::new(Frozen(now)),
            Arc::new(PendingAckBudget::new(0)),
        ));
        let labels = LabelSet::new(vec![SeriesLabel {
            name: METRIC_NAME_LABEL.to_string(),
            value: "cpu".to_string(),
        }])
        .expect("labels");
        let series_id = SeriesId::compute(&tenant, "cpu", &labels).expect("series id");
        for _ in 0..3 {
            let err = router
                .write(
                    tenant.clone(),
                    vec![ravel_otlp::NormalizedPoint {
                        series_id,
                        labels: Arc::new(labels.clone()),
                        sample: Sample {
                            ts_ns: now,
                            value: 1.0,
                        },
                        is_monotonic_sum: false,
                    }],
                    WriteMode::Buffered,
                    std::time::Duration::from_secs(5),
                )
                .await
                .expect_err("an unreadable record refuses the write");
            assert!(matches!(err, WriteError::StaleProvisioningView), "{err:?}");
        }
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 1);
        let catalog = Arc::new(
            Catalog::new(Arc::new(MemoryStore::new()), CatalogConfig::default()).expect("catalog"),
        );

        let state = MetricsState {
            mode: Mode::All,
            store_metrics: Arc::new(StoreMetrics::default()),
            ingest_router: Some(Arc::clone(&router)),
            log_ingest_router: None,
            span_ingest_router: None,
            catalog,
            tenant_discovery: None,
            maintenance_safety: None,
            maintenance_ownership: None,
            merge_memory: None,
            scrub: None,
            cache_metrics: None,
            cache_disk_metrics: None,
            catalog_cache_metrics: None,
            catalog_cache_disk_metrics: None,
            admission: Arc::new(AdmissionController::new(
                Arc::new(SystemClock),
                AdmissionLimits::default(),
            )),
            reconcile_cycle: Arc::new(crate::admission_reconcile::ReconcileCycleMetrics::default()),
            metrics_tenant_labels: false,
            metrics_tenant_allowlist: Arc::new(HashSet::new()),
            query_accounting: Arc::new(QueryAccountingMetrics::new(HashSet::new())),
            ingest_concurrency: crate::ingest_concurrency::IngestConcurrencyController::shared(
                crate::ingest_concurrency::IngestConcurrencyLimit::Bounded(1024),
            ),
            ingest_buffer_budget: ravel_ingest::IngestByteBudget::shared(
                ravel_ingest::IngestByteBudgetLimit::Unlimited,
            ),
            distrib: None,
            #[cfg(feature = "flight-sql")]
            sql_slice_rejects: None,
            #[cfg(feature = "flight-sql")]
            sql_slice_tls_dials: None,
            #[cfg(feature = "agents")]
            agents: None,
            durable_auth: None,
            ingest_byte_metrics: Arc::new(crate::ingest_byte_metrics::IngestByteMetrics::new()),
            normalize_reject_metrics: Arc::new(
                crate::normalize_reject_metrics::NormalizeRejectMetrics::new(),
            ),
            metadata_cache: None,
            cache: None,
            cache_max_bytes: 0,
            catalog_cache_max_bytes: 0,
            audit_pipeline: None,
            process_memory_budget: Arc::new(MemoryBudget::unlimited()),
            process_memory_budget_is_fallback: false,
            cpu_gates: crate::cpu_gates::CpuGates::new(Default::default()),
            can_fold: true,
            fold_loop: Default::default(),
            refold: Arc::new(crate::fold::RefoldQueue::new(1)),
            heartbeat: crate::health_listener::Heartbeat::new(Arc::new(SystemClock)),
            decoded_cache: None,
        };

        let response = metrics_handler(State(state)).await.into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let body = String::from_utf8(bytes.to_vec()).expect("metrics body is utf8");

        let help = "# HELP ravel_ingest_provisioning_read_failures_total Provisioning-record \
                    reads issued by the ingest router that failed, by signal and cause: store \
                    (the GET failed) or decode (the record did not decode or failed its checked \
                    read). Counts reads, not refused writes";
        assert_eq!(body.matches(help).count(), 1, "HELP renders once:\n{body}");
        assert_eq!(
            body.matches("# TYPE ravel_ingest_provisioning_read_failures_total counter\n")
                .count(),
            1,
            "{body}"
        );
        assert_eq!(
            body.matches(
                "ravel_ingest_provisioning_read_failures_total{mode=\"all\",signal=\"metrics\",\
                 cause=\"store\"} 1\n"
            )
            .count(),
            1,
            "one failed GET:\n{body}"
        );
        assert_eq!(
            body.matches(
                "ravel_ingest_provisioning_read_failures_total{mode=\"all\",signal=\"metrics\",\
                 cause=\"decode\"} 0\n"
            )
            .count(),
            1,
            "{body}"
        );
        assert_eq!(
            body.matches(
                "ravel_ingest_stale_provisioning_flushes_total{mode=\"all\",signal=\"metrics\"} \
                 3\n"
            )
            .count(),
            1,
            "three refused writes:\n{body}"
        );
    }

    /// A one-pair queue that has evicted exactly one pair.
    fn refold_queue_with_one_eviction() -> Arc<crate::fold::RefoldQueue> {
        let queue = crate::fold::RefoldQueue::new(1);
        for n in 1..=2 {
            queue.send(
                ravel_types::TenantHash([n; 16]),
                Signal::Metrics,
                std::collections::BTreeSet::from([u32::from(n)]),
            );
        }
        assert_eq!(queue.dropped_requests(), 1);
        Arc::new(queue)
    }

    /// The re-fold eviction counter renders from zero, and at the snapshot's
    /// value with the mode as its only label, in exactly the modes that
    /// schedule a fold, under the same gate as the loop-restart counter.
    ///
    /// Flip either line to watch it fail: in `render_catalog_family`, write
    /// `0` instead of `snapshot.fold_refold_requests_dropped` (the `7` sample
    /// is missing), or move the family above the `runs_scheduled_fold` gate
    /// (it renders in query mode).
    #[test]
    fn refold_dropped_counter_renders_where_the_fold_is_scheduled() {
        for (mode, label, renders) in [
            (Mode::All, "all", true),
            (Mode::Maintain, "maintain", true),
            (Mode::Query, "query", false),
            (Mode::Gateway, "gateway", false),
        ] {
            for dropped in [0, 7] {
                let mut out = String::new();
                let snapshot =
                    CatalogCountersSnapshot::default().with_refold_requests_dropped(dropped);
                render_catalog_family(&mut out, mode, &snapshot);
                let sample = format!(
                    "ravel_catalog_fold_refold_requests_dropped_total{{mode=\"{label}\"}} {dropped}\n"
                );
                assert_eq!(
                    out.matches(&sample).count(),
                    usize::from(renders),
                    "{mode:?} at {dropped}:\n{out}"
                );
                assert_eq!(
                    out.matches("ravel_catalog_fold_refold_requests_dropped_total{")
                        .count(),
                    usize::from(renders),
                    "one series, no signal label, in {mode:?}:\n{out}"
                );
                assert_eq!(
                    out.matches(
                        "# TYPE ravel_catalog_fold_refold_requests_dropped_total counter\n"
                    )
                    .count(),
                    usize::from(renders),
                    "{mode:?}:\n{out}"
                );
            }
        }
    }

    fn tenant_usage(tenant: &str, signal: Signal) -> TenantUsage {
        TenantUsage {
            tenant_hash: ravel_types::TenantId::new(tenant).hash(),
            signal,
            active_series: 0,
            requests_admitted_total: 0,
            bytes_admitted_total: 0,
            series_admitted_total: 0,
            requests_rejected_byte_rate_total: 0,
            requests_rejected_series_rate_total: 0,
            requests_rejected_clock_total: 0,
            series_rejected_cap_total: 0,
            reconciliation_failures_total: 0,
        }
    }

    /// Count the distinct `tenant_hash` label values across every
    /// `ravel_admission_*` sample line.
    fn admission_tenant_hashes(body: &str) -> HashSet<String> {
        let mut out = HashSet::new();
        for line in body.lines() {
            if !line.starts_with("ravel_admission_") {
                continue;
            }
            let brace = line.find('{').expect("admission sample carries labels");
            let labels = &line[brace + 1..line.find('}').expect("closed label block")];
            for pair in labels.split(',') {
                if let Some(value) = pair.strip_prefix("tenant_hash=\"") {
                    out.insert(value.trim_end_matches('"').to_string());
                }
            }
        }
        out
    }

    /// Default (`--metrics-tenant-labels` off): every tenant's admission
    /// counters fold into `tenant_hash="other"` and sum, so the exposition's
    /// cardinality is bounded by the closed `Signal`/`RejectReason` enums,
    /// never by tenant count (ADR-0051 section 6). This is the render-level
    /// half of the `metrics_endpoint::admission_family_tenant_labels_bounded`
    /// acceptance test.
    #[test]
    fn admission_family_folds_every_tenant_to_other_by_default() {
        let usage: Vec<TenantUsage> = (0..50)
            .map(|i| {
                let mut row = tenant_usage(&format!("tenant-{i}"), Signal::Metrics);
                row.active_series = 2;
                row.requests_admitted_total = 3;
                row.bytes_admitted_total = 100;
                row.series_rejected_cap_total = 1;
                row
            })
            .collect();
        let snapshot = AdmissionCountersSnapshot {
            usage,
            tenant_labels: false,
            wire_bytes: Vec::new(),
            normalize_rejects: Vec::new(),
            reconcile_cycle: ReconcileCycleSnapshot::default(),
        };
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &snapshot,
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert_eq!(
            admission_tenant_hashes(&body),
            HashSet::from(["other".to_string()]),
            "50 tenants must collapse to exactly tenant_hash=\"other\":\n{body}"
        );
        // The fold sums, so the single "other" series carries every tenant's
        // contribution: 50 * 3 admitted requests, 50 * 100 bytes, 50 * 2
        // active, 50 * 1 cap rejections.
        assert!(
            body.contains(
                "ravel_admission_admitted_total{mode=\"gateway\",tenant_hash=\"other\",\
                 signal=\"metrics\"} 150"
            ),
            "folded admitted counter must sum across tenants:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_admission_active_series{mode=\"gateway\",tenant_hash=\"other\",\
                 signal=\"metrics\"} 100"
            ),
            "folded active gauge must sum across tenants:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_admission_rejected_total{mode=\"gateway\",tenant_hash=\"other\",\
                 signal=\"metrics\",reason=\"series_cap\"} 50"
            ),
            "folded cap-rejection counter must sum across tenants:\n{body}"
        );
    }

    /// With `--metrics-tenant-labels` on, each observed tenant keeps its own
    /// real `tenant_hash`, one set of counters per (tenant, signal), and the
    /// three rejection reasons are distinguishable.
    #[test]
    fn admission_family_renders_real_hashes_and_all_reasons_when_enabled() {
        let mut byte_rate = tenant_usage("byte-heavy", Signal::Metrics);
        byte_rate.requests_rejected_byte_rate_total = 4;
        let mut series_rate = tenant_usage("churny", Signal::Logs);
        series_rate.requests_rejected_series_rate_total = 5;
        let mut series_cap = tenant_usage("wide", Signal::Metrics);
        series_cap.series_rejected_cap_total = 6;

        let hashes: Vec<String> = [&byte_rate, &series_rate, &series_cap]
            .iter()
            .map(|row| row.tenant_hash.to_hex())
            .collect();

        let snapshot = AdmissionCountersSnapshot {
            usage: vec![byte_rate, series_rate, series_cap],
            tenant_labels: true,
            wire_bytes: Vec::new(),
            normalize_rejects: Vec::new(),
            reconcile_cycle: ReconcileCycleSnapshot::default(),
        };
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &snapshot,
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        let rendered = admission_tenant_hashes(&body);
        for hash in &hashes {
            assert!(
                rendered.contains(hash),
                "tenant hash {hash} must appear with labels on:\n{body}"
            );
        }
        assert!(
            !rendered.contains("other"),
            "no tenant folds to other with labels on:\n{body}"
        );

        // Each reason is a distinct series with its own counter value.
        assert!(
            body.contains(&format!(
                "ravel_admission_rejected_total{{mode=\"gateway\",tenant_hash=\"{}\",\
                 signal=\"metrics\",reason=\"byte_rate\"}} 4",
                hashes[0]
            )),
            "byte_rate rejection must render distinctly:\n{body}"
        );
        assert!(
            body.contains(&format!(
                "ravel_admission_rejected_total{{mode=\"gateway\",tenant_hash=\"{}\",\
                 signal=\"logs\",reason=\"series_rate\"}} 5",
                hashes[1]
            )),
            "series_rate rejection must render distinctly:\n{body}"
        );
        assert!(
            body.contains(&format!(
                "ravel_admission_rejected_total{{mode=\"gateway\",tenant_hash=\"{}\",\
                 signal=\"metrics\",reason=\"series_cap\"}} 6",
                hashes[2]
            )),
            "series_cap rejection must render distinctly:\n{body}"
        );
    }

    /// The 2026-08-13 amendment's `reason="clock"` series renders from the
    /// per-tenant clock-rejection counter, and it is present even at zero
    /// (zero-is-not-absence), so a scraper can alert on it appearing.
    #[test]
    fn admission_family_renders_the_clock_reason() {
        let mut row = tenant_usage("skewed", Signal::Metrics);
        row.requests_rejected_clock_total = 7;
        let snapshot = AdmissionCountersSnapshot {
            usage: vec![row],
            tenant_labels: true,
            wire_bytes: Vec::new(),
            normalize_rejects: Vec::new(),
            reconcile_cycle: ReconcileCycleSnapshot::default(),
        };
        let hash = ravel_types::TenantId::new("skewed").hash().to_hex();
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &snapshot,
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );
        assert!(
            body.contains(&format!(
                "ravel_admission_rejected_total{{mode=\"gateway\",tenant_hash=\"{hash}\",\
                 signal=\"metrics\",reason=\"clock\"}} 7"
            )),
            "clock rejection must render distinctly:\n{body}"
        );
    }

    /// Normalization's own rejections render under the reserved `skew` and
    /// `structural` reasons of the same family, and converted structured
    /// bodies render as their own family rather than as a reason. The tenant
    /// here has no admission usage row at all, so this also pins that a
    /// normalize-only (tenant, signal) still renders a full row.
    ///
    /// `ravel_ingest_resource_attrs_dropped_total` is metrics-only (logs/traces
    /// never call the recorder), so its row is pinned on a
    /// `Signal::Metrics` entry, a state the renderer can actually produce,
    /// rather than on the `Signal::Logs` row above: a nonzero count on a
    /// signal the counter never renders would pass vacuously.
    #[test]
    fn admission_family_renders_the_skew_and_structural_reasons() {
        let hash = ravel_types::TenantId::new("noisy").hash();
        let snapshot = AdmissionCountersSnapshot {
            usage: Vec::new(),
            tenant_labels: true,
            wire_bytes: Vec::new(),
            normalize_rejects: vec![
                crate::normalize_reject_metrics::TenantNormalizeRejects {
                    tenant_hash: hash,
                    signal: Signal::Logs,
                    skew_total: 2,
                    structural_total: 3,
                    resolved_label_bytes_total: 6,
                    body_conversions_total: 4,
                    resource_attrs_dropped_total: 0,
                },
                crate::normalize_reject_metrics::TenantNormalizeRejects {
                    tenant_hash: hash,
                    signal: Signal::Metrics,
                    skew_total: 0,
                    structural_total: 0,
                    resolved_label_bytes_total: 0,
                    body_conversions_total: 0,
                    resource_attrs_dropped_total: 5,
                },
            ],
            reconcile_cycle: ReconcileCycleSnapshot::default(),
        };
        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &snapshot,
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );
        let hash = hash.to_hex();
        assert!(
            body.contains(&format!(
                "ravel_admission_rejected_total{{mode=\"gateway\",tenant_hash=\"{hash}\",\
                 signal=\"logs\",reason=\"skew\"}} 2"
            )),
            "event-time rejections must render under reason=skew:\n{body}"
        );
        assert!(
            body.contains(&format!(
                "ravel_admission_rejected_total{{mode=\"gateway\",tenant_hash=\"{hash}\",\
                 signal=\"logs\",reason=\"structural\"}} 3"
            )),
            "structural rejections must render under reason=structural:\n{body}"
        );
        assert!(
            body.contains(&format!(
                "ravel_admission_rejected_total{{mode=\"gateway\",tenant_hash=\"{hash}\",\
                 signal=\"logs\",reason=\"resolved_label_bytes\"}} 6"
            )),
            "label-byte rejections must render under reason=resolved_label_bytes:\n{body}"
        );
        assert!(
            body.contains(&format!(
                "ravel_admission_rejected_total{{mode=\"gateway\",tenant_hash=\"{hash}\",\
                 signal=\"metrics\",reason=\"resolved_label_bytes\"}} 0"
            )),
            "a zero reason still renders:\n{body}"
        );
        assert!(
            body.contains(&format!(
                "ravel_ingest_body_conversions_total{{mode=\"gateway\",tenant_hash=\"{hash}\",\
                 signal=\"logs\"}} 4"
            )),
            "converted bodies are their own family, not a rejection reason:\n{body}"
        );
        assert!(
            body.contains(&format!(
                "ravel_ingest_resource_attrs_dropped_total{{mode=\"gateway\",tenant_hash=\"{hash}\",\
                 signal=\"metrics\"}} 5"
            )),
            "dropped resource attributes are their own family, not a rejection reason:\n{body}"
        );
        assert!(
            !body.contains(&format!(
                "ravel_ingest_resource_attrs_dropped_total{{mode=\"gateway\",tenant_hash=\"{hash}\",\
                 signal=\"logs\""
            )),
            "the counter is metrics-only; a logs row must not render at all:\n{body}"
        );
        assert!(
            body.contains(
                "# HELP ravel_ingest_resource_attrs_dropped_total Metric resource attributes \
                 outside the configured allowlist, dropped rather than turned into labels, by \
                 tenant, for the metrics signal only."
            ),
            "HELP text must state the metrics-only scope:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_ingest_resource_attrs_dropped_total counter"),
            "must be typed as a counter:\n{body}"
        );
    }

    // --- the per-query cost family ---

    use ravel_types::accounting::{CostEstimate, QueryAccountingSnapshot};

    fn tenant_hash(name: &str) -> TenantHash {
        ravel_types::TenantId::new(name).hash()
    }

    /// An accounting snapshot with distinct, non-zero, easily-recognized
    /// counter values so a summed render can be checked against them.
    fn accounting(get_requests: u64, get_bytes: u64, decompressed: u64) -> QueryAccountingSnapshot {
        QueryAccountingSnapshot {
            s3_requests: [get_requests, 0, 0],
            s3_bytes: [get_bytes, 0, 0],
            decompressed_bytes: decompressed,
            ..QueryAccountingSnapshot::default()
        }
    }

    fn render_query_only(metrics: &QueryAccountingMetrics) -> String {
        render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &metrics.snapshot(),
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        )
    }

    /// The key-index router's two families, process-wide and carrying no
    /// tenant.
    const KEY_INDEX_ROUTE_FAMILIES: [&str; 2] = [
        "ravel_query_key_index_parts_total",
        "ravel_query_key_index_leaf_gets_total",
    ];

    /// The metric name of a sample line: everything before its label set or
    /// value.
    fn sample_name(line: &str) -> &str {
        line.split(['{', ' ']).next().unwrap_or(line)
    }

    /// A sample of the per-query cost family: a `ravel_query_*` line outside
    /// the key-index router's two families.
    fn is_query_cost_line(line: &str) -> bool {
        line.starts_with("ravel_query_") && !KEY_INDEX_ROUTE_FAMILIES.contains(&sample_name(line))
    }

    /// Every distinct `tenant_hash` value across the per-query cost lines.
    fn query_tenant_hashes(body: &str) -> HashSet<String> {
        let mut out = HashSet::new();
        for line in body.lines() {
            if !is_query_cost_line(line) {
                continue;
            }
            let brace = line.find('{').expect("query sample carries labels");
            let labels = &line[brace + 1..line.find('}').expect("closed label block")];
            for pair in labels.split(',') {
                if let Some(value) = pair.strip_prefix("tenant_hash=\"") {
                    out.insert(value.trim_end_matches('"').to_string());
                }
            }
        }
        out
    }

    /// THE FOLD TEST. With no tenant configured
    /// (the safe default), every tenant's per-query cost folds into
    /// `tenant_hash="other"` *at record time*, so an unconfigured tenant can
    /// never allocate a new series no matter how many distinct tenants query.
    /// Asserts the label *set*, not only the values, so a later change that
    /// leaked a raw hash onto this route would fail here.
    #[test]
    fn query_family_folds_every_unconfigured_tenant_to_other() {
        let metrics = QueryAccountingMetrics::new(HashSet::new());
        // 50 distinct tenants, all unconfigured.
        for i in 0..50 {
            metrics.record(
                tenant_hash(&format!("tenant-{i}")),
                WorkloadClass::Interactive,
                &accounting(2, 100, 10),
                &CostEstimate::new(3, 200, 20, 1, 1),
            );
        }
        let body = render_query_only(&metrics);

        assert_eq!(
            query_tenant_hashes(&body),
            HashSet::from(["other".to_string()]),
            "50 unconfigured tenants must collapse to exactly tenant_hash=\"other\":\n{body}"
        );

        // The label set on every query sample is exactly {mode, tenant_hash,
        // workload_class} -- never a raw per-tenant dimension beyond the fold.
        for line in body.lines() {
            if !is_query_cost_line(line) {
                continue;
            }
            let brace = line.find('{').expect("query sample carries labels");
            let labels = &line[brace + 1..line.find('}').expect("closed label block")];
            let keys: Vec<&str> = labels
                .split(',')
                .map(|pair| pair.split_once('=').expect("label is key=value").0)
                .collect();
            assert_eq!(
                keys,
                vec!["mode", "tenant_hash", "workload_class"],
                "query cost sample carries an unexpected label set: {line}"
            );
        }

        // The fold sums: one `other` series carries every query's contribution
        // (50 queries, 50*2 requests, 50*100 bytes).
        assert!(
            body.contains(
                "ravel_query_queries_total{mode=\"gateway\",tenant_hash=\"other\",\
                 workload_class=\"interactive\"} 50"
            ),
            "folded query count must sum across tenants:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_query_s3_requests_total{mode=\"gateway\",tenant_hash=\"other\",\
                 workload_class=\"interactive\"} 100"
            ),
            "folded request counter must sum across tenants:\n{body}"
        );

        // The two families `is_query_cost_line` skips are on the same page,
        // so the skip names families that are there.
        for family in KEY_INDEX_ROUTE_FAMILIES {
            assert!(
                body.lines()
                    .any(|line| line == format!("# TYPE {family} counter")),
                "{family} has no TYPE line:\n{body}"
            );
            assert!(
                body.lines().any(|line| sample_name(line) == family),
                "{family} renders no sample:\n{body}"
            );
        }
    }

    /// A configured tenant keeps its own `tenant_hash`; an unconfigured one
    /// beside it still folds into `other`. Proves the allowlist is per-tenant,
    /// not all-or-nothing.
    #[test]
    fn query_family_renders_configured_tenant_and_folds_the_rest() {
        let configured = tenant_hash("configured");
        let metrics = QueryAccountingMetrics::new(HashSet::from([configured]));
        metrics.record(
            configured,
            WorkloadClass::Interactive,
            &accounting(1, 10, 5),
            &CostEstimate::new(2, 20, 10, 1, 1),
        );
        metrics.record(
            tenant_hash("unconfigured"),
            WorkloadClass::Interactive,
            &accounting(4, 40, 20),
            &CostEstimate::new(8, 80, 40, 1, 1),
        );
        let body = render_query_only(&metrics);

        assert_eq!(
            query_tenant_hashes(&body),
            HashSet::from([configured.to_hex(), "other".to_string()]),
            "the configured tenant keeps its hash; the other folds to \"other\":\n{body}"
        );
    }

    /// The estimate and the actual render as SEPARATE, differently-named
    /// series (ADR-0044 section 3), so their
    /// divergence is directly measurable. A single query with a deliberately
    /// higher estimate than actual proves neither replaced the other.
    #[test]
    fn query_family_estimate_and_actual_are_separate_series() {
        let metrics = QueryAccountingMetrics::new(HashSet::new());
        metrics.record(
            tenant_hash("t"),
            WorkloadClass::Interactive,
            &accounting(7, 700, 70),
            &CostEstimate::new(9, 900, 90, 1, 1),
        );
        let body = render_query_only(&metrics);

        // Actual: 7 requests.
        assert!(
            body.contains(
                "ravel_query_s3_requests_total{mode=\"gateway\",tenant_hash=\"other\",\
                 workload_class=\"interactive\"} 7"
            ),
            "actual request series missing or wrong:\n{body}"
        );
        // Estimate: 9 requests, under a distinct metric name.
        assert!(
            body.contains(
                "ravel_query_estimated_requests_total{mode=\"gateway\",tenant_hash=\"other\",\
                 workload_class=\"interactive\"} 9"
            ),
            "estimate request series missing, wrong, or collapsed onto the actual:\n{body}"
        );
        // The two names are genuinely distinct families in the output.
        assert!(
            body.contains("# TYPE ravel_query_s3_requests_total counter")
                && body.contains("# TYPE ravel_query_estimated_requests_total counter"),
            "estimate and actual must each declare their own TYPE line:\n{body}"
        );
    }

    /// A `background` (alert-evaluation) query and an `interactive` one for the
    /// same tenant bucket stay distinct rows, so the workload split is real.
    #[test]
    fn query_family_splits_interactive_from_background() {
        let metrics = QueryAccountingMetrics::new(HashSet::new());
        metrics.record(
            tenant_hash("t"),
            WorkloadClass::Interactive,
            &accounting(1, 0, 0),
            &CostEstimate::new(0, 0, 0, 0, 0),
        );
        metrics.record(
            tenant_hash("t"),
            WorkloadClass::Background,
            &accounting(1, 0, 0),
            &CostEstimate::new(0, 0, 0, 0, 0),
        );
        let body = render_query_only(&metrics);
        assert!(
            body.contains(
                "ravel_query_queries_total{mode=\"gateway\",tenant_hash=\"other\",\
                 workload_class=\"interactive\"} 1"
            ),
            "interactive row missing:\n{body}"
        );
        assert!(
            body.contains(
                "ravel_query_queries_total{mode=\"gateway\",tenant_hash=\"other\",\
                 workload_class=\"background\"} 1"
            ),
            "background row missing:\n{body}"
        );
    }

    /// Drive the real [`render`] entry point with every optional source off
    /// except `distrib` and `metadata_cache`, so a family test asserts what the
    /// scrape actually produces, not what a formatting helper produces in
    /// isolation.
    fn render_distrib_and_metadata(
        mode: Mode,
        distrib: Option<&DistribSnapshot>,
        metadata_cache: Option<&MetadataCacheCounters>,
    ) -> String {
        render(
            mode,
            &StoreMetricsSnapshot::default(),
            &[],
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            distrib,
            None,
            &[],
            metadata_cache,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            !matches!(mode, Mode::Maintain),
        )
    }

    /// Every line for `name` (a sample, not a `# HELP`/`# TYPE` header) carries
    /// exactly the allowed label keys and no other, mirroring the distrib
    /// family's own label guard.
    fn assert_only_labels(body: &str, name_prefix: &str, allowed: &[&str]) -> usize {
        let mut samples = 0;
        for line in body.lines() {
            if !line.starts_with(name_prefix) || line.starts_with("# ") {
                continue;
            }
            samples += 1;
            let labels = line
                .split_once('{')
                .and_then(|(_, rest)| rest.split_once('}'))
                .map(|(labels, _)| labels)
                .unwrap_or("");
            for pair in labels.split(',').filter(|p| !p.is_empty()) {
                let key = pair.split('=').next().unwrap_or(pair);
                assert!(
                    allowed.contains(&key),
                    "disallowed label `{key}` on `{name_prefix}` series: {line}"
                );
            }
        }
        samples
    }

    /// The metric-metadata cache family (#258, ADR-0085 decision 1) renders its
    /// four `query_metadata_cache_*` counters through the real [`render`] entry
    /// point, each as a counter carrying only the closed `{mode}` label, and the
    /// whole family is absent when no cache is wired (a non-request mode).
    ///
    /// prove-the-test: removing the `render_metadata_cache_family` call from
    /// [`render`] drops every `query_metadata_cache_*` line, so the
    /// `hits`/`misses`/`refreshes`/`refresh_errors` `assert!`s below fail with
    /// "missing" and the sample-count assertion fails `4 != 0`.
    #[test]
    fn metadata_cache_family_carries_only_allowlisted_labels() {
        let counters = MetadataCacheCounters {
            hits: 9,
            misses: 1,
            refreshes: 3,
            refresh_errors: 2,
        };
        let body = render_distrib_and_metadata(Mode::Query, None, Some(&counters));

        for expected in [
            "query_metadata_cache_hits_total{mode=\"query\"} 9",
            "query_metadata_cache_misses_total{mode=\"query\"} 1",
            "query_metadata_cache_refreshes_total{mode=\"query\"} 3",
            "query_metadata_cache_refresh_errors_total{mode=\"query\"} 2",
        ] {
            assert!(body.contains(expected), "missing `{expected}`:\n{body}");
        }
        // Each of the four names is a counter, not a gauge.
        for name in [
            "query_metadata_cache_hits_total",
            "query_metadata_cache_misses_total",
            "query_metadata_cache_refreshes_total",
            "query_metadata_cache_refresh_errors_total",
        ] {
            assert!(
                body.contains(&format!("# TYPE {name} counter")),
                "`{name}` must declare a counter TYPE line:\n{body}"
            );
        }
        // Exactly four samples, each carrying only `{mode}`.
        let samples = assert_only_labels(&body, "query_metadata_cache_", &["mode"]);
        assert_eq!(
            samples, 4,
            "the family renders exactly four samples:\n{body}"
        );

        // Absent entirely when no cache is wired.
        let without = render_distrib_and_metadata(Mode::Query, None, None);
        assert!(
            !without.contains("query_metadata_cache_"),
            "the family must be omitted when no cache is present:\n{without}"
        );
    }

    /// The metadata-cache counters reach the renderer from their real source:
    /// a live [`ravel_query::http::MetadataCache`] over a `MemoryStore` driven
    /// through a miss then a hit, whose [`MetadataCache::counters`] snapshot the
    /// renderer then emits. A hand-built snapshot could pass even if the exporter
    /// never read the cache; this drives the same `counters()` the handler reads.
    #[tokio::test]
    async fn metadata_cache_counters_reach_renderer_from_real_cache() {
        use ravel_object_store::ObjectStoreBackend;
        use std::sync::Arc;

        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(ravel_object_store::memory::MemoryStore::new());
        let cache = ravel_query::http::MetadataCache::new(
            store,
            ravel_query::http::MetadataCacheConfig::default(),
            Arc::new(ravel_cache::SystemClock),
        );
        let tenant = TenantHash([0x5Au8; 16]);
        // First request: a miss that fills inline. Second: a hit within the
        // horizon, no I/O. So misses == 1 and hits == 1 at the real source.
        let _ = cache.get(tenant).await;
        let _ = cache.get(tenant).await;
        let counters = cache.counters();
        assert_eq!(counters.misses, 1, "one miss drove the fill");
        assert_eq!(counters.hits, 1, "the second request was a hit");

        let body = render_distrib_and_metadata(Mode::Query, None, Some(&counters));
        assert!(
            body.contains("query_metadata_cache_misses_total{mode=\"query\"} 1"),
            "the real miss count must reach the exposition:\n{body}"
        );
        assert!(
            body.contains("query_metadata_cache_hits_total{mode=\"query\"} 1"),
            "the real hit count must reach the exposition:\n{body}"
        );
    }

    /// The dead-endpoint quarantine metrics (#269, ADR-0071 amendment decision 3)
    /// render through the real [`render`] entry point: the two totals as counters
    /// and the currently-quarantined value as a gauge, each carrying only the
    /// closed `{mode}` label.
    ///
    /// prove-the-test: removing the three quarantine `write_header`/`write_sample`
    /// blocks at the end of `render_distrib_family` drops these lines, so the
    /// `contains` assertions fail with "missing" and the gauge-TYPE assertion
    /// fails.
    #[test]
    fn distrib_quarantine_family_carries_only_allowlisted_labels() {
        let snapshot = DistribSnapshot {
            fragment_requests_total: 0,
            fragment_auth_failures_total: 0,
            fragment_capability_rejects_by_reason: crate::distrib::FragmentMetrics::new()
                .capability_rejects_by_reason(),
            query_worker_record_rejects_by_reason: crate::distrib::FragmentMetrics::new()
                .query_worker_record_rejects()
                .by_reason(),
            fragment_inflight_by_class: [
                (crate::distrib::AdmissionClass::Pinned, 0),
                (crate::distrib::AdmissionClass::Resolve, 0),
            ],
            fragment_admission_waits_by_class: [
                (crate::distrib::AdmissionClass::Pinned, 0),
                (crate::distrib::AdmissionClass::Resolve, 0),
            ],
            fragment_deadline_stops_by_class: [
                (crate::distrib::AdmissionClass::Pinned, 0),
                (crate::distrib::AdmissionClass::Resolve, 0),
            ],
            fragment_record_get_requests_total: 0,
            fragment_record_get_bytes_total: 0,
            slices_local_total: 0,
            slices_remote_total: 0,
            slices_redispatched_total: 0,
            slices_fallback_total: 0,
            slice_fetch_micros_buckets: [0u64; LATENCY_BUCKET_COUNT],
            slice_fetch_nanos_total: 0,
            quarantine_marks_total: 4,
            quarantine_readmits_total: 2,
            quarantine_current: 1,
        };
        let body = render_distrib_and_metadata(Mode::Query, Some(&snapshot), None);

        for expected in [
            "ravel_distrib_quarantine_marks_total{mode=\"query\"} 4",
            "ravel_distrib_quarantine_readmits_total{mode=\"query\"} 2",
            "ravel_distrib_quarantine_current{mode=\"query\"} 1",
        ] {
            assert!(body.contains(expected), "missing `{expected}`:\n{body}");
        }
        // The two totals are counters; the currently-quarantined value is a gauge
        // (a present-value with no `_total` suffix).
        assert!(
            body.contains("# TYPE ravel_distrib_quarantine_marks_total counter"),
            "marks must be a counter:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_distrib_quarantine_readmits_total counter"),
            "readmits must be a counter:\n{body}"
        );
        assert!(
            body.contains("# TYPE ravel_distrib_quarantine_current gauge"),
            "the currently-quarantined value must be a gauge:\n{body}"
        );
        // Every quarantine sample carries only `{mode}`, no per-worker or
        // per-endpoint label (the exact unbounded-cardinality shape ADR-0044
        // rejects for this data).
        let samples = assert_only_labels(&body, "ravel_distrib_quarantine_", &["mode"]);
        assert_eq!(
            samples, 3,
            "the quarantine family renders exactly three samples:\n{body}"
        );
    }

    /// Each pipeline's deferral cap refusal count renders under its own
    /// signal label, once, as a counter.
    #[test]
    fn deferral_cap_refusals_render_by_signal() {
        let mut body = String::new();
        render_ingest_family(
            &mut body,
            Mode::Gateway,
            &[
                IngestPipelineSnapshot::from_metrics(ravel_ingest::IngestMetricsSnapshot {
                    deferral_cap_refused: 1,
                    ..Default::default()
                }),
                IngestPipelineSnapshot::from_log_metrics(ravel_ingest::LogIngestMetricsSnapshot {
                    deferral_cap_refused: 2,
                    ..Default::default()
                }),
                IngestPipelineSnapshot::from_span_metrics(
                    ravel_ingest::SpanIngestMetricsSnapshot {
                        deferral_cap_refused: 3,
                        ..Default::default()
                    },
                ),
            ],
        );
        assert_eq!(
            body.matches("# TYPE ravel_ingest_deferral_cap_refused_total counter")
                .count(),
            1,
            "{body}"
        );
        for (signal, count) in [("metrics", 1), ("logs", 2), ("spans", 3)] {
            let sample = format!(
                "ravel_ingest_deferral_cap_refused_total{{mode=\"gateway\",signal=\"{signal}\"}} {count}\n"
            );
            assert_eq!(
                body.matches(&sample).count(),
                1,
                "missing `{sample}`:\n{body}"
            );
        }
    }

    /// A trigger the queued-flush cap really refused reaches the rendered
    /// `/metrics` body as a nonzero
    /// `ravel_ingest_flush_trigger_deferred_total`.
    ///
    /// Every other test of this family builds the snapshot by hand, so all of
    /// them would keep passing if the shard actor stopped counting deferrals
    /// or the router stopped summing them: they pin the renderer, not the
    /// path. This one drives a live `IngestRouter` over a `FaultStore` whose
    /// data PUT is held, takes the shard to its one-deep queue, has the next
    /// age trigger refused, and only then snapshots and renders. The exact
    /// count is asserted, not merely that it is nonzero, so a refusal counted
    /// twice fails here as well.
    ///
    /// Paired with the ingest-side
    /// `ravel_ingest::shard::tests::a_deferred_flush_takes_the_ingest_hour_it_opened_in`:
    /// that one pins what a deferral does to the data, this one pins that an
    /// operator can see the deferral happen. The second matters because of
    /// what the first records. A deferral moves the ingest hour the rows land
    /// in, and the flush deferral cap is what keeps that inside the read-side
    /// scan slack for acknowledged strict writes: this counter rising is the
    /// early signal, and `ravel_ingest_deferral_cap_refused_total` rising
    /// means a shard has reached the cap and is refusing writes.
    #[tokio::test]
    async fn a_real_deferral_renders_on_the_metrics_body() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicI64, Ordering};
        use std::time::Duration;

        use ravel_ingest::{
            Clock, IngestByteBudget, IngestByteBudgetLimit, IngestConfig, IngestRouter, WriteMode,
        };
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};
        use ravel_object_store::memory::MemoryStore;
        use ravel_otlp::normalize::NormalizedPoint;
        use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, TenantId};
        use tokio::sync::watch;

        struct TestClock {
            now_ns: AtomicI64,
            wake_tx: watch::Sender<()>,
        }

        impl Clock for TestClock {
            fn now_ns(&self) -> i64 {
                self.now_ns.load(Ordering::SeqCst)
            }

            fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                let deadline = self
                    .now_ns()
                    .saturating_add(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX));
                let mut rx = self.wake_tx.subscribe();
                Box::pin(async move {
                    loop {
                        if self.now_ns() >= deadline {
                            return;
                        }
                        if rx.changed().await.is_err() {
                            return;
                        }
                    }
                })
            }
        }

        let (wake_tx, _rx) = watch::channel(());
        let clock = Arc::new(TestClock {
            now_ns: AtomicI64::new(1_700_000_000_000_000_000),
            wake_tx,
        });
        let advance = |ns: i64| {
            clock.now_ns.fetch_add(ns, Ordering::SeqCst);
            let _ = clock.wake_tx.send(());
        };

        let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault_store.clone();
        // One shard, one permit, one queue slot, and only the age trigger can
        // fire: the second trigger is refused by construction.
        let config = IngestConfig {
            shard_count: 1,
            target_bytes: 8 * 1024 * 1024,
            max_flush_delay: Duration::from_millis(50),
            flush_tick: Duration::from_millis(10),
            max_inflight_flushes: 1,
            max_inflight_flushes_per_tenant: None,
            max_queued_flushes: 1,
            ..IngestConfig::default()
        };
        let router = Arc::new(
            IngestRouter::new(
                config,
                Arc::clone(&store),
                Signal::Metrics,
                clock.clone(),
                Arc::new(PendingAckBudget::new(0)),
            )
            .with_budget(IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited)),
        );
        let acme = TenantId::new("acme");
        let gate = fault_store.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));

        let point = |host: &str| {
            let labels = LabelSet::new(vec![
                Label {
                    name: METRIC_NAME_LABEL.to_string(),
                    value: "cpu_usage".to_string(),
                },
                Label {
                    name: "host".to_string(),
                    value: host.to_string(),
                },
            ])
            .expect("distinct label names");
            let series_id = SeriesId::compute(&acme, "cpu_usage", &labels).expect("series id");
            NormalizedPoint {
                series_id,
                labels: Arc::new(labels),
                sample: Sample {
                    ts_ns: 1_000,
                    value: 1.0,
                },
                is_monotonic_sum: false,
            }
        };
        let write = |host: &'static str| {
            let router = Arc::clone(&router);
            let tenant = acme.clone();
            let points = vec![point(host)];
            tokio::spawn(async move {
                router
                    .write(tenant, points, WriteMode::Strict, Duration::from_secs(60))
                    .await
            })
        };
        // Cooperative polling only: every probe reads a metric the actor
        // publishes, so no wall-clock wait decides anything here. The real-clock
        // bound only turns a regression that never reaches the state into a
        // failure instead of a hang.
        async fn until(mut probe: impl FnMut() -> bool) {
            tokio::time::timeout(Duration::from_secs(30), async {
                while !probe() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the probed ingest state was not reached within 30s");
        }
        let deferred = || {
            router
                .metrics()
                .shard_skew_by_shard()
                .into_iter()
                .map(|(_, s)| s.flush_trigger_deferred)
                .sum::<u64>()
        };
        let in_flight = || {
            router
                .metrics()
                .in_flight_flushes_by_shard()
                .into_iter()
                .map(|(_, n)| n)
                .sum::<u64>()
        };

        let parked = write("h0");
        until(|| router.metrics().snapshot().buffered_points_total >= 1).await;
        advance(100_000_000);
        until(|| in_flight() == 1).await;
        gate.wait_until_held(1).await;

        let refused = write("h1");
        until(|| router.metrics().snapshot().buffered_points_total >= 2).await;
        advance(100_000_000);
        until(|| deferred() >= 1 || in_flight() > 1).await;
        assert_eq!(
            in_flight(),
            1,
            "the trigger past the cap must be deferred, not spawned"
        );

        // Snapshot and render while the deferral is still the only thing that
        // has happened, so the body below is about this refusal and nothing
        // else.
        let mut body = String::new();
        render_ingest_family(
            &mut body,
            Mode::Gateway,
            &[IngestPipelineSnapshot::from_metrics(
                router.metrics().snapshot(),
            )],
        );
        assert!(
            body.contains("# TYPE ravel_ingest_flush_trigger_deferred_total counter"),
            "the deferral family must be declared:\n{body}"
        );
        assert_eq!(
            body.matches(
                "ravel_ingest_flush_trigger_deferred_total{mode=\"gateway\",signal=\"metrics\"} 1"
            )
            .count(),
            1,
            "the one refused trigger must render as exactly 1:\n{body}"
        );
        assert_eq!(
            body.matches("ravel_ingest_queued_flushes{mode=\"gateway\",signal=\"metrics\"} 1")
                .count(),
            1,
            "the queue depth the refusal was measured against renders beside \
             it:\n{body}"
        );

        for id in gate.held() {
            assert!(gate.release(id));
        }
        parked
            .await
            .expect("parked write task")
            .expect("parked write acks once the gate is released");
        advance(100_000_000);
        refused
            .await
            .expect("deferred write task")
            .expect("deferred write acks once the cap clears");
        router.flush_all().await;
    }

    /// ADR-1737 acceptance test: a flush the sub-floor hold really opened
    /// reaches the rendered `/metrics` body, moving
    /// `ravel_ingest_flushes_by_age_floor_total` from 0 to exactly 1.
    ///
    /// Every other test of this family builds the snapshot by hand, so all of
    /// them would keep passing if the shard actor stopped counting floor
    /// flushes: they pin the renderer, not the path. This one drives a live
    /// `IngestRouter` at the shipped cadence with only the floor set, writes
    /// one buffered row far below it, and advances an injected clock in one
    /// step to `max_flush_lifetime`, past both the idle clock and the hold.
    ///
    /// The pair of final figures is what discriminates: `flushes_by_age` must
    /// still be 0. Had the buffer taken `max_flush_delay_idle` instead of the
    /// hold, the same advance would have flushed it under `FlushTrigger::Age`
    /// and this body would carry `flushes_by_age` 1 with the floor counter
    /// at 0. An operator sizes the
    /// buffered-mode loss window they accepted from this counter, so a flush
    /// counted under the wrong trigger is the defect, not merely a missing
    /// sample.
    #[tokio::test]
    async fn a_real_sub_floor_hold_flush_renders_on_the_metrics_body() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicI64, Ordering};
        use std::time::Duration;

        use ravel_ingest::{
            Clock, IngestByteBudget, IngestByteBudgetLimit, IngestConfig, IngestRouter, WriteMode,
        };
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::memory::MemoryStore;
        use ravel_otlp::normalize::NormalizedPoint;
        use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, TenantId};
        use tokio::sync::watch;

        struct TestClock {
            now_ns: AtomicI64,
            wake_tx: watch::Sender<()>,
        }

        impl Clock for TestClock {
            fn now_ns(&self) -> i64 {
                self.now_ns.load(Ordering::SeqCst)
            }

            fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                let deadline = self
                    .now_ns()
                    .saturating_add(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX));
                let mut rx = self.wake_tx.subscribe();
                Box::pin(async move {
                    loop {
                        if self.now_ns() >= deadline {
                            return;
                        }
                        if rx.changed().await.is_err() {
                            return;
                        }
                    }
                })
            }
        }

        let (wake_tx, _rx) = watch::channel(());
        let clock = Arc::new(TestClock {
            now_ns: AtomicI64::new(1_700_000_000_000_000_000),
            wake_tx,
        });
        let advance = |ns: i64| {
            clock.now_ns.fetch_add(ns, Ordering::SeqCst);
            let _ = clock.wake_tx.send(());
        };

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        // Everything but the floor is the shipped cadence, so the hold this
        // exercises is the shipped `max_flush_lifetime` less one `flush_tick`,
        // not a figure this test chose. 64 KiB is below the 256 KiB
        // `min_flush_bytes` default, which `IngestConfig::validate` requires.
        const FLOOR_BYTES: usize = 64 * 1024;
        let config = IngestConfig {
            shard_count: 1,
            idle_flush_byte_floor: FLOOR_BYTES,
            ..IngestConfig::default()
        };
        config
            .validate()
            .expect("a floor below min_flush_bytes is a legal configuration");
        // The shipped hold is `max_flush_lifetime` less one `flush_tick`, and
        // the age check itself runs on a tick, so the worst buffer age at
        // flush open is exactly `max_flush_lifetime`. Advancing that far is
        // enough, and it is the figure the loss window is stated as.
        let worst_age_ns = config.max_flush_lifetime.as_nanos() as i64;
        let router = Arc::new(
            IngestRouter::new(
                config,
                Arc::clone(&store),
                Signal::Metrics,
                clock.clone(),
                Arc::new(PendingAckBudget::new(0)),
            )
            .with_budget(IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited)),
        );
        let acme = TenantId::new("acme");

        let labels = LabelSet::new(vec![
            Label {
                name: METRIC_NAME_LABEL.to_string(),
                value: "cpu_usage".to_string(),
            },
            Label {
                name: "host".to_string(),
                value: "h0".to_string(),
            },
        ])
        .expect("distinct label names");
        let series_id = SeriesId::compute(&acme, "cpu_usage", &labels).expect("series id");
        let point = NormalizedPoint {
            series_id,
            labels: Arc::new(labels),
            sample: Sample {
                ts_ns: 1_000,
                value: 1.0,
            },
            is_monotonic_sum: false,
        };
        // One point is tens of object bytes, orders below the floor, so the
        // buffer stays in the sub-floor tier for the whole hold.
        router
            .write(
                acme.clone(),
                vec![point],
                WriteMode::Buffered,
                Duration::from_secs(60),
            )
            .await
            .expect("a buffered write acks at enqueue");

        // Cooperative polling only: every probe reads a counter the actor
        // publishes, so no wall-clock wait decides anything. The real-clock
        // bound only turns a regression that never reaches the state into a
        // failure instead of a hang.
        async fn until(mut probe: impl FnMut() -> bool) {
            tokio::time::timeout(Duration::from_secs(30), async {
                while !probe() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the probed ingest state was not reached within 30s");
        }
        until(|| router.metrics().snapshot().buffered_points_total >= 1).await;

        let render_body = || {
            let mut body = String::new();
            render_ingest_family(
                &mut body,
                Mode::Gateway,
                &[IngestPipelineSnapshot::from_metrics(
                    router.metrics().snapshot(),
                )],
            );
            body
        };
        let before = render_body();
        assert_eq!(
            before
                .matches(
                    "ravel_ingest_flushes_by_age_floor_total{mode=\"gateway\",signal=\"metrics\"} 0"
                )
                .count(),
            1,
            "the floor counter must render at 0 before any flush opens:\n{before}"
        );

        // One step to the worst age at flush open, past both the idle clock
        // and the hold. The trigger the actor records depends on the buffer's
        // bytes, not on the path the clock took, so a buffer on the idle clock
        // would flush here too and be counted under `flushes_by_age`.
        advance(worst_age_ns);
        until(|| {
            let snapshot = router.metrics().snapshot();
            snapshot.flushes_by_age_floor + snapshot.flushes_by_age + snapshot.flushes_by_size >= 1
        })
        .await;

        let snapshot = router.metrics().snapshot();
        assert_eq!(
            snapshot.flushes_by_age_floor, 1,
            "the sub-floor hold must have opened exactly one flush"
        );
        assert_eq!(
            snapshot.flushes_by_age, 0,
            "a buffer under the floor must not flush on max_flush_delay_idle"
        );
        let after = render_body();
        assert_eq!(
            after
                .matches(
                    "ravel_ingest_flushes_by_age_floor_total{mode=\"gateway\",signal=\"metrics\"} 1"
                )
                .count(),
            1,
            "the floor flush must move the rendered counter to exactly 1:\n{after}"
        );
        assert_eq!(
            after
                .matches("ravel_ingest_flushes_by_age_total{mode=\"gateway\",signal=\"metrics\"} 0")
                .count(),
            1,
            "the idle-clock counter must stay at 0 on the rendered body:\n{after}"
        );
        router.flush_all().await;
    }

    /// ADR-1692 acceptance test: a four-shard log router with three writes
    /// driven to one shard renders exactly four series per family through the
    /// same `render()` the `/metrics` handler calls, idle shards at zero in
    /// all six families and the busy shard at its exact figures. The router
    /// runs on a frozen injected clock, so every seconds family reads exactly
    /// zero on the busy shard too rather than an unassertable wall-clock value.
    #[tokio::test]
    async fn metrics_render_one_series_per_configured_log_shard_idle_ones_included() {
        use std::future::Future;
        use std::pin::Pin;
        use std::time::Duration;

        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        use opentelemetry_proto::tonic::resource::v1::Resource;
        use ravel_ingest::{
            AdmissionController, AdmissionLimits, Clock, IngestConfig, SystemClock, WriteMode,
        };
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::memory::MemoryStore;
        use ravel_types::logstream::{AttrValue, log_stream_id};
        use ravel_types::{TenantId, shard_for_log};

        /// Never advances, so every span the shard skew family times is zero.
        struct FrozenClock(i64);

        impl Clock for FrozenClock {
            fn now_ns(&self) -> i64 {
                self.0
            }

            fn sleep(&self, _dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                Box::pin(std::future::pending())
            }
        }

        use crate::logs_ingest::{LogIngestState, handle_export_logs};
        use crate::normalize_reject_metrics::NormalizeRejectMetrics;

        const BASE_TS_NS: i64 = 1_767_225_600_000_000_000;
        const SHARD_COUNT: u32 = 4;
        const BUSY_SHARD: u32 = 2;
        const WRITES: u32 = 3;

        fn string_kv(key: &str, value: &str) -> KeyValue {
            KeyValue {
                key: key.to_string(),
                value: Some(AnyValue {
                    value: Some(AnyValueVariant::StringValue(value.to_string())),
                }),
                ..Default::default()
            }
        }

        fn host_for_shard(want_shard: u32, shard_count: u32) -> String {
            for i in 0..100_000u32 {
                let host = i.to_string();
                let attrs = vec![
                    (
                        "service.name".to_string(),
                        AttrValue::Str("api".to_string()),
                    ),
                    ("host".to_string(), AttrValue::Str(host.clone())),
                ];
                let stream_id = log_stream_id(&attrs, "", "", &[]);
                if shard_for_log(&stream_id, shard_count) == want_shard {
                    return host;
                }
            }
            panic!("no host found for shard {want_shard} of {shard_count}");
        }

        let host = host_for_shard(BUSY_SHARD, SHARD_COUNT);
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        // `target_bytes: 1` size-flushes every write on arrival: the frozen
        // clock never ages a buffer, and a strict write waits for its flush.
        let router = Arc::new(LogIngestRouter::new(
            IngestConfig {
                shard_count: SHARD_COUNT,
                target_bytes: 1,
                ..IngestConfig::default()
            },
            store.clone(),
            Arc::new(FrozenClock(BASE_TS_NS)),
            Arc::new(PendingAckBudget::new(0)),
        ));
        let state = LogIngestState {
            router: router.clone(),
            limits: ravel_otlp::LogIngestLimits::default(),
            ack_deadline: Duration::from_secs(5),
            admission: Arc::new(AdmissionController::new(
                Arc::new(SystemClock),
                AdmissionLimits::default(),
            )),
            store,
            recovery: None,
            provisioning: None,
            normalize_metrics: Arc::new(NormalizeRejectMetrics::new()),
            ipcrypt: crate::ipcrypt::IpcryptPolicy::disabled(),
            budget: ravel_ingest::IngestByteBudget::shared(
                ravel_ingest::IngestByteBudgetLimit::Unlimited,
            ),
        };

        for i in 0..WRITES {
            let request = ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    resource: Some(Resource {
                        attributes: vec![
                            string_kv("service.name", "api"),
                            string_kv("host", &host),
                        ],
                        ..Default::default()
                    }),
                    scope_logs: vec![ScopeLogs {
                        log_records: vec![LogRecord {
                            time_unix_nano: BASE_TS_NS as u64,
                            observed_time_unix_nano: BASE_TS_NS as u64,
                            severity_number: 9,
                            severity_text: "INFO".to_string(),
                            body: Some(AnyValue {
                                value: Some(AnyValueVariant::StringValue(format!("line-{i}"))),
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            };
            handle_export_logs(
                &state,
                TenantId::new("acme"),
                WriteMode::Strict,
                request,
                BASE_TS_NS,
                None,
            )
            .await
            .expect("write must succeed");
        }

        // Cooperative polling only: the actor records `messages_processed`
        // just after it sends the caller's ack, so waiting for the ack alone
        // races the actor's own bookkeeping. The real-clock bound only turns a
        // regression that never gets there into a failure instead of a hang.
        async fn until(mut probe: impl FnMut() -> bool) {
            tokio::time::timeout(Duration::from_secs(30), async {
                while !probe() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the busy shard did not record every write within 30s");
        }
        until(|| {
            router
                .metrics()
                .shard_skew_by_shard()
                .into_iter()
                .find(|(shard, _)| *shard == BUSY_SHARD)
                .is_some_and(|(_, s)| s.messages_processed == u64::from(WRITES))
        })
        .await;

        let mut pipeline = IngestPipelineSnapshot::from_log_metrics(router.metrics().snapshot());
        pipeline.shard_skew = router.metrics().shard_skew_by_shard();
        pipeline.active_shard_count = router.shard_count();
        let ingest = vec![pipeline];

        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        const FAMILIES: [&str; 6] = [
            "ravel_ingest_shard_messages_enqueued_total",
            "ravel_ingest_shard_messages_processed_total",
            "ravel_ingest_shard_queue_depth",
            "ravel_ingest_shard_on_actor_seconds_total",
            "ravel_ingest_shard_flush_permit_wait_seconds_total",
            "ravel_ingest_shard_off_actor_seconds_total",
        ];
        for family in FAMILIES {
            let count = body
                .matches(&format!("{family}{{mode=\"gateway\",signal=\"logs\","))
                .count();
            assert_eq!(
                count, SHARD_COUNT as usize,
                "{family} must render exactly {SHARD_COUNT} series, one per configured \
                 shard:\n{body}"
            );
        }
        let sample = |family: &str, shard: u32, value: &str| {
            body.matches(&format!(
                "{family}{{mode=\"gateway\",signal=\"logs\",shard=\"{shard}\"}} {value}\n"
            ))
            .count()
        };
        for shard in 0..SHARD_COUNT {
            if shard == BUSY_SHARD {
                continue;
            }
            for family in FAMILIES {
                assert_eq!(
                    sample(family, shard, "0"),
                    1,
                    "idle shard {shard} must render {family} at zero:\n{body}"
                );
            }
        }
        let writes = WRITES.to_string();
        let busy: [(&str, &str); 6] = [
            ("ravel_ingest_shard_messages_enqueued_total", &writes),
            ("ravel_ingest_shard_messages_processed_total", &writes),
            ("ravel_ingest_shard_queue_depth", "0"),
            ("ravel_ingest_shard_on_actor_seconds_total", "0"),
            ("ravel_ingest_shard_flush_permit_wait_seconds_total", "0"),
            ("ravel_ingest_shard_off_actor_seconds_total", "0"),
        ];
        for (family, value) in busy {
            assert_eq!(
                sample(family, BUSY_SHARD, value),
                1,
                "the busy shard must render {family} exactly {value}:\n{body}"
            );
        }
    }

    /// ADR-1692 decision 2: a shard index at or above `MAX_SHARD_COUNT` is
    /// refused by `Label::shard` rather than rendered, even when it is
    /// synthetically present in a pipeline's `shard_skew` (a corrupt or
    /// future-format snapshot). The in-bound neighbor still renders, so this
    /// pins refusal of the one index, not suppression of the whole family.
    #[test]
    fn shard_at_or_above_max_shard_count_is_refused_not_rendered() {
        assert_eq!(
            Label::shard(ravel_catalog::MAX_SHARD_COUNT),
            None,
            "the cap itself must be refused"
        );
        assert!(
            Label::shard(ravel_catalog::MAX_SHARD_COUNT - 1).is_some(),
            "the index just under the cap must still be accepted"
        );

        let mut pipeline = IngestPipelineSnapshot::from_log_metrics(LogIngestMetricsSnapshot {
            ..Default::default()
        });
        pipeline.shard_skew = vec![
            (
                0,
                ravel_ingest::ShardSkewStats {
                    messages_enqueued: 5,
                    ..Default::default()
                },
            ),
            (
                ravel_catalog::MAX_SHARD_COUNT,
                ravel_ingest::ShardSkewStats {
                    messages_enqueued: 9,
                    ..Default::default()
                },
            ),
        ];
        pipeline.active_shard_count = 1;
        let ingest = vec![pipeline];

        let body = render(
            Mode::Gateway,
            &StoreMetricsSnapshot::default(),
            &ingest,
            &CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &AdmissionCountersSnapshot::default(),
            &[],
            0,
            IngestBufferBudgetSnapshot::default(),
            PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            MemoryBudgetSnapshot::default(),
            true,
        );

        assert_eq!(
            body.matches(
                "ravel_ingest_shard_messages_enqueued_total{mode=\"gateway\",signal=\"logs\",shard=\"0\"} 5"
            )
            .count(),
            1,
            "the in-bound shard must still render:\n{body}"
        );
        assert!(
            !body.contains(&format!("shard=\"{}\"", ravel_catalog::MAX_SHARD_COUNT)),
            "an index at MAX_SHARD_COUNT must never render, got:\n{body}"
        );
    }
}
