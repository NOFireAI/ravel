//! Ravel maintenance: the L0-to-L1 compactor.
//!
//! A compactor is a disposable process that rewrites a sealed ingest-hour
//! bucket's many small L0 segments into a handful of large L1 parts. For
//! metrics it merges each series' runs into one run that carries every sample
//! with its dedup key, and leaves duplicates to the query-time merge, which
//! stays the single implementation of the dedup total order. Object storage is
//! the only durable state; every step is idempotent and re-runnable from a bare
//! LIST.
//!
//! # Pipeline (one metrics bucket)
//!
//! 1. [`compact::compact_bucket`] gates on the seal rule and trigger
//!    ([`bucket::Bucket::is_sealed`]), then:
//! 2. [`read::list_bucket`] partitions the bucket listing by key shape and
//!    [`read::load_inputs`] decodes and canonically orders the L0 records,
//!    yielding a stable [`read::input_set_hash`];
//! 3. [`read::load_input_catalog`] decodes each input's catalog to per-run
//!    absolute page ranges (only metadata retained);
//! 4. [`build::build_parts`] groups every input catalog's series into one
//!    whole-bucket `BTreeMap` keyed by series id and value kind, then builds
//!    size-capped parts from it, in series-id order. A series that has a
//!    second value kind gets that kind's build in a later part (ADR-0716). A
//!    build with one input run has its pages copied verbatim when that input is
//!    at the current output version, and is decoded and re-encoded when it is
//!    older; a build with more runs is decoded, merged and re-encoded. Each part
//!    is PUT when it closes and its bytes are released then;
//! 5. [`publish::publish_record`] publishes the [`CompactionRecord`] with
//!    `CreateIfAbsent`, converging on any racing winner.
//!
//! [`scan::scan_and_compact`] drives step 1 across a `(tenant, signal,
//! shard)`'s hours with the advisory CAS cursor.
//!
//! The clock is always injected ([`clock::Clock`]); this crate never reads
//! `SystemTime::now()`.
//!
//! [`CompactionRecord`]: ravel_proto::commit::v1::CompactionRecord

pub mod alert_retention;
pub mod audit_pipeline;
pub mod audit_retention;
mod audit_write;
pub mod bucket;
pub mod build;
mod catalog_load;
pub mod cgroup;
pub mod claim_guard;
pub mod clock;
pub mod codec;
pub mod compact;
pub mod compat_activate;
pub mod compat_certify;
pub mod compat_init;
pub mod compat_policy;
pub mod config;
mod count_index_build;
pub(crate) mod count_index_gc;
pub mod cpu_share;
pub mod discover;
pub mod erasure_rewrite;
pub mod error;
mod format_floor;
pub mod gc_config;
pub mod held_claims;
mod kept_records;
pub mod late_commit;
pub mod late_writes;
pub mod legal_hold;
pub mod memo_snapshot;
pub mod migrate;
pub mod provision_audit;
pub mod publish;
pub mod query_audit;
pub mod reachability;
pub mod read;
pub mod read_gate;
pub mod receipt;
pub mod request_ledger;
pub mod result_digest;
pub mod retention;
pub mod rewrite;
pub mod rlog;
pub mod rlog_copy_census;
pub mod rlog_scatter_order;
pub mod rlog_scratch_extent;
mod rollup_reference;
pub mod rspan_codec;
pub mod scan;
pub mod scratch_root;
pub mod scrub;
pub mod sweep;
#[cfg(test)]
pub(crate) mod test_serial;
pub(crate) mod unit_cpu;
pub mod unit_impact;
pub mod unnamed_marker;
/// Worker membership and rendezvous-hash work partitioning (ADR-0065 decisions
/// 1 and 2). Relocated to the `ravel-fleet` crate (ADR-0071) and re-exported
/// here at its original path, so maintain's callers compile unchanged.
pub use ravel_fleet::worker_set;

pub use alert_retention::{AlertKeepSet, AlertRetentionOutcome, sweep_alert_retention};
pub use audit_pipeline::{AuditEvent, AuditPipeline, NoopQueryAuditSink, QueryAuditSink};
pub use audit_retention::{AuditRetentionOutcome, sweep_audit_retention};
pub use bucket::Bucket;
pub use claim_guard::{Acquire, Checkpoint, ClaimGuard, ClaimSkip, ClaimSkipReason, Verdict};
pub use clock::{Clock, FixedClock};
pub use codec::{BuiltOutput, RsegCodec, SegmentCodec};
pub use compact::{
    COMPACTION_INPUT_SKIP_SIGNALS, ClaimAcquisition, ClaimedCompaction, CompactionInputSkipReason,
    CompactionOutcome, CompactionRefusedReason, buckets_held_out_of_window_total,
    buckets_held_unknown_section_total, compact_bucket, compact_bucket_claimed,
    compaction_inputs_skipped_total, compaction_refused_total, compactions_in_flight,
};
pub use compat_activate::{
    ActivateError, ActivateOutcome, ActivateReport, ActivateRequest, FenceCursor, FenceFailure,
    FencePosition, FenceWalkReport, WritableVersions, activate,
};
pub use compat_certify::{CertifyRefusal, CertifyReport, CertifyTimings, certify};
pub use compat_init::{
    CensusSummary, CompatInitError, InitConfig, InitOutcome, InitReport, OutsideReadSet,
    StrictListError, init_compat,
};
pub use compat_policy::{
    CompatRun, CompatRunRefusal, DEFAULT_PUBLISH_LIFETIME_NS, FamilyVersions, MaintainCompatPolicy,
    compat_publish_refused_snapshot, compat_publish_refused_total,
};
pub use config::{
    AdmissionMode, AuditMode, AuditPipelineConfig, ClaimParticipant, CompactionStore,
    CompactorConfig, Coordination, DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES,
    L1PartMemoryTargetBound, L1PartMemoryTargetSource, LATE_COMMIT_SETTLE_NS, LateCommitFence,
    MEMORY_OVERHEAD_RESERVE_BYTES, MergeLiveBytes, MergeMemoryTracker, MergePhasePeaks,
    RLOG_RUN_MEMORY_TARGET_BYTES, ResolvedL1PartMemoryTarget, RetentionConfig,
    RetentionConfigError, RetentionPolicy, RlogLevel2SettingError, RlogRunBlockTargetError,
    RlogZstdLevelError, ScratchPunch, claim_lease_max_part_bytes, deduct_count_index_budget,
    derive_l1_part_memory_target, derive_l1_part_memory_target_bytes,
    detect_host_memory_total_bytes, host_memory_budget_bytes, merge_memory_budget_bytes,
    validate_rlog_level2_settings, validate_rlog_run_block_target_records,
    validate_rlog_zstd_level,
};
pub use count_index_build::{CountIndexBuildOff, count_index_publishable};
pub use count_index_gc::{
    cidx_shard_prefix, parse_cidx_hour, record_count_index_key, signal_carries_count_indexes,
};
pub use discover::discover_tenants;
pub use erasure_rewrite::{
    ApplicableRequest, BucketErasureCompletion, ERASURE_UNWRITABLE_SIGNALS, ErasureAbandon,
    ErasureMatcher, ErasureRewriteOutcome, PendingErasureRequest, RewriteBuild,
    RewriteSupersession, RunProvenance, bucket_erasure_completion, bucket_may_overlap,
    build_rewrite, erasure_rewrite_bucket, erasure_unwritable_objects_total,
    pending_erasure_requests, publish_rewrite_record,
};
pub use error::{
    MaintainError, MergeCursorBudgetSite, PartIndexRefusalKind, Result, TwoLevelCheck,
};
pub use gc_config::{
    GC_CONFIG_KEY, GC_FORMAT_VERSION, GC_FORMAT_VERSION_V1, GcAccessOp, GcConfigError,
    GcConfigProposal, GcConfigValues, SetOutcome, bootstrap_gc_config,
    ingest_max_flush_lifetime_floor_ns, read_gc_config, set_gc_config, validate_flight_ceiling,
    validate_maintain, validate_maintain_compaction_lifetime, validate_maintain_skew,
    validate_query_deadline, validate_query_head_cache_ttl,
};
pub use held_claims::{HeldClaim, HeldClaims};
pub use late_commit::{
    all_inputs_late_buckets_total, late_commit_records_total, may_judge_completion,
    store_clock_unobserved_total,
};
pub use late_writes::{LateWrite, LateWriteReport, late_write_pass};
pub use legal_hold::{
    AUDIT_HOLD_SHARD, HoldRecordCache, HoldSource, LegalHoldCheck, shard_hold_scopes,
    write_hold_clear, write_hold_clear_with_compat, write_hold_set, write_hold_set_with_compat,
};
pub use memo_snapshot::{
    MEMO_PREFIX, MEMO_SNAPSHOT_MTIME_SKIP_NS, MemoSnapshotRead, memo_key, read_all_memo_snapshots,
    write_memo_snapshot,
};
pub use migrate::{
    BACKGROUND_MIGRATE_RAISED_BY, BODY_PATHS_RLOG_VERSION, BackgroundMigrateOutcome,
    BelowTargetReport, BlockedBucket, BlockedReason, BodyPathBackfill, BodyPathsAtCap,
    BodyPathsFailure, BodyPathsReport, BodyPathsRequests, BodyPathsRewrite, BodyPathsSkip,
    BodyPathsSkipReason, FamilyCensus, FamilyMigrateReport, MigrateBudget, MigrateHeldBucket,
    MigrateHoldReason, MigrationPath, NotMigratedBucket, NotMigratedReason, ReencodeBlockedBucket,
    ReencodeBlockedReason, ReencodedCountIndex, ReencodedLogsOutput, UnwritableBucket,
    Verification, backfill_body_paths, background_migrate_unit, census_family, count_below_target,
    migrate_family, migrate_family_with_reencode_config,
};
pub use provision_audit::{write_reshard_audit, write_reshard_audit_with_compat};
pub use publish::{
    ConservationPredicate, PublishOutcome, conserve_exact, publish_record,
    publish_record_with_conservation,
};
pub use query_audit::{
    ATTR_ENGINE_LANGUAGE, ATTR_PRINCIPAL_SUBJECT, ATTR_PRINCIPAL_SUBJECT_SOURCE, ATTR_QUERY_ID,
    AuditCall, AuditCallSink, AuditSubject, AuditTextPolicy, QUERY_AUDIT_SHARD, QueryStatus,
    QueryTextRedactor, RedactingAuditSink, query_audit_event, query_audit_event_with_receipt,
    write_query_audit, write_query_audit_with_compat,
};
pub use ravel_fleet::worker_set::{WorkerSet, owner, owns, run_bounded, unit_key};
pub use reachability::MarkerStats;
pub use receipt::{QueryReceipt, ReceiptKeys, ReceiptPolicy, ReceiptSink};
pub use request_ledger::{
    PhaseLatency, PhaseRequests, PrespillWalls, RequestLedger, RequestPhase, RunLatencyReport,
    RunRequestReport,
};
pub use retention::{
    RetentionOutcome, SnapshotBlock, SnapshotReachability, held_out_of_window, maintain_bucket,
    maintain_bucket_with_reach, retention_sweep_bucket, retention_sweep_bucket_with_reach,
    sweep_delete_keys,
};
pub use rewrite::{MigrateOutcome, RewriteOutcome, migrate_bucket_format, rewrite_and_publish};
pub use rlog::RlogCodec;
#[cfg(feature = "stage-timing")]
pub use rlog::count_index::ReadBackCpu;
pub use rlog::count_index::{
    CountIndexPublication, CountIndexReport, CountIndexResult, NOT_BUILT_SCATTER,
    NOT_BUILT_SHARE_TOO_SMALL, NOT_BUILT_SIGNAL, NOT_BUILT_TOKENIZER, NOT_CONFIRMED_HEAD_FAILED,
    NOT_CONFIRMED_REPUT_FAILED, NOT_PUBLISHED_DEADLINE, NOT_PUBLISHED_DIDX_INACTIVE,
    NOT_PUBLISHED_DIDX_REFUSED, NOT_PUBLISHED_ENCODE_FAILED, NOT_PUBLISHED_NO_POLICY,
    NOT_PUBLISHED_OBJECTS_MISMATCH, NOT_PUBLISHED_PUT_FAILED, NOT_PUBLISHED_RECORD_CEILING,
    OutputCountIndex,
};
#[doc(hidden)]
pub use rlog::count_index::{ReadBackOutcome, count_index_read_back_blocks};
pub use rollup_reference::{RollupHold, RollupManifestUnusable};
pub use rspan_codec::SpanCodec;
pub use scan::{
    DEFAULT_MEMO_SNAPSHOT_STALENESS_NS, MAX_MEMO_SNAPSHOT_BYTES, MAX_MEMO_SNAPSHOT_ENTRIES,
    MEMO_SNAPSHOT_MAC_BYTES, MIN_MEMO_SNAPSHOT_FRAME_BYTES, MaintainMemo, MaintainReport,
    MemoSnapshotError, MemoSnapshotLimits, MemoSnapshotReject, MemoSnapshotRejects, ScanReport,
    SeedStats, VerifiedSnapshot, scan_and_compact, scan_and_maintain,
};
pub use scratch_root::{
    EstablishedRoot, EstablishedScratchRoot, ScratchRootIdentity, ScratchRootMismatch,
    ScratchRootRefusal, verify_established_root,
};
pub use scrub::{
    CoveringPostings, SCRUB_MAX_CATCHUP, SCRUB_REQUESTS_PER_ENTRY, SCRUB_REQUESTS_PER_OBJECT,
    ScrubBudget, ScrubCursor, ScrubLevel, ScrubResult, ScrubTarget, TailTally, TickPlan,
    UnreadableReason, scrub_one_object, scrub_one_object_on_gate,
};
pub use sweep::{
    CatalogSweepOutcome, ErasureRequestSweepOutcome, HeldBucket, IdemSweepOutcome, LeaseCheck,
    NoLeases, OrphanPass, OrphanSweepOutcome, QuarantineSweepOutcome, SupersededHolds,
    SupersededSweepOutcome, SupersededUnits, SweepReport, read_superseded_units,
    sweep_erasure_requests, sweep_idempotency_markers, sweep_orphans, sweep_quarantine,
    sweep_shard, sweep_shard_with_holds, sweep_shard_zoned, sweep_shard_zoned_with_holds,
    sweep_superseded, sweep_unreferenced_catalog_objects, sweep_unreferenced_parts,
};
pub use unnamed_marker::{
    MarkerAnchor, MarkerDecodeError, MarkerKind, MarkerReapOutcome, PinnedQueryWindow,
    UNNAMED_MARKER_FORMAT_VERSION, UnnamedMarker, reap_orphan_unnamed_markers,
};

#[cfg(test)]
mod reexport_tests {
    //! The worker-set move (ADR-0071, #863) must keep every path maintain's
    //! callers already use resolvable here. This is a compile-level assertion:
    //! if any re-export regressed, these `use`s fail to compile.

    #[allow(unused_imports)]
    use crate::worker_set::{
        DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_LIVENESS_FACTOR, DEFAULT_UNIT_CONCURRENCY, WorkerSet,
        owner, owns, run_bounded, unit_key,
    };
    #[allow(unused_imports)]
    use crate::{WorkerSet as CrateRootWorkerSet, owner as crate_root_owner};
}
