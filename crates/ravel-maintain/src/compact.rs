//! The per-bucket compaction driver: seal + trigger checks, then the
//! plan-build-publish pipeline.
//! Stateless and idempotent: a crashed run re-run from scratch reuses
//! content-addressed part keys and converges at the record's
//! `CreateIfAbsent`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use ravel_cpu_gate::ReadSite;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_types::Signal;

use crate::bucket::Bucket;
use crate::claim_guard::{BucketClaim, Checkpoint, ClaimSkip, claim_bucket};
use crate::clock::Clock;
use crate::codec::{RsegCodec, SegmentCodec};
use crate::config::CompactorConfig;
use crate::error::{MaintainError, Result};
use crate::kept_records::KeptRecords;
use crate::publish::{PublishOutcome, conserve_exact};
use crate::read;
use crate::read::list_bucket_with_ledger;
use crate::request_ledger::{
    PrespillStep, RequestLedger, RequestPhase, note_get, note_prespill, note_record_reads_reused,
    request_timer, start_prespill,
};
use crate::rewrite::{FencedRewrite, UnwritableInputs};
use crate::rlog::RlogCodec;
use crate::rspan_codec::SpanCodec;

/// The result of a `compact_bucket` call. Every variant except
/// [`CompactionOutcome::Compacted`] means the bucket was left untouched, with
/// the reason; the scan driver treats all of them except `NotSealed`,
/// `HeldOutOfWindow` and `HeldUnknownSection` as "this hour is done" for
/// cursor advancement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactionOutcome {
    /// Not yet sealed: writers may still issue commit PUTs into the bucket,
    /// or, with the late-commit fence on, this pass's clock or the store's is
    /// not yet past the cutoff plus the settle allowance (ADR-4561 R3). Later
    /// hours are also unsealed.
    NotSealed,
    /// A retention tombstone is present: the bucket contributes nothing and is
    /// never compacted (ADR-0019).
    Tombstoned,
    /// A compaction record already exists; nothing to do.
    AlreadyCompacted,
    /// The bucket holds a live erasure rewrite record, so producing a second
    /// record set over the same inputs would make the catalog serve both
    /// (ADR-0064 decision 3 point 5: overlap harmlessness does not hold for a
    /// rewrite, whose outputs deliberately lack records its inputs contain, so
    /// a compaction record built from those same inputs would resurrect the
    /// erased records through query-time dedup).
    RewritePresent,
    /// Fewer than `min_compaction_inputs` L0 records; not worth compacting.
    /// Also returned when compaction skips an input as unrewritable
    /// ([`CompactionInputSkipReason`]) and fewer than the minimum remain;
    /// `count` is then the number of writable inputs left, 0 when none is.
    /// When every listed commit record is late and they number fewer than
    /// the minimum, `count` is the number of late records.
    BelowMinInputs { count: usize },
    /// The late-commit fence is on, the bucket's listing held at least
    /// `min_compaction_inputs` commit records, and every one was stamped at
    /// or after the bucket's late-commit cutoff, so the plan had no input
    /// (ADR-4561, ADR-5060 decision 5.1). `count` is the number of late commit records. Nothing
    /// was written and the records are still served. A store that re-stamped
    /// its objects on copy or restore leaves a bucket like this; it compacts
    /// only under `--late-commit-fence off`.
    AllInputsLate { count: usize },
    /// An input object carries a format version outside this build's reader
    /// window, and its bytes match its commit record's content hash, so it is
    /// intact data another build can read (ADR-2708 D5b). The bucket is left
    /// as it is and retried on every pass; it is not done, so a cursored scan
    /// does not advance past it. `version` is the input's trailer format
    /// version when `section` is `None`, and otherwise the version of the RLOG
    /// section `section` names (ADR-4233 hazard H5).
    HeldOutOfWindow {
        version: u16,
        section: Option<&'static str>,
    },
    /// An input's directory names section kinds this build does not know, so
    /// re-encoding it would drop them (ADR-4233 hazard H6). `version` is the
    /// input's trailer version and `kinds` the unknown kinds. Nothing was
    /// written; like [`Self::HeldOutOfWindow`] the bucket is retried every pass
    /// and is not done.
    HeldUnknownSection { version: u16, kinds: Vec<u32> },
    /// The RLOG merge plan is cursor mode and would decode more than
    /// [`crate::rlog::MAX_CURSOR_DECODE_AMPLIFICATION`] times the bucket's
    /// record count and more than
    /// [`crate::CompactorConfig::geometry_floor_decoded_rows`] rows in all
    /// (default [`crate::rlog::MIN_GEOMETRY_PREDICTED_DECODED_ROWS`]), so
    /// compaction refused it after the catalog phase and
    /// before the first block GET (ADR-3853 D0). Nothing was fetched or
    /// published and the claim is released. Retrying cannot succeed under
    /// this build, so the scan memoizes it as terminal for the bucket.
    GeometryUnsupported {
        inputs: usize,
        streams: usize,
        blocks: usize,
        records: u64,
        predicted_decoded_rows: u64,
    },
    /// The bucket's single-level plan is refused under ADR-3853 D0 and its
    /// two-level merge failed `check` (ADR-3853 D1). Nothing was published
    /// and the claim is released. Terminal for this build like
    /// [`Self::GeometryUnsupported`], so a refusal after level 1 does not pay
    /// for level 1 again on every pass.
    TwoLevelUnsupported {
        inputs: usize,
        check: crate::error::TwoLevelCheck,
    },
    /// The bucket's single-level plan is refused under ADR-3853 D0 and the
    /// scratch volume holds less than its two-level merge needs once the
    /// other two-level merges of this process have their `reserved` share
    /// set aside, or a scratch write ran out of space (ADR-3853 D2). Nothing
    /// published; terminal like [`Self::GeometryUnsupported`].
    ScratchHeadroom {
        need: u64,
        free: u64,
        reserved: u64,
        path: std::path::PathBuf,
    },
    /// The bucket's single-level plan is refused under ADR-3853 D0 and
    /// another process holds the scratch directory's lock, at `path`
    /// (ADR-3853 D2). Refused before the first block GET; terminal like
    /// [`Self::GeometryUnsupported`], so buckets that do not need the
    /// two-level merge keep compacting.
    ScratchLocked { path: std::path::PathBuf },
    /// The bucket needed scratch and the established scratch root at `path`
    /// is no longer the directory the embedding process created: `found`
    /// names what was there (ADR-3853, scatter default amendment). Refused
    /// before anything is written under it and before the first block GET;
    /// the next pass tries the bucket again, after the embedding process has
    /// had the chance to establish a fresh root.
    ScratchRootChanged {
        path: std::path::PathBuf,
        found: crate::scratch_root::ScratchRootMismatch,
    },
    /// Built and published (or converged / abandoned): `parts` parts written,
    /// `publish` records how the record PUT resolved.
    Compacted {
        parts: usize,
        publish: PublishOutcome,
    },
}

/// Why compaction left one input object of a bucket out of its merge (issue
/// #2554): the `reason` label of `ravel_maintain_compaction_inputs_skipped_total`,
/// and of `ravel_maintain_erasure_unwritable_objects_total` for an object that
/// blocks an erasure rewrite instead (issue #2580).
///
/// A skipped input is left in storage as it is. The published compaction
/// record does not name it, so the catalog keeps serving it as an L0 object and
/// no sweep deletes it as superseded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompactionInputSkipReason {
    /// The input carries a `stream_attrs` blob the RLOG writer refuses, because
    /// the reader's decoder cannot decode it (issue #2548). Such an object was
    /// written before the writer validated its blobs.
    UnwritableStreamAttrs,
}

impl CompactionInputSkipReason {
    pub const ALL: [CompactionInputSkipReason; 1] =
        [CompactionInputSkipReason::UnwritableStreamAttrs];

    /// The `reason` label value.
    pub fn name(self) -> &'static str {
        match self {
            CompactionInputSkipReason::UnwritableStreamAttrs => "unwritable_stream_attrs",
        }
    }
}

/// The signals whose compaction can skip an input: the two that compact
/// through RLOG (logs, and the query-audit shard of audit). `/metrics`
/// renders the skip counter for these signals only, so a codec that starts
/// overriding `SegmentCodec::unwritable_input` must add its signal here.
pub const COMPACTION_INPUT_SKIP_SIGNALS: [Signal; 2] = [Signal::Logs, Signal::Audit];

/// The input objects this process has skipped, and the counts behind
/// [`compaction_inputs_skipped_total`]. Process-wide, so the next compaction of
/// the same bucket leaves a remembered object out without reading it again.
#[derive(Default)]
struct SkippedInputs {
    keys: HashSet<String>,
    counts: HashMap<(Signal, CompactionInputSkipReason), u64>,
}

static SKIPPED_INPUTS: LazyLock<Mutex<SkippedInputs>> =
    LazyLock::new(|| Mutex::new(SkippedInputs::default()));

fn skipped_inputs() -> MutexGuard<'static, SkippedInputs> {
    SKIPPED_INPUTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Input objects of `signal` this process's compactions have skipped for
/// `reason` since it started, each object counted once.
pub fn compaction_inputs_skipped_total(signal: Signal, reason: CompactionInputSkipReason) -> u64 {
    skipped_inputs()
        .counts
        .get(&(signal, reason))
        .copied()
        .unwrap_or(0)
}

/// `inputs` less every object this process already skipped, and the ones left
/// out, each in order.
fn drop_skipped_inputs(
    inputs: Vec<crate::read::InputRecord>,
) -> Result<(Vec<crate::read::InputRecord>, Vec<crate::read::InputRecord>)> {
    let mut kept = Vec::with_capacity(inputs.len());
    let mut skipped = Vec::new();
    for input in inputs {
        let key = ravel_commit::keys::reconstruct_data_key(&input.record)?;
        if skipped_inputs().keys.contains(&key) {
            skipped.push(input);
        } else {
            kept.push(input);
        }
    }
    Ok((kept, skipped))
}

/// Record that compaction of `bucket` skipped the input object `key` for
/// `reason`, `error` being the decoder's refusal. The first time per object per
/// process it counts the skip and warns with the key and the error.
pub(crate) fn note_skipped_input(
    bucket: &Bucket,
    key: &str,
    reason: CompactionInputSkipReason,
    error: &str,
) {
    {
        let mut skipped = skipped_inputs();
        if !skipped.keys.insert(key.to_string()) {
            return;
        }
        *skipped.counts.entry((bucket.signal, reason)).or_insert(0) += 1;
    }
    tracing::warn!(
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        object_key = key,
        reason = reason.name(),
        error,
        "compaction skipped an input object it cannot rewrite; the object stays in place \
         and no compaction record names it (issue #2554)"
    );
}

/// Counter seam for `ravel_maintain_buckets_held_out_of_window_total`
/// (ADR-2708 D5b): compactions that ended in
/// [`CompactionOutcome::HeldOutOfWindow`]. Process-wide and monotonic, counted
/// once per bucket per pass, so a held bucket keeps the rate nonzero until a
/// build that reads the object runs here, retention tombstones the bucket, or
/// (on the query-audit shard, which is never tombstoned) the audit age sweep
/// deletes the held record. Rolling the newer side back does not clear it.
static BUCKETS_HELD_OUT_OF_WINDOW: AtomicU64 = AtomicU64::new(0);

/// Read [`BUCKETS_HELD_OUT_OF_WINDOW`]. Zero on a healthy deployment.
pub fn buckets_held_out_of_window_total() -> u64 {
    BUCKETS_HELD_OUT_OF_WINDOW.load(Ordering::Relaxed)
}

/// Counter seam for `ravel_maintain_buckets_held_unknown_section_total`
/// (ADR-4233 hazard H6): compactions held because an input carries section
/// kinds this build does not know, ending in
/// [`CompactionOutcome::HeldUnknownSection`]. Process-wide and monotonic.
static BUCKETS_HELD_UNKNOWN_SECTION: AtomicU64 = AtomicU64::new(0);

/// Read [`BUCKETS_HELD_UNKNOWN_SECTION`]. Zero on a healthy deployment.
pub fn buckets_held_unknown_section_total() -> u64 {
    BUCKETS_HELD_UNKNOWN_SECTION.load(Ordering::Relaxed)
}

/// Why compaction refused a bucket outright: the `reason` label of
/// `ravel_maintain_compaction_refused_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompactionRefusedReason {
    /// [`CompactionOutcome::GeometryUnsupported`] (ADR-3853 D0).
    Geometry,
    /// [`CompactionOutcome::TwoLevelUnsupported`] (ADR-3853 D1).
    TwoLevel,
    /// [`CompactionOutcome::ScratchHeadroom`] (ADR-3853 D2).
    ScratchHeadroom,
    /// [`CompactionOutcome::ScratchLocked`] (ADR-3853 D2).
    ScratchLocked,
    /// [`CompactionOutcome::ScratchRootChanged`] (ADR-3853, scatter default
    /// amendment).
    ScratchRootChanged,
}

impl CompactionRefusedReason {
    pub const ALL: [CompactionRefusedReason; 5] = [
        CompactionRefusedReason::Geometry,
        CompactionRefusedReason::TwoLevel,
        CompactionRefusedReason::ScratchHeadroom,
        CompactionRefusedReason::ScratchLocked,
        CompactionRefusedReason::ScratchRootChanged,
    ];

    /// The `reason` label value.
    pub fn name(self) -> &'static str {
        match self {
            CompactionRefusedReason::Geometry => "geometry",
            CompactionRefusedReason::TwoLevel => "two_level",
            CompactionRefusedReason::ScratchHeadroom => "scratch_headroom",
            CompactionRefusedReason::ScratchLocked => "scratch_locked",
            CompactionRefusedReason::ScratchRootChanged => "scratch_root_changed",
        }
    }

    fn counter(self) -> &'static AtomicU64 {
        match self {
            CompactionRefusedReason::Geometry => &COMPACTIONS_REFUSED_GEOMETRY,
            CompactionRefusedReason::TwoLevel => &COMPACTIONS_REFUSED_TWO_LEVEL,
            CompactionRefusedReason::ScratchHeadroom => &COMPACTIONS_REFUSED_SCRATCH_HEADROOM,
            CompactionRefusedReason::ScratchLocked => &COMPACTIONS_REFUSED_SCRATCH_LOCKED,
            CompactionRefusedReason::ScratchRootChanged => {
                &COMPACTIONS_REFUSED_SCRATCH_ROOT_CHANGED
            }
        }
    }
}

/// Counter seams for `ravel_maintain_compaction_refused_total`, one per
/// [`CompactionRefusedReason`]: compactions that ended in that reason's
/// outcome. Process-wide and monotonic.
static COMPACTIONS_REFUSED_GEOMETRY: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_REFUSED_TWO_LEVEL: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_REFUSED_SCRATCH_HEADROOM: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_REFUSED_SCRATCH_LOCKED: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_REFUSED_SCRATCH_ROOT_CHANGED: AtomicU64 = AtomicU64::new(0);

/// Compactions this process has refused for `reason` since it started.
pub fn compaction_refused_total(reason: CompactionRefusedReason) -> u64 {
    reason.counter().load(Ordering::Relaxed)
}

fn count_refusal(reason: CompactionRefusedReason) {
    reason.counter().fetch_add(1, Ordering::Relaxed);
}

/// Count and log a geometry refusal, returning its outcome.
fn refuse_geometry(
    bucket: &Bucket,
    inputs: usize,
    streams: usize,
    blocks: usize,
    records: u64,
    predicted_decoded_rows: u64,
    floor_decoded_rows: u64,
) -> CompactionOutcome {
    count_refusal(CompactionRefusedReason::Geometry);
    tracing::warn!(
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        inputs,
        streams,
        blocks,
        records,
        predicted_decoded_rows,
        max_amplification = crate::rlog::MAX_CURSOR_DECODE_AMPLIFICATION,
        floor_decoded_rows,
        "compaction refused a bucket: its cursor merge would decode more than \
         max_amplification rows per input record and more than floor_decoded_rows \
         rows in all; nothing fetched or published, the L0 inputs stay live \
         (ADR-3853 D0)"
    );
    CompactionOutcome::GeometryUnsupported {
        inputs,
        streams,
        blocks,
        records,
        predicted_decoded_rows,
    }
}

/// Where a run stopped because it could no longer publish inside
/// [`CompactorConfig::max_compaction_lifetime_ns`]: the `reason` label of
/// `ravel_maintain_compaction_deadline_abandoned_total`. Each check applies
/// the predicate publish applies (more than the lifetime elapsed since the
/// run's start), earlier, so the work after it is never paid for; the
/// after-plan estimate check applies the wall-time model instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeadlineAbandonReason {
    /// After the input records were loaded, before the claim and every
    /// catalog or block read.
    AfterPlan,
    /// After a two-level RLOG merge settled its worker counts, before level
    /// 1, when the elapsed time plus [`estimate_unit_levels_secs`] at those
    /// counts passes the lifetime. Only with admission on.
    EstimateAfterPlan,
    /// After a two-level RLOG merge's level 1, before level 2 reads a run.
    BetweenLevels,
    /// Before an RLOG output part's PUT.
    BeforePartPut,
}

impl DeadlineAbandonReason {
    pub const ALL: [DeadlineAbandonReason; 4] = [
        DeadlineAbandonReason::AfterPlan,
        DeadlineAbandonReason::EstimateAfterPlan,
        DeadlineAbandonReason::BetweenLevels,
        DeadlineAbandonReason::BeforePartPut,
    ];

    /// The `reason` label value.
    pub fn name(self) -> &'static str {
        match self {
            DeadlineAbandonReason::AfterPlan => "after_plan",
            DeadlineAbandonReason::EstimateAfterPlan => "estimate_after_plan",
            DeadlineAbandonReason::BetweenLevels => "between_levels",
            DeadlineAbandonReason::BeforePartPut => "before_part_put",
        }
    }

    /// The checkpoint name the in-merge checks unwind with, as
    /// [`MaintainError::ClaimLost`]'s `at`.
    fn checkpoint(self) -> &'static str {
        match self {
            DeadlineAbandonReason::AfterPlan => "deadline_after_plan",
            DeadlineAbandonReason::EstimateAfterPlan => "estimate_after_plan",
            DeadlineAbandonReason::BetweenLevels => "deadline_between_levels",
            DeadlineAbandonReason::BeforePartPut => "deadline_before_part_put",
        }
    }

    fn counter(self) -> &'static AtomicU64 {
        match self {
            DeadlineAbandonReason::AfterPlan => &DEADLINE_ABANDONED_AFTER_PLAN,
            DeadlineAbandonReason::EstimateAfterPlan => &DEADLINE_ABANDONED_ESTIMATE_AFTER_PLAN,
            DeadlineAbandonReason::BetweenLevels => &DEADLINE_ABANDONED_BETWEEN_LEVELS,
            DeadlineAbandonReason::BeforePartPut => &DEADLINE_ABANDONED_BEFORE_PART_PUT,
        }
    }
}

static DEADLINE_ABANDONED_AFTER_PLAN: AtomicU64 = AtomicU64::new(0);
static DEADLINE_ABANDONED_ESTIMATE_AFTER_PLAN: AtomicU64 = AtomicU64::new(0);
static DEADLINE_ABANDONED_BETWEEN_LEVELS: AtomicU64 = AtomicU64::new(0);
static DEADLINE_ABANDONED_BEFORE_PART_PUT: AtomicU64 = AtomicU64::new(0);

/// Compaction runs this process abandoned at `reason`'s deadline check since
/// it started.
pub fn compaction_deadline_abandoned_total(reason: DeadlineAbandonReason) -> u64 {
    reason.counter().load(Ordering::Relaxed)
}

/// Why admission deferred a unit to a later tick: the `reason` label of
/// `ravel_maintain_compaction_admission_deferred_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AdmissionDeferReason {
    /// The unit fits the limit at some grant, but the running units already
    /// number [`CompactorConfig::unit_concurrency`], or leave less of the
    /// merge budget than the largest-`k` grant it fits at, or one of them is
    /// a unit widened past the CPU share for its deadline.
    NoSlots,
    /// The unit's estimate passes the limit even with the whole budget and
    /// every core (`k = 1`), and other units are running; it starts alone
    /// once none is.
    Estimate,
}

impl AdmissionDeferReason {
    pub const ALL: [AdmissionDeferReason; 2] = [
        AdmissionDeferReason::NoSlots,
        AdmissionDeferReason::Estimate,
    ];

    /// The `reason` label value.
    pub fn name(self) -> &'static str {
        match self {
            AdmissionDeferReason::NoSlots => "no_slots",
            AdmissionDeferReason::Estimate => "estimate",
        }
    }

    fn counter(self) -> &'static AtomicU64 {
        match self {
            AdmissionDeferReason::NoSlots => &ADMISSION_DEFERRED_NO_SLOTS,
            AdmissionDeferReason::Estimate => &ADMISSION_DEFERRED_ESTIMATE,
        }
    }
}

static ADMISSION_DEFERRED_NO_SLOTS: AtomicU64 = AtomicU64::new(0);
static ADMISSION_DEFERRED_ESTIMATE: AtomicU64 = AtomicU64::new(0);

/// Units this process deferred to a later tick for `reason` since it started.
pub fn compaction_admission_deferred_total(reason: AdmissionDeferReason) -> u64 {
    reason.counter().load(Ordering::Relaxed)
}

static DEADLINE_WIDENED: AtomicU64 = AtomicU64::new(0);

/// Units this process admitted past their CPU share for their deadline since
/// it started (issue #3853): planned with reason `deadline_widening`, units
/// that fit at no grant on the share's cores and cannot take the scatter
/// route, on the least cores above the share at which a lone unit's estimate
/// fits the admission limit, or on the whole machine when it fits at none. A
/// unit that can take the route is held on the share (reason `share_route`)
/// whether or not a count above the share would fit, and is not counted. An
/// attempt of its bucket planned `deadline_widening` after the route refused
/// it, after the lifetime abandoned an attempt planned `share_route`, or
/// after the lifetime abandoned an attempt admitted on a route model
/// estimate, is.
pub fn compaction_deadline_widened_total() -> u64 {
    DEADLINE_WIDENED.load(Ordering::Relaxed)
}

static ADMISSION_GRANTED_UNITS: AtomicU64 = AtomicU64::new(0);
static ADMISSION_GRANTED_CEILING_BYTES: AtomicU64 = AtomicU64::new(0);
static ADMISSION_GRANTED_BYTES_HELD: AtomicU64 = AtomicU64::new(0);

/// The `k` of the last grant admission made: the unit got `1 / k` of the
/// merge budget and of the cores. 0 before the first admission.
pub fn compaction_admission_granted_units() -> u64 {
    ADMISSION_GRANTED_UNITS.load(Ordering::Relaxed)
}

/// The resident ceiling of the last grant admission made, `budget / k`
/// bytes. 0 before the first admission.
pub fn compaction_admission_granted_ceiling_bytes() -> u64 {
    ADMISSION_GRANTED_CEILING_BYTES.load(Ordering::Relaxed)
}

/// The resident ceilings the units admitted and still running hold, summed.
/// Admission keeps it at or under the merge budget.
pub fn compaction_admission_granted_bytes() -> u64 {
    ADMISSION_GRANTED_BYTES_HELD.load(Ordering::Relaxed)
}

/// Wall seconds of the two-level merge's plan per input row: 98 s for
/// 114,022,374 rows (run A, issue #3853).
pub const UNIT_MODEL_PLAN_WALL_US_PER_ROW: f64 = 0.86;
/// Level-1 CPU per input row, in core-microseconds: the midpoint of run A's
/// 24.6 (2,804 core-s for 114,022,374 rows) and run B's 31.8 (3,628 core-s).
pub const UNIT_MODEL_LEVEL1_CORE_US_PER_ROW: f64 = 28.2;
/// Level-2 CPU per input row, in core-microseconds: the midpoint of run A's
/// 27.8 (3,167 core-s) and run B's 31.8 (3,623 core-s).
pub const UNIT_MODEL_LEVEL2_CORE_US_PER_ROW: f64 = 29.8;
/// The busy cores one level worker keeps: run A's level 2 measured 0.86
/// (3,167 core-s over 926 s, 4 workers) and run B's level 1 0.96 (3,628
/// core-s over 631 s, 6 workers); about their midpoint.
pub const UNIT_MODEL_BUSY_CORES_PER_WORKER: f64 = 0.9;
/// The lower end of the band measured / predicted wall time is held to over
/// runs A to F ([`estimate_unit_wall_secs`]).
pub const UNIT_MODEL_BAND_LOW: f64 = 0.60;
/// The upper end of that band, the under-prediction admission depends on.
pub const UNIT_MODEL_BAND_HIGH: f64 = 1.45;
/// The default share of `max_compaction_lifetime` a unit's estimate may
/// reach at admission: 0.6, 2,160 s of the default hour. An estimate there
/// at the band's upper end, 1.45, measures 3,132 s, inside the hour.
pub const DEFAULT_ADMISSION_SAFETY_FRACTION: f64 = 0.6;

/// Seconds one merge level of `rows` rows takes on `workers` workers capped
/// at `core_share` cores.
fn level_secs(rows: u64, core_us_per_row: f64, workers: usize, core_share: usize) -> f64 {
    let cores =
        (workers.max(1) as f64 * UNIT_MODEL_BUSY_CORES_PER_WORKER).min(core_share.max(1) as f64);
    rows as f64 * core_us_per_row / cores / 1e6
}

/// The predicted wall seconds of a two-level RLOG merge's two levels,
/// without its plan: `rows x c1 / min(W1 x e, share) + rows x c2 /
/// min(W2 x e, share)`. See [`estimate_unit_wall_secs`].
pub fn estimate_unit_levels_secs(
    rows: u64,
    level1_workers: usize,
    level2_workers: usize,
    core_share: usize,
) -> f64 {
    level_secs(
        rows,
        UNIT_MODEL_LEVEL1_CORE_US_PER_ROW,
        level1_workers,
        core_share,
    ) + level_secs(
        rows,
        UNIT_MODEL_LEVEL2_CORE_US_PER_ROW,
        level2_workers,
        core_share,
    )
}

/// The predicted wall seconds of one two-level RLOG merge of `rows` input
/// rows run with `level1_workers` (`W1`) and `level2_workers` (`W2`) on a
/// `core_share` of the cores (issue #4927):
///
/// `rows x p + rows x c1 / min(W1 x e, share) + rows x c2 / min(W2 x e,
/// share)`, with `p` = [`UNIT_MODEL_PLAN_WALL_US_PER_ROW`], `c1` =
/// [`UNIT_MODEL_LEVEL1_CORE_US_PER_ROW`], `c2` =
/// [`UNIT_MODEL_LEVEL2_CORE_US_PER_ROW`] and `e` =
/// [`UNIT_MODEL_BUSY_CORES_PER_WORKER`].
///
/// A level's wall time is set by its worker count, and `W2` by memory: the
/// unit's resident ceiling against level 2's per-worker read side. Against
/// the issue #3853 runs (ravel-server 0.37.0, real logs data, one
/// shard-hour per unit; a worker count marked * was not reported and is
/// the value taken):
///
/// | run | node, units at once | rows | W1 | W2 | share | predicted s | measured s | measured / predicted |
/// |---|---|---|---|---|---|---|---|---|
/// | A | n2d-standard-32, 1 | 114,022,374 | 7 | 4 | 32 | 1,552 | 1,470 | 0.95 |
/// | B | n2d-standard-8, 1 | 114,022,374 | 6 | 5 | 8 | 1,449 | 1,500 | 1.04 |
/// | C | n2d-standard-32, 4 | 92,000,000 | 4 | 1 | 8 | 3,846 | 3,929 to 4,119 | 1.02 to 1.07 |
/// | D | n2d-standard-8, 4 | 117,000,000 | 2* | 2 | 2 | 3,871 | 5,100 to 5,400 | 1.32 to 1.40 |
/// | E | n2d-standard-16, 4 | 117,000,000 | 4* | 1 | 4 | 4,891 | over 5,220 | over 1.07 |
/// | F | n2d-standard-32, 2 processes | 114,000,000 to 119,000,000 | 7* | 4* | 32 | 1,552 to 1,620 | 1,038 to 1,074 | 0.64 to 0.69 |
///
/// D's W1 is at most its share; E's W1 is its share, the count that
/// predicts least; F's counts are run A's, the same whole-budget
/// derivation on the same node. The model is held to measured / predicted
/// in [`UNIT_MODEL_BAND_LOW`] to [`UNIT_MODEL_BAND_HIGH`] (0.60 to 1.45). C,
/// D and E predict past the 3,600 s lifetime; A, B and F predict under the
/// default admission limit of 2,160 s. The model has no term for units
/// contending for shared hardware threads, which is where D under-predicts.
/// Any shape outside A to F is predicted, not measured. A unit that will
/// merge in one level is priced as if it took two, an over-estimate.
///
/// The share column is what a unit was given, not what a node gives every
/// unit. On an 8-core node planned on the whole machine (`--mode maintain`,
/// or an `all` process whose ingest has been idle), a lone run D unit gets
/// all 8 cores, 1,204.5 s with its stream estimate known. Under the default
/// CPU share while ingest is active it gets 2, run D's row, 3,870.6 s, past
/// the limit, so admission widens it to 4 cores, 1,985.6 s
/// ([`decide_admission_under_plan`]).
pub fn estimate_unit_wall_secs(
    rows: u64,
    level1_workers: usize,
    level2_workers: usize,
    core_share: usize,
) -> f64 {
    rows as f64 * UNIT_MODEL_PLAN_WALL_US_PER_ROW / 1e6
        + estimate_unit_levels_secs(rows, level1_workers, level2_workers, core_share)
}

/// The scatter route's spill cost per input row, in worker-microseconds
/// (wall seconds x spill workers / rows): five route units measured 12.66
/// to 13.02, and this is the upper end rounded up to one decimal. Measured
/// with 2 workers per stage on a share of 2 of 8 cores, with 120,000 log
/// lines/s of ingest on the same node, n2d-standard-8, 2026-12-12 (issue
/// #3853 comment 7658540811).
pub const ROUTE_MODEL_SPILL_WORKER_US_PER_ROW: f64 = 13.1;
/// The scatter route's build cost per input row for a unit with no CPU
/// budget ([`CompactorConfig::rlog_unit_cpu_budget`] off, the default), in
/// worker-microseconds (wall seconds x range workers / rows): the same five
/// units measured 7.27 to 7.55, and this is the upper end rounded up to one
/// decimal, under the conditions of [`ROUTE_MODEL_SPILL_WORKER_US_PER_ROW`].
/// [`estimate_route_secs`] divides it by the range workers. A unit under
/// the budget is priced with
/// [`ROUTE_MODEL_BUDGETED_BUILD_CORE_US_PER_ROW`] instead.
pub const ROUTE_MODEL_BUILD_WORKER_US_PER_ROW: f64 = 7.6;
/// The scatter route's build cost per input row for a unit under the CPU
/// budget ([`CompactorConfig::rlog_unit_cpu_budget`] on), in
/// core-microseconds: the time the build's steps ran, summed over the
/// threads that ran them, over its rows.
/// [`estimate_budgeted_route_secs`] divides it by the share's cores. With
/// the budget off [`ROUTE_MODEL_BUILD_WORKER_US_PER_ROW`] applies and this
/// constant prices nothing.
///
/// One unit of 68,539,087 rows measured 255.8 s reading, 16.3 s ordering,
/// 153.1 s appending, 28.2 s cutting and 923.3 s encoding, which is 1,376.7
/// core-seconds and 20.09 per row, and this is that rounded up to one
/// decimal. Measured 2026-12-14 with no unit CPU budget, at 3 range workers
/// of 3 encode tasks on a share of 3 of an 8 vCPU node's cores while the
/// node ingested (issue #3853 comment 7708324800). Three changes to the
/// part encode have merged since (pull requests #5152, #5160 and #5161) and
/// are predicted, not measured, to lower the figure to about 18.0 to 19.1.
pub const ROUTE_MODEL_BUDGETED_BUILD_CORE_US_PER_ROW: f64 = 20.1;

/// The predicted wall seconds of the scatter route's spill and build, after
/// its plan, for a unit with no CPU budget
/// ([`CompactorConfig::rlog_unit_cpu_budget`] off, the default): `rows`
/// input rows on `spill_workers` and `range_workers` on a `core_share` of
/// the cores. [`estimate_budgeted_route_secs`] prices a unit under the
/// budget.
///
/// `rows x s / min(Ws, share) + rows x b / min(Wr, share)`, each divisor at
/// least 1, with `s` = [`ROUTE_MODEL_SPILL_WORKER_US_PER_ROW`] and `b` =
/// [`ROUTE_MODEL_BUILD_WORKER_US_PER_ROW`]. The constants are per worker as
/// measured (wall seconds x workers / rows), so no busy-cores factor
/// ([`UNIT_MODEL_BUSY_CORES_PER_WORKER`]) applies.
///
/// Against the five units of issue #3853 comment 7658540811 (2 spill and 2
/// range workers on a share of 2 of an n2d-standard-8's cores, 120,000 log
/// lines/s of ingest on the same node; measured is spill plus build wall
/// time, from the plan's end to the built unit):
///
/// | rows | predicted s | measured s | measured / predicted |
/// |---|---|---|---|
/// | 61,378,050 | 635.3 | 611.6 | 0.96 |
/// | 62,922,314 | 651.2 | 646.6 | 0.99 |
/// | 63,889,905 | 661.3 | 654.7 | 0.99 |
/// | 63,117,280 | 653.3 | 640.7 | 0.98 |
/// | 105,493,203 | 1,091.9 | 1,053.0 | 0.96 |
///
/// Not measured: worker counts other than 2, and a node with no ingest
/// load. Those shapes are predicted. At 3 range workers on a share of 3
/// the build term gives a build of 68,539,087 rows 173.6 s, and that
/// build, with no budget, took 263 s (issue #3853 comment 7708324800).
pub fn estimate_route_secs(
    rows: u64,
    spill_workers: usize,
    range_workers: usize,
    core_share: usize,
) -> f64 {
    let share = core_share.max(1);
    let spill = spill_workers.max(1).min(share) as f64;
    let build = range_workers.max(1).min(share) as f64;
    rows as f64 * ROUTE_MODEL_SPILL_WORKER_US_PER_ROW / spill / 1e6
        + rows as f64 * ROUTE_MODEL_BUILD_WORKER_US_PER_ROW / build / 1e6
}

/// The predicted wall seconds of the scatter route's spill and build, after
/// its plan, for a unit under the CPU budget
/// ([`CompactorConfig::rlog_unit_cpu_budget`] on): `rows` input rows on
/// `spill_workers` on a `core_share` of the cores. [`estimate_route_secs`]
/// prices a unit with no budget.
///
/// `rows x s / min(Ws, share) + rows x b / share`, each divisor at least 1,
/// with `s` = [`ROUTE_MODEL_SPILL_WORKER_US_PER_ROW`] and `b` =
/// [`ROUTE_MODEL_BUDGETED_BUILD_CORE_US_PER_ROW`]. The spill constant is
/// per worker as measured (wall seconds x workers / rows) and the build
/// constant is per core, so no busy-cores factor
/// ([`UNIT_MODEL_BUSY_CORES_PER_WORKER`]) applies to either.
///
/// The build term is the build's whole CPU cost over the share's cores,
/// which is what a build held to its share takes when it keeps them busy.
/// It counts no core above the share: the idle cores of
/// [`CompactorConfig::rlog_unit_cpu_idle_cores`] are not reserved for the
/// unit. The range worker count does not enter it.
///
/// No build under the budget has been measured against the term. Every
/// measurement below is of a build with no budget, which runs more steps at
/// once than its share has cores, so each measured shorter than this
/// estimate. The measured unit, 68,539,087 rows at a share of 3: the build
/// term gives 459.2 s and the build took 263 s, 0.57 of it. The five units
/// of [`estimate_route_secs`]'s table, at 2 spill workers on a share of 2,
/// spill plus build:
///
/// | rows | predicted s | measured s, no budget | measured / predicted |
/// |---|---|---|---|
/// | 61,378,050 | 1,018.9 | 611.6 | 0.60 |
/// | 62,922,314 | 1,044.5 | 646.6 | 0.62 |
/// | 63,889,905 | 1,060.6 | 654.7 | 0.62 |
/// | 63,117,280 | 1,047.7 | 640.7 | 0.61 |
/// | 105,493,203 | 1,751.2 | 1,053.0 | 0.60 |
///
/// Not measured: a build under the budget, spill worker counts other than
/// 2, and a node with no ingest load. Those shapes are predicted.
pub fn estimate_budgeted_route_secs(rows: u64, spill_workers: usize, core_share: usize) -> f64 {
    let share = core_share.max(1);
    let spill = spill_workers.max(1).min(share) as f64;
    rows as f64 * ROUTE_MODEL_SPILL_WORKER_US_PER_ROW / spill / 1e6
        + rows as f64 * ROUTE_MODEL_BUDGETED_BUILD_CORE_US_PER_ROW / share as f64 / 1e6
}

/// Per-process pacing of compaction units (issue #4927): the clock the
/// in-merge deadline checks read, and, when on, the admission rule. One
/// instance is shared, through an `Arc` on [`CompactorConfig::unit_pacing`],
/// by every unit the process runs, so admission sees all of them.
///
/// The clock must be the one the runs are driven with: the deadline is
/// measured from the run's start on that clock.
pub struct UnitPacing {
    clock: Arc<dyn Clock>,
    admission: Option<UnitAdmission>,
    cpu_share: Option<crate::cpu_share::CpuSharePolicy>,
}

impl std::fmt::Debug for UnitPacing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitPacing")
            .field("admission", &self.admission)
            .field("cpu_share", &self.cpu_share)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct UnitAdmission {
    safety_fraction: f64,
    cores: Option<usize>,
    running: Mutex<RunningUnits>,
    learned: Mutex<std::collections::VecDeque<LearnedUnit>>,
    /// The commit records units held when they were deferred, for each one's
    /// next attempt.
    kept: Mutex<KeptRecords>,
}

#[derive(Debug, Default)]
struct RunningUnits {
    next_id: u64,
    units: Vec<RunningUnit>,
}

#[derive(Debug, Clone, Copy)]
pub struct RunningUnit {
    id: u64,
    grant: UnitGrant,
    /// A unit admitted past its CPU share for its deadline, or held on the
    /// share for the scatter route ([`DeadlineWidening`]): no other unit is
    /// admitted while it runs.
    exclusive: bool,
}

/// What a run of a bucket measured that admission prices a later attempt of
/// the same bucket with: the two-level merge's [`crate::rlog::Level1Shape`],
/// known after its plan, and its largest stream estimate, known after level
/// 1.
#[derive(Debug, Clone)]
struct LearnedUnit {
    bucket: Bucket,
    shape: Option<crate::rlog::Level1Shape>,
    stream_estimate: Option<u64>,
    /// The inputs of an attempt admission deferred, until a later attempt
    /// reads the bucket again.
    deferred: Option<UnitInputs>,
    /// The scatter route refused an attempt of the bucket, so a later attempt
    /// is priced as a unit that cannot take it ([`note_route_refused`]).
    route_refused: bool,
    /// The lifetime abandoned an attempt of the bucket planned with reason
    /// `share_route`, so a later attempt is priced as a unit that cannot take
    /// the route ([`note_lifetime_abandon`]).
    share_route_abandoned: bool,
    /// The lifetime abandoned an attempt of the bucket admitted on a route
    /// model estimate and not planned `share_route`, so a later attempt is
    /// priced as a unit that cannot take the route
    /// ([`note_lifetime_abandon`]).
    route_priced_abandoned: bool,
}

/// The buckets [`UnitAdmission::learned`] remembers; the oldest is dropped
/// past it.
const LEARNED_UNITS_CAP: usize = 256;

impl UnitPacing {
    /// Deadline checks only: every unit is admitted as before.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        UnitPacing {
            clock,
            admission: None,
            cpu_share: None,
        }
    }

    /// Hold the process's units to `policy`'s CPU share while it ingests
    /// (issue #3853). Without one, every unit is planned on the whole
    /// machine, as `--mode maintain` is.
    pub fn with_cpu_share(mut self, policy: crate::cpu_share::CpuSharePolicy) -> Self {
        self.cpu_share = Some(policy);
        self
    }

    /// The CPU share policy, when one is installed.
    pub fn cpu_share(&self) -> Option<&crate::cpu_share::CpuSharePolicy> {
        self.cpu_share.as_ref()
    }

    /// The usable cores a unit is planned on: admission's override when set,
    /// else the host's available parallelism.
    pub fn usable_cores(&self) -> usize {
        self.admission
            .as_ref()
            .and_then(|a| a.cores)
            .unwrap_or_else(host_parallelism)
            .max(1)
    }

    /// The CPU plan of a unit planned now (issue #3853): the share's cores
    /// while the process ingests, the whole machine once ingest has been
    /// idle for the policy's period or with no policy.
    pub fn plan_unit_cpu(&self) -> crate::cpu_share::UnitCpuPlan {
        crate::cpu_share::plan_unit_cpu(self.cpu_share.as_ref(), self.usable_cores())
    }

    /// How many maintenance units a supervisor starting a fan-out now may run
    /// at once, with `configured` its configured unit concurrency: at most
    /// the share's cores under a limited plan (issue #3853), else
    /// `configured`. Returned with the plan it was taken from.
    pub fn unit_fan_out(&self, configured: usize) -> (usize, crate::cpu_share::UnitCpuPlan) {
        let plan = self.plan_unit_cpu();
        (plan.bound_units(configured), plan)
    }

    /// Turn admission on. A unit is admitted at the largest `k` up to
    /// [`CompactorConfig::unit_concurrency`] whose grant (`1 / k` of the
    /// merge budget and of the cores) keeps its estimate ([`unit_estimate`])
    /// at or under `safety_fraction` of the lifetime and fits in the budget
    /// the running units leave; otherwise it is deferred to a later tick.
    /// The estimate is the two-level model ([`estimate_unit_wall_secs`]),
    /// except at a `k = 1` grant of a unit that can take the scatter route
    /// under a limited share plan, which the route model prices
    /// ([`decide_admission_under_plan`]). `cores` overrides the usable
    /// cores, which default to the host's available parallelism.
    pub fn with_admission(mut self, safety_fraction: f64, cores: Option<usize>) -> Self {
        self.admission = Some(UnitAdmission {
            safety_fraction,
            cores,
            running: Mutex::new(RunningUnits::default()),
            learned: Mutex::new(std::collections::VecDeque::new()),
            kept: Mutex::new(KeptRecords::default()),
        });
        self
    }

    /// The clock the deadline checks read.
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Whether admission is on.
    pub fn admission_enabled(&self) -> bool {
        self.admission.is_some()
    }

    /// The share of the lifetime an admitted estimate may reach, when
    /// admission is on.
    pub fn admission_safety_fraction(&self) -> Option<f64> {
        self.admission.as_ref().map(|a| a.safety_fraction)
    }

    /// RLOG units running under admission now.
    pub fn admitted_units(&self) -> usize {
        self.admission
            .as_ref()
            .map_or(0, |a| lock_running(&a.running).units.len())
    }

    /// Whether admission recorded a scatter route refusal for `bucket`.
    #[cfg(test)]
    pub(crate) fn route_refused(&self, bucket: &Bucket) -> bool {
        self.admission
            .as_ref()
            .and_then(|a| learned_unit(a, bucket))
            .is_some_and(|l| l.route_refused)
    }

    /// Whether admission recorded a lifetime abandon of a `share_route`
    /// attempt of `bucket`.
    #[cfg(test)]
    pub(crate) fn share_route_abandoned(&self, bucket: &Bucket) -> bool {
        self.admission
            .as_ref()
            .and_then(|a| learned_unit(a, bucket))
            .is_some_and(|l| l.share_route_abandoned)
    }

    /// Whether admission recorded a lifetime abandon of a route-priced
    /// attempt of `bucket`.
    #[cfg(test)]
    pub(crate) fn route_priced_abandoned(&self, bucket: &Bucket) -> bool {
        self.admission
            .as_ref()
            .and_then(|a| learned_unit(a, bucket))
            .is_some_and(|l| l.route_priced_abandoned)
    }

    /// The resident ceiling of each RLOG unit running under admission now.
    pub fn granted_ceilings(&self) -> Vec<u64> {
        self.admission.as_ref().map_or_else(Vec::new, |a| {
            lock_running(&a.running)
                .units
                .iter()
                .map(|u| u.grant.ceiling)
                .collect()
        })
    }
}

fn host_parallelism() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

fn lock_running(running: &Mutex<RunningUnits>) -> MutexGuard<'_, RunningUnits> {
    running.lock().unwrap_or_else(PoisonError::into_inner)
}

fn lock_learned(
    learned: &Mutex<std::collections::VecDeque<LearnedUnit>>,
) -> MutexGuard<'_, std::collections::VecDeque<LearnedUnit>> {
    learned.lock().unwrap_or_else(PoisonError::into_inner)
}

fn lock_kept(kept: &Mutex<KeptRecords>) -> MutexGuard<'_, KeptRecords> {
    kept.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The commit records a deferred attempt of `bucket` kept, out of the keep,
/// when that attempt's planning keys were exactly `planning_keys`. `None`
/// leaves nothing of the bucket in the keep, and the caller reads the store.
fn take_kept_records(
    config: &CompactorConfig,
    bucket: &Bucket,
    planning_keys: &[String],
) -> Option<Vec<crate::read::InputRecord>> {
    let (_, admission) = unit_admission(config, bucket)?;
    lock_kept(&admission.kept).take(bucket, planning_keys)
}

/// Update `bucket`'s [`LearnedUnit`] with `update`, adding it when absent.
fn learn(admission: &UnitAdmission, bucket: &Bucket, update: impl FnOnce(&mut LearnedUnit)) {
    let mut learned = lock_learned(&admission.learned);
    if let Some(entry) = learned.iter_mut().find(|l| l.bucket == *bucket) {
        update(entry);
        return;
    }
    let mut entry = LearnedUnit {
        bucket: *bucket,
        shape: None,
        stream_estimate: None,
        deferred: None,
        route_refused: false,
        share_route_abandoned: false,
        route_priced_abandoned: false,
    };
    update(&mut entry);
    if learned.len() >= LEARNED_UNITS_CAP {
        learned.pop_front();
    }
    learned.push_back(entry);
}

fn learned_unit(admission: &UnitAdmission, bucket: &Bucket) -> Option<LearnedUnit> {
    lock_learned(&admission.learned)
        .iter()
        .find(|l| l.bucket == *bucket)
        .cloned()
}

/// The pacing's admission and the run's deadline, when both are installed.
fn run_admission(config: &CompactorConfig) -> Option<(&UnitAdmission, &RunDeadline)> {
    let deadline = config.run_deadline.as_ref()?;
    let admission = config.unit_pacing.as_ref()?.admission.as_ref()?;
    Some((admission, deadline))
}

/// Record the largest level-2 stream estimate a two-level merge measured
/// after level 1, for admission of a later attempt of the same bucket.
pub(crate) fn note_stream_estimate(config: &CompactorConfig, stream_estimate: u64) {
    if let Some((admission, deadline)) = run_admission(config) {
        learn(admission, &deadline.bucket, |l| {
            l.stream_estimate = Some(stream_estimate);
        });
    }
}

/// Record that the scatter route refused this run's unit, for admission of a
/// later attempt of the same bucket (issue #3853). Every refusal is recorded,
/// since each sends the whole unit to the merge it runs without the route, the
/// two-level or the single-level one, on the cores admission planned for the
/// route.
pub(crate) fn note_route_refused(config: &CompactorConfig) {
    if let Some((admission, deadline)) = run_admission(config) {
        learn(admission, &deadline.bucket, |l| l.route_refused = true);
    }
}

/// Record that the lifetime abandoned this run, for admission of a later
/// attempt of the same bucket (issue #3853). A run planned with reason
/// `share_route` records `share_route_abandoned`: held alone on the share's
/// cores, the unit did not finish. Any other run admitted on a route model
/// estimate ([`RunDeadline::route_priced`]) records `route_priced_abandoned`:
/// the unit fit the admission limit by the route model and did not finish.
/// Any other run records nothing. Either record prices the bucket's later
/// attempts as a unit that cannot take the route.
pub(crate) fn note_lifetime_abandon(config: &CompactorConfig) {
    let share_route = config
        .unit_cpu
        .is_some_and(|cpu| cpu.reason == crate::cpu_share::CpuShareReason::ShareRoute);
    let Some((admission, deadline)) = run_admission(config) else {
        return;
    };
    if share_route {
        learn(admission, &deadline.bucket, |l| {
            l.share_route_abandoned = true;
        });
    } else if deadline.route_priced {
        learn(admission, &deadline.bucket, |l| {
            l.route_priced_abandoned = true;
        });
    }
}

/// Whether this is the run's first abandon ([`RunDeadline::first_abandon`]),
/// which [`note_lifetime_abandon`] records.
fn first_run_abandon(config: &CompactorConfig, deadline: &RunDeadline) -> bool {
    let first = deadline.first_abandon();
    if first {
        note_lifetime_abandon(config);
    }
    first
}

/// The after-plan estimate check of a two-level RLOG merge (issue #4927),
/// with admission on: once the merge has settled `level1_workers` and its
/// predicted `level2_workers` on `core_share` cores, and before level 1
/// reads a block, the elapsed time plus [`estimate_unit_levels_secs`] over
/// `rows` is compared against the lifetime. Past it, the run stops with the
/// same abandoned outcome a deadline check gives and counts
/// `estimate_after_plan`. `shape`, the shape the merge derived its counts
/// from, is kept for admission of a later attempt; with a stream estimate a
/// previous attempt measured, `W2` is lowered to what level 2 would
/// re-derive from it.
pub(crate) fn check_unit_estimate_after_plan(
    config: &CompactorConfig,
    shape: Option<crate::rlog::Level1Shape>,
    rows: u64,
    level1_workers: usize,
    level2_workers: usize,
    core_share: usize,
) -> Result<()> {
    let Some((admission, deadline)) = run_admission(config) else {
        return Ok(());
    };
    let mut stream_estimate = None;
    learn(admission, &deadline.bucket, |l| {
        if shape.is_some() {
            l.shape.clone_from(&shape);
        }
        stream_estimate = l.stream_estimate;
    });
    let level2_workers = match (&shape, stream_estimate, config.level2_workers) {
        (Some(shape), Some(estimate), None) => crate::rlog::level2_workers_for_stream_estimate(
            shape,
            level1_workers,
            core_share,
            Some(estimate),
            level2_workers,
        ),
        _ => level2_workers,
    };
    let estimate = finish_estimate(
        deadline,
        estimate_unit_levels_secs(rows, level1_workers, level2_workers, core_share),
    );
    if !estimate.past_lifetime() {
        return Ok(());
    }
    let FinishEstimate {
        elapsed_ns,
        remaining_secs,
        ..
    } = estimate;
    let reason = DeadlineAbandonReason::EstimateAfterPlan;
    if !first_run_abandon(config, deadline) {
        return Err(MaintainError::ClaimLost {
            at: reason.checkpoint(),
        });
    }
    reason.counter().fetch_add(1, Ordering::Relaxed);
    tracing::warn!(
        signal = ?deadline.bucket.signal,
        shard = deadline.bucket.shard,
        ingest_hour_bucket = deadline.bucket.ingest_hour_bucket,
        reason = reason.name(),
        rows,
        level1_workers,
        level2_workers,
        core_share,
        elapsed_ns,
        remaining_secs,
        max_compaction_lifetime_ns = deadline.lifetime_ns,
        "compaction abandoned after its plan: at the worker counts the merge \
         settled, its estimated wall time passes max_compaction_lifetime; \
         nothing merged, the L0 inputs stay live and the bucket is retried on \
         a later tick"
    );
    Err(MaintainError::ClaimLost {
        at: reason.checkpoint(),
    })
}

/// A unit's elapsed time and its estimated remaining time against its
/// lifetime ([`finish_estimate`]).
#[derive(Debug, Clone, Copy)]
struct FinishEstimate {
    elapsed_ns: i64,
    remaining_secs: f64,
    lifetime_ns: i64,
}

impl FinishEstimate {
    fn finish_secs(&self) -> f64 {
        self.elapsed_ns as f64 / 1e9 + self.remaining_secs
    }

    fn past_lifetime(&self) -> bool {
        self.finish_secs() > self.lifetime_ns as f64 / 1e9
    }
}

/// The elapsed time of `deadline`'s run plus `remaining_secs`, the
/// estimate of what the run has left.
fn finish_estimate(deadline: &RunDeadline, remaining_secs: f64) -> FinishEstimate {
    let elapsed_ns = deadline.clock.now_ns().saturating_sub(deadline.start_ns);
    FinishEstimate {
        elapsed_ns,
        remaining_secs,
        lifetime_ns: deadline.lifetime_ns,
    }
}

/// An estimated finish past the run's lifetime, in whole milliseconds since
/// the run started ([`route_estimate_past_lifetime`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EstimatePastLifetime {
    pub(crate) finish_ms: u64,
    pub(crate) lifetime_ms: u64,
}

/// The scatter route's after-plan estimate: the run's elapsed time plus the
/// route model's seconds, against the run's lifetime. With
/// [`CompactorConfig::rlog_unit_cpu_budget`] off the model is
/// [`estimate_route_secs`] at `spill_workers` and `range_workers` on
/// `core_share` cores; with it on, [`estimate_budgeted_route_secs`] at
/// `spill_workers` on `core_share` cores. `Some` when, with
/// admission on, the estimated finish passes the lifetime. Unlike
/// [`check_unit_estimate_after_plan`] it records no abandon on the run's
/// [`RunDeadline`], counts nothing, logs nothing and keeps no shape, so a
/// caller that declines the unit on it leaves the run's first abandon to a
/// later check.
pub(crate) fn route_estimate_past_lifetime(
    config: &CompactorConfig,
    rows: u64,
    spill_workers: usize,
    range_workers: usize,
    core_share: usize,
) -> Option<EstimatePastLifetime> {
    let (_, deadline) = run_admission(config)?;
    let route_secs = route_model_secs(config, rows, spill_workers, range_workers, core_share);
    let estimate = finish_estimate(deadline, route_secs);
    estimate.past_lifetime().then(|| EstimatePastLifetime {
        finish_ms: (estimate.finish_secs() * 1e3).ceil() as u64,
        lifetime_ms: u64::try_from(estimate.lifetime_ns / 1_000_000).unwrap_or(0),
    })
}

/// The route model's seconds for the scatter route's spill and build:
/// [`estimate_budgeted_route_secs`] at `spill_workers` on `core_share` cores
/// with [`CompactorConfig::rlog_unit_cpu_budget`] on, else
/// [`estimate_route_secs`] at `spill_workers` and `range_workers`.
fn route_model_secs(
    config: &CompactorConfig,
    rows: u64,
    spill_workers: usize,
    range_workers: usize,
    core_share: usize,
) -> f64 {
    if config.rlog_unit_cpu_budget {
        estimate_budgeted_route_secs(rows, spill_workers, core_share)
    } else {
        estimate_route_secs(rows, spill_workers, range_workers, core_share)
    }
}

/// The deadline a run's in-merge checks compare against; set per run on the
/// run's config clone, like [`CompactorConfig::claim_guard`]. Callers leave
/// [`CompactorConfig::run_deadline`] `None`.
#[derive(Clone)]
pub struct RunDeadline {
    clock: Arc<dyn Clock>,
    start_ns: i64,
    lifetime_ns: i64,
    bucket: Bucket,
    /// Set by the first check that abandons the run, shared by every clone
    /// the run's workers hold: the unit counts and logs one abandon however
    /// many of its workers reach a check past the deadline.
    abandoned: Arc<std::sync::atomic::AtomicBool>,
    /// Admission admitted the run on a route model estimate
    /// ([`EstimateModel::Route`]); [`note_lifetime_abandon`] reads it.
    route_priced: bool,
}

impl RunDeadline {
    /// Whether this is the run's first abandon; every later call is not.
    fn first_abandon(&self) -> bool {
        !self.abandoned.swap(true, Ordering::AcqRel)
    }
}

impl std::fmt::Debug for RunDeadline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunDeadline")
            .field("start_ns", &self.start_ns)
            .field("lifetime_ns", &self.lifetime_ns)
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

/// Whether more than the lifetime has elapsed since `start_ns`: exactly the
/// predicate [`crate::publish`] abandons on.
fn past_deadline(now_ns: i64, start_ns: i64, lifetime_ns: i64) -> bool {
    now_ns.saturating_sub(start_ns) > lifetime_ns
}

fn count_deadline_abandon(
    reason: DeadlineAbandonReason,
    elapsed_ns: i64,
    lifetime_ns: i64,
    bucket: &Bucket,
) {
    reason.counter().fetch_add(1, Ordering::Relaxed);
    tracing::warn!(
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        reason = reason.name(),
        elapsed_ns,
        max_compaction_lifetime_ns = lifetime_ns,
        "compaction abandoned: the run can no longer publish inside \
         max_compaction_lifetime; nothing further read or written, the L0 \
         inputs stay live and the bucket is retried on a later tick"
    );
}

/// The in-merge deadline check: `Err(ClaimLost)` with the stage's checkpoint
/// name once the run's lifetime has elapsed, which unwinds to the same
/// abandoned outcome a lost claim does. A no-op on a config with no
/// [`CompactorConfig::run_deadline`].
pub(crate) fn check_run_deadline(
    config: &CompactorConfig,
    reason: DeadlineAbandonReason,
) -> Result<()> {
    let Some(deadline) = config.run_deadline.as_ref() else {
        return Ok(());
    };
    let now_ns = deadline.clock.now_ns();
    if !past_deadline(now_ns, deadline.start_ns, deadline.lifetime_ns) {
        return Ok(());
    }
    if first_run_abandon(config, deadline) {
        count_deadline_abandon(
            reason,
            now_ns.saturating_sub(deadline.start_ns),
            deadline.lifetime_ns,
            &deadline.bucket,
        );
    }
    Err(MaintainError::ClaimLost {
        at: reason.checkpoint(),
    })
}

/// What admission gives one unit: `1 / units` of the merge budget as its
/// resident ceiling and of the cores as its share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitGrant {
    /// `k`: the unit runs as if `k` units shared the process.
    pub units: usize,
    /// `budget / k`.
    pub ceiling: u64,
    /// `cores / k`, at least 1.
    pub core_share: usize,
}

/// Run an admitted unit on its grant: the `k` admission granted, not the
/// configured maximum, sets its resident ceiling and core share.
fn apply_grant(run_config: &mut CompactorConfig, grant: &UnitGrant) {
    run_config.unit_concurrency = grant.units;
    run_config.merge_resident_ceiling_bytes = Some(grant.ceiling);
}

fn grant_for(budget: u64, cores: usize, units: usize) -> UnitGrant {
    let units = units.max(1);
    UnitGrant {
        units,
        ceiling: budget / units as u64,
        core_share: (cores / units).max(1),
    }
}

/// The model that priced a [`UnitEstimate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EstimateModel {
    /// The two-level merge model, [`estimate_unit_wall_secs`].
    TwoLevel,
    /// The scatter route model, [`route_unit_estimate`].
    Route,
}

impl EstimateModel {
    /// The label log lines carry.
    pub fn label(self) -> &'static str {
        match self {
            EstimateModel::TwoLevel => "two_level",
            EstimateModel::Route => "route",
        }
    }
}

/// One unit's estimate under one grant, with the model and the worker counts
/// it priced: level workers for [`EstimateModel::TwoLevel`] and zero route
/// workers, spill and range workers for [`EstimateModel::Route`] and zero
/// level workers.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct UnitEstimate {
    pub secs: f64,
    pub model: EstimateModel,
    pub level1_workers: usize,
    pub level2_workers: usize,
    pub spill_workers: usize,
    pub range_workers: usize,
}

/// A unit planned under its CPU share that fits the admission limit at no
/// grant on the share's cores (issue #3853). It runs alone on `cores`: the
/// share's cores when it can take the scatter route (`route`); else the
/// least count above the share at which a lone unit fits, or the usable
/// cores when it fits at none. `fits` is whether some count above the share
/// fits, for a unit held on the share too.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DeadlineWidening {
    share_cores: usize,
    share_secs: f64,
    cores: usize,
    fits: bool,
    route: bool,
}

impl DeadlineWidening {
    /// The plan the unit runs on, from the plan it was priced under.
    pub fn plan(&self, cpu: &crate::cpu_share::UnitCpuPlan) -> crate::cpu_share::UnitCpuPlan {
        if self.route {
            cpu.share_route()
        } else {
            cpu.deadline_widened(self.cores)
        }
    }
}

/// What admission decided for one unit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AdmissionDecision {
    /// Run now under `grant`. `forced` is a unit that fits at no grant but
    /// runs because nothing else does. `widened` is set for a unit planned
    /// past its CPU share ([`decide_admission_under_plan`]).
    Admit {
        grant: UnitGrant,
        estimate: UnitEstimate,
        forced: bool,
        widened: Option<DeadlineWidening>,
    },
    Defer {
        reason: AdmissionDeferReason,
        estimate_secs: f64,
    },
}

/// The admission rule, over the units already running: of `k` from
/// `max_units` down to 1, the first whose grant keeps `estimate` at or under
/// `limit_secs` is the one the unit fits at; it is admitted when that grant's
/// ceiling fits in the budget the running units leave and fewer than
/// `max_units` run, and deferred otherwise. A unit that fits at no `k` runs
/// alone at `k = 1`. A running unit keeps the grant it was admitted with, so
/// the granted ceilings never sum past `budget`. While an exclusive unit
/// runs, every unit is deferred with `no_slots`.
fn decide_admission(
    running: &[RunningUnit],
    max_units: usize,
    cores: usize,
    budget: u64,
    limit_secs: f64,
    estimate: impl Fn(&UnitGrant) -> UnitEstimate,
) -> AdmissionDecision {
    let max_units = max_units.max(1);
    let held = running
        .iter()
        .fold(0u64, |a, u| a.saturating_add(u.grant.ceiling));
    let left = budget.saturating_sub(held);
    if running.len() >= max_units || running.iter().any(|u| u.exclusive) {
        return AdmissionDecision::Defer {
            reason: AdmissionDeferReason::NoSlots,
            estimate_secs: estimate(&grant_for(budget, cores, max_units)).secs,
        };
    }
    for units in (1..=max_units).rev() {
        let grant = grant_for(budget, cores, units);
        let unit = estimate(&grant);
        if unit.secs <= limit_secs {
            if grant.ceiling <= left {
                return AdmissionDecision::Admit {
                    grant,
                    estimate: unit,
                    forced: false,
                    widened: None,
                };
            }
            return AdmissionDecision::Defer {
                reason: AdmissionDeferReason::NoSlots,
                estimate_secs: unit.secs,
            };
        }
    }
    let grant = grant_for(budget, cores, 1);
    let unit = estimate(&grant);
    if running.is_empty() {
        return AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced: true,
            widened: None,
        };
    }
    AdmissionDecision::Defer {
        reason: AdmissionDeferReason::Estimate,
        estimate_secs: unit.secs,
    }
}

/// [`decide_admission`] on `cpu`'s cores, with deadline widening (issue
/// #3853): a unit planned under the share (reason `share`, below the usable
/// cores) that fits at no grant on the share's cores while nothing else runs
/// is decided by `route`. When `route` says it can take the scatter route, it
/// is force-admitted alone on the share's cores at `k = 1`, whether or not a
/// count above the share would fit; the merge calls the route when the unit's
/// geometry sends it to the two-level merge, or when
/// [`CompactorConfig::rlog_scatter_min_unit_rows`] widens the route to it, and
/// the route's own checks decide whether the route builds it. When it cannot,
/// it is admitted alone at `k = 1` on the least core count above the share, up
/// to the usable cores, at which its estimate fits `limit_secs`, or
/// force-admitted on the usable cores when it fits at none, as with no share.
/// The upward search runs in both cases: the widening's `fits` says whether
/// some count above the share fits. [`decide_unit`] passes `route` false for a
/// bucket with a route refusal, a `share_route` lifetime abandon or a lifetime
/// abandon of a route-priced run recorded. A unit planned on the whole
/// machine, or one that fits at some grant on the share's cores, is decided
/// exactly as [`decide_admission`] decides it.
///
/// `estimate` prices a grant; its flag is [`unit_estimate`]'s `route_model`,
/// which this function sets to `route` under a limited share plan (reason
/// `share`, below the usable cores) and to false under any other plan. So
/// under a limited share plan the `k = 1` grants of a unit that can take the
/// route, on the share's cores and in the upward search, are priced by the
/// route model; every other grant, and every grant of a whole-machine plan,
/// by the two-level model. The search over `k` is the same either way.
pub fn decide_admission_under_plan(
    running: &[RunningUnit],
    max_units: usize,
    cpu: &crate::cpu_share::UnitCpuPlan,
    budget: u64,
    limit_secs: f64,
    route: bool,
    estimate: impl Fn(&UnitGrant, bool) -> UnitEstimate,
) -> AdmissionDecision {
    let share_plan = cpu.reason == crate::cpu_share::CpuShareReason::Share && cpu.limited();
    let route_model = route && share_plan;
    let estimate = |grant: &UnitGrant| estimate(grant, route_model);
    let decision = decide_admission(running, max_units, cpu.cores, budget, limit_secs, estimate);
    let AdmissionDecision::Admit {
        grant: share_grant,
        estimate: at_share,
        forced: true,
        ..
    } = decision
    else {
        return decision;
    };
    if !share_plan {
        return decision;
    }
    let widening = |cores: usize, fits: bool, route: bool| {
        Some(DeadlineWidening {
            share_cores: cpu.cores,
            share_secs: at_share.secs,
            cores,
            fits,
            route,
        })
    };
    let fits_above = (cpu.cores + 1..=cpu.usable_cores).find_map(|cores| {
        let grant = grant_for(budget, cores, 1);
        let unit = estimate(&grant);
        (unit.secs <= limit_secs).then_some((cores, grant, unit))
    });
    if route {
        return AdmissionDecision::Admit {
            grant: share_grant,
            estimate: at_share,
            forced: true,
            widened: widening(cpu.cores, fits_above.is_some(), true),
        };
    }
    if let Some((cores, grant, unit)) = fits_above {
        return AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced: false,
            widened: widening(cores, true, false),
        };
    }
    let grant = grant_for(budget, cpu.usable_cores, 1);
    AdmissionDecision::Admit {
        grant,
        estimate: estimate(&grant),
        forced: true,
        widened: widening(cpu.usable_cores, false, false),
    }
}

/// One unit's estimate under `grant`. With `route_model` true and a one-unit
/// grant (`grant.units` 1) that the route's sizing accepts for `shape`'s
/// largest input (`shape.per_input`), the route model's
/// ([`route_unit_estimate`]). Otherwise the worker counts the two-level
/// merge would derive for `shape` there
/// ([`crate::rlog::predicted_level_workers`]), priced by
/// [`estimate_unit_wall_secs`].
pub fn unit_estimate(
    config: &CompactorConfig,
    shape: &crate::rlog::Level1Shape,
    stream_estimate: Option<u64>,
    rows: u64,
    grant: &UnitGrant,
    route_model: bool,
) -> UnitEstimate {
    if route_model
        && grant.units == 1
        && let Some(route) = route_unit_estimate(config, shape.per_input, rows, grant)
    {
        return UnitEstimate {
            secs: route.secs,
            model: EstimateModel::Route,
            level1_workers: 0,
            level2_workers: 0,
            spill_workers: route.spill_workers,
            range_workers: route.range_workers,
        };
    }
    let (level1_workers, level2_workers) = crate::rlog::predicted_level_workers(
        shape,
        grant.ceiling,
        grant.core_share,
        stream_estimate,
        config.level1_workers,
        config.level2_workers,
    );
    UnitEstimate {
        secs: estimate_unit_wall_secs(rows, level1_workers, level2_workers, grant.core_share),
        model: EstimateModel::TwoLevel,
        level1_workers,
        level2_workers,
        spill_workers: 0,
        range_workers: 0,
    }
}

/// One unit's scatter route estimate under one grant, with the worker
/// counts it priced ([`route_unit_estimate`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RouteUnitEstimate {
    pub secs: f64,
    pub spill_workers: usize,
    pub range_workers: usize,
}

/// The predicted wall seconds of the scatter route's spill and build, after
/// its plan, for a unit of `rows` input rows under `grant`: the spill and
/// range workers the route would size at the grant's ceiling and core share
/// ([`crate::rlog::predicted_route_workers`]), priced at the grant's core
/// share by the route model the route's own lifetime check uses
/// ([`route_estimate_past_lifetime`]: [`estimate_route_secs`], or
/// [`estimate_budgeted_route_secs`] under
/// [`CompactorConfig::rlog_unit_cpu_budget`]). `None` when the route's
/// sizing refuses the unit at that grant. It reads no clock and no pacing or
/// learned state.
///
/// Admission passes the `per_input` of the shape it prices as
/// `largest_input`: the listing's largest stored size for a shape from the
/// listing ([`crate::rlog::listing_level1_shape`]), which is below the
/// decoded group price the route sizes its spill on, so the spill workers
/// here are at or above the route's own (but for a unit on the low-priority
/// pool, whose spill can run more workers than are priced here, which the
/// route model prices at the same seconds) and the seconds at or below; and
/// the decoded per-input cost for a shape an earlier two-level attempt of
/// the bucket learned.
///
/// [`unit_estimate`] calls it with its `route_model` flag true for a
/// one-unit grant. [`decide_admission_under_plan`] sets that flag for a unit
/// that can take the route under a limited share plan, so admission
/// ([`decide_unit`]) prices such a unit's `k = 1` grants with this model and
/// its other grants with the two-level model.
///
/// Measured on a 3-core share only. With no CPU budget, three ramp-hour
/// units took 0.912 to 0.924 of this estimate as plan-to-built wall, inside
/// the band of 0.85 to 1.00 that
/// `route_estimate_prices_the_ramp_hour_share_route_unit` holds it to, and
/// one full-hour unit of 131,860,760 rows took 0.917. One full-hour unit
/// under the CPU budget took 0.64 of the budgeted estimate. The model
/// under-predicts units that ran on more than 3 cores: four units on 4
/// cores took 1.20 to 1.24 of it and one on 8 cores 2.11 (ADR-3853, route
/// price amendment).
pub fn route_unit_estimate(
    config: &CompactorConfig,
    largest_input: u64,
    rows: u64,
    grant: &UnitGrant,
) -> Option<RouteUnitEstimate> {
    let (spill_workers, range_workers) = crate::rlog::predicted_route_workers(
        config,
        grant.ceiling,
        grant.core_share,
        largest_input,
    )?;
    Some(RouteUnitEstimate {
        secs: route_model_secs(config, rows, spill_workers, range_workers, grant.core_share),
        spill_workers,
        range_workers,
    })
}

/// A unit's place among the running units; released on drop, so an error
/// return, a panic or a dropped future frees its grant.
struct AdmissionTicket {
    pacing: Arc<UnitPacing>,
    id: u64,
}

impl Drop for AdmissionTicket {
    fn drop(&mut self) {
        if let Some(admission) = self.pacing.admission.as_ref() {
            let mut running = lock_running(&admission.running);
            if let Some(at) = running.units.iter().position(|u| u.id == self.id) {
                let unit = running.units.swap_remove(at);
                ADMISSION_GRANTED_BYTES_HELD.fetch_sub(unit.grant.ceiling, Ordering::Relaxed);
            }
        }
    }
}

/// The plan's log line for one unit that runs (issue #3853): the cores the
/// process's units may use together, why, and the share this unit derives its
/// workers from. A deadline-widened unit adds the share's cores and the
/// estimates at the share and at the cores it was given; a unit held on the
/// share for the scatter route adds the share's cores and its estimate there.
/// An admitted unit adds the estimate it was admitted on and the model that
/// priced it.
fn log_unit_cpu_plan(
    run_config: &CompactorConfig,
    bucket: &Bucket,
    cpu: &crate::cpu_share::UnitCpuPlan,
    admitted: Option<&AdmittedUnit>,
) {
    let widened = admitted.and_then(|a| a.widened);
    tracing::info!(
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        cpu_share_reason = cpu.reason.label(),
        cpu_share_cores = cpu.cores,
        usable_cores = cpu.usable_cores,
        unit_core_share = run_config.unit_core_share(cpu.usable_cores),
        unit_concurrency = run_config.unit_concurrency,
        admitted = admitted.is_some(),
        share_cores = widened.map(|w| w.share_cores),
        share_estimate_secs = widened.map(|w| w.share_secs),
        widened_estimate_secs = admitted
            .filter(|a| a.widened.is_some_and(|w| !w.route))
            .map(|a| a.estimate_secs),
        deadline_fits = widened.map(|w| w.fits),
        estimate_secs = admitted.map(|a| a.estimate_secs),
        estimate_model = admitted.map(|a| a.model.label()),
        "compaction unit planned under a CPU share"
    );
}

/// An admitted unit's grant, the CPU plan it runs on, the estimate it was
/// admitted on and the model that priced it, and its widening when it fit at
/// no grant on its share.
#[derive(Debug, Clone, Copy)]
struct AdmittedUnit {
    grant: UnitGrant,
    cpu: crate::cpu_share::UnitCpuPlan,
    estimate_secs: f64,
    model: EstimateModel,
    widened: Option<DeadlineWidening>,
}

/// What admission prices a unit by, from its bucket listing and commit
/// records: their input count, their rows and the [`crate::rlog::Level1Shape`]
/// [`crate::rlog::listing_level1_shape`] derives from them.
#[derive(Debug, Clone)]
struct UnitInputs {
    inputs: usize,
    rows: u64,
    shape: crate::rlog::Level1Shape,
}

/// The pacing and its admission when admission applies to `bucket`: on, and
/// a signal the estimate is calibrated for.
fn unit_admission<'a>(
    config: &'a CompactorConfig,
    bucket: &Bucket,
) -> Option<(&'a Arc<UnitPacing>, &'a UnitAdmission)> {
    let pacing = config.unit_pacing.as_ref()?;
    let admission = pacing.admission.as_ref()?;
    if !matches!(bucket.signal, Signal::Logs | Signal::Audit) {
        return None;
    }
    Some((pacing, admission))
}

/// Admission's decision for `unit` against the units running now, with the
/// running set still locked so an admit registers under the same lock, and
/// the limit and whether a stream estimate priced it.
fn decide_unit<'a>(
    config: &CompactorConfig,
    admission: &'a UnitAdmission,
    bucket: &Bucket,
    unit: &UnitInputs,
    cpu: &crate::cpu_share::UnitCpuPlan,
) -> (MutexGuard<'a, RunningUnits>, AdmissionDecision, f64, bool) {
    let (_, max_units) = admission_limits(config, cpu);
    let learned = learned_unit(admission, bucket);
    let shape = learned
        .as_ref()
        .and_then(|l| l.shape.clone())
        .unwrap_or_else(|| unit.shape.clone());
    let stream_estimate = learned.as_ref().and_then(|l| l.stream_estimate);
    // A bucket the route refused before, whose `share_route` attempt the
    // lifetime abandoned, or whose route-priced attempt the lifetime
    // abandoned, is priced as one that cannot take the route: by the
    // two-level model, and widened when it fits at no grant on the share
    // rather than held there again.
    let route = crate::rlog::scatter_route_available(config)
        && !learned.as_ref().is_some_and(|l| {
            l.route_refused || l.share_route_abandoned || l.route_priced_abandoned
        });
    let budget = config.merge_cursor_budget_bytes;
    let limit_secs = config.max_compaction_lifetime_ns as f64 / 1e9 * admission.safety_fraction;
    let running = lock_running(&admission.running);
    let decision = decide_admission_under_plan(
        &running.units,
        max_units,
        cpu,
        budget,
        limit_secs,
        route,
        |g, route_model| unit_estimate(config, &shape, stream_estimate, unit.rows, g, route_model),
    );
    (running, decision, limit_secs, stream_estimate.is_some())
}

/// The cores admission divides and the most units it admits at once under
/// `cpu` (issue #3853): the plan's cores, and
/// [`CompactorConfig::unit_concurrency`] held to at most those cores when the
/// plan is limited, since a unit needs at least one core of the share.
fn admission_limits(
    config: &CompactorConfig,
    cpu: &crate::cpu_share::UnitCpuPlan,
) -> (usize, usize) {
    (cpu.cores, cpu.bound_units(config.unit_concurrency))
}

/// The commit records an attempt held when admission deferred it.
#[derive(Debug, Clone, Copy)]
struct HeldRecords {
    /// How many of them are kept for the bucket's next attempt.
    kept: usize,
    /// They came from the keep, not from the store.
    reused: bool,
}

/// Count and log one deferral of `unit`, keep its inputs for the pre-read
/// check of its next attempt ([`defer_before_reads`]), and return the
/// deferred outcome. `held` is `None` for an attempt deferred before it listed
/// the bucket, else the commit records it had in hand.
#[allow(clippy::too_many_arguments)]
fn defer_unit(
    admission: &UnitAdmission,
    bucket: &Bucket,
    unit: UnitInputs,
    reason: AdmissionDeferReason,
    running_units: usize,
    stream_estimate_known: bool,
    estimate_secs: f64,
    limit_secs: f64,
    held: Option<HeldRecords>,
) -> CompactionOutcome {
    reason.counter().fetch_add(1, Ordering::Relaxed);
    if let Some(HeldRecords { kept, reused }) = held {
        let source = if reused {
            "its listing was read and its commit records reused from those kept at an earlier \
             deferral"
        } else {
            "its listing and commit records were read from the store"
        };
        tracing::warn!(
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            reason = reason.name(),
            inputs = unit.inputs,
            rows = unit.rows,
            running_units,
            stream_estimate_known,
            estimate_secs,
            limit_secs,
            kept_records = kept,
            "compaction deferred a unit to a later tick: the grant it fits the \
             admission limit at is not free, or it fits at none while other \
             units run; {source}, nothing claimed, written or merged"
        );
    } else {
        tracing::warn!(
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            reason = reason.name(),
            inputs = unit.inputs,
            rows = unit.rows,
            running_units,
            stream_estimate_known,
            estimate_secs,
            limit_secs,
            "compaction deferred a unit to a later tick before reading it: \
             priced from the inputs its last deferral read, the grant it fits \
             the admission limit at is still not free, or it fits at none \
             while other units run; nothing read"
        );
    }
    learn(admission, bucket, |l| l.deferred = Some(unit));
    CompactionOutcome::Compacted {
        parts: 0,
        publish: PublishOutcome::Abandoned,
    }
}

/// Forget that `bucket`'s last attempt was deferred, when admission
/// remembers it; a bucket admission never deferred gets no entry.
fn clear_deferral(admission: &UnitAdmission, bucket: &Bucket) {
    if let Some(entry) = lock_learned(&admission.learned)
        .iter_mut()
        .find(|l| l.bucket == *bucket)
    {
        entry.deferred = None;
    }
}

/// Admission before a unit's reads (issue #4927): a unit admission deferred
/// on an earlier attempt is priced again from the inputs that attempt read,
/// and while its grant is still not free it is deferred again before its
/// bucket is listed. `None` lets the unit read its inputs and be admitted on
/// them by [`admit_unit`]; a unit admission has not deferred always reads.
fn defer_before_reads(
    config: &CompactorConfig,
    bucket: &Bucket,
    cpu: &crate::cpu_share::UnitCpuPlan,
) -> Option<CompactionOutcome> {
    let (_, admission) = unit_admission(config, bucket)?;
    let unit = learned_unit(admission, bucket)?.deferred?;
    let (running, decision, limit_secs, stream_estimate_known) =
        decide_unit(config, admission, bucket, &unit, cpu);
    let running_units = running.units.len();
    drop(running);
    match decision {
        AdmissionDecision::Admit { .. } => {
            clear_deferral(admission, bucket);
            None
        }
        AdmissionDecision::Defer {
            reason,
            estimate_secs,
        } => Some(defer_unit(
            admission,
            bucket,
            unit,
            reason,
            running_units,
            stream_estimate_known,
            estimate_secs,
            limit_secs,
            None,
        )),
    }
}

/// Whether admission deferred `bucket`'s unit on its last attempt. The scan
/// loops read it after a compaction returns the abandoned outcome a deferral
/// shares with a deadline abandon, and stop the shard's pass on it: a later
/// hour of the shard would be listed and read only to be deferred too.
pub(crate) fn unit_deferred(config: &CompactorConfig, bucket: &Bucket) -> bool {
    unit_admission(config, bucket)
        .and_then(|(_, admission)| learned_unit(admission, bucket))
        .is_some_and(|l| l.deferred.is_some())
}

/// Admit or defer one RLOG unit whose inputs have `object_sizes` stored
/// bytes and `input_records` rows. `Ok(None)` is a unit admission does not
/// apply to (pacing or admission off, or a signal the estimate is not
/// calibrated for); `Err` carries the deferred outcome. `keep` runs only on a
/// deferral: it keeps the records the attempt holds for the unit's next one,
/// and returns how many that is and whether the attempt had reused them.
fn admit_unit(
    config: &CompactorConfig,
    bucket: &Bucket,
    object_sizes: &[u64],
    input_records: &[u64],
    cpu: &crate::cpu_share::UnitCpuPlan,
    keep: impl FnOnce(&UnitAdmission) -> HeldRecords,
) -> std::result::Result<Option<(AdmissionTicket, AdmittedUnit)>, CompactionOutcome> {
    let Some((pacing, admission)) = unit_admission(config, bucket) else {
        return Ok(None);
    };
    let unit = UnitInputs {
        inputs: object_sizes.len(),
        rows: input_records.iter().fold(0u64, |a, r| a.saturating_add(*r)),
        shape: crate::rlog::listing_level1_shape(config, object_sizes, input_records),
    };
    let (mut running, decision, limit_secs, stream_estimate_known) =
        decide_unit(config, admission, bucket, &unit, cpu);
    match decision {
        AdmissionDecision::Admit {
            grant,
            estimate,
            forced,
            widened,
        } => {
            let id = running.next_id;
            running.next_id = running.next_id.wrapping_add(1);
            running.units.push(RunningUnit {
                id,
                grant,
                exclusive: widened.is_some(),
            });
            if widened.is_some_and(|w| !w.route) {
                DEADLINE_WIDENED.fetch_add(1, Ordering::Relaxed);
            }
            ADMISSION_GRANTED_BYTES_HELD.fetch_add(grant.ceiling, Ordering::Relaxed);
            ADMISSION_GRANTED_UNITS.store(grant.units as u64, Ordering::Relaxed);
            ADMISSION_GRANTED_CEILING_BYTES.store(grant.ceiling, Ordering::Relaxed);
            let running_units = running.units.len();
            drop(running);
            clear_deferral(admission, bucket);
            let UnitInputs { inputs, rows, .. } = unit;
            let route_priced = estimate.model == EstimateModel::Route;
            let level1_workers = (!route_priced).then_some(estimate.level1_workers);
            let level2_workers = (!route_priced).then_some(estimate.level2_workers);
            let spill_workers = route_priced.then_some(estimate.spill_workers);
            let range_workers = route_priced.then_some(estimate.range_workers);
            if forced {
                tracing::warn!(
                    signal = ?bucket.signal,
                    shard = bucket.shard,
                    ingest_hour_bucket = bucket.ingest_hour_bucket,
                    inputs,
                    rows,
                    granted_units = grant.units,
                    granted_ceiling_bytes = grant.ceiling,
                    core_share = grant.core_share,
                    estimate_model = estimate.model.label(),
                    level1_workers,
                    level2_workers,
                    spill_workers,
                    range_workers,
                    stream_estimate_known,
                    estimate_secs = estimate.secs,
                    limit_secs,
                    "compaction admitted a unit whose estimate passes the admission limit \
                     even with the whole merge budget, because no other unit is running; \
                     the after-plan and deadline checks abandon it if it cannot publish \
                     inside max_compaction_lifetime"
                );
            } else {
                tracing::debug!(
                    signal = ?bucket.signal,
                    shard = bucket.shard,
                    ingest_hour_bucket = bucket.ingest_hour_bucket,
                    rows,
                    granted_units = grant.units,
                    granted_ceiling_bytes = grant.ceiling,
                    core_share = grant.core_share,
                    estimate_model = estimate.model.label(),
                    level1_workers,
                    level2_workers,
                    spill_workers,
                    range_workers,
                    stream_estimate_known,
                    running_units,
                    estimate_secs = estimate.secs,
                    limit_secs,
                    "compaction admitted a unit"
                );
            }
            Ok(Some((
                AdmissionTicket {
                    pacing: Arc::clone(pacing),
                    id,
                },
                AdmittedUnit {
                    grant,
                    cpu: widened.map_or(*cpu, |w| w.plan(cpu)),
                    estimate_secs: estimate.secs,
                    model: estimate.model,
                    widened,
                },
            )))
        }
        AdmissionDecision::Defer {
            reason,
            estimate_secs,
        } => {
            let running_units = running.units.len();
            drop(running);
            Err(defer_unit(
                admission,
                bucket,
                unit,
                reason,
                running_units,
                stream_estimate_known,
                estimate_secs,
                limit_secs,
                Some(keep(admission)),
            ))
        }
    }
}

/// Gauge seam for `ravel_maintain_compactions_in_flight`: bucket merges this
/// process has started and not yet finished. A merge starts once the bucket
/// passed every gate and, for a run that takes a claim, its claim is held,
/// before the first input catalog or block read, and ends when its pipeline
/// returns (published, abandoned, or failed) or its future is dropped.
static COMPACTIONS_IN_FLIGHT: AtomicU64 = AtomicU64::new(0);

/// Read [`COMPACTIONS_IN_FLIGHT`]. Zero whenever no bucket is merging.
pub fn compactions_in_flight() -> u64 {
    COMPACTIONS_IN_FLIGHT.load(Ordering::Relaxed)
}

/// One merge counted in [`COMPACTIONS_IN_FLIGHT`]. The decrement and the
/// merge-end line are in `Drop`, so an error return, a panic unwinding through
/// the pipeline, or a dropped future each release the count and log the end.
struct MergeInFlight {
    /// The bucket's commit prefix, as the start line logged it.
    bucket: String,
    /// The `outcome=` the end line logs; `dropped` until [`Self::end`] sets it.
    outcome: &'static str,
    /// The run's ledger, from which the end line reads the two-level merge's
    /// level-2 worker and range counts (ADR-3853 D6), 0 for any other merge,
    /// and the run's part PUT retries.
    ledger: crate::request_ledger::RequestLedger,
}

impl MergeInFlight {
    /// Count the merge and log the bucket's commit prefix. A published record's
    /// key is that prefix plus its file name, and the end line repeats the
    /// prefix, which is how the chaos oracle (scripts/chaos/lib.sh) pairs a
    /// start with the end and the publish of the same merge.
    fn start(bucket: &Bucket, ledger: crate::request_ledger::RequestLedger) -> Result<Self> {
        let prefix = ravel_commit::keys::commit_shard_hour_prefix(
            &bucket.tenant_hash,
            bucket.signal,
            bucket.shard,
            bucket.ingest_hour_bucket,
        )?;
        COMPACTIONS_IN_FLIGHT.fetch_add(1, Ordering::Relaxed);
        tracing::info!(bucket = %prefix, "compaction merge started");
        Ok(MergeInFlight {
            bucket: prefix,
            outcome: "dropped",
            ledger,
        })
    }

    /// End the merge with `outcome` on its end line.
    fn end(mut self, outcome: &'static str) {
        self.outcome = outcome;
    }
}

impl Drop for MergeInFlight {
    fn drop(&mut self) {
        COMPACTIONS_IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
        let report = self.ledger.report();
        tracing::info!(
            bucket = %self.bucket,
            outcome = %self.outcome,
            level2_workers = report.level2_workers,
            level2_workers_predicted = report.level2_workers_predicted,
            level2_ranges = report.level2_ranges,
            part_put_retries = report.part_put_retries,
            scatter_rows = report.scatter_rows,
            fallback_rows = report.fallback_rows,
            fallback_reason = report.fallback_reason.unwrap_or("none"),
            "compaction merge ended"
        );
    }
}

/// The merge-end line's `outcome=` for a pipeline result. `cancelled` is
/// whether the run's claim was cancelled at a checkpoint; a dry run reports a
/// publish it did not make, so it is named apart.
fn merge_end_outcome(
    result: &Result<CompactionOutcome>,
    cancelled: bool,
    dry_run: bool,
) -> &'static str {
    match result {
        Err(MaintainError::InputOutOfWindow { .. } | MaintainError::UnknownSectionKinds { .. }) => {
            "held"
        }
        Err(
            MaintainError::MergeGeometryUnsupported { .. }
            | MaintainError::MergeTwoLevelUnsupported { .. }
            | MaintainError::PartRangeWindow { .. }
            | MaintainError::PartKeySpace { .. }
            | MaintainError::ScratchHeadroom { .. }
            | MaintainError::ScratchLocked { .. }
            | MaintainError::ScratchRootChanged { .. },
        ) => "refused",
        Err(_) => "failed",
        Ok(_) if cancelled => "cancelled",
        Ok(CompactionOutcome::Compacted { publish, .. }) => match publish {
            PublishOutcome::Published if dry_run => "dry-run",
            PublishOutcome::Published => "published",
            PublishOutcome::Converged { .. } => "converged",
            PublishOutcome::Abandoned => "abandoned",
        },
        Ok(_) => "skipped",
    }
}

/// Decide what an input the reader refused for its format version means. The
/// readers check the trailer version before the footer CRC, so a flipped
/// version byte reads the same as an object a newer build wrote; only the
/// commit record's content hash tells them apart. Intact bytes hold the
/// bucket; anything else fails with the refusal, as corruption. The hash runs
/// on the read gate under the `compaction` site (ADR-1702), sized by the
/// object, as scrub's content-tier hash does.
async fn hold_out_of_window_input(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    bucket: &Bucket,
    object_key: &str,
    refused: crate::error::RefusedVersion,
    content_hash: &[u8],
    reader_error: MaintainError,
) -> Result<CompactionOutcome> {
    let crate::error::RefusedVersion { version, section } = refused;
    let timer = request_timer(config.request_ledger.as_ref());
    let whole = store.get(object_key, GetRange::Full).await;
    note_get(
        config.request_ledger.as_ref(),
        RequestPhase::CatalogRead,
        timer,
        &whole,
    );
    let data = whole?.data;
    let size = data.len() as u64;
    let actual = config
        .read_gate
        .run(ReadSite::Compaction, size, move || {
            *blake3::hash(data.as_ref()).as_bytes()
        })
        .await?;
    if actual.as_slice() != content_hash {
        return Err(reader_error);
    }
    BUCKETS_HELD_OUT_OF_WINDOW.fetch_add(1, Ordering::Relaxed);
    tracing::warn!(
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        object_key,
        version,
        section = section.unwrap_or("trailer"),
        "compaction held a bucket: an input's format version is outside this build's reader \
         window and its bytes match its content hash; later hours still compact (ADR-2708 D5b)"
    );
    Ok(CompactionOutcome::HeldOutOfWindow { version, section })
}

/// Hold a bucket whose input carries section kinds this build does not know
/// (ADR-4233 hazard H6): re-encoding it would drop them. Nothing was written;
/// the bucket is retried every pass, like an out-of-window input.
fn hold_unknown_sections(
    bucket: &Bucket,
    object_key: &str,
    kinds: &[u32],
    recorded_version: u16,
) -> CompactionOutcome {
    BUCKETS_HELD_UNKNOWN_SECTION.fetch_add(1, Ordering::Relaxed);
    tracing::warn!(
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        object_key,
        ?kinds,
        recorded_version,
        "compaction held a bucket: an input carries section kinds this build does not \
         know, which a re-encode would drop; nothing written (ADR-4233 H6)"
    );
    CompactionOutcome::HeldUnknownSection {
        version: recorded_version,
        kinds: kinds.to_vec(),
    }
}

/// What a coordinated compaction run did (ADR-1029 decisions 3 and 5).
///
/// The extra two variants are the ones an advisory claim adds to
/// [`CompactionOutcome`]: a run that never started because another attempt
/// holds the claim, and a run that stopped mid-merge because its claim was
/// gone. Neither is a compaction, and a caller that counts compacted buckets
/// must not count either.
#[derive(Debug)]
pub enum ClaimedCompaction {
    /// The pipeline ran: claimed, or unclaimed because coordination is off or
    /// no [`ClaimParticipant`] is installed. Identical in every respect to what
    /// [`compact_bucket`] returns.
    ///
    /// [`ClaimParticipant`]: crate::config::ClaimParticipant
    Ran(CompactionOutcome),
    /// Another attempt holds a live claim on this bucket (a compaction or an
    /// erasure rewrite), or the claim object is unreadable. Nothing was read
    /// beyond the bucket listing and the input commit records, nothing was
    /// merged, and nothing was published. [`ClaimSkip::recheck_after_unix_ms`]
    /// is the earliest this bucket should be tried again; polling before it is
    /// exactly what the claim protocol exists to avoid.
    SkippedClaimed(ClaimSkip),
    /// The claim was lost mid-run (stolen after expiry, or the claim object is
    /// gone) and the run cancelled at `at`, publishing nothing. `outcome`
    /// is the pipeline's own result, whose `publish` is
    /// [`PublishOutcome::Abandoned`]; parts already PUT are left in place, safe
    /// for the reason that variant documents.
    Cancelled {
        at: Checkpoint,
        outcome: CompactionOutcome,
    },
}

impl ClaimedCompaction {
    /// The compaction outcome when the pipeline ran to completion, and `None`
    /// when the bucket was skipped or the run cancelled.
    pub fn ran(&self) -> Option<&CompactionOutcome> {
        match self {
            ClaimedCompaction::Ran(outcome) => Some(outcome),
            ClaimedCompaction::SkippedClaimed(_) | ClaimedCompaction::Cancelled { .. } => None,
        }
    }
}

/// Compact one sealed bucket end to end, taking no claim. Safe to call
/// concurrently with other compactors over the same bucket: the record's
/// `CreateIfAbsent` picks a single winner and losers converge. Against an
/// erasure rewrite of the same bucket its only fence is the pre-publish
/// re-list, since it takes no claim (ADR-1029, the 2026-10-03 amendment).
///
/// This entry point never claims, whatever [`CompactorConfig::coordination`]
/// says: the coordinated entry point is [`compact_bucket_claimed`], which the
/// background supervisor drives (ADR-1029 decision 5) and which `ravel-cli`'s
/// `compact-bucket` and `compact-tenant` drive too (#1034). Both run the
/// identical pipeline; a claimed run merely has a guard installed for its
/// cancellation checkpoints.
pub async fn compact_bucket(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
) -> Result<CompactionOutcome> {
    match drive(store, clock, config, bucket, Coordinate::No).await?.0 {
        ClaimedCompaction::Ran(outcome) => Ok(outcome),
        // Unreachable by construction: `Coordinate::No` never acquires a claim,
        // so no claim can be held against this run or lost under it. Typed
        // rather than panicked, per this crate's no-panic rule.
        other => Err(MaintainError::Invariant(format!(
            "an unclaimed compaction produced a claim outcome: {other:?}"
        ))),
    }
}

/// [`compact_bucket`] with the advisory claim protocol engaged (ADR-1029
/// decisions 3 to 5).
///
/// The claim is taken once the bucket has passed every gate, whatever its
/// size, and released (marked completed) when the run
/// finishes. Between those points the merge consults it at the five
/// cancellation checkpoints, so a claim lost to a steal stops the run at the
/// next quiescent point instead of paying out the whole merge.
///
/// A bucket runs UNCLAIMED, through this same pipeline, only when no
/// [`crate::config::ClaimParticipant`] is installed or
/// [`CompactorConfig::coordination`] is off. A participating run claims every
/// bucket whatever its size: the claim fences this publish against an erasure
/// rewrite of the same bucket (ADR-1029, the 2026-10-03 amendment), and a run
/// refused it, including by an unreadable claim object, backs off.
pub async fn compact_bucket_claimed(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
) -> Result<ClaimedCompaction> {
    Ok(drive(store, clock, config, bucket, Coordinate::Yes)
        .await?
        .0)
}

/// [`compact_bucket_claimed`], additionally reporting whether checkpoint 1
/// acquired a claim and whether that acquisition was a steal (ADR-1029
/// decision 3). Used only by [`crate::retention::maintain_bucket_with_reach`],
/// which folds the acquisition into the run's [`crate::scan::MaintainReport`]
/// counters (#1035); `compact_bucket_claimed`'s own signature and every
/// existing caller are unchanged.
pub(crate) async fn compact_bucket_claimed_with_acquisition(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
) -> Result<(ClaimedCompaction, Option<ClaimAcquisition>)> {
    drive(store, clock, config, bucket, Coordinate::Yes).await
}

/// Whether this run may take a claim at all. `No` is the legacy
/// [`compact_bucket`] entry point; `Yes` still claims only when a participant
/// is installed and coordination is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Coordinate {
    Yes,
    No,
}

/// The one driver both entry points run: ledger scope, gates, claim, pipeline.
async fn drive(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
    coordinate: Coordinate,
) -> Result<(ClaimedCompaction, Option<ClaimAcquisition>)> {
    // The run's ledger is the caller's when one is installed and otherwise one
    // made here for this run alone, so units driven concurrently off one
    // shared config never count into each other's figures.
    //
    // This is the run's outermost driver, so it opens the ledger's scope here,
    // BEFORE the bucket LIST below: that LIST is the run's first store request
    // and belongs in the run's own report, and the rewrite primitive it later
    // dispatches to therefore must not reset (ADR-0996 task 996-8). The guard
    // closes the scope on every exit path, including the gates that return
    // before any rewrite runs, and on cancellation.
    let ledger = config.request_ledger.clone().unwrap_or_default();
    ledger.reset_for_run();
    let scope = ledger.run_scope_guard();
    let mut merge_started = false;
    let outcome = compact_bucket_scoped(
        store,
        clock,
        config,
        bucket,
        coordinate,
        &ledger,
        &mut merge_started,
    )
    .await;
    // As the opener, this driver emits the run's report. For an installed
    // ledger that is on EVERY outcome: the gates that return before any
    // rewrite (NotSealed, AlreadyCompacted, RewritePresent, Tombstoned,
    // BelowMinInputs) still paid their LIST and report it (ADR-0996 task
    // 996-8). For a ledger made here it is only when the config asks for unit
    // reports and the run's merge started, so a visit that stops at a gate
    // logs nothing.
    if config.request_ledger.is_some() || (config.unit_request_report && merge_started) {
        crate::rewrite::emit_ledger_report(&ledger, bucket, outcome.is_ok());
    }
    scope.close();
    outcome
}

/// [`compact_bucket`]'s body, with the run's `ledger` scope already opened
/// and guaranteed to be closed by its caller. `merge_started` is set once the
/// bucket passed every gate and its merge began, whatever the merge then
/// returns.
async fn compact_bucket_scoped(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
    coordinate: Coordinate,
    ledger: &RequestLedger,
    merge_started: &mut bool,
) -> Result<(ClaimedCompaction, Option<ClaimAcquisition>)> {
    crate::rlog::check_rlog_writer_config(config, bucket)?;
    let start_ns = clock.now_ns();
    if !crate::late_commit::may_list_to_plan(bucket, start_ns, config) {
        return Ok((ClaimedCompaction::Ran(CompactionOutcome::NotSealed), None));
    }
    // Issue #3853: the unit's CPU plan is fixed here, once, and kept for its
    // whole run; a later change in ingest activity reaches only units planned
    // after it.
    let cpu_plan = config
        .unit_pacing
        .as_ref()
        .map(|pacing| pacing.plan_unit_cpu());
    if let Some(deferred) = cpu_plan
        .as_ref()
        .and_then(|cpu| defer_before_reads(config, bucket, cpu))
    {
        return Ok((ClaimedCompaction::Ran(deferred), None));
    }

    start_prespill(Some(ledger));
    let listed = list_bucket_with_ledger(store, bucket, Some(ledger)).await;
    note_prespill(Some(ledger), PrespillStep::Listing);
    let mut listing = listed?;
    if let Some(refused) = listing_gate(&listing) {
        return Ok((ClaimedCompaction::Ran(refused), None));
    }
    if !crate::late_commit::fence_planning_listing(
        store,
        bucket,
        start_ns,
        config,
        &mut listing,
        crate::late_commit::COMPACTION_PASS,
    ) {
        return Ok((ClaimedCompaction::Ran(CompactionOutcome::NotSealed), None));
    }
    // ADR-4561 R4: the on-time commit records are the whole L0 set, for the
    // minimum, the load and the identities the record names.
    let planning_keys = listing.planning_commit_keys();
    // A bucket whose every record is late is judged on the count it would
    // have had on time: one too small to compact on time stays
    // `BelowMinInputs`.
    if planning_keys.is_empty() && !listing.late_commit_keys.is_empty() {
        let count = listing.late_commit_keys.len();
        let outcome = if count >= config.min_compaction_inputs {
            CompactionOutcome::AllInputsLate { count }
        } else {
            CompactionOutcome::BelowMinInputs { count }
        };
        return Ok((ClaimedCompaction::Ran(outcome), None));
    }
    if planning_keys.len() < config.min_compaction_inputs {
        return Ok((
            ClaimedCompaction::Ran(CompactionOutcome::BelowMinInputs {
                count: planning_keys.len(),
            }),
            None,
        ));
    }

    // The input set, read once for the whole run, or taken from an earlier
    // attempt that held the records of exactly these keys and was then
    // deferred (issue #5446). The claim is taken after this and before every
    // read whose cost scales with the bucket (catalogs, blocks) and every PUT.
    note_prespill(Some(ledger), PrespillStep::Gates);
    let taken = take_kept_records(config, bucket, &planning_keys);
    let reused = taken.is_some();
    let inputs = match taken {
        Some(records) => {
            note_prespill(Some(ledger), PrespillStep::RecordReads);
            note_record_reads_reused(Some(ledger), records.len());
            records
        }
        None => {
            crate::read::load_inputs_with_ledger(
                store,
                bucket,
                &planning_keys,
                config.resolved_metadata_read_concurrency(),
                Some(ledger),
            )
            .await?
        }
    };

    // An object an earlier run of this process skipped is left out before the
    // claim and before its catalog is read again, and the minimum is applied
    // to what remains.
    let loaded = inputs.len();
    let (mut inputs, skipped) = drop_skipped_inputs(inputs)?;
    if inputs.len() != loaded && (inputs.is_empty() || inputs.len() < config.min_compaction_inputs)
    {
        return Ok((
            ClaimedCompaction::Ran(CompactionOutcome::BelowMinInputs {
                count: inputs.len(),
            }),
            None,
        ));
    }

    // Deadline check after the plan (issue #4927): a run already past its
    // lifetime can never publish, so it stops before the claim and every
    // catalog, block or part request.
    let planned_ns = clock.now_ns();
    if past_deadline(planned_ns, start_ns, config.max_compaction_lifetime_ns) {
        count_deadline_abandon(
            DeadlineAbandonReason::AfterPlan,
            planned_ns.saturating_sub(start_ns),
            config.max_compaction_lifetime_ns,
            bucket,
        );
        return Ok((
            ClaimedCompaction::Ran(CompactionOutcome::Compacted {
                parts: 0,
                publish: PublishOutcome::Abandoned,
            }),
            None,
        ));
    }
    // Admission (issue #4927): a unit runs under the grant admission gives
    // it, or is deferred to a later tick, before the claim. The ticket holds
    // its grant until this function returns.
    let object_sizes: Vec<u64> = inputs.iter().map(|i| i.record.object_size).collect();
    let input_records: Vec<u64> = inputs.iter().map(|i| i.record.sample_count).collect();
    // A deferred attempt keeps the record set it holds, read or reused, under
    // the planning keys of its own listing: the skipped inputs included, in
    // canonical order. Keeping a reused set again is as safe as keeping a read
    // one. A commit record is created if absent and never rewritten under its
    // key; the set was handed out only on an exact match with these planning
    // keys; and every later attempt still lists the bucket and compares keys
    // before it reuses, with the claim and the pre-publish re-list after that.
    let keep = |admission: &UnitAdmission| {
        let mut records = std::mem::take(&mut inputs);
        if !skipped.is_empty() {
            records.extend(skipped);
            crate::read::sort_canonically(&mut records);
        }
        let kept = lock_kept(&admission.kept).keep(bucket, planning_keys, records);
        HeldRecords { kept, reused }
    };
    let admitted = match cpu_plan.as_ref() {
        Some(cpu) => admit_unit(config, bucket, &object_sizes, &input_records, cpu, keep),
        None => Ok(None),
    };
    let (_admission_ticket, admitted) = match admitted {
        Ok(Some((ticket, admitted))) => (Some(ticket), Some(admitted)),
        Ok(None) => (None, None),
        Err(deferred) => return Ok((ClaimedCompaction::Ran(deferred), None)),
    };
    // A unit admission widened past its share for its deadline, or held on it
    // for the scatter route, runs on the plan admission gave it.
    let cpu_plan = admitted.map(|a| a.cpu).or(cpu_plan);

    // The run's OWN config clone, never the caller's, carries the run's ledger
    // from here on, so the compat policy read, the floor read and the claim
    // protocol count into it. The merge-end line reads the level-2 shape from
    // the same ledger.
    let mut run_config = CompactorConfig {
        request_ledger: Some(ledger.clone()),
        ..config.clone()
    };

    // ADR-4233 decision 3: the part version is fixed here, before the claim,
    // with `compaction-record` as a ceiling on the version 1 record this run
    // writes.
    let compat_run =
        crate::compat_policy::begin_compaction_run(store, &run_config, bucket, "compaction")
            .await?;
    // ADR-1746 decision 4: the parts this run would write, at the run's
    // version, are checked against the bucket's format floor before the claim,
    // the first catalog read, and every PUT.
    crate::format_floor::check_output_floor(
        store,
        &run_config,
        bucket,
        "compaction",
        compat_run.as_ref().or(config.compat_run.as_ref()),
    )
    .await?;

    // Cancellation checkpoint 1 (ADR-1029 decision 3), which is also where the
    // claim is acquired. A participating run claims every bucket whatever its
    // size, because the claim fences this publish against an erasure rewrite of
    // the same bucket (the 2026-10-03 amendment); one refused the claim backs
    // off without building anything.
    let (guard, acquisition) = match acquire_claim(store, &run_config, bucket, coordinate).await? {
        BucketClaim::Skipped(skip) => return Ok((ClaimedCompaction::SkippedClaimed(skip), None)),
        BucketClaim::NotParticipating => (None, None),
        BucketClaim::Held { guard, stolen } => (Some(guard), Some(ClaimAcquisition { stolen })),
    };
    // The guard rides on the run's config clone too: two buckets compacted
    // concurrently under one base config each get their own, so a checkpoint
    // can only ever renew its own bucket's claim.
    run_config.claim_guard = guard.clone().or_else(|| config.claim_guard.clone());
    run_config.compat_run = compat_run.or_else(|| config.compat_run.clone());
    run_config.run_deadline = config.unit_pacing.as_ref().map(|pacing| RunDeadline {
        clock: Arc::clone(&pacing.clock),
        start_ns,
        lifetime_ns: config.max_compaction_lifetime_ns,
        bucket: *bucket,
        abandoned: Arc::default(),
        route_priced: admitted.is_some_and(|a| a.model == EstimateModel::Route),
    });
    run_config.unit_cpu = cpu_plan;
    if let Some(admitted) = admitted {
        apply_grant(&mut run_config, &admitted.grant);
    }
    if let Some(cpu) = cpu_plan {
        log_unit_cpu_plan(&run_config, bucket, &cpu, admitted.as_ref());
    }

    // Everything up to here is signal-generic (seal, tombstone, already-done,
    // and input-count gates on the bucket listing). The plan-build step is the
    // only signal-specific part: dispatch it to the codec for this bucket's
    // signal and run the identical shared pipeline (canonical ordering,
    // input_set_hash, publish) around it (ADR-0032).
    let planned = &listing;
    let in_flight = MergeInFlight::start(bucket, ledger.clone())?;
    *merge_started = true;
    let outcome = match bucket.signal {
        Signal::Metrics => {
            run_pipeline::<RsegCodec>(store, clock, &run_config, bucket, inputs, start_ns, planned)
                .await
        }
        Signal::Logs => {
            run_pipeline::<RlogCodec>(store, clock, &run_config, bucket, inputs, start_ns, planned)
                .await
        }
        Signal::Spans => {
            run_pipeline::<SpanCodec>(store, clock, &run_config, bucket, inputs, start_ns, planned)
                .await
        }
        // Query-audit records ride RLOG (see `query_audit`), so they compact
        // through the same RLOG codec as logs -- the machinery is reused, only
        // the signal and shard are new. The legal-hold shard
        // (`legal_hold::AUDIT_HOLD_SHARD` = 0) is deliberately excluded: the
        // legal-hold fold (`legal_hold::load_hold_records`) reads L0 commit
        // records only and ignores compaction records, so compacting its records
        // into L1 and letting the superseded sweep delete the L0 originals would
        // silently drop every hold from the fold. Only the query-audit shard
        // gains compaction here.
        Signal::Audit if bucket.shard == crate::query_audit::QUERY_AUDIT_SHARD => {
            run_pipeline::<RlogCodec>(store, clock, &run_config, bucket, inputs, start_ns, planned)
                .await
        }
        Signal::Audit => Err(MaintainError::Invariant(format!(
            "audit compaction is only implemented for the query-audit shard \
             (QUERY_AUDIT_SHARD = {}), never the legal-hold shard; got shard {}",
            crate::query_audit::QUERY_AUDIT_SHARD,
            bucket.shard
        ))),
        other => Err(MaintainError::Invariant(format!(
            "compaction is not implemented for signal {other:?}"
        ))),
    };
    let cancelled = match guard.as_ref() {
        Some(guard) => guard.cancelled_at().await.is_some(),
        None => false,
    };
    in_flight.end(merge_end_outcome(&outcome, cancelled, run_config.dry_run));
    let outcome = match outcome {
        Err(MaintainError::InputOutOfWindow {
            object_key,
            version,
            section,
            content_hash,
            source,
        }) => {
            hold_out_of_window_input(
                store,
                &run_config,
                bucket,
                &object_key,
                crate::error::RefusedVersion { version, section },
                &content_hash,
                *source,
            )
            .await?
        }
        Err(MaintainError::UnknownSectionKinds {
            object_key,
            kinds,
            recorded_version,
        }) => hold_unknown_sections(bucket, &object_key, &kinds, recorded_version),
        Err(MaintainError::MergeGeometryUnsupported {
            inputs,
            streams,
            blocks,
            records,
            predicted_decoded_rows,
        }) => refuse_geometry(
            bucket,
            inputs,
            streams,
            blocks,
            records,
            predicted_decoded_rows,
            run_config.geometry_floor_decoded_rows,
        ),
        Err(MaintainError::MergeTwoLevelUnsupported { inputs, check }) => {
            count_refusal(CompactionRefusedReason::TwoLevel);
            tracing::warn!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                inputs,
                %check,
                "compaction refused a bucket: its two-level merge does not fit; \
                 nothing published, the L0 inputs stay live (ADR-3853)"
            );
            CompactionOutcome::TwoLevelUnsupported { inputs, check }
        }
        Err(MaintainError::ScratchHeadroom {
            need,
            free,
            reserved,
            path,
        }) => {
            count_refusal(CompactionRefusedReason::ScratchHeadroom);
            tracing::warn!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                need,
                free,
                reserved,
                path = %path.display(),
                "compaction refused a bucket: its two-level merge needs more scratch \
                 than the volume has free beyond what this process's other merges \
                 reserved; nothing published (ADR-3853 D2)"
            );
            CompactionOutcome::ScratchHeadroom {
                need,
                free,
                reserved,
                path,
            }
        }
        Err(MaintainError::ScratchLocked { path }) => {
            count_refusal(CompactionRefusedReason::ScratchLocked);
            tracing::warn!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                path = %path.display(),
                "compaction refused a bucket: another process holds the scratch \
                 directory lock its two-level merge needs; nothing fetched or \
                 published (ADR-3853 D2)"
            );
            CompactionOutcome::ScratchLocked { path }
        }
        Err(MaintainError::ScratchRootChanged { path, found }) => {
            count_refusal(CompactionRefusedReason::ScratchRootChanged);
            tracing::warn!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                path = %path.display(),
                found = %found,
                "compaction refused a bucket: the scratch directory this process \
                 established is no longer the directory it created; nothing written \
                 under it, fetched or published (ADR-3853)"
            );
            CompactionOutcome::ScratchRootChanged { path, found }
        }
        // Like a part-index refusal below: returned as an error once the claim
        // is released, and held by the scan and maintain passes.
        Err(MaintainError::SeriesOverPartReaderBound {
            series_id,
            quantity,
            count,
            bound,
        }) => {
            tracing::warn!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                series_id = %series_id,
                quantity,
                count,
                bound,
                "compaction refused a bucket: one series alone is over the reader \
                 bound of one part; nothing written or published, the L0 inputs \
                 stay live and the bucket is held"
            );
            complete_refused_claim(store, bucket, guard).await;
            return Err(MaintainError::SeriesOverPartReaderBound {
                series_id,
                quantity,
                count,
                bound,
            });
        }
        // No outcome carries a part-index refusal, so the run returns it as an
        // error after releasing its claim the way a refused outcome does; the
        // scan and maintain passes hold the bucket as refused and go on.
        Err(err) if err.is_part_index_refusal() => {
            tracing::warn!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                error = %err,
                "compaction refused a bucket: its parts need part indexes outside \
                 their ranges' windows; nothing published, the L0 inputs stay live \
                 (ADR-3853)"
            );
            complete_refused_claim(store, bucket, guard).await;
            return Err(err);
        }
        other => other?,
    };

    // A run that lost its claim cancelled at a checkpoint and published
    // nothing; only a run that still holds its claim marks it completed
    // (ADR-1029 decision 1 step 6), including one the pre-publish re-list
    // stopped. The marker is forensic: the published record is the only
    // completion marker that decides anything, so a failure to write the
    // marker is logged and the pipeline's outcome stands. The claim then ages
    // out under its lease.
    if let Some(guard) = guard {
        if let Some(at) = guard.cancelled_at().await {
            return Ok((ClaimedCompaction::Cancelled { at, outcome }, acquisition));
        }
        if let Err(err) = guard.complete(store).await {
            tracing::warn!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                work_id = %guard.work_id_hex(),
                error = %err,
                "compaction finished, but marking its claim completed failed; \
                 the claim ages out under its lease (ADR-1029)"
            );
        }
    }
    Ok((ClaimedCompaction::Ran(outcome), acquisition))
}

/// Whether checkpoint 1's claim acquisition was a fresh claim or a steal
/// from an expired holder (ADR-1029 decision 3). Reported out of
/// [`compact_bucket_claimed_with_acquisition`] for the caller's metrics;
/// [`ClaimedCompaction`]'s own shape carries no acquisition detail. `pub`,
/// not `pub(crate)`, because [`crate::retention::maintain_bucket_with_reach`]
/// is itself re-exported and returns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimAcquisition {
    pub stolen: bool,
}

/// Take this bucket's claim, if this run takes claims at all (ADR-1029
/// decision 5 and the 2026-10-03 amendment).
///
/// The legacy [`compact_bucket`] entry point takes none, and neither does a
/// caller with no participant installed or coordination off; those runs are
/// fenced against an erasure rewrite by the pre-publish re-list alone. Every
/// other run claims, whatever the bucket's size.
async fn acquire_claim(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    bucket: &Bucket,
    coordinate: Coordinate,
) -> Result<BucketClaim> {
    if coordinate == Coordinate::No {
        return Ok(BucketClaim::NotParticipating);
    }
    claim_bucket(store, config, bucket, "compaction").await
}

/// Marks a refused run's claim completed when the run still holds it, so the
/// next pass need not wait out the lease. A failed mark is logged and the
/// claim ages out under its lease (ADR-1029).
async fn complete_refused_claim(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    guard: Option<crate::claim_guard::ClaimGuard>,
) {
    if let Some(guard) = guard
        && guard.cancelled_at().await.is_none()
        && let Err(complete) = guard.complete(store).await
    {
        tracing::warn!(
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            work_id = %guard.work_id_hex(),
            error = %complete,
            "compaction refused, and marking its claim completed failed; \
             the claim ages out under its lease (ADR-1029)"
        );
    }
}

/// The listing gates a compaction applies to the listing it plans from, and
/// again to its pre-publish re-list: `Some` is the reason the bucket is not
/// compacted.
fn listing_gate(listing: &BucketListing) -> Option<CompactionOutcome> {
    if listing.tombstone_key.is_some() {
        return Some(CompactionOutcome::Tombstoned);
    }
    if !listing.compaction_record_keys.is_empty() {
        return Some(CompactionOutcome::AlreadyCompacted);
    }
    // One bucket serves one record set. A live rewrite record already covers
    // these inputs with records deliberately removed from its outputs, and a
    // compaction record over the same inputs is not overlap-harmless against
    // it: a snapshot including both resurrects the erased records
    // (ADR-0064 decision 3 point 5). Refuse rather than publish the second set.
    if !listing.rewrite_record_keys.is_empty() {
        return Some(CompactionOutcome::RewritePresent);
    }
    None
}

/// The signal-generic plan-build-publish pipeline, parameterized over the
/// per-signal [`SegmentCodec`]. Compaction is the exact-conservation case of
/// the shared rewrite primitive ([`crate::rewrite::rewrite_and_publish`],
/// ADR-0066 decision 5): it loads and canonically orders the inputs, derives
/// the `input_set_hash`, decodes each input's catalog metadata through the
/// codec, streams the merge into size-capped parts through the codec, and
/// publishes the record with [`conserve_exact`]. Only the two `C::` calls know
/// the on-object format; everything else is identical for every signal.
///
/// `planned` is the listing the run planned from. When the pre-publish re-list
/// finds a different record set, the run publishes nothing and reports the
/// gate the new listing fails (an erasure rewrite record that landed meanwhile
/// is [`CompactionOutcome::RewritePresent`]), or an abandoned publish when it
/// fails none.
///
/// An input the codec cannot rewrite is left out of the merge and of the
/// record ([`UnwritableInputs::Skip`]); when fewer than `min_compaction_inputs`
/// inputs are left the bucket reports [`CompactionOutcome::BelowMinInputs`]
/// with the count left.
async fn run_pipeline<C: SegmentCodec>(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
    inputs: Vec<crate::read::InputRecord>,
    start_ns: i64,
    planned: &BucketListing,
) -> Result<CompactionOutcome> {
    // Boxed: held inline, the merge is most of the compaction future, which
    // every caller up to the maintain supervisor holds in turn.
    let fenced = Box::pin(crate::rewrite::rewrite_and_publish_loaded::<C>(
        store,
        clock,
        config,
        bucket,
        inputs,
        conserve_exact(),
        start_ns,
        Some(planned),
        UnwritableInputs::Skip,
    ))
    .await?;

    Ok(match fenced {
        FencedRewrite::Ran(outcome) => CompactionOutcome::Compacted {
            parts: outcome.parts,
            publish: outcome.publish,
        },
        FencedRewrite::TooFewWritableInputs { remaining } => {
            CompactionOutcome::BelowMinInputs { count: remaining }
        }
        FencedRewrite::RecordSetChanged(now) => {
            listing_gate(&now).unwrap_or(CompactionOutcome::Compacted {
                parts: 0,
                publish: PublishOutcome::Abandoned,
            })
        }
    })
}

// Re-export the input-listing type so callers (and tests) can inspect a
// bucket without reaching into the module.
pub use read::BucketListing;

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    //! Exemplar carry-through for L0-to-L1 metric compaction (ADR-0047
    //! decision 3). Seeds real L0 RSEG v6 objects through the
    //! ingest flush writer, runs the whole `compact_bucket` pipeline over a
    //! `MemoryStore`, and reads the L1 parts' EXEMPLARS sections back with
    //! `ravel-segment`'s own decoder.
    //!
    //! The invariant under test is ADR-0018's overlap harmlessness applied to
    //! exemplars: an L1 object's exemplars are the exact multiset of its
    //! inputs', with only `series_index` remapped. Every assertion here is on
    //! counts, not sets, so any deduplication fails the test.

    use std::collections::BTreeMap;

    use bytes::Bytes;
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_commit::{erasure, keys, signal};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
    use ravel_proto::commit::v1::{
        CompactionInputIdentity, CompactionPart, CompactionRecord, RewriteDrop, RewriteRecord,
    };
    use ravel_segment::{
        ExemplarInput, IngestBounds, ReaderLimits, SegmentIdentity, SegmentWriter, SeriesInputV3,
        SeriesValues, VERSION_V7,
    };
    use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, TenantHash, TenantId};
    use uuid::Uuid;

    use super::*;
    use crate::{CompactorConfig, FixedClock};

    const TENANT: &str = "acme";
    const SHARD: u32 = 7;
    const HOUR: u32 = 495_000;
    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const EPOCH: u64 = 10;
    /// LABEL_DICT and EXEMPLARS section kinds (docs/segment-format.md); named
    /// here as the format contract, as `read.rs` does.
    const LABEL_DICT: u32 = 1;
    const EXEMPLARS: u32 = 10;

    fn tenant_hash() -> TenantHash {
        TenantId::new(TENANT).hash()
    }

    fn bucket() -> Bucket {
        Bucket::new(tenant_hash(), Signal::Metrics, SHARD, HOUR)
    }

    /// Past the seal margin for [`HOUR`] under default config.
    fn sealed_now_ns() -> i64 {
        (i64::from(HOUR) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR
    }

    fn labels(metric: &str) -> LabelSet {
        LabelSet::new(vec![Label {
            name: METRIC_NAME_LABEL.to_string(),
            value: metric.to_string(),
        }])
        .expect("valid labels")
    }

    fn series_id(metric: &str) -> SeriesId {
        SeriesId::compute(&TenantId::new(TENANT), metric, &labels(metric)).expect("series id")
    }

    fn series(metric: &str, samples: &[(i64, f64)]) -> SeriesInputV3 {
        SeriesInputV3 {
            series_id: series_id(metric),
            labels: labels(metric),
            value_kind: ravel_segment::ValueKind::Scalar,
            values: SeriesValues::Scalar(
                samples
                    .iter()
                    .map(|(ts_ns, value)| Sample {
                        ts_ns: *ts_ns,
                        value: *value,
                    })
                    .collect(),
            ),
        }
    }

    /// One exemplar for `metric`, tagged so it is distinguishable after the
    /// round trip: `tag` fills the trace and span ids and rides in an
    /// attribute value.
    fn exemplar(metric: &str, ts_ns: i64, value: f64, tag: u8) -> ExemplarInput {
        ExemplarInput {
            series_id: series_id(metric),
            ts_ns,
            value,
            trace_id: [tag; 16],
            span_id: [tag; 8],
            attrs: vec![("peer".to_string(), format!("svc-{tag}"))],
        }
    }

    /// Seed one L0 input (data object + commit record) through the production
    /// ingest flush writer, so the seeded object's EXEMPLARS section is
    /// byte-for-byte what a real flush would have written.
    async fn seed(
        store: &dyn ObjectStoreBackend,
        seq: u64,
        series: Vec<SeriesInputV3>,
        exemplars: Vec<ExemplarInput>,
    ) -> Bytes {
        let th = tenant_hash();
        let writer_id = Uuid::from_u128(u128::from(seq));
        let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
        let identity = SegmentIdentity {
            tenant_hash: th.0,
            shard: SHARD,
            writer_id: writer_id.to_string(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
        };
        let written =
            SegmentWriter::write_histograms_with_exemplars(series, identity, bounds, exemplars)
                .expect("write L0");
        let content_hash = written.summary.blake3;
        let data_key = keys::data_key(
            &th,
            Signal::Metrics,
            SHARD,
            writer_id,
            EPOCH,
            seq,
            &content_hash,
        )
        .expect("data key");
        store
            .put(&data_key, written.bytes.clone(), PutOptions::default())
            .await
            .expect("put data object");

        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Metrics,
            shard: SHARD,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: seq,
            object_size: written.bytes.len() as u64,
            content_hash,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: u32::from(VERSION_V7),
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("build commit record");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
        written.bytes
    }

    /// The single compaction record in the bucket plus every L1 part's bytes,
    /// in record (ascending series-range) order.
    async fn read_output(store: &dyn ObjectStoreBackend) -> (CompactionRecord, Vec<Bytes>) {
        use prost::Message;
        let b = bucket();
        let prefix =
            keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
                .expect("prefix");
        let metas = list_all(store, &prefix).await.expect("list");
        let mut rec_keys: Vec<String> = metas
            .into_iter()
            .map(|m| m.key)
            .filter(|k| {
                matches!(
                    keys::partition_bucket_entry(k),
                    Ok(keys::BucketEntry::CompactionRecord(_))
                )
            })
            .collect();
        rec_keys.sort();
        assert_eq!(rec_keys.len(), 1, "expected exactly one compaction record");
        let got = store
            .get(&rec_keys[0], GetRange::Full)
            .await
            .expect("get record");
        let record = CompactionRecord::decode(got.data.as_ref()).expect("decode record");
        let mut parts = Vec::new();
        for p in &record.parts {
            let key = keys::reconstruct_l1_part_key(&record, p).expect("part key");
            parts.push(
                store
                    .get(&key, GetRange::Full)
                    .await
                    .expect("get part")
                    .data,
            );
        }
        (record, parts)
    }

    /// One exemplar in the canonical, order-independent form the multiset
    /// assertions compare: the series it names (not its index, which is
    /// object-relative), the timestamp, the value's bit pattern (never `==`:
    /// NaN and -0.0 are significant), both ids, and its attributes.
    type Canon = ([u8; 16], i64, u64, [u8; 16], [u8; 8], Vec<(String, String)>);

    /// Whether an object carries an EXEMPLARS section at all, plus every
    /// record in it canonicalized against the object's own SERIES_IDS
    /// ordering, and the raw `(series_index, ts_ns)` sort keys in stored
    /// order.
    fn read_exemplars(obj: &[u8]) -> (bool, Vec<Canon>, Vec<(u64, i64)>) {
        let limits = ReaderLimits::default();
        let loc = ravel_segment::open_from_full(obj, limits).expect("open object");
        let footer = &loc.footer;
        if !footer.sections.iter().any(|s| s.kind == EXEMPLARS) {
            return (false, Vec::new(), Vec::new());
        }
        let section = |kind: u32| -> &[u8] {
            let s = footer
                .sections
                .iter()
                .find(|s| s.kind == kind)
                .unwrap_or_else(|| panic!("missing section kind {kind}"));
            &obj[s.offset as usize..(s.offset + s.len) as usize]
        };
        let records = ravel_segment::decode_exemplars_section(
            footer,
            section(LABEL_DICT),
            section(EXEMPLARS),
            limits,
        )
        .expect("decode EXEMPLARS");
        // SERIES_IDS order, which is what `series_index` indexes into.
        let entries =
            ravel_segment::decode_catalog_v5(footer, loc.version, obj, limits).expect("catalog");
        let ids: Vec<[u8; 16]> = entries.iter().map(|e| e.entry.series_id.0).collect();

        let keys = records
            .iter()
            .map(|r| (r.series_index, r.ts_ns))
            .collect::<Vec<_>>();
        let canon = records
            .iter()
            .map(|r| {
                let id = ids[usize::try_from(r.series_index).expect("index fits")];
                (
                    id,
                    r.ts_ns,
                    r.value.to_bits(),
                    r.trace_id,
                    r.span_id,
                    r.attrs.clone(),
                )
            })
            .collect();
        (true, canon, keys)
    }

    /// The exemplar multiset of a whole set of objects (inputs or L1 parts),
    /// sorted so two multisets compare directly. A `Vec`, never a set: a
    /// deduplicating compactor must fail these assertions.
    fn canon_multiset(objects: &[Bytes]) -> Vec<Canon> {
        let mut all: Vec<Canon> = Vec::new();
        for obj in objects {
            let (_, canon, _) = read_exemplars(obj);
            all.extend(canon);
        }
        all.sort();
        all
    }

    /// The L0 identity of the input [`seed`] writes for `seq`.
    fn input_identity(seq: u64) -> CompactionInputIdentity {
        CompactionInputIdentity {
            writer_id: Uuid::from_u128(u128::from(seq)).to_string(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        }
    }

    /// One rewrite output part covering `[min_ts, max_ts]`. `tag` fills the
    /// content hash, so the reconstructed part key is distinct per part.
    fn rewrite_part(tag: u8, min_ts: i64, max_ts: i64) -> CompactionPart {
        CompactionPart {
            part_index: 0,
            first_series_id: vec![0u8; 16],
            last_series_id: vec![0xff; 16],
            content_hash: vec![tag; 32],
            object_size: 4096,
            sample_count: 1,
            series_count: 1,
            run_count: 1,
            min_event_ts_ns: min_ts,
            max_event_ts_ns: max_ts,
            segment_format_version: VERSION_V7 as u32,
            declared_column_stats: Vec::new(),
        }
    }

    /// Publish a `RewriteRecord` over `inputs` into the bucket, plus an object
    /// at each of its parts' reconstructed keys, exactly as the erasure pass
    /// publishes one. Returns the record key.
    async fn put_rewrite_record(
        store: &dyn ObjectStoreBackend,
        inputs: Vec<CompactionInputIdentity>,
        parts: Vec<CompactionPart>,
        request_id: Uuid,
        created_unix_ns: i64,
    ) -> String {
        use prost::Message;
        let b = bucket();
        let request_ids = vec![request_id.to_string()];
        let input_set_hash = erasure::compute_rewrite_input_set_hash(&inputs, None, &request_ids);
        let record = RewriteRecord {
            format_version: 1,
            tenant_hash: b.tenant_hash.0.to_vec(),
            signal: signal::to_proto(b.signal) as i32,
            shard: b.shard,
            ingest_hour_bucket: b.ingest_hour_bucket,
            inputs,
            input_set_hash: input_set_hash.to_vec(),
            parts,
            drops: request_ids
                .iter()
                .map(|id| RewriteDrop {
                    request_id: id.clone(),
                    dropped_count: 1,
                })
                .collect(),
            created_unix_ns,
            superseded_record_key: String::new(),
            count_index: None,
        };
        for p in &record.parts {
            let part_key =
                keys::reconstruct_rewrite_part_key(&record, p).expect("rewrite part key");
            store
                .put(
                    &part_key,
                    Bytes::from_static(b"rw-part"),
                    PutOptions::default(),
                )
                .await
                .expect("put rewrite part object");
        }
        let key = keys::rewrite_record_key_for(&record).expect("rewrite record key");
        store
            .put(
                &key,
                record.encode_to_vec().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put rewrite record");
        key
    }

    /// Compaction refuses a bucket that already holds a live erasure rewrite
    /// record. A rewrite's outputs deliberately lack records its inputs
    /// contain, so overlap harmlessness does not hold for it (ADR-0064
    /// decision 3 point 5): a compaction record built from those same L0
    /// inputs would leave the catalog serving two record sets over one bucket,
    /// and a snapshot including both resurrects the erased records through
    /// query-time dedup.
    ///
    /// The guarded production line is the `RewritePresent` early return in
    /// `compact_bucket_scoped`. With that return removed the outcome is
    /// `Compacted { .. }` and the bucket ends the call holding one compaction
    /// record next to the rewrite record.
    #[tokio::test]
    async fn compaction_refuses_a_bucket_holding_a_live_rewrite_record() {
        let store = MemoryStore::new();
        let base = i64::from(HOUR) * NS_PER_HOUR;
        seed(
            &store,
            1,
            vec![series("alpha", &[(base + 1_000, 1.0)])],
            Vec::new(),
        )
        .await;
        seed(
            &store,
            2,
            vec![series("beta", &[(base + 2_000, 2.0)])],
            Vec::new(),
        )
        .await;
        // One erasure rewrite already supersedes both L0 inputs.
        put_rewrite_record(
            &store,
            vec![input_identity(1), input_identity(2)],
            vec![rewrite_part(0x11, base + 1_000, base + 2_000)],
            Uuid::from_u128(0x0E45),
            base + 3_000,
        )
        .await;

        let clock = FixedClock::new(sealed_now_ns());
        let outcome = compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket())
            .await
            .expect("compact");

        assert_eq!(
            outcome,
            CompactionOutcome::RewritePresent,
            "a live rewrite record refuses compaction"
        );
        assert!(
            !matches!(outcome, CompactionOutcome::Compacted { .. }),
            "nothing was compacted"
        );
        let listing = read::list_bucket(&store, &bucket()).await.expect("list");
        assert_eq!(
            listing.compaction_record_keys.len(),
            0,
            "no second record set was published over the rewritten inputs"
        );
        assert_eq!(listing.rewrite_record_keys.len(), 1);
        assert_eq!(
            listing.commit_keys.len(),
            2,
            "both L0 inputs stay live behind the rewrite record"
        );
    }

    /// Seeds two inputs into [`bucket`].
    async fn seed_two(store: &dyn ObjectStoreBackend) {
        let base = i64::from(HOUR) * NS_PER_HOUR;
        for (seq, metric) in [(1, "alpha"), (2, "beta")] {
            let samples = [(base + 1_000, 1.0)];
            seed(store, seq, vec![series(metric, &samples)], Vec::new()).await;
        }
    }

    /// The publish lag config: a 300 s flush lifetime and 30 s of skew.
    fn lag_config(fence: crate::LateCommitFence) -> CompactorConfig {
        CompactorConfig {
            max_flush_lifetime_ns: 300_000_000_000,
            clock_skew_allowance_ns: 30_000_000_000,
            late_commit_fence: fence,
            ..CompactorConfig::default()
        }
    }

    /// Issue #5488: the lag of a published hour, under both fence settings.
    /// The bucket becomes eligible 330 s after its hour ends with the fence
    /// off, and 60 s later, the settle constant, with it on. A run at exactly
    /// 1,234 s past that instant records 1,234 s once. Before it, passes that
    /// published nothing record nothing: one the instant the bucket became
    /// eligible, abandoned at its deadline, and one that was only a dry run.
    /// So a bucket that took two attempts records once, at the second, from
    /// the same start. A pass over the compacted bucket records nothing more.
    #[tokio::test]
    async fn a_published_hour_records_its_lag_once_from_the_instant_it_became_eligible() {
        use crate::LateCommitFence::{Enforce, Off};
        let sec = 1_000_000_000i64;
        for (fence, past_hour_end) in [(Off, 330), (Enforce, 390)] {
            let clock = Arc::new(ravel_cpu_gate::InstantClock::new());
            let (impact, _scope) = crate::unit_impact::UnitImpact::scoped(clock);
            let seen = || {
                let lag = impact.hour_publish_lag(Signal::Metrics);
                (lag.count(), lag.sum_ns)
            };
            let config = lag_config(fence);
            let eligible = (i64::from(HOUR) + 1) * NS_PER_HOUR + past_hour_end * sec;
            let store = MemoryStore::new();
            seed_two(&store).await;

            let first = CompactorConfig {
                max_compaction_lifetime_ns: -1,
                ..config.clone()
            };
            let outcome = compact_bucket(&store, &FixedClock::new(eligible), &first, &bucket())
                .await
                .expect("abandoned");
            assert_eq!(
                outcome,
                CompactionOutcome::Compacted {
                    parts: 0,
                    publish: PublishOutcome::Abandoned,
                },
                "{fence:?}"
            );
            let clock = FixedClock::new(eligible + 1_234 * sec);
            let dry = CompactorConfig {
                dry_run: true,
                ..config.clone()
            };
            compact_bucket(&store, &clock, &dry, &bucket())
                .await
                .expect("dry run");
            assert_eq!(seen(), (0, 0), "{fence:?}: nothing was published");

            let outcome = compact_bucket(&store, &clock, &config, &bucket())
                .await
                .expect("compact");
            assert!(
                matches!(
                    outcome,
                    CompactionOutcome::Compacted {
                        publish: PublishOutcome::Published,
                        ..
                    }
                ),
                "{fence:?}: {outcome:?}"
            );
            assert_eq!(seen(), (1, 1_234_000_000_000), "{fence:?}");

            clock.set(eligible + 9_999 * sec);
            let again = compact_bucket(&store, &clock, &config, &bucket())
                .await
                .expect("again");
            assert_eq!(again, CompactionOutcome::AlreadyCompacted, "{fence:?}");
            assert_eq!(seen(), (1, 1_234_000_000_000), "{fence:?}");
            assert_eq!(impact.hour_publish_lag(Signal::Logs).count(), 0);
        }
    }

    /// Issue #5488: a format migration that publishes over a bucket no
    /// compaction published records no lag.
    #[tokio::test]
    async fn a_migration_records_no_publish_lag() {
        let clock = Arc::new(ravel_cpu_gate::InstantClock::new());
        let (impact, _scope) = crate::unit_impact::UnitImpact::scoped(clock);
        let store = MemoryStore::new();
        seed_two(&store).await;
        let keys = read::list_bucket(&store, &bucket())
            .await
            .expect("list")
            .commit_keys;
        let clock = FixedClock::new(sealed_now_ns());
        let outcome = crate::rewrite::rewrite_and_publish::<RsegCodec>(
            &store,
            &clock,
            &CompactorConfig::default(),
            &bucket(),
            &keys,
            conserve_exact(),
            clock.now_ns(),
        )
        .await
        .expect("migrate");
        assert_eq!(outcome.publish, PublishOutcome::Published);
        assert_eq!(impact.hour_publish_lag(Signal::Metrics).count(), 0);
    }

    /// The acceptance test: the exemplars in the L1 output are
    /// exactly the union (as a multiset) of the inputs', with series indices
    /// remapped into each part's own SERIES_IDS ordering. Series ids are
    /// chosen so the two inputs' orderings differ from the output's, so a
    /// missing remap would surface as a wrong series id rather than passing by
    /// accident.
    #[tokio::test]
    async fn exemplars_survive_compaction_verbatim() {
        let store = MemoryStore::new();
        // Input 1 carries alpha and gamma; input 2 carries beta and gamma. The
        // merged output carries all three, so every input's local series
        // indices differ from the output's.
        let a = seed(
            &store,
            1,
            vec![
                series("alpha", &[(10, 1.0)]),
                series("gamma", &[(10, 3.0), (30, 3.3)]),
            ],
            vec![exemplar("alpha", 10, 1.0, 1), exemplar("gamma", 30, 3.3, 2)],
        )
        .await;
        let b = seed(
            &store,
            2,
            vec![series("beta", &[(20, 2.0)]), series("gamma", &[(40, 3.4)])],
            vec![exemplar("beta", 20, 2.0, 3), exemplar("gamma", 40, 3.4, 4)],
        )
        .await;

        let clock = FixedClock::new(sealed_now_ns());
        let outcome = compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket())
            .await
            .expect("compact");
        assert!(matches!(outcome, CompactionOutcome::Compacted { .. }));

        let (record, parts) = read_output(&store).await;
        assert_eq!(record.level, 1);
        assert_eq!(parts.len(), 1, "small corpus fits one part");

        let expected = canon_multiset(&[a, b]);
        assert_eq!(expected.len(), 4, "the inputs carry four exemplars");
        assert_eq!(
            canon_multiset(&parts),
            expected,
            "L1 exemplars must be the exact multiset of the inputs'"
        );

        // The remap is real: gamma's two exemplars name the same series id,
        // which in the output is a different index than in either input.
        let (_, canon, keys) = read_exemplars(&parts[0]);
        let gamma = series_id("gamma").0;
        assert_eq!(
            canon.iter().filter(|c| c.0 == gamma).count(),
            2,
            "both gamma exemplars survive, from two different inputs"
        );
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted, "records ascending by (series_index, ts_ns)");
    }

    /// Under the `catalog/compaction-swaps-record` mutant a compaction's
    /// record names the max-UUID writer in place of its last input and is
    /// otherwise whole: it decodes, sits at the key its own fields give,
    /// declares the `input_set_hash` of the identities it names (what
    /// seal_divergence recomputes), every part's footer carries that hash (what
    /// the query path's L1 identity check compares), and the parts conserve
    /// the inputs' samples. Only the identity multiset differs.
    #[tokio::test]
    async fn mutant_compaction_swaps_record_publishes_a_self_consistent_record() {
        let Some(_mutant) = crate::publish::tests::scoped_mutant("catalog/compaction-swaps-record")
        else {
            return;
        };
        let store = MemoryStore::new();
        seed(&store, 1, vec![series("alpha", &[(10, 1.0)])], vec![]).await;
        seed(
            &store,
            2,
            vec![series("beta", &[(20, 2.0), (21, 2.1)])],
            vec![],
        )
        .await;
        let clock = FixedClock::new(sealed_now_ns());
        let outcome = compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket())
            .await
            .expect("compact");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "{outcome:?}"
        );

        let (record, parts) = read_output(&store).await;
        let swapped = CompactionInputIdentity {
            writer_id: Uuid::max().to_string(),
            ..input_identity(2)
        };
        assert_eq!(record.inputs, vec![input_identity(1), swapped]);

        let record_key = keys::compaction_record_key_for(&record).expect("record key");
        let stored = store
            .get(&record_key, GetRange::Full)
            .await
            .expect("the record sits at the key its fields give")
            .data;
        let decoded = record::decode_compaction(&stored).expect("the record decodes");
        keys::verify_compaction_record_key(&decoded, &record_key).expect("key matches");
        let declared: [u8; 32] = decoded
            .input_set_hash
            .as_slice()
            .try_into()
            .expect("32-byte hash");
        assert_eq!(
            declared,
            erasure::compute_compaction_input_set_hash(&decoded.inputs),
            "the declared hash is the hash of the identities the record names"
        );
        assert_eq!(parts.len(), decoded.parts.len());
        for (bytes, part) in parts.iter().zip(&decoded.parts) {
            let footer = ravel_segment::open_from_full(bytes, ReaderLimits::default())
                .expect("open part")
                .footer;
            assert_eq!(
                footer.input_set_hash.as_slice(),
                declared.as_slice(),
                "part {}",
                part.part_index
            );
            assert_eq!(footer.part_index, part.part_index);
        }
        assert_eq!(
            decoded.parts.iter().map(|p| p.sample_count).sum::<u64>(),
            3,
            "the parts carry the inputs' three samples"
        );
    }

    /// Two inputs each carrying an exemplar for the same `(series, ts)` with
    /// different trace ids: both reach the output. This is what a retried
    /// write produces (the ingest cap is flush-scoped), and the ADR-0047
    /// 2026-08-03 amendment made equal sort keys legal precisely so the
    /// compactor can encode both. Deduplicating here would make an L1 object
    /// something other than the multiset of its inputs.
    #[tokio::test]
    async fn two_exemplars_sharing_a_series_and_timestamp_both_survive() {
        let store = MemoryStore::new();
        seed(
            &store,
            1,
            vec![series("alpha", &[(10, 1.0)])],
            vec![exemplar("alpha", 10, 1.0, 0xAA)],
        )
        .await;
        seed(
            &store,
            2,
            vec![series("alpha", &[(10, 1.0)])],
            vec![exemplar("alpha", 10, 1.0, 0xBB)],
        )
        .await;

        let clock = FixedClock::new(sealed_now_ns());
        compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket())
            .await
            .expect("compact");
        let (_, parts) = read_output(&store).await;

        let (present, canon, keys) = read_exemplars(&parts[0]);
        assert!(present);
        assert_eq!(canon.len(), 2, "both records survive, not one");
        assert_eq!(
            keys,
            vec![(0, 10), (0, 10)],
            "equal sort keys are legal and are not collapsed"
        );
        let mut traces: Vec<[u8; 16]> = canon.iter().map(|c| c.3).collect();
        traces.sort();
        assert_eq!(traces, vec![[0xAA; 16], [0xBB; 16]]);
    }

    /// Inputs with no exemplars produce parts with no EXEMPLARS section:
    /// absence, not a zero-count section, is how "no exemplars" is represented
    /// (ADR-0047 decision 1).
    #[tokio::test]
    async fn inputs_without_exemplars_produce_a_part_without_the_section() {
        let store = MemoryStore::new();
        seed(&store, 1, vec![series("alpha", &[(10, 1.0)])], Vec::new()).await;
        seed(&store, 2, vec![series("beta", &[(20, 2.0)])], Vec::new()).await;

        let clock = FixedClock::new(sealed_now_ns());
        compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket())
            .await
            .expect("compact");
        let (_, parts) = read_output(&store).await;
        let (present, canon, _) = read_exemplars(&parts[0]);
        assert!(!present, "an L1 part with no exemplars emits no section");
        assert!(canon.is_empty());
    }

    /// A part cap small enough to split forces exemplars to follow their own
    /// series into whichever part carries it: no part may hold an exemplar for
    /// a series it does not carry (that is a writer error, not a silent drop),
    /// and across parts the multiset is still conserved.
    #[tokio::test]
    async fn part_splitting_keeps_each_exemplar_with_its_series() {
        let store = MemoryStore::new();
        let mut seeded = Vec::new();
        for seq in 1..=2u64 {
            let mut batch = Vec::new();
            let mut exemplars = Vec::new();
            for n in 0..8u8 {
                let metric = format!("m{n}");
                batch.push(series(&metric, &[(10 * i64::from(n) + 1, f64::from(n))]));
                exemplars.push(exemplar(
                    &metric,
                    10 * i64::from(n) + 1,
                    f64::from(n),
                    n * 16 + seq as u8,
                ));
            }
            seeded.push(seed(&store, seq, batch, exemplars).await);
        }

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig {
            max_l1_part_bytes: 128,
            ..CompactorConfig::default()
        };
        compact_bucket(&store, &clock, &config, &bucket())
            .await
            .expect("compact");
        let (_, parts) = read_output(&store).await;
        assert!(parts.len() >= 2, "a tiny cap must split into parts");

        assert_eq!(
            canon_multiset(&parts),
            canon_multiset(&seeded),
            "the exemplar multiset is conserved across the split"
        );

        // Each part's records name only series that part carries, and stay
        // ascending after the per-part remap.
        for part in &parts {
            let limits = ReaderLimits::default();
            let loc = ravel_segment::open_from_full(part, limits).expect("open part");
            let entries = ravel_segment::decode_catalog_v5(&loc.footer, loc.version, part, limits)
                .expect("catalog");
            let ids: BTreeMap<[u8; 16], ()> =
                entries.iter().map(|e| (e.entry.series_id.0, ())).collect();
            let (_, canon, keys) = read_exemplars(part);
            for c in &canon {
                assert!(
                    ids.contains_key(&c.0),
                    "a part must not carry an exemplar for a series it lacks"
                );
            }
            let mut sorted = keys.clone();
            sorted.sort();
            assert_eq!(keys, sorted, "records ascending by (series_index, ts_ns)");
        }
    }

    /// Exemplars on the sparse-catalog decode path.
    ///
    /// `read.rs` routes an input whose object carries the sparse sections
    /// (SERIES_IDX + SERIES_META_CHUNKS) to the whole-object `decode_catalog_v5`
    /// via `catalog_is_sparse` -- presence-signalled since #311, not the old
    /// `series_count >= V5_SPARSE_THRESHOLD` test. A 4096+-series object takes
    /// the sparse form, and every other test here (and `ravel-ingest`'s
    /// `exemplar_flush.rs`) stays far below that, so the chunked decoder is the
    /// only one exercised for exemplars. Exemplar
    /// `series_index` resolution depends on the decoder returning entries in
    /// SERIES_IDS order; if a future change to the sparse decoder broke that,
    /// every exemplar here would resolve to the wrong series while the smaller
    /// tests still passed. This drives two inputs that each cross the threshold
    /// (4096 distinct series, one exemplar apiece) and asserts the L1 output's
    /// exemplars are the exact multiset of the inputs', which pins the resolved
    /// series ids on both the sparse input decode and the merge remap.
    #[tokio::test]
    async fn sparse_catalog_path_exemplars_resolve_to_same_series() {
        // At the threshold exactly, so each input's own catalog decodes through
        // the sparse (whole-object) path, not the chunked one.
        const N: usize = ravel_segment::V5_SPARSE_THRESHOLD as usize;

        let start = std::time::Instant::now();
        let store = MemoryStore::new();

        // Two inputs carrying disjoint series ranges, so the merged output's
        // SERIES_IDS ordering differs from either input's local ordering and the
        // per-part remap is non-trivial (not the identity).
        let mut seeded = Vec::new();
        for seq in 1..=2u64 {
            let base = (seq as usize - 1) * N;
            let mut batch = Vec::with_capacity(N);
            let mut exemplars = Vec::with_capacity(N);
            for i in 0..N {
                let n = base + i;
                let metric = format!("m{n:05}");
                let ts = n as i64 + 1;
                batch.push(series(&metric, &[(ts, n as f64)]));
                exemplars.push(exemplar(&metric, ts, n as f64, (n % 251) as u8));
            }
            seeded.push(seed(&store, seq, batch, exemplars).await);
        }

        // Each seeded input really is on the sparse branch.
        for obj in &seeded {
            let loc = ravel_segment::open_from_full(obj, ReaderLimits::default()).expect("open");
            assert!(
                loc.footer.series_count >= ravel_segment::V5_SPARSE_THRESHOLD,
                "input must cross the sparse threshold to exercise the sparse decode"
            );
        }

        let clock = FixedClock::new(sealed_now_ns());
        compact_bucket(&store, &clock, &CompactorConfig::default(), &bucket())
            .await
            .expect("compact");
        let (_, parts) = read_output(&store).await;

        let expected = canon_multiset(&seeded);
        assert_eq!(
            expected.len(),
            2 * N,
            "inputs carry one exemplar per series"
        );
        assert_eq!(
            canon_multiset(&parts),
            expected,
            "L1 exemplars from a sparse-catalog input must resolve to the same \
             series ids as the inputs'"
        );

        eprintln!(
            "sparse_catalog_path_exemplars_resolve_to_same_series: {} series, {} exemplars, {:?}",
            2 * N,
            2 * N,
            start.elapsed()
        );
    }

    /// A `tracing` writer into a shared buffer.
    #[derive(Clone, Default)]
    pub(super) struct Captured(pub(super) std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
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

    /// Noting one skipped object twice counts it once and warns once: the
    /// second note finds the key already remembered and returns before the
    /// counter and the warning. With that guard gone (the early `return` on
    /// `skipped.keys.insert` in `note_skipped_input`), the counter moves by 2
    /// and two warnings are written.
    #[test]
    fn noting_one_skipped_object_twice_counts_and_warns_once() {
        let log = Captured::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        let logs = Bucket::new(tenant_hash(), Signal::Logs, SHARD, HOUR);
        let key = format!("noting-twice-{}", Uuid::new_v4());
        let reason = CompactionInputSkipReason::UnwritableStreamAttrs;
        let before = compaction_inputs_skipped_total(Signal::Logs, reason);

        tracing::subscriber::with_default(subscriber, || {
            note_skipped_input(&logs, &key, reason, "first refusal");
            note_skipped_input(&logs, &key, reason, "second refusal");
        });

        assert_eq!(
            compaction_inputs_skipped_total(Signal::Logs, reason) - before,
            1,
            "the object counts once"
        );
        let bytes = log.0.lock().expect("log buffer lock").clone();
        let warnings: Vec<String> = String::from_utf8_lossy(&bytes)
            .lines()
            .filter(|l| l.contains("compaction skipped an input object") && l.contains(&key))
            .map(str::to_string)
            .collect();
        assert_eq!(warnings.len(), 1, "one warning: {warnings:?}");
        assert!(warnings[0].contains("first refusal"), "{}", warnings[0]);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod pacing_tests {
    //! Issue #4927: the deadline checks that end a unit once it can no longer
    //! publish inside `max_compaction_lifetime`, and the admission rule that
    //! defers a unit whose run would push an estimate past the safety
    //! fraction of it.

    use std::collections::BTreeSet;
    use std::sync::Arc;

    use bytes::Bytes;
    use ravel_commit::keys;
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
    use ravel_object_store::fault::{
        FaultPlan, FaultStore, GateHandle, Occurrence, Op, Sequence, SequenceStep,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_types::logstream::{AttrValue, LogStreamId, log_stream_id};
    use ravel_types::{TenantHash, TenantId};
    use uuid::Uuid;

    use super::*;
    use crate::FixedClock;
    use crate::build::OUTPUT_FORMAT_VERSION;
    use crate::request_ledger::{PrespillStep, RequestLedger, RunRequestReport};

    mod record_keep;

    const SHARD: u32 = 7;
    const HOUR: u32 = 495_000;
    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const EPOCH: u64 = 10;
    /// The key fragment of every L1 part and of nothing else this crate PUTs.
    const PART_KEY: &str = "/l1/";

    fn tenant_hash() -> TenantHash {
        TenantId::new("pacing").hash()
    }

    fn logs_bucket(shard: u32) -> Bucket {
        Bucket::new(tenant_hash(), Signal::Logs, shard, HOUR)
    }

    /// Past the seal margin for [`HOUR`] under default config.
    fn sealed_now_ns() -> i64 {
        (i64::from(HOUR) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR
    }

    /// A clock at `base_ns` until `trip` holds for the run's ledger, then
    /// past the lifetime: the deadline is crossed at the first check after
    /// the run reaches the state `trip` names.
    struct TripClock {
        base_ns: i64,
        past_ns: i64,
        ledger: RequestLedger,
        trip: fn(&RunRequestReport) -> bool,
    }

    impl Clock for TripClock {
        fn now_ns(&self) -> i64 {
            if (self.trip)(&self.ledger.report()) {
                self.past_ns
            } else {
                self.base_ns
            }
        }
    }

    fn record(stream: u32, ts: i64, body: &str) -> LogRecord {
        let res = vec![(
            "service.name".to_string(),
            AttrValue::Str(format!("svc{stream}")),
        )];
        LogRecord {
            stream_id: log_stream_id(&res, "scope", "1", &[]),
            stream_attrs: stream_attrs_bytes(&res, "scope", "1", &[]),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: body.into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![("k".to_string(), AttrValue::I64(ts))],
        }
    }

    /// Seed one L0 input as writer `writer`, exactly as the ingest log shard
    /// would: the object, then its commit record.
    async fn seed_input(
        store: &dyn ObjectStoreBackend,
        shard: u32,
        writer: u32,
        records: &[LogRecord],
        cfg: RlogConfig,
    ) {
        seed_input_at(store, shard, HOUR, writer, records, cfg).await;
    }

    /// [`seed_input`] into ingest hour `hour`.
    async fn seed_input_at(
        store: &dyn ObjectStoreBackend,
        shard: u32,
        hour: u32,
        writer: u32,
        records: &[LogRecord],
        cfg: RlogConfig,
    ) {
        let th = tenant_hash();
        let writer_id = Uuid::from_u128(u128::from(writer) + 1);
        let seq = u64::from(writer) + 1;
        let identity = ObjectIdentity {
            tenant_hash: th.0,
            shard,
            writer_id: writer_id.into_bytes(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        };
        let mut w = RlogWriter::new(cfg, identity);
        for r in records {
            w.push(r.clone()).expect("push");
        }
        let bytes = Bytes::from(w.finish().expect("finish L0"));
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
        let data_key = keys::data_key(
            &th,
            Signal::Logs,
            shard,
            writer_id,
            EPOCH,
            seq,
            &content_hash,
        )
        .expect("data key");
        store
            .put(&data_key, bytes.clone(), PutOptions::default())
            .await
            .expect("put data");
        let streams: BTreeSet<LogStreamId> = records.iter().map(|r| r.stream_id).collect();
        let created = i64::from(hour) * NS_PER_HOUR + (seq as i64) * 1_000_000;
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Logs,
            shard,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: records.len() as u64,
            series_count: streams.len() as u64,
            min_event_ts_ns: records.iter().map(|r| r.ts_ns).min().expect("records"),
            max_event_ts_ns: records.iter().map(|r| r.ts_ns).max().expect("records"),
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: OUTPUT_FORMAT_VERSION,
            created_unix_ns: created,
            ingest_hour_bucket: hour,
        })
        .expect("build commit record");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit");
    }

    /// `inputs` inputs of `rows` records each, over `streams` streams.
    async fn seed_bucket(
        store: &dyn ObjectStoreBackend,
        shard: u32,
        inputs: u32,
        rows: u32,
        streams: u32,
    ) {
        for i in 0..inputs {
            let records: Vec<LogRecord> = (0..rows)
                .map(|k| {
                    record(
                        k % streams,
                        1_000 + i64::from(k) * 10 + i64::from(i % 3),
                        &format!("in{i} k{k}"),
                    )
                })
                .collect();
            seed_input(store, shard, i, &records, RlogConfig::default()).await;
        }
    }

    /// The ADR-3853 two-level fixture: 60 inputs of 40 streams, one record
    /// per stream, each input one block carrying all 40 streams.
    async fn seed_two_level(store: &dyn ObjectStoreBackend) {
        let cfg = RlogConfig {
            block_target_records: 40,
            group_target_blocks: 1024,
            ..RlogConfig::default()
        };
        for i in 0..60u32 {
            let records: Vec<LogRecord> = (0..40u32)
                .map(|s| record(s, 1_000 + i64::from(i % 3), &format!("in{i} s{s}")))
                .collect();
            seed_input(store, SHARD, i, &records, cfg).await;
        }
    }

    fn two_level_config(ceiling: u64, scratch_dir: std::path::PathBuf) -> CompactorConfig {
        CompactorConfig {
            rlog_l1_part_memory_target_bytes: Some(4096),
            merge_resident_ceiling_bytes: Some(ceiling),
            rlog_run_memory_target_bytes: 8192,
            rlog_run_block_target_records: 40,
            scratch_dir: Some(scratch_dir),
            geometry_floor_decoded_rows: 0,
            rlog_scatter_route: false,
            ..CompactorConfig::default()
        }
    }

    fn fresh_scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ravel-maintain-pacing-{}-{name}",
            std::process::id()
        ));
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("clear {}: {e}", dir.display()),
        }
        dir
    }

    /// A store that counts every part PUT in sequence 0.
    fn counting_store() -> FaultStore<MemoryStore> {
        FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_sequence(
                Sequence::new(Op::Put)
                    .with_key_contains(PART_KEY)
                    .with_steps(vec![SequenceStep::Passthrough; 10_000]),
            ),
        )
    }

    /// The two-level fixture's unit ceiling: under it the single-level plan
    /// is a cursor merge D0 refuses, and the two-level checks pass.
    const TWO_LEVEL_CEILING: u64 = 512 << 10;

    const ABANDONED: CompactionOutcome = CompactionOutcome::Compacted {
        parts: 0,
        publish: PublishOutcome::Abandoned,
    };

    /// Compact the logs bucket at `shard` under `config` with a [`TripClock`]
    /// that crosses the lifetime once `trip` holds, installed both as the
    /// run's clock and as the pacing clock. Returns the outcome and the run's
    /// ledger report.
    async fn compact_tripped(
        store: &dyn ObjectStoreBackend,
        config: CompactorConfig,
        trip: fn(&RunRequestReport) -> bool,
    ) -> (CompactionOutcome, RunRequestReport) {
        let ledger = RequestLedger::new();
        let clock = Arc::new(TripClock {
            base_ns: sealed_now_ns(),
            past_ns: sealed_now_ns() + config.max_compaction_lifetime_ns + 1,
            ledger: ledger.clone(),
            trip,
        });
        let config = CompactorConfig {
            request_ledger: Some(ledger.clone()),
            unit_pacing: Some(Arc::new(UnitPacing::new(clock.clone()))),
            ..config
        };
        let outcome = compact_bucket(store, clock.as_ref(), &config, &logs_bucket(SHARD))
            .await
            .expect("compact");
        (outcome, ledger.report())
    }

    fn never(_: &RunRequestReport) -> bool {
        false
    }

    fn records_read(report: &RunRequestReport) -> bool {
        report.record_read.requests > 0
    }

    fn blocks_read(report: &RunRequestReport) -> bool {
        report.block_read.requests > 0
    }

    fn level1_written(report: &RunRequestReport) -> bool {
        report.scratch_writes > 0
    }

    /// The clock crosses the lifetime once the input records are read: the
    /// run stops at the check after the plan, so it reads no catalog and
    /// PUTs no part, and counts `after_plan`. A publish-only check would PUT
    /// every part first; the control run shows this fixture PUTs parts.
    #[tokio::test]
    async fn deadline_crossed_after_the_plan_puts_no_part() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let control = counting_store();
        seed_bucket(&control, SHARD, 3, 50, 4).await;
        let (outcome, _) = compact_tripped(&control, CompactorConfig::default(), never).await;
        assert!(
            matches!(
                outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "{outcome:?}"
        );
        assert!(control.sequence_progress(0) > 0, "the control PUTs parts");

        let store = counting_store();
        seed_bucket(&store, SHARD, 3, 50, 4).await;
        let before = compaction_deadline_abandoned_total(DeadlineAbandonReason::AfterPlan);
        let (outcome, report) =
            compact_tripped(&store, CompactorConfig::default(), records_read).await;
        assert_eq!(outcome, ABANDONED);
        assert_eq!(store.sequence_progress(0), 0, "part PUTs");
        assert_eq!(report.part_put.requests, 0);
        assert_eq!(report.catalog_read.requests, 0, "no catalog read");
        assert_eq!(report.block_read.requests, 0, "no block read");
        assert_eq!(
            compaction_deadline_abandoned_total(DeadlineAbandonReason::AfterPlan) - before,
            1
        );
    }

    /// The clock crosses the lifetime once the merge has read a block: the
    /// check before the part PUT stops the run with no part PUT and counts
    /// `before_part_put`.
    #[tokio::test]
    async fn deadline_crossed_mid_merge_puts_no_part() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = counting_store();
        seed_bucket(&store, SHARD, 3, 50, 4).await;
        let before = compaction_deadline_abandoned_total(DeadlineAbandonReason::BeforePartPut);
        let (outcome, report) =
            compact_tripped(&store, CompactorConfig::default(), blocks_read).await;
        assert_eq!(outcome, ABANDONED);
        assert!(report.block_read.requests > 0, "the merge ran");
        assert_eq!(store.sequence_progress(0), 0, "part PUTs");
        assert_eq!(report.part_put.requests, 0);
        assert_eq!(
            compaction_deadline_abandoned_total(DeadlineAbandonReason::BeforePartPut) - before,
            1
        );
    }

    /// The clock crosses the lifetime once level 1 has written a run: the
    /// check between the levels stops the run before level 2 reads a run
    /// back or PUTs a part, and counts `between_levels`. Without that check
    /// the part PUT check would still stop it, but only after level 2 read
    /// the runs (`scratch_read_bytes` > 0).
    #[tokio::test]
    async fn deadline_crossed_between_levels_runs_no_level_two() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let dir = fresh_scratch("control");
        let control = counting_store();
        seed_two_level(&control).await;
        let (outcome, report) = compact_tripped(
            &control,
            two_level_config(TWO_LEVEL_CEILING, dir.clone()),
            never,
        )
        .await;
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            matches!(
                outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "{outcome:?}"
        );
        assert!(report.scratch_writes > 0, "two levels: {report:?}");
        assert!(report.scratch_read_bytes > 0, "level 2 read the runs");

        let dir = fresh_scratch("between");
        let store = counting_store();
        seed_two_level(&store).await;
        let before = compaction_deadline_abandoned_total(DeadlineAbandonReason::BetweenLevels);
        let (outcome, report) = compact_tripped(
            &store,
            two_level_config(TWO_LEVEL_CEILING, dir.clone()),
            level1_written,
        )
        .await;
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(outcome, ABANDONED);
        assert!(report.scratch_writes > 0, "level 1 ran");
        assert_eq!(report.scratch_read_bytes, 0, "level 2 read no run");
        assert_eq!(store.sequence_progress(0), 0, "part PUTs");
        assert_eq!(report.part_put.requests, 0);
        assert_eq!(
            compaction_deadline_abandoned_total(DeadlineAbandonReason::BetweenLevels) - before,
            1
        );
    }

    /// Every pre-spill step after the claim, in the order a logs rewrite of L0
    /// inputs ends them.
    const REWRITE_STEPS: [PrespillStep; 11] = [
        PrespillStep::AdmitAndClaim,
        PrespillStep::ValidateAndHash,
        PrespillStep::InputSetCheckpoint,
        PrespillStep::CatalogLoad,
        PrespillStep::UnwritableCheck,
        PrespillStep::FieldUnion,
        PrespillStep::StreamUnion,
        PrespillStep::DeclaredSchema,
        PrespillStep::BloomScope,
        PrespillStep::PlanRowGroups,
        PrespillStep::PlanStreams,
    ];

    /// Each route that logs the latency line ends its pre-spill steps in this
    /// order and no others: a compaction single-level and in two levels, whose
    /// own merge plans add none, a format migration, which reads the records
    /// before and after its claim, a rewrite driven directly, which lists
    /// nothing, and a force 2 re-encode, which checks no input's writability.
    ///
    /// Fails when any `note_prespill` call on a route is removed or moved past
    /// another, and against a two-level merge that hands its own plans the
    /// ledger.
    #[tokio::test]
    async fn each_logs_route_ends_its_prespill_steps_in_order() {
        use PrespillStep::{Gates, Listing, RecordReads, UnwritableCheck};
        let clock = FixedClock::new(sealed_now_ns());
        let ledger = RequestLedger::new();
        let with_ledger = |config: CompactorConfig| CompactorConfig {
            request_ledger: Some(ledger.clone()),
            ..config
        };
        let config = with_ledger(CompactorConfig {
            reencode_writer_enabled: true,
            ..CompactorConfig::default()
        });
        let after = |head: &[PrespillStep]| [head, &REWRITE_STEPS[..]].concat();
        let compacted = after(&[Listing, Gates, RecordReads]);

        let dir = fresh_scratch("prespill");
        let store = MemoryStore::new();
        seed_two_level(&store).await;
        let two_level = with_ledger(two_level_config(TWO_LEVEL_CEILING, dir.clone()));
        compact_bucket(&store, &clock, &two_level, &logs_bucket(SHARD))
            .await
            .expect("two-level compaction");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            ledger.report().scratch_writes > 0,
            "it merged in two levels"
        );
        assert_eq!(ledger.prespill_steps(), compacted, "two-level");

        let store = MemoryStore::new();
        seed_bucket(&store, SHARD, 3, 20, 2).await;
        let migrated = crate::rewrite::migrate_bucket_format(
            &store,
            &clock,
            &CompactorConfig {
                dry_run: true,
                ..config.clone()
            },
            &logs_bucket(SHARD),
            u32::MAX,
        )
        .await
        .expect("migrate");
        assert!(
            matches!(migrated, crate::MigrateOutcome::Rewritten { .. }),
            "{migrated:?}"
        );
        assert_eq!(
            ledger.prespill_steps(),
            after(&[
                Listing,
                Gates,
                RecordReads,
                PrespillStep::AdmitAndClaim,
                RecordReads
            ]),
            "migration"
        );

        let commit_keys = list_bucket_with_ledger(&store, &logs_bucket(SHARD), None)
            .await
            .expect("list")
            .commit_keys;
        crate::rewrite::rewrite_and_publish::<RlogCodec>(
            &store,
            &clock,
            &CompactorConfig {
                dry_run: true,
                ..config.clone()
            },
            &logs_bucket(SHARD),
            &commit_keys,
            conserve_exact(),
            clock.now_ns(),
        )
        .await
        .expect("direct rewrite");
        assert_eq!(
            ledger.prespill_steps(),
            after(&[Gates, RecordReads]),
            "direct rewrite"
        );

        compact_bucket(&store, &clock, &config, &logs_bucket(SHARD))
            .await
            .expect("compaction");
        assert_eq!(ledger.report().scratch_writes, 0);
        assert_eq!(ledger.prespill_steps(), compacted, "single-level");

        let listing = list_bucket_with_ledger(&store, &logs_bucket(SHARD), None)
            .await
            .expect("list");
        let [key] = &listing.compaction_record_keys[..] else {
            panic!("one compaction record: {listing:?}");
        };
        let stored = store
            .get(key, ravel_object_store::GetRange::Full)
            .await
            .expect("record");
        let mut stamped = record::decode_compaction(&stored.data).expect("decode");
        for part in &mut stamped.parts {
            part.segment_format_version = crate::rlog::OUTPUT_FORMAT_VERSION - 1;
        }
        store
            .put(
                key,
                record::encode_compaction(&stamped),
                PutOptions::default(),
            )
            .await
            .expect("stamp the record below target");
        let reencoded =
            crate::rewrite::reencode_compaction_parts(&store, &clock, &config, &logs_bucket(SHARD))
                .await
                .expect("re-encode");
        assert!(
            matches!(reencoded, crate::rewrite::ReencodeOutcome::Reencoded { .. }),
            "{reencoded:?}"
        );
        let mut expected = compacted;
        expected.retain(|step| *step != UnwritableCheck);
        assert_eq!(ledger.prespill_steps(), expected, "re-encode");
    }

    const LIFETIME_SECS: f64 = 3_600.0;
    const BUDGET: u64 = 21_474_836_480;

    /// Asserts `measured / predicted` sits in the model's band.
    fn in_band(measured_secs: f64, predicted_secs: f64) {
        let ratio = measured_secs / predicted_secs;
        assert!(
            (UNIT_MODEL_BAND_LOW..=UNIT_MODEL_BAND_HIGH).contains(&ratio),
            "measured {measured_secs} / predicted {predicted_secs} = {ratio}"
        );
    }

    fn close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 0.1,
            "{actual} against {expected}"
        );
    }

    /// Runs A to F of issue #3853 with the exact inputs the doc comment's
    /// table states: each prediction on the right side of the lifetime (C,
    /// D and E past it; A, B and F under the 2,160 s default limit) and in
    /// the band of its measurement. An estimate that ignores `W2` (level 2
    /// priced at `W1`) predicts A at 1,148 s and C at 1,562 s, under the
    /// lifetime, and fails here.
    #[test]
    fn model_reproduces_runs_a_to_f() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        // A: n2d-standard-32, one unit, W1 7, W2 4: 24.5 min.
        let a = estimate_unit_wall_secs(114_022_374, 7, 4, 32);
        close(a, 1_552.3);
        assert!(a < limit, "A {a}");
        in_band(24.5 * 60.0, a);
        // B: n2d-standard-8, one unit, W1 6, W2 5: 25.0 min.
        let b = estimate_unit_wall_secs(114_022_374, 6, 5, 8);
        close(b, 1_448.6);
        assert!(b < limit, "B {b}");
        in_band(25.0 * 60.0, b);
        // C: n2d-standard-32, four units, 8 cores each, W1 4, W2 1: abandoned
        // at publish after 3,929 to 4,119 s.
        let c = estimate_unit_wall_secs(92_000_000, 4, 1, 8);
        close(c, 3_846.0);
        assert!(c > LIFETIME_SECS, "C {c}");
        in_band(3_929.0, c);
        in_band(4_119.0, c);
        // D: n2d-standard-8, four units, 2 cores each, W2 2 (W1 at most 2):
        // 85 to 90 min.
        let d = estimate_unit_wall_secs(117_000_000, 2, 2, 2);
        close(d, 3_870.6);
        assert!(d > LIFETIME_SECS, "D {d}");
        in_band(85.0 * 60.0, d);
        in_band(90.0 * 60.0, d);
        // E: n2d-standard-16, four units, 4 cores each, W2 1, W1 at its
        // share, the count that predicts least: not finished after 87 min.
        let e = estimate_unit_wall_secs(117_000_000, 4, 1, 4);
        close(e, 4_891.1);
        assert!(e > LIFETIME_SECS, "E {e}");
        assert!(87.0 * 60.0 / e >= UNIT_MODEL_BAND_LOW, "E {e}");
        // F: n2d-standard-32, two processes each with the whole budget,
        // counts as A's: 17.3 to 17.9 min.
        for (rows, predicted) in [(114_000_000, 1_552.0), (119_000_000, 1_620.1)] {
            let f = estimate_unit_wall_secs(rows, 7, 4, 32);
            close(f, predicted);
            assert!(f < limit, "F {f}");
            in_band(17.3 * 60.0, f);
            in_band(17.9 * 60.0, f);
        }
        // The plan term: run A's 98 s.
        close(114_022_374.0 * UNIT_MODEL_PLAN_WALL_US_PER_ROW / 1e6, 98.1);
        // More level-2 workers, shorter unit; capped by the share.
        assert!(estimate_unit_wall_secs(92_000_000, 4, 3, 16) < c);
        assert_eq!(
            estimate_unit_wall_secs(92_000_000, 4, 9, 4).to_bits(),
            estimate_unit_wall_secs(92_000_000, 4, 5, 4).to_bits()
        );
    }

    /// The five route units of issue #3853 comment 7658540811, at 2 spill
    /// and 2 range workers on a share of 2: each prediction is the doc
    /// comment's figure, and spill plus build as measured is 0.96 to 0.99
    /// of it. Each constant is the largest per-row figure of the five,
    /// wall seconds x 2 workers / rows, rounded up to one decimal.
    #[test]
    fn route_model_reproduces_the_five_measured_units() {
        let mut spill_max: f64 = 0.0;
        let mut build_max: f64 = 0.0;
        for (rows, spill_secs, build_secs, predicted, ratio) in [
            (61_378_050, 388.6, 223.0, 635.3, 0.96),
            (62_922_314, 409.2, 237.4, 651.2, 0.99),
            (63_889_905, 415.9, 238.8, 661.3, 0.99),
            (63_117_280, 407.0, 233.7, 653.3, 0.98),
            (105_493_203, 669.5, 383.5, 1_091.9, 0.96),
        ] {
            let estimate = estimate_route_secs(rows, 2, 2, 2);
            close(estimate, predicted);
            let measured: f64 = spill_secs + build_secs;
            assert!(
                ((measured / estimate) - ratio).abs() < 0.005,
                "{rows}: {measured} / {estimate}"
            );
            spill_max = spill_max.max(spill_secs * 2.0 / rows as f64 * 1e6);
            build_max = build_max.max(build_secs * 2.0 / rows as f64 * 1e6);
        }
        let rounded_up = |x: f64| (x * 10.0).ceil() / 10.0;
        close(spill_max, 13.02);
        close(build_max, 7.55);
        assert_eq!(
            rounded_up(spill_max).to_bits(),
            ROUTE_MODEL_SPILL_WORKER_US_PER_ROW.to_bits()
        );
        assert_eq!(
            rounded_up(build_max).to_bits(),
            ROUTE_MODEL_BUILD_WORKER_US_PER_ROW.to_bits()
        );
    }

    /// The budgeted model on the five route units of issue #3853 comment
    /// 7658540811, at 2 spill workers on a share of 2. Each prediction is
    /// [`estimate_budgeted_route_secs`]'s doc comment figure, `rows x (13.1
    /// / 2 + 20.1 / 2)` microseconds, which is 16.6 per row: 61,378,050
    /// rows x 16.6 = 1,018.9 s. Spill plus build as measured, on builds
    /// with no CPU budget, is 0.60 to 0.62 of it.
    #[test]
    fn budgeted_route_model_prices_the_five_measured_units() {
        for (rows, spill_secs, build_secs, predicted, ratio) in [
            (61_378_050, 388.6, 223.0, 1_018.9, 0.60),
            (62_922_314, 409.2, 237.4, 1_044.5, 0.62),
            (63_889_905, 415.9, 238.8, 1_060.6, 0.62),
            (63_117_280, 407.0, 233.7, 1_047.7, 0.61),
            (105_493_203, 669.5, 383.5, 1_751.2, 0.60),
        ] {
            let estimate = estimate_budgeted_route_secs(rows, 2, 2);
            close(estimate, predicted);
            assert_eq!(
                estimate.to_bits(),
                (rows as f64 * 13.1 / 2.0 / 1e6 + rows as f64 * 20.1 / 2.0 / 1e6).to_bits(),
                "{rows}"
            );
            let measured: f64 = spill_secs + build_secs;
            assert!(
                ((measured / estimate) - ratio).abs() < 0.005,
                "{rows}: {measured} / {estimate}"
            );
        }
    }

    /// The budgeted build constant is the measured unit's CPU cost per row
    /// (issue #3853 comment 7708324800): 255.8 s reading + 16.3 ordering +
    /// 153.1 appending + 28.2 cutting + 923.3 encoding = 1,376.7
    /// core-seconds, over 68,539,087 rows 20.086 core-microseconds per row,
    /// rounded up to one decimal, 20.1. Over a share of 3 the budgeted
    /// build term is 68,539,087 x 20.1 / 3 = 459.21 s, the budgeted
    /// estimate at 3 spill workers less its spill term of 68,539,087 x 13.1
    /// / 3 = 299.29 s. The unit's build, with no budget, took 263 s, 0.573
    /// of the term. The model for a unit with no budget gives that build,
    /// at 3 range workers, 68,539,087 x 7.6 / 3 = 173.63 s.
    #[test]
    fn budgeted_route_model_build_term_is_the_measured_units_core_cost() {
        const ROWS: u64 = 68_539_087;
        let within = |actual: f64, expected: f64, tolerance: f64| {
            assert!(
                (actual - expected).abs() < tolerance,
                "{actual} against {expected}"
            );
        };
        let core_secs: f64 = 255.8 + 16.3 + 153.1 + 28.2 + 923.3;
        within(core_secs, 1_376.7, 1e-9);
        let per_row = core_secs / ROWS as f64 * 1e6;
        within(per_row, 20.086, 0.001);
        assert_eq!(
            ((per_row * 10.0).ceil() / 10.0).to_bits(),
            ROUTE_MODEL_BUDGETED_BUILD_CORE_US_PER_ROW.to_bits()
        );
        assert_eq!(
            ROUTE_MODEL_BUDGETED_BUILD_CORE_US_PER_ROW.to_bits(),
            20.1_f64.to_bits()
        );
        let spill = ROWS as f64 * ROUTE_MODEL_SPILL_WORKER_US_PER_ROW / 3.0 / 1e6;
        within(spill, 299.29, 0.01);
        let build = estimate_budgeted_route_secs(ROWS, 3, 3) - spill;
        within(build, 459.21, 0.01);
        within(263.0 / build, 0.573, 0.001);
        let unbudgeted_build = estimate_route_secs(ROWS, 3, 3, 3) - spill;
        within(unbudgeted_build, 173.63, 0.01);
    }

    /// The rows of shard 1's unit in issue #3853 comment 7658540811.
    const MEASURED_ROWS: u64 = 109_822_045;

    /// A run's config with unit admission on, `elapsed_secs` into a run of
    /// `lifetime_ns`. With `abandoned`, the run has already recorded its
    /// first abandon, so a check counts nothing on the process-wide abandon
    /// counters other tests read.
    fn admitted_run(elapsed_secs: i64, lifetime_ns: i64, abandoned: bool) -> CompactorConfig {
        let clock = Arc::new(FixedClock::new(elapsed_secs * 1_000_000_000));
        let pacing = UnitPacing::new(clock.clone())
            .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8));
        CompactorConfig {
            max_compaction_lifetime_ns: lifetime_ns,
            unit_pacing: Some(Arc::new(pacing)),
            run_deadline: Some(RunDeadline {
                clock,
                start_ns: 0,
                lifetime_ns,
                bucket: logs_bucket(SHARD),
                abandoned: Arc::new(std::sync::atomic::AtomicBool::new(abandoned)),
                route_priced: false,
            }),
            ..CompactorConfig::default()
        }
    }

    fn route_check(
        config: &CompactorConfig,
        rows: u64,
        spill_workers: usize,
        range_workers: usize,
    ) -> Option<EstimatePastLifetime> {
        route_estimate_past_lifetime(config, rows, spill_workers, range_workers, 2)
    }

    /// Issue #3853 comment 7658540811: the two-level model refused shard
    /// 1's unit of 109,822,045 rows at 2 spill and 2 range workers on a
    /// share of 2, 111.4 s into its run, for a finish of 3,650,131 ms. The
    /// route model prices its spill and build at 1,136.65816575 s, so 112 s
    /// into the run under the default hour the route's check does not
    /// refuse it.
    #[test]
    fn route_check_admits_the_measured_unit() {
        let lifetime_ns = CompactorConfig::default().max_compaction_lifetime_ns;
        assert_eq!(lifetime_ns, 3_600_000_000_000);
        assert_eq!(
            estimate_route_secs(MEASURED_ROWS, 2, 2, 2).to_bits(),
            1_136.658_165_75_f64.to_bits()
        );
        let config = admitted_run(112, lifetime_ns, false);
        assert_eq!(
            route_check(&config, MEASURED_ROWS, 2, 2),
            None,
            "the route finishes the measured unit inside its lifetime"
        );
    }

    /// A unit too large for the route to finish is still refused, with the
    /// model's finish. At 2 and 2 workers 112 s into the default hour,
    /// 338,000,000 rows finish at 3,610,300 ms and are refused;
    /// 337,000,000 finish at 3,599.95 s and are not. The check records no
    /// abandon on the run.
    #[test]
    fn route_check_refuses_a_unit_past_its_lifetime_by_size() {
        let lifetime_ns = CompactorConfig::default().max_compaction_lifetime_ns;
        let config = admitted_run(112, lifetime_ns, false);
        assert_eq!(
            route_check(&config, 338_000_000, 2, 2),
            Some(EstimatePastLifetime {
                finish_ms: 3_610_300,
                lifetime_ms: 3_600_000,
            }),
            "refused by size"
        );
        assert_eq!(
            route_check(&config, 337_000_000, 2, 2),
            None,
            "a million rows fewer finishes inside the lifetime"
        );
        let deadline = config.run_deadline.as_ref().expect("deadline");
        assert!(
            !deadline.abandoned.load(Ordering::Acquire),
            "the route's check records no abandon"
        );
    }

    /// A unit started too late for the route to finish is refused with the
    /// model's finish: the 109,822,045 row unit 2,464 s into its run
    /// finishes at 3,600,659 ms and is refused; 2,463 s in it is not. With
    /// admission off the check refuses nothing.
    #[test]
    fn route_check_refuses_a_unit_past_its_lifetime_by_elapsed_time() {
        let lifetime_ns = CompactorConfig::default().max_compaction_lifetime_ns;
        let late = admitted_run(2_464, lifetime_ns, false);
        assert_eq!(
            route_check(&late, MEASURED_ROWS, 2, 2),
            Some(EstimatePastLifetime {
                finish_ms: 3_600_659,
                lifetime_ms: 3_600_000,
            }),
            "refused by elapsed time"
        );
        let earlier = admitted_run(2_463, lifetime_ns, false);
        assert_eq!(
            route_check(&earlier, MEASURED_ROWS, 2, 2),
            None,
            "a second less elapsed finishes inside the lifetime"
        );

        let off = CompactorConfig {
            unit_pacing: Some(Arc::new(UnitPacing::new(Arc::new(FixedClock::new(0))))),
            ..late
        };
        assert_eq!(
            route_check(&off, MEASURED_ROWS, 2, 2),
            None,
            "admission off"
        );
    }

    /// [`admitted_run`] for a unit under the CPU budget
    /// ([`CompactorConfig::rlog_unit_cpu_budget`]), which the route's check
    /// prices with [`estimate_budgeted_route_secs`].
    fn budgeted_run(elapsed_secs: i64, lifetime_ns: i64) -> CompactorConfig {
        assert!(!CompactorConfig::default().rlog_unit_cpu_budget);
        CompactorConfig {
            rlog_unit_cpu_budget: true,
            ..admitted_run(elapsed_secs, lifetime_ns, false)
        }
    }

    /// Under the CPU budget the route model prices the 109,822,045 row
    /// unit's spill and build at 109,822,045 x (13.1 / 2 + 20.1 / 2)
    /// microseconds, 1,823.045947 s, at 2 spill workers on a share of 2, so
    /// 112 s into the run under the default hour the route's check does not
    /// refuse it.
    #[test]
    fn budgeted_route_check_admits_the_measured_unit() {
        let lifetime_ns = CompactorConfig::default().max_compaction_lifetime_ns;
        assert_eq!(lifetime_ns, 3_600_000_000_000);
        assert_eq!(
            estimate_budgeted_route_secs(MEASURED_ROWS, 2, 2).to_bits(),
            1_823.045_947_f64.to_bits()
        );
        let config = budgeted_run(112, lifetime_ns);
        assert_eq!(
            route_check(&config, MEASURED_ROWS, 2, 2),
            None,
            "the route finishes the measured unit inside its lifetime"
        );
    }

    /// Under the CPU budget a unit too large for the route to finish is
    /// refused with the budgeted model's finish. At 2 spill workers on a
    /// share of 2 that model takes 16.6 microseconds a row, so 112 s into
    /// the default hour 220,000,000 rows finish at 112 + 3,652 = 3,764 s
    /// and are refused; 210,000,000 finish at 112 + 3,486 = 3,598 s and are
    /// not. The check records no abandon on the run.
    #[test]
    fn budgeted_route_check_refuses_a_unit_past_its_lifetime_by_size() {
        let lifetime_ns = CompactorConfig::default().max_compaction_lifetime_ns;
        let config = budgeted_run(112, lifetime_ns);
        assert_eq!(
            route_check(&config, 220_000_000, 2, 2),
            Some(EstimatePastLifetime {
                finish_ms: 3_764_000,
                lifetime_ms: 3_600_000,
            }),
            "refused by size"
        );
        assert_eq!(
            route_check(&config, 210_000_000, 2, 2),
            None,
            "ten million rows fewer finish inside the lifetime"
        );
        let deadline = config.run_deadline.as_ref().expect("deadline");
        assert!(
            !deadline.abandoned.load(Ordering::Acquire),
            "the route's check records no abandon"
        );
    }

    /// Under the CPU budget a unit started too late for the route to finish
    /// is refused with the budgeted model's finish: the 109,822,045 row
    /// unit, priced at 1,823.045947 s, 1,777 s into its run finishes at
    /// 3,600,046 ms and is refused; 1,776 s in it is not. With admission
    /// off the check refuses nothing.
    #[test]
    fn budgeted_route_check_refuses_a_unit_past_its_lifetime_by_elapsed_time() {
        let lifetime_ns = CompactorConfig::default().max_compaction_lifetime_ns;
        let late = budgeted_run(1_777, lifetime_ns);
        assert_eq!(
            route_check(&late, MEASURED_ROWS, 2, 2),
            Some(EstimatePastLifetime {
                finish_ms: 3_600_046,
                lifetime_ms: 3_600_000,
            }),
            "refused by elapsed time"
        );
        let earlier = budgeted_run(1_776, lifetime_ns);
        assert_eq!(
            route_check(&earlier, MEASURED_ROWS, 2, 2),
            None,
            "a second less elapsed finishes inside the lifetime"
        );

        let off = CompactorConfig {
            unit_pacing: Some(Arc::new(UnitPacing::new(Arc::new(FixedClock::new(0))))),
            ..late
        };
        assert!(off.rlog_unit_cpu_budget);
        assert_eq!(
            route_check(&off, MEASURED_ROWS, 2, 2),
            None,
            "admission off"
        );
    }

    /// The unit CPU budget alone decides which route model the check uses.
    /// 280,000,000 rows at 2 spill and 2 range workers on a share of 2,
    /// with no time elapsed in the default hour. With the budget off the
    /// check prices them at 10.35 microseconds a row
    /// ([`estimate_route_secs`]), 2,898 s, and does not refuse: that model
    /// refuses from 347,826,087 rows. With the budget on it prices them at
    /// 16.6 microseconds a row ([`estimate_budgeted_route_secs`]), 4,648 s,
    /// and refuses: that model refuses from 216,867,470 rows. The idle
    /// cores setting changes neither answer.
    #[test]
    fn the_unit_cpu_budget_alone_moves_the_route_check_to_the_budgeted_model() {
        const ROWS: u64 = 280_000_000;
        let lifetime_ns = CompactorConfig::default().max_compaction_lifetime_ns;
        assert_eq!(lifetime_ns, 3_600_000_000_000);
        let off = admitted_run(0, lifetime_ns, false);
        assert!(!off.rlog_unit_cpu_budget, "the budget is off by default");
        close(estimate_route_secs(ROWS, 2, 2, 2), 2_898.0);
        assert_eq!(
            route_check(&off, ROWS, 2, 2),
            None,
            "with the budget off the route takes the unit"
        );
        assert_eq!(route_check(&off, 347_826_086, 2, 2), None);
        assert!(route_check(&off, 347_826_087, 2, 2).is_some());

        let on = budgeted_run(0, lifetime_ns);
        close(estimate_budgeted_route_secs(ROWS, 2, 2), 4_648.0);
        assert_eq!(
            route_check(&on, ROWS, 2, 2),
            Some(EstimatePastLifetime {
                finish_ms: 4_648_000,
                lifetime_ms: 3_600_000,
            }),
            "with the budget on the route refuses the unit"
        );
        assert_eq!(route_check(&on, 216_867_469, 2, 2), None);
        assert!(route_check(&on, 216_867_470, 2, 2).is_some());

        let idle_alone = CompactorConfig {
            rlog_unit_cpu_idle_cores: true,
            ..admitted_run(0, lifetime_ns, false)
        };
        assert_eq!(
            route_check(&idle_alone, ROWS, 2, 2),
            None,
            "idle cores without the budget price as the default"
        );
        let on_idle = CompactorConfig {
            rlog_unit_cpu_idle_cores: true,
            ..budgeted_run(0, lifetime_ns)
        };
        assert_eq!(
            route_check(&on_idle, ROWS, 2, 2),
            route_check(&on, ROWS, 2, 2),
            "idle cores under the budget price on the share alone"
        );
    }

    /// The two-level merge's after-plan check keeps the two-level model:
    /// the 109,822,045 row unit at 2 and 2 workers on a share of 2 prices
    /// at 3,538.710 s, so 112 s into its run it finishes at 3,650.710 s,
    /// past the default hour and past a lifetime of 3,650,710 ms, and
    /// inside one of 3,650,711 ms.
    #[test]
    fn two_level_check_keeps_the_two_level_model() {
        let remaining = estimate_unit_levels_secs(MEASURED_ROWS, 2, 2, 2);
        assert_eq!(remaining.to_bits(), 3_538.710_338_888_888_6_f64.to_bits());
        let check = |lifetime_ns: i64| {
            check_unit_estimate_after_plan(
                &admitted_run(112, lifetime_ns, true),
                None,
                MEASURED_ROWS,
                2,
                2,
                2,
            )
        };
        let abandoned = |result: Result<()>| {
            matches!(
                result,
                Err(MaintainError::ClaimLost {
                    at: "estimate_after_plan"
                })
            )
        };
        assert!(
            abandoned(check(CompactorConfig::default().max_compaction_lifetime_ns)),
            "the two-level check abandons the measured unit"
        );
        assert!(
            abandoned(check(3_650_710_000_000)),
            "finish past 3,650,710 ms"
        );
        assert!(
            check(3_650_711_000_000).is_ok(),
            "finish inside 3,650,711 ms"
        );
    }

    /// The route model's worker counts and share: 1 spill and 1 range
    /// worker take twice the time of 2 and 2, a share of 1 holds 2 workers
    /// to the 1-worker figure, each stage counts its own workers, and a
    /// count or share of 0 prices as 1.
    #[test]
    fn route_model_follows_worker_counts_and_share() {
        let two = estimate_route_secs(MEASURED_ROWS, 2, 2, 2);
        let one = estimate_route_secs(MEASURED_ROWS, 1, 1, 2);
        assert_eq!(
            one.to_bits(),
            (2.0 * two).to_bits(),
            "1 and 1 is twice 2 and 2"
        );
        assert_eq!(one.to_bits(), 2_273.316_331_5_f64.to_bits());
        assert_eq!(
            estimate_route_secs(MEASURED_ROWS, 2, 2, 1).to_bits(),
            one.to_bits(),
            "a share of 1 holds 2 workers to 1"
        );
        assert!(
            estimate_route_secs(MEASURED_ROWS, 1, 2, 2)
                > estimate_route_secs(MEASURED_ROWS, 2, 1, 2),
            "the spill costs more per row than the build"
        );
        assert_eq!(
            estimate_route_secs(MEASURED_ROWS, 0, 0, 0).to_bits(),
            estimate_route_secs(MEASURED_ROWS, 1, 1, 1).to_bits()
        );
        // Through the check, 112 s into the hour: 170,000,000 rows finish
        // at 1,871.5 s on 2 and 2 workers, and at 3,631,000 ms on 1 and 1
        // or on 2 and 2 held to a share of 1.
        let config = admitted_run(112, NS_PER_HOUR, false);
        let past = Some(EstimatePastLifetime {
            finish_ms: 3_631_000,
            lifetime_ms: 3_600_000,
        });
        assert_eq!(route_check(&config, 170_000_000, 2, 2), None);
        assert_eq!(route_check(&config, 170_000_000, 1, 1), past);
        assert_eq!(
            route_estimate_past_lifetime(&config, 170_000_000, 2, 2, 1),
            past
        );
    }

    /// The budgeted route model's spill worker count and share, for the
    /// 109,822,045 row unit. At 2 spill workers on a share of 2 it is
    /// 1,823.045947 s. One spill worker on the same share doubles the spill
    /// term and leaves the build term, which is over the share, as it was:
    /// 109,822,045 x (13.1 + 20.1 / 2) microseconds, 2,542.38 s, which is
    /// 109,822,045 x 13.1 / 2 = 719.33 s more. A share of 1 holds 2 spill
    /// workers to 1 and the build to 1 core, twice the figure at 2:
    /// 3,646.091894 s. A count or share of 0 prices as 1. Through the
    /// check, under the CPU budget, the range worker count changes nothing.
    #[test]
    fn budgeted_route_model_follows_the_spill_workers_and_the_share() {
        let two = estimate_budgeted_route_secs(MEASURED_ROWS, 2, 2);
        assert_eq!(two.to_bits(), 1_823.045_947_f64.to_bits());
        let one_spill_worker = estimate_budgeted_route_secs(MEASURED_ROWS, 1, 2);
        assert_eq!(
            one_spill_worker.to_bits(),
            2_542.380_341_750_000_3_f64.to_bits()
        );
        assert!(
            (one_spill_worker - two - 719.334_394_75).abs() < 1e-6,
            "one spill worker adds half the spill term: {one_spill_worker} {two}"
        );
        let share_of_one = estimate_budgeted_route_secs(MEASURED_ROWS, 2, 1);
        assert_eq!(share_of_one.to_bits(), 3_646.091_894_f64.to_bits());
        assert_eq!(
            share_of_one.to_bits(),
            (2.0 * two).to_bits(),
            "a share of 1 is twice a share of 2"
        );
        assert_eq!(
            estimate_budgeted_route_secs(MEASURED_ROWS, 1, 1).to_bits(),
            share_of_one.to_bits(),
            "a share of 1 holds 2 spill workers to 1"
        );
        assert_eq!(
            estimate_budgeted_route_secs(MEASURED_ROWS, 8, 2).to_bits(),
            two.to_bits(),
            "a share of 2 holds 8 spill workers to 2"
        );
        assert_eq!(
            estimate_budgeted_route_secs(MEASURED_ROWS, 0, 0).to_bits(),
            share_of_one.to_bits()
        );
        // The budgeted build term is not the larger at every worker count:
        // at 1 range worker on a share of 3 it is 20.1 / 3 = 6.7
        // microseconds a row against the unbudgeted model's 7.6.
        let spill = MEASURED_ROWS as f64 * ROUTE_MODEL_SPILL_WORKER_US_PER_ROW / 1e6;
        let budgeted_build = estimate_budgeted_route_secs(MEASURED_ROWS, 1, 3) - spill;
        let unbudgeted_build = estimate_route_secs(MEASURED_ROWS, 1, 1, 3) - spill;
        close(budgeted_build / MEASURED_ROWS as f64 * 1e6, 6.7);
        close(unbudgeted_build / MEASURED_ROWS as f64 * 1e6, 7.6);
        // Through the check, 112 s into the hour, 170,000,000 rows: 2 spill
        // workers on a share of 2 finish at 112 + 2,822 = 2,934 s, 1 spill
        // worker on a share of 2 at 112 + 3,935.5 = 4,047.5 s, and 2 held to
        // a share of 1 at 112 + 5,644 = 5,756 s, each at 1, 2 and 8 range
        // workers alike.
        let config = budgeted_run(112, NS_PER_HOUR);
        let past = |finish_ms: u64| {
            Some(EstimatePastLifetime {
                finish_ms,
                lifetime_ms: 3_600_000,
            })
        };
        for range_workers in [1, 2, 8] {
            assert_eq!(route_check(&config, 170_000_000, 2, range_workers), None);
            assert_eq!(
                route_check(&config, 170_000_000, 1, range_workers),
                past(4_047_500)
            );
            assert_eq!(
                route_estimate_past_lifetime(&config, 170_000_000, 2, range_workers, 1),
                past(5_756_000)
            );
        }
    }

    /// Issue #5328: [`route_unit_estimate`] against the ramp hour's eight
    /// units built by the scatter route, on n2d-standard-8 nodes at 150k
    /// and 160k lines/s with no CPU budget. Measured is the unit's wall from
    /// its "compaction unit planned under a CPU share" line to its "scatter
    /// route built the unit" line. Model is the estimate at `grant_for(BUDGET,
    /// cores, 1)`, where the sizing gives spill and range workers equal to the
    /// cores; the runs' own worker counts are not in the issue.
    ///
    /// | unit | cores | rows | measured s (source) | model s (source) | measured / model | in the band |
    /// |---|---|---|---|---|---|---|
    /// | 150k shard 2, share_route | 3 | 58,171,403 | 367.3 (#5328, from #5316 comment 7830812017) | 401.38 (computed here) | 0.915 | yes |
    /// | 150k shard 3, share_route | 3 | 57,978,136 | 365.0 (#5328, from #5316 comment 7830812017) | 400.05 (computed here) | 0.912 | yes |
    /// | 150k shard 1, share_route | 3 | 58,868,434 | 375.4 (#5328, from #5316 comment 7830812017) | 406.19 (computed here) | 0.924 | yes |
    /// | 160k shard 2, deadline_widening | 4 | 50,118,150 | 315.6 (#5328, from #5316 comment 7830812017) | 259.36 (computed here) | 1.217 | no |
    /// | 160k shard 0, deadline_widening | 4 | 48,724,719 | 303.6 (#5328, from #5316 comment 7830812017) | 252.15 (computed here) | 1.204 | no |
    /// | 160k shard 3, deadline_widening | 4 | 49,949,467 | 319.0 (#5328, from #5316 comment 7830812017) | 258.49 (computed here) | 1.234 | no |
    /// | 160k shard 1, deadline_widening | 4 | 50,715,606 | 325.5 (#5328, from #5316 comment 7830812017) | 262.45 (computed here) | 1.240 | no |
    /// | 150k shard 0, deadline_widening | 8 | 56,558,945 | 308.6 (#5328, from #5316 comment 7830812017) | 146.35 (computed here) | 2.109 | no |
    ///
    /// The band is 0.85 to 1.00 of the model, for a unit on a 3-core share
    /// with no CPU budget. Its measured content is the three share_route
    /// rows, 0.912 to 0.924. The 0.85 lower edge is margin, predicted and
    /// not measured. The 1.00 upper edge holds the model from
    /// under-predicting there. Measured spans the route's plan as well as
    /// its spill and build, which the model prices, so the spill-and-build
    /// ratio is lower than the one shown. The five rows on 4 and 8 cores are
    /// outside the band: the model under-predicts a unit that runs on more
    /// than 3 cores, 1.20 to 1.24 of it on 4 and 2.11 on 8.
    ///
    /// Chosen, not measured: the budget is `BUDGET`, the default merge
    /// budget of 20 GiB (the issue does not give the nodes'); the largest
    /// input is 268,435,456 bytes, which binds neither stage at these
    /// grants (the issue gives no object sizes); the two-level price uses
    /// [`run_c_shape`], whose derivation gives W1 3 at the 3-core grant.
    /// The budgeted figures (643.8 s and 1,931.3 s) are figures only: no
    /// build under the CPU budget has been measured.
    #[test]
    fn route_estimate_prices_the_ramp_hour_share_route_unit() {
        const ROWS: u64 = 58_171_403;
        const LARGEST_INPUT: u64 = 268_435_456;
        let gib = 1u64 << 30;
        let off = CompactorConfig::default();
        assert!(!off.rlog_unit_cpu_budget, "the runs had no CPU budget");
        assert_eq!(BUDGET, 20 * gib);
        assert_eq!(off.rlog_memory_target_bytes(), 268_435_456);
        let estimate = |config: &CompactorConfig, largest: u64, rows: u64, grant: &UnitGrant| {
            route_unit_estimate(config, largest, rows, grant)
        };
        let within = |actual: f64, expected: f64, what: &str| {
            assert!(
                (actual - expected).abs() < 0.005,
                "{what}: {actual} against {expected}"
            );
        };

        // (a) The unit at k = 1 on 3 cores, by the route model at 3 and 3.
        let k1 = grant_for(BUDGET, 3, 1);
        let at_k1 = estimate(&off, LARGEST_INPUT, ROWS, &k1).expect("fits");
        assert_eq!((at_k1.spill_workers, at_k1.range_workers), (3, 3));
        assert_eq!(
            at_k1.secs.to_bits(),
            (ROWS as f64 * 13.1 / 3.0 / 1e6 + ROWS as f64 * 7.6 / 3.0 / 1e6).to_bits(),
            "the route model at 3 spill and 3 range workers on 3 cores"
        );
        close(at_k1.secs, 401.4);

        // (b) The three 3-core units sit in the band at their own ratios.
        let band = |measured: f64, model: f64, ratio: f64, what: &str| {
            let got = measured / model;
            assert!(
                (0.85..=1.00).contains(&got),
                "{what}: {measured} / {model} = {got} outside 0.85 to 1.00"
            );
            within(got, ratio, what);
        };
        for (rows, measured, ratio) in [
            (58_171_403, 367.3, 0.915),
            (57_978_136, 365.0, 0.912),
            (58_868_434, 375.4, 0.924),
        ] {
            let unit = estimate(&off, LARGEST_INPUT, rows, &k1).expect("fits");
            assert_eq!((unit.spill_workers, unit.range_workers), (3, 3));
            band(
                measured,
                unit.secs,
                ratio,
                &format!("{rows} rows on 3 cores"),
            );
        }

        // (c) The five units on 4 and 8 cores sit above the band.
        for (cores, rows, measured, ratio) in [
            (4, 50_118_150, 315.6, 1.217),
            (4, 48_724_719, 303.6, 1.204),
            (4, 49_949_467, 319.0, 1.234),
            (4, 50_715_606, 325.5, 1.240),
            (8, 56_558_945, 308.6, 2.109),
        ] {
            let unit =
                estimate(&off, LARGEST_INPUT, rows, &grant_for(BUDGET, cores, 1)).expect("fits");
            assert_eq!((unit.spill_workers, unit.range_workers), (cores, cores));
            let got = measured / unit.secs;
            assert!(
                got > 1.00,
                "{rows} rows on {cores} cores: {got} is not above the model"
            );
            within(got, ratio, &format!("{rows} rows on {cores} cores"));
        }

        // (d) k = 3 on 3 cores: a ceiling of a third and a share of 1.
        let k3 = grant_for(BUDGET, 3, 3);
        assert_eq!((k3.ceiling, k3.core_share), (7_158_278_826, 1));
        let at_k3 = estimate(&off, LARGEST_INPUT, ROWS, &k3).expect("fits");
        assert_eq!((at_k3.spill_workers, at_k3.range_workers), (1, 1));
        assert_eq!(
            at_k3.secs.to_bits(),
            (ROWS as f64 * 13.1 / 1.0 / 1e6 + ROWS as f64 * 7.6 / 1.0 / 1e6).to_bits()
        );
        close(at_k3.secs, 1_204.1);

        // (e) Under the CPU budget, the budgeted build term over the share.
        let on = CompactorConfig {
            rlog_unit_cpu_budget: true,
            ..CompactorConfig::default()
        };
        let budgeted_k1 = estimate(&on, LARGEST_INPUT, ROWS, &k1).expect("fits");
        assert_eq!(
            (budgeted_k1.spill_workers, budgeted_k1.range_workers),
            (3, 3)
        );
        assert_eq!(
            budgeted_k1.secs.to_bits(),
            (ROWS as f64 * 13.1 / 3.0 / 1e6 + ROWS as f64 * 20.1 / 3.0 / 1e6).to_bits()
        );
        close(budgeted_k1.secs, 643.8);
        let budgeted_k3 = estimate(&on, LARGEST_INPUT, ROWS, &k3).expect("fits");
        assert_eq!(
            (budgeted_k3.spill_workers, budgeted_k3.range_workers),
            (1, 1)
        );
        assert_eq!(
            budgeted_k3.secs.to_bits(),
            (ROWS as f64 * 13.1 / 1.0 / 1e6 + ROWS as f64 * 20.1 / 1.0 / 1e6).to_bits()
        );
        close(budgeted_k3.secs, 1_931.3);

        // (f) Memory below the share: a 2 GiB grant on 3 cores holds the
        // range workers to 2 (a third of it does not keep two part targets
        // above the window floor), and a 1 GiB largest input also holds the
        // spill workers to 2. A 512 MiB grant fits no range worker, and a
        // largest input above the grant's ceiling no spill worker.
        let small = UnitGrant {
            units: 1,
            ceiling: 2 * gib,
            core_share: 3,
        };
        let range_bound = estimate(&off, 64 << 20, ROWS, &small).expect("fits");
        assert_eq!(
            (range_bound.spill_workers, range_bound.range_workers),
            (3, 2)
        );
        assert_eq!(
            range_bound.secs.to_bits(),
            (ROWS as f64 * 13.1 / 3.0 / 1e6 + ROWS as f64 * 7.6 / 2.0 / 1e6).to_bits()
        );
        close(range_bound.secs, 475.1);
        let spill_bound = estimate(&off, gib, ROWS, &small).expect("fits");
        assert_eq!(
            (spill_bound.spill_workers, spill_bound.range_workers),
            (2, 2)
        );
        assert_eq!(
            spill_bound.secs.to_bits(),
            (ROWS as f64 * 13.1 / 2.0 / 1e6 + ROWS as f64 * 7.6 / 2.0 / 1e6).to_bits()
        );
        close(spill_bound.secs, 602.1);
        let no_range_worker = UnitGrant {
            units: 1,
            ceiling: 512 << 20,
            core_share: 3,
        };
        assert_eq!(
            estimate(&off, 64 << 20, ROWS, &no_range_worker),
            None,
            "no range worker fits"
        );
        assert_eq!(
            estimate(&off, 2 * gib + 1, ROWS, &small),
            None,
            "no spill worker fits"
        );

        // (g) The two-level price of the same unit is unchanged: the issue's
        // share estimate, 2,583.7 s, about seven times the route model's.
        let two_level = estimate_at(&run_c_shape(), None, ROWS)(&k1);
        assert_eq!((two_level.level1_workers, two_level.level2_workers), (3, 1));
        close(two_level.secs, 2_583.7);
        // A seventh of the two-level price also lands in the band (0.995),
        // so the band alone cannot tell the route model from it: the exact
        // pins of (a), (d) and (e) carry that.
        let seventh = 367.3 / (two_level.secs / 7.0);
        assert!((0.85..=1.00).contains(&seventh), "{seventh}");
    }

    /// The level-1 shape of run C's units: a per-input cost at which the
    /// merge's own derivation gives W1 4 at 8 cores and a 5 GiB ceiling, as
    /// measured, with level 2's read side only known through the stream
    /// estimate.
    fn run_c_shape() -> crate::rlog::Level1Shape {
        crate::rlog::Level1Shape {
            per_input: 480_000_000,
            inputs: 10_348,
            block_rate: (1, 1),
            run_block_records: 1_024,
            input_records: 8_891,
            in_flight: 134_217_728,
            run_target: crate::config::RLOG_RUN_MEMORY_TARGET_BYTES,
            part_target: 268_435_456,
            ceiling: BUDGET,
        }
    }

    const RUN_C_STREAM_ESTIMATE: u64 = 2_842_447_911;

    fn estimate_at(
        shape: &crate::rlog::Level1Shape,
        stream_estimate: Option<u64>,
        rows: u64,
    ) -> impl Fn(&UnitGrant) -> UnitEstimate + '_ {
        move |grant| {
            unit_estimate(
                &CompactorConfig::default(),
                shape,
                stream_estimate,
                rows,
                grant,
                false,
            )
        }
    }

    /// The estimate this change replaced: `rows x r(k) / min(share, 4.87)`
    /// with `r(4)` = 81 core-microseconds per row.
    fn replaced_estimate(rows: u64, core_share: usize) -> f64 {
        rows as f64 * 81.0 / (core_share as f64).min(4.87) / 1e6
    }

    /// One unit of a model-driven admission run.
    #[derive(Debug, Clone, Copy, PartialEq)]
    struct SimRun {
        start: f64,
        end: f64,
        grant: UnitGrant,
    }

    /// Drive `units` units of `rows` rows through [`decide_admission`] on a
    /// clock the model advances: every pending unit asks for admission at
    /// each `tick` (the maintain interval), an admitted unit ends after its
    /// estimate at the worker counts its grant gives with the stream
    /// estimate level 2 measures (`actual_stream_estimate`), and frees its
    /// grant then. Admission sees `known_stream_estimate`. Asserts the
    /// memory invariant at every admission.
    #[allow(clippy::too_many_arguments)]
    fn simulate(
        units: usize,
        rows: u64,
        shape: &crate::rlog::Level1Shape,
        known_stream_estimate: Option<u64>,
        actual_stream_estimate: u64,
        max_units: usize,
        cores: usize,
        tick: f64,
    ) -> Vec<SimRun> {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let admit = estimate_at(shape, known_stream_estimate, rows);
        let actual = estimate_at(shape, Some(actual_stream_estimate), rows);
        let mut runs: Vec<Option<SimRun>> = vec![None; units];
        let mut running: Vec<(f64, RunningUnit)> = Vec::new();
        let mut now = 0.0;
        for _ in 0..1_000 {
            running.retain(|(end, _)| *end > now);
            for (i, run) in runs.iter_mut().enumerate() {
                if run.is_some() {
                    continue;
                }
                let held: Vec<RunningUnit> = running.iter().map(|(_, u)| *u).collect();
                if let AdmissionDecision::Admit { grant, .. } =
                    decide_admission(&held, max_units, cores, BUDGET, limit, &admit)
                {
                    let end = now + actual(&grant).secs;
                    *run = Some(SimRun {
                        start: now,
                        end,
                        grant,
                    });
                    running.push((
                        end,
                        RunningUnit {
                            id: i as u64,
                            grant,
                            exclusive: false,
                        },
                    ));
                    let total: u64 = running.iter().map(|(_, u)| u.grant.ceiling).sum();
                    assert!(total <= BUDGET, "{total}");
                }
            }
            if runs.iter().all(Option::is_some) {
                break;
            }
            now += tick;
        }
        runs.into_iter()
            .map(|r| r.expect("every unit ran"))
            .collect()
    }

    /// Run C as an admission fixture: four units of 92 million rows on 32
    /// cores, the 20 GiB budget, `--maintain-unit-concurrency 4`, and the
    /// stream estimate the abandoned attempt measured. The replaced rule
    /// predicted 1,530 s and admitted all four at 5 GiB each, where W2 is 1
    /// and the model predicts 3,846 s. The new rule fits the units at k = 2
    /// (k = 3 predicts 2,178.8 s, past 2,160): two at once, each with 10 GiB,
    /// W2 3 and a predicted 1,454.9 s. Driven by the model, every unit
    /// publishes inside the lifetime and all four within the hour, the last
    /// at 2,954.9 s. An admission that lowered k but kept handing out
    /// budget / 4 would price k = 2 at W2 1 and fail the grant assertions.
    #[test]
    fn admission_run_c_grants_two_units_of_half_the_budget() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let rows = 92_000_000;
        let shape = run_c_shape();
        let known = Some(RUN_C_STREAM_ESTIMATE);
        let estimate = estimate_at(&shape, known, rows);
        // The replaced rule admitted all four.
        close(replaced_estimate(rows, 8), 1_530.2);
        assert!(replaced_estimate(rows, 8) <= limit);
        // The measured shape at the configured maximum: W1 4, W2 1.
        let at_four = estimate(&grant_for(BUDGET, 32, 4));
        assert_eq!((at_four.level1_workers, at_four.level2_workers), (4, 1));
        close(at_four.secs, 3_846.0);
        let at_three = estimate(&grant_for(BUDGET, 32, 3));
        assert_eq!((at_three.level1_workers, at_three.level2_workers), (5, 2));
        close(at_three.secs, 2_178.8);

        let first = decide_admission(&[], 4, 32, BUDGET, limit, &estimate);
        let AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced: false,
            widened: None,
        } = first
        else {
            panic!("{first:?}");
        };
        assert_eq!(grant.units, 2);
        assert_eq!(grant.ceiling, 10_737_418_240);
        assert_eq!(grant.core_share, 16);
        assert_eq!((unit.level1_workers, unit.level2_workers), (8, 3));
        close(unit.secs, 1_454.9);
        let running = [RunningUnit {
            id: 0,
            grant,
            exclusive: false,
        }];
        let second = decide_admission(&running, 4, 32, BUDGET, limit, &estimate);
        assert!(
            matches!(second, AdmissionDecision::Admit { grant: g, forced: false, .. } if g == grant),
            "{second:?}"
        );
        let running = [
            running[0],
            RunningUnit {
                id: 1,
                grant,
                exclusive: false,
            },
        ];
        let third = decide_admission(&running, 4, 32, BUDGET, limit, &estimate);
        assert!(
            matches!(
                third,
                AdmissionDecision::Defer {
                    reason: AdmissionDeferReason::NoSlots,
                    ..
                }
            ),
            "{third:?}"
        );

        let runs = simulate(4, rows, &shape, known, RUN_C_STREAM_ESTIMATE, 4, 32, 300.0);
        for run in &runs {
            assert_eq!(run.grant.units, 2);
            assert!(run.end - run.start <= LIFETIME_SECS, "{run:?}");
        }
        assert_eq!(runs.iter().filter(|r| r.start == 0.0).count(), 2);
        let last = runs.iter().map(|r| r.end).fold(0.0, f64::max);
        close(last, 2_954.9);
        assert!(last <= LIFETIME_SECS, "{last}");

        // A first attempt, with no stream estimate known, prices W2 at 1:
        // no k fits, so each unit runs alone with the whole budget (W2 6,
        // 756.4 s), and the four still publish within the hour, the last at
        // 3,456.4 s.
        let runs = simulate(4, rows, &shape, None, RUN_C_STREAM_ESTIMATE, 4, 32, 300.0);
        for run in &runs {
            assert_eq!(run.grant.units, 1);
            close(run.end - run.start, 756.4);
        }
        close(runs.iter().map(|r| r.end).fold(0.0, f64::max), 3_456.4);
    }

    /// Run D as an admission fixture: four units of 117 million rows on 8
    /// cores. With the stream estimate known, k = 2 predicts 2,308.5 s and
    /// k = 1 1,204.5 s, so k = 1 is granted: the units run one at a time
    /// with the whole budget and none passes the lifetime. Without it W2 is
    /// priced at 1 and k = 1 is granted the same way. Run one at a time the
    /// four end at 5,704.5 s, 2,104.5 s past the hour.
    #[test]
    fn admission_run_d_runs_units_one_at_a_time_with_the_whole_budget() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let rows = 117_000_000;
        let shape = run_c_shape();
        let estimate = estimate_at(&shape, Some(RUN_C_STREAM_ESTIMATE), rows);
        assert!(estimate(&grant_for(BUDGET, 8, 2)).secs > limit);
        close(estimate(&grant_for(BUDGET, 8, 2)).secs, 2_308.5);
        close(estimate(&grant_for(BUDGET, 8, 1)).secs, 1_204.5);
        for known in [Some(RUN_C_STREAM_ESTIMATE), None] {
            let runs = simulate(4, rows, &shape, known, RUN_C_STREAM_ESTIMATE, 4, 8, 300.0);
            for run in &runs {
                assert_eq!(run.grant.units, 1, "{known:?}");
                assert_eq!(run.grant.ceiling, BUDGET);
                close(run.end - run.start, 1_204.5);
                assert!(run.end - run.start <= LIFETIME_SECS);
            }
            let mut starts: Vec<f64> = runs.iter().map(|r| r.start).collect();
            starts.sort_by(f64::total_cmp);
            assert_eq!(starts, [0.0, 1_500.0, 3_000.0, 4_500.0], "{known:?}");
            close(runs.iter().map(|r| r.end).fold(0.0, f64::max), 5_704.5);
        }
    }

    /// Units that fit at the configured maximum all start at k = m, each
    /// with budget / m and cores / m, as before admission.
    #[test]
    fn admission_starts_units_that_fit_at_the_configured_maximum() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let shape = run_c_shape();
        let estimate = estimate_at(&shape, None, 1_000_000);
        let mut running = Vec::new();
        for id in 0..4 {
            let decision = decide_admission(&running, 4, 32, BUDGET, limit, &estimate);
            let AdmissionDecision::Admit {
                grant,
                forced: false,
                ..
            } = decision
            else {
                panic!("{decision:?}");
            };
            assert_eq!(grant, grant_for(BUDGET, 32, 4));
            assert_eq!(grant.ceiling, 5_368_709_120);
            running.push(RunningUnit {
                id,
                grant,
                exclusive: false,
            });
        }
        assert!(matches!(
            decide_admission(&running, 4, 32, BUDGET, limit, &estimate),
            AdmissionDecision::Defer {
                reason: AdmissionDeferReason::NoSlots,
                ..
            }
        ));
    }

    /// A unit too big for the whole node waits while others run, with
    /// reason `estimate`, and runs alone at k = 1 once none does.
    #[test]
    fn admission_runs_a_unit_that_fits_nowhere_alone() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let shape = run_c_shape();
        let estimate = estimate_at(&shape, None, 1_000_000_000);
        let small = RunningUnit {
            id: 0,
            grant: grant_for(BUDGET, 8, 4),
            exclusive: false,
        };
        assert!(matches!(
            decide_admission(&[small], 4, 8, BUDGET, limit, &estimate),
            AdmissionDecision::Defer {
                reason: AdmissionDeferReason::Estimate,
                ..
            }
        ));
        let alone = decide_admission(&[], 4, 8, BUDGET, limit, &estimate);
        assert!(
            matches!(alone, AdmissionDecision::Admit { grant, forced: true, .. } if grant == grant_for(BUDGET, 8, 1)),
            "{alone:?}"
        );
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(512))]

        /// Across arrivals and departures in any order, at any unit sizes
        /// and stream estimates, the granted ceilings never sum past the
        /// budget and each grant is `budget / k` for its `k`.
        #[test]
        fn granted_ceilings_never_sum_past_the_budget(
            budget in 1u64..=64 << 30,
            cores in 1usize..=64,
            max_units in 1usize..=8,
            fraction in 0.05f64..=1.0,
            ops in proptest::collection::vec(
                (proptest::bool::weighted(0.6), 0u64..=400_000_000, proptest::option::of(0u64..=8 << 30), 0usize..8),
                1..64,
            ),
        ) {
            let limit = LIFETIME_SECS * fraction;
            let shape = run_c_shape();
            let mut running: Vec<RunningUnit> = Vec::new();
            for (id, (arrive, rows, stream_estimate, pick)) in ops.into_iter().enumerate() {
                if arrive || running.is_empty() {
                    let estimate = estimate_at(&shape, stream_estimate, rows);
                    if let AdmissionDecision::Admit { grant, .. } =
                        decide_admission(&running, max_units, cores, budget, limit, &estimate)
                    {
                        proptest::prop_assert_eq!(grant.ceiling, budget / grant.units as u64);
                        proptest::prop_assert!(grant.units >= 1 && grant.units <= max_units);
                        running.push(RunningUnit {
                            id: id as u64,
                            grant,
                            exclusive: false,
                        });
                    }
                } else {
                    running.swap_remove(pick % running.len());
                }
                let total = running.iter().fold(0u64, |a, u| a.saturating_add(u.grant.ceiling));
                proptest::prop_assert!(total <= budget, "{} > {}", total, budget);
                proptest::prop_assert!(running.len() <= max_units);
            }
        }
    }

    /// The grant reaches the run config: a unit admitted at k = 2 of 4
    /// merges under budget / 2 and cores / 2, where run C's shape gets W2 3;
    /// at the configured budget / 4 it would get W2 1.
    #[test]
    fn granted_run_config_takes_the_grant_not_the_configured_share() {
        let base = CompactorConfig {
            merge_resident_ceiling_bytes: Some(BUDGET / 4),
            unit_concurrency: 4,
            ..CompactorConfig::default()
        };
        let mut run = base.clone();
        apply_grant(&mut run, &grant_for(BUDGET, 32, 2));
        assert_eq!(run.merge_resident_ceiling(), 10_737_418_240);
        assert_eq!(run.unit_core_share(32), 16);
        let shape = run_c_shape();
        let workers = |config: &CompactorConfig| {
            crate::rlog::predicted_level_workers(
                &shape,
                config.merge_resident_ceiling(),
                config.unit_core_share(32),
                Some(RUN_C_STREAM_ESTIMATE),
                None,
                None,
            )
        };
        assert_eq!(workers(&run), (8, 3));
        assert_eq!(workers(&base), (4, 1));
    }

    /// Two-level fixture with admission on and a lifetime the model says
    /// the unit cannot finish in: the after-plan estimate check stops it
    /// before level 1 writes a run, counts `estimate_after_plan`, and keeps
    /// the merge's shape for the next attempt. The control, with the
    /// default hour, publishes.
    #[tokio::test]
    async fn estimate_after_plan_stops_the_unit_before_level_one() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let run = |lifetime_ns: i64, name: &'static str| async move {
            let dir = fresh_scratch(name);
            let store = counting_store();
            seed_two_level(&store).await;
            let ledger = RequestLedger::new();
            let clock = FixedClock::new(sealed_now_ns());
            let pacing = Arc::new(
                UnitPacing::new(Arc::new(clock.clone()))
                    .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(4)),
            );
            let config = CompactorConfig {
                max_compaction_lifetime_ns: lifetime_ns,
                merge_cursor_budget_bytes: TWO_LEVEL_CEILING,
                request_ledger: Some(ledger.clone()),
                unit_pacing: Some(Arc::clone(&pacing)),
                ..two_level_config(TWO_LEVEL_CEILING, dir.clone())
            };
            let outcome = compact_bucket(&store, &clock, &config, &logs_bucket(SHARD))
                .await
                .expect("compact");
            let _ = std::fs::remove_dir_all(&dir);
            let learned = pacing
                .admission
                .as_ref()
                .and_then(|a| learned_unit(a, &logs_bucket(SHARD)));
            (
                outcome,
                ledger.report(),
                store.sequence_progress(0),
                learned,
            )
        };
        let (outcome, report, _, learned) = run(NS_PER_HOUR, "estimate-control").await;
        assert!(
            matches!(
                outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "{outcome:?}"
        );
        assert!(report.scratch_writes > 0, "two levels: {report:?}");
        let learned = learned.expect("learned");
        assert!(learned.shape.is_some() && learned.stream_estimate.is_some());

        let before = compaction_deadline_abandoned_total(DeadlineAbandonReason::EstimateAfterPlan);
        // 2,400 rows price above 2 ms of levels on any host of up to 64 cores.
        let (outcome, report, part_puts, learned) = run(1_000_000, "estimate-stop").await;
        assert_eq!(outcome, ABANDONED);
        assert!(report.catalog_read.requests > 0, "the plan ran");
        assert_eq!(report.scratch_writes, 0, "no level-1 run");
        assert_eq!(report.part_put.requests, 0);
        assert_eq!(part_puts, 0);
        assert_eq!(
            compaction_deadline_abandoned_total(DeadlineAbandonReason::EstimateAfterPlan) - before,
            1
        );
        let learned = learned.expect("learned");
        assert!(learned.shape.is_some(), "shape kept for the retry");
        assert_eq!(learned.stream_estimate, None);
    }

    /// The lifetime at which the admission fixtures' limit is 45 ms at the
    /// default fraction. Priced from the listing on 8 cores with no stream
    /// estimate (W1 the share, W2 1), a unit of 1,000 rows predicts 49.6 ms
    /// at k = 4 and 41.8 ms at k = 2, so two run at half the budget each;
    /// one of 100 rows predicts 5.0 ms at k = 4, so four run.
    const ADMISSION_LIFETIME_NS: i64 = 75_000_000;

    async fn admission_fixture(rows_per_input: u32) -> (Arc<FaultStore<MemoryStore>>, GateHandle) {
        let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        for shard in 1..=4 {
            seed_bucket(store.as_ref(), shard, 2, rows_per_input, 4).await;
        }
        // Holds every part PUT, so a unit that reached its first one stays
        // admitted until the test starts releasing them.
        let gate = store.hold(Op::Put, Some(PART_KEY.to_string()), Occurrence::Always);
        (store, gate)
    }

    fn admission_config(pacing: &Arc<UnitPacing>) -> CompactorConfig {
        CompactorConfig {
            max_compaction_lifetime_ns: ADMISSION_LIFETIME_NS,
            unit_concurrency: 4,
            unit_pacing: Some(Arc::clone(pacing)),
            ..CompactorConfig::default()
        }
    }

    type UnitTask = tokio::task::JoinHandle<CompactionOutcome>;

    fn spawn_units(
        store: &Arc<FaultStore<MemoryStore>>,
        clock: &FixedClock,
        config: &CompactorConfig,
        shards: &[u32],
    ) -> Vec<(u32, UnitTask)> {
        shards
            .iter()
            .map(|&shard| {
                let store = Arc::clone(store);
                let clock = clock.clone();
                let config = config.clone();
                let task = tokio::spawn(async move {
                    compact_bucket(store.as_ref(), &clock, &config, &logs_bucket(shard))
                        .await
                        .expect("compact")
                });
                (shard, task)
            })
            .collect()
    }

    /// Wait, bounded, until exactly `n` of `tasks` have finished.
    async fn wait_finished(tasks: &[(u32, UnitTask)], n: usize) {
        for _ in 0..1_000 {
            if tasks.iter().filter(|(_, t)| t.is_finished()).count() >= n {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(tasks.iter().filter(|(_, t)| t.is_finished()).count(), n);
    }

    /// Release every held part PUT from now on, until the returned task is
    /// aborted.
    fn release_all(gate: &GateHandle) -> tokio::task::JoinHandle<()> {
        let gate = gate.clone();
        tokio::spawn(async move {
            loop {
                for id in gate.held() {
                    gate.release(id);
                }
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        })
    }

    async fn compacted(store: &dyn ObjectStoreBackend, shard: u32) -> bool {
        let listing = list_bucket_with_ledger(store, &logs_bucket(shard), None)
            .await
            .expect("list");
        !listing.compaction_record_keys.is_empty()
    }

    /// Four units that do not fit at k = 4: two start at k = 2 with half the
    /// budget each, two are deferred with the non-terminal abandoned outcome
    /// the maintain loop retries, and on the next tick both run and publish.
    /// A rule that refused instead of deferring fails the outcome and the
    /// second tick.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn admission_defers_units_that_would_overrun_and_runs_them_later() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let (store, gate) = admission_fixture(500).await;
        let clock = FixedClock::new(sealed_now_ns());
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let config = admission_config(&pacing);
        let before = compaction_admission_deferred_total(AdmissionDeferReason::NoSlots);

        let tasks = spawn_units(&store, &clock, &config, &[1, 2, 3, 4]);
        gate.wait_until_held(2).await;
        wait_finished(&tasks, 2).await;
        assert_eq!(pacing.admitted_units(), 2, "two units started");
        let half = config.merge_cursor_budget_bytes / 2;
        assert_eq!(pacing.granted_ceilings(), [half, half]);
        let releaser = release_all(&gate);
        let mut deferred = Vec::new();
        for (shard, task) in tasks {
            match task.await.expect("join") {
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                } => {}
                outcome => {
                    assert_eq!(outcome, ABANDONED, "shard {shard}");
                    deferred.push(shard);
                }
            }
        }
        assert_eq!(deferred.len(), 2, "{deferred:?}");
        assert!(
            compaction_admission_deferred_total(AdmissionDeferReason::NoSlots) - before >= 2,
            "deferrals counted"
        );
        for &shard in &deferred {
            assert!(!compacted(store.as_ref(), shard).await, "shard {shard}");
        }
        assert_eq!(pacing.admitted_units(), 0, "every ticket released");

        // The next tick: the deferred units now find their slots free.
        for (shard, task) in spawn_units(&store, &clock, &config, &deferred) {
            assert!(
                matches!(
                    task.await.expect("join"),
                    CompactionOutcome::Compacted {
                        publish: PublishOutcome::Published,
                        ..
                    }
                ),
                "shard {shard}"
            );
        }
        for shard in 1..=4 {
            assert!(compacted(store.as_ref(), shard).await, "shard {shard}");
        }
        releaser.abort();
    }

    /// Four units that fit together all start at once, as without admission.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn admission_starts_every_unit_that_fits() {
        let (store, gate) = admission_fixture(50).await;
        let clock = FixedClock::new(sealed_now_ns());
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let config = admission_config(&pacing);

        let tasks = spawn_units(&store, &clock, &config, &[1, 2, 3, 4]);
        gate.wait_until_held(4).await;
        assert_eq!(pacing.admitted_units(), 4, "all four started");
        let quarter = config.merge_cursor_budget_bytes / 4;
        assert_eq!(pacing.granted_ceilings(), [quarter; 4]);
        let releaser = release_all(&gate);
        for (shard, task) in tasks {
            assert!(
                matches!(
                    task.await.expect("join"),
                    CompactionOutcome::Compacted {
                        publish: PublishOutcome::Published,
                        ..
                    }
                ),
                "shard {shard}"
            );
        }
        releaser.abort();
    }

    /// A [`MemoryStore`] that records every request it serves, in order, as
    /// `(operation, key or prefix)`.
    #[derive(Default)]
    struct RecordingStore {
        inner: MemoryStore,
        log: std::sync::Mutex<Vec<(&'static str, String)>>,
    }

    impl RecordingStore {
        fn note(&self, op: &'static str, key: &str) {
            self.log
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((op, key.to_string()));
        }

        /// The requests recorded since the last call.
        fn take(&self) -> Vec<(&'static str, String)> {
            std::mem::take(
                &mut *self
                    .log
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            )
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for RecordingStore {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> std::result::Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError>
        {
            self.note("put", key);
            self.inner.put(key, data, opts).await
        }
        async fn get(
            &self,
            key: &str,
            range: ravel_object_store::GetRange,
        ) -> std::result::Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError>
        {
            self.note("get", key);
            self.inner.get(key, range).await
        }
        async fn head(
            &self,
            key: &str,
        ) -> std::result::Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError>
        {
            self.note("head", key);
            self.inner.head(key).await
        }
        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> std::result::Result<ravel_object_store::ListPage, ravel_object_store::StoreError>
        {
            self.note("list", prefix);
            self.inner.list(prefix, page).await
        }
        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> std::result::Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError>
        {
            self.note("list_delimited", prefix);
            self.inner.list_delimited(prefix).await
        }
        async fn delete(
            &self,
            key: &str,
        ) -> std::result::Result<(), ravel_object_store::StoreError> {
            self.note("delete", key);
            self.inner.delete(key).await
        }
        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    /// The pending hours of the deferral fixtures.
    const PENDING_HOURS: u32 = 6;

    /// Two inputs of 50 rows in each of [`PENDING_HOURS`] hours from [`HOUR`].
    async fn seed_pending_hours(store: &dyn ObjectStoreBackend) {
        for h in 0..PENDING_HOURS {
            for i in 0..2u32 {
                let records: Vec<LogRecord> = (0..50u32)
                    .map(|k| record(k % 4, 1_000 + i64::from(k), &format!("h{h} in{i} k{k}")))
                    .collect();
                seed_input_at(
                    store,
                    SHARD,
                    HOUR + h,
                    h * 10 + i,
                    &records,
                    RlogConfig::default(),
                )
                .await;
            }
        }
    }

    /// Past the seal margin for the last pending hour.
    fn pending_sealed_now_ns() -> i64 {
        (i64::from(HOUR + PENDING_HOURS) + 2) * NS_PER_HOUR
    }

    /// One pass's requests, by phase. Per-hour figures are indexed from
    /// [`HOUR`].
    #[derive(Debug, Default, PartialEq, Eq)]
    struct PassRequests {
        /// The tenant config GET of the retention window.
        config_gets: u64,
        /// The advisory cursor's GETs and PUTs.
        cursor_requests: u64,
        /// The LIST of the shard's hours.
        hour_lists: u64,
        /// Each hour's bucket LIST.
        bucket_lists: Vec<u64>,
        /// Each hour's commit and compaction record GETs.
        record_gets: Vec<u64>,
        /// Catalog and block GETs of L0 objects.
        object_gets: u64,
        /// L1 part PUTs.
        part_puts: u64,
        /// Each hour's compaction record PUTs.
        record_puts: Vec<u64>,
        /// Every other request.
        other: Vec<(&'static str, String)>,
    }

    fn by_phase(requests: Vec<(&'static str, String)>) -> PassRequests {
        let prefixes: Vec<String> = (0..PENDING_HOURS)
            .map(|h| {
                keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR + h)
                    .expect("hour prefix")
            })
            .collect();
        let hours = PENDING_HOURS as usize;
        let mut out = PassRequests {
            bucket_lists: vec![0; hours],
            record_gets: vec![0; hours],
            record_puts: vec![0; hours],
            ..PassRequests::default()
        };
        for (op, key) in requests {
            let hour = prefixes.iter().position(|p| key.starts_with(p.as_str()));
            match (op, hour) {
                ("get", None) if key.ends_with("/config") => out.config_gets += 1,
                (_, None) if key.ends_with("/cursor") => out.cursor_requests += 1,
                ("list_delimited", None) => out.hour_lists += 1,
                ("list", Some(h)) if key == prefixes[h] => out.bucket_lists[h] += 1,
                ("get", Some(h)) => out.record_gets[h] += 1,
                ("put", Some(h)) => out.record_puts[h] += 1,
                ("get", None) if key.contains("/l0/") => out.object_gets += 1,
                ("put", None) if key.contains(PART_KEY) => out.part_puts += 1,
                _ => out.other.push((op, key)),
            }
        }
        out
    }

    /// Admission on at one unit, as one process with `unit_concurrency` 1.
    fn one_slot_config(pacing: &Arc<UnitPacing>) -> CompactorConfig {
        CompactorConfig {
            unit_concurrency: 1,
            unit_pacing: Some(Arc::clone(pacing)),
            ..CompactorConfig::default()
        }
    }

    /// Take the only slot of `pacing`'s admission, as a unit of another shard
    /// would, until the returned ticket drops.
    fn take_the_slot(pacing: &Arc<UnitPacing>, config: &CompactorConfig) -> AdmissionTicket {
        let admission = pacing.admission.as_ref().expect("admission");
        let mut running = lock_running(&admission.running);
        let id = running.next_id;
        running.next_id += 1;
        running.units.push(RunningUnit {
            id,
            grant: grant_for(config.merge_cursor_budget_bytes, 8, 1),
            exclusive: false,
        });
        AdmissionTicket {
            pacing: Arc::clone(pacing),
            id,
        }
    }

    async fn maintain_pass(
        store: &dyn ObjectStoreBackend,
        clock: &FixedClock,
        config: &CompactorConfig,
        memo: &mut crate::scan::MaintainMemo,
    ) -> crate::scan::MaintainReport {
        let retention = crate::config::RetentionConfig::from_policy(
            crate::config::RetentionPolicy {
                default: None,
                tenants: Vec::new(),
            },
            config,
            0,
        )
        .expect("retention");
        crate::scan::scan_and_maintain_with_memo(
            memo,
            store,
            clock,
            config,
            &retention,
            &crate::sweep::NoLeases,
            tenant_hash(),
            Signal::Logs,
            SHARD,
        )
        .await
        .expect("maintain pass")
    }

    /// Issue #4927: once admission defers a unit of a shard, the rest of the
    /// shard's maintain pass lists and reads nothing. With the only slot
    /// taken, the first of 6 pending hours reads its listing and its 2 commit
    /// records and is deferred, and the 5 later hours are neither listed nor
    /// read; on the next pass, still without a slot, the deferred hour is
    /// deferred again before its LIST, so the shard reads nothing. Once the
    /// slot is free, every hour is listed and compacted, the deferred one on
    /// the 2 records its first deferral kept (issue #5446) and the others on
    /// records they read.
    #[tokio::test]
    async fn a_deferred_unit_stops_its_shards_maintain_pass() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = RecordingStore::default();
        seed_pending_hours(&store).await;
        let clock = FixedClock::new(pending_sealed_now_ns());
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let config = one_slot_config(&pacing);
        let mut memo = crate::scan::MaintainMemo::new(config.interior_reverify_ns);
        let log = super::tests::Captured::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        // With one dispatcher registered, a callsite's interest is cached
        // from whichever thread reaches it first; a second, process-wide
        // one keeps interest computed across every live dispatcher instead.
        static KEEP_TWO_DISPATCHERS: std::sync::OnceLock<tracing::Dispatch> =
            std::sync::OnceLock::new();
        KEEP_TWO_DISPATCHERS
            .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        let _guard = tracing::subscriber::set_default(subscriber);
        // The deferral warnings of this pass, by whether it read the hour.
        let deferrals = || {
            let bytes = std::mem::take(&mut *log.0.lock().expect("log lock"));
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let after_reads = text
                .lines()
                .filter(|l| l.contains("deferred a unit to a later tick:"))
                .count();
            let before_reads = text
                .lines()
                .filter(|l| l.contains("deferred a unit to a later tick before reading it"))
                .count();
            (after_reads, before_reads)
        };
        let slot = take_the_slot(&pacing, &config);
        store.take();

        maintain_pass(&store, &clock, &config, &mut memo).await;
        let deferred_after_reads = by_phase(store.take());
        let deferred_after_reads_lines = deferrals();

        maintain_pass(&store, &clock, &config, &mut memo).await;
        let deferred_before_reads = by_phase(store.take());
        let deferred_before_reads_lines = deferrals();

        drop(slot);
        let report = maintain_pass(&store, &clock, &config, &mut memo).await;
        let free = by_phase(store.take());
        let free_lines = deferrals();

        let hours = PENDING_HOURS as usize;
        let mut first_only = vec![0; hours];
        first_only[0] = 1;
        assert_eq!(
            deferred_after_reads,
            PassRequests {
                config_gets: 1,
                hour_lists: 1,
                bucket_lists: first_only.clone(),
                record_gets: first_only.iter().map(|n| 2 * n).collect(),
                record_puts: vec![0; hours],
                ..PassRequests::default()
            },
            "the first hour's LIST and 2 record GETs, nothing of the 5 later hours"
        );
        assert_eq!(
            deferred_before_reads,
            PassRequests {
                config_gets: 1,
                hour_lists: 1,
                bucket_lists: vec![0; hours],
                record_gets: vec![0; hours],
                record_puts: vec![0; hours],
                ..PassRequests::default()
            },
            "the tenant config GET and the shard's hour LIST only"
        );
        assert_eq!(report.compacted, hours);
        // Where assertions evaluate, a winning publish reads its record back
        // once more (`assert_record_is_ours`).
        let read_back = u64::from(ravel_invariant::EVALUATES);
        let mut free_record_gets = vec![2 + read_back; hours];
        // The first hour's 2 commit records were kept by its deferral.
        free_record_gets[0] = read_back;
        assert_eq!(
            free,
            PassRequests {
                config_gets: 1,
                cursor_requests: 0,
                hour_lists: 1,
                bucket_lists: vec![2; hours],
                record_gets: free_record_gets,
                object_gets: 4 * u64::from(PENDING_HOURS),
                part_puts: u64::from(PENDING_HOURS),
                record_puts: vec![1; hours],
                other: Vec::new(),
            },
            "every hour listed, merged and published, and every hour but the deferred one read"
        );
        assert_eq!(
            (
                deferred_after_reads_lines,
                deferred_before_reads_lines,
                free_lines
            ),
            ((1, 0), (0, 1), (0, 0)),
            "one deferral per deferred pass, the second before the reads"
        );
        for h in 0..PENDING_HOURS {
            assert!(compacted_at(&store, HOUR + h).await, "hour {h}");
        }
    }

    /// The default seal margin: 1 h of flush lifetime plus 5 min of skew.
    const SEAL_MARGIN_NS: i64 = 65 * 60 * 1_000_000_000;

    /// When pending hour `h` becomes plannable under the default config.
    fn pending_plannable_ns(h: u32) -> i64 {
        (i64::from(HOUR + h) + 1) * NS_PER_HOUR + SEAL_MARGIN_NS
    }

    fn backlog_of(report: &crate::scan::MaintainReport) -> (usize, i64) {
        (
            report.compaction_backlog_buckets,
            report.compaction_backlog_oldest_age_ns,
        )
    }

    /// Compact pending hour `h` as another process would, with no claim and
    /// no admission, and require that it published.
    async fn publish_pending_hour(store: &dyn ObjectStoreBackend, clock: &FixedClock, h: u32) {
        let bucket = Bucket::new(tenant_hash(), Signal::Logs, SHARD, HOUR + h);
        let published = compact_bucket(store, clock, &CompactorConfig::default(), &bucket)
            .await
            .expect("compact the hour");
        assert!(
            matches!(
                published,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "hour {h}: {published:?}"
        );
    }

    /// Issue #3853: a pass admission stopped counts the hour it deferred and
    /// none of the hours it did not read. With the only slot taken, the first
    /// of 6 pending hours is deferred and the 5 behind it, all plannable and
    /// uncompacted, are not read: the backlog is 1 bucket, plannable for 5 h.
    /// Once the oldest hour is published, a pass that prices its deferral
    /// again before reading it still counts it, and a process that reads it
    /// defers the next hour and reports that one, plannable for 4 h.
    #[tokio::test]
    async fn a_deferred_shard_reports_only_its_deferred_hour_as_backlog() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = MemoryStore::new();
        seed_pending_hours(&store).await;
        // The instant the last pending hour becomes plannable, so every one
        // of the 6 is plannable and the oldest has been for
        // plannable(5) - plannable(0) = 5 h.
        let clock = FixedClock::new(pending_plannable_ns(PENDING_HOURS - 1));
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let config = one_slot_config(&pacing);
        let mut memo = crate::scan::MaintainMemo::new(config.interior_reverify_ns);
        let _slot = take_the_slot(&pacing, &config);

        // Hour 0 is read and deferred: 1 bucket. Hours 1 to 5 are not read:
        // 0 buckets, where counting them gave 1 + 5 = 6.
        let deferred = maintain_pass(&store, &clock, &config, &mut memo).await;
        assert_eq!(backlog_of(&deferred), (1, 5 * NS_PER_HOUR));

        publish_pending_hour(&store, &clock, 0).await;

        let unread = maintain_pass(&store, &clock, &config, &mut memo).await;
        assert_eq!(
            backlog_of(&unread),
            (1, 5 * NS_PER_HOUR),
            "deferred again before its reads, the published hour is still counted"
        );

        let restarted = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let restarted_config = one_slot_config(&restarted);
        let _restarted_slot = take_the_slot(&restarted, &restarted_config);
        // Hour 0 is read as done: 0 buckets. Hour 1 is read and deferred: 1
        // bucket, plannable for plannable(5) - plannable(1) = 4 h. Hours 2 to
        // 5 are not read: 0 buckets, where counting them gave 1 + 4 = 5.
        let read = maintain_pass(&store, &clock, &restarted_config, &mut memo).await;
        assert_eq!(read.already_done, 1, "the published hour is read");
        assert_eq!(
            backlog_of(&read),
            (1, 4 * NS_PER_HOUR),
            "the next hour is the deferred one, and the age is its own"
        );
    }

    /// Issue #3853, a process that knows nothing of the shard: with a new
    /// memo, a deferred oldest hour and 5 later hours in the listing, 3 of
    /// them already compacted and 2 not, the backlog is the deferred hour
    /// alone, and the age is that hour's. A second pass, which defers the
    /// hour before reading it, reports the same.
    #[tokio::test]
    async fn a_cold_memo_counts_the_deferred_hour_and_no_hour_behind_it() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = MemoryStore::new();
        seed_pending_hours(&store).await;
        // 7 min after the last pending hour became plannable.
        let seven_minutes_ns = 7 * 60 * 1_000_000_000;
        let clock = FixedClock::new(pending_plannable_ns(PENDING_HOURS - 1) + seven_minutes_ns);
        // N = 3 later hours compacted by another process, M = 2 left
        // uncompacted (hours 4 and 5).
        for h in 1..=3 {
            publish_pending_hour(&store, &clock, h).await;
        }
        for (h, compacted) in [false, true, true, true, false, false]
            .into_iter()
            .enumerate()
        {
            assert_eq!(
                compacted_at(&store, HOUR + h as u32).await,
                compacted,
                "hour {h}"
            );
        }
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let config = one_slot_config(&pacing);
        let mut memo = crate::scan::MaintainMemo::new(config.interior_reverify_ns);
        assert!(memo.is_empty());
        let _slot = take_the_slot(&pacing, &config);

        // Hour 0 is read and deferred: 1 bucket, plannable for
        // plannable(5) + 7 min - plannable(0) = 5 h 7 min. Hours 1 to 5 are
        // not read: 0 buckets, where counting every unread hour the memo
        // held no terminal state for gave 1 + 3 + 2 = 6.
        let expected = (1, 5 * NS_PER_HOUR + seven_minutes_ns);
        let cold = maintain_pass(&store, &clock, &config, &mut memo).await;
        assert_eq!(backlog_of(&cold), expected, "read, then deferred");
        for h in 1..PENDING_HOURS {
            assert_eq!(
                memo.terminal_state(tenant_hash(), Signal::Logs, SHARD, HOUR + h),
                None,
                "hour {h} was not read"
            );
        }

        let again = maintain_pass(&store, &clock, &config, &mut memo).await;
        assert_eq!(backlog_of(&again), expected, "deferred before its reads");
    }

    /// An hour the pass does not read behind a deferred one is left out of
    /// the backlog whatever the memo holds for it. Hour 3 is compacted and
    /// memoized while it is the shard's only hour; hours 0 and 2 then arrive.
    /// Hour 0 is deferred, hour 2 (plannable, uncompacted, not in the memo)
    /// and hour 3 (held as compacted) are not read, so the backlog is the one
    /// deferred bucket, plannable for 3 h 30 min.
    #[tokio::test]
    async fn an_unread_hour_is_not_backlog_whatever_the_memo_holds() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = MemoryStore::new();
        let seed_hour = |h: u32| {
            let store = &store;
            async move {
                for i in 0..2u32 {
                    let records: Vec<LogRecord> = (0..50u32)
                        .map(|k| record(k % 4, 1_000 + i64::from(k), &format!("h{h} in{i} k{k}")))
                        .collect();
                    seed_input_at(
                        store,
                        SHARD,
                        HOUR + h,
                        h * 10 + i,
                        &records,
                        RlogConfig::default(),
                    )
                    .await;
                }
            }
        };
        seed_hour(3).await;
        // Half an hour past hour 3's plannable instant: a head-zone hour, which
        // every pass evaluates whatever the memo holds.
        let clock = FixedClock::new(pending_plannable_ns(3) + NS_PER_HOUR / 2);
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let config = one_slot_config(&pacing);
        assert_eq!(
            crate::scan::classify_zone(HOUR + 3, clock.now_ns(), &config, None),
            crate::scan::Zone::Head
        );
        let mut memo = crate::scan::MaintainMemo::new(config.interior_reverify_ns);

        let compacting = maintain_pass(&store, &clock, &config, &mut memo).await;
        assert_eq!(compacting.compacted, 1);
        assert_eq!(backlog_of(&compacting), (0, 0), "published this pass");
        let settled = maintain_pass(&store, &clock, &config, &mut memo).await;
        assert_eq!(backlog_of(&settled), (0, 0));
        assert_eq!(
            memo.terminal_state(tenant_hash(), Signal::Logs, SHARD, HOUR + 3),
            Some(crate::scan::TerminalState::Compacted)
        );

        seed_hour(0).await;
        seed_hour(2).await;
        let _slot = take_the_slot(&pacing, &config);
        let deferred = maintain_pass(&store, &clock, &config, &mut memo).await;
        assert!(!compacted_at(&store, HOUR).await);
        assert!(!compacted_at(&store, HOUR + 2).await);
        assert_eq!(
            memo.terminal_state(tenant_hash(), Signal::Logs, SHARD, HOUR + 2),
            None,
            "hour 2 was not read"
        );
        // Hour 0 is read and deferred: 1 bucket, plannable for
        // plannable(3) + 30 min - plannable(0) = 3 h 30 min. Hours 2 and 3
        // are not read: 0 buckets, where counting the unread hour the memo
        // held no terminal state for (hour 2) gave 1 + 1 = 2.
        assert_eq!(
            backlog_of(&deferred),
            (1, 3 * NS_PER_HOUR + NS_PER_HOUR / 2)
        );
    }

    async fn compacted_at(store: &dyn ObjectStoreBackend, hour: u32) -> bool {
        let bucket = Bucket::new(tenant_hash(), Signal::Logs, SHARD, hour);
        let listing = list_bucket_with_ledger(store, &bucket, None)
            .await
            .expect("list");
        !listing.compaction_record_keys.is_empty()
    }

    /// Issue #4927, through the cursor loop: a deferred hour is not done, so
    /// the advisory cursor stays below it and the later hours wait with it.
    /// When the slot frees, the older, deferred hour is the first one the
    /// next pass lists and compacts, and the cursor then passes every hour.
    #[tokio::test]
    async fn the_deferred_older_hour_runs_first_when_the_slot_frees() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = RecordingStore::default();
        seed_pending_hours(&store).await;
        let clock = FixedClock::new(pending_sealed_now_ns());
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let config = one_slot_config(&pacing);
        let slot = take_the_slot(&pacing, &config);
        store.take();

        let report = crate::scan::scan_and_compact(
            &store,
            &clock,
            &config,
            tenant_hash(),
            Signal::Logs,
            SHARD,
        )
        .await
        .expect("deferred pass");
        let deferred = by_phase(store.take());
        assert_eq!((report.compacted, report.cursor_advanced_to), (0, None));
        let hours = PENDING_HOURS as usize;
        let mut first_only = vec![0; hours];
        first_only[0] = 1;
        assert_eq!(
            deferred,
            PassRequests {
                cursor_requests: 1,
                hour_lists: 1,
                bucket_lists: first_only.clone(),
                record_gets: first_only.iter().map(|n| 2 * n).collect(),
                record_puts: vec![0; hours],
                ..PassRequests::default()
            },
            "the cursor GET, and the oldest hour's LIST and 2 record GETs, nothing of the 5 later hours"
        );
        for h in 0..PENDING_HOURS {
            assert!(!compacted_at(&store, HOUR + h).await, "hour {h}");
        }

        drop(slot);
        let report = crate::scan::scan_and_compact(
            &store,
            &clock,
            &config,
            tenant_hash(),
            Signal::Logs,
            SHARD,
        )
        .await
        .expect("free pass");
        let first_record_put = store
            .take()
            .into_iter()
            .find(|(op, key)| *op == "put" && key.contains(".cmt") && !key.contains(PART_KEY));
        let oldest = keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR)
            .expect("hour prefix");
        assert!(
            first_record_put
                .as_ref()
                .is_some_and(|(_, key)| key.starts_with(&oldest)),
            "{first_record_put:?}"
        );
        assert_eq!(report.compacted, PENDING_HOURS as usize);
        assert_eq!(report.cursor_advanced_to, Some(HOUR + PENDING_HOURS - 1));
        for h in 0..PENDING_HOURS {
            assert!(compacted_at(&store, HOUR + h).await, "hour {h}");
        }
    }

    /// The share these tests plan under: a quarter, 2 of 8 cores.
    const QUARTER_SHARE: f64 = 0.25;

    /// An `all` process's pacing on 8 cores at `fraction` of them, with
    /// admission on and `--maintain-unit-concurrency 4`.
    fn share_pacing(clock: &FixedClock, fraction: f64) -> UnitPacing {
        let activity = Arc::new(crate::cpu_share::IngestActivity::new(Arc::new(
            clock.clone(),
        )));
        UnitPacing::new(Arc::new(clock.clone()))
            .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8))
            .with_cpu_share(crate::cpu_share::CpuSharePolicy::new(
                fraction,
                crate::cpu_share::DEFAULT_INGEST_IDLE,
                activity,
            ))
    }

    fn four_units() -> CompactorConfig {
        CompactorConfig {
            merge_resident_ceiling_bytes: Some(BUDGET / 4),
            unit_concurrency: 4,
            ..CompactorConfig::default()
        }
    }

    /// A unit's run config as `compact_bucket` builds it: the plan stamped,
    /// then the admission grant applied.
    fn planned_run(
        base: &CompactorConfig,
        plan: crate::cpu_share::UnitCpuPlan,
        grant: &UnitGrant,
    ) -> CompactorConfig {
        let mut run = CompactorConfig {
            unit_cpu: Some(plan),
            ..base.clone()
        };
        apply_grant(&mut run, grant);
        run
    }

    fn run_c_workers(config: &CompactorConfig, cores: usize) -> (usize, usize) {
        crate::rlog::predicted_level_workers(
            &run_c_shape(),
            config.merge_resident_ceiling(),
            config.unit_core_share(cores),
            Some(RUN_C_STREAM_ESTIMATE),
            None,
            None,
        )
    }

    /// Issue #3853: a share of 2 of 8 cores admits at most 2 units, each at
    /// k = 2 on 1 core, and a unit alone at k = 1 derives its workers from
    /// the share's 2 cores, not the host's 8.
    #[test]
    fn cpu_share_two_of_eight_bounds_admission_and_each_unit() {
        let clock = FixedClock::new(0);
        let pacing = share_pacing(&clock, QUARTER_SHARE);
        let plan = pacing.plan_unit_cpu();
        assert_eq!(
            (plan.usable_cores, plan.cores, plan.reason),
            (8, 2, crate::cpu_share::CpuShareReason::Share)
        );
        let base = four_units();
        let (cores, max_units) = admission_limits(&base, &plan);
        assert_eq!((cores, max_units), (2, 2));
        assert_eq!(pacing.unit_fan_out(4).0, 2);

        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let shape = run_c_shape();
        let small = estimate_at(&shape, None, 1_000);
        let first = decide_admission(&[], max_units, cores, BUDGET, limit, &small);
        let AdmissionDecision::Admit { grant, .. } = first else {
            panic!("{first:?}");
        };
        assert_eq!((grant.units, grant.core_share), (2, 1));
        let running = [RunningUnit {
            id: 0,
            grant,
            exclusive: false,
        }];
        let second = decide_admission(&running, max_units, cores, BUDGET, limit, &small);
        assert!(
            matches!(second, AdmissionDecision::Admit { grant: g, .. } if g == grant),
            "{second:?}"
        );
        let running = [
            running[0],
            RunningUnit {
                id: 1,
                grant,
                exclusive: false,
            },
        ];
        let third = decide_admission(&running, max_units, cores, BUDGET, limit, &small);
        assert!(
            matches!(
                third,
                AdmissionDecision::Defer {
                    reason: AdmissionDeferReason::NoSlots,
                    ..
                }
            ),
            "{third:?}"
        );

        // Each admitted unit derives on its 1 core.
        let shared = planned_run(&base, plan, &grant);
        assert_eq!(shared.unit_core_share(8), 1);
        assert_eq!(run_c_workers(&shared, 8).0, 1);
        // A unit alone takes the whole share, and no more.
        let alone = planned_run(&base, plan, &grant_for(BUDGET, cores, 1));
        assert_eq!(alone.unit_core_share(8), 2);
        assert_eq!(run_c_workers(&alone, 8).0, 2);
        // Without the share the same unit derives on all 8 cores.
        let mut unshared = base.clone();
        apply_grant(&mut unshared, &grant_for(BUDGET, 8, 1));
        assert_eq!(unshared.unit_core_share(8), 8);
        assert!(run_c_workers(&unshared, 8).0 > 2);
    }

    /// `--mode maintain` installs no share: the whole machine, the configured
    /// unit count, and the old derivation.
    #[test]
    fn cpu_share_maintain_mode_keeps_the_whole_machine() {
        let clock = FixedClock::new(0);
        let pacing = UnitPacing::new(Arc::new(clock.clone()))
            .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8));
        let plan = pacing.plan_unit_cpu();
        assert_eq!(
            (plan.cores, plan.reason),
            (8, crate::cpu_share::CpuShareReason::MaintainMode)
        );
        let base = four_units();
        assert_eq!(admission_limits(&base, &plan), (8, 4));
        assert_eq!(pacing.unit_fan_out(4).0, 4);
        for k in 1..=4 {
            let run = planned_run(&base, plan, &grant_for(BUDGET, 8, k));
            assert_eq!(run.unit_core_share(8), 8 / k, "k {k}");
        }
    }

    /// `--maintain-cpu-share 1.0` derives exactly what no share derives, on a
    /// host with more cores than units and on one with fewer.
    #[test]
    fn cpu_share_of_one_matches_the_old_derivation() {
        let clock = FixedClock::new(0);
        for cores in [2usize, 8, 32] {
            let activity = Arc::new(crate::cpu_share::IngestActivity::new(Arc::new(
                clock.clone(),
            )));
            let pacing = UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(cores))
                .with_cpu_share(crate::cpu_share::CpuSharePolicy::new(
                    1.0,
                    crate::cpu_share::DEFAULT_INGEST_IDLE,
                    activity,
                ));
            let plan = pacing.plan_unit_cpu();
            let base = four_units();
            assert_eq!(admission_limits(&base, &plan), (cores, 4), "{cores}");
            assert_eq!(pacing.unit_fan_out(4).0, 4);
            for k in 1..=4 {
                let grant = grant_for(BUDGET, cores, k);
                let mut old = base.clone();
                apply_grant(&mut old, &grant);
                let new = planned_run(&base, plan, &grant);
                assert_eq!(new.unit_core_share(cores), old.unit_core_share(cores));
                assert_eq!(run_c_workers(&new, cores), run_c_workers(&old, cores));
            }
        }
    }

    /// Idle widening reaches only units planned after the idle period: a
    /// unit planned under the share keeps its 1 core and its grant, and a
    /// unit planned once ingest has been idle for 60 s is admitted beside it
    /// on the whole machine's grant. The running unit's run config carries
    /// the process's pacing, as `compact_bucket`'s does, so a derivation that
    /// re-read the pacing mid-unit would widen it.
    #[test]
    fn cpu_share_idle_widening_applies_only_to_later_units() {
        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let base = CompactorConfig {
            unit_pacing: Some(Arc::clone(&pacing)),
            ..four_units()
        };
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let shape = run_c_shape();
        let small = estimate_at(&shape, None, 1_000);

        let early = pacing.plan_unit_cpu();
        let (cores, max_units) = admission_limits(&base, &early);
        let AdmissionDecision::Admit { grant: held, .. } =
            decide_admission(&[], max_units, cores, BUDGET, limit, &small)
        else {
            panic!("the first unit is admitted");
        };
        let running_unit = planned_run(&base, early, &held);
        assert_eq!(running_unit.unit_core_share(8), 1);

        clock.set(59_999_999_999);
        assert_eq!(pacing.plan_unit_cpu(), early);

        clock.set(60_000_000_000);
        let late = pacing.plan_unit_cpu();
        assert_eq!(
            (late.cores, late.reason),
            (8, crate::cpu_share::CpuShareReason::IdleWidening)
        );
        let (cores, max_units) = admission_limits(&base, &late);
        assert_eq!((cores, max_units), (8, 4));
        let running = [RunningUnit {
            id: 0,
            grant: held,
            exclusive: false,
        }];
        let decision = decide_admission(&running, max_units, cores, BUDGET, limit, &small);
        let AdmissionDecision::Admit { grant: wide, .. } = decision else {
            panic!("{decision:?}");
        };
        assert_eq!((wide.units, wide.core_share), (4, 2));
        // The running unit's plan is a value on its own run config: its
        // core share and the workers derived from it stay at 1.
        assert_eq!(running_unit.unit_core_share(8), 1);
        assert_eq!(run_c_workers(&running_unit, 8).0, 1);
        assert_eq!(running[0].grant, held);

        // An ingest request ends the widening for units planned after it.
        pacing
            .cpu_share()
            .expect("installed")
            .activity()
            .note_request();
        assert_eq!(pacing.plan_unit_cpu().cores, 2);
    }

    /// The plan of a share of 0.25 on 8 cores while ingest is active: 2 cores.
    fn share_plan() -> crate::cpu_share::UnitCpuPlan {
        let clock = FixedClock::new(0);
        let plan = share_pacing(&clock, QUARTER_SHARE).plan_unit_cpu();
        assert_eq!(
            (plan.usable_cores, plan.cores, plan.reason),
            (8, 2, crate::cpu_share::CpuShareReason::Share)
        );
        plan
    }

    /// Issue #3853 deadline widening, on 8 cores at a share of 2. A unit
    /// sized like run D (117,000,000 rows, its stream estimate known)
    /// predicts 3,870.6 s alone on the share's 2 cores and 2,614.0 s on 3,
    /// both past the 2,160 s limit, and 1,985.6 s on 4. When it cannot take
    /// the scatter route it is planned alone on 4 cores, not force-admitted
    /// on 2 and not widened to the whole machine's 8 (1,204.5 s). When it
    /// can (issue #5325), it is held on the share's 2 cores with reason
    /// `share_route`, forced, and its widening's `fits` is true.
    #[test]
    fn deadline_widening_plans_run_d_at_the_least_cores_that_fit() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let plan = share_plan();
        let (cores, max_units) = admission_limits(&four_units(), &plan);
        assert_eq!((cores, max_units), (2, 2));
        let shape = run_c_shape();
        let estimate = estimate_at(&shape, Some(RUN_C_STREAM_ESTIMATE), 117_000_000);
        // Two units on the share's 2 cores, 1 core each.
        close(estimate(&grant_for(BUDGET, 2, 2)).secs, 7_640.6);
        close(estimate(&grant_for(BUDGET, 2, 1)).secs, 3_870.6);
        close(estimate(&grant_for(BUDGET, 3, 1)).secs, 2_614.0);
        close(estimate(&grant_for(BUDGET, 4, 1)).secs, 1_985.6);
        close(estimate(&grant_for(BUDGET, 8, 1)).secs, 1_204.5);
        assert!(estimate(&grant_for(BUDGET, 3, 1)).secs > limit);
        assert!(estimate(&grant_for(BUDGET, 4, 1)).secs <= limit);

        // Without widening, admission force-admits it on the share's 2 cores.
        let at_share = decide_admission(&[], max_units, cores, BUDGET, limit, &estimate);
        assert!(
            matches!(at_share, AdmissionDecision::Admit { grant, forced: true, widened: None, .. } if grant == grant_for(BUDGET, 2, 1)),
            "{at_share:?}"
        );

        let decision =
            decide_admission_under_plan(&[], max_units, &plan, BUDGET, limit, false, |g, _| {
                estimate(g)
            });
        let AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced: false,
            widened: Some(widened),
        } = decision
        else {
            panic!("{decision:?}");
        };
        assert_eq!(widened.cores, 4);
        assert_eq!(
            (widened.share_cores, widened.fits, widened.route),
            (2, true, false)
        );
        close(widened.share_secs, 3_870.6);
        assert_eq!(grant, grant_for(BUDGET, 4, 1));
        assert_eq!(
            (grant.units, grant.core_share, grant.ceiling),
            (1, 4, BUDGET)
        );
        assert_eq!((unit.level1_workers, unit.level2_workers), (4, 4));
        close(unit.secs, 1_985.6);

        // The run derives its workers on the widened plan's 4 cores.
        let wide = plan.deadline_widened(widened.cores);
        assert_eq!(
            (wide.usable_cores, wide.cores, wide.reason),
            (8, 4, crate::cpu_share::CpuShareReason::DeadlineWidening)
        );
        let run = planned_run(&four_units(), wide, &grant);
        assert_eq!(run.unit_core_share(8), 4);
        assert_eq!(run_c_workers(&run, 8), (4, 4));

        // With the route, the same unit is held on the share's 2 cores.
        let held =
            decide_admission_under_plan(&[], max_units, &plan, BUDGET, limit, true, |g, _| {
                estimate(g)
            });
        let AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced: true,
            widened: Some(widened),
        } = held
        else {
            panic!("{held:?}");
        };
        assert_eq!(grant, grant_for(BUDGET, 2, 1));
        close(unit.secs, 3_870.6);
        assert_eq!(
            (
                widened.cores,
                widened.share_cores,
                widened.route,
                widened.fits
            ),
            (2, 2, true, true)
        );
        close(widened.share_secs, 3_870.6);
        let run_plan = widened.plan(&plan);
        assert_eq!(
            (run_plan.usable_cores, run_plan.cores, run_plan.reason),
            (8, 2, crate::cpu_share::CpuShareReason::ShareRoute)
        );
    }

    /// Issue #5325, at the default share of 3 of 8 cores while ingest is
    /// active. The 160k arm's first ramp-hour unit was priced at 2,226.0 s
    /// on the share's 3 cores and 2,095.2 s on 4, against the 2,160 s limit.
    /// The estimate is injected per core share; only those two figures come
    /// from the measurement, the rest are chosen so that no `k` above 1
    /// fits on the share and every count above 4 fits. (a) A unit that can
    /// take the scatter route is held alone on the share's 3 cores with
    /// reason `share_route`, forced, though 4 cores would fit. (b) One that
    /// cannot is widened to 4 with reason `deadline_widening`. (c) With
    /// ingest idle past the idle period the plan is `idle_widening` on 8 and
    /// no widening is attempted.
    #[test]
    fn a_ramp_hour_route_unit_is_held_on_the_share() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        close(limit, 2_160.0);
        let estimate = |grant: &UnitGrant| UnitEstimate {
            secs: match grant.core_share {
                1 => 6_000.0,
                2 => 3_000.0,
                3 => 2_226.0,
                4 => 2_095.2,
                _ => 2_000.0,
            },
            model: EstimateModel::TwoLevel,
            level1_workers: grant.core_share,
            level2_workers: grant.core_share,
            spill_workers: 0,
            range_workers: 0,
        };
        assert!(estimate(&grant_for(BUDGET, 3, 1)).secs > limit);
        assert!(estimate(&grant_for(BUDGET, 4, 1)).secs <= limit);
        let clock = FixedClock::new(0);
        let pacing = share_pacing(&clock, crate::cpu_share::DEFAULT_MAINTAIN_CPU_SHARE);
        let plan = pacing.plan_unit_cpu();
        assert_eq!(
            (plan.usable_cores, plan.cores, plan.reason),
            (8, 3, crate::cpu_share::CpuShareReason::Share)
        );
        assert!(plan.limited());
        let (_, max_units) = admission_limits(&four_units(), &plan);
        assert_eq!(max_units, 3);

        // (a) The route: held on the share's 3 cores, forced.
        let held =
            decide_admission_under_plan(&[], max_units, &plan, BUDGET, limit, true, |g, _| {
                estimate(g)
            });
        let AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced,
            widened: Some(widened),
        } = held
        else {
            panic!("{held:?}");
        };
        assert!(forced, "{held:?}");
        assert_eq!(grant, grant_for(BUDGET, 3, 1));
        close(unit.secs, 2_226.0);
        assert_eq!(
            (
                widened.share_cores,
                widened.cores,
                widened.route,
                widened.fits
            ),
            (3, 3, true, true)
        );
        close(widened.share_secs, 2_226.0);
        let run_plan = widened.plan(&plan);
        assert_eq!(
            (run_plan.usable_cores, run_plan.cores, run_plan.reason),
            (8, 3, crate::cpu_share::CpuShareReason::ShareRoute)
        );
        assert_eq!(run_plan.reason.label(), "share_route");

        // (b) No route: widened to 4, the least count that fits.
        let wide =
            decide_admission_under_plan(&[], max_units, &plan, BUDGET, limit, false, |g, _| {
                estimate(g)
            });
        let AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced,
            widened: Some(widened),
        } = wide
        else {
            panic!("{wide:?}");
        };
        assert!(!forced, "{wide:?}");
        assert_eq!(grant, grant_for(BUDGET, 4, 1));
        close(unit.secs, 2_095.2);
        assert_eq!(
            (
                widened.share_cores,
                widened.cores,
                widened.route,
                widened.fits
            ),
            (3, 4, false, true)
        );
        close(widened.share_secs, 2_226.0);
        let run_plan = widened.plan(&plan);
        assert_eq!(
            (run_plan.usable_cores, run_plan.cores, run_plan.reason),
            (8, 4, crate::cpu_share::CpuShareReason::DeadlineWidening)
        );
        assert_eq!(run_plan.reason.label(), "deadline_widening");

        // (c) Ingest idle: the whole machine, decided as with no share.
        clock.set(crate::cpu_share::DEFAULT_INGEST_IDLE.as_nanos() as i64);
        let idle = pacing.plan_unit_cpu();
        assert_eq!(
            (idle.usable_cores, idle.cores, idle.reason),
            (8, 8, crate::cpu_share::CpuShareReason::IdleWidening)
        );
        let (cores, max_units) = admission_limits(&four_units(), &idle);
        for route in [false, true] {
            let decision =
                decide_admission_under_plan(&[], max_units, &idle, BUDGET, limit, route, |g, _| {
                    estimate(g)
                });
            assert_eq!(
                decision,
                decide_admission(&[], max_units, cores, BUDGET, limit, estimate),
                "{route}"
            );
            assert!(
                matches!(decision, AdmissionDecision::Admit { widened: None, .. }),
                "{route} {decision:?}"
            );
        }
    }

    /// A unit that fits at the share is not widened: 60,000,000 rows predict
    /// 1,984.9 s alone on the share's 2 cores, under the 2,160 s limit, so
    /// it is admitted there exactly as with no widening, whether or not it
    /// can take the scatter route.
    #[test]
    fn deadline_widening_leaves_a_unit_that_fits_at_the_share() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let plan = share_plan();
        let shape = run_c_shape();
        let estimate = estimate_at(&shape, Some(RUN_C_STREAM_ESTIMATE), 60_000_000);
        for route in [false, true] {
            let decision =
                decide_admission_under_plan(&[], 2, &plan, BUDGET, limit, route, |g, _| {
                    estimate(g)
                });
            let AdmissionDecision::Admit {
                grant,
                estimate: unit,
                forced: false,
                widened: None,
            } = decision
            else {
                panic!("{route} {decision:?}");
            };
            assert_eq!(grant, grant_for(BUDGET, 2, 1));
            assert_eq!(grant.core_share, 2);
            close(unit.secs, 1_984.9);
            assert_eq!(
                decision,
                decide_admission(&[], 2, 2, BUDGET, limit, &estimate)
            );
        }
    }

    /// A unit that fits at no core count and cannot take the scatter route
    /// takes the path it took before the share, on the whole machine: run
    /// D's 117,000,000 rows on a first attempt, with no stream estimate known
    /// (level 2 priced at 1 worker), predict 5,807.6 s on the share's 2 cores
    /// and 4,432.9 s on all 8. It is force-admitted alone on 8 with the
    /// grant, estimate and core share a process with no share gives it.
    #[test]
    fn deadline_widening_takes_the_whole_machine_when_no_count_fits() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let plan = share_plan();
        let shape = run_c_shape();
        let estimate = estimate_at(&shape, None, 117_000_000);
        close(estimate(&grant_for(BUDGET, 2, 1)).secs, 5_807.6);
        close(estimate(&grant_for(BUDGET, 8, 1)).secs, 4_432.9);
        let decision =
            decide_admission_under_plan(&[], 2, &plan, BUDGET, limit, false, |g, _| estimate(g));
        let AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced: true,
            widened: Some(widened),
        } = decision
        else {
            panic!("{decision:?}");
        };
        assert_eq!((widened.cores, widened.fits), (8, false));
        close(widened.share_secs, 5_807.6);
        // Before the share: the same forced admit on the usable cores.
        let unshared = decide_admission(&[], 4, 8, BUDGET, limit, &estimate);
        assert!(
            matches!(unshared, AdmissionDecision::Admit { grant: g, estimate: e, forced: true, .. } if g == grant && e == unit),
            "{unshared:?}"
        );
        assert_eq!(grant, grant_for(BUDGET, 8, 1));
        close(unit.secs, 4_432.9);
        let wide = plan.deadline_widened(widened.cores);
        assert!(!wide.limited());
        let mut old = four_units();
        apply_grant(&mut old, &grant);
        assert_eq!(
            planned_run(&four_units(), wide, &grant).unit_core_share(8),
            8
        );
        assert_eq!(old.unit_core_share(8), 8);
    }

    /// Idle widening, maintain mode and a share of 1.0 decide every unit
    /// exactly as admission with no widening does, and widen none.
    #[test]
    fn deadline_widening_leaves_whole_machine_plans_alone() {
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let clock = FixedClock::new(0);
        let idle = share_pacing(&clock, QUARTER_SHARE);
        clock.set(crate::cpu_share::DEFAULT_INGEST_IDLE.as_nanos() as i64);
        let plans = [
            idle.plan_unit_cpu(),
            crate::cpu_share::plan_unit_cpu(None, 8),
            share_pacing(&clock, 1.0).plan_unit_cpu(),
        ];
        assert_eq!(
            plans.map(|p| p.reason),
            [
                crate::cpu_share::CpuShareReason::IdleWidening,
                crate::cpu_share::CpuShareReason::MaintainMode,
                crate::cpu_share::CpuShareReason::Share,
            ]
        );
        let shape = run_c_shape();
        for plan in &plans {
            assert_eq!(plan.cores, 8);
            let (cores, max_units) = admission_limits(&four_units(), plan);
            for (rows, known) in [
                (60_000_000, Some(RUN_C_STREAM_ESTIMATE)),
                (117_000_000, Some(RUN_C_STREAM_ESTIMATE)),
                (117_000_000, None),
                (1_000_000_000, None),
            ] {
                let estimate = estimate_at(&shape, known, rows);
                for route in [false, true] {
                    let decision = decide_admission_under_plan(
                        &[],
                        max_units,
                        plan,
                        BUDGET,
                        limit,
                        route,
                        |g, _| estimate(g),
                    );
                    assert_eq!(
                        decision,
                        decide_admission(&[], max_units, cores, BUDGET, limit, &estimate),
                        "{plan:?} {rows} {route}"
                    );
                    assert!(
                        matches!(decision, AdmissionDecision::Admit { widened: None, .. }),
                        "{decision:?}"
                    );
                }
            }
        }
    }

    /// [`four_units`] on `pacing`, with the scatter route switched on or off
    /// and a scratch root or none.
    fn route_config(pacing: &Arc<UnitPacing>, route: bool, scratch: bool) -> CompactorConfig {
        CompactorConfig {
            unit_pacing: Some(Arc::clone(pacing)),
            rlog_scatter_route: route,
            scratch_dir: scratch.then(|| std::path::PathBuf::from("/nonexistent/ravel-scratch")),
            ..four_units()
        }
    }

    /// `bucket`'s run config as `compact_bucket` builds it, with the run's
    /// deadline starting at `clock`'s now.
    fn with_run_deadline(
        config: &CompactorConfig,
        clock: &FixedClock,
        bucket: &Bucket,
    ) -> CompactorConfig {
        CompactorConfig {
            run_deadline: Some(RunDeadline {
                clock: Arc::new(clock.clone()),
                start_ns: clock.now_ns(),
                lifetime_ns: config.max_compaction_lifetime_ns,
                bucket: *bucket,
                abandoned: Arc::default(),
                route_priced: false,
            }),
            ..config.clone()
        }
    }

    /// The `keep` of an [`admit_unit`] call that holds no commit records.
    fn keep_none(_: &UnitAdmission) -> HeldRecords {
        HeldRecords {
            kept: 0,
            reused: false,
        }
    }

    /// Admit a unit of `rows` rows priced with run C's shape, and with run
    /// C's stream estimate when `known`, under `plan`.
    fn admit_run_c(
        config: &CompactorConfig,
        bucket: &Bucket,
        rows: u64,
        known: bool,
        plan: &crate::cpu_share::UnitCpuPlan,
    ) -> (AdmissionTicket, AdmittedUnit) {
        let pacing = config.unit_pacing.as_ref().expect("pacing");
        let admission = pacing.admission.as_ref().expect("admission on");
        learn(admission, bucket, |l| {
            l.shape = Some(run_c_shape());
            l.stream_estimate = known.then_some(RUN_C_STREAM_ESTIMATE);
        });
        let Ok(Some(admitted)) = admit_unit(config, bucket, &[1], &[rows], plan, keep_none) else {
            panic!("the unit is admitted");
        };
        admitted
    }

    /// Issue #3853, the share-route rule, on 8 cores at a share of 2. Run
    /// D's 117,000,000 rows on a first attempt (no stream estimate, level 2
    /// priced at 1 worker) fit at no core count: 5,807.6 s on the share's 2
    /// cores, 4,432.9 s on all 8, both past the 2,160 s limit, by the
    /// injected two-level estimate. Through admission with the scatter route
    /// on and a scratch root, the `k = 1` grant is priced by the route
    /// model: 900,000,000 rows price at 9,315.0 s on the share's 2 cores and
    /// 2,328.75 s on all 8, so the unit is force-admitted alone on the
    /// share's 2 cores with reason `share_route`, the grant `k = 1` on 2
    /// cores and its estimate there, `fits` false, and registered exclusive;
    /// it is not counted as widened. 234,000,000 rows price at 2,421.9 s on
    /// the share's 2 cores and fit on 3 (1,614.6 s), so they are held on the
    /// share's 2 cores too, with `fits` true, and are not counted as widened
    /// either.
    #[test]
    fn share_route_holds_a_first_attempt_on_the_share_when_no_count_fits() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let plan = share_plan();
        let shape = run_c_shape();
        let estimate = estimate_at(&shape, None, 117_000_000);
        let decision =
            decide_admission_under_plan(&[], 2, &plan, BUDGET, limit, true, |g, _| estimate(g));
        let AdmissionDecision::Admit {
            grant,
            estimate: unit,
            forced: true,
            widened: Some(held),
        } = decision
        else {
            panic!("{decision:?}");
        };
        assert_eq!(grant, grant_for(BUDGET, 2, 1));
        close(unit.secs, 5_807.6);
        assert_eq!(
            (held.cores, held.share_cores, held.fits, held.route),
            (2, 2, false, true)
        );
        close(held.share_secs, 5_807.6);
        let run_plan = held.plan(&plan);
        assert_eq!(
            (run_plan.usable_cores, run_plan.cores, run_plan.reason),
            (8, 2, crate::cpu_share::CpuShareReason::ShareRoute)
        );
        assert_eq!(run_plan.reason.label(), "share_route");
        assert_eq!(
            planned_run(&four_units(), run_plan, &grant).unit_core_share(8),
            2
        );

        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let config = route_config(&pacing, true, true);
        assert!(crate::rlog::scatter_route_available(&config));
        let plan = pacing.plan_unit_cpu();
        let (ticket, admitted) = admit_run_c(&config, &logs_bucket(1), 900_000_000, false, &plan);
        assert_eq!(admitted.cpu, plan.share_route());
        assert_eq!(admitted.grant, grant_for(BUDGET, 2, 1));
        close(admitted.estimate_secs, 9_315.0);
        assert_eq!(admitted.model, EstimateModel::Route);
        let held = admitted.widened.expect("held on the share");
        assert_eq!((held.fits, held.route), (false, true));
        let admission = pacing.admission.as_ref().expect("admission on");
        {
            let running = lock_running(&admission.running);
            assert_eq!(running.units.len(), 1);
            assert!(running.units[0].exclusive);
        }
        let small = UnitInputs {
            inputs: 1,
            rows: 1_000,
            shape: run_c_shape(),
        };
        let (running, decision, ..) =
            decide_unit(&config, admission, &logs_bucket(2), &small, &plan);
        drop(running);
        assert!(
            matches!(
                decision,
                AdmissionDecision::Defer {
                    reason: AdmissionDeferReason::NoSlots,
                    ..
                }
            ),
            "{decision:?}"
        );
        drop(ticket);

        let widened_before = compaction_deadline_widened_total();
        let (_ticket, known) = admit_run_c(&config, &logs_bucket(3), 234_000_000, true, &plan);
        assert_eq!(known.cpu, plan.share_route());
        assert_eq!(known.grant, grant_for(BUDGET, 2, 1));
        close(known.estimate_secs, 2_421.9);
        let held = known.widened.expect("held on the share");
        assert_eq!((held.fits, held.route), (true, true));
        assert_eq!(compaction_deadline_widened_total(), widened_before);
    }

    /// Without the route, the previous rule stands: with the switch off,
    /// with no scratch root, or both, a first attempt of 117,000,000 rows is
    /// force-admitted alone on all 8 cores (4,432.9 s), and with its stream
    /// estimate known it is widened to 4 (1,985.6 s), the least count that
    /// fits.
    #[test]
    fn without_the_route_a_unit_that_fits_nowhere_takes_the_whole_machine() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        for (route, scratch) in [(false, true), (true, false), (false, false)] {
            let clock = FixedClock::new(0);
            let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
            let config = route_config(&pacing, route, scratch);
            assert!(!crate::rlog::scatter_route_available(&config));
            let plan = pacing.plan_unit_cpu();
            let (ticket, first) = admit_run_c(&config, &logs_bucket(1), 117_000_000, false, &plan);
            assert_eq!(first.cpu, plan.deadline_widened(8), "{route} {scratch}");
            assert_eq!(first.grant, grant_for(BUDGET, 8, 1));
            close(first.estimate_secs, 4_432.9);
            let widened = first.widened.expect("widened");
            assert_eq!((widened.fits, widened.route), (false, false));
            drop(ticket);
            let (_ticket, known) = admit_run_c(&config, &logs_bucket(2), 117_000_000, true, &plan);
            assert_eq!(known.cpu, plan.deadline_widened(4), "{route} {scratch}");
            close(known.estimate_secs, 1_985.6);
        }
    }

    /// A bucket whose last attempt the route refused is priced as one that
    /// cannot take the route, though the route is on and has a scratch root:
    /// its next first-attempt-priced unit of 117,000,000 rows is priced by
    /// the two-level model and takes all 8 cores, not the share's 2. A
    /// bucket the route never refused is still held on the share: its
    /// 234,000,000 rows price at 2,421.9 s by the route model on the share's
    /// 2 cores, past the limit, so it is planned `share_route`.
    #[test]
    fn a_route_refusal_prices_the_next_attempt_without_the_route() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let config = route_config(&pacing, true, true);
        let plan = pacing.plan_unit_cpu();
        let refused = logs_bucket(1);
        note_route_refused(&with_run_deadline(&config, &clock, &refused));
        let admission = pacing.admission.as_ref().expect("admission on");
        assert!(
            learned_unit(admission, &refused)
                .expect("learned")
                .route_refused
        );
        let (ticket, next) = admit_run_c(&config, &refused, 117_000_000, false, &plan);
        assert_eq!(next.cpu, plan.deadline_widened(8));
        assert_eq!(next.grant, grant_for(BUDGET, 8, 1));
        drop(ticket);

        let (_ticket, other) = admit_run_c(&config, &logs_bucket(2), 234_000_000, false, &plan);
        assert_eq!(other.cpu, plan.share_route());
    }

    /// An admitted unit's run config as `compact_bucket` builds it: the plan
    /// admission gave it, and the run's deadline starting at `clock`'s now.
    fn admitted_unit_run(
        config: &CompactorConfig,
        clock: &FixedClock,
        bucket: &Bucket,
        admitted: &AdmittedUnit,
    ) -> CompactorConfig {
        let mut run = CompactorConfig {
            unit_cpu: Some(admitted.cpu),
            ..with_run_deadline(config, clock, bucket)
        };
        if let Some(deadline) = run.run_deadline.as_mut() {
            deadline.route_priced = admitted.model == EstimateModel::Route;
        }
        run
    }

    /// A run planned with reason `share` on a two-level estimate that the
    /// lifetime abandons records nothing. 20,000,000 rows fit the two-level
    /// price at `k = 2` on the share (1,306.1 s on 1 core), so the unit is
    /// planned `share` on 2 cores at that grant, priced by the two-level
    /// model, with the route available. Past its lifetime the check before
    /// a part PUT abandons the run and counts `before_part_put` once. The
    /// bucket has neither a `share_route` abandon nor a route-priced abandon
    /// recorded, its next attempt gets the same grant as before, and a
    /// first-attempt-priced unit of 234,000,000 rows of the same bucket is
    /// still held on the share's 2 cores with reason `share_route`.
    #[test]
    fn a_lifetime_abandon_of_a_share_run_records_nothing() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let config = route_config(&pacing, true, true);
        let plan = pacing.plan_unit_cpu();
        let bucket = logs_bucket(1);
        let (ticket, first) = admit_run_c(&config, &bucket, 20_000_000, true, &plan);
        assert_eq!(
            (first.cpu.reason, first.cpu.cores, first.cpu.usable_cores),
            (crate::cpu_share::CpuShareReason::Share, 2, 8)
        );
        assert_eq!(first.grant, grant_for(BUDGET, 2, 2));
        assert_eq!(first.model, EstimateModel::TwoLevel);
        close(first.estimate_secs, 1_306.1);
        let run = admitted_unit_run(&config, &clock, &bucket, &first);
        let reason = DeadlineAbandonReason::BeforePartPut;
        let before = compaction_deadline_abandoned_total(reason);
        assert!(check_run_deadline(&run, reason).is_ok());
        clock.set(config.max_compaction_lifetime_ns + 1);
        assert!(check_run_deadline(&run, reason).is_err());
        assert_eq!(compaction_deadline_abandoned_total(reason) - before, 1);
        drop(ticket);
        assert!(
            !pacing.share_route_abandoned(&bucket),
            "the abandon of a run planned `share` was recorded"
        );
        assert!(
            !pacing.route_priced_abandoned(&bucket),
            "the abandon of a run priced two-level was recorded as route-priced"
        );
        assert!(!pacing.route_refused(&bucket));

        clock.set(0);
        assert_eq!(pacing.plan_unit_cpu(), plan);
        let (ticket, next) = admit_run_c(&config, &bucket, 20_000_000, true, &plan);
        assert_eq!(next.cpu, plan, "the next attempt is planned as before");
        assert_eq!(next.grant, first.grant);
        drop(ticket);
        let (_ticket, large) = admit_run_c(&config, &bucket, 234_000_000, false, &plan);
        assert_eq!(
            large.cpu,
            plan.share_route(),
            "the abandon of a run planned `share` priced the bucket without the route"
        );
    }

    /// The record of a `share_route` abandon lasts as long as the bucket's
    /// learned state, as a route refusal's does: only the cap on remembered
    /// buckets drops it. A first-attempt-priced unit of 234,000,000 rows is
    /// planned `share_route` on the share's 2 cores (2,421.9 s by the route
    /// model) and abandoned past its lifetime at a check between the levels,
    /// which records `share_route_abandoned` and not
    /// `route_priced_abandoned`. With 255 other buckets learned
    /// after it the record stands and each of the next two attempts takes
    /// all 8 cores with reason `deadline_widening` and is counted as widened;
    /// the 256th other bucket pushes the bucket's learned state out, and its
    /// next attempt is planned `share_route` on 2 cores again.
    #[test]
    fn a_share_route_abandon_is_kept_until_the_bucket_is_forgotten() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let config = route_config(&pacing, true, true);
        let plan = pacing.plan_unit_cpu();
        let bucket = logs_bucket(1);
        let (ticket, first) = admit_run_c(&config, &bucket, 234_000_000, false, &plan);
        assert_eq!(first.cpu, plan.share_route());
        assert_eq!((first.cpu.cores, first.cpu.usable_cores), (2, 8));
        let run = admitted_unit_run(&config, &clock, &bucket, &first);
        clock.set(config.max_compaction_lifetime_ns + 1);
        assert!(check_run_deadline(&run, DeadlineAbandonReason::BetweenLevels).is_err());
        drop(ticket);
        clock.set(0);
        assert!(pacing.share_route_abandoned(&bucket));
        assert!(!pacing.route_refused(&bucket));
        assert!(!pacing.route_priced_abandoned(&bucket));

        let admission = pacing.admission.as_ref().expect("admission on");
        let others = LEARNED_UNITS_CAP as u32;
        assert_eq!(others, 256);
        for shard in 2..=others {
            learn(admission, &logs_bucket(shard), |_| {});
        }
        assert_eq!(lock_learned(&admission.learned).len(), LEARNED_UNITS_CAP);
        assert!(pacing.share_route_abandoned(&bucket));
        assert!(!pacing.route_priced_abandoned(&bucket));
        // Each admitted attempt planned `deadline_widening` is counted.
        let widened_before = compaction_deadline_widened_total();
        for attempt in 1..=2 {
            let (ticket, next) = admit_run_c(&config, &bucket, 234_000_000, false, &plan);
            assert_eq!(next.cpu, plan.deadline_widened(8));
            assert_eq!(next.grant, grant_for(BUDGET, 8, 1));
            drop(ticket);
            assert_eq!(
                compaction_deadline_widened_total() - widened_before,
                attempt
            );
        }

        learn(admission, &logs_bucket(others + 1), |_| {});
        assert!(learned_unit(admission, &bucket).is_none());
        assert!(!pacing.share_route_abandoned(&bucket));
        let (_ticket, again) = admit_run_c(&config, &bucket, 234_000_000, false, &plan);
        assert_eq!(again.cpu, plan.share_route());
    }

    /// A `share_route` unit the two-level merge's after-plan estimate check
    /// stops is recorded as one a deadline check stops is. A
    /// first-attempt-priced unit of 234,000,000 rows is planned
    /// `share_route` on the share's 2 cores. At 2 level-1 workers and 1
    /// level-2 worker on 2 cores its levels are priced at 11,414.0 s, past
    /// the 3,600 s lifetime, so the check abandons the run and counts
    /// `estimate_after_plan` once. The bucket's next attempt takes all 8
    /// cores with reason `deadline_widening`.
    #[test]
    fn a_share_route_unit_stopped_by_the_after_plan_estimate_is_widened_next() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let config = route_config(&pacing, true, true);
        let plan = pacing.plan_unit_cpu();
        let bucket = logs_bucket(1);
        let (ticket, first) = admit_run_c(&config, &bucket, 234_000_000, false, &plan);
        assert_eq!(first.cpu, plan.share_route());
        let run = admitted_unit_run(&config, &clock, &bucket, &first);
        close(estimate_unit_levels_secs(234_000_000, 2, 1, 2), 11_414.0);
        let reason = DeadlineAbandonReason::EstimateAfterPlan;
        let before = compaction_deadline_abandoned_total(reason);
        assert!(check_unit_estimate_after_plan(&run, None, 234_000_000, 2, 1, 2).is_err());
        assert_eq!(compaction_deadline_abandoned_total(reason) - before, 1);
        drop(ticket);
        assert!(pacing.share_route_abandoned(&bucket));
        assert!(!pacing.route_refused(&bucket));
        let (_ticket, next) = admit_run_c(&config, &bucket, 234_000_000, false, &plan);
        assert_eq!(
            next.cpu,
            plan.deadline_widened(8),
            "the attempt after a share_route abandon is widened, not held on the share again"
        );
    }

    /// A [`TripClock`] that stays at its base until it is armed.
    struct ArmedTripClock {
        armed: std::sync::atomic::AtomicBool,
        tripping: TripClock,
    }

    impl Clock for ArmedTripClock {
        fn now_ns(&self) -> i64 {
            if self.armed.load(Ordering::Relaxed) {
                self.tripping.now_ns()
            } else {
                self.tripping.base_ns
            }
        }
    }

    /// What one attempt of [`share_route_abandon_then_widened`]'s bucket did:
    /// its outcome, the fields of its plan line, and its ledger report.
    struct ShareAttempt {
        outcome: CompactionOutcome,
        reason: String,
        cores: String,
        share_cores: Option<String>,
        usable_cores: String,
        deadline_fits: Option<String>,
        log: String,
        report: RunRequestReport,
    }

    /// One logs bucket of 3 inputs of 50 rows on a share of 2 of 8 cores
    /// while ingest is active, with the scatter route on and a scratch root.
    /// The admission limit is 0.1 ms (the fraction scaled down from the
    /// hour), under the 0.129 ms the model's plan term alone prices 150 rows
    /// at, and under the route model's 0.388 ms for them on all 8 cores, so
    /// the unit fits at no core count. Its geometry merges in one level, so
    /// the merge never calls the route.
    ///
    /// The first attempt runs under a clock that crosses the lifetime once
    /// `trip` holds, the second under the same clock disarmed, on the same
    /// pacing. Returns both attempts and the pacing; the widened counter and
    /// the abandoned counter of `counted` are asserted here.
    async fn share_route_abandon_then_widened(
        name: &str,
        trip: fn(&RunRequestReport) -> bool,
        counted: Option<DeadlineAbandonReason>,
    ) -> (ShareAttempt, ShareAttempt, Arc<UnitPacing>) {
        assert!(estimate_unit_wall_secs(150, 8, 8, 8) > 0.000_1);
        assert!(estimate_route_secs(150, 8, 8, 8) > 0.000_1);
        abandon_then_widened(name, trip, counted, 0.000_1, "share_route").await
    }

    /// The bucket of [`share_route_abandon_then_widened`] against an
    /// admission limit of `limit_secs`, its first attempt planned with
    /// reason `first_reason` on the share's 2 cores.
    async fn abandon_then_widened(
        name: &str,
        trip: fn(&RunRequestReport) -> bool,
        counted: Option<DeadlineAbandonReason>,
        limit_secs: f64,
        first_reason: &str,
    ) -> (ShareAttempt, ShareAttempt, Arc<UnitPacing>) {
        let store = counting_store();
        seed_bucket(&store, SHARD, 3, 50, 4).await;
        let ledger = RequestLedger::new();
        let base = four_units();
        let clock = Arc::new(ArmedTripClock {
            armed: std::sync::atomic::AtomicBool::new(true),
            tripping: TripClock {
                base_ns: sealed_now_ns(),
                past_ns: sealed_now_ns() + base.max_compaction_lifetime_ns + 1,
                ledger: ledger.clone(),
                trip,
            },
        });
        let activity = Arc::new(crate::cpu_share::IngestActivity::new(Arc::new(
            FixedClock::new(sealed_now_ns()),
        )));
        let pacing = Arc::new(
            UnitPacing::new(clock.clone())
                .with_admission(limit_secs / LIFETIME_SECS, Some(8))
                .with_cpu_share(crate::cpu_share::CpuSharePolicy::new(
                    QUARTER_SHARE,
                    crate::cpu_share::DEFAULT_INGEST_IDLE,
                    activity,
                )),
        );
        let dir = fresh_scratch(name);
        let config = CompactorConfig {
            unit_pacing: Some(Arc::clone(&pacing)),
            request_ledger: Some(ledger.clone()),
            rlog_scatter_route: true,
            scratch_dir: Some(dir.clone()),
            ..base
        };
        assert!(crate::rlog::scatter_route_available(&config));
        let bucket = logs_bucket(SHARD);
        let attempt = || async {
            let log = super::tests::Captured::default();
            let writer = log.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish();
            let guard = tracing::subscriber::set_default(subscriber);
            let outcome = compact_bucket(&store, clock.as_ref(), &config, &bucket)
                .await
                .expect("compact");
            drop(guard);
            let bytes = log.0.lock().expect("log buffer lock").clone();
            let log = String::from_utf8_lossy(&bytes).into_owned();
            let lines: Vec<&str> = log
                .lines()
                .filter(|l| l.contains("compaction unit planned under a CPU share"))
                .collect();
            assert_eq!(lines.len(), 1, "one plan line: {log}");
            let field = |name: &str| log_value(lines[0], name).to_string();
            let optional =
                |name: &str| lines[0].contains(&format!(" {name}=")).then(|| field(name));
            ShareAttempt {
                outcome,
                reason: field("cpu_share_reason"),
                cores: field("cpu_share_cores"),
                share_cores: optional("share_cores"),
                usable_cores: field("usable_cores"),
                deadline_fits: optional("deadline_fits"),
                report: ledger.report(),
                log,
            }
        };
        let abandoned_total =
            || DeadlineAbandonReason::ALL.map(|r| (r, compaction_deadline_abandoned_total(r)));
        let widened_before = compaction_deadline_widened_total();
        let abandoned_before = abandoned_total();

        let first = attempt().await;
        assert_eq!(
            (first.reason.as_str(), first.cores.as_str()),
            (first_reason, "2"),
            "the first attempt is planned on the share: {}",
            first.log
        );
        assert_eq!(
            compaction_deadline_widened_total() - widened_before,
            0,
            "a unit planned on the share is not counted as widened"
        );
        let abandoned_after = abandoned_total();
        for ((reason, before), (_, after)) in abandoned_before.iter().zip(abandoned_after) {
            assert_eq!(
                after - before,
                u64::from(counted == Some(*reason)),
                "{name}: {reason:?}"
            );
        }

        clock.armed.store(false, Ordering::Relaxed);
        let second = attempt().await;
        assert_eq!(
            (second.reason.as_str(), second.cores.as_str()),
            ("deadline_widening", "8"),
            "the attempt after a recorded abandon is widened, not planned on the share again: {}",
            second.log
        );
        assert_eq!(
            compaction_deadline_widened_total() - widened_before,
            1,
            "the attempt after a recorded abandon is counted as widened"
        );
        assert_eq!(abandoned_total(), abandoned_after, "{name}");
        let _ = std::fs::remove_dir_all(&dir);
        (first, second, pacing)
    }

    /// The first attempt of [`share_route_abandon_then_widened`] was planned
    /// `share_route` on the share's 2 of 8 cores, never reached the route or
    /// a level 1, and left a `share_route` abandon and no route refusal on
    /// the bucket; the second was planned `deadline_widening` on all 8 cores
    /// and published, and the record outlives the publish.
    fn assert_share_route_then_widened(
        first: &ShareAttempt,
        second: &ShareAttempt,
        pacing: &UnitPacing,
    ) {
        let plan = |a: &ShareAttempt| {
            (
                a.reason.clone(),
                a.cores.clone(),
                a.share_cores.clone(),
                a.usable_cores.clone(),
                a.deadline_fits.clone(),
            )
        };
        let expect = |reason: &str, cores: &str| {
            (
                reason.to_string(),
                cores.to_string(),
                Some("2".to_string()),
                "8".to_string(),
                Some("false".to_string()),
            )
        };
        assert_eq!(
            plan(first),
            expect("share_route", "2"),
            "the first attempt's plan: {}",
            first.log
        );
        let r = &first.report;
        assert_eq!(
            (
                r.scatter_rows,
                r.fallback_rows,
                r.fallback_reason,
                r.level1_groups,
                r.scratch_writes
            ),
            (0, 0, None, 0, 0),
            "the unit merged in one level and never reached the route: {r:?}"
        );
        assert!(r.block_read.requests > 0, "the merge ran: {r:?}");
        assert_eq!(
            plan(second),
            expect("deadline_widening", "8"),
            "the second attempt's plan: {}",
            second.log
        );
        assert!(
            matches!(
                second.outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "{:?}",
            second.outcome
        );
        let bucket = logs_bucket(SHARD);
        assert!(pacing.share_route_abandoned(&bucket));
        assert!(!pacing.route_refused(&bucket));
    }

    /// A `share_route` unit that merges in one level, so never reaches the
    /// route, and that the lifetime abandons at the check before its part
    /// PUT: the abandon counts `before_part_put` once and PUTs no part, and
    /// the bucket's next attempt is widened to all 8 cores and counted as
    /// widened.
    #[tokio::test]
    async fn a_share_route_unit_abandoned_in_a_one_level_merge_is_widened_next() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let (first, second, pacing) = share_route_abandon_then_widened(
            "share-route-one-level",
            blocks_read,
            Some(DeadlineAbandonReason::BeforePartPut),
        )
        .await;
        assert_eq!(first.outcome, ABANDONED);
        assert_eq!(first.report.part_put.requests, 0);
        assert_share_route_then_widened(&first, &second, &pacing);
    }

    /// A `share_route` unit whose parts are PUT inside the lifetime and whose
    /// publish finds it past: publish abandons the run, no deadline check
    /// counts it, and the bucket's next attempt is widened to all 8 cores
    /// and counted as widened.
    #[tokio::test]
    async fn a_share_route_unit_abandoned_at_publish_is_widened_next() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        fn part_put(report: &RunRequestReport) -> bool {
            report.part_put.requests > 0
        }
        let (first, second, pacing) =
            share_route_abandon_then_widened("share-route-publish", part_put, None).await;
        assert!(
            matches!(
                first.outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Abandoned,
                    ..
                }
            ),
            "{:?}",
            first.outcome
        );
        assert!(first.report.part_put.requests > 0, "the parts were PUT");
        assert!(
            first.log.contains("abandoning without publish"),
            "{}",
            first.log
        );
        assert_share_route_then_widened(&first, &second, &pacing);
    }

    /// The route's own lifetime check ([`route_estimate_past_lifetime`]) for
    /// the benchmark's unit sizes on a share of 2 of 8 cores, where the
    /// route runs 2 spill and 2 range workers on 2 cores
    /// (`rlog::scatter`'s `route_plan_sizes_from_the_cpu_share`). It prices
    /// them with the route model ([`estimate_route_secs`]), 10.35
    /// microseconds per row at those counts: with no time elapsed,
    /// 108,000,000 rows finish at 1,117.8 s and 117,000,000 at 1,210.95 s,
    /// inside the 3,600 s lifetime, so the route proceeds; 348,000,000 rows
    /// finish at 3,601.8 s and the route refuses. It starts refusing at
    /// 347,826,087 rows. The refusal is one of the share: at 8 workers per
    /// stage on 8 cores the model gives the 348,000,000 rows 900.45 s.
    #[test]
    fn route_lifetime_check_at_the_share_for_the_benchmark_units() {
        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let run = with_run_deadline(&route_config(&pacing, true, true), &clock, &logs_bucket(1));
        assert_eq!(run.max_compaction_lifetime_ns, 3_600_000_000_000);
        close(estimate_route_secs(108_000_000, 2, 2, 2), 1_117.8);
        close(estimate_route_secs(117_000_000, 2, 2, 2), 1_210.95);
        close(estimate_route_secs(348_000_000, 2, 2, 2), 3_601.8);
        close(estimate_route_secs(105_500_000, 2, 2, 2), 1_091.9);
        assert_eq!(
            route_estimate_past_lifetime(&run, 108_000_000, 2, 2, 2),
            None
        );
        assert_eq!(
            route_estimate_past_lifetime(&run, 117_000_000, 2, 2, 2),
            None
        );
        let past = route_estimate_past_lifetime(&run, 348_000_000, 2, 2, 2).expect("refused");
        assert_eq!(past.lifetime_ms, 3_600_000);
        assert!(past.finish_ms.abs_diff(3_601_800) <= 1, "{past:?}");
        assert_eq!(
            route_estimate_past_lifetime(&run, 347_826_086, 2, 2, 2),
            None
        );
        assert!(route_estimate_past_lifetime(&run, 347_826_087, 2, 2, 2).is_some());
        close(estimate_route_secs(348_000_000, 8, 8, 8), 900.45);
        assert_eq!(
            route_estimate_past_lifetime(&run, 348_000_000, 8, 8, 8),
            None
        );
    }

    /// The same check for a unit under the CPU budget
    /// ([`CompactorConfig::rlog_unit_cpu_budget`]), which prices the
    /// benchmark's unit sizes with [`estimate_budgeted_route_secs`]: 13.1 /
    /// 2 + 20.1 / 2 = 16.6 microseconds per row at 2 spill workers on a
    /// share of 2. With no time elapsed, 108,000,000 rows finish at 1,792.8
    /// s and 117,000,000 at 1,942.2 s, inside the 3,600 s lifetime, so the
    /// route proceeds; 348,000,000 rows finish at 5,776.8 s and the route
    /// refuses. It starts refusing at 216,867,470 rows, the first count
    /// past 3,600 / 0.0000166. At 8 spill workers on 8 cores the model
    /// takes 13.1 / 8 + 20.1 / 8 = 4.15 microseconds per row and gives the
    /// 348,000,000 rows 1,444.2 s. The same run with the budget off does
    /// not refuse 216,867,470 rows.
    #[test]
    fn budgeted_route_lifetime_check_at_the_share_for_the_benchmark_units() {
        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let unbudgeted =
            with_run_deadline(&route_config(&pacing, true, true), &clock, &logs_bucket(1));
        assert!(!unbudgeted.rlog_unit_cpu_budget);
        let run = CompactorConfig {
            rlog_unit_cpu_budget: true,
            ..unbudgeted.clone()
        };
        assert_eq!(run.max_compaction_lifetime_ns, 3_600_000_000_000);
        close(estimate_budgeted_route_secs(108_000_000, 2, 2), 1_792.8);
        close(estimate_budgeted_route_secs(117_000_000, 2, 2), 1_942.2);
        close(estimate_budgeted_route_secs(348_000_000, 2, 2), 5_776.8);
        close(estimate_budgeted_route_secs(105_500_000, 2, 2), 1_751.3);
        assert_eq!(
            route_estimate_past_lifetime(&run, 108_000_000, 2, 2, 2),
            None
        );
        assert_eq!(
            route_estimate_past_lifetime(&run, 117_000_000, 2, 2, 2),
            None
        );
        let past = route_estimate_past_lifetime(&run, 348_000_000, 2, 2, 2).expect("refused");
        assert_eq!(past.lifetime_ms, 3_600_000);
        assert!(past.finish_ms.abs_diff(5_776_800) <= 1, "{past:?}");
        assert_eq!(
            route_estimate_past_lifetime(&run, 216_867_469, 2, 2, 2),
            None
        );
        assert!(route_estimate_past_lifetime(&run, 216_867_470, 2, 2, 2).is_some());
        assert_eq!(
            route_estimate_past_lifetime(&unbudgeted, 216_867_470, 2, 2, 2),
            None,
            "with the budget off the route takes the same unit"
        );
        close(estimate_budgeted_route_secs(348_000_000, 8, 8), 1_444.2);
        assert_eq!(
            route_estimate_past_lifetime(&run, 348_000_000, 8, 8, 8),
            None
        );
    }

    /// A deadline-widened unit runs alone: admission registers it with the
    /// whole budget and as exclusive, and while it runs a unit under the
    /// share and one planned on the whole machine are both deferred with
    /// `no_slots`. The exclusive mark defers them even where the budget left
    /// would not (a budget of 1 byte, where a `k = 2` grant holds 0).
    #[test]
    fn a_deadline_widened_unit_runs_alone() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let clock = FixedClock::new(0);
        let pacing = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let config = CompactorConfig {
            unit_pacing: Some(Arc::clone(&pacing)),
            ..four_units()
        };
        assert!(!crate::rlog::scatter_route_available(&config));
        assert_eq!(config.merge_cursor_budget_bytes, BUDGET);
        let admission = pacing.admission.as_ref().expect("admission on");
        let big = logs_bucket(1);
        learn(admission, &big, |l| {
            l.shape = Some(run_c_shape());
            l.stream_estimate = Some(RUN_C_STREAM_ESTIMATE);
        });
        let plan = pacing.plan_unit_cpu();
        let before = compaction_deadline_widened_total();
        let Ok(Some((ticket, admitted))) =
            admit_unit(&config, &big, &[1], &[117_000_000], &plan, keep_none)
        else {
            panic!("the unit is admitted");
        };
        assert!(compaction_deadline_widened_total() > before);
        assert_eq!(admitted.cpu, plan.deadline_widened(4));
        assert_eq!(admitted.grant, grant_for(BUDGET, 4, 1));
        close(admitted.estimate_secs, 1_985.6);
        assert_eq!(pacing.admitted_units(), 1);
        assert_eq!(pacing.granted_ceilings(), [BUDGET]);

        let small = UnitInputs {
            inputs: 1,
            rows: 1_000,
            shape: run_c_shape(),
        };
        clock.set(crate::cpu_share::DEFAULT_INGEST_IDLE.as_nanos() as i64);
        let idle = pacing.plan_unit_cpu();
        assert_eq!(idle.cores, 8);
        for cpu in [plan, idle] {
            let (running, decision, ..) =
                decide_unit(&config, admission, &logs_bucket(2), &small, &cpu);
            drop(running);
            assert!(
                matches!(
                    decision,
                    AdmissionDecision::Defer {
                        reason: AdmissionDeferReason::NoSlots,
                        ..
                    }
                ),
                "{cpu:?} {decision:?}"
            );
        }

        let tiny = estimate_at(&small.shape, None, small.rows);
        let limit = LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION;
        for exclusive in [true, false] {
            let running = [RunningUnit {
                id: 0,
                grant: grant_for(1, 4, 1),
                exclusive,
            }];
            let decision = decide_admission(&running, 2, 2, 1, limit, &tiny);
            assert_eq!(
                matches!(
                    decision,
                    AdmissionDecision::Defer {
                        reason: AdmissionDeferReason::NoSlots,
                        ..
                    }
                ),
                exclusive,
                "{decision:?}"
            );
        }

        drop(ticket);
        assert_eq!(pacing.admitted_units(), 0);
        let (running, decision, ..) =
            decide_unit(&config, admission, &logs_bucket(2), &small, &plan);
        drop(running);
        assert!(
            matches!(decision, AdmissionDecision::Admit { widened: None, .. }),
            "{decision:?}"
        );
    }

    /// The text value of `name=` in a log line, quotes trimmed.
    fn log_value<'a>(line: &'a str, name: &str) -> &'a str {
        let needle = format!(" {name}=");
        let at = line
            .find(&needle)
            .unwrap_or_else(|| panic!("{name} in {line}"));
        line[at + needle.len()..]
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .trim_matches('"')
    }

    /// Issue #3853: every unit `compact_bucket` runs logs the share it was
    /// planned under and why. On 8 cores at a quarter share with
    /// `--maintain-unit-concurrency 4`, a unit planned while ingest is active
    /// logs `share` on 2 cores, admitted at k = 2 on 1 core; one planned 60 s
    /// after the last ingest request logs `idle_widening` on 8, at k = 4 on
    /// 2; a process with no policy logs `maintain_mode` on 8, at k = 4 on 2.
    #[tokio::test]
    async fn each_unit_logs_the_share_it_was_planned_under() {
        let log = super::tests::Captured::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let store = MemoryStore::new();
        for shard in 1..=3 {
            seed_bucket(&store, shard, 2, 50, 4).await;
        }
        let clock = FixedClock::new(sealed_now_ns());
        let shared = Arc::new(share_pacing(&clock, QUARTER_SHARE));
        let whole = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let run = |pacing: &Arc<UnitPacing>| CompactorConfig {
            unit_pacing: Some(Arc::clone(pacing)),
            ..four_units()
        };
        let published = |outcome: CompactionOutcome| {
            assert!(
                matches!(
                    outcome,
                    CompactionOutcome::Compacted {
                        publish: PublishOutcome::Published,
                        ..
                    }
                ),
                "{outcome:?}"
            );
        };

        published(
            compact_bucket(&store, &clock, &run(&shared), &logs_bucket(1))
                .await
                .expect("compact"),
        );
        clock.set(sealed_now_ns() + crate::cpu_share::DEFAULT_INGEST_IDLE.as_nanos() as i64);
        published(
            compact_bucket(&store, &clock, &run(&shared), &logs_bucket(2))
                .await
                .expect("compact"),
        );
        published(
            compact_bucket(&store, &clock, &run(&whole), &logs_bucket(3))
                .await
                .expect("compact"),
        );

        let bytes = log.0.lock().expect("log buffer lock").clone();
        let text = String::from_utf8_lossy(&bytes);
        let lines: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("compaction unit planned under a CPU share"))
            .collect();
        assert_eq!(lines.len(), 3, "one line per unit: {lines:?}");
        let fields = |line: &str| {
            (
                log_value(line, "shard").to_string(),
                log_value(line, "cpu_share_reason").to_string(),
                log_value(line, "cpu_share_cores").to_string(),
                log_value(line, "usable_cores").to_string(),
                log_value(line, "unit_concurrency").to_string(),
                log_value(line, "unit_core_share").to_string(),
            )
        };
        let expect = |shard: &str, reason: &str, cores: &str, units: &str, unit: &str| {
            (
                shard.to_string(),
                reason.to_string(),
                cores.to_string(),
                "8".to_string(),
                units.to_string(),
                unit.to_string(),
            )
        };
        // Admission grants a unit that fits the largest k the plan allows:
        // 2 under the share, so 1 core each; 4 on the whole machine, so 2.
        assert_eq!(fields(lines[0]), expect("1", "share", "2", "2", "1"));
        assert_eq!(
            fields(lines[1]),
            expect("2", "idle_widening", "8", "4", "2")
        );
        assert_eq!(
            fields(lines[2]),
            expect("3", "maintain_mode", "8", "4", "2")
        );
    }

    /// A unit `compact_bucket` widens past the share for its deadline runs
    /// on the widened cores and says so on its plan line. The 100-row unit
    /// is priced with run C's shape and stream estimate against a 2.0 ms
    /// limit (the admission fraction scaled down from the hour): alone it
    /// predicts 3.308 ms on the share's 2 cores, 2.234 ms on 3 and 1.697 ms
    /// on 4, so it runs on 4, alone, and publishes.
    #[tokio::test]
    async fn a_deadline_widened_unit_logs_its_cores_and_estimates() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let log = super::tests::Captured::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let store = MemoryStore::new();
        seed_bucket(&store, 1, 2, 50, 4).await;
        let clock = FixedClock::new(sealed_now_ns());
        let activity = Arc::new(crate::cpu_share::IngestActivity::new(Arc::new(
            clock.clone(),
        )));
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(0.002 / LIFETIME_SECS, Some(8))
                .with_cpu_share(crate::cpu_share::CpuSharePolicy::new(
                    QUARTER_SHARE,
                    crate::cpu_share::DEFAULT_INGEST_IDLE,
                    activity,
                )),
        );
        let bucket = logs_bucket(1);
        learn(
            pacing.admission.as_ref().expect("admission on"),
            &bucket,
            |l| {
                l.shape = Some(run_c_shape());
                l.stream_estimate = Some(RUN_C_STREAM_ESTIMATE);
            },
        );
        let config = CompactorConfig {
            unit_pacing: Some(Arc::clone(&pacing)),
            ..four_units()
        };
        assert!(!crate::rlog::scatter_route_available(&config));
        let outcome = compact_bucket(&store, &clock, &config, &bucket)
            .await
            .expect("compact");
        assert!(
            matches!(
                outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "{outcome:?}"
        );

        let bytes = log.0.lock().expect("log buffer lock").clone();
        let text = String::from_utf8_lossy(&bytes);
        let lines: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("compaction unit planned under a CPU share"))
            .collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = lines[0];
        assert_eq!(log_value(line, "cpu_share_reason"), "deadline_widening");
        assert_eq!(log_value(line, "cpu_share_cores"), "4");
        assert_eq!(log_value(line, "share_cores"), "2");
        assert_eq!(log_value(line, "usable_cores"), "8");
        assert_eq!(log_value(line, "unit_concurrency"), "1");
        assert_eq!(log_value(line, "unit_core_share"), "4");
        assert_eq!(log_value(line, "deadline_fits"), "true");
        let secs = |name: &str| -> f64 { log_value(line, name).parse().expect("seconds") };
        assert!(
            (secs("share_estimate_secs") - 0.003_308).abs() < 1e-6,
            "{line}"
        );
        assert!(
            (secs("widened_estimate_secs") - 0.001_697).abs() < 1e-6,
            "{line}"
        );
        assert_eq!(log_value(line, "estimate_model"), "two_level", "{line}");
        assert_eq!(
            log_value(line, "estimate_secs"),
            log_value(line, "widened_estimate_secs"),
            "{line}"
        );
    }

    /// One logs bucket of 2 inputs of 50 rows compacted by `compact_bucket`
    /// on a share of 2 of 8 cores while ingest is active, with the scatter
    /// route on and a scratch root, against an admission limit of
    /// `limit_secs`; with `learned`, run C's shape and stream estimate are
    /// learned for the bucket first. Asserts it publishes, and returns its
    /// captured log at info level and how far the deadline-widened counter
    /// moved.
    async fn route_unit_on_the_share(
        limit_secs: f64,
        scratch: &str,
        learned: bool,
    ) -> (String, u64) {
        let log = super::tests::Captured::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let store = MemoryStore::new();
        seed_bucket(&store, 1, 2, 50, 4).await;
        let clock = FixedClock::new(sealed_now_ns());
        let activity = Arc::new(crate::cpu_share::IngestActivity::new(Arc::new(
            clock.clone(),
        )));
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(limit_secs / LIFETIME_SECS, Some(8))
                .with_cpu_share(crate::cpu_share::CpuSharePolicy::new(
                    QUARTER_SHARE,
                    crate::cpu_share::DEFAULT_INGEST_IDLE,
                    activity,
                )),
        );
        let bucket = logs_bucket(1);
        if learned {
            learn(
                pacing.admission.as_ref().expect("admission on"),
                &bucket,
                |l| {
                    l.shape = Some(run_c_shape());
                    l.stream_estimate = Some(RUN_C_STREAM_ESTIMATE);
                },
            );
        }
        let dir = fresh_scratch(scratch);
        let config = CompactorConfig {
            unit_pacing: Some(Arc::clone(&pacing)),
            rlog_scatter_route: true,
            scratch_dir: Some(dir.clone()),
            ..four_units()
        };
        assert!(crate::rlog::scatter_route_available(&config));
        let widened_before = compaction_deadline_widened_total();
        let outcome = compact_bucket(&store, &clock, &config, &bucket)
            .await
            .expect("compact");
        let widened_after = compaction_deadline_widened_total();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            matches!(
                outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "{outcome:?}"
        );
        let bytes = log.0.lock().expect("log buffer lock").clone();
        (
            String::from_utf8_lossy(&bytes).into_owned(),
            widened_after - widened_before,
        )
    }

    /// Issue #5325: the unit of
    /// [`a_deadline_widened_unit_logs_its_cores_and_estimates`], with the
    /// scatter route on and a scratch root, against a 0.8 ms limit. Its
    /// `k = 1` grant is priced by the route model: 1.035 ms on the share's 2
    /// cores, past the limit, and 0.690 ms on 3, inside it; its `k = 2`
    /// grant keeps the two-level price, past the limit. So it is held on the
    /// share's 2 cores though 3 would fit. Its plan line says `share_route`
    /// with `deadline_fits` true, no widened estimate, `estimate_model`
    /// `route` and its estimate equal to its share estimate; it logs the
    /// forced-admit warn line with `estimate_model` `route`; it publishes,
    /// and the deadline-widened counter does not move.
    #[tokio::test]
    async fn a_route_unit_held_on_the_share_logs_deadline_fits_true() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        close(estimate_route_secs(100, 2, 2, 2) * 1e3, 1.035);
        close(estimate_route_secs(100, 3, 3, 3) * 1e3, 0.690);
        let (text, widened) = route_unit_on_the_share(0.000_8, "held-on-the-share", true).await;
        assert_eq!(widened, 0);

        let warns: Vec<&str> = text
            .lines()
            .filter(|l| {
                l.contains("compaction admitted a unit whose estimate passes the admission limit")
            })
            .collect();
        assert_eq!(warns.len(), 1, "{text}");
        assert_eq!(log_value(warns[0], "estimate_model"), "route", "{text}");
        assert_eq!(log_value(warns[0], "spill_workers"), "2", "{text}");
        assert_eq!(log_value(warns[0], "range_workers"), "2", "{text}");
        assert!(!warns[0].contains("level1_workers="), "{text}");
        assert!(!warns[0].contains("level2_workers="), "{text}");
        let lines: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("compaction unit planned under a CPU share"))
            .collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = lines[0];
        assert_eq!(log_value(line, "cpu_share_reason"), "share_route");
        assert_eq!(log_value(line, "cpu_share_cores"), "2");
        assert_eq!(log_value(line, "share_cores"), "2");
        assert_eq!(log_value(line, "usable_cores"), "8");
        assert_eq!(log_value(line, "unit_concurrency"), "1");
        assert_eq!(log_value(line, "unit_core_share"), "2");
        assert_eq!(log_value(line, "deadline_fits"), "true");
        let share_secs: f64 = log_value(line, "share_estimate_secs")
            .parse()
            .expect("seconds");
        assert!((share_secs - 0.001_035).abs() < 1e-6, "{line}");
        assert!(!line.contains("widened_estimate_secs="), "{line}");
        assert_eq!(log_value(line, "estimate_model"), "route", "{line}");
        assert_eq!(
            log_value(line, "estimate_secs"),
            log_value(line, "share_estimate_secs"),
            "{line}"
        );
    }

    /// The full-hour unit of the route price amendment: 137,262,256 rows.
    const FULL_HOUR_ROWS: u64 = 137_262_256;

    /// The 150k arm's ramp-hour shard 2 unit: 58,171,403 rows.
    const RAMP_HOUR_ROWS: u64 = 58_171_403;

    /// The admission limit at the default fraction of the hour: 2,160 s.
    fn hour_limit() -> f64 {
        LIFETIME_SECS * DEFAULT_ADMISSION_SAFETY_FRACTION
    }

    /// An `all` process's pacing at the default share, 3 of 8 cores, with
    /// the scatter route on and a scratch root, and its plan while ingest is
    /// active.
    fn default_share(
        clock: &FixedClock,
    ) -> (
        Arc<UnitPacing>,
        CompactorConfig,
        crate::cpu_share::UnitCpuPlan,
    ) {
        let pacing = Arc::new(share_pacing(
            clock,
            crate::cpu_share::DEFAULT_MAINTAIN_CPU_SHARE,
        ));
        let config = route_config(&pacing, true, true);
        assert!(crate::rlog::scatter_route_available(&config));
        let plan = pacing.plan_unit_cpu();
        assert_eq!(
            (plan.usable_cores, plan.cores, plan.reason),
            (8, 3, crate::cpu_share::CpuShareReason::Share)
        );
        (pacing, config, plan)
    }

    /// `decide_unit`'s decision for a first attempt (no stream estimate) of
    /// `rows` rows priced with run C's shape, the running set released.
    fn decide_run_c(
        config: &CompactorConfig,
        bucket: &Bucket,
        rows: u64,
        plan: &crate::cpu_share::UnitCpuPlan,
    ) -> AdmissionDecision {
        let admission = config
            .unit_pacing
            .as_ref()
            .and_then(|p| p.admission.as_ref())
            .expect("admission on");
        let unit = UnitInputs {
            inputs: 1,
            rows,
            shape: run_c_shape(),
        };
        let (running, decision, ..) = decide_unit(config, admission, bucket, &unit, plan);
        drop(running);
        decision
    }

    /// An admit's grant, estimate, forced flag and widening.
    fn admitted_parts(
        decision: AdmissionDecision,
    ) -> (UnitGrant, UnitEstimate, bool, Option<DeadlineWidening>) {
        let AdmissionDecision::Admit {
            grant,
            estimate,
            forced,
            widened,
        } = decision
        else {
            panic!("{decision:?}");
        };
        (grant, estimate, forced, widened)
    }

    /// The plan an admitted unit runs on.
    fn run_plan(
        decision: &AdmissionDecision,
        plan: &crate::cpu_share::UnitCpuPlan,
    ) -> crate::cpu_share::UnitCpuPlan {
        match decision {
            AdmissionDecision::Admit { widened, .. } => widened.map_or(*plan, |w| w.plan(plan)),
            AdmissionDecision::Defer { .. } => panic!("{decision:?}"),
        }
    }

    /// The route price amendment's acceptance unit: a full-hour unit of
    /// 137,262,256 rows on the default share of 3 of 8 cores, first attempt.
    /// Its `k = 3` and `k = 2` grants keep the two-level price, past the
    /// 2,160 s limit. Its `k = 1` grant on 3 cores is priced by the route
    /// model at 3 spill and 3 range workers, 947.1 s, inside the limit, so
    /// it is admitted there with reason `share`, not forced, not exclusive,
    /// holding the whole merge budget, and not counted as widened. With a
    /// route refusal recorded for its bucket it is priced by the two-level
    /// model, 6,096.6 s on the share and 5,200.6 s on all 8 cores, and is
    /// force-admitted on all 8 with reason `deadline_widening`.
    #[test]
    fn a_full_hour_route_unit_is_admitted_on_the_share_at_the_route_price() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let limit = hour_limit();
        close(limit, 2_160.0);
        let clock = FixedClock::new(0);
        let (pacing, config, plan) = default_share(&clock);
        let shape = run_c_shape();
        let price = |grant: &UnitGrant, route_model: bool| {
            unit_estimate(&config, &shape, None, FULL_HOUR_ROWS, grant, route_model)
        };

        // (a) Grants of k of 2 or more keep the two-level price, past the limit.
        for units in [3, 2] {
            let at = price(&grant_for(BUDGET, 3, units), true);
            assert_eq!(at.model, EstimateModel::TwoLevel, "k = {units}");
            assert_eq!(grant_for(BUDGET, 3, units).core_share, 1);
            close(at.secs, 8_963.8);
            assert!(at.secs > limit, "k = {units}: {at:?}");
        }

        // (b) Admitted at k = 1 on the share's 3 cores at the route price.
        let k1 = grant_for(BUDGET, 3, 1);
        let decision = decide_run_c(&config, &logs_bucket(1), FULL_HOUR_ROWS, &plan);
        let (grant, estimate, forced, widened) = admitted_parts(decision);
        assert!(!forced, "{decision:?}");
        assert_eq!(widened, None);
        assert_eq!(grant, k1);
        assert_eq!(estimate.model, EstimateModel::Route);
        assert_eq!(
            (
                estimate.spill_workers,
                estimate.range_workers,
                estimate.level1_workers,
                estimate.level2_workers
            ),
            (3, 3, 0, 0)
        );
        let route = route_unit_estimate(&config, shape.per_input, FULL_HOUR_ROWS, &k1)
            .expect("the route sizes the unit");
        assert_eq!(estimate.secs.to_bits(), route.secs.to_bits());
        let rows = FULL_HOUR_ROWS as f64;
        assert_eq!(
            estimate.secs.to_bits(),
            (rows * 13.1 / 3.0 / 1e6 + rows * 7.6 / 3.0 / 1e6).to_bits()
        );
        close(estimate.secs, 947.1);
        assert!(estimate.secs <= limit);

        // (c) admit_unit runs it on the plan unchanged.
        let widened_before = compaction_deadline_widened_total();
        let (ticket, admitted) =
            admit_run_c(&config, &logs_bucket(1), FULL_HOUR_ROWS, false, &plan);
        assert_eq!(admitted.cpu, plan);
        assert_eq!(admitted.cpu.reason.label(), "share");
        assert_eq!((admitted.cpu.cores, admitted.cpu.usable_cores), (3, 8));
        assert_eq!(admitted.grant, k1);
        assert_eq!(admitted.model, EstimateModel::Route);
        let admission = pacing.admission.as_ref().expect("admission on");
        {
            let running = lock_running(&admission.running);
            assert_eq!(running.units.len(), 1);
            assert!(!running.units[0].exclusive);
            assert_eq!(running.units[0].grant.ceiling, BUDGET);
        }
        assert_eq!(compaction_deadline_widened_total(), widened_before);
        drop(ticket);

        // (d) A bucket with a route refusal keeps the two-level price.
        let refused = logs_bucket(2);
        note_route_refused(&with_run_deadline(&config, &clock, &refused));
        assert!(pacing.route_refused(&refused));
        let decision = decide_run_c(&config, &refused, FULL_HOUR_ROWS, &plan);
        let wide_plan = run_plan(&decision, &plan);
        let (grant, estimate, forced, widened) = admitted_parts(decision);
        let widened = widened.expect("widened");
        assert!(forced, "{decision:?}");
        assert_eq!(estimate.model, EstimateModel::TwoLevel);
        assert_eq!((widened.fits, widened.route), (false, false));
        assert_eq!(wide_plan, plan.deadline_widened(8));
        assert_eq!(grant, grant_for(BUDGET, 8, 1));
        close(widened.share_secs, 6_096.6);
        close(estimate.secs, 5_200.6);
        assert_eq!(
            estimate.secs.to_bits(),
            price(&grant_for(BUDGET, 8, 1), false).secs.to_bits()
        );
        let (_ticket, next) = admit_run_c(&config, &refused, FULL_HOUR_ROWS, false, &plan);
        assert_eq!(next.cpu, plan.deadline_widened(8));
        assert_eq!(compaction_deadline_widened_total() - widened_before, 1);
    }

    /// The route price changes no unit's grant or cores. On the 3-of-8 and
    /// 2-of-8 plans, for units of 3,000 to 900,000,000 rows, `decide_unit`
    /// gives the grant and the plan cores that pricing every grant with the
    /// two-level model gives; the reason or the forced flag moves for the
    /// 58,171,403 and 137,262,256 rows on 3-of-8. 33,000,000 rows still fit
    /// the two-level price at `k = 3` (2,155.05 s on 1 core), so units of
    /// that size and smaller still run three at a time. A unit whose `k = 1`
    /// route price fits waits with reason `no_slots` while a smaller unit
    /// runs, and one that fits at no grant waits with reason `estimate`.
    #[test]
    fn route_pricing_changes_no_grant() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let limit = hour_limit();
        let shape = run_c_shape();
        let table: [u64; 8] = [
            3_000,
            20_000_000,
            33_000_000,
            40_000_000,
            RAMP_HOUR_ROWS,
            FULL_HOUR_ROWS,
            313_043_479,
            900_000_000,
        ];

        // (a) The table.
        for (fraction, cores) in [
            (crate::cpu_share::DEFAULT_MAINTAIN_CPU_SHARE, 3),
            (QUARTER_SHARE, 2),
        ] {
            let clock = FixedClock::new(0);
            let pacing = Arc::new(share_pacing(&clock, fraction));
            let config = route_config(&pacing, true, true);
            let plan = pacing.plan_unit_cpu();
            assert_eq!((plan.cores, plan.usable_cores), (cores, 8));
            let (_, max_units) = admission_limits(&config, &plan);
            let mut moved = Vec::new();
            for (at, rows) in table.into_iter().enumerate() {
                let now = decide_run_c(&config, &logs_bucket(at as u32 + 1), rows, &plan);
                let before = decide_admission_under_plan(
                    &[],
                    max_units,
                    &plan,
                    BUDGET,
                    limit,
                    true,
                    |g, _| unit_estimate(&config, &shape, None, rows, g, false),
                );
                let (now_plan, before_plan) = (run_plan(&now, &plan), run_plan(&before, &plan));
                let (now_grant, _, now_forced, _) = admitted_parts(now);
                let (before_grant, _, before_forced, _) = admitted_parts(before);
                assert_eq!(now_grant, before_grant, "{cores} cores, {rows} rows");
                // With route true the share's grant is the one the plain
                // search over k on the share's cores gives, forced or not.
                let (plain_grant, ..) = admitted_parts(decide_admission(
                    &[],
                    max_units,
                    plan.cores,
                    BUDGET,
                    limit,
                    estimate_at(&shape, None, rows),
                ));
                assert_eq!(now_grant, plain_grant, "{cores} cores, {rows} rows");
                assert_eq!(
                    (now_plan.cores, now_plan.usable_cores),
                    (before_plan.cores, before_plan.usable_cores),
                    "{cores} cores, {rows} rows"
                );
                if (now_plan.reason, now_forced) != (before_plan.reason, before_forced) {
                    moved.push(rows);
                }
            }
            if cores == 3 {
                assert!(
                    moved.contains(&RAMP_HOUR_ROWS) && moved.contains(&FULL_HOUR_ROWS),
                    "{moved:?}"
                );
            }
        }

        // (b) Literals on 3-of-8.
        let clock = FixedClock::new(0);
        let (pacing, config, plan) = default_share(&clock);
        let price = |rows: u64, grant: &UnitGrant, route_model: bool| {
            unit_estimate(&config, &shape, None, rows, grant, route_model)
        };
        let decision = decide_run_c(&config, &logs_bucket(1), 33_000_000, &plan);
        assert_eq!(run_plan(&decision, &plan), plan);
        let (grant, estimate, forced, _) = admitted_parts(decision);
        assert!(!forced);
        assert_eq!(grant, grant_for(BUDGET, 3, 3));
        assert_eq!(estimate.model, EstimateModel::TwoLevel);
        assert_eq!((estimate.level1_workers, estimate.level2_workers), (1, 1));
        let r = 33_000_000_f64;
        assert_eq!(
            estimate.secs.to_bits(),
            (r * 0.86 / 1e6 + (r * 28.2 / 0.9 / 1e6 + r * 29.8 / 0.9 / 1e6)).to_bits()
        );
        close(estimate.secs, 2_155.05);

        let (grant, estimate, ..) =
            admitted_parts(decide_run_c(&config, &logs_bucket(2), 3_000, &plan));
        assert_eq!(grant, grant_for(BUDGET, 3, 3));
        assert_eq!(estimate.model, EstimateModel::TwoLevel);

        let k3 = grant_for(BUDGET, 3, 3);
        let k1 = grant_for(BUDGET, 3, 1);
        assert!(price(40_000_000, &k3, true).secs > limit);
        close(price(40_000_000, &k3, true).secs, 2_612.2);
        let (grant, estimate, forced, _) =
            admitted_parts(decide_run_c(&config, &logs_bucket(3), 40_000_000, &plan));
        assert!(!forced);
        assert_eq!(grant, k1);
        assert_eq!(estimate.model, EstimateModel::Route);
        close(estimate.secs, 276.0);

        let at_k3 = route_unit_estimate(&config, shape.per_input, RAMP_HOUR_ROWS, &k3)
            .expect("the route sizes the unit at k = 3");
        assert_eq!((at_k3.spill_workers, at_k3.range_workers), (1, 1));
        close(at_k3.secs, 1_204.1);
        assert!(at_k3.secs <= limit);
        let two_level_k3 = price(RAMP_HOUR_ROWS, &k3, true);
        assert_eq!(two_level_k3.model, EstimateModel::TwoLevel);
        assert!(two_level_k3.secs > limit, "{two_level_k3:?}");
        let decision = decide_run_c(&config, &logs_bucket(4), RAMP_HOUR_ROWS, &plan);
        assert_eq!(run_plan(&decision, &plan), plan);
        let (grant, estimate, forced, _) = admitted_parts(decision);
        assert!(!forced);
        assert_eq!(grant, k1);
        assert_eq!(estimate.model, EstimateModel::Route);
        let r = RAMP_HOUR_ROWS as f64;
        assert_eq!(
            estimate.secs.to_bits(),
            (r * 13.1 / 3.0 / 1e6 + r * 7.6 / 3.0 / 1e6).to_bits()
        );
        close(estimate.secs, 401.4);

        // (c) Two small units run side by side at k = 3.
        let admission = pacing.admission.as_ref().expect("admission on");
        let (small, first) = admit_run_c(&config, &logs_bucket(10), 3_000, false, &plan);
        assert_eq!(first.grant, k3);
        let (beside, second) = admit_run_c(&config, &logs_bucket(11), 3_000, false, &plan);
        assert_eq!(second.grant, k3);
        assert_eq!(lock_running(&admission.running).units.len(), 2);
        drop(beside);

        // (d) Waiting, while a 3,000-row unit runs at k = 3.
        let waits =
            |rows: u64, bucket: u32| match decide_run_c(&config, &logs_bucket(bucket), rows, &plan)
            {
                AdmissionDecision::Defer {
                    reason,
                    estimate_secs,
                } => (reason, estimate_secs),
                admit => panic!("{rows}: {admit:?}"),
            };
        let (reason, secs) = waits(RAMP_HOUR_ROWS, 12);
        assert_eq!(reason, AdmissionDeferReason::NoSlots);
        close(secs, 401.4);
        let (reason, secs) = waits(900_000_000, 13);
        assert_eq!(reason, AdmissionDeferReason::Estimate);
        close(secs, 6_210.0);
        drop(small);
        let (_ramp, ramp) = admit_run_c(&config, &logs_bucket(14), RAMP_HOUR_ROWS, false, &plan);
        assert_eq!(ramp.grant, k1);
        {
            let running = lock_running(&admission.running);
            assert_eq!(running.units.len(), 1);
            assert!(!running.units[0].exclusive);
            assert_eq!(running.units[0].grant.ceiling, BUDGET);
        }
        let (reason, _) = waits(3_000, 15);
        assert_eq!(reason, AdmissionDeferReason::NoSlots);
        drop(_ramp);

        // (e) The census's entry decides as decide_unit does.
        for (at, rows) in [33_000_000, RAMP_HOUR_ROWS].into_iter().enumerate() {
            let direct = decide_admission_under_plan(
                &[],
                3,
                &plan,
                BUDGET,
                limit,
                true,
                |g, route_model| unit_estimate(&config, &shape, None, rows, g, route_model),
            );
            assert_eq!(
                direct,
                decide_run_c(&config, &logs_bucket(20 + at as u32), rows, &plan),
                "{rows}"
            );
        }
    }

    /// `share_route` applies where the `k = 1` route price passes the
    /// 2,160 s limit: from 313,043,479 rows on a 3-core share and
    /// 208,695,653 on a 2-core share with the unit CPU budget off, and from
    /// 195,180,723 rows on a 3-core share with it on. Its widening's `fits`
    /// is priced by the route model too: 208,695,653 rows fit on 3 cores of
    /// the 2-of-8 plan, 834,782,608 on all 8, and 834,782,609 nowhere.
    #[test]
    fn share_route_starts_where_the_route_price_passes_the_limit() {
        let limit = hour_limit();
        let decide = |fraction: f64, budget: bool, rows: u64| {
            let clock = FixedClock::new(0);
            let pacing = Arc::new(share_pacing(&clock, fraction));
            let config = CompactorConfig {
                rlog_unit_cpu_budget: budget,
                ..route_config(&pacing, true, true)
            };
            assert!(crate::rlog::scatter_route_available(&config));
            let plan = pacing.plan_unit_cpu();
            let decision = decide_run_c(&config, &logs_bucket(1), rows, &plan);
            let reason = run_plan(&decision, &plan).reason.label();
            let (grant, estimate, forced, widened) = admitted_parts(decision);
            assert_eq!(grant, grant_for(BUDGET, plan.cores, 1), "{rows}");
            assert_eq!(estimate.model, EstimateModel::Route, "{rows}");
            (
                reason,
                forced,
                widened.map(|w| (w.cores, w.fits)),
                estimate.secs,
            )
        };
        let three = crate::cpu_share::DEFAULT_MAINTAIN_CPU_SHARE;

        let (reason, forced, widened, secs) = decide(three, false, 313_043_478);
        assert_eq!((reason, forced, widened), ("share", false, None));
        assert!(secs <= limit);
        let (reason, forced, widened, secs) = decide(three, false, 313_043_479);
        assert_eq!(
            (reason, forced, widened),
            ("share_route", true, Some((3, true)))
        );
        assert!(secs > limit);

        let (reason, forced, widened, _) = decide(QUARTER_SHARE, false, 208_695_652);
        assert_eq!((reason, forced, widened), ("share", false, None));
        for (rows, fits) in [
            (208_695_653, true),
            (834_782_608, true),
            (834_782_609, false),
        ] {
            let (reason, forced, widened, _) = decide(QUARTER_SHARE, false, rows);
            assert_eq!(
                (reason, forced, widened),
                ("share_route", true, Some((2, fits))),
                "{rows}"
            );
        }

        let (reason, forced, widened, _) = decide(three, true, 195_180_722);
        assert_eq!((reason, forced, widened), ("share", false, None));
        let (reason, forced, widened, _) = decide(three, true, 195_180_723);
        assert_eq!(
            (reason, forced, widened.map(|(cores, _)| cores)),
            ("share_route", true, Some(3))
        );
    }

    /// Whole-machine plans keep the two-level price at every grant: under
    /// idle widening, maintain mode and a share of 1.0, with the route
    /// available, `decide_unit` decides each unit as `decide_admission` with
    /// the two-level estimate does. 58,171,403 rows are force-admitted alone
    /// at `k = 1` on 8 cores at 2,204.0 s, where the route model would price
    /// that grant at 150.5 s. `decide_admission_under_plan` itself passes
    /// the pricing closure a false flag on those plans.
    #[test]
    fn route_pricing_leaves_whole_machine_plans_alone() {
        let limit = hour_limit();
        let clock = FixedClock::new(0);
        let idle = share_pacing(&clock, QUARTER_SHARE);
        clock.set(crate::cpu_share::DEFAULT_INGEST_IDLE.as_nanos() as i64);
        let plans = [
            idle.plan_unit_cpu(),
            crate::cpu_share::plan_unit_cpu(None, 8),
            share_pacing(&clock, 1.0).plan_unit_cpu(),
        ];
        assert_eq!(
            plans.map(|p| p.reason),
            [
                crate::cpu_share::CpuShareReason::IdleWidening,
                crate::cpu_share::CpuShareReason::MaintainMode,
                crate::cpu_share::CpuShareReason::Share,
            ]
        );
        let pacing = Arc::new(share_pacing(&FixedClock::new(0), QUARTER_SHARE));
        let config = route_config(&pacing, true, true);
        assert!(crate::rlog::scatter_route_available(&config));
        let shape = run_c_shape();
        for plan in &plans {
            assert_eq!((plan.cores, plan.usable_cores), (8, 8));
            let (cores, max_units) = admission_limits(&config, plan);
            for rows in [3_000, RAMP_HOUR_ROWS, FULL_HOUR_ROWS] {
                let two_level = estimate_at(&shape, None, rows);
                let expected = decide_admission(&[], max_units, cores, BUDGET, limit, &two_level);
                let decision = decide_run_c(&config, &logs_bucket(1), rows, plan);
                assert_eq!(decision, expected, "{plan:?} {rows}");
                let (_, estimate, ..) = admitted_parts(decision);
                assert_eq!(estimate.model, EstimateModel::TwoLevel, "{plan:?} {rows}");
            }
        }
        let decision = decide_run_c(&config, &logs_bucket(1), RAMP_HOUR_ROWS, &plans[1]);
        let (grant, estimate, forced, widened) = admitted_parts(decision);
        assert!(forced);
        assert_eq!(widened, None);
        assert_eq!(grant, grant_for(BUDGET, 8, 1));
        close(estimate.secs, 2_204.0);
        close(estimate_route_secs(RAMP_HOUR_ROWS, 8, 8, 8), 150.5);

        // The gate is inside decide_admission_under_plan, where the census
        // reaches it: a closure that prices by the route model whenever its
        // flag is set is asked with the flag false on these plans.
        for plan in &plans {
            let (cores, max_units) = admission_limits(&config, plan);
            for rows in [3_000, RAMP_HOUR_ROWS, FULL_HOUR_ROWS] {
                let two_level = estimate_at(&shape, None, rows);
                let expected = decide_admission(&[], max_units, cores, BUDGET, limit, &two_level);
                let route_when_asked = |g: &UnitGrant, route_model: bool| {
                    if route_model {
                        UnitEstimate {
                            secs: estimate_route_secs(
                                rows,
                                g.core_share,
                                g.core_share,
                                g.core_share,
                            ),
                            model: EstimateModel::Route,
                            level1_workers: 0,
                            level2_workers: 0,
                            spill_workers: g.core_share,
                            range_workers: g.core_share,
                        }
                    } else {
                        two_level(g)
                    }
                };
                let direct = decide_admission_under_plan(
                    &[],
                    max_units,
                    plan,
                    BUDGET,
                    limit,
                    true,
                    route_when_asked,
                );
                let (_, estimate, ..) = admitted_parts(direct);
                assert_eq!(estimate.model, EstimateModel::TwoLevel, "{plan:?} {rows}");
                assert_eq!(direct, expected, "{plan:?} {rows}");
            }
        }
    }

    /// The route model prices only a one-unit grant, at the workers the
    /// route sizes from the shape's largest input. A largest input of 8 GiB
    /// holds the spill to 2 workers on a 3-core grant; one of 22 GiB, above
    /// the 20 GiB ceiling, is refused by the route's sizing, so the grant
    /// keeps the two-level price and the unit is decided as with a
    /// two-level closure.
    #[test]
    fn unit_estimate_sizes_the_route_from_the_shape() {
        const ROWS: u64 = FULL_HOUR_ROWS;
        let gib = 1u64 << 30;
        let limit = hour_limit();
        let clock = FixedClock::new(0);
        let (_pacing, config, plan) = default_share(&clock);
        let k1 = grant_for(BUDGET, 3, 1);
        let r = ROWS as f64;

        let large = crate::rlog::Level1Shape {
            per_input: 8 * gib,
            ..run_c_shape()
        };
        let at = unit_estimate(&config, &large, None, ROWS, &k1, true);
        assert_eq!(at.model, EstimateModel::Route);
        assert_eq!((at.spill_workers, at.range_workers), (2, 3));
        assert_eq!(
            at.secs.to_bits(),
            (r * 13.1 / 2.0 / 1e6 + r * 7.6 / 3.0 / 1e6).to_bits()
        );

        let refused = crate::rlog::Level1Shape {
            per_input: 22 * gib,
            ..run_c_shape()
        };
        assert!(route_unit_estimate(&config, refused.per_input, ROWS, &k1).is_none());
        let at = unit_estimate(&config, &refused, None, ROWS, &k1, true);
        assert_eq!(at.model, EstimateModel::TwoLevel);
        assert_eq!(
            at.secs.to_bits(),
            unit_estimate(&config, &refused, None, ROWS, &k1, false)
                .secs
                .to_bits()
        );
        let (_, max_units) = admission_limits(&config, &plan);
        let forwarded = decide_admission_under_plan(
            &[],
            max_units,
            &plan,
            BUDGET,
            limit,
            true,
            |g, route_model| unit_estimate(&config, &refused, None, ROWS, g, route_model),
        );
        let two_level =
            decide_admission_under_plan(&[], max_units, &plan, BUDGET, limit, true, |g, _| {
                unit_estimate(&config, &refused, None, ROWS, g, false)
            });
        assert_eq!(forwarded, two_level);

        let shape = run_c_shape();
        for units in [3, 2] {
            let grant = grant_for(BUDGET, 3, units);
            let at = unit_estimate(&config, &shape, None, ROWS, &grant, true);
            assert_eq!(at.model, EstimateModel::TwoLevel, "k = {units}");
            assert_eq!(
                at.secs.to_bits(),
                unit_estimate(&config, &shape, None, ROWS, &grant, false)
                    .secs
                    .to_bits(),
                "k = {units}"
            );
        }
        let whole = unit_estimate(&config, &shape, None, ROWS, &grant_for(BUDGET, 8, 1), true);
        assert_eq!(whole.model, EstimateModel::Route);
        assert_eq!((whole.spill_workers, whole.range_workers), (8, 8));
        let off = unit_estimate(&config, &shape, None, ROWS, &k1, false);
        assert_eq!(off.model, EstimateModel::TwoLevel);
    }

    /// A lifetime abandon of a run admitted on a route model estimate and
    /// planned `share` records `route_priced_abandoned`, at a deadline check
    /// and at the after-plan estimate check, and after the bucket's learned
    /// state was evicted between the admit and the abandon. The bucket's
    /// next attempt is priced by the two-level model and widened to all 8
    /// cores, forced, at 5,200.6 s.
    #[test]
    fn a_lifetime_abandon_of_a_route_priced_share_run_is_recorded() {
        let _serial = crate::test_serial::COUNTER_SERIAL.blocking_lock();
        let clock = FixedClock::new(0);
        let (pacing, config, plan) = default_share(&clock);
        let admission = pacing.admission.as_ref().expect("admission on");

        // At a deadline check.
        let bucket = logs_bucket(1);
        let (ticket, first) = admit_run_c(&config, &bucket, FULL_HOUR_ROWS, false, &plan);
        assert_eq!(first.cpu, plan);
        assert_eq!(first.model, EstimateModel::Route);
        let run = admitted_unit_run(&config, &clock, &bucket, &first);
        let reason = DeadlineAbandonReason::BeforePartPut;
        let before = compaction_deadline_abandoned_total(reason);
        assert!(check_run_deadline(&run, reason).is_ok());
        clock.set(config.max_compaction_lifetime_ns + 1);
        assert!(check_run_deadline(&run, reason).is_err());
        assert_eq!(compaction_deadline_abandoned_total(reason) - before, 1);
        drop(ticket);
        clock.set(0);
        assert!(pacing.route_priced_abandoned(&bucket));
        assert!(!pacing.share_route_abandoned(&bucket));
        assert!(!pacing.route_refused(&bucket));
        let decision = decide_run_c(&config, &bucket, FULL_HOUR_ROWS, &plan);
        assert_eq!(run_plan(&decision, &plan), plan.deadline_widened(8));
        let (grant, estimate, forced, _) = admitted_parts(decision);
        assert!(forced);
        assert_eq!(grant, grant_for(BUDGET, 8, 1));
        assert_eq!(estimate.model, EstimateModel::TwoLevel);
        close(estimate.secs, 5_200.6);
        let widened_before = compaction_deadline_widened_total();
        let (ticket, next) = admit_run_c(&config, &bucket, FULL_HOUR_ROWS, false, &plan);
        assert_eq!(next.cpu, plan.deadline_widened(8));
        assert_eq!(compaction_deadline_widened_total() - widened_before, 1);
        drop(ticket);

        // At the after-plan estimate check.
        let bucket = logs_bucket(2);
        let (ticket, first) = admit_run_c(&config, &bucket, FULL_HOUR_ROWS, false, &plan);
        assert_eq!(first.model, EstimateModel::Route);
        let run = admitted_unit_run(&config, &clock, &bucket, &first);
        assert!(estimate_unit_levels_secs(FULL_HOUR_ROWS, 3, 1, 3) > LIFETIME_SECS);
        let reason = DeadlineAbandonReason::EstimateAfterPlan;
        let before = compaction_deadline_abandoned_total(reason);
        assert!(check_unit_estimate_after_plan(&run, None, FULL_HOUR_ROWS, 3, 1, 3).is_err());
        assert_eq!(compaction_deadline_abandoned_total(reason) - before, 1);
        drop(ticket);
        assert!(pacing.route_priced_abandoned(&bucket));
        assert!(!pacing.share_route_abandoned(&bucket));

        // After the bucket's learned state is evicted.
        let bucket = logs_bucket(3);
        let (ticket, first) = admit_run_c(&config, &bucket, FULL_HOUR_ROWS, false, &plan);
        assert_eq!(first.model, EstimateModel::Route);
        let run = admitted_unit_run(&config, &clock, &bucket, &first);
        for shard in 1_000..1_000 + LEARNED_UNITS_CAP as u32 {
            learn(admission, &logs_bucket(shard), |_| {});
        }
        assert!(learned_unit(admission, &bucket).is_none());
        clock.set(config.max_compaction_lifetime_ns + 1);
        assert!(check_run_deadline(&run, DeadlineAbandonReason::BetweenLevels).is_err());
        drop(ticket);
        assert!(pacing.route_priced_abandoned(&bucket));
    }

    /// A unit planned `share` on the route price whose parts are PUT inside
    /// the lifetime and whose publish finds it past: the bucket of
    /// [`share_route_abandon_then_widened`] against a 2.0 ms limit, where
    /// its 150 rows price at 1.5525 ms by the route model at `k = 1` on the
    /// share's 2 cores. Publish abandons the run, which records
    /// `route_priced_abandoned`, and the bucket's next attempt is planned
    /// `deadline_widening` on all 8 cores, publishes, and is counted as
    /// widened.
    #[tokio::test]
    async fn a_route_priced_share_unit_abandoned_at_publish_is_widened_next() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        fn part_put(report: &RunRequestReport) -> bool {
            report.part_put.requests > 0
        }
        assert!((estimate_route_secs(150, 2, 2, 2) - 0.001_552_5).abs() < 1e-9);
        let (first, second, pacing) =
            abandon_then_widened("route-priced-publish", part_put, None, 0.002, "share").await;
        assert!(
            matches!(
                first.outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Abandoned,
                    ..
                }
            ),
            "{:?}",
            first.outcome
        );
        assert!(first.report.part_put.requests > 0, "the parts were PUT");
        assert!(
            first.log.contains("abandoning without publish"),
            "{}",
            first.log
        );
        let plan_line = first
            .log
            .lines()
            .find(|l| l.contains("compaction unit planned under a CPU share"))
            .expect("plan line");
        assert_eq!(log_value(plan_line, "estimate_model"), "route");
        assert_eq!(
            (first.share_cores.as_deref(), first.deadline_fits.as_deref()),
            (None, None)
        );
        assert_eq!(
            (second.reason.as_str(), second.cores.as_str()),
            ("deadline_widening", "8")
        );
        assert!(
            matches!(
                second.outcome,
                CompactionOutcome::Compacted {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "{:?}",
            second.outcome
        );
        let bucket = logs_bucket(SHARD);
        assert!(pacing.route_priced_abandoned(&bucket));
        assert!(!pacing.share_route_abandoned(&bucket));
        assert!(!pacing.route_refused(&bucket));
    }

    /// A unit whose `k = 1` route price fits: the 100-row unit of
    /// [`a_route_unit_held_on_the_share_logs_deadline_fits_true`] against a
    /// 2.0 ms limit, with no learned shape. Its plan line says `share` on
    /// the share's 2 cores at `k = 1`, `estimate_model` `route` and
    /// `estimate_secs` 1.035 ms, and carries no widening field; no
    /// forced-admit warn line is logged and the widened counter does not
    /// move.
    #[tokio::test]
    async fn a_route_priced_unit_logs_its_estimate_and_model() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let (text, widened) = route_unit_on_the_share(0.002, "route-priced-logs", false).await;
        assert_eq!(widened, 0);
        assert!(
            !text.contains("compaction admitted a unit whose estimate passes the admission limit"),
            "{text}"
        );
        let lines: Vec<&str> = text
            .lines()
            .filter(|l| l.contains("compaction unit planned under a CPU share"))
            .collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = lines[0];
        assert_eq!(log_value(line, "cpu_share_reason"), "share");
        assert_eq!(log_value(line, "cpu_share_cores"), "2");
        assert_eq!(log_value(line, "unit_concurrency"), "1");
        assert_eq!(log_value(line, "unit_core_share"), "2");
        assert_eq!(log_value(line, "admitted"), "true");
        assert_eq!(log_value(line, "estimate_model"), "route");
        let secs: f64 = log_value(line, "estimate_secs").parse().expect("seconds");
        assert!((secs - 0.001_035).abs() < 1e-6, "{line}");
        for absent in [
            " share_cores=",
            " share_estimate_secs=",
            " widened_estimate_secs=",
            " deadline_fits=",
        ] {
            assert!(!line.contains(absent), "{absent} in {line}");
        }
    }
}
