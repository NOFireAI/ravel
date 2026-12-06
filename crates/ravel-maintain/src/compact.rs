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
use crate::publish::{PublishOutcome, conserve_exact};
use crate::read;
use crate::read::list_bucket_with_ledger;
use crate::request_ledger::{RequestPhase, note_get};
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
    BelowMinInputs { count: usize },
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

/// `inputs` less every object this process already skipped, in order.
fn drop_skipped_inputs(
    inputs: Vec<crate::read::InputRecord>,
) -> Result<Vec<crate::read::InputRecord>> {
    let mut kept = Vec::with_capacity(inputs.len());
    for input in inputs {
        let key = ravel_commit::keys::reconstruct_data_key(&input.record)?;
        if !skipped_inputs().keys.contains(&key) {
            kept.push(input);
        }
    }
    Ok(kept)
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
}

impl CompactionRefusedReason {
    pub const ALL: [CompactionRefusedReason; 4] = [
        CompactionRefusedReason::Geometry,
        CompactionRefusedReason::TwoLevel,
        CompactionRefusedReason::ScratchHeadroom,
        CompactionRefusedReason::ScratchLocked,
    ];

    /// The `reason` label value.
    pub fn name(self) -> &'static str {
        match self {
            CompactionRefusedReason::Geometry => "geometry",
            CompactionRefusedReason::TwoLevel => "two_level",
            CompactionRefusedReason::ScratchHeadroom => "scratch_headroom",
            CompactionRefusedReason::ScratchLocked => "scratch_locked",
        }
    }

    fn counter(self) -> &'static AtomicU64 {
        match self {
            CompactionRefusedReason::Geometry => &COMPACTIONS_REFUSED_GEOMETRY,
            CompactionRefusedReason::TwoLevel => &COMPACTIONS_REFUSED_TWO_LEVEL,
            CompactionRefusedReason::ScratchHeadroom => &COMPACTIONS_REFUSED_SCRATCH_HEADROOM,
            CompactionRefusedReason::ScratchLocked => &COMPACTIONS_REFUSED_SCRATCH_LOCKED,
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
    /// merge budget than the largest-`k` grant it fits at.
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
    let cores = (workers.max(1) as f64 * UNIT_MODEL_BUSY_CORES_PER_WORKER)
        .min(core_share.max(1) as f64);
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
pub fn estimate_unit_wall_secs(
    rows: u64,
    level1_workers: usize,
    level2_workers: usize,
    core_share: usize,
) -> f64 {
    rows as f64 * UNIT_MODEL_PLAN_WALL_US_PER_ROW / 1e6
        + estimate_unit_levels_secs(rows, level1_workers, level2_workers, core_share)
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
}

impl std::fmt::Debug for UnitPacing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitPacing")
            .field("admission", &self.admission)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct UnitAdmission {
    safety_fraction: f64,
    cores: Option<usize>,
    running: Mutex<RunningUnits>,
    learned: Mutex<std::collections::VecDeque<LearnedUnit>>,
}

#[derive(Debug, Default)]
struct RunningUnits {
    next_id: u64,
    units: Vec<RunningUnit>,
}

#[derive(Debug, Clone, Copy)]
struct RunningUnit {
    id: u64,
    grant: UnitGrant,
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
        }
    }

    /// Turn admission on. A unit is admitted at the largest `k` up to
    /// [`CompactorConfig::unit_concurrency`] whose grant (`1 / k` of the
    /// merge budget and of the cores) keeps its estimate
    /// ([`estimate_unit_wall_secs`]) at or under `safety_fraction` of the
    /// lifetime and fits in the budget the running units leave; otherwise
    /// it is deferred to a later tick. `cores` overrides the usable cores,
    /// which default to the host's available parallelism.
    pub fn with_admission(mut self, safety_fraction: f64, cores: Option<usize>) -> Self {
        self.admission = Some(UnitAdmission {
            safety_fraction,
            cores,
            running: Mutex::new(RunningUnits::default()),
            learned: Mutex::new(std::collections::VecDeque::new()),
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

fn lock_running(running: &Mutex<RunningUnits>) -> MutexGuard<'_, RunningUnits> {
    running.lock().unwrap_or_else(PoisonError::into_inner)
}

fn lock_learned(
    learned: &Mutex<std::collections::VecDeque<LearnedUnit>>,
) -> MutexGuard<'_, std::collections::VecDeque<LearnedUnit>> {
    learned.lock().unwrap_or_else(PoisonError::into_inner)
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
    let now_ns = deadline.clock.now_ns();
    let elapsed_ns = now_ns.saturating_sub(deadline.start_ns);
    let remaining_secs =
        estimate_unit_levels_secs(rows, level1_workers, level2_workers, core_share);
    let finish_secs = elapsed_ns as f64 / 1e9 + remaining_secs;
    let lifetime_secs = deadline.lifetime_ns as f64 / 1e9;
    if finish_secs <= lifetime_secs {
        return Ok(());
    }
    let reason = DeadlineAbandonReason::EstimateAfterPlan;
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

/// The deadline a run's in-merge checks compare against; set per run on the
/// run's config clone, like [`CompactorConfig::claim_guard`]. Callers leave
/// [`CompactorConfig::run_deadline`] `None`.
#[derive(Clone)]
pub struct RunDeadline {
    clock: Arc<dyn Clock>,
    start_ns: i64,
    lifetime_ns: i64,
    bucket: Bucket,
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
    count_deadline_abandon(
        reason,
        now_ns.saturating_sub(deadline.start_ns),
        deadline.lifetime_ns,
        &deadline.bucket,
    );
    Err(MaintainError::ClaimLost {
        at: reason.checkpoint(),
    })
}

/// What admission gives one unit: `1 / units` of the merge budget as its
/// resident ceiling and of the cores as its share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnitGrant {
    /// `k`: the unit runs as if `k` units shared the process.
    units: usize,
    /// `budget / k`.
    ceiling: u64,
    /// `cores / k`, at least 1.
    core_share: usize,
}

fn grant_for(budget: u64, cores: usize, units: usize) -> UnitGrant {
    let units = units.max(1);
    UnitGrant {
        units,
        ceiling: budget / units as u64,
        core_share: (cores / units).max(1),
    }
}

/// One unit's estimate under one grant, with the worker counts it priced.
#[derive(Debug, Clone, Copy, PartialEq)]
struct UnitEstimate {
    secs: f64,
    level1_workers: usize,
    level2_workers: usize,
}

/// What admission decided for one unit.
#[derive(Debug, Clone, Copy, PartialEq)]
enum AdmissionDecision {
    /// Run now under `grant`. `forced` is a unit that fits at no grant but
    /// runs because nothing else does.
    Admit {
        grant: UnitGrant,
        estimate: UnitEstimate,
        forced: bool,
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
/// the granted ceilings never sum past `budget`.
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
    if running.len() >= max_units {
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
        };
    }
    AdmissionDecision::Defer {
        reason: AdmissionDeferReason::Estimate,
        estimate_secs: unit.secs,
    }
}

/// One unit's estimate under `grant`: the worker counts the two-level merge
/// would derive for `shape` there ([`crate::rlog::predicted_level_workers`]),
/// priced by [`estimate_unit_wall_secs`].
fn unit_estimate(
    config: &CompactorConfig,
    shape: &crate::rlog::Level1Shape,
    stream_estimate: Option<u64>,
    rows: u64,
    grant: &UnitGrant,
) -> UnitEstimate {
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
        level1_workers,
        level2_workers,
    }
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

/// Admit or defer one RLOG unit whose inputs have `object_sizes` stored
/// bytes and `input_records` rows. `Ok(None)` is a unit admission does not
/// apply to (pacing or admission off, or a signal the estimate is not
/// calibrated for); `Err` carries the deferred outcome.
fn admit_unit(
    config: &CompactorConfig,
    bucket: &Bucket,
    object_sizes: &[u64],
    input_records: &[u64],
) -> std::result::Result<Option<(AdmissionTicket, UnitGrant)>, CompactionOutcome> {
    let Some(pacing) = config.unit_pacing.as_ref() else {
        return Ok(None);
    };
    let Some(admission) = pacing.admission.as_ref() else {
        return Ok(None);
    };
    if !matches!(bucket.signal, Signal::Logs | Signal::Audit) {
        return Ok(None);
    }
    let cores = admission.cores.unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
    });
    let rows = input_records
        .iter()
        .fold(0u64, |a, r| a.saturating_add(*r));
    let inputs = object_sizes.len();
    let learned = learned_unit(admission, bucket);
    let shape = learned
        .as_ref()
        .and_then(|l| l.shape.clone())
        .unwrap_or_else(|| crate::rlog::listing_level1_shape(config, object_sizes, input_records));
    let stream_estimate = learned.and_then(|l| l.stream_estimate);
    let max_units = config.unit_concurrency.max(1);
    let budget = config.merge_cursor_budget_bytes;
    let limit_secs = config.max_compaction_lifetime_ns as f64 / 1e9 * admission.safety_fraction;
    let mut running = lock_running(&admission.running);
    let decision = decide_admission(&running.units, max_units, cores, budget, limit_secs, |g| {
        unit_estimate(config, &shape, stream_estimate, rows, g)
    });
    match decision {
        AdmissionDecision::Admit {
            grant,
            estimate,
            forced,
        } => {
            let id = running.next_id;
            running.next_id = running.next_id.wrapping_add(1);
            running.units.push(RunningUnit { id, grant });
            ADMISSION_GRANTED_BYTES_HELD.fetch_add(grant.ceiling, Ordering::Relaxed);
            ADMISSION_GRANTED_UNITS.store(grant.units as u64, Ordering::Relaxed);
            ADMISSION_GRANTED_CEILING_BYTES.store(grant.ceiling, Ordering::Relaxed);
            let running_units = running.units.len();
            drop(running);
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
                    level1_workers = estimate.level1_workers,
                    level2_workers = estimate.level2_workers,
                    stream_estimate_known = stream_estimate.is_some(),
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
                    level1_workers = estimate.level1_workers,
                    level2_workers = estimate.level2_workers,
                    stream_estimate_known = stream_estimate.is_some(),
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
                grant,
            )))
        }
        AdmissionDecision::Defer {
            reason,
            estimate_secs,
        } => {
            let running_units = running.units.len();
            drop(running);
            reason.counter().fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                reason = reason.name(),
                inputs,
                rows,
                running_units,
                stream_estimate_known = stream_estimate.is_some(),
                estimate_secs,
                limit_secs,
                "compaction deferred a unit to a later tick: the grant it fits the \
                 admission limit at is not free, or it fits at none while other \
                 units run; nothing read or written"
            );
            Err(CompactionOutcome::Compacted {
                parts: 0,
                publish: PublishOutcome::Abandoned,
            })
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
            | MaintainError::ScratchLocked { .. },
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
    let whole = store.get(object_key, GetRange::Full).await;
    note_get(
        config.request_ledger.as_ref(),
        RequestPhase::CatalogRead,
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
    // This is the run's outermost driver, so it opens the request ledger's
    // scope here, BEFORE the bucket LIST below: that LIST is the run's first
    // store request and belongs in the run's own report, and the rewrite
    // primitive it later dispatches to therefore must not reset (ADR-0996 task
    // 996-8). The scope is closed on every exit path, including the gates that
    // return before any rewrite runs.
    let scope = config.request_ledger.as_ref().map(|l| {
        l.reset_for_run();
        l.run_scope_guard()
    });
    let outcome = compact_bucket_scoped(store, clock, config, bucket, coordinate).await;
    // As the opener, this driver emits the run's report on EVERY outcome: the
    // gates that return before any rewrite (NotSealed, AlreadyCompacted,
    // RewritePresent, Tombstoned, BelowMinInputs) still paid their LIST and
    // report it
    // (ADR-0996 task 996-8). The guard closes the scope even on cancellation.
    crate::rewrite::emit_request_report(config, bucket, outcome.is_ok());
    if let Some(scope) = scope {
        scope.close();
    }
    outcome
}

/// [`compact_bucket`]'s body, with the request ledger's run scope already
/// opened and guaranteed to be closed by its caller.
async fn compact_bucket_scoped(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
    coordinate: Coordinate,
) -> Result<(ClaimedCompaction, Option<ClaimAcquisition>)> {
    crate::rlog::check_rlog_writer_config(config, bucket)?;
    let start_ns = clock.now_ns();
    if !crate::late_commit::may_list_to_plan(bucket, start_ns, config) {
        return Ok((ClaimedCompaction::Ran(CompactionOutcome::NotSealed), None));
    }

    let mut listing =
        list_bucket_with_ledger(store, bucket, config.request_ledger.as_ref()).await?;
    if let Some(refused) = listing_gate(&listing) {
        return Ok((ClaimedCompaction::Ran(refused), None));
    }
    if !crate::late_commit::fence_planning_listing(
        store,
        bucket,
        start_ns,
        config,
        &mut listing,
        "compaction",
    ) {
        return Ok((ClaimedCompaction::Ran(CompactionOutcome::NotSealed), None));
    }
    // ADR-4561 R4: the on-time commit records are the whole L0 set, for the
    // minimum, the load and the identities the record names.
    let planning_keys = listing.planning_commit_keys();
    if planning_keys.len() < config.min_compaction_inputs {
        return Ok((
            ClaimedCompaction::Ran(CompactionOutcome::BelowMinInputs {
                count: planning_keys.len(),
            }),
            None,
        ));
    }

    // The input set, read once for the whole run. The claim is taken after
    // this read and before every read whose cost scales with the bucket
    // (catalogs, blocks) and every PUT.
    let inputs = crate::read::load_inputs_with_ledger(
        store,
        bucket,
        &planning_keys,
        config.input_read_concurrency,
        config.request_ledger.as_ref(),
    )
    .await?;

    // An object an earlier run of this process skipped is left out before the
    // claim and before its catalog is read again, and the minimum is applied
    // to what remains.
    let loaded = inputs.len();
    let inputs = drop_skipped_inputs(inputs)?;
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
    let (_admission_ticket, granted) =
        match admit_unit(config, bucket, &object_sizes, &input_records) {
            Ok(Some((ticket, grant))) => (Some(ticket), Some(grant)),
            Ok(None) => (None, None),
            Err(deferred) => return Ok((ClaimedCompaction::Ran(deferred), None)),
        };

    // ADR-4233 decision 3: the part version is fixed here, before the claim,
    // with `compaction-record` as a ceiling on the version 1 record this run
    // writes.
    let compat_run =
        crate::compat_policy::begin_compaction_run(store, config, bucket, "compaction").await?;
    // ADR-1746 decision 4: the parts this run would write, at the run's
    // version, are checked against the bucket's format floor before the claim,
    // the first catalog read, and every PUT.
    crate::format_floor::check_output_floor(
        store,
        config,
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
    let (guard, acquisition) = match acquire_claim(store, config, bucket, coordinate).await? {
        BucketClaim::Skipped(skip) => return Ok((ClaimedCompaction::SkippedClaimed(skip), None)),
        BucketClaim::NotParticipating => (None, None),
        BucketClaim::Held { guard, stolen } => (Some(guard), Some(ClaimAcquisition { stolen })),
    };
    // The merge-end line reads the level-2 shape from the run's ledger. A run
    // the caller installed none for records into one of its own, opened as
    // the run's scope so no rewrite underneath reports from it.
    let ledger = config.request_ledger.clone().unwrap_or_else(|| {
        let ledger = crate::request_ledger::RequestLedger::new();
        ledger.reset_for_run();
        ledger
    });
    // The guard rides on this run's OWN config clone, never on the caller's:
    // two buckets compacted concurrently under one base config each get their
    // own, so a checkpoint can only ever renew its own bucket's claim.
    let mut run_config = CompactorConfig {
        claim_guard: guard.clone().or_else(|| config.claim_guard.clone()),
        request_ledger: Some(ledger.clone()),
        compat_run: compat_run.or_else(|| config.compat_run.clone()),
        run_deadline: config.unit_pacing.as_ref().map(|pacing| RunDeadline {
            clock: Arc::clone(&pacing.clock),
            start_ns,
            lifetime_ns: config.max_compaction_lifetime_ns,
            bucket: *bucket,
        }),
        ..config.clone()
    };
    // An admitted unit runs on its grant: `1 / k` of the merge budget as its
    // resident ceiling and of the cores as its share, for the `k` admission
    // granted, not the configured maximum.
    if let Some(grant) = granted {
        run_config.unit_concurrency = grant.units;
        run_config.merge_resident_ceiling_bytes = Some(grant.ceiling);
    }

    // Everything up to here is signal-generic (seal, tombstone, already-done,
    // and input-count gates on the bucket listing). The plan-build step is the
    // only signal-specific part: dispatch it to the codec for this bucket's
    // signal and run the identical shared pipeline (canonical ordering,
    // input_set_hash, publish) around it (ADR-0032).
    let planned = &listing;
    let in_flight = MergeInFlight::start(bucket, ledger)?;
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
    let fenced = crate::rewrite::rewrite_and_publish_loaded::<C>(
        store,
        clock,
        config,
        bucket,
        inputs,
        conserve_exact(),
        start_ns,
        Some(planned),
        UnwritableInputs::Skip,
    )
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
        let entries = ravel_segment::decode_catalog_v5(footer, obj, limits).expect("catalog");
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
            let entries =
                ravel_segment::decode_catalog_v5(&loc.footer, part, limits).expect("catalog");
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
    struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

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
    use crate::request_ledger::{RequestLedger, RunRequestReport};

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
        let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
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
            ingest_hour_bucket: HOUR,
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

    /// The model's figures against the issue #4927 calibration runs, each
    /// inside the 0.95 to 1.15 band of measured over predicted.
    #[test]
    fn estimate_reproduces_the_calibration_runs() {
        let in_band = |measured_secs: f64, predicted_secs: f64| {
            let ratio = measured_secs / predicted_secs;
            assert!((0.95..=1.15).contains(&ratio), "{ratio}");
        };
        // 8 vCPU, one unit: 25.0 min.
        let one = estimate_unit_wall_secs(114_022_374, 8, 1);
        assert!((one - 1_500.8).abs() < 1.0, "{one}");
        in_band(25.0 * 60.0, one);
        // 32 vCPU, one unit: 24.5 min, the same prediction.
        assert_eq!(
            estimate_unit_wall_secs(114_022_374, 32, 1).to_bits(),
            one.to_bits()
        );
        in_band(24.5 * 60.0, one);
        // 8 vCPU, four units at 2 cores each: 85 to 90 min.
        let four = estimate_unit_wall_secs(117_000_000, 2, 4);
        assert!((four - 4_738.5).abs() < 1.0, "{four}");
        in_band(85.0 * 60.0, four);
        in_band(90.0 * 60.0, four);
        // Past four units the rate stops rising.
        assert_eq!(
            estimate_unit_wall_secs(117_000_000, 2, 9).to_bits(),
            four.to_bits()
        );
    }

    /// The issue's node: 8 cores, `--maintain-unit-concurrency 4`, units of
    /// 117M rows, the default hour at 0.6. Four units at one slot each
    /// predict 4,738 s, past the whole lifetime; admission runs two at two
    /// slots each (4 cores, a predicted 2,040 s each) and defers the rest.
    #[test]
    fn admission_on_the_issue_node_runs_two_units_of_two_slots() {
        let limit = 3_600.0 * DEFAULT_ADMISSION_SAFETY_FRACTION;
        let rows = 117_000_000;
        assert!(estimate_unit_wall_secs(rows, 2, 4) > 3_600.0);
        let first = decide_admission(&[], 4, 8, rows, limit);
        let AdmissionDecision::Admit {
            slots: 2,
            core_share: 4,
            forced: false,
            ..
        } = first
        else {
            panic!("{first:?}");
        };
        let running = [RunningUnit {
            id: 0,
            rows,
            slots: 2,
            core_share: 4,
        }];
        let second = decide_admission(&running, 4, 8, rows, limit);
        let AdmissionDecision::Admit {
            slots: 2,
            core_share: 4,
            estimate_secs,
            forced: false,
        } = second
        else {
            panic!("{second:?}");
        };
        assert!(estimate_secs <= limit, "{estimate_secs}");
        let running = [
            running[0],
            RunningUnit {
                id: 1,
                ..running[0]
            },
        ];
        assert!(matches!(
            decide_admission(&running, 4, 8, rows, limit),
            AdmissionDecision::Defer {
                reason: AdmissionDeferReason::NoSlots,
                ..
            }
        ));
        // A small unit that fits in the last free slot is still deferred
        // when it would push a running unit past the limit: 130M rows at 4
        // cores predict 2,083 s alone and 2,266 s beside a second unit.
        let running = [RunningUnit {
            id: 0,
            rows: 130_000_000,
            slots: 3,
            core_share: 4,
        }];
        assert!(estimate_unit_wall_secs(130_000_000, 4, 1) <= limit);
        let small = decide_admission(&running, 4, 8, 1_000, limit);
        assert!(
            matches!(
                small,
                AdmissionDecision::Defer {
                    reason: AdmissionDeferReason::Estimate,
                    ..
                }
            ),
            "{small:?}"
        );
        // A unit too big even for the whole node runs when nothing else does.
        assert!(matches!(
            decide_admission(&[], 4, 8, 1_000_000_000, limit),
            AdmissionDecision::Admit {
                slots: 4,
                forced: true,
                ..
            }
        ));
    }

    /// The lifetime at which the admission fixtures' limit is 25 ms at the
    /// default fraction: two units of 1,000 rows at 4 cores fit (17.4 ms
    /// each), a third has no slot, and one at 2 cores does not fit
    /// (32.1 ms).
    const ADMISSION_LIFETIME_NS: i64 = 41_666_667;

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

    /// Four units that together would pass the limit: two start, two are
    /// deferred with the non-terminal abandoned outcome the maintain loop
    /// retries, and on the next tick both run and publish. A rule that
    /// refused instead of deferring fails the outcome and the second tick.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn admission_defers_units_that_would_overrun_and_runs_them_later() {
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
}
