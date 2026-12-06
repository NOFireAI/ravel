//! The per-bucket compaction driver: seal + trigger checks, then the
//! plan-build-publish pipeline.
//! Stateless and idempotent: a crashed run re-run from scratch reuses
//! content-addressed part keys and converges at the record's
//! `CreateIfAbsent`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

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

/// Where a compaction run found itself past `max_compaction_lifetime` and
/// stopped without publishing (issue #4927): the `reason` label of
/// `ravel_maintain_compaction_deadline_abandoned_total`. Every reason ends the
/// run with [`PublishOutcome::Abandoned`]; they differ in how much work was
/// spent first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompactionDeadlineReason {
    /// After the plan, before any catalog read or part PUT.
    Plan,
    /// Between a two-level RLOG merge's level 1 and level 2: level 1's
    /// scratch runs were written, no final part was.
    BetweenLevels,
    /// Before a final part PUT; the parts already PUT are orphans the sweep
    /// removes.
    PartPut,
    /// At publish, after every part was PUT: the check that predates the
    /// others.
    Publish,
}

impl CompactionDeadlineReason {
    pub const ALL: [CompactionDeadlineReason; 4] = [
        CompactionDeadlineReason::Plan,
        CompactionDeadlineReason::BetweenLevels,
        CompactionDeadlineReason::PartPut,
        CompactionDeadlineReason::Publish,
    ];

    /// The `reason` label value.
    pub fn name(self) -> &'static str {
        match self {
            CompactionDeadlineReason::Plan => "plan",
            CompactionDeadlineReason::BetweenLevels => "between_levels",
            CompactionDeadlineReason::PartPut => "part_put",
            CompactionDeadlineReason::Publish => "publish",
        }
    }

    /// The `at` the in-merge checks unwind with, so the run stops the way a
    /// lost claim stops it.
    fn unwind_label(self) -> &'static str {
        match self {
            CompactionDeadlineReason::Plan => "compaction_deadline_plan",
            CompactionDeadlineReason::BetweenLevels => "compaction_deadline_between_levels",
            CompactionDeadlineReason::PartPut => "compaction_deadline_part_put",
            CompactionDeadlineReason::Publish => "compaction_deadline_publish",
        }
    }

    fn counter(self) -> &'static AtomicU64 {
        match self {
            CompactionDeadlineReason::Plan => &COMPACTIONS_DEADLINE_PLAN,
            CompactionDeadlineReason::BetweenLevels => &COMPACTIONS_DEADLINE_BETWEEN_LEVELS,
            CompactionDeadlineReason::PartPut => &COMPACTIONS_DEADLINE_PART_PUT,
            CompactionDeadlineReason::Publish => &COMPACTIONS_DEADLINE_PUBLISH,
        }
    }
}

static COMPACTIONS_DEADLINE_PLAN: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_DEADLINE_BETWEEN_LEVELS: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_DEADLINE_PART_PUT: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_DEADLINE_PUBLISH: AtomicU64 = AtomicU64::new(0);

/// Compaction runs this process abandoned at their deadline, at `reason`,
/// since it started.
pub fn compaction_deadline_abandoned_total(reason: CompactionDeadlineReason) -> u64 {
    reason.counter().load(Ordering::Relaxed)
}

/// Why the admission rule deferred an RLOG compaction to a later tick (issue
/// #4927): the `reason` label of `ravel_maintain_compaction_deferred_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompactionDeferredReason {
    /// Every core share is held by units already running.
    NoFreeShare,
    /// The unit's own prediction is over the limit at every share still free.
    OverLimit,
    /// Starting it would push a running unit's prediction over the limit.
    RunningOverLimit,
}

impl CompactionDeferredReason {
    pub const ALL: [CompactionDeferredReason; 3] = [
        CompactionDeferredReason::NoFreeShare,
        CompactionDeferredReason::OverLimit,
        CompactionDeferredReason::RunningOverLimit,
    ];

    /// The `reason` label value.
    pub fn name(self) -> &'static str {
        match self {
            CompactionDeferredReason::NoFreeShare => "no_free_share",
            CompactionDeferredReason::OverLimit => "over_limit",
            CompactionDeferredReason::RunningOverLimit => "running_over_limit",
        }
    }

    fn counter(self) -> &'static AtomicU64 {
        match self {
            CompactionDeferredReason::NoFreeShare => &COMPACTIONS_DEFERRED_NO_FREE_SHARE,
            CompactionDeferredReason::OverLimit => &COMPACTIONS_DEFERRED_OVER_LIMIT,
            CompactionDeferredReason::RunningOverLimit => &COMPACTIONS_DEFERRED_RUNNING_OVER_LIMIT,
        }
    }
}

static COMPACTIONS_DEFERRED_NO_FREE_SHARE: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_DEFERRED_OVER_LIMIT: AtomicU64 = AtomicU64::new(0);
static COMPACTIONS_DEFERRED_RUNNING_OVER_LIMIT: AtomicU64 = AtomicU64::new(0);

/// Compactions this process deferred for `reason` since it started.
pub fn compaction_deferred_total(reason: CompactionDeferredReason) -> u64 {
    reason.counter().load(Ordering::Relaxed)
}

/// The two pacing families in the Prometheus text format, with HELP and TYPE
/// lines, every reason present (zero included). ravel-server's /metrics
/// endpoint is the intended caller.
pub fn render_compaction_pacing_metrics() -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    out.push_str(
        "# HELP ravel_maintain_compaction_deadline_abandoned_total Compaction runs \
         abandoned without publishing because they passed max_compaction_lifetime, \
         by where the check fired.\n\
         # TYPE ravel_maintain_compaction_deadline_abandoned_total counter\n",
    );
    for reason in CompactionDeadlineReason::ALL {
        let _ = writeln!(
            out,
            "ravel_maintain_compaction_deadline_abandoned_total{{reason=\"{}\"}} {}",
            reason.name(),
            compaction_deadline_abandoned_total(reason)
        );
    }
    out.push_str(
        "# HELP ravel_maintain_compaction_deferred_total RLOG compactions deferred to \
         a later tick because their predicted wall time beside the running units \
         would pass the admission limit, by reason.\n\
         # TYPE ravel_maintain_compaction_deferred_total counter\n",
    );
    for reason in CompactionDeferredReason::ALL {
        let _ = writeln!(
            out,
            "ravel_maintain_compaction_deferred_total{{reason=\"{}\"}} {}",
            reason.name(),
            compaction_deferred_total(reason)
        );
    }
    out
}

/// The clock a run's in-merge deadline checks read
/// ([`CompactorConfig::deadline_clock`]). Shared, because the merge outlives
/// the borrow of the caller's clock.
#[derive(Clone)]
pub struct DeadlineClock(pub std::sync::Arc<dyn Clock>);

impl std::fmt::Debug for DeadlineClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DeadlineClock")
    }
}

/// One compaction run's deadline, armed after the plan
/// ([`CompactorConfig::compaction_deadline`]). Elapsed time is read in the
/// deadline clock's own frame from the moment of arming, against what was
/// left of `max_compaction_lifetime` then, so a caller whose run clock is
/// not the deadline clock still gets a deadline of the right length.
#[derive(Debug, Clone)]
pub struct CompactionDeadline {
    clock: Option<DeadlineClock>,
    armed_at_ns: i64,
    remaining_ns: i64,
    crossed: std::sync::Arc<Mutex<Option<CompactionDeadlineReason>>>,
}

impl CompactionDeadline {
    fn arm(clock: Option<DeadlineClock>, remaining_ns: i64) -> Self {
        let armed_at_ns = clock.as_ref().map_or(0, |c| c.0.now_ns());
        CompactionDeadline {
            clock,
            armed_at_ns,
            remaining_ns,
            crossed: std::sync::Arc::default(),
        }
    }

    /// `Err(ClaimLost)` once the deadline has passed, recording `at` as the
    /// first place it was seen; a no-op with no deadline clock installed.
    fn check(&self, at: CompactionDeadlineReason) -> Result<()> {
        let Some(clock) = &self.clock else {
            return Ok(());
        };
        if clock.0.now_ns().saturating_sub(self.armed_at_ns) <= self.remaining_ns {
            return Ok(());
        }
        self.record(at);
        Err(MaintainError::ClaimLost {
            at: at.unwind_label(),
        })
    }

    fn record(&self, at: CompactionDeadlineReason) {
        let mut crossed = self.crossed.lock().unwrap_or_else(PoisonError::into_inner);
        crossed.get_or_insert(at);
    }

    fn crossed(&self) -> Option<CompactionDeadlineReason> {
        *self.crossed.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The in-merge deadline check at `at`: `Err(ClaimLost)`, which the rewrite
/// primitive turns into an abandoned run, once the run's deadline has passed.
pub(crate) fn check_compaction_deadline(
    config: &CompactorConfig,
    at: CompactionDeadlineReason,
) -> Result<()> {
    match &config.compaction_deadline {
        Some(deadline) => deadline.check(at),
        None => Ok(()),
    }
}

/// Note that the publish-time check abandoned this run, for the run's
/// deadline line and counter.
pub(crate) fn note_publish_deadline(config: &CompactorConfig) {
    if let Some(deadline) = &config.compaction_deadline {
        deadline.record(CompactionDeadlineReason::Publish);
    }
}

/// Core-nanoseconds one RLOG input row costs a unit running alone. Measured:
/// 7,308 core-s for 114,022,374 rows on 8 vCPU (64.1 us/row, 25.0 min wall).
pub const RLOG_CORE_NS_PER_ROW_ALONE: u64 = 64_100;
/// Core-nanoseconds one RLOG input row costs a unit with others running.
/// Measured at four units on 8 vCPU (80-82 us/row, the upper end taken); the
/// same figure at two and three units is predicted, not measured.
pub const RLOG_CORE_NS_PER_ROW_SHARED: u64 = 82_000;
/// The most cores one RLOG unit is predicted to keep busy, whatever its share:
/// derived from 6,014 core-s over 24.5 min on 32 vCPU (4.09 cores), so
/// predicted above 4 cores.
pub const RLOG_EFFECTIVE_CORES_CAP: usize = 4;
/// The admission limit as thousandths of `max_compaction_lifetime`: 0.6, so
/// 36 min at the 1 h default.
pub const DEFAULT_ADMISSION_SAFETY_PERMILLE: u32 = 600;

/// Predicted wall time of an RLOG compaction unit over `rows` input rows on a
/// core share of `core_share`, with `concurrent_units` units running at once
/// (itself included):
///
/// `rows * ns_per_row(concurrent_units) / min(core_share, 4)`
///
/// with 64.1 us/row alone and 82 us/row shared. Checked against the three
/// measurements it was fitted to, the prediction is 22% over the 8 vCPU
/// single-unit wall (30.5 min against 25.0), 24% over the 32 vCPU one (30.5
/// against 24.5), and 6% to 11% under the 8 vCPU four-unit one (80 min
/// against 85-90, about 117M rows per unit): the band is -11% to +25% of
/// measured. A unit predicted at
/// the 36 min limit is therefore predicted to measure at most about 40.4 min,
/// inside the 1 h lifetime.
pub fn predicted_rlog_unit_wall_ns(rows: u64, core_share: usize, concurrent_units: usize) -> u64 {
    let ns_per_row = if concurrent_units <= 1 {
        RLOG_CORE_NS_PER_ROW_ALONE
    } else {
        RLOG_CORE_NS_PER_ROW_SHARED
    };
    let cores = core_share.clamp(1, RLOG_EFFECTIVE_CORES_CAP) as u128;
    let wall = u128::from(rows) * u128::from(ns_per_row) / cores;
    u64::try_from(wall).unwrap_or(u64::MAX)
}

/// The admission rule for RLOG compaction units (issue #4927), shared by every
/// unit of one maintenance loop ([`CompactorConfig::compaction_admission`]).
///
/// The loop's `unit_concurrency` units each own one core share,
/// `cores / unit_concurrency`. A unit about to start takes the fewest free
/// shares at which its [`predicted_rlog_unit_wall_ns`], beside the units
/// already running, stays within the limit (a safety fraction of
/// `max_compaction_lifetime`), and only if no running unit's own prediction
/// passes the limit once it starts. A unit that takes `s` shares runs with
/// `unit_concurrency` set to `ceil(unit_concurrency / s)` and its resident
/// ceiling multiplied by `s`, so one share is today's configuration. A unit
/// that fits nowhere starts on every share when nothing else is running and
/// is otherwise deferred: the run returns
/// [`CompactionOutcome::NotSealed`], which the maintenance pass retries on
/// the next tick. Nothing is refused.
#[derive(Debug)]
pub struct CompactionAdmission {
    cores: usize,
    shares: usize,
    limit_ns: u64,
    book: Mutex<AdmissionBook>,
}

#[derive(Debug, Default)]
struct AdmissionBook {
    next_id: u64,
    units: Vec<AdmittedUnit>,
}

#[derive(Debug, Clone, Copy)]
struct AdmittedUnit {
    id: u64,
    rows: u64,
    core_share: usize,
    shares: usize,
}

/// What [`CompactionAdmission`] decided for one unit.
enum AdmissionDecision {
    Admit {
        ticket: AdmissionTicket,
        shares: usize,
        estimate_ns: u64,
    },
    Defer {
        reason: CompactionDeferredReason,
        estimate_ns: u64,
    },
}

/// A started unit's hold on its shares, released when the run ends however it
/// ends.
struct AdmissionTicket {
    admission: std::sync::Arc<CompactionAdmission>,
    id: u64,
}

impl Drop for AdmissionTicket {
    fn drop(&mut self) {
        let mut book = self.admission.lock_book();
        book.units.retain(|unit| unit.id != self.id);
    }
}

impl CompactionAdmission {
    /// A rule over `cores` usable cores divided into `shares` core shares (the
    /// loop's unit concurrency, 0 read as 1), with a limit of
    /// `safety_permille` thousandths of `max_compaction_lifetime_ns`.
    pub fn new(
        cores: usize,
        shares: usize,
        max_compaction_lifetime_ns: i64,
        safety_permille: u32,
    ) -> Self {
        let lifetime = u128::try_from(max_compaction_lifetime_ns).unwrap_or(0);
        let limit = lifetime * u128::from(safety_permille.min(1000)) / 1000;
        CompactionAdmission {
            cores: cores.max(1),
            shares: shares.max(1),
            limit_ns: u64::try_from(limit).unwrap_or(u64::MAX),
            book: Mutex::default(),
        }
    }

    /// The predicted wall time a unit may reach and still start.
    pub fn limit_ns(&self) -> u64 {
        self.limit_ns
    }

    /// Units started under this rule and not yet ended.
    pub fn running_units(&self) -> usize {
        self.lock_book().units.len()
    }

    fn lock_book(&self) -> MutexGuard<'_, AdmissionBook> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The core share of a unit holding `held` of the shares, as the merge
    /// computes it from the `unit_concurrency` the unit runs with.
    fn core_share(&self, held: usize) -> usize {
        (self.cores / self.shares.div_ceil(held.max(1))).max(1)
    }

    fn admit(self: &std::sync::Arc<Self>, rows: u64) -> AdmissionDecision {
        let mut book = self.lock_book();
        let concurrent = book.units.len() + 1;
        let held: usize = book.units.iter().map(|unit| unit.shares).sum();
        let free = self.shares.saturating_sub(held);
        let estimate_at =
            |shares: usize| predicted_rlog_unit_wall_ns(rows, self.core_share(shares), concurrent);
        if free == 0 {
            return AdmissionDecision::Defer {
                reason: CompactionDeferredReason::NoFreeShare,
                estimate_ns: estimate_at(1),
            };
        }
        if book.units.iter().any(|unit| {
            predicted_rlog_unit_wall_ns(unit.rows, unit.core_share, concurrent) > self.limit_ns
        }) {
            return AdmissionDecision::Defer {
                reason: CompactionDeferredReason::RunningOverLimit,
                estimate_ns: estimate_at(free),
            };
        }
        let fitting = (1..=free).find(|&shares| estimate_at(shares) <= self.limit_ns);
        let shares = match fitting {
            Some(shares) => shares,
            None if book.units.is_empty() => free,
            None => {
                return AdmissionDecision::Defer {
                    reason: CompactionDeferredReason::OverLimit,
                    estimate_ns: estimate_at(free),
                };
            }
        };
        let id = book.next_id;
        book.next_id += 1;
        book.units.push(AdmittedUnit {
            id,
            rows,
            core_share: self.core_share(shares),
            shares,
        });
        AdmissionDecision::Admit {
            ticket: AdmissionTicket {
                admission: std::sync::Arc::clone(self),
                id,
            },
            shares,
            estimate_ns: estimate_at(shares),
        }
    }
}

/// Whether a bucket's compaction merges through the RLOG codec, the only one
/// the admission model is fitted to.
fn merges_rlog(bucket: &Bucket) -> bool {
    match bucket.signal {
        Signal::Logs => true,
        Signal::Audit => bucket.shard == crate::query_audit::QUERY_AUDIT_SHARD,
        _ => false,
    }
}

#[cfg(test)]
mod admission_tests {
    use std::sync::Arc;

    use super::*;

    const NS_PER_S: f64 = 1e9;
    const LIFETIME_NS: i64 = 3_600_000_000_000;
    /// The measured single-unit shard-hour.
    const MEASURED_ROWS: u64 = 114_022_374;
    /// The four-unit shard-hours, about 117M rows each.
    const FOUR_UNIT_ROWS: u64 = 117_000_000;

    fn ratio(predicted_ns: u64, measured_s: f64) -> f64 {
        predicted_ns as f64 / NS_PER_S / measured_s
    }

    /// The model against the three measurements it is fitted to: every
    /// prediction lands in the stated band, -11% to +25% of measured.
    #[test]
    fn the_model_reproduces_its_measurements_inside_the_band() {
        let alone_8 = predicted_rlog_unit_wall_ns(MEASURED_ROWS, 8, 1);
        assert_eq!(alone_8, 1_827_208_543_350);
        let r = ratio(alone_8, 25.0 * 60.0);
        assert!((1.21..=1.22).contains(&r), "8 vCPU alone: {r}");

        let alone_32 = predicted_rlog_unit_wall_ns(MEASURED_ROWS, 32, 1);
        assert_eq!(alone_32, alone_8, "the 4-core cap binds");
        let r = ratio(alone_32, 24.5 * 60.0);
        assert!((1.24..=1.25).contains(&r), "32 vCPU alone: {r}");

        let four = predicted_rlog_unit_wall_ns(FOUR_UNIT_ROWS, 2, 4);
        assert_eq!(four, 4_797_000_000_000);
        for measured_min in [85.0, 90.0] {
            let r = ratio(four, measured_min * 60.0);
            assert!(
                (0.88..=0.95).contains(&r),
                "four units at {measured_min}: {r}"
            );
        }
    }

    /// The default limit is 0.6 of the 1 h lifetime, and a unit predicted at
    /// it measures at most about 40.4 min if the model is 11% low, the band's
    /// low edge.
    #[test]
    fn the_default_limit_is_six_tenths_of_the_lifetime() {
        let rule = CompactionAdmission::new(8, 4, LIFETIME_NS, DEFAULT_ADMISSION_SAFETY_PERMILLE);
        assert_eq!(rule.limit_ns(), 2_160_000_000_000);
        let worst_min = rule.limit_ns() as f64 / NS_PER_S / 60.0 / 0.89;
        assert!(worst_min < 40.5 && worst_min > 40.3, "{worst_min}");
    }

    fn admitted(decision: AdmissionDecision) -> (AdmissionTicket, usize) {
        match decision {
            AdmissionDecision::Admit { ticket, shares, .. } => (ticket, shares),
            AdmissionDecision::Defer {
                reason,
                estimate_ns,
            } => {
                panic!("deferred: {} at {estimate_ns}", reason.name())
            }
        }
    }

    fn deferred(decision: AdmissionDecision) -> CompactionDeferredReason {
        match decision {
            AdmissionDecision::Defer { reason, .. } => reason,
            AdmissionDecision::Admit { shares, .. } => panic!("admitted on {shares} shares"),
        }
    }

    fn rule() -> Arc<CompactionAdmission> {
        Arc::new(CompactionAdmission::new(
            8,
            4,
            LIFETIME_NS,
            DEFAULT_ADMISSION_SAFETY_PERMILLE,
        ))
    }

    /// Small units start on one share each, today's configuration, until the
    /// shares run out; a fifth is deferred for want of a share and starts once
    /// one ends.
    #[test]
    fn small_units_take_one_share_each() {
        let rule = rule();
        let mut held = Vec::new();
        for _ in 0..4 {
            let (ticket, shares) = admitted(rule.admit(1_000_000));
            assert_eq!(shares, 1);
            held.push(ticket);
        }
        assert_eq!(
            deferred(rule.admit(1_000_000)),
            CompactionDeferredReason::NoFreeShare
        );
        held.pop();
        assert_eq!(rule.running_units(), 3);
        let (_ticket, shares) = admitted(rule.admit(1_000_000));
        assert_eq!(shares, 1);
    }

    /// The measured shard-hour alone is predicted at 61 min on one share
    /// (2 cores) and 30.5 min on two (4 cores): it starts on two.
    #[test]
    fn a_large_unit_takes_the_fewest_shares_that_fit() {
        let rule = rule();
        let (_ticket, shares) = admitted(rule.admit(MEASURED_ROWS));
        assert_eq!(shares, 2);
    }

    /// A unit that fits nowhere starts on every share when nothing runs, and
    /// is deferred, not refused, when something does.
    #[test]
    fn a_unit_over_the_limit_runs_alone_or_waits() {
        let rule = rule();
        let (ticket, shares) = admitted(rule.admit(u64::MAX / 1_000_000));
        assert_eq!(shares, 4);
        drop(ticket);

        let (_small, _) = admitted(rule.admit(1_000_000));
        assert_eq!(
            deferred(rule.admit(FOUR_UNIT_ROWS)),
            CompactionDeferredReason::OverLimit
        );
    }

    /// A running unit that fits alone but would pass the limit with one more
    /// unit beside it (82 us/row shared, 40 min on 4 cores) keeps the next
    /// unit waiting, however small.
    #[test]
    fn a_running_unit_near_the_limit_holds_the_next_one() {
        let rule = rule();
        let (_big, shares) = admitted(rule.admit(FOUR_UNIT_ROWS));
        assert_eq!(shares, 2);
        assert_eq!(
            deferred(rule.admit(1)),
            CompactionDeferredReason::RunningOverLimit
        );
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

    // Issue #4927: an RLOG unit predicted to run past the admission limit
    // beside the units already running waits for a later tick, before the
    // claim and before any read that scales with the bucket.
    let (_admission_ticket, admitted_shares) = match &config.compaction_admission {
        Some(admission) if merges_rlog(bucket) => {
            let rows = inputs.iter().fold(0u64, |sum, input| {
                sum.saturating_add(input.record.sample_count)
            });
            match admission.admit(rows) {
                AdmissionDecision::Admit {
                    ticket,
                    shares,
                    estimate_ns,
                } => {
                    tracing::debug!(
                        signal = ?bucket.signal,
                        shard = bucket.shard,
                        ingest_hour_bucket = bucket.ingest_hour_bucket,
                        rows,
                        shares,
                        predicted_wall_ns = estimate_ns,
                        limit_ns = admission.limit_ns(),
                        "compaction admitted"
                    );
                    (Some(ticket), shares)
                }
                AdmissionDecision::Defer {
                    reason,
                    estimate_ns,
                } => {
                    reason.counter().fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        signal = ?bucket.signal,
                        shard = bucket.shard,
                        ingest_hour_bucket = bucket.ingest_hour_bucket,
                        rows,
                        reason = reason.name(),
                        predicted_wall_ns = estimate_ns,
                        limit_ns = admission.limit_ns(),
                        running_units = admission.running_units(),
                        "compaction deferred to a later tick: its predicted wall time \
                         beside the running units would pass the admission limit \
                         (issue #4927)"
                    );
                    return Ok((ClaimedCompaction::Ran(CompactionOutcome::NotSealed), None));
                }
            }
        }
        _ => (None, 1),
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
    // Issue #4927: the run checks its deadline here, after the plan, and arms
    // the in-merge checks with what is left of it.
    let elapsed_ns = clock.now_ns().saturating_sub(start_ns);
    let deadline = CompactionDeadline::arm(
        config.deadline_clock.clone(),
        config.max_compaction_lifetime_ns.saturating_sub(elapsed_ns),
    );
    let past_deadline = elapsed_ns > config.max_compaction_lifetime_ns;
    let run_config = CompactorConfig {
        claim_guard: guard.clone().or_else(|| config.claim_guard.clone()),
        request_ledger: Some(ledger.clone()),
        compat_run: compat_run.or_else(|| config.compat_run.clone()),
        compaction_deadline: Some(deadline.clone()),
        unit_concurrency: config.unit_concurrency.max(1).div_ceil(admitted_shares),
        merge_resident_ceiling_bytes: config
            .merge_resident_ceiling_bytes
            .map(|ceiling| ceiling.saturating_mul(admitted_shares as u64)),
        ..config.clone()
    };

    // Everything up to here is signal-generic (seal, tombstone, already-done,
    // and input-count gates on the bucket listing). The plan-build step is the
    // only signal-specific part: dispatch it to the codec for this bucket's
    // signal and run the identical shared pipeline (canonical ordering,
    // input_set_hash, publish) around it (ADR-0032).
    let planned = &listing;
    let in_flight = MergeInFlight::start(bucket, ledger)?;
    let outcome = match bucket.signal {
        _ if past_deadline => {
            deadline.record(CompactionDeadlineReason::Plan);
            Ok(CompactionOutcome::Compacted {
                parts: 0,
                publish: PublishOutcome::Abandoned,
            })
        }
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
    if let Some(reason) = deadline.crossed() {
        reason.counter().fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            reason = reason.name(),
            max_compaction_lifetime_ns = config.max_compaction_lifetime_ns,
            "compaction run passed max_compaction_lifetime; abandoned without \
             publishing (issue #4927)"
        );
    }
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
