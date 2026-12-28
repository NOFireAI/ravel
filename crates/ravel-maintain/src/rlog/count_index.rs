//! The count-index builder inside compaction, the erasure rewrite and the
//! force-2 re-encode (docs/adrs/5255-persistent-count-index.md decisions 1, 7
//! and 8).
//!
//! Only a logs output of a merge whose caller asks builds ([`plan_for`],
//! `rlog::CountIndexChoice`): compaction's, the erasure rewrite's over the
//! rows it keeps, and the force-2 re-encode's over its re-encoded output. It
//! builds only in a process whose tokenizer check passed
//! ([`tokenizer_check`]); any other
//! signal, or a failed check, reports [`CountIndexResult::NotBuilt`]. Each
//! sink that writes published L1 parts holds one [`CountIndexWorker`]: a
//! single-level merge one, and each level-2 range worker its own, with an
//! equal share of [`CompactorConfig::count_index_builder_budget_bytes`]
//! ([`workers`]). With [`CompactorConfig::count_index_scatter_build`] on, as
//! `ravel-server --count-index-build` sets it, the scatter route's range
//! workers hold theirs the same way.
//! Level-1 runs hold none. Counts are staged only for the bytes that are PUT,
//! once per published part, through a [`PartStaging`]. A part encoded to be
//! closed (a memory-target close or the trailing part) stages through the
//! RLOG writer's [`BodyTokenSink`] during that encode. A stored-target probe
//! encodes with no sink; a probe whose bytes close the part has them read
//! back ([`stage_object`]), block by block, so the staged counts describe
//! exactly the rows of each block of those bytes. When a part closes its
//! staging is committed, in part-index order, once its staged blocks match
//! SKIP_IDX level 0 of the bytes the part is PUT with in number and in rows
//! per block ([`CountIndexWorker::commit`]). At the end of the output the
//! workers' builders merge, each worker's blocks placed at the ordinal of its
//! first part ([`merge_output`]).
//!
//! Everything the index adds to a compaction is charged to the builder's
//! share: the builder's table, filter and staged counts, the writer's
//! value-cache memo of every encode in flight, each staging's row token
//! buffers, an upper bound on the one block a read-back decodes at a time,
//! and the worker's part of the merge scratch. Each is charged before it is
//! allocated; the reader's decoded directories are not charged, nor is the
//! SKIP_IDX the block check decodes. A charge that does not fit abandons the
//! output's index. No failure of the index fails the compaction: a share too
//! small to start reports `NotBuilt`, and every later fault abandons the
//! index.
//!
//! Nothing here encodes or PUTs an index object or sets a record field.
//! Compaction's part build returns the result on every route, with each
//! committed part's block count from its block check, to its caller
//! ([`crate::codec::BuiltOutput::count_index`]), as the erasure rewrite's
//! logs build does ([`crate::erasure_rewrite::RewriteBuild::count_index`])
//! and the force-2 re-encode's logs merge does inside
//! `rewrite::reencode_and_publish`, and the publish step encodes, PUTs and names it ([`crate::publish`]),
//! reporting the outcome here ([`CountIndexReport::take_publications`]).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use ravel_codec::bloom::VALUE_MEMO_BYTES;
use ravel_codec::count_index::{
    AbandonCause, CountIndexBuilder, CountIndexError, CountIndexOutput, CountIndexStats,
    StagedPart, WorkerResult, merge_scratch_bytes, merge_workers,
};
use ravel_codec::tokenizer::{TOKENIZER_ID, tokenizer_id_matches_runtime};
use ravel_logseg::bloom::TokenSink;
use ravel_logseg::columns::ColumnSelection;
use ravel_logseg::encoding::Enc;
use ravel_logseg::page_dir::PageLoc;
use ravel_logseg::reader::MAX_BLOCKS;
use ravel_logseg::record::{COL_BODY, COL_STREAM_REF, COL_TS, FIRST_DYNAMIC_COL};
use ravel_logseg::rlog_codec::MAX_DICT_ENTRIES;
use ravel_logseg::skip_index::SkipIndex;
use ravel_logseg::tokenizer::for_each_token_bytes;
use ravel_logseg::{
    BodyTokenSink, LogSegError, Predicate, RlogConfig, RlogReader, SegmentDirectories,
};
use ravel_types::Signal;

use crate::CompactorConfig;

/// [`CountIndexResult::NotBuilt`] reason: the scatter route wrote the output
/// with [`CompactorConfig::count_index_scatter_build`] off, so it started no
/// builder.
pub const NOT_BUILT_SCATTER: &str = "scatter";
/// [`CountIndexResult::NotBuilt`] reason: the output is not of the logs
/// signal (decision 1).
pub const NOT_BUILT_SIGNAL: &str = "signal_not_logs";
/// [`CountIndexResult::NotBuilt`] reason: a builder's share of the budget is
/// under the builder's minimum, or cannot hold its part of the merge scratch.
pub const NOT_BUILT_SHARE_TOO_SMALL: &str = "share_too_small";
/// [`CountIndexResult::NotBuilt`] reason: this process's tokenizer tables
/// digest differs from [`TOKENIZER_ID`], so it starts no builder (decision 2).
pub const NOT_BUILT_TOKENIZER: &str = "tokenizer";

/// [`CountIndexPublication::NotPublished`] reason: `sys/compat` answers 0
/// for `didx` (ADR-5255 decision 6): the index is not activated.
pub const NOT_PUBLISHED_DIDX_INACTIVE: &str = "didx_inactive";
/// [`CountIndexPublication::NotPublished`] reason: the `didx` write policy
/// refused (a stale view, an absent record, an active version this build
/// does not write).
pub const NOT_PUBLISHED_DIDX_REFUSED: &str = "didx_refused";
/// [`CountIndexPublication::NotPublished`] reason: no compat policy is
/// installed, so nothing activates `didx`.
pub const NOT_PUBLISHED_NO_POLICY: &str = "no_policy";
/// [`CountIndexPublication::NotPublished`] reason: the record ceiling the run
/// started with is below the version a record naming an index needs:
/// `compaction-record` below 3 for compaction and the force-2 re-encode,
/// `rewrite-record` below 2 for the erasure rewrite.
pub const NOT_PUBLISHED_RECORD_CEILING: &str = "record_ceiling";
/// [`CountIndexPublication::NotPublished`] reason: the index PUT failed with
/// an error other than `AlreadyExists`.
pub const NOT_PUBLISHED_PUT_FAILED: &str = "put_failed";
/// [`CountIndexPublication::NotPublished`] reason: the committed parts' block
/// counts do not pair, in number or part order, with the parts the record
/// names.
pub const NOT_PUBLISHED_OBJECTS_MISMATCH: &str = "objects_mismatch";
/// [`CountIndexPublication::NotPublished`] reason: the encoder refused the
/// output, or no `cidx/` key could be derived for it.
pub const NOT_PUBLISHED_ENCODE_FAILED: &str = "encode_failed";
/// [`CountIndexPublication::NotPublished`] reason: the index was PUT, and
/// the `max_compaction_lifetime` deadline passed before the record PUT, so
/// the run abandoned. The index is left to the unreferenced sweep.
pub const NOT_PUBLISHED_DEADLINE: &str = "deadline";
/// [`CountIndexPublication::NotConfirmed`] reason: the HEAD after the record
/// failed with an error other than not-found.
pub const NOT_CONFIRMED_HEAD_FAILED: &str = "head_failed";
/// [`CountIndexPublication::NotConfirmed`] reason: the HEAD after the record
/// found the index absent and its re-PUT failed or was refused.
pub const NOT_CONFIRMED_REPUT_FAILED: &str = "reput_failed";

/// What one compaction output's count index came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CountIndexResult {
    /// The builders ran over every published part. `abandoned` is set on an
    /// output whose index was abandoned, which then holds no terms; an
    /// abandoned builder stages no later part, so its `total_blocks` may count
    /// only the blocks committed before.
    Built(CountIndexOutput),
    /// The output got no index and its parts carry no counts: `reason` is
    /// [`NOT_BUILT_SCATTER`], [`NOT_BUILT_SIGNAL`],
    /// [`NOT_BUILT_SHARE_TOO_SMALL`] or [`NOT_BUILT_TOKENIZER`].
    NotBuilt { reason: &'static str },
}

/// An output's built count index with what its publication pairs it with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputCountIndex {
    pub output: CountIndexOutput,
    /// Each committed part's index and block count, ascending by part index.
    /// While `output` is not abandoned every count is the one SKIP_IDX level
    /// 0 of the bytes the part was PUT with lists.
    pub part_blocks: Vec<(u32, u64)>,
}

/// What the publish step did with one output's count index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CountIndexPublication {
    /// This run's record names the index at `key`, of `size` bytes, and the
    /// object was present: written by this run's PUT, or, when that PUT
    /// answered that the key exists, found by the HEAD after the record.
    /// `reput`: that HEAD found it absent and a re-PUT wrote it. A re-PUT
    /// answering that the key exists again leaves `reput` false.
    Published { key: String, size: u64, reput: bool },
    /// This run's record names the index at `key`, of `size` bytes, and its
    /// presence was not confirmed: the index PUT answered that the key
    /// exists, and the check after the record failed for `reason`
    /// ([`NOT_CONFIRMED_HEAD_FAILED`] or [`NOT_CONFIRMED_REPUT_FAILED`]). An
    /// absent index reads `missing` and scans.
    NotConfirmed {
        key: String,
        size: u64,
        reason: &'static str,
    },
    /// Another run's record won: `own_key` is the index this run PUT, if any,
    /// left to the unreferenced sweep when no record names it; `winner` is
    /// the index the winner's record names and whether its HEAD found it.
    LostRace {
        own_key: Option<String>,
        winner: Option<(String, bool)>,
    },
    /// The record names no index of this run, for `reason`: a `NOT_PUBLISHED_*`
    /// constant, or an [`AbandonCause::reason`].
    NotPublished { reason: &'static str },
}

/// Where compaction, the erasure rewrite and the force-2 re-encode leave each
/// output's [`CountIndexResult`] and its publication, and count abandoned
/// indexes, for tests and the census (#5263). Installed through
/// [`CompactorConfig::count_index_report`]; clones share one report.
#[derive(Clone, Debug, Default)]
pub struct CountIndexReport {
    inner: Arc<ReportInner>,
}

#[derive(Debug, Default)]
struct ReportInner {
    abandoned: AtomicU64,
    stagings: AtomicU64,
    published_encodes: AtomicU64,
    outputs: Mutex<Vec<CountIndexResult>>,
    publications: Mutex<Vec<CountIndexPublication>>,
    #[cfg(feature = "stage-timing")]
    read_back_cpu: Mutex<ReadBackCpu>,
    #[cfg(test)]
    part_probes: Mutex<Vec<PartProbes>>,
    /// Hands each read-back a corrupted copy of the probe's bytes; the bytes
    /// PUT are the probe's own.
    #[cfg(test)]
    corrupt_read_back: std::sync::atomic::AtomicBool,
    /// Each probe-closed part's writer oracle, once enabled.
    #[cfg(test)]
    oracle: Mutex<Option<Vec<PartOracle>>>,
    /// Each read-back that decoded without error, in close order.
    #[cfg(test)]
    read_backs: Mutex<Vec<ReadBackOutcome>>,
    /// The run tracker's live probe term as each read-back started.
    #[cfg(test)]
    probe_terms: Mutex<Vec<u64>>,
    /// Makes the tokenizer check answer false.
    #[cfg(test)]
    tokenizer_mismatch: std::sync::atomic::AtomicBool,
    /// The geometry fault, if any, each staging opened next is staged with,
    /// in order.
    #[cfg(test)]
    geometry_faults: Mutex<std::collections::VecDeque<Option<GeometryFault>>>,
    /// Each block check a commit ran, in commit order.
    #[cfg(test)]
    geometry_checks: Mutex<Vec<GeometryCheckSeen>>,
    /// Replaces the builder budget the publish step charges the encode to.
    #[cfg(test)]
    encode_budget_override: Mutex<Option<u64>>,
    /// The bytes held beside the output and the encode's working bytes, as
    /// the last encode check charged them.
    #[cfg(test)]
    encode_charge: Mutex<Option<(u64, u64)>>,
    /// The bytes held beside the output and the sizing pass's working bytes,
    /// as the last sizing check charged them.
    #[cfg(test)]
    sizing_charge: Mutex<Option<(u64, u64)>>,
    /// Sizing passes run.
    #[cfg(test)]
    sizing_passes: AtomicU64,
    /// A clock the next encode check sets, and the time it sets it to.
    #[cfg(test)]
    clock_at_encode_charge: Mutex<Option<(crate::clock::FixedClock, i64)>>,
}

/// What the read-backs of probe-closed parts cost, summed over every worker
/// of the outputs a report covers, in each read-back thread's own CPU time.
#[cfg(feature = "stage-timing")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadBackCpu {
    /// Published parts a stored-target probe closed on a sink that builds an
    /// index, read back or not: one whose builder had abandoned the index is
    /// counted and not read back.
    pub probe_closed_parts: u64,
    /// Opening each part, reserving and decoding its blocks.
    pub read_back_ns: u64,
    /// Tokenizing the decoded bodies and staging each row's tokens in the
    /// builder. The two alternate row by row, and a clock read per row would
    /// cost a visible part of what it measures, so they are one figure.
    pub tokenize_ns: u64,
}

impl CountIndexReport {
    pub fn new() -> Self {
        Self::default()
    }

    /// `count_index_abandoned`: outputs whose index was abandoned.
    pub fn count_index_abandoned(&self) -> u64 {
        self.inner.abandoned.load(Ordering::Relaxed)
    }

    /// `count_index_stagings`: stagings opened by every builder, one per
    /// published part while the index is not abandoned. A staging is opened
    /// for the bytes a part is PUT with, never for a stored-target probe that
    /// leaves the part open.
    pub fn count_index_stagings(&self) -> u64 {
        self.inner.stagings.load(Ordering::Relaxed)
    }

    /// `count_index_published_encodes`: RLOG encodes run for published parts
    /// by a sink that builds an index, stored-target probes included. A part
    /// closed by a probe reuses the probe's bytes and is not encoded again.
    pub fn count_index_published_encodes(&self) -> u64 {
        self.inner.published_encodes.load(Ordering::Relaxed)
    }

    /// The CPU of every read-back so far, and the probe-closed parts.
    #[cfg(feature = "stage-timing")]
    pub fn read_back_cpu(&self) -> ReadBackCpu {
        *lock(&self.inner.read_back_cpu)
    }

    pub(crate) fn note_published_encode(&self) {
        self.inner.published_encodes.fetch_add(1, Ordering::Relaxed);
    }

    /// Each published part's stored-target probes, in close order.
    #[cfg(test)]
    pub(crate) fn part_probes(&self) -> Vec<PartProbes> {
        lock(&self.inner.part_probes).clone()
    }

    #[cfg(test)]
    pub(crate) fn note_part_probes(&self, part: PartProbes) {
        lock(&self.inner.part_probes).push(part);
    }

    #[cfg(test)]
    pub(crate) fn corrupt_read_backs(&self) {
        self.inner.corrupt_read_back.store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn corrupts_read_back(&self) -> bool {
        self.inner.corrupt_read_back.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn enable_oracle(&self) {
        *lock(&self.inner.oracle) = Some(Vec::new());
    }

    #[cfg(test)]
    pub(crate) fn oracle_enabled(&self) -> bool {
        lock(&self.inner.oracle).is_some()
    }

    #[cfg(test)]
    pub(crate) fn note_oracle(&self, part: PartOracle) {
        if let Some(parts) = lock(&self.inner.oracle).as_mut() {
            parts.push(part);
        }
    }

    #[cfg(test)]
    pub(crate) fn oracle(&self) -> Vec<PartOracle> {
        lock(&self.inner.oracle).clone().unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn note_read_back(&self, outcome: ReadBackOutcome) {
        lock(&self.inner.read_backs).push(outcome);
    }

    #[cfg(test)]
    pub(crate) fn read_backs(&self) -> Vec<ReadBackOutcome> {
        lock(&self.inner.read_backs).clone()
    }

    #[cfg(test)]
    pub(crate) fn probe_terms(&self) -> Vec<u64> {
        lock(&self.inner.probe_terms).clone()
    }

    #[cfg(test)]
    pub(crate) fn fail_tokenizer_check(&self) {
        self.inner.tokenizer_mismatch.store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn fails_tokenizer_check(&self) -> bool {
        self.inner.tokenizer_mismatch.load(Ordering::Relaxed)
    }

    /// Stages the next stagings opened with `faults`, one each, in order;
    /// `None` stages one as its bytes are.
    #[cfg(test)]
    pub(crate) fn fault_geometry(&self, faults: impl IntoIterator<Item = Option<GeometryFault>>) {
        lock(&self.inner.geometry_faults).extend(faults);
    }

    /// Makes the publish step charge the encode to a builder budget of
    /// `bytes`, from which it still takes the bytes held beside the output.
    /// The build itself keeps the configured budget.
    #[cfg(test)]
    pub(crate) fn override_encode_budget(&self, bytes: u64) {
        *lock(&self.inner.encode_budget_override) = Some(bytes);
    }

    #[cfg(test)]
    pub(crate) fn encode_budget_override(&self) -> Option<u64> {
        *lock(&self.inner.encode_budget_override)
    }

    #[cfg(test)]
    pub(crate) fn note_encode_charge(&self, held: u64, needed: u64) {
        *lock(&self.inner.encode_charge) = Some((held, needed));
        if let Some((clock, now_ns)) = lock(&self.inner.clock_at_encode_charge).take() {
            clock.set(now_ns);
        }
    }

    /// Makes the next encode check set `clock` to `now_ns` once it has
    /// charged the encode.
    #[cfg(test)]
    pub(crate) fn set_clock_at_encode_charge(&self, clock: crate::clock::FixedClock, now_ns: i64) {
        *lock(&self.inner.clock_at_encode_charge) = Some((clock, now_ns));
    }

    #[cfg(test)]
    pub(crate) fn note_sizing_charge(&self, held: u64, sizing: u64) {
        *lock(&self.inner.sizing_charge) = Some((held, sizing));
    }

    /// The last sizing check's held and sizing bytes.
    #[cfg(test)]
    pub(crate) fn sizing_charge(&self) -> Option<(u64, u64)> {
        *lock(&self.inner.sizing_charge)
    }

    #[cfg(test)]
    pub(crate) fn note_sizing_pass(&self) {
        self.inner.sizing_passes.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn sizing_passes(&self) -> u64 {
        self.inner.sizing_passes.load(Ordering::Relaxed)
    }

    /// The last encode check's held and needed bytes.
    #[cfg(test)]
    pub(crate) fn encode_charge(&self) -> Option<(u64, u64)> {
        *lock(&self.inner.encode_charge)
    }

    #[cfg(test)]
    pub(crate) fn geometry_checks(&self) -> Vec<GeometryCheckSeen> {
        lock(&self.inner.geometry_checks).clone()
    }

    /// Every output's result recorded so far, oldest first, leaving none.
    pub fn take_outputs(&self) -> Vec<CountIndexResult> {
        std::mem::take(&mut *lock(&self.inner.outputs))
    }

    /// Every output's publication recorded so far, oldest first, leaving
    /// none.
    pub fn take_publications(&self) -> Vec<CountIndexPublication> {
        std::mem::take(&mut *lock(&self.inner.publications))
    }

    /// How many results and publications the report holds, for
    /// [`Self::last_since`].
    pub(crate) fn mark(&self) -> (usize, usize) {
        (
            lock(&self.inner.outputs).len(),
            lock(&self.inner.publications).len(),
        )
    }

    /// The newest result and publication recorded after `mark` was taken,
    /// each `None` when there is none, leaving both on the report.
    pub(crate) fn last_since(
        &self,
        mark: (usize, usize),
    ) -> (Option<CountIndexResult>, Option<CountIndexPublication>) {
        (
            lock(&self.inner.outputs)
                .iter()
                .skip(mark.0)
                .last()
                .cloned(),
            lock(&self.inner.publications)
                .iter()
                .skip(mark.1)
                .last()
                .cloned(),
        )
    }

    /// Records `publication`; an index abandoned at the encode counts in
    /// [`Self::count_index_abandoned`].
    pub(crate) fn note_publication(&self, publication: CountIndexPublication) {
        if publication
            == (CountIndexPublication::NotPublished {
                reason: AbandonCause::EncodeBudget.reason(),
            })
        {
            self.inner.abandoned.fetch_add(1, Ordering::Relaxed);
        }
        lock(&self.inner.publications).push(publication);
    }

    pub(crate) fn record(&self, result: CountIndexResult) {
        if let CountIndexResult::Built(out) = &result
            && out.abandoned.is_some()
        {
            self.inner.abandoned.fetch_add(1, Ordering::Relaxed);
        }
        lock(&self.inner.outputs).push(result);
    }
}

/// One published part's stored-target probes: how many ran on it, and
/// whether the last of them closed it (its bytes are the part's).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartProbes {
    pub(crate) part_index: u32,
    pub(crate) probes: u64,
    pub(crate) probe_closed: bool,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether a merge output builds a count index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexPlan {
    /// `count_index_build` is off, or the caller asked for no index: no
    /// builder runs and nothing is reported.
    Off,
    Build,
    /// The build is on and this output gets none, for the reason given.
    NotBuilt(&'static str),
}

/// The plan for an output of `signal` whose merge asks for an index
/// (compaction's, the erasure rewrite's or the force-2 re-encode's): only
/// logs outputs build (decision 1), only with `count_index_build` on, and only in a process
/// whose tokenizer check passed (decision 2). `tokenizer_ok` is that check,
/// [`tokenizer_check`] outside tests, asked only for a logs output with the
/// build on.
pub(crate) fn plan_for(
    config: &CompactorConfig,
    signal: Signal,
    tokenizer_ok: impl FnOnce() -> bool,
) -> IndexPlan {
    if !config.count_index_build {
        IndexPlan::Off
    } else if signal != Signal::Logs {
        IndexPlan::NotBuilt(NOT_BUILT_SIGNAL)
    } else if !tokenizer_ok() {
        IndexPlan::NotBuilt(NOT_BUILT_TOKENIZER)
    } else {
        IndexPlan::Build
    }
}

/// The tokenizer check (decision 2): whether this build's tokenizer tables
/// digest equals [`TOKENIZER_ID`]'s. The digest is computed once per process,
/// by whichever caller asks first (this planner or the count-index reader). A
/// test fails it through the installed report.
pub(crate) fn tokenizer_check(config: &CompactorConfig) -> bool {
    #[cfg(test)]
    if config
        .count_index_report
        .as_ref()
        .is_some_and(CountIndexReport::fails_tokenizer_check)
    {
        return false;
    }
    #[cfg(not(test))]
    let _ = config;
    tokenizer_id_matches_runtime()
}

/// The `count` workers an output's `plan` starts with, each with an equal
/// share of `budget` and counting its stagings into `report`, and the result
/// to report for an output that starts none while the build is on.
pub(crate) fn start(
    plan: IndexPlan,
    budget: u64,
    count: usize,
    report: Option<&CountIndexReport>,
) -> (Vec<CountIndexWorker>, Option<CountIndexResult>) {
    let not_built = |reason| Some(CountIndexResult::NotBuilt { reason });
    match plan {
        IndexPlan::Off => (Vec::new(), None),
        IndexPlan::NotBuilt(reason) => (Vec::new(), not_built(reason)),
        IndexPlan::Build => match workers(budget, count) {
            Ok(ws) => (
                ws.into_iter()
                    .map(|mut w| {
                        w.report = report.cloned();
                        w
                    })
                    .collect(),
                None,
            ),
            Err(reason) => (Vec::new(), not_built(reason)),
        },
    }
}

/// The output's result: `not_built` when [`start`] gave one, else the merge
/// of `done` over the `published` part indexes, else `None` (the build is
/// off). Beside it, every part the workers committed with its checked block
/// count, ascending by part index; empty unless the result is built.
pub(crate) fn finish_output(
    not_built: Option<CountIndexResult>,
    done: Vec<WorkerDone>,
    published: &[u32],
) -> (Option<CountIndexResult>, Vec<(u32, u64)>) {
    if not_built.is_some() {
        return (not_built, Vec::new());
    }
    if done.is_empty() {
        return (None, Vec::new());
    }
    let mut part_blocks: Vec<(u32, u64)> =
        done.iter().flat_map(|d| d.parts.iter().copied()).collect();
    part_blocks.sort_unstable();
    (
        Some(CountIndexResult::Built(merge_output(done, published))),
        part_blocks,
    )
}

/// `count` workers for one output, each with an equal share of `budget`, or
/// the [`CountIndexResult::NotBuilt`] reason when a share is too small.
pub(crate) fn workers(
    budget: u64,
    count: usize,
) -> std::result::Result<Vec<CountIndexWorker>, &'static str> {
    let count = count.max(1);
    let share = budget / count as u64;
    (0..count)
        .map(|_| CountIndexWorker::new(share, count))
        .collect()
}

struct WorkerState {
    builder: CountIndexBuilder,
    /// Each committed part's index and block count, in commit order.
    parts: Vec<(u32, u64)>,
    /// This worker's part of the merge scratch, reserved until the merge.
    scratch: u64,
}

/// One sink's builder: a single-level merge's, or one level-2 range
/// worker's.
pub(crate) struct CountIndexWorker {
    state: Arc<Mutex<WorkerState>>,
    /// Where each staging opened is counted.
    report: Option<CountIndexReport>,
}

/// An encode's staging, shared with the encode task while it runs.
pub(crate) type StagingSlot = Arc<Mutex<PartStaging>>;

impl CountIndexWorker {
    /// One of `workers` builders of an output, holding at most
    /// `share_bytes`. Its part of the merge scratch,
    /// `merge_scratch_bytes(workers)` split evenly, is reserved from the
    /// share at once. A share under the builder's minimum, or one that
    /// cannot hold that reservation, is [`NOT_BUILT_SHARE_TOO_SMALL`].
    pub(crate) fn new(share_bytes: u64, workers: usize) -> std::result::Result<Self, &'static str> {
        let mut builder = CountIndexBuilder::new(share_bytes, TOKENIZER_ID)
            .map_err(|_| NOT_BUILT_SHARE_TOO_SMALL)?;
        let workers = workers.max(1) as u64;
        let scratch = merge_scratch_bytes(workers as usize).div_ceil(workers);
        builder
            .reserve_external(scratch)
            .map_err(|_| NOT_BUILT_SHARE_TOO_SMALL)?;
        Ok(CountIndexWorker {
            state: Arc::new(Mutex::new(WorkerState {
                builder,
                parts: Vec::new(),
                scratch,
            })),
            report: None,
        })
    }

    /// A staging for the encode that closes a part, with the writer's value
    /// memo for that encode reserved; `None` once the builder has abandoned
    /// the index, or when that reservation abandons it, and the encode then
    /// runs with no sink.
    pub(crate) fn stage(&self) -> Option<StagingSlot> {
        self.open_staging(VALUE_MEMO_BYTES)
    }

    /// A staging for a part closed by a stored-target probe, filled from the
    /// probe's bytes by [`stage_object`]. No writer memo is reserved: no
    /// encode runs with it.
    pub(crate) fn stage_read_back(&self) -> Option<StagingSlot> {
        #[cfg(feature = "stage-timing")]
        if let Some(report) = &self.report {
            lock(&report.inner.read_back_cpu).probe_closed_parts += 1;
        }
        self.open_staging(0)
    }

    fn open_staging(&self, memo: u64) -> Option<StagingSlot> {
        let mut state = lock(&self.state);
        state.builder.reserve_external(memo).ok()?;
        let staged = state.builder.stage_part();
        drop(state);
        if let Some(report) = &self.report {
            report.inner.stagings.fetch_add(1, Ordering::Relaxed);
        }
        #[cfg(test)]
        let fault = self
            .report
            .as_ref()
            .and_then(|r| lock(&r.inner.geometry_faults).pop_front().flatten())
            .map(FaultState::new);
        Some(Arc::new(Mutex::new(PartStaging {
            worker: Arc::clone(&self.state),
            staged: Some(staged),
            row: Vec::new(),
            ends: Vec::new(),
            in_row: false,
            memo_charged: memo,
            buffers_charged: 0,
            buffers_refused: false,
            error: None,
            #[cfg(feature = "stage-timing")]
            report: self.report.clone(),
            #[cfg(test)]
            fault,
        })))
    }

    /// Commits the staging of the encode whose bytes are PUT as part
    /// `part_index`; its encode must have ended, and `object` is the part's
    /// bytes. A staging still held, or one the builder refused, abandons the
    /// index ([`AbandonCause::BuilderError`]). So does a staging whose blocks
    /// differ from the blocks SKIP_IDX level 0 of `object` lists, in number or
    /// in rows per block ([`AbandonCause::BlockGeometry`]): that check decodes
    /// the footer and SKIP_IDX of `object`, once per committed part. The
    /// compaction goes on either way.
    pub(crate) fn commit(&self, slot: StagingSlot, part_index: u32, object: &[u8]) {
        let Ok(staging) = Arc::try_unwrap(slot) else {
            self.abandon(AbandonCause::BuilderError);
            return;
        };
        let mut staging = staging.into_inner().unwrap_or_else(PoisonError::into_inner);
        let error = staging.error.take();
        let staged = staging.staged.take();
        staging.release_charges();
        drop(staging);
        // Checked outside the worker's lock, and only for a staging that kept
        // its blocks: one with a block open is abandoned below, and one whose
        // builder abandoned commits nothing.
        let checked = match &staged {
            Some(s)
                if error.is_none()
                    && !s.is_abandoned()
                    && !s.has_open_block()
                    && !lock(&self.state).builder.is_abandoned() =>
            {
                Some(self.checked_blocks(s, part_index, object))
            }
            _ => None,
        };
        let mut state = lock(&self.state);
        let Some(staged) = staged else {
            state.builder.abandon_with(AbandonCause::BuilderError);
            return;
        };
        if error.is_some() {
            let _ = state.builder.discard_staged(staged);
            state.builder.abandon_with(AbandonCause::BuilderError);
            return;
        }
        if checked == Some(None) {
            let _ = state.builder.discard_staged(staged);
            state.builder.abandon_with(AbandonCause::BlockGeometry);
            return;
        }
        // The block count the publish step lists the part with is SKIP_IDX
        // level 0's, from the check; an unchecked staging's index is
        // abandoned and never encoded.
        let blocks = checked.flatten().unwrap_or_else(|| staged.blocks());
        match state.builder.commit_staged(staged) {
            Ok(()) | Err(CountIndexError::Abandoned(_)) => {}
            Err(_) => state.builder.abandon_with(AbandonCause::BuilderError),
        }
        state.parts.push((part_index, blocks));
    }

    /// The number of blocks SKIP_IDX level 0 of `object` lists, when
    /// `staged`'s closed blocks are those blocks in number and in rows per
    /// block; `None` when they differ. Bytes whose SKIP_IDX does not decode
    /// do not match.
    fn checked_blocks(&self, staged: &StagedPart, part_index: u32, object: &[u8]) -> Option<u64> {
        let put = put_skip_index(object);
        let ok = put.as_ref().ok().and_then(|skip| {
            staged
                .closed_block_rows()
                .eq(skip.l0.iter().map(|e| Some(e.record_count)))
                .then_some(skip.l0.len() as u64)
        });
        #[cfg(test)]
        if let Some(report) = &self.report {
            lock(&report.inner.geometry_checks).push(GeometryCheckSeen {
                part_index,
                staged: staged
                    .closed_block_rows()
                    .map(|r| r.unwrap_or(u32::MAX))
                    .collect(),
                put: put.map_or_else(
                    |_| Vec::new(),
                    |skip| skip.l0.iter().map(|e| e.record_count).collect(),
                ),
            });
        }
        #[cfg(not(test))]
        let _ = part_index;
        ok
    }

    fn abandon(&self, cause: AbandonCause) {
        lock(&self.state).builder.abandon_with(cause);
    }

    /// Ends the worker once every staging is committed or dropped, releasing
    /// its merge-scratch reservation for the merge to spend. A staging that
    /// outlived its sink abandons the index.
    pub(crate) fn finish(self) -> WorkerDone {
        match Arc::try_unwrap(self.state) {
            Ok(state) => {
                let mut state = state.into_inner().unwrap_or_else(PoisonError::into_inner);
                state.builder.release_external(state.scratch);
                let blocks = state.parts.iter().map(|p| p.1).sum();
                WorkerDone {
                    worker: state.builder.finish_worker().ok(),
                    parts: state.parts,
                    blocks,
                }
            }
            Err(shared) => {
                let state = lock(&shared);
                WorkerDone {
                    worker: None,
                    parts: state.parts.clone(),
                    blocks: state.parts.iter().map(|p| p.1).sum(),
                }
            }
        }
    }
}

/// The SKIP_IDX of `object`, an encoded RLOG part, whose level 0 lists each
/// block's rows: the footer and SKIP_IDX are decoded, nothing else.
pub(super) fn put_skip_index(object: &[u8]) -> std::result::Result<SkipIndex, LogSegError> {
    let footer = ravel_logseg::footer::open(object)?;
    let desc = footer
        .section(ravel_logseg::footer::kind::SKIP_IDX)
        .ok_or_else(|| LogSegError::Corrupted("count-index block check: no SKIP_IDX".into()))?;
    let raw = ravel_logseg::reader::read_section(object, desc, &RlogConfig::default())?;
    SkipIndex::decode(&raw, MAX_BLOCKS)
}

/// A finished worker and the parts it committed. `worker` is `None` for a
/// worker that could not be ended, which abandons the output.
pub(crate) struct WorkerDone {
    worker: Option<WorkerResult>,
    parts: Vec<(u32, u64)>,
    blocks: u64,
}

/// An abandoned output with no workers to report on.
pub(crate) fn abandoned_output(cause: AbandonCause, total_blocks: u64) -> CountIndexOutput {
    CountIndexOutput {
        total_blocks,
        terms: Vec::new(),
        stats: CountIndexStats {
            tokenizer: TOKENIZER_ID,
            share_bytes: 0,
            evictions: 0,
            room_refusals: 0,
            filter_refusals: 0,
            peak_accounted_bytes: 0,
            merge_peak_bytes: 0,
            merge_dropped: 0,
            passing_terms: 0,
        },
        abandoned: Some(cause),
    }
}

/// Why `done` cannot be placed in OBJECTS order: each worker must have
/// committed its parts in ascending part index, as one run of the published
/// parts that no other worker's part interrupts, and together the workers
/// must have committed exactly the `published` parts.
fn placement_fault(done: &[WorkerDone], published: &[u32]) -> Option<AbandonCause> {
    if done
        .iter()
        .any(|d| d.parts.windows(2).any(|w| w[0].0 >= w[1].0))
    {
        return Some(AbandonCause::CommitOrder);
    }
    let mut all: Vec<(u32, usize)> = done
        .iter()
        .enumerate()
        .flat_map(|(w, d)| d.parts.iter().map(move |p| (p.0, w)))
        .collect();
    all.sort_unstable();
    let mut want = published.to_vec();
    want.sort_unstable();
    if !all.iter().map(|p| p.0).eq(want.iter().copied()) {
        return Some(AbandonCause::CommitMismatch);
    }
    // Each worker's parts are contiguous in part order: its worker id appears
    // in one run.
    let mut seen = vec![false; done.len()];
    let mut prev = None;
    for &(_, w) in &all {
        if prev != Some(w) {
            if seen.get(w).copied().unwrap_or(true) {
                return Some(AbandonCause::CommitOrder);
            }
            if let Some(s) = seen.get_mut(w) {
                *s = true;
            }
            prev = Some(w);
        }
    }
    None
}

/// Merges the workers of one output whose published parts are `published`
/// (their part indexes, any order). Each worker's first block goes at the sum
/// of the blocks of every part before its first part, which is where OBJECTS
/// lists it; a worker that committed nothing goes at 0. Parts committed out
/// of order or not as published ([`placement_fault`]), a worker that could
/// not be ended, and a merge the codec refuses all abandon the output rather
/// than fail the compaction.
pub(crate) fn merge_output(done: Vec<WorkerDone>, published: &[u32]) -> CountIndexOutput {
    let total_blocks: u64 = done.iter().map(|d| d.blocks).sum();
    let abandoned_already = done
        .iter()
        .any(|d| d.worker.as_ref().is_some_and(WorkerResult::is_abandoned));
    let fault = if done.iter().any(|d| d.worker.is_none()) {
        Some(AbandonCause::BuilderError)
    } else if abandoned_already {
        None
    } else {
        placement_fault(&done, published)
    };
    let mut workers = Vec::with_capacity(done.len());
    let mut ordinals = Vec::with_capacity(done.len());
    if fault.is_some() || abandoned_already {
        // The output is abandoned: any ordinals that tile the blocks do.
        let mut next = 0;
        for d in done {
            let Some(mut w) = d.worker else {
                return abandoned_output(fault.unwrap_or(AbandonCause::BuilderError), total_blocks);
            };
            if let Some(cause) = fault {
                w.abandon_with(cause);
            }
            ordinals.push(next);
            next += w.blocks();
            workers.push(w);
        }
    } else {
        let mut all: Vec<(u32, u64)> = done.iter().flat_map(|d| d.parts.iter().copied()).collect();
        all.sort_unstable();
        for d in done {
            let ordinal = d.parts.iter().map(|p| p.0).min().map_or(0, |first| {
                all.iter()
                    .take_while(|p| p.0 < first)
                    .map(|p| p.1)
                    .sum::<u64>()
            });
            let Some(w) = d.worker else {
                return abandoned_output(AbandonCause::BuilderError, total_blocks);
            };
            ordinals.push(ordinal);
            workers.push(w);
        }
    }
    let scratch = merge_scratch_bytes(workers.len());
    merge_workers(workers, &ordinals, scratch)
        .unwrap_or_else(|_| abandoned_output(AbandonCause::BuilderError, total_blocks))
}

/// Stages the per-block body-token counts of `object`, an encoded RLOG part,
/// into `slot`: for each block in order, each row's body tokens, as the
/// writer's [`BodyTokenSink`] hands them over ([`read_back_into`]). Each
/// block's decode is reserved in the builder before it runs; a block the
/// share cannot hold abandons the index with
/// [`AbandonCause::StagingOverflow`] and is not decoded. A part that cannot be
/// read back leaves the staging empty, so its commit abandons the index, and
/// the error is returned for the caller to log.
pub(crate) fn stage_object(
    slot: &StagingSlot,
    object: &[u8],
) -> std::result::Result<ReadBackOutcome, LogSegError> {
    let mut staging = lock(slot);
    let mut charge = WorkerCharge(Arc::clone(&staging.worker));
    let mut clock = ReadBackClock::start();
    let read = read_back_into(object, &mut *staging, &mut charge, &mut clock);
    clock.lap_read_back();
    #[cfg(feature = "stage-timing")]
    if let Some(report) = &staging.report {
        clock.add_to(report);
    }
    if read.is_err() {
        staging.discard();
    }
    read
}

/// Splits one read-back's thread CPU between decoding and tokenizing, a lap
/// at a time. Without `stage-timing` it holds nothing and reads no clock.
struct ReadBackClock {
    #[cfg(feature = "stage-timing")]
    last_ns: u64,
    #[cfg(feature = "stage-timing")]
    read_back_ns: u64,
    #[cfg(feature = "stage-timing")]
    tokenize_ns: u64,
}

impl ReadBackClock {
    fn start() -> Self {
        ReadBackClock {
            #[cfg(feature = "stage-timing")]
            last_ns: ravel_logseg::stage_cpu::thread_cpu_ns(),
            #[cfg(feature = "stage-timing")]
            read_back_ns: 0,
            #[cfg(feature = "stage-timing")]
            tokenize_ns: 0,
        }
    }

    #[cfg(feature = "stage-timing")]
    fn lap(&mut self) -> u64 {
        let now = ravel_logseg::stage_cpu::thread_cpu_ns();
        now.saturating_sub(std::mem::replace(&mut self.last_ns, now))
    }

    /// Ends a lap spent reading the part back.
    fn lap_read_back(&mut self) {
        #[cfg(feature = "stage-timing")]
        {
            self.read_back_ns += self.lap();
        }
    }

    /// Ends a lap spent tokenizing a block's bodies and staging their counts.
    fn lap_tokenize(&mut self) {
        #[cfg(feature = "stage-timing")]
        {
            self.tokenize_ns += self.lap();
        }
    }

    #[cfg(feature = "stage-timing")]
    fn add_to(&self, report: &CountIndexReport) {
        let mut sum = lock(&report.inner.read_back_cpu);
        sum.read_back_ns += self.read_back_ns;
        sum.tokenize_ns += self.tokenize_ns;
    }
}

/// Bytes the decode of one `ts` or `stream_ref` cell may hold, presence
/// included: the `Option<i64>` width, which bounds a plain `i64` and its bit.
const READ_BACK_I64_CELL_BYTES: u64 = 16;

/// The decoded `i64` columns a read-back selects: `ts` and `stream_ref`.
const READ_BACK_I64_COLUMNS: u64 = 2;

/// Bytes the decoded body column may hold per row beside its payload: a plain
/// page's offset and presence bit, or a dictionary page's id, with margin.
const READ_BACK_BODY_ROW_BYTES: u64 = 40;

/// The decode's surviving-row position, one `usize` per row. The cursor
/// clears its list after each block and keeps the capacity, so this term is
/// priced at the most rows any block of the read-back has had so far.
const READ_BACK_SURVIVOR_BYTES: u64 = 8;

/// Bytes a dictionary page, a row group's (tag 12) or a block's own (tag 7),
/// holds while it decodes, per byte of it before compression: the
/// decompressed page, each entry's own copy of its bytes, and the
/// [`ravel_logseg::DictValues`] built from them, whose mixed form holds the
/// entries' raw bytes and a text copy. The entries' bytes total at most the
/// page's.
const READ_BACK_DICT_BYTES_PER_PAGE_BYTE: u64 = 4;

/// Bytes a dictionary page holds per entry beside the entries' bytes: the
/// entry's `Vec<u8>` header (24 B), its UTF-8 slot while
/// [`ravel_logseg::DictValues`] is built (16 B), its two `i32` offsets
/// (8 B) and its validity bit, with margin for the dictionary's fixed
/// headers. Priced on [`dict_page_entries`].
const READ_BACK_DICT_BYTES_PER_ENTRY: u64 = 64;

/// The most entries a dictionary page of `uncomp_len` bytes can decode to:
/// the decoders' cap, [`MAX_DICT_ENTRIES`] for a tag 12 page and the same
/// cap on a tag 7 page's dictionary section, and at most one per page byte,
/// since every entry costs at least its length varint.
fn dict_page_entries(uncomp_len: u64) -> u64 {
    MAX_DICT_ENTRIES.min(uncomp_len)
}

/// What [`read_back_block_bound`] prices one dictionary page of `uncomp_len`
/// bytes at.
fn dict_page_bound(uncomp_len: u64) -> u64 {
    uncomp_len
        .saturating_mul(READ_BACK_DICT_BYTES_PER_PAGE_BYTE)
        .saturating_add(
            dict_page_entries(uncomp_len).saturating_mul(READ_BACK_DICT_BYTES_PER_ENTRY),
        )
}

/// The decoder's five per-kind slot vectors over the fixed column ids, each
/// slot at most 48 B, grown to at most twice the id width (the
/// `block_decode_ceiling_bytes` spine term at `FIRST_DYNAMIC_COL`).
const READ_BACK_SLOT_SPINE_BYTES: u64 = 48 * FIRST_DYNAMIC_COL as u64 * 5 * 2;

/// The column ids a read-back decodes.
const READ_BACK_COLUMNS: [u32; 3] = [COL_TS, COL_STREAM_REF, COL_BODY];

/// The row count of whole-object block `block`, from SKIP_IDX.
fn read_back_block_rows(
    dirs: &SegmentDirectories,
    block: usize,
) -> std::result::Result<u64, LogSegError> {
    dirs.skip_index()
        .l0
        .get(block)
        .map(|e| u64::from(e.record_count))
        .ok_or_else(|| LogSegError::Corrupted(format!("count-index read-back: no block {block}")))
}

/// The upper bound [`read_back_into`] reserves for decoding whole-object
/// block `block` and holding it, its row group's dictionaries included, from
/// the object's directories alone, when the most rows a block of this
/// read-back has had, this one included, is `peak_rows`.
///
/// Every page of a selected column is decompressed into its own buffer before
/// any column is decoded, so the bound holds each such page twice (the buffer
/// and the decoded payload copied from it), the per-row terms of the decoded
/// columns, the survivor list at `peak_rows`, each dictionary page, the
/// block's own (tag 7) as well as its row group's, at [`dict_page_bound`],
/// and the slot spine.
fn read_back_block_bound(
    dirs: &SegmentDirectories,
    block: usize,
    peak_rows: u64,
) -> std::result::Result<u64, LogSegError> {
    let missing = || LogSegError::Corrupted(format!("count-index read-back: no block {block}"));
    let rows = read_back_block_rows(dirs, block)?;
    let index = u32::try_from(block).map_err(|_| missing())?;
    let page_dir = dirs.page_dir();
    let selected = |p: &&PageLoc| READ_BACK_COLUMNS.contains(&p.desc.column_id);
    let mut pages = 0u64;
    let mut dict_bytes = 0u64;
    for p in page_dir
        .block_pages(index)
        .ok_or_else(missing)?
        .iter()
        .filter(selected)
    {
        if p.desc.enc == Enc::Dict {
            dict_bytes = dict_bytes.saturating_add(dict_page_bound(p.desc.uncomp_len));
        } else {
            pages = pages.saturating_add(p.desc.uncomp_len);
        }
    }
    for p in page_dir
        .block_dict_pages(index)
        .ok_or_else(missing)?
        .iter()
        .filter(selected)
    {
        dict_bytes = dict_bytes.saturating_add(dict_page_bound(p.desc.uncomp_len));
    }
    let per_row = READ_BACK_I64_CELL_BYTES * READ_BACK_I64_COLUMNS + READ_BACK_BODY_ROW_BYTES;
    Ok(rows
        .saturating_mul(per_row)
        .saturating_add(rows.max(peak_rows).saturating_mul(READ_BACK_SURVIVOR_BYTES))
        .saturating_add(pages.saturating_mul(2))
        .saturating_add(dict_bytes)
        .saturating_add(READ_BACK_SLOT_SPINE_BYTES))
}

/// What one read-back did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadBackOutcome {
    /// Blocks decoded and staged.
    pub blocks_decoded: u64,
    /// The most the read-back held reserved at once.
    pub peak_reserved: u64,
    /// Whether a block's reservation was refused: the builder abandoned the
    /// index, and that block and every later one were not decoded.
    pub refused: bool,
}

/// Where a read-back reserves each block's decode before running it.
trait BlockCharge {
    /// Reserves `bytes` more; false when refused.
    fn reserve(&mut self, bytes: u64) -> bool;
    fn release(&mut self, bytes: u64);
    /// Called once the reservation for whole-object block `block`, whose
    /// bound is `bound`, is held and right before the block is decoded.
    fn decoding(&mut self, _block: usize, _bound: u64) {}
}

/// A worker's builder, whose refusal abandons the index with
/// [`AbandonCause::StagingOverflow`].
struct WorkerCharge(Arc<Mutex<WorkerState>>);

impl BlockCharge for WorkerCharge {
    fn reserve(&mut self, bytes: u64) -> bool {
        lock(&self.0).builder.reserve_external(bytes).is_ok()
    }

    fn release(&mut self, bytes: u64) {
        lock(&self.0).builder.release_external(bytes);
    }
}

/// Hands `sink` the body tokens of every row of `object`, an encoded RLOG
/// part, block by block, exactly as the writer's [`BodyTokenSink`] did when
/// it encoded the part: the same tokenizer over each body's stored bytes, a
/// body that is not UTF-8 giving no token as the writer's byte path does, and
/// an empty or missing body none. It decodes `ts`, `stream_ref` and `body`
/// only, through [`ravel_logseg::BlockScan::next_block_columnar`], which
/// rebuilds no record and validates no body, and holds one decoded block at a
/// time. Each block's
/// [`read_back_block_bound`] is reserved from `charge` before the block is
/// decoded; a refusal stops the read-back there with nothing more decoded.
fn read_back_into(
    object: &[u8],
    sink: &mut dyn BodyTokenSink,
    charge: &mut dyn BlockCharge,
    clock: &mut ReadBackClock,
) -> std::result::Result<ReadBackOutcome, LogSegError> {
    let mut outcome = ReadBackOutcome::default();
    let mut held = 0u64;
    let read = read_blocks(object, sink, charge, clock, &mut held, &mut outcome);
    charge.release(held);
    read.map(|()| outcome)
}

fn read_blocks(
    object: &[u8],
    sink: &mut dyn BodyTokenSink,
    charge: &mut dyn BlockCharge,
    clock: &mut ReadBackClock,
    held: &mut u64,
    outcome: &mut ReadBackOutcome,
) -> std::result::Result<(), LogSegError> {
    let reader = RlogReader::new(object, &RlogConfig::default())?;
    let dirs = reader.directories();
    let mut scan = reader.scan_blocks(
        &Predicate::And(Vec::new()),
        &[],
        &ColumnSelection::fixed_only().with_body(),
    )?;
    let blocks = u64::from(scan.stats().blocks_total);
    let mut peak_rows = 0u64;
    while let Some(index) = scan.next_block_index() {
        peak_rows = peak_rows.max(read_back_block_rows(&dirs, index)?);
        let bound = read_back_block_bound(&dirs, index, peak_rows)?;
        // The cursor frees the previous block only inside the next decode,
        // so the reservation grows before the decode and shrinks after it.
        if bound > *held {
            if !charge.reserve(bound - *held) {
                outcome.refused = true;
                return Ok(());
            }
            *held = bound;
        }
        outcome.peak_reserved = outcome.peak_reserved.max(*held);
        charge.decoding(index, bound);
        let Some(view) = scan.next_block_columnar(object)? else {
            break;
        };
        outcome.blocks_decoded += 1;
        clock.lap_read_back();
        sink.begin_block();
        for i in 0..view.surviving_count() {
            sink.begin_row();
            for_each_token_bytes(view.body(i).unwrap_or_default(), |t| sink.token(t));
        }
        sink.end_block();
        clock.lap_tokenize();
        if *held > bound {
            charge.release(*held - bound);
            *held = bound;
        }
    }
    if outcome.blocks_decoded != blocks {
        return Err(LogSegError::Corrupted(format!(
            "count-index read-back scanned {} of {blocks} blocks",
            outcome.blocks_decoded
        )));
    }
    Ok(())
}

/// Per block, its row count and each body token with the rows holding it, as
/// a [`BodyTokenSink`] hands them over: what a staging commits.
#[cfg(test)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RecordedCounts {
    pub(crate) blocks: Vec<(u64, std::collections::BTreeMap<Vec<u8>, u64>)>,
    row: std::collections::BTreeSet<Vec<u8>>,
}

#[cfg(test)]
impl RecordedCounts {
    fn close_row(&mut self) {
        let row = std::mem::take(&mut self.row);
        if let Some((_, block)) = self.blocks.last_mut() {
            for t in row {
                *block.entry(t).or_default() += 1;
            }
        }
    }
}

#[cfg(test)]
impl TokenSink for RecordedCounts {
    fn token(&mut self, token: &[u8]) {
        self.row.insert(token.to_vec());
    }
}

#[cfg(test)]
impl BodyTokenSink for RecordedCounts {
    fn begin_block(&mut self) {
        self.blocks.push((0, Default::default()));
    }

    fn begin_row(&mut self) {
        self.close_row();
        if let Some((rows, _)) = self.blocks.last_mut() {
            *rows += 1;
        }
    }

    fn end_block(&mut self) {
        self.close_row();
    }
}

/// A charge that holds anything.
#[cfg(test)]
pub(crate) struct NoCharge;

#[cfg(test)]
impl BlockCharge for NoCharge {
    fn reserve(&mut self, _: u64) -> bool {
        true
    }

    fn release(&mut self, _: u64) {}
}

/// What [`read_back_into`] hands a sink for `object`, with nothing charged.
#[cfg(test)]
pub(crate) fn read_back_recorded(
    object: &[u8],
) -> std::result::Result<RecordedCounts, LogSegError> {
    let mut counts = RecordedCounts::default();
    let clock = &mut ReadBackClock::start();
    read_back_into(object, &mut counts, &mut NoCharge, clock)?;
    Ok(counts)
}

/// One probe-closed part's counts twice: from the writer's sink over the
/// part's records, and read back from the probe's bytes.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct PartOracle {
    pub(crate) part_index: u32,
    /// Whether the oracle encode produced the probe's bytes.
    pub(crate) bytes_match: bool,
    pub(crate) writer: RecordedCounts,
    pub(crate) read_back: RecordedCounts,
}

/// Test hooks a probe-closed part's read-back runs through.
#[cfg(test)]
pub(crate) struct ReadBackHook {
    pub(crate) report: Option<CountIndexReport>,
    pub(crate) tracker: Option<crate::MergeMemoryTracker>,
}

#[cfg(test)]
impl ReadBackHook {
    /// Notes the run tracker's live probe term as the read-back starts, and
    /// returns the bytes to read back: a corrupted copy of `object` when the
    /// report asks for one.
    pub(crate) fn start<'a>(&self, object: &'a [u8]) -> std::borrow::Cow<'a, [u8]> {
        let Some(report) = &self.report else {
            return object.into();
        };
        if let Some(t) = &self.tracker {
            lock(&report.inner.probe_terms).push(t.live_bytes().probe);
        }
        if report.corrupts_read_back() {
            corrupted_copy(object).into()
        } else {
            object.into()
        }
    }
}

/// `object` with the last byte of its last row group's body chunk flipped, so
/// the read-back fails on that block's page checksum after staging the blocks
/// before it.
#[cfg(test)]
pub(crate) fn corrupted_copy(object: &[u8]) -> Vec<u8> {
    let mut bad = object.to_vec();
    let at = RlogReader::new(object, &RlogConfig::default())
        .ok()
        .and_then(|r| {
            let last = r.row_group_count().checked_sub(1)?;
            let (offset, len) = r.column_chunk_range(last, COL_BODY)?;
            usize::try_from(offset + len).ok()?.checked_sub(1)
        });
    if let Some(byte) = at.and_then(|at| bad.get_mut(at)) {
        *byte ^= 0xff;
    }
    bad
}

/// Test support for the read-back memory test: reads `object` back with
/// nothing charged into a sink that only counts tokens, so the read-back is
/// the only thing allocating, and calls `each(block, bound)` right before
/// each block is decoded, `bound` being what a builder would have reserved
/// for that block. Returns the tokens counted.
#[doc(hidden)]
pub fn count_index_read_back_blocks(
    object: &[u8],
    each: &mut dyn FnMut(usize, u64),
) -> std::result::Result<u64, String> {
    struct Observe<'a>(&'a mut dyn FnMut(usize, u64));
    impl BlockCharge for Observe<'_> {
        fn reserve(&mut self, _: u64) -> bool {
            true
        }

        fn release(&mut self, _: u64) {}

        fn decoding(&mut self, block: usize, bound: u64) {
            (self.0)(block, bound);
        }
    }
    struct Tally(u64);
    impl TokenSink for Tally {
        fn token(&mut self, _: &[u8]) {
            self.0 += 1;
        }
    }
    impl BodyTokenSink for Tally {
        fn begin_block(&mut self) {}
        fn begin_row(&mut self) {}
        fn end_block(&mut self) {}
    }
    let mut tally = Tally(0);
    let clock = &mut ReadBackClock::start();
    read_back_into(object, &mut tally, &mut Observe(each), clock).map_err(|e| e.to_string())?;
    Ok(tally.0)
}

/// One published part's per-block counts, staged in its worker's builder as
/// the writer hands over each row's body tokens, or as [`stage_object`] reads
/// them back. Dropping it uncommitted releases its reservation.
pub(crate) struct PartStaging {
    worker: Arc<Mutex<WorkerState>>,
    staged: Option<StagedPart>,
    /// The open row's tokens back to back, and where each ends.
    row: Vec<u8>,
    ends: Vec<usize>,
    in_row: bool,
    /// The writer's value memo for this encode, reserved in the builder.
    memo_charged: u64,
    /// The capacity bytes of `row` and `ends`, reserved in the builder.
    buffers_charged: u64,
    /// Set when growing the row buffers was refused: the builder has
    /// abandoned the index, and rows are staged with no tokens.
    buffers_refused: bool,
    /// The first builder error other than abandonment; staging stops there
    /// and the commit abandons the index.
    error: Option<CountIndexError>,
    /// Where a read-back into this staging adds its CPU.
    #[cfg(feature = "stage-timing")]
    report: Option<CountIndexReport>,
    /// Moves the staged block boundaries away from the bytes'.
    #[cfg(test)]
    fault: Option<FaultState>,
}

/// How a test moves a staging's block boundaries away from those of the
/// bytes it stages, so the commit's block check sees the difference.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GeometryFault {
    /// The part's first two blocks are staged as one: one block fewer.
    JoinFirstTwo,
    /// The part's first block is staged as two, split after its first row:
    /// one block more.
    SplitFirst,
    /// The second block's first row is staged in the first block: as many
    /// blocks, one row more in the first and one fewer in the second.
    MoveRow,
}

/// A [`GeometryFault`] and where the bytes' blocks and rows stand.
#[cfg(test)]
pub(crate) struct FaultState {
    fault: GeometryFault,
    /// Blocks of the bytes begun so far.
    blocks: u32,
    /// Rows of the bytes' current block begun so far.
    rows: u32,
}

#[cfg(test)]
impl FaultState {
    fn new(fault: GeometryFault) -> Self {
        Self {
            fault,
            blocks: 0,
            rows: 0,
        }
    }

    /// Whether the bytes' block `block` is staged in the block before it.
    fn joins(&self, block: u32) -> bool {
        matches!(
            self.fault,
            GeometryFault::JoinFirstTwo | GeometryFault::MoveRow
        ) && block == 1
    }
}

/// One block check a commit ran: the staged rows per block (`u32::MAX` for a
/// staged block that does not decode) and the rows SKIP_IDX level 0 of the
/// PUT bytes lists, empty when it does not decode.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GeometryCheckSeen {
    pub(crate) part_index: u32,
    pub(crate) staged: Vec<u32>,
    pub(crate) put: Vec<u32>,
}

impl PartStaging {
    fn stage(
        &mut self,
        f: impl FnOnce(
            &mut CountIndexBuilder,
            &mut StagedPart,
        ) -> std::result::Result<(), CountIndexError>,
    ) {
        if self.error.is_some() {
            return;
        }
        let Some(staged) = self.staged.as_mut() else {
            return;
        };
        let r = f(&mut lock(&self.worker).builder, staged);
        if let Err(e) = r
            && !matches!(e, CountIndexError::Abandoned(_))
        {
            self.error = Some(e);
        }
    }

    fn row_bytes(&self) -> u64 {
        (self.row.capacity() + self.ends.capacity() * size_of::<usize>()) as u64
    }

    /// Makes room for `token_len` more bytes and one more end, reserving
    /// each new allocation in full, with the old one still counted, before
    /// it is made. False when the builder refused: the buffers are freed.
    fn grow_row_buffers(&mut self, token_len: usize) -> bool {
        fn target(len: usize, cap: usize, more: usize) -> Option<usize> {
            let need = len.checked_add(more)?;
            (need > cap).then(|| cap.saturating_mul(2).max(need).max(64))
        }
        let row = target(self.row.len(), self.row.capacity(), token_len);
        let ends = target(self.ends.len(), self.ends.capacity(), 1);
        if row.is_none() && ends.is_none() {
            return true;
        }
        let new_bytes = row.unwrap_or(0) as u64 + (ends.unwrap_or(0) * size_of::<usize>()) as u64;
        if lock(&self.worker)
            .builder
            .reserve_external(new_bytes)
            .is_err()
        {
            self.refuse_buffers();
            return false;
        }
        let grown = row.is_none_or(|cap| self.row.try_reserve_exact(cap - self.row.len()).is_ok())
            && ends.is_none_or(|cap| self.ends.try_reserve_exact(cap - self.ends.len()).is_ok());
        let held = self.buffers_charged + new_bytes;
        let now = self.row_bytes();
        let mut state = lock(&self.worker);
        let settled = if !grown {
            false
        } else if now > held {
            state.builder.reserve_external(now - held).is_ok()
        } else {
            state.builder.release_external(held - now);
            true
        };
        drop(state);
        if settled {
            self.buffers_charged = now;
            true
        } else {
            self.buffers_charged = held;
            lock(&self.worker)
                .builder
                .abandon_with(AbandonCause::StagingOverflow);
            self.refuse_buffers();
            false
        }
    }

    /// Frees the row buffers and releases their reservation; rows from here
    /// on are staged with no tokens.
    fn refuse_buffers(&mut self) {
        self.buffers_refused = true;
        self.row = Vec::new();
        self.ends = Vec::new();
        let charged = std::mem::take(&mut self.buffers_charged);
        lock(&self.worker).builder.release_external(charged);
    }

    /// Frees the row buffers and releases them and the memo, for an encode
    /// that has ended.
    fn release_charges(&mut self) {
        self.row = Vec::new();
        self.ends = Vec::new();
        let charged =
            std::mem::take(&mut self.buffers_charged) + std::mem::take(&mut self.memo_charged);
        lock(&self.worker).builder.release_external(charged);
    }

    /// Drops the staged counts, so the commit abandons the index.
    fn discard(&mut self) {
        if let Some(staged) = self.staged.take() {
            let _ = lock(&self.worker).builder.discard_staged(staged);
        }
    }

    fn close_row(&mut self) {
        if !std::mem::replace(&mut self.in_row, false) {
            return;
        }
        let row = std::mem::take(&mut self.row);
        let ends = std::mem::take(&mut self.ends);
        let mut start = 0;
        let tokens = ends.iter().map(|&end| {
            let t = row.get(start..end).unwrap_or_default();
            start = end;
            t
        });
        self.stage(|b, s| b.stage_row(s, tokens));
        self.row = row;
        self.row.clear();
        self.ends = ends;
        self.ends.clear();
    }
}

impl TokenSink for PartStaging {
    fn token(&mut self, token: &[u8]) {
        if self.in_row && !self.buffers_refused && self.grow_row_buffers(token.len()) {
            self.row.extend_from_slice(token);
            self.ends.push(self.row.len());
        }
    }
}

impl PartStaging {
    fn staged_begin_block(&mut self) {
        self.close_row();
        self.stage(|b, s| b.stage_begin_block(s));
    }

    fn staged_end_block(&mut self) {
        self.close_row();
        self.stage(|b, s| b.stage_end_block(s));
    }
}

impl BodyTokenSink for PartStaging {
    fn begin_block(&mut self) {
        #[cfg(test)]
        if let Some(f) = self.fault.as_mut() {
            f.blocks += 1;
            f.rows = 0;
            if f.joins(f.blocks - 1) {
                return;
            }
        }
        self.staged_begin_block();
    }

    fn begin_row(&mut self) {
        #[cfg(test)]
        if let Some(f) = self.fault.as_mut() {
            f.rows += 1;
            let splits = match f.fault {
                GeometryFault::SplitFirst => f.blocks == 1,
                GeometryFault::MoveRow => f.blocks == 2,
                GeometryFault::JoinFirstTwo => false,
            };
            if splits && f.rows == 2 {
                self.staged_end_block();
                self.staged_begin_block();
            }
        }
        self.close_row();
        self.in_row = true;
    }

    fn end_block(&mut self) {
        #[cfg(test)]
        if let Some(f) = self.fault.as_ref()
            && f.joins(f.blocks)
        {
            return;
        }
        self.staged_end_block();
    }
}

impl Drop for PartStaging {
    fn drop(&mut self) {
        self.release_charges();
        if let Some(staged) = self.staged.take() {
            let _ = lock(&self.worker).builder.discard_staged(staged);
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests;
