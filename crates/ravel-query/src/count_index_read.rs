//! The count-index reader (docs/adrs/5255-persistent-count-index.md decisions
//! 4, 9 and 10): for one resolved logs snapshot, one query token and one
//! event-time window, which outputs a `.cidx` object answers with exact
//! counts, and what the existing scan and the erasure verify must read for
//! the rest.
//!
//! [`plan_count_index_read`] groups the served level-1 entries by (shard,
//! ingest hour) through [`SnapshotParts::count_index_groups`], reads each
//! claimed index (the tail, a [`TailRead::NeedMore`] when asked, the DICT
//! block that can hold the token, then the payload only when per-block counts
//! are needed), reads SKIP_IDX level 0 of each object that straddles a window
//! edge, whatever its size, and only then decides each output's [`CountIndexOutcome`] once. An output is counted
//! from the index, verified against bodies, or scanned whole; every segment
//! of the snapshot that no output counts or verifies in full is on the scan
//! list, so the scan runs once over exactly the uncovered set and no block is
//! both counted and read.
//!
//! An output is part of the statement only when the snapshot serves one of
//! its level-1 segments whose bounds the window does not exclude
//! ([`TsWindow::disjoint_span`], so a segment with inverted bounds keeps its
//! output). The resolve collects whole ingest hours, so it can name outputs
//! none of whose served segments can hold a row of the window, or whose
//! segments it pruned. Such an output is never read (no `.cidx` GET, no
//! SKIP_IDX GET, no reservation), adds nothing to the count, the scan list
//! or the verify list, and gets no [`OutputReport`] or reason count. A
//! segment of the same shard and hour that is not one of its level-1
//! segments, such as a late L0, still reaches the scan list unless the
//! window excludes it.
//!
//! The answer is `covered_rows`, plus the rows the scan list yields, plus the
//! rows the verify list yields. Both lists are read with the statement's
//! `has_word`, its window and the snapshot's pending erasure predicates: the
//! scan list (late L0, outputs that are missing, corrupt, stale and so on,
//! edge blocks) is read by the existing scan, which applies those predicates
//! to every row it decodes, and the verify list the same way.
//!
//! The window is a contract with the caller: it must be exactly the row
//! filter the scan of the same statement applies (see
//! [`CountIndexRequest::window`]). The reader never sees that filter, so it
//! cannot check it.
//!
//! Ordinals follow OBJECTS' order and block counts (decision 4). The reader
//! compares an object's OBJECTS block count with its SKIP_IDX where it reads
//! SKIP_IDX, and hands the count to the caller on every [`VerifyItem`] for
//! the caller to compare when it opens the object.
//!
//! Cost: the `.cidx` reads charge [`PhaseAccounting::probe`], the SKIP_IDX
//! reads [`PhaseAccounting::plan`]. Each output's own figures are in its
//! [`OutputReport`]. The caller's [`CountIndexRequest::read_check`] runs after
//! every one of those reads completes, and its first refusal stops the plan
//! with [`CountIndexReadError::Refused`]: no read starts after it, and the
//! reads already in flight, at most one per output of the
//! [`READ_CONCURRENCY`] being read, are dropped with the plan's stream and so
//! cancelled; a cancelled GET may already have reached the store.

use std::collections::HashMap;
use std::ops::{Bound, Range};
use std::sync::atomic::{AtomicBool, Ordering};

use futures::StreamExt;
use ravel_catalog::{CountIndexClaim, CountIndexGroup, SegmentLevel, Snapshot, SnapshotParts};
use ravel_codec::count_index::CountStream;
use ravel_codec::didx::{
    self, CONTAINER_VERSIONS, COUNT_INDEX_KIND, CountIndexBinding, DictEntry, DidxError,
    ParsedTail, TAIL_READ_BYTES, TailRead,
};
use ravel_codec::tokenizer::{tokenizer_id_matches_runtime, tokens};
use ravel_object_store::get_latency::InGetPhase;
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_proto::catalog::v1::CountIndexCatalogRef;
use ravel_proto::commit::v1::ErasureRequest;
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::{Signal, TenantHash};

use ravel_logseg::skip_index::SkipIndex;

use crate::key_index_route::{LeafDecodeBudget, LeafDecodeGuard};
use crate::log_fetcher::{LogFetchError, LogSegmentFetcher};
use crate::phase_accounting::{PhaseAccounting, QueryPhase};

/// Outputs whose index reads run at once.
pub const READ_CONCURRENCY: usize = 16;

/// The caller's budget, run after every store read the reader completes
/// ([`CountIndexRequest::read_check`]). Implemented for any
/// `Fn() -> Result<(), ReadRefused>`.
pub trait ReadCheck: Sync {
    /// `Err` stops the plan: no further read is issued.
    fn check(&self) -> Result<(), ReadRefused>;
}

impl<F: Fn() -> Result<(), ReadRefused> + Sync> ReadCheck for F {
    fn check(&self) -> Result<(), ReadRefused> {
        self()
    }
}

/// A [`ReadCheck`] refusal. The caller holds the reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadRefused;

/// Why [`plan_count_index_read`] returned no plan.
#[derive(Debug, thiserror::Error)]
pub enum CountIndexReadError {
    /// A SKIP_IDX read of a data object failed, as the scan of that object
    /// would.
    #[error(transparent)]
    Fetch(#[from] LogFetchError),
    /// The caller's [`ReadCheck`] refused after a completed read.
    #[error("the caller's read check refused a count-index read")]
    Refused,
}

/// One plan's [`ReadCheck`] and whether it has refused yet, shared by every
/// output's reads.
struct ReadStop<'a> {
    check: Option<&'a dyn ReadCheck>,
    stopped: AtomicBool,
}

impl ReadStop<'_> {
    fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }

    /// Runs the check after a completed read; a refusal stops every later
    /// read of the plan.
    fn after_read(&self) -> Result<(), ReadRefused> {
        let Some(check) = self.check else {
            return Ok(());
        };
        check.check().inspect_err(|_| {
            self.stopped.store(true, Ordering::Relaxed);
        })
    }
}

/// Where one output's reads are charged, and the plan's stop.
struct OutputReads<'r, 's> {
    /// The `.cidx` reads, in the probe phase.
    index: &'r QueryAccounting,
    /// The SKIP_IDX reads, in the plan phase.
    skip: &'r QueryAccounting,
    stop: &'r ReadStop<'s>,
}

/// The one token a `has_word` argument must yield for the index to answer
/// it (decision 9, eligible shape): what [`tokens`] makes of the word, so a
/// word that folds or truncates to one token is eligible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryToken(Vec<u8>);

impl QueryToken {
    /// `None` when `word` yields no token or more than one: the empty word
    /// and a phrase are answered by the scan alone.
    pub fn from_word(word: &str) -> Option<Self> {
        let mut all = tokens(word);
        if all.len() != 1 {
            return None;
        }
        all.pop().map(QueryToken)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// The statement's event-time window with its bounds as written: `BETWEEN`
/// is two [`Bound::Included`], `<` an [`Bound::Excluded`] upper bound.
///
/// A span whose `min_ts > max_ts` has no usable bounds (as
/// `BlockScan::next_block_ts_bounds` documents for a block): it is neither
/// contained in nor disjoint from any window, so the reader never counts it
/// whole or drops it on those bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsWindow {
    pub lower: Bound<i64>,
    pub upper: Bound<i64>,
}

impl TsWindow {
    /// No `ts` bound.
    pub const UNBOUNDED: TsWindow = TsWindow {
        lower: Bound::Unbounded,
        upper: Bound::Unbounded,
    };

    fn above_lower(&self, ts: i64) -> bool {
        match self.lower {
            Bound::Included(l) => ts >= l,
            Bound::Excluded(l) => ts > l,
            Bound::Unbounded => true,
        }
    }

    fn below_upper(&self, ts: i64) -> bool {
        match self.upper {
            Bound::Included(u) => ts <= u,
            Bound::Excluded(u) => ts < u,
            Bound::Unbounded => true,
        }
    }

    /// Whether a row at `ts` is inside the window.
    pub fn contains(&self, ts: i64) -> bool {
        self.above_lower(ts) && self.below_upper(ts)
    }

    /// Whether every timestamp of `[min_ts, max_ts]` is inside the window.
    /// `false` when `min_ts > max_ts`.
    pub fn contains_span(&self, min_ts: i64, max_ts: i64) -> bool {
        min_ts <= max_ts && self.above_lower(min_ts) && self.below_upper(max_ts)
    }

    /// Whether no timestamp of `[min_ts, max_ts]` is inside the window.
    /// `false` when `min_ts > max_ts`.
    pub fn disjoint_span(&self, min_ts: i64, max_ts: i64) -> bool {
        min_ts <= max_ts && (!self.above_lower(max_ts) || !self.below_upper(min_ts))
    }

    /// The rows both windows admit: per end, the tighter bound, and on equal
    /// values the open one. This is how the statement's `ts` range and a
    /// request window that filters rows combine into the window the reader
    /// is given.
    pub fn intersect(&self, other: &TsWindow) -> TsWindow {
        TsWindow {
            lower: tighter(self.lower, other.lower, |a, b| a > b),
            upper: tighter(self.upper, other.upper, |a, b| a < b),
        }
    }
}

/// The tighter of two bounds on one end; `beyond(a, b)` is whether `a` is
/// further inside the window than `b`.
fn tighter(a: Bound<i64>, b: Bound<i64>, beyond: impl Fn(i64, i64) -> bool) -> Bound<i64> {
    let value = |x: Bound<i64>| match x {
        Bound::Included(v) | Bound::Excluded(v) => Some(v),
        Bound::Unbounded => None,
    };
    match (value(a), value(b)) {
        (None, _) => b,
        (_, None) => a,
        (Some(x), Some(y)) if beyond(x, y) => a,
        (Some(x), Some(y)) if beyond(y, x) => b,
        _ => match a {
            Bound::Excluded(_) => a,
            _ => b,
        },
    }
}

/// How one output, a (shard, ingest hour) group of served level-1 entries,
/// is answered: decision 9's partition table, plus [`Self::NotCollected`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CountIndexOutcome {
    /// No reference names the group, or the referenced object is absent.
    /// Scanned.
    Missing,
    /// A range failed its crc, a GET failed, the bytes break the grammar, the
    /// header's binding or the OBJECTS digest disagrees, the snapshot's
    /// level-1 `input_set_hash` of a served part is not the header's, or a
    /// SKIP_IDX block count the reader read differs from OBJECTS'. Scanned.
    Corrupt,
    /// OBJECTS differs from the group's served level-1 objects. Scanned.
    Stale,
    /// Two different references claim the group. Scanned; nothing is read.
    Overlapping,
    /// Container version, kind, grammar, binding kind, column, token class or
    /// tokenizer identifier this build does not read. Scanned.
    Incompatible,
    /// Valid, and the token is not in the vocabulary. Scanned.
    Unindexed,
    /// Valid and holds the token, and a listed `.dreq` may overlap the
    /// output's event-time bounds. Its blocks with a non-zero count go to the
    /// verify list.
    ErasurePending,
    /// Valid, holds the token, no overlapping `.dreq`: counted from the
    /// index, apart from edge blocks of objects straddling the window.
    Covered,
    /// The resolve did not collect references for the group's hour (an
    /// unfolded or retired hour, or parts not the resolve's own). Nothing
    /// was checked; scanned.
    NotCollected,
    /// The caller's memory budget ([`CountIndexRequest::budget`]) refused a
    /// reservation for one of the output's `.cidx` reads before its GET.
    /// Scanned.
    ReservationRefused,
}

impl CountIndexOutcome {
    /// Every outcome, in [`OutcomeCounts`] order.
    pub const ALL: [CountIndexOutcome; 10] = [
        CountIndexOutcome::Missing,
        CountIndexOutcome::Corrupt,
        CountIndexOutcome::Stale,
        CountIndexOutcome::Overlapping,
        CountIndexOutcome::Incompatible,
        CountIndexOutcome::Unindexed,
        CountIndexOutcome::ErasurePending,
        CountIndexOutcome::Covered,
        CountIndexOutcome::NotCollected,
        CountIndexOutcome::ReservationRefused,
    ];

    /// The reason label decision 9 names.
    pub fn name(self) -> &'static str {
        match self {
            CountIndexOutcome::Missing => "missing",
            CountIndexOutcome::Corrupt => "corrupt",
            CountIndexOutcome::Stale => "stale",
            CountIndexOutcome::Overlapping => "overlapping",
            CountIndexOutcome::Incompatible => "incompatible",
            CountIndexOutcome::Unindexed => "unindexed",
            CountIndexOutcome::ErasurePending => "erasure_pending",
            CountIndexOutcome::Covered => "covered",
            CountIndexOutcome::NotCollected => "not_collected",
            CountIndexOutcome::ReservationRefused => "reservation_refused",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// Outputs per [`CountIndexOutcome`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OutcomeCounts([u64; 10]);

impl OutcomeCounts {
    pub fn get(&self, outcome: CountIndexOutcome) -> u64 {
        self.0[outcome.index()]
    }

    fn add(&mut self, outcome: CountIndexOutcome) {
        self.0[outcome.index()] += 1;
    }

    /// `(name, count)` for every outcome, zeros included, in
    /// [`CountIndexOutcome::ALL`] order.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, u64)> + '_ {
        CountIndexOutcome::ALL
            .iter()
            .map(|o| (o.name(), self.get(*o)))
    }
}

/// Which blocks of a scan-list segment the scan reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanBlocks {
    /// The whole segment, as the existing scan reads it.
    All,
    /// These SKIP_IDX level-0 block indices only, ascending: the edge blocks
    /// of an object whose other blocks the index counted.
    Blocks(Vec<usize>),
}

/// One segment of the scan list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanItem {
    /// Index into `Snapshot::segments`.
    pub segment: usize,
    pub blocks: ScanBlocks,
}

/// One segment of the erasure verify list: the blocks the index gives a
/// non-zero count, read with the statement's filter and the snapshot's
/// pending erasure predicates applied.
///
/// `blocks` are positions in the object's ordinal range, which OBJECTS'
/// block counts define. The reader has compared `listed_blocks` with the
/// object's SKIP_IDX only when it read that SKIP_IDX (an object straddling a
/// window edge). The caller opens
/// the object to read `blocks`, and must compare its SKIP_IDX level-0 block
/// count with `listed_blocks` there: on a difference the index is corrupt,
/// and the caller reads none of `output`'s verify items, and instead scans
/// every segment of `CountIndexPlan::outputs[output].segments` that is not
/// already on the scan list, whole, with the same filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyItem {
    /// Index into `Snapshot::segments`.
    pub segment: usize,
    /// SKIP_IDX level-0 block indices, ascending.
    pub blocks: Vec<usize>,
    /// The object's block count as OBJECTS states it.
    pub listed_blocks: u64,
    /// Index into `CountIndexPlan::outputs` of the output this item is for.
    pub output: usize,
}

/// Store requests and wire bytes of one output's reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadFigures {
    pub gets: u64,
    pub bytes: u64,
}

impl ReadFigures {
    fn of(accounting: &QueryAccounting) -> Self {
        let s = accounting.snapshot();
        ReadFigures {
            gets: s.s3_requests(AccountedOp::Get),
            bytes: s.s3_bytes(AccountedOp::Get),
        }
    }
}

/// What the reader decided for one output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputReport {
    pub shard: u32,
    pub ingest_hour: u32,
    pub outcome: CountIndexOutcome,
    /// Every level-1 segment the snapshot serves for this output, as indices
    /// into `Snapshot::segments`, ascending.
    pub segments: Vec<usize>,
    /// Rows counted from the index for this output; zero unless
    /// [`CountIndexOutcome::Covered`].
    pub covered_rows: u64,
    /// Whether `covered_rows` is the DICT entry's `rows_total`, read with no
    /// payload.
    pub used_rows_total: bool,
    /// The `.cidx` reads, charged to the probe phase.
    pub index_reads: ReadFigures,
    /// The SKIP_IDX reads of straddling objects, charged to the plan phase.
    pub skip_idx_reads: ReadFigures,
    /// Why the outcome is corrupt or incompatible, as the codec or the store
    /// said it.
    pub detail: Option<String>,
}

/// The reader's answer for one statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountIndexPlan {
    /// Rows counted from indexes: the sum of every covered output's
    /// `covered_rows`.
    pub covered_rows: u64,
    /// Segments, or edge blocks of segments, the existing scan reads. In
    /// `Snapshot::segments` order, each segment at most once.
    pub scan: Vec<ScanItem>,
    /// Blocks the erasure verify reads. In `Snapshot::segments` order, each
    /// segment at most once and never also on `scan`.
    pub verify: Vec<VerifyItem>,
    /// One report per output, in (shard, ingest hour) order.
    pub outputs: Vec<OutputReport>,
    /// Outputs per outcome.
    pub reasons: OutcomeCounts,
}

/// One statement's inputs.
pub struct CountIndexRequest<'a> {
    pub store: &'a dyn ObjectStoreBackend,
    /// Reads SKIP_IDX of straddling objects: ranged above its block-range
    /// threshold, one whole-object read at or below it.
    pub fetcher: &'a LogSegmentFetcher,
    pub tenant: TenantHash,
    /// The logs snapshot, and the parts the same resolve returned beside it.
    pub snapshot: &'a Snapshot,
    pub parts: &'a SnapshotParts,
    pub token: &'a QueryToken,
    /// Exactly the event-time row filter the scan of the same statement
    /// applies, with the same open and closed ends: the statement's `ts`
    /// bounds, intersected ([`TsWindow::intersect`]) with the request's own
    /// window when that window filters rows. The reader counts blocks and
    /// objects this window contains whole, while the scan and the verify
    /// read their rows under their own filter, so a window that differs from
    /// the scan's in either direction, or at one end's open or closed form,
    /// can give a count that is neither the scan's nor this window's. The
    /// reader cannot check this: it never sees the scan's filter.
    pub window: TsWindow,
    pub phases: &'a PhaseAccounting,
    /// The statement's memory budget, reserved before each `.cidx` read for
    /// the bytes that read holds: the tail, a `NeedMore` range (which the
    /// codec caps at [`didx::MAX_NEED_MORE_BYTES`]) and the tail it is joined
    /// to, the DICT block, and the payload with its decoded counts (the
    /// payload capped by [`payload_cap`] of the output's block count). A
    /// refusal makes the output [`CountIndexOutcome::ReservationRefused`],
    /// scanned. `None` reserves nothing.
    pub budget: Option<&'a dyn LeafDecodeBudget>,
    /// The statement's request and byte budgets, run after every `.cidx`
    /// and SKIP_IDX read completes. Its first refusal stops the plan with
    /// [`CountIndexReadError::Refused`]. `None` checks nothing.
    pub read_check: Option<&'a dyn ReadCheck>,
}

/// The largest payload a term can have over `total_blocks` blocks: the
/// larger of the two forms, each run of up to 128 counts at 64 bits a count
/// plus its width byte, and the bitset form's leading bitmap.
pub fn payload_cap(total_blocks: u64) -> u64 {
    total_blocks
        .div_ceil(8)
        .saturating_add(total_blocks.div_ceil(128))
        .saturating_add(total_blocks.saturating_mul(8))
}

/// Reserves `bytes` through `budget`, `Ok(None)` when there is no budget.
fn reserve(
    budget: Option<&dyn LeafDecodeBudget>,
    bytes: u64,
    what: &str,
) -> Result<Option<LeafDecodeGuard>, Refusal> {
    let Some(budget) = budget else {
        return Ok(None);
    };
    budget
        .try_reserve(bytes)
        .map(Some)
        .map_err(|refused| Refusal {
            outcome: CountIndexOutcome::ReservationRefused,
            detail: Some(format!("{what}: {} bytes refused", refused.bytes)),
        })
}

/// Plans one `has_word` count over `req.snapshot` (see the module docs).
///
/// A failed `.cidx` read decides its output, never the statement. A failed
/// SKIP_IDX read of a data object is returned as an error, as the scan of
/// that object would fail, and so is a refusal of
/// [`CountIndexRequest::read_check`].
pub async fn plan_count_index_read(
    req: &CountIndexRequest<'_>,
) -> Result<CountIndexPlan, CountIndexReadError> {
    plan_with_tokenizer(req, tokenizer_id_matches_runtime()).await
}

/// [`plan_count_index_read`] with the process-start tokenizer check's result
/// given: `false` makes every claimed index incompatible with no read. Test
/// support only, for the mismatch a test process cannot produce.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub async fn plan_count_index_read_with_tokenizer_check(
    req: &CountIndexRequest<'_>,
    tokenizer_ok: bool,
) -> Result<CountIndexPlan, CountIndexReadError> {
    plan_with_tokenizer(req, tokenizer_ok).await
}

/// [`plan_count_index_read`] with the process-start tokenizer check given:
/// `false` makes every claimed index incompatible with no read.
async fn plan_with_tokenizer(
    req: &CountIndexRequest<'_>,
    tokenizer_ok: bool,
) -> Result<CountIndexPlan, CountIndexReadError> {
    let snapshot = req.snapshot;
    let groups = req.parts.count_index_groups(snapshot);

    let mut by_group: HashMap<(u32, u32), Vec<usize>> = HashMap::new();
    for (i, s) in snapshot.segments.iter().enumerate() {
        if matches!(s.level, SegmentLevel::L1 { .. }) {
            by_group
                .entry((s.shard, s.ingest_hour_bucket))
                .or_default()
                .push(i);
        }
    }

    let segments_of = |group: &CountIndexGroup<'_>| {
        by_group
            .get(&(group.shard, group.ingest_hour))
            .map_or(&[][..], Vec::as_slice)
    };
    // Outputs of the statement: those with a served segment the window does
    // not exclude by its bounds. The rest are never read or reported.
    let in_statement: Vec<usize> = (0..groups.len())
        .filter(|&g| {
            segments_of(&groups[g]).iter().any(|&i| {
                let s = &snapshot.segments[i];
                !req.window
                    .disjoint_span(s.min_event_ts_ns, s.max_event_ts_ns)
            })
        })
        .collect();

    // Indices, not `&CountIndexGroup` items: a closure over a borrowed item
    // makes the future fail the `Send` check a caller's `'static` stream
    // imposes (rust-lang/rust#64552).
    let stop = ReadStop {
        check: req.read_check,
        stopped: AtomicBool::new(false),
    };
    let mut decisions = Vec::with_capacity(in_statement.len());
    {
        let mut pending = futures::stream::iter(in_statement.iter().copied())
            .map(|g| {
                let group = &groups[g];
                let segments = by_group
                    .get(&(group.shard, group.ingest_hour))
                    .map_or(&[][..], Vec::as_slice);
                decide_output(req, group, segments, tokenizer_ok, &stop)
            })
            .buffered(READ_CONCURRENCY);
        // The first error ends the stream, so no output starts reading after
        // it.
        while let Some(decision) = pending.next().await {
            decisions.push(decision?);
        }
    }

    // `handled[i]`: segment i is counted, verified or listed by an output.
    let mut handled = vec![false; snapshot.segments.len()];
    let mut scan = Vec::new();
    let mut verify = Vec::new();
    let mut outputs = Vec::with_capacity(in_statement.len());
    let mut reasons = OutcomeCounts::default();
    let mut covered_rows = 0u64;
    for (group, d) in in_statement.iter().map(|&g| &groups[g]).zip(decisions) {
        reasons.add(d.outcome);
        covered_rows = covered_rows.saturating_add(d.covered_rows);
        for i in d.handled {
            handled[i] = true;
        }
        scan.extend(d.scan);
        let output = outputs.len();
        verify.extend(d.verify.into_iter().map(|v| VerifyItem { output, ..v }));
        outputs.push(OutputReport {
            shard: group.shard,
            ingest_hour: group.ingest_hour,
            outcome: d.outcome,
            segments: by_group
                .get(&(group.shard, group.ingest_hour))
                .cloned()
                .unwrap_or_default(),
            covered_rows: d.covered_rows,
            used_rows_total: d.used_rows_total,
            index_reads: d.index_reads,
            skip_idx_reads: d.skip_idx_reads,
            detail: d.detail,
        });
    }
    // Late L0, level-1 segments of no group, and the segments of every
    // output that is not counted or verified: the existing scan, once.
    for (i, s) in snapshot.segments.iter().enumerate() {
        if !handled[i]
            && !req
                .window
                .disjoint_span(s.min_event_ts_ns, s.max_event_ts_ns)
        {
            scan.push(ScanItem {
                segment: i,
                blocks: ScanBlocks::All,
            });
        }
    }
    scan.sort_by_key(|item| item.segment);
    verify.sort_by_key(|item| item.segment);
    Ok(CountIndexPlan {
        covered_rows,
        scan,
        verify,
        outputs,
        reasons,
    })
}

/// One output's decision.
struct Decision {
    outcome: CountIndexOutcome,
    covered_rows: u64,
    used_rows_total: bool,
    /// Segments this decision answers in full (counted, verified, or listed
    /// on `scan`/`verify` here). Every other segment of the output is scanned
    /// whole by the caller.
    handled: Vec<usize>,
    scan: Vec<ScanItem>,
    verify: Vec<VerifyItem>,
    index_reads: ReadFigures,
    skip_idx_reads: ReadFigures,
    detail: Option<String>,
}

impl Decision {
    fn scanned(outcome: CountIndexOutcome, detail: Option<String>) -> Self {
        Decision {
            outcome,
            covered_rows: 0,
            used_rows_total: false,
            handled: Vec::new(),
            scan: Vec::new(),
            verify: Vec::new(),
            index_reads: ReadFigures::default(),
            skip_idx_reads: ReadFigures::default(),
            detail,
        }
    }
}

/// Why an output is scanned, with the codec's or store's words.
struct Refusal {
    outcome: CountIndexOutcome,
    detail: Option<String>,
}

impl Refusal {
    fn plain(outcome: CountIndexOutcome) -> Self {
        Refusal {
            outcome,
            detail: None,
        }
    }

    fn corrupt(detail: impl Into<String>) -> Self {
        Refusal {
            outcome: CountIndexOutcome::Corrupt,
            detail: Some(detail.into()),
        }
    }

    /// A read the [`ReadStop`] refused or stopped. Never reported:
    /// [`decide_output`] returns [`CountIndexReadError::Refused`] instead.
    fn stopped() -> Self {
        Refusal::corrupt("stopped by the read check")
    }
}

impl From<DidxError> for Refusal {
    fn from(e: DidxError) -> Self {
        let outcome = match e {
            DidxError::Incompatible { .. } => CountIndexOutcome::Incompatible,
            _ => CountIndexOutcome::Corrupt,
        };
        Refusal {
            outcome,
            detail: Some(e.to_string()),
        }
    }
}

async fn decide_output(
    req: &CountIndexRequest<'_>,
    group: &CountIndexGroup<'_>,
    segments: &[usize],
    tokenizer_ok: bool,
    stop: &ReadStop<'_>,
) -> Result<Decision, CountIndexReadError> {
    if stop.stopped() {
        return Err(CountIndexReadError::Refused);
    }
    let reference = match group.claim {
        CountIndexClaim::NotCollected => {
            return Ok(Decision::scanned(CountIndexOutcome::NotCollected, None));
        }
        CountIndexClaim::Missing => {
            return Ok(Decision::scanned(CountIndexOutcome::Missing, None));
        }
        CountIndexClaim::Overlapping(_) => {
            return Ok(Decision::scanned(CountIndexOutcome::Overlapping, None));
        }
        CountIndexClaim::Single(reference) => reference,
    };
    let index_accounting = req.phases.probe().child();
    let skip_accounting = req.phases.plan().child();
    let reads = OutputReads {
        index: &index_accounting,
        skip: &skip_accounting,
        stop,
    };
    let result = read_output(req, group, reference, segments, tokenizer_ok, reads).await;
    if stop.stopped() {
        return Err(CountIndexReadError::Refused);
    }
    let mut decision = match result {
        Ok(Ok(decision)) => decision,
        Ok(Err(refusal)) => Decision::scanned(refusal.outcome, refusal.detail),
        Err(e) => return Err(e),
    };
    decision.index_reads = ReadFigures::of(&index_accounting);
    decision.skip_idx_reads = ReadFigures::of(&skip_accounting);
    Ok(decision)
}

/// Why a [`get_range`] returned no bytes.
enum GetFailure {
    Store(StoreError),
    /// The plan's [`ReadCheck`] has refused: this GET was not issued, or its
    /// bytes are not used.
    Stopped,
}

/// GETs `range` of the `.cidx` object `key` in the probe phase, charging
/// `accounting`, unless `stop` has refused,
/// and runs `stop`'s check once the GET completes, failed or not.
async fn get_range(
    store: &dyn ObjectStoreBackend,
    key: &str,
    range: GetRange,
    accounting: &QueryAccounting,
    stop: &ReadStop<'_>,
) -> Result<ravel_object_store::GetOutcome, GetFailure> {
    if stop.stopped() {
        return Err(GetFailure::Stopped);
    }
    accounting.record_s3_request(AccountedOp::Get);
    let got = ravel_catalog::tallied_get(
        accounting,
        store.get(key, range).in_get_phase(QueryPhase::Probe.into()),
    )
    .await;
    if let Ok(got) = &got {
        accounting.add_s3_bytes(AccountedOp::Get, got.data.len() as u64);
    }
    stop.after_read().map_err(|_| GetFailure::Stopped)?;
    got.map_err(GetFailure::Store)
}

/// A store failure on the index: absent is `missing`, anything else
/// `corrupt`.
fn store_refusal(e: GetFailure) -> Refusal {
    match e {
        GetFailure::Store(StoreError::NotFound) => Refusal::plain(CountIndexOutcome::Missing),
        GetFailure::Store(e) => Refusal::corrupt(format!("GET failed: {e}")),
        GetFailure::Stopped => Refusal::stopped(),
    }
}

/// Reads one claimed index and decides its output. `Ok(Err(_))` is an
/// output that scans; `Err(_)` a failed data-object read.
async fn read_output(
    req: &CountIndexRequest<'_>,
    group: &CountIndexGroup<'_>,
    reference: &CountIndexCatalogRef,
    segments: &[usize],
    tokenizer_ok: bool,
    reads: OutputReads<'_, '_>,
) -> Result<Result<Decision, Refusal>, CountIndexReadError> {
    let OutputReads {
        index: index_accounting,
        skip: skip_accounting,
        stop,
    } = reads;
    // Decision 4 (b) from the reference itself: nothing to read.
    let kind_known = u8::try_from(reference.kind).is_ok_and(|k| k == COUNT_INDEX_KIND);
    let version_known =
        u8::try_from(reference.container_version).is_ok_and(|v| CONTAINER_VERSIONS.contains(&v));
    if !kind_known || !version_known || !tokenizer_ok {
        return Ok(Err(Refusal::plain(CountIndexOutcome::Incompatible)));
    }
    let (Ok(input_set_hash), Ok(blake3)) = (
        <[u8; 32]>::try_from(reference.input_set_hash.as_slice()),
        <[u8; 32]>::try_from(reference.blake3.as_slice()),
    ) else {
        return Ok(Err(Refusal::corrupt("reference hash lengths")));
    };
    let binding = CountIndexBinding {
        tenant_hash: req.tenant.0,
        signal: ravel_commit::signal::to_proto(Signal::Logs) as u32,
        shard: group.shard,
        ingest_hour: group.ingest_hour,
        input_set_hash,
    };
    let key = match didx::cidx_key(
        &req.tenant.0,
        Signal::Logs.key_prefix(),
        group.shard,
        group.ingest_hour,
        &input_set_hash,
        &blake3,
    ) {
        Ok(key) => key,
        Err(e) => return Ok(Err(e.into())),
    };
    let size = reference.size;
    if size == 0 {
        return Ok(Err(Refusal::corrupt("reference names an empty object")));
    }

    let (parsed, _tail_held) = match read_tail(
        req.store,
        &key,
        size,
        &binding,
        req.budget,
        index_accounting,
        stop,
    )
    .await
    {
        Ok(parsed) => parsed,
        Err(refusal) => return Ok(Err(refusal)),
    };

    // Decision 4 (a), on the group as resolved, before any window pruning.
    let listed: Vec<[u8; 32]> = parsed.objects.iter().map(|o| o.content_hash).collect();
    if !group.served_set_equals_objects(&listed) {
        return Ok(Err(Refusal::plain(CountIndexOutcome::Stale)));
    }

    // Decision 4 (c) against the snapshot: the header's input_set_hash, which
    // the codec matched to the reference's, is the one every served part of
    // the group carries. After the stale check, so each of them is listed.
    for &i in segments {
        let s = &req.snapshot.segments[i];
        if let SegmentLevel::L1 {
            input_set_hash: served,
            ..
        } = s.level
            && served != input_set_hash
        {
            return Ok(Err(Refusal::corrupt(format!(
                "the snapshot's input_set_hash for {} is not the index header's",
                s.data_object_key
            ))));
        }
    }

    let Some(block) = parsed.dict_block_for(req.token.as_bytes()) else {
        return Ok(Err(Refusal::plain(CountIndexOutcome::Unindexed)));
    };
    let _dict_held = match reserve(
        req.budget,
        block.range.end.saturating_sub(block.range.start),
        "DICT block",
    ) {
        Ok(held) => held,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let dict_bytes = match get_range(
        req.store,
        &key,
        GetRange::Range(block.range.start, block.range.end),
        index_accounting,
        stop,
    )
    .await
    {
        Ok(got) => got.data,
        Err(e) => return Ok(Err(store_refusal(e))),
    };
    let entry = match parsed.lookup_term(&block, &dict_bytes, req.token.as_bytes()) {
        Ok(Some(entry)) => entry,
        Ok(None) => return Ok(Err(Refusal::plain(CountIndexOutcome::Unindexed))),
        Err(e) => return Ok(Err(e.into())),
    };

    let objects = place_objects(req, group, &parsed, segments);
    let (min, max) = objects.bounds.unwrap_or((1, 0));
    let erasure_pending = overlaps_pending(min, max, &req.snapshot.pending_erasure);

    let mut decision = Decision {
        outcome: if erasure_pending {
            CountIndexOutcome::ErasurePending
        } else {
            CountIndexOutcome::Covered
        },
        covered_rows: 0,
        used_rows_total: false,
        handled: objects.placed.iter().map(|p| p.segment).collect(),
        scan: Vec::new(),
        verify: Vec::new(),
        index_reads: ReadFigures::default(),
        skip_idx_reads: ReadFigures::default(),
        detail: None,
    };

    // Forced objects are listed level-1 parts that are not folded: never
    // covered, scanned whole unless wholly outside the window.
    for p in &objects.placed {
        let s = &req.snapshot.segments[p.segment];
        if p.place == Place::Forced
            && !req
                .window
                .disjoint_span(s.min_event_ts_ns, s.max_event_ts_ns)
        {
            decision.scan.push(ScanItem {
                segment: p.segment,
                blocks: ScanBlocks::All,
            });
        }
    }

    if !erasure_pending && objects.whole_output_inside {
        decision.covered_rows = entry.rows_total;
        decision.used_rows_total = true;
        return Ok(Ok(decision));
    }

    let needs_counts = objects
        .placed
        .iter()
        .any(|p| matches!(p.place, Place::Inside | Place::Straddling));
    if !needs_counts {
        return Ok(Ok(decision));
    }
    let counts = match read_payload(
        req.store,
        &key,
        &parsed,
        &entry,
        req.budget,
        index_accounting,
        stop,
    )
    .await
    {
        Ok(counts) => counts,
        Err(refusal) => return Ok(Err(refusal)),
    };

    // SKIP_IDX of every straddling object, whatever its size, checked against
    // OBJECTS before either path below uses any object's ordinals: a wrong
    // block count here shifts every later object's ordinals too.
    let mut skips: Vec<Option<SkipIndex>> = Vec::with_capacity(objects.placed.len());
    for p in &objects.placed {
        if p.place != Place::Straddling {
            skips.push(None);
            continue;
        }
        let seg_ref = &req.snapshot.segments[p.segment];
        if stop.stopped() {
            return Err(CountIndexReadError::Refused);
        }
        let skip = req
            .fetcher
            .fetch_skip_index_any_size(seg_ref, req.tenant, skip_accounting)
            .await;
        stop.after_read()
            .map_err(|_| CountIndexReadError::Refused)?;
        let skip = skip?;
        let listed = p.ordinals.end - p.ordinals.start;
        if skip.l0.len() as u64 != listed {
            return Ok(Err(Refusal::corrupt(format!(
                "SKIP_IDX of {} holds {} blocks, OBJECTS {listed}",
                seg_ref.data_object_key,
                skip.l0.len()
            ))));
        }
        skips.push(Some(skip));
    }

    if erasure_pending {
        for (p, skip) in objects.placed.iter().zip(&skips) {
            if !matches!(p.place, Place::Inside | Place::Straddling) {
                continue;
            }
            // A straddling object's SKIP_IDX is already read: a block wholly
            // outside the window holds no row the verify would keep.
            let blocks: Vec<usize> = counts
                .in_range(&p.ordinals)
                .map(|(ordinal, _)| (ordinal - p.ordinals.start) as usize)
                .filter(|&j| {
                    skip.as_ref()
                        .and_then(|s| s.l0.get(j))
                        .is_none_or(|b| !req.window.disjoint_span(b.min_ts, b.max_ts))
                })
                .collect();
            if !blocks.is_empty() {
                decision.verify.push(VerifyItem {
                    segment: p.segment,
                    blocks,
                    listed_blocks: p.ordinals.end - p.ordinals.start,
                    output: 0,
                });
            }
        }
        return Ok(Ok(decision));
    }

    let mut rows = 0u64;
    for (p, skip) in objects.placed.iter().zip(&skips) {
        match p.place {
            Place::Inside => {
                rows = rows.saturating_add(counts.in_range(&p.ordinals).map(|(_, r)| r).sum());
            }
            Place::Straddling => {
                let Some(skip) = skip else {
                    return Ok(Err(Refusal::corrupt(
                        "a straddling object with no SKIP_IDX",
                    )));
                };
                let mut edge = Vec::new();
                for (j, b) in skip.l0.iter().enumerate() {
                    if req.window.contains_span(b.min_ts, b.max_ts) {
                        rows = rows.saturating_add(counts.at(p.ordinals.start + j as u64));
                    } else if !req.window.disjoint_span(b.min_ts, b.max_ts) {
                        edge.push(j);
                    }
                }
                if !edge.is_empty() {
                    decision.scan.push(ScanItem {
                        segment: p.segment,
                        blocks: ScanBlocks::Blocks(edge),
                    });
                }
            }
            Place::Outside | Place::Forced => {}
        }
    }
    decision.covered_rows = rows;
    Ok(Ok(decision))
}

/// Whether any listed `.dreq` may overlap an output whose live event-time
/// bounds are `[min, max]`: the rewrite's own selection. `min > max` is an
/// output with no served segment, which only a windowless request overlaps.
fn overlaps_pending(min: i64, max: i64, pending: &[ErasureRequest]) -> bool {
    pending
        .iter()
        .any(|request| ravel_maintain::erasure_rewrite::bucket_may_overlap(min, max, request))
}

/// Tail read, then the one `NeedMore` the codec may ask for, each reserved
/// through `budget` before its GET. The guards come back with the parsed
/// tail, which holds what they reserve, for the caller to keep while it uses
/// it.
async fn read_tail(
    store: &dyn ObjectStoreBackend,
    key: &str,
    size: u64,
    binding: &CountIndexBinding,
    budget: Option<&dyn LeafDecodeBudget>,
    accounting: &QueryAccounting,
    stop: &ReadStop<'_>,
) -> Result<(ParsedTail, Vec<LeafDecodeGuard>), Refusal> {
    let tail_len = TAIL_READ_BYTES.min(size);
    let mut held: Vec<LeafDecodeGuard> = reserve(budget, tail_len, "tail")?.into_iter().collect();
    let got = get_range(store, key, GetRange::Suffix(tail_len), accounting, stop)
        .await
        .map_err(store_refusal)?;
    if got.total_size != size {
        return Err(Refusal::corrupt(format!(
            "object of {} bytes, the reference says {size}",
            got.total_size
        )));
    }
    let tail = got.data;
    let range = match didx::parse_tail(&tail, size, binding)? {
        TailRead::Parsed(parsed) => return Ok((*parsed, held)),
        TailRead::NeedMore(range) => range,
    };
    // `parse_tail` refuses a range over `MAX_NEED_MORE_BYTES`, so this
    // reservation is bounded: the range, and the range joined to the tail.
    let more_len = range.end.saturating_sub(range.start);
    held.extend(reserve(
        budget,
        more_len.saturating_mul(2).saturating_add(tail.len() as u64),
        "NeedMore",
    )?);
    let more = get_range(
        store,
        key,
        GetRange::Range(range.start, range.end),
        accounting,
        stop,
    )
    .await
    .map_err(store_refusal)?;
    let mut joined = Vec::with_capacity(more.data.len() + tail.len());
    joined.extend_from_slice(&more.data);
    joined.extend_from_slice(&tail);
    match didx::parse_tail(&joined, size, binding)? {
        TailRead::Parsed(parsed) => Ok((*parsed, held)),
        TailRead::NeedMore(_) => Err(Refusal::corrupt("a second NeedMore")),
    }
}

/// A term's decoded per-block counts, ascending by ordinal, and the
/// reservation that holds them.
struct Counts {
    pairs: Vec<(u64, u64)>,
    _held: Option<LeafDecodeGuard>,
}

impl Counts {
    fn in_range(&self, r: &Range<u64>) -> impl Iterator<Item = (u64, u64)> + '_ {
        let start = self.pairs.partition_point(|(b, _)| *b < r.start);
        let end = self.pairs.partition_point(|(b, _)| *b < r.end);
        self.pairs[start..end].iter().copied()
    }

    fn at(&self, ordinal: u64) -> u64 {
        self.pairs
            .binary_search_by_key(&ordinal, |(b, _)| *b)
            .map_or(0, |i| self.pairs[i].1)
    }
}

async fn read_payload(
    store: &dyn ObjectStoreBackend,
    key: &str,
    parsed: &ParsedTail,
    entry: &DictEntry,
    budget: Option<&dyn LeafDecodeBudget>,
    accounting: &QueryAccounting,
    stop: &ReadStop<'_>,
) -> Result<Counts, Refusal> {
    let range = parsed.payload_range(entry);
    if range.is_empty() {
        return Err(Refusal::corrupt("an empty payload"));
    }
    let total_blocks = parsed.meta().total_blocks;
    let cap = payload_cap(total_blocks);
    if entry.payload_len > cap {
        return Err(Refusal::corrupt(format!(
            "a payload of {} bytes, at most {cap} over {total_blocks} blocks",
            entry.payload_len
        )));
    }
    // The payload's bytes, then its decoded `(block, rows)` pairs, at most
    // one per block the entry's `df` names.
    let decoded = entry
        .df
        .min(total_blocks)
        .saturating_mul(std::mem::size_of::<(u64, u64)>() as u64);
    let held = reserve(budget, entry.payload_len.saturating_add(decoded), "payload")?;
    let got = get_range(
        store,
        key,
        GetRange::Range(range.start, range.end),
        accounting,
        stop,
    )
    .await
    .map_err(store_refusal)?;
    let stream: CountStream = parsed.decode_payload(&got.data, entry)?;
    let pairs: Vec<(u64, u64)> = stream
        .iter()
        .collect::<Result<_, _>>()
        .map_err(|e| Refusal::corrupt(format!("PAYLOAD counts: {e}")))?;
    Ok(Counts { pairs, _held: held })
}

/// Where one listed object stands against the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// Every row inside: summed over its ordinal range.
    Inside,
    /// No row inside: adds nothing.
    Outside,
    /// Some rows inside, or no usable bounds: its SKIP_IDX, read at any
    /// object size, decides per block.
    Straddling,
    /// A level-1 part the resolve did not serve from folded parts: scanned.
    Forced,
}

struct Placed {
    segment: usize,
    ordinals: Range<u64>,
    place: Place,
}

struct Placement {
    placed: Vec<Placed>,
    /// The output's live event-time bounds over its served segments, `None`
    /// when the snapshot serves none of them.
    bounds: Option<(i64, i64)>,
    /// Every listed object is served and wholly inside the window, and none
    /// is forced: `rows_total` is the answer.
    whole_output_inside: bool,
}

/// Places each listed object against the window. A listed object the
/// snapshot does not serve (the resolve pruned it by event time) adds
/// nothing, as the scan of the snapshot would not read it either.
fn place_objects(
    req: &CountIndexRequest<'_>,
    group: &CountIndexGroup<'_>,
    parsed: &ParsedTail,
    segments: &[usize],
) -> Placement {
    let mut by_hash: HashMap<[u8; 32], usize> = HashMap::with_capacity(segments.len());
    let mut bounds: Option<(i64, i64)> = None;
    for &i in segments {
        let s = &req.snapshot.segments[i];
        by_hash.entry(s.content_hash).or_insert(i);
        // A segment with no usable bounds may hold a row at any time.
        let (min, max) = if s.min_event_ts_ns <= s.max_event_ts_ns {
            (s.min_event_ts_ns, s.max_event_ts_ns)
        } else {
            (i64::MIN, i64::MAX)
        };
        bounds = Some(match bounds {
            None => (min, max),
            Some((lo, hi)) => (lo.min(min), hi.max(max)),
        });
    }
    let mut whole_output_inside = true;
    let mut placed = Vec::with_capacity(parsed.objects.len());
    for (object, ordinals) in parsed.objects.iter().zip(parsed.object_block_ranges()) {
        let Some(&segment) = by_hash.get(&object.content_hash) else {
            whole_output_inside = false;
            continue;
        };
        let s = &req.snapshot.segments[segment];
        let place = if group
            .other_hashes
            .binary_search(&object.content_hash)
            .is_ok()
        {
            Place::Forced
        } else if req
            .window
            .contains_span(s.min_event_ts_ns, s.max_event_ts_ns)
        {
            Place::Inside
        } else if req
            .window
            .disjoint_span(s.min_event_ts_ns, s.max_event_ts_ns)
        {
            Place::Outside
        } else {
            Place::Straddling
        };
        if place != Place::Inside {
            whole_output_inside = false;
        }
        placed.push(Placed {
            segment,
            ordinals,
            place,
        });
    }
    Placement {
        placed,
        bounds,
        whole_output_inside,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_token_is_one_token() {
        assert_eq!(
            QueryToken::from_word("ERROR!").map(|t| t.0),
            Some(b"error".to_vec())
        );
        assert_eq!(QueryToken::from_word(""), None);
        assert_eq!(QueryToken::from_word("failed order"), None);
        let long = "a".repeat(70);
        assert_eq!(
            QueryToken::from_word(&long).map(|t| t.0.len()),
            Some(ravel_codec::tokenizer::TOKEN_MAX_BYTES)
        );
    }

    #[test]
    fn window_bounds_are_exact() {
        let closed = TsWindow {
            lower: Bound::Included(10),
            upper: Bound::Included(20),
        };
        let open = TsWindow {
            lower: Bound::Excluded(10),
            upper: Bound::Excluded(20),
        };
        assert!(closed.contains_span(10, 20));
        assert!(!open.contains_span(10, 20));
        assert!(open.contains_span(11, 19));
        assert!(!closed.disjoint_span(20, 30));
        assert!(open.disjoint_span(20, 30));
        assert!(open.disjoint_span(0, 10));
        assert!(!open.disjoint_span(0, 11));
        assert!(TsWindow::UNBOUNDED.contains_span(i64::MIN, i64::MAX));
        assert!(closed.contains(10) && !open.contains(10));
        // No usable bounds: neither contained nor disjoint, for any window.
        for w in [closed, open, TsWindow::UNBOUNDED] {
            for (min, max) in [(15, 12), (30, 0), (5, 4), (i64::MAX, i64::MIN)] {
                assert!(!w.contains_span(min, max), "{w:?} {min} {max}");
                assert!(!w.disjoint_span(min, max), "{w:?} {min} {max}");
            }
        }
    }

    #[test]
    fn intersect_takes_the_tighter_end_and_open_on_ties() {
        let w = |lower, upper| TsWindow { lower, upper };
        use Bound::{Excluded as X, Included as I, Unbounded as U};
        let cases = [
            (w(U, U), w(I(10), X(20)), w(I(10), X(20))),
            (w(I(10), I(20)), w(X(10), X(20)), w(X(10), X(20))),
            (w(X(10), X(20)), w(I(10), I(20)), w(X(10), X(20))),
            (w(I(12), I(30)), w(X(10), X(20)), w(I(12), X(20))),
            (w(I(5), U), w(U, I(8)), w(I(5), I(8))),
        ];
        for (a, b, want) in cases {
            assert_eq!(a.intersect(&b), want, "{a:?} {b:?}");
            assert_eq!(b.intersect(&a), want, "{b:?} {a:?}");
        }
    }

    #[test]
    fn outcome_names_are_the_adr_reasons() {
        let names: Vec<&str> = CountIndexOutcome::ALL.iter().map(|o| o.name()).collect();
        assert_eq!(
            names,
            [
                "missing",
                "corrupt",
                "stale",
                "overlapping",
                "incompatible",
                "unindexed",
                "erasure_pending",
                "covered",
                "not_collected",
                "reservation_refused"
            ]
        );
        for (i, o) in CountIndexOutcome::ALL.iter().enumerate() {
            assert_eq!(o.index(), i);
        }
    }

    #[test]
    fn counts_in_range_and_at() {
        let c = Counts {
            pairs: vec![(0, 2), (2, 1), (5, 4)],
            _held: None,
        };
        assert_eq!(
            c.in_range(&(0..3)).collect::<Vec<_>>(),
            vec![(0, 2), (2, 1)]
        );
        assert_eq!(c.in_range(&(3..5)).count(), 0);
        assert_eq!(c.at(5), 4);
        assert_eq!(c.at(4), 0);
    }
}
