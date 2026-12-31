//! Per-phase split of [`QueryAccounting`] (issue #796, split out of ADR-0044's
//! pooled handle to unblock #835's diagnosis: one statement issued 18,937 GETs
//! against a 3,469-object tenant and the pooled counter could not say which
//! phase issued them).
//!
//! [`PhaseAccounting`] wraps independent, unmodified
//! [`QueryAccounting`] handles, one per [`QueryPhase`], rather than adding
//! per-phase fields to `QueryAccounting` itself: that type lives in
//! `ravel-types`, outside this crate's assigned scope for issue #796, and its
//! existing funnels (`ravel-catalog`'s `guarded_get`/`guarded_list_all`, this
//! crate's `fetcher`/`log_fetcher`) already decide, at each call site, which
//! `QueryAccounting` instance a GET is recorded against. Handing that call
//! site the phase's own handle achieves the same per-phase split without an
//! in-place change to a type another crate also owns.
//!
//! # Phase boundaries
//!
//! Matches `docs/query-engine.md`'s own vocabulary:
//!
//! - [`QueryPhase::Resolve`]: the catalog snapshot resolve's commit-record
//!   GETs (`Catalog::resolve_pruned_with_generations` and friends).
//! - [`QueryPhase::Plan`]: footer/skip-index probing to build a fetch plan
//!   (`SegmentFetcher::open_segment`, `LogSegmentFetcher::plan_segment`).
//! - [`QueryPhase::Probe`]: segment catalog fetch -- whole-object, sparse
//!   catalog-probe, or whole-object-fallback (`SegmentFetcher::decode_selected`).
//! - [`QueryPhase::Scan`]: the actual block/page/chunk data reads
//!   (`SegmentFetcher::fetch_pages`,
//!   `LogSegmentFetcher::scan_accounted_with_tenant`).
//! - [`QueryPhase::KeyIndex`]: the KEY_IDX prefix and bucket reads of a
//!   trace_id lookup (`SpanSegmentFetcher`'s ranged trace path).
//! - [`QueryPhase::Fetch`]: TopK late materialization's phase-2 row fetch of
//!   the winners (ADR-0774, issue #797) -- every probe, footer, section and
//!   page read the winners' row fetch issues, through
//!   `LogSegmentFetcher::scan_accounted_with_tenant_subset` on
//!   [`ProbePhase::Fetch`](crate::log_fetcher::ProbePhase::Fetch). Phase 1 (the
//!   ordinary scan) keeps charging [`QueryPhase::Scan`].
//! - [`QueryPhase::Rollup`]: the manifest and rollup-part reads of the exact
//!   rollup tier (ADR-0118 decision (c)). Rollups are not read yet, so nothing
//!   charges it. The raw hours of a statement that a rollup answers in part
//!   stay in the phases above, so the two tiers' costs are not pooled.
//!
//! Decode (turning fetched bytes into typed samples/rows) is deliberately not
//! a phase here: it issues no store request, so it has no request or
//! wire-byte counters to attribute. Its own byte figures
//! (`decompressed_bytes`, `page_bytes_fetched`/`page_bytes_decoded`) stay on
//! whichever handle a decode call site is passed -- by convention the
//! [`QueryPhase::Scan`] handle, since decode always follows a scan in this
//! crate's fetch pipelines -- and are never summed into a phase's request or
//! wire-byte totals.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ravel_logseg::decoded_cache::DecodedCacheCounters;
use ravel_object_store::get_latency::GetPhase;
use ravel_types::accounting::{
    ACCOUNTED_OP_COUNT, AccessIntent, AccountedOp, QueryAccounting, QueryAccountingSnapshot,
};

use crate::distrib::codec::{WorkerPhase, WorkerSliceReport};
use crate::fetcher::DictionaryProbeGates;
use crate::refetch::{RefetchCounts, RefetchPartition, RefetchScope, RefetchTracker};
use crate::timings::QueryTimings;

/// The phases a query's object-store cost is split across (issue #796). See
/// the [module docs](self) for what each phase covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryPhase {
    /// Catalog snapshot resolve.
    Resolve,
    /// Footer/skip-index probing to build a fetch plan.
    Plan,
    /// Segment catalog fetch (whole-object, sparse probe, or fallback).
    Probe,
    /// Block/page/chunk data reads.
    Scan,
    /// The per-object KEY_IDX reads of a key lookup (ADR-2707 decision 5,
    /// tier 1): the section's `[0, prefix_len)` and at most one bucket.
    KeyIndex,
    /// TopK late materialization's phase 2 (ADR-0774, issue #797): the row
    /// fetch of the winners. Every probe, footer, section and page read the
    /// row fetch issues over the winners' blocks lands here, apart from the
    /// ordinary scan (phase 1), so fetch amplification is attributable from one
    /// statement rather than by subtracting a second proxy statement. A
    /// statement with no late materialization never writes it.
    Fetch,
    /// The exact rollup tier's own reads (ADR-0118 decision (c)): the rollup
    /// manifest and the rollup parts. No code reads a rollup yet, so nothing
    /// charges it and it is zero on every query.
    Rollup,
}

impl QueryPhase {
    /// Every phase, in the fixed order [`PhaseAccountingSnapshot`]'s fields
    /// and [`PhaseAccounting::snapshot`] agree on.
    pub const ALL: [QueryPhase; 7] = [
        QueryPhase::Resolve,
        QueryPhase::Plan,
        QueryPhase::Probe,
        QueryPhase::Scan,
        QueryPhase::KeyIndex,
        QueryPhase::Fetch,
        QueryPhase::Rollup,
    ];

    /// Stable name for a report table column or a JSON key, exactly the
    /// `stats.phases` key (`keyIndex` is camelCase, the rest lower-case).
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            QueryPhase::Resolve => "resolve",
            QueryPhase::Plan => "plan",
            QueryPhase::Probe => "probe",
            QueryPhase::Scan => "scan",
            QueryPhase::KeyIndex => "keyIndex",
            QueryPhase::Fetch => "fetch",
            QueryPhase::Rollup => "rollup",
        }
    }

    /// This phase's position in [`Self::ALL`], which is also its slot in
    /// [`PhaseWireByteCounter`]'s array.
    #[must_use]
    pub fn index(self) -> usize {
        match self {
            QueryPhase::Resolve => 0,
            QueryPhase::Plan => 1,
            QueryPhase::Probe => 2,
            QueryPhase::Scan => 3,
            QueryPhase::KeyIndex => 4,
            QueryPhase::Fetch => 5,
            QueryPhase::Rollup => 6,
        }
    }
}

/// The phase a fetcher's store GETs are timed under (issue #2976): a fetcher
/// wraps the future that issues a GET with
/// [`InGetPhase::in_get_phase`](ravel_object_store::get_latency::InGetPhase)
/// and the instrumented store reads it back. The store's latency histogram has
/// no key-index slot, so a KEY_IDX read is timed with the other metadata reads
/// under `probe`.
impl From<QueryPhase> for GetPhase {
    fn from(phase: QueryPhase) -> Self {
        match phase {
            QueryPhase::Resolve => GetPhase::Resolve,
            QueryPhase::Plan => GetPhase::Plan,
            QueryPhase::Probe | QueryPhase::KeyIndex => GetPhase::Probe,
            // Phase 2 is a data read: its GETs time under the scan latency
            // bucket, since the store's histogram has no fetch slot (the same
            // reason KEY_IDX reads time under `probe`). It has no rollup slot
            // either, and a rollup part holds the hour rows an answer is
            // computed from, so a rollup read times as a data read too.
            QueryPhase::Scan | QueryPhase::Fetch | QueryPhase::Rollup => GetPhase::Scan,
        }
    }
}

/// Accumulating per-[`QueryPhase`] count of WIRE bytes -- bytes a store GET
/// actually transferred -- across every read one fetcher served (issue #913).
///
/// # Why this is not a field on `QueryAccounting`
///
/// `QueryAccounting` already totals wire bytes per operation kind, but it is
/// one pooled handle per query: `ravel-sql`'s executor creates a single
/// `QueryAccounting` per attempt and hands the same handle to the catalog
/// resolve, the plan reads, and the scan reads alike, so the pooled total
/// cannot say which phase moved the bytes. [`PhaseAccounting`] solves that by
/// handing each phase its own handle, but only the callers that already thread
/// one can use it, and the SQL read path threads the pooled handle instead.
/// This counter is the channel that reaches a caller which cannot change that
/// threading: it is owned by the fetcher, shared by every clone, and read the
/// same way `ravel_query::ProbeMissCounter` is -- [`snapshot`](Self::snapshot)
/// before and after one execution, then
/// [`PhaseWireByteCounts::saturating_sub`].
///
/// # What lands where
///
/// The phase a byte is charged to is the phase of the request that moved it,
/// decided at the GET call site. For the RLOG read path
/// (`ravel_query::ReadPhases`):
///
/// - [`QueryPhase::Plan`]: every GET a planning read issues -- the footer probe,
///   the footer chase, SKIP_IDX/PAGE_DIR/FIELD_DIR, and the whole-object plan
///   fallback. A planning read fetches no block data, so all of its bytes are
///   plan bytes.
/// - [`QueryPhase::Probe`]: the metadata GETs of a phase-1 (scan) DATA read
///   (`ReadPhases::SCAN`) -- its suffix probe, footer chase, SKIP_IDX,
///   PAGE_DIR, STREAM_DIR and FIELD_DIR (at the object's front only in objects
///   written before the ADR-0699 amendment of 2026-10-24), BLOOM and POSTINGS,
///   and the object's trailing bytes.
/// - [`QueryPhase::Scan`]: the BLOCKS-section data ranges of a phase-1 data
///   read, and a whole-object GET it issued to obtain block data.
/// - [`QueryPhase::Fetch`]: every GET of late materialization's phase-2 row
///   fetch (`ReadPhases::FETCH`), its metadata GETs and its BLOCKS ranges
///   alike, so this phase's figure cannot be split into the two.
/// - [`QueryPhase::Resolve`]: never written by the RLOG read path. The catalog
///   snapshot resolve's commit-record GETs are issued by `ravel-catalog`, which
///   has no handle on this counter.
///
/// The RSPAN ranged trace read (`SpanSegmentFetcher`, a data read) follows the
/// same rule: its tail probe, footer chase and SKIP_IDX/BLOOM section reads
/// are [`QueryPhase::Probe`], its KEY_IDX prefix and bucket reads are
/// [`QueryPhase::KeyIndex`], each block run is [`QueryPhase::Scan`].
///
/// Cache hits move no bytes over the wire and are recorded here as nothing at
/// all; they stay on `QueryAccounting::cache_bytes`, which is a different
/// quantity from every figure in this type.
#[derive(Debug, Clone, Default)]
pub struct PhaseWireByteCounter(Arc<PhaseWireByteInner>);

#[derive(Debug, Default)]
struct PhaseWireByteInner {
    /// One slot per [`QueryPhase`], indexed by [`QueryPhase::index`].
    phases: [AtomicU64; QueryPhase::ALL.len()],
    /// GET REQUEST count per phase, same indexing. Recorded beside the byte
    /// charge at every fetch site, so the two figures describe the same GETs
    /// (issue #857: a per-phase byte split whose request counts stay pooled
    /// cannot say whether a phase is few large reads or many small ones).
    requests: [AtomicU64; QueryPhase::ALL.len()],
}

impl PhaseWireByteCounter {
    /// New counter with every phase at zero.
    #[must_use]
    pub fn new() -> Self {
        PhaseWireByteCounter::default()
    }

    /// Add `bytes` wire bytes to `phase`. Called from the same place the same
    /// bytes are recorded onto a `QueryAccounting` handle, so the two channels
    /// cannot drift: every byte this counter holds is also in that handle's
    /// GET total, and the per-phase figures sum back to it.
    pub fn record(&self, phase: QueryPhase, bytes: u64) {
        self.0.phases[phase.index()].fetch_add(bytes, Ordering::Relaxed);
        // One call here is one store GET (the fetch sites call once per
        // request), so the request count rides the same call and cannot
        // drift from the byte charge.
        self.0.requests[phase.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Point-in-time copy of every phase's total.
    #[must_use]
    pub fn snapshot(&self) -> PhaseWireByteCounts {
        let mut out = PhaseWireByteCounts::default();
        for phase in QueryPhase::ALL {
            out.phases[phase.index()] = self.0.phases[phase.index()].load(Ordering::Relaxed);
            out.requests[phase.index()] = self.0.requests[phase.index()].load(Ordering::Relaxed);
        }
        out
    }
}

/// Point-in-time copy of a [`PhaseWireByteCounter`]'s per-phase totals
/// (issue #913). Every figure is WIRE bytes: what a store GET transferred,
/// including a coalesced run's unwanted bytes and any retry. Never stored
/// bytes, never decompressed bytes, and never cache-served bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhaseWireByteCounts {
    /// One slot per [`QueryPhase`], indexed by [`QueryPhase::index`].
    phases: [u64; QueryPhase::ALL.len()],
    /// GET request count per phase, same indexing (issue #857).
    requests: [u64; QueryPhase::ALL.len()],
}

impl PhaseWireByteCounts {
    /// Wire bytes charged to `phase`.
    #[must_use]
    pub fn phase(&self, phase: QueryPhase) -> u64 {
        self.phases[phase.index()]
    }

    /// GET requests charged to `phase` (issue #857): the request count the
    /// byte figure above was accumulated over, recorded by the same call.
    #[must_use]
    pub fn phase_requests(&self, phase: QueryPhase) -> u64 {
        self.requests[phase.index()]
    }

    /// Field-wise difference `self - earlier`: the wire bytes one measured
    /// execution added to a counter that keeps accumulating. Saturating, so a
    /// snapshot pair read out of order reports zero rather than wrapping.
    #[must_use]
    pub fn saturating_sub(&self, earlier: &PhaseWireByteCounts) -> PhaseWireByteCounts {
        let mut out = PhaseWireByteCounts::default();
        for phase in QueryPhase::ALL {
            out.phases[phase.index()] =
                self.phases[phase.index()].saturating_sub(earlier.phases[phase.index()]);
            out.requests[phase.index()] =
                self.requests[phase.index()].saturating_sub(earlier.requests[phase.index()]);
        }
        out
    }

    /// Wire bytes across every phase.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.phases.iter().fold(0u64, |a, b| a.saturating_add(*b))
    }

    /// Sum of every phase's GET request count (issue #857).
    #[must_use]
    pub fn total_requests(&self) -> u64 {
        self.requests.iter().fold(0u64, |a, b| a.saturating_add(*b))
    }
}

/// The plan phase's RLOG wire bytes and GETs split by what they read (issue
/// #5064). Every figure is WIRE bytes of live store GETs; cache-served bytes
/// are in none of them.
///
/// - Tail-section bytes: the suffix probe, a footer chase, and the FOOTER,
///   FIELD_DIR, STREAM_DIR, PAGE_DIR, SKIP_IDX, BLOOM and POSTINGS ranges a
///   plan reads, less any bytes coalescing bridged between them.
/// - Whole-object bytes: what the whole-object plan fallback read to get
///   block data: a whole-object (or covering) GET, or, on its ranged route,
///   the BLOCKS ranges of every column of the candidate blocks, less any bytes
///   coalescing bridged between them.
/// - Bridged bytes: bytes inside a coalesced GET that no wanted range asked
///   for, which the fetch policy's gap (ADR-2414) read to save a request.
///
/// For a plan read the three byte figures sum to its plan wire bytes. The
/// GET figures split the same GETs into tail-section and whole-object GETs;
/// `bridged_gets` counts those of them that bridged any bytes, so it overlaps
/// the other two. KEY_IDX reads are the [`QueryPhase::KeyIndex`] phase's, not
/// the plan's, and a plan-phase GET outside an RLOG plan read (a logs
/// `.cstat` load) is in none of these figures.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PlanWireSplit {
    pub tail_section_bytes: u64,
    pub tail_section_gets: u64,
    pub whole_object_bytes: u64,
    pub whole_object_gets: u64,
    pub bridged_bytes: u64,
    pub bridged_gets: u64,
}

impl PlanWireSplit {
    /// Field-wise saturating sum.
    #[must_use]
    pub fn saturating_add(&self, other: &PlanWireSplit) -> PlanWireSplit {
        PlanWireSplit {
            tail_section_bytes: self
                .tail_section_bytes
                .saturating_add(other.tail_section_bytes),
            tail_section_gets: self
                .tail_section_gets
                .saturating_add(other.tail_section_gets),
            whole_object_bytes: self
                .whole_object_bytes
                .saturating_add(other.whole_object_bytes),
            whole_object_gets: self
                .whole_object_gets
                .saturating_add(other.whole_object_gets),
            bridged_bytes: self.bridged_bytes.saturating_add(other.bridged_bytes),
            bridged_gets: self.bridged_gets.saturating_add(other.bridged_gets),
        }
    }

    /// The three byte figures summed: the plan wire bytes they split.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.tail_section_bytes
            .saturating_add(self.whole_object_bytes)
            .saturating_add(self.bridged_bytes)
    }
}

/// The running [`PlanWireSplit`] of one [`PhaseAccounting`], shared by its
/// clones.
#[derive(Debug, Default)]
struct PlanWireCounter {
    tail_section_bytes: AtomicU64,
    tail_section_gets: AtomicU64,
    whole_object_bytes: AtomicU64,
    whole_object_gets: AtomicU64,
    bridged_bytes: AtomicU64,
    bridged_gets: AtomicU64,
}

impl PlanWireCounter {
    fn add(&self, split: &PlanWireSplit) {
        for (slot, value) in [
            (&self.tail_section_bytes, split.tail_section_bytes),
            (&self.tail_section_gets, split.tail_section_gets),
            (&self.whole_object_bytes, split.whole_object_bytes),
            (&self.whole_object_gets, split.whole_object_gets),
            (&self.bridged_bytes, split.bridged_bytes),
            (&self.bridged_gets, split.bridged_gets),
        ] {
            slot.fetch_add(value, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> PlanWireSplit {
        PlanWireSplit {
            tail_section_bytes: self.tail_section_bytes.load(Ordering::Relaxed),
            tail_section_gets: self.tail_section_gets.load(Ordering::Relaxed),
            whole_object_bytes: self.whole_object_bytes.load(Ordering::Relaxed),
            whole_object_gets: self.whole_object_gets.load(Ordering::Relaxed),
            bridged_bytes: self.bridged_bytes.load(Ordering::Relaxed),
            bridged_gets: self.bridged_gets.load(Ordering::Relaxed),
        }
    }
}

/// What one live RLOG GET read, for [`ProbeWireSplit`] (issue #5121).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireKind {
    /// A read the object's footer, already parsed when the GET was charged,
    /// places entirely outside BLOCKS: a tail section such as SKIP_IDX or
    /// PAGE_DIR, or a coalesced run of them.
    TailSection,
    /// A GET of the whole object (a suffix probe as long as the object
    /// included), or one range GET of the chunked whole-object re-read a
    /// version refusal settles against the content hash.
    WholeObject,
    /// Every other read: a BLOCKS range, a range that shares any byte with
    /// BLOCKS, and a shorter-than-the-object read charged before the footer
    /// that locates BLOCKS was parsed (the suffix probe and a footer chase).
    Other,
}

/// The probe phase's RLOG wire bytes and GETs split by what they read (issue
/// #5121), the probe counterpart of [`PlanWireSplit`]. Every figure is WIRE
/// bytes of live store GETs a [`QueryPhase::Probe`] read issued; cache-served
/// bytes are in none of them. Each GET lands in exactly one [`WireKind`], so
/// the three byte figures sum to the probe-labelled RLOG wire bytes of the
/// fetchers carrying a scope from [`PhaseAccounting::refetch_scope`], and the
/// three GET figures to their GETs. A fetcher with no such scope records
/// nothing here.
///
/// The bytes are counted on the accounting handle the read was called with,
/// which on the SQL logs scan is the scan entry's (a data read's metadata
/// GETs are labelled probe on the wire-byte counter but charged to the
/// partition's scan handle), so this split describes bytes inside that
/// entry's GET total.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProbeWireSplit {
    pub tail_section_bytes: u64,
    pub tail_section_gets: u64,
    pub whole_object_bytes: u64,
    pub whole_object_gets: u64,
    pub other_bytes: u64,
    pub other_gets: u64,
}

impl ProbeWireSplit {
    /// Field-wise saturating sum.
    #[must_use]
    pub fn saturating_add(&self, other: &ProbeWireSplit) -> ProbeWireSplit {
        ProbeWireSplit {
            tail_section_bytes: self
                .tail_section_bytes
                .saturating_add(other.tail_section_bytes),
            tail_section_gets: self
                .tail_section_gets
                .saturating_add(other.tail_section_gets),
            whole_object_bytes: self
                .whole_object_bytes
                .saturating_add(other.whole_object_bytes),
            whole_object_gets: self
                .whole_object_gets
                .saturating_add(other.whole_object_gets),
            other_bytes: self.other_bytes.saturating_add(other.other_bytes),
            other_gets: self.other_gets.saturating_add(other.other_gets),
        }
    }

    /// The three byte figures summed: the probe wire bytes they split.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.tail_section_bytes
            .saturating_add(self.whole_object_bytes)
            .saturating_add(self.other_bytes)
    }

    /// The three GET figures summed.
    #[must_use]
    pub fn total_gets(&self) -> u64 {
        self.tail_section_gets
            .saturating_add(self.whole_object_gets)
            .saturating_add(self.other_gets)
    }
}

/// The running [`ProbeWireSplit`] of one [`PhaseAccounting`], shared by its
/// clones and by every [`RefetchScope`] it hands out.
#[derive(Debug, Default)]
pub(crate) struct ProbeWireCounter {
    tail_section_bytes: AtomicU64,
    tail_section_gets: AtomicU64,
    whole_object_bytes: AtomicU64,
    whole_object_gets: AtomicU64,
    other_bytes: AtomicU64,
    other_gets: AtomicU64,
}

impl ProbeWireCounter {
    /// Count one live probe GET of `kind` that returned `bytes` bytes.
    pub(crate) fn record(&self, kind: WireKind, bytes: u64) {
        let (byte_slot, get_slot) = match kind {
            WireKind::TailSection => (&self.tail_section_bytes, &self.tail_section_gets),
            WireKind::WholeObject => (&self.whole_object_bytes, &self.whole_object_gets),
            WireKind::Other => (&self.other_bytes, &self.other_gets),
        };
        byte_slot.fetch_add(bytes, Ordering::Relaxed);
        get_slot.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> ProbeWireSplit {
        ProbeWireSplit {
            tail_section_bytes: self.tail_section_bytes.load(Ordering::Relaxed),
            tail_section_gets: self.tail_section_gets.load(Ordering::Relaxed),
            whole_object_bytes: self.whole_object_bytes.load(Ordering::Relaxed),
            whole_object_gets: self.whole_object_gets.load(Ordering::Relaxed),
            other_bytes: self.other_bytes.load(Ordering::Relaxed),
            other_gets: self.other_gets.load(Ordering::Relaxed),
        }
    }
}

/// The GETs, and their wire bytes, that slice workers reported in their pooled
/// accounting and in no phase the coordinator knows (ADR-5559 decision 4).
///
/// The [`PhaseAccounting`] that holds them also counts them on its scan
/// handle, so a pooled total and a budget check see them. A cost report shows
/// them on a line of their own and takes them out of `scan`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UnattributedGets {
    pub requests: u64,
    pub wire_bytes: u64,
}

impl UnattributedGets {
    /// Field-wise saturating sum.
    #[must_use]
    pub fn saturating_add(&self, other: &UnattributedGets) -> UnattributedGets {
        UnattributedGets {
            requests: self.requests.saturating_add(other.requests),
            wire_bytes: self.wire_bytes.saturating_add(other.wire_bytes),
        }
    }
}

/// `requests` GETs that moved `wire_bytes`, and nothing else.
fn gets_alone(requests: u64, wire_bytes: u64) -> QueryAccountingSnapshot {
    let mut gets = QueryAccountingSnapshot::default();
    gets.s3_requests[AccountedOp::Get.index()] = requests;
    gets.s3_bytes[AccountedOp::Get.index()] = wire_bytes;
    gets
}

/// `counts` with its GET entry replaced by `from`'s.
fn with_get(
    mut counts: [u64; ACCOUNTED_OP_COUNT],
    from: &[u64; ACCOUNTED_OP_COUNT],
) -> [u64; ACCOUNTED_OP_COUNT] {
    counts[AccountedOp::Get.index()] = from[AccountedOp::Get.index()];
    counts
}

/// Independent [`QueryAccounting`] handles, one per [`QueryPhase`]
/// (issue #796). Cheap to clone: each phase handle is itself an `Arc`-backed
/// clone, exactly like `QueryAccounting`, so cloning the whole struct clones
/// `Arc`s and nothing else. Created once per query attempt, alongside
/// the query's other fresh per-attempt state (see `engine.rs`'s
/// `resolve_snapshot_with_retry`), and passed explicitly into every component
/// that touches the object store on that phase's behalf -- never held in a
/// task-local, for the same reason `QueryAccounting` itself is not (see
/// `ravel_types::accounting`'s module docs).
#[derive(Debug, Clone, Default)]
pub struct PhaseAccounting {
    /// One handle per [`QueryPhase`], indexed by [`QueryPhase::index`]. Read
    /// with [`Self::phase`].
    phases: [QueryAccounting; QueryPhase::ALL.len()],
    /// True when the phases above are clones of one shared
    /// `QueryAccounting` (built by [`pooled_over`](Self::pooled_over)),
    /// rather than independent handles. Set once at construction, so
    /// [`pooled_snapshot`](Self::pooled_snapshot) can tell which reduction is
    /// correct without the caller having to remember which constructor built
    /// this handle.
    shared: bool,
    /// This attempt's decoded-column cache counters (ADR-3326), shared by
    /// every scan the attempt opens.
    decoded_cache: Arc<DecodedCacheCounters>,
    /// This attempt's dictionary-first probe gates (issue #3862), one per
    /// selector plan, shared by every sparse catalog probe the attempt runs.
    /// Unarmed unless the PromQL engine arms them.
    dictionary_probe: Arc<DictionaryProbeGates>,
    /// The PromQL request's timings the fetch pipeline charges per-phase
    /// time to (ADR-4802 decision 1). `None` runs no phase timer and reads no
    /// clock.
    timings: Option<Arc<QueryTimings>>,
    /// The plan phase's wire bytes split by what they read (issue #5064),
    /// shared by every clone.
    plan_wire: Arc<PlanWireCounter>,
    /// The probe phase's RLOG wire bytes split by what they read (issue
    /// #5121), shared by every clone and fed through the scopes
    /// [`Self::refetch_scope`] hands out.
    probe_wire: Arc<ProbeWireCounter>,
    /// The bytes and GETs this handle's statement fetched more than once for
    /// one object (issue #5093), shared by every clone. Fed only by a fetcher
    /// given a [`RefetchScope`] from [`Self::refetch_scope`].
    refetch: Arc<RefetchTracker>,
    /// The share of [`Self::scan`]'s GETs and wire bytes that is
    /// [`UnattributedGets`], shared by every clone. Written only by
    /// [`Self::merge_worker_slice`]. A handle of its own, so it saturates as
    /// the phases do.
    unattributed: QueryAccounting,
}

impl PhaseAccounting {
    /// New handle with every phase's every counter at zero, for one query
    /// attempt.
    #[must_use]
    pub fn new() -> Self {
        PhaseAccounting::default()
    }

    /// A handle whose phases are all clones of `accounting`, so every
    /// store call the fetch pipeline charges to any phase lands directly on
    /// that one shared handle -- live, at the instant it is recorded, not in a
    /// per-phase buffer folded in only once the fetch returns.
    ///
    /// The pooled read entry points (`SegmentFetcher::fetch_*_accounted`) use
    /// this. They discard the per-phase split anyway -- they immediately
    /// [`pooled`](Self::pooled) the phase handles back into one -- so sharing
    /// loses nothing, and it lets a query that is timed out or dropped
    /// mid-fetch still show the requests and bytes the in-flight fetch had
    /// already issued, instead of recording that cost only if the fetch runs to
    /// completion. A caller that needs the genuine per-phase split (the PromQL
    /// engine) threads a persistent [`PhaseAccounting::new`] through the whole
    /// query instead and never routes through these pooled wrappers.
    ///
    /// Never fold a handle built this way back through
    /// [`snapshot`](Self::snapshot) and [`pooled`](PhaseAccountingSnapshot::pooled):
    /// its phases are one counter, so pooling its snapshot would count every
    /// request and byte once per phase. Read `accounting.snapshot()` instead.
    #[must_use]
    pub fn pooled_over(accounting: &QueryAccounting) -> Self {
        PhaseAccounting {
            phases: std::array::from_fn(|_| accounting.clone()),
            shared: true,
            decoded_cache: Arc::default(),
            dictionary_probe: Arc::default(),
            timings: None,
            plan_wire: Arc::default(),
            probe_wire: Arc::default(),
            refetch: Arc::default(),
            unattributed: QueryAccounting::new(),
        }
    }

    /// Fold one slice worker's spend in, its GETs and wire bytes phase by
    /// phase (ADR-5559 decision 4).
    ///
    /// `spent` is the slice's pooled accounting and decides how much is
    /// added: the pooled total of this handle grows by exactly `spent`,
    /// whatever `report` says. `report` only says which phase a GET belongs
    /// to. What `spent` holds beyond the report's phases is
    /// [`UnattributedGets`]: every GET of a slice with no report, one under a
    /// phase name this build does not know, and the spend of an attempt that
    /// was abandoned before the one that answered. A report whose phases add
    /// up to more than `spent`, in requests or in bytes, contradicts it, and
    /// none of its split is used.
    ///
    /// Every other counter of `spent` has no split on the wire and is charged
    /// to the scan handle.
    pub(crate) fn merge_worker_slice(
        &self,
        spent: &QueryAccountingSnapshot,
        report: Option<&WorkerSliceReport>,
    ) {
        let requests = spent.s3_requests(AccountedOp::Get);
        let wire_bytes = spent.s3_bytes(AccountedOp::Get);
        let split = |phases: &[Option<WorkerPhase>; QueryPhase::ALL.len()]| {
            phases.iter().flatten().fold((0u64, 0u64), |sum, phase| {
                (
                    sum.0.saturating_add(phase.get_requests),
                    sum.1.saturating_add(phase.get_wire_bytes),
                )
            })
        };
        let phases = report
            .map(|report| report.phases)
            .filter(|phases| {
                let (known_requests, known_bytes) = split(phases);
                known_requests <= requests && known_bytes <= wire_bytes
            })
            .unwrap_or_default();
        let (known_requests, known_bytes) = split(&phases);
        for phase in QueryPhase::ALL {
            if let Some(reported) = phases[phase.index()] {
                self.phase(phase)
                    .merge_snapshot(&gets_alone(reported.get_requests, reported.get_wire_bytes));
            }
        }
        let unattributed = gets_alone(
            requests.saturating_sub(known_requests),
            wire_bytes.saturating_sub(known_bytes),
        );
        self.scan().merge_snapshot(&QueryAccountingSnapshot {
            s3_requests: with_get(spent.s3_requests, &unattributed.s3_requests),
            s3_bytes: with_get(spent.s3_bytes, &unattributed.s3_bytes),
            ..*spent
        });
        self.unattributed.merge_snapshot(&unattributed);
    }

    /// The share of the scan phase's GETs that no known phase claims.
    #[must_use]
    pub fn unattributed(&self) -> UnattributedGets {
        let gets = self.unattributed.snapshot();
        UnattributedGets {
            requests: gets.s3_requests(AccountedOp::Get),
            wire_bytes: gets.s3_bytes(AccountedOp::Get),
        }
    }

    /// This handle, charging per-phase time to `timings`. Clones share it.
    #[must_use]
    pub(crate) fn with_timings(mut self, timings: Option<Arc<QueryTimings>>) -> Self {
        self.timings = timings;
        self
    }

    /// The request timings per-phase time is charged to, if any.
    pub(crate) fn timings(&self) -> Option<&Arc<QueryTimings>> {
        self.timings.as_ref()
    }

    /// Add one plan read's [`PlanWireSplit`] to this handle's running split.
    /// The caller records the same read's GETs on [`Self::plan`], so the split
    /// describes bytes that handle already counts.
    pub fn add_plan_wire(&self, split: &PlanWireSplit) {
        self.plan_wire.add(split);
    }

    /// A scope that reports a fetcher's GETs to this handle's re-fetch
    /// tracker (issue #5093) as issued for `partition` and charged to
    /// `entry`, the phase whose handle ([`Self::phase`]) the caller passes on
    /// every call through the fetcher. The same scope reports the fetcher's
    /// probe-labelled GETs to this handle's [`ProbeWireSplit`] (issue #5121).
    /// Hand it to [`crate::LogSegmentFetcher::with_refetch_scope`] on the
    /// fetcher clone that partition reads through.
    #[must_use]
    pub fn refetch_scope(
        &self,
        entry: QueryPhase,
        partition: Option<RefetchPartition>,
    ) -> RefetchScope {
        RefetchScope::new(Arc::clone(&self.refetch), entry, partition)
            .with_probe_wire(Arc::clone(&self.probe_wire))
    }

    /// This attempt's decoded-column cache counters.
    pub fn decoded_cache(&self) -> &Arc<DecodedCacheCounters> {
        &self.decoded_cache
    }

    /// This attempt's dictionary-first probe gates, one per selector plan.
    pub(crate) fn dictionary_probe(&self) -> &DictionaryProbeGates {
        &self.dictionary_probe
    }

    /// Set the [`AccessIntent`] on every phase handle, so every cache read
    /// the query makes in any phase carries it.
    pub fn set_access_intent(&self, intent: AccessIntent) {
        for phase in &self.phases {
            phase.set_access_intent(intent);
        }
    }

    /// The intent the scan phase reads under, which is the one
    /// [`Self::set_access_intent`] set on every phase.
    #[must_use]
    pub fn access_intent(&self) -> AccessIntent {
        self.scan().access_intent()
    }

    /// The resolve phase's handle.
    #[must_use]
    pub fn resolve(&self) -> &QueryAccounting {
        self.phase(QueryPhase::Resolve)
    }

    /// The plan phase's handle.
    #[must_use]
    pub fn plan(&self) -> &QueryAccounting {
        self.phase(QueryPhase::Plan)
    }

    /// The probe phase's handle.
    #[must_use]
    pub fn probe(&self) -> &QueryAccounting {
        self.phase(QueryPhase::Probe)
    }

    /// The scan phase's handle. Decode call sites downstream of a scan (see
    /// the [module docs](self)) are also passed this handle, for their
    /// decode-only byte counters.
    #[must_use]
    pub fn scan(&self) -> &QueryAccounting {
        self.phase(QueryPhase::Scan)
    }

    /// The key-index phase's handle.
    #[must_use]
    pub fn key_index(&self) -> &QueryAccounting {
        self.phase(QueryPhase::KeyIndex)
    }

    /// The fetch phase's handle: TopK late materialization's phase-2 row fetch
    /// (issue #797). Decode call sites downstream of a phase-2 block read are
    /// passed this handle too, for their decode-only byte counters.
    #[must_use]
    pub fn fetch(&self) -> &QueryAccounting {
        self.phase(QueryPhase::Fetch)
    }

    /// The rollup phase's handle: the manifest and rollup-part reads of the
    /// exact rollup tier (ADR-0118 decision (c)).
    #[must_use]
    pub fn rollup(&self) -> &QueryAccounting {
        self.phase(QueryPhase::Rollup)
    }

    /// The handle for a given phase. Used where a call site's phase is
    /// chosen dynamically rather than named directly.
    #[must_use]
    pub fn phase(&self, phase: QueryPhase) -> &QueryAccounting {
        &self.phases[phase.index()]
    }

    /// Point-in-time copy of every phase's counters.
    #[must_use]
    pub fn snapshot(&self) -> PhaseAccountingSnapshot {
        PhaseAccountingSnapshot {
            resolve: self.resolve().snapshot(),
            plan: self.plan().snapshot(),
            probe: self.probe().snapshot(),
            scan: self.scan().snapshot(),
            key_index: self.key_index().snapshot(),
            fetch: self.fetch().snapshot(),
            rollup: self.rollup().snapshot(),
            plan_wire: self.plan_wire.snapshot(),
            probe_wire: self.probe_wire.snapshot(),
            refetch: self.refetch.snapshot(),
        }
    }

    /// The query-wide pooled total, correct regardless of which constructor
    /// built this handle. A caller that only wants "how much has this query
    /// cost so far" (a running budget check, for instance) should call this
    /// instead of `snapshot().pooled()`.
    ///
    /// [`pooled_over`](Self::pooled_over)'s phases are clones of one shared
    /// `QueryAccounting`, so `snapshot().pooled()` would read that same
    /// underlying counter once per phase and sum it, reporting a multiple of
    /// the real total; this reads it once instead. A [`new`](Self::new)
    /// handle's phases are genuinely independent, so its pooled total is the
    /// real sum of them, exactly what `snapshot().pooled()` already computes.
    #[must_use]
    pub fn pooled_snapshot(&self) -> QueryAccountingSnapshot {
        if self.shared {
            self.resolve().snapshot()
        } else {
            self.snapshot().pooled()
        }
    }
}

/// Point-in-time copy of a [`PhaseAccounting`]'s phase snapshots (issue
/// #796). Plain `QueryAccountingSnapshot` fields, so this is `Copy` and needs
/// no allocation, mirroring `QueryAccountingSnapshot` itself.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhaseAccountingSnapshot {
    pub resolve: QueryAccountingSnapshot,
    pub plan: QueryAccountingSnapshot,
    pub probe: QueryAccountingSnapshot,
    pub scan: QueryAccountingSnapshot,
    pub key_index: QueryAccountingSnapshot,
    pub fetch: QueryAccountingSnapshot,
    pub rollup: QueryAccountingSnapshot,
    /// The plan phase's RLOG wire bytes split by what they read (issue
    /// #5064). Not part of [`pooled`](Self::pooled): it splits bytes
    /// [`Self::plan`] already counts.
    pub plan_wire: PlanWireSplit,
    /// The probe phase's RLOG wire bytes split by what they read (issue
    /// #5121). Not part of [`pooled`](Self::pooled): it splits bytes a phase
    /// handle already counts.
    pub probe_wire: ProbeWireSplit,
    /// The bytes and GETs the statement fetched more than once for one object
    /// (issue #5093). Not part of [`pooled`](Self::pooled): every re-fetched
    /// byte is already in the GET bytes of the phase whose handle counted it.
    pub refetch: RefetchCounts,
}

impl PhaseAccountingSnapshot {
    /// This snapshot's phase, named directly rather than through
    /// [`QueryPhase::ALL`]'s iteration order.
    #[must_use]
    pub fn phase(&self, phase: QueryPhase) -> &QueryAccountingSnapshot {
        match phase {
            QueryPhase::Resolve => &self.resolve,
            QueryPhase::Plan => &self.plan,
            QueryPhase::Probe => &self.probe,
            QueryPhase::Scan => &self.scan,
            QueryPhase::KeyIndex => &self.key_index,
            QueryPhase::Fetch => &self.fetch,
            QueryPhase::Rollup => &self.rollup,
        }
    }

    /// Field-wise saturating sum of two snapshots, phase by phase. The one
    /// place two splits are added, and a struct literal with no `..`, so a
    /// phase left out does not compile.
    #[must_use]
    pub fn saturating_add(&self, other: &PhaseAccountingSnapshot) -> PhaseAccountingSnapshot {
        PhaseAccountingSnapshot {
            resolve: self.resolve.saturating_add(&other.resolve),
            plan: self.plan.saturating_add(&other.plan),
            probe: self.probe.saturating_add(&other.probe),
            scan: self.scan.saturating_add(&other.scan),
            key_index: self.key_index.saturating_add(&other.key_index),
            fetch: self.fetch.saturating_add(&other.fetch),
            rollup: self.rollup.saturating_add(&other.rollup),
            plan_wire: self.plan_wire.saturating_add(&other.plan_wire),
            probe_wire: self.probe_wire.saturating_add(&other.probe_wire),
            refetch: self.refetch.saturating_add(&other.refetch),
        }
    }

    /// Field-wise saturating sum of every phase, exactly the number a caller
    /// would have gotten from one pooled `QueryAccounting` handle before
    /// issue #796 split it by phase. Every existing caller of the old pooled
    /// `accounting: QueryAccountingSnapshot` field keeps reading this value
    /// (`QueryStats::accounting` is computed as `phase_accounting.pooled()`),
    /// so splitting the counters changes no existing number.
    #[must_use]
    pub fn pooled(&self) -> QueryAccountingSnapshot {
        QueryPhase::ALL
            .into_iter()
            .fold(QueryAccountingSnapshot::default(), |total, phase| {
                let mut figures = *self.phase(phase);
                if phase == QueryPhase::Rollup {
                    match std::env::var("DEMO_FLIP").as_deref() {
                        Ok("left_out") => return total,
                        Ok("no_bytes") => figures.s3_bytes = [0; 3],
                        _ => {}
                    }
                }
                total.saturating_add(&figures)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A worker's decoded slice report of these `(name, GETs, bytes)`.
    fn reported(phases: &[(&str, u64, u64)]) -> Option<WorkerSliceReport> {
        use ravel_proto::queryfrag::v1 as pb;
        crate::distrib::codec::decode_slice_report(Some(pb::SliceReport {
            phases: phases
                .iter()
                .map(|(phase, get_requests, get_wire_bytes)| pb::PhaseReport {
                    phase: (*phase).to_string(),
                    get_requests: *get_requests,
                    get_wire_bytes: *get_wire_bytes,
                    ..pb::PhaseReport::default()
                })
                .collect(),
            ..pb::SliceReport::default()
        }))
    }

    /// ADR-5559 decision 4: a worker's GETs land on the phases it names, the
    /// rest of its pooled spend stays on scan and what its report leaves out
    /// is unattributed. Whatever the report says, the pooled total grows by
    /// the slice's own accounting.
    #[test]
    fn a_worker_slice_is_split_by_its_report_and_never_grows() {
        let mut spent = gets_alone(10, 1_000);
        spent.cache_hits = 3;
        spent.segments_opened = 2;
        let gets = |requests, wire_bytes| UnattributedGets {
            requests,
            wire_bytes,
        };
        for (leg, report, [plan, probe, scan], unattributed) in [
            (
                "every GET reported",
                reported(&[("plan", 4, 100), ("probe", 1, 200), ("scan", 5, 700)]),
                [gets(4, 100), gets(1, 200), gets(5, 700)],
                gets(0, 0),
            ),
            (
                "a phase name this build does not know",
                reported(&[("plan", 4, 100), ("nextPhase", 6, 900)]),
                [gets(4, 100), gets(0, 0), gets(6, 900)],
                gets(6, 900),
            ),
            (
                "no report",
                None,
                [gets(0, 0), gets(0, 0), gets(10, 1_000)],
                gets(10, 1_000),
            ),
            (
                "more requests than the slice's accounting",
                reported(&[("plan", 11, 1_000)]),
                [gets(0, 0), gets(0, 0), gets(10, 1_000)],
                gets(10, 1_000),
            ),
            (
                "more bytes than the slice's accounting",
                reported(&[("plan", 1, 1_001)]),
                [gets(0, 0), gets(0, 0), gets(10, 1_000)],
                gets(10, 1_000),
            ),
            (
                "a sum past u64::MAX",
                reported(&[("plan", u64::MAX, 0), ("scan", 11, 0)]),
                [gets(0, 0), gets(0, 0), gets(10, 1_000)],
                gets(10, 1_000),
            ),
        ] {
            let accounting = PhaseAccounting::new();
            accounting.merge_worker_slice(&spent, report.as_ref());
            let snapshot = accounting.snapshot();
            let charged = |phase: QueryPhase| {
                let phase = snapshot.phase(phase);
                gets(
                    phase.s3_requests(AccountedOp::Get),
                    phase.s3_bytes(AccountedOp::Get),
                )
            };
            assert_eq!(charged(QueryPhase::Plan), plan, "{leg}");
            assert_eq!(charged(QueryPhase::Probe), probe, "{leg}");
            assert_eq!(charged(QueryPhase::Scan), scan, "{leg}");
            assert_eq!(accounting.unattributed(), unattributed, "{leg}");
            assert_eq!(snapshot.pooled(), spent, "{leg}: the pooled total");
            assert_eq!(snapshot.scan.cache_hits, 3, "{leg}");
            assert_eq!(snapshot.scan.segments_opened, 2, "{leg}");

            let one_handle = QueryAccounting::new();
            PhaseAccounting::pooled_over(&one_handle).merge_worker_slice(&spent, report.as_ref());
            assert_eq!(one_handle.snapshot(), spent, "{leg}: over one handle");
        }
    }

    /// An investigation receipt names its phases from a closed list of its own
    /// (`ravel-maintain` cannot depend on this crate), so the two must agree.
    #[test]
    fn every_phase_has_a_receipt_phase_of_the_same_name() {
        use ravel_maintain::receipt::ReceiptPhase;
        let phases: Vec<&str> = QueryPhase::ALL.iter().map(|phase| phase.name()).collect();
        let receipt: Vec<&str> = ReceiptPhase::ALL.iter().map(|phase| phase.name()).collect();
        assert_eq!(phases, receipt);
    }

    #[test]
    fn fresh_handle_is_all_zero() {
        let phase = PhaseAccounting::new();
        let snap = phase.snapshot();
        assert_eq!(snap, PhaseAccountingSnapshot::default());
        assert_eq!(snap.pooled(), QueryAccountingSnapshot::default());
    }

    #[test]
    fn each_phase_handle_is_independent() {
        let phase = PhaseAccounting::new();
        phase.resolve().record_s3_request(AccountedOp::Get);
        phase.plan().record_s3_request(AccountedOp::Get);
        phase.plan().record_s3_request(AccountedOp::Get);
        phase.probe().add_s3_bytes(AccountedOp::Get, 100);
        phase.scan().add_s3_bytes(AccountedOp::Get, 7);
        phase.scan().record_s3_request(AccountedOp::Get);

        let snap = phase.snapshot();
        assert_eq!(snap.resolve.s3_requests(AccountedOp::Get), 1);
        assert_eq!(snap.plan.s3_requests(AccountedOp::Get), 2);
        assert_eq!(snap.probe.s3_bytes(AccountedOp::Get), 100);
        assert_eq!(snap.scan.s3_requests(AccountedOp::Get), 1);
        assert_eq!(snap.scan.s3_bytes(AccountedOp::Get), 7);

        let pooled = snap.pooled();
        assert_eq!(pooled.s3_requests(AccountedOp::Get), 4);
        assert_eq!(pooled.s3_bytes(AccountedOp::Get), 107);
    }

    #[test]
    fn pooled_uses_max_not_sum_for_the_non_additive_peak() {
        // Every other pooled test uses GET requests and GET bytes, which are
        // additive, so none of them can tell a field-wise sum from correct
        // pooled semantics. `peak_intermediate_bytes` is a high-water mark:
        // two phases each peaking at 100 never held 200 at once. This fails
        // if `saturating_add` is ever changed to add that field.
        let phase = PhaseAccounting::new();
        phase.plan().observe_intermediate_bytes(100);
        phase.scan().observe_intermediate_bytes(60);

        let pooled = phase.snapshot().pooled();
        assert_eq!(
            pooled.peak_intermediate_bytes, 100,
            "pooled peak must be the max across phases, not their sum"
        );
        assert_ne!(
            pooled.peak_intermediate_bytes, 160,
            "a field-wise sum of the peaks would report memory never held"
        );
    }

    #[test]
    fn wire_byte_counter_keeps_each_phase_separate_and_sums_to_the_total() {
        let wire = PhaseWireByteCounter::new();
        wire.record(QueryPhase::Probe, 7_000);
        wire.record(QueryPhase::Scan, 30);
        wire.record(QueryPhase::Scan, 12);

        let snap = wire.snapshot();
        assert_eq!(snap.phase(QueryPhase::Resolve), 0);
        assert_eq!(snap.phase(QueryPhase::Plan), 0);
        assert_eq!(snap.phase(QueryPhase::Probe), 7_000);
        assert_eq!(snap.phase(QueryPhase::Scan), 42);
        assert_eq!(snap.total(), 7_042);
    }

    #[test]
    fn wire_byte_delta_is_one_executions_share_of_an_accumulator() {
        let wire = PhaseWireByteCounter::new();
        wire.record(QueryPhase::Scan, 100);
        let before = wire.snapshot();
        wire.record(QueryPhase::Scan, 30);
        wire.record(QueryPhase::Probe, 7_000);

        let delta = wire.snapshot().saturating_sub(&before);
        assert_eq!(delta.phase(QueryPhase::Scan), 30, "the second read only");
        assert_eq!(delta.phase(QueryPhase::Probe), 7_000);
        assert_eq!(delta.total(), 7_030);

        // Read out of order: zero rather than a wrapped enormous figure that
        // would present as a catastrophic amplification.
        assert_eq!(before.saturating_sub(&wire.snapshot()).total(), 0);
    }

    #[test]
    fn every_phase_has_its_own_wire_byte_slot() {
        // A `QueryPhase::index` collision would silently pool two phases; this
        // fails on the pooled figure rather than on a name.
        let wire = PhaseWireByteCounter::new();
        for (i, phase) in QueryPhase::ALL.iter().enumerate() {
            wire.record(*phase, 1 << i);
        }
        let snap = wire.snapshot();
        for (i, phase) in QueryPhase::ALL.iter().enumerate() {
            assert_eq!(snap.phase(*phase), 1 << i, "{} slot", phase.name());
        }
        assert_eq!(snap.total(), 127);
    }

    /// `max_bytes_scanned` and `max_s3_requests` read a total over the phases,
    /// so spend charged to `rollup` alone must reach both: 4 GETs of 100 bytes
    /// each are in every pooled total, refused one byte or one request below
    /// their sum and admitted at it.
    ///
    /// Flip-line proof: in [`PhaseAccountingSnapshot::pooled`], skip `Rollup`
    /// and the request figure reads 0; keep its requests but drop its bytes
    /// and the byte figure reads 0.
    #[test]
    fn the_rollup_phase_counts_toward_every_budget() {
        use crate::config::{ByteLimit, RequestLimit};
        use crate::engine::{LiveQueryAccounting, bytes_scanned_exceeded};
        use crate::error::QueryError;
        use crate::segment_admission::request_budget_exceeded;

        let charge = |handles: &PhaseAccounting| {
            for _ in 0..4 {
                handles.rollup().record_s3_request(AccountedOp::Get);
                handles.rollup().add_s3_bytes(AccountedOp::Get, 100);
            }
        };
        let handles = PhaseAccounting::new();
        let live = LiveQueryAccounting::new();
        live.install(&handles);
        charge(&handles);
        let shared = QueryAccounting::new();
        let pooled_over = PhaseAccounting::pooled_over(&shared);
        charge(&pooled_over);

        for (total, figures) in [
            ("snapshot().pooled()", handles.snapshot().pooled()),
            ("pooled_snapshot()", handles.pooled_snapshot()),
            ("pooled_over", pooled_over.pooled_snapshot()),
            ("the shared counter", shared.snapshot()),
            ("LiveQueryAccounting", live.snapshot()),
        ] {
            let (requests, bytes) = (figures.total_s3_requests(), figures.total_s3_bytes());
            assert_eq!((requests, bytes), (4, 400), "{total}");
            assert!(
                matches!(
                    bytes_scanned_exceeded(bytes, ByteLimit::Bounded(399)),
                    Some(QueryError::TooManyBytesScanned {
                        scanned: 400,
                        max: 399
                    })
                ),
                "{total}"
            );
            assert!(bytes_scanned_exceeded(bytes, ByteLimit::Bounded(400)).is_none());
            assert!(
                matches!(
                    request_budget_exceeded(requests, RequestLimit::Bounded(3)),
                    Some(QueryError::RequestBudgetExceeded {
                        requests: 4,
                        max: 3,
                        ..
                    })
                ),
                "{total}"
            );
            assert!(request_budget_exceeded(requests, RequestLimit::Bounded(4)).is_none());
        }
    }

    #[test]
    fn phase_accessor_matches_named_accessor() {
        let phase = PhaseAccounting::new();
        phase.probe().record_s3_request(AccountedOp::Get);
        let snap = phase.snapshot();
        for p in QueryPhase::ALL {
            assert_eq!(
                snap.phase(p),
                match p {
                    QueryPhase::Resolve => &snap.resolve,
                    QueryPhase::Plan => &snap.plan,
                    QueryPhase::Probe => &snap.probe,
                    QueryPhase::Scan => &snap.scan,
                    QueryPhase::KeyIndex => &snap.key_index,
                    QueryPhase::Fetch => &snap.fetch,
                    QueryPhase::Rollup => &snap.rollup,
                }
            );
        }
    }
}
