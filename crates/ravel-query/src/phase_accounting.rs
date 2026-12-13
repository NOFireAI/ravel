//! Per-phase split of [`QueryAccounting`] (issue #796, split out of ADR-0044's
//! pooled handle to unblock #835's diagnosis: one statement issued 18,937 GETs
//! against a 3,469-object tenant and the pooled counter could not say which
//! phase issued them).
//!
//! [`PhaseAccounting`] wraps six independent, unmodified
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
use ravel_types::accounting::{AccessIntent, QueryAccounting, QueryAccountingSnapshot};

use crate::fetcher::DictionaryProbeGates;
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
}

impl QueryPhase {
    /// Every phase, in the fixed order [`PhaseAccountingSnapshot`]'s fields
    /// and [`PhaseAccounting::snapshot`] agree on.
    pub const ALL: [QueryPhase; 6] = [
        QueryPhase::Resolve,
        QueryPhase::Plan,
        QueryPhase::Probe,
        QueryPhase::Scan,
        QueryPhase::KeyIndex,
        QueryPhase::Fetch,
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
            // reason KEY_IDX reads time under `probe`).
            QueryPhase::Scan | QueryPhase::Fetch => GetPhase::Scan,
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
pub struct PhaseWireByteCounter {
    inner: Arc<PhaseWireByteInner>,
    /// A second set of totals every record also lands in
    /// ([`teed`](Self::teed)): one statement's own share of a counter many
    /// statements share.
    tee: Option<Arc<PhaseWireByteInner>>,
}

#[derive(Debug, Default)]
struct PhaseWireByteInner {
    /// One slot per [`QueryPhase`], indexed by [`QueryPhase::index`].
    phases: [AtomicU64; QueryPhase::ALL.len()],
    /// GET REQUEST count per phase, same indexing. Recorded beside the byte
    /// charge at every fetch site, so the two figures describe the same GETs
    /// (issue #857: a per-phase byte split whose request counts stay pooled
    /// cannot say whether a phase is few large reads or many small ones).
    requests: [AtomicU64; QueryPhase::ALL.len()],
    /// The [`QueryPhase::Plan`] slot split by read kind (issue #5064), in
    /// [`PlanWireSplit`]'s field order.
    plan_split: [AtomicU64; 6],
}

impl PhaseWireByteInner {
    fn record(&self, phase: QueryPhase, bytes: u64, read: PlanRead) {
        self.phases[phase.index()].fetch_add(bytes, Ordering::Relaxed);
        self.requests[phase.index()].fetch_add(1, Ordering::Relaxed);
        if phase != QueryPhase::Plan {
            return;
        }
        let wanted = read.wanted.map_or(bytes, |w| w.min(bytes));
        let bridged = bytes - wanted;
        let (byte_slot, request_slot) = match read.class {
            PlanReadClass::Tail => (0, 1),
            PlanReadClass::WholeObject => (2, 3),
        };
        self.plan_split[byte_slot].fetch_add(wanted, Ordering::Relaxed);
        self.plan_split[request_slot].fetch_add(1, Ordering::Relaxed);
        if bridged > 0 {
            self.plan_split[4].fetch_add(bridged, Ordering::Relaxed);
            self.plan_split[5].fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Which kind of plan-phase read a GET is (issue #5064).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanReadClass {
    /// A tail-section read: the suffix probe, the footer chase, FOOTER,
    /// FIELD_DIR, STREAM_DIR, PAGE_DIR, SKIP_IDX, BLOOM or POSTINGS.
    Tail,
    /// A read of block data or of the whole object: the whole-object plan
    /// fallback.
    WholeObject,
}

/// How one plan-phase GET's wire bytes split (issue #5064): its
/// [`PlanReadClass`], and how many of its bytes the read wanted. The rest are
/// bytes the fetch policy's coalescing bridged between wanted ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanRead {
    /// The read's kind.
    pub class: PlanReadClass,
    /// The wanted bytes inside the GET's range; `None` when every byte is.
    pub wanted: Option<u64>,
}

impl PlanRead {
    /// A tail-section read whose every byte is wanted.
    pub const TAIL: PlanRead = PlanRead {
        class: PlanReadClass::Tail,
        wanted: None,
    };

    /// A block or whole-object read whose every byte is wanted.
    pub const WHOLE_OBJECT: PlanRead = PlanRead {
        class: PlanReadClass::WholeObject,
        wanted: None,
    };
}

/// The plan phase's wire bytes and GETs split by read kind (issue #5064).
/// Every plan-phase GET lands in exactly one of `tail` and `whole_object`, so
/// `tail_requests + whole_object_requests` is the plan phase's GET count, and
/// `tail_bytes + whole_object_bytes + bridged_bytes` is its wire-byte figure.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PlanWireSplit {
    /// Wanted bytes of tail-section GETs ([`PlanReadClass::Tail`]).
    pub tail_bytes: u64,
    /// Tail-section GETs.
    pub tail_requests: u64,
    /// Wanted bytes of block and whole-object GETs
    /// ([`PlanReadClass::WholeObject`]).
    pub whole_object_bytes: u64,
    /// Block and whole-object GETs.
    pub whole_object_requests: u64,
    /// Bytes coalescing bridged between wanted ranges, of either kind.
    pub bridged_bytes: u64,
    /// The GETs that bridged any bytes, counted within the two GET figures
    /// above as well.
    pub bridged_requests: u64,
}

impl PlanWireSplit {
    /// `tail_bytes + whole_object_bytes + bridged_bytes`: the plan phase's
    /// wire bytes.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.tail_bytes
            .saturating_add(self.whole_object_bytes)
            .saturating_add(self.bridged_bytes)
    }

    fn saturating_sub(&self, earlier: &PlanWireSplit) -> PlanWireSplit {
        PlanWireSplit {
            tail_bytes: self.tail_bytes.saturating_sub(earlier.tail_bytes),
            tail_requests: self.tail_requests.saturating_sub(earlier.tail_requests),
            whole_object_bytes: self
                .whole_object_bytes
                .saturating_sub(earlier.whole_object_bytes),
            whole_object_requests: self
                .whole_object_requests
                .saturating_sub(earlier.whole_object_requests),
            bridged_bytes: self.bridged_bytes.saturating_sub(earlier.bridged_bytes),
            bridged_requests: self
                .bridged_requests
                .saturating_sub(earlier.bridged_requests),
        }
    }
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
    ///
    /// A [`QueryPhase::Plan`] GET recorded here is a tail-section read whose
    /// every byte is wanted ([`PlanRead::TAIL`]); [`record_read`](Self::record_read)
    /// names another kind.
    pub fn record(&self, phase: QueryPhase, bytes: u64) {
        self.record_read(phase, bytes, PlanRead::TAIL);
    }

    /// [`record`](Self::record) for a GET whose plan-phase kind is `read`
    /// (issue #5064). `read` is consulted only when `phase` is
    /// [`QueryPhase::Plan`].
    pub fn record_read(&self, phase: QueryPhase, bytes: u64, read: PlanRead) {
        // One call here is one store GET (the fetch sites call once per
        // request), so the request count rides the same call and cannot
        // drift from the byte charge.
        self.inner.record(phase, bytes, read);
        if let Some(tee) = &self.tee {
            tee.record(phase, bytes, read);
        }
    }

    /// A counter that records into this one and into `statement`'s own
    /// totals as well, so one statement's share of a counter many statements
    /// share is read from `statement` without a before-and-after difference
    /// that concurrent statements would move.
    #[must_use]
    pub fn teed(&self, statement: &PhaseWireByteCounter) -> PhaseWireByteCounter {
        PhaseWireByteCounter {
            inner: Arc::clone(&self.inner),
            tee: Some(Arc::clone(&statement.inner)),
        }
    }

    /// Point-in-time copy of every phase's total.
    #[must_use]
    pub fn snapshot(&self) -> PhaseWireByteCounts {
        let inner = &self.inner;
        let mut out = PhaseWireByteCounts::default();
        for phase in QueryPhase::ALL {
            out.phases[phase.index()] = inner.phases[phase.index()].load(Ordering::Relaxed);
            out.requests[phase.index()] = inner.requests[phase.index()].load(Ordering::Relaxed);
        }
        let split = |i: usize| inner.plan_split[i].load(Ordering::Relaxed);
        out.plan_split = PlanWireSplit {
            tail_bytes: split(0),
            tail_requests: split(1),
            whole_object_bytes: split(2),
            whole_object_requests: split(3),
            bridged_bytes: split(4),
            bridged_requests: split(5),
        };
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
    /// The plan phase's figures split by read kind (issue #5064).
    plan_split: PlanWireSplit,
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
        out.plan_split = self.plan_split.saturating_sub(&earlier.plan_split);
        out
    }

    /// The [`QueryPhase::Plan`] figures split into tail-section, whole-object
    /// and bridged bytes (issue #5064). Its bytes sum to
    /// `self.phase(QueryPhase::Plan)` and its two GET figures to
    /// `self.phase_requests(QueryPhase::Plan)`.
    #[must_use]
    pub fn plan_split(&self) -> PlanWireSplit {
        self.plan_split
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

/// Six independent [`QueryAccounting`] handles, one per [`QueryPhase`]
/// (issue #796). Cheap to clone: each phase handle is itself an `Arc`-backed
/// clone, exactly like `QueryAccounting`, so cloning the whole struct clones
/// six `Arc`s and nothing else. Created once per query attempt, alongside
/// the query's other fresh per-attempt state (see `engine.rs`'s
/// `resolve_snapshot_with_retry`), and passed explicitly into every component
/// that touches the object store on that phase's behalf -- never held in a
/// task-local, for the same reason `QueryAccounting` itself is not (see
/// `ravel_types::accounting`'s module docs).
#[derive(Debug, Clone, Default)]
pub struct PhaseAccounting {
    resolve: QueryAccounting,
    plan: QueryAccounting,
    probe: QueryAccounting,
    scan: QueryAccounting,
    key_index: QueryAccounting,
    fetch: QueryAccounting,
    /// True when the phases above are clones of one shared
    /// `QueryAccounting` (built by [`pooled_over`](Self::pooled_over)),
    /// rather than six independent handles. Set once at construction, so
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
    /// This attempt's own share of the wire bytes its fetchers record (issue
    /// #5064): a fetcher [`teed`](PhaseWireByteCounter::teed) to it records
    /// here as well as into its own shared counter.
    wire: PhaseWireByteCounter,
}

impl PhaseAccounting {
    /// New handle with every phase's every counter at zero, for one query
    /// attempt.
    #[must_use]
    pub fn new() -> Self {
        PhaseAccounting::default()
    }

    /// A handle whose six phases are all clones of `accounting`, so every
    /// store call the fetch pipeline charges to any phase lands directly on
    /// that one shared handle -- live, at the instant it is recorded, not in a
    /// per-phase buffer folded in only once the fetch returns.
    ///
    /// The pooled read entry points (`SegmentFetcher::fetch_*_accounted`) use
    /// this. They discard the per-phase split anyway -- they immediately
    /// [`pooled`](Self::pooled) the six handles back into one -- so sharing
    /// loses nothing, and it lets a query that is timed out or dropped
    /// mid-fetch still show the requests and bytes the in-flight fetch had
    /// already issued, instead of recording that cost only if the fetch runs to
    /// completion. A caller that needs the genuine per-phase split (the PromQL
    /// engine) threads a persistent [`PhaseAccounting::new`] through the whole
    /// query instead and never routes through these pooled wrappers.
    ///
    /// Never fold a handle built this way back through
    /// [`snapshot`](Self::snapshot) and [`pooled`](PhaseAccountingSnapshot::pooled):
    /// its six phases are one counter, so pooling its snapshot would count
    /// every request and byte six times. Read `accounting.snapshot()` instead.
    #[must_use]
    pub fn pooled_over(accounting: &QueryAccounting) -> Self {
        PhaseAccounting {
            resolve: accounting.clone(),
            plan: accounting.clone(),
            probe: accounting.clone(),
            scan: accounting.clone(),
            key_index: accounting.clone(),
            fetch: accounting.clone(),
            shared: true,
            decoded_cache: Arc::default(),
            dictionary_probe: Arc::default(),
            timings: None,
            wire: PhaseWireByteCounter::default(),
        }
    }

    /// This attempt's own wire-byte counter (issue #5064). Clones share it.
    /// Only reads through a fetcher teed to it land here.
    #[must_use]
    pub fn wire_bytes(&self) -> &PhaseWireByteCounter {
        &self.wire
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

    /// This attempt's decoded-column cache counters.
    pub fn decoded_cache(&self) -> &Arc<DecodedCacheCounters> {
        &self.decoded_cache
    }

    /// This attempt's dictionary-first probe gates, one per selector plan.
    pub(crate) fn dictionary_probe(&self) -> &DictionaryProbeGates {
        &self.dictionary_probe
    }

    /// Set the [`AccessIntent`] on all six phase handles, so every cache read
    /// the query makes in any phase carries it.
    pub fn set_access_intent(&self, intent: AccessIntent) {
        for phase in [
            &self.resolve,
            &self.plan,
            &self.probe,
            &self.scan,
            &self.key_index,
            &self.fetch,
        ] {
            phase.set_access_intent(intent);
        }
    }

    /// The intent the scan phase reads under, which is the one
    /// [`Self::set_access_intent`] set on every phase.
    #[must_use]
    pub fn access_intent(&self) -> AccessIntent {
        self.scan.access_intent()
    }

    /// The resolve phase's handle.
    #[must_use]
    pub fn resolve(&self) -> &QueryAccounting {
        &self.resolve
    }

    /// The plan phase's handle.
    #[must_use]
    pub fn plan(&self) -> &QueryAccounting {
        &self.plan
    }

    /// The probe phase's handle.
    #[must_use]
    pub fn probe(&self) -> &QueryAccounting {
        &self.probe
    }

    /// The scan phase's handle. Decode call sites downstream of a scan (see
    /// the [module docs](self)) are also passed this handle, for their
    /// decode-only byte counters.
    #[must_use]
    pub fn scan(&self) -> &QueryAccounting {
        &self.scan
    }

    /// The key-index phase's handle.
    #[must_use]
    pub fn key_index(&self) -> &QueryAccounting {
        &self.key_index
    }

    /// The fetch phase's handle: TopK late materialization's phase-2 row fetch
    /// (issue #797). Decode call sites downstream of a phase-2 block read are
    /// passed this handle too, for their decode-only byte counters.
    #[must_use]
    pub fn fetch(&self) -> &QueryAccounting {
        &self.fetch
    }

    /// The handle for a given phase. Used where a call site's phase is
    /// chosen dynamically rather than named directly.
    #[must_use]
    pub fn phase(&self, phase: QueryPhase) -> &QueryAccounting {
        match phase {
            QueryPhase::Resolve => &self.resolve,
            QueryPhase::Plan => &self.plan,
            QueryPhase::Probe => &self.probe,
            QueryPhase::Scan => &self.scan,
            QueryPhase::KeyIndex => &self.key_index,
            QueryPhase::Fetch => &self.fetch,
        }
    }

    /// Point-in-time copy of every phase's counters.
    #[must_use]
    pub fn snapshot(&self) -> PhaseAccountingSnapshot {
        PhaseAccountingSnapshot {
            resolve: self.resolve.snapshot(),
            plan: self.plan.snapshot(),
            probe: self.probe.snapshot(),
            scan: self.scan.snapshot(),
            key_index: self.key_index.snapshot(),
            fetch: self.fetch.snapshot(),
        }
    }

    /// The query-wide pooled total, correct regardless of which constructor
    /// built this handle. A caller that only wants "how much has this query
    /// cost so far" (a running budget check, for instance) should call this
    /// instead of `snapshot().pooled()`.
    ///
    /// [`pooled_over`](Self::pooled_over)'s six phases are clones of one
    /// shared `QueryAccounting`, so `snapshot().pooled()` would read that same
    /// underlying counter six times and sum it, reporting 6x the real total;
    /// this reads it once instead. A [`new`](Self::new) handle's six phases
    /// are genuinely independent, so its pooled total is the real sum of the
    /// six, exactly what `snapshot().pooled()` already computes.
    #[must_use]
    pub fn pooled_snapshot(&self) -> QueryAccountingSnapshot {
        if self.shared {
            self.resolve.snapshot()
        } else {
            self.snapshot().pooled()
        }
    }
}

/// Point-in-time copy of a [`PhaseAccounting`]'s six phase snapshots (issue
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
        self.resolve
            .saturating_add(&self.plan)
            .saturating_add(&self.probe)
            .saturating_add(&self.scan)
            .saturating_add(&self.key_index)
            .saturating_add(&self.fetch)
    }
}

#[cfg(test)]
mod tests {
    use ravel_types::accounting::AccountedOp;

    use super::*;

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
        assert_eq!(snap.total(), 63);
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
                }
            );
        }
    }
}
