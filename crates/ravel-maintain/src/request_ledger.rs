//! The compaction read ledger (ADR-0996 task 996-8): a per-run count of the
//! store requests a compaction run issues, and the wire bytes they move, split
//! by the phase that issued them.
//!
//! # Observation only
//!
//! Nothing in this crate ever reads a ledger figure back to make a decision.
//! No fetch is routed, no range is coalesced, no budget is consulted, and no
//! branch anywhere tests a request count or a byte count recorded here. The
//! only condition any call site evaluates is whether a ledger is installed at
//! all ([`CompactorConfig::request_ledger`] being `Some`), exactly as the
//! [`MergeMemoryTracker`] hooks do. ADR-0996 defers every compaction
//! fetch-policy question behind epic #979; this task is counters only.
//!
//! [`CompactorConfig::request_ledger`]: crate::config::CompactorConfig::request_ledger
//! [`MergeMemoryTracker`]: crate::config::MergeMemoryTracker
//!
//! # Attribution is by call site, never inferred
//!
//! Every increment happens at the store call the run already owns, naming its
//! phase there. Nothing is derived afterwards from a pooled total, and no
//! instrumented-store wrapper does the counting in production: a decorator sees
//! `get`/`put`/`head`/`list` and cannot say which phase issued one, which is the
//! whole point of a per-phase split (the repo's measurement rule: a slowdown has
//! to be attributable in one query, not one afternoon). Tests do wrap the store,
//! but only as an ORACLE for the totals this ledger claims.
//!
//! # Byte kinds
//!
//! Each phase reports a request count plus two byte figures that are DIFFERENT
//! KINDS and are never summed with each other:
//!
//! - [`PhaseRequests::wire_bytes_received`]: response payload bytes as
//!   transferred, i.e. the stored (still compressed) form a GET hands back,
//!   including the gap bytes a coalesced range carries.
//! - [`PhaseRequests::wire_bytes_sent`]: request payload bytes as offered to a
//!   PUT, counted whether the store accepted the write or answered
//!   `AlreadyExists`.
//!
//! Neither is a decoded-heap figure: [`crate::config::MergePhasePeaks`] owns
//! decoded residency, and folding the two together would produce a number of no
//! kind at all. LIST and HEAD report requests only; their response bodies are
//! not visible at the [`ObjectStoreBackend`] seam, so both byte fields stay zero
//! for a phase that only issues those.
//!
//! [`ObjectStoreBackend`]: ravel_object_store::ObjectStoreBackend
//!
//! # Requests are calls, not billed attempts
//!
//! A figure here counts logical store calls the compaction path made. ADR-0996
//! decision 3's headline BILLING figure is `StoreMetrics.attempts`, which only
//! the S3 adapter's counting connector can fill in; that seam is below this one
//! and is not duplicated here (the ADR's rejected alternative 4). On a backend
//! with an attempts source, `calls <= attempts`, and the difference is retry
//! overhead this ledger does not see.
//!
//! # Request latency
//!
//! Beside its count, a phase keeps three latency figures for the requests its
//! call sites timed: how many, the sum of their durations and the longest
//! one, in nanoseconds ([`PhaseLatency`], read through
//! [`RequestLedger::latency_report`]). They are a separate report, not fields
//! of [`RunRequestReport`].
//!
//! A duration is a CALL-SITE duration on [`tokio::time::Instant`]: from the
//! call site issuing the request to the call site observing its result. It
//! includes time the request's future was not polled and everything below the
//! [`ObjectStoreBackend`] seam. It is not the store's own latency:
//! `ravel_object_store::instrument::StoreMetrics::get_latency` times a GET
//! around the store call itself.
//!
//! The clock is read by [`request_timer`], and only when a ledger is
//! installed. A request recorded through [`RequestLedger::record_get`],
//! [`RequestLedger::record_put`] or [`RequestLedger::record_metadata`]
//! directly is counted and not timed.
//!
//! The claim protocol issues its requests inside `ravel_fleet::claim`, up to
//! three per call, so [`RequestPhase::Coordinate`] times a claim call as one
//! span: the span is added once to the sum, every request it issued is counted
//! as timed, and the maximum takes the whole span.
//!
//! # Catalog load
//!
//! Two more figures on the same clock split a run's catalog load into waiting
//! and work: [`RunLatencyReport::catalog_load_wall_ns`], the wall time of the
//! catalog fan-out, and [`RunLatencyReport::catalog_decode_ns_sum`], the time
//! the RLOG loads spent between their GETs. The loads of one fan-out are
//! polled by one task and decode on it, so their decode stretches do not
//! overlap and the sum compares with the wall. Their GETs do overlap, so the
//! `catalog_read` latency sum does not.
//! [`RunLatencyReport::catalog_load_in_flight_max`] says how many loads did.
//!
//! # Pre-spill stretch
//!
//! [`RunLatencyReport::prespill`] splits the stretch from just before a run's
//! planning LIST to the logs codec's `rlog merge read mode` line into
//! consecutive intervals on the same clock. One reading ends an interval and
//! starts the next, so the intervals, with
//! [`RunLatencyReport::catalog_load_wall_ns`] as the catalog load's, add up to
//! [`PrespillWalls::wall_ns`] exactly. A run that stopped early reports 0 for
//! each interval it did not end, and its `wall_ns` stops where its last ended
//! interval does. A listing, record read or catalog load ends when it fails.
//!
//! # Run scope
//!
//! One ledger per concurrent run, like the memory tracker. The run's outermost
//! driver opens the scope with [`RequestLedger::reset_for_run`] before its first
//! store call (the bucket LIST happens before the rewrite primitive is entered,
//! so the rewrite cannot be the resetting point), and
//! [`RequestLedger::reset_for_run_unless_open`] lets a directly driven
//! [`crate::rewrite::rewrite_and_publish`] still get a scope of its own without
//! wiping the LIST an enclosing driver already counted.
//!
//! Opening a scope clears the previous run's figures. A ledger made with
//! [`RequestLedger::with_run_history`] keeps each cleared run's report first,
//! for a caller that reads a run's figures after a later run has reused the
//! ledger ([`RequestLedger::run_history`]).
//!
//! The instrumented paths are the shared compaction pipeline: the bucket
//! listing, input commit-record reads, per-input catalog reads, the merge's
//! block reads, part PUTs, the publish protocol, and the count index's PUT
//! and HEADs. The erasure rewrite
//! (`crate::erasure_rewrite`) reuses several of those helpers, so a ledger
//! installed while it runs collects the shared parts of its traffic and not its
//! own listing or publish; install one per compaction run.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The phase a store request is attributed to. Attribution is by the call site
/// that issued the request, never by operation kind: a HEAD in the publish
/// protocol and a HEAD anywhere else are different phases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RequestPhase {
    /// The bucket listing that discovers the input set (`crate::read::list_bucket`).
    /// One request per listing PAGE, so a paginated drain counts every page.
    List,
    /// The L0 commit-record GETs that decode the input set
    /// (`crate::read::load_inputs`).
    RecordRead,
    /// Per-input catalog reads: the footer suffix probe and any follow-up tail
    /// range, the directory/catalog sections fetched by range, the whole-object
    /// GET the RSEG sparse-catalog decode needs, and the optional
    /// exemplar/postings sections.
    CatalogRead,
    /// Page and block reads during the merge: the RSEG coalesced page-range
    /// GETs and the RLOG/RSPAN cursor pipeline's per-block ranged GETs.
    BlockRead,
    /// L1 part PUT attempts, including one that answers `AlreadyExists` (a
    /// converging rerun still spent the request), and the convergence-repair
    /// re-PUT of a winner's missing part.
    PartPut,
    /// The publish protocol: the compaction record's `CreateIfAbsent` PUT, the
    /// post-publish HEAD verification of `AlreadyExists` parts, and, on the
    /// converging path, the winner-record GET and its per-part HEADs.
    Publish,
    /// The advisory claim protocol (ADR-1029 decision 4): the acquisition
    /// `CreateIfAbsent` PUT, the contention path's claim GET and `head()`, each
    /// renewal and steal CAS, and the completion CAS. Claim traffic is counted
    /// here and never pooled into the merge's own phases, so a bucket's merge
    /// cost stays comparable between a claimed and an unclaimed run.
    Coordinate,
    /// The provisioning-record GET that reads the bucket's format floor before
    /// a run builds anything (ADR-1746 decision 4), issued only when a
    /// [`crate::config::CompactorConfig::format_floor`] policy is installed.
    FloorRead,
    /// The persistent count index (ADR-5255 decision 7): the index's
    /// `CreateIfAbsent` PUT before the record, the HEAD and any re-PUT after
    /// the record when that PUT answered that the key exists, and a losing
    /// run's HEAD of the index the winner's record names.
    CountIndex,
}

impl RequestPhase {
    /// Every phase, in report order.
    pub const ALL: [RequestPhase; 9] = [
        RequestPhase::List,
        RequestPhase::RecordRead,
        RequestPhase::CatalogRead,
        RequestPhase::BlockRead,
        RequestPhase::PartPut,
        RequestPhase::Publish,
        RequestPhase::Coordinate,
        RequestPhase::FloorRead,
        RequestPhase::CountIndex,
    ];

    /// Stable snake_case name, used as the tracing field prefix.
    pub fn name(self) -> &'static str {
        match self {
            RequestPhase::List => "list",
            RequestPhase::RecordRead => "record_read",
            RequestPhase::CatalogRead => "catalog_read",
            RequestPhase::BlockRead => "block_read",
            RequestPhase::PartPut => "part_put",
            RequestPhase::Publish => "publish",
            RequestPhase::Coordinate => "coordinate",
            RequestPhase::FloorRead => "floor_read",
            RequestPhase::CountIndex => "count_index",
        }
    }

    fn index(self) -> usize {
        match self {
            RequestPhase::List => 0,
            RequestPhase::RecordRead => 1,
            RequestPhase::CatalogRead => 2,
            RequestPhase::BlockRead => 3,
            RequestPhase::PartPut => 4,
            RequestPhase::Publish => 5,
            RequestPhase::Coordinate => 6,
            RequestPhase::FloorRead => 7,
            RequestPhase::CountIndex => 8,
        }
    }
}

/// One phase's figures. The two byte fields are different kinds and are never
/// summed with each other, nor with any decoded-heap figure
/// ([`crate::config::MergePhasePeaks`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PhaseRequests {
    /// Store calls this phase issued. A ranged GET is one request, a listing
    /// page is one request, and a PUT that answered `AlreadyExists` is one
    /// request: what is counted is what was spent, not what succeeded.
    pub requests: u64,
    /// Response payload bytes as transferred, summed over this phase's GETs:
    /// the stored (compressed) form the store handed back, including the gap
    /// bytes a coalesced range carries. Zero for a phase that only issues LIST
    /// or HEAD, whose response bodies this seam cannot see. Never a decoded
    /// figure.
    pub wire_bytes_received: u64,
    /// Request payload bytes as offered, summed over this phase's PUTs,
    /// counted whether the store accepted the write or answered
    /// `AlreadyExists`. Encoded object bytes, the same kind a part's
    /// `object_size` records.
    pub wire_bytes_sent: u64,
}

/// One compaction run's request/byte figures split by phase (ADR-0996
/// decision 3's per-phase attribution rule). Read from a [`RequestLedger`] via
/// [`RequestLedger::report`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RunRequestReport {
    /// Bucket listing ([`RequestPhase::List`]): requests only.
    pub list: PhaseRequests,
    /// Input commit-record reads ([`RequestPhase::RecordRead`]).
    pub record_read: PhaseRequests,
    /// Per-input catalog reads ([`RequestPhase::CatalogRead`]).
    pub catalog_read: PhaseRequests,
    /// Merge page/block reads ([`RequestPhase::BlockRead`]).
    pub block_read: PhaseRequests,
    /// L1 part PUT attempts ([`RequestPhase::PartPut`]).
    pub part_put: PhaseRequests,
    /// Part PUT retry attempts issued after a retryable failure
    /// ([`crate::build::put_part_with_ledger`]): one per retry attempt, not
    /// one per part. Each is also one of [`Self::part_put`]'s requests.
    pub part_put_retries: u64,
    /// The publish protocol ([`RequestPhase::Publish`]).
    pub publish: PhaseRequests,
    /// The advisory claim protocol ([`RequestPhase::Coordinate`]).
    pub coordinate: PhaseRequests,
    /// The format-floor read ([`RequestPhase::FloorRead`]).
    pub floor_read: PhaseRequests,
    /// The count index's requests ([`RequestPhase::CountIndex`]).
    pub count_index: PhaseRequests,
    /// RLOG merge stream-range passes run (ADR-3819 D2). Not a request count.
    pub merge_passes: u64,
    /// RLOG raw row-group bytes the merge held resident for its whole run
    /// (ADR-3819 D1), as fetched; zero when it fetched per pass or per
    /// cursor. Stored bytes, a residency figure, not a request figure.
    pub merge_resident_bytes: u64,
    /// Level-1 groups the two-level RLOG merge (ADR-3853 D1) cut the inputs
    /// into; zero for a single-level merge. Not a request count.
    pub level1_groups: u64,
    /// Stream-range passes run at level 1 of a two-level merge, summed over
    /// its groups. Not a request count.
    pub level1_passes: u64,
    /// Stream-range passes run at level 2 of a two-level merge. Not a request
    /// count.
    pub level2_passes: u64,
    /// Input blocks decoded at level 1 of a two-level merge, a decode count.
    pub level1_block_decodes: u64,
    /// Run blocks decoded at level 2 of a two-level merge, a decode count.
    pub level2_block_decodes: u64,
    /// Bytes of level-1 run-part writes issued to scratch, counted when
    /// issued, so a write that then fails is already here (ADR-3853 D6).
    /// Scratch traffic is not a store request and never lands in a phase.
    pub scratch_write_bytes: u64,
    /// Run-part writes level 1 issued to scratch, counted when issued, so a
    /// write in flight when level 1 stops is already here. Not a store
    /// request.
    pub scratch_writes: u64,
    /// Bytes of level-1 runs read back from scratch at level 2, as stored.
    /// Scratch traffic is not a store request and never lands in a phase.
    pub scratch_read_bytes: u64,
    /// Level-1 workers `W1` a two-level merge ran its groups on (ADR-3853
    /// D4); zero for a single-level merge. Not a request count.
    pub level1_workers: u64,
    /// Level-2 workers `W2` a two-level merge ran its ranges on (ADR-3853
    /// D5); zero for a single-level merge. Not a request count.
    pub level2_workers: u64,
    /// The `W2` the joint derivation predicted before level 1 (ADR-3853,
    /// #4140 amendment), when level 2 re-derived a different
    /// [`Self::level2_workers`] from the runs level 1 wrote; zero when the two
    /// agree, when `W2` was configured, or for a single-level merge. Not a
    /// request count.
    pub level2_workers_predicted: u64,
    /// Ranges a two-level merge cut level 2's stream key space into
    /// (ADR-3853 D5); zero for a single-level merge. Not a request count.
    pub level2_ranges: u64,
    /// The level-2 encode depth `E`: builders a two-level merge's level 2
    /// holds at once, the open one included (ADR-3853 D3); zero for a
    /// single-level merge. Not a request count.
    pub encode_builders: u64,
    /// Records the one-pass scatter route (ADR-3853 S2) published, for a
    /// unit bound for the two-level merge or one
    /// [`crate::CompactorConfig::rlog_scatter_min_unit_rows`] widened the
    /// route to; zero when the route was off, was not reached, or refused the
    /// unit. Not a request count.
    pub scatter_rows: u64,
    /// Records of a unit the scatter route refused and handed to the merge
    /// the unit runs without the route, two-level or single-level, whatever
    /// share of them it had read when it refused; zero when the route was off,
    /// was not reached, or published the unit. Not a request count.
    pub fallback_rows: u64,
    /// The stable label of the scatter route's last refusal in the run, or
    /// `None` when it refused nothing.
    pub fallback_reason: Option<&'static str>,
}

impl RunRequestReport {
    /// One phase's figures.
    pub fn phase(&self, phase: RequestPhase) -> PhaseRequests {
        match phase {
            RequestPhase::List => self.list,
            RequestPhase::RecordRead => self.record_read,
            RequestPhase::CatalogRead => self.catalog_read,
            RequestPhase::BlockRead => self.block_read,
            RequestPhase::PartPut => self.part_put,
            RequestPhase::Publish => self.publish,
            RequestPhase::Coordinate => self.coordinate,
            RequestPhase::FloorRead => self.floor_read,
            RequestPhase::CountIndex => self.count_index,
        }
    }

    /// Total store calls across every phase. Requests are one kind, so this sum
    /// is meaningful where a byte sum across phases would not be.
    pub fn total_requests(&self) -> u64 {
        RequestPhase::ALL
            .iter()
            .fold(0u64, |acc, p| acc.saturating_add(self.phase(*p).requests))
    }

    /// Total response payload bytes received across every phase. One kind
    /// (bytes as transferred, GET responses only), so the sum is well defined.
    pub fn total_wire_bytes_received(&self) -> u64 {
        RequestPhase::ALL.iter().fold(0u64, |acc, p| {
            acc.saturating_add(self.phase(*p).wire_bytes_received)
        })
    }

    /// Total request payload bytes sent across every phase. One kind (bytes as
    /// offered, PUT bodies only); deliberately NOT added to
    /// [`Self::total_wire_bytes_received`].
    pub fn total_wire_bytes_sent(&self) -> u64 {
        RequestPhase::ALL.iter().fold(0u64, |acc, p| {
            acc.saturating_add(self.phase(*p).wire_bytes_sent)
        })
    }
}

/// One phase's latency figures: call-site durations of the requests that were
/// timed, in nanoseconds on [`tokio::time::Instant`]. See the
/// [module docs](self#request-latency) for what a duration spans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PhaseLatency {
    /// Requests of this phase that were timed. A request recorded without a
    /// started timer is in [`PhaseRequests::requests`] and not here.
    pub timed_requests: u64,
    /// The sum of the timed durations, in nanoseconds.
    pub latency_ns_sum: u64,
    /// The longest timed duration, in nanoseconds. For
    /// [`RequestPhase::Coordinate`] it is the longest claim call, which can
    /// span up to three requests.
    pub latency_ns_max: u64,
}

/// One compaction run's request latency split by phase. Read from a
/// [`RequestLedger`] via [`RequestLedger::latency_report`]; cleared with the
/// run's counters, and not kept in a ledger's run history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RunLatencyReport {
    /// Bucket listing ([`RequestPhase::List`]).
    pub list: PhaseLatency,
    /// Input commit-record reads ([`RequestPhase::RecordRead`]).
    pub record_read: PhaseLatency,
    /// The largest number of [`Self::record_read`]'s GETs in flight at once. A
    /// compaction or format migration reaches at most
    /// [`crate::CompactorConfig::resolved_metadata_read_concurrency`]; a force
    /// 2 re-encode reads its compaction records one at a time. Zero for a run
    /// that read no record.
    pub record_reads_in_flight_max: u64,
    /// The input commit records a compaction took from memory, kept there by
    /// an earlier attempt of the bucket that unit admission deferred after its
    /// read, in place of reading them. Such a run issues no
    /// [`Self::record_read`] request; a run that read its records from the
    /// store reports 0.
    pub record_reads_reused: u64,
    /// Per-input catalog reads ([`RequestPhase::CatalogRead`]). Its sum adds
    /// up requests that were in flight together, so it is not comparable to
    /// [`Self::catalog_load_wall_ns`].
    pub catalog_read: PhaseLatency,
    /// The wall time before the merge read its first block, by interval. See
    /// the [module docs](self#pre-spill-stretch).
    pub prespill: PrespillWalls,
    /// Wall time of the catalog fan-out of a compaction, format migration or
    /// force 2 re-encode, in nanoseconds: from just before its loads are
    /// first polled to the last catalog admitted, or to the load that failed
    /// it. Zero for a run that reached no fan-out; the metrics re-encode has
    /// none.
    pub catalog_load_wall_ns: u64,
    /// The largest number of loads of that fan-out in flight at once: begun and
    /// not finished. At most
    /// [`crate::CompactorConfig::resolved_metadata_read_concurrency`]. Zero for a run that reached no fan-out.
    pub catalog_load_in_flight_max: u64,
    /// Time the RLOG catalog loads spent outside their store GETs, in
    /// nanoseconds, summed over inputs: footer open, section decodes, cursor
    /// pricing and catalog construction. The loads decode on the task that
    /// drives the fan-out, so this is comparable to
    /// [`Self::catalog_load_wall_ns`]. Zero for metrics and spans, whose
    /// loads have no decode timer.
    pub catalog_decode_ns_sum: u64,
    /// Merge page/block reads ([`RequestPhase::BlockRead`]).
    pub block_read: PhaseLatency,
    /// L1 part PUT attempts ([`RequestPhase::PartPut`]).
    pub part_put: PhaseLatency,
    /// The publish protocol ([`RequestPhase::Publish`]).
    pub publish: PhaseLatency,
    /// The advisory claim protocol ([`RequestPhase::Coordinate`]).
    pub coordinate: PhaseLatency,
    /// The format-floor read ([`RequestPhase::FloorRead`]).
    pub floor_read: PhaseLatency,
    /// The count index's requests ([`RequestPhase::CountIndex`]).
    pub count_index: PhaseLatency,
}

/// The intervals of a run's [pre-spill stretch](self#pre-spill-stretch), in
/// nanoseconds of wall time and in the order they run, with the catalog load
/// ([`RunLatencyReport::catalog_load_wall_ns`]) between
/// [`Self::input_set_checkpoint_wall_ns`] and
/// [`Self::unwritable_check_wall_ns`].
///
/// A compaction unit logs its plan line and its `compaction merge started`
/// line at the end of [`Self::admit_and_claim_wall_ns`], so the time between
/// those lines and the read-mode line is the catalog load plus every interval
/// from [`Self::validate_and_hash_wall_ns`] on.
///
/// "On the driving task" below marks an interval that awaits nothing: it is
/// synchronous work on the task that drives the run. The intervals from
/// [`Self::field_union_wall_ns`] on are the logs codec's and are 0 for
/// metrics and spans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrespillWalls {
    /// The planning LIST, every page of it. 0 for a rewrite driven directly
    /// through [`crate::rewrite::rewrite_and_publish`], which lists nothing.
    pub listing_wall_ns: u64,
    /// From the listing to the first record read: the gates on the listing and
    /// the choice of the planning commit keys, on the driving task. For a
    /// rewrite driven directly, its compat and format-floor checks instead.
    pub gates_wall_ns: u64,
    /// The input commit-record reads, from the start of the first to the end
    /// of the last, with the decode and key check each record gets on the
    /// driving task as its read lands. A format migration reads the records
    /// twice, before and after its claim, and both walls are here. A force 2
    /// re-encode reads the bucket's compaction records instead. For a run that
    /// took its records from memory ([`RunLatencyReport::record_reads_reused`])
    /// it is the lookup and the comparison of the planning commit keys.
    pub record_reads_wall_ns: u64,
    /// From the last record read to the start of the rewrite: ordering the
    /// inputs, admission, the compat and format-floor reads and the claim.
    pub admit_and_claim_wall_ns: u64,
    /// The codec's check of the input records and the input set hash, on the
    /// driving task.
    pub validate_and_hash_wall_ns: u64,
    /// The claim checkpoint before the first catalog read, which issues a
    /// renewal when one is due, and building one unpolled catalog load per
    /// input.
    pub input_set_checkpoint_wall_ns: u64,
    /// From the catalog load to the codec's merge: asking the codec about
    /// every loaded catalog whether its writer would refuse it (for logs, a
    /// decode of every input's every stream attribute blob) and collecting the
    /// input identities. On the driving task. 0 for a force 2 re-encode, which
    /// makes no such check.
    pub unwritable_check_wall_ns: u64,
    /// The unions of the inputs' indexed fields, declared columns and KEY_IDX
    /// fields, one pass over the inputs each, on the driving task.
    pub field_union_wall_ns: u64,
    /// The union of the inputs' stream directories: one map lookup and blob
    /// compare per stream per input, on the driving task.
    pub stream_union_wall_ns: u64,
    /// Resolving the declared columns each merged stream's attributes supply
    /// (one blob decode per merged stream when a column is declared) and the
    /// output's clustering, on the driving task.
    pub declared_schema_wall_ns: u64,
    /// The bloom scope, read from one input with at most one GET, and the
    /// part writer's settings.
    pub bloom_scope_wall_ns: u64,
    /// The merge plan's pass over every input: each stream's candidate row
    /// groups, each block's cost, and which merged streams the input carries
    /// with each one's candidate blocks. Every stream directory lookup of the
    /// plan is here. On the driving task.
    pub plan_row_groups_wall_ns: u64,
    /// The merge plan's pass over every merged stream, which prices the
    /// stream's blocks from what the pass before kept, then the choice of read
    /// mode. It looks nothing up in a stream directory. On the driving task
    /// for a small plan; from 65,536 pairs of a merged stream and an input
    /// that carries it, on up to the unit's core share of threads off that
    /// task, and then the interval includes the wait for those threads and
    /// for the unit's CPU permits. The `rlog merge read mode` line reports how
    /// many as `plan_stream_workers`.
    pub plan_streams_wall_ns: u64,
    /// The whole stretch, from its own start to the end of the last interval
    /// the run ended. Read off the clock, not added up.
    pub wall_ns: u64,
}

/// One interval of the pre-spill stretch, in the order they run. See
/// [`PrespillWalls`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrespillStep {
    Listing,
    Gates,
    RecordReads,
    AdmitAndClaim,
    ValidateAndHash,
    InputSetCheckpoint,
    /// Ended by [`note_catalog_load_wall`] and reported as
    /// [`RunLatencyReport::catalog_load_wall_ns`].
    CatalogLoad,
    UnwritableCheck,
    FieldUnion,
    StreamUnion,
    DeclaredSchema,
    BloomScope,
    PlanRowGroups,
    PlanStreams,
}

impl PrespillStep {
    const COUNT: usize = PrespillStep::PlanStreams as usize + 1;
}

/// The clock readings of an open pre-spill stretch.
#[derive(Debug, Clone, Copy)]
struct PrespillStretch {
    started: tokio::time::Instant,
    /// Where the last finished interval ended and the current one began.
    last_cut: tokio::time::Instant,
}

impl RunLatencyReport {
    /// One phase's figures.
    pub fn phase(&self, phase: RequestPhase) -> PhaseLatency {
        match phase {
            RequestPhase::List => self.list,
            RequestPhase::RecordRead => self.record_read,
            RequestPhase::CatalogRead => self.catalog_read,
            RequestPhase::BlockRead => self.block_read,
            RequestPhase::PartPut => self.part_put,
            RequestPhase::Publish => self.publish,
            RequestPhase::Coordinate => self.coordinate,
            RequestPhase::FloorRead => self.floor_read,
            RequestPhase::CountIndex => self.count_index,
        }
    }
}

#[derive(Debug, Default)]
struct PhaseCounters {
    requests: AtomicU64,
    wire_bytes_received: AtomicU64,
    wire_bytes_sent: AtomicU64,
    timed_requests: AtomicU64,
    latency_ns_sum: AtomicU64,
    latency_ns_max: AtomicU64,
}

#[derive(Debug, Default)]
struct RequestLedgerInner {
    phases: [PhaseCounters; RequestPhase::ALL.len()],
    /// Indexed by [`PrespillStep`]; the [`PrespillStep::CatalogLoad`] slot is
    /// [`RunLatencyReport::catalog_load_wall_ns`].
    step_wall_ns: [AtomicU64; PrespillStep::COUNT],
    prespill_wall_ns: AtomicU64,
    /// `None` outside a pre-spill stretch, where a step records nothing.
    prespill_stretch: Mutex<Option<PrespillStretch>>,
    /// The steps recorded since the ledger was last cleared, in order.
    #[cfg(test)]
    prespill_steps: Mutex<Vec<PrespillStep>>,
    record_reads_in_flight_max: AtomicU64,
    record_reads_reused: AtomicU64,
    catalog_load_in_flight_max: AtomicU64,
    catalog_decode_ns_sum: AtomicU64,
    part_put_retries: AtomicU64,
    merge_passes: AtomicU64,
    merge_resident_bytes: AtomicU64,
    level1_groups: AtomicU64,
    level1_passes: AtomicU64,
    level2_passes: AtomicU64,
    level1_block_decodes: AtomicU64,
    level2_block_decodes: AtomicU64,
    scratch_write_bytes: AtomicU64,
    scratch_writes: AtomicU64,
    scratch_read_bytes: AtomicU64,
    level1_workers: AtomicU64,
    level2_workers: AtomicU64,
    level2_workers_predicted: AtomicU64,
    level2_ranges: AtomicU64,
    encode_builders: AtomicU64,
    scatter_rows: AtomicU64,
    fallback_rows: AtomicU64,
    fallback_reason: Mutex<Option<&'static str>>,
    /// Whether a run's scope is currently open. Read only by
    /// [`RequestLedger::reset_for_run_unless_open`] to decide whether an
    /// enclosing driver already opened one; it never reaches any store or
    /// fetch decision.
    run_open: AtomicBool,
    /// The opt-in run history ([`RequestLedger::with_run_history`]); `None`
    /// for every other ledger.
    run_history: Option<Mutex<RunHistory>>,
}

/// The reports of the runs a ledger made with
/// [`RequestLedger::with_run_history`] has cleared, oldest first.
#[derive(Debug, Default)]
struct RunHistory {
    /// Whether the ledger has cleared its counters at least once.
    cleared_once: bool,
    reports: Vec<RunRequestReport>,
}

/// A test-injectable, cheap-atomics ledger of a compaction run's store requests
/// and wire bytes, split by phase. See the [module docs](self): observation
/// only, attributed at the call site, one ledger per concurrent run.
///
/// `ravel-cli maintain compact-tenant` installs one per bucket, and
/// `compact-bucket` one when `--scratch-dir` is set, which surfaces
/// [`Self::report`] to an operator through the `tracing::info!` request
/// report the run's outermost driver emits. With
/// [`crate::config::CompactorConfig::request_ledger`] `None`, a compaction
/// run counts into a ledger it makes for itself
/// ([`crate::config::CompactorConfig::unit_request_report`]), and outside a
/// compaction run every hook is a single `Option` check.
#[derive(Clone, Debug, Default)]
pub struct RequestLedger {
    inner: Arc<RequestLedgerInner>,
}

impl RequestLedger {
    /// A fresh ledger with every counter at zero and no run open. It keeps no
    /// run history: clearing its counters for a new run checks one `Option`
    /// and neither takes the history lock nor allocates.
    pub fn new() -> Self {
        Self::default()
    }

    /// A fresh ledger that also keeps a run history: each time it clears its
    /// counters for a new run ([`Self::reset_for_run`], or a
    /// [`Self::reset_for_run_unless_open`] that opens the scope), it first
    /// appends the report of the run being cleared to a list
    /// [`Self::run_history`] returns.
    ///
    /// The history is for a caller that reads a run's report after later runs
    /// have reused the ledger. It grows by one report per run and is not
    /// trimmed, so it suits a bounded process such as a test or one CLI
    /// invocation.
    ///
    /// The first clear of a ledger that has counted nothing appends nothing,
    /// since no run precedes it. Every later clear appends, including the
    /// clear of a run that counted nothing.
    pub fn with_run_history() -> Self {
        Self {
            inner: Arc::new(RequestLedgerInner {
                run_history: Some(Mutex::new(RunHistory::default())),
                ..RequestLedgerInner::default()
            }),
        }
    }

    /// The reports of the runs this ledger has cleared, oldest first, each as
    /// [`Self::report`] would have returned it just before that clear. The
    /// run whose figures the ledger holds now is not among them until the
    /// next clear; read it with [`Self::report`]. Empty for a ledger not made
    /// with [`Self::with_run_history`]. Clones of one ledger share one
    /// history.
    pub fn run_history(&self) -> Vec<RunRequestReport> {
        match &self.inner.run_history {
            Some(history) => history
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .reports
                .clone(),
            None => Vec::new(),
        }
    }

    /// Account one GET issued by `phase`, with the response payload length it
    /// returned (bytes as transferred).
    pub fn record_get(&self, phase: RequestPhase, wire_bytes_received: u64) {
        let counters = &self.inner.phases[phase.index()];
        counters.requests.fetch_add(1, Ordering::Relaxed);
        counters
            .wire_bytes_received
            .fetch_add(wire_bytes_received, Ordering::Relaxed);
    }

    /// Account one PUT issued by `phase`, with the request payload length it
    /// offered (bytes as transferred). Called whether the PUT was accepted or
    /// answered `AlreadyExists`: both spent the request and both sent the body.
    pub fn record_put(&self, phase: RequestPhase, wire_bytes_sent: u64) {
        let counters = &self.inner.phases[phase.index()];
        counters.requests.fetch_add(1, Ordering::Relaxed);
        counters
            .wire_bytes_sent
            .fetch_add(wire_bytes_sent, Ordering::Relaxed);
    }

    /// Account one metadata request issued by `phase`: a HEAD, or one page of a
    /// LIST drain. Neither payload is visible at the store seam, so only the
    /// request count moves.
    pub fn record_metadata(&self, phase: RequestPhase) {
        self.inner.phases[phase.index()]
            .requests
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Account the span `timer` has measured since [`request_timer`] started
    /// it as the latency of `requests` requests `phase` issued: one count per
    /// request, the span once in the sum, and the span against the maximum.
    /// A timer started with no ledger installed never read the clock and
    /// records nothing.
    pub(crate) fn record_latency(&self, phase: RequestPhase, requests: u64, timer: RequestTimer) {
        let Some(elapsed_ns) = timer.elapsed_ns() else {
            return;
        };
        let counters = &self.inner.phases[phase.index()];
        counters
            .timed_requests
            .fetch_add(requests, Ordering::Relaxed);
        counters
            .latency_ns_sum
            .fetch_add(elapsed_ns, Ordering::Relaxed);
        counters
            .latency_ns_max
            .fetch_max(elapsed_ns, Ordering::Relaxed);
    }

    /// Account the span `timer` has measured as wall time of a catalog
    /// fan-out ([`RunLatencyReport::catalog_load_wall_ns`]), which is also the
    /// end of the pre-spill stretch's catalog load.
    fn record_catalog_load_wall(&self, timer: RequestTimer) {
        let now = tokio::time::Instant::now();
        let step = PrespillStep::CatalogLoad;
        let elapsed_ns = timer.started.map_or(0, |started| ns_between(started, now));
        self.inner.step_wall_ns[step as usize].fetch_add(elapsed_ns, Ordering::Relaxed);
        self.cut_prespill(step, now);
    }

    /// Open a pre-spill stretch, replacing one still open.
    fn start_prespill(&self) {
        let now = tokio::time::Instant::now();
        *self.prespill_stretch() = Some(PrespillStretch {
            started: now,
            last_cut: now,
        });
    }

    /// End `step` at `now` and start the next one there, if a stretch is
    /// open. The catalog load's length is not added here: its own timer adds
    /// it, stretch or no stretch.
    fn cut_prespill(&self, step: PrespillStep, now: tokio::time::Instant) {
        let mut open = self.prespill_stretch();
        let Some(stretch) = open.as_mut() else {
            return;
        };
        let step_ns = ns_between(stretch.last_cut, now);
        stretch.last_cut = now;
        if step != PrespillStep::CatalogLoad {
            self.inner.step_wall_ns[step as usize].fetch_add(step_ns, Ordering::Relaxed);
        }
        self.inner
            .prespill_wall_ns
            .store(ns_between(stretch.started, now), Ordering::Relaxed);
        #[cfg(test)]
        self.inner
            .prespill_steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(step);
    }

    fn prespill_stretch(&self) -> std::sync::MutexGuard<'_, Option<PrespillStretch>> {
        self.inner
            .prespill_stretch
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The steps recorded since the ledger was last cleared, in order.
    #[cfg(test)]
    pub(crate) fn prespill_steps(&self) -> Vec<PrespillStep> {
        self.inner
            .prespill_steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn prespill_walls(&self) -> PrespillWalls {
        let wall =
            |step: PrespillStep| self.inner.step_wall_ns[step as usize].load(Ordering::Relaxed);
        PrespillWalls {
            listing_wall_ns: wall(PrespillStep::Listing),
            gates_wall_ns: wall(PrespillStep::Gates),
            record_reads_wall_ns: wall(PrespillStep::RecordReads),
            admit_and_claim_wall_ns: wall(PrespillStep::AdmitAndClaim),
            validate_and_hash_wall_ns: wall(PrespillStep::ValidateAndHash),
            input_set_checkpoint_wall_ns: wall(PrespillStep::InputSetCheckpoint),
            unwritable_check_wall_ns: wall(PrespillStep::UnwritableCheck),
            field_union_wall_ns: wall(PrespillStep::FieldUnion),
            stream_union_wall_ns: wall(PrespillStep::StreamUnion),
            declared_schema_wall_ns: wall(PrespillStep::DeclaredSchema),
            bloom_scope_wall_ns: wall(PrespillStep::BloomScope),
            plan_row_groups_wall_ns: wall(PrespillStep::PlanRowGroups),
            plan_streams_wall_ns: wall(PrespillStep::PlanStreams),
            wall_ns: self.inner.prespill_wall_ns.load(Ordering::Relaxed),
        }
    }

    /// Account `in_flight` record reads in flight at once
    /// ([`RunLatencyReport::record_reads_in_flight_max`]).
    fn record_record_reads_in_flight(&self, in_flight: u64) {
        self.inner
            .record_reads_in_flight_max
            .fetch_max(in_flight, Ordering::Relaxed);
    }

    /// Account `records` commit records taken from memory
    /// ([`RunLatencyReport::record_reads_reused`]).
    fn record_record_reads_reused(&self, records: u64) {
        self.inner
            .record_reads_reused
            .fetch_add(records, Ordering::Relaxed);
    }

    /// Account `in_flight` catalog loads in flight at once
    /// ([`RunLatencyReport::catalog_load_in_flight_max`]).
    fn record_catalog_loads_in_flight(&self, in_flight: u64) {
        self.inner
            .catalog_load_in_flight_max
            .fetch_max(in_flight, Ordering::Relaxed);
    }

    /// Account one catalog load's decode time
    /// ([`RunLatencyReport::catalog_decode_ns_sum`]).
    fn record_catalog_decode(&self, decode_ns: u64) {
        self.inner
            .catalog_decode_ns_sum
            .fetch_add(decode_ns, Ordering::Relaxed);
    }

    /// The run's request latency by phase. See [`RunLatencyReport`] and the
    /// [module docs](self#request-latency): call-site durations, not the
    /// store's own latency.
    pub fn latency_report(&self) -> RunLatencyReport {
        let read = |phase: RequestPhase| {
            let counters = &self.inner.phases[phase.index()];
            PhaseLatency {
                timed_requests: counters.timed_requests.load(Ordering::Relaxed),
                latency_ns_sum: counters.latency_ns_sum.load(Ordering::Relaxed),
                latency_ns_max: counters.latency_ns_max.load(Ordering::Relaxed),
            }
        };
        RunLatencyReport {
            list: read(RequestPhase::List),
            record_read: read(RequestPhase::RecordRead),
            record_reads_in_flight_max: self
                .inner
                .record_reads_in_flight_max
                .load(Ordering::Relaxed),
            record_reads_reused: self.inner.record_reads_reused.load(Ordering::Relaxed),
            catalog_read: read(RequestPhase::CatalogRead),
            prespill: self.prespill_walls(),
            catalog_load_wall_ns: self.inner.step_wall_ns[PrespillStep::CatalogLoad as usize]
                .load(Ordering::Relaxed),
            catalog_load_in_flight_max: self
                .inner
                .catalog_load_in_flight_max
                .load(Ordering::Relaxed),
            catalog_decode_ns_sum: self.inner.catalog_decode_ns_sum.load(Ordering::Relaxed),
            block_read: read(RequestPhase::BlockRead),
            part_put: read(RequestPhase::PartPut),
            publish: read(RequestPhase::Publish),
            coordinate: read(RequestPhase::Coordinate),
            floor_read: read(RequestPhase::FloorRead),
            count_index: read(RequestPhase::CountIndex),
        }
    }

    /// Open a run's scope: clear every phase counter and mark a run in
    /// progress. Called by the run's outermost driver
    /// ([`crate::compact::compact_bucket`],
    /// [`crate::rewrite::migrate_bucket_format`]) BEFORE its first store call,
    /// so the bucket LIST that opens a run lands in that run's report instead
    /// of being wiped by the rewrite primitive it precedes.
    ///
    /// Wrong to call mid-run. CONCURRENT runs sharing one ledger still produce
    /// combined figures, and that contract is the installer's to keep, exactly
    /// as for [`crate::config::MergeMemoryTracker::reset_for_run`].
    pub fn reset_for_run(&self) {
        self.clear_counters();
        self.inner.run_open.store(true, Ordering::Relaxed);
    }

    /// Clears every counter for a new run, keeping the cleared run's report
    /// first when this ledger has a run history.
    fn clear_counters(&self) {
        self.keep_run_history();
        self.zero_counters();
    }

    /// Appends the report of the run about to be cleared to the run history,
    /// if this ledger keeps one. Must run before any counter is zeroed.
    fn keep_run_history(&self) {
        let Some(history) = &self.inner.run_history else {
            return;
        };
        let report = self.report();
        let mut history = history.lock().unwrap_or_else(PoisonError::into_inner);
        let untouched = !history.cleared_once && report == RunRequestReport::default();
        history.cleared_once = true;
        if !untouched {
            history.reports.push(report);
        }
    }

    fn zero_counters(&self) {
        for counters in &self.inner.phases {
            counters.requests.store(0, Ordering::Relaxed);
            counters.wire_bytes_received.store(0, Ordering::Relaxed);
            counters.wire_bytes_sent.store(0, Ordering::Relaxed);
            counters.timed_requests.store(0, Ordering::Relaxed);
            counters.latency_ns_sum.store(0, Ordering::Relaxed);
            counters.latency_ns_max.store(0, Ordering::Relaxed);
        }
        for wall in &self.inner.step_wall_ns {
            wall.store(0, Ordering::Relaxed);
        }
        self.inner.prespill_wall_ns.store(0, Ordering::Relaxed);
        *self.prespill_stretch() = None;
        #[cfg(test)]
        self.inner
            .prespill_steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.inner
            .record_reads_in_flight_max
            .store(0, Ordering::Relaxed);
        self.inner.record_reads_reused.store(0, Ordering::Relaxed);
        self.inner
            .catalog_load_in_flight_max
            .store(0, Ordering::Relaxed);
        self.inner.catalog_decode_ns_sum.store(0, Ordering::Relaxed);
        self.inner.part_put_retries.store(0, Ordering::Relaxed);
        self.inner.merge_passes.store(0, Ordering::Relaxed);
        self.inner.merge_resident_bytes.store(0, Ordering::Relaxed);
        self.inner.level1_groups.store(0, Ordering::Relaxed);
        self.inner.level1_passes.store(0, Ordering::Relaxed);
        self.inner.level2_passes.store(0, Ordering::Relaxed);
        self.inner.level1_block_decodes.store(0, Ordering::Relaxed);
        self.inner.level2_block_decodes.store(0, Ordering::Relaxed);
        self.inner.scratch_write_bytes.store(0, Ordering::Relaxed);
        self.inner.scratch_writes.store(0, Ordering::Relaxed);
        self.inner.scratch_read_bytes.store(0, Ordering::Relaxed);
        self.inner.level1_workers.store(0, Ordering::Relaxed);
        self.inner.level2_workers.store(0, Ordering::Relaxed);
        self.inner
            .level2_workers_predicted
            .store(0, Ordering::Relaxed);
        self.inner.level2_ranges.store(0, Ordering::Relaxed);
        self.inner.encode_builders.store(0, Ordering::Relaxed);
        self.inner.scatter_rows.store(0, Ordering::Relaxed);
        self.inner.fallback_rows.store(0, Ordering::Relaxed);
        *self.fallback_reason() = None;
    }

    fn fallback_reason(&self) -> std::sync::MutexGuard<'_, Option<&'static str>> {
        self.inner
            .fallback_reason
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Account one part PUT retry attempt.
    pub fn record_part_put_retry(&self) {
        self.inner.part_put_retries.fetch_add(1, Ordering::Relaxed);
    }

    /// Account one RLOG merge stream-range pass.
    pub fn record_merge_pass(&self) {
        self.inner.merge_passes.fetch_add(1, Ordering::Relaxed);
    }

    /// Account `bytes` of raw row-group bytes the RLOG merge holds resident.
    pub fn record_merge_resident_bytes(&self, bytes: u64) {
        self.inner
            .merge_resident_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// Account the level-1 group count of a two-level RLOG merge.
    pub fn record_level1_groups(&self, groups: u64) {
        self.inner
            .level1_groups
            .fetch_add(groups, Ordering::Relaxed);
    }

    /// Record the level-1 worker count `W1` of a two-level RLOG merge.
    pub fn record_level1_workers(&self, workers: u64) {
        self.inner.level1_workers.store(workers, Ordering::Relaxed);
    }

    /// Record the level-2 worker count `W2` and range count of a two-level
    /// RLOG merge.
    pub fn record_level2_ranges(&self, workers: u64, ranges: u64) {
        self.inner.level2_workers.store(workers, Ordering::Relaxed);
        self.inner.level2_ranges.store(ranges, Ordering::Relaxed);
    }

    /// Record the `W2` a two-level RLOG merge predicted before level 1, when
    /// it differs from the one level 2 ran on, or zero.
    pub fn record_level2_workers_predicted(&self, predicted: u64) {
        self.inner
            .level2_workers_predicted
            .store(predicted, Ordering::Relaxed);
    }

    /// Record the level-2 encode depth `E` of a two-level RLOG merge.
    pub fn record_encode_builders(&self, builders: u64) {
        self.inner
            .encode_builders
            .store(builders, Ordering::Relaxed);
    }

    /// Account `rows` records the scatter route published.
    pub fn record_scatter_rows(&self, rows: u64) {
        self.inner.scatter_rows.fetch_add(rows, Ordering::Relaxed);
    }

    /// Account a unit of `rows` records the scatter route refused with the
    /// refusal labelled `reason` and handed to the merge the unit runs
    /// without the route.
    pub fn record_scatter_fallback(&self, rows: u64, reason: &'static str) {
        self.inner.fallback_rows.fetch_add(rows, Ordering::Relaxed);
        *self.fallback_reason() = Some(reason);
    }

    /// Account one stream-range pass at `level` (1 or 2) of a two-level merge.
    pub fn record_level_pass(&self, level: u8) {
        let counter = if level == 1 {
            &self.inner.level1_passes
        } else {
            &self.inner.level2_passes
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Account `blocks` block decodes at `level` (1 or 2) of a two-level merge.
    pub fn record_level_block_decodes(&self, level: u8, blocks: u64) {
        let counter = if level == 1 {
            &self.inner.level1_block_decodes
        } else {
            &self.inner.level2_block_decodes
        };
        counter.fetch_add(blocks, Ordering::Relaxed);
    }

    /// Account one write of `bytes` run bytes to scratch, as stored.
    pub fn record_scratch_write(&self, bytes: u64) {
        self.inner
            .scratch_write_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        self.inner.scratch_writes.fetch_add(1, Ordering::Relaxed);
    }

    /// Account `bytes` of run bytes read back from scratch, as stored.
    pub fn record_scratch_read(&self, bytes: u64) {
        self.inner
            .scratch_read_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// Open a run's scope only if no enclosing driver already opened one. This
    /// is what [`crate::rewrite::rewrite_and_publish`] calls: driven under
    /// `compact_bucket` it must keep that run's already-counted LIST and
    /// record reads, and driven directly it must still start from zero.
    /// Returns whether THIS call opened the scope: the opener is the frame
    /// that must emit the run's report exactly once, so a rewrite dispatched by
    /// an outer driver (which opened first) stays silent and the outer driver
    /// reports. The open is a compare-exchange, so of two racing direct
    /// callers exactly one becomes the opener and only that one clears the
    /// counters -- though sharing one ledger across CONCURRENT runs remains a
    /// misuse (the counters are one pool; see the module doc's one-ledger-per-
    /// run contract), the flag itself cannot elect two openers.
    pub fn reset_for_run_unless_open(&self) -> bool {
        if self
            .inner
            .run_open
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.clear_counters();
            return true;
        }
        false
    }

    /// RAII closer for a run scope: closes the scope on drop unless disarmed,
    /// so a driver future cancelled mid-run cannot leave a stale open scope
    /// that would silence the next direct rewrite's report. The normal path
    /// emits its report first, then calls [`RunScopeGuard::close`], which
    /// disarms the drop path.
    pub fn run_scope_guard(&self) -> RunScopeGuard<'_> {
        RunScopeGuard {
            ledger: self,
            armed: true,
        }
    }

    /// Close the run's scope. The counters are left intact (a caller reads the
    /// report after the run returns, including after an error); only the next
    /// [`Self::reset_for_run_unless_open`] is affected.
    pub fn end_run(&self) {
        *self.prespill_stretch() = None;
        self.inner.run_open.store(false, Ordering::Relaxed);
    }

    /// Whether a run's scope is currently open.
    pub fn run_is_open(&self) -> bool {
        self.inner.run_open.load(Ordering::Relaxed)
    }

    /// The full per-phase split. See [`RunRequestReport`]; do not sum the two
    /// byte kinds.
    pub fn report(&self) -> RunRequestReport {
        let read = |phase: RequestPhase| {
            let counters = &self.inner.phases[phase.index()];
            PhaseRequests {
                requests: counters.requests.load(Ordering::Relaxed),
                wire_bytes_received: counters.wire_bytes_received.load(Ordering::Relaxed),
                wire_bytes_sent: counters.wire_bytes_sent.load(Ordering::Relaxed),
            }
        };
        RunRequestReport {
            list: read(RequestPhase::List),
            record_read: read(RequestPhase::RecordRead),
            catalog_read: read(RequestPhase::CatalogRead),
            block_read: read(RequestPhase::BlockRead),
            part_put: read(RequestPhase::PartPut),
            part_put_retries: self.inner.part_put_retries.load(Ordering::Relaxed),
            publish: read(RequestPhase::Publish),
            coordinate: read(RequestPhase::Coordinate),
            floor_read: read(RequestPhase::FloorRead),
            count_index: read(RequestPhase::CountIndex),
            merge_passes: self.inner.merge_passes.load(Ordering::Relaxed),
            merge_resident_bytes: self.inner.merge_resident_bytes.load(Ordering::Relaxed),
            level1_groups: self.inner.level1_groups.load(Ordering::Relaxed),
            level1_passes: self.inner.level1_passes.load(Ordering::Relaxed),
            level2_passes: self.inner.level2_passes.load(Ordering::Relaxed),
            level1_block_decodes: self.inner.level1_block_decodes.load(Ordering::Relaxed),
            level2_block_decodes: self.inner.level2_block_decodes.load(Ordering::Relaxed),
            scratch_write_bytes: self.inner.scratch_write_bytes.load(Ordering::Relaxed),
            scratch_writes: self.inner.scratch_writes.load(Ordering::Relaxed),
            scratch_read_bytes: self.inner.scratch_read_bytes.load(Ordering::Relaxed),
            level1_workers: self.inner.level1_workers.load(Ordering::Relaxed),
            level2_workers: self.inner.level2_workers.load(Ordering::Relaxed),
            level2_workers_predicted: self.inner.level2_workers_predicted.load(Ordering::Relaxed),
            level2_ranges: self.inner.level2_ranges.load(Ordering::Relaxed),
            encode_builders: self.inner.encode_builders.load(Ordering::Relaxed),
            scatter_rows: self.inner.scatter_rows.load(Ordering::Relaxed),
            fallback_rows: self.inner.fallback_rows.load(Ordering::Relaxed),
            fallback_reason: *self.fallback_reason(),
        }
    }
}

/// RAII closer for a run scope (see [`RequestLedger::run_scope_guard`]).
/// Dropping it while armed closes the scope, so a cancelled driver future
/// cannot leave a stale open flag behind; the normal path emits its report
/// and then calls [`Self::close`].
pub struct RunScopeGuard<'a> {
    ledger: &'a RequestLedger,
    armed: bool,
}

impl RunScopeGuard<'_> {
    /// Close the scope on the normal path, disarming the drop closer.
    pub fn close(mut self) {
        self.armed = false;
        self.ledger.end_run();
    }
}

impl Drop for RunScopeGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.ledger.end_run();
        }
    }
}

/// When a call site issued a store request, for the latency a `note_*` hook
/// records once the result is in. Holds no reading when no ledger was
/// installed at [`request_timer`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct RequestTimer {
    started: Option<tokio::time::Instant>,
}

impl RequestTimer {
    /// Nanoseconds since [`request_timer`] started this timer, `None` when it
    /// was started with no ledger installed.
    fn elapsed_ns(self) -> Option<u64> {
        self.started
            .map(|started| ns_between(started, tokio::time::Instant::now()))
    }
}

fn ns_between(from: tokio::time::Instant, to: tokio::time::Instant) -> u64 {
    u64::try_from(to.duration_since(from).as_nanos()).unwrap_or(u64::MAX)
}

/// Times one catalog load's decode: the stretches between
/// [`Self::start`] and [`Self::stop`], added up and recorded into the ledger
/// once, when the timer drops. Dropping ends a running stretch, so a load that
/// returns early, on an error included, records what it decoded. With no
/// ledger it reads no clock and records nothing.
#[derive(Debug)]
pub(crate) struct CatalogDecodeTimer<'a> {
    ledger: Option<&'a RequestLedger>,
    running: Option<RequestTimer>,
    decode_ns: u64,
}

impl<'a> CatalogDecodeTimer<'a> {
    /// A stopped timer.
    pub(crate) fn new(ledger: Option<&'a RequestLedger>) -> Self {
        Self {
            ledger,
            running: None,
            decode_ns: 0,
        }
    }

    /// Begin a stretch.
    pub(crate) fn start(&mut self) {
        self.running = Some(request_timer(self.ledger));
    }

    /// End the running stretch, if there is one.
    pub(crate) fn stop(&mut self) {
        let stretch = self.running.take().and_then(RequestTimer::elapsed_ns);
        self.decode_ns = self.decode_ns.saturating_add(stretch.unwrap_or(0));
    }
}

impl Drop for CatalogDecodeTimer<'_> {
    fn drop(&mut self) {
        self.stop();
        if let Some(l) = self.ledger {
            l.record_catalog_decode(self.decode_ns);
        }
    }
}

/// Record the wall time of a catalog fan-out into `ledger` if one is
/// installed. `timer` is the [`request_timer`] started just before the
/// fan-out's loads were driven.
pub(crate) fn note_catalog_load_wall(ledger: Option<&RequestLedger>, timer: RequestTimer) {
    if let Some(l) = ledger {
        l.record_catalog_load_wall(timer);
    }
}

/// Record that `in_flight` record reads of one run are in flight into `ledger`
/// if one is installed.
pub(crate) fn note_record_reads_in_flight(ledger: Option<&RequestLedger>, in_flight: u64) {
    if let Some(l) = ledger {
        l.record_record_reads_in_flight(in_flight);
    }
}

/// Record that a run took `records` commit records from memory in place of
/// reading them into `ledger` if one is installed.
pub(crate) fn note_record_reads_reused(ledger: Option<&RequestLedger>, records: usize) {
    if let Some(l) = ledger {
        l.record_record_reads_reused(records as u64);
    }
}

/// Record that `in_flight` catalog loads of one fan-out are in flight into
/// `ledger` if one is installed.
pub(crate) fn note_catalog_loads_in_flight(ledger: Option<&RequestLedger>, in_flight: u64) {
    if let Some(l) = ledger {
        l.record_catalog_loads_in_flight(in_flight);
    }
}

/// Open `ledger`'s pre-spill stretch if one is installed. The run's outermost
/// driver calls this just before its planning LIST; steps recorded on a ledger
/// with no open stretch record nothing.
pub(crate) fn start_prespill(ledger: Option<&RequestLedger>) {
    if let Some(l) = ledger {
        l.start_prespill();
    }
}

/// End `step` of `ledger`'s pre-spill stretch and start the next one, on one
/// clock reading. The returned timer started at that reading, for a caller
/// whose next step is timed under another figure too
/// ([`note_catalog_load_wall`]).
pub(crate) fn note_prespill(ledger: Option<&RequestLedger>, step: PrespillStep) -> RequestTimer {
    let timer = request_timer(ledger);
    if let (Some(l), Some(now)) = (ledger, timer.started) {
        l.cut_prespill(step, now);
    }
    timer
}

/// Start timing a store request the caller is about to issue. Reads the clock
/// only when `ledger` is installed; with none it is an `Option` check.
///
/// The duration the matching `note_*` call records is a call-site duration:
/// from this call to that one, which a call site places directly around the
/// request. It includes time the request's future was not polled. The store's
/// own GET latency is `ravel_object_store::instrument::StoreMetrics::get_latency`.
pub(crate) fn request_timer(ledger: Option<&RequestLedger>) -> RequestTimer {
    RequestTimer {
        started: ledger.map(|_| tokio::time::Instant::now()),
    }
}

/// Record one GET into `ledger` if one is installed, whether or not it
/// succeeded: a failed GET still spent the request, and carried no payload
/// back. Takes the result by reference so a call site keeps its `?`. `timer`
/// is the [`request_timer`] started before the GET was issued.
pub(crate) fn note_get(
    ledger: Option<&RequestLedger>,
    phase: RequestPhase,
    timer: RequestTimer,
    result: &std::result::Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError>,
) {
    if let Some(l) = ledger {
        l.record_latency(phase, 1, timer);
        l.record_get(phase, result.as_ref().map_or(0, |g| g.data.len() as u64));
    }
}

/// Record one PUT of `payload_len` bytes into `ledger` if one is installed.
/// Called on every outcome: a rejected write (`AlreadyExists`, a failed
/// precondition) still sent the body. `timer` is the [`request_timer`]
/// started before the PUT was issued.
pub(crate) fn note_put(
    ledger: Option<&RequestLedger>,
    phase: RequestPhase,
    timer: RequestTimer,
    payload_len: u64,
) {
    if let Some(l) = ledger {
        l.record_latency(phase, 1, timer);
        l.record_put(phase, payload_len);
    }
}

/// Record one part PUT retry attempt into `ledger` if one is installed.
pub(crate) fn note_part_put_retry(ledger: Option<&RequestLedger>) {
    if let Some(l) = ledger {
        l.record_part_put_retry();
    }
}

/// Record one HEAD, or one listing page, into `ledger` if one is installed.
/// `timer` is the [`request_timer`] started before the request was issued.
pub(crate) fn note_metadata(
    ledger: Option<&RequestLedger>,
    phase: RequestPhase,
    timer: RequestTimer,
) {
    if let Some(l) = ledger {
        l.record_latency(phase, 1, timer);
        l.record_metadata(phase);
    }
}

/// Record `requests` requests of the claim protocol into `ledger` if one is
/// installed, all issued by one `ravel_fleet::claim` call that `timer` spans
/// (see the [module docs](self#request-latency)).
pub(crate) fn note_coordinate(ledger: Option<&RequestLedger>, requests: u32, timer: RequestTimer) {
    if let Some(l) = ledger {
        l.record_latency(RequestPhase::Coordinate, u64::from(requests), timer);
        for _ in 0..requests {
            l.record_metadata(RequestPhase::Coordinate);
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn phase_indices_are_dense_and_in_report_order() {
        for (expected, phase) in RequestPhase::ALL.iter().enumerate() {
            assert_eq!(phase.index(), expected, "{} index moved", phase.name());
        }
    }

    /// Totals sum within a kind and never across kinds: a report carrying both
    /// received and sent bytes reports each separately, and the request total is
    /// the sum of the per-phase counts.
    #[test]
    fn totals_stay_within_one_byte_kind() {
        let ledger = RequestLedger::new();
        ledger.reset_for_run();
        ledger.record_metadata(RequestPhase::List);
        ledger.record_get(RequestPhase::RecordRead, 100);
        ledger.record_get(RequestPhase::CatalogRead, 250);
        ledger.record_put(RequestPhase::PartPut, 4_000);
        ledger.record_put(RequestPhase::Publish, 70);
        ledger.record_metadata(RequestPhase::Publish);

        let report = ledger.report();
        assert_eq!(report.total_requests(), 6);
        assert_eq!(report.total_wire_bytes_received(), 350);
        assert_eq!(report.total_wire_bytes_sent(), 4_070);
        assert_eq!(report.list.requests, 1);
        assert_eq!(report.list.wire_bytes_received, 0);
        assert_eq!(report.list.wire_bytes_sent, 0);
        assert_eq!(report.publish.requests, 2);
        assert_eq!(report.publish.wire_bytes_sent, 70);
    }

    /// `reset_for_run` clears; `reset_for_run_unless_open` does not clear a
    /// scope an enclosing driver already opened, and does clear once it closed.
    #[test]
    fn run_scope_protects_an_enclosing_drivers_figures() {
        let ledger = RequestLedger::new();
        ledger.reset_for_run();
        ledger.record_metadata(RequestPhase::List);
        ledger.reset_for_run_unless_open();
        assert_eq!(
            ledger.report().list.requests,
            1,
            "a nested reset must not wipe the driver's LIST"
        );

        ledger.end_run();
        ledger.reset_for_run_unless_open();
        assert_eq!(
            ledger.report().list.requests,
            0,
            "once the scope closed, the next entry starts from zero"
        );
        assert!(ledger.run_is_open());
    }

    /// Figures of a run through the scatter route: a LIST, a record read, a
    /// part PUT and the route's row count.
    fn record_scatter_run(ledger: &RequestLedger) {
        ledger.record_metadata(RequestPhase::List);
        ledger.record_get(RequestPhase::RecordRead, 100);
        ledger.record_put(RequestPhase::PartPut, 4_000);
        ledger.record_scatter_rows(120_000);
    }

    /// Figures of a run the scatter route refused and the two-level merge
    /// built.
    fn record_two_level_run(ledger: &RequestLedger) {
        ledger.record_metadata(RequestPhase::List);
        ledger.record_scatter_fallback(7, "scratch_headroom");
        ledger.record_level1_groups(5);
        ledger.record_level1_workers(1);
        ledger.record_level2_ranges(4, 4);
        ledger.record_put(RequestPhase::PartPut, 9_000);
    }

    /// A ledger made without a history returns none, whichever path cleared
    /// its runs.
    #[test]
    fn a_ledger_without_history_keeps_none() {
        for ledger in [RequestLedger::new(), RequestLedger::default()] {
            ledger.reset_for_run();
            record_scatter_run(&ledger);
            ledger.end_run();
            assert!(ledger.reset_for_run_unless_open());
            record_two_level_run(&ledger);
            ledger.reset_for_run();
            assert_eq!(ledger.run_history(), Vec::new());
        }
    }

    /// The history holds one report per cleared run, in order, each equal to
    /// what `report()` returned just before that run was cleared, and the
    /// current run joins it only at the next clear.
    #[test]
    fn the_run_history_holds_each_cleared_run_in_order() {
        let ledger = RequestLedger::with_run_history();
        ledger.reset_for_run();
        record_scatter_run(&ledger);
        let first = ledger.report();
        assert_eq!(
            (
                first.scatter_rows,
                first.part_put.requests,
                first.list.requests
            ),
            (120_000, 1, 1)
        );
        assert_eq!(
            ledger.run_history(),
            Vec::new(),
            "the current run is not in the history"
        );

        ledger.reset_for_run();
        assert_eq!(ledger.run_history(), vec![first]);
        assert_eq!(ledger.report(), RunRequestReport::default());
        record_two_level_run(&ledger);
        let second = ledger.report();
        assert_eq!(
            (
                second.level1_groups,
                second.level1_workers,
                second.level2_workers,
                second.level2_ranges,
                second.fallback_rows,
                second.fallback_reason,
                second.scatter_rows,
            ),
            (5, 1, 4, 4, 7, Some("scratch_headroom"), 0)
        );
        assert_eq!(
            ledger.run_history(),
            vec![first],
            "the current run is not in the history"
        );

        ledger.reset_for_run();
        assert_eq!(ledger.run_history(), vec![first, second]);
    }

    /// Both clear paths append: `reset_for_run`, and a
    /// `reset_for_run_unless_open` that opens the scope. One that finds the
    /// scope open clears nothing and appends nothing.
    #[test]
    fn both_clear_paths_append_to_the_run_history() {
        let ledger = RequestLedger::with_run_history();
        ledger.reset_for_run();
        record_scatter_run(&ledger);
        let first = ledger.report();
        ledger.end_run();

        assert!(ledger.reset_for_run_unless_open());
        assert_eq!(ledger.run_history(), vec![first]);
        record_two_level_run(&ledger);
        let second = ledger.report();
        assert_ne!(first, second);

        assert!(!ledger.reset_for_run_unless_open());
        assert_eq!(ledger.run_history(), vec![first]);
        assert_eq!(ledger.report(), second);

        ledger.reset_for_run();
        assert_eq!(ledger.run_history(), vec![first, second]);
    }

    /// The first clear of a ledger that has counted nothing appends nothing,
    /// on either clear path. Figures counted before the first clear are kept,
    /// and a later run that counted nothing is kept as an all-zero report.
    #[test]
    fn the_first_clear_of_an_untouched_ledger_appends_nothing() {
        let ledger = RequestLedger::with_run_history();
        ledger.reset_for_run();
        assert_eq!(ledger.run_history(), Vec::new());
        ledger.reset_for_run();
        assert_eq!(ledger.run_history(), vec![RunRequestReport::default()]);

        let ledger = RequestLedger::with_run_history();
        assert!(ledger.reset_for_run_unless_open());
        assert_eq!(ledger.run_history(), Vec::new());

        let ledger = RequestLedger::with_run_history();
        record_scatter_run(&ledger);
        let before_any_run = ledger.report();
        ledger.reset_for_run();
        assert_eq!(ledger.run_history(), vec![before_any_run]);
        assert_eq!(before_any_run.scatter_rows, 120_000);
    }

    const MS: u64 = 1_000_000;

    /// Issue one request of `phase` that takes `ms` on the paused clock: the
    /// timer is started, the clock moves, and the hook for `kind` records it.
    async fn timed_request(ledger: &RequestLedger, phase: RequestPhase, kind: &str, ms: u64) {
        let timer = request_timer(Some(ledger));
        tokio::time::advance(std::time::Duration::from_millis(ms)).await;
        match kind {
            "get" => note_get(
                Some(ledger),
                phase,
                timer,
                &Err(ravel_object_store::StoreError::NotFound),
            ),
            "put" => note_put(Some(ledger), phase, timer, 10),
            _ => note_metadata(Some(ledger), phase, timer),
        }
    }

    /// Three GETs of 5, 20 and 7 ms under `catalog_read`, two PUTs of 11 and
    /// 3 ms under `part_put`, one 9 ms listing page, one 30 ms claim call
    /// that issued three requests, and one [`record_catalog_load`].
    async fn record_timed_run(ledger: &RequestLedger) {
        for ms in [5, 20, 7] {
            timed_request(ledger, RequestPhase::CatalogRead, "get", ms).await;
        }
        for ms in [11, 3] {
            timed_request(ledger, RequestPhase::PartPut, "put", ms).await;
        }
        timed_request(ledger, RequestPhase::List, "metadata", 9).await;
        let timer = request_timer(Some(ledger));
        tokio::time::advance(std::time::Duration::from_millis(30)).await;
        note_coordinate(Some(ledger), 3, timer);
        record_catalog_load(ledger).await;
    }

    /// A 40 ms catalog fan-out of two loads. The first decodes for 4 ms,
    /// waits 21 ms with its timer stopped, then decodes for 6 ms up to its
    /// return; the second decodes for 9 ms.
    async fn record_catalog_load(ledger: &RequestLedger) {
        let ms = |ms| tokio::time::advance(std::time::Duration::from_millis(ms));
        let wall = request_timer(Some(ledger));
        {
            let mut decode = CatalogDecodeTimer::new(Some(ledger));
            decode.start();
            ms(4).await;
            decode.stop();
            ms(21).await;
            decode.start();
            ms(6).await;
        }
        {
            let mut decode = CatalogDecodeTimer::new(Some(ledger));
            decode.start();
            ms(9).await;
        }
        for in_flight in [1, 2, 1] {
            note_catalog_loads_in_flight(Some(ledger), in_flight);
        }
        for in_flight in [1, 2, 3, 2] {
            note_record_reads_in_flight(Some(ledger), in_flight);
        }
        note_record_reads_reused(Some(ledger), 6);
        note_catalog_load_wall(Some(ledger), wall);
    }

    fn latency(timed_requests: u64, sum_ms: u64, max_ms: u64) -> PhaseLatency {
        PhaseLatency {
            timed_requests,
            latency_ns_sum: sum_ms * MS,
            latency_ns_max: max_ms * MS,
        }
    }

    /// Each phase keeps its own count, sum and maximum of the timed
    /// durations, a phase that issued nothing stays at zero, and every timed
    /// request is also a counted one. The catalog load keeps its wall time and
    /// the sum of both loads' decode stretches, the stopped 21 ms left out.
    ///
    /// Fails against a `request_timer` that never reads the clock
    /// (`started: None`): every figure reads zero. Fails against a
    /// `record_catalog_decode` that stores instead of adding: the decode sum
    /// reads the second load's 9 ms.
    #[tokio::test(start_paused = true)]
    async fn latency_is_counted_summed_and_maxed_per_phase() {
        let ledger = RequestLedger::new();
        ledger.reset_for_run();
        record_timed_run(&ledger).await;

        let report = ledger.latency_report();
        assert_eq!(
            report,
            RunLatencyReport {
                list: latency(1, 9, 9),
                catalog_read: latency(3, 32, 20),
                part_put: latency(2, 14, 11),
                coordinate: latency(3, 30, 30),
                catalog_load_wall_ns: 40 * MS,
                record_reads_in_flight_max: 3,
                record_reads_reused: 6,
                catalog_load_in_flight_max: 2,
                catalog_decode_ns_sum: 19 * MS,
                ..RunLatencyReport::default()
            },
            "count, sum and max per phase"
        );
        let requests = ledger.report();
        for phase in RequestPhase::ALL {
            assert_eq!(
                report.phase(phase).timed_requests,
                requests.phase(phase).requests,
                "{}: every request went through a timer",
                phase.name()
            );
        }
    }

    /// Both clear paths zero the latency figures with the counters:
    /// `reset_for_run`, and a `reset_for_run_unless_open` that opens the
    /// scope. One that finds the scope open clears nothing.
    ///
    /// Fails against a `zero_counters` that leaves the three latency atomics,
    /// the record read peak, or any catalog load atomic, alone: the first run's
    /// figures are still there after the reset.
    #[tokio::test(start_paused = true)]
    async fn both_clear_paths_clear_the_latency() {
        let ledger = RequestLedger::new();
        ledger.reset_for_run();
        record_timed_run(&ledger).await;
        let first = ledger.latency_report();
        assert_eq!(first.catalog_read, latency(3, 32, 20));
        assert_eq!(
            (
                first.record_reads_in_flight_max,
                first.catalog_load_wall_ns,
                first.catalog_load_in_flight_max,
                first.catalog_decode_ns_sum
            ),
            (3, 40 * MS, 2, 19 * MS)
        );

        ledger.reset_for_run();
        assert_eq!(
            ledger.latency_report(),
            RunLatencyReport::default(),
            "reset_for_run clears the latency"
        );

        timed_request(&ledger, RequestPhase::BlockRead, "get", 4).await;
        assert!(!ledger.reset_for_run_unless_open());
        assert_eq!(
            ledger.latency_report().block_read,
            latency(1, 4, 4),
            "a nested reset clears nothing"
        );

        ledger.end_run();
        assert!(ledger.reset_for_run_unless_open());
        assert_eq!(
            ledger.latency_report(),
            RunLatencyReport::default(),
            "reset_for_run_unless_open clears the latency when it opens the scope"
        );
    }

    /// Every step of a pre-spill stretch, in order, with a length in
    /// milliseconds no other step or run of steps shares.
    const STEP_MS: [(PrespillStep, u64); PrespillStep::COUNT] = [
        (PrespillStep::Listing, 1),
        (PrespillStep::Gates, 2),
        (PrespillStep::RecordReads, 4),
        (PrespillStep::AdmitAndClaim, 8),
        (PrespillStep::ValidateAndHash, 16),
        (PrespillStep::InputSetCheckpoint, 32),
        (PrespillStep::CatalogLoad, 64),
        (PrespillStep::UnwritableCheck, 128),
        (PrespillStep::FieldUnion, 256),
        (PrespillStep::StreamUnion, 512),
        (PrespillStep::DeclaredSchema, 1_024),
        (PrespillStep::BloomScope, 2_048),
        (PrespillStep::PlanRowGroups, 4_096),
        (PrespillStep::PlanStreams, 8_192),
    ];

    /// Drive `steps` on the paused clock, each ending after its length.
    async fn record_prespill(ledger: &RequestLedger, steps: &[(PrespillStep, u64)]) {
        let mut began = request_timer(Some(ledger));
        for &(step, ms) in steps {
            tokio::time::advance(std::time::Duration::from_millis(ms)).await;
            if step == PrespillStep::CatalogLoad {
                note_catalog_load_wall(Some(ledger), began);
            } else {
                began = note_prespill(Some(ledger), step);
            }
        }
    }

    /// Each interval reads its own step's length, the catalog load's under
    /// `catalog_load_wall_ns`, and they add up to the stretch, 2^14 - 1 ms. A
    /// stretch cut short reads 0 for the rest and ends at its last step.
    ///
    /// Fails against a `cut_prespill` that leaves `last_cut` where it was
    /// (every interval then starts at the stretch's start), and against one
    /// that does not add some step's length.
    #[tokio::test(start_paused = true)]
    async fn the_prespill_intervals_tile_the_stretch() {
        let ledger = RequestLedger::new();
        ledger.reset_for_run();
        tokio::time::advance(std::time::Duration::from_millis(77)).await;
        start_prespill(Some(&ledger));
        record_prespill(&ledger, &STEP_MS).await;
        assert_eq!(
            ledger.latency_report(),
            RunLatencyReport {
                catalog_load_wall_ns: 64 * MS,
                prespill: PrespillWalls {
                    listing_wall_ns: MS,
                    gates_wall_ns: 2 * MS,
                    record_reads_wall_ns: 4 * MS,
                    admit_and_claim_wall_ns: 8 * MS,
                    validate_and_hash_wall_ns: 16 * MS,
                    input_set_checkpoint_wall_ns: 32 * MS,
                    unwritable_check_wall_ns: 128 * MS,
                    field_union_wall_ns: 256 * MS,
                    stream_union_wall_ns: 512 * MS,
                    declared_schema_wall_ns: 1_024 * MS,
                    bloom_scope_wall_ns: 2_048 * MS,
                    plan_row_groups_wall_ns: 4_096 * MS,
                    plan_streams_wall_ns: 8_192 * MS,
                    wall_ns: 16_383 * MS,
                },
                ..RunLatencyReport::default()
            }
        );

        ledger.reset_for_run();
        assert_eq!(ledger.latency_report(), RunLatencyReport::default());
        start_prespill(Some(&ledger));
        record_prespill(&ledger, &STEP_MS[..3]).await;
        tokio::time::advance(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            ledger.latency_report().prespill,
            PrespillWalls {
                listing_wall_ns: MS,
                gates_wall_ns: 2 * MS,
                record_reads_wall_ns: 4 * MS,
                wall_ns: 7 * MS,
                ..PrespillWalls::default()
            }
        );
    }

    /// With no stretch open, before the first and after the run's scope
    /// closes, a step records nothing and a catalog load still records its
    /// own wall.
    ///
    /// Fails against an `end_run` that leaves the stretch open.
    #[tokio::test(start_paused = true)]
    async fn a_step_outside_a_stretch_records_nothing() {
        let ledger = RequestLedger::new();
        ledger.reset_for_run();
        record_prespill(&ledger, &STEP_MS).await;
        let load_only = RunLatencyReport {
            catalog_load_wall_ns: 64 * MS,
            ..RunLatencyReport::default()
        };
        assert_eq!(ledger.latency_report(), load_only);

        ledger.reset_for_run();
        start_prespill(Some(&ledger));
        ledger.end_run();
        record_prespill(&ledger, &STEP_MS).await;
        assert_eq!(ledger.latency_report(), load_only);
    }

    /// A request recorded with no started timer is counted and not timed:
    /// through the `record_*` methods, and through a hook handed a timer that
    /// was started with no ledger installed. Such a timer holds no clock
    /// reading.
    #[tokio::test(start_paused = true)]
    async fn a_request_recorded_without_a_timer_records_no_latency() {
        let ledger = RequestLedger::new();
        ledger.reset_for_run();
        ledger.record_get(RequestPhase::RecordRead, 100);
        ledger.record_put(RequestPhase::PartPut, 4_000);
        ledger.record_metadata(RequestPhase::List);

        let unstarted = request_timer(None);
        assert!(
            unstarted.started.is_none(),
            "no ledger: the clock is not read"
        );
        tokio::time::advance(std::time::Duration::from_millis(50)).await;
        note_metadata(Some(&ledger), RequestPhase::Publish, unstarted);
        note_coordinate(Some(&ledger), 2, unstarted);

        assert_eq!(ledger.report().total_requests(), 6);
        assert_eq!(ledger.latency_report(), RunLatencyReport::default());

        // With no ledger installed a hook records nowhere, timer or not.
        note_put(
            None,
            RequestPhase::PartPut,
            request_timer(Some(&ledger)),
            10,
        );
        assert_eq!(ledger.report().total_requests(), 6);
        assert_eq!(ledger.latency_report(), RunLatencyReport::default());
    }

    /// Clones of one ledger share one history: a run recorded and cleared
    /// through one clone reads back through the other.
    #[test]
    fn clones_share_one_run_history() {
        let ledger = RequestLedger::with_run_history();
        let clone = ledger.clone();
        ledger.reset_for_run();
        record_scatter_run(&clone);
        let run = ledger.report();
        assert_eq!(run.scatter_rows, 120_000);
        clone.reset_for_run();
        assert_eq!(ledger.run_history(), vec![run]);
        assert_eq!(clone.run_history(), vec![run]);
    }
}
