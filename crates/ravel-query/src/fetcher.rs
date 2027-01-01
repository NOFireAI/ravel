//! SegmentFetcher: footer-first suffix reads, identity verification, matcher
//! pruning, and coalesced byte-range page fetches over one segment
//! (docs/query-engine.md "Flow", docs/segment-format.md reader protocol).

use bytes::Bytes;
use futures::future::join_all;
use ravel_cache::{Cache, CacheKey, ReadOutcome, SingleFlightError, TieredCache};
use ravel_catalog::{SegmentLevel, SegmentRef, tallied_get};
use ravel_object_store::get_latency::InGetPhase;
use ravel_object_store::{Etag, GetOutcome, GetRange, ObjectStoreBackend, StoreError, Version};
use ravel_promql::{LabelMatcher, MatchOp, matches_series};
use ravel_segment::{
    CatalogCharge, ExpectedIdentity, Footer, FooterLocation, FooterOutcome, HistogramValue,
    ReaderLimits, RunEntry, SampleProvenance, SeriesEntry, SeriesEntryV4, ValPageKind, ValueKind,
    check_identity, decode_catalog_filtered_v4_charged, decode_catalog_matching_v4_charged,
    decode_catalog_v4_charged, decode_catalog_v5_charged, decode_catalog_v5_chunked_charged,
    decode_catalog_v5_chunked_matching_charged, decode_run_histogram_pages, decode_run_pages_soa,
    hist_page_heap_bound, label_dict_holds_all, open_from_suffix, page_payload_len, plan_ranges_v4,
};
use ravel_types::accounting::{AccessIntent, AccountedOp, QueryAccounting};

use crate::phase_accounting::{PhaseAccounting, QueryPhase};
use ravel_cpu_gate::{CpuGateError, JobSize, ReadGate, ReadSite};
use ravel_types::{LabelSet, Sample, SeriesId, TenantHash};
use tracing::Instrument;

/// Section kinds from docs/segment-format.md (not exported by
/// `ravel-segment`). LABEL_DICT + SERIES_IDS + SERIES_META are the catalog
/// sections a below-threshold v5 object carries; SERIES_META's absence (it is
/// replaced by SERIES_IDX + SERIES_META_CHUNKS) marks a sparse object at or
/// above the 4096-series threshold.
pub(crate) const SECTION_LABEL_DICT: u32 = 1;
const SECTION_SERIES_IDS: u32 = 5;
const SECTION_SERIES_META: u32 = 6;
const SECTION_SERIES_IDX: u32 = 8;
const SECTION_SERIES_META_CHUNKS: u32 = 9;

/// `Compression.COMPRESSION_NONE` from proto/ravel/segment.proto, the same way
/// the section kinds above are spelled here: `ravel-segment` keeps its own
/// copy private.
const COMPRESSION_NONE: i32 = 0;

/// Store-sourced GET cost, either of a single `guarded_get` call or accumulated
/// across the coalesced GETs of one `ensure_ranges` call. It scopes ADR-0044
/// decision 5's per-span `s3_requests`/`s3_bytes` to bytes that actually
/// crossed the network, so the `segment_open`/`page_fetch` spans never count
/// cache-served bytes as S3 traffic.
///
/// `guarded_get` routes cache-eligible ranges through `cached_get`, which on a
/// hit returns bytes with no store round trip at all
/// (`accounting.record_cache_hit`, never an `AccountedOp::Get`). A cache hit
/// therefore contributes `{0, 0}` here, and so does a late serve: a
/// single-flight follower riding another caller's in-flight GET on either cache
/// kind, or a RAM-only cache's recheck serve. A late serve stays a cache miss
/// in the query accounting; it only made no GET. A store GET -- the uncached
/// path, or the cache-miss leader that ran the fetch -- contributes
/// `{1, bytes_len}`.
///
/// A local per-call value is used rather than a before/after `QueryAccounting`
/// delta because `engine.rs` runs one segment future per `buffer_unordered`
/// slot against the same accounting handle, so between one phase's before- and
/// after-snapshot a sibling segment's GETs would bump the shared counters and
/// the delta would capture their bytes too. `requests` is the number of
/// store-sourced GETs (cache hits excluded); `bytes` is the sum of the bytes
/// those store GETs returned.
#[derive(Default, Clone, Copy)]
struct GetCost {
    requests: u64,
    bytes: u64,
}

/// What a catalog decode is charged before it runs (ADR-1702 decision 6): the
/// footer-declared `uncompressed_len` of every catalog section the object
/// carries, each through [`ravel_memory::decoded_charge`] against the reader's
/// section ceiling.
///
/// SERIES_META_CHUNKS is the exception, and `meta_chunks_inflated` is what
/// replaces its footer figure when the chunk directory is readable. That
/// section carries no section-level compression, so its `uncompressed_len` is
/// the STORED (zstd) frames' length, while `decode_catalog_v5_chunked`
/// inflates every frame and keeps an entry for every series in it. Charging
/// the footer figure there charges the compressed size for an output several
/// times larger.
fn catalog_decode_len(
    footer: &Footer,
    limits: ReaderLimits,
    meta_chunks_inflated: Option<u64>,
) -> u64 {
    footer
        .sections
        .iter()
        .filter(|s| {
            matches!(
                s.kind,
                SECTION_LABEL_DICT
                    | SECTION_SERIES_IDS
                    | SECTION_SERIES_META
                    | SECTION_SERIES_IDX
                    | SECTION_SERIES_META_CHUNKS
            )
        })
        .map(|s| match (s.kind, meta_chunks_inflated) {
            (SECTION_SERIES_META_CHUNKS, Some(inflated)) => inflated,
            _ => ravel_memory::decoded_charge(
                s.uncompressed_len,
                limits.max_section_uncompressed_bytes,
            ),
        })
        .fold(0, u64::saturating_add)
}

/// The bytes SERIES_META_CHUNKS inflates to: the sum of its chunk directory's
/// `frame_uncompressed_len` (docs/segment-format.md "SERIES_IDX"), each
/// through [`ravel_memory::decoded_charge`] against the reader's section
/// ceiling, since `decode_catalog_v5_chunked` refuses a larger frame before
/// allocating it.
/// The directory lives in SERIES_IDX, which every chunked path has already
/// fetched into `regions` before the decode.
///
/// The sum walks the chunk directory itself, so its cost is bounded by the
/// directory's own bytes. A per-series walk would instead be bounded by the
/// declared `series_count`, which a crc-consistent directory can set to
/// `u32::MAX` while carrying one chunk (issue #2081).
///
/// `None` means the footer figure is the only reading available: the object
/// carries no SERIES_IDX (it is not chunked), its bytes are not in `regions`,
/// the section is stored compressed (this parse reads stored bytes, and the
/// writer always stores it uncompressed), its stored bytes fail the section
/// crc32c, or the directory does not parse. In the last two cases the decode
/// that follows fails on the same bytes. The crc is checked before the parse
/// so a corrupt directory cannot set the charge and turn a corrupt-data error
/// into a budget refusal.
fn meta_chunks_inflated_len(
    footer: &Footer,
    regions: &FetchedRegions,
    limits: ReaderLimits,
) -> Option<u64> {
    let idx = footer
        .sections
        .iter()
        .find(|s| s.kind == SECTION_SERIES_IDX)
        .filter(|s| s.comp == COMPRESSION_NONE)?;
    let bytes = regions.slice(idx.offset, idx.len)?;
    if crc32c::crc32c(&bytes) != idx.crc32c {
        return None;
    }
    let index = ravel_segment::parse_series_idx(&bytes).ok()?;
    Some(
        index
            .chunk_frame_uncompressed_lens()
            .map(|len| ravel_memory::decoded_charge(len, limits.max_section_uncompressed_bytes))
            .fold(0u64, u64::saturating_add),
    )
}

/// [`catalog_decode_len`] for a caller holding the whole object.
pub(crate) fn whole_object_catalog_decode_len(
    footer: &Footer,
    object: &Bytes,
    limits: ReaderLimits,
) -> u64 {
    let mut regions = FetchedRegions::default();
    regions.insert(0, object.clone());
    let inflated = meta_chunks_inflated_len(footer, &regions, limits);
    catalog_decode_len(footer, limits, inflated)
}

/// Heap bytes one decoded catalog entry holds once the fetched section bytes
/// are gone: the entry itself, its label set's `Label` vector with every name
/// and value string's bytes, its run vector, and its per-sample provenance.
fn catalog_entry_len(entry: &SeriesEntryV4) -> u64 {
    let labels = entry.entry.labels.iter().fold(0u64, |acc, label| {
        acc.saturating_add(std::mem::size_of::<ravel_types::Label>() as u64)
            .saturating_add(label.name.len() as u64)
            .saturating_add(label.value.len() as u64)
    });
    let runs = (entry.runs.len() as u64).saturating_mul(std::mem::size_of::<RunEntry>() as u64);
    let provenance = entry.per_sample_provenance.iter().fold(0u64, |acc, slot| {
        acc.saturating_add(std::mem::size_of::<Option<Vec<SampleProvenance>>>() as u64)
            .saturating_add(slot.as_ref().map_or(0, |v| {
                (v.len() as u64).saturating_mul(std::mem::size_of::<SampleProvenance>() as u64)
            }))
    });
    (std::mem::size_of::<SeriesEntryV4>() as u64)
        .saturating_add(labels)
        .saturating_add(runs)
        .saturating_add(provenance)
}

/// [`catalog_entry_len`] summed over the entries a decode retained.
fn retained_catalog_len(entries: &[SeriesEntryV4]) -> u64 {
    entries
        .iter()
        .map(catalog_entry_len)
        .fold(0, u64::saturating_add)
}

/// One object's contribution to a series listing
/// ([`SegmentFetcher::list_series_phase_accounted`]).
pub(crate) enum ListedObject {
    /// Every series id the object holds was already seen by the listing, so
    /// its catalog was not decoded.
    AllSeen,
    /// `ids` is every series id the object holds, matched or not; `entries`
    /// are the series matching the listing's matchers.
    Decoded {
        ids: Vec<SeriesId>,
        entries: Vec<SeriesEntry>,
    },
}

/// The series a catalog decode selected, and the reservations charging the
/// decoded catalog to the memory budget (ADR-1702 decision 6) for as long as
/// they are held: the section figure taken before the decode, and the
/// per-sample provenance the decode admitted ([`BudgetCatalogCharge`]).
/// Derefs to the entries. An empty list holds nothing: a decode that retained
/// no entries has nothing left to charge.
struct DecodedCatalog {
    entries: Vec<SeriesEntryV4>,
    reservations: Vec<ravel_memory::Reservation>,
}

impl DecodedCatalog {
    fn into_parts(self) -> (Vec<SeriesEntryV4>, Vec<ravel_memory::Reservation>) {
        (self.entries, self.reservations)
    }

    /// The bytes these entries hold reserved.
    fn held(&self) -> u64 {
        self.reservations
            .iter()
            .map(ravel_memory::Reservation::size)
            .fold(0, u64::saturating_add)
    }
}

/// The fetch memory budget as a catalog decode's [`CatalogCharge`]: each
/// figure the decoder admits is reserved before the decoder allocates it,
/// and the reservation of exactly that figure is dropped when the decoder
/// reports it freed. What is still reserved when the decode returns charges
/// the provenance of the entries it returned.
struct BudgetCatalogCharge {
    budget: std::sync::Arc<ravel_memory::MemoryBudget>,
    held: Vec<ravel_memory::Reservation>,
    refused: Option<ravel_memory::MemoryExhausted>,
    catalog_use: CatalogUse,
}

/// What the caller of a catalog decode reads from the entries it returns,
/// which decides whether the decode materializes per-sample provenance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatalogUse {
    /// The runs' samples: the provenance extension is decoded and charged.
    Samples,
    /// Series ids and labels only (a series listing): the extension's
    /// sample-major columns are skipped, so they are neither allocated nor
    /// charged, and the entries carry no per-sample provenance.
    Listing,
}

impl BudgetCatalogCharge {
    fn new(budget: &std::sync::Arc<ravel_memory::MemoryBudget>, catalog_use: CatalogUse) -> Self {
        Self {
            budget: std::sync::Arc::clone(budget),
            held: Vec::new(),
            refused: None,
            catalog_use,
        }
    }

    /// The decode's outcome with what it left reserved. A decode the budget
    /// refused is [`FetchError::FetchMemoryExhausted`] for the refused figure,
    /// any other decode error is the object's corruption, and in both cases
    /// every reservation the decode took is released here.
    fn settle<T>(
        self,
        key: &str,
        decoded: Result<T, ravel_segment::SegmentError>,
    ) -> Result<(T, Vec<ravel_memory::Reservation>), FetchError> {
        match (decoded, self.refused) {
            (Ok(value), _) => Ok((value, self.held)),
            (Err(ravel_segment::SegmentError::CatalogChargeRefused), Some(e)) => {
                Err(FetchError::FetchMemoryExhausted {
                    requested: e.requested,
                    reserved: e.reserved,
                    limit: e.limit,
                    cause: e.cause,
                })
            }
            (Err(source), _) => Err(corrupt(key, source)),
        }
    }
}

impl CatalogCharge for BudgetCatalogCharge {
    fn admit(&mut self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        match self.budget.reserve(bytes) {
            Ok(reservation) => {
                self.held.push(reservation);
                true
            }
            Err(e) => {
                self.refused = Some(e);
                false
            }
        }
    }

    fn release(&mut self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        if let Some(i) = self.held.iter().rposition(|r| r.size() == bytes) {
            self.held.swap_remove(i);
        }
    }

    fn decodes_provenance(&self) -> bool {
        self.catalog_use == CatalogUse::Samples
    }
}

impl std::ops::Deref for DecodedCatalog {
    type Target = [SeriesEntryV4];

    fn deref(&self) -> &[SeriesEntryV4] {
        &self.entries
    }
}

/// Absolute `(offset, len)` of a section by kind, from the footer.
fn section_range(footer: &Footer, kind: u32) -> Option<(u64, u64)> {
    footer
        .sections
        .iter()
        .find(|s| s.kind == kind)
        .map(|s| (s.offset, s.len))
}

/// If every matcher is a non-empty positive equality (`label = "value"`),
/// returns the `(name, value)` pairs, which then say everything the matchers
/// do: [`decode_catalog_matching_v4`] on the SERIES_META path answers the
/// selector by dictionary ordinal alone (issue #1076). Otherwise `None`, and
/// [`matches_series`] has to see a label set before a series is known to
/// match.
///
/// Excluded shapes:
/// - A regex or negated matcher (`=~`, `!~`, `!=`). The ordinal decoder only
///   resolves positive equality by dictionary ordinal.
/// - An empty-value equality (`label = ""`). Prometheus reads this as "the
///   label is absent or empty", which `matches_series` honors by treating a
///   missing label as `""`. The ordinal decoder resolves the operand against
///   the LABEL_DICT, where the empty string is not an entry, so it would return
///   zero series where `matches_series` accepts every series lacking the label.
///
/// A non-empty value simply absent from the dictionary needs no special case:
/// the ordinal decoder fails to resolve it and returns zero series,
/// which is exactly what an equality on a value no series carries must yield.
/// An empty matcher set also returns `None`: it matches every series, so there
/// is nothing to prune.
fn ordinal_equals(matchers: &[LabelMatcher]) -> Option<Vec<(&str, &str)>> {
    if matchers.is_empty() {
        return None;
    }
    let mut equals = Vec::with_capacity(matchers.len());
    for m in matchers {
        match m.op {
            MatchOp::Eq if !m.value.is_empty() => equals.push((m.name.as_str(), m.value.as_str())),
            _ => return None,
        }
    }
    Some(equals)
}

/// The decoded catalog entries whose label set satisfies `matchers`.
fn filter_matching(entries: Vec<SeriesEntryV4>, matchers: &[LabelMatcher]) -> Vec<SeriesEntryV4> {
    entries
        .into_iter()
        .filter(|e| matches_series(matchers, &e.entry.labels))
        .collect()
}

/// Default suffix length fetched on the first GET of a segment object.
pub const DEFAULT_SUFFIX_LEN: u64 = 64 * 1024;
/// Default maximum gap between two planned byte ranges that still get
/// coalesced into a single GET.
pub const DEFAULT_COALESCE_GAP: u64 = 64 * 1024;
/// Default size at or below which the first GET fetches the whole object in
/// one request instead of a footer suffix. The commit record
/// carries the exact object size, so a small object is read whole up front:
/// its footer, catalog sections, and page bytes then all resolve from that
/// one buffer with no second probe. Above the threshold the footer-suffix
/// path is kept, which reads only the tail and coalesces the page GETs it
/// actually needs. 512 KiB comfortably covers a typical ~30 KiB L0 flush and
/// the small end of the L1 part distribution while never whole-object-reading
/// a large compacted part just to reach its footer.
pub const DEFAULT_WHOLE_OBJECT_THRESHOLD: u64 = 512 * 1024;
/// Permit count of the private [`crate::GetLimiter`] that [`SegmentFetcher::new`]
/// (and `SpanSegmentFetcher::new`) builds. A fetcher's clones share its
/// limiter, so the count bounds in-flight GETs across all of them, until
/// [`SegmentFetcher::with_get_limiter`] or
/// [`SegmentFetcher::with_max_concurrent_gets`] replaces it. A
/// [`crate::QueryEngine`] wires every fetcher it owns to one limiter sized by
/// `store_get_concurrency()`, and `ravel-server` wires one process-wide limiter
/// (`--store-get-concurrency`, default `max(8, 2 * cores)`) into every fetcher
/// it builds, so inside the server this constant bounds nothing.
pub const DEFAULT_MAX_CONCURRENT_GETS: usize = 16;
/// Most page-range GETs one fetch of an L0 segment issues, and since ADR-2066
/// the most chunk-run GETs one ranged read of an L0 RLOG object issues
/// (`log_fetcher.rs`, `chunk_run_cap`): changing it changes both request laws.
/// When the coalesced runs a query selects outnumber it, the smallest gaps
/// between runs are bridged until this many remain, trading gap bytes for
/// requests. It gives an unsealed flush's request cost a ceiling above the
/// whole-object threshold ([`MAX_GETS_PER_L0_SEGMENT_FETCH`], ADR-1306). L1
/// segments are left unbounded on both paths: they can be far larger than a
/// flush, so bridging would move far more bytes.
pub const MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT: usize = 4;
/// Most GETs one fetch of an L0 segment issues: the first GET (whole object,
/// footer tail, or suffix), at most one footer chase (a second `NeedRange` is
/// `Truncated`), at most two catalog GETs (the sparse probe's LABEL_DICT
/// alone, then the other catalog sections as one run; every other catalog
/// path fetches its sections as one run), and
/// [`MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT`] page-range GETs. Retries are not
/// counted here. This is the RSEG shape only: an L0 RLOG read can exceed it,
/// since it may add front-section and BLOOM/POSTINGS GETs. Pinned by
/// `sparse_l0_two_step_fetch_meets_the_per_segment_bound`.
pub const MAX_GETS_PER_L0_SEGMENT_FETCH: u64 =
    1 + 1 + 2 + MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT as u64;

/// Smallest `fetch_batch_bytes` an L1 page fetch plans a batch against,
/// whatever the memory budget and GET permits (ADR-3694, whole-series batch
/// amendment): a batch is a group of whole series whose coalesced page bytes,
/// bridged gaps included, are at most the larger of this and the budget's
/// limit over twice the GET permits.
pub const FETCH_BATCH_FLOOR_BYTES: u64 = 8 * 1024 * 1024;

/// Object-size floor for taking the sparse catalog-probe path in
/// [`SegmentFetcher::decode_selected`] instead of the whole-object fallback.
/// A sparse (>=4096-series) v5 object lays its catalog sections
/// (LABEL_DICT, SERIES_IDS, SERIES_META_CHUNKS, SERIES_IDX) contiguously at the
/// front, ahead of the TS/VAL/HIST page sections. Fetching only that catalog
/// prefix -- one contiguous range GET -- skips the page bytes a whole-object
/// GET pulls in, then the matched series' pages are fetched selectively
/// afterward, exactly as the below-threshold path already does.
///
/// The crossover this constant guards is a round-trip-vs-bytes tradeoff, not a
/// pure win: below the floor the whole object is small enough that a single GET
/// beats one catalog GET plus the extra selective page-range GETs (each a fresh
/// round trip: ~15-80 ms on S3, ~1-5 ms on loopback RustFS). Those
/// measurements are per-request latency and do NOT meter this specific
/// within-segment crossover, so this floor is
/// set conservatively rather than fit to a measured point (see
/// docs/query-engine.md). 256 KiB is above the four fixed 64 KiB suffix/gap
/// probes yet far below any real compacted sparse L1 part, so production sparse
/// objects take the probe path while a degenerate tiny sparse object keeps the
/// cheaper single GET.
pub const SPARSE_PROBE_MIN_OBJECT_SIZE: u64 = 256 * 1024;

/// The non-empty positive equality pairs among `matchers`, which the
/// dictionary-first probe checks against LABEL_DICT and the catalog decodes
/// narrow the series by. Unlike [`ordinal_equals`] this ignores every other
/// matcher instead of giving up: a series must satisfy each of these pairs
/// whatever else the set holds, so a pair absent from the dictionary rules the
/// whole object out, and what the pairs leave still has to pass
/// [`matches_series`]. An empty-value equality is not a pair: a series without
/// the label satisfies it.
fn positive_equals(matchers: &[LabelMatcher]) -> Vec<(&str, &str)> {
    matchers
        .iter()
        .filter(|m| m.op == MatchOp::Eq && !m.value.is_empty())
        .map(|m| (m.name.as_str(), m.value.as_str()))
        .collect()
}

/// The switch between the one-step sparse probe (all four catalog sections
/// in one GET) and the two-step probe (LABEL_DICT alone, then the other three
/// only when it holds every positive equality value) for one selector plan,
/// ADR-3694 decision 1 as gated by its issue #3862 amendment.
///
/// Armed with the statement's fetch fan-out `K`. The first `K` two-step
/// probes to complete decide: when fewer than half of them dropped their
/// object the gate switches off and every later probe runs one-step, and
/// otherwise it stays on for the rest of the statement. Probes already in
/// flight finish in the mode they started. Before the decision a probe is
/// refused (runs one-step) while `K` two-step probes are in flight, so at
/// most `K` are in flight at once and at most `2K - 1` start: each of the
/// first `K - 1` completions lets one more begin. A gate that switches off
/// therefore costs fewer than `2K` extra GETs over the one-step probe,
/// however its plan's per-segment fetch nests, and a gate that stays on
/// costs every later holder one extra GET, paid for by the drops, each of
/// which saves the GET for the other three sections. Pinned by
/// `dictionary_probe_gate_decides_on_the_first_k_probes`.
#[derive(Debug)]
pub(crate) struct DictionaryProbeGate {
    state: std::sync::Mutex<ProbeGateState>,
}

#[derive(Debug, Default)]
struct ProbeGateState {
    k: u64,
    started: u64,
    /// Started probes whose LABEL_DICT was not already held, so they paid a
    /// GET the one-step probe would not have.
    charged: u64,
    completed: u64,
    dropped: u64,
    decided: bool,
    switched_off: bool,
}

/// What the dictionary-first probe did over one statement attempt, summed
/// over its selector plans' gates.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DictionaryProbeStats {
    /// Objects the two-step probe dropped on a dictionary miss.
    pub(crate) segments_pruned_by_dictionary: u64,
    /// Objects whose probe fetched LABEL_DICT alone first, paying one GET the
    /// one-step probe would not. An object whose LABEL_DICT the footer tail
    /// already held checks it with no GET and is not counted here, though a
    /// miss on it still counts in `segments_pruned_by_dictionary`.
    pub(crate) segments_probed_two_step: u64,
    /// At least one plan's gate switched off: its first `K` two-step probes
    /// dropped fewer than half their objects, so the rest of that plan ran
    /// one-step.
    pub(crate) switched_off: bool,
}

impl DictionaryProbeGate {
    fn new(fan_out: usize) -> Self {
        Self {
            state: std::sync::Mutex::new(ProbeGateState {
                k: fan_out.max(1) as u64,
                ..ProbeGateState::default()
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ProbeGateState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A ticket for a two-step probe, or `None` for the one-step probe.
    /// `extra_get` is false when LABEL_DICT is already held, so the probe
    /// costs no GET of its own.
    fn begin(&self, extra_get: bool) -> Option<TwoStepProbe<'_>> {
        let mut state = self.lock();
        if state.switched_off {
            return None;
        }
        if !state.decided && state.started - state.completed >= state.k {
            return None;
        }
        state.started += 1;
        if extra_get {
            state.charged += 1;
        }
        Some(TwoStepProbe {
            gate: self,
            finished: false,
        })
    }

    fn finish(&self, dropped: bool) {
        let mut state = self.lock();
        state.completed += 1;
        if dropped {
            state.dropped += 1;
        }
        if !state.decided && state.completed >= state.k {
            state.decided = true;
            state.switched_off = state.dropped.saturating_mul(2) < state.k;
        }
    }

    fn stats(&self) -> DictionaryProbeStats {
        let state = self.lock();
        DictionaryProbeStats {
            segments_pruned_by_dictionary: state.dropped,
            segments_probed_two_step: state.charged,
            switched_off: state.switched_off,
        }
    }
}

/// One two-step probe in flight. Dropped without [`finish`](Self::finish)
/// (an error, a cancelled fetch) it completes as not having dropped its
/// object.
struct TwoStepProbe<'a> {
    gate: &'a DictionaryProbeGate,
    finished: bool,
}

impl TwoStepProbe<'_> {
    fn finish(mut self, dropped: bool) {
        self.finished = true;
        self.gate.finish(dropped);
    }
}

impl Drop for TwoStepProbe<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.gate.finish(false);
        }
    }
}

/// One statement attempt's [`DictionaryProbeGate`]s, one per distinct
/// selector plan (keyed by its matchers), so a selective plan's drops never
/// keep a non-selective plan's gate on and a non-selective plan's hits never
/// switch a selective plan's gate off.
///
/// Unarmed by default, so every caller that does not arm it (SQL, series
/// listing, distributed workers) keeps the one-step probe, and so does a
/// fetch whose matchers name no armed plan.
#[derive(Debug, Default)]
pub(crate) struct DictionaryProbeGates {
    state: std::sync::Mutex<ProbeGatesState>,
}

#[derive(Debug, Default)]
struct ProbeGatesState {
    plans: Vec<(Vec<LabelMatcher>, std::sync::Arc<DictionaryProbeGate>)>,
    /// Data object keys of the snapshot-sourced segments the name postings
    /// filtered for this attempt.
    postings_filtered: std::collections::HashSet<String>,
    /// The statement's only positive equalities are names, so a segment in
    /// `postings_filtered` cannot miss in its dictionary and takes the
    /// one-step probe.
    names_only: bool,
}

impl DictionaryProbeGates {
    fn lock(&self) -> std::sync::MutexGuard<'_, ProbeGatesState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Records the data object keys of the snapshot-sourced segments the
    /// name postings filtered, as the attempt's resolve found them.
    pub(crate) fn record_postings_filtered(&self, keys: std::collections::HashSet<String>) {
        self.lock().postings_filtered = keys;
    }

    /// Arms one gate per distinct matcher set in `plans`, each with the
    /// statement's fetch fan-out, replacing any earlier gates. `names_only`
    /// says every positive equality in the statement matches `__name__`.
    pub(crate) fn arm<'a>(
        &self,
        plans: impl IntoIterator<Item = &'a [LabelMatcher]>,
        fan_out: usize,
        names_only: bool,
    ) {
        let mut gates: Vec<(Vec<LabelMatcher>, std::sync::Arc<DictionaryProbeGate>)> = Vec::new();
        for matchers in plans {
            if !gates.iter().any(|(m, _)| m.as_slice() == matchers) {
                gates.push((
                    matchers.to_vec(),
                    std::sync::Arc::new(DictionaryProbeGate::new(fan_out)),
                ));
            }
        }
        let mut state = self.lock();
        state.plans = gates;
        state.names_only = names_only;
    }

    /// The gate a fetch of `key` under `matchers` consults, or `None` for
    /// the one-step probe.
    fn gate_for(
        &self,
        matchers: &[LabelMatcher],
        key: &str,
    ) -> Option<std::sync::Arc<DictionaryProbeGate>> {
        let state = self.lock();
        if state.names_only && state.postings_filtered.contains(key) {
            return None;
        }
        state
            .plans
            .iter()
            .find(|(m, _)| m.as_slice() == matchers)
            .map(|(_, gate)| std::sync::Arc::clone(gate))
    }

    pub(crate) fn stats(&self) -> DictionaryProbeStats {
        let state = self.lock();
        state
            .plans
            .iter()
            .fold(DictionaryProbeStats::default(), |sum, (_, gate)| {
                let s = gate.stats();
                DictionaryProbeStats {
                    segments_pruned_by_dictionary: sum.segments_pruned_by_dictionary
                        + s.segments_pruned_by_dictionary,
                    segments_probed_two_step: sum.segments_probed_two_step
                        + s.segments_probed_two_step,
                    switched_off: sum.switched_off || s.switched_off,
                }
            })
    }
}

/// Errors fetching and decoding one segment. Every variant is a hard error:
/// the caller never receives partial or silently-wrong data for a segment
/// that failed to fetch or decode.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("object store error reading segment {key}: {source}")]
    Store {
        key: String,
        #[source]
        source: StoreError,
    },
    #[error("corrupt segment {key}: {source}")]
    Corrupt {
        key: String,
        #[source]
        source: ravel_segment::SegmentError,
    },
    #[error("etag changed between reads of segment {key}: store returned inconsistent data")]
    EtagChanged { key: String },
    /// The object's trailer declares a format version outside this build's
    /// reader window, and the object's bytes match the content hash its catalog
    /// entry recorded, so the version is the writer's and not a damaged byte
    /// (ADR-2708 D5a). Not corruption: the object needs migration, or a build
    /// whose window covers `version`.
    #[error("{} (segment {key})", unsupported_version_message(*version))]
    UnsupportedVersion { key: String, version: u32 },
    /// A matched series holds delta samples and the caller reads samples as
    /// cumulative ([`DeltaSeries::Refuse`], ADR-5698). Not corruption: the
    /// series is returned as this error rather than read as cumulative.
    #[error(
        "series {} in segment {key} has value kind {kind}, which this read does not support",
        series_id.to_hex()
    )]
    UnsupportedValueKind {
        key: String,
        series_id: SeriesId,
        kind: ValueKind,
    },
    /// The object's trailer declares a version outside the reader window and
    /// its bytes do not match the content hash its catalog entry recorded, so
    /// the version field is as likely a damaged byte as a writer's stamp
    /// (ADR-2708 D5a). Corruption, classified with [`FetchError::Corrupt`].
    #[error("corrupt segment {key}: content hash mismatch: {}", version_hash_mismatch_detail(*version))]
    ContentHashMismatch { key: String, version: u16 },
    /// The fetch-layer memory budget (ADR-1170 decision 2) refused the
    /// reservation for the bytes this GET would materialize, or for the bytes
    /// a catalog decode would produce (ADR-1702 decision 6). Carries only the
    /// budget's figures and the class of the refusal (`cause`: the ledger's
    /// limit, or the host-memory gate of ADR-2633), never an object key or
    /// tenant value: the refusal is a resource condition, not data
    /// corruption, and its message must not leak which object or tenant
    /// provoked it. The `Display` is the budget's own message under a
    /// `fetch` prefix, so the client sees which class refused (ADR-2633
    /// decision 3).
    #[error("fetch {}", memory_exhausted(.requested, .reserved, .limit, .cause))]
    FetchMemoryExhausted {
        requested: u64,
        reserved: u64,
        limit: u64,
        cause: ravel_memory::ExhaustionCause,
    },
}

/// The budget refusal behind a [`FetchError::FetchMemoryExhausted`] and its
/// log and span siblings, rebuilt from the variant's fields so the three
/// `Display` forms are the budget's own text ([`ravel_memory::MemoryExhausted`])
/// and cannot drift from each other or from the coordinator's parser in
/// `distrib`.
pub(crate) fn memory_exhausted(
    requested: &u64,
    reserved: &u64,
    limit: &u64,
    cause: &ravel_memory::ExhaustionCause,
) -> ravel_memory::MemoryExhausted {
    ravel_memory::MemoryExhausted {
        requested: *requested,
        reserved: *reserved,
        limit: *limit,
        cause: *cause,
    }
}

/// The error channel for a cache-routed GET's `get_or_fetch` closure
/// (`cached_get`, below). A store failure and an etag change on a cache
/// miss are both real failures but mean different things downstream: a
/// store error is opaque backend trouble, while an etag change means the
/// live GET caught the object being replaced mid-open, which is a
/// snapshot-invalidation signal (ADR-0046 decision 4's amendment) and must
/// surface as `FetchError::EtagChanged`, not get folded into `Store`.
/// `Cache<E>`/`SingleFlightError<E>` require `E: Clone`, hence the `Arc`
/// around `StoreError`, same as the pre-existing single-variant channel.
#[derive(Debug, Clone)]
pub enum CacheFetchError {
    Store(std::sync::Arc<StoreError>),
    EtagChanged {
        key: String,
    },
    /// The bytes a live GET inside the closure returned failed the checksum the
    /// admitting funnel verifies before admitting them: RLOG's per-block
    /// `block_crc32c` (`log_fetcher.rs`'s block-range funnel, ADR-0107 decision
    /// 3). Its own variant so a single-flight follower sees the same hard
    /// corruption error the leader did, rather than a transient store error it
    /// would retry. The RSEG closure below verifies nothing inside
    /// `get_or_fetch` and never produces this.
    Corrupt {
        key: String,
        message: String,
    },
    /// The closure's own query refused the read against its request or byte
    /// budget (`ravel_parquet`'s `ReadLimits::admit`), before any store GET
    /// ran. Its own variant so a single-flight follower is told this is a
    /// budget refusal from whichever caller computed it, not a store error it
    /// would retry; the follower's own budget was not consulted and must be
    /// checked separately. Carries nothing: the leader keeps its typed refusal
    /// on its own side of the flight, and a follower needs only the fact.
    /// The only producer is the single-flight leader's fetch closure in
    /// `ravel_parquet`'s reader. Neither the RSEG closure below nor the
    /// RLOG/RSPAN ones (`log_fetcher.rs`, `span_fetcher.rs`) hold a
    /// `ReadLimits` and never produce this.
    BudgetRefused,
}

/// Lets a `get_or_fetch` closure use `?` directly on a `store.get(..)` call
/// (as `log_fetcher.rs`'s does) without an explicit `.map_err`, the same way
/// the blanket `From<T> for Arc<T>` let the pre-existing `Cache<Arc<StoreError>>`
/// channel do.
impl From<StoreError> for CacheFetchError {
    fn from(err: StoreError) -> Self {
        CacheFetchError::Store(std::sync::Arc::new(err))
    }
}

/// The read-cache handle a fetcher holds (ADR-0046 decision 1), either the RAM
/// tier alone or the RAM-over-disk [`TieredCache`], behind one interface the
/// RSEG and RLOG read funnels consult without committing to a concrete tier.
///
/// - [`ReadCache::Ram`] is the RAM tier alone: the bare RAM [`Cache`]. It is
///   what production builds with no `--cache-dir` (#97), byte-for-byte the
///   pre-disk-tier behavior; it writes no local files and needs no Tokio runtime
///   to construct. Its [`Cache::get_or_fetch`] is miss-only: its leader rechecks
///   RAM uncounted before fetching and it records no lookup of its own, so a
///   caller may peek with [`ReadCache::get`] and then resolve a miss through
///   [`ReadCache::fetch_peeked`] with the peek as the one accounted miss.
/// - [`ReadCache::Tiered`] is the RAM-over-disk handle: a disk-served hit is
///   single-flighted and corruption-gated per ADR-0046 decisions 3-5. Production
///   builds it when `--cache-dir` is set (#97); the funnels route through it
///   wherever it is present.
///
/// This mirrors the precedent issue #96 set for `ravel-catalog`'s byte cache
/// (`ByteCache`): a small tier-dispatching wrapper rather than committing each
/// fetcher field to one concrete type, so a RAM-only caller never has to invent
/// a disabled `DiskCache`. Both variants carry the same [`CacheFetchError`]
/// upstream-fetch error (the tiered single-flight already requires a `Clone`
/// error and `CacheFetchError` is), so unlike `ByteCache` the two share one
/// error type.
#[derive(Clone)]
pub enum ReadCache {
    /// RAM tier only (no disk configured): today's exact behavior.
    Ram(std::sync::Arc<Cache<CacheFetchError>>),
    /// RAM over local disk (ADR-0046 decision 3): disk-served hits are
    /// single-flighted and corruption-gated.
    Tiered(std::sync::Arc<TieredCache<CacheFetchError>>),
}

impl From<std::sync::Arc<Cache<CacheFetchError>>> for ReadCache {
    fn from(ram: std::sync::Arc<Cache<CacheFetchError>>) -> Self {
        ReadCache::Ram(ram)
    }
}

impl From<std::sync::Arc<TieredCache<CacheFetchError>>> for ReadCache {
    fn from(tiered: std::sync::Arc<TieredCache<CacheFetchError>>) -> Self {
        ReadCache::Tiered(tiered)
    }
}

/// The read cache's [`ravel_cache::AccessIntent`] for a query's
/// [`AccessIntent`]. A function rather than a `From` impl: neither enum is
/// local to this crate.
pub fn cache_intent(intent: AccessIntent) -> ravel_cache::AccessIntent {
    match intent {
        AccessIntent::Interactive => ravel_cache::AccessIntent::Interactive,
        AccessIntent::BulkScan => ravel_cache::AccessIntent::BulkScan,
        AccessIntent::Maintenance => ravel_cache::AccessIntent::Maintenance,
    }
}

/// Every method that reads or admits takes the [`AccessIntent`] of the query
/// it serves, normally `accounting.access_intent()`, and records the hit and
/// places the admission under it.
impl ReadCache {
    /// Peek every tier with no upstream fetch, serving a hit and returning
    /// `None` on a genuine miss (recording its own hit/miss on the cache's
    /// `CacheMetrics`). The fetch-free half a caller uses when its miss handling
    /// cannot be expressed as one upstream-fetch closure: `BlockRangeFetcher`'s
    /// per-block peek, which defers a miss to a later coalesced GET.
    ///
    /// Async because the tiered variant's disk consult must not run on the
    /// runtime worker that polls this call (issue #1891): it reads a file, once
    /// per peeked extent, and every caller of this method is an async funnel.
    /// [`TieredCache::get_off_worker`] dispatches that read to the blocking pool
    /// and is otherwise byte-for-byte [`TieredCache::get`]. The RAM variant has
    /// no disk tier and no I/O to move, so it is served inline and pays nothing
    /// for the `async`.
    pub(crate) async fn get(&self, key: &CacheKey, intent: AccessIntent) -> Option<Bytes> {
        let intent = cache_intent(intent);
        match self {
            ReadCache::Ram(ram) => ram.get_with_intent(key, intent),
            ReadCache::Tiered(tiered) => tiered.get_off_worker_with_intent(*key, intent).await,
        }
    }

    /// Admit already-fetched, already-verified bytes into every tier with no
    /// upstream fetch and no single-flight (`BlockRangeFetcher`'s per-block
    /// admission, ADR-0107 decision 3). Records no miss, so it never layers a
    /// second miss on top of one a prior [`get`](Self::get) peek already
    /// recorded for the same key.
    ///
    /// Async for the same reason [`get`](Self::get) is: the tiered variant's
    /// disk write goes to the blocking pool through
    /// [`TieredCache::insert_off_worker`], while the RAM variant is served
    /// inline.
    pub(crate) async fn insert(&self, key: CacheKey, value: Bytes, intent: AccessIntent) {
        let intent = cache_intent(intent);
        match self {
            ReadCache::Ram(ram) => ram.insert_with_intent(key, value, intent),
            ReadCache::Tiered(tiered) => {
                tiered
                    .insert_off_worker_with_intent(key, value, intent)
                    .await
            }
        }
    }

    /// Read `key` through the cache, running `fetch` only on a genuine miss in
    /// every tier, and reporting a [`ReadOutcome`] so the caller accounts for
    /// the hit/miss exactly once and charges a GET only to the call that made
    /// one. This is the single-call read-through the RSEG funnel
    /// ([`SegmentFetcher::cached_get`]), the log and span whole-object funnels
    /// and the block-range extent/probe funnel
    /// ([`BlockRangeFetcher::cached_extent`]) use; the caller must NOT also
    /// peek with [`get`](Self::get) first (that would record the miss twice on
    /// the tiered tier).
    ///
    /// Both cache kinds label by single-flight role. [`ReadOutcome::Hit`] is a
    /// cache hit (no GET). [`ReadOutcome::Fetched`] is the leader that ran
    /// `fetch` (one GET, a miss). [`ReadOutcome::LateServe`] is a call that
    /// made no GET and was not a hit: a follower of another caller's fetch on
    /// either kind, a follower of a leader whose uncounted RAM recheck served
    /// the bytes on either kind, or, on the RAM-only cache, that leader
    /// itself. A caller charges a late serve no GET and records the cache miss
    /// its lookup already counted. The tiered tier's
    /// [`TieredCache::get_or_fetch_outcome`] peeks both tiers internally. The
    /// RAM tier's [`Cache::get_or_fetch_outcome`] is miss-only, so the RAM
    /// branch peeks once here (a hit is [`ReadOutcome::Hit`]) and runs the
    /// miss-only fetch on a miss. Neither branch counts the miss twice.
    pub(crate) async fn get_or_fetch<F, Fut>(
        &self,
        key: CacheKey,
        intent: AccessIntent,
        fetch: F,
    ) -> Result<(Bytes, ReadOutcome), SingleFlightError<CacheFetchError>>
    where
        F: FnOnce() -> Fut + Send,
        Fut: std::future::Future<Output = Result<Bytes, CacheFetchError>> + Send,
    {
        let intent = cache_intent(intent);
        match self {
            ReadCache::Tiered(tiered) => {
                tiered
                    .get_or_fetch_outcome_with_intent(key, intent, fetch)
                    .await
            }
            ReadCache::Ram(ram) => {
                if let Some(bytes) = ram.get_with_intent(&key, intent) {
                    return Ok((bytes, ReadOutcome::Hit));
                }
                #[cfg(test)]
                ram_recheck_seam::after_peek_miss(ram, &key);
                ram.get_or_fetch_outcome_with_intent(key, intent, fetch)
                    .await
            }
        }
    }

    /// Look `key` up again, in every tier, recording no hit or miss: for a
    /// caller whose earlier [`get`](Self::get) already accounted this request
    /// and that re-checks because the entry may have been admitted since
    /// (`BlockRangeFetcher::fetch_run`'s re-peek of a run's non-lead blocks). A
    /// hit is served exactly as `get` serves one, corruption mode included.
    pub(crate) async fn peek_uncounted(
        &self,
        key: &CacheKey,
        intent: AccessIntent,
    ) -> Option<Bytes> {
        let intent = cache_intent(intent);
        match self {
            ReadCache::Ram(ram) => ram.peek_uncounted_with_intent(key, intent),
            ReadCache::Tiered(tiered) => {
                tiered
                    .peek_uncounted_off_worker_with_intent(*key, intent)
                    .await
            }
        }
    }

    /// Resolve a key the caller ALREADY peeked-and-missed with
    /// [`get`](Self::get) (`BlockRangeFetcher`'s peek-then-defer coalesced
    /// fetch): run `fetch` and admit the result, WITHOUT recording a second miss
    /// on top of the peek's.
    ///
    /// Both tiers single-flight concurrent callers onto one `fetch` while
    /// keeping the caller's earlier `get` as the one accounted miss, so
    /// `BlockRangeFetcher`'s peek-then-defer pattern collapses concurrent
    /// cross-partition misses of one extent onto a single upstream GET on either
    /// variant (ADR-0102 decision 1, ADR-0046 decision 5).
    ///
    /// The RAM tier uses its miss-only [`Cache::get_or_fetch`], which
    /// single-flights concurrent callers onto one `fetch` and rechecks RAM only
    /// uncounted, so the caller's earlier `get` stays the one accounted miss. The tiered tier
    /// cannot reuse its own [`TieredCache::get_or_fetch`] here: that re-peeks
    /// both tiers, recording a SECOND miss for a key the caller already peeked
    /// ([`TieredCache::get`]'s documented double-count pitfall). It instead uses
    /// [`TieredCache::resolve_peeked_miss`], which joins the same single-flight
    /// as `get_or_fetch` (so concurrent callers coalesce onto one leader) but
    /// skips the counted tier consultation (its leader only rechecks RAM,
    /// uncounted, to reuse a flight that finished after the peek) and records
    /// no miss of its own, admitting the fetched bytes to both tiers -- the
    /// fetch-free-on-peek discipline ADR-0046 prescribes for a
    /// peeked-then-deferred key. `fetch`'s own coalescing --
    /// `BlockRangeFetcher` splits one range GET into per-block entries inside the
    /// closure -- is unaffected either way.
    pub(crate) async fn fetch_peeked<F, Fut>(
        &self,
        key: CacheKey,
        intent: AccessIntent,
        fetch: F,
    ) -> Result<Bytes, SingleFlightError<CacheFetchError>>
    where
        F: FnOnce() -> Fut + Send,
        Fut: std::future::Future<Output = Result<Bytes, CacheFetchError>> + Send,
    {
        let intent = cache_intent(intent);
        match self {
            ReadCache::Ram(ram) => ram.get_or_fetch_with_intent(key, intent, fetch).await,
            ReadCache::Tiered(tiered) => {
                tiered
                    .resolve_peeked_miss_with_intent(key, intent, fetch)
                    .await
            }
        }
    }

    /// The RAM tier's counters handle, whichever variant this is. The bare
    /// [`Cache`]'s own [`Cache::metrics`] for [`ReadCache::Ram`], and the RAM
    /// half of the [`TieredCache`] ([`TieredCache::ram_metrics`]) for
    /// [`ReadCache::Tiered`]. `ravel-server`'s `/metrics` renderer reads this
    /// for the `cache=fetch` family instead of matching the enum inline.
    pub fn ram_metrics(&self) -> std::sync::Arc<ravel_cache::CacheMetrics> {
        match self {
            ReadCache::Ram(ram) => ram.metrics(),
            ReadCache::Tiered(tiered) => tiered.ram_metrics(),
        }
    }

    /// The disk tier's counters handle, or `None` for a RAM-only cache. `None`
    /// for [`ReadCache::Ram`] (no disk tier exists), and
    /// `Some(`[`TieredCache::disk_metrics`]`)` for [`ReadCache::Tiered`].
    /// `ravel-server`'s `/metrics` renderer reads this for the disk-tier
    /// (`tier=disk`) sample, which it emits only when this is `Some`.
    pub fn disk_metrics(&self) -> Option<std::sync::Arc<ravel_cache::CacheMetrics>> {
        match self {
            ReadCache::Ram(_) => None,
            ReadCache::Tiered(tiered) => Some(tiered.disk_metrics()),
        }
    }
}

/// Admits armed bytes to the RAM tier between [`ReadCache::get_or_fetch`]'s
/// peek miss and its flight's recheck, as another flight finishing in that gap
/// would. The two run in one poll, so a test cannot interleave them any other
/// way.
#[cfg(test)]
pub(crate) mod ram_recheck_seam {
    use std::cell::RefCell;

    use bytes::Bytes;
    use ravel_cache::{Cache, CacheKey};

    use super::CacheFetchError;

    thread_local! {
        static ARMED: RefCell<Option<(CacheKey, Bytes)>> = const { RefCell::new(None) };
    }

    /// Admit `bytes` under `key` after the next peek miss of `key` on this
    /// thread.
    pub(crate) fn arm(key: CacheKey, bytes: Bytes) {
        ARMED.with(|slot| *slot.borrow_mut() = Some((key, bytes)));
    }

    pub(super) fn after_peek_miss(ram: &Cache<CacheFetchError>, key: &CacheKey) {
        let armed = ARMED.with(|slot| {
            let mut slot = slot.borrow_mut();
            if slot.as_ref().is_some_and(|(armed, _)| armed == key) {
                slot.take()
            } else {
                None
            }
        });
        if let Some((key, bytes)) = armed {
            ram.insert(key, bytes);
        }
    }
}

/// The full four-element dedup key of ONE sample (docs/catalog-and-mvcc.md,
/// ADR-0010 §5): `(created_unix_ns, writer_epoch, writer_seq, in_page_index)`,
/// greatest wins.
///
/// A run whose samples all came from the same write shares the first three
/// elements and derives the fourth from array position, which is what the
/// run-wide provenance fields on
/// [`FetchedSeries`]/[`FetchedSeriesSoa`]/[`FetchedHistogramSeries`] express.
/// This type exists for the shape those fields cannot express: a run that
/// merged several inputs' samples, where each sample keeps the provenance of
/// the write it came from and array position no longer reconstructs the fourth
/// element (ADR-0092 "Why 11.46 is not the target", decision 1). The scan-time
/// erasure mask also gives a run-wide run this shape when it drops samples, so
/// every survivor keeps the key its original position implied
/// (`erasure::compact_parallel`).
pub use ravel_segment::SampleProvenance as SamplePriority;

/// One matched series' decoded samples plus the provenance fields needed for
/// cross-segment duplicate-sample resolution (docs/catalog-and-mvcc.md).
#[derive(Debug, Clone)]
pub struct FetchedSeries {
    pub series_id: SeriesId,
    pub labels: LabelSet,
    /// On-disk order, including any duplicate timestamps within this
    /// segment; index in this vec is the "in-page index" tiebreak unless
    /// `per_sample_priorities` is `Some`.
    pub samples: Vec<Sample>,
    /// The kind the segment stores this series under.
    pub value_kind: ValueKind,
    pub created_unix_ns: i64,
    pub writer_epoch: u64,
    pub writer_seq: u64,
    /// Per-sample dedup keys, parallel to `samples`, for a run that merged
    /// several writes' samples, or that a pending erasure mask dropped
    /// samples from. `None` means the run-wide fields above plus array
    /// position give every sample's key. When `Some`, its length must equal
    /// `samples.len()`; the merge rejects a disagreement as
    /// `QueryError::PrioritySampleCountMismatch` rather than truncating.
    pub per_sample_priorities: Option<Vec<SamplePriority>>,
}

/// SoA counterpart to `FetchedSeries`: timestamps and values as separate
/// vecs, ready for zero-copy Arrow
/// buffer adoption in `ravel-sql`. Same provenance fields, same
/// per-segment on-disk order and in-page-index tiebreak (index into
/// `timestamps`/`values`) as `FetchedSeries`.
#[derive(Debug, Clone)]
pub struct FetchedSeriesSoa {
    pub series_id: SeriesId,
    pub labels: LabelSet,
    pub timestamps: Vec<i64>,
    pub values: Vec<f64>,
    /// The kind the segment stores this series under. Two runs of one series
    /// are merged and deduplicated only when their temporality agrees
    /// (ADR-5698 decision 5).
    pub value_kind: ValueKind,
    pub created_unix_ns: i64,
    pub writer_epoch: u64,
    pub writer_seq: u64,
    /// Per-sample dedup keys, parallel to `timestamps`/`values`; see
    /// [`FetchedSeries::per_sample_priorities`].
    pub per_sample_priorities: Option<Vec<SamplePriority>>,
}

/// Histogram counterpart to `FetchedSeriesSoa`: the decoded
/// native-histogram samples of one matched histogram-kind series, as parallel
/// timestamp/value vecs, with the same provenance fields and per-segment
/// on-disk order (index into `timestamps`/`values` is the in-page-index
/// tiebreak) the scalar SoA carries. `values` holds `ravel_segment`'s storage
/// histogram model; the read path converts each to the evaluator's float model
/// downstream (docs/query-engine.md, `merge_histogram_soa_runs`).
#[derive(Debug, Clone)]
pub struct FetchedHistogramSeries {
    pub series_id: SeriesId,
    pub labels: LabelSet,
    pub timestamps: Vec<i64>,
    pub values: Vec<HistogramValue>,
    /// See [`FetchedSeriesSoa::value_kind`].
    pub value_kind: ValueKind,
    pub created_unix_ns: i64,
    pub writer_epoch: u64,
    pub writer_seq: u64,
    /// Per-sample dedup keys, parallel to `timestamps`/`values`; see
    /// [`FetchedSeries::per_sample_priorities`].
    pub per_sample_priorities: Option<Vec<SamplePriority>>,
}

/// Page-kind counters accumulated over one `fetch_soa` call, for downstream
/// consumers to read. Tracks VAL_RAW_F64 pages plus the histogram-kind series
/// a scalar-only fetch dropped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FetchStats {
    pub raw_f64_pages: u64,
    pub raw_f64_bytes: u64,
    /// Histogram-kind series this segment's catalog matched and a scalar-only
    /// fetch ([`SegmentFetcher::fetch_soa_phase_accounted`] and its siblings)
    /// did not return, because they carry no scalar float value. Nonzero means
    /// the returned scalar series are not the whole of what the matchers
    /// selected, which is what lets a caller with no histogram model of its own
    /// (ravel-sql's `samples` table) say so instead of answering short in
    /// silence (issue #1738).
    ///
    /// Counted per segment, so a series present in several segments counts once
    /// per segment: this is a presence signal, not a distinct-series count.
    /// Zero from the combined scalar-and-histogram fetch, which drops nothing.
    pub histogram_series_skipped: u64,
}

impl FetchStats {
    fn record_val_page(&mut self, kind: ValPageKind, bytes: usize) {
        if kind == ValPageKind::RawF64 {
            self.raw_f64_pages += 1;
            self.raw_f64_bytes += bytes as u64;
        }
    }
}

/// Byte ranges already fetched from a segment object, keyed by absolute
/// offset, so later planned ranges that fall inside an already-fetched
/// buffer (typically the initial suffix, for small segments) need no
/// additional GET.
#[derive(Default)]
struct FetchedRegions {
    buffers: Vec<(u64, Bytes)>,
    /// Whole buffers of another `FetchedRegions` (an L1 page batch borrowing
    /// the buffers its segment's open and catalog fetch already hold), each at
    /// most once. They are refcounted clones whose bytes stay under the
    /// lender's reservations, so these regions hold no reservation for them.
    borrowed: Vec<(u64, Bytes)>,
    /// Fetch-layer byte reservations (ADR-1170 decision 2) covering the GETs
    /// that filled `buffers`. Owned here so a reservation lives exactly as long
    /// as the fetched regions it accounts for: dropping this `FetchedRegions`
    /// releases them. The reservation guards the coalesced run lengths reserved
    /// once before the `join_all` in `ensure_ranges`, never a per-GET or
    /// request-scoped claim.
    reservations: Vec<ravel_memory::Reservation>,
}

impl FetchedRegions {
    fn insert(&mut self, start: u64, bytes: Bytes) {
        self.buffers.push((start, bytes));
    }

    /// Takes ownership of a reservation so it lives as long as these regions.
    fn hold_reservation(&mut self, reservation: ravel_memory::Reservation) {
        self.reservations.push(reservation);
    }

    /// Regions for one L1 page batch: empty, except for every buffer of
    /// `lender` that wholly contains at least one `(start, end)` range of
    /// `needed`, borrowed once as a refcounted clone rather than fetched again.
    /// The borrowed list is bounded by the lender's buffer count, not by the
    /// number of ranges. A range that straddles two lender buffers is borrowed
    /// by neither, since `slice` needs one buffer to contain it.
    fn borrowing(lender: &FetchedRegions, needed: &[(u64, u64)]) -> Self {
        let mut regions = FetchedRegions::default();
        for (s, b) in lender.all_buffers() {
            let buffer_end = s.saturating_add(b.len() as u64);
            if needed
                .iter()
                .any(|&(start, end)| *s <= start && end <= buffer_end)
            {
                regions.borrowed.push((*s, b.clone()));
            }
        }
        regions
    }

    fn all_buffers(&self) -> impl Iterator<Item = &(u64, Bytes)> {
        self.buffers.iter().chain(self.borrowed.iter())
    }

    /// Bytes of the buffers these regions fetched themselves, borrowed slices
    /// excluded: the bytes their reservations must cover.
    #[cfg(test)]
    fn owned_bytes(&self) -> u64 {
        self.buffers.iter().map(|(_, b)| b.len() as u64).sum()
    }

    /// Bytes the reservations these regions hold account for.
    #[cfg(test)]
    fn reserved_bytes(&self) -> u64 {
        self.reservations.iter().map(|r| r.size()).sum()
    }

    fn covers(&self, start: u64, end: u64) -> bool {
        self.all_buffers()
            .any(|(s, b)| *s <= start && end <= s.saturating_add(b.len() as u64))
    }

    fn slice(&self, offset: u64, len: u64) -> Option<Bytes> {
        let end = offset.checked_add(len)?;
        self.all_buffers().find_map(|(s, b)| {
            if *s <= offset && end <= s.saturating_add(b.len() as u64) {
                let start_rel = usize::try_from(offset - s).ok()?;
                let end_rel = usize::try_from(end - s).ok()?;
                // Refcounted slice of the already-fetched buffer, not a
                // copy:
                // `b` is `Bytes`, so `slice` shares the backing allocation.
                // `end_rel <= b.len()` holds by the range check above.
                Some(b.slice(start_rel..end_rel))
            } else {
                None
            }
        })
    }
}

/// The four sparse-catalog section ranges (`(offset, len)` each) the
/// catalog-probe path fetches instead of the whole object: LABEL_DICT,
/// SERIES_IDS, SERIES_IDX, and SERIES_META_CHUNKS. They lie contiguously at the
/// object front (ahead of the TS/VAL/HIST page sections), so `ensure_ranges`
/// coalesces them into as few GETs as their layout allows.
struct SparseCatalogRanges {
    label_dict: (u64, u64),
    series_ids: (u64, u64),
    series_idx: (u64, u64),
    meta_chunks: (u64, u64),
}

/// Merges (start, end) ranges into ordered, non-overlapping groups, joining
/// consecutive ranges whose gap is at most `max_gap` into a single group
/// (docs/query-engine.md "coalesce adjacent byte ranges").
fn coalesce_ranges(mut ranges: Vec<(u64, u64)>, max_gap: u64) -> Vec<(u64, u64)> {
    ranges.sort_by_key(|r| r.0);
    let mut out: Vec<(u64, u64)> = Vec::new();
    for (start, end) in ranges {
        if let Some(last) = out.last_mut()
            && start <= last.1.saturating_add(max_gap)
        {
            last.1 = last.1.max(end);
            continue;
        }
        out.push((start, end));
    }
    out
}

/// Bridges the smallest gaps between `runs` (sorted, non-overlapping, as
/// [`coalesce_ranges`] returns them) until at most `max_runs` remain. Ties
/// bridge the earlier gap first. A `max_runs` of zero is read as one.
///
/// `pub(crate)` so `log_fetcher.rs` can reuse it for the RLOG chunk-run cap
/// (ADR-2066 decision 1) instead of a second copy of the same bridging rule.
pub(crate) fn bound_runs(runs: Vec<(u64, u64)>, max_runs: usize) -> Vec<(u64, u64)> {
    let max_runs = max_runs.max(1);
    if runs.len() <= max_runs {
        return runs;
    }
    let mut gaps: Vec<(u64, usize)> = runs
        .windows(2)
        .enumerate()
        .map(|(i, pair)| (pair[1].0.saturating_sub(pair[0].1), i))
        .collect();
    gaps.sort_unstable();
    let mut bridged = vec![false; gaps.len()];
    for (_, i) in gaps.into_iter().take(runs.len() - max_runs) {
        bridged[i] = true;
    }
    let mut out: Vec<(u64, u64)> = Vec::with_capacity(max_runs);
    let mut bridge_previous = false;
    for (run, bridge_next) in runs.into_iter().zip(bridged.into_iter().chain([false])) {
        match out.last_mut() {
            Some(last) if bridge_previous => last.1 = last.1.max(run.1),
            _ => out.push(run),
        }
        bridge_previous = bridge_next;
    }
    out
}

/// Fetches and decodes one segment at a time: suffix-GET the footer, verify
/// identity, prune series by matchers, plan and coalesce page ranges, decode
/// selected pages. See docs/query-engine.md "Flow" for the full contract.
#[derive(Clone)]
pub struct SegmentFetcher {
    store: std::sync::Arc<dyn ObjectStoreBackend>,
    suffix_len: u64,
    coalesce_gap: u64,
    /// Object size at or below which the first GET reads the whole object
    /// instead of a footer suffix.
    whole_object_threshold: u64,
    limits: ReaderLimits,
    /// Bounds the byte-range GETs kept in flight. Shared across `clone`s and,
    /// via [`Self::with_get_limiter`], across every other fetcher and engine
    /// holding the same `Arc` (ADR-1195): every concurrent segment fetch in
    /// the process draws from the same permit pool rather than each fetcher
    /// opening its own unbounded fan-out. It is only ever held around a
    /// single leaf `store.get`, never across a scope that acquires another
    /// permit, so no fetch can deadlock waiting on permits it already holds.
    get_limiter: std::sync::Arc<crate::GetLimiter>,
    /// ADR-0046's read cache, consulted by `guarded_get` for every
    /// byte-range (and whole-object) GET. `None` -- the default from
    /// `new` -- reproduces exactly the pre-cache behavior: every GET goes
    /// to the store. Either tier configuration (RAM-only or RAM-over-disk,
    /// see [`ReadCache`]); every production caller builds the RAM variant.
    /// Shared across clones, and safe to share across tenants: the cache key
    /// is derived per call from the caller-supplied `tenant_hash`, never
    /// fixed on the fetcher itself.
    cache: Option<ReadCache>,
    /// Counts first-GET footer reads that fell back to an uncacheable
    /// `GetRange::Suffix` because the segment ref carried no `object_size`
    /// (issue #811). A known object size is read as an absolute tail range the
    /// ADR-0046 read cache can serve (keyed by content hash plus absolute
    /// range), so a second query over the same segment issues zero footer
    /// GETs; an absent size cannot be keyed that way (a suffix hit has no
    /// object total size to fabricate), so the footer is re-fetched per query.
    /// Making that fallback observable is the point: a silent one hides the
    /// missed optimization in exactly the case it did not apply. Shared across
    /// clones (an `Arc`), never reset. No production RSEG ref reaches this
    /// path -- the commit record always records the object size (the writer at
    /// `crates/ravel-ingest/src/shard.rs` and every compaction part), so a
    /// nonzero count flags a ref built without one.
    suffix_fallbacks: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Count of catalog label sets built during `decode_selected` (issue
    /// #1076), described at
    /// [`label_sets_materialized`](Self::label_sets_materialized). This is the
    /// counter that makes the saving of a decode that narrows by dictionary
    /// ordinal observable: same fetched bytes, fewer
    /// materializations. Shared across clones (an `Arc`), never reset, read the
    /// same way as [`suffix_fallbacks`](Self::suffix_fallbacks).
    label_sets_materialized: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// The process-wide fetch memory budget (ADR-1170 decision 2). Every GET
    /// this fetcher issues reserves the bytes it will materialize against this
    /// budget before the GET, and the reservation is owned for the fetched
    /// buffer's lifetime. Shared across clones and, via
    /// [`Self::with_memory_budget`], across every other fetcher and engine
    /// holding the same `Arc`, exactly like [`get_limiter`](Self::get_limiter).
    /// The default is [`MemoryBudget::unlimited`], which never refuses, so a
    /// fetcher built with plain `new` behaves as it did before this budget
    /// existed.
    memory_budget: std::sync::Arc<ravel_memory::MemoryBudget>,
    /// The read CPU gate the catalog decodes run on (ADR-1702 decisions 2 and
    /// 4). `None`, the default, decodes inline on the calling task exactly as
    /// before the gate existed.
    read_gate: Option<std::sync::Arc<ReadGate>>,
    /// [`FETCH_BATCH_FLOOR_BYTES`], lowered by unit tests so a fixture of a
    /// few hundred KiB spans many batches.
    fetch_batch_floor: u64,
    /// Records each L1 page batch's reservations once its GETs complete,
    /// before its decode, for the batch accounting tests.
    #[cfg(test)]
    batch_probe: Option<std::sync::Arc<std::sync::Mutex<Vec<BatchObservation>>>>,
}

/// What the fetch memory ledger held when one page batch's GETs had
/// completed, before its decode. Test-only.
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct BatchObservation {
    /// `MemoryBudget::reserved()` at that instant.
    pub(crate) budget_reserved: u64,
    /// Bytes the segment's own regions (open and catalog GETs) reserve.
    pub(crate) segment_reserved: u64,
    /// Bytes the batch's regions reserve.
    pub(crate) batch_reserved: u64,
    /// Bytes the batch's regions hold that they fetched themselves.
    pub(crate) batch_owned: u64,
    /// Series the batch fetched.
    pub(crate) series: usize,
    /// Bytes the batch's decode groups reserve once its pages are in, summed;
    /// not yet counted in `budget_reserved`.
    pub(crate) decoded_len: u64,
    /// Groups the batch decodes in, one reservation each.
    pub(crate) decode_groups: usize,
    /// What the first group reserves, the first decode reservation the
    /// batch requests.
    pub(crate) first_group_charge: u64,
    /// The largest reservation of a group holding more than one series, or 0.
    pub(crate) largest_shared_group_charge: u64,
}

impl SegmentFetcher {
    pub fn new(store: std::sync::Arc<dyn ObjectStoreBackend>) -> Self {
        SegmentFetcher {
            store,
            suffix_len: DEFAULT_SUFFIX_LEN,
            coalesce_gap: DEFAULT_COALESCE_GAP,
            whole_object_threshold: DEFAULT_WHOLE_OBJECT_THRESHOLD,
            limits: ReaderLimits::default(),
            get_limiter: std::sync::Arc::new(crate::GetLimiter::new_unchecked(
                DEFAULT_MAX_CONCURRENT_GETS,
            )),
            cache: None,
            suffix_fallbacks: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            label_sets_materialized: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            memory_budget: std::sync::Arc::new(ravel_memory::MemoryBudget::unlimited()),
            read_gate: None,
            fetch_batch_floor: FETCH_BATCH_FLOOR_BYTES,
            #[cfg(test)]
            batch_probe: None,
        }
    }

    /// Lowers (or raises) the [`FETCH_BATCH_FLOOR_BYTES`] floor for a test.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_fetch_batch_floor(mut self, floor: u64) -> Self {
        self.fetch_batch_floor = floor;
        self
    }

    /// Installs a probe that records every page batch's reservations.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_batch_probe(
        mut self,
        probe: std::sync::Arc<std::sync::Mutex<Vec<BatchObservation>>>,
    ) -> Self {
        self.batch_probe = Some(probe);
        self
    }

    /// The most coalesced page bytes, bridged gaps included, one L1 page
    /// batch groups: the memory budget's limit over twice the GET permits,
    /// never below [`FETCH_BATCH_FLOOR_BYTES`]. A series whose own coalesced
    /// pages exceed it is a batch of its own.
    pub(crate) fn fetch_batch_bytes(&self) -> u64 {
        let permits = u64::try_from(self.get_limiter.permits())
            .unwrap_or(u64::MAX)
            .max(1);
        (self.memory_budget.limit() / permits.saturating_mul(2)).max(self.fetch_batch_floor)
    }

    /// Runs this fetcher's catalog decodes on `gate` (ADR-1702 decision 4):
    /// each one is a job of its decoded catalog's size, which the gate runs
    /// inline below its byte floor and on its blocking pool otherwise.
    #[must_use]
    pub fn with_read_gate(mut self, gate: std::sync::Arc<ReadGate>) -> Self {
        self.read_gate = Some(gate);
        self
    }

    /// An exemplar reader over this fetcher's store, GET limiter, memory
    /// budget and read gate, reserving each buffer it fetches or decodes as
    /// this fetcher's own reads do. It does not consult the read cache.
    pub fn exemplar_reader(&self) -> crate::exemplar_read::ExemplarReader {
        crate::exemplar_read::ExemplarReader::new(
            std::sync::Arc::clone(&self.store),
            std::sync::Arc::clone(&self.get_limiter),
            std::sync::Arc::clone(&self.memory_budget),
        )
        .with_read_gate(self.read_gate.clone())
        .with_buffer_reservations()
    }

    /// Number of catalog label sets built across every `decode_selected` this
    /// fetcher (or a clone) has run (issue #1076), whether or not the series
    /// then matched. A decode adds the series the selector's non-empty
    /// equalities leave: for a selector of those alone they are the matching
    /// series, for one that holds another matcher too they are the series that
    /// matcher is then asked about, and for a selector without such an equality
    /// they are every series of the segment. A sparse object that does not
    /// qualify for the catalog probe is decoded whole and adds every series
    /// whatever the selector. Exposed so a test can pin the saving exactly, and
    /// so the saving is observable rather than silent.
    #[must_use]
    pub fn label_sets_materialized(&self) -> u64 {
        self.label_sets_materialized
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Adds `n` to the running materialization count (issue #1076).
    fn record_materialized(&self, n: usize) {
        self.label_sets_materialized
            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// Number of first-GET footer reads that took the uncacheable suffix
    /// fallback because the segment ref carried no `object_size` (issue #811).
    /// Zero on every production RSEG query: the commit record always records
    /// the object size, so the footer is read as a cacheable absolute range. A
    /// nonzero value means a ref reached the fetcher without a size and its
    /// footer was re-fetched from the store rather than served from ADR-0046's
    /// read cache. Exposed so the fallback is observable, never silent.
    #[must_use]
    pub fn suffix_fallbacks(&self) -> u64 {
        self.suffix_fallbacks
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Wires ADR-0046's read cache into every GET `guarded_get` issues
    /// (decision 1). A `SegmentFetcher` built with plain `new` and never
    /// given a cache behaves exactly as it did before this cache existed.
    ///
    /// Accepts either tier configuration through [`ReadCache`]: an
    /// `Arc<Cache<CacheFetchError>>` (RAM-only, what every production caller
    /// passes) or an `Arc<TieredCache<CacheFetchError>>` (RAM over disk) both
    /// convert via [`From`], so existing call sites are unchanged.
    #[must_use]
    pub fn with_cache(mut self, cache: impl Into<ReadCache>) -> Self {
        self.cache = Some(cache.into());
        self
    }

    #[must_use]
    pub fn with_suffix_len(mut self, n: u64) -> Self {
        self.suffix_len = n.max(1);
        self
    }

    #[must_use]
    pub fn with_coalesce_gap(mut self, n: u64) -> Self {
        self.coalesce_gap = n;
        self
    }

    /// Sets the whole-object fetch threshold. An object whose
    /// commit-record size is at or below `n` is read whole on its first GET;
    /// a larger one reads only the footer tail. `0` disables the
    /// whole-object path entirely, so every object with a known size takes the
    /// footer tail read (an absolute range, cache-eligible per issue #811),
    /// which is what the multi-GET tests use to exercise the footer
    /// `NeedRange` chase on a small object.
    #[must_use]
    pub fn with_whole_object_threshold(mut self, n: u64) -> Self {
        self.whole_object_threshold = n;
        self
    }

    /// The whole-object threshold this fetcher opens segments with (see
    /// [`Self::with_whole_object_threshold`]). Read-only counterpart used by
    /// `io_shape`'s structural `dependency_depth` classification, which needs
    /// the same size cutoff `open_segment` branches on without duplicating or
    /// re-deriving it.
    pub fn whole_object_threshold(&self) -> u64 {
        self.whole_object_threshold
    }

    /// The read cache's RAM-tier counters ([`ReadCache::ram_metrics`]), or
    /// `None` when this fetcher reads uncached.
    pub fn cache_ram_metrics(&self) -> Option<std::sync::Arc<ravel_cache::CacheMetrics>> {
        self.cache.as_ref().map(ReadCache::ram_metrics)
    }

    /// Sets the in-flight byte-range GET bound by building a new private
    /// limiter. Shared across this fetcher's clones; not shared with any
    /// other fetcher unless [`Self::with_get_limiter`] is used instead.
    #[must_use]
    pub fn with_max_concurrent_gets(mut self, n: usize) -> Self {
        self.get_limiter = std::sync::Arc::new(crate::GetLimiter::new_unchecked(n.max(1)));
        self
    }

    /// Wires this fetcher to a caller-owned [`crate::GetLimiter`] (ADR-1195),
    /// so it draws GET permits from the same pool as every other fetcher (and,
    /// via [`crate::QueryEngine::with_get_limiter`], every other engine)
    /// holding the same `Arc`.
    #[must_use]
    pub fn with_get_limiter(mut self, limiter: std::sync::Arc<crate::GetLimiter>) -> Self {
        self.get_limiter = limiter;
        self
    }

    /// This fetcher's current limiter, for a test to `Arc::ptr_eq` against
    /// another fetcher's or an engine's, proving two fetchers actually share
    /// one `GetLimiter` rather than each holding an equal-but-distinct one.
    #[cfg(test)]
    pub(crate) fn get_limiter_for_test(&self) -> &std::sync::Arc<crate::GetLimiter> {
        &self.get_limiter
    }

    /// This fetcher's `GetLimiter` permit count (ADR-1195): the process-wide
    /// GET concurrency bound, shared with every other fetcher and engine that
    /// took the same `Arc` via [`Self::with_get_limiter`]. `io_shape`'s
    /// `service_batches` needs this the same way
    /// `ravel_query::engine::io_shape_for_resolve` reads its own
    /// `QueryEngine::get_limiter`: a caller who set `--store-get-concurrency`
    /// below its own fan-out makes the limiter, not the fan-out, the real
    /// binding bound.
    #[must_use]
    pub fn get_limiter_permits(&self) -> usize {
        self.get_limiter.permits()
    }

    /// Wires this fetcher to a caller-owned [`ravel_memory::MemoryBudget`]
    /// (ADR-1170 decision 2), so the bytes it reserves before each GET draw
    /// from the same budget as every other fetcher (and, via
    /// [`crate::QueryEngine::with_memory_budget`], every other engine) holding
    /// the same `Arc`. Mirrors [`Self::with_get_limiter`].
    #[must_use]
    pub fn with_memory_budget(
        mut self,
        budget: std::sync::Arc<ravel_memory::MemoryBudget>,
    ) -> Self {
        self.memory_budget = budget;
        self
    }

    /// The memory budget this fetcher reserves its fetch buffers against.
    pub(crate) fn memory_budget(&self) -> &std::sync::Arc<ravel_memory::MemoryBudget> {
        &self.memory_budget
    }

    /// This fetcher's current memory budget, for a test to `Arc::ptr_eq`
    /// against another fetcher's or an engine's, proving they share one budget
    /// rather than each holding an equal-but-distinct one.
    #[cfg(test)]
    pub(crate) fn memory_budget_for_test(&self) -> &std::sync::Arc<ravel_memory::MemoryBudget> {
        &self.memory_budget
    }

    /// Reserves `n` bytes against this fetcher's budget before a GET, mapping a
    /// refusal to the typed [`FetchError::FetchMemoryExhausted`]. The returned
    /// guard is owned for the fetched buffer's lifetime; it is never released
    /// because a GET completed (ADR-1170 decision 2).
    fn reserve_fetch(&self, n: u64) -> Result<ravel_memory::Reservation, FetchError> {
        self.memory_budget
            .reserve(n)
            .map_err(|e| FetchError::FetchMemoryExhausted {
                requested: e.requested,
                reserved: e.reserved,
                limit: e.limit,
                cause: e.cause,
            })
    }

    /// Reserves the bytes one of `open_segment`'s GETs can return, before it is
    /// issued: the suffix length for a suffix read (an upper bound on what it
    /// returns), the object size for a whole-object read, the range length
    /// otherwise. A cacheable read lands in the cache's ledger too when a
    /// cache is configured, so the reservation is marked handed off then, as
    /// `ensure_ranges` marks its runs.
    fn reserve_open_get(
        &self,
        range: GetRange,
        object_size: u64,
    ) -> Result<ravel_memory::Reservation, FetchError> {
        let (len, cacheable) = match range {
            GetRange::Suffix(n) => (n, false),
            GetRange::Full => (object_size, true),
            GetRange::Range(start, end) => (end.saturating_sub(start), true),
        };
        let mut reservation = self.reserve_fetch(len)?;
        if cacheable && self.cache.is_some() {
            reservation.mark_handed_off();
        }
        Ok(reservation)
    }

    /// Reserves [`catalog_decode_len`] for `footer` before a catalog decode
    /// (ADR-1702 decision 6), refusing with the same typed
    /// [`FetchError::FetchMemoryExhausted`] a fetch reservation does. The guard
    /// travels with the decoded entries in a [`DecodedCatalog`].
    ///
    /// `regions` supplies the already-fetched SERIES_IDX bytes a chunked
    /// object's real decode size is read from ([`meta_chunks_inflated_len`]).
    fn reserve_catalog_decode(
        &self,
        footer: &Footer,
        regions: &FetchedRegions,
    ) -> Result<ravel_memory::Reservation, FetchError> {
        let inflated = meta_chunks_inflated_len(footer, regions, self.limits);
        self.reserve_fetch(catalog_decode_len(footer, self.limits, inflated))
    }

    /// Exchanges a decode's whole-catalog reservation for one sized to the
    /// entries the matchers retained (ADR-1702 decision 6). The pre-decode
    /// reservation covers every catalog section the object carries; after a
    /// selective matcher the caller holds a handful of entries through the
    /// page fetches that follow, and charging the whole catalog for all of
    /// them overstates the query's memory for the rest of its life.
    ///
    /// This never fails: the decode it follows already succeeded, and a shrink
    /// only gives memory back. The retained reservation is taken before the
    /// held one is released, so a refusal (a concurrent reserver, or a
    /// `reserve_unchecked` caller that pushed the budget over its limit) keeps
    /// the held reservation and skips the shrink. A decode that retained no
    /// entries releases what it holds and reserves nothing, since even a
    /// zero-byte reservation is refused once the budget is over its limit.
    ///
    /// A retained figure at or above what is held keeps the existing
    /// reservation untouched, so this only ever shrinks: the pre-decode figure
    /// is an estimate over section bytes and the retained figure measures
    /// structs, and exchanging upward would turn a filter that retained
    /// everything into a new refusal point.
    fn shrink_to_retained(&self, decoded: DecodedCatalog) -> DecodedCatalog {
        let held = decoded.held();
        if decoded.entries.is_empty() {
            return DecodedCatalog {
                entries: decoded.entries,
                reservations: Vec::new(),
            };
        }
        let retained = retained_catalog_len(&decoded.entries);
        if retained >= held {
            return decoded;
        }
        match self.memory_budget.reserve(retained) {
            Ok(reservation) => DecodedCatalog {
                entries: decoded.entries,
                reservations: vec![reservation],
            },
            Err(_) => decoded,
        }
    }

    /// One store GET, bounded by the shared in-flight limiter. The permit
    /// is released the moment the GET resolves; callers must
    /// never hold the returned future's permit across another
    /// `guarded_get`/`ensure_ranges` call, or a query whose in-flight GETs
    /// already fill the pool could wait on itself.
    ///
    /// The request is counted at ISSUE time, once the in-flight permit is held
    /// and immediately before the backend `get` is awaited, so a future dropped
    /// or timed out while that `get` is still pending still shows the request it
    /// started; the transferred bytes are added only at completion, when their
    /// length is known. Counting on issue rather than completion means a failed
    /// GET is now counted too (one issued request), which is the honest figure
    /// for a query that spent a round trip only to error.
    ///
    /// The HTTP requests the GET issued beyond its first are added to
    /// `accounting`'s extra GET requests when the backend `get` returns, on
    /// success and on error (ADR-5171 decision 2); a `get` dropped while
    /// pending adds none.
    async fn store_get(
        &self,
        key: &str,
        range: GetRange,
        accounting: &QueryAccounting,
    ) -> Result<GetOutcome, StoreError> {
        // Inside a phase scope (a timed PromQL fetch) the limiter wait is
        // charged to that phase's wait time and the GET mirrored on its
        // timer, at the lines the accounting counts it.
        let scope = crate::timings::current_phase_scope();
        let wait_started = scope.as_ref().map(|s| s.timings.phase_reading());
        let _permit = self.get_limiter.acquire().await.map_err(|_| {
            StoreError::Transient("GetLimiter semaphore closed unexpectedly".into())
        })?;
        if let (Some(scope), Some(started)) = (&scope, wait_started) {
            let waited = scope.timings.phase_reading().saturating_sub(started);
            scope.timings.add_phase_wait(scope.phase, waited);
        }
        accounting.record_s3_request(AccountedOp::Get);
        if let Some(scope) = &scope {
            scope.timings.record_phase_get(scope.phase);
        }
        let got = tallied_get(accounting, self.store.get(key, range)).await?;
        accounting.add_s3_bytes(AccountedOp::Get, got.data.len() as u64);
        if let Some(scope) = &scope {
            scope
                .timings
                .add_phase_get_bytes(scope.phase, got.data.len() as u64);
        }
        Ok(got)
    }

    /// The error for an object whose trailer declared `version`, outside this
    /// build's window: [`FetchError::UnsupportedVersion`] when the object's
    /// bytes match the recorded content hash, [`FetchError::ContentHashMismatch`]
    /// when they do not.
    ///
    /// `held` is the object's bytes when the read that refused the version
    /// already holds all of them (a whole-object open); they are hashed in
    /// place and nothing is re-read. Otherwise the object is re-read in
    /// [`CONTENT_HASH_CHUNK_BYTES`] ranges, each reserved against the fetch
    /// memory budget (released once the chunk is hashed) and issued through
    /// [`Self::store_get`], so it waits on the GET limiter and is recorded on
    /// `accounting`, the phase handle of the read that refused the version: one
    /// GET and its wire bytes as transferred per ranged read. A budget refusal
    /// or a store failure on the re-read is returned as that error.
    async fn settle_version_refusal(
        &self,
        seg_ref: &SegmentRef,
        version: u16,
        held: Option<&Bytes>,
        accounting: &QueryAccounting,
    ) -> FetchError {
        let key = seg_ref.data_object_key.as_str();
        let matched = match held {
            Some(bytes) => Ok(content_hash_matches(seg_ref, bytes)),
            None => {
                matches_content_hash(seg_ref, |start, end| async move {
                    let reservation = self.reserve_fetch(end.saturating_sub(start))?;
                    let got = self
                        .store_get(key, GetRange::Range(start, end), accounting)
                        .await
                        .map_err(|source| FetchError::Store {
                            key: key.to_string(),
                            source,
                        })?;
                    Ok::<_, FetchError>((got, reservation))
                })
                .await
            }
        };
        let key = key.to_string();
        match matched {
            Ok(true) => FetchError::UnsupportedVersion {
                key,
                version: u32::from(version),
            },
            Ok(false) => FetchError::ContentHashMismatch { key, version },
            Err(err) => err,
        }
    }

    /// This is the funnel every ranged GET in this file passes through
    /// (ADR-0044 "2. Accounting is recorded at existing funnels only", and
    /// ADR-0046 decision 1). A GET that goes to the store records one
    /// `AccountedOp::Get` request and its transferred bytes (via
    /// `store_get`); a cache hit records a cache hit and its served bytes
    /// instead (ADR-0046 decision 4's test needs the two distinguishable),
    /// and never also records an `AccountedOp::Get`, since no store round
    /// trip happened.
    ///
    /// A `GetRange::Range` or `GetRange::Full` request is cache-eligible
    /// when a cache is configured: the cache key is built here, from the
    /// same `seg_ref`/`tenant_hash`/`range` values driving this call and
    /// nowhere else, so a payload can never be admitted under a key that
    /// does not describe it (ADR-0046 decision 4's amendment). `Full` maps
    /// to the range `(0, seg_ref.object_size)`; the whole object is a valid
    /// sub-range of itself, and its `total_size` is trivially its own
    /// length, unlike `GetRange::Suffix`. A suffix GET always bypasses the
    /// cache: `Cache`'s value is bare `Bytes`, with nowhere to carry the
    /// object's total size a suffix hit would need to fabricate, and total
    /// size is not otherwise recoverable from a suffix's own byte length.
    ///
    /// A cache-routed GET's `expected_etag` check runs, or does not, by
    /// whether the call is a hit or a miss -- these are not the same case.
    /// On a **hit**, no check runs: the check exists to catch two live store
    /// reads of a supposedly immutable object returning different bytes, a
    /// cache entry is addressed by content hash rather than by a live read,
    /// and there is nothing to compare it against. On a **miss**,
    /// `cached_get` performs a real live store GET exactly like the
    /// uncached path, and that GET's etag is checked against
    /// `expected_etag` exactly as it would be uncached: skipping it there
    /// would silently disable the check for bytes that came straight from
    /// the store in this same call, purely because a cache happened to be
    /// attached. See `cached_get` for where that check runs.
    ///
    /// Returns the `GetOutcome` alongside the [`GetCost`] this single call
    /// contributes to its caller's per-span S3 counts: `{1, bytes_len}` when
    /// this call's own store GET produced the bytes (this uncached path, or the
    /// leader that ran the fetch inside `cached_get`), `{0, 0}` when
    /// `cached_get` got a [`ReadOutcome::Hit`] or a
    /// [`ReadOutcome::LateServe`]. The caller
    /// folds that cost in rather than re-deriving hit-vs-miss, so the
    /// store-vs-cache branch lives once, at the seam that already knows the
    /// answer (`store_get` for the store round trip, `cached_get`'s explicit
    /// `cache.get` for the hit check).
    async fn guarded_get(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        range: GetRange,
        expected_etag: Option<&Etag>,
        accounting: &QueryAccounting,
    ) -> Result<(GetOutcome, GetCost), FetchError> {
        let key = seg_ref.data_object_key.as_str();

        let cacheable_range = match range {
            GetRange::Range(start, end) => Some((start, end)),
            GetRange::Full => Some((0, seg_ref.object_size)),
            GetRange::Suffix(_) => None,
        };
        if let (Some((start, end)), Some(cache)) = (cacheable_range, &self.cache) {
            return self
                .cached_get(
                    cache,
                    seg_ref,
                    tenant_hash,
                    range,
                    start,
                    end,
                    expected_etag,
                    accounting,
                )
                .await;
        }

        // No cache, or a suffix GET that always bypasses it: this is an
        // unconditional store round trip, so it always contributes one GET.
        let got = self
            .store_get(key, range, accounting)
            .await
            .map_err(|source| FetchError::Store {
                key: key.to_string(),
                source,
            })?;
        // An empty expected etag is not a real S3 etag; it is the "no live pin
        // available" sentinel a cache-served footer read produces (see
        // `cached_get` and `open_segment`, issue #811), so it never gates a
        // store read. A real etag still pins, catching a mutated object
        // mid-read.
        if let Some(expected) = expected_etag
            && !expected.0.is_empty()
            && &got.etag != expected
        {
            return Err(FetchError::EtagChanged {
                key: key.to_string(),
            });
        }
        let cost = GetCost {
            requests: 1,
            bytes: got.data.len() as u64,
        };
        Ok((got, cost))
    }

    /// The cache-routed half of `guarded_get`. `range` is the exact
    /// `GetRange` the store call uses on a miss (so a `Full` request still
    /// issues one whole-object GET rather than a synthesized
    /// `Range(0, object_size)`); `(start, end)` is `range` restated as the
    /// absolute byte bounds the `CacheKey` and the fabricated hit
    /// `GetOutcome` use.
    ///
    /// Hit/miss and the GET charge follow the [`ReadOutcome`]
    /// [`ReadCache::get_or_fetch`] returns: only a [`ReadOutcome::Hit`] is a
    /// cache hit, and only a [`ReadOutcome::Fetched`] is charged a GET. A late
    /// serve (a single-flight follower on either cache kind, or a RAM-only
    /// recheck serve) is a miss with no GET.
    ///
    /// On a miss, the store GET inside the `get_or_fetch` closure is
    /// checked against `expected_etag` exactly like the uncached path in
    /// `guarded_get` does -- see that function's doc comment for why a hit
    /// skips this and a miss must not. `CacheFetchError` carries the two
    /// outcomes (`Store` vs `EtagChanged`) separately through
    /// `get_or_fetch`'s single error channel so this can still report
    /// `FetchError::EtagChanged` distinctly rather than folding it into a
    /// generic store error.
    #[allow(clippy::too_many_arguments)]
    async fn cached_get(
        &self,
        cache: &ReadCache,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        range: GetRange,
        start: u64,
        end: u64,
        expected_etag: Option<&Etag>,
        accounting: &QueryAccounting,
    ) -> Result<(GetOutcome, GetCost), FetchError> {
        let key = seg_ref.data_object_key.as_str();
        let cache_key = CacheKey::new(tenant_hash.0, seg_ref.content_hash, start, end - start);

        // One read-through call, then account for it from the returned
        // [`ReadOutcome`]. A single call avoids the peek-then-`get_or_fetch`
        // double-count on the tiered tier (see [`ReadCache::get_or_fetch`] and
        // [`TieredCache::get`]). Only [`ReadOutcome::Fetched`] means the store
        // GET inside the closure ran, so only it adds to this span's S3 counts.
        // A leader miss runs the closure and learns the store's real etag; a
        // hit, a RAM recheck serve or a single-flight follower does not, and
        // no etag is knowable
        // from this call. `open_segment` pins later range reads to the footer
        // GET's etag, and the footer is read through this cache now (issue
        // #811), so the real etag must survive a leader miss -- otherwise every
        // later ranged store GET on a cold large-object query would mismatch an
        // empty pin. On a hit or follower the cache's content-hash key is what
        // guarantees immutability instead (ADR-0046 decision 4); the empty etag
        // then flows out as the "no live pin available" sentinel the range-read
        // etag check skips.
        let leader_etag: std::sync::Arc<std::sync::Mutex<Option<Etag>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));
        let etag_capture = leader_etag.clone();
        let (bytes, outcome) = cache
            .get_or_fetch(cache_key, accounting.access_intent(), || async move {
                let got = self
                    .store_get(key, range, accounting)
                    .await
                    .map_err(|source| CacheFetchError::Store(std::sync::Arc::new(source)))?;
                if let Some(expected) = expected_etag
                    && !expected.0.is_empty()
                    && &got.etag != expected
                {
                    return Err(CacheFetchError::EtagChanged {
                        key: key.to_string(),
                    });
                }
                if let Ok(mut slot) = etag_capture.lock() {
                    *slot = Some(got.etag.clone());
                }
                Ok(got.data)
            })
            .await
            .map_err(|err| match err {
                SingleFlightError::Upstream(CacheFetchError::Store(source)) => FetchError::Store {
                    key: key.to_string(),
                    source: clone_store_error(&source),
                },
                SingleFlightError::Upstream(CacheFetchError::EtagChanged { key }) => {
                    FetchError::EtagChanged { key }
                }
                // Unreachable from this closure: the RSEG path verifies page
                // checksums when it decodes, not inside `get_or_fetch`, so it
                // never constructs `Corrupt`. Handled explicitly rather than
                // through a wildcard so adding an in-closure integrity check
                // here cannot silently fall through as a store error.
                // `FetchError::Corrupt` carries a `ravel_segment::SegmentError`,
                // which this channel's string message cannot reconstruct.
                SingleFlightError::Upstream(CacheFetchError::Corrupt { key, message }) => {
                    FetchError::Store {
                        key,
                        source: StoreError::Transient(format!(
                            "cache single-flight closure reported corrupt bytes, which the RSEG \
                             funnel never produces: {message}"
                        )),
                    }
                }
                // Unreachable from this closure: it holds no `ReadLimits` and
                // never admits against a request or byte budget, so it never
                // constructs `BudgetRefused`. Handled explicitly rather than
                // through a wildcard so a future budget check added here
                // cannot silently fall through as a store error.
                SingleFlightError::Upstream(CacheFetchError::BudgetRefused) => FetchError::Store {
                    key: key.to_string(),
                    source: StoreError::Transient(
                        "cache single-flight closure reported a budget refusal, which the RSEG \
                         funnel never produces"
                            .to_string(),
                    ),
                },
                SingleFlightError::LeaderLost => FetchError::Store {
                    key: key.to_string(),
                    source: StoreError::Transient(
                        "cache single-flight leader lost before producing a result".to_string(),
                    ),
                },
            })?;
        match outcome {
            ReadOutcome::Hit => {
                accounting.record_cache_hit();
                accounting.add_cache_bytes(bytes.len() as u64);
                Ok((
                    placeholder_outcome(bytes, seg_ref.object_size),
                    GetCost::default(),
                ))
            }
            // A late serve made no GET of its own and is not a hit: it stays
            // the miss its lookup counted, with no store cost and no etag. Its
            // bytes still reached this query, as late-served bytes.
            ReadOutcome::LateServe => {
                accounting.record_cache_miss();
                accounting.add_late_served_bytes(bytes.len() as u64);
                Ok((
                    placeholder_outcome(bytes, seg_ref.object_size),
                    GetCost::default(),
                ))
            }
            ReadOutcome::Fetched => {
                accounting.record_cache_miss();
                let cost = GetCost {
                    requests: 1,
                    bytes: bytes.len() as u64,
                };
                // The real etag of this call's own store GET.
                let etag = leader_etag
                    .lock()
                    .ok()
                    .and_then(|mut slot| slot.take())
                    .unwrap_or_else(|| Etag(String::new()));
                Ok((
                    GetOutcome {
                        data: bytes,
                        etag,
                        version: Version(String::new()),
                        total_size: seg_ref.object_size,
                    },
                    cost,
                ))
            }
        }
    }

    /// Fetches the parts of `needed` that `regions` does not already hold, in
    /// at most `max_runs` GETs: the ranges are coalesced within the coalesce
    /// gap, then [`bound_runs`] bridges the smallest remaining gaps.
    #[allow(clippy::too_many_arguments)]
    async fn ensure_ranges(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        suffix_etag: &Etag,
        needed: &[(u64, u64)],
        max_runs: usize,
        regions: &mut FetchedRegions,
        accounting: &QueryAccounting,
    ) -> Result<GetCost, FetchError> {
        let mut reused_bytes: u64 = 0;
        let missing: Vec<(u64, u64)> = needed
            .iter()
            .copied()
            .filter(|(start, end)| {
                if regions.covers(*start, *end) {
                    reused_bytes = reused_bytes.saturating_add(end - start);
                    false
                } else {
                    true
                }
            })
            .collect();
        if reused_bytes > 0 {
            accounting.add_bytes_reused(reused_bytes);
        }
        if missing.is_empty() {
            return Ok(GetCost::default());
        }
        // Fetch the coalesced ranges concurrently rather than one await at a
        // time: a multi-page selection over a large segment
        // used to pay one round trip per coalesced range in series. The
        // shared semaphore inside `guarded_get` bounds the actual in-flight
        // GETs; `join_all` preserves input order, so the resulting
        // `regions` insert order is identical to the old sequential loop.
        let runs = bound_runs(coalesce_ranges(missing, self.coalesce_gap), max_runs);
        // Reserve the memory the coalesced runs will materialize before the
        // `join_all` issues a single GET (ADR-1170 decision 2): a refusal
        // fails the whole fetch typed, with zero GETs issued, never a smaller
        // fetch. The guard is owned by `regions`, so it lives exactly as long
        // as the bytes it accounts for and releases on their drop, never
        // because the GETs completed.
        let reserved: u64 = runs
            .iter()
            .map(|(start, end)| end.saturating_sub(*start))
            .fold(0u64, u64::saturating_add);
        let mut reservation = self.reserve_fetch(reserved)?;
        if self.cache.is_some() {
            // Every run below is a `GetRange::Range`, so `guarded_get` routes
            // all of them through `cached_get` when a cache is configured: the
            // bytes this reservation covers land in the cache's own ledger too,
            // on a hit, a late serve or a fetch alike (every `ReadOutcome` arm of
            // `cached_get`), the same overlap `whole_object_bytes`'s arms
            // mark, decided once here for the whole coalesced batch
            // rather than per source.
            reservation.mark_handed_off();
        }
        regions.hold_reservation(reservation);
        let gets = join_all(runs.into_iter().map(|(start, end)| async move {
            let (got, got_cost) = self
                .guarded_get(
                    seg_ref,
                    tenant_hash,
                    GetRange::Range(start, end),
                    Some(suffix_etag),
                    accounting,
                )
                .await?;
            Ok::<(u64, Bytes, GetCost), FetchError>((start, got.data, got_cost))
        }))
        .await;
        // Each coalesced GET reports its own store-vs-cache cost, so a range
        // served from a warm cache adds nothing here while a store GET adds one
        // request and its bytes (ADR-0044 decision 5). Summing the per-call
        // costs never sweeps in a cache hit's served bytes.
        let mut cost = GetCost::default();
        for got in gets {
            let (start, data, got_cost) = got?;
            cost.requests = cost.requests.saturating_add(got_cost.requests);
            cost.bytes = cost.bytes.saturating_add(got_cost.bytes);
            regions.insert(start, data);
        }
        Ok(cost)
    }

    /// Opens a segment: suffix-GET, chase `NeedRange` for the footer if
    /// necessary, and verify identity. Returns the object's `total_size`
    /// alongside the footer location, whose `version` every catalog decode needs:
    /// it decides which `value_kind` bytes are legal. `open_from_suffix` has
    /// already rejected a version outside the reader window.
    ///
    /// Identity verification is level-aware.
    /// An L0 ref verifies the
    /// footer's writer identity against the commit record (ADR-0010 §7). An
    /// L1 part ref has no writer identity of its own, so the footer's
    /// tenant/shard/ingest_hour/input_set_hash/part_index (and `level == 1`)
    /// are verified against the compaction record's fields the ref carries.
    async fn open_segment(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        accounting: &QueryAccounting,
    ) -> Result<(FooterLocation, u64, Etag, FetchedRegions), FetchError> {
        // Created and recorded on directly, never through
        // `tracing::Span::current()` (ADR-0044 decision 5): this span is
        // debug-level, so at an INFO production level it is disabled, and
        // `current()` would resolve to the nearest *enabled* ancestor -- the
        // request-level span, which declares the same `s3_requests`/
        // `s3_bytes` field names -- silently overwriting that span's
        // whole-request total with just this segment's own cost. Recording on
        // a disabled span handle is a no-op, which is correct.
        let span = tracing::debug_span!(
            "segment_open",
            tenant_hash = %tenant_hash.to_hex(),
            object_size = seg_ref.object_size,
            s3_requests = tracing::field::Empty,
            s3_bytes = tracing::field::Empty,
        );
        async {
            // This segment's own GET cost, accumulated from the `guarded_get`
            // calls this invocation makes itself rather than diffed from the
            // shared `QueryAccounting`: concurrent sibling segments share that
            // handle, so a delta would fold their GETs into this span (ADR-0044
            // decision 5).
            let mut span_requests: u64 = 0;
            let mut span_bytes: u64 = 0;
            let key = &seg_ref.data_object_key;
            // Size-aware first GET: the commit record already carries the exact
            // object size, so a small object is read whole in one request (its
            // footer, catalog, and pages then all come from that buffer, never a
            // second probe), while a large one reads only the footer tail.
            //
            // When the size is known that tail is issued as an absolute range
            // (`Range(object_size - footer_len, object_size)`), not a suffix, so
            // ADR-0046's read cache -- keyed by content hash plus absolute range
            // -- can serve it and a second query over the same segment issues
            // zero footer GETs (issue #811). A suffix GET is not cache-eligible
            // (a hit would have no object total size to fabricate) and would
            // re-fetch the footer every query. The suffix path is kept only for
            // the case where the size is genuinely absent, and that fallback is
            // counted (`suffix_fallbacks`) rather than taken silently.
            // `whole_object_threshold == 0` disables the whole-object path; the
            // first GET is then the footer tail read (an absolute range when the
            // size is known, a suffix only when it is absent).
            let first_range = if seg_ref.object_size == 0 {
                self.suffix_fallbacks
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::debug!(
                    object_key = %seg_ref.data_object_key,
                    "footer read falls back to an uncacheable suffix GET: the segment ref \
                     carried no object_size, so the read cache cannot serve it"
                );
                GetRange::Suffix(self.suffix_len)
            } else if seg_ref.object_size <= self.whole_object_threshold {
                GetRange::Full
            } else {
                // Clamp the footer length to the object so a `suffix_len` wider
                // than the object reads the whole object (a valid tail) rather
                // than underflowing the start offset.
                let footer_len = self.suffix_len.min(seg_ref.object_size);
                GetRange::Range(seg_ref.object_size - footer_len, seg_ref.object_size)
            };
            // The first GET's bytes are reserved before it is issued and held
            // by the regions it fills (ADR-1170 decision 2), so a budget
            // smaller than the footer tail refuses here with zero GETs.
            let first_reservation = self.reserve_open_get(first_range, seg_ref.object_size)?;
            let (first, first_cost) = self
                .guarded_get(seg_ref, tenant_hash, first_range, None, accounting)
                .await?;
            // Only this GET's store-sourced cost: zero on a warm cache hit (the
            // whole-object `Full` first GET is cache-eligible), one GET otherwise.
            span_requests = span_requests.saturating_add(first_cost.requests);
            span_bytes = span_bytes.saturating_add(first_cost.bytes);
            let total_size = first.total_size;
            let suffix_etag = first.etag.clone();
            let mut regions = FetchedRegions::default();
            regions.hold_reservation(first_reservation);
            let first_start = total_size.saturating_sub(first.data.len() as u64);
            regions.insert(first_start, first.data.clone());

            let opened = match open_from_suffix(&first.data, total_size, self.limits) {
                Err(ravel_segment::SegmentError::UnsupportedVersion(version)) => {
                    let whole = (first.data.len() as u64 == total_size).then_some(&first.data);
                    return Err(self
                        .settle_version_refusal(seg_ref, version, whole, accounting)
                        .await);
                }
                other => other.map_err(|source| corrupt(key, source))?,
            };
            let loc = match opened {
                FooterOutcome::Ready(loc) => loc,
                FooterOutcome::NeedRange { offset, len } => {
                    let chase = GetRange::Range(offset, offset + len);
                    regions.hold_reservation(self.reserve_open_get(chase, total_size)?);
                    let (got, got_cost) = self
                        .guarded_get(
                            seg_ref,
                            tenant_hash,
                            GetRange::Range(offset, offset + len),
                            Some(&suffix_etag),
                            accounting,
                        )
                        .await?;
                    // Same store-vs-cache scoping as the first GET: a warm cache
                    // serves this footer-chase range for zero S3 cost.
                    span_requests = span_requests.saturating_add(got_cost.requests);
                    span_bytes = span_bytes.saturating_add(got_cost.bytes);
                    regions.insert(offset, got.data.clone());
                    let reopened = match open_from_suffix(&got.data, total_size, self.limits) {
                        Err(ravel_segment::SegmentError::UnsupportedVersion(version)) => {
                            return Err(self
                                .settle_version_refusal(seg_ref, version, None, accounting)
                                .await);
                        }
                        other => other.map_err(|source| corrupt(key, source))?,
                    };
                    match reopened {
                        FooterOutcome::Ready(loc) => loc,
                        FooterOutcome::NeedRange { .. } => {
                            return Err(corrupt(key, ravel_segment::SegmentError::Truncated));
                        }
                    }
                }
            };

            verify_segment_identity(&loc.footer, tenant_hash, seg_ref)
                .map_err(|source| corrupt(key, source))?;
            accounting.add_segments_opened(1);
            // This segment's own GET cost (suffix read plus any footer-chase or
            // whole-object read above), scoped to the span, not the query total.
            span.record("s3_requests", span_requests);
            span.record("s3_bytes", span_bytes);
            Ok((loc, total_size, suffix_etag, regions))
        }
        .instrument(span.clone())
        .in_get_phase(QueryPhase::Plan.into())
        .await
    }

    /// Decodes the catalog and returns the run-major series matching
    /// `matchers`, fetching only the catalog sections when it can.
    ///
    /// - **Below the sparse threshold** a v5 object carries the whole
    ///   SERIES_META (kind 6): fetch LABEL_DICT + SERIES_IDS + SERIES_META and
    ///   decode the run-major catalog, so a label-pruned read fetches no page
    ///   bytes it will not return. Unless `matchers` is empty, the decode finds
    ///   the matching series before it builds any per-sample provenance, and
    ///   builds theirs only.
    /// - **At or above the threshold** (SERIES_META absent) the catalog is the
    ///   chunked SERIES_META_CHUNKS plus the SERIES_IDX directory. When the
    ///   object qualifies for the sparse catalog-probe path, fetch
    ///   just its four catalog sections (LABEL_DICT, SERIES_IDS, SERIES_IDX, and
    ///   SERIES_META_CHUNKS, contiguous at the object front) and decode via
    ///   [`decode_catalog_v5_chunked_matching`] when a matcher is a non-empty
    ///   positive equality, else [`decode_catalog_v5_chunked`], skipping the
    ///   TS/VAL/HIST page bytes the whole-object GET would pull in. Every
    ///   matcher then filters what the decode returned.
    ///   [`Self::sparse_probe_qualifies`] gives the crossover.
    /// - **Otherwise** (a non-qualifying sparse object) fall back to the
    ///   whole-object decode, unchanged.
    ///
    /// Page bytes are fetched afterwards by the caller from `regions`; the run
    /// page ranges are absolute-in-object on every path, so that step is
    /// identical regardless of which catalog path ran here.
    ///
    /// The entries carry their runs' per-sample provenance
    /// ([`CatalogUse::Samples`]); a series listing decodes through
    /// [`decode_catalog`](Self::decode_catalog) without it.
    #[allow(clippy::too_many_arguments)]
    async fn decode_selected(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        loc: &FooterLocation,
        total_size: u64,
        suffix_etag: &Etag,
        regions: &mut FetchedRegions,
        matchers: &[LabelMatcher],
        accounting: &QueryAccounting,
        probe_gates: &DictionaryProbeGates,
    ) -> Result<DecodedCatalog, FetchError> {
        self.decode_catalog(
            seg_ref,
            tenant_hash,
            loc,
            total_size,
            suffix_etag,
            regions,
            matchers,
            accounting,
            probe_gates,
            CatalogUse::Samples,
        )
        .await
    }

    /// [`decode_selected`](Self::decode_selected) for `catalog_use`: with
    /// [`CatalogUse::Listing`] every branch's decode skips the per-sample
    /// provenance extension, and the entries it returns carry none.
    #[allow(clippy::too_many_arguments)]
    async fn decode_catalog(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        loc: &FooterLocation,
        total_size: u64,
        suffix_etag: &Etag,
        regions: &mut FetchedRegions,
        matchers: &[LabelMatcher],
        accounting: &QueryAccounting,
        probe_gates: &DictionaryProbeGates,
        catalog_use: CatalogUse,
    ) -> Result<DecodedCatalog, FetchError> {
        let footer = &loc.footer;
        // See `open_segment`'s comment: recorded on this handle directly,
        // never through `tracing::Span::current()`.
        let span = tracing::debug_span!(
            "catalog_decode",
            matcher_count = matchers.len(),
            total_size,
            series_matched = tracing::field::Empty,
        );
        async {
            let key = seg_ref.data_object_key.as_str();
            let matched: DecodedCatalog = if let Some((sm_off, sm_len)) =
                section_range(footer, SECTION_SERIES_META)
            {
                let (ld_off, ld_len) =
                    section_range(footer, SECTION_LABEL_DICT).ok_or_else(|| {
                        corrupt(
                            key,
                            ravel_segment::SegmentError::MissingSection("LABEL_DICT"),
                        )
                    })?;
                let (si_off, si_len) =
                    section_range(footer, SECTION_SERIES_IDS).ok_or_else(|| {
                        corrupt(
                            key,
                            ravel_segment::SegmentError::MissingSection("SERIES_IDS"),
                        )
                    })?;
                self.ensure_ranges(
                    seg_ref,
                    tenant_hash,
                    suffix_etag,
                    &[
                        (ld_off, ld_off + ld_len),
                        (si_off, si_off + si_len),
                        (sm_off, sm_off + sm_len),
                    ],
                    1,
                    regions,
                    accounting,
                )
                .await?;
                let dict = regions
                    .slice(ld_off, ld_len)
                    .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
                let ids = regions
                    .slice(si_off, si_len)
                    .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
                let meta = regions
                    .slice(sm_off, sm_len)
                    .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
                // Whole SERIES_META present (below the sparse threshold):
                // `decode_series_meta_catalog` returns the matching series.
                let reservation = self.reserve_catalog_decode(footer, regions)?;
                let limits = self.limits;
                let mut charge = BudgetCatalogCharge::new(&self.memory_budget, catalog_use);
                let (decoded, reservation, charge) = match &self.read_gate {
                    None => {
                        let decoded = run_decode_inline(|| {
                            decode_series_meta_catalog(
                                loc,
                                &dict,
                                &ids,
                                &meta,
                                matchers,
                                limits,
                                &mut charge,
                            )
                        });
                        (decoded, reservation, charge)
                    }
                    Some(gate) => {
                        let size = JobSize::Bytes(reservation.size());
                        let loc = loc.clone();
                        let matchers = matchers.to_vec();
                        run_gate_job(gate, ReadSite::SegmentSection, size, move || {
                            let decoded = decode_series_meta_catalog(
                                &loc,
                                &dict,
                                &ids,
                                &meta,
                                &matchers,
                                limits,
                                &mut charge,
                            );
                            (decoded, reservation, charge)
                        })
                        .await
                        .map_err(|err| gate_failed(key, err))?
                    }
                };
                let ((entries, materialized), mut reservations) = charge.settle(key, decoded)?;
                self.record_materialized(materialized);
                reservations.push(reservation);
                DecodedCatalog {
                    entries,
                    reservations,
                }
            } else if let Some(sparse) = self.sparse_probe_qualifies(footer, total_size, matchers) {
                let (entries, reservation) = self
                    .decode_sparse_catalog(
                        seg_ref,
                        tenant_hash,
                        loc,
                        suffix_etag,
                        regions,
                        &sparse,
                        matchers,
                        accounting,
                        probe_gates,
                        catalog_use,
                    )
                    .await?
                    .into_parts();
                self.record_materialized(entries.len());
                // The pruned decode applied the equalities only, and the
                // unpruned one no matcher at all.
                DecodedCatalog {
                    entries: filter_matching(entries, matchers),
                    reservations: reservation,
                }
            } else {
                self.ensure_ranges(
                    seg_ref,
                    tenant_hash,
                    suffix_etag,
                    &[(0, total_size)],
                    1,
                    regions,
                    accounting,
                )
                .await?;
                let object = regions
                    .slice(0, total_size)
                    .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
                let reservation = self.reserve_catalog_decode(footer, regions)?;
                let limits = self.limits;
                let mut charge = BudgetCatalogCharge::new(&self.memory_budget, catalog_use);
                let (decoded, reservation, charge) = match &self.read_gate {
                    None => {
                        let decoded = run_decode_inline(|| {
                            decode_whole_object_catalog(loc, &object, matchers, limits, &mut charge)
                        });
                        (decoded, reservation, charge)
                    }
                    Some(gate) => {
                        let size = JobSize::Bytes(reservation.size());
                        let loc = loc.clone();
                        let matchers = matchers.to_vec();
                        run_gate_job(gate, ReadSite::SegmentSection, size, move || {
                            let decoded = decode_whole_object_catalog(
                                &loc,
                                &object,
                                &matchers,
                                limits,
                                &mut charge,
                            );
                            (decoded, reservation, charge)
                        })
                        .await
                        .map_err(|err| gate_failed(key, err))?
                    }
                };
                let ((entries, materialized), mut reservations) = charge.settle(key, decoded)?;
                self.record_materialized(materialized);
                reservations.push(reservation);
                DecodedCatalog {
                    entries,
                    reservations,
                }
            };
            accounting.add_series_matched(matched.len() as u64);
            // The catalog decode fetches only catalog sections, not page bytes, so
            // series matched is the meaningful count here rather than decompressed
            // page bytes (ADR-0044 decision 5: "record decompressed_bytes if
            // applicable, or series_matched"). Recorded from this call's own count.
            span.record("series_matched", matched.len() as u64);
            // The decode was charged for the whole catalog; from here only the
            // matched entries are held, through the page fetches the caller
            // runs next.
            Ok(self.shrink_to_retained(matched))
        }
        .instrument(span.clone())
        .in_get_phase(QueryPhase::Probe.into())
        .await
    }

    /// The ranges [`decode_selected`](Self::decode_selected) fetches for an
    /// object's catalog, branch for branch: LABEL_DICT, SERIES_IDS and
    /// SERIES_META when the object carries SERIES_META, the four sparse
    /// catalog sections when the sparse probe qualifies, otherwise the whole
    /// object. Each range is `(start, end)`.
    fn catalog_ranges(
        &self,
        footer: &Footer,
        total_size: u64,
        matchers: &[LabelMatcher],
    ) -> Vec<(u64, u64)> {
        let span = |(off, len): (u64, u64)| (off, off + len);
        if let Some(meta) = section_range(footer, SECTION_SERIES_META) {
            [
                section_range(footer, SECTION_LABEL_DICT),
                section_range(footer, SECTION_SERIES_IDS),
                Some(meta),
            ]
            .into_iter()
            .flatten()
            .map(span)
            .collect()
        } else if let Some(sparse) = self.sparse_probe_qualifies(footer, total_size, matchers) {
            [
                sparse.label_dict,
                sparse.series_ids,
                sparse.series_idx,
                sparse.meta_chunks,
            ]
            .into_iter()
            .map(span)
            .collect()
        } else {
            vec![(0, total_size)]
        }
    }

    /// Decides whether a sparse (SERIES_META-absent) v5 object takes the
    /// catalog-probe path, returning the four catalog section ranges to fetch
    /// when it does. `None` means fall back to the whole-object decode.
    ///
    /// Qualifies when all hold:
    /// - the object carries both sparse sections (SERIES_IDX +
    ///   SERIES_META_CHUNKS); a malformed footer missing either falls back,
    ///   where `decode_catalog_v5` surfaces the same typed error it always did;
    /// - `matchers` is non-empty. An empty matcher matches every series, so the
    ///   query wants all pages anyway; a single whole-object GET beats one
    ///   catalog GET plus a page GET spanning the whole object;
    /// - the object is at least [`SPARSE_PROBE_MIN_OBJECT_SIZE`], so the page
    ///   bytes skipped outweigh the extra selective page-range round trips.
    fn sparse_probe_qualifies(
        &self,
        footer: &Footer,
        total_size: u64,
        matchers: &[LabelMatcher],
    ) -> Option<SparseCatalogRanges> {
        if matchers.is_empty() || total_size < SPARSE_PROBE_MIN_OBJECT_SIZE {
            return None;
        }
        let (ld_off, ld_len) = section_range(footer, SECTION_LABEL_DICT)?;
        let (si_off, si_len) = section_range(footer, SECTION_SERIES_IDS)?;
        let (idx_off, idx_len) = section_range(footer, SECTION_SERIES_IDX)?;
        let (ch_off, ch_len) = section_range(footer, SECTION_SERIES_META_CHUNKS)?;
        Some(SparseCatalogRanges {
            label_dict: (ld_off, ld_len),
            series_ids: (si_off, si_len),
            series_idx: (idx_off, idx_len),
            meta_chunks: (ch_off, ch_len),
        })
    }

    /// Fetches the four sparse catalog sections named by `ranges` in one GET
    /// (bridging the gaps between them, and skipping what `regions` already
    /// holds, so none when it holds them all) and decodes the chunked catalog
    /// from them, without the page sections. Each section the decode reads is
    /// crc-verified, so a mis-ranged or corrupt fetch is a typed error, never
    /// wrong data.
    ///
    /// When [`positive_equals`] finds a pair in `matchers` the decode is
    /// [`decode_catalog_v5_chunked_matching`], which returns only the series
    /// holding every pair, and returns none without decompressing a chunk
    /// when a name or value is absent from LABEL_DICT. Otherwise (only regex,
    /// negated or empty-value matchers) it is [`decode_catalog_v5_chunked`],
    /// which returns every series. Neither applies the other matchers: the
    /// caller filters the result by `matchers`.
    ///
    /// When `matchers` hold a non-empty positive equality and the gate
    /// `probe_gates` keeps for `matchers` grants a two-step probe, LABEL_DICT
    /// is fetched (unless already held) and checked alone first: a name or
    /// value it lacks drops the object with no further GET, and otherwise the
    /// remaining three sections follow in one GET and the decode above runs
    /// unchanged on all four.
    #[allow(clippy::too_many_arguments)]
    async fn decode_sparse_catalog(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        loc: &FooterLocation,
        suffix_etag: &Etag,
        regions: &mut FetchedRegions,
        ranges: &SparseCatalogRanges,
        matchers: &[LabelMatcher],
        accounting: &QueryAccounting,
        probe_gates: &DictionaryProbeGates,
        catalog_use: CatalogUse,
    ) -> Result<DecodedCatalog, FetchError> {
        let footer = &loc.footer;
        let key = seg_ref.data_object_key.as_str();
        let dict_range = (
            ranges.label_dict.0,
            ranges.label_dict.0 + ranges.label_dict.1,
        );
        let needed = [
            (
                ranges.label_dict.0,
                ranges.label_dict.0 + ranges.label_dict.1,
            ),
            (
                ranges.series_ids.0,
                ranges.series_ids.0 + ranges.series_ids.1,
            ),
            (
                ranges.series_idx.0,
                ranges.series_idx.0 + ranges.series_idx.1,
            ),
            (
                ranges.meta_chunks.0,
                ranges.meta_chunks.0 + ranges.meta_chunks.1,
            ),
        ];
        let equals = positive_equals(matchers);
        let gate = if equals.is_empty() || needed.iter().all(|&(s, e)| regions.covers(s, e)) {
            None
        } else {
            probe_gates.gate_for(matchers, key)
        };
        let dict_held = regions.covers(dict_range.0, dict_range.1);
        let two_step = gate.as_deref().and_then(|gate| gate.begin(!dict_held));
        if let Some(probe) = two_step {
            self.ensure_ranges(
                seg_ref,
                tenant_hash,
                suffix_etag,
                &[dict_range],
                1,
                regions,
                accounting,
            )
            .await?;
            let dict = regions
                .slice(ranges.label_dict.0, ranges.label_dict.1)
                .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
            let holds = self.dictionary_holds(key, footer, dict, &equals).await?;
            if !holds {
                probe.finish(true);
                return Ok(DecodedCatalog {
                    entries: Vec::new(),
                    reservations: Vec::new(),
                });
            }
            probe.finish(false);
        }
        // After a two-step hit LABEL_DICT is already held, so this fetches the
        // other three sections in one GET and the dictionary is not read twice.
        self.ensure_ranges(
            seg_ref,
            tenant_hash,
            suffix_etag,
            &needed,
            1,
            regions,
            accounting,
        )
        .await?;
        let dict = regions
            .slice(ranges.label_dict.0, ranges.label_dict.1)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let ids = regions
            .slice(ranges.series_ids.0, ranges.series_ids.1)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let idx = regions
            .slice(ranges.series_idx.0, ranges.series_idx.1)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let chunks = regions
            .slice(ranges.meta_chunks.0, ranges.meta_chunks.1)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let reservation = self.reserve_catalog_decode(footer, regions)?;
        let limits = self.limits;
        let mut charge = BudgetCatalogCharge::new(&self.memory_budget, catalog_use);
        let (decoded, reservation, charge) = match &self.read_gate {
            None => {
                let decoded = run_decode_inline(|| {
                    decode_chunked_catalog(
                        loc,
                        &dict,
                        &ids,
                        &idx,
                        &chunks,
                        matchers,
                        limits,
                        &mut charge,
                    )
                });
                (decoded, reservation, charge)
            }
            Some(gate) => {
                let size = JobSize::Bytes(reservation.size());
                let loc = loc.clone();
                let matchers = matchers.to_vec();
                run_gate_job(gate, ReadSite::SegmentSparseCatalog, size, move || {
                    let decoded = decode_chunked_catalog(
                        &loc,
                        &dict,
                        &ids,
                        &idx,
                        &chunks,
                        &matchers,
                        limits,
                        &mut charge,
                    );
                    (decoded, reservation, charge)
                })
                .await
                .map_err(|err| gate_failed(key, err))?
            }
        };
        let (entries, mut reservations) = charge.settle(key, decoded)?;
        reservations.push(reservation);
        Ok(DecodedCatalog {
            entries,
            reservations,
        })
    }

    /// Step one of the two-step sparse probe: whether the stored LABEL_DICT
    /// bytes hold every pair in `equals`, decoded under one reservation for
    /// the inflated dictionary that is released as soon as the answer is
    /// known. A corrupt or truncated dictionary is the same typed error the
    /// full catalog decode reports for it.
    async fn dictionary_holds(
        &self,
        key: &str,
        footer: &Footer,
        dict: Bytes,
        equals: &[(&str, &str)],
    ) -> Result<bool, FetchError> {
        let inflated = footer
            .sections
            .iter()
            .find(|s| s.kind == SECTION_LABEL_DICT)
            .map_or(0, |s| {
                s.uncompressed_len
                    .min(self.limits.max_section_uncompressed_bytes)
            });
        let reservation = self.reserve_fetch(inflated)?;
        let limits = self.limits;
        let holds = match &self.read_gate {
            None => run_decode_inline(|| label_dict_holds_all(footer, &dict, equals, limits)),
            Some(gate) => {
                let size = JobSize::Bytes(reservation.size());
                let footer = footer.clone();
                let equals: Vec<(String, String)> = equals
                    .iter()
                    .map(|(n, v)| ((*n).to_string(), (*v).to_string()))
                    .collect();
                run_gate_job(gate, ReadSite::SegmentSparseCatalog, size, move || {
                    let equals: Vec<(&str, &str)> = equals
                        .iter()
                        .map(|(n, v)| (n.as_str(), v.as_str()))
                        .collect();
                    label_dict_holds_all(&footer, &dict, &equals, limits)
                })
                .await
                .map_err(|err| gate_failed(key, err))?
            }
        };
        drop(reservation);
        holds.map_err(|source| corrupt(key, source))
    }

    /// Fetches the page `ranges` of one page batch into `regions` in one
    /// `ensure_ranges` call of at most `max_runs` GETs. An L0 segment is one
    /// batch, so its page-range GETs stay within
    /// [`MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT`] whichever kinds a query selects;
    /// an L1 part calls this once per batch of whole series
    /// ([`SegmentFetcher::fetch_decoded`]).
    #[allow(clippy::too_many_arguments)]
    async fn fetch_pages(
        &self,
        seg_ref: &SegmentRef,
        tenant_hash: TenantHash,
        ranges: &[(u64, u64)],
        page_kind: &'static str,
        series_count: usize,
        max_runs: usize,
        suffix_etag: &Etag,
        regions: &mut FetchedRegions,
        accounting: &QueryAccounting,
    ) -> Result<(), FetchError> {
        // See `open_segment`'s comment: recorded on this handle directly,
        // never through `tracing::Span::current()`.
        let span = tracing::debug_span!(
            "page_fetch",
            page_kind,
            series_count,
            s3_requests = tracing::field::Empty,
            s3_bytes = tracing::field::Empty,
        );
        async {
            let cost = self
                .ensure_ranges(
                    seg_ref,
                    tenant_hash,
                    suffix_etag,
                    ranges,
                    max_runs,
                    regions,
                    accounting,
                )
                .await?;
            // This call's own coalesced page-range GET cost, from the GETs
            // `ensure_ranges` issued for this invocation, scoped to the span.
            span.record("s3_requests", cost.requests);
            span.record("s3_bytes", cost.bytes);
            Ok(())
        }
        .instrument(span.clone())
        .in_get_phase(QueryPhase::Scan.into())
        .await
    }
    /// Decodes one scalar run's TS/VAL pages into `timestamps`/`values`
    /// (appending), returning the VAL page kind for stats. Shared by the L0
    /// and L1 sample paths; reuses the caller's decompression `scratch`.
    #[allow(clippy::too_many_arguments)]
    fn decode_run(
        &self,
        key: &str,
        series_id: &SeriesId,
        run: &RunEntry,
        plan: &ravel_segment::PlannedRunRange,
        regions: &FetchedRegions,
        scratch: &mut Vec<u8>,
        timestamps: &mut Vec<i64>,
        values: &mut Vec<f64>,
        accounting: &QueryAccounting,
    ) -> Result<(ValPageKind, u64), FetchError> {
        let ts_bytes = regions
            .slice(plan.ts_range.0, plan.ts_range.1)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let val_bytes = regions
            .slice(plan.val_range.0, plan.val_range.1)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let before = timestamps.len();
        let kind = decode_run_pages_soa(
            series_id,
            run,
            &ts_bytes,
            &val_bytes,
            self.limits,
            scratch,
            timestamps,
            values,
        )
        .map_err(|source| corrupt(key, source))?;
        // Typed-output footprint (i64 ts + f64 value per sample), not the
        // intermediate decompression buffer size: `ravel-segment` does not
        // expose the latter without an out-of-scope change (docs/query-engine.md
        // "Cost accounting").
        let added = (timestamps.len() - before) as u64;
        // Query-level accounting still needs this increment to the shared
        // handle; the decode span's own count is summed locally by the caller
        // from the returned value, not diffed off this shared handle (ADR-0044
        // decision 5).
        let decompressed = added * 16;
        accounting.add_decompressed_bytes(decompressed);
        Ok((kind, decompressed))
    }

    /// Histogram counterpart to [`decode_run`](Self::decode_run):
    /// decodes one histogram run's TS/HIST pages into `timestamps`/`values`
    /// (appending). `decode_run_histogram_pages` yields combined
    /// [`ravel_segment::HistogramSample`]s (ts + value), which this splits into
    /// the parallel vecs the SoA shape carries, preserving on-disk order.
    #[allow(clippy::too_many_arguments)]
    fn decode_histogram_run(
        &self,
        key: &str,
        series_id: &SeriesId,
        run: &RunEntry,
        plan: &ravel_segment::PlannedRunRange,
        regions: &FetchedRegions,
        timestamps: &mut Vec<i64>,
        values: &mut Vec<HistogramValue>,
        accounting: &QueryAccounting,
    ) -> Result<u64, FetchError> {
        let ts_bytes = regions
            .slice(plan.ts_range.0, plan.ts_range.1)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let hist_bytes = regions
            .slice(plan.hist_range.0, plan.hist_range.1)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let samples =
            decode_run_histogram_pages(series_id, run, &ts_bytes, &hist_bytes, self.limits)
                .map_err(|source| corrupt(key, source))?;
        // Exact, so the columns hold the `decoded_units_len` charge rather
        // than a doubled capacity.
        timestamps.reserve_exact(samples.len());
        values.reserve_exact(samples.len());
        let mut added_bytes: u64 = 0;
        for sample in samples {
            added_bytes = added_bytes.saturating_add(8 + histogram_value_footprint(&sample.value));
            timestamps.push(sample.ts_ns);
            values.push(sample.value);
        }
        accounting.add_decompressed_bytes(added_bytes);
        Ok(added_bytes)
    }

    /// Core of every sample fetch: opens the segment, decodes its catalog,
    /// and fetches and decodes the pages of the matched series of `kinds`,
    /// handing each page batch's decoded units to `sink` in catalog order.
    ///
    /// An L0 segment is one batch. An L1 part is cut into batches of whole
    /// series, in catalog order, whose coalesced page bytes at this fetcher's
    /// coalesce gap, bridged gaps included, are at most
    /// [`fetch_batch_bytes`](Self::fetch_batch_bytes); a series whose own
    /// coalesced pages exceed that is a batch of its own (ADR-3694,
    /// whole-series batch amendment, [`page_batches`]). Each batch's pages
    /// are fetched into regions of its own, so its reservation covers exactly
    /// its coalesced runs; the batch is decoded,
    /// handed to `sink`, and its regions dropped, releasing the reservation,
    /// before the next batch reserves. Bytes the open and catalog fetch
    /// already hold are borrowed from the segment's regions, not fetched
    /// again.
    ///
    /// Units are emitted per level as [`fetch_runs`](Self::fetch_runs)
    /// describes. Histogram-kind series a scalar-only fetch drops are counted
    /// on [`FetchStats::histogram_series_skipped`].
    ///
    /// `delta` is the caller's word on delta series: [`DeltaSeries::Refuse`]
    /// fails the fetch when the matchers select one.
    #[allow(clippy::too_many_arguments)]
    async fn fetch_decoded<E, S>(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        kinds: PageKinds,
        delta: DeltaSeries,
        count_stats: bool,
        accounting: &PhaseAccounting,
        mut sink: S,
    ) -> Result<FetchStats, E>
    where
        E: From<FetchError>,
        S: FnMut(Vec<RunDecode>, Vec<RunHistogramDecode>) -> Result<(), E>,
    {
        let key = seg_ref.data_object_key.as_str();
        let timings = accounting.timings();
        let (loc, total_size, suffix_etag, mut regions) = crate::timings::in_phase(
            timings,
            QueryPhase::Plan,
            self.open_segment(tenant_hash, seg_ref, accounting.plan()),
        )
        .await?;
        let selected = crate::timings::in_phase(
            timings,
            QueryPhase::Probe,
            self.decode_selected(
                seg_ref,
                tenant_hash,
                &loc,
                total_size,
                &suffix_etag,
                &mut regions,
                matchers,
                accounting.probe(),
                accounting.dictionary_probe(),
            ),
        )
        .await?;
        // Before `kinds` drops anything: a matched delta series is an error in
        // a scalar-only fetch and in a histogram-only fetch too.
        if delta == DeltaSeries::Refuse {
            refuse_delta_series(key, &selected)?;
        }
        let wanted: Vec<&SeriesEntryV4> = selected
            .iter()
            .filter(|e| kinds.wants(e.entry.value_kind))
            .collect();
        let mut stats = FetchStats::default();
        if kinds == PageKinds::Scalar {
            // The catalog is already decoded and its value kinds already read,
            // so the count of what this filter drops is free here and nowhere
            // else: a caller that only ever sees the scalar result cannot
            // reconstruct it (`FetchStats::histogram_series_skipped`).
            stats.histogram_series_skipped = (selected.len() - wanted.len()) as u64;
        }
        if wanted.is_empty() {
            return Ok(stats);
        }
        let scalar: Vec<&SeriesEntryV4> = wanted
            .iter()
            .copied()
            .filter(|e| !e.entry.value_kind.is_histogram())
            .collect();
        let histogram: Vec<&SeriesEntryV4> = wanted
            .iter()
            .copied()
            .filter(|e| e.entry.value_kind.is_histogram())
            .collect();
        // `plan_ranges_v4` fills each histogram run's `hist_range` (and leaves
        // `val_range` a `(0, 0)` sentinel); one plan entry per run, in series
        // order.
        let plan = |series: &[&SeriesEntryV4]| {
            if series.is_empty() {
                return Ok(Vec::new());
            }
            plan_ranges_v4(&loc.footer, series).map_err(|source| corrupt(key, source))
        };
        let scalar_planned = plan(&scalar)?;
        let histogram_planned = plan(&histogram)?;
        let (batch_bytes, max_runs) = match seg_ref.level {
            SegmentLevel::L0 => (u64::MAX, MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT),
            SegmentLevel::L1 { .. } => (self.fetch_batch_bytes(), usize::MAX),
        };
        let level_is_l0 = matches!(seg_ref.level, SegmentLevel::L0);
        for batch in page_batches(
            &wanted,
            &scalar_planned,
            &histogram_planned,
            batch_bytes,
            self.coalesce_gap,
            |entry| decoded_units_len(entry, level_is_l0),
        )
        .map_err(|source| corrupt(key, source))?
        {
            let out_of_bounds = || corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds);
            let scalar_entries = scalar.get(batch.scalar).ok_or_else(out_of_bounds)?;
            let scalar_plans = scalar_planned
                .get(batch.scalar_plans)
                .ok_or_else(out_of_bounds)?;
            let histogram_entries = histogram.get(batch.histogram).ok_or_else(out_of_bounds)?;
            let histogram_plans = histogram_planned
                .get(batch.histogram_plans)
                .ok_or_else(out_of_bounds)?;
            let ranges = page_ranges(scalar_plans, histogram_plans);
            let page_kind = match (scalar_entries.is_empty(), histogram_entries.is_empty()) {
                (false, true) => "scalar",
                (true, false) => "histogram",
                _ => "mixed",
            };
            let mut batch_regions = FetchedRegions::borrowing(&regions, &ranges);
            // One scan interval per page batch, from its page fetch to the end
            // of its last sink call.
            let scan_interval = timings.map(|t| t.phase_interval(QueryPhase::Scan));
            crate::timings::with_phase_scope(
                timings,
                QueryPhase::Scan,
                self.fetch_pages(
                    seg_ref,
                    tenant_hash,
                    &ranges,
                    page_kind,
                    scalar_entries.len() + histogram_entries.len(),
                    max_runs,
                    &suffix_etag,
                    &mut batch_regions,
                    accounting.scan(),
                ),
            )
            .await?;
            // The decoded runs are charged before they are built and held
            // until the sink has folded them (issue #4118): a page batch
            // decodes to far more than its stored bytes. A histogram series is
            // charged its span and bucket vectors too, bounded from its fetched
            // pages' headers (issue #4198), so the batch decodes in groups that
            // each reserve at most `batch_bytes`.
            let scalar_len = scalar_entries
                .iter()
                .map(|entry| decoded_units_len(entry, level_is_l0))
                .fold(0, u64::saturating_add);
            let groups = decode_groups(
                scalar_len,
                !scalar_entries.is_empty(),
                histogram_entries,
                histogram_plans,
                &batch_regions,
                level_is_l0,
                self.limits,
                batch_bytes,
            )
            .map_err(|source| corrupt(key, source))?;
            #[cfg(test)]
            self.observe_batch(&regions, &batch_regions, scalar_entries.len(), &groups);
            for group in groups {
                let decoded_reservation = self.reserve_fetch(group.charge)?;
                // The group's decodes and its sink call (the engine's
                // per-batch fold) are scan compute.
                let compute = timings.map(|t| t.phase_compute(QueryPhase::Scan));
                let scalar_out = if group.with_scalar {
                    let (out, batch_stats) = self.build_scalar_decodes(
                        key,
                        seg_ref,
                        scalar_entries,
                        scalar_plans,
                        &batch_regions,
                        count_stats,
                        accounting.scan(),
                    )?;
                    stats.raw_f64_pages += batch_stats.raw_f64_pages;
                    stats.raw_f64_bytes += batch_stats.raw_f64_bytes;
                    out
                } else {
                    Vec::new()
                };
                let group_entries = histogram_entries
                    .get(group.histogram)
                    .ok_or_else(out_of_bounds)?;
                let histogram_out = if group_entries.is_empty() {
                    Vec::new()
                } else {
                    let group_plans = histogram_plans
                        .get(group.histogram_plans)
                        .ok_or_else(out_of_bounds)?;
                    self.build_histogram_decodes(
                        key,
                        seg_ref,
                        group_entries,
                        group_plans,
                        &batch_regions,
                        accounting.scan(),
                    )?
                };
                sink(scalar_out, histogram_out)?;
                drop(compute);
                drop(decoded_reservation);
            }
            drop(scan_interval);
            drop(batch_regions);
        }
        Ok(stats)
    }

    /// Records one page batch's reservations on the test probe, if any.
    #[cfg(test)]
    fn observe_batch(
        &self,
        segment: &FetchedRegions,
        batch: &FetchedRegions,
        scalar_series: usize,
        groups: &[DecodeGroup],
    ) {
        if let Some(probe) = &self.batch_probe {
            let group_series =
                |g: &DecodeGroup| usize::from(g.with_scalar) * scalar_series + g.histogram.len();
            probe
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(BatchObservation {
                    budget_reserved: self.memory_budget.reserved(),
                    segment_reserved: segment.reserved_bytes(),
                    batch_reserved: batch.reserved_bytes(),
                    batch_owned: batch.owned_bytes(),
                    series: groups.iter().map(|g| g.histogram.len()).sum::<usize>() + scalar_series,
                    decoded_len: groups.iter().map(|g| g.charge).sum(),
                    decode_groups: groups.len(),
                    first_group_charge: groups.first().map_or(0, |g| g.charge),
                    largest_shared_group_charge: groups
                        .iter()
                        .filter(|g| group_series(g) > 1)
                        .map(|g| g.charge)
                        .max()
                        .unwrap_or(0),
                });
        }
    }

    /// Decodes every matched scalar series into one [`RunDecode`] per emitted
    /// unit, with resolved provenance keyed on the segment level:
    ///
    /// - **L0**: one unit per series, all runs concatenated in on-disk order,
    ///   stamped with the segment's commit-record provenance
    ///   (`seg_ref.created_unix_ns`/`writer_epoch`/`writer_seq`). An L0 flush
    ///   frames exactly one run per series, so this is one unit per series.
    /// - **L1**: one unit per (series, run), each stamped with that run's own
    ///   provenance copied from the input's commit record at compaction
    ///   (`RunEntry::created_unix_ns`/`writer_epoch`/`writer_seq`). This makes
    ///   a query over the L1 part see the same `(series, ts, provenance)`
    ///   tuples, in the same dedup total order, as a query over the L0 inputs
    ///   it was built from.
    ///
    /// Histogram-valued series are skipped here: a scalar SoA cannot hold
    /// them. They are fetched by the mirror-image
    /// [`fetch_histogram_runs`](Self::fetch_histogram_runs) instead. How many
    /// were skipped is reported on [`FetchStats::histogram_series_skipped`],
    /// independently of `count_stats` (which gates the page-kind counters
    /// only): the skip is a completeness fact about the result, not an
    /// optional statistic.
    async fn fetch_runs(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        delta: DeltaSeries,
        count_stats: bool,
        accounting: &PhaseAccounting,
    ) -> Result<(Vec<RunDecode>, FetchStats), FetchError> {
        let mut runs = Vec::new();
        let stats = self
            .fetch_decoded(
                tenant_hash,
                seg_ref,
                matchers,
                PageKinds::Scalar,
                delta,
                count_stats,
                accounting,
                |scalar, _| {
                    runs.extend(scalar);
                    Ok::<(), FetchError>(())
                },
            )
            .await?;
        Ok((runs, stats))
    }
    /// Decodes the already-fetched scalar page bytes of `scalar` into one
    /// [`RunDecode`] per emitted unit (see [`fetch_runs`](Self::fetch_runs)
    /// for the per-level emission contract). Split out so the scalar-only
    /// [`fetch_runs`](Self::fetch_runs) and the combined
    /// [`fetch_runs_and_histograms`](Self::fetch_runs_and_histograms) share
    /// one decode body rather than drifting apart.
    #[allow(clippy::too_many_arguments)]
    fn build_scalar_decodes(
        &self,
        key: &str,
        seg_ref: &SegmentRef,
        scalar: &[&SeriesEntryV4],
        planned: &[ravel_segment::PlannedRunRange],
        regions: &FetchedRegions,
        count_stats: bool,
        accounting: &QueryAccounting,
    ) -> Result<(Vec<RunDecode>, FetchStats), FetchError> {
        // See `open_segment`'s comment: recorded on this handle directly,
        // never through `tracing::Span::current()`. Synchronous function, so
        // an entered guard (not `.instrument()`) covers the whole body; no
        // `.await` point can invalidate it.
        let span = tracing::debug_span!(
            "decode",
            page_kind = "scalar",
            series_count = scalar.len(),
            decompressed_bytes = tracing::field::Empty,
        );
        let _guard = span.enter();
        // Summed locally from each `decode_run`'s own output rather than
        // diffed off the shared `QueryAccounting`: sibling segments decode
        // concurrently on other threads against the same handle, so a delta
        // would fold their decompressed bytes into this span (ADR-0044
        // decision 5).
        let mut span_decompressed: u64 = 0;
        let mut stats = FetchStats::default();
        let mut scratch = Vec::new();
        let mut out = Vec::with_capacity(scalar.len());
        // `scalar` is the exact slice `fetch_pages` planned from, in the same
        // order, so a cursor that walks forward in lockstep lands on the
        // right entry without scanning the rest of the plan.
        let mut cursor = RunPlanCursor::new(planned);
        for entry in scalar {
            match &seg_ref.level {
                SegmentLevel::L0 => {
                    // One unit per series: concatenate every run's samples in
                    // on-disk order, segment-level provenance. `decode_run`
                    // appends (its page decoders append), so the shared
                    // `timestamps`/`values` accumulate across runs rather than
                    // each run clobbering the last. An L0 flush frames exactly
                    // one run per series today, so this is normally a single
                    // pass; the concatenation is what keeps a multi-run L0
                    // (were one ever produced) correct instead of silently
                    // dropping all but the final run.
                    let mut timestamps = Vec::new();
                    let mut values = Vec::new();
                    for (run_index, run) in entry.runs.iter().enumerate() {
                        let plan =
                            cursor
                                .next(&entry.entry.series_id, run_index)
                                .ok_or_else(|| {
                                    corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds)
                                })?;
                        let (kind, decoded) = self.decode_run(
                            key,
                            &entry.entry.series_id,
                            run,
                            plan,
                            regions,
                            &mut scratch,
                            &mut timestamps,
                            &mut values,
                            accounting,
                        )?;
                        span_decompressed = span_decompressed.saturating_add(decoded);
                        if count_stats {
                            stats.record_val_page(kind, plan.val_range.1 as usize);
                        }
                    }
                    out.push(RunDecode {
                        series_id: entry.entry.series_id,
                        labels: entry.entry.labels.clone(),
                        timestamps,
                        values,
                        created_unix_ns: seg_ref.created_unix_ns,
                        writer_epoch: seg_ref.writer_epoch,
                        writer_seq: seg_ref.writer_seq,
                        per_sample_priorities: concat_priority_column(&entry.per_sample_provenance),
                        value_kind: entry.entry.value_kind,
                    });
                }
                SegmentLevel::L1 { .. } => {
                    // One unit per (series, run): each run keeps its own
                    // provenance so cross-input duplicate samples resolve
                    // under the same total order as the pre-compaction L0s.
                    for (run_index, run) in entry.runs.iter().enumerate() {
                        let plan =
                            cursor
                                .next(&entry.entry.series_id, run_index)
                                .ok_or_else(|| {
                                    corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds)
                                })?;
                        let mut timestamps = Vec::new();
                        let mut values = Vec::new();
                        let (kind, decoded) = self.decode_run(
                            key,
                            &entry.entry.series_id,
                            run,
                            plan,
                            regions,
                            &mut scratch,
                            &mut timestamps,
                            &mut values,
                            accounting,
                        )?;
                        span_decompressed = span_decompressed.saturating_add(decoded);
                        if count_stats {
                            stats.record_val_page(kind, plan.val_range.1 as usize);
                        }
                        out.push(RunDecode {
                            series_id: entry.entry.series_id,
                            labels: entry.entry.labels.clone(),
                            timestamps,
                            values,
                            created_unix_ns: run.created_unix_ns,
                            writer_epoch: run.writer_epoch,
                            writer_seq: run.writer_seq,
                            per_sample_priorities: run_priority_column(
                                &entry.per_sample_provenance,
                                run_index,
                            ),
                            value_kind: entry.entry.value_kind,
                        });
                    }
                }
            }
        }
        // This decode pass's own decompressed-byte output, scoped to the span.
        span.record("decompressed_bytes", span_decompressed);
        Ok((out, stats))
    }

    /// Histogram counterpart to [`fetch_runs`](Self::fetch_runs):
    /// decodes every matched histogram-kind series into one
    /// [`RunHistogramDecode`] per emitted unit, with the same per-level
    /// provenance resolution as the scalar path (L0: one unit per series, runs
    /// concatenated, segment provenance; L1: one unit per (series, run), each
    /// run's own provenance). These are the histogram-kind entries the scalar
    /// path's `PageKinds::Scalar` filter drops.
    async fn fetch_histogram_runs(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &PhaseAccounting,
    ) -> Result<Vec<RunHistogramDecode>, FetchError> {
        let mut runs = Vec::new();
        self.fetch_decoded(
            tenant_hash,
            seg_ref,
            matchers,
            PageKinds::Histogram,
            DeltaSeries::Refuse,
            false,
            accounting,
            |_, histogram| {
                runs.extend(histogram);
                Ok::<(), FetchError>(())
            },
        )
        .await?;
        Ok(runs)
    }
    /// Histogram counterpart to
    /// [`build_scalar_decodes`](Self::build_scalar_decodes): decodes the
    /// already-fetched histogram page bytes of `histogram` into one
    /// [`RunHistogramDecode`] per emitted unit. Shared by the histogram-only
    /// [`fetch_histogram_runs`](Self::fetch_histogram_runs) and the combined
    /// [`fetch_runs_and_histograms`](Self::fetch_runs_and_histograms).
    fn build_histogram_decodes(
        &self,
        key: &str,
        seg_ref: &SegmentRef,
        histogram: &[&SeriesEntryV4],
        planned: &[ravel_segment::PlannedRunRange],
        regions: &FetchedRegions,
        accounting: &QueryAccounting,
    ) -> Result<Vec<RunHistogramDecode>, FetchError> {
        // See `open_segment`'s comment: recorded on this handle directly,
        // never through `tracing::Span::current()`. Synchronous function, so
        // an entered guard (not `.instrument()`) covers the whole body; no
        // `.await` point can invalidate it.
        let span = tracing::debug_span!(
            "decode",
            page_kind = "histogram",
            series_count = histogram.len(),
            decompressed_bytes = tracing::field::Empty,
        );
        let _guard = span.enter();
        // Summed locally from each `decode_histogram_run`'s own output rather
        // than diffed off the shared `QueryAccounting`, for the same
        // cross-thread reason as the scalar path (ADR-0044 decision 5).
        let mut span_decompressed: u64 = 0;
        let mut out = Vec::with_capacity(histogram.len());
        // See `build_scalar_decodes`: `histogram` is the exact slice
        // `fetch_pages` planned from, in the same order.
        let mut cursor = RunPlanCursor::new(planned);
        for entry in histogram {
            match &seg_ref.level {
                SegmentLevel::L0 => {
                    // One unit per series: concatenate every run's samples in
                    // on-disk order, segment-level provenance.
                    let mut timestamps = Vec::new();
                    let mut values = Vec::new();
                    for (run_index, run) in entry.runs.iter().enumerate() {
                        let plan =
                            cursor
                                .next(&entry.entry.series_id, run_index)
                                .ok_or_else(|| {
                                    corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds)
                                })?;
                        let decoded = self.decode_histogram_run(
                            key,
                            &entry.entry.series_id,
                            run,
                            plan,
                            regions,
                            &mut timestamps,
                            &mut values,
                            accounting,
                        )?;
                        span_decompressed = span_decompressed.saturating_add(decoded);
                    }
                    out.push(RunHistogramDecode {
                        series_id: entry.entry.series_id,
                        labels: entry.entry.labels.clone(),
                        timestamps,
                        values,
                        created_unix_ns: seg_ref.created_unix_ns,
                        writer_epoch: seg_ref.writer_epoch,
                        writer_seq: seg_ref.writer_seq,
                        per_sample_priorities: concat_priority_column(&entry.per_sample_provenance),
                        value_kind: entry.entry.value_kind,
                    });
                }
                SegmentLevel::L1 { .. } => {
                    // One unit per (series, run): each run keeps its own
                    // provenance so cross-input duplicate samples resolve under
                    // the same total order as the pre-compaction L0s.
                    for (run_index, run) in entry.runs.iter().enumerate() {
                        let plan =
                            cursor
                                .next(&entry.entry.series_id, run_index)
                                .ok_or_else(|| {
                                    corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds)
                                })?;
                        let mut timestamps = Vec::new();
                        let mut values = Vec::new();
                        let decoded = self.decode_histogram_run(
                            key,
                            &entry.entry.series_id,
                            run,
                            plan,
                            regions,
                            &mut timestamps,
                            &mut values,
                            accounting,
                        )?;
                        span_decompressed = span_decompressed.saturating_add(decoded);
                        out.push(RunHistogramDecode {
                            series_id: entry.entry.series_id,
                            labels: entry.entry.labels.clone(),
                            timestamps,
                            values,
                            created_unix_ns: run.created_unix_ns,
                            writer_epoch: run.writer_epoch,
                            writer_seq: run.writer_seq,
                            per_sample_priorities: run_priority_column(
                                &entry.per_sample_provenance,
                                run_index,
                            ),
                            value_kind: entry.entry.value_kind,
                        });
                    }
                }
            }
        }
        // This decode pass's own decompressed-byte output, scoped to the span.
        span.record("decompressed_bytes", span_decompressed);
        Ok(out)
    }

    /// Opens the segment once and decodes both its matched scalar and matched
    /// histogram series in a single pass. The scalar-only
    /// [`fetch_runs`](Self::fetch_runs) and histogram-only
    /// [`fetch_histogram_runs`](Self::fetch_histogram_runs) each re-run
    /// `open_segment` (a footer GET) and `decode_selected` (catalog decode)
    /// from scratch; a PromQL/SQL prefetch needs both kinds off every segment,
    /// so calling the two in sequence opened and decoded each segment twice.
    /// This shares the one `open_segment` + `decode_selected`, then fetches
    /// and decodes the scalar and histogram pages together, returning
    /// byte-for-byte the same units the two separate calls did.
    async fn fetch_runs_and_histograms(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        delta: DeltaSeries,
        count_stats: bool,
        accounting: &PhaseAccounting,
    ) -> Result<(Vec<RunDecode>, FetchStats, Vec<RunHistogramDecode>), FetchError> {
        let mut scalar_runs = Vec::new();
        let mut histogram_runs = Vec::new();
        let stats = self
            .fetch_decoded(
                tenant_hash,
                seg_ref,
                matchers,
                PageKinds::Both,
                delta,
                count_stats,
                accounting,
                |scalar, histogram| {
                    scalar_runs.extend(scalar);
                    histogram_runs.extend(histogram);
                    Ok::<(), FetchError>(())
                },
            )
            .await?;
        Ok((scalar_runs, stats, histogram_runs))
    }
    /// Returns the series (labels only, no samples) in this segment matching
    /// `matchers`. Used by the labels/label-values/series HTTP endpoints,
    /// which never need page data. Returns the folded per-series
    /// [`SeriesEntry`] view (labels + identity); an L1 part's multi-run
    /// series fold to the same per-series shape.
    pub async fn fetch_series(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
    ) -> Result<Vec<SeriesEntry>, FetchError> {
        self.fetch_series_accounted(tenant_hash, seg_ref, matchers, &QueryAccounting::new())
            .await
    }

    /// Accounted counterpart of [`fetch_series`](Self::fetch_series): same
    /// behavior, plus every store GET and matched series is recorded against
    /// `accounting` (ADR-0044). `engine.rs` calls this; `fetch_series` stays
    /// the unaccounted entry point so `ravel-sql`'s direct calls need no
    /// signature change.
    pub async fn fetch_series_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &QueryAccounting,
    ) -> Result<Vec<SeriesEntry>, FetchError> {
        let phase = PhaseAccounting::pooled_over(accounting);

        self.fetch_series_phase_accounted(tenant_hash, seg_ref, matchers, &phase)
            .await
    }

    /// Phase-split counterpart of
    /// [`fetch_series_accounted`](Self::fetch_series_accounted) (issue #796):
    /// same behavior, but every GET is recorded against the phase that
    /// issued it (plan for [`open_segment`](Self::open_segment), probe for
    /// [`decode_selected`](Self::decode_selected)) rather than pooled onto
    /// one handle. `fetch_series_accounted` is a thin wrapper over this that
    /// runs it against a [`PhaseAccounting::pooled_over`] its single
    /// `QueryAccounting` handle, so every GET records straight onto that one
    /// handle (live, as it is issued) and its callers (`ravel-sql`'s direct
    /// calls included) see unchanged pooled numbers.
    pub(crate) async fn fetch_series_phase_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &PhaseAccounting,
    ) -> Result<Vec<SeriesEntry>, FetchError> {
        let (loc, total_size, suffix_etag, mut regions) = self
            .open_segment(tenant_hash, seg_ref, accounting.plan())
            .await?;
        let selected = self
            .decode_selected(
                seg_ref,
                tenant_hash,
                &loc,
                total_size,
                &suffix_etag,
                &mut regions,
                matchers,
                accounting.probe(),
                accounting.dictionary_probe(),
            )
            .await?;
        // The reservation is held until the conversion below finishes; the
        // returned `Vec<SeriesEntry>` has no slot to carry it further.
        let (entries, _reservation) = selected.into_parts();
        Ok(entries.into_iter().map(|e| e.entry).collect())
    }

    /// A series listing's read of one object. The catalog's sections are
    /// fetched in the one GET [`decode_selected`](Self::decode_selected) would
    /// issue, under the probe phase, and SERIES_IDS is decoded from them
    /// first. When `all_seen` holds for the object's ids, the rest of the
    /// catalog is not decoded and the object adds nothing to the listing: the
    /// skip saves decode CPU, not requests or bytes. Otherwise the catalog is
    /// decoded as
    /// [`fetch_series_phase_accounted`](Self::fetch_series_phase_accounted)
    /// decodes it, except that the per-sample provenance extension is skipped
    /// ([`CatalogUse::Listing`]): a listing reads ids and labels, so the
    /// provenance is neither decoded nor charged to the memory budget.
    pub(crate) async fn list_series_phase_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &PhaseAccounting,
        all_seen: &(dyn Fn(&[SeriesId]) -> bool + Sync),
    ) -> Result<ListedObject, FetchError> {
        let (loc, total_size, suffix_etag, mut regions) = self
            .open_segment(tenant_hash, seg_ref, accounting.plan())
            .await?;
        let key = seg_ref.data_object_key.as_str();
        let (si_off, si_len) = section_range(&loc.footer, SECTION_SERIES_IDS).ok_or_else(|| {
            corrupt(
                key,
                ravel_segment::SegmentError::MissingSection("SERIES_IDS"),
            )
        })?;
        // The same single GET `decode_selected` would issue, so a decoded
        // object costs no more requests than `fetch_series_phase_accounted`
        // and the decode below finds every range it needs already held.
        self.ensure_ranges(
            seg_ref,
            tenant_hash,
            &suffix_etag,
            &self.catalog_ranges(&loc.footer, total_size, matchers),
            1,
            &mut regions,
            accounting.probe(),
        )
        .in_get_phase(QueryPhase::Probe.into())
        .await?;
        let stored = regions
            .slice(si_off, si_len)
            .ok_or_else(|| corrupt(key, ravel_segment::SegmentError::SectionOutOfBounds))?;
        let ids = ravel_segment::decode_series_ids(&loc.footer, &stored, self.limits)
            .map_err(|source| corrupt(key, source))?;
        if all_seen(&ids) {
            return Ok(ListedObject::AllSeen);
        }
        let selected = self
            .decode_catalog(
                seg_ref,
                tenant_hash,
                &loc,
                total_size,
                &suffix_etag,
                &mut regions,
                matchers,
                accounting.probe(),
                accounting.dictionary_probe(),
                CatalogUse::Listing,
            )
            .await?;
        let (entries, _reservation) = selected.into_parts();
        Ok(ListedObject::Decoded {
            ids,
            entries: entries.into_iter().map(|e| e.entry).collect(),
        })
    }

    /// Fetches and decodes the scalar samples of every series in this segment
    /// matching `matchers`. Histogram-kind series carry no scalar samples and
    /// are skipped: the scalar query path (PromQL/SQL) does not consume them.
    /// For an L1 part this emits one [`FetchedSeries`] per (series, run) with
    /// the run's provenance; for an L0 segment one per series with the
    /// segment's provenance (see [`fetch_runs`](Self::fetch_runs)).
    pub async fn fetch(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
    ) -> Result<Vec<FetchedSeries>, FetchError> {
        self.fetch_accounted(tenant_hash, seg_ref, matchers, &QueryAccounting::new())
            .await
    }

    /// Accounted counterpart of [`fetch`](Self::fetch); see
    /// [`fetch_series_accounted`](Self::fetch_series_accounted) for why both
    /// forms exist.
    pub async fn fetch_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &QueryAccounting,
    ) -> Result<Vec<FetchedSeries>, FetchError> {
        let phase = PhaseAccounting::pooled_over(accounting);
        let result = self
            .fetch_runs(
                tenant_hash,
                seg_ref,
                matchers,
                DeltaSeries::Refuse,
                false,
                &phase,
            )
            .await;
        let (runs, _stats) = result?;
        Ok(runs.into_iter().map(RunDecode::into_aos).collect())
    }

    /// SoA counterpart to `fetch`: decodes the same selected scalar series but returns timestamps
    /// and values as separate vecs per emitted unit, plus page-kind stats.
    /// Same per-level emission shape and provenance as `fetch`
    /// (see [`fetch_runs`](Self::fetch_runs)). Reuses one decompression
    /// scratch buffer across every run in the segment.
    pub async fn fetch_soa(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<FetchedSeriesSoa>, FetchStats), FetchError> {
        self.fetch_soa_accounted(tenant_hash, seg_ref, matchers, &QueryAccounting::new())
            .await
    }

    /// Accounted counterpart of [`fetch_soa`](Self::fetch_soa); see
    /// [`fetch_series_accounted`](Self::fetch_series_accounted) for why both
    /// forms exist.
    pub async fn fetch_soa_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &QueryAccounting,
    ) -> Result<(Vec<FetchedSeriesSoa>, FetchStats), FetchError> {
        let phase = PhaseAccounting::pooled_over(accounting);
        let result = self
            .fetch_runs(
                tenant_hash,
                seg_ref,
                matchers,
                DeltaSeries::Refuse,
                true,
                &phase,
            )
            .await;
        let (runs, stats) = result?;
        Ok((runs.into_iter().map(RunDecode::into_soa).collect(), stats))
    }

    /// Phase-split counterpart of [`fetch_soa_accounted`](Self::fetch_soa_accounted)
    /// (issue #1367): the scalar-only sibling of
    /// [`fetch_soa_and_histograms_phase_accounted`](Self::fetch_soa_and_histograms_phase_accounted),
    /// for a caller with no use for histogram series that would otherwise pay
    /// their decode for nothing. Refuses a delta series; the caller that can
    /// say which samples are delta uses
    /// [`fetch_soa_with_delta_phase_accounted`](Self::fetch_soa_with_delta_phase_accounted).
    pub async fn fetch_soa_phase_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &PhaseAccounting,
    ) -> Result<(Vec<FetchedSeriesSoa>, FetchStats), FetchError> {
        self.fetch_soa_runs(
            tenant_hash,
            seg_ref,
            matchers,
            DeltaSeries::Refuse,
            accounting,
        )
        .await
    }

    /// [`fetch_soa_phase_accounted`](Self::fetch_soa_phase_accounted) with
    /// matched delta scalar series returned instead of refused: the fetch
    /// under the SQL `samples` table, whose `temporality` column names each
    /// row's kind (ADR-5698 decision 9).
    ///
    /// Each returned series holds samples of one temporality, the one of its
    /// [`value_kind`](FetchedSeriesSoa::value_kind), and a series stored under
    /// both comes back as two entries with one `series_id`. The caller must
    /// keep the tag beside the samples and merge per temporality. A delta
    /// histogram series is skipped and counted on
    /// [`FetchStats::histogram_series_skipped`], as a cumulative one is.
    pub async fn fetch_soa_with_delta_phase_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &PhaseAccounting,
    ) -> Result<(Vec<FetchedSeriesSoa>, FetchStats), FetchError> {
        self.fetch_soa_runs(
            tenant_hash,
            seg_ref,
            matchers,
            DeltaSeries::Return,
            accounting,
        )
        .await
    }

    async fn fetch_soa_runs(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        delta: DeltaSeries,
        accounting: &PhaseAccounting,
    ) -> Result<(Vec<FetchedSeriesSoa>, FetchStats), FetchError> {
        let (runs, stats) = self
            .fetch_runs(tenant_hash, seg_ref, matchers, delta, true, accounting)
            .await?;
        Ok((runs.into_iter().map(RunDecode::into_soa).collect(), stats))
    }

    /// Histogram counterpart to [`fetch_soa`](Self::fetch_soa): fetches
    /// and decodes the native-histogram samples of every histogram-kind series
    /// in this segment matching `matchers`, as SoA
    /// [`FetchedHistogramSeries`]. Scalar-kind series carry no histogram
    /// samples and are skipped (the mirror image of `fetch_soa` skipping
    /// histogram-kind series). Same per-level emission shape and provenance as
    /// `fetch_soa` (see [`fetch_histogram_runs`](Self::fetch_histogram_runs)).
    pub async fn fetch_histograms(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
    ) -> Result<Vec<FetchedHistogramSeries>, FetchError> {
        self.fetch_histograms_accounted(tenant_hash, seg_ref, matchers, &QueryAccounting::new())
            .await
    }

    /// Accounted counterpart of [`fetch_histograms`](Self::fetch_histograms);
    /// see [`fetch_series_accounted`](Self::fetch_series_accounted) for why
    /// both forms exist.
    pub async fn fetch_histograms_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &QueryAccounting,
    ) -> Result<Vec<FetchedHistogramSeries>, FetchError> {
        let phase = PhaseAccounting::pooled_over(accounting);
        let result = self
            .fetch_histogram_runs(tenant_hash, seg_ref, matchers, &phase)
            .await;
        let runs = result?;
        Ok(runs
            .into_iter()
            .map(RunHistogramDecode::into_fetched)
            .collect())
    }

    /// Single-open counterpart to calling [`fetch_soa`](Self::fetch_soa) and
    /// [`fetch_histograms`](Self::fetch_histograms) back to back on the same
    /// segment: opens the segment once, decodes its catalog
    /// once, and returns both the scalar SoA series (with page-kind stats) and
    /// the native-histogram series. The scalar and histogram results are
    /// identical to the two separate calls; only the segment open and catalog
    /// decode are shared instead of paid twice.
    pub async fn fetch_soa_and_histograms(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
    ) -> Result<
        (
            Vec<FetchedSeriesSoa>,
            FetchStats,
            Vec<FetchedHistogramSeries>,
        ),
        FetchError,
    > {
        self.fetch_soa_and_histograms_accounted(
            tenant_hash,
            seg_ref,
            matchers,
            &QueryAccounting::new(),
        )
        .await
    }

    /// Accounted counterpart of
    /// [`fetch_soa_and_histograms`](Self::fetch_soa_and_histograms); see
    /// [`fetch_series_accounted`](Self::fetch_series_accounted) for why both
    /// forms exist.
    pub async fn fetch_soa_and_histograms_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        accounting: &QueryAccounting,
    ) -> Result<
        (
            Vec<FetchedSeriesSoa>,
            FetchStats,
            Vec<FetchedHistogramSeries>,
        ),
        FetchError,
    > {
        let phase = PhaseAccounting::pooled_over(accounting);

        self.fetch_soa_and_histograms_phase_accounted(
            tenant_hash,
            seg_ref,
            matchers,
            DeltaSeries::Refuse,
            &phase,
        )
        .await
    }

    /// Phase-split counterpart of
    /// [`fetch_soa_and_histograms_accounted`](Self::fetch_soa_and_histograms_accounted)
    /// (issue #796); see [`fetch_series_phase_accounted`](Self::fetch_series_phase_accounted)
    /// for why both forms exist. `engine.rs` calls its streaming form,
    /// [`fetch_soa_and_histograms_into`](Self::fetch_soa_and_histograms_into),
    /// with a real, persistent `PhaseAccounting` for end-to-end phase
    /// visibility; `fetch_soa_and_histograms_accounted` is a thin wrapper over
    /// this that
    /// runs it against a [`PhaseAccounting::pooled_over`] its single
    /// `QueryAccounting` handle, so every GET records straight onto that one
    /// handle (live, as it is issued) and its callers (`ravel-sql`'s direct
    /// calls included) see unchanged pooled numbers.
    ///
    /// Crate-internal, as is the streaming form, because both take the
    /// caller's [`DeltaSeries`]. The public sample fetches refuse delta series,
    /// except [`fetch_soa_with_delta_phase_accounted`](Self::fetch_soa_with_delta_phase_accounted).
    pub(crate) async fn fetch_soa_and_histograms_phase_accounted(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        delta: DeltaSeries,
        accounting: &PhaseAccounting,
    ) -> Result<
        (
            Vec<FetchedSeriesSoa>,
            FetchStats,
            Vec<FetchedHistogramSeries>,
        ),
        FetchError,
    > {
        let (runs, stats, hist_runs) = self
            .fetch_runs_and_histograms(tenant_hash, seg_ref, matchers, delta, true, accounting)
            .await?;
        Ok((
            runs.into_iter().map(RunDecode::into_soa).collect(),
            stats,
            hist_runs
                .into_iter()
                .map(RunHistogramDecode::into_fetched)
                .collect(),
        ))
    }

    /// Streaming form of
    /// [`fetch_soa_and_histograms_phase_accounted`](Self::fetch_soa_and_histograms_phase_accounted):
    /// hands each page batch's decoded scalar and histogram series to `sink`
    /// as soon as the batch decodes, before the next batch reserves its fetch
    /// memory, in catalog order. An L0 segment is one batch; an L1 part is
    /// one call per batch of whole series (ADR-3694, whole-series batch
    /// amendment). The concatenation of every call's series is what the
    /// collecting form returns. An error from `sink` stops the fetch before
    /// the next batch's GET.
    pub(crate) async fn fetch_soa_and_histograms_into<E, S>(
        &self,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        delta: DeltaSeries,
        accounting: &PhaseAccounting,
        mut sink: S,
    ) -> Result<FetchStats, E>
    where
        E: From<FetchError>,
        S: FnMut(Vec<FetchedSeriesSoa>, Vec<FetchedHistogramSeries>) -> Result<(), E>,
    {
        self.fetch_decoded(
            tenant_hash,
            seg_ref,
            matchers,
            PageKinds::Both,
            delta,
            true,
            accounting,
            |runs, hist_runs| {
                sink(
                    runs.into_iter().map(RunDecode::into_soa).collect(),
                    hist_runs
                        .into_iter()
                        .map(RunHistogramDecode::into_fetched)
                        .collect(),
                )
            },
        )
        .await
    }
}

/// The per-sample priority column for one L1 run (one emission unit per run):
/// `Some` when the catalog carried the optional provenance columns for that
/// run, `None` (the common shape) when the run keeps its run-wide provenance.
/// `provenance` is `SeriesEntryV4::per_sample_provenance`, empty when the object
/// has no columns at all.
fn run_priority_column(
    provenance: &[Option<Vec<SampleProvenance>>],
    run_index: usize,
) -> Option<Vec<SamplePriority>> {
    provenance.get(run_index).cloned().flatten()
}

/// The per-sample priority column for an L0 emission unit (one series, runs
/// concatenated). `None` when the object carries no columns (every real L0
/// object) or when the runs disagree on whether they carry them, which cannot
/// be expressed as a single column; `Some` concatenates the runs' columns in
/// run order when every run carries one. No production writer emits L0
/// provenance, so this is defensive rather than a live path.
fn concat_priority_column(
    provenance: &[Option<Vec<SampleProvenance>>],
) -> Option<Vec<SamplePriority>> {
    if provenance.is_empty() || provenance.iter().any(|p| p.is_none()) {
        return None;
    }
    let mut out = Vec::new();
    for col in provenance.iter().flatten() {
        out.extend_from_slice(col);
    }
    Some(out)
}

/// One decoded, provenance-resolved emission unit, convertible to either the
/// AoS or SoA fetched shape. For L0 this is one series (runs concatenated);
/// for L1 this is one (series, run).
struct RunDecode {
    series_id: SeriesId,
    labels: LabelSet,
    timestamps: Vec<i64>,
    values: Vec<f64>,
    created_unix_ns: i64,
    writer_epoch: u64,
    writer_seq: u64,
    /// The run's per-sample dedup provenance (ADR-0092 decision 1), parallel to
    /// `timestamps`/`values`, or `None` when the run keeps its run-wide
    /// provenance (every object an L0 flush or a v6 verbatim compaction
    /// produces). Populated from the catalog's optional provenance columns; the
    /// producer that writes them is issue #315.
    per_sample_priorities: Option<Vec<SamplePriority>>,
    value_kind: ValueKind,
}

impl RunDecode {
    // `per_sample_priorities` carries the run's optional provenance column
    // straight through to the fetched shape: `None` is the level-keyed emission
    // contract above (an emission unit whose samples share one run-wide
    // provenance), `Some` a run-merged run whose samples each keep their own key
    // (ADR-0092 decision 1).
    fn into_soa(self) -> FetchedSeriesSoa {
        FetchedSeriesSoa {
            series_id: self.series_id,
            labels: self.labels,
            timestamps: self.timestamps,
            values: self.values,
            created_unix_ns: self.created_unix_ns,
            writer_epoch: self.writer_epoch,
            writer_seq: self.writer_seq,
            per_sample_priorities: self.per_sample_priorities,
            value_kind: self.value_kind,
        }
    }

    fn into_aos(self) -> FetchedSeries {
        let samples = self
            .timestamps
            .into_iter()
            .zip(self.values)
            .map(|(ts_ns, value)| Sample { ts_ns, value })
            .collect();
        FetchedSeries {
            series_id: self.series_id,
            labels: self.labels,
            samples,
            created_unix_ns: self.created_unix_ns,
            writer_epoch: self.writer_epoch,
            writer_seq: self.writer_seq,
            per_sample_priorities: self.per_sample_priorities,
            value_kind: self.value_kind,
        }
    }
}

/// Histogram counterpart to [`RunDecode`]: one decoded,
/// provenance-resolved histogram emission unit. For L0 this is one series
/// (runs concatenated); for L1 this is one (series, run).
struct RunHistogramDecode {
    series_id: SeriesId,
    labels: LabelSet,
    timestamps: Vec<i64>,
    values: Vec<HistogramValue>,
    created_unix_ns: i64,
    writer_epoch: u64,
    writer_seq: u64,
    /// The run's per-sample dedup provenance (ADR-0092 decision 1), parallel to
    /// `timestamps`/`values`, or `None` for a run-wide-provenance run; see
    /// [`RunDecode::per_sample_priorities`].
    per_sample_priorities: Option<Vec<SamplePriority>>,
    value_kind: ValueKind,
}

impl RunHistogramDecode {
    fn into_fetched(self) -> FetchedHistogramSeries {
        FetchedHistogramSeries {
            series_id: self.series_id,
            labels: self.labels,
            timestamps: self.timestamps,
            values: self.values,
            created_unix_ns: self.created_unix_ns,
            writer_epoch: self.writer_epoch,
            writer_seq: self.writer_seq,
            per_sample_priorities: self.per_sample_priorities,
            value_kind: self.value_kind,
        }
    }
}

/// Verifies an opened footer against the commit or compaction record `seg_ref`
/// was rebuilt from (ADR-0010 section 7): the writer identity for an L0
/// object, [`verify_l1_identity`] for an L1 part.
pub(crate) fn verify_segment_identity(
    footer: &Footer,
    tenant_hash: TenantHash,
    seg_ref: &SegmentRef,
) -> Result<(), ravel_segment::SegmentError> {
    match &seg_ref.level {
        SegmentLevel::L0 => check_identity(footer, &expected_identity(tenant_hash, seg_ref)),
        SegmentLevel::L1 {
            input_set_hash,
            part_index,
        } => verify_l1_identity(footer, tenant_hash, seg_ref, input_set_hash, *part_index),
    }
}

/// Verify an L1 part's v5 footer against the compaction record's identity
/// fields the [`SegmentRef`] carries (readers verify
/// tenant/shard/ingest_hour/input_set_hash/part_index against the record,
/// the L1 analog of ADR-0010 §7). A part has no writer
/// identity, so these five fields plus `level == 1` are the identity.
/// The format version is not checked here: `open_from_suffix` has already
/// refused one outside the reader window.
fn verify_l1_identity(
    footer: &Footer,
    tenant_hash: TenantHash,
    seg_ref: &SegmentRef,
    input_set_hash: &[u8; 32],
    part_index: u32,
) -> Result<(), ravel_segment::SegmentError> {
    if footer.tenant_hash.as_slice() != tenant_hash.0.as_slice() {
        return Err(ravel_segment::SegmentError::IdentityMismatch("tenant_hash"));
    }
    if footer.shard != seg_ref.shard {
        return Err(ravel_segment::SegmentError::IdentityMismatch("shard"));
    }
    if footer.ingest_hour_bucket != seg_ref.ingest_hour_bucket {
        return Err(ravel_segment::SegmentError::IdentityMismatch(
            "ingest_hour_bucket",
        ));
    }
    if footer.input_set_hash.as_slice() != input_set_hash.as_slice() {
        return Err(ravel_segment::SegmentError::IdentityMismatch(
            "input_set_hash",
        ));
    }
    if footer.part_index != part_index {
        return Err(ravel_segment::SegmentError::IdentityMismatch("part_index"));
    }
    if footer.level != 1 {
        return Err(ravel_segment::SegmentError::IdentityMismatch("level"));
    }
    Ok(())
}

/// What a sample fetch does when its matchers select a series stored under a
/// delta kind (ADR-5698). Every fetch names its choice; the public ones refuse,
/// except [`SegmentFetcher::fetch_soa_with_delta_phase_accounted`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeltaSeries {
    /// Fail with [`FetchError::UnsupportedValueKind`].
    Refuse,
    /// Return its runs, tagged with their
    /// [`value_kind`](FetchedSeriesSoa::value_kind). The caller merges per
    /// temporality and keeps delta samples out of cumulative arithmetic.
    Return,
}

/// Which value kinds' pages a sample fetch decodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageKinds {
    Scalar,
    Histogram,
    Both,
}

impl PageKinds {
    /// Storage shape only; [`DeltaSeries`] decides what happens to a delta
    /// kind.
    fn wants(self, kind: ValueKind) -> bool {
        match self {
            PageKinds::Scalar => !kind.is_histogram(),
            PageKinds::Histogram => kind.is_histogram(),
            PageKinds::Both => true,
        }
    }
}

/// Refuses the first matched series whose kind is a delta kind, for a caller
/// that reads every sample as cumulative and would answer wrongly from a delta
/// one.
fn refuse_delta_series(key: &str, matched: &[SeriesEntryV4]) -> Result<(), FetchError> {
    for entry in matched {
        let kind = entry.entry.value_kind;
        match kind {
            ValueKind::Scalar | ValueKind::Histogram => {}
            ValueKind::DeltaScalar | ValueKind::DeltaHistogram => {
                return Err(FetchError::UnsupportedValueKind {
                    key: key.to_string(),
                    series_id: entry.entry.series_id,
                    kind,
                });
            }
        }
    }
    Ok(())
}

/// One page batch of a sample fetch: index ranges into the scalar and
/// histogram series lists and into their plans (one plan entry per run).
#[derive(Debug, Clone, PartialEq, Eq)]
struct PageBatch {
    scalar: std::ops::Range<usize>,
    scalar_plans: std::ops::Range<usize>,
    histogram: std::ops::Range<usize>,
    histogram_plans: std::ops::Range<usize>,
}

/// The coalesced footprint of one batch's ranges in one page section (TS,
/// VAL or HIST).
///
/// A well-formed segment gives each section's ranges in ascending offset
/// order: page offsets are running totals in run order (docs/segment-format.md,
/// "Page locations reconstruct per run"), and [`page_batches`] adds them in
/// catalog order, run by run. A range whose start is at or above every earlier
/// range's start extends the run it bridges to when it starts within `gap` of
/// the tail and opens a new run otherwise, so ascending ranges are counted
/// exactly as [`coalesce_ranges`] counts them, bridged gaps included.
///
/// A range that starts below the largest start seen so far, which only a
/// malformed catalog produces, is counted as its length plus two gaps:
/// inserted into a sorted set, a range adds at most its own length plus one
/// bridged gap on each side. That is an upper bound, which can over-count and
/// never undercounts, the safe direction for the reservation [`page_batches`]
/// bounds by these bytes.
#[derive(Debug, Clone, Copy, Default)]
struct SectionSpan {
    /// Smallest start of any range so far, `None` while the batch holds none.
    first: Option<u64>,
    /// Largest start of any range so far.
    last_start: u64,
    /// Largest end of any range so far.
    tail: u64,
    /// Coalesced bytes so far.
    bytes: u64,
}

impl SectionSpan {
    fn add(&mut self, (start, end): (u64, u64), gap: u64) {
        let end = end.max(start);
        let len = end - start;
        let added = match self.first {
            Some(_) if start < self.last_start => len.saturating_add(gap.saturating_mul(2)),
            Some(_) if start <= self.tail.saturating_add(gap) => end.saturating_sub(self.tail),
            _ => len,
        };
        self.bytes = self.bytes.saturating_add(added);
        self.first = Some(self.first.map_or(start, |first| first.min(start)));
        self.last_start = self.last_start.max(start);
        self.tail = self.tail.max(end);
    }
}

/// The bytes the coalesced runs over a batch's ranges cover: each section's
/// own coalesced bytes, plus the gap [`coalesce_ranges`] bridges where one
/// section's last run ends within `gap` of the next section's lowest range
/// start (the page sections are disjoint and laid out one after another).
fn coalesced_batch_bytes(sections: &[SectionSpan; 3], gap: u64) -> u64 {
    let mut present: Vec<(u64, &SectionSpan)> = sections
        .iter()
        .filter_map(|s| s.first.map(|first| (first, s)))
        .collect();
    present.sort_by_key(|(first, _)| *first);
    let own = present
        .iter()
        .map(|(_, s)| s.bytes)
        .fold(0u64, u64::saturating_add);
    let bridged = present
        .windows(2)
        .filter_map(|pair| {
            let (_, before) = pair[0];
            let (next_first, _) = pair[1];
            (next_first <= before.tail.saturating_add(gap))
                .then(|| next_first.saturating_sub(before.tail))
        })
        .fold(0u64, u64::saturating_add);
    own.saturating_add(bridged)
}

/// The bytes decoding `entry`'s runs materializes before the sample fold
/// takes them: per sample its timestamp and value, and, for a run that
/// carries a per-sample provenance column, its [`SamplePriority`]; per
/// emitted unit (one per series on L0, one per run on L1) the unit itself
/// and its copy of the series' labels. A histogram sample is charged its
/// timestamp and inline [`HistogramValue`] twice, since a run's decode builds
/// its samples once before splitting them into the unit's columns. The span
/// and bucket vectors a histogram value points to are not counted here: they
/// depend on the series' fetched pages, and [`decode_groups`] adds their bound
/// before the decode.
fn decoded_units_len(entry: &SeriesEntryV4, level_is_l0: bool) -> u64 {
    let histogram = entry.entry.value_kind.is_histogram();
    let (sample_bytes, unit_bytes) = if histogram {
        (
            std::mem::size_of::<i64>()
                + 2 * std::mem::size_of::<HistogramValue>()
                + std::mem::size_of::<i64>(),
            std::mem::size_of::<RunHistogramDecode>(),
        )
    } else {
        (
            std::mem::size_of::<i64>() + std::mem::size_of::<f64>(),
            std::mem::size_of::<RunDecode>(),
        )
    };
    let labels = entry.entry.labels.iter().fold(0u64, |acc, label| {
        acc.saturating_add(std::mem::size_of::<ravel_types::Label>() as u64)
            .saturating_add(label.name.len() as u64)
            .saturating_add(label.value.len() as u64)
    });
    let units = if level_is_l0 {
        1
    } else {
        entry.runs.len() as u64
    };
    let per_unit = (unit_bytes as u64).saturating_add(labels);
    let samples = entry.runs.iter().enumerate().fold(0u64, |acc, (i, run)| {
        let with_priority = entry
            .per_sample_provenance
            .get(i)
            .is_some_and(Option::is_some);
        let per_sample = sample_bytes
            + if with_priority {
                std::mem::size_of::<SamplePriority>()
            } else {
                0
            };
        acc.saturating_add(u64::from(run.sample_count).saturating_mul(per_sample as u64))
    });
    units.saturating_mul(per_unit).saturating_add(samples)
}

/// One reservation of a fetched page batch's decode: the batch's scalar
/// series when `with_scalar`, and a run of its histogram series, as index
/// ranges into the batch's histogram series and their plans.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DecodeGroup {
    with_scalar: bool,
    histogram: std::ops::Range<usize>,
    histogram_plans: std::ops::Range<usize>,
    /// Bytes the group's decode reserves before it runs.
    charge: u64,
}

/// Splits a fetched page batch's decode into consecutive groups, each charged
/// before it decodes and released once the sink has taken its units.
///
/// `scalar_len` is the batch's scalar series' [`decoded_units_len`], carried
/// by the first group. A histogram series adds its [`decoded_units_len`] and,
/// per run, the [`hist_page_heap_bound`] of its HIST page's payload: the
/// span, bucket and custom-bound vectors its values hold once decoded. A group
/// also charges the largest decompression buffer any of its runs allocates,
/// the run's TS or HIST payload: a run's decode holds one of the two at a
/// time, and runs decode one after another. Payload lengths are read from the
/// fetched pages' headers ([`page_payload_len`]) and capped at the reader's
/// page limit, past which the decode refuses a page before allocating.
///
/// A group is cut before a histogram series that would take its charge past
/// `batch_bytes`, and a series over `batch_bytes` on its own is a group
/// alone, so an L0 batch, at `u64::MAX`, is one group.
#[allow(clippy::too_many_arguments)]
fn decode_groups(
    scalar_len: u64,
    has_scalar: bool,
    histogram: &[&SeriesEntryV4],
    histogram_plans: &[ravel_segment::PlannedRunRange],
    regions: &FetchedRegions,
    level_is_l0: bool,
    limits: ReaderLimits,
    batch_bytes: u64,
) -> Result<Vec<DecodeGroup>, ravel_segment::SegmentError> {
    use ravel_segment::SegmentError;
    let payload_len = |(offset, len): (u64, u64)| {
        let page = regions
            .slice(offset, len)
            .ok_or(SegmentError::SectionOutOfBounds)?;
        Ok::<u64, SegmentError>(page_payload_len(&page)?.min(limits.max_page_uncompressed_bytes))
    };
    let mut groups = Vec::new();
    let mut current = DecodeGroup {
        with_scalar: has_scalar,
        histogram: 0..0,
        histogram_plans: 0..0,
        charge: scalar_len,
    };
    let (mut held, mut buffer) = (scalar_len, 0u64);
    let mut plan = 0usize;
    for (i, entry) in histogram.iter().enumerate() {
        let end = plan
            .checked_add(entry.runs.len())
            .ok_or(SegmentError::SectionOutOfBounds)?;
        let plans = histogram_plans
            .get(plan..end)
            .ok_or(SegmentError::SectionOutOfBounds)?;
        let mut series_held = decoded_units_len(entry, level_is_l0);
        let mut series_buffer = 0u64;
        for (run, p) in entry.runs.iter().zip(plans) {
            let hist = payload_len(p.hist_range)?;
            series_held = series_held.saturating_add(hist_page_heap_bound(hist, run.sample_count));
            series_buffer = series_buffer.max(payload_len(p.ts_range)?).max(hist);
        }
        let joined_held = held.saturating_add(series_held);
        let joined_buffer = buffer.max(series_buffer);
        let current_is_empty = !current.with_scalar && current.histogram.is_empty();
        if !current_is_empty && joined_held.saturating_add(joined_buffer) > batch_bytes {
            let next = DecodeGroup {
                with_scalar: false,
                histogram: i..i,
                histogram_plans: plan..plan,
                charge: 0,
            };
            groups.push(std::mem::replace(&mut current, next));
            (held, buffer) = (series_held, series_buffer);
        } else {
            (held, buffer) = (joined_held, joined_buffer);
        }
        current.histogram.end = i + 1;
        current.histogram_plans.end = end;
        current.charge = held.saturating_add(buffer);
        plan = end;
    }
    if plan != histogram_plans.len() {
        return Err(SegmentError::SectionOutOfBounds);
    }
    groups.push(current);
    Ok(groups)
}

/// Cuts `wanted` (catalog order) into consecutive batches of whole series
/// whose coalesced page bytes at `coalesce_gap`, bridged gaps included, are
/// at most `batch_bytes`, and whose `decoded_len` summed is at most
/// `batch_bytes` too; a series whose own coalesced bytes or decoded length
/// exceed `batch_bytes` is a batch of its own. `scalar_planned` and
/// `histogram_planned` are the `plan_ranges_v4` output for `wanted`'s scalar
/// and histogram series, one entry per run, in the same order.
///
/// Each batch is fetched into regions of its own, so no batch shares or
/// chains regions with another, and every section tail starts empty at each
/// batch: a batch's reservation is the coalesced runs of its own ranges
/// minus those the segment's open and catalog regions already hold, which is
/// what bounds it by the bytes counted here. Counting ranges those regions
/// already hold over-counts, the safe direction.
///
/// A planned list shorter or longer than the runs of its kind's series in
/// `wanted` is an inconsistency between the catalog entries and the planned
/// ranges, and fails with [`SegmentError::SectionOutOfBounds`](ravel_segment::SegmentError::SectionOutOfBounds)
/// rather than batching with fewer plans than runs or leaving plans unused.
fn page_batches(
    wanted: &[&SeriesEntryV4],
    scalar_planned: &[ravel_segment::PlannedRunRange],
    histogram_planned: &[ravel_segment::PlannedRunRange],
    batch_bytes: u64,
    coalesce_gap: u64,
    decoded_len: impl Fn(&SeriesEntryV4) -> u64,
) -> Result<Vec<PageBatch>, ravel_segment::SegmentError> {
    const TS: usize = 0;
    const VAL: usize = 1;
    const HIST: usize = 2;
    let range = |(offset, len): (u64, u64)| (offset, offset.saturating_add(len));
    let mut batches = Vec::new();
    let (mut scalar, mut scalar_plans, mut histogram, mut histogram_plans) =
        (0usize, 0usize, 0usize, 0usize);
    let mut current = PageBatch {
        scalar: 0..0,
        scalar_plans: 0..0,
        histogram: 0..0,
        histogram_plans: 0..0,
    };
    let mut sections = [SectionSpan::default(); 3];
    let mut decoded = 0u64;
    for entry in wanted {
        let histogram_kind = entry.entry.value_kind.is_histogram();
        let series_decoded = decoded_len(entry);
        let (plans, start) = if histogram_kind {
            (histogram_planned, histogram_plans)
        } else {
            (scalar_planned, scalar_plans)
        };
        let end = start
            .checked_add(entry.runs.len())
            .ok_or(ravel_segment::SegmentError::SectionOutOfBounds)?;
        let series_plans = plans
            .get(start..end)
            .ok_or(ravel_segment::SegmentError::SectionOutOfBounds)?;
        let with_series = |mut sections: [SectionSpan; 3]| {
            for p in series_plans {
                sections[TS].add(range(p.ts_range), coalesce_gap);
                if histogram_kind {
                    sections[HIST].add(range(p.hist_range), coalesce_gap);
                } else {
                    sections[VAL].add(range(p.val_range), coalesce_gap);
                }
            }
            sections
        };
        let joined = with_series(sections);
        let joined_decoded = decoded.saturating_add(series_decoded);
        let current_is_empty = current.scalar.is_empty() && current.histogram.is_empty();
        if !current_is_empty
            && (coalesced_batch_bytes(&joined, coalesce_gap) > batch_bytes
                || joined_decoded > batch_bytes)
        {
            batches.push(current);
            current = PageBatch {
                scalar: scalar..scalar,
                scalar_plans: scalar_plans..scalar_plans,
                histogram: histogram..histogram,
                histogram_plans: histogram_plans..histogram_plans,
            };
            sections = with_series([SectionSpan::default(); 3]);
            decoded = series_decoded;
        } else {
            sections = joined;
            decoded = joined_decoded;
        }
        if histogram_kind {
            histogram += 1;
            histogram_plans = end;
            current.histogram.end = histogram;
            current.histogram_plans.end = histogram_plans;
        } else {
            scalar += 1;
            scalar_plans = end;
            current.scalar.end = scalar;
            current.scalar_plans.end = scalar_plans;
        }
    }
    if scalar_plans != scalar_planned.len() || histogram_plans != histogram_planned.len() {
        return Err(ravel_segment::SegmentError::SectionOutOfBounds);
    }
    if !(current.scalar.is_empty() && current.histogram.is_empty()) {
        batches.push(current);
    }
    Ok(batches)
}

/// The page byte ranges of one batch's plans: TS and VAL for each scalar
/// run, TS and HIST for each histogram run.
fn page_ranges(
    scalar_plans: &[ravel_segment::PlannedRunRange],
    histogram_plans: &[ravel_segment::PlannedRunRange],
) -> Vec<(u64, u64)> {
    scalar_plans
        .iter()
        .flat_map(|p| {
            [
                (p.ts_range.0, p.ts_range.0 + p.ts_range.1),
                (p.val_range.0, p.val_range.0 + p.val_range.1),
            ]
        })
        .chain(histogram_plans.iter().flat_map(|p| {
            [
                (p.ts_range.0, p.ts_range.0 + p.ts_range.1),
                (p.hist_range.0, p.hist_range.0 + p.hist_range.1),
            ]
        }))
        .collect()
}

/// Sequential lookup of the planned byte ranges for one run of one series,
/// for a caller that walks `planned` in exactly the order
/// [`plan_ranges_v4`](ravel_segment::plan_ranges_v4) built it: the same
/// series slice, in the same order, each series' runs in run order
/// (`build_scalar_decodes` and `build_histogram_decodes` both do, over the
/// identical `scalar`/`histogram` slice `fetch_decoded` planned from). Each
/// call advances past the entry it matches, so resolving every run of an
/// N-entry plan costs O(N) total instead of the O(N^2) a fresh scan per run
/// costs. A call whose expected entry does not match (a caller order
/// mismatch, a skipped run) returns `None` rather than the wrong range,
/// the same miss a scan reports when `series_id`/`run_index` is absent.
struct RunPlanCursor<'a> {
    planned: &'a [ravel_segment::PlannedRunRange],
    pos: usize,
    /// Entries examined so far; compiled only for the step-count test.
    #[cfg(test)]
    steps: usize,
}

impl<'a> RunPlanCursor<'a> {
    fn new(planned: &'a [ravel_segment::PlannedRunRange]) -> Self {
        Self {
            planned,
            pos: 0,
            #[cfg(test)]
            steps: 0,
        }
    }

    fn next(
        &mut self,
        series_id: &SeriesId,
        run_index: usize,
    ) -> Option<&'a ravel_segment::PlannedRunRange> {
        let candidate = self.entry(self.pos)?;
        if &candidate.series_id == series_id && candidate.run_index == run_index {
            self.pos += 1;
            Some(candidate)
        } else {
            None
        }
    }

    /// The only path through which `next` may read a plan entry. Counts as
    /// one examined entry in test builds, so `steps` means "plan entries
    /// examined" by construction rather than by convention: a lookup that
    /// reads an entry without going through this accessor cannot increment
    /// it, and one that examines more entries than it needs cannot hide that
    /// from the counter.
    fn entry(&mut self, i: usize) -> Option<&'a ravel_segment::PlannedRunRange> {
        #[cfg(test)]
        {
            self.steps += 1;
        }
        self.planned.get(i)
    }
}

fn expected_identity(tenant_hash: TenantHash, seg_ref: &SegmentRef) -> ExpectedIdentity {
    ExpectedIdentity {
        tenant_hash: tenant_hash.0,
        shard: seg_ref.shard,
        writer_id: seg_ref.writer_id.to_string(),
        writer_epoch: seg_ref.writer_epoch,
        writer_seq: seg_ref.writer_seq,
    }
}

/// The SERIES_META branch's catalog decode. Returns the entries matching
/// `matchers` and how many label sets were built.
///
/// A selector of non-empty positive equalities is answered by dictionary
/// ordinal (issue #1076). Any other non-empty selector narrows by the
/// equalities it holds the same way and asks [`matches_series`] about the
/// label set of each series they leave, before the decode builds any
/// per-sample provenance (issue #5943). An empty selector matches every
/// series and decodes the whole catalog.
fn decode_series_meta_catalog(
    loc: &FooterLocation,
    dict: &[u8],
    ids: &[u8],
    meta: &[u8],
    matchers: &[LabelMatcher],
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<(Vec<SeriesEntryV4>, usize), ravel_segment::SegmentError> {
    if matchers.is_empty() {
        decode_catalog_v4_charged(&loc.footer, loc.version, dict, ids, meta, limits, charge).map(
            |entries| {
                let materialized = entries.len();
                (entries, materialized)
            },
        )
    } else if let Some(equals) = ordinal_equals(matchers) {
        decode_catalog_matching_v4_charged(
            &loc.footer,
            loc.version,
            dict,
            ids,
            meta,
            &equals,
            limits,
            charge,
        )
        .map(|matched| {
            let materialized = matched.len();
            (matched, materialized)
        })
    } else {
        decode_catalog_filtered_v4_charged(
            &loc.footer,
            loc.version,
            dict,
            ids,
            meta,
            &positive_equals(matchers),
            &|labels| matches_series(matchers, labels),
            limits,
            charge,
        )
    }
}

/// The sparse branch's chunked catalog decode: the pruned
/// [`decode_catalog_v5_chunked_matching`] when `matchers` holds a non-empty
/// positive equality, otherwise the unpruned [`decode_catalog_v5_chunked`].
/// The result is not filtered by the other matchers; the caller runs
/// `filter_matching`.
#[allow(clippy::too_many_arguments)]
fn decode_chunked_catalog(
    loc: &FooterLocation,
    dict: &[u8],
    ids: &[u8],
    idx: &[u8],
    chunks: &[u8],
    matchers: &[LabelMatcher],
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<Vec<SeriesEntryV4>, ravel_segment::SegmentError> {
    let equals = positive_equals(matchers);
    if equals.is_empty() {
        decode_catalog_v5_chunked_charged(
            &loc.footer,
            loc.version,
            dict,
            ids,
            idx,
            chunks,
            limits,
            charge,
        )
    } else {
        decode_catalog_v5_chunked_matching_charged(
            &loc.footer,
            loc.version,
            dict,
            ids,
            idx,
            chunks,
            &equals,
            limits,
            charge,
        )
    }
}

/// The whole-object branch's catalog decode, filtered to `matchers`. Returns
/// the matched entries and how many were materialized.
fn decode_whole_object_catalog(
    loc: &FooterLocation,
    object: &[u8],
    matchers: &[LabelMatcher],
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<(Vec<SeriesEntryV4>, usize), ravel_segment::SegmentError> {
    decode_catalog_v5_charged(&loc.footer, loc.version, object, limits, charge).map(|entries| {
        let materialized = entries.len();
        (filter_matching(entries, matchers), materialized)
    })
}

/// The store error a gate job that never ran reports: the runtime dropped it
/// at shutdown, or the gate was closed. Either is transient.
pub(crate) fn gate_not_run(err: CpuGateError) -> StoreError {
    StoreError::Transient(format!("read CPU gate: {err}"))
}

/// Runs a catalog decode `job` on `gate`. Inside a phase scope the job's own
/// run is that phase's compute time and the rest of the call (the permit
/// wait, the handoff to the blocking pool and the return, or only the call
/// overhead for an inline job) its wait time: four clock readings.
pub(crate) async fn run_gate_job<F, R>(
    gate: &ReadGate,
    site: ReadSite,
    size: JobSize,
    job: F,
) -> Result<R, CpuGateError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let Some(scope) = crate::timings::current_phase_scope() else {
        return gate.run(site, size, job).await;
    };
    let outer_started = scope.timings.phase_reading();
    let timings = std::sync::Arc::clone(&scope.timings);
    let ran = gate
        .run(site, size, move || {
            let started = timings.phase_reading();
            let out = job();
            (out, timings.phase_reading().saturating_sub(started))
        })
        .await;
    let outer = scope.timings.phase_reading().saturating_sub(outer_started);
    match ran {
        Ok((out, inner)) => {
            scope.timings.add_phase_compute(scope.phase, inner);
            scope
                .timings
                .add_phase_wait(scope.phase, outer.saturating_sub(inner));
            Ok(out)
        }
        Err(err) => {
            scope.timings.add_phase_wait(scope.phase, outer);
            Err(err)
        }
    }
}

/// Runs a catalog decode `job` in place, as a fetcher without a read gate
/// does. Inside a phase scope it is that phase's compute time (two clock
/// readings), with no wait.
pub(crate) fn run_decode_inline<R>(job: impl FnOnce() -> R) -> R {
    let scope = crate::timings::current_phase_scope();
    let _compute = scope.as_ref().map(|s| s.timings.phase_compute(s.phase));
    job()
}

/// A failed catalog decode job (ADR-1702 decision 2). A panic is the decode's
/// own failure, so it is the decode error a corrupt catalog reports, and it
/// fails the same way on every retry; a job that never ran is transient.
pub(crate) fn gate_failed(key: &str, err: CpuGateError) -> FetchError {
    match err {
        CpuGateError::Panicked => FetchError::Corrupt {
            key: key.to_string(),
            source: ravel_segment::SegmentError::Decompress(format!("read CPU gate: {err}")),
        },
        CpuGateError::Cancelled | CpuGateError::Closed => FetchError::Store {
            key: key.to_string(),
            source: gate_not_run(err),
        },
    }
}

pub(crate) fn corrupt(key: &str, source: ravel_segment::SegmentError) -> FetchError {
    FetchError::Corrupt {
        key: key.to_string(),
        source,
    }
}

/// The client-visible text for an object whose format version this build does
/// not read (ADR-2708 D5a). Carries the version only, never an object key or a
/// tenant value, so every query surface may show it verbatim.
pub fn unsupported_version_message(version: u32) -> String {
    format!(
        "stored object version {version} is outside this build's reader window; it needs migration"
    )
}

/// The client-visible text for a matched series whose value kind queries do not
/// evaluate. Carries the kind only: the object key and the series stay in the
/// server log.
pub fn unsupported_value_kind_message(kind: ValueKind) -> String {
    format!("a matched series has value kind {kind}, which this read does not support")
}

/// The `Corrupted` detail for an object whose trailer declared an out-of-window
/// version but whose bytes do not match the content hash its catalog entry
/// recorded: the version field is as likely a damaged byte as a writer's stamp.
pub(crate) fn version_hash_mismatch_detail(version: u16) -> String {
    format!(
        "trailer declares version {version} outside the reader window, but the object does not \
         match its recorded content hash"
    )
}

/// Largest single range GET [`matches_content_hash`] issues, so confirming a
/// large L1 part never materializes the whole object at once.
pub(crate) const CONTENT_HASH_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

/// Whether the stored object's bytes hash (blake3) to `seg_ref.content_hash`,
/// the hash its commit record (L0) or the part's own entry (L1) recorded.
///
/// Every reader checks the trailer version before the footer crc, so a version
/// refusal alone cannot tell a writer's stamp from a flipped byte. This is the
/// check that can, run only after a reader has refused a version.
///
/// `read(start, end)` issues one ranged GET for `[start, end)` and returns it
/// with a guard (the caller's fetch-memory reservation) that is dropped once
/// that chunk is hashed. Chunks are [`CONTENT_HASH_CHUNK_BYTES`] wide. A ref
/// with no recorded size reads `[0, CONTENT_HASH_CHUNK_BYTES)` first and takes
/// the object's size from that response.
pub(crate) async fn matches_content_hash<G, E, F, Fut>(
    seg_ref: &SegmentRef,
    mut read: F,
) -> Result<bool, E>
where
    F: FnMut(u64, u64) -> Fut,
    Fut: std::future::Future<Output = Result<(GetOutcome, G), E>>,
{
    let mut hasher = blake3::Hasher::new();
    let mut size = (seg_ref.object_size != 0).then_some(seg_ref.object_size);
    let mut start = 0u64;
    loop {
        let wide = start.saturating_add(CONTENT_HASH_CHUNK_BYTES);
        let end = size.map_or(wide, |size| wide.min(size));
        let (got, guard) = read(start, end).await?;
        let total = *size.get_or_insert(got.total_size);
        // A stored object of another size, or a short chunk, is not the object
        // the hash describes.
        let expected = end.min(total).saturating_sub(start);
        if got.total_size != total || got.data.len() as u64 != expected {
            return Ok(false);
        }
        hasher.update(&got.data);
        drop(got);
        drop(guard);
        start = start.saturating_add(expected);
        if start >= total || expected == 0 {
            break;
        }
    }
    Ok(hasher.finalize().as_bytes() == &seg_ref.content_hash)
}

/// Whether `bytes`, the whole object already in memory, hash (blake3) to
/// `seg_ref.content_hash`.
pub(crate) fn content_hash_matches(seg_ref: &SegmentRef, bytes: &[u8]) -> bool {
    blake3::hash(bytes).as_bytes() == &seg_ref.content_hash
}

/// Builds the `GetOutcome` a cache-routed `guarded_get` returns, whether the
/// bytes came from a cache hit or from the store call inside
/// `Cache::get_or_fetch`. `etag`/`version` are placeholders: nothing
/// downstream of a cache-routed get compares them (see `guarded_get`'s doc
/// comment on why the etag check is skipped for that path), so there is no
/// live value to put there.
fn placeholder_outcome(data: Bytes, total_size: u64) -> GetOutcome {
    GetOutcome {
        data,
        etag: Etag(String::new()),
        version: Version(String::new()),
        total_size,
    }
}

/// Reconstructs an owned `StoreError` from a shared `&StoreError` after a
/// cache single-flight resolves (`Cache<E>` requires `E: Clone`, which
/// `StoreError` itself is not; the cache is built over `Arc<StoreError>`
/// instead, and this un-shares it for the one caller that needs a plain
/// `StoreError` to build a `FetchError::Store`). Exhaustive over every
/// `StoreError` variant on purpose: a new variant must fail to compile here
/// rather than silently falling back to a generic one.
pub(crate) fn clone_store_error(err: &StoreError) -> StoreError {
    match err {
        StoreError::NotFound => StoreError::NotFound,
        StoreError::AlreadyExists => StoreError::AlreadyExists,
        StoreError::PreconditionFailed => StoreError::PreconditionFailed,
        StoreError::AccessDenied(msg) => StoreError::AccessDenied(msg.clone()),
        StoreError::ClockSkewed(msg) => StoreError::ClockSkewed(msg.clone()),
        StoreError::Throttled { retry_after_ms } => StoreError::Throttled {
            retry_after_ms: *retry_after_ms,
        },
        StoreError::Timeout => StoreError::Timeout,
        StoreError::Corrupted(msg) => StoreError::Corrupted(msg.clone()),
        StoreError::InvalidRange(msg) => StoreError::InvalidRange(msg.clone()),
        StoreError::Transient(msg) => StoreError::Transient(msg.clone()),
        StoreError::Permanent(msg) => StoreError::Permanent(msg.clone()),
        StoreError::Unsupported { operation } => StoreError::Unsupported {
            operation: operation.clone(),
        },
        StoreError::ReadOnly { operation, store } => StoreError::ReadOnly {
            operation: operation.clone(),
            store: store.clone(),
        },
        StoreError::ListRepeatedToken { prefix } => StoreError::ListRepeatedToken {
            prefix: prefix.clone(),
        },
        StoreError::ListPageCeiling { prefix, ceiling } => StoreError::ListPageCeiling {
            prefix: prefix.clone(),
            ceiling: *ceiling,
        },
        StoreError::ListOrderViolation {
            prefix,
            previous,
            offending,
        } => StoreError::ListOrderViolation {
            prefix: prefix.clone(),
            previous: previous.clone(),
            offending: offending.clone(),
        },
        StoreError::UnaddressableKey { key, addresses } => StoreError::UnaddressableKey {
            key: key.clone(),
            addresses: addresses.clone(),
        },
    }
}

/// Exact typed-output byte footprint of one decoded `HistogramValue`, for
/// `decompressed_bytes` accounting (docs/query-engine.md "Cost accounting").
/// Mirrors the struct's own field layout rather than `size_of`, since
/// `size_of` would not count the heap bytes of its `Vec`/`Option<Vec>` fields.
fn histogram_value_footprint(v: &HistogramValue) -> u64 {
    let spans_bytes = |spans: &[ravel_segment::HistogramSpan]| (spans.len() as u64) * 8;
    let counts_bytes = match &v.counts {
        ravel_segment::HistogramCounts::Int {
            positive, negative, ..
        } => 16 + (positive.len() as u64) * 8 + (negative.len() as u64) * 8,
        ravel_segment::HistogramCounts::Float {
            positive, negative, ..
        } => 16 + (positive.len() as u64) * 8 + (negative.len() as u64) * 8,
    };
    4 // scale: i32
        + 8 // zero_threshold: f64
        + 8 // sum: Option<f64>, upper bound on the discriminant + payload
        + v.custom_values.as_ref().map_or(0, |c| (c.len() as u64) * 8)
        + spans_bytes(&v.positive_spans)
        + spans_bytes(&v.negative_spans)
        + counts_bytes
        + 1 // reset_hint: fieldless enum
}

/// The tier-2 router's [`LeafRangeReader`](crate::key_index_route::LeafRangeReader)
/// for metrics (ADR-3694 decision 3): each leaf range goes through
/// [`SegmentFetcher::read_leaf_range`], so it shares the read cache (keyed by
/// the leaf's `blake3`), the GET limiter and the fetch reservation with the
/// segment reads, and a GET that reaches the store is timed under
/// [`QueryPhase::KeyIndex`] and charged to the router's accounting handle.
pub(crate) struct MetricLeafRangeReader<'a> {
    fetcher: &'a SegmentFetcher,
    tenant_hash: TenantHash,
}

impl<'a> MetricLeafRangeReader<'a> {
    pub(crate) fn new(fetcher: &'a SegmentFetcher, tenant_hash: TenantHash) -> Self {
        MetricLeafRangeReader {
            fetcher,
            tenant_hash,
        }
    }
}

impl crate::key_index_route::LeafRangeReader for MetricLeafRangeReader<'_> {
    fn read_range<'b>(
        &'b self,
        leaf: &'b ravel_proto::catalog::v1::SnapshotKeyIndexLeafRef,
        range: std::ops::Range<u64>,
        accounting: &'b QueryAccounting,
    ) -> futures::future::BoxFuture<'b, Result<Bytes, crate::key_index_route::LeafReadError>> {
        Box::pin(async move {
            let content_hash: [u8; 32] = leaf
                .blake3
                .as_slice()
                .try_into()
                .map_err(|_| format!("leaf {}: blake3 is not 32 bytes", leaf.key))?;
            let len = range.end.saturating_sub(range.start);
            if len == 0 || range.end > leaf.size {
                return Err(format!(
                    "leaf {}: range {range:?} outside {} bytes",
                    leaf.key, leaf.size
                )
                .into());
            }
            self.fetcher
                .read_leaf_range(
                    &leaf.key,
                    content_hash,
                    self.tenant_hash,
                    range.start,
                    len,
                    accounting,
                )
                .await
                .map_err(|e| match e {
                    FetchError::FetchMemoryExhausted { .. } => {
                        crate::key_index_route::LeafReadError::ReservationRefused(e.to_string())
                    }
                    e => crate::key_index_route::LeafReadError::Failed(e.to_string()),
                })
        })
    }
}

impl SegmentFetcher {
    /// One exact range of an immutable key-index leaf, through the read cache
    /// when one is set, under the fetch reservation and the GET limiter. The
    /// GET is timed under [`QueryPhase::KeyIndex`] and counted on
    /// `accounting` once issued; bytes count on arrival. A short read is
    /// refused, inside the cache fetch so the cache never admits it.
    pub(crate) async fn read_leaf_range(
        &self,
        key: &str,
        content_hash: [u8; 32],
        tenant_hash: TenantHash,
        start: u64,
        len: u64,
        accounting: &QueryAccounting,
    ) -> Result<Bytes, FetchError> {
        let range = GetRange::Range(start, start.saturating_add(len));
        let reservation = self.reserve_fetch(len)?;
        let short_read = |got: usize| {
            (got as u64 != len).then(|| format!("short read: got {got} bytes of {len}"))
        };
        let Some(cache) = &self.cache else {
            let got = self
                .store_get(key, range, accounting)
                .in_get_phase(QueryPhase::KeyIndex.into())
                .await
                .map_err(|source| FetchError::Store {
                    key: key.to_string(),
                    source,
                })?;
            if let Some(message) = short_read(got.data.len()) {
                return Err(FetchError::Store {
                    key: key.to_string(),
                    source: StoreError::Transient(message),
                });
            }
            return Ok(crate::reserved_bytes::attach_reservation(
                got.data,
                reservation,
            ));
        };
        let cache_key = CacheKey::new(tenant_hash.0, content_hash, start, len);
        let (bytes, outcome) = cache
            .get_or_fetch(cache_key, accounting.access_intent(), || async move {
                let got = self
                    .store_get(key, range, accounting)
                    .in_get_phase(QueryPhase::KeyIndex.into())
                    .await
                    .map_err(|source| CacheFetchError::Store(std::sync::Arc::new(source)))?;
                if let Some(message) = short_read(got.data.len()) {
                    return Err(CacheFetchError::Corrupt {
                        key: key.to_string(),
                        message,
                    });
                }
                Ok(got.data)
            })
            .await
            .map_err(|err| {
                let message = match err {
                    SingleFlightError::Upstream(CacheFetchError::Store(source)) => {
                        return FetchError::Store {
                            key: key.to_string(),
                            source: clone_store_error(&source),
                        };
                    }
                    SingleFlightError::Upstream(CacheFetchError::Corrupt { message, .. }) => {
                        message
                    }
                    SingleFlightError::Upstream(CacheFetchError::EtagChanged { .. }) => {
                        "the leaf read pins no etag".to_string()
                    }
                    SingleFlightError::Upstream(CacheFetchError::BudgetRefused) => {
                        "the leaf read admits against no budget".to_string()
                    }
                    SingleFlightError::LeaderLost => {
                        "cache single-flight leader lost before producing a result".to_string()
                    }
                };
                FetchError::Store {
                    key: key.to_string(),
                    source: StoreError::Transient(message),
                }
            })?;
        let mut reservation = reservation;
        match outcome {
            ReadOutcome::Hit => {
                accounting.record_cache_hit();
                accounting.add_cache_bytes(bytes.len() as u64);
            }
            ReadOutcome::LateServe => {
                accounting.record_cache_miss();
                accounting.add_late_served_bytes(bytes.len() as u64);
            }
            ReadOutcome::Fetched => accounting.record_cache_miss(),
        }
        // The returned bytes share the cache entry's allocation, which the
        // cache's own ledger covers too (ADR-1170 decision 2).
        reservation.mark_handed_off();
        Ok(crate::reserved_bytes::attach_reservation(
            bytes,
            reservation,
        ))
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use ravel_catalog::SegmentRef;
    use ravel_object_store::PutOptions;
    use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Sequence};
    use ravel_object_store::memory::MemoryStore;
    use ravel_segment::{
        CompactionMetaV4, HistogramCounts, HistogramSample, HistogramSpan, HistogramValue,
        IngestBounds, ResetHint, RunInputV7, SampleProvenance, SegmentIdentity, SegmentWriter,
        SeriesInput, SeriesInputV3, SeriesInputV7, SeriesValues, encode_run_v4,
    };
    use ravel_types::{Label, LabelSet, TenantId};
    use uuid::Uuid;

    use crate::engine::merge_soa_runs;

    use super::*;

    mod matcher_decode_tests;

    fn labels(metric: &str) -> LabelSet {
        LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: metric.to_string(),
        }])
        .expect("valid labels")
    }

    fn series(metric: &str, samples: &[(i64, f64)]) -> SeriesInput {
        let label_set = labels(metric);
        let tenant_id = ravel_types::TenantId::new("t".to_string());
        let series_id =
            ravel_types::SeriesId::compute(&tenant_id, metric, &label_set).expect("series id");
        SeriesInput {
            series_id,
            labels: label_set,
            samples: samples
                .iter()
                .map(|(ts_ns, value)| ravel_types::Sample {
                    ts_ns: *ts_ns,
                    value: *value,
                })
                .collect(),
        }
    }

    /// Reference implementation `RunPlanCursor` replaces: a full scan of
    /// `planned` per call, O(N) per lookup and O(N^2) total over a plan with
    /// N entries. Kept test-only so the acceptance test below has an
    /// independent oracle.
    fn find_run_plan_linear_scan<'a>(
        planned: &'a [ravel_segment::PlannedRunRange],
        series_id: &SeriesId,
        run_index: usize,
    ) -> Option<&'a ravel_segment::PlannedRunRange> {
        planned
            .iter()
            .find(|p| &p.series_id == series_id && p.run_index == run_index)
    }

    /// Deterministic series id that is NOT in ascending order as `i`
    /// increases (the high bytes count down while the low bytes count up),
    /// so a plan built from these ids cannot be walked correctly by
    /// anything that assumes sorted series ids.
    fn synthetic_series_id(i: usize) -> SeriesId {
        let i = i as u64;
        let mut bytes = [0u8; 16];
        bytes[0..8].copy_from_slice(&(!i).to_be_bytes());
        bytes[8..16].copy_from_slice(&i.to_be_bytes());
        SeriesId(bytes)
    }

    /// Builds a synthetic `PlannedRunRange` plan for `n_series` series, in
    /// the same shape `plan_ranges_v4` produces: one entry per run, series in
    /// the given order, each series' runs in run order. Run counts cycle
    /// 1, 2, 3 so the plan mixes single- and multi-run series. Returns the
    /// plan plus, for each series, its id and run count (in plan order), for
    /// a test to walk in lockstep.
    fn build_planned(
        n_series: usize,
    ) -> (Vec<ravel_segment::PlannedRunRange>, Vec<(SeriesId, usize)>) {
        let mut planned = Vec::new();
        let mut series = Vec::new();
        for i in 0..n_series {
            let id = synthetic_series_id(i);
            let run_count = match i % 3 {
                0 => 1,
                1 => 2,
                _ => 3,
            };
            series.push((id, run_count));
            for run_index in 0..run_count {
                planned.push(ravel_segment::PlannedRunRange {
                    series_id: id,
                    run_index,
                    ts_range: (i as u64, run_index as u64),
                    val_range: (0, 0),
                    hist_range: (0, 0),
                });
            }
        }
        (planned, series)
    }

    /// `RunPlanCursor` must return exactly what the old linear scan returned
    /// for every (series, run) a plan actually has, for a run index one past
    /// a series' last run, and for a series id absent from the plan; none of
    /// those depend on wall-clock time or on scanning the plan more than
    /// once, which is what distinguishes this from a mutation that ignores
    /// `run_index` (it would return the series' first entry for the
    /// one-past-last-run probe instead of `None`).
    #[test]
    fn run_plan_lookup_matches_linear_scan_for_every_series_run() {
        let (planned, series) = build_planned(300);
        assert!(series.len() >= 300);
        let mut cursor = RunPlanCursor::new(&planned);
        for (id, run_count) in &series {
            for run_index in 0..*run_count {
                let scanned = find_run_plan_linear_scan(&planned, id, run_index);
                let via_cursor = cursor.next(id, run_index);
                assert!(scanned.is_some(), "scan missed a real plan entry");
                assert_eq!(
                    scanned.map(|p| (p.series_id, p.run_index)),
                    via_cursor.map(|p| (p.series_id, p.run_index)),
                    "cursor diverged from scan at series {id:?} run {run_index}"
                );
            }
        }

        // One past a series' last run: the scan finds nothing (no entry with
        // that run_index), and the cursor must agree rather than hand back
        // the series' first (or any) entry under the wrong run_index.
        let (first_id, first_run_count) = series[0];
        assert!(find_run_plan_linear_scan(&planned, &first_id, first_run_count).is_none());
        let mut probe = RunPlanCursor::new(&planned);
        assert!(probe.next(&first_id, first_run_count).is_none());

        // A series id absent from the plan: both report no match.
        let absent_id = synthetic_series_id(n_series_sentinel(&series));
        assert!(find_run_plan_linear_scan(&planned, &absent_id, 0).is_none());
        let mut probe = RunPlanCursor::new(&planned);
        assert!(probe.next(&absent_id, 0).is_none());
    }

    /// An id guaranteed absent from a plan built by `build_planned`: one past
    /// the highest index `build_planned` used.
    fn n_series_sentinel(series: &[(SeriesId, usize)]) -> usize {
        series.len() + 1
    }

    /// A caller that asks out of the plan's order must miss rather than
    /// receive the wrong run's range: skipping a run, and visiting two series
    /// swapped. A cursor that advances without checking the entry it lands
    /// on would return the entry at its position under the wrong identity.
    #[test]
    fn run_plan_lookup_detects_out_of_order_caller() {
        let (planned, series) = build_planned(5);
        let (id0, runs0) = series[0];
        let (id1, runs1) = series[1];
        assert!(runs1 >= 2, "need a multi-run second series for this probe");

        // Skipping a run: after series 0, ask for (id1, 1) while the plan's
        // next entry is (id1, 0).
        let mut cursor = RunPlanCursor::new(&planned);
        for run_index in 0..runs0 {
            assert!(cursor.next(&id0, run_index).is_some());
        }
        assert!(cursor.next(&id1, 1).is_none());

        // Two series swapped: the plan holds series 0 then series 1, the
        // caller visits series 1 first.
        let mut swapped = RunPlanCursor::new(&planned);
        assert!(swapped.next(&id1, 0).is_none());
        let mut swapped = RunPlanCursor::new(&planned);
        assert!(swapped.next(&id0, 0).is_some());
        assert!(swapped.next(&id1, 0).is_some());
        assert!(swapped.next(&id1, 1).is_some());
        let (id2, _) = series[2];
        assert!(swapped.next(&id2, 0).is_some());
        // Going back to an already-consumed series misses.
        assert!(swapped.next(&id1, 0).is_none());
    }

    /// Resolving every run of an N-entry plan in order, via `next`, examines
    /// exactly N plan entries: one per call, at 1,002 and 8,004 plan entries
    /// (501 and 4,002 series respectively, run counts cycling 1, 2, 3). The
    /// count comes from `RunPlanCursor::entry`, the only place `steps` is
    /// incremented, so this pins both failure modes a review found possible
    /// under the old counter (which incremented once per call to `next`
    /// regardless of what the call examined):
    ///
    /// - a lookup that re-scans the plan from the front on every call, going
    ///   through `entry` for each element it checks, drives the count to
    ///   roughly N^2/2 over the full walk, far above the exact bound below;
    /// - a lookup that bypasses `entry` entirely (for example
    ///   `self.planned.iter().find(...)`) leaves `steps` at 0, which fails
    ///   the exact equality below (the old bound, `steps <= 2 * entries`,
    ///   cannot tell this apart from a linear walk, since 0 satisfies it
    ///   too).
    #[test]
    fn run_plan_lookup_step_count_is_linear_in_plan_size() {
        for &(n_series, entries) in &[(501usize, 1_002usize), (4_002usize, 8_004usize)] {
            let (planned, series) = build_planned(n_series);
            assert_eq!(planned.len(), entries);
            let mut cursor = RunPlanCursor::new(&planned);
            for (id, run_count) in &series {
                for run_index in 0..*run_count {
                    assert!(cursor.next(id, run_index).is_some());
                }
            }
            assert_eq!(
                cursor.steps, entries,
                "an in-order walk of an {entries}-entry plan must examine exactly {entries} entries"
            );
        }
    }

    /// After `next` misses (a mismatching series or run index), the cursor's
    /// position must not have moved: the following call for the entry that
    /// was actually next must still succeed. A cursor that advances `pos` on
    /// a miss would skip that entry and either return the wrong range on a
    /// later call or report `None` for a run the plan does have.
    #[test]
    fn run_plan_lookup_does_not_advance_on_a_miss() {
        let (planned, series) = build_planned(5);
        let (id0, _) = series[0];
        let (id1, _) = series[1];

        let mut cursor = RunPlanCursor::new(&planned);
        // The plan's next entry is (id0, 0); ask for a mismatching series.
        assert!(cursor.next(&id1, 0).is_none());
        // The cursor must not have advanced past (id0, 0): asking for it now
        // still succeeds.
        let resolved = cursor.next(&id0, 0);
        assert_eq!(resolved.map(|p| (p.series_id, p.run_index)), Some((id0, 0)));
    }

    /// Writes a real RSEG segment with two series: one whose values compress
    /// trivially (identical 1.0 values) and one whose values are two samples
    /// with disjoint bit patterns (a 0.0 and an all-ones NaN payload). Before
    /// ADR-0092 the latter forced VAL_RAW_F64; under v7's per-page codec
    /// selection both now land on the smaller ALP / GCD-delta-FOR integer-model
    /// page. Puts the bytes directly on a `MemoryStore` and returns a matching
    /// `SegmentRef`.
    async fn write_test_segment() -> (Arc<MemoryStore>, TenantHash, SegmentRef) {
        let tenant_hash = TenantHash([7u8; 16]);
        let writer_id = Uuid::from_u128(1);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        const NS: i64 = 1_000_000_000;
        let smooth = series(
            "smooth_metric",
            &[(1_000 * NS, 1.0), (1_001 * NS, 1.0), (1_002 * NS, 1.0)],
        );
        let chaotic = series(
            "chaotic_metric",
            &[(1_000 * NS, 0.0), (1_001 * NS, f64::from_bits(u64::MAX))],
        );
        let written =
            SegmentWriter::write(vec![smooth, chaotic], identity, bounds).expect("write segment");

        let store = Arc::new(MemoryStore::new());
        let key = "test/segment.rseg";
        store
            .put(key, written.bytes.clone(), PutOptions::default())
            .await
            .expect("put segment object");

        let seg_ref = SegmentRef {
            data_object_key: key.to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 42,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (store, tenant_hash, seg_ref)
    }

    #[tokio::test]
    async fn fetch_soa_matches_fetch_and_counts_raw_f64_pages() {
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let fetcher = SegmentFetcher::new(backend);

        let mut aos = fetcher
            .fetch(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch");
        let (mut soa, stats) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch_soa");

        aos.sort_by_key(|s| s.series_id.0);
        soa.sort_by_key(|s| s.series_id.0);

        assert_eq!(aos.len(), 2);
        assert_eq!(soa.len(), 2);
        for (a, s) in aos.iter().zip(soa.iter()) {
            assert_eq!(a.series_id, s.series_id);
            assert_eq!(a.labels, s.labels);
            assert_eq!(a.created_unix_ns, s.created_unix_ns);
            assert_eq!(a.writer_epoch, s.writer_epoch);
            assert_eq!(a.writer_seq, s.writer_seq);
            assert_eq!(a.samples.len(), s.timestamps.len());
            assert_eq!(s.timestamps.len(), s.values.len());
            for (sample, (ts, val)) in a
                .samples
                .iter()
                .zip(s.timestamps.iter().zip(s.values.iter()))
            {
                assert_eq!(sample.ts_ns, *ts);
                assert_eq!(sample.value.to_bits(), val.to_bits());
            }
        }

        // "smooth_metric" (identical values) stays VAL_GORILLA. "chaotic_metric"
        // (a 0.0 and an all-ones NaN payload) no longer falls back to
        // VAL_RAW_F64: ADR-0092 decision 6 added the ALP and GCD-delta-FOR value
        // pages, selected per page whenever smaller, and the chaotic fixture now
        // encodes as one of those. So the raw-f64 counter must report zero
        // pages. To prove that is a real fixture change rather than a broken
        // counter, the object must genuinely carry one enc-18/19 (non-raw,
        // non-Gorilla) page alongside the smooth series' Gorilla page.
        assert_eq!(
            stats.raw_f64_pages, 0,
            "no series falls back to raw f64 under v7's per-page codec selection"
        );
        assert_eq!(stats.raw_f64_bytes, 0);

        // Decode each series' actual VAL page kind straight from the stored
        // object, so the page-kind accounting is asserted end to end.
        let object = store
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("get object")
            .data;
        let loc = ravel_segment::open_from_full(&object, ReaderLimits::default()).expect("open");
        let entries = ravel_segment::decode_catalog_v5(
            &loc.footer,
            loc.version,
            &object,
            ReaderLimits::default(),
        )
        .expect("decode catalog");
        let selected: Vec<&SeriesEntryV4> = entries.iter().collect();
        let ranges = plan_ranges_v4(&loc.footer, &selected).expect("plan ranges");
        let mut kinds = Vec::new();
        for entry in &entries {
            for (run_index, run) in entry.runs.iter().enumerate() {
                let range = ranges
                    .iter()
                    .find(|r| r.series_id == entry.entry.series_id && r.run_index == run_index)
                    .expect("range for run");
                let ts = &object
                    [range.ts_range.0 as usize..(range.ts_range.0 + range.ts_range.1) as usize];
                let val = &object
                    [range.val_range.0 as usize..(range.val_range.0 + range.val_range.1) as usize];
                let mut scratch = Vec::new();
                let mut tss = Vec::new();
                let mut vals = Vec::new();
                let kind = decode_run_pages_soa(
                    &entry.entry.series_id,
                    run,
                    ts,
                    val,
                    ReaderLimits::default(),
                    &mut scratch,
                    &mut tss,
                    &mut vals,
                )
                .expect("decode run");
                kinds.push(kind);
            }
        }
        assert_eq!(
            kinds.len(),
            2,
            "two series, one val page each, got {kinds:?}"
        );
        // Under v7's per-page selection both fixtures land on an ALP / GCD-delta-FOR
        // integer-model page (enc 18/19): the smooth series' constant 1.0 and the
        // chaotic series' 0.0-plus-NaN both encode smaller that way than as raw
        // f64 or Gorilla. The property under test survives: no page falls back to
        // raw f64, and the object genuinely carries the new enc-18/19 pages, so a
        // regression that reintroduced a raw page (or broke codec selection back
        // to Gorilla) still fails here.
        assert!(
            kinds
                .iter()
                .all(|k| matches!(k, ValPageKind::Alp | ValPageKind::GcdDeltaFor)),
            "both series must select an enc-18/19 page under v7, got {kinds:?}"
        );
        assert!(
            !kinds.contains(&ValPageKind::RawF64),
            "no raw f64 page under v7, got {kinds:?}"
        );
    }

    /// Writes a single-series RSEG object whose lone sample is an incompressible
    /// double (`0x4008_9abc_def0_1234`, a normal value with a random mantissa).
    /// Gorilla and both integer-model codecs (ALP, GCD-delta-FOR) lose to a raw
    /// copy on it, so the writer selects VAL_RAW_F64 -- the positive case the
    /// `raw_f64_pages` counter must count.
    async fn write_incompressible_segment() -> (Arc<MemoryStore>, TenantHash, SegmentRef) {
        let tenant_hash = TenantHash([11u8; 16]);
        let writer_id = Uuid::from_u128(2);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        const NS: i64 = 1_000_000_000;
        let incompressible = f64::from_bits(0x4008_9abc_def0_1234);
        let only = series("incompressible_metric", &[(1_000 * NS, incompressible)]);
        let written = SegmentWriter::write(vec![only], identity, bounds).expect("write segment");

        let store = Arc::new(MemoryStore::new());
        let key = "test/incompressible.rseg";
        store
            .put(key, written.bytes.clone(), PutOptions::default())
            .await
            .expect("put segment object");

        let seg_ref = SegmentRef {
            data_object_key: key.to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 42,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (store, tenant_hash, seg_ref)
    }

    /// Positive case for the `raw_f64_pages` counter. Its predecessor,
    /// `fetch_soa_matches_fetch_and_counts_raw_f64_pages`, only asserts the
    /// counter stays zero now that every fixture selects ALP / GCD-delta-FOR;
    /// nothing there proves the counter increments when a raw page IS present.
    /// This publishes an incompressible value that genuinely stores as
    /// VAL_RAW_F64 and asserts both the counter and the decoded page kind.
    #[tokio::test]
    async fn fetch_soa_counts_raw_f64_page_for_incompressible_value() {
        let (store, tenant_hash, seg_ref) = write_incompressible_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let fetcher = SegmentFetcher::new(backend);

        let (soa, stats) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch_soa");

        assert_eq!(soa.len(), 1);
        assert_eq!(
            stats.raw_f64_pages, 1,
            "the incompressible value must select and count one raw f64 page"
        );
        assert!(
            stats.raw_f64_bytes > 0,
            "a counted raw f64 page must contribute nonzero bytes"
        );

        // Prove the page really is raw f64, not merely that the counter moved.
        let object = store
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("get object")
            .data;
        let loc = ravel_segment::open_from_full(&object, ReaderLimits::default()).expect("open");
        let entries = ravel_segment::decode_catalog_v5(
            &loc.footer,
            loc.version,
            &object,
            ReaderLimits::default(),
        )
        .expect("decode catalog");
        let selected: Vec<&SeriesEntryV4> = entries.iter().collect();
        let ranges = plan_ranges_v4(&loc.footer, &selected).expect("plan ranges");
        let mut kinds = Vec::new();
        for entry in &entries {
            for (run_index, run) in entry.runs.iter().enumerate() {
                let range = ranges
                    .iter()
                    .find(|r| r.series_id == entry.entry.series_id && r.run_index == run_index)
                    .expect("range for run");
                let ts = &object
                    [range.ts_range.0 as usize..(range.ts_range.0 + range.ts_range.1) as usize];
                let val = &object
                    [range.val_range.0 as usize..(range.val_range.0 + range.val_range.1) as usize];
                let mut scratch = Vec::new();
                let mut tss = Vec::new();
                let mut vals = Vec::new();
                let kind = decode_run_pages_soa(
                    &entry.entry.series_id,
                    run,
                    ts,
                    val,
                    ReaderLimits::default(),
                    &mut scratch,
                    &mut tss,
                    &mut vals,
                )
                .expect("decode run");
                kinds.push(kind);
            }
        }
        assert_eq!(kinds, vec![ValPageKind::RawF64]);
    }

    fn e2e_series_id() -> SeriesId {
        SeriesId::compute(&TenantId::new("t".to_string()), "m", &labels("m")).expect("series id")
    }

    fn e2e_tenant() -> TenantHash {
        TenantHash([9u8; 16])
    }

    /// Writes an L1 object whose single merged run carries per-sample
    /// provenance, and returns a matching L1 `SegmentRef`. The merged sample
    /// order is deliberately the OPPOSITE of the per-sample created order at the
    /// duplicate timestamp, so a reader that fell back to run-wide position for
    /// the fourth dedup element would pick a different winner than the columns
    /// dictate.
    async fn write_l1_with_provenance() -> (Arc<MemoryStore>, SegmentRef) {
        let id = e2e_series_id();
        let identity = SegmentIdentity {
            tenant_hash: e2e_tenant().0,
            shard: 0,
            writer_id: Uuid::nil().to_string(),
            writer_epoch: 0,
            writer_seq: 0,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let input_set_hash = [0x33u8; 32];
        let meta = CompactionMetaV4 {
            ingest_hour_bucket: 0,
            input_set_hash,
            part_index: 0,
            level: 1,
        };

        // Merged run, samples in on-disk order (ascending ts, dup ts kept):
        //   idx0: ts=10 val=1.0  from write A (created 200)
        //   idx1: ts=10 val=9.0  from write B (created 100)
        //   idx2: ts=20 val=2.0  from write A (created 200)
        let samples = SeriesValues::Scalar(vec![
            Sample {
                ts_ns: 10,
                value: 1.0,
            },
            Sample {
                ts_ns: 10,
                value: 9.0,
            },
            Sample {
                ts_ns: 20,
                value: 2.0,
            },
        ]);
        // Run-wide created deliberately 100 (the base): if the reader ignored
        // the columns, run-wide position order would make idx1 (9.0) win ts=10.
        let run = encode_run_v4(&id, 100, 0, 0, &samples).expect("frame merged run");
        let provenance = Some(vec![
            SampleProvenance {
                created_unix_ns: 200,
                writer_epoch: 1,
                writer_seq: 1,
                in_page_index: 0,
            },
            SampleProvenance {
                created_unix_ns: 100,
                writer_epoch: 1,
                writer_seq: 1,
                in_page_index: 0,
            },
            SampleProvenance {
                created_unix_ns: 200,
                writer_epoch: 1,
                writer_seq: 1,
                in_page_index: 1,
            },
        ]);
        let series = vec![SeriesInputV7 {
            series_id: id,
            labels: labels("m"),
            value_kind: ravel_segment::ValueKind::Scalar,
            runs: vec![RunInputV7 { run, provenance }],
        }];
        let written =
            SegmentWriter::write_v7_with_provenance(series, identity, bounds, meta, Vec::new())
                .expect("write L1 with provenance");

        let store = Arc::new(MemoryStore::new());
        let key = "test/l1-provenance.rseg";
        store
            .put(key, written.bytes.clone(), PutOptions::default())
            .await
            .expect("put L1 object");
        let seg_ref = SegmentRef {
            data_object_key: key.to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id: Uuid::nil(),
            writer_epoch: 0,
            writer_seq: 0,
            created_unix_ns: 100,
            level: SegmentLevel::L1 {
                input_set_hash,
                part_index: 0,
            },
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (store, seg_ref)
    }

    /// Writes one L0 object for series `m` with run-wide provenance carried by
    /// its `SegmentRef` (`created_unix_ns`), the shape a pre-merge flush has.
    async fn write_l0_run_wide(
        key: &str,
        created_unix_ns: i64,
        samples: &[(i64, f64)],
    ) -> (Arc<MemoryStore>, SegmentRef) {
        let identity = SegmentIdentity {
            tenant_hash: e2e_tenant().0,
            shard: 0,
            writer_id: Uuid::from_u128(created_unix_ns as u128).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: created_unix_ns,
        };
        let written = SegmentWriter::write(vec![series_named("m", samples)], identity, bounds)
            .expect("write L0");
        let store = Arc::new(MemoryStore::new());
        store
            .put(key, written.bytes.clone(), PutOptions::default())
            .await
            .expect("put L0 object");
        let seg_ref = SegmentRef {
            data_object_key: key.to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id: Uuid::from_u128(created_unix_ns as u128),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (store, seg_ref)
    }

    fn series_named(metric: &str, samples: &[(i64, f64)]) -> SeriesInput {
        let label_set = labels(metric);
        let series_id =
            SeriesId::compute(&TenantId::new("t".to_string()), metric, &label_set).expect("id");
        SeriesInput {
            series_id,
            labels: label_set,
            samples: samples
                .iter()
                .map(|(ts_ns, value)| Sample {
                    ts_ns: *ts_ns,
                    value: *value,
                })
                .collect(),
        }
    }

    /// End-to-end: an L1 run written with per-sample provenance decodes back
    /// through the real fetch path with `per_sample_priorities` populated, and
    /// the merge over it picks the same winners as the merge over the
    /// equivalent run-wide L0 runs. The scenario is constructed so the columns
    /// override run-wide position at a duplicate timestamp.
    #[tokio::test]
    async fn l1_per_sample_provenance_reproduces_run_wide_merge() {
        let (l1_store, l1_ref) = write_l1_with_provenance().await;
        let backend: Arc<dyn ObjectStoreBackend> = l1_store;
        let fetcher = SegmentFetcher::new(backend);
        let (l1_soa, _stats) = fetcher
            .fetch_soa(e2e_tenant(), &l1_ref, &[])
            .await
            .expect("fetch L1");

        // The read path populated the column, bit-for-bit as written.
        assert_eq!(l1_soa.len(), 1);
        let column = l1_soa[0]
            .per_sample_priorities
            .as_ref()
            .expect("per-sample priorities populated for the merged run");
        assert_eq!(
            column,
            &vec![
                SamplePriority {
                    created_unix_ns: 200,
                    writer_epoch: 1,
                    writer_seq: 1,
                    in_page_index: 0,
                },
                SamplePriority {
                    created_unix_ns: 100,
                    writer_epoch: 1,
                    writer_seq: 1,
                    in_page_index: 0,
                },
                SamplePriority {
                    created_unix_ns: 200,
                    writer_epoch: 1,
                    writer_seq: 1,
                    in_page_index: 1,
                },
            ]
        );

        let l1_merged = merge_soa_runs(vec![l1_soa], 100, 100).expect("merge L1");

        // The equivalent run-wide runs: write A (created 200) holds ts10=1.0 and
        // ts20=2.0, write B (created 100) holds ts10=9.0.
        let (a_store, a_ref) = write_l0_run_wide("test/a.rseg", 200, &[(10, 1.0), (20, 2.0)]).await;
        let (b_store, b_ref) = write_l0_run_wide("test/b.rseg", 100, &[(10, 9.0)]).await;
        let a_fetcher = SegmentFetcher::new(a_store as Arc<dyn ObjectStoreBackend>);
        let (a_soa, _) = a_fetcher
            .fetch_soa(e2e_tenant(), &a_ref, &[])
            .await
            .expect("fetch A");
        let b_fetcher = SegmentFetcher::new(b_store as Arc<dyn ObjectStoreBackend>);
        let (b_soa, _) = b_fetcher
            .fetch_soa(e2e_tenant(), &b_ref, &[])
            .await
            .expect("fetch B");
        let run_wide_merged = merge_soa_runs(vec![a_soa, b_soa], 100, 100).expect("merge run-wide");

        // Same winners: ts10 -> 1.0 (write A, created 200, beats B's 9.0), ts20
        // -> 2.0. This is the winner the columns dictate; run-wide position over
        // the merged run alone would instead pick 9.0 at ts10.
        assert_eq!(l1_merged.len(), 1);
        assert_eq!(run_wide_merged.len(), 1);
        let l1_samples = &l1_merged[0].samples;
        let rw_samples = &run_wide_merged[0].samples;
        assert_eq!(l1_samples.len(), rw_samples.len());
        for (a, b) in l1_samples.iter().zip(rw_samples.iter()) {
            assert_eq!(a.ts_ns, b.ts_ns);
            assert_eq!(a.value.to_bits(), b.value.to_bits());
        }
        // Pin the actual winners so the test is not merely "two equal things".
        assert_eq!(l1_samples.len(), 2);
        assert_eq!(l1_samples[0].ts_ns, 10);
        assert_eq!(l1_samples[0].value.to_bits(), 1.0f64.to_bits());
        assert_eq!(l1_samples[1].ts_ns, 20);
        assert_eq!(l1_samples[1].value.to_bits(), 2.0f64.to_bits());
    }

    /// ADR-0044: `guarded_get`'s counters must match what the store itself
    /// recorded (cross-checked against `InstrumentedStore`, the object-store
    /// metrics oracle), and `bytes_reused` must be non-zero for a segment
    /// with more than one page served from an already-fetched region.
    #[tokio::test]
    async fn guarded_get_records_requests_bytes_and_reuse() {
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let bytes = store
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("read back test segment")
            .data;
        let (fetcher, metrics) = metered_fetcher(&seg_ref.data_object_key, bytes).await;

        let accounting = QueryAccounting::new();
        let (soa, _stats) = fetcher
            .fetch_soa_accounted(tenant_hash, &seg_ref, &[], &accounting)
            .await
            .expect("fetch_soa_accounted");
        assert_eq!(soa.len(), 2);

        let snapshot = accounting.snapshot();
        let store_get = metrics.snapshot().get;

        assert_eq!(
            snapshot.s3_requests(AccountedOp::Get),
            store_get.calls,
            "guarded_get's request count must match the store's own call count"
        );
        assert_eq!(
            snapshot.s3_bytes(AccountedOp::Get),
            store_get.bytes,
            "guarded_get's byte count must match the store's own bytes-returned count"
        );
        assert!(store_get.calls >= 1, "fetch must issue at least one GET");
        assert!(
            snapshot.bytes_reused > 0,
            "two series sharing one small whole-object fetch must reuse bytes \
             across pages instead of re-fetching them"
        );
        assert_eq!(snapshot.segments_opened, 1);
        assert_eq!(snapshot.series_matched, 2);
    }

    /// A GET is accounted at issue time: while it is held open inside the
    /// backend and has not yet returned, it already counts as exactly one
    /// issued request with zero bytes (the length is unknown until it
    /// resolves). This is what makes a future dropped or timed out mid-GET
    /// record the request it started. `FaultStore`'s hold gate parks the GET
    /// inside the store, so the count is asserted while the call is provably
    /// pending, not after it completed.
    #[tokio::test]
    async fn a_held_get_counts_as_one_issued_request_while_pending() {
        use ravel_object_store::fault::{GateHandle, Occurrence};

        // Same fixture object, re-homed into a FaultStore so a hold gate can
        // park its GET. `write_test_segment`'s object is well under the
        // whole-object threshold, so the fetch issues a single whole-object
        // GET -- the one call the gate holds.
        let (source, tenant_hash, seg_ref) = write_test_segment().await;
        let object_bytes = source
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("read back test segment")
            .data;
        let memory = MemoryStore::new();
        memory
            .put(
                &seg_ref.data_object_key,
                object_bytes.clone(),
                PutOptions::default(),
            )
            .await
            .expect("put segment object");
        let fault = Arc::new(FaultStore::new(memory, FaultPlan::default()));
        let gate: GateHandle = fault.hold(Op::Get, None, Occurrence::Always);
        let backend: Arc<dyn ObjectStoreBackend> = fault;
        let fetcher = SegmentFetcher::new(backend);

        let accounting = QueryAccounting::new();
        let fetch_accounting = accounting.clone();
        let seg = seg_ref.clone();
        let handle = tokio::spawn(async move {
            fetcher
                .fetch_soa_accounted(tenant_hash, &seg, &[], &fetch_accounting)
                .await
        });

        // Block until the GET is genuinely parked inside the store. Bounded so
        // a fetch that stops issuing exactly one GET fails instead of hanging.
        tokio::time::timeout(std::time::Duration::from_secs(30), gate.wait_until_held(1))
            .await
            .expect("the fetch issues its GET within 30 s");
        assert_eq!(
            gate.held_count(),
            1,
            "exactly one GET is held; the fault fired"
        );

        let pending = accounting.snapshot();
        assert_eq!(
            pending.s3_requests(AccountedOp::Get),
            1,
            "the in-flight GET is counted as one issued request while still pending"
        );
        assert_eq!(
            pending.s3_bytes(AccountedOp::Get),
            0,
            "no bytes are charged until the GET returns and its length is known"
        );

        // Release the held GET and let the fetch finish: the bytes are now
        // charged, and the request count does not double.
        for id in gate.held() {
            assert!(gate.release(id), "held id must release");
        }
        let (soa, _stats) = tokio::time::timeout(std::time::Duration::from_secs(30), handle)
            .await
            .expect("the released fetch completes within 30 s")
            .expect("join fetch task")
            .expect("fetch");
        assert_eq!(soa.len(), 2);

        let done = accounting.snapshot();
        assert_eq!(
            done.s3_requests(AccountedOp::Get),
            1,
            "the same GET stays one request after it completes"
        );
        assert_eq!(
            done.s3_bytes(AccountedOp::Get),
            object_bytes.len() as u64,
            "the whole-object GET charges exactly the object's byte length at completion"
        );
    }

    /// The test segment's bytes behind a `FaultStore` whose gate holds every
    /// GET, plus the bytes themselves.
    async fn held_segment_store() -> (
        Arc<dyn ObjectStoreBackend>,
        ravel_object_store::fault::GateHandle,
        TenantHash,
        SegmentRef,
        Bytes,
    ) {
        use ravel_object_store::fault::Occurrence;

        let (source, tenant_hash, seg_ref) = write_test_segment().await;
        let object_bytes = source
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("read back test segment")
            .data;
        let memory = MemoryStore::new();
        memory
            .put(
                &seg_ref.data_object_key,
                object_bytes.clone(),
                PutOptions::default(),
            )
            .await
            .expect("put segment object");
        let fault = Arc::new(FaultStore::new(memory, FaultPlan::default()));
        let gate = fault.hold(Op::Get, None, Occurrence::Always);
        (fault, gate, tenant_hash, seg_ref, object_bytes)
    }

    fn generous_read_cache_limits() -> ravel_cache::CacheLimits {
        ravel_cache::CacheLimits::new(64 * 1024 * 1024, 1024, 64 * 1024 * 1024)
    }

    /// Two `cached_get` calls for the whole test segment through `cache`, the
    /// second joining the first's in-flight GET as a single-flight follower.
    /// The hold gate keeps the leader's GET parked until `parked` says the
    /// follower is waiting on the flight, which `MemoryStore` alone cannot do.
    /// Asserts both read the object and the leader paid the one GET; returns
    /// the follower's cost and query accounting.
    async fn race_two_cached_gets(
        cache: ReadCache,
        parked: impl Fn(&CacheKey) -> bool,
    ) -> (GetCost, ravel_types::accounting::QueryAccountingSnapshot) {
        let (backend, gate, tenant_hash, seg_ref, object_bytes) = held_segment_store().await;
        let fetcher = SegmentFetcher::new(backend).with_cache(cache);
        let len = object_bytes.len() as u64;
        let key = CacheKey::new(tenant_hash.0, seg_ref.content_hash, 0, len);
        let leader_acc = QueryAccounting::new();
        let follower_acc = QueryAccounting::new();
        let release = async {
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                gate.wait_until_held(1).await;
                while !parked(&key) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the leader's GET is held and the follower parked within 30 s");
            assert_eq!(gate.held_count(), 1, "one GET reached the store");
            for id in gate.held() {
                assert!(gate.release(id), "held id must release");
            }
        };
        let (leader, follower, ()) = tokio::join!(
            fetcher.guarded_get(
                &seg_ref,
                tenant_hash,
                GetRange::Range(0, len),
                None,
                &leader_acc
            ),
            fetcher.guarded_get(
                &seg_ref,
                tenant_hash,
                GetRange::Range(0, len),
                None,
                &follower_acc
            ),
            release,
        );
        let (leader_got, leader_cost) = leader.expect("leader read");
        let (follower_got, follower_cost) = follower.expect("follower read");
        assert_eq!(leader_got.data, object_bytes);
        assert_eq!(follower_got.data, object_bytes);
        assert_eq!((leader_cost.requests, leader_cost.bytes), (1, len));
        let leader_snap = leader_acc.snapshot();
        assert_eq!(leader_snap.s3_requests(AccountedOp::Get), 1);
        assert_eq!(leader_snap.cache_misses, 1);
        assert_eq!(leader_snap.cache_hits, 0);
        (follower_cost, follower_acc.snapshot())
    }

    /// A late serve's figures: no GET of its own in its `GetCost` or its query
    /// accounting, and the one cache miss its lookup counted, with no hit and
    /// no cache bytes; the bytes it was handed count as late-served.
    fn assert_late_serve(cost: GetCost, snap: &ravel_types::accounting::QueryAccountingSnapshot) {
        assert_eq!((cost.requests, cost.bytes), (0, 0), "no GET of its own");
        assert_eq!(snap.s3_requests(AccountedOp::Get), 0);
        assert_eq!(snap.cache_misses, 1, "a late serve stays a miss");
        assert_eq!(snap.cache_hits, 0);
        assert_eq!(snap.cache_bytes, 0);
        assert!(snap.late_served_bytes > 0, "the bytes it was handed");
    }

    /// A RAM-only cache's single-flight follower of another `cached_get`'s GET
    /// is charged no GET and records a query cache miss.
    ///
    /// FLIP: mapping `ReadOutcome::LateServe` in `cached_get` to the
    /// `ReadOutcome::Hit` arm makes the follower a hit with cache bytes; mapping
    /// it to the `ReadOutcome::Fetched` arm makes its `GetCost::requests` 1.
    #[tokio::test]
    async fn a_ram_only_follower_is_a_miss_charged_no_get() {
        let ram: Arc<Cache<CacheFetchError>> = Arc::new(Cache::new(generous_read_cache_limits()));
        let ram_metrics = ram.metrics();
        // The follower joins the flight in the same poll that records its
        // peek's miss, so two misses mean it is parked on the flight.
        let parked_metrics = ram_metrics.clone();
        let (cost, snap) = race_two_cached_gets(ReadCache::Ram(ram), move |_| {
            parked_metrics.snapshot().misses >= 2
        })
        .await;
        assert_late_serve(cost, &snap);
        let tier = ram_metrics.snapshot();
        assert_eq!(tier.misses, 2, "one peek miss per caller");
        assert_eq!(tier.hits, 0);
        assert_eq!(tier.single_flight_collapses, 1);
    }

    /// The tiered cache's single-flight follower is labelled the same way as
    /// the RAM-only one: no GET, a query cache miss.
    ///
    /// FLIP: reporting a tiered follower as `ReadOutcome::Fetched` (the
    /// `(Served::Upstream, Role::Follower)` arm of `Served::outcome`)
    /// makes its `GetCost::requests` 1.
    #[tokio::test]
    async fn a_tiered_follower_is_a_miss_charged_no_get() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let tiered = Arc::new(TieredCache::new(
            Cache::new(generous_read_cache_limits()),
            ravel_cache::DiskCache::new(tmp.path().to_path_buf(), generous_read_cache_limits()),
        ));
        let parked = tiered.clone();
        let (cost, snap) = race_two_cached_gets(ReadCache::Tiered(tiered.clone()), move |key| {
            parked.in_flight_waiters(key) >= 1
        })
        .await;
        assert_late_serve(cost, &snap);
        assert_eq!(tiered.ram_metrics().snapshot().single_flight_collapses, 1);
    }

    /// A `cached_get` whose peek missed and whose leader's RAM recheck then
    /// found the bytes (admitted in between, as by another flight finishing)
    /// is charged no GET and records a query cache miss. No GET reaches the
    /// store at all.
    ///
    /// FLIP: mapping `ReadOutcome::LateServe` in `cached_get` to the
    /// `ReadOutcome::Hit` arm makes this read a hit with cache bytes; making
    /// `Cache::get_or_fetch_outcome` report every leader as
    /// `ReadOutcome::Fetched` makes its `GetCost::requests` 1.
    #[tokio::test]
    async fn a_ram_only_recheck_serve_is_a_miss_charged_no_get() {
        let (backend, gate, tenant_hash, seg_ref, object_bytes) = held_segment_store().await;
        let ram: Arc<Cache<CacheFetchError>> = Arc::new(Cache::new(generous_read_cache_limits()));
        let ram_metrics = ram.metrics();
        let fetcher = SegmentFetcher::new(backend).with_cache(ram);
        let len = object_bytes.len() as u64;
        let key = CacheKey::new(tenant_hash.0, seg_ref.content_hash, 0, len);
        ram_recheck_seam::arm(key, object_bytes.clone());

        let acc = QueryAccounting::new();
        let (got, cost) = fetcher
            .guarded_get(&seg_ref, tenant_hash, GetRange::Range(0, len), None, &acc)
            .await
            .expect("recheck-served read");
        assert_eq!(got.data, object_bytes);
        let snap = acc.snapshot();
        assert_late_serve(cost, &snap);
        assert_eq!(snap.late_served_bytes, len, "the whole object, late-served");
        assert_eq!(gate.held_count(), 0, "no GET reached the store");
        let tier = ram_metrics.snapshot();
        assert_eq!(tier.misses, 1, "the peek's miss");
        assert_eq!(tier.hits, 0, "the recheck records nothing");
    }

    /// ADR-1195: two `SegmentFetcher`s sharing one `GetLimiter::new(1)` must
    /// never let both their GETs reach the store concurrently. The gate
    /// observes the store's own in-flight GET count directly, so this pins
    /// the process-wide bound rather than trusting the fetchers' bookkeeping.
    #[tokio::test]
    async fn shared_get_limiter_bounds_peak_concurrent_gets_to_one() {
        use ravel_object_store::fault::{GateHandle, Occurrence};

        let (source, tenant_hash, seg_ref) = write_test_segment().await;
        let object_bytes = source
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("read back test segment")
            .data;
        let memory = MemoryStore::new();
        memory
            .put(
                &seg_ref.data_object_key,
                object_bytes.clone(),
                PutOptions::default(),
            )
            .await
            .expect("put segment object");
        let fault = Arc::new(FaultStore::new(memory, FaultPlan::default()));
        let gate: GateHandle = fault.hold(Op::Get, None, Occurrence::Always);
        let backend: Arc<dyn ObjectStoreBackend> = fault;

        let shared = Arc::new(crate::GetLimiter::new(1).expect("1 permit is valid"));
        let fetcher_a = SegmentFetcher::new(backend.clone()).with_get_limiter(shared.clone());
        let fetcher_b = SegmentFetcher::new(backend).with_get_limiter(shared);

        let seg_a = seg_ref.clone();
        let handle_a = tokio::spawn(async move { fetcher_a.fetch(tenant_hash, &seg_a, &[]).await });
        let seg_b = seg_ref.clone();
        let handle_b = tokio::spawn(async move { fetcher_b.fetch(tenant_hash, &seg_b, &[]).await });

        tokio::time::timeout(std::time::Duration::from_secs(30), gate.wait_until_held(1))
            .await
            .expect("one of the two fetches issues its GET within 30 s");

        // The other fetch's GET must never become in-flight while the shared
        // permit is held: if the shared limiter did not actually bound
        // concurrency, `wait_until_held(2)` would resolve well within this
        // window instead of timing out.
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(200),
                gate.wait_until_held(2)
            )
            .await
            .is_err(),
            "one shared permit must cap in-flight GETs at exactly 1, \
             not merely at more than 0"
        );
        assert_eq!(
            gate.held_count(),
            1,
            "one shared permit must cap in-flight GETs at exactly 1"
        );

        for id in gate.held() {
            assert!(gate.release(id), "held id must release");
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), gate.wait_until_held(1))
            .await
            .expect("releasing the first permit lets the second GET proceed within 30 s");
        assert_eq!(
            gate.held_count(),
            1,
            "the second GET must be the only one held once the first releases"
        );
        for id in gate.held() {
            assert!(gate.release(id), "held id must release");
        }

        let a = tokio::time::timeout(std::time::Duration::from_secs(30), handle_a)
            .await
            .expect("fetch a completes within 30 s")
            .expect("join fetch a")
            .expect("fetch a");
        let b = tokio::time::timeout(std::time::Duration::from_secs(30), handle_b)
            .await
            .expect("fetch b completes within 30 s")
            .expect("join fetch b")
            .expect("fetch b");
        assert_eq!(a.len(), 2);
        assert_eq!(b.len(), 2);
    }

    /// Control for [`shared_get_limiter_bounds_peak_concurrent_gets_to_one`]:
    /// the same two fetchers, but each with its OWN private limiter of 1
    /// permit rather than a shared one. Private pools do not add, so both
    /// GETs reach the store at once and peak in-flight is exactly 2 --
    /// proving the shared test's bound of 1 comes from sharing, not from some
    /// other serialization (object identity, a single-flight cache, tokio
    /// scheduling).
    #[tokio::test]
    async fn private_get_limiters_do_not_share_a_bound() {
        use ravel_object_store::fault::{GateHandle, Occurrence};

        let (source, tenant_hash, seg_ref) = write_test_segment().await;
        let object_bytes = source
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("read back test segment")
            .data;
        let memory = MemoryStore::new();
        memory
            .put(
                &seg_ref.data_object_key,
                object_bytes.clone(),
                PutOptions::default(),
            )
            .await
            .expect("put segment object");
        let fault = Arc::new(FaultStore::new(memory, FaultPlan::default()));
        let gate: GateHandle = fault.hold(Op::Get, None, Occurrence::Always);
        let backend: Arc<dyn ObjectStoreBackend> = fault;

        let fetcher_a = SegmentFetcher::new(backend.clone()).with_max_concurrent_gets(1);
        let fetcher_b = SegmentFetcher::new(backend).with_max_concurrent_gets(1);

        let seg_a = seg_ref.clone();
        let handle_a = tokio::spawn(async move { fetcher_a.fetch(tenant_hash, &seg_a, &[]).await });
        let seg_b = seg_ref.clone();
        let handle_b = tokio::spawn(async move { fetcher_b.fetch(tenant_hash, &seg_b, &[]).await });

        tokio::time::timeout(std::time::Duration::from_secs(30), gate.wait_until_held(2))
            .await
            .expect("two independently-limited fetchers both reach the store within 30 s");
        assert_eq!(
            gate.held_count(),
            2,
            "two private 1-permit limiters admit exactly 2 concurrent GETs, not 1"
        );

        for id in gate.held() {
            assert!(gate.release(id), "held id must release");
        }
        let a = tokio::time::timeout(std::time::Duration::from_secs(30), handle_a)
            .await
            .expect("fetch a completes within 30 s")
            .expect("join fetch a")
            .expect("fetch a");
        let b = tokio::time::timeout(std::time::Duration::from_secs(30), handle_b)
            .await
            .expect("fetch b completes within 30 s")
            .expect("join fetch b")
            .expect("fetch b");
        assert_eq!(a.len(), 2);
        assert_eq!(b.len(), 2);
    }

    /// ADR-0044: accounting must be pure observation. The accounted and
    /// unaccounted entry points must fetch identical bytes and decode
    /// identical samples -- including the NaN bit pattern in
    /// "chaotic_metric" -- with counting the only added work.
    #[tokio::test]
    async fn fetch_soa_accounted_matches_unaccounted_fetch_bit_for_bit() {
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let fetcher = SegmentFetcher::new(backend);

        let (mut plain, plain_stats) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch_soa");
        let accounting = QueryAccounting::new();
        let (mut accounted, accounted_stats) = fetcher
            .fetch_soa_accounted(tenant_hash, &seg_ref, &[], &accounting)
            .await
            .expect("fetch_soa_accounted");

        plain.sort_by_key(|s| s.series_id.0);
        accounted.sort_by_key(|s| s.series_id.0);

        assert_eq!(plain_stats, accounted_stats);
        assert_eq!(plain.len(), accounted.len());
        for (p, a) in plain.iter().zip(accounted.iter()) {
            assert_eq!(p.series_id, a.series_id);
            assert_eq!(p.labels, a.labels);
            assert_eq!(p.timestamps, a.timestamps);
            assert_eq!(p.values.len(), a.values.len());
            for (pv, av) in p.values.iter().zip(a.values.iter()) {
                assert_eq!(
                    pv.to_bits(),
                    av.to_bits(),
                    "sample bit patterns must match exactly, NaN included"
                );
            }
        }

        let snapshot = accounting.snapshot();
        assert!(
            snapshot.segments_opened > 0,
            "the accounted path must have actually recorded counters"
        );
    }

    /// A simple int-counts native histogram varying only by `count`/`sum`, so
    /// two samples in one series are structurally distinct and their round-trip
    /// is unambiguous.
    fn hist_value(count: u64, sum: f64) -> HistogramValue {
        HistogramValue {
            scale: 2,
            zero_threshold: 1e-9,
            sum: Some(sum),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: 0,
                count,
                positive: vec![count],
                negative: vec![],
            },
            reset_hint: ResetHint::Unknown,
        }
    }

    /// A histogram of one positive span holding `positive`'s buckets.
    fn wide_hist_value(positive: Vec<u64>, sum: f64) -> HistogramValue {
        HistogramValue {
            scale: 2,
            zero_threshold: 1e-9,
            sum: Some(sum),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: u32::try_from(positive.len()).expect("span length"),
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: 0,
                count: positive.iter().sum(),
                positive,
                negative: vec![],
            },
            reset_hint: ResetHint::Unknown,
        }
    }

    fn hist_series(metric: &str, samples: Vec<HistogramSample>) -> SeriesInputV3 {
        let label_set = labels(metric);
        let tenant_id = ravel_types::TenantId::new("t".to_string());
        let series_id =
            ravel_types::SeriesId::compute(&tenant_id, metric, &label_set).expect("series id");
        SeriesInputV3 {
            series_id,
            labels: label_set,
            value_kind: ravel_segment::ValueKind::Histogram,
            values: SeriesValues::Histogram(samples),
        }
    }

    fn scalar_series_v3(metric: &str, samples: &[(i64, f64)]) -> SeriesInputV3 {
        let label_set = labels(metric);
        let tenant_id = ravel_types::TenantId::new("t".to_string());
        let series_id =
            ravel_types::SeriesId::compute(&tenant_id, metric, &label_set).expect("series id");
        SeriesInputV3 {
            series_id,
            labels: label_set,
            value_kind: ravel_segment::ValueKind::Scalar,
            values: SeriesValues::Scalar(
                samples
                    .iter()
                    .map(|(ts_ns, value)| ravel_types::Sample {
                        ts_ns: *ts_ns,
                        value: *value,
                    })
                    .collect(),
            ),
        }
    }

    /// Writes a real HIST_PAGES segment (via `write_histograms`) carrying one
    /// histogram-kind series and one scalar-kind series, puts it on a
    /// `MemoryStore`, and returns a matching L0 `SegmentRef`.
    async fn write_histogram_test_segment() -> (Arc<MemoryStore>, TenantHash, SegmentRef) {
        let tenant_hash = TenantHash([9u8; 16]);
        let writer_id = Uuid::from_u128(2);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        const NS: i64 = 1_000_000_000;
        let hist = hist_series(
            "hist_metric",
            vec![
                HistogramSample {
                    ts_ns: 1_000 * NS,
                    value: hist_value(3, 6.0),
                },
                HistogramSample {
                    ts_ns: 1_001 * NS,
                    value: hist_value(5, 11.0),
                },
            ],
        );
        let scalar = scalar_series_v3("scalar_metric", &[(1_000 * NS, 1.0), (1_001 * NS, 2.0)]);
        let written = SegmentWriter::write_histograms(vec![hist, scalar], identity, bounds)
            .expect("write histogram segment");

        let store = Arc::new(MemoryStore::new());
        let key = "test/hist-segment.rseg";
        store
            .put(key, written.bytes.clone(), PutOptions::default())
            .await
            .expect("put segment object");

        let seg_ref = SegmentRef {
            data_object_key: key.to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 77,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (store, tenant_hash, seg_ref)
    }

    #[tokio::test]
    async fn fetch_histograms_round_trips_hist_pages_and_skips_scalar() {
        let (store, tenant_hash, seg_ref) = write_histogram_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let fetcher = SegmentFetcher::new(backend);

        // The histogram path returns only the histogram-kind series, with its
        // samples decoded from HIST_PAGES back to the exact input values.
        let hist = fetcher
            .fetch_histograms(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch_histograms");
        assert_eq!(hist.len(), 1, "only the histogram-kind series is returned");
        let series = &hist[0];
        assert_eq!(series.labels, labels("hist_metric"));
        assert_eq!(series.created_unix_ns, seg_ref.created_unix_ns);
        const NS: i64 = 1_000_000_000;
        assert_eq!(series.timestamps, vec![1_000 * NS, 1_001 * NS]);
        assert_eq!(series.values, vec![hist_value(3, 6.0), hist_value(5, 11.0)]);

        // The scalar path is the mirror image: it returns only the scalar-kind
        // series and never the histogram one.
        let (scalar, _stats) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch_soa");
        assert_eq!(scalar.len(), 1, "only the scalar-kind series is returned");
        assert_eq!(scalar[0].labels, labels("scalar_metric"));
    }

    /// Writes a real sparse (>= 4096-series) v5 RSEG object. Above the
    /// threshold `SegmentWriter::write` emits the SERIES_IDX + chunked
    /// SERIES_META sections (ADR-0026), so `SERIES_META` (kind 6) is absent and
    /// the fetcher sees a sparse object. `samples_per` scalar samples per series
    /// keep the TS/VAL page sections large relative to the catalog, so the
    /// catalog-probe path's byte win is unambiguous. Returns the object bytes
    /// and a matching L0 `SegmentRef`.
    async fn write_sparse_test_segment(
        n_series: usize,
        samples_per: usize,
    ) -> (Bytes, TenantHash, SegmentRef) {
        write_sparse_labelled_segment(n_series, samples_per, &[]).await
    }

    /// [`write_sparse_test_segment`] with every series also carrying `extra`.
    async fn write_sparse_labelled_segment(
        n_series: usize,
        samples_per: usize,
        extra: &[(&str, &str)],
    ) -> (Bytes, TenantHash, SegmentRef) {
        let tenant_hash = TenantHash([5u8; 16]);
        let writer_id = Uuid::from_u128(3);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        const NS: i64 = 1_000_000_000;
        let mut inputs = Vec::with_capacity(n_series);
        for i in 0..n_series {
            let metric = format!("sparse_metric_{i}");
            let samples: Vec<(i64, f64)> = (0..samples_per)
                .map(|j| {
                    // Incompressible values: a bit-mixed pattern per (series,
                    // sample) so every VAL page falls back to raw f64 rather than
                    // an ALP / GCD-delta-FOR / Gorilla page. Under v7's per-page
                    // codec selection a smoothly-varying value stream compresses
                    // to almost nothing, which would shrink the object below the
                    // sparse-probe floor and, worse, leave the fixed-size catalog
                    // dominating the object so the catalog-probe read (which
                    // fetches the whole catalog) would no longer be a fraction of
                    // it. Keeping the pages genuinely large is what makes "probe
                    // reads far less than the whole object" a real property.
                    let bits = (i as u64)
                        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                        .wrapping_add((j as u64).wrapping_mul(0xC2B2_AE3D_27D4_EB4F));
                    ((1_000 + j as i64) * NS, f64::from_bits(bits))
                })
                .collect();
            let mut input = series(&metric, &samples);
            if !extra.is_empty() {
                let mut all = vec![Label {
                    name: "__name__".to_string(),
                    value: metric.clone(),
                }];
                all.extend(extra.iter().map(|(name, value)| Label {
                    name: (*name).to_string(),
                    value: (*value).to_string(),
                }));
                let label_set = LabelSet::new(all).expect("valid labels");
                input.series_id = ravel_types::SeriesId::compute(
                    &TenantId::new("t".to_string()),
                    &metric,
                    &label_set,
                )
                .expect("series id");
                input.labels = label_set;
            }
            inputs.push(input);
        }
        let written = SegmentWriter::write(inputs, identity, bounds).expect("write sparse segment");

        let seg_ref = SegmentRef {
            data_object_key: "test/sparse-segment.rseg".to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 99,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (written.bytes, tenant_hash, seg_ref)
    }

    /// Puts `bytes` on a fresh `MemoryStore` wrapped in an `InstrumentedStore`,
    /// returning a fetcher over it plus the shared metrics handle. The metrics
    /// count exactly the GET calls and bytes the fetcher issued.
    async fn metered_fetcher(
        key: &str,
        bytes: Bytes,
    ) -> (SegmentFetcher, Arc<ravel_object_store::StoreMetrics>) {
        let memory = MemoryStore::new();
        memory
            .put(key, bytes, PutOptions::default())
            .await
            .expect("put sparse object");
        let instrumented = Arc::new(ravel_object_store::InstrumentedStore::new(memory));
        let metrics = instrumented.metrics();
        let backend: Arc<dyn ObjectStoreBackend> = instrumented;
        (SegmentFetcher::new(backend), metrics)
    }

    /// A matcher-pruned read of a sparse (>= 4096-series) v5 segment
    /// fetches only the catalog sections (LABEL_DICT + SERIES_IDS + SERIES_IDX +
    /// SERIES_META_CHUNKS) plus the matched series' pages, instead of a
    /// whole-object GET. The probe read moves far fewer bytes than the object
    /// size, and returns exactly the matched series' samples.
    #[tokio::test]
    async fn sparse_segment_uses_catalog_probe_path_not_whole_object() {
        // 4096 series (the sparse-emission threshold) each with 32 raw-f64
        // samples: enough page bytes that the object clears the probe floor and
        // the whole-catalog probe stays a small fraction of it under v7's
        // codecs.
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        let object_size = seg_ref.object_size;
        assert!(
            object_size > SPARSE_PROBE_MIN_OBJECT_SIZE,
            "sparse test object ({object_size} B) must exceed the probe-path floor"
        );

        // Matcher pins one metric, so only its series' pages should be fetched.
        let matchers = [LabelMatcher::equal("__name__", "sparse_metric_2000")];
        let (fetcher, metrics) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
        // The whole-object path reads an object whole on its first GET when its size is at
        // or below `whole_object_threshold` (default 512 KiB); this test's
        // sparse object is smaller than that, so without disabling it here the
        // first GET alone would already cover the whole object and the
        // catalog-probe path below would correctly find nothing left to fetch
        // -- exercising the whole-object optimization instead of the one this test is
        // for. Disable it so the first GET stays a footer tail read and this
        // test isolates the catalog-probe path on its own.
        let fetcher = fetcher.with_whole_object_threshold(0);
        let (soa, _stats) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &matchers)
            .await
            .expect("fetch_soa probe path");

        assert_eq!(soa.len(), 1, "exactly the matched series is returned");
        assert_eq!(soa[0].labels, labels("sparse_metric_2000"));
        assert_eq!(soa[0].timestamps.len(), 32);
        assert_eq!(soa[0].values.len(), 32);

        let probe = metrics.snapshot().get;
        // The probe path never GETs the whole object: its total bytes stay well
        // under the object size (catalog sections + one series' pages + the
        // 64 KiB footer suffix), where the whole-object fallback would move at
        // least `object_size` bytes in one GET.
        assert!(
            probe.bytes < object_size,
            "probe path moved {} B, must be under the {object_size} B object",
            probe.bytes
        );
        assert!(
            probe.bytes < object_size / 2,
            "probe path ({} B) should be far under half the object ({object_size} B)",
            probe.bytes
        );
    }

    /// On the sparse catalog-probe path an all-positive-equality selector
    /// takes `decode_catalog_v5_chunked_matching` (issue #3511), and a regex
    /// selector keeps the unpruned `decode_catalog_v5_chunked`. Asserted on
    /// `label_sets_materialized`: the pruned decode builds a label set only for
    /// the matched series (1), the unpruned one for every series (4096), and an
    /// equality on a value absent from LABEL_DICT builds none. The equality and
    /// the same-series regex return identical series and samples.
    ///
    /// FLIP: call `decode_catalog_v5_chunked` unconditionally in
    /// `decode_chunked_catalog` and the equality fetcher's count reads 4096,
    /// not 1.
    #[tokio::test]
    async fn sparse_probe_prunes_positive_equality_and_keeps_regex_unpruned() {
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        let key = seg_ref.data_object_key.clone();
        let eq = [LabelMatcher::equal("__name__", "sparse_metric_2000")];
        let re = [LabelMatcher::regex("__name__", "sparse_metric_2000").expect("regex")];
        let absent = [LabelMatcher::equal("__name__", "sparse_metric_absent")];

        let mut results = Vec::new();
        for matchers in [&eq[..], &re[..], &absent[..]] {
            let (fetcher, _metrics) = metered_fetcher(&key, bytes.clone()).await;
            let fetcher = fetcher.with_whole_object_threshold(0);
            let accounting = QueryAccounting::new();
            let (loc, total, _etag, _regions) = fetcher
                .open_segment(tenant_hash, &seg_ref, &accounting)
                .await
                .expect("open segment");
            assert!(
                fetcher
                    .sparse_probe_qualifies(&loc.footer, total, matchers)
                    .is_some(),
                "{matchers:?} takes the sparse catalog-probe path"
            );
            let (soa, _stats) = fetcher
                .fetch_soa(tenant_hash, &seg_ref, matchers)
                .await
                .expect("fetch_soa");
            results.push((soa, fetcher.label_sets_materialized()));
        }
        let [(soa_eq, mat_eq), (soa_re, mat_re), (soa_absent, mat_absent)] =
            <[_; 3]>::try_from(results).expect("three runs");

        assert_eq!(mat_eq, 1, "the pruned decode materializes the match only");
        assert_eq!(mat_re, 4096, "the regex keeps the unpruned decode");
        assert_eq!(mat_absent, 0, "an absent value materializes nothing");

        assert_eq!(soa_eq.len(), 1);
        assert_eq!(soa_eq[0].labels, labels("sparse_metric_2000"));
        assert_eq!(soa_re.len(), 1);
        assert_eq!(soa_eq[0].series_id, soa_re[0].series_id);
        assert_eq!(soa_eq[0].labels, soa_re[0].labels);
        assert_eq!(soa_eq[0].timestamps, soa_re[0].timestamps);
        let bits = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        assert_eq!(bits(&soa_eq[0].values), bits(&soa_re[0].values));
        assert_eq!(soa_eq[0].timestamps.len(), 32);
        assert!(soa_absent.is_empty(), "an absent value selects no series");
    }

    /// A selector holding an equality prunes the chunked decode by it whatever
    /// else it holds, and the matchers left over are applied afterwards: each
    /// selector below returns the series and samples it returns with its
    /// equalities written as regexes, which keeps the unpruned decode.
    ///
    /// FLIPS: pruning only when every matcher is an equality materializes
    /// 4,096 label sets for the first selector instead of one; returning the
    /// decode unfiltered gives every series of the part to a selector without
    /// an equality.
    #[tokio::test]
    async fn a_mixed_selector_prunes_a_chunked_catalog_to_the_same_answer() {
        const JOB: (&str, &str) = ("job", "api");
        let (bytes, tenant_hash, seg_ref) = write_sparse_labelled_segment(4096, 32, &[JOB]).await;
        let eq = LabelMatcher::equal;
        let re = |name: &str, pattern: &str| LabelMatcher::regex(name, pattern).expect("regex");
        let one = "sparse_metric_2000";
        // The selector, its series, and the series its equalities leave.
        let cases = [
            (vec![eq("__name__", one), re("job", "a.*")], 1, 1),
            (vec![eq("__name__", one), eq("absent", "")], 1, 1),
            (
                vec![eq("__name__", one), LabelMatcher::not_equal("job", "api")],
                0,
                1,
            ),
            (
                vec![eq("job", "api"), re("__name__", "sparse_metric_200.")],
                10,
                4096,
            ),
            (vec![eq("__name__", "ghost"), re("job", "a.*")], 0, 0),
        ];
        for (mixed, series, left) in cases {
            let no_equality: Vec<LabelMatcher> = mixed
                .iter()
                .map(|m| match m.op {
                    MatchOp::Eq if !m.value.is_empty() => re(&m.name, &m.value),
                    _ => m.clone(),
                })
                .collect();
            let mut answers = Vec::new();
            for (matchers, built) in [(&mixed, left), (&no_equality, 4096)] {
                let (fetcher, _metrics) =
                    metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
                let fetcher = fetcher.with_whole_object_threshold(0);
                let accounting = QueryAccounting::new();
                let (loc, total, _etag, _regions) = fetcher
                    .open_segment(tenant_hash, &seg_ref, &accounting)
                    .await
                    .expect("open segment");
                assert!(
                    fetcher
                        .sparse_probe_qualifies(&loc.footer, total, matchers)
                        .is_some(),
                    "{matchers:?} takes the sparse catalog-probe path"
                );
                let (soa, _stats) = fetcher
                    .fetch_soa(tenant_hash, &seg_ref, matchers)
                    .await
                    .expect("fetch_soa");
                assert_eq!(soa.len(), series, "{matchers:?}");
                assert_eq!(fetcher.label_sets_materialized(), built, "{matchers:?}");
                answers.push(
                    soa.into_iter()
                        .map(|s| {
                            let bits: Vec<u64> = s.values.iter().map(|v| v.to_bits()).collect();
                            (s.series_id, s.labels, s.timestamps, bits)
                        })
                        .collect::<Vec<_>>(),
                );
            }
            assert_eq!(answers[0], answers[1], "{mixed:?}");
        }
    }

    /// Every GET the RSEG fetcher issues is timed under the phase its
    /// `PhaseAccounting` charges (issue #2976): the footer read under plan, the
    /// sparse catalog probe under probe, the page reads under scan, and none
    /// unattributed.
    ///
    /// FLIP: dropping the `in_get_phase` on `fetch_pages` leaves the page
    /// GETs outside every phase scope, so scan reads 0 and unattributed reads
    /// the scan count.
    #[tokio::test]
    async fn rseg_gets_are_timed_under_their_accounted_phases() {
        use ravel_object_store::get_latency::GetPhase;

        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        let matchers = [LabelMatcher::equal("__name__", "sparse_metric_2000")];
        let (fetcher, metrics) = metered_fetcher(&seg_ref.data_object_key, bytes).await;
        let fetcher = fetcher.with_whole_object_threshold(0);
        let accounting = PhaseAccounting::new();
        let (soa, _stats) = fetcher
            .fetch_soa_phase_accounted(tenant_hash, &seg_ref, &matchers, &accounting)
            .await
            .expect("fetch_soa probe path");
        assert_eq!(soa.len(), 1);

        let snap = accounting.snapshot();
        let want = [
            0,
            snap.plan.s3_requests(AccountedOp::Get),
            snap.probe.s3_requests(AccountedOp::Get),
            snap.scan.s3_requests(AccountedOp::Get),
            0,
        ];
        assert!(
            want[1..4].iter().all(|n| *n > 0),
            "every phase read: {want:?}"
        );
        let latency = metrics.get_latency().snapshot();
        let got = GetPhase::ALL.map(|phase| latency.phase(phase).ok_count());
        assert_eq!(got, want, "resolve, plan, probe, scan, unattributed");
    }

    /// Issue #3481: a series listing's read of an object issues the GETs a
    /// series fetch issues, phase for phase and byte for byte, whether the
    /// object is decoded or skipped, because the SERIES_IDS read rides in the
    /// catalog's single GET. Run over a chunked catalog that takes the sparse
    /// probe (4,096 series) and over a SERIES_META catalog (1,000 series),
    /// both opened from a footer tail. A SERIES_IDS read of its own costs a
    /// decoded chunked object a second probe GET.
    #[tokio::test]
    async fn a_series_listing_read_issues_the_gets_of_a_series_fetch() {
        fn gets(accounting: &PhaseAccounting) -> [u64; 4] {
            let snap = accounting.snapshot();
            [
                snap.plan.s3_requests(AccountedOp::Get),
                snap.plan.s3_bytes(AccountedOp::Get),
                snap.probe.s3_requests(AccountedOp::Get),
                snap.probe.s3_bytes(AccountedOp::Get),
            ]
        }
        let matchers = [LabelMatcher::regex("__name__", "sparse_metric_.*").expect("valid regex")];
        for n_series in [4096, 1000] {
            let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(n_series, 32).await;
            let (fetcher, _) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
            let fetcher = fetcher.with_whole_object_threshold(0);
            let fetched_accounting = PhaseAccounting::new();
            let fetched = fetcher
                .fetch_series_phase_accounted(tenant_hash, &seg_ref, &matchers, &fetched_accounting)
                .await
                .expect("fetch series");
            assert_eq!(fetched.len(), n_series);
            let want = gets(&fetched_accounting);
            if n_series == 4096 {
                assert!(want[2] > 0, "the chunked catalog is a probe GET: {want:?}");
            }
            for seen in [false, true] {
                let (fetcher, _) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
                let fetcher = fetcher.with_whole_object_threshold(0);
                let accounting = PhaseAccounting::new();
                let listed = fetcher
                    .list_series_phase_accounted(
                        tenant_hash,
                        &seg_ref,
                        &matchers,
                        &accounting,
                        &|_: &[SeriesId]| seen,
                    )
                    .await
                    .expect("list series");
                match listed {
                    ListedObject::AllSeen => assert!(seen, "{n_series} series"),
                    ListedObject::Decoded { ids, entries } => {
                        assert!(!seen, "{n_series} series");
                        assert_eq!(ids.len(), n_series);
                        assert_eq!(entries, fetched);
                    }
                }
                assert_eq!(
                    gets(&accounting),
                    want,
                    "{n_series} series, all seen: {seen}"
                );
            }
        }
    }

    /// `decode_sparse_catalog` charges the bytes the chunked catalog actually
    /// inflates to, not the stored frames' length its footer descriptor
    /// records, and that reservation rides with the decoded entries after the
    /// fetched regions are gone.
    ///
    /// SERIES_META_CHUNKS carries no section-level compression, so its footer
    /// `uncompressed_len` IS the stored (zstd) frame bytes, while the decoder
    /// inflates every frame and materializes all 4096 entries. The exact
    /// figures below are the fixture's, and they are what makes the
    /// distinction visible: the compressed-size reservation is a small
    /// fraction of the real one. `frame_uncompressed_len` comes from the
    /// writer's chunk-frame encoding, not from zstd, so it does not move with
    /// the compressor.
    ///
    /// FLIP: ignore `meta_chunks_inflated` in `catalog_decode_len` (take the
    /// `_ =>` arm for SERIES_META_CHUNKS too, which is the pre-fix code) and
    /// the reserved figure drops to `SPARSE_STORED_CATALOG_LEN`, failing the
    /// first assertion with `left: 151466, right: 233223`.
    #[tokio::test]
    async fn sparse_catalog_decode_reserves_its_output() {
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        let (fetcher, _metrics) = metered_fetcher(&seg_ref.data_object_key, bytes).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 30));
        let fetcher = fetcher
            .with_whole_object_threshold(0)
            .with_memory_budget(budget.clone());
        let accounting = QueryAccounting::new();
        let matchers = [LabelMatcher::equal("__name__", "sparse_metric_2000")];

        let (loc, total, etag, mut regions) = fetcher
            .open_segment(tenant_hash, &seg_ref, &accounting)
            .await
            .expect("open segment");
        let sparse = fetcher
            .sparse_probe_qualifies(&loc.footer, total, &matchers)
            .expect("the fixture takes the sparse catalog-probe path");

        // `decode_sparse_catalog` rather than `decode_selected`: this is the
        // reservation as taken, before the matcher filter shrinks it
        // (`shrink_to_retained`, pinned by
        // `sparse_catalog_reservation_shrinks_to_the_retained_entries`).
        let decoded = fetcher
            .decode_sparse_catalog(
                &seg_ref,
                tenant_hash,
                &loc,
                &etag,
                &mut regions,
                &sparse,
                &[],
                &accounting,
                &DictionaryProbeGates::default(),
                CatalogUse::Samples,
            )
            .await
            .expect("decode sparse catalog");
        assert_eq!(decoded.len(), 4096, "every series in the chunked catalog");
        assert_eq!(
            declared_catalog_len(&loc.footer),
            SPARSE_STORED_CATALOG_LEN,
            "the footer figure the pre-fix reservation used"
        );

        drop(regions);
        assert_eq!(
            budget.reserved(),
            SPARSE_INFLATED_CATALOG_LEN,
            "the inflated chunk frames stay charged with the entries"
        );
        // The other three catalog sections are stored uncompressed, so the
        // whole gap between the two totals is SERIES_META_CHUNKS alone.
        let chunks_stored = loc
            .footer
            .sections
            .iter()
            .find(|s| s.kind == SECTION_SERIES_META_CHUNKS)
            .expect("the fixture is chunked")
            .uncompressed_len;
        assert_eq!(chunks_stored, SPARSE_STORED_META_CHUNKS_LEN);
        let chunks_inflated =
            SPARSE_INFLATED_CATALOG_LEN - (SPARSE_STORED_CATALOG_LEN - chunks_stored);
        assert_eq!(
            chunks_inflated, SPARSE_INFLATED_META_CHUNKS_LEN,
            "the whole difference is the chunk frames"
        );
        assert!(
            chunks_inflated > chunks_stored * 10,
            "the stored frames understate what they inflate to ten times over: \
             {chunks_inflated} against {chunks_stored}"
        );
        drop(decoded);
        assert_eq!(budget.reserved(), 0);
    }

    /// The gate's decision rule, driven synchronously with `K = 2`: at most
    /// `K` two-step probes in flight before the decision, at most `2K - 1`
    /// started, the first `K` completions decide, exactly half dropped keeps
    /// the gate on, and a ticket dropped without `finish` completes as a
    /// probe that did not drop its object.
    #[test]
    fn dictionary_probe_gate_decides_on_the_first_k_probes() {
        let gate = DictionaryProbeGate::new(2);
        let first = gate.begin(true).expect("first probe");
        let second = gate.begin(true).expect("second probe");
        assert!(
            gate.begin(true).is_none(),
            "K probes in flight refuse a third"
        );
        first.finish(true);
        let third = gate.begin(false).expect("one completion admits one more");
        assert!(gate.begin(true).is_none(), "K in flight again");
        second.finish(false);
        assert_eq!(
            gate.stats(),
            DictionaryProbeStats {
                segments_pruned_by_dictionary: 1,
                segments_probed_two_step: 2,
                switched_off: false,
            },
            "one of the first two dropped: exactly half keeps the gate on"
        );
        third.finish(true);
        let later = gate.begin(true).expect("a decided gate that stayed on");
        drop(later);
        assert_eq!(
            gate.stats(),
            DictionaryProbeStats {
                segments_pruned_by_dictionary: 2,
                segments_probed_two_step: 3,
                switched_off: false,
            },
            "the held-dictionary probe paid no GET and is not counted"
        );

        let gate = DictionaryProbeGate::new(2);
        let kept = gate.begin(true).expect("first probe");
        let abandoned = gate.begin(true).expect("second probe");
        kept.finish(false);
        drop(abandoned);
        assert_eq!(
            gate.stats(),
            DictionaryProbeStats {
                segments_pruned_by_dictionary: 0,
                segments_probed_two_step: 2,
                switched_off: true,
            },
            "the dropped ticket completed the first K as not-dropped"
        );
        assert!(gate.begin(true).is_none(), "a switched-off gate refuses");
    }

    /// A sparse L0 fetch that takes the two-step probe on the ranged path
    /// spends the whole per-segment bound and no more: the footer tail, the
    /// footer chase, LABEL_DICT alone, the other three catalog sections, and
    /// `MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT` page-range GETs for a selection
    /// of eight runs. A dictionary miss stops after the third GET.
    #[tokio::test]
    async fn sparse_l0_two_step_fetch_meets_the_per_segment_bound() {
        let (bytes, tenant_hash, seg_ref) =
            write_sparse_labelled_segment(4096, 32, &[("job", "api")]).await;
        let name =
            LabelMatcher::regex("__name__", "sparse_metric_(100|1000|2000|3000)".to_string())
                .expect("regex");
        for (job, want_series, want_gets, want_pruned) in [
            ("api", 4, MAX_GETS_PER_L0_SEGMENT_FETCH, 0),
            ("absent", 0, 3, 1),
        ] {
            let matchers = [LabelMatcher::equal("job", job), name.clone()];
            let (fetcher, metrics) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
            let fetcher = fetcher
                .with_whole_object_threshold(0)
                .with_suffix_len(16)
                .with_coalesce_gap(0);
            let accounting = PhaseAccounting::new();
            accounting.dictionary_probe().arm([&matchers[..]], 8, false);
            let (soa, _stats) = fetcher
                .fetch_soa_phase_accounted(tenant_hash, &seg_ref, &matchers, &accounting)
                .await
                .expect("fetch");
            assert_eq!(soa.len(), want_series, "job={job}: series");
            assert_eq!(
                accounting.dictionary_probe().stats(),
                DictionaryProbeStats {
                    segments_pruned_by_dictionary: want_pruned,
                    segments_probed_two_step: 1,
                    switched_off: false,
                },
                "job={job}: the two-step probe ran"
            );
            let gets = metrics.snapshot().get.calls;
            assert_eq!(gets, want_gets, "job={job}: GETs");
            assert!(gets <= MAX_GETS_PER_L0_SEGMENT_FETCH, "job={job}");
        }
    }

    /// A two-step probe on an object whose LABEL_DICT is already held reads
    /// the dictionary with no GET, so a miss counts as pruned and not as
    /// probed two-step.
    #[tokio::test]
    async fn a_held_dictionary_is_not_counted_as_probed_two_step() {
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        let (fetcher, metrics) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
        let fetcher = fetcher.with_whole_object_threshold(0);
        let accounting = QueryAccounting::new();
        let matchers = [LabelMatcher::equal("__name__", "sparse_metric_absent")];
        let (loc, total, etag, mut regions) = fetcher
            .open_segment(tenant_hash, &seg_ref, &accounting)
            .await
            .expect("open segment");
        let sparse = fetcher
            .sparse_probe_qualifies(&loc.footer, total, &matchers)
            .expect("the fixture takes the sparse catalog-probe path");
        let (dict_off, dict_len) = sparse.label_dict;
        let dict_end = usize::try_from(dict_off + dict_len).expect("in memory");
        let dict_off_usize = usize::try_from(dict_off).expect("in memory");
        regions.insert(dict_off, bytes.slice(dict_off_usize..dict_end));
        let gates = DictionaryProbeGates::default();
        gates.arm([&matchers[..]], 8, false);
        let gets_before = metrics.snapshot().get.calls;
        let decoded = fetcher
            .decode_sparse_catalog(
                &seg_ref,
                tenant_hash,
                &loc,
                &etag,
                &mut regions,
                &sparse,
                &matchers,
                &accounting,
                &gates,
                CatalogUse::Samples,
            )
            .await
            .expect("decode sparse catalog");
        assert!(
            decoded.entries.is_empty(),
            "the dictionary drops the object"
        );
        assert_eq!(metrics.snapshot().get.calls, gets_before, "no GET");
        assert_eq!(
            gates.stats(),
            DictionaryProbeStats {
                segments_pruned_by_dictionary: 1,
                segments_probed_two_step: 0,
                switched_off: false,
            }
        );
    }

    /// A SERIES_IDX whose bytes fail their section crc32c does not set the
    /// catalog charge: the reservation falls back to the footer figure and the
    /// decode reports the corruption, rather than an inflated charge read from
    /// the corrupt directory refusing the read as a retryable budget error.
    ///
    /// The flipped byte is the high byte of chunk 0's `frame_uncompressed_len`,
    /// so the corrupt directory still parses and claims a frame at the section
    /// ceiling, far over the 1 MiB budget that fits the honest charge.
    ///
    /// FLIP: drop the crc32c check in `meta_chunks_inflated_len` and the read
    /// fails with `FetchMemoryExhausted { requested: 1073963752, .. }` instead.
    #[tokio::test]
    async fn corrupt_series_idx_is_corrupt_data_not_a_budget_refusal() {
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        let (clean, _metrics) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
        let (loc, _total, _etag, _regions) = clean
            .open_segment(tenant_hash, &seg_ref, &QueryAccounting::new())
            .await
            .expect("open the clean segment");
        let idx = loc
            .footer
            .sections
            .iter()
            .find(|s| s.kind == SECTION_SERIES_IDX)
            .expect("the fixture is chunked");
        assert_eq!(idx.comp, COMPRESSION_NONE);
        let idx_start = usize::try_from(idx.offset).expect("offset fits");
        let at = |pos: usize| idx_start + pos;
        let sparse_count =
            u32::from_le_bytes(bytes[at(12)..at(16)].try_into().expect("four bytes")) as usize;
        // version, flags and reserved (4), stride, series_count and
        // sparse_count (12), 36 bytes per sparse entry, chunk_stride and
        // chunk_count (8), then chunk 0's frame_offset and frame_stored_len
        // (16) before its frame_uncompressed_len.
        let high_byte = at(16 + sparse_count * 36 + 8 + 16 + 7);
        let mut corrupted = bytes.to_vec();
        corrupted[high_byte] ^= 0x01;

        let (fetcher, _metrics) =
            metered_fetcher(&seg_ref.data_object_key, Bytes::from(corrupted)).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 20));
        assert!(SPARSE_INFLATED_CATALOG_LEN < budget.limit());
        let fetcher = fetcher
            .with_whole_object_threshold(0)
            .with_memory_budget(budget.clone());
        let accounting = QueryAccounting::new();
        let matchers = [LabelMatcher::equal("__name__", "sparse_metric_2000")];
        let (loc, total, etag, mut regions) = fetcher
            .open_segment(tenant_hash, &seg_ref, &accounting)
            .await
            .expect("the footer is intact");
        let err = fetcher
            .decode_selected(
                &seg_ref,
                tenant_hash,
                &loc,
                total,
                &etag,
                &mut regions,
                &matchers,
                &accounting,
                &DictionaryProbeGates::default(),
            )
            .await
            .err()
            .expect("a corrupt SERIES_IDX fails the decode");
        match err {
            FetchError::Corrupt {
                source: ravel_segment::SegmentError::SectionCrcMismatch,
                ..
            } => {}
            other => panic!("expected FetchError::Corrupt(SectionCrcMismatch), got {other:?}"),
        }
        drop(regions);
        assert_eq!(budget.reserved(), 0);
    }

    /// Sum of the fixture's catalog-section `uncompressed_len` as the footer
    /// records them, with SERIES_META_CHUNKS counted at its STORED frame
    /// length. This is what the pre-fix `catalog_decode_len` reserved.
    const SPARSE_STORED_CATALOG_LEN: u64 = 151_466;

    /// The same sum with SERIES_META_CHUNKS counted at the chunk directory's
    /// summed `frame_uncompressed_len`: what `decode_catalog_v5_chunked`
    /// really inflates and materializes.
    const SPARSE_INFLATED_CATALOG_LEN: u64 = 233_223;

    /// SERIES_META_CHUNKS alone, as its footer descriptor records it: the
    /// stored zstd frames.
    const SPARSE_STORED_META_CHUNKS_LEN: u64 = 8_599;

    /// SERIES_META_CHUNKS alone, inflated: the chunk directory's summed
    /// `frame_uncompressed_len`.
    const SPARSE_INFLATED_META_CHUNKS_LEN: u64 = 90_356;

    /// After the matchers have run, the catalog reservation is exchanged for
    /// one sized to the entries that survived, so a single-series query does
    /// not hold the whole 4096-series catalog's charge through its page
    /// fetches.
    ///
    /// The retained figure is spelled out from the fixture rather than read
    /// back from `retained_catalog_len`: one entry, one `__name__` label whose
    /// name is 8 bytes and whose value `sparse_metric_2000` is 18, and one run
    /// (an L0 write).
    ///
    /// FLIP: drop the `shrink_to_retained` call at the end of
    /// `decode_selected` and the reserved figure stays at
    /// `SPARSE_INFLATED_CATALOG_LEN`, failing the assertion below with
    /// `left: 233223, right: 330`.
    #[tokio::test]
    async fn sparse_catalog_reservation_shrinks_to_the_retained_entries() {
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        let (fetcher, _metrics) = metered_fetcher(&seg_ref.data_object_key, bytes).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 30));
        let fetcher = fetcher
            .with_whole_object_threshold(0)
            .with_memory_budget(budget.clone());
        let accounting = QueryAccounting::new();
        let matchers = [LabelMatcher::equal("__name__", "sparse_metric_2000")];

        let (loc, total, etag, mut regions) = fetcher
            .open_segment(tenant_hash, &seg_ref, &accounting)
            .await
            .expect("open segment");
        let decoded = fetcher
            .decode_selected(
                &seg_ref,
                tenant_hash,
                &loc,
                total,
                &etag,
                &mut regions,
                &matchers,
                &accounting,
                &DictionaryProbeGates::default(),
            )
            .await
            .expect("decode sparse catalog");
        assert_eq!(decoded.len(), 1, "exactly the matched series");

        let one_entry = std::mem::size_of::<SeriesEntryV4>() as u64
            + std::mem::size_of::<ravel_types::Label>() as u64
            + "__name__".len() as u64
            + "sparse_metric_2000".len() as u64
            + std::mem::size_of::<RunEntry>() as u64;
        drop(regions);
        assert_eq!(
            budget.reserved(),
            one_entry,
            "only the retained entry stays charged once the filter has run"
        );
        assert!(
            one_entry < SPARSE_INFLATED_CATALOG_LEN / 100,
            "the shrink is the point: {one_entry} against {SPARSE_INFLATED_CATALOG_LEN}"
        );
        drop(decoded);
        assert_eq!(budget.reserved(), 0);
    }

    /// The two fixture series, decoded, with the decode's reservation dropped:
    /// entries to hand `shrink_to_retained` under a budget the test controls.
    async fn fixture_catalog_entries() -> (Arc<MemoryStore>, Vec<SeriesEntryV4>) {
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let fetcher = SegmentFetcher::new(backend);
        let accounting = QueryAccounting::new();
        let (loc, total, etag, mut regions) = fetcher
            .open_segment(tenant_hash, &seg_ref, &accounting)
            .await
            .expect("open segment");
        let decoded = fetcher
            .decode_selected(
                &seg_ref,
                tenant_hash,
                &loc,
                total,
                &etag,
                &mut regions,
                &[],
                &accounting,
                &DictionaryProbeGates::default(),
            )
            .await
            .expect("decode catalog");
        let (entries, _reservation) = decoded.into_parts();
        assert_eq!(entries.len(), 2, "both fixture series decode");
        (store, entries)
    }

    /// A decode whose matchers retained nothing gives its whole reservation
    /// back, even when a `reserve_unchecked` caller has pushed the budget past
    /// its limit on its own, where a zero-byte reservation is itself refused.
    ///
    /// FLIP: restore the release-then-`reserve_fetch(retained)?` body and the
    /// zero-byte reserve is refused (`requested: 0, reserved: 4097, limit:
    /// 4096`), so the shrink fails a decode that had already succeeded.
    #[tokio::test]
    async fn shrink_of_an_empty_decode_over_the_limit_releases_everything() {
        let (store, _entries) = fixture_catalog_entries().await;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(4096));
        let fetcher = SegmentFetcher::new(backend).with_memory_budget(budget.clone());
        let decoded = DecodedCatalog {
            entries: Vec::new(),
            reservations: vec![budget.reserve(4096).expect("the held figure fits")],
        };
        budget.reserve_unchecked(4097);
        assert_eq!(budget.reserved(), 8193);

        let shrunk = fetcher.shrink_to_retained(decoded);
        assert!(shrunk.is_empty());
        assert_eq!(
            budget.reserved(),
            4097,
            "only the unchecked bytes stay charged once the empty decode shrinks"
        );
        drop(shrunk);
        assert_eq!(budget.reserved(), 4097);
        budget.release(4097);
    }

    /// A shrink the budget refuses keeps the held reservation and the entries,
    /// rather than failing: the retained figure is reserved before the held
    /// one is released, and a refusal leaves both where they were.
    ///
    /// FLIP: restore the release-then-reserve body and the held reservation
    /// is gone before the retained one is taken, so the budget reads
    /// `retained + 1` rather than `held + 1`.
    #[tokio::test]
    async fn refused_shrink_keeps_the_held_reservation() {
        let (store, entries) = fixture_catalog_entries().await;
        let retained = retained_catalog_len(&entries);
        let held = 2 * retained;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(held));
        let fetcher = SegmentFetcher::new(backend).with_memory_budget(budget.clone());
        let decoded = DecodedCatalog {
            entries,
            reservations: vec![budget.reserve(held).expect("the held figure fits")],
        };
        budget.reserve_unchecked(1);

        let shrunk = fetcher.shrink_to_retained(decoded);
        assert_eq!(shrunk.len(), 2, "the entries survive a refused shrink");
        assert_eq!(
            budget.reserved(),
            held + 1,
            "a refused shrink keeps the held reservation"
        );
        drop(shrunk);
        assert_eq!(budget.reserved(), 1);
        budget.release(1);
    }

    /// An object that does not qualify for the probe path keeps the
    /// unchanged whole-object fallback. An empty matcher matches every series,
    /// so the fetcher takes the whole-object GET (one GET covering the object)
    /// rather than the catalog-probe path. Proven by the metered GET bytes
    /// reaching at least the object size.
    #[tokio::test]
    async fn sparse_segment_empty_matcher_keeps_whole_object_fallback() {
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 8).await;
        let object_size = seg_ref.object_size;

        let (fetcher, metrics) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
        let (soa, _stats) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch_soa whole-object fallback");

        assert_eq!(soa.len(), 4096, "an empty matcher returns every series");

        let get = metrics.snapshot().get;
        // The whole-object fallback fetches the entire object in one GET, so the
        // metered bytes include at least `object_size` (plus the earlier 64 KiB
        // footer suffix). The probe path would have stayed strictly under it.
        assert!(
            get.bytes >= object_size,
            "whole-object fallback moved {} B, must be at least the {object_size} B object",
            get.bytes
        );
    }

    // --- coalesce_ranges / FetchedRegions unit coverage.
    // docs/query-engine.md "coalesce adjacent byte ranges": merge within the
    // gap, split beyond it, never join unrelated regions, never overflow. The
    // fetcher's whole multi-GET plan reduces to these two helpers, so they are
    // pinned directly here (the end-to-end path is exercised in
    // tests/fetch_multi_get.rs).

    /// Deliverable 2 (RSEG): the byte reservation `ensure_ranges` takes for its
    /// coalesced runs is owned by the `FetchedRegions` it fills, so the budget
    /// stays reserved for exactly the run-length sum while those regions are
    /// held and returns to zero the moment they drop, never released because the
    /// GET completed.
    ///
    /// Non-vacuity: dropping the
    /// `regions.hold_reservation(self.reserve_fetch(reserved)?)` line in
    /// `ensure_ranges` releases the guard at the end of the call, so `reserved()`
    /// reads 0 while the regions are still held and the first assertion fails.
    #[tokio::test]
    async fn rseg_range_reservation_is_owned_by_the_filled_regions() {
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 20));
        // whole_object_threshold(0) plus a short suffix keep the first GET a
        // footer tail read, so the front byte range below is genuinely missing
        // and reaches the `ensure_ranges` reservation site rather than being
        // served from an already-whole-object buffer.
        let fetcher = SegmentFetcher::new(backend)
            .with_whole_object_threshold(0)
            .with_suffix_len(16)
            .with_memory_budget(budget.clone());
        let accounting = QueryAccounting::new();
        let (_footer, _total, suffix_etag, mut regions) = fetcher
            .open_segment(tenant_hash, &seg_ref, &accounting)
            .await
            .expect("open segment");

        const RUN: u64 = 64;
        assert!(
            !regions.covers(0, RUN),
            "the front of the object must not be covered by the footer tail read"
        );
        let opened = budget.reserved();
        assert_eq!(
            opened,
            regions.reserved_bytes(),
            "open_segment's GETs are reserved and the reservation is held by its regions"
        );
        fetcher
            .ensure_ranges(
                &seg_ref,
                tenant_hash,
                &suffix_etag,
                &[(0, RUN)],
                usize::MAX,
                &mut regions,
                &accounting,
            )
            .await
            .expect("ensure_ranges");
        assert_eq!(
            budget.reserved(),
            opened + RUN,
            "the reservation equals the coalesced run-length sum while the regions are held"
        );
        drop(regions);
        assert_eq!(
            budget.reserved(),
            0,
            "the reservation releases when the FetchedRegions buffer drops"
        );
    }

    /// The footer-declared uncompressed length of the catalog sections the
    /// fixture segment carries, summed here independently of
    /// `catalog_decode_len`.
    fn declared_catalog_len(footer: &Footer) -> u64 {
        let kinds = [
            SECTION_LABEL_DICT,
            SECTION_SERIES_IDS,
            SECTION_SERIES_META,
            SECTION_SERIES_IDX,
            SECTION_SERIES_META_CHUNKS,
        ];
        footer
            .sections
            .iter()
            .filter(|s| kinds.contains(&s.kind))
            .map(|s| s.uncompressed_len)
            .sum()
    }

    /// Reserved bytes after `open_segment` alone, and the catalog's declared
    /// uncompressed length, on a fresh fetcher over the fixture segment.
    async fn open_segment_figures(
        backend: Arc<dyn ObjectStoreBackend>,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
    ) -> (u64, u64) {
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 20));
        let fetcher = SegmentFetcher::new(backend).with_memory_budget(budget.clone());
        let (loc, _total, _etag, regions) = fetcher
            .open_segment(tenant_hash, seg_ref, &QueryAccounting::new())
            .await
            .expect("open segment");
        let opened = budget.reserved();
        drop(regions);
        (opened, declared_catalog_len(&loc.footer))
    }

    /// ADR-1702 follow-up task 5, PromQL fetch path: with a budget one byte
    /// short of what `open_segment` holds plus the catalog's declared
    /// uncompressed length, the fetch fails with the typed budget error for
    /// exactly the catalog decode, and nothing stays charged.
    ///
    /// FLIP: drop the `reserve_catalog_decode` call in `decode_selected`'s
    /// SERIES_META branch and the fetch succeeds, so `expect_err` fails.
    #[tokio::test]
    async fn promql_catalog_decode_reserves_its_output() {
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let (opened, catalog_len) =
            open_segment_figures(backend.clone(), tenant_hash, &seg_ref).await;
        assert!(catalog_len > 0, "the fixture carries catalog sections");

        let limit = opened + catalog_len - 1;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let fetcher = SegmentFetcher::new(backend).with_memory_budget(budget.clone());
        let err = fetcher
            .fetch(tenant_hash, &seg_ref, &[])
            .await
            .expect_err("a catalog decode that does not fit the budget must fail the fetch");
        match err {
            FetchError::FetchMemoryExhausted {
                requested,
                reserved,
                limit: refused_limit,
                cause: ravel_memory::ExhaustionCause::Accounted,
            } => {
                assert_eq!(requested, catalog_len, "the catalog's declared length");
                assert_eq!(reserved, opened, "only the open segment's bytes are held");
                assert_eq!(refused_limit, limit);
            }
            other => panic!("expected FetchError::FetchMemoryExhausted, got {other:?}"),
        }
        assert_eq!(
            budget.reserved(),
            0,
            "a failed fetch leaves nothing charged"
        );
    }

    /// Issue #2081 item 2, PromQL side: a catalog section or chunk frame
    /// declaring more than the reader's ceiling allocates nothing, because the
    /// decoder refuses it before allocating. It is therefore charged 0, and the
    /// decoder's own error is what the caller sees. Charging the ceiling
    /// instead replaces that error with a retryable budget refusal on every
    /// budget with less than the ceiling free.
    ///
    /// The chunk frame is the reachable half of this. A whole SECTION over the
    /// ceiling never reaches a reservation on the fetch path at all:
    /// `validate_sections` (`ravel-segment/src/reader.rs`, called from
    /// `open_from_suffix`) rejects the object inside `open_segment`, before
    /// the catalog decode exists. Nothing checks a chunk
    /// frame's declared length before `decode_catalog_v5_chunked` does, so a
    /// directory carrying one is exactly what `meta_chunks_inflated_len` reads.
    /// Both are asserted here, on the charge each reader computes, rather than
    /// end to end through a fetch that cannot reach one of them.
    ///
    /// FLIP: make `ravel_memory::decoded_charge` return
    /// `declared.min(ceiling)` and the frame assertion fails first, with
    /// `left: Some(12288), right: Some(4096)`: the oversized frame charges the
    /// ceiling instead of nothing.
    #[test]
    fn a_declared_length_over_the_ceiling_is_charged_nothing() {
        const CEILING: u64 = 8_192;
        const SMALL_FRAME: u64 = 4_096;
        let limits = ReaderLimits {
            max_section_uncompressed_bytes: CEILING,
            ..ReaderLimits::default()
        };

        let idx = two_chunk_series_idx(SMALL_FRAME, CEILING + 1);
        let footer = series_idx_footer(&idx);
        let mut regions = FetchedRegions::default();
        regions.insert(0, Bytes::from(idx));
        assert_eq!(
            meta_chunks_inflated_len(&footer, &regions, limits),
            Some(SMALL_FRAME),
            "the frame over the ceiling adds nothing; only the frame that fits is charged"
        );

        let over_ceiling = Footer {
            sections: vec![ravel_proto::segment::v1::Section {
                kind: SECTION_SERIES_IDS,
                offset: 0,
                len: 1,
                uncompressed_len: CEILING + 1,
                comp: COMPRESSION_NONE,
                crc32c: 0,
            }],
            ..Footer::default()
        };
        assert_eq!(
            catalog_decode_len(&over_ceiling, limits, None),
            0,
            "a section the decoder will refuse is charged nothing"
        );
    }

    /// A SERIES_IDX section body over two series and two chunks, one frame
    /// each, declaring the given uncompressed frame lengths. Layout per
    /// docs/segment-format.md "SERIES_IDX".
    fn two_chunk_series_idx(first_frame_len: u64, second_frame_len: u64) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.push(1u8); // version
        buf.push(0); // flags
        buf.extend_from_slice(&0u16.to_le_bytes()); // reserved
        buf.extend_from_slice(&1u32.to_le_bytes()); // stride
        buf.extend_from_slice(&2u32.to_le_bytes()); // series_count
        buf.extend_from_slice(&2u32.to_le_bytes()); // sparse_count
        for (p, id) in [0u8, 1].iter().enumerate() {
            buf.extend_from_slice(&[*id; 16]);
            buf.extend_from_slice(&(4u64 + p as u64 * 16).to_le_bytes()); // ids_offset
            buf.extend_from_slice(&16u64.to_le_bytes()); // window_len
            buf.extend_from_slice(&0u32.to_le_bytes()); // window_crc32c
        }
        buf.extend_from_slice(&1u32.to_le_bytes()); // chunk_stride
        buf.extend_from_slice(&2u32.to_le_bytes()); // chunk_count
        for (k, frame_len) in [first_frame_len, second_frame_len].iter().enumerate() {
            buf.extend_from_slice(&(k as u64).to_le_bytes()); // frame_offset
            buf.extend_from_slice(&1u64.to_le_bytes()); // frame_stored_len
            buf.extend_from_slice(&frame_len.to_le_bytes());
            buf.extend_from_slice(&(k as u32).to_le_bytes()); // first_index
            buf.extend_from_slice(&1u32.to_le_bytes()); // n
            buf.extend_from_slice(&0u32.to_le_bytes()); // frame_crc32c
        }
        buf
    }

    /// A footer carrying `idx` as an uncompressed SERIES_IDX at offset 0, plus
    /// the SERIES_META_CHUNKS descriptor that makes the object chunked.
    fn series_idx_footer(idx: &[u8]) -> Footer {
        Footer {
            sections: vec![
                ravel_proto::segment::v1::Section {
                    kind: SECTION_SERIES_IDX,
                    offset: 0,
                    len: idx.len() as u64,
                    uncompressed_len: idx.len() as u64,
                    comp: COMPRESSION_NONE,
                    crc32c: crc32c::crc32c(idx),
                },
                ravel_proto::segment::v1::Section {
                    kind: SECTION_SERIES_META_CHUNKS,
                    offset: idx.len() as u64,
                    len: 1,
                    uncompressed_len: 1,
                    comp: COMPRESSION_NONE,
                    crc32c: 0,
                },
            ],
            ..Footer::default()
        }
    }

    /// Issue #2081 item 3: `meta_chunks_inflated_len` walks the chunk directory
    /// itself, so its cost is bounded by the directory's entry count and not by
    /// the declared `series_count`. `parse_series_idx` accepts a directory
    /// declaring `u32::MAX` series over a single chunk (the stride chain is
    /// consistent and the section crc is this test's own), and a per-series
    /// walk over it would call `chunk_for` 4_294_967_295 times to find the one
    /// frame this asserts on.
    ///
    /// This pins the input shape, not a failure of the old code: the
    /// per-series loop returns the same value here, only after about 4.3e9
    /// iterations, so no assertion below fails against it.
    #[test]
    fn a_huge_series_count_costs_one_iteration_per_chunk_directory_entry() {
        const FRAME_LEN: u64 = 4_096;
        let idx = huge_series_count_series_idx(FRAME_LEN);
        let index = ravel_segment::parse_series_idx(&idx).expect("the crafted directory parses");
        assert_eq!(index.series_count(), u32::MAX, "the declared series count");
        assert_eq!(
            index.chunk_frame_uncompressed_lens().len(),
            1,
            "the whole directory is one chunk, and that is the loop bound"
        );

        let footer = series_idx_footer(&idx);
        let mut regions = FetchedRegions::default();
        regions.insert(0, Bytes::from(idx));

        assert_eq!(
            meta_chunks_inflated_len(&footer, &regions, ReaderLimits::default()),
            Some(FRAME_LEN),
            "the one chunk frame's declared uncompressed length"
        );
    }

    /// A SERIES_IDX section body declaring `u32::MAX` series over one sparse
    /// entry and one chunk directory entry: the largest `series_count` the
    /// format admits in the smallest directory that can carry it. Layout per
    /// docs/segment-format.md "SERIES_IDX".
    fn huge_series_count_series_idx(frame_uncompressed_len: u64) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.push(1u8); // version
        buf.push(0); // flags
        buf.extend_from_slice(&0u16.to_le_bytes()); // reserved
        buf.extend_from_slice(&u32::MAX.to_le_bytes()); // stride
        buf.extend_from_slice(&u32::MAX.to_le_bytes()); // series_count
        buf.extend_from_slice(&1u32.to_le_bytes()); // sparse_count
        buf.extend_from_slice(&[0u8; 16]); // entry 0: id
        buf.extend_from_slice(&4u64.to_le_bytes()); // ids_offset: 4 + 0 * 16
        buf.extend_from_slice(&(u64::from(u32::MAX) * 16).to_le_bytes()); // window_len
        buf.extend_from_slice(&0u32.to_le_bytes()); // window_crc32c
        buf.extend_from_slice(&u32::MAX.to_le_bytes()); // chunk_stride
        buf.extend_from_slice(&1u32.to_le_bytes()); // chunk_count
        buf.extend_from_slice(&0u64.to_le_bytes()); // chunk 0: frame_offset
        buf.extend_from_slice(&1u64.to_le_bytes()); // frame_stored_len
        buf.extend_from_slice(&frame_uncompressed_len.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes()); // first_index
        buf.extend_from_slice(&u32::MAX.to_le_bytes()); // n
        buf.extend_from_slice(&0u32.to_le_bytes()); // frame_crc32c
        buf
    }

    /// The catalog decode's reservation is charged exactly while the decoded
    /// entries are held, independently of the fetched regions, and the budget
    /// returns to exactly its starting figure once both drop.
    #[tokio::test]
    async fn promql_catalog_decode_returns_the_budget_to_its_starting_figure() {
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 20));
        let starting = budget.reserve(7).expect("the starting figure fits");
        let fetcher = SegmentFetcher::new(backend).with_memory_budget(budget.clone());
        let accounting = QueryAccounting::new();

        let (loc, total, etag, mut regions) = fetcher
            .open_segment(tenant_hash, &seg_ref, &accounting)
            .await
            .expect("open segment");
        let opened = budget.reserved() - 7;
        let decoded = fetcher
            .decode_selected(
                &seg_ref,
                tenant_hash,
                &loc,
                total,
                &etag,
                &mut regions,
                &[],
                &accounting,
                &DictionaryProbeGates::default(),
            )
            .await
            .expect("decode catalog");
        assert_eq!(decoded.len(), 2, "both fixture series decode");
        // An empty matcher retains both series, and on a fixture this small
        // the two `SeriesEntryV4` structs measure MORE than the catalog
        // sections they decoded from, so `shrink_to_retained` keeps the
        // reservation it was given rather than exchanging it upward: the
        // exchange only ever shrinks.
        let retained = 2
            * (std::mem::size_of::<SeriesEntryV4>() as u64
                + std::mem::size_of::<ravel_types::Label>() as u64
                + "__name__".len() as u64
                + std::mem::size_of::<RunEntry>() as u64)
            + "smooth_metric".len() as u64
            + "chaotic_metric".len() as u64;
        assert!(
            retained > declared_catalog_len(&loc.footer),
            "the two entries measure more than the sections they decoded from: \
             {retained} against {}",
            declared_catalog_len(&loc.footer)
        );
        // The fixture is small enough that `open_segment` reads it whole, so
        // the catalog sections need no further GET and the only new charge is
        // the decode's.
        assert_eq!(
            budget.reserved(),
            7 + opened + declared_catalog_len(&loc.footer),
            "the decoded catalog is charged its declared length on top of the open segment"
        );

        drop(regions);
        assert_eq!(
            budget.reserved(),
            7 + declared_catalog_len(&loc.footer),
            "the decode reservation rides with the entries, not the regions"
        );
        drop(decoded);
        assert_eq!(budget.reserved(), 7, "back to exactly the starting figure");
        drop(starting);
        assert_eq!(budget.reserved(), 0);
    }

    /// ADR-1702 follow-up task 7, RSEG sites: with the byte floor at 0, each
    /// of `decode_selected`'s three catalog decodes is exactly one read gate
    /// job under its site, nothing runs inline, and every fetch returns what
    /// the ungated fetcher returns.
    ///
    /// FLIP, one site at a time (take the `None` arm of that site's `match
    /// &self.read_gate` whatever the gate, so the decode runs inline as the
    /// pre-change code did):
    /// - the SERIES_META branch of `decode_selected`: the first
    ///   `SegmentSection` assertion reads `left: (0, 0), right: (1, 0)`;
    /// - the whole-object branch of `decode_selected`: the second
    ///   `SegmentSection` assertion reads `left: (1, 0), right: (2, 0)`;
    /// - `decode_sparse_catalog`: the `SegmentSparseCatalog` assertion reads
    ///   `left: (0, 0), right: (1, 0)`.
    #[tokio::test]
    async fn segment_catalog_decodes_run_through_the_read_gate() {
        use crate::read_gate_test_support::{floor_zero_gate, site_counts, total_inline};
        let gate = floor_zero_gate();

        // Below the sparse threshold: the whole SERIES_META branch.
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let inline = SegmentFetcher::new(backend.clone())
            .fetch(tenant_hash, &seg_ref, &[])
            .await
            .expect("ungated fetch");
        let gated = SegmentFetcher::new(backend)
            .with_read_gate(gate.clone())
            .fetch(tenant_hash, &seg_ref, &[])
            .await
            .expect("gated fetch");
        assert_eq!(format!("{gated:?}"), format!("{inline:?}"));
        assert_eq!(site_counts(&gate, ReadSite::SegmentSection), (1, 0));

        // A sparse object with no matcher does not qualify for the catalog
        // probe, so it takes the whole-object branch.
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        let (fetcher, _metrics) = metered_fetcher(&seg_ref.data_object_key, bytes).await;
        let fetcher = fetcher.with_whole_object_threshold(0);
        let gated_fetcher = fetcher.clone().with_read_gate(gate.clone());
        let (inline, _) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &[])
            .await
            .expect("ungated whole-object fetch");
        let (gated, _) = gated_fetcher
            .fetch_soa(tenant_hash, &seg_ref, &[])
            .await
            .expect("gated whole-object fetch");
        assert_eq!(gated.len(), 4096);
        assert_eq!(format!("{gated:?}"), format!("{inline:?}"));
        assert_eq!(site_counts(&gate, ReadSite::SegmentSection), (2, 0));

        // The same object under a matcher takes the sparse catalog probe.
        let matchers = [LabelMatcher::equal("__name__", "sparse_metric_2000")];
        let (inline, _) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &matchers)
            .await
            .expect("ungated probe fetch");
        let (gated, _) = gated_fetcher
            .fetch_soa(tenant_hash, &seg_ref, &matchers)
            .await
            .expect("gated probe fetch");
        assert_eq!(gated.len(), 1);
        assert_eq!(format!("{gated:?}"), format!("{inline:?}"));
        assert_eq!(site_counts(&gate, ReadSite::SegmentSparseCatalog), (1, 0));
        assert_eq!(site_counts(&gate, ReadSite::SegmentSection), (2, 0));
        assert_eq!(total_inline(&gate), 0);
    }

    /// A gated catalog decode that produces no result fails the fetch with the
    /// typed `FetchError::Store`, never a panic and never an inline retry. The
    /// fetch is polled inside a runtime that has already shut down, whose
    /// blocking pool cancels the decode job the moment the gate dispatches it.
    ///
    /// FLIP: move `CpuGateError::Cancelled` into the `Panicked` arm of
    /// `gate_failed` and the match below panics with the `Corrupt` error.
    #[test]
    fn a_cancelled_gate_job_fails_the_fetch_typed() {
        use crate::read_gate_test_support::{floor_zero_gate, site_counts};
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let (store, tenant_hash, seg_ref) = rt.block_on(write_test_segment());
        let handle = rt.handle().clone();
        rt.shutdown_background();
        let gate = floor_zero_gate();
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let fetcher = SegmentFetcher::new(backend).with_read_gate(gate.clone());
        let result = {
            let _entered = handle.enter();
            futures::executor::block_on(fetcher.fetch(tenant_hash, &seg_ref, &[]))
        };
        assert_eq!(
            site_counts(&gate, ReadSite::SegmentSection),
            (1, 0),
            "the decode reached the gate as a job and nothing ran inline"
        );
        let err = match result {
            Err(
                err @ FetchError::Store {
                    source: StoreError::Transient(_),
                    ..
                },
            ) => err,
            other => panic!("expected a transient FetchError::Store, got {other:?}"),
        };
        assert!(err.to_string().contains("cancelled"), "{err}");
        let response = crate::http::ApiError::from(crate::QueryError::Fetch(err)).into_parts();
        assert_eq!(
            response.status.as_u16(),
            503,
            "a job that never ran is retryable"
        );
    }

    /// `ensure_ranges`'s reservation covers a coalesced-run batch, not one
    /// GET, so it cannot branch on a per-range `ReadOutcome` the way
    /// `LogSegmentFetcher::whole_object_bytes`'s arms do: every run it
    /// fetched routes through `cached_get` when a cache is configured
    /// (`guarded_get`'s cache-eligible branch), so the whole reservation is
    /// handed off once, decided from `self.cache.is_some()` rather than from
    /// any one run's hit/miss outcome.
    ///
    /// Non-vacuity: dropping the `reservation.mark_handed_off()` call added
    /// in `ensure_ranges` leaves `handoff_overlap()` at 0 while the regions
    /// are held, so the first assertion below fails with: assertion
    /// `left == right` failed: ensure_ranges's reservation is marked handed
    /// off while a cache is configured, since every coalesced run it fetched
    /// is now cache-resident too -- left: 0, right: 64 (confirmed by making
    /// exactly that edit, observing the failure, and reverting it by hand).
    #[tokio::test]
    async fn rseg_ensure_ranges_cache_marks_the_reservation_handed_off() {
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 20));
        let fetcher = SegmentFetcher::new(backend)
            .with_whole_object_threshold(0)
            .with_suffix_len(16)
            .with_cache(ram_cache())
            .with_memory_budget(budget.clone());
        let accounting = QueryAccounting::new();
        let (_footer, _total, suffix_etag, mut regions) = fetcher
            .open_segment(tenant_hash, &seg_ref, &accounting)
            .await
            .expect("open segment");

        const RUN: u64 = 64;
        let opened_overlap = budget.handoff_overlap();
        fetcher
            .ensure_ranges(
                &seg_ref,
                tenant_hash,
                &suffix_etag,
                &[(0, RUN)],
                usize::MAX,
                &mut regions,
                &accounting,
            )
            .await
            .expect("ensure_ranges");
        assert_eq!(
            budget.handoff_overlap(),
            opened_overlap + RUN,
            "ensure_ranges's reservation is marked handed off while a cache is \
             configured, since every coalesced run it fetched is now \
             cache-resident too"
        );
        drop(regions);
        assert_eq!(
            budget.handoff_overlap(),
            0,
            "the overlap clears when the regions drop"
        );
        assert_eq!(
            budget.reserved(),
            0,
            "the reservation releases with the regions"
        );
    }

    #[test]
    fn coalesce_merges_within_gap_and_splits_beyond() {
        // Unsorted input: (12,20) is within gap 5 of (0,10) -> one group
        // spanning (0,20); (1000,1010) is far beyond the gap -> its own group.
        // Proves both the merge and the "no unrelated join" direction.
        let out = coalesce_ranges(vec![(1000, 1010), (0, 10), (12, 20)], 5);
        assert_eq!(out, vec![(0, 20), (1000, 1010)]);
    }

    #[test]
    fn coalesce_merges_overlapping_and_keeps_max_end() {
        // Overlap (5 <= 10) merges; the wider range's end wins even when the
        // ranges are supplied shorter-last.
        let out = coalesce_ranges(vec![(0, 10), (5, 8), (8, 30)], 0);
        assert_eq!(out, vec![(0, 30)]);
    }

    #[test]
    fn coalesce_zero_gap_only_joins_touching_ranges() {
        // gap 0: exactly-adjacent ranges (end == next start) join; a 1-byte
        // hole splits them. This is the with_coalesce_gap(0) GET set: two GETs.
        let ranges = vec![(0, 10), (10, 20), (21, 30)];
        assert_eq!(coalesce_ranges(ranges.clone(), 0), vec![(0, 20), (21, 30)]);
        // Widening the gap to bridge the 1-byte hole collapses the same three
        // ranges to a single GET: coalescing reduces the GET set, never grows
        // it, and never joins ranges further apart than the gap.
        assert_eq!(coalesce_ranges(ranges, 1), vec![(0, 30)]);
    }

    #[test]
    fn coalesce_is_overflow_safe_near_u64_max() {
        // saturating_add on the gap must not panic (debug) or wrap (release)
        // when last.end + max_gap would exceed u64::MAX.
        let out = coalesce_ranges(vec![(0, 5), (u64::MAX - 2, u64::MAX)], u64::MAX);
        assert_eq!(out, vec![(0, u64::MAX)]);
        let out = coalesce_ranges(vec![(u64::MAX - 3, u64::MAX)], u64::MAX);
        assert_eq!(out, vec![(u64::MAX - 3, u64::MAX)]);
    }

    #[test]
    fn bound_runs_bridges_the_smallest_gaps_first() {
        // Gaps 5, 80, 2 and 380.
        let runs = vec![(0, 10), (15, 20), (100, 110), (112, 120), (500, 510)];
        assert_eq!(bound_runs(runs.clone(), 9), runs);
        assert_eq!(bound_runs(runs.clone(), 5), runs);
        assert_eq!(
            bound_runs(runs.clone(), 4),
            vec![(0, 10), (15, 20), (100, 120), (500, 510)]
        );
        assert_eq!(
            bound_runs(runs.clone(), 3),
            vec![(0, 20), (100, 120), (500, 510)]
        );
        assert_eq!(bound_runs(runs.clone(), 2), vec![(0, 120), (500, 510)]);
        assert_eq!(bound_runs(runs.clone(), 1), vec![(0, 510)]);
        assert_eq!(bound_runs(runs, 0), vec![(0, 510)]);
        // Equal gaps bridge the earlier one first.
        assert_eq!(
            bound_runs(vec![(0, 1), (3, 4), (6, 7)], 2),
            vec![(0, 4), (6, 7)]
        );
        assert_eq!(bound_runs(Vec::new(), 4), Vec::<(u64, u64)>::new());
    }

    /// An L0 segment of 16 scalar series `s00`..`s15` and 16 histogram series
    /// `h00`..`h15`, two samples each, with the metric names in page order
    /// (ascending series id). Selecting every other name leaves an unselected
    /// page between any two selected ones in the TS, VAL and HIST sections, so
    /// at a zero coalesce gap each selected page is its own run.
    fn many_run_segment() -> (Bytes, TenantHash, SegmentRef, Vec<String>) {
        let tenant_hash = TenantHash([13u8; 16]);
        let writer_id = Uuid::from_u128(3);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        const NS: i64 = 1_000_000_000;
        let mut inputs = Vec::new();
        for i in 0..16 {
            let v = f64::from(i);
            inputs.push(scalar_series_v3(
                &format!("s{i:02}"),
                &[(1_000 * NS, v), (1_001 * NS, v + 0.5)],
            ));
            inputs.push(hist_series(
                &format!("h{i:02}"),
                vec![
                    HistogramSample {
                        ts_ns: 1_000 * NS,
                        value: hist_value(3 + i as u64, v),
                    },
                    HistogramSample {
                        ts_ns: 1_001 * NS,
                        value: hist_value(5 + i as u64, v + 1.0),
                    },
                ],
            ));
        }
        let mut order: Vec<([u8; 16], String)> = inputs
            .iter()
            .map(|s| {
                let name = s.labels.get("__name__").expect("metric name").to_string();
                (s.series_id.0, name)
            })
            .collect();
        order.sort();
        let written =
            SegmentWriter::write_histograms(inputs, identity, bounds).expect("write segment");
        let seg_ref = SegmentRef {
            data_object_key: "test/many-runs.rseg".to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 5,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        let order = order.into_iter().map(|(_, name)| name).collect();
        (written.bytes, tenant_hash, seg_ref, order)
    }

    /// Fetches `names` from the many-run segment on the ranged path (16-byte
    /// footer tail, so the footer is chased; zero coalesce gap) and returns the
    /// GETs issued with the scalar and histogram results. With `whole`, reads
    /// the object in one GET instead, as the reference result.
    async fn many_run_fetch(
        bytes: &Bytes,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        names: &[&String],
        whole: bool,
    ) -> (u64, String) {
        let store = counting_store(bytes.clone(), &seg_ref.data_object_key).await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let threshold = if whole { u64::MAX } else { 0 };
        let pattern = names
            .iter()
            .map(|n| n.as_str())
            .collect::<Vec<_>>()
            .join("|");
        let matchers = [LabelMatcher::regex("__name__", pattern).expect("regex")];
        let (mut scalar, _, mut histogram) = SegmentFetcher::new(backend)
            .with_whole_object_threshold(threshold)
            .with_suffix_len(16)
            .with_coalesce_gap(0)
            .fetch_soa_and_histograms(tenant_hash, seg_ref, &matchers)
            .await
            .expect("fetch");
        scalar.sort_by_key(|s| s.series_id.0);
        histogram.sort_by_key(|s| s.series_id.0);
        let scalar: Vec<_> = scalar
            .iter()
            .map(|s| {
                let bits: Vec<u64> = s.values.iter().map(|v| v.to_bits()).collect();
                (s.series_id, s.timestamps.clone(), bits)
            })
            .collect();
        let histogram: Vec<_> = histogram
            .iter()
            .map(|s| (s.series_id, s.timestamps.clone(), format!("{:?}", s.values)))
            .collect();
        (
            store.sequence_progress(0),
            format!("{scalar:?} {histogram:?}"),
        )
    }

    /// An L0 fetch issues at most `MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT`
    /// page-range GETs whatever it selects, scalar and histogram pages
    /// together, so the whole fetch stays within
    /// `MAX_GETS_PER_L0_SEGMENT_FETCH`, and the bridged reads decode the same
    /// data as a whole-object read.
    #[tokio::test]
    async fn l0_fetch_bounds_page_range_gets_per_segment() {
        let (bytes, tenant_hash, seg_ref, order) = many_run_segment();
        assert_eq!(order.len(), 32);
        // The first GET (16-byte tail), the footer chase and one catalog GET.
        const OPEN_AND_CATALOG: u64 = 3;
        let alternate: Vec<&String> = order.iter().step_by(2).collect();
        let scalar_alternate: Vec<&String> = alternate
            .iter()
            .copied()
            .filter(|n| n.starts_with('s'))
            .collect();
        let histogram_alternate: Vec<&String> = alternate
            .iter()
            .copied()
            .filter(|n| n.starts_with('h'))
            .collect();
        let one_scalar: Vec<&String> = scalar_alternate.iter().copied().take(1).collect();
        let two_scalar: Vec<&String> = scalar_alternate.iter().copied().take(2).collect();
        assert!(scalar_alternate.len() >= 3 && histogram_alternate.len() >= 3);

        // Each selection with the page-range GETs it issues: its runs when
        // they fit the bound, the bound when they do not.
        let cases: [(&str, &[&String], u64); 5] = [
            ("one scalar series: a TS and a VAL run", &one_scalar, 2),
            ("two scalar series: four runs, at the bound", &two_scalar, 4),
            ("every other scalar series", &scalar_alternate, 4),
            ("every other histogram series", &histogram_alternate, 4),
            ("every other series of both kinds", &alternate, 4),
        ];
        for (label, names, page_gets) in cases {
            let (gets, got) = many_run_fetch(&bytes, tenant_hash, &seg_ref, names, false).await;
            let (whole_gets, truth) =
                many_run_fetch(&bytes, tenant_hash, &seg_ref, names, true).await;
            assert_eq!(whole_gets, 1, "{label}: reference read");
            assert_eq!(got, truth, "{label}: bridged reads decode the same data");
            assert_eq!(gets, OPEN_AND_CATALOG + page_gets, "{label}: GETs");
            assert!(
                gets <= MAX_GETS_PER_L0_SEGMENT_FETCH,
                "{label}: {gets} GETs"
            );
        }
        assert_eq!(MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT, 4);
        assert_eq!(MAX_GETS_PER_L0_SEGMENT_FETCH, 8);
        // A dense catalog read leaves the sparse probe's dictionary GET
        // unused; `sparse_l0_two_step_fetch_meets_the_per_segment_bound`
        // spends it.
        assert_eq!(
            OPEN_AND_CATALOG + MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT as u64 + 1,
            MAX_GETS_PER_L0_SEGMENT_FETCH
        );
    }

    /// A 16-series L1 object, one scalar run per series, with an L1
    /// `SegmentRef`, and the series names in on-disk (series id) order.
    fn many_run_l1_segment() -> (Bytes, TenantHash, SegmentRef, Vec<String>) {
        let tenant_hash = TenantHash([14u8; 16]);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: Uuid::nil().to_string(),
            writer_epoch: 0,
            writer_seq: 0,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let input_set_hash = [0x44u8; 32];
        let meta = CompactionMetaV4 {
            ingest_hour_bucket: 0,
            input_set_hash,
            part_index: 0,
            level: 1,
        };
        const NS: i64 = 1_000_000_000;
        let tenant_id = TenantId::new("t".to_string());
        let mut series: Vec<SeriesInputV7> = (0..16)
            .map(|i| {
                let name = format!("s{i:02}");
                let label_set = labels(&name);
                let id = SeriesId::compute(&tenant_id, &name, &label_set).expect("series id");
                let v = f64::from(i);
                let samples = SeriesValues::Scalar(vec![
                    Sample {
                        ts_ns: 1_000 * NS,
                        value: v,
                    },
                    Sample {
                        ts_ns: 1_001 * NS,
                        value: v + 0.5,
                    },
                ]);
                let run = encode_run_v4(&id, 100, 0, 0, &samples).expect("frame run");
                SeriesInputV7 {
                    series_id: id,
                    labels: label_set,
                    value_kind: ravel_segment::ValueKind::Scalar,
                    runs: vec![RunInputV7 {
                        run,
                        provenance: None,
                    }],
                }
            })
            .collect();
        series.sort_by_key(|s| s.series_id.0);
        let order = series
            .iter()
            .map(|s| s.labels.get("__name__").expect("metric name").to_string())
            .collect();
        let written =
            SegmentWriter::write_v7_with_provenance(series, identity, bounds, meta, Vec::new())
                .expect("write L1");
        let seg_ref = SegmentRef {
            data_object_key: "test/many-runs-l1.rseg".to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id: Uuid::nil(),
            writer_epoch: 0,
            writer_seq: 0,
            created_unix_ns: 100,
            level: SegmentLevel::L1 {
                input_set_hash,
                part_index: 0,
            },
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (written.bytes, tenant_hash, seg_ref, order)
    }

    /// An L1 fetch is exempt from `MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT`: it
    /// issues one page-range GET per coalesced run however many there are,
    /// and bridges no gap.
    #[tokio::test]
    async fn l1_fetch_issues_one_page_range_get_per_run() {
        let (bytes, tenant_hash, seg_ref, order) = many_run_l1_segment();
        assert_eq!(order.len(), 16);
        // The first GET (16-byte tail), the footer chase and one catalog GET.
        const OPEN_AND_CATALOG: u64 = 3;
        let alternate: Vec<&String> = order.iter().step_by(2).collect();
        assert_eq!(alternate.len(), 8);
        let one: Vec<&String> = alternate.iter().copied().take(1).collect();
        // A selected series' TS and VAL pages are separate runs, and an
        // unselected series sits between consecutive selected ones, so every
        // other series is 16 runs, four times the L0 bound.
        let cases: [(&str, &[&String], u64); 2] = [
            ("one series: a TS and a VAL run", &one, 2),
            ("every other series: 16 runs", &alternate, 16),
        ];
        for (label, names, page_gets) in cases {
            let (gets, got) = many_run_fetch(&bytes, tenant_hash, &seg_ref, names, false).await;
            let (whole_gets, truth) =
                many_run_fetch(&bytes, tenant_hash, &seg_ref, names, true).await;
            assert_eq!(whole_gets, 1, "{label}: reference read");
            assert_eq!(got, truth, "{label}: ranged reads decode the same data");
            assert_eq!(gets, OPEN_AND_CATALOG + page_gets, "{label}: GETs");
        }
        let (gets, _) = many_run_fetch(&bytes, tenant_hash, &seg_ref, &alternate, false).await;
        assert_eq!(gets, 19);
        assert!(gets > MAX_GETS_PER_L0_SEGMENT_FETCH);
    }

    /// An L1 part of `count` series named `b000`.., `samples` samples each, one
    /// run per series; every fourth series is a native histogram when
    /// `histograms`. Timestamps jitter and values are pseudo-random so every
    /// series' pages carry real bytes.
    fn batched_l1_segment(
        count: usize,
        samples: usize,
        histograms: bool,
    ) -> (Bytes, TenantHash, SegmentRef) {
        batched_l1_segment_of(count, samples, histograms, 1)
    }

    /// [`batched_l1_segment`] whose histograms hold `buckets` positive buckets
    /// in one span; one bucket is [`hist_value`]'s shape.
    fn batched_l1_segment_of(
        count: usize,
        samples: usize,
        histograms: bool,
        buckets: usize,
    ) -> (Bytes, TenantHash, SegmentRef) {
        let tenant_hash = TenantHash([15u8; 16]);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: Uuid::nil().to_string(),
            writer_epoch: 0,
            writer_seq: 0,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let input_set_hash = [0x55u8; 32];
        let meta = CompactionMetaV4 {
            ingest_hour_bucket: 0,
            input_set_hash,
            part_index: 0,
            level: 1,
        };
        const NS: i64 = 1_000_000_000;
        let tenant_id = TenantId::new("t".to_string());
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut series: Vec<SeriesInputV7> = (0..count)
            .map(|i| {
                let name = format!("b{i:03}");
                let label_set = labels(&name);
                let id = SeriesId::compute(&tenant_id, &name, &label_set).expect("series id");
                let mut ts_ns = 1_000 * NS;
                let mut stamps = Vec::with_capacity(samples);
                for _ in 0..samples {
                    ts_ns += 15 * NS + (next() % 1_000_000) as i64;
                    stamps.push(ts_ns);
                }
                let values = if histograms && i % 4 == 3 {
                    SeriesValues::Histogram(
                        stamps
                            .iter()
                            .map(|&ts_ns| HistogramSample {
                                ts_ns,
                                value: if buckets == 1 {
                                    hist_value(1 + next() % 50, (next() % 1_000) as f64)
                                } else {
                                    wide_hist_value(
                                        (0..buckets).map(|_| next() % 50).collect(),
                                        (next() % 1_000) as f64,
                                    )
                                },
                            })
                            .collect(),
                    )
                } else {
                    SeriesValues::Scalar(
                        stamps
                            .iter()
                            .map(|&ts_ns| Sample {
                                ts_ns,
                                value: (next() % 1_000_000) as f64 / 7.0,
                            })
                            .collect(),
                    )
                };
                let value_kind = match &values {
                    SeriesValues::Scalar(_) => ravel_segment::ValueKind::Scalar,
                    SeriesValues::Histogram(_) => ravel_segment::ValueKind::Histogram,
                };
                let run = encode_run_v4(&id, 100, 0, 0, &values).expect("frame run");
                SeriesInputV7 {
                    series_id: id,
                    labels: label_set,
                    value_kind,
                    runs: vec![RunInputV7 {
                        run,
                        provenance: None,
                    }],
                }
            })
            .collect();
        series.sort_by_key(|s| s.series_id.0);
        let written =
            SegmentWriter::write_v7_with_provenance(series, identity, bounds, meta, Vec::new())
                .expect("write L1");
        let seg_ref = SegmentRef {
            data_object_key: "test/batched-l1.rseg".to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id: Uuid::nil(),
            writer_epoch: 0,
            writer_seq: 0,
            created_unix_ns: 100,
            level: SegmentLevel::L1 {
                input_set_hash,
                part_index: 0,
            },
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (written.bytes, tenant_hash, seg_ref)
    }

    /// One `fetch_soa_and_histograms_phase_accounted` call over a counting
    /// store: its decoded series (ids, timestamps and value bits, sorted by
    /// series id), its phase accounting, every page batch the probe saw, and
    /// every GET the store served.
    struct BatchRun {
        decoded: Result<String, FetchError>,
        phases: crate::phase_accounting::PhaseAccountingSnapshot,
        batches: Vec<BatchObservation>,
        store_gets: u64,
    }

    impl BatchRun {
        fn scan_gets(&self) -> u64 {
            self.phases
                .phase(QueryPhase::Scan)
                .s3_requests(AccountedOp::Get)
        }

        fn scan_bytes(&self) -> u64 {
            self.phases
                .phase(QueryPhase::Scan)
                .s3_bytes(AccountedOp::Get)
        }

        fn decoded(&self) -> &str {
            self.decoded.as_deref().expect("the fetch answers")
        }
    }

    async fn batch_run(
        bytes: &Bytes,
        tenant_hash: TenantHash,
        seg_ref: &SegmentRef,
        matchers: &[LabelMatcher],
        configure: impl FnOnce(SegmentFetcher) -> SegmentFetcher,
    ) -> BatchRun {
        let store = counting_store_of(bytes.clone(), &seg_ref.data_object_key, 512).await;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let probe = Arc::new(std::sync::Mutex::new(Vec::new()));
        let fetcher = configure(SegmentFetcher::new(backend).with_batch_probe(Arc::clone(&probe)));
        let phase = PhaseAccounting::new();
        let decoded = fetcher
            .fetch_soa_and_histograms_phase_accounted(
                tenant_hash,
                seg_ref,
                matchers,
                DeltaSeries::Refuse,
                &phase,
            )
            .await
            .map(|(mut scalar, _, mut histogram)| {
                scalar.sort_by_key(|s| s.series_id.0);
                histogram.sort_by_key(|s| s.series_id.0);
                let scalar: Vec<_> = scalar
                    .iter()
                    .map(|s| {
                        let bits: Vec<u64> = s.values.iter().map(|v| v.to_bits()).collect();
                        (s.series_id, s.timestamps.clone(), bits)
                    })
                    .collect();
                let histogram: Vec<_> = histogram
                    .iter()
                    .map(|s| (s.series_id, s.timestamps.clone(), format!("{:?}", s.values)))
                    .collect();
                format!("{scalar:?} {histogram:?}")
            });
        let batches = probe.lock().expect("probe").clone();
        BatchRun {
            decoded,
            phases: phase.snapshot(),
            batches,
            store_gets: store.sequence_progress(0),
        }
    }

    /// A ranged L1 fetcher at a zero coalesce gap: every selected page is
    /// fetched by a page-range GET, and adjacent pages coalesce.
    fn ranged_l1(fetcher: SegmentFetcher) -> SegmentFetcher {
        fetcher
            .with_whole_object_threshold(0)
            .with_suffix_len(16)
            .with_coalesce_gap(0)
    }

    const BATCH_PERMITS: usize = 16;

    fn limiter(permits: usize) -> Arc<crate::GetLimiter> {
        Arc::new(crate::GetLimiter::new(permits).expect("limiter"))
    }

    /// A ranged L1 fetcher at the default coalesce gap, so gaps between
    /// selected pages up to [`DEFAULT_COALESCE_GAP`] are bridged.
    fn ranged_l1_default_gap(fetcher: SegmentFetcher) -> SegmentFetcher {
        fetcher.with_whole_object_threshold(0).with_suffix_len(16)
    }

    /// A matcher selecting every `k`th of the `count` names `b000`..; the
    /// part's catalog is in series-id order, so the selection is spread
    /// across it.
    fn one_series_in(k: usize, count: usize) -> Vec<LabelMatcher> {
        let names: Vec<String> = (0..count).step_by(k).map(|i| format!("b{i:03}")).collect();
        vec![LabelMatcher::regex("__name__", names.join("|")).expect("regex")]
    }

    /// ADR-3694 decision 4 as the whole-series batch amendment restates it:
    /// an L1 fetch reserves one batch of whole series at a time, and a batch
    /// is bounded by its coalesced bytes, bridged gaps included. One series in
    /// sixteen is selected at the default coalesce gap, so the gaps between
    /// selected timestamp pages are bridged and a batch's coalesced runs are
    /// several times its pages. The budget would fit the whole call; it is
    /// the peak this test bounds: every batch reserves at most
    /// `fetch_batch_bytes`, the peak is one batch plus the segment's open and
    /// catalog regions and its decoded catalog, no batch's bytes outlive its
    /// decode, and no batch holds a byte it has not reserved.
    #[tokio::test]
    async fn one_call_never_reserves_more_than_one_batch() {
        const PERMITS: usize = 2;
        let (bytes, tenant_hash, seg_ref) = batched_l1_segment(256, 1024, false);
        let matchers = one_series_in(16, 256);
        let whole = batch_run(&bytes, tenant_hash, &seg_ref, &matchers, |f| {
            ranged_l1_default_gap(f).with_fetch_batch_floor(u64::MAX)
        })
        .await;
        assert_eq!(
            whole.batches.len(),
            1,
            "a floor above the part is one batch"
        );
        let one = &whole.batches[0];
        assert_eq!(one.series, 16, "one series in sixteen");
        let page_bytes = whole.scan_bytes();
        assert_eq!(
            one.batch_reserved, page_bytes,
            "the one batch reserves its coalesced runs"
        );
        let regions = one.segment_reserved;
        // The open and catalog regions plus the decoded catalog's reservation.
        let catalog = one.budget_reserved - page_bytes;
        assert!(catalog > regions, "the decoded catalog is reserved too");
        let limit = page_bytes + catalog;
        let batch_bytes = limit / (2 * PERMITS as u64);

        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let configure = |f: SegmentFetcher| {
            ranged_l1_default_gap(f)
                .with_fetch_batch_floor(1)
                .with_get_limiter(limiter(PERMITS))
                .with_memory_budget(Arc::clone(&budget))
        };
        assert_eq!(
            configure(SegmentFetcher::new(Arc::new(MemoryStore::new()))).fetch_batch_bytes(),
            batch_bytes
        );
        let batched = batch_run(&bytes, tenant_hash, &seg_ref, &matchers, configure).await;
        for (i, b) in batched.batches.iter().enumerate() {
            assert!(
                b.batch_reserved <= batch_bytes,
                "batch {i}: {} series reserve {} B, over fetch_batch_bytes ({batch_bytes} B)",
                b.series,
                b.batch_reserved
            );
            assert_eq!(
                b.segment_reserved, regions,
                "batch {i}: open and catalog regions"
            );
            assert_eq!(
                b.budget_reserved,
                catalog + b.batch_reserved,
                "batch {i}: no earlier batch's reservation outlives its decode"
            );
            assert!(
                b.batch_owned <= b.batch_reserved,
                "batch {i}: holds {} B against a reservation of {} B",
                b.batch_owned,
                b.batch_reserved
            );
            assert!(
                b.largest_shared_group_charge <= batch_bytes,
                "batch {i}: a group of its {} series decodes to {} B, over fetch_batch_bytes \
                 ({batch_bytes} B)",
                b.series,
                b.largest_shared_group_charge
            );
        }
        let series: Vec<usize> = batched.batches.iter().map(|b| b.series).collect();
        assert_eq!(series, BATCH_SERIES_AT_DEFAULT_GAP, "series per batch");
        assert_eq!(
            batched.decoded(),
            whole.decoded(),
            "bitwise the same samples"
        );
        assert_eq!(budget.reserved(), 0, "every batch released its reservation");
    }

    /// Series per batch of `one_call_never_reserves_more_than_one_batch`.
    const BATCH_SERIES_AT_DEFAULT_GAP: [usize; 4] = [4, 4, 4, 4];

    /// A series whose own coalesced bytes exceed `fetch_batch_bytes` is a
    /// batch alone, and that batch reserves exactly its own coalesced bytes.
    /// The part is smaller than the default coalesce gap, so one series'
    /// timestamp and value pages are bridged across the section boundary:
    /// each series coalesces to far more than its pages, and the batch bound
    /// sits between the two.
    #[tokio::test]
    async fn a_series_over_the_batch_bytes_is_fetched_alone() {
        const COUNT: usize = 64;
        let (bytes, tenant_hash, seg_ref) = batched_l1_segment(COUNT, 64, false);
        assert!(
            seg_ref.object_size < DEFAULT_COALESCE_GAP,
            "{} B",
            seg_ref.object_size
        );
        let names: Vec<String> = (0..COUNT).step_by(4).map(|i| format!("b{i:03}")).collect();
        // Each selected series fetched on its own, whole: its own coalesced
        // bytes at the default gap, and its pages at a zero gap.
        let mut own = Vec::new();
        let mut largest_pages = 0u64;
        for name in &names {
            let matchers = [LabelMatcher::equal("__name__", name.as_str())];
            let alone = batch_run(&bytes, tenant_hash, &seg_ref, &matchers, |f| {
                ranged_l1_default_gap(f).with_fetch_batch_floor(u64::MAX)
            })
            .await;
            assert_eq!(alone.batches.len(), 1, "{name}");
            own.push(alone.batches[0].batch_reserved);
            let pages = batch_run(&bytes, tenant_hash, &seg_ref, &matchers, |f| {
                ranged_l1(f).with_fetch_batch_floor(u64::MAX)
            })
            .await;
            largest_pages = largest_pages.max(pages.batches[0].batch_reserved);
        }
        let smallest_own = own.iter().copied().min().expect("selected series");
        let batch_bytes = smallest_own - 1;
        assert!(
            4 * largest_pages <= batch_bytes,
            "four series' pages ({largest_pages} B each) fit one batch of {batch_bytes} B"
        );
        let matchers = one_series_in(4, COUNT);
        let configure = |f: SegmentFetcher| {
            ranged_l1_default_gap(f)
                .with_fetch_batch_floor(batch_bytes)
                .with_get_limiter(limiter(BATCH_PERMITS))
                .with_memory_budget(Arc::new(ravel_memory::MemoryBudget::new(
                    2 * BATCH_PERMITS as u64 * batch_bytes,
                )))
        };
        assert_eq!(
            configure(SegmentFetcher::new(Arc::new(MemoryStore::new()))).fetch_batch_bytes(),
            batch_bytes
        );
        let batched = batch_run(&bytes, tenant_hash, &seg_ref, &matchers, configure).await;
        for (i, b) in batched.batches.iter().enumerate() {
            assert!(
                b.series == 1 || b.batch_reserved <= batch_bytes,
                "batch {i}: {} series reserve {} B, over fetch_batch_bytes ({batch_bytes} B)",
                b.series,
                b.batch_reserved
            );
        }
        assert_eq!(
            batched.batches.len(),
            names.len(),
            "every series is a batch alone"
        );
        let mut reserved: Vec<u64> = batched.batches.iter().map(|b| b.batch_reserved).collect();
        reserved.sort_unstable();
        own.sort_unstable();
        assert_eq!(
            reserved, own,
            "each lone series reserves exactly its own coalesced bytes"
        );
        let whole = batch_run(&bytes, tenant_hash, &seg_ref, &matchers, |f| {
            ranged_l1_default_gap(f).with_fetch_batch_floor(u64::MAX)
        })
        .await;
        assert_eq!(batched.decoded(), whole.decoded(), "the same samples");
    }

    /// The byte count `page_batches` sizes batches against is exactly what
    /// `coalesce_ranges` makes of the same ranges, bridged gaps included, both
    /// inside a page section and across the boundary between two sections.
    #[test]
    fn coalesced_batch_bytes_is_the_coalesced_runs() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for gap in [0, 1, 64, 512, DEFAULT_COALESCE_GAP] {
            for case in 0..200 {
                // Three disjoint sections one after another, each holding
                // ascending ranges with gaps around `gap`.
                let mut sections = [SectionSpan::default(); 3];
                let mut ranges = Vec::new();
                let mut offset = next(4 * gap + 2);
                for section in &mut sections {
                    for _ in 0..next(6) {
                        let start = offset + next(2 * gap + 2);
                        let end = start + next(300);
                        section.add((start, end), gap);
                        ranges.push((start, end));
                        offset = end;
                    }
                    offset += next(2 * gap + 2);
                }
                let expected: u64 = coalesce_ranges(ranges, gap)
                    .iter()
                    .map(|(start, end)| end - start)
                    .sum();
                assert_eq!(
                    coalesced_batch_bytes(&sections, gap),
                    expected,
                    "gap {gap}, case {case}"
                );
            }
        }
    }

    /// In general batching costs at most (page sections) x batches - 1 extra
    /// GETs and (page sections - 1) x the coalesce gap extra wire bytes per
    /// batch, the second when a batch bridges from its timestamp section into
    /// its value section. These cases bridge no section boundary, so they pin
    /// the tighter figures: every series at a zero gap bridges nothing and
    /// moves exactly the unbatched call's wire bytes, and a selective
    /// mixed-kind fetch at a 512-byte gap adds at most one GET per page
    /// section per extra batch.
    #[tokio::test]
    async fn batching_keeps_the_gets_and_wire_bytes() {
        let (bytes, tenant_hash, seg_ref) = batched_l1_segment(96, 128, true);
        let every_third: Vec<String> = (0..96).step_by(3).map(|i| format!("b{i:03}")).collect();
        let selective = [LabelMatcher::regex("__name__", every_third.join("|")).expect("regex")];
        // (case, matchers, coalesce gap, page sections the selection touches,
        // batches)
        let cases: [(&str, &[LabelMatcher], u64, u64, u64); 2] = [
            ("every series, zero gap", &[], 0, 3, 52),
            ("every third series, 512-byte gap", &selective, 512, 3, 32),
        ];
        for (label, matchers, gap, sections, expected_batches) in cases {
            let whole = batch_run(&bytes, tenant_hash, &seg_ref, matchers, |f| {
                ranged_l1(f)
                    .with_coalesce_gap(gap)
                    .with_fetch_batch_floor(u64::MAX)
            })
            .await;
            assert_eq!(whole.batches.len(), 1, "{label}: reference is one batch");
            let planned = whole.batches[0].batch_owned;
            let limit = 2 * BATCH_PERMITS as u64 * (planned / 20).max(1);
            let batched = batch_run(&bytes, tenant_hash, &seg_ref, matchers, |f| {
                ranged_l1(f)
                    .with_coalesce_gap(gap)
                    .with_fetch_batch_floor(1)
                    .with_get_limiter(limiter(BATCH_PERMITS))
                    .with_memory_budget(Arc::new(ravel_memory::MemoryBudget::new(limit)))
            })
            .await;
            let batches = batched.batches.len() as u64;
            assert_eq!(batches, expected_batches, "{label}: batches");
            assert_eq!(batched.decoded(), whole.decoded(), "{label}: same samples");
            assert!(
                batched.scan_gets() <= whole.scan_gets() + sections * (batches - 1),
                "{label}: {} scan GETs over {batches} batches, unbatched {}",
                batched.scan_gets(),
                whole.scan_gets()
            );
            assert!(
                batched.scan_bytes() <= whole.scan_bytes(),
                "{label}: {} wire bytes, unbatched {}",
                batched.scan_bytes(),
                whole.scan_bytes()
            );
            if gap == 0 {
                assert_eq!(
                    batched.scan_bytes(),
                    whole.scan_bytes(),
                    "{label}: with no gap bridged, the same wire bytes"
                );
            }
        }
    }

    /// A budget below one batch refuses that batch before its GET, naming the
    /// batch's own bytes, and returns no partial result: the store serves the
    /// open and catalog GETs and no page GET.
    #[tokio::test]
    async fn a_limit_below_one_batch_refuses_before_any_page_get() {
        let (bytes, tenant_hash, seg_ref) = batched_l1_segment(64, 256, false);
        let whole = batch_run(&bytes, tenant_hash, &seg_ref, &[], |f| {
            ranged_l1(f).with_fetch_batch_floor(u64::MAX)
        })
        .await;
        let page_bytes = whole.scan_bytes();
        let catalog = whole.batches[0].budget_reserved - whole.batches[0].batch_reserved;
        let floor = page_bytes / 8;
        let fits = batch_run(&bytes, tenant_hash, &seg_ref, &[], |f| {
            ranged_l1(f)
                .with_fetch_batch_floor(floor)
                .with_memory_budget(Arc::new(ravel_memory::MemoryBudget::new(
                    catalog + page_bytes,
                )))
        })
        .await;
        // Cut on the decoded bytes as well as the pages: nine batches on the
        // pages alone.
        assert_eq!(fits.batches.len(), 16, "batches");
        let first_batch = fits.batches[0].batch_reserved;
        let open_and_catalog_gets = fits.store_gets - fits.scan_gets();

        let budget = Arc::new(ravel_memory::MemoryBudget::new(catalog + first_batch - 1));
        let refused = batch_run(&bytes, tenant_hash, &seg_ref, &[], |f| {
            ranged_l1(f)
                .with_fetch_batch_floor(floor)
                .with_memory_budget(Arc::clone(&budget))
        })
        .await;
        match &refused.decoded {
            Err(FetchError::FetchMemoryExhausted {
                requested, limit, ..
            }) => {
                assert_eq!(
                    *requested, first_batch,
                    "the refusal names the batch's bytes"
                );
                assert_eq!(*limit, catalog + first_batch - 1);
            }
            other => panic!("expected FetchMemoryExhausted, got {other:?}"),
        }
        assert!(refused.batches.is_empty(), "no batch was fetched");
        assert_eq!(refused.scan_gets(), 0, "no page GET was accounted");
        assert_eq!(
            refused.store_gets, open_and_catalog_gets,
            "the store served the open and catalog GETs and no page GET"
        );
        assert_eq!(budget.reserved(), 0, "the refusal holds nothing");
    }

    /// Issue #4118: a batch's decoded runs are reserved before the batch is
    /// decoded. A budget that holds the open, the catalog and the batch's
    /// pages but is one byte short of its decoded runs refuses with the
    /// decoded figure, after the page GET and before any page is decoded: the
    /// scan accounted no decompressed bytes.
    #[tokio::test]
    async fn a_batch_whose_decode_does_not_fit_is_refused_before_it_decodes() {
        let (bytes, tenant_hash, seg_ref) = batched_l1_segment(64, 256, false);
        let one_batch = |f: SegmentFetcher| ranged_l1(f).with_fetch_batch_floor(u64::MAX);
        let whole = batch_run(&bytes, tenant_hash, &seg_ref, &[], one_batch).await;
        assert_eq!(whole.batches.len(), 1);
        assert!(
            whole.phases.scan.decompressed_bytes > 0,
            "the unbudgeted read decodes its pages"
        );
        let first = whole.batches[0];
        assert!(first.decoded_len > 0);
        assert_eq!(
            first.decode_groups, 1,
            "a scalar batch decodes as one group"
        );
        let limit = first.budget_reserved + first.decoded_len - 1;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let refused = batch_run(&bytes, tenant_hash, &seg_ref, &[], |f| {
            one_batch(f).with_memory_budget(Arc::clone(&budget))
        })
        .await;
        match &refused.decoded {
            Err(FetchError::FetchMemoryExhausted {
                requested,
                limit: refused_limit,
                ..
            }) => {
                assert_eq!(*requested, first.decoded_len, "the batch's decoded runs");
                assert_eq!(*refused_limit, limit);
            }
            other => panic!("expected FetchMemoryExhausted, got {other:?}"),
        }
        assert_eq!(refused.batches.len(), 1, "the batch's pages were fetched");
        assert_eq!(
            refused.phases.scan.decompressed_bytes, 0,
            "no page was decoded"
        );
        assert_eq!(budget.reserved(), 0, "the refusal holds nothing");
    }

    /// Positive buckets per histogram of the issue #4198 fixtures: each
    /// sample's span and bucket vectors hold more than its inline value.
    const WIDE_BUCKETS: usize = 64;

    /// Issue #4198: a histogram series' decode is charged its span and bucket
    /// vectors, bounded from its fetched pages, before it runs. Every fourth
    /// series of the part is a histogram of [`WIDE_BUCKETS`] buckets in one
    /// span. The one batch's decode charge covers every sample's inline
    /// columns and those vectors, and a budget one byte short of it refuses
    /// with that figure before any page is decoded.
    #[tokio::test]
    async fn a_histogram_batch_charges_its_buckets_before_it_decodes() {
        const COUNT: usize = 16;
        const SAMPLES: usize = 64;
        let (bytes, tenant_hash, seg_ref) =
            batched_l1_segment_of(COUNT, SAMPLES, true, WIDE_BUCKETS);
        let one_batch = |f: SegmentFetcher| ranged_l1(f).with_fetch_batch_floor(u64::MAX);
        let whole = batch_run(&bytes, tenant_hash, &seg_ref, &[], one_batch).await;
        assert_eq!(whole.batches.len(), 1);
        let first = whole.batches[0];
        assert_eq!(first.decode_groups, 1, "an unbounded batch is one group");
        assert_eq!(first.first_group_charge, first.decoded_len);
        let histogram_samples = (COUNT / 4 * SAMPLES) as u64;
        let scalar_samples = (COUNT * SAMPLES) as u64 - histogram_samples;
        let inline = scalar_samples * 16
            + histogram_samples * (16 + 2 * std::mem::size_of::<HistogramValue>() as u64);
        // One span and WIDE_BUCKETS counts, 8 bytes each, per histogram.
        let heap = histogram_samples * 8 * (1 + WIDE_BUCKETS as u64);
        assert!(
            first.decoded_len >= inline + heap,
            "the decode charge {} B covers the columns ({inline} B) and the span and bucket \
             vectors ({heap} B)",
            first.decoded_len
        );
        let limit = first.budget_reserved + first.decoded_len - 1;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let refused = batch_run(&bytes, tenant_hash, &seg_ref, &[], |f| {
            one_batch(f).with_memory_budget(Arc::clone(&budget))
        })
        .await;
        match &refused.decoded {
            Err(FetchError::FetchMemoryExhausted { requested, .. }) => {
                assert_eq!(*requested, first.decoded_len, "the batch's decode charge");
            }
            other => panic!("expected FetchMemoryExhausted, got {other:?}"),
        }
        assert_eq!(
            refused.phases.scan.decompressed_bytes, 0,
            "no page was decoded"
        );
        assert_eq!(budget.reserved(), 0, "the refusal holds nothing");
    }

    /// Issue #4198: a batch whose pages and inline columns fit
    /// `fetch_batch_bytes` but whose span and bucket vectors take its decode
    /// past it decodes in groups, one at a time, each reserving at most
    /// `fetch_batch_bytes` unless it holds a single series, and answers
    /// bitwise what the one-group decode answers. The budget holds the
    /// batch's pages and one group, not the whole decode.
    #[tokio::test]
    async fn a_batch_over_its_decode_share_decodes_in_groups() {
        const COUNT: usize = 16;
        const SAMPLES: usize = 64;
        let (bytes, tenant_hash, seg_ref) =
            batched_l1_segment_of(COUNT, SAMPLES, true, WIDE_BUCKETS);
        let whole = batch_run(&bytes, tenant_hash, &seg_ref, &[], |f| {
            ranged_l1(f).with_fetch_batch_floor(u64::MAX)
        })
        .await;
        let first = whole.batches[0];
        let batch_bytes = first.decoded_len / 2;
        let limit = first.budget_reserved + batch_bytes;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let configure = |f: SegmentFetcher| {
            ranged_l1(f)
                .with_fetch_batch_floor(batch_bytes)
                .with_memory_budget(Arc::clone(&budget))
        };
        assert_eq!(
            configure(SegmentFetcher::new(Arc::new(MemoryStore::new()))).fetch_batch_bytes(),
            batch_bytes
        );
        let grouped = batch_run(&bytes, tenant_hash, &seg_ref, &[], configure).await;
        assert_eq!(
            grouped.batches.len(),
            1,
            "the pages and columns are one batch"
        );
        let b = grouped.batches[0];
        assert!(b.decode_groups > 1, "{} groups", b.decode_groups);
        assert!(
            b.largest_shared_group_charge <= batch_bytes,
            "a group reserves {} B, over fetch_batch_bytes ({batch_bytes} B)",
            b.largest_shared_group_charge
        );
        assert!(
            first.budget_reserved + b.decoded_len > limit,
            "the groups together would not fit the budget"
        );
        assert_eq!(
            grouped.decoded(),
            whole.decoded(),
            "bitwise the same samples"
        );
        assert_eq!(budget.reserved(), 0, "every group released its reservation");
    }

    /// L0 is never batched: under a fetch share far below its pages an L0
    /// fetch issues exactly the GETs and wire bytes it issues unbudgeted, one
    /// batch, within the per-segment pin of `MAX_GETS_PER_L0_SEGMENT_FETCH`.
    #[tokio::test]
    async fn l0_is_one_batch_whatever_the_fetch_share() {
        let (bytes, tenant_hash, seg_ref, order) = many_run_segment();
        let alternate = order
            .iter()
            .step_by(2)
            .cloned()
            .collect::<Vec<_>>()
            .join("|");
        let matchers = [LabelMatcher::regex("__name__", alternate).expect("regex")];
        // The first GET (16-byte tail), the footer chase, one catalog GET and
        // the four bounded page-range GETs.
        const GETS: u64 = 7;
        let unbudgeted = batch_run(&bytes, tenant_hash, &seg_ref, &matchers, ranged_l1).await;
        assert_eq!(unbudgeted.batches.len(), 1);
        let pages = unbudgeted.batches[0].batch_reserved;
        let held = unbudgeted.batches[0].segment_reserved + pages;
        let decoded = unbudgeted.batches[0].decoded_len;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(2 * (held + decoded)));
        let configure = |f: SegmentFetcher| {
            ranged_l1(f)
                .with_fetch_batch_floor(1)
                .with_get_limiter(limiter(BATCH_PERMITS))
                .with_memory_budget(Arc::clone(&budget))
        };
        let share =
            configure(SegmentFetcher::new(Arc::new(MemoryStore::new()))).fetch_batch_bytes();
        assert!(
            share < pages && share < decoded,
            "an L1 part of these pages would be cut into batches on its pages and on its \
             decoded bytes: share {share}, pages {pages}, decoded {decoded}"
        );
        let budgeted = batch_run(&bytes, tenant_hash, &seg_ref, &matchers, configure).await;
        assert_eq!(budgeted.batches.len(), 1, "one batch");
        assert_eq!(unbudgeted.store_gets, GETS);
        assert_eq!(budgeted.store_gets, GETS, "GETs");
        assert!(budgeted.store_gets <= MAX_GETS_PER_L0_SEGMENT_FETCH);
        assert_eq!(budgeted.scan_gets(), unbudgeted.scan_gets());
        assert_eq!(budgeted.scan_bytes(), unbudgeted.scan_bytes(), "wire bytes");
        assert_eq!(budgeted.decoded(), unbudgeted.decoded());
    }

    /// `open_segment` reserves each GET before issuing it and its regions hold
    /// the reservation (ADR-1170 decision 2): the footer tail and the footer
    /// chase on a ranged open, the whole object on a whole-object open. A
    /// budget below the GET refuses before it, naming the GET's bytes.
    #[tokio::test]
    async fn open_segment_reserves_each_get_before_issuing_it() {
        const TAIL: u64 = 16;
        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let bytes = store
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("get bytes")
            .data;
        let open = |budget: u64, threshold: u64| {
            let bytes = bytes.clone();
            let seg_ref = seg_ref.clone();
            async move {
                let counted = counting_store(bytes, &seg_ref.data_object_key).await;
                let backend: Arc<dyn ObjectStoreBackend> = counted.clone();
                let budget = Arc::new(ravel_memory::MemoryBudget::new(budget));
                let fetcher = SegmentFetcher::new(backend)
                    .with_whole_object_threshold(threshold)
                    .with_suffix_len(TAIL)
                    .with_memory_budget(Arc::clone(&budget));
                let accounting = QueryAccounting::new();
                let opened = fetcher
                    .open_segment(tenant_hash, &seg_ref, &accounting)
                    .await
                    .map(|(_, _, _, regions)| regions);
                let held = budget.reserved();
                let get_bytes = accounting.snapshot().s3_bytes(AccountedOp::Get);
                (
                    opened,
                    held,
                    get_bytes,
                    counted.sequence_progress(0),
                    budget,
                )
            }
        };

        // Ranged: the tail GET and the footer chase, each reserved.
        let (opened, held, get_bytes, gets, budget) = open(1 << 20, 0).await;
        let regions = opened.expect("ranged open");
        assert_eq!(gets, 2, "the tail and the footer chase");
        assert_eq!(held, get_bytes, "every byte the open fetched is reserved");
        assert_eq!(regions.reserved_bytes(), held, "and held by its regions");
        drop(regions);
        assert_eq!(budget.reserved(), 0);
        let chase = get_bytes - TAIL;

        // A budget below the tail refuses before the first GET.
        let (opened, _, _, gets, _) = open(TAIL - 1, 0).await;
        match opened {
            Err(FetchError::FetchMemoryExhausted { requested, .. }) => {
                assert_eq!(requested, TAIL);
            }
            other => panic!("expected FetchMemoryExhausted, got {:?}", other.err()),
        }
        assert_eq!(gets, 0, "no GET was issued");

        // A budget that fits the tail but not the chase refuses the chase.
        let (opened, _, _, gets, budget) = open(TAIL + chase - 1, 0).await;
        match opened {
            Err(FetchError::FetchMemoryExhausted { requested, .. }) => {
                assert_eq!(requested, chase);
            }
            other => panic!("expected FetchMemoryExhausted, got {:?}", other.err()),
        }
        assert_eq!(gets, 1, "only the tail GET was issued");
        assert_eq!(budget.reserved(), 0);

        // Whole object: one GET of the object, reserved; one byte short refuses.
        let (opened, held, _, gets, _) = open(1 << 20, u64::MAX).await;
        assert_eq!(gets, 1);
        assert_eq!(held, seg_ref.object_size);
        drop(opened);
        let (opened, _, _, gets, _) = open(seg_ref.object_size - 1, u64::MAX).await;
        match opened {
            Err(FetchError::FetchMemoryExhausted { requested, .. }) => {
                assert_eq!(requested, seg_ref.object_size);
            }
            other => panic!("expected FetchMemoryExhausted, got {:?}", other.err()),
        }
        assert_eq!(gets, 0, "no GET was issued");
    }

    #[test]
    fn fetched_regions_slice_is_zero_copy_within_one_buffer() {
        let mut regions = FetchedRegions::default();
        let buf = Bytes::from(vec![0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
        let base = buf.as_ptr() as usize;
        // Buffer lives at absolute offset 100, spanning [100, 110).
        regions.insert(100, buf);

        assert!(regions.covers(102, 108));
        assert!(
            !regions.covers(95, 105),
            "must not claim to cover a left overhang"
        );
        assert!(
            !regions.covers(105, 115),
            "must not claim to cover a right overhang"
        );

        let s = regions.slice(103, 4).expect("sub-range is covered");
        assert_eq!(&s[..], &[3u8, 4, 5, 6]);
        // Zero-copy (ADR-0013, fetcher.rs FetchedRegions::slice comment): the
        // returned Bytes points into the original allocation at base + 3, not
        // a fresh copy. Compared as integers to avoid `unsafe` pointer math
        // (unsafe is denied workspace-wide).
        assert_eq!(s.as_ptr() as usize, base + 3);
        // Out-of-range slice is rejected, never a copy of the wrong bytes.
        assert!(regions.slice(108, 4).is_none());
    }

    /// A `FaultStore` whose only rule is a long run of pass-throughs on the
    /// object key, so `sequence_progress(0)` faithfully counts the GETs a
    /// fetch issued (the same GET-counting trick as tests/fetch_multi_get.rs).
    async fn counting_store(bytes: Bytes, key: &str) -> Arc<FaultStore<MemoryStore>> {
        counting_store_of(bytes, key, 64).await
    }

    /// [`counting_store`] counting up to `gets` GETs.
    async fn counting_store_of(
        bytes: Bytes,
        key: &str,
        gets: usize,
    ) -> Arc<FaultStore<MemoryStore>> {
        let inner = MemoryStore::new();
        inner
            .put(key, bytes, PutOptions::default())
            .await
            .expect("put segment object");
        let mut seq = Sequence::new(Op::Get).with_key_contains(key);
        for _ in 0..gets {
            seq = seq.then_passthrough();
        }
        Arc::new(FaultStore::new(
            inner,
            FaultPlan::empty().with_sequence(seq),
        ))
    }

    /// Opening a segment once with `fetch_soa_and_histograms`
    /// returns byte-for-byte the same scalar and histogram series the two
    /// separate `fetch_soa` + `fetch_histograms` passes did, while issuing
    /// strictly fewer GETs (one segment open instead of two).
    #[tokio::test]
    async fn fetch_soa_and_histograms_matches_separate_passes_in_one_open() {
        let (mem, tenant_hash, seg_ref) = write_histogram_test_segment().await;
        let bytes = mem
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("get bytes")
            .data;

        let ref_store = counting_store(bytes.clone(), &seg_ref.data_object_key).await;
        let ref_backend: Arc<dyn ObjectStoreBackend> = ref_store.clone();
        let ref_fetcher = SegmentFetcher::new(ref_backend);
        let (soa_ref, _s) = ref_fetcher
            .fetch_soa(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch_soa");
        let hist_ref = ref_fetcher
            .fetch_histograms(tenant_hash, &seg_ref, &[])
            .await
            .expect("fetch_histograms");
        let two_pass_gets = ref_store.sequence_progress(0);

        let comb_store = counting_store(bytes, &seg_ref.data_object_key).await;
        let comb_backend: Arc<dyn ObjectStoreBackend> = comb_store.clone();
        let (mut soa, _s2, mut hist) = SegmentFetcher::new(comb_backend)
            .fetch_soa_and_histograms(tenant_hash, &seg_ref, &[])
            .await
            .expect("combined fetch");
        let combined_gets = comb_store.sequence_progress(0);

        let mut soa_ref = soa_ref;
        soa.sort_by_key(|s| s.series_id.0);
        soa_ref.sort_by_key(|s| s.series_id.0);
        assert_eq!(soa.len(), soa_ref.len());
        for (x, y) in soa.iter().zip(soa_ref.iter()) {
            assert_eq!(x.series_id, y.series_id);
            assert_eq!(x.labels, y.labels);
            assert_eq!(x.timestamps, y.timestamps);
            let xv: Vec<u64> = x.values.iter().map(|v| v.to_bits()).collect();
            let yv: Vec<u64> = y.values.iter().map(|v| v.to_bits()).collect();
            assert_eq!(xv, yv);
        }

        let mut hist_ref = hist_ref;
        hist.sort_by_key(|s| s.series_id.0);
        hist_ref.sort_by_key(|s| s.series_id.0);
        assert_eq!(hist.len(), hist_ref.len());
        for (x, y) in hist.iter().zip(hist_ref.iter()) {
            assert_eq!(x.series_id, y.series_id);
            assert_eq!(x.labels, y.labels);
            assert_eq!(x.timestamps, y.timestamps);
            assert_eq!(x.values, y.values);
        }

        assert_eq!(
            two_pass_gets, 2,
            "the two separate passes open the segment twice"
        );
        assert_eq!(
            combined_gets, 1,
            "the merged pass opens the small segment exactly once"
        );
    }

    /// Below the whole-object threshold the first GET reads the
    /// entire object (one request, no footer probe) regardless of `suffix_len`;
    /// above it the footer tail read runs and a tiny footer length forces the
    /// `NeedRange` chase into more than one GET. Both decode identical data.
    #[tokio::test]
    async fn size_aware_first_get_reads_whole_small_object_else_footer_tail() {
        let (mem, tenant_hash, seg_ref) = write_test_segment().await;
        let bytes = mem
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("get bytes")
            .data;
        let size = seg_ref.object_size;

        // Below threshold: one whole-object GET even with a 16-byte suffix.
        let whole_store = counting_store(bytes.clone(), &seg_ref.data_object_key).await;
        let whole_backend: Arc<dyn ObjectStoreBackend> = whole_store.clone();
        let whole = SegmentFetcher::new(whole_backend)
            .with_whole_object_threshold(size + 1)
            .with_suffix_len(16)
            .fetch(tenant_hash, &seg_ref, &[])
            .await
            .expect("whole-object fetch");
        assert_eq!(
            whole_store.sequence_progress(0),
            1,
            "below threshold the fetch reads the whole object in one GET"
        );

        // Above threshold (whole-object disabled) with a tiny footer length:
        // the footer NeedRange chase issues at least a second GET.
        let tail_store = counting_store(bytes, &seg_ref.data_object_key).await;
        let tail_backend: Arc<dyn ObjectStoreBackend> = tail_store.clone();
        let tailed = SegmentFetcher::new(tail_backend)
            .with_whole_object_threshold(0)
            .with_suffix_len(16)
            .fetch(tenant_hash, &seg_ref, &[])
            .await
            .expect("footer tail fetch");
        assert!(
            tail_store.sequence_progress(0) >= 2,
            "above threshold the footer tail read issues a second probe, got {}",
            tail_store.sequence_progress(0)
        );

        let mut a = whole;
        let mut b = tailed;
        a.sort_by_key(|s| s.series_id.0);
        b.sort_by_key(|s| s.series_id.0);
        assert_eq!(a.len(), b.len());
        for (x, y) in a.iter().zip(b.iter()) {
            assert_eq!(x.series_id, y.series_id);
            assert_eq!(x.samples.len(), y.samples.len());
            for (sx, sy) in x.samples.iter().zip(y.samples.iter()) {
                assert_eq!(sx.ts_ns, sy.ts_ns);
                assert_eq!(sx.value.to_bits(), sy.value.to_bits());
            }
        }
    }

    #[test]
    fn fetched_regions_does_not_cover_a_range_straddling_two_buffers() {
        // A sub-range that spans a buffer boundary is reported uncovered, so
        // the fetcher refetches it rather than stitching bytes from two GETs.
        let mut regions = FetchedRegions::default();
        regions.insert(0, Bytes::from(vec![0u8; 10]));
        regions.insert(10, Bytes::from(vec![1u8; 10]));
        assert!(regions.covers(2, 8));
        assert!(regions.covers(12, 18));
        assert!(!regions.covers(8, 12), "a straddling range is not covered");
        assert!(regions.slice(8, 4).is_none());
    }

    /// A `Layer` that records every `record()` call's field names, keyed by
    /// which span it landed on (by name), so a test can assert a field never
    /// lands on the wrong span.
    #[derive(Clone, Default)]
    struct RecordCollector {
        hits: std::sync::Arc<std::sync::Mutex<Vec<(String, &'static str)>>>,
    }

    impl<S> tracing_subscriber::Layer<S> for RecordCollector
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        fn on_record(
            &self,
            id: &tracing::span::Id,
            values: &tracing::span::Record<'_>,
            ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct FieldNames(Vec<&'static str>);
            impl tracing::field::Visit for FieldNames {
                fn record_u64(&mut self, field: &tracing::field::Field, _value: u64) {
                    self.0.push(field.name());
                }
                fn record_debug(
                    &mut self,
                    _field: &tracing::field::Field,
                    _value: &dyn std::fmt::Debug,
                ) {
                }
            }
            let mut names = FieldNames(Vec::new());
            values.record(&mut names);
            let span_name = ctx
                .span(id)
                .map(|s| s.name().to_string())
                .unwrap_or_default();
            if let Ok(mut hits) = self.hits.lock() {
                for name in names.0 {
                    hits.push((span_name.clone(), name));
                }
            }
        }
    }

    /// Discriminating regression test for the checkpoint-review bug: the
    /// phase functions (`open_segment`, `decode_selected`,
    /// `fetch_pages`, `build_scalar_decodes`, ...) used to record their
    /// per-phase `s3_requests`/`s3_bytes`/`series_matched`/
    /// `decompressed_bytes` fields via `tracing::Span::current()`. Every phase
    /// span is `debug`-level; at INFO (the production default) they are
    /// disabled, and entering a disabled span is a no-op that never changes
    /// what `Span::current()` returns. `Span::current()` would then resolve to
    /// the nearest *enabled* ancestor -- in production, the `sql_query`/
    /// `analytics_query` request-level span, which declares the identical
    /// field names -- and a phase's `record()` call would land there instead,
    /// visible to any subscriber that observes intermediate `on_record`
    /// events (a live/streaming trace exporter, not just a backend that reads
    /// the span once it closes).
    ///
    /// This installs an INFO-only filter (so every phase span here is
    /// disabled, matching production) with a "request_span" standing in for
    /// `sql_query`/`analytics_query`, entered around the fetch exactly as
    /// `services/ravel-server/src/sql.rs` enters its own request span. It
    /// asserts no `s3_requests`/`s3_bytes` field is ever recorded onto
    /// anything: the fix's `debug_span!`/`.instrument()` (or, for the sync
    /// decode functions, `span.enter()`) handles mean every phase's `record()`
    /// call targets its own (disabled, so silently dropped) span, never the
    /// ambient one. Before the fix, this test fails: the collector observes
    /// `s3_requests`/`s3_bytes` recorded on `"request_span"`.
    #[tokio::test]
    // Holds the test_tracing serialization guard across `.await`; the
    // current-thread test runtime runs this future to completion with no other
    // task, so there is no deadlock risk the lint guards against.
    #[allow(clippy::await_holding_lock)]
    async fn phase_spans_never_record_onto_the_ambient_span_when_disabled() {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;

        // This installs an INFO-only subscriber, whose max-level hint is
        // process-global: while it is the default it disables every
        // `debug_span!` on every thread. A concurrent test that counts such
        // spans would silently miss them. Hold the shared guard so this test
        // never overlaps those (see `crate::test_tracing`).
        let _serial = crate::test_tracing::guard();

        let collector = RecordCollector::default();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_subscriber::filter::LevelFilter::INFO)
            .with(collector.clone());
        let _guard = subscriber.set_default();

        let (store, tenant_hash, seg_ref) = write_test_segment().await;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let fetcher = SegmentFetcher::new(backend);

        // Stands in for `sql_query`/`analytics_query`: INFO level, so
        // enabled, declaring the same field names the phase spans do.
        let request_span = tracing::info_span!(
            "request_span",
            s3_requests = tracing::field::Empty,
            s3_bytes = tracing::field::Empty,
        );
        async {
            fetcher
                .fetch_soa(tenant_hash, &seg_ref, &[])
                .await
                .expect("fetch_soa succeeds")
        }
        .instrument(request_span.clone())
        .await;

        let hits = collector.hits.lock().expect("lock").clone();
        let leaked: Vec<_> = hits
            .iter()
            .filter(|(_, field)| *field == "s3_requests" || *field == "s3_bytes")
            .collect();
        assert!(
            leaked.is_empty(),
            "a disabled phase span's s3_requests/s3_bytes record() call must \
             never land on any other span (production's request-level span \
             declares the same field names): got {leaked:?}"
        );
    }

    /// A fresh RAM-only ADR-0046 read cache, sized well above any test object
    /// so nothing evicts mid-test.
    fn ram_cache() -> Arc<ravel_cache::Cache<CacheFetchError>> {
        let limits = ravel_cache::CacheLimits::new(64 * 1024 * 1024, 1024, 64 * 1024 * 1024);
        Arc::new(ravel_cache::Cache::new(limits))
    }

    /// Puts `bytes` on a fresh `MemoryStore` under `key`. `MemoryStore` is the
    /// object-store semantics oracle and returns the object's whole
    /// `total_size` on a `Range` GET exactly as S3 does, so an absolute footer
    /// tail range resolves the same `total_size` a suffix would have.
    async fn store_from_bytes(key: &str, bytes: Bytes) -> Arc<MemoryStore> {
        let store = Arc::new(MemoryStore::new());
        store
            .put(key, bytes, PutOptions::default())
            .await
            .expect("put segment object");
        store
    }

    fn assert_fetched_eq(got: &[FetchedSeries], truth: &[FetchedSeries]) {
        assert_eq!(got.len(), truth.len(), "series count differs");
        for (x, y) in got.iter().zip(truth.iter()) {
            assert_eq!(x.series_id, y.series_id);
            assert_eq!(x.labels, y.labels);
            assert_eq!(x.samples.len(), y.samples.len());
            for (sx, sy) in x.samples.iter().zip(y.samples.iter()) {
                assert_eq!(sx.ts_ns, sy.ts_ns);
                // Bit-pattern equality: NaN payloads and -0.0 are significant
                // (CLAUDE.md testing patterns).
                assert_eq!(sx.value.to_bits(), sy.value.to_bits());
            }
        }
    }

    /// Issue #811: with the object size known, the footer is read as an
    /// absolute tail range that ADR-0046's read cache serves, so a second open
    /// of the same large segment issues EXACTLY ZERO footer GETs.
    ///
    /// Per-phase, not pooled: `open_segment` reads only the footer (no catalog
    /// or page GETs), so the `QueryAccounting` handle passed to it counts the
    /// footer-open phase alone. A pooled query-wide counter would fold the
    /// catalog and page GETs in and could hide an extra footer round trip.
    ///
    /// This is the test the deliverable says must fail against the pre-fix
    /// code: flip the sized-ref branch in `open_segment` back to
    /// `GetRange::Suffix(self.suffix_len)` and the second open's
    /// `s3_requests(Get)` becomes 1 (a suffix GET bypasses the cache), so the
    /// `== 0` assertion fails. Verified failing during development.
    #[tokio::test]
    async fn second_open_of_large_segment_issues_exactly_zero_footer_gets() {
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        assert!(
            seg_ref.object_size > DEFAULT_SUFFIX_LEN,
            "the segment must exceed the {DEFAULT_SUFFIX_LEN} B footer tail so the \
             footer read is a genuine absolute tail range, got {} B",
            seg_ref.object_size
        );

        let store = store_from_bytes(&seg_ref.data_object_key, bytes).await;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        // whole_object_threshold below the object size forces the footer tail
        // path (not the whole-object read); the cache makes the tail reusable.
        let fetcher = SegmentFetcher::new(backend)
            .with_whole_object_threshold(1024)
            .with_cache(ram_cache());

        // First open: a genuine miss. Exactly one footer GET (the absolute tail
        // range; the 64 KiB default tail covers this object's footer, so no
        // NeedRange chase), which populates the cache.
        let acct1 = QueryAccounting::new();
        fetcher
            .open_segment(tenant_hash, &seg_ref, &acct1)
            .await
            .expect("first open");
        let s1 = acct1.snapshot();
        assert_eq!(
            s1.s3_requests(AccountedOp::Get),
            1,
            "first open reads the footer tail with exactly one store GET"
        );
        // The single-GET assertion above only holds while the footer plus
        // trailer fit inside the tail range. If a format change grew the footer
        // past DEFAULT_SUFFIX_LEN the read would take a NeedRange chase and a
        // second GET, and the assertion above would fail without saying why.
        // Pin the precondition against the observable so drift names itself.
        assert!(
            s1.s3_bytes(AccountedOp::Get) <= DEFAULT_SUFFIX_LEN,
            "the footer plus trailer must fit inside the {DEFAULT_SUFFIX_LEN} B              tail for this to be a single-GET open; read {} B, which means the              footer outgrew the tail and the read took a NeedRange chase",
            s1.s3_bytes(AccountedOp::Get)
        );
        assert_eq!(s1.cache_hits, 0, "first open is a genuine cache miss");

        // Second open of the same segment: the footer tail range is served from
        // the read cache. Zero footer GETs, zero footer bytes off the store.
        let acct2 = QueryAccounting::new();
        fetcher
            .open_segment(tenant_hash, &seg_ref, &acct2)
            .await
            .expect("second open");
        let s2 = acct2.snapshot();
        assert_eq!(
            s2.s3_requests(AccountedOp::Get),
            0,
            "the second open must issue zero footer GETs: the absolute tail range \
             is served from the read cache (issue #811)"
        );
        assert_eq!(
            s2.s3_bytes(AccountedOp::Get),
            0,
            "a cache-served footer transfers zero store bytes"
        );
        assert_eq!(s2.cache_hits, 1, "the footer read is exactly one cache hit");
        assert!(
            s2.cache_bytes > 0,
            "the cache hit served the footer bytes, got {} B",
            s2.cache_bytes
        );
        assert_eq!(
            fetcher.suffix_fallbacks(),
            0,
            "a sized ref never takes the uncacheable suffix fallback"
        );
    }

    /// The footer `NeedRange` chase reads correct data on both the sized
    /// (absolute-range) path and the sizeless (suffix-fallback) path, and the
    /// fallback is observable (issue #811). A 16-byte footer length forces the
    /// first read to miss the footer so the chase runs in both cases.
    #[tokio::test]
    async fn footer_needrange_chase_reads_correct_data_for_known_and_absent_size() {
        let (mem, tenant_hash, seg_ref) = write_test_segment().await;
        let bytes = mem
            .get(&seg_ref.data_object_key, GetRange::Full)
            .await
            .expect("get bytes")
            .data;

        // Reference: a plain uncached whole-object read.
        let truth = {
            let store = store_from_bytes(&seg_ref.data_object_key, bytes.clone()).await;
            let backend: Arc<dyn ObjectStoreBackend> = store;
            let mut r = SegmentFetcher::new(backend)
                .fetch(tenant_hash, &seg_ref, &[])
                .await
                .expect("uncached truth fetch");
            r.sort_by_key(|s| s.series_id.0);
            r
        };

        // (a) Known size: whole-object path disabled and a 16-byte tail, so the
        // first GET is an absolute Range that misses the footer and the
        // NeedRange chase re-reads it as another absolute range. Decodes the
        // reference data, and no suffix fallback is taken.
        {
            let store = store_from_bytes(&seg_ref.data_object_key, bytes.clone()).await;
            let backend: Arc<dyn ObjectStoreBackend> = store;
            let fetcher = SegmentFetcher::new(backend)
                .with_whole_object_threshold(0)
                .with_suffix_len(16);
            let mut got = fetcher
                .fetch(tenant_hash, &seg_ref, &[])
                .await
                .expect("sized-ref NeedRange chase");
            got.sort_by_key(|s| s.series_id.0);
            assert_fetched_eq(&got, &truth);
            assert_eq!(
                fetcher.suffix_fallbacks(),
                0,
                "a sized ref takes the absolute-range path, never the suffix fallback"
            );
        }

        // (b) Absent size (`object_size == 0`): the suffix fallback is taken,
        // the NeedRange chase still decodes the reference data, and the
        // fallback is observable exactly once rather than silent.
        {
            let mut sizeless = seg_ref.clone();
            sizeless.object_size = 0;
            let store = store_from_bytes(&seg_ref.data_object_key, bytes.clone()).await;
            let backend: Arc<dyn ObjectStoreBackend> = store;
            let fetcher = SegmentFetcher::new(backend).with_suffix_len(16);
            let mut got = fetcher
                .fetch(tenant_hash, &sizeless, &[])
                .await
                .expect("sizeless-ref suffix NeedRange chase");
            got.sort_by_key(|s| s.series_id.0);
            assert_fetched_eq(&got, &truth);
            assert_eq!(
                fetcher.suffix_fallbacks(),
                1,
                "an unsized ref must take the observable suffix fallback exactly once"
            );
        }
    }

    /// `crate::io_shape::depth_for_object` (issue #1214) mirrors the real
    /// branches `open_segment` -> `decode_selected` -> `fetch_pages`
    /// takes, not just the footer stage. A small object (`object_size` in
    /// `(0, threshold]`) resolves footer, catalog, and pages from one GET:
    /// zero dependent stages, depth 1. Every other case takes the
    /// footer-tail path, whose footer stage is either 1 GET (the tail guess
    /// covers the real footer) or 2 (a `FooterOutcome::NeedRange` chase),
    /// followed by a dependent catalog `ensure_ranges` GET (LABEL_DICT /
    /// SERIES_IDS / SERIES_META, at the object front, never inside the
    /// footer-tail bytes) and a dependent page `ensure_ranges` GET (the run
    /// ranges the catalog just named): up to 4 stages total. The pre-fix
    /// `depth_for_object` tested only `object_size <= whole_object_threshold`,
    /// which is vacuously true for `object_size == 0` against any
    /// non-negative threshold, and so wrongly reported depth 1 -- the
    /// whole-object depth -- for a segment that `open_segment` actually
    /// routes down the footer-tail path.
    ///
    /// Every case below drives the real GET count through a full `.fetch()`
    /// call against a counting store (`FaultStore`'s `sequence_progress`),
    /// not a recomputation from a partial call (`open_segment` alone) that
    /// cannot see the catalog or page stages. Flip the `object_size != 0 &&`
    /// guard back off in `depth_for_object` to watch the `object_size == 0`
    /// assertion in (c) fail: it would then predict 1, not 4.
    #[tokio::test]
    async fn depth_for_object_upper_bounds_the_real_footer_and_page_chain() {
        use crate::io_shape::depth_for_object;

        // (a) Whole-object path: resolves everything from the single first
        // GET, zero dependent stages.
        {
            let (mem, tenant_hash, seg_ref) = write_test_segment().await;
            let bytes = mem
                .get(&seg_ref.data_object_key, GetRange::Full)
                .await
                .expect("get bytes")
                .data;
            let size = seg_ref.object_size;
            let store = counting_store(bytes, &seg_ref.data_object_key).await;
            let backend: Arc<dyn ObjectStoreBackend> = store.clone();
            SegmentFetcher::new(backend)
                .with_whole_object_threshold(size + 1)
                .fetch(tenant_hash, &seg_ref, &[])
                .await
                .expect("whole-object fetch");
            let real_chain = store.sequence_progress(0);
            assert_eq!(
                real_chain, 1,
                "whole-object path resolves footer, catalog, and pages from one GET"
            );
            assert_eq!(
                depth_for_object(size, size + 1),
                1,
                "predicted depth must match the real single-GET chain exactly"
            );
        }

        // (b) Forced footer-tail path with a `NeedRange` chase (`suffix_len`
        // too small to cover the footer): the real chain runs the whole
        // pipeline (footer tail, NeedRange chase, catalog fetch, page
        // fetch), counted from a full `.fetch()` against a counting store,
        // not recomputed from `open_segment` alone.
        {
            let (mem, tenant_hash, seg_ref) = write_test_segment().await;
            let bytes = mem
                .get(&seg_ref.data_object_key, GetRange::Full)
                .await
                .expect("get bytes")
                .data;
            let store = counting_store(bytes, &seg_ref.data_object_key).await;
            let backend: Arc<dyn ObjectStoreBackend> = store.clone();
            SegmentFetcher::new(backend)
                .with_whole_object_threshold(0)
                .with_suffix_len(16)
                .fetch(tenant_hash, &seg_ref, &[])
                .await
                .expect("forced NeedRange chase fetch");
            let real_chain = store.sequence_progress(0);
            assert_eq!(
                real_chain, 4,
                "a 16-byte suffix_len is too small to cover the footer, forcing a \
                 NeedRange chase, and this segment's catalog and page sections sit \
                 outside the footer-tail bytes: footer tail + NeedRange chase + \
                 catalog fetch + page fetch is a 4-GET chain"
            );
            assert_eq!(
                depth_for_object(seg_ref.object_size, 0),
                4,
                "predicted upper bound must equal the real chain exactly in the \
                 worst case"
            );
        }

        // (c) `object_size == 0` (unknown size): takes the SAME footer-tail
        // path as (b), not the whole-object path, even though the pre-fix
        // code's `object_size <= whole_object_threshold` test was vacuously
        // true for 0 against any non-negative threshold. A 250-byte
        // `suffix_len` covers this segment's footer in a single GET (no
        // `NeedRange` chase) without reaching far enough back to also cover
        // the catalog or page sections, so the real chain is 3 (footer +
        // catalog + page), safely within the upper bound of 4.
        {
            let (mem, tenant_hash, seg_ref) = write_test_segment().await;
            let bytes = mem
                .get(&seg_ref.data_object_key, GetRange::Full)
                .await
                .expect("get bytes")
                .data;
            let mut sizeless = seg_ref.clone();
            sizeless.object_size = 0;
            let store = counting_store(bytes, &seg_ref.data_object_key).await;
            let backend: Arc<dyn ObjectStoreBackend> = store.clone();
            SegmentFetcher::new(backend)
                .with_whole_object_threshold(1_000_000)
                .with_suffix_len(250)
                .fetch(tenant_hash, &sizeless, &[])
                .await
                .expect("sizeless fetch");
            let real_chain = store.sequence_progress(0);
            assert_eq!(
                real_chain, 3,
                "a 250-byte suffix_len covers the footer without a NeedRange chase \
                 and without reaching the catalog or page sections: footer + \
                 catalog + page is a 3-GET chain"
            );
            assert_eq!(
                depth_for_object(0, 1_000_000),
                4,
                "object_size == 0 must take the footer-tail upper bound, not the \
                 whole-object depth of 1, even though 0 <= any non-negative \
                 threshold"
            );
        }
    }

    /// End-to-end guard for issue #811 over a full `fetch_soa` (footer +
    /// catalog + pages), not just `open_segment`: a cold query with a cache
    /// attached must succeed, and a second identical query must issue zero
    /// store GETs and zero store bytes because every read -- footer absolute
    /// tail range, catalog ranges, page ranges -- is cache-eligible.
    ///
    /// This also pins the etag regression the footer-through-cache change
    /// introduced and fixed: routing the footer GET through the cache made its
    /// `GetOutcome` etag empty, so the cold query's later ranged store GETs
    /// mismatched the empty pin and failed with `EtagChanged`. A leader miss
    /// now carries the real store etag out of `cached_get`, and an empty pin is
    /// treated as "no pin". Before that fix this test's first query errors.
    #[tokio::test]
    async fn full_query_over_large_segment_is_cache_served_on_second_pass() {
        let (bytes, tenant_hash, seg_ref) = write_sparse_test_segment(4096, 32).await;
        assert!(
            seg_ref.object_size > DEFAULT_SUFFIX_LEN,
            "segment must exceed the footer tail, got {} B",
            seg_ref.object_size
        );
        let store = store_from_bytes(&seg_ref.data_object_key, bytes).await;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let fetcher = SegmentFetcher::new(backend)
            .with_whole_object_threshold(1024)
            .with_cache(ram_cache());
        let matchers = [LabelMatcher::equal("__name__", "sparse_metric_100")];

        // Cold query: succeeds (no EtagChanged) and reads from the store.
        let acct1 = QueryAccounting::new();
        let (mut soa1, _s1) = fetcher
            .fetch_soa_accounted(tenant_hash, &seg_ref, &matchers, &acct1)
            .await
            .expect("cold cached query must not fail with EtagChanged");
        soa1.sort_by_key(|s| s.series_id.0);
        assert_eq!(soa1.len(), 1, "the matcher pins exactly one series");
        assert!(
            acct1.snapshot().total_s3_requests() > 0,
            "the cold query reads from the store"
        );

        // Second identical query: every extent is cache-resident, so zero store
        // GETs and zero store bytes, and the result is bit-identical.
        let acct2 = QueryAccounting::new();
        let (mut soa2, _s2) = fetcher
            .fetch_soa_accounted(tenant_hash, &seg_ref, &matchers, &acct2)
            .await
            .expect("warm cached query");
        soa2.sort_by_key(|s| s.series_id.0);
        let s2 = acct2.snapshot();
        assert_eq!(
            s2.total_s3_requests(),
            0,
            "the second query must issue zero store GETs (footer, catalog and \
             pages are all cache-served; issue #811)"
        );
        assert_eq!(
            s2.total_s3_bytes(),
            0,
            "a fully cache-served query transfers zero store bytes"
        );
        assert!(
            s2.cache_hits > 0,
            "the second query is served from the cache"
        );
        assert_eq!(
            fetcher.suffix_fallbacks(),
            0,
            "a sized ref never falls back"
        );

        assert_eq!(soa1.len(), soa2.len());
        for (a, b) in soa1.iter().zip(soa2.iter()) {
            assert_eq!(a.series_id, b.series_id);
            assert_eq!(a.timestamps, b.timestamps);
            let av: Vec<u64> = a.values.iter().map(|v| v.to_bits()).collect();
            let bv: Vec<u64> = b.values.iter().map(|v| v.to_bits()).collect();
            assert_eq!(av, bv);
        }
    }

    // ------------------------------------------------ issue #1076: ordinal path

    /// Builds an 8-label below-threshold RSEG object (whole SERIES_META present,
    /// so `decode_selected` takes its branch-1). `l0` is `"hot"` on every
    /// `sel_mod`-th series and a per-series unique value otherwise, so an
    /// equality on `l0="hot"` selects exactly `n / sel_mod` series. The other
    /// seven labels give every series a realistic multi-label set. `samples_per`
    /// incompressible samples per series keep the page sections large so the
    /// catalog is a small fraction of the object.
    fn write_ordinal_fixture(
        n: usize,
        samples_per: usize,
        sel_mod: usize,
    ) -> (Bytes, TenantHash, SegmentRef) {
        let tenant_hash = TenantHash([6u8; 16]);
        let writer_id = Uuid::from_u128(1076);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let tenant_id = TenantId::new("t".to_string());
        const NS: i64 = 1_000_000_000;
        let mut inputs = Vec::with_capacity(n);
        for i in 0..n {
            let name = format!("m{i}");
            let l0 = if i % sel_mod == 0 {
                "hot".to_string()
            } else {
                format!("c{i}")
            };
            let pairs = [
                ("__name__", name.clone()),
                ("l0", l0),
                ("l1", format!("a{}", i % 8)),
                ("l2", format!("b{}", i % 16)),
                ("l3", "const".to_string()),
                ("l4", format!("d{}", i % 4)),
                ("l5", format!("e{}", i % 32)),
                ("l6", format!("f{}", i % 3)),
            ];
            let label_set = LabelSet::new(
                pairs
                    .iter()
                    .map(|(k, v)| Label {
                        name: (*k).to_string(),
                        value: v.clone(),
                    })
                    .collect(),
            )
            .expect("valid labels");
            let series_id =
                ravel_types::SeriesId::compute(&tenant_id, &name, &label_set).expect("series id");
            let samples: Vec<ravel_types::Sample> = (0..samples_per)
                .map(|j| {
                    let bits = (i as u64)
                        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                        .wrapping_add((j as u64).wrapping_mul(0xC2B2_AE3D_27D4_EB4F));
                    ravel_types::Sample {
                        ts_ns: (1_000 + j as i64) * NS,
                        value: f64::from_bits(bits),
                    }
                })
                .collect();
            inputs.push(SeriesInput {
                series_id,
                labels: label_set,
                samples,
            });
        }
        let written = SegmentWriter::write(inputs, identity, bounds).expect("write fixture");
        let seg_ref = SegmentRef {
            data_object_key: "test/ordinal-fixture.rseg".to_string(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 0,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 99,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        (written.bytes, tenant_hash, seg_ref)
    }

    /// `ordinal_equals` accepts exactly the shape the ordinal decoder can
    /// answer: a non-empty set of non-empty positive equalities. Every other
    /// shape falls back.
    #[test]
    fn ordinal_equals_admits_only_nonempty_positive_equality() {
        assert_eq!(
            ordinal_equals(&[]),
            None,
            "empty set matches all -> fallback"
        );
        assert_eq!(
            ordinal_equals(&[LabelMatcher::equal("a", "b")]),
            Some(vec![("a", "b")])
        );
        assert_eq!(
            ordinal_equals(&[LabelMatcher::equal("a", "b"), LabelMatcher::equal("c", "d")]),
            Some(vec![("a", "b"), ("c", "d")])
        );
        assert_eq!(
            ordinal_equals(&[LabelMatcher::equal("a", "")]),
            None,
            "empty-value equality means 'absent or empty' -> fallback"
        );
        assert_eq!(
            ordinal_equals(&[
                LabelMatcher::equal("a", "b"),
                LabelMatcher::not_equal("c", "d")
            ]),
            None,
            "a negated matcher in the set -> fallback"
        );
        assert_eq!(
            ordinal_equals(&[LabelMatcher::regex("a", "b").expect("regex")]),
            None,
            "a regex matcher -> fallback"
        );
    }

    /// An equality-only matcher set takes the ordinal path and materializes
    /// exactly the selected series; a same-result regex holds no equality to
    /// narrow by, so a label set is built for every series. Both return
    /// the identical series set and move the identical fetched bytes: the
    /// ordinal path's only difference is the materialization count.
    #[tokio::test]
    async fn ordinal_and_materializing_agree_on_series_and_bytes() {
        const N: usize = 1000;
        const SEL_MOD: usize = 50; // 20 series carry l0="hot"
        const MATCHED: usize = N / SEL_MOD;
        let (bytes, tenant_hash, seg_ref) = write_ordinal_fixture(N, 8, SEL_MOD);

        // Ordinal path: equality on l0.
        let (fetcher_ord, metrics_ord) =
            metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
        let fetcher_ord = fetcher_ord.with_whole_object_threshold(0);
        let eq = [LabelMatcher::equal("l0", "hot")];
        let (soa_ord, _) = fetcher_ord
            .fetch_soa(tenant_hash, &seg_ref, &eq)
            .await
            .expect("ordinal fetch");

        // No equality: an anchored regex selecting exactly l0="hot".
        let (fetcher_mat, metrics_mat) =
            metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
        let fetcher_mat = fetcher_mat.with_whole_object_threshold(0);
        let re = [LabelMatcher::regex("l0", "hot").expect("regex")];
        let (soa_mat, _) = fetcher_mat
            .fetch_soa(tenant_hash, &seg_ref, &re)
            .await
            .expect("materializing fetch");

        // Identical series set (exact count and identities).
        assert_eq!(soa_ord.len(), MATCHED);
        assert_eq!(soa_mat.len(), MATCHED);
        let ids_ord: std::collections::BTreeSet<_> = soa_ord.iter().map(|s| s.series_id).collect();
        let ids_mat: std::collections::BTreeSet<_> = soa_mat.iter().map(|s| s.series_id).collect();
        assert_eq!(ids_ord, ids_mat, "both paths select the identical series");

        // Materialization counts, exact: ordinal builds only the matched label
        // sets, the materializing path builds one per candidate series.
        assert_eq!(
            fetcher_ord.label_sets_materialized(),
            MATCHED as u64,
            "ordinal path materializes only the matched series"
        );
        assert_eq!(
            fetcher_mat.label_sets_materialized(),
            N as u64,
            "materializing path materializes every candidate series"
        );

        // Fetched bytes are identical: same catalog sections, same matched
        // pages. The saving is materializations, not bytes.
        assert_eq!(
            metrics_ord.snapshot().get.bytes,
            metrics_mat.snapshot().get.bytes,
            "both paths move the identical fetched bytes"
        );
    }

    /// An equality on a value no series carries (absent from the LABEL_DICT)
    /// selects zero series on the ordinal path, matching the materializing
    /// path, and materializes nothing.
    #[tokio::test]
    async fn ordinal_equality_on_absent_value_selects_zero() {
        let (bytes, tenant_hash, seg_ref) = write_ordinal_fixture(500, 4, 50);
        let (fetcher, _metrics) = metered_fetcher(&seg_ref.data_object_key, bytes).await;
        let fetcher = fetcher.with_whole_object_threshold(0);
        let eq = [LabelMatcher::equal("l0", "ghost")];
        let (soa, _) = fetcher
            .fetch_soa(tenant_hash, &seg_ref, &eq)
            .await
            .expect("fetch");
        assert_eq!(soa.len(), 0, "absent equality value selects zero series");
        assert_eq!(
            fetcher.label_sets_materialized(),
            0,
            "no series matched, so none is materialized"
        );
    }

    /// `__name__` is an ordinary dictionary label on the ordinal path (the
    /// writer stores it at ordinal 0), so an equality on it selects exactly the
    /// one series carrying that metric name, the same series the materializing
    /// path selects for the anchored regex `__name__=~"m7"`, and materializes
    /// exactly one label set where the materializing path builds all 500.
    #[tokio::test]
    async fn ordinal_equality_on_metric_name_selects_one_series() {
        const N: usize = 500;
        let (bytes, tenant_hash, seg_ref) = write_ordinal_fixture(N, 4, 50);

        let (fetcher_ord, _m1) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
        let fetcher_ord = fetcher_ord.with_whole_object_threshold(0);
        let eq = [LabelMatcher::equal("__name__", "m7")];
        let (soa_ord, _) = fetcher_ord
            .fetch_soa(tenant_hash, &seg_ref, &eq)
            .await
            .expect("ordinal fetch");

        let (fetcher_mat, _m2) = metered_fetcher(&seg_ref.data_object_key, bytes).await;
        let fetcher_mat = fetcher_mat.with_whole_object_threshold(0);
        let re = [LabelMatcher::regex("__name__", "m7").expect("regex")];
        let (soa_mat, _) = fetcher_mat
            .fetch_soa(tenant_hash, &seg_ref, &re)
            .await
            .expect("materializing fetch");

        assert_eq!(soa_ord.len(), 1, "one series carries __name__=m7");
        assert_eq!(soa_mat.len(), 1, "the anchored regex selects the same one");
        assert_eq!(
            soa_ord[0].series_id, soa_mat[0].series_id,
            "the ordinal path selects the series the materializing path selects"
        );
        assert_eq!(
            fetcher_ord.label_sets_materialized(),
            1,
            "the ordinal path materializes only the matched series"
        );
        assert_eq!(
            fetcher_mat.label_sets_materialized(),
            N as u64,
            "the materializing path materializes every candidate series"
        );
    }

    /// A negated equality is not answered by ordinal: a label set is built for
    /// every series, and the result is the correct complement. An equality on the
    /// same label takes the ordinal path over the same fixture.
    #[tokio::test]
    async fn negated_equality_falls_back_and_stays_correct() {
        const N: usize = 400;
        const SEL_MOD: usize = 40; // 10 series carry l0="hot"
        let (bytes, tenant_hash, seg_ref) = write_ordinal_fixture(N, 4, SEL_MOD);

        let (fetcher_ne, _m1) = metered_fetcher(&seg_ref.data_object_key, bytes.clone()).await;
        let fetcher_ne = fetcher_ne.with_whole_object_threshold(0);
        let ne = [LabelMatcher::not_equal("l0", "hot")];
        let (soa_ne, _) = fetcher_ne
            .fetch_soa(tenant_hash, &seg_ref, &ne)
            .await
            .expect("ne fetch");
        assert_eq!(
            soa_ne.len(),
            N - N / SEL_MOD,
            "negated equality returns the complement"
        );
        assert_eq!(
            fetcher_ne.label_sets_materialized(),
            N as u64,
            "negated equality materializes the whole catalog (fallback)"
        );

        let (fetcher_eq, _m2) = metered_fetcher(&seg_ref.data_object_key, bytes).await;
        let fetcher_eq = fetcher_eq.with_whole_object_threshold(0);
        let eq = [LabelMatcher::equal("l0", "hot")];
        let (soa_eq, _) = fetcher_eq
            .fetch_soa(tenant_hash, &seg_ref, &eq)
            .await
            .expect("eq fetch");
        assert_eq!(soa_eq.len(), N / SEL_MOD);
        assert_eq!(
            fetcher_eq.label_sets_materialized(),
            (N / SEL_MOD) as u64,
            "equality takes the ordinal path (materializes only matches)"
        );
    }

    /// Differential property test: over random label sets and random
    /// equality-only matcher sets, the ordinal decoder
    /// (`decode_catalog_matching_v4`) and the materialize-then-filter path
    /// (`decode_catalog_v4` + `matches_series`) return the identical series set.
    mod ordinal_differential {
        use super::{Label, SegmentWriter, SeriesInput};
        use proptest::prelude::*;
        use ravel_promql::{LabelMatcher, matches_series};
        use ravel_segment::{
            ReaderLimits, decode_catalog_matching_v4, decode_catalog_v4, open_from_full,
        };
        use ravel_types::{LabelSet, TenantId};

        const LABEL_DICT: u32 = 1;
        const SERIES_IDS: u32 = 5;
        const SERIES_META: u32 = 6;
        const NAMES: [&str; 3] = ["l0", "l1", "l2"];

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(128))]

            #[test]
            fn ordinal_equals_materializing(
                // Per series: for each of l0/l1/l2, 0 => omit, else value index.
                series in prop::collection::vec((0u8..4, 0u8..4, 0u8..4), 1..15usize),
                // Matchers: (name index 0..4, value index 0..3), all positive
                // equality with a non-empty value. Name index 3 is a label no
                // series carries.
                matchers in prop::collection::vec((0u8..4, 0u8..3), 1..4usize),
            ) {
                let tenant_id = TenantId::new("t".to_string());
                let mut inputs = Vec::with_capacity(series.len());
                for (i, (c0, c1, c2)) in series.iter().enumerate() {
                    let name = format!("m{i}");
                    let mut pairs = vec![Label { name: "__name__".to_string(), value: name.clone() }];
                    for (choice, lname) in [(*c0, NAMES[0]), (*c1, NAMES[1]), (*c2, NAMES[2])] {
                        if choice % 4 != 0 {
                            pairs.push(Label {
                                name: lname.to_string(),
                                value: format!("v{}", choice % 3),
                            });
                        }
                    }
                    let label_set = LabelSet::new(pairs).expect("labels");
                    let series_id =
                        ravel_types::SeriesId::compute(&tenant_id, &name, &label_set).expect("id");
                    inputs.push(SeriesInput {
                        series_id,
                        labels: label_set,
                        samples: vec![ravel_types::Sample { ts_ns: 1_000_000_000, value: i as f64 }],
                    });
                }
                let identity = ravel_segment::SegmentIdentity {
                    tenant_hash: [3u8; 16],
                    shard: 0,
                    writer_id: "p".to_string(),
                    writer_epoch: 1,
                    writer_seq: 1,
                };
                let bounds = ravel_segment::IngestBounds { min_ingest_ts_ns: 0, max_ingest_ts_ns: 0 };
                let written = SegmentWriter::write(inputs, identity, bounds).expect("write");
                let bytes = written.bytes;

                let limits = ReaderLimits::default();
                let loc = open_from_full(&bytes, limits).expect("open");
                let footer = &loc.footer;
                let slice = |kind: u32| -> Vec<u8> {
                    let s = footer.sections.iter().find(|s| s.kind == kind).expect("section");
                    bytes[s.offset as usize..(s.offset + s.len) as usize].to_vec()
                };
                let dict = slice(LABEL_DICT);
                let ids = slice(SERIES_IDS);
                let meta = slice(SERIES_META);

                let owned: Vec<(String, String)> = matchers
                    .iter()
                    .map(|(ni, vi)| {
                        let name = if *ni == 3 { "absent".to_string() } else { NAMES[*ni as usize].to_string() };
                        (name, format!("v{vi}"))
                    })
                    .collect();
                let equals: Vec<(&str, &str)> =
                    owned.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect();
                let label_matchers: Vec<LabelMatcher> =
                    owned.iter().map(|(n, v)| LabelMatcher::equal(n, v)).collect();

                let ord = decode_catalog_matching_v4(footer, loc.version, &dict, &ids, &meta, &equals, limits)
                    .expect("ordinal");
                let ord_ids: std::collections::BTreeSet<[u8; 16]> =
                    ord.iter().map(|e| e.entry.series_id.0).collect();

                let all = decode_catalog_v4(footer, loc.version, &dict, &ids, &meta, limits).expect("v4");
                let mat_ids: std::collections::BTreeSet<[u8; 16]> = all
                    .iter()
                    .filter(|e| matches_series(&label_matchers, &e.entry.labels))
                    .map(|e| e.entry.series_id.0)
                    .collect();

                prop_assert_eq!(ord_ids, mat_ids);
            }
        }
    }

    fn patterned(start: u64, len: usize) -> Bytes {
        Bytes::from(
            (0..len)
                .map(|i| ((start as usize + i) % 251) as u8)
                .collect::<Vec<u8>>(),
        )
    }

    #[test]
    fn borrowing_takes_each_covering_lender_buffer_once() {
        let mut lender = FetchedRegions::default();
        lender.insert(4096, patterned(4096, 16_000));
        let needed: Vec<(u64, u64)> = (0..1_000u64)
            .map(|i| (4096 + i * 16, 4096 + i * 16 + 12))
            .collect();
        let batch = FetchedRegions::borrowing(&lender, &needed);
        assert_eq!(batch.borrowed.len(), 1);
        assert_eq!(batch.owned_bytes(), 0);
        assert_eq!(batch.reserved_bytes(), 0);
        for &(start, end) in &needed {
            assert!(batch.covers(start, end));
            assert_eq!(
                batch.slice(start, end - start).expect("borrowed range"),
                lender.slice(start, end - start).expect("lender range"),
            );
        }
    }

    #[test]
    fn borrowing_skips_lender_buffers_no_needed_range_touches() {
        let mut lender = FetchedRegions::default();
        lender.insert(0, patterned(0, 100));
        lender.insert(1_000, patterned(1_000, 100));
        lender.insert(5_000, patterned(5_000, 100));
        let needed = [
            (10, 20),
            (30, 40),
            (50, 90),
            (1_000, 1_010),
            (1_020, 1_090),
            // Straddles past the end of the buffer at 0: no single buffer holds it.
            (90, 110),
        ];
        let batch = FetchedRegions::borrowing(&lender, &needed);
        let starts: Vec<u64> = batch.borrowed.iter().map(|(s, _)| *s).collect();
        assert_eq!(starts, vec![0, 1_000]);
        assert_eq!(batch.owned_bytes(), 0);
        assert!(!batch.covers(90, 110));
        assert!(!batch.covers(5_000, 5_010));
        for &(start, end) in &needed[..5] {
            assert_eq!(
                batch.slice(start, end - start).expect("borrowed range"),
                lender.slice(start, end - start).expect("lender range"),
            );
        }
    }

    #[test]
    fn page_batches_refuses_runs_past_the_planned_list() {
        let series_id =
            SeriesId::compute(&TenantId::new("t".to_string()), "m", &labels("m")).expect("id");
        let run = |i: u64| RunEntry {
            created_unix_ns: 0,
            writer_epoch: 0,
            writer_seq: i,
            sample_count: 1,
            min_ts_ns: 0,
            max_ts_ns: 0,
            ts_page: (i * 8, 8),
            val_page: (i * 8, 8),
            hist_page: (0, 0),
        };
        let entry = SeriesEntryV4 {
            entry: SeriesEntry {
                series_id,
                labels: labels("m"),
                sample_count: 3,
                min_ts_ns: 0,
                max_ts_ns: 0,
                ts_page: (0, 0),
                val_page: (0, 0),
                value_kind: ValueKind::Scalar,
                hist_page: (0, 0),
            },
            runs: (0..3).map(run).collect(),
            per_sample_provenance: Vec::new(),
        };
        let plan = |i: u64| ravel_segment::PlannedRunRange {
            series_id,
            run_index: i as usize,
            ts_range: (100 + i * 8, 8),
            val_range: (1_000 + i * 8, 8),
            hist_range: (0, 0),
        };
        let wanted = [&entry];
        let full: Vec<_> = (0..3).map(plan).collect();
        let batches =
            page_batches(&wanted, &full, &[], u64::MAX, 0, |_| 0).expect("consistent plans");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].scalar_plans, 0..3);

        let short: Vec<_> = (0..2).map(plan).collect();
        let result = page_batches(&wanted, &short, &[], u64::MAX, 0, |_| 0);
        assert!(
            matches!(result, Err(ravel_segment::SegmentError::SectionOutOfBounds)),
            "a series with more runs than planned ranges must refuse, got {:?}",
            result.map(|b| b.iter().map(|b| b.scalar_plans.clone()).collect::<Vec<_>>()),
        );
    }

    /// A planned list with more entries than its kind's runs refuses for
    /// either kind, and exact lists for a mixed set still batch, each list
    /// covered once end to end.
    #[test]
    fn page_batches_refuses_a_plan_list_longer_than_the_runs() {
        let entry = |name: &str, kind: ValueKind, runs: u64| {
            let series_id = SeriesId::compute(&TenantId::new("t".to_string()), name, &labels(name))
                .expect("id");
            SeriesEntryV4 {
                entry: SeriesEntry {
                    series_id,
                    labels: labels(name),
                    sample_count: runs as u32,
                    min_ts_ns: 0,
                    max_ts_ns: 0,
                    ts_page: (0, 0),
                    val_page: (0, 0),
                    value_kind: kind,
                    hist_page: (0, 0),
                },
                runs: (0..runs)
                    .map(|i| RunEntry {
                        created_unix_ns: 0,
                        writer_epoch: 0,
                        writer_seq: i,
                        sample_count: 1,
                        min_ts_ns: 0,
                        max_ts_ns: 0,
                        ts_page: (i * 8, 8),
                        val_page: (i * 8, 8),
                        hist_page: (i * 8, 8),
                    })
                    .collect(),
                per_sample_provenance: Vec::new(),
            }
        };
        // `g` numbers the runs across both kinds in catalog order, so every
        // run's TS range follows the previous run's directly.
        let plan = |e: &SeriesEntryV4, run: u64, g: u64| ravel_segment::PlannedRunRange {
            series_id: e.entry.series_id,
            run_index: run as usize,
            ts_range: (100 + g * 8, 8),
            val_range: if e.entry.value_kind == ValueKind::Histogram {
                (0, 0)
            } else {
                (1_000 + g * 8, 8)
            },
            hist_range: if e.entry.value_kind == ValueKind::Histogram {
                (2_000 + g * 8, 8)
            } else {
                (0, 0)
            },
        };
        let a = entry("a", ValueKind::Scalar, 2);
        let h = entry("h", ValueKind::Histogram, 2);
        let b = entry("b", ValueKind::Scalar, 1);
        let wanted = [&a, &h, &b];
        let scalar_list = || vec![plan(&a, 0, 0), plan(&a, 1, 1), plan(&b, 0, 4)];
        let histogram_list = || vec![plan(&h, 0, 2), plan(&h, 1, 3)];
        let (scalar, histogram) = (scalar_list(), histogram_list());

        // (i) One surplus scalar entry.
        let mut surplus_scalar = scalar_list();
        surplus_scalar.push(plan(&b, 1, 5));
        assert_eq!(
            page_batches(&wanted, &surplus_scalar, &histogram, u64::MAX, 0, |_| 0),
            Err(ravel_segment::SegmentError::SectionOutOfBounds),
            "a surplus scalar plan must refuse"
        );

        // (ii) One surplus histogram entry.
        let mut surplus_histogram = histogram_list();
        surplus_histogram.push(plan(&h, 2, 5));
        assert_eq!(
            page_batches(&wanted, &scalar, &surplus_histogram, u64::MAX, 0, |_| 0),
            Err(ravel_segment::SegmentError::SectionOutOfBounds),
            "a surplus histogram plan must refuse"
        );

        // (iii) Exact lists batch. Each run is 16 coalesced bytes, so at 32
        // bytes per batch `a`, `h` and `b` land in three batches.
        let batches =
            page_batches(&wanted, &scalar, &histogram, 32, 0, |_| 0).expect("consistent plans");
        let scalar_plans: Vec<_> = batches.iter().map(|b| b.scalar_plans.clone()).collect();
        let histogram_plans: Vec<_> = batches.iter().map(|b| b.histogram_plans.clone()).collect();
        assert_eq!(scalar_plans, vec![0..2, 2..2, 2..3]);
        assert_eq!(histogram_plans, vec![0..0, 0..2, 2..2]);
        for (plans, len) in [
            (&scalar_plans, scalar.len()),
            (&histogram_plans, histogram.len()),
        ] {
            assert_eq!(plans.first().map(|r| r.start), Some(0));
            assert_eq!(plans.last().map(|r| r.end), Some(len));
            for pair in plans.windows(2) {
                assert_eq!(pair[0].end, pair[1].start, "plan ranges must be contiguous");
            }
        }

        // (iv) The decoded runs cut batches too (issue #4118). The three
        // series' pages coalesce to 80 bytes, one batch at 80; at 20 decoded
        // bytes a series they stay one batch, and at 30 `b` would take the
        // decoded runs to 90 and starts a second batch.
        let batches_at = |decoded: u64| {
            page_batches(&wanted, &scalar, &histogram, 80, 0, move |_| decoded)
                .expect("consistent plans")
                .iter()
                .map(|b| (b.scalar.clone(), b.histogram.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(batches_at(0), vec![(0..2, 0..1)], "the pages fit one batch");
        assert_eq!(batches_at(20), vec![(0..2, 0..1)]);
        assert_eq!(batches_at(30), vec![(0..1, 0..1), (1..2, 1..1)]);
    }

    /// An out-of-order range is counted as its length plus two gaps; ascending
    /// ranges keep the coalesced arithmetic.
    #[test]
    fn section_span_counts_an_out_of_order_range_in_full() {
        let bytes = |ranges: &[(u64, u64)], gap: u64| {
            let mut span = SectionSpan::default();
            for &range in ranges {
                span.add(range, gap);
            }
            span.bytes
        };
        let coalesced = |ranges: &[(u64, u64)], gap: u64| -> u64 {
            coalesce_ranges(ranges.to_vec(), gap)
                .iter()
                .map(|(start, end)| end - start)
                .sum()
        };
        assert_eq!(bytes(&[(100, 200), (0, 50)], 0), 150);
        assert_eq!(bytes(&[(0, 100), (50, 120)], 0), 120);
        assert_eq!(bytes(&[(0, 100), (10, 20)], 0), 100);

        // At the production gap the second range bridges the 60000 bytes up
        // to the first: coalesce_ranges makes one 110000-byte run of them.
        let late = [(100_000, 110_000), (0, 40_000)];
        assert_eq!(coalesced(&late, DEFAULT_COALESCE_GAP), 110_000);
        assert_eq!(
            bytes(&late, DEFAULT_COALESCE_GAP),
            10_000 + 40_000 + 2 * DEFAULT_COALESCE_GAP
        );
        assert_eq!(bytes(&late, DEFAULT_COALESCE_GAP), 181_072);

        // The largest start, not the last one, decides what is out of order:
        // (60, 70) starts below 100 and is counted in full.
        let twice = [(100, 200), (0, 50), (60, 70)];
        assert_eq!(coalesced(&twice, 0), 160);
        assert_eq!(bytes(&twice, 0), 160);

        // A late range can bridge a full gap on each side: (20, 40) joins
        // both runs into one 60-byte run, which one gap of slack would miss.
        let between = [(0, 10), (50, 60), (20, 40)];
        assert_eq!(coalesced(&between, 10), 60);
        assert_eq!(bytes(&between, 10), 60);
    }

    /// A section's lowest range, not its first one added, is where the bridge
    /// from the section before it is measured.
    #[test]
    fn coalesced_batch_bytes_bridges_to_a_section_lowest_range() {
        let gap = 10;
        let mut sections = [SectionSpan::default(); 3];
        sections[0].add((900, 1_000), gap);
        sections[1].add((1_050, 1_060), gap);
        sections[1].add((1_005, 1_010), gap);
        assert_eq!(sections[1].first, Some(1_005));
        assert_eq!(sections[0].bytes, 100);
        assert_eq!(sections[1].bytes, 10 + 5 + 2 * gap);
        let expected: u64 =
            coalesce_ranges(vec![(900, 1_000), (1_050, 1_060), (1_005, 1_010)], gap)
                .iter()
                .map(|(start, end)| end - start)
                .sum();
        assert_eq!(expected, 120);
        // 100 + 35 in the sections plus the 5-byte bridge from 1000 to 1005.
        assert_eq!(coalesced_batch_bytes(&sections, gap), 140);
    }

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(256))]

        /// Over three disjoint sections laid out one after another, with
        /// ranges in any order, the batch figure is never below what
        /// `coalesce_ranges` makes of the same ranges; with each section's
        /// ranges added in ascending start order it is exactly that.
        #[test]
        fn section_span_never_undercounts_the_coalesced_runs(
            gap in proptest::sample::select(vec![0u64, 10, 4096, DEFAULT_COALESCE_GAP]),
            raw in proptest::collection::vec((0usize..3, 0u64..1_000_000, 0u64..4_000), 1..=40usize),
            shifts in (0u64..200_000, 0u64..200_000),
        ) {
            // Place section k + 1 at or past section k's largest end, so the
            // sections are disjoint and in TS, VAL, HIST order, as in a
            // segment, with a random space between them that may be bridged.
            let mut extent = [0u64; 3];
            for &(s, offset, len) in &raw {
                extent[s] = extent[s].max(offset + len);
            }
            let base = [0, extent[0] + shifts.0, extent[0] + shifts.0 + extent[1] + shifts.1];
            let in_order: Vec<(usize, (u64, u64))> = raw
                .iter()
                .map(|&(s, offset, len)| (s, (base[s] + offset, base[s] + offset + len)))
                .collect();
            let expected: u64 = coalesce_ranges(in_order.iter().map(|(_, r)| *r).collect(), gap)
                .iter()
                .map(|(start, end)| end - start)
                .sum();

            let mut any_order = [SectionSpan::default(); 3];
            for &(s, range) in &in_order {
                any_order[s].add(range, gap);
            }
            let counted = coalesced_batch_bytes(&any_order, gap);
            proptest::prop_assert!(
                counted >= expected,
                "undercount: {counted} < {expected} at gap {gap} for {in_order:?}"
            );

            let mut ascending_input = in_order.clone();
            ascending_input.sort_by_key(|(s, (start, _))| (*s, *start));
            let mut ascending = [SectionSpan::default(); 3];
            for &(s, range) in &ascending_input {
                ascending[s].add(range, gap);
            }
            proptest::prop_assert_eq!(coalesced_batch_bytes(&ascending, gap), expected);
        }
    }
}

/// Cost and admission of the content-hash check behind an out-of-window RSEG
/// trailer (ADR-2708 D5a): which phase pays for it, how much, and that the
/// re-read waits on the fetch memory budget.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod version_refusal_cost_tests {
    use std::sync::Arc;

    use ravel_catalog::{SegmentLevel, SegmentRef};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
    use ravel_types::accounting::AccountedOp;
    use ravel_types::{Label, LabelSet, Sample, SeriesId, TenantHash, TenantId};
    use uuid::Uuid;

    use super::{FetchError, SegmentFetcher};
    use crate::phase_accounting::{PhaseAccounting, PhaseAccountingSnapshot, QueryPhase};

    const TENANT: TenantHash = TenantHash([9u8; 16]);
    /// The footer tail the ranged tests read first: wide enough to hold the
    /// trailer, far narrower than the object, so the open is a ranged one.
    const TAIL: u64 = 64;

    /// One RSEG object whose trailer declares a version one past the newest
    /// this build reads. `content_hash` is the blake3 of the stored bytes when
    /// `genuine`, and a different digest otherwise.
    async fn stamped(store: &MemoryStore, genuine: bool) -> (SegmentRef, u16) {
        let version = ravel_segment::SUPPORTED_VERSIONS.newest() + 1;
        let labels = LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: "old".to_string(),
        }])
        .expect("labels");
        let tenant = TenantId::new("acme".to_string());
        let written = SegmentWriter::write(
            vec![SeriesInput {
                series_id: SeriesId::compute(&tenant, "old", &labels).expect("series id"),
                labels,
                samples: vec![Sample {
                    ts_ns: 1_000,
                    value: 1.0,
                }],
            }],
            SegmentIdentity {
                tenant_hash: TENANT.0,
                shard: 0,
                writer_id: Uuid::from_u128(1).to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            },
            IngestBounds {
                min_ingest_ts_ns: 0,
                max_ingest_ts_ns: 0,
            },
        )
        .expect("write segment");
        let mut bytes = written.bytes.to_vec();
        let at = bytes.len() - ravel_segment::TRAILER_LEN as usize + 8;
        bytes[at..at + 2].copy_from_slice(&version.to_le_bytes());
        let mut content_hash = *blake3::hash(&bytes).as_bytes();
        if !genuine {
            content_hash[0] ^= 0xff;
        }
        let key = "seg/old.rseg".to_string();
        let seg = SegmentRef {
            data_object_key: key.clone(),
            object_size: bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 100,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash,
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        };
        assert!(
            seg.object_size > TAIL,
            "the ranged tests need an object wider than the footer tail"
        );
        store
            .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put segment");
        (seg, version)
    }

    fn ranged(store: Arc<MemoryStore>) -> SegmentFetcher {
        SegmentFetcher::new(store)
            .with_whole_object_threshold(0)
            .with_suffix_len(TAIL)
    }

    async fn refuse(
        fetcher: &SegmentFetcher,
        seg: &SegmentRef,
    ) -> (FetchError, PhaseAccountingSnapshot) {
        let phase = PhaseAccounting::new();
        let err = fetcher
            .fetch_series_phase_accounted(TENANT, seg, &[], &phase)
            .await
            .expect_err("an out-of-window object is refused");
        (err, phase.snapshot())
    }

    fn get_requests(snap: &PhaseAccountingSnapshot, phase: QueryPhase) -> u64 {
        snap.phase(phase).s3_requests(AccountedOp::Get)
    }

    fn get_bytes(snap: &PhaseAccountingSnapshot, phase: QueryPhase) -> u64 {
        snap.phase(phase).s3_bytes(AccountedOp::Get)
    }

    fn assert_only_plan_paid(snap: &PhaseAccountingSnapshot) {
        for phase in [QueryPhase::Resolve, QueryPhase::Probe, QueryPhase::Scan] {
            assert_eq!(get_requests(snap, phase), 0, "{phase:?} requests");
            assert_eq!(get_bytes(snap, phase), 0, "{phase:?} bytes");
        }
    }

    /// A ranged open refuses the version on its footer tail; the hash re-read
    /// is charged to that open's phase (plan): exactly one more GET, carrying
    /// exactly the object's size in wire bytes.
    #[tokio::test]
    async fn a_ranged_refusal_charges_the_hash_reread_to_plan() {
        let store = Arc::new(MemoryStore::new());
        let (seg, version) = stamped(&store, true).await;
        let (err, snap) = refuse(&ranged(Arc::clone(&store)), &seg).await;
        assert!(
            matches!(&err, FetchError::UnsupportedVersion { version: v, .. } if *v == u32::from(version)),
            "{err:?}"
        );
        assert_eq!(
            get_requests(&snap, QueryPhase::Plan),
            2,
            "tail GET + one re-read GET"
        );
        assert_eq!(
            get_bytes(&snap, QueryPhase::Plan),
            TAIL + seg.object_size,
            "tail bytes + the whole object re-read"
        );
        assert_only_plan_paid(&snap);
    }

    /// A whole-object open already holds every byte, so the hash is taken over
    /// those and nothing is re-read: one GET of the object's size, no more.
    #[tokio::test]
    async fn a_whole_object_refusal_issues_no_reread() {
        let store = Arc::new(MemoryStore::new());
        let (seg, _) = stamped(&store, true).await;
        let fetcher = SegmentFetcher::new(Arc::clone(&store) as _)
            .with_whole_object_threshold(seg.object_size);
        let (err, snap) = refuse(&fetcher, &seg).await;
        assert!(
            matches!(err, FetchError::UnsupportedVersion { .. }),
            "{err:?}"
        );
        assert_eq!(get_requests(&snap, QueryPhase::Plan), 1);
        assert_eq!(get_bytes(&snap, QueryPhase::Plan), seg.object_size);
        assert_only_plan_paid(&snap);
    }

    /// The re-read reserves each chunk against the fetch memory budget before
    /// issuing it: a budget one byte short of the chunk refuses with the
    /// budget's error, and the only GET on record is the footer tail.
    #[tokio::test]
    async fn the_hash_reread_is_refused_by_a_budget_smaller_than_one_chunk() {
        let store = Arc::new(MemoryStore::new());
        let (seg, _) = stamped(&store, true).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(seg.object_size - 1));
        let fetcher = ranged(Arc::clone(&store)).with_memory_budget(budget);
        let (err, snap) = refuse(&fetcher, &seg).await;
        assert!(
            matches!(err, FetchError::FetchMemoryExhausted { requested, .. } if requested == seg.object_size),
            "{err:?}"
        );
        assert_eq!(get_requests(&snap, QueryPhase::Plan), 1, "no re-read GET");
        assert_eq!(get_bytes(&snap, QueryPhase::Plan), TAIL);
        assert_only_plan_paid(&snap);
    }

    /// Bytes that do not match the recorded hash are corruption, said in
    /// those words, and not chained to the version refusal.
    #[tokio::test]
    async fn a_hash_mismatch_is_reported_as_corruption_without_a_version_source() {
        let store = Arc::new(MemoryStore::new());
        let (seg, version) = stamped(&store, false).await;
        let (err, _) = refuse(&ranged(Arc::clone(&store)), &seg).await;
        assert!(
            matches!(&err, FetchError::ContentHashMismatch { version: v, .. } if *v == version),
            "{err:?}"
        );
        assert!(err.to_string().contains("content hash mismatch"), "{err}");
        assert!(std::error::Error::source(&err).is_none(), "{err:?}");
    }
}
