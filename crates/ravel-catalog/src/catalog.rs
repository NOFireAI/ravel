//! Snapshot resolution: listing-based discovery over commit records
//! (docs/catalog-and-mvcc.md "Snapshot resolution", ADR-0003, ADR-0010 §2/§10).

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use parking_lot::Mutex;
#[cfg(test)]
use prost::Message;
use ravel_cache::{
    Cache, CacheKey, CacheLimits, DiskCache, SingleFlightError, Source, TieredCache,
};
use ravel_commit::keys::BucketEntry;
use ravel_commit::{erasure, keys, record, signal};
use ravel_object_store::get_latency::{GetPhase, InGetPhase};
use ravel_object_store::{
    DrainStep, GetOutcome, GetRange, MAX_LIST_PAGES, ObjectMeta, ObjectStoreBackend, StoreError,
    drain_pages,
};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionInputIdentity, CompactionPart, CompactionRecord, ErasureRequest,
    RewriteRecord,
};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::{CommitToken, Signal, TenantHash, TimeRange};
use tracing::Instrument;
use uuid::Uuid;

use crate::cache::{
    CachedCommit, CompactionRecordCache, DecodedCaches, HeadCache, L0Derived, PartCache,
    PostingsCache, RecordCache, RecordCacheCounters, RecordCacheTotals, RecordCaches,
};
use crate::column_stats_resolve::{
    self, ColumnStatsRequest, LoadColumnStatsError, LoadedColumnStats, PartColumnStats,
};
use crate::config::CatalogConfig;
use crate::count_index_groups::CountIndexCarriage;
use crate::declared_stats::DeclaredColumnStats;
use crate::error::CatalogError;
use crate::get_tally::tallied_get;
use crate::head_identity::HeadIdentity;
use crate::provisioning::ShardGeneration;
use crate::resolve_timings::{ResolveTimings, between};
use crate::rollup_coverage::RollupCoverage;
use crate::snapshot::{
    SegmentLevel, SegmentOrigin, SegmentOrigins, SegmentPartOrigin, SegmentRef, Snapshot,
    SnapshotParts,
};

/// One resolve's full output: the snapshot, its origins, the generation
/// history it scanned under, and, when asked for ([`Extra`]), the identity of
/// the HEAD it read and its part handles.
type Resolved = (
    Snapshot,
    SegmentOrigins,
    Vec<ShardGeneration>,
    Option<HeadIdentity>,
    Option<SnapshotParts>,
);

/// What a resolve collects beside the snapshot, its origins and its shard
/// generations.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Extra {
    Nothing,
    /// The identity of the HEAD it read.
    Head,
    /// The part handles, which carry that identity too.
    Parts,
    /// The part handles with the rollup coverage of a metrics resolve.
    PartsWithRollups,
}

impl Extra {
    fn parts(self) -> bool {
        matches!(self, Extra::Parts | Extra::PartsWithRollups)
    }
}

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// One shard's listed commit-bucket entries, keyed by `(shard, ingest_hour)`,
/// as produced by [`Catalog::list_shard_hours`] and merged in
/// [`Catalog::list_window_bounded`].
type ShardBuckets = HashMap<(u32, u32), Vec<ListedKey>>;

/// A rewrite record's key with its effective input identities, as
/// [`erasure_dominance`] tests a version 1 record's coverage against them.
type RewriteInputs<'a> = (&'a str, HashSet<(String, u64, u64)>);

/// One listed commit-bucket key, carrying the shape its listing parse already
/// established so no later pass of the same resolve parses it again, and, for
/// an L0 key, the record cache hit
/// [`Catalog::cached_commit_records`] found for it.
struct ListedKey {
    key: String,
    kind: BucketKind,
    cached: Option<CachedCommit>,
}

impl ListedKey {
    fn new(key: String, entry: &BucketEntry) -> Self {
        let kind = match entry {
            BucketEntry::CommitRecord(_) => BucketKind::Commit,
            BucketEntry::CompactionRecord(_) => BucketKind::Compaction,
            BucketEntry::RewriteRecord(_) => BucketKind::Rewrite,
            BucketEntry::Tombstone(_) => BucketKind::Tombstone,
        };
        ListedKey {
            key,
            kind,
            cached: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BucketKind {
    Commit,
    Compaction,
    Rewrite,
    Tombstone,
}
/// Delay before the single retry on an exact `min_token` GET
/// (docs/catalog-and-mvcc.md step 4: "GET it directly ... with one retry").
/// `MemoryStore` is strongly consistent so tests never observe this delay;
/// it exists for real backends with brief propagation lag.
const MIN_TOKEN_RETRY_DELAY: Duration = Duration::from_millis(20);
/// Upper bound on store requests `Catalog::resolve_snapshot_window` issues
/// before any LIST runs, folded into `Catalog::estimated_catalog_requests`
/// (ADR-0044 decision 3): one HEAD GET, always attempted whenever the window
/// is non-empty (`resolve_impl` calls it unconditionally); plus one GET per
/// part a usable HEAD names, capped here at 1 part because every writer
/// today emits exactly one ("v1 writes exactly
/// one part; readers accept N parts" is an unused sharding escape hatch);
/// plus one postings GET, worst case, when the query has an equality
/// `__name__` filter.
///
/// This is not a structural bound: `SnapshotHead.parts` is `repeated` in the
/// wire format, and `resolve_snapshot_window` issues one GET per named part
/// regardless of how many there are. Part count is only knowable after the
/// HEAD GET this constant is trying to avoid, so a future multi-part writer
/// (the escape hatch the wire format reserves) would silently make
/// `estimated_catalog_requests` an under-estimate again. Flagged as an open
/// gap in ADR-0044 decision 3, not resolved here.
const SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND: u64 = 3;
/// One LIST of `t/<tenant_hash>/<signal>/del/` (ADR-0064 decision 2), issued
/// unconditionally by every resolve regardless of whether the query's window
/// is empty. Folded into `Catalog::estimated_catalog_requests` unconditionally
/// too, unlike [`SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND`] which only applies
/// when the window is non-empty: an empty-window resolve still issues this
/// LIST, so `estimated_catalog_requests` must count it on the `None` branch
/// as well or it stops being a true upper envelope.
const PENDING_ERASURE_LIST_UPPER_BOUND: u64 = 1;

/// The catalog's raw-byte cache (ADR-0046 decisions 1-3), in one of the two
/// tier configurations `Catalog::fetch_content_addressed` reads through.
///
/// - [`ByteCache::Ram`] is the RAM tier alone, consulted with the plain
///   get-then-insert idiom the five decoded caches use. This is the only
///   configuration [`Catalog::new`] builds: with no local `--cache-dir` a
///   query node has no disk tier (ADR-0046 decision 3), and building one here
///   would both write files in production before #97 wires the flag and
///   require a Tokio runtime at construction ([`ravel_cache::DiskCache::new`]),
///   which `Catalog::new` does not promise.
/// - [`ByteCache::Tiered`] is the RAM-over-disk [`TieredCache`] read through
///   [`TieredCache::get_or_fetch`], so a disk-served hit is single-flighted and
///   corruption-gated exactly as ADR-0046 decisions 3-5 require. A disk tier is
///   attached here (in #97, and in this crate's tests today); the read funnel
///   already routes through it the moment it is present.
///
/// The two variants carry different fetch-error types on purpose. The RAM path
/// never constructs a fetch-closure error (it does its own get-then-insert), so
/// its `E` stays `Infallible`, exactly as before this cache gained a disk tier.
/// The tiered path's `get_or_fetch` closure runs the upstream store GET, whose
/// error is `StoreError`; the tiered single-flight (like [`Cache`] itself)
/// requires that error type to be `Clone` so one leader's error reaches every
/// follower, and `StoreError` is deliberately not `Clone`, so it is threaded as
/// `Arc<StoreError>` and `fetch_content_addressed` reconstructs the owned
/// `StoreError` its callers match on before returning.
enum ByteCache {
    /// RAM tier only (no disk configured). The plain get-then-insert path.
    Ram(Cache<std::convert::Infallible>),
    /// RAM over local disk. The `get_or_fetch` read-through path. Constructed
    /// in production by [`Catalog::with_disk_byte_cache`] (the server's
    /// `--cache-dir` wiring, #97) and under test by
    /// `set_tiered_byte_cache_for_test`; the read funnel routes through it
    /// wherever it is present.
    Tiered(TieredCache<Arc<StoreError>>),
}

/// Reconstruct an owned [`StoreError`] from a borrowed one. The tiered byte
/// cache threads its upstream fetch error as `Arc<StoreError>` because the
/// single-flight requires a `Clone` error type and `StoreError` is not `Clone`;
/// `fetch_content_addressed`'s callers match on an owned `StoreError`, so the
/// shared error is rebuilt here rather than cloned. The exhaustive match is
/// deliberate: a new `StoreError` variant is a compile error here, not a silent
/// fall-through, so this stays a faithful copy of the taxonomy it mirrors.
fn clone_store_error(err: &StoreError) -> StoreError {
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

/// One covered part's decoded column statistics, cached so a repeated eligible
/// plan reuses it instead of re-fetching the part's `.cstat` object (ADR-0850,
/// issue #888; per part since issue #3244). Keyed by the part's declared
/// `.cstat` ref blake3 and bound to the part's own blake3: statistics are
/// bound to the CURRENT folded HEAD, not the pinned query snapshot, so a fold
/// that rewrites the part's object or replaces the part must re-resolve.
/// Every load still reads HEAD (one GET) to learn each covered part's current
/// `(stats blake3, part blake3)`, so a changed fold is always detected; the
/// cache only ever avoids a part's stats-object GET, and only when both still
/// match and the entry holds every dictionary the statement asks for.
struct CachedColumnStats {
    part_blake3: [u8; 32],
    entry: Arc<PartColumnStats>,
    /// The entry's charge against the budget, cached at insert time so the
    /// running total and an eviction's refund never re-walk the entry. Equal
    /// to [`PartColumnStats::heap_bytes`] of `entry`.
    bytes: u64,
    /// Recency tick for LRU eviction: the entry with the smallest value is the
    /// least recently used. Stamped on insert and refreshed on every cache hit.
    last_used: u64,
}

/// Byte-budgeted, process-wide reuse cache for decoded column statistics
/// (issue #905), one entry per covered part's `.cstat` object (ADR-1413
/// decision 5, issue #3244). It fronts each part's stats-object GET on
/// [`Catalog::load_column_stats`] the way [`CachedColumnStats`] describes,
/// with a total byte budget so a multi-tenant process cannot accumulate
/// unbounded entries for its lifetime.
///
/// The budget is over the bytes actually held
/// ([`PartColumnStats::heap_bytes`]), not an entry count: a `.cstat`
/// payload's size varies by orders of magnitude across parts and tenants, so
/// an entry-count bound would not bound memory. Admitting an entry that would
/// push the total over `max_bytes` first evicts least-recently-used entries,
/// each counted in `evictions`; one part's entry larger than the whole budget
/// is not cached at all and counted in `refusals`. Both counters make an
/// undersized budget observable: they climb while the statistics plainly
/// exist, which an operator reads apart from ABSENT statistics (a load
/// returning `Ok(None)`, leaving both flat). Eviction only ever forces a later
/// cache miss and a re-fetch; a returned entry is still gated on the exact
/// `(stats blake3, part blake3)` binding, so no partial or stale statistic
/// reaches the exact MIN/MAX path (issue #905 deliverable 4, guarding against
/// a third route past #970/#973).
struct ColumnStatsCache {
    /// Total byte budget. Always positive for a live cache: a `0`
    /// `column_stats_cache_max_bytes` builds no cache at all (the catalog holds
    /// `None`), so this type is never constructed with a zero budget.
    max_bytes: u64,
    state: Mutex<ColumnStatsCacheState>,
    /// Entries dropped to keep the held bytes within `max_bytes`, cumulative.
    evictions: AtomicU64,
    /// Part entries larger than `max_bytes` on their own, so no eviction could
    /// ever make room and the entry is served but not cached, cumulative.
    refusals: AtomicU64,
}

/// `ColumnStatsCache` entry key: tenant, signal, and the covered part's
/// declared `.cstat` ref blake3 (`SnapshotPartRef.column_stats.blake3`). An
/// entry answers for one part whatever window covers it, so windows that
/// share parts share their entries.
type ColumnStatsCacheKey = (TenantHash, Signal, [u8; 32]);

struct ColumnStatsCacheState {
    entries: HashMap<ColumnStatsCacheKey, CachedColumnStats>,
    /// Sum of every live entry's `bytes`; the invariant this cache bounds.
    held_bytes: u64,
    /// Monotonic access counter; the next recency stamp. Incremented on every
    /// lookup and insert so `last_used` totally orders the entries by recency.
    tick: u64,
}

impl ColumnStatsCache {
    fn new(max_bytes: u64) -> Self {
        ColumnStatsCache {
            max_bytes,
            state: Mutex::new(ColumnStatsCacheState {
                entries: HashMap::new(),
                held_bytes: 0,
                tick: 0,
            }),
            evictions: AtomicU64::new(0),
            refusals: AtomicU64::new(0),
        }
    }

    /// Return the cached entry for `key` only when it is bound to `part_blake3`,
    /// the covered part a freshly read HEAD names beside the ref (the issue
    /// #888 binding, per part), refreshing the entry's recency. A mismatch or a
    /// miss returns `None`, and the caller re-fetches; nothing stale is ever
    /// handed back. The caller still checks the entry holds the dictionaries
    /// it needs.
    fn get(
        &self,
        key: ColumnStatsCacheKey,
        part_blake3: &[u8; 32],
    ) -> Option<Arc<PartColumnStats>> {
        let mut state = self.state.lock();
        state.tick += 1;
        let tick = state.tick;
        let cached = state.entries.get_mut(&key)?;
        if cached.part_blake3 == *part_blake3 {
            cached.last_used = tick;
            Some(Arc::clone(&cached.entry))
        } else {
            None
        }
    }

    /// Admit a freshly decoded part entry for `key`, evicting
    /// least-recently-used entries as needed to keep the held bytes within
    /// `max_bytes`. Replaces any existing entry for `key`. An entry larger than
    /// the whole budget is not cached (a `refusals` bump) and leaves any
    /// existing entry for `key` in place; it is still returned to the caller by
    /// `load_column_stats`, so refusing to cache never changes an answer.
    fn insert(&self, key: ColumnStatsCacheKey, part_blake3: [u8; 32], entry: Arc<PartColumnStats>) {
        let bytes = entry.heap_bytes();
        let mut state = self.state.lock();
        state.tick += 1;
        let tick = state.tick;

        // An entry larger than the entire budget can never be made to fit by
        // evicting others: refuse it loudly rather than evict everything for
        // nothing. The caller still gets the entry; it is just not cached.
        if bytes > self.max_bytes {
            self.refusals.fetch_add(1, Ordering::Relaxed);
            return;
        }

        // Replacing an existing entry: refund its bytes before accounting the
        // new one, so a re-fetch of the same key never double-counts.
        if let Some(old) = state.entries.remove(&key) {
            state.held_bytes = state.held_bytes.saturating_sub(old.bytes);
        }

        // Evict the least-recently-used entry until the new one fits. `bytes <=
        // max_bytes` guarantees this terminates with room, at worst after the
        // map empties.
        while state.held_bytes + bytes > self.max_bytes {
            let victim = state
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| *k);
            match victim {
                Some(victim_key) => {
                    if let Some(removed) = state.entries.remove(&victim_key) {
                        state.held_bytes = state.held_bytes.saturating_sub(removed.bytes);
                        self.evictions.fetch_add(1, Ordering::Relaxed);
                    }
                }
                None => break,
            }
        }

        state.held_bytes += bytes;
        state.entries.insert(
            key,
            CachedColumnStats {
                part_blake3,
                entry,
                bytes,
                last_used: tick,
            },
        );
    }

    /// Drop every entry whose tenant is in `idle`, refunding its bytes. Called
    /// from [`Catalog::evict_idle_tenants`] alongside the other per-tenant
    /// caches; an idle-tenant drop is not counted as a budget eviction.
    fn evict_tenants(&self, idle: &[TenantHash]) {
        let mut state = self.state.lock();
        let mut freed = 0u64;
        state.entries.retain(|(tenant, _, _), entry| {
            if idle.contains(tenant) {
                freed += entry.bytes;
                false
            } else {
                true
            }
        });
        state.held_bytes = state.held_bytes.saturating_sub(freed);
    }

    fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }

    fn refusals(&self) -> u64 {
        self.refusals.load(Ordering::Relaxed)
    }

    fn held_bytes(&self) -> u64 {
        self.state.lock().held_bytes
    }
}

/// One fold-accounting slot per [`Signal`] variant, so the per-signal fold
/// counters are a fixed-size array indexed by [`fold_slot`] rather than a map
/// behind a lock on the fold path.
const SIGNAL_SLOTS: usize = 6;

/// The fold-accounting slot for a signal. Exhaustive: adding a [`Signal`]
/// variant breaks this compile until it is given a slot and [`SIGNAL_SLOTS`]
/// is raised, rather than silently aliasing onto another signal's counters.
const fn fold_slot(signal: Signal) -> usize {
    match signal {
        Signal::Metrics => 0,
        Signal::Logs => 1,
        Signal::Spans => 2,
        Signal::Profiles => 3,
        Signal::Alerts => 4,
        Signal::Audit => 5,
    }
}

tokio::task_local! {
    /// Set while the task polls a fold; see [`Catalog::with_fold_store`].
    static IN_FOLD: ();
}

/// Run `fold` so that [`Catalog::store`] answers with the fold handle.
pub(crate) async fn as_fold<F: std::future::Future>(fold: F) -> F::Output {
    IN_FOLD.scope((), fold).await
}

/// Listing-based catalog over an object store backend (Phase 1, ADR-0003).
/// A future compaction phase folds commit records into immutable snapshot
/// objects behind a CAS'd HEAD pointer; this type's public API does not
/// change when that lands.
pub struct Catalog {
    store: Arc<dyn ObjectStoreBackend>,
    /// The handle a fold's calls go through. `None` uses `store`. See
    /// [`Catalog::with_fold_store`].
    fold_store: Option<Arc<dyn ObjectStoreBackend>>,
    config: CatalogConfig,
    cache: RecordCache,
    compaction_cache: CompactionRecordCache,
    head_cache: HeadCache,
    /// The decoded snapshot-part and name-postings caches. Grouped because
    /// each of their entries holds the memory reservation for its own decoded
    /// bytes, so both give memory back together when
    /// [`Catalog::reserve_decoded`] is refused (see [`crate::cache::DecodedCache`]'s
    /// eviction rule).
    decoded: Arc<DecodedCaches>,
    /// The byte cache (ADR-0046 decisions 1-3): raw bytes of content-addressed
    /// objects (snapshot parts, postings), keyed by
    /// `(tenant_hash, content_hash, offset, len)`, consulted at
    /// [`Catalog::fetch_content_addressed`] before a store GET. See
    /// [`ByteCache`] for the two tier configurations. [`Catalog::new`] always
    /// builds the RAM-only [`ByteCache::Ram`] variant; a disk tier
    /// ([`ByteCache::Tiered`]) is attached separately (#97, and this crate's
    /// tests). The RAM path is still the plain get-then-insert idiom the five
    /// decoded caches use, so nothing about the not-yet-disk-configured path
    /// changes from before this cache gained a disk tier.
    ///
    /// The catalog HEAD is structurally excluded from this cache in both
    /// variants: `SnapshotHead` carries no content hash, so `read_head` has no
    /// value to pass `fetch_content_addressed`, the one function that reaches
    /// the byte cache, and never calls it. HEAD is CAS-written and must never
    /// be admitted; keeping it out is the type's job, not a rule's.
    ///
    /// `None` when [`CatalogConfig::byte_cache_max_bytes`] is `0`: the byte
    /// cache is then absent entirely (not a zero-capacity cache), so
    /// `fetch_content_addressed` reads every object straight through
    /// [`Catalog::guarded_get`] with no cache hit/miss accounting, exactly as
    /// a build with no byte-cache wiring would. This is how the server's
    /// `--disable-cache` disables the catalog byte cache alongside the fetcher
    /// cache.
    byte_cache: Option<ByteCache>,
    /// Count of unlisted L0 records observed postdating a compaction record
    /// in their bucket (docs/catalog-and-mvcc.md step 3: an interlock
    /// breach, since a flush should have sealed before compaction ran). The
    /// segment is still included for correctness (overlap harmlessness); the
    /// counter surfaces the anomaly to metrics.
    interlock_violations: AtomicU64,
    /// Count of L0 `SegmentRef` derivations actually run (not served from a
    /// cached record's stored derivation), for the tests that pin
    /// memoisation.
    #[cfg(test)]
    l0_derivations: AtomicU64,
    /// Count of buckets observed holding two compaction records with
    /// different `input_set_hash` (docs/catalog-and-mvcc.md step 3, §3.6 row
    /// 11: a sealed bucket must yield exactly one input set). Both parts
    /// sets plus all uncovered L0s are still included (harmless overlap);
    /// the counter surfaces the invariant breach for a human to investigate.
    compaction_input_set_conflicts: AtomicU64,
    /// Count of buckets observed holding two or more live (non-superseded)
    /// `RewriteRecord`s neither superseding the other (ADR-0064 decision 3
    /// point 5). Unlike two compaction records, this is NOT a harmless
    /// overlap: a rewrite's output deliberately lacks records its sibling's
    /// input set still carries, so both parts sets being included resurrects
    /// each rewrite's own erased subject through the other's un-rewritten
    /// copy. Normal operation batches every pending request for a bucket into
    /// one rewrite (Consequences), so two live siblings should never occur;
    /// this counter exists to surface it immediately if it ever does, rather
    /// than let it pass as ordinary overlap.
    rewrite_sibling_conflicts: AtomicU64,
    /// Count of hard isolation-breach failures observed: a HEAD or postings
    /// object whose `tenant_hash` does not match the requesting tenant, or a
    /// listing helper result whose key does not begin with the requesting
    /// tenant's prefix (ADR-0050 §2). Unlike the two counters above, each of
    /// these also fails the query: the count is a record of hard failures,
    /// not a harmless-overlap anomaly tally.
    isolation_breaches: AtomicU64,
    /// Count of [`Catalog::fold`] calls that returned `Ok`, per signal,
    /// including the no-op folds that are the healthy steady state. This
    /// counts fold *cycles*, not published snapshots: a fold seals an ingest
    /// hour only once `max_flush_lifetime + clock_skew_allowance +
    /// fold_safety_margin` has elapsed past that hour, so most cycles
    /// legitimately publish nothing, and a counter that moved only on publish
    /// would read as a stopped fold on any quiet tenant.
    ///
    /// Keyed by signal because folding is per (tenant, signal) throughout and
    /// the server drives it as one independent task per signal: a
    /// process-global counter reads as healthy while one signal's fold has
    /// stopped and the others keep running. Indexed by [`fold_slot`].
    fold_cycles: [AtomicU64; SIGNAL_SLOTS],
    /// Count of [`Catalog::fold`] calls that returned `Err`, per signal.
    /// Before this counter the fold's failure path was `tracing` only, so a
    /// fold failing every cycle was indistinguishable at `/metrics` from a
    /// fold that was succeeding: the unsealed span grows either way and the
    /// first visible symptom was a recent-window query exceeding its request
    /// budget. Indexed by [`fold_slot`].
    fold_failures: [AtomicU64; SIGNAL_SLOTS],
    /// Caller-supplied `now_ns` of the most recent [`Catalog::fold`] call for
    /// this signal that returned `Ok`, or `0` when no fold of that signal has
    /// succeeded in this process. This crate reads no clock: the value is
    /// whatever `now_ns` the caller passed into `fold`, which is that caller's
    /// injected clock. Indexed by [`fold_slot`].
    ///
    /// Updated with a plain `store`, not `fetch_max`: the latest reading to
    /// FINISH wins, and that can be an older reading than the slot already
    /// holds. Two things produce that. Folds of one signal overlap (the
    /// server's scheduled loop for that signal folds its tenants one at a
    /// time, re-reading the clock per tenant, while an on-demand fold of the
    /// same signal for a different tenant runs against the same `Catalog`),
    /// and each stamp is the reading taken *before* its fold began, so a fold
    /// that starts later and finishes sooner is overwritten by the slower one
    /// completing behind it. The resulting step back is bounded by the slower
    /// fold's own duration. An NTP step back on the host does the same thing
    /// without any overlap.
    ///
    /// Both are transient and bounded, and the next successful fold clears
    /// them; that is what picks `store` over `fetch_max`. `fetch_max` would
    /// latch a forward NTP step permanently, leaving the gauge stuck at a
    /// future reading it can never come down from, so `time() - gauge` stays
    /// small and a later genuine stall is masked with no bound on how long. On
    /// a liveness signal a bounded false positive is the safe side; an
    /// unbounded false negative is not.
    fold_last_success_unix_ns: [AtomicI64; SIGNAL_SLOTS],
    /// Sum of [`crate::FoldReport::column_stats_dictionaries_dropped`] over
    /// every [`Catalog::fold`] call for this signal that returned `Ok`
    /// (issue #3244). Indexed by [`fold_slot`].
    fold_column_stats_dictionaries_dropped: [AtomicU64; SIGNAL_SLOTS],
    /// Bounds the object-store requests this catalog keeps in flight across
    /// every tenant, shard and hour at once, sized from
    /// `CatalogConfig::resolve_get_concurrency` (ADR-1733 decision 1).
    /// Ephemeral, process-local, correctness-free: it changes only how many
    /// round trips overlap, never which segments a resolve returns.
    request_semaphore: Arc<tokio::sync::Semaphore>,
    /// Bounds what one key prefix (a request's parent path) keeps in flight,
    /// sized from
    /// `CatalogConfig::resolve_prefix_concurrency` (ADR-1733 decision 1). A
    /// prefix's semaphore is created on the first request that needs it and
    /// removed once no request holds or waits on it, so this holds one entry
    /// per prefix in flight rather than one per prefix the bucket has ever
    /// had.
    prefix_semaphores: Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>,
    /// Whether resolve validates the configured `shard_count` against each
    /// (tenant, signal)'s durable provisioning record (ADR-0050 section 5). Off for the many in-crate and `ravel-query`/`ravel-sql` callers
    /// that build a `Catalog` directly; the server turns it on
    /// ([`Catalog::with_provisioning_enforcement`]) so a query for a tenant
    /// whose record disagrees fails with a typed error instead of silently
    /// resolving over `0..shard_count` and dropping the missing shards.
    enforce_provisioning: bool,
    /// The `sys/compat` write policy the fold's part and HEAD writers follow
    /// for the catalog families (ADR-4233 decisions 2 and 3); `None` keeps
    /// today's bytes. Set by [`Catalog::with_compat_policy`].
    pub(crate) compat_policy: Option<crate::compat::CompatView>,
    /// The (tenant, signal) pairs already validated against their provisioning
    /// record this process, so the read-path check is one store GET per pair,
    /// not one per resolve. Read-only enforcement: a record disagreement fails
    /// the query and is never adopted here (adoption is an ingest/maintain/CLI
    /// action; a query-only node may hold write-restricted credentials).
    provisioning_checked: Mutex<HashSet<(TenantHash, Signal)>>,
    /// Last-touch wall-clock (`now_ns`) per tenant, stamped at the start of
    /// every [`Catalog::resolve_impl`] (ADR-0069 decision 2). The
    /// idle-tenant sweep loop reads it to decide which tenants' re-derivable
    /// per-tenant cache entries to evict, and stamps nothing itself, so no
    /// clock is read in this crate. A tenant absent from this map has never
    /// resolved through this catalog, so it holds no per-tenant cache state to
    /// evict; a present-but-idle tenant is evicted by
    /// [`Catalog::evict_idle_tenants`]. `now_ns` is caller-supplied and may go
    /// backwards across callers with skewed clocks, which only ever delays an
    /// eviction, never causes a wrong one.
    tenant_activity: Mutex<HashMap<TenantHash, i64>>,
    /// Decoded column statistics per covered part's `.cstat` object (ADR-0850,
    /// issue #888; per part since issue #3244). Consulted in
    /// [`Catalog::load_column_stats`] after the HEAD GET and before each
    /// part's stats-object GET, so a repeated eligible plan against an
    /// unchanged part reuses the decoded entry instead of re-fetching it.
    ///
    /// Reclamation runs on both dimensions. [`Catalog::evict_idle_tenants`]
    /// removes a tenant's entries once it passes the idle TTL, and
    /// [`ColumnStatsCache`]'s byte budget
    /// ([`CatalogConfig::column_stats_cache_max_bytes`], issue #905) bounds
    /// the bytes held across every tenant: each entry holds one
    /// `ColumnStatsSegment` per segment of its part, so an ACTIVE tenant's
    /// entries grow with that tenant. The cache accounts the bytes actually
    /// held and evicts the least-recently-used entry past the budget, counting
    /// the eviction so an undersized budget is observable.
    ///
    /// `None` when [`CatalogConfig::column_stats_cache_max_bytes`] is `0`: the
    /// cache is then absent entirely, so every eligible load re-fetches the
    /// stats object with no reuse, matching the `byte_cache_max_bytes == 0`
    /// disabled sentinel.
    column_stats_cache: Option<ColumnStatsCache>,
    /// `(tenant, signal, object key)` triples whose column-stats DECODE the
    /// reader has already refused and logged (issue #1400). HEAD references the
    /// object but its bytes will not open, so the same refusal recurs on every
    /// eligible query for that HEAD; the WARN is emitted once per key, not once
    /// per query. Swept per idle tenant in [`Catalog::evict_idle_tenants`]
    /// alongside the per-tenant caches, so a tenant that returns after eviction
    /// warns again, and a re-fold that publishes a NEW object key warns for the
    /// new key while the old one ages out with its tenant. Bounded by the
    /// (tenant, signal, key) triples the process has actually referenced;
    /// unrelated to the reuse cache, which may be disabled.
    warned_decode_failures: Mutex<HashSet<(TenantHash, Signal, String)>>,
    /// Cumulative count of column-stats objects HEAD referenced that the reader
    /// refused to DECODE (issue #1400), incremented on EVERY refusal whether or
    /// not it logged, so a metric can show the condition persisting after the
    /// single WARN. Surfaced by [`Catalog::column_stats_decode_refusals`].
    column_stats_decode_refusals: AtomicU64,
    /// Cumulative count of column-stats part loads the memory budget refused
    /// (issue #3244). Surfaced by [`Catalog::column_stats_budget_skips`].
    column_stats_budget_skips: AtomicU64,
    /// `(tenant, signal, object key)` triples whose column-stats decode job
    /// has already panicked on the read CPU gate and been logged (issue
    /// #2402). The same bytes panic again on every eligible query, so the WARN
    /// is emitted once per key. Kept apart from [`Catalog::warned_decode_failures`]
    /// so a panic does not silence a later genuine refusal of the same key,
    /// and swept with it in [`Catalog::evict_idle_tenants`].
    warned_decode_panics: Mutex<HashSet<(TenantHash, Signal, String)>>,
    /// Cumulative count of column-stats decode jobs that panicked on the read
    /// CPU gate (issue #2402), incremented on every panic whether or not it
    /// logged. Surfaced by [`Catalog::column_stats_decode_panics`].
    column_stats_decode_panics: AtomicU64,
    /// Cumulative declared `body_uncompressed_len` of every column-stats
    /// object [`Catalog::load_column_stats`] decoded (issue #3244). Surfaced by
    /// [`Catalog::column_stats_decoded_bytes`].
    column_stats_decoded_bytes: AtomicU64,
    /// Test-only: when set, every column-stats object that would load fails
    /// its decode with this gate error instead (issue #2402).
    /// [`ravel_cpu_gate::CpuGateError::Panicked`] is produced by running a
    /// panicking job on the installed read gate; the other variants, which a
    /// healthy runtime cannot be made to return on demand, are substituted
    /// for the outcome directly.
    #[cfg(test)]
    column_stats_decode_job_fault: Option<ravel_cpu_gate::CpuGateError>,
    /// Test-only override of the per-part column-statistics ceiling
    /// (ADR-1413 decision 3, normally
    /// [`crate::snapshot_format::DEFAULT_MAX_COLUMN_STATS_BYTES`]), so a fold
    /// test can exercise the degrade loop at a few kilobytes instead of 256
    /// MiB. Not `#[cfg(test)]`: `ravel-cli`'s own `catalog fold` test sets
    /// this through a normal (non-dev) dependency edge on `ravel-catalog`,
    /// which never compiles with this crate's own `cfg(test)` active.
    /// `None` in every real production run; read through
    /// [`Catalog::column_stats_part_ceiling`].
    column_stats_part_ceiling_override: Option<u64>,
    /// The budget each resolve-path decode reserves its declared uncompressed
    /// length against before decoding (ADR-1702 decision 6). The reservation
    /// travels with the decoded value, including while the part or postings
    /// cache holds it. [`Catalog::new`] installs
    /// [`ravel_memory::MemoryBudget::unlimited`], so nothing is refused until a
    /// caller installs a finite budget with [`Catalog::with_memory_budget`].
    memory_budget: Arc<ravel_memory::MemoryBudget>,
    /// Decode reservations refused once, then retried after the decoded-output
    /// caches gave memory back ([`Catalog::reserve_decoded`]). Counts the
    /// retry, not its outcome. Surfaced by
    /// [`Catalog::decode_reserve_retries`].
    decode_reserve_retries: Arc<AtomicU64>,
    /// The read CPU gate the part, postings and column-stats decodes run on
    /// (ADR-1702 decision 4). `None` from [`Catalog::new`]: every decode runs
    /// inline on the calling task until a caller installs one with
    /// [`Catalog::with_read_gate`].
    read_gate: Option<Arc<ravel_cpu_gate::ReadGate>>,
    /// The monotonic clock [`HeadCache`] measures entry ages on (ADR-1133,
    /// clock-reading amendment). [`ravel_cpu_gate::InstantClock`] from
    /// [`Catalog::new`]; tests inject their own with
    /// [`Catalog::with_monotonic_clock`].
    monotonic_clock: Arc<dyn ravel_cpu_gate::MonotonicClock>,
}

/// Adapts [`Catalog::guarded_get`] to the provisioning module's
/// [`crate::provisioning::AccountedRecordGet`], so the resolve-path provisioning
/// reads (the generation history and the `shard_count` enforcement check) run
/// through the same semaphore-bounded, accounted GET funnel as every other
/// resolve GET (issue #729) rather than a raw `store.get`. Holds only borrows,
/// so it is built cheaply per read from the resolve's own `&self` and
/// `accounting`.
struct GuardedRecordGet<'a> {
    catalog: &'a Catalog,
    accounting: &'a QueryAccounting,
}

impl crate::provisioning::AccountedRecordGet for GuardedRecordGet<'_> {
    async fn accounted_get_full(&self, key: &str) -> Result<GetOutcome, StoreError> {
        self.catalog
            .guarded_get(key, GetRange::Full, self.accounting)
            .await
    }
}

/// The permits one resolve-path request holds while it is issued: its key
/// prefix's, when it has one, and the catalog's ceiling (ADR-1733
/// decision 1). Both are released when this is dropped.
///
/// Both permit fields are `Option` so that the guard can be built before
/// either is awaited. That is what makes the acquisition cancellation-safe:
/// a future dropped while it waits still owns the guard, so the idle-prefix
/// cleanup below runs.
struct RequestPermits<'a> {
    catalog: &'a Catalog,
    /// The prefix this request is bounded by, and that prefix's semaphore.
    /// `None` for a request whose key sits under no prefix at all.
    prefix: Option<(String, Arc<tokio::sync::Semaphore>)>,
    prefix_permit: Option<tokio::sync::OwnedSemaphorePermit>,
    _ceiling_permit: Option<tokio::sync::SemaphorePermit<'a>>,
}

impl Drop for RequestPermits<'_> {
    fn drop(&mut self) {
        // Release this request's prefix permit before counting references,
        // since the permit holds a reference of its own.
        drop(self.prefix_permit.take());
        let Some((prefix, semaphore)) = self.prefix.take() else {
            return;
        };
        let mut live = self.catalog.prefix_semaphores.lock();
        // This guard's own reference is dropped HERE, under the map lock, and
        // the count is read afterwards. Dropping it after the lock is released
        // instead would let two guards on one prefix each see the other's
        // reference still alive, each decline to remove, and leave the entry
        // resident with nothing that would ever remove it. Under the lock the
        // two drops are serialized, so the later one always reads a count that
        // the earlier one has already left, and the last guard out removes the
        // entry. Every other reference a request holds (the owned prefix
        // permit, or the future still waiting for one) is gone before its
        // guard's, so a count of one really is the map's alone.
        let is_ours = live
            .get(&prefix)
            .is_some_and(|mapped| Arc::ptr_eq(mapped, &semaphore));
        drop(semaphore);
        // One reference left (the map's) means no other request holds or waits
        // on this prefix, so the semaphore has nothing left to bound. A request
        // that is about to wait on this prefix cannot be missed here: it takes
        // its own reference in `Catalog::prefix_semaphore` under this same
        // lock, and holds it in its own guard from before it starts waiting
        // until after it is done.
        if is_ours
            && live
                .get(&prefix)
                .is_some_and(|mapped| Arc::strong_count(mapped) == 1)
        {
            live.remove(&prefix);
        }
    }
}

/// The key prefix the per-prefix bound keys `key` by: everything up to and
/// including its last separator, or `None` for a key that has none.
///
/// This is the prefix S3's per-prefix request guidance is stated against, for
/// every kind of request the resolve path issues rather than for commit
/// records alone. A commit record's parent path is exactly its shard-hour
/// commit prefix `t/<tenant_hash>/<signal>/c/<shard>/<ingest_hour>/`
/// (`ravel_commit::keys` spells the key as that prefix plus one segment), so
/// commit records keep the keying ADR-1733 decision 1 names. A snapshot's
/// parts all share `t/<tenant_hash>/catalog/<signal>/snap/` and its postings
/// and column stats share `.../idx/`, and those fan-outs run at the ceiling's
/// width, so without this they were the one place where raising the ceiling
/// did add depth on a single prefix. A LIST prefix already ends at a
/// separator and so is keyed by itself.
fn request_key_prefix(key: &str) -> Option<&str> {
    key.rfind('/').map(|last| &key[..=last])
}

impl Catalog {
    /// Errors if `config.shard_count == 0` (a resolvable catalog needs at
    /// least one shard), `config.resolve_get_concurrency == 0` or
    /// `config.resolve_prefix_concurrency == 0` (a zero-permit semaphore
    /// would deadlock every resolve, never silently clamped to 1), or
    /// `config.resolve_get_concurrency >
    /// crate::config::MAX_RESOLVE_GET_CONCURRENCY` (past that ceiling,
    /// `tokio::sync::Semaphore::new` panics instead of failing typed --
    /// see that constant's doc comment for the basis).
    pub fn new(
        store: Arc<dyn ObjectStoreBackend>,
        config: CatalogConfig,
    ) -> Result<Self, CatalogError> {
        if config.shard_count == 0 {
            return Err(CatalogError::InvalidConfig("shard_count must be > 0"));
        }
        if config.resolve_get_concurrency == 0 {
            return Err(CatalogError::InvalidConfig(
                "resolve_get_concurrency must be > 0",
            ));
        }
        if config.resolve_get_concurrency > crate::config::MAX_RESOLVE_GET_CONCURRENCY {
            return Err(CatalogError::InvalidConfig(
                "resolve_get_concurrency exceeds MAX_RESOLVE_GET_CONCURRENCY",
            ));
        }
        if config.resolve_prefix_concurrency == 0 {
            return Err(CatalogError::InvalidConfig(
                "resolve_prefix_concurrency must be > 0",
            ));
        }
        if config.resolve_prefix_concurrency > crate::config::MAX_RESOLVE_GET_CONCURRENCY {
            return Err(CatalogError::InvalidConfig(
                "resolve_prefix_concurrency exceeds MAX_RESOLVE_GET_CONCURRENCY",
            ));
        }
        // `byte_cache_max_bytes == 0` is the disabled sentinel:
        // build no byte cache at all rather than a zero-capacity one, so the
        // resolve path reads straight through the store with no RAM tier and no
        // byte-cache accounting, byte-for-byte a build with no byte-cache
        // wiring. Any other value builds the cache at the configured limits.
        let byte_cache = (config.byte_cache_max_bytes != 0).then(|| {
            ByteCache::Ram(Cache::new(CacheLimits::new(
                config.byte_cache_max_bytes,
                config.byte_cache_max_entries,
                config.byte_cache_max_entry_bytes,
            )))
        });
        // `column_stats_cache_max_bytes == 0` is the disabled sentinel,
        // matching `byte_cache_max_bytes`: build no cache at all, so every
        // eligible load re-fetches the stats object with no reuse.
        let column_stats_cache = (config.column_stats_cache_max_bytes != 0)
            .then(|| ColumnStatsCache::new(config.column_stats_cache_max_bytes));
        let decoded = DecodedCaches::default();
        decoded.set_max_bytes(config.decoded_cache_max_bytes);
        let (cache, compaction_cache) = RecordCaches::split(config.record_cache_budget);
        let memory_budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        cache.set_memory_budget(Arc::clone(&memory_budget));
        Ok(Catalog {
            store,
            fold_store: None,
            config,
            cache,
            compaction_cache,
            head_cache: HeadCache::default(),
            decoded: Arc::new(decoded),
            byte_cache,
            interlock_violations: AtomicU64::new(0),
            #[cfg(test)]
            l0_derivations: AtomicU64::new(0),
            compaction_input_set_conflicts: AtomicU64::new(0),
            rewrite_sibling_conflicts: AtomicU64::new(0),
            isolation_breaches: AtomicU64::new(0),
            fold_cycles: std::array::from_fn(|_| AtomicU64::new(0)),
            fold_failures: std::array::from_fn(|_| AtomicU64::new(0)),
            fold_last_success_unix_ns: std::array::from_fn(|_| AtomicI64::new(0)),
            fold_column_stats_dictionaries_dropped: std::array::from_fn(|_| AtomicU64::new(0)),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(
                config.resolve_get_concurrency,
            )),
            prefix_semaphores: Mutex::new(HashMap::new()),
            enforce_provisioning: false,
            compat_policy: None,
            provisioning_checked: Mutex::new(HashSet::new()),
            tenant_activity: Mutex::new(HashMap::new()),
            column_stats_cache,
            warned_decode_failures: Mutex::new(HashSet::new()),
            column_stats_decode_refusals: AtomicU64::new(0),
            column_stats_budget_skips: AtomicU64::new(0),
            warned_decode_panics: Mutex::new(HashSet::new()),
            column_stats_decode_panics: AtomicU64::new(0),
            column_stats_decoded_bytes: AtomicU64::new(0),
            #[cfg(test)]
            column_stats_decode_job_fault: None,
            column_stats_part_ceiling_override: None,
            memory_budget,
            decode_reserve_retries: Arc::new(AtomicU64::new(0)),
            read_gate: None,
            monotonic_clock: Arc::new(ravel_cpu_gate::InstantClock::new()),
        })
    }

    /// Measure decoded-HEAD cache ages on `clock` instead of the default
    /// [`ravel_cpu_gate::InstantClock`]. Install it before the catalog serves
    /// a read: entries cached earlier carry stamps from the previous clock.
    #[must_use]
    pub fn with_monotonic_clock(mut self, clock: Arc<dyn ravel_cpu_gate::MonotonicClock>) -> Self {
        self.monotonic_clock = clock;
        self
    }

    /// Send the calls of this catalog's folds through `store`, a second handle
    /// to the same objects, in place of the one the catalog was built with.
    /// For a process that serves queries and folds from one catalog and counts
    /// the two under different store tasks (ADR-5559 decision 1).
    ///
    /// Inside a fold the choice is a `tokio` task-local, because a fold and a
    /// resolve share this catalog's guarded reads. A call the fold issued from
    /// a task it spawned would use the catalog's own handle.
    #[must_use]
    pub fn with_fold_store(mut self, store: Arc<dyn ObjectStoreBackend>) -> Self {
        self.fold_store = Some(store);
        self
    }

    /// Charge this catalog's decoded snapshot parts, postings and
    /// column-statistics objects to a caller-owned
    /// [`ravel_memory::MemoryBudget`] (ADR-1702 decision 6), the same `Arc` the
    /// query engine's fetchers reserve from. A decode whose declared
    /// uncompressed length does not fit fails its resolve with
    /// [`CatalogError::MemoryExhausted`]; a column-statistics decode that does
    /// not fit leaves its part uncovered instead
    /// ([`Catalog::column_stats_budget_skips`]). Call it before the catalog
    /// serves a read: parts already cached stay charged to the budget they were
    /// decoded under.
    ///
    /// The commit-record and compaction-record caches charge the same budget
    /// for the bytes each entry holds, and decline an entry the budget has no
    /// room for (ADR-3513, record-cache charge amendment;
    /// [`Catalog::commit_record_cache_declined`]).
    #[must_use]
    pub fn with_memory_budget(mut self, budget: Arc<ravel_memory::MemoryBudget>) -> Self {
        self.cache.set_memory_budget(Arc::clone(&budget));
        self.memory_budget = budget;
        self
    }

    /// The budget this catalog's decodes are charged to. For a caller that
    /// holds decoded entries beyond the reservation
    /// [`Catalog::decode_tenant_part`] returned and must charge them to the
    /// same ledger.
    pub fn memory_budget(&self) -> &Arc<ravel_memory::MemoryBudget> {
        &self.memory_budget
    }

    /// Bound the reservation bytes the decoded snapshot-part and name-postings
    /// caches hold together, across every tenant, to `max`
    /// ([`CatalogConfig::decoded_cache_max_bytes`]). For a caller that derives
    /// the bound from the budget it passes to [`Catalog::with_memory_budget`].
    /// Applied from the next insert on: entries already cached are not evicted
    /// until then.
    #[must_use]
    pub fn with_decoded_cache_max_bytes(mut self, max: u64) -> Self {
        self.config.decoded_cache_max_bytes = Some(max);
        self.decoded.set_max_bytes(Some(max));
        self
    }

    /// [`crate::charged::reserve_decoded`] against this catalog's budget, with
    /// the decoded-output caches made to give memory back before a refusal is
    /// final.
    ///
    /// The part and postings caches hold each decoded value together with its
    /// reservation, so under a finite budget other tenants' cached entries can
    /// hold the whole of it. A first refusal therefore evicts cached entries
    /// least-recently-used across every tenant of both caches
    /// ([`DecodedCaches::evict_until_fits`]) and retries the reservation
    /// EXACTLY once. The retry cannot spin: the eviction pass is bounded by
    /// the entries it removes, and one refused retry is the answer.
    ///
    /// Every resolve-path decode reserves here: parts, postings, and
    /// column-statistics objects, the last through
    /// [`crate::charged::DecodeReserver`]. A site holding the budget directly
    /// instead would fail while these caches still held memory it could have
    /// had (issue #2107).
    ///
    /// The refusal the caller sees is the one the retry produced, so its
    /// figures describe the budget as it stands after eviction. An entry a
    /// live resolve still holds an `Arc` to is charged in those figures even
    /// though the cache has dropped it: eviction only ends a cache's claim on
    /// a value, never a reader's.
    ///
    /// The rules below govern this method's own pass. An evictor registered
    /// on the budget itself (the server's pressure evictor, which calls
    /// [`Catalog::evict_decoded_for_pressure`]) runs inside the first
    /// refusal, before any of them is reached, and for either exhaustion
    /// cause; the unheld entries it drops are counted in
    /// [`Catalog::decoded_cache_memory_evictions`] whatever this method then
    /// does.
    ///
    /// A decode that could not fit even if the caches gave back every byte
    /// they hold skips the pass entirely and keeps its first refusal: the
    /// test is `reserved - held + want > limit`, with `held` the caches'
    /// reservation bytes ([`DecodedCaches::reserved_bytes`]), the subtraction
    /// saturating at 0 and an overflowing sum refused as
    /// [`ravel_memory::MemoryBudget::try_reserve`] refuses it. This covers a
    /// decode wanting more than the budget's whole limit, and one refused
    /// because other holders of a shared budget (SQL, the fetchers, the live
    /// readers) own more of it than the caches could make up: evicting anyway
    /// would flush every tenant's decoded caches on each such query and still
    /// refuse. Such a refusal is counted in neither
    /// [`Catalog::decoded_cache_memory_evictions`] nor
    /// [`Catalog::decode_reserve_retries`]. A refusal of the host-memory
    /// gate class ([`ravel_memory::ExhaustionCause::HostMemory`], ADR-2633)
    /// skips the pass the same way: the gate refuses every reservation
    /// whatever the ledger holds, so eviction cannot admit the retry, and
    /// flushing every tenant's decoded caches while the host is short of
    /// memory would only add decode work. `held` counts an entry a live
    /// resolve also holds, which frees nothing when evicted, so the figure
    /// overstates what eviction can free and the test errs toward running the
    /// pass; a pass it lets through can still end in a refused retry. The two
    /// figures are read without a common lock, `held` first, so they can skew
    /// in either direction by a concurrent entry's bytes: an eviction that has
    /// already subtracted an entry from `held` but not yet released its
    /// reservation, or a decode that reserved after `held` was read and
    /// inserts before `reserved` is, both raise `reserved - held` by that
    /// entry and can make the test skip a pass that entry's bytes would have
    /// let through. Either refusal is the ordinary typed one.
    ///
    /// A decode charged 0 bytes (its declared length is over the ceiling, see
    /// [`ravel_memory::decoded_charge`]) is refused only on a budget a
    /// `reserve_unchecked` caller pushed over its limit. It follows the same
    /// rule: when cached entries hold enough of the excess, the pass evicts
    /// until the budget is back within its limit and the 0-byte retry
    /// succeeds, leaving the outcome to the decoder's own refusal (ADR-1702
    /// decision 6); when the excess is held outside the caches, no pass runs
    /// and the first refusal is the answer.
    ///
    /// Eviction and retry are NOT atomic against each other or against other
    /// resolves. Another task can take the freed bytes between the two, so a
    /// retry can be refused against a budget this pass did make room in; and
    /// two refusals evicting concurrently each stop at their own need, so
    /// together they can free less than either then reserves. Both cases end
    /// in the ordinary typed refusal, which the caller's resolve already
    /// handles; neither is retried a second time.
    pub(crate) fn reserve_decoded(
        &self,
        declared: u64,
        ceiling: u64,
    ) -> Result<ravel_memory::Reservation, ravel_memory::MemoryExhausted> {
        reserve_decoded_evicting(
            &self.memory_budget,
            &self.decoded,
            &self.decode_reserve_retries,
            declared,
            ceiling,
        )
    }

    /// An owned handle reserving exactly as [`Catalog::reserve_decoded`]
    /// does, against this catalog's budget and caches, for a decode job that
    /// reserves as it goes.
    fn decode_reserve_handle(&self) -> CatalogDecodeReserver {
        CatalogDecodeReserver {
            budget: Arc::clone(&self.memory_budget),
            decoded: Arc::clone(&self.decoded),
            retries: Arc::clone(&self.decode_reserve_retries),
        }
    }

    /// Decoded-output cache entries dropped for a refused reservation on this
    /// catalog's budget, cumulative: by this catalog's own decode retry
    /// (`Catalog::reserve_decoded`, ADR-1702 decision 6), which drops held
    /// entries too, and by [`Catalog::evict_decoded_for_pressure`] for any
    /// consumer's refusal of either exhaustion cause, which drops only
    /// entries no reader holds (ADR-3326, pressure-evictor amendment).
    pub fn decoded_cache_memory_evictions(&self) -> u64 {
        self.decoded.memory_evictions()
    }

    /// Give memory back to another consumer's refused reservation on the
    /// shared [`ravel_memory::MemoryBudget`] (ADR-3326 decision 4,
    /// pressure-evictor amendment): drop this catalog's decoded parts and
    /// postings cache entries that no reader holds, least-recently-used
    /// first across every tenant, until the dropped entries' reservation
    /// bytes reach `want`, and return their sum. When `want` exceeds the
    /// reservation bytes of every unheld entry together, no eviction could
    /// cover it: this drops nothing and returns 0, leaving every tenant's
    /// entries cached, as `Catalog::reserve_decoded` declines its own pass
    /// for a decode that could not fit with the caches empty. The pass walks
    /// only the entries present when it starts; a resolve inserting
    /// concurrently cannot lengthen it.
    /// Every byte returned is back in the budget when this returns. An entry
    /// a live resolve still holds an `Arc` to stays cached and counts for
    /// nothing, as the decoded column-block cache treats a held entry:
    /// dropping it would not release its reservation, and a host-memory gate
    /// refusal is admitted when the evictor reports the shortfall freed. This
    /// evicts whether or not a decoded-cache byte bound is configured. Each
    /// entry dropped this way is counted in
    /// [`Catalog::decoded_cache_memory_evictions`]; a held entry it skips is
    /// not.
    pub fn evict_decoded_for_pressure(&self, want: u64) -> u64 {
        self.decoded.evict_for_pressure(want)
    }

    /// Decoded-output cache entries dropped by the byte bound
    /// ([`CatalogConfig::decoded_cache_max_bytes`]), cumulative. Not counted in
    /// [`Catalog::decoded_cache_memory_evictions`]. A value not cached because
    /// its own reservation exceeds the bound counts nothing here: nothing was
    /// evicted for it ([`Catalog::decoded_cache_byte_bound_refusals`]).
    pub fn decoded_cache_byte_bound_evictions(&self) -> u64 {
        self.decoded.byte_bound_evictions()
    }

    /// Decoded parts and postings objects not cached because their own
    /// reservation exceeds the byte bound
    /// ([`CatalogConfig::decoded_cache_max_bytes`]), cumulative. Each one is
    /// decoded again by the next resolve that needs it.
    pub fn decoded_cache_byte_bound_refusals(&self) -> u64 {
        self.decoded.byte_bound_refusals()
    }

    /// Decode reservations retried after such an eviction pass, cumulative.
    /// One per refused reservation that ran the pass, whether or not the retry
    /// succeeded. A decode that could not fit even with the caches' whole
    /// held reservation given back (`reserved - held + want > limit`, see
    /// [`Catalog::reserve_decoded`]) skips the pass and counts nothing; that
    /// includes one wanting more than the budget's whole limit, and a 0-byte
    /// charge (declared over its ceiling) on a budget whose bytes held outside
    /// the caches alone exceed its limit. A refusal of the host-memory gate
    /// class runs no pass either, so it counts nothing here.
    pub fn decode_reserve_retries(&self) -> u64 {
        self.decode_reserve_retries.load(Ordering::Relaxed)
    }

    /// Bytes the reservations of the decoded snapshot parts the part cache
    /// holds carry, across every tenant: the part cache's share of
    /// [`DecodedCaches::reserved_bytes`]. An entry leaves this figure when the
    /// cache drops it, even while a live resolve still holds it and its
    /// reservation.
    pub fn decoded_part_cache_reserved_bytes(&self) -> u64 {
        self.decoded.parts().reserved_bytes()
    }

    /// [`Catalog::decoded_part_cache_reserved_bytes`] for the decoded
    /// name-postings cache.
    pub fn decoded_postings_cache_reserved_bytes(&self) -> u64 {
        self.decoded.postings().reserved_bytes()
    }

    /// Run this catalog's snapshot part, postings and column-statistics
    /// decodes on `gate` (ADR-1702 decision 4) instead of on the resolving
    /// task. Each decode is submitted with its declared uncompressed length,
    /// so a unit below the gate's inline floor still runs inline and counts
    /// as inline. The decode's memory reservation moves into the job with its
    /// input bytes (decision 6). A job the gate cannot complete fails that
    /// decode with [`crate::SnapshotFormatError::DecodeJob`], which the
    /// resolve handles like any other decode error of that object.
    #[must_use]
    pub fn with_read_gate(mut self, gate: Arc<ravel_cpu_gate::ReadGate>) -> Self {
        self.read_gate = Some(gate);
        self
    }

    /// The read gate installed by [`Catalog::with_read_gate`], if any.
    pub(crate) fn read_gate(&self) -> Option<&ravel_cpu_gate::ReadGate> {
        self.read_gate.as_deref()
    }

    /// Enable durable `shard_count` enforcement on the resolve path (ADR-0050
    /// section 5). With it on, the first resolve for each (tenant, signal)
    /// validates this catalog's configured `shard_count` against the
    /// `t/<tenant_hash>/<sig>/prov` record; a disagreement is a hard
    /// [`CatalogError`], never a silent resolve over a subset of shards. Absent
    /// or fresh records pass through (a query never writes a record). Off by
    /// default so only the process that opts in (the server's `build_catalog`)
    /// pays the one GET per (tenant, signal); every existing direct-construction
    /// caller is unchanged.
    pub fn with_provisioning_enforcement(mut self) -> Self {
        self.enforce_provisioning = true;
        self
    }

    /// Attach a local-disk tier to the byte cache (ADR-0046 decision 3), turning
    /// the RAM-only [`ByteCache::Ram`] this catalog was built with into a
    /// RAM-over-disk [`ByteCache::Tiered`]. The server's `--cache-dir` wiring
    /// (#97) calls this on the constructed catalog, parallel to the
    /// [`Catalog::with_provisioning_enforcement`] builder already chained beside
    /// it in `ravel-server`'s `build_catalog`.
    ///
    /// # Ordering constraint
    ///
    /// This MUST be called immediately after [`Catalog::new`], before the
    /// catalog serves any read. When the current byte cache is
    /// [`ByteCache::Ram`], its `E` is [`std::convert::Infallible`] and cannot be
    /// composed into a [`TieredCache`] whose upstream-fetch error is
    /// `Arc<StoreError>` (the two must share one error type), so this discards
    /// the existing RAM `Cache` and builds a fresh `Cache<Arc<StoreError>>` at
    /// `ram_limits` for the RAM tier. Discarding it is safe only because nothing
    /// has been admitted yet; calling this after the catalog has served reads
    /// would silently drop a warm RAM tier.
    ///
    /// # Precedence
    ///
    /// The `byte_cache_max_bytes == 0` disabled sentinel always wins over a
    /// configured disk dir: when the byte cache is `None` (disabled) this returns
    /// `self` unchanged rather than building a cache the operator's
    /// `--disable-cache` said not to build. An already-[`ByteCache::Tiered`]
    /// cache is likewise left as is (idempotent). `ram_limits` is an explicit
    /// parameter because [`Cache`] exposes no accessor for its own configured
    /// [`CacheLimits`]; the caller passes the same limits [`Catalog::new`] built
    /// the RAM tier from.
    ///
    /// [`DiskCache::new`] spawns the ADR-0064 background age-sweep and so must be
    /// called inside a Tokio runtime.
    pub fn with_disk_byte_cache(
        mut self,
        ram_limits: CacheLimits,
        dir: PathBuf,
        disk_limits: CacheLimits,
    ) -> Self {
        match self.byte_cache {
            // Disabled sentinel wins over a disk dir: build nothing.
            None => self,
            // Already tiered: idempotent, leave it.
            Some(ByteCache::Tiered(_)) => self,
            Some(ByteCache::Ram(_)) => {
                // The existing RAM `Cache<Infallible>` cannot be composed into a
                // `TieredCache<Arc<StoreError>>` (different `E`), and it holds
                // nothing yet (called before any read), so build a fresh RAM
                // tier at the same limits and compose it over the disk tier.
                let ram = Cache::<Arc<StoreError>>::new(ram_limits);
                let disk = DiskCache::new(dir, disk_limits);
                self.byte_cache = Some(ByteCache::Tiered(TieredCache::new(ram, disk)));
                self
            }
        }
    }

    /// Validate the configured `shard_count` for one (tenant, signal) against
    /// its provisioning record, once per pair (ADR-0050 section 5). A no-op
    /// when enforcement is off or the pair was already checked. Read-only:
    /// [`crate::AbsentPolicy::CheckOnly`] never writes, so a query-only node
    /// with write-restricted credentials still resolves.
    async fn enforce_provisioning_once(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        accounting: &QueryAccounting,
    ) -> Result<(), CatalogError> {
        if !self.enforce_provisioning {
            return Ok(());
        }
        if self
            .provisioning_checked
            .lock()
            .contains(&(*tenant, signal))
        {
            return Ok(());
        }
        // Route the check's record GET through `guarded_get` (issue #729): the
        // read-only `CheckOnly` policy never writes or lists, so this is the
        // same record read `validate_or_adopt(.., CheckOnly)` performs, now
        // semaphore-bounded and recorded like every other resolve GET.
        let getter = GuardedRecordGet {
            catalog: self,
            accounting,
        };
        let check = crate::provisioning::validate_check_only_accounted(
            &getter,
            tenant,
            signal,
            self.config.shard_count,
        )
        .await?;
        // Only a `RecordPresent` result is safe to cache forever: the record is
        // immutable, so a present record stays present. `FreshNoData` means "no
        // record exists yet, nothing to validate against" -- caching it would skip the
        // real check once a later, higher-shard_count process writes the record
        // and lands data across shards this process would then silently omit
        // (records are immutable; a stale cache hit never re-checks). Re-check
        // on the next resolve until the record actually appears; that is one
        // extra GET per resolve until first ingest, which is self-limiting.
        if !matches!(check, crate::provisioning::ProvisioningCheck::FreshNoData) {
            self.provisioning_checked.lock().insert((*tenant, signal));
        }
        Ok(())
    }

    /// The (tenant, signal)'s shard-generation history for the read-side scan
    /// rule (ADR-0052 section 4), read fresh and uncached on every resolve
    /// (and fold): a stale-in-the-wrong-direction cached view could silently
    /// under-scan, so the scan set is always derived from the current record.
    ///
    /// When provisioning enforcement is off, there is no provisioning record
    /// to consult and `shard_count` is a static process config, so this
    /// returns the single implicit generation 0 at the configured count with
    /// no store read: `scan_count` over it is `config.shard_count` for every
    /// hour, exactly the pre-ADR-0052 `0..shard_count` fan-out. The many
    /// in-crate and `ravel-query`/`ravel-sql` callers that build a `Catalog`
    /// directly are therefore unchanged; only a process that opted into
    /// enforcement (the server's `build_catalog`) reads the record and gets
    /// generation-aware scanning. An absent record under enforcement is the
    /// same single implicit generation (a tenant whose first write has not
    /// landed yet).
    pub(crate) async fn read_scan_generations(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        accounting: &QueryAccounting,
    ) -> Result<Vec<crate::provisioning::ShardGeneration>, CatalogError> {
        if !self.enforce_provisioning {
            return Ok(vec![implicit_generation_zero(self.config.shard_count)]);
        }
        // Route the generation-history GET through `guarded_get` (issue #729):
        // this read runs on every resolve, so leaving it as a raw `store.get`
        // under-counted a query's GETs by one and escaped the resolve
        // semaphore. `accounting` may be a discarded handle for non-query
        // callers (the fold path); the read still funnels through the same
        // bounded entry point.
        let getter = GuardedRecordGet {
            catalog: self,
            accounting,
        };
        match crate::provisioning::read_generations_accounted(&getter, tenant, signal).await? {
            Some(generations) => Ok(generations),
            None => Ok(vec![implicit_generation_zero(self.config.shard_count)]),
        }
    }

    /// Number of key prefixes that currently have a semaphore.
    ///
    /// Zero once every resolve has finished: a prefix's semaphore is created
    /// on demand and removed when the prefix goes idle (ADR-1733 decision 1),
    /// so this counts prefixes in flight, not prefixes the bucket holds.
    #[cfg(test)]
    pub(crate) fn prefix_semaphores_live(&self) -> usize {
        self.prefix_semaphores.lock().len()
    }

    /// How many requests currently hold or wait on `prefix`'s permit, or
    /// `None` when that prefix has no semaphore.
    ///
    /// A request that is neither entering nor leaving holds exactly two
    /// references to its prefix's semaphore: its [`RequestPermits`] guard's,
    /// and the one carried by either its owned permit or the `acquire_owned`
    /// future still waiting for it. Beside the map's own reference that makes
    /// the strong count `1 + 2n`, which is how a test tells "one holder and
    /// one waiter" from "one holder" without reaching into the store.
    #[cfg(test)]
    pub(crate) fn prefix_requests_in_flight(&self, prefix: &str) -> Option<usize> {
        self.prefix_semaphores
            .lock()
            .get(prefix)
            .map(|semaphore| (Arc::strong_count(semaphore) - 1) / 2)
    }

    /// This prefix's semaphore, created at
    /// `CatalogConfig::resolve_prefix_concurrency` permits if it has none.
    ///
    /// The map's own reference and each guard's are made here, under the map
    /// lock. A request makes one further clone outside it, in
    /// [`Catalog::acquire_request_permits`], from its guard's reference and
    /// for the permit or the wait; that clone is always released before the
    /// guard it was made from. That is what lets [`RequestPermits::drop`],
    /// which releases the guard's reference under this same lock, read the
    /// strong count as "is anyone else holding or waiting on this prefix".
    fn prefix_semaphore(&self, prefix: &str) -> Arc<tokio::sync::Semaphore> {
        let mut live = self.prefix_semaphores.lock();
        if let Some(existing) = live.get(prefix) {
            return Arc::clone(existing);
        }
        let created = Arc::new(tokio::sync::Semaphore::new(
            self.config.resolve_prefix_concurrency,
        ));
        live.insert(prefix.to_string(), Arc::clone(&created));
        created
    }

    /// Take the permits a resolve-path request holds while it is issued
    /// (ADR-1733 decision 1): its own key prefix's, and this catalog's
    /// ceiling, which every request takes.
    ///
    /// The prefix permit is taken first on purpose. A request that took the
    /// ceiling permit first and then waited on a hot prefix would hold a
    /// permit no other prefix can use, which is the starvation across
    /// prefixes the two limits exist to remove.
    async fn acquire_request_permits(&self, key: &str) -> Result<RequestPermits<'_>, StoreError> {
        let closed = || StoreError::Transient("catalog request semaphore closed".to_string());
        // The guard owns the map entry's reference from here on, before either
        // await, so a future cancelled while it waits for a permit still runs
        // the idle-prefix cleanup in `RequestPermits::drop`.
        let mut permits = RequestPermits {
            catalog: self,
            prefix: request_key_prefix(key)
                .map(|prefix| (prefix.to_string(), self.prefix_semaphore(prefix))),
            prefix_permit: None,
            _ceiling_permit: None,
        };
        // The clone this await owns lives in an inner scope, so a cancellation
        // here drops it before the guard and leaves the guard's own reference
        // the only one besides the map's.
        if let Some(semaphore) = permits.prefix.as_ref().map(|(_, s)| Arc::clone(s)) {
            permits.prefix_permit = Some(semaphore.acquire_owned().await.map_err(|_| closed())?);
        }
        permits._ceiling_permit = Some(
            self.request_semaphore
                .acquire()
                .await
                .map_err(|_| closed())?,
        );
        Ok(permits)
    }

    /// One store GET bounded by both resolve limits: its own key prefix's
    /// in-flight bound and this catalog's process-wide ceiling (ADR-1733
    /// decision 1). Both permits are released the moment the GET resolves and
    /// neither is ever held across another guarded request, so a resolve
    /// fanning out many records cannot wait on permits it already holds.
    ///
    /// The sole funnel for every GET a query issues (ADR-0044 decision 2):
    /// `accounting` is credited one [`AccountedOp::Get`] request when the GET
    /// is issued, whatever it answers, and its bytes only on success
    /// (`got.data.len()`, mirroring `InstrumentedStore`'s convention that a
    /// failed GET moves no bytes). Call sites never account for themselves.
    ///
    /// The HTTP requests the GET issued beyond its first are added to
    /// `accounting`'s extra GET requests on success and on error (ADR-5171
    /// decision 2).
    pub(crate) async fn guarded_get(
        &self,
        key: &str,
        range: GetRange,
        accounting: &QueryAccounting,
    ) -> Result<GetOutcome, StoreError> {
        let _permits = self.acquire_request_permits(key).await?;
        accounting.record_s3_request(AccountedOp::Get);
        let result = tallied_get(accounting, self.store().get(key, range)).await;
        if let Ok(got) = &result {
            accounting.add_s3_bytes(AccountedOp::Get, got.data.len() as u64);
        }
        result
    }

    /// One store GET for an object named by a content-addressed ref
    /// (`SnapshotPartRef`/`SnapshotPostingsRef`), consulted through the byte
    /// cache before falling through to [`Catalog::guarded_get`] (ADR-0046
    /// decisions 1-2). `content_hash` and `size` are the ref's own blake3 and
    /// declared size, both known before the fetch is planned; a hit records
    /// one cache hit and skips the GET (so `guarded_get`'s own accounting,
    /// which credits an S3 request unconditionally, never runs), a miss
    /// records one cache miss and falls through, admitting the bytes on
    /// success.
    ///
    /// When `content_hash` is not exactly 32 bytes the ref is malformed; this
    /// bypasses the cache entirely and calls `guarded_get` directly, exactly
    /// as an uncached GET would, leaving the existing hash-mismatch handling
    /// at the call site (which re-derives the same malformed comparison) to
    /// catch it. This never happens for a well-formed ref.
    ///
    /// The catalog HEAD has no counterpart to this method: `SnapshotHead`
    /// carries no content hash, so `read_head` has no `content_hash` value it
    /// could pass here, and it never calls this method. The byte cache is
    /// reachable only through this one function, which is the structural
    /// reason HEAD cannot be admitted to it.
    pub(crate) async fn fetch_content_addressed(
        &self,
        tenant: &TenantHash,
        key: &str,
        content_hash: &[u8],
        size: u64,
        accounting: &QueryAccounting,
    ) -> Result<Bytes, StoreError> {
        let Ok(content_hash) = <[u8; 32]>::try_from(content_hash) else {
            return Ok(self
                .guarded_get(key, GetRange::Full, accounting)
                .await?
                .data);
        };
        // No byte cache (disabled via `byte_cache_max_bytes == 0`):
        // read straight through with no cache hit/miss accounting, exactly as
        // an uncached GET would.
        let Some(byte_cache) = &self.byte_cache else {
            return Ok(self
                .guarded_get(key, GetRange::Full, accounting)
                .await?
                .data);
        };
        let cache_key = CacheKey::new(tenant.0, content_hash, 0, size);
        match byte_cache {
            // RAM tier only: the plain get-then-insert path, unchanged. Its own
            // hit/miss accounting brackets the store GET exactly as before.
            ByteCache::Ram(ram) => {
                if let Some(bytes) = ram.get(&cache_key) {
                    accounting.record_cache_hit();
                    accounting.add_cache_bytes(bytes.len() as u64);
                    return Ok(bytes);
                }
                accounting.record_cache_miss();
                let got = self.guarded_get(key, GetRange::Full, accounting).await?;
                ram.insert(cache_key, got.data.clone());
                Ok(got.data)
            }
            // RAM over disk: read through `get_or_fetch`. The upstream fetch is
            // the same `guarded_get` the RAM path runs on a miss, moved into the
            // single-flight closure so only one leader fetches a given key even
            // when both tiers miss concurrently (ADR-0046 decision 5). The
            // returned [`Source`] says whether a tier served the bytes (a hit,
            // possibly disk-served) or the closure fetched them (a miss), so the
            // same hit/miss accounting the RAM path records is preserved.
            //
            // The closure threads `Arc<StoreError>` (the single-flight requires
            // a `Clone` error); the owned `StoreError` callers match on is
            // reconstructed on the way out. `SingleFlightError::LeaderLost` --
            // the leader's future was dropped or panicked before producing a
            // result -- surfaces as a retryable transient, never a wrong result.
            ByteCache::Tiered(tiered) => {
                let (bytes, source) = tiered
                    .get_or_fetch(cache_key, move || async move {
                        let got = self
                            .guarded_get(key, GetRange::Full, accounting)
                            .await
                            .map_err(Arc::new)?;
                        Ok(got.data)
                    })
                    .await
                    .map_err(|err| match err {
                        SingleFlightError::Upstream(store_err) => clone_store_error(&store_err),
                        SingleFlightError::LeaderLost => StoreError::Transient(
                            "byte cache single-flight leader lost".to_string(),
                        ),
                    })?;
                match source {
                    Source::Cache => {
                        accounting.record_cache_hit();
                        accounting.add_cache_bytes(bytes.len() as u64);
                    }
                    Source::Upstream => accounting.record_cache_miss(),
                }
                Ok(bytes)
            }
        }
    }

    /// Prefix listing bounded by the same in-flight semaphore, draining every
    /// page (the [`ravel_object_store::list_all`] contract) with a permit
    /// acquired per page rather than one held across the whole listing.
    ///
    /// The sole funnel for every LIST a query issues (ADR-0044 decision 2):
    /// `accounting` is credited one [`AccountedOp::List`] request per page
    /// when the page is issued, whatever it answers, mirroring
    /// `InstrumentedStore`'s convention that a LIST never moves bytes.
    ///
    /// Also the sole funnel for the ADR-0050 §2 LIST-prefix assertion: every
    /// returned key must begin with `tenant`'s prefix, or this is a hard
    /// isolation-breach `CatalogError::FieldMismatch`, never a silently
    /// dropped or served foreign key.
    ///
    /// The drain itself is [`ravel_object_store::drain_pages`], so a backend
    /// that repeats a continuation token or exceeds
    /// [`ravel_object_store::MAX_LIST_PAGES`] fails with a typed
    /// [`StoreError`] instead of spinning here. Dedup is the contract's
    /// constant-memory form: the raw delivery sequence never decreases, a
    /// repeat re-delivers the last key delivered, and anything below it is a
    /// typed order violation.
    pub(crate) async fn guarded_list_all(
        &self,
        tenant: &TenantHash,
        prefix: &str,
        accounting: &QueryAccounting,
    ) -> Result<Vec<ObjectMeta>, CatalogError> {
        let tenant_prefix = format!("t/{}/", tenant.to_hex());
        let mut out: Vec<ObjectMeta> = Vec::new();
        drain_pages(
            prefix,
            None,
            MAX_LIST_PAGES,
            |_start_after, page_token| async move {
                let _permits = self.acquire_request_permits(prefix).await?;
                accounting.record_s3_request(AccountedOp::List);
                let page = self.store().list(prefix, page_token).await;
                Ok(page?)
            },
            |meta: ObjectMeta| {
                if !meta.key.starts_with(&tenant_prefix) {
                    self.record_isolation_breach();
                    return Err(CatalogError::FieldMismatch {
                        key: prefix.to_string(),
                        field: "list_prefix",
                        expected: tenant_prefix.clone(),
                        actual: meta.key,
                    });
                }
                out.push(meta);
                Ok(DrainStep::Continue)
            },
        )
        .await?;
        Ok(out)
    }

    pub fn config(&self) -> &CatalogConfig {
        &self.config
    }

    /// Number of writer-interlock violations observed across this catalog's
    /// lifetime (an L0 commit record not named in any compaction record's
    /// input list, whose `created_unix_ns` postdates that record). See
    /// docs/catalog-and-mvcc.md step 3.
    pub fn interlock_violations(&self) -> u64 {
        self.interlock_violations.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn l0_derivations(&self) -> u64 {
        self.l0_derivations.load(Ordering::Relaxed)
    }

    /// Number of buckets observed with two compaction records carrying
    /// different `input_set_hash` (docs/catalog-and-mvcc.md step 3, §3.6
    /// row 11).
    pub fn compaction_input_set_conflicts(&self) -> u64 {
        self.compaction_input_set_conflicts.load(Ordering::Relaxed)
    }

    /// Number of buckets observed with two or more live (non-superseded)
    /// rewrite records, neither superseding the other (ADR-0064 decision 3
    /// point 5). Unlike [`Self::compaction_input_set_conflicts`], this is not
    /// a harmless-overlap anomaly: it means each sibling's own erased subject
    /// can still be served through the other's un-rewritten copy.
    pub fn rewrite_sibling_conflicts(&self) -> u64 {
        self.rewrite_sibling_conflicts.load(Ordering::Relaxed)
    }

    /// Raise [`Self::rewrite_sibling_conflicts`] when one bucket holds two or
    /// more live (non-superseded) rewrite records, neither superseding the
    /// other. Unlike two compaction records, this is NOT harmless overlap: a
    /// rewrite's output deliberately lacks the records its own erasure
    /// dropped, so a sibling rewrite's un-rewritten copy of those same records
    /// silently defeats it (ADR-0064 decision 3 point 5). Normal operation
    /// never produces this (one rewrite batches every pending request for a
    /// bucket); alarm loudly rather than serve it as ordinary overlap.
    ///
    /// Called from every site that resolves rewrite supersession: snapshot
    /// resolution's `process_bucket`, the index fold's `classify_bucket`, and
    /// the read-your-write `resolve_min_token_fallback`. Wiring it into only
    /// `process_bucket` would leave it silent for the ordinary case: ADR-0064
    /// §3.1 scopes the rewrite pass to already-sealed buckets, and a folded
    /// snapshot serves those hours without ever calling `process_bucket`.
    pub(crate) fn check_rewrite_siblings(
        &self,
        shard: u32,
        hour: u32,
        rewrite_records: &[(String, Arc<RewriteRecord>)],
        superseded_records: &HashSet<String>,
    ) {
        let live = rewrite_records
            .iter()
            .filter(|(rkey, _)| !superseded_records.contains(rkey))
            .count();
        if live > 1 {
            self.rewrite_sibling_conflicts
                .fetch_add(1, Ordering::Relaxed);
            tracing::error!(
                shard,
                hour,
                records = live,
                "rewrite interlock breach: sealed bucket holds multiple live, non-superseding \
                 rewrite records -- each sibling's erasure may be defeated by the other's \
                 un-rewritten copy"
            );
        }
    }

    /// Count of isolation breaches observed across this catalog's lifetime
    /// (ADR-0050 §2): a HEAD, postings or key-index leaf tenant_hash
    /// mismatch, or an out-of-prefix listing result. Every breach counted
    /// here fails the statement or operation that saw it, except one counted
    /// by the server's on-demand fold entry comparison, which declines the
    /// comparison and treats the snapshot as changed. See
    /// docs/catalog-and-mvcc.md.
    pub fn isolation_breaches(&self) -> u64 {
        self.isolation_breaches.load(Ordering::Relaxed)
    }

    /// `pub(crate)`: lets `snapshot_resolve` (ADR-0050 §2) bump the
    /// isolation-breach counter from its own `impl Catalog` block before
    /// returning the hard `CatalogError::FieldMismatch`.
    pub(crate) fn record_isolation_breach(&self) {
        self.isolation_breaches.fetch_add(1, Ordering::Relaxed);
    }

    /// [`Catalog::fold`] calls for `signal` that returned `Ok` across this
    /// catalog's lifetime, no-op cycles included. See the field docs for why a
    /// no-op counts, and why this is per signal rather than process-global.
    pub fn fold_cycles(&self, signal: Signal) -> u64 {
        self.fold_cycles[fold_slot(signal)].load(Ordering::Relaxed)
    }

    /// [`Catalog::fold`] calls for `signal` that returned `Err` across this
    /// catalog's lifetime.
    pub fn fold_failures(&self, signal: Signal) -> u64 {
        self.fold_failures[fold_slot(signal)].load(Ordering::Relaxed)
    }

    /// The `now_ns` of the most recent successful [`Catalog::fold`] call for
    /// `signal`, or `0` if none has succeeded in this process. The age of this
    /// value is the one figure that moves when that signal's fold STOPS rather
    /// than when it runs, which is what an operator alerts on.
    pub fn fold_last_success_unix_ns(&self, signal: Signal) -> i64 {
        self.fold_last_success_unix_ns[fold_slot(signal)].load(Ordering::Relaxed)
    }

    /// Column-statistics dictionaries the fold dropped for `signal` to bring
    /// an over-ceiling part under the reader ceiling, summed over every
    /// [`Catalog::fold`] call for that signal that returned `Ok` across this
    /// catalog's lifetime: the sum of each report's
    /// [`crate::FoldReport::column_stats_dictionaries_dropped`]. A failed fold
    /// adds nothing, even if it dropped dictionaries before failing.
    pub fn fold_column_stats_dictionaries_dropped(&self, signal: Signal) -> u64 {
        self.fold_column_stats_dictionaries_dropped[fold_slot(signal)].load(Ordering::Relaxed)
    }

    /// `pub(crate)`: the single accounting point every [`Catalog::fold`]
    /// outcome passes through, called from the wrapper in `fold.rs` rather
    /// than from each of the fold body's many exits. Keeping it in one place
    /// is what makes the counters cover every fold call path with no
    /// per-call-site wiring to forget. In the server that matters because the
    /// scheduled fold loops and the on-demand admin route are `Arc` clones of
    /// one `Catalog` in one process, so a family fed by only one of them would
    /// read as healthy while the other was dead. A `ravel-cli` fold and the
    /// catalog bench run in their own processes, each with its own `Catalog`
    /// and no `/metrics` route, so they account into counters nothing scrapes.
    ///
    /// `succeeded` carries the successful fold's
    /// [`crate::FoldReport::column_stats_dictionaries_dropped`]; `None` is a
    /// failed fold.
    pub(crate) fn record_fold_outcome(&self, signal: Signal, now_ns: i64, succeeded: Option<u64>) {
        let slot = fold_slot(signal);
        if let Some(dictionaries_dropped) = succeeded {
            self.fold_cycles[slot].fetch_add(1, Ordering::Relaxed);
            self.fold_last_success_unix_ns[slot].store(now_ns, Ordering::Relaxed);
            self.fold_column_stats_dictionaries_dropped[slot]
                .fetch_add(dictionaries_dropped, Ordering::Relaxed);
        } else {
            self.fold_failures[slot].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `pub(crate)`: lets `fold` issue
    /// its own LIST/GET/PUT calls through the same store handle, in its own
    /// `impl Catalog` block in `fold.rs`, without duplicating the
    /// `store`/`config`/`cache` fields in a separate type.
    ///
    /// The one place this catalog picks a handle: inside a fold it is the
    /// handle of [`Catalog::with_fold_store`], when one is installed.
    pub(crate) fn store(&self) -> &dyn ObjectStoreBackend {
        match &self.fold_store {
            Some(fold) if IN_FOLD.try_with(|()| ()).is_ok() => fold.as_ref(),
            _ => self.store.as_ref(),
        }
    }

    /// [`Catalog::store`] as an owned handle, for work a fold moves to another
    /// thread: the task-local that picks the handle is not set there.
    pub(crate) fn store_handle(&self) -> Arc<dyn ObjectStoreBackend> {
        match &self.fold_store {
            Some(fold) if IN_FOLD.try_with(|()| ()).is_ok() => Arc::clone(fold),
            _ => Arc::clone(&self.store),
        }
    }

    /// `pub(crate)`: lets `snapshot_resolve`
    /// share the decoded-HEAD cache from its own `impl Catalog` block.
    pub(crate) fn head_cache(&self) -> &HeadCache {
        &self.head_cache
    }

    /// The clock [`HeadCache`] ages are measured on.
    pub(crate) fn monotonic_clock(&self) -> &dyn ravel_cpu_gate::MonotonicClock {
        self.monotonic_clock.as_ref()
    }

    /// `pub(crate)`: lets `snapshot_resolve` share the decoded-part cache.
    pub(crate) fn part_cache(&self) -> &PartCache {
        self.decoded.parts()
    }

    /// `pub(crate)`: the insert path for both decoded-output caches, which
    /// applies the byte bound.
    pub(crate) fn decoded_caches(&self) -> &DecodedCaches {
        &self.decoded
    }

    /// Resolve exact per-segment column statistics for `(tenant, signal)`
    /// over the query window `[range, now_ns]` (ADR-1413), for a query engine
    /// to join against its own resolved snapshot's live segments via
    /// [`LoadedColumnStats::stat_for`]. `Ok(None)` means no usable
    /// column-stats object covers any part this window touches (nothing
    /// folded yet, no configured typed columns, or the last fold's
    /// column-stats build/PUT failed): the caller must fall back to
    /// scanning, never treat this as "zero columns configured means zero
    /// rows".
    ///
    /// Only parts whose `[min_hour, watermark_hour]` intersects the window
    /// are read at all -- the same predicate `resolve` itself applies via
    /// [`crate::snapshot_resolve::parts_intersecting`] -- so a query over a
    /// narrow window against a many-part tenant issues per-part GETs for
    /// exactly those parts, never the whole tenant.
    ///
    /// Per covered part (ADR-1413 decision 6): the part's own v3 object
    /// (`parts[i].column_stats`, field 7) is the only source. A part with no
    /// such ref, or whose object fails to load (blake3 mismatch, decode
    /// refusal, missing object), is simply left uncovered and the caller
    /// scans it -- there is no whole-object fallback; the fold no longer
    /// publishes the whole-tenant v1/v2 objects at any size, and a HEAD still
    /// carrying either from before this change is decoded with no slot for
    /// them (the fields are `reserved`). Every failure degrades silently
    /// EXCEPT a decode refusal, which emits one `tracing::warn!` per object
    /// key and increments [`Catalog::column_stats_decode_refusals`] before
    /// degrading (issue #1400), and a read CPU gate decode job that failed,
    /// which is not a refusal: a panicked job warns once per object key and
    /// increments [`Catalog::column_stats_decode_panics`], a cancelled one
    /// warns every time (issue #2402). A memory budget refusal of a part's
    /// decode reservation is not a refusal of the object either: it leaves
    /// that part uncovered, increments [`Catalog::column_stats_budget_skips`]
    /// and logs at debug (issue #3244).
    ///
    /// `request` names the columns whose dictionaries the statement reads
    /// (issue #3244); every other column's dictionary is cleared from the
    /// result, and [`LoadedColumnStats::dictionary_loaded`] reports which
    /// survived. With the cache enabled, each covered part is served from its
    /// own entry (keyed by the part's declared `.cstat` blake3) when that entry
    /// holds every requested dictionary; otherwise that part's object alone is
    /// fetched and decoded again, and the entry is replaced by one holding the
    /// old dictionaries and the newly requested ones. When that refetch does
    /// not load (an absent object, a decode failure, a budget refusal), the
    /// part is served from the entry it already had, which is kept, and
    /// [`LoadedColumnStats::dictionary_loaded`] reports the dictionary it
    /// lacks. A window whose every
    /// covered part is served from the cache costs exactly the HEAD GET.
    pub async fn load_column_stats(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        now_ns: i64,
        request: &ColumnStatsRequest,
        accounting: &QueryAccounting,
    ) -> Result<Option<Arc<LoadedColumnStats>>, LoadColumnStatsError> {
        self.load_column_stats_unphased(tenant, signal, range, now_ns, request, accounting)
            .in_get_phase(GetPhase::Plan)
            .await
    }

    async fn load_column_stats_unphased(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        now_ns: i64,
        request: &ColumnStatsRequest,
        accounting: &QueryAccounting,
    ) -> Result<Option<Arc<LoadedColumnStats>>, LoadColumnStatsError> {
        // Route every GET through the same semaphore-bounded, accounted funnel
        // (`guarded_get`) every other query read uses, so this path's requests
        // and bytes are credited to `accounting` under `AccountedOp::Get` and
        // bounded by the request semaphore (issue #850).
        let getter = GuardedRecordGet {
            catalog: self,
            accounting,
        };

        let Some((window_start_hour, window_end_hour)) = self.window_hour_bounds(range, now_ns)
        else {
            return Ok(None);
        };

        // Always read HEAD (one GET): statistics are bound to the CURRENT
        // folded HEAD, not a pinned snapshot, so this is the only way to
        // detect a fold that superseded a cached object (ADR-0850, issue #888).
        let Some(head) = column_stats_resolve::resolve_stats_head(&getter, tenant, signal).await?
        else {
            return Ok(None);
        };

        let covered = crate::snapshot_resolve::parts_intersecting(
            &head.parts,
            window_start_hour,
            window_end_hour,
        );
        if covered.is_empty() {
            return Ok(None);
        }
        if covered
            .iter()
            .any(|p| <[u8; 32]>::try_from(p.blake3.as_slice()).is_err())
        {
            return Ok(None);
        }

        let cache = self.column_stats_cache.as_ref();
        let mut parts: Vec<Arc<PartColumnStats>> = Vec::with_capacity(covered.len());
        // Each decoded object's reservation (ADR-1702 decision 6), held until
        // the result is assembled. `LoadedColumnStats` has no slot to carry
        // them past this call, so the result is uncharged once returned; when
        // the column-stats cache is enabled, its own byte budget bounds the
        // cached entries.
        let mut reservations = Vec::new();
        for part in &covered {
            // No field-7 ref at all: the part is simply left uncovered.
            let Some(resolved) = column_stats_resolve::resolve_part_stats_ref(part) else {
                continue;
            };
            // The ref's DECLARED blake3, read from HEAD with no extra GET, keys
            // the entry: a re-fold that rewrites this part's object changes it,
            // so a stale entry always misses (the issue #888 guarantee, per
            // part).
            let cache_key: ColumnStatsCacheKey = (*tenant, signal, resolved.blake3);
            let &[part_blake3] = resolved.expected_part_blake3.as_slice() else {
                continue;
            };
            let cached = cache.and_then(|cache| cache.get(cache_key, &part_blake3));
            if let Some(entry) = cached.as_ref().filter(|entry| entry.covers(request)) {
                parts.push(Arc::clone(entry));
                continue;
            }

            let keep = PartColumnStats::dictionaries_to_keep(request, cached.as_deref());
            let outcome = column_stats_resolve::fetch_stats_object(
                &getter,
                tenant,
                &resolved,
                &keep,
                self,
                self.read_gate(),
            )
            .await?;
            #[cfg(test)]
            let outcome = self.inject_column_stats_decode_job_fault(outcome).await;
            match outcome {
                column_stats_resolve::FetchOutcome::Loaded(decoded, kept) => {
                    self.column_stats_decoded_bytes
                        .fetch_add(decoded.body_uncompressed_len, Ordering::Relaxed);
                    let entry = Arc::new(PartColumnStats::from_decoded(
                        decoded,
                        request,
                        cached.as_deref(),
                    ));
                    if let Some(cache) = cache {
                        cache.insert(cache_key, part_blake3, Arc::clone(&entry));
                    }
                    parts.push(entry);
                    reservations.extend(kept);
                    continue;
                }
                // Store read or stale binding: this part is simply
                // left uncovered, silently.
                column_stats_resolve::FetchOutcome::Absent => {}
                // The decode failed: leave the part uncovered.
                column_stats_resolve::FetchOutcome::DecodeRefused(err) => {
                    self.note_column_stats_decode_failure(tenant, signal, &resolved.key, &err);
                }
                // Memory was short, not the object at fault: leave the part
                // uncovered and the query scans it.
                column_stats_resolve::FetchOutcome::BudgetRefused(refusal) => {
                    self.note_column_stats_budget_skip(tenant, signal, &resolved.key, &refusal);
                }
            }
            // A refetch for a dictionary the cached entry lacks that did not
            // load: the entry is keyed by this object's declared blake3, so
            // its summaries still describe it, and `dictionary_loaded`
            // reports the missing dictionary.
            parts.extend(cached);
        }

        let stats = LoadedColumnStats::from_parts(parts);
        if stats.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(stats)))
    }

    /// Apply [`Catalog::column_stats_decode_job_fault`] to a fetch outcome: a
    /// `Loaded` outcome is dropped, reservation included, and replaced by the
    /// decode failure the fault names. Every other outcome passes through.
    #[cfg(test)]
    async fn inject_column_stats_decode_job_fault(
        &self,
        outcome: column_stats_resolve::FetchOutcome,
    ) -> column_stats_resolve::FetchOutcome {
        let Some(fault) = self.column_stats_decode_job_fault else {
            return outcome;
        };
        let column_stats_resolve::FetchOutcome::Loaded(..) = outcome else {
            return outcome;
        };
        drop(outcome);
        let err = match fault {
            ravel_cpu_gate::CpuGateError::Panicked => {
                let failed: Result<(), _> = crate::read_gate::run_snapshot_decode(
                    self.read_gate(),
                    ravel_cpu_gate::ReadSite::CatalogColumnStats,
                    1,
                    || panic!("injected column-stats decode panic"),
                )
                .await;
                match failed {
                    Err(err) => err,
                    Ok(()) => unreachable!("the injected job panics"),
                }
            }
            other => crate::snapshot_format::SnapshotFormatError::DecodeJob(other),
        };
        column_stats_resolve::FetchOutcome::DecodeRefused(err)
    }

    /// Record a column-stats part load the memory budget refused for
    /// `(tenant, signal)` at `key` (issue #3244): increment
    /// [`Catalog::column_stats_budget_skips`] and log at debug. The object was
    /// not judged, so neither the decode-refusal counter nor its warn-once
    /// latch moves, and a later load with memory to spare decodes it.
    fn note_column_stats_budget_skip(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        key: &str,
        refusal: &ravel_memory::MemoryExhausted,
    ) {
        self.column_stats_budget_skips
            .fetch_add(1, Ordering::Relaxed);
        tracing::debug!(
            tenant = %tenant.to_hex(),
            signal = ?signal,
            key = %key,
            requested = refusal.requested,
            limit = refusal.limit,
            "column-statistics load refused by the memory budget; the part is left uncovered \
             and the query scans it"
        );
    }

    /// Route a failed column-stats decode for `(tenant, signal)` at `key`
    /// (issue #2402). A read CPU gate job that failed is no refusal of the
    /// object, so it never moves [`Catalog::column_stats_decode_refusals`] or
    /// spends the refusal latch, and the variants differ by whether a retry
    /// can succeed. A cancelled job, or a closed gate, never ran: the next
    /// query may decode the object, so each occurrence warns and nothing
    /// latches. A panicked job panics again on the same bytes, and nothing
    /// caches the failed load, so every eligible query would repeat it: it is
    /// counted in [`Catalog::column_stats_decode_panics`] every time and warns
    /// once per key on its own latch. Anything else is a refusal of the object
    /// itself ([`Catalog::note_column_stats_decode_refusal`], issue #1400).
    fn note_column_stats_decode_failure(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        key: &str,
        err: &crate::snapshot_format::SnapshotFormatError,
    ) {
        match err {
            crate::snapshot_format::SnapshotFormatError::DecodeJob(
                ravel_cpu_gate::CpuGateError::Panicked,
            ) => {
                self.column_stats_decode_panics
                    .fetch_add(1, Ordering::Relaxed);
                let first =
                    self.warned_decode_panics
                        .lock()
                        .insert((*tenant, signal, key.to_string()));
                if first {
                    tracing::warn!(
                        tenant = %tenant.to_hex(),
                        signal = ?signal,
                        key = %key,
                        "column-statistics decode job panicked on the read CPU gate. It will \
                         panic again on the same object, so this is logged once per object key. \
                         The query proceeds without column statistics and scans."
                    );
                }
            }
            crate::snapshot_format::SnapshotFormatError::DecodeJob(gate_err) => {
                tracing::warn!(
                    tenant = %tenant.to_hex(),
                    signal = ?signal,
                    key = %key,
                    error = %gate_err,
                    "column-statistics decode job on the read CPU gate failed. The query \
                     proceeds without column statistics and scans."
                );
            }
            other => self.note_column_stats_decode_refusal(tenant, signal, key, other),
        }
    }

    /// Record a decode refusal on the column-stats object HEAD references for
    /// `(tenant, signal)` at `key` (issue #1400): increment
    /// [`Catalog::column_stats_decode_refusals`] unconditionally, then emit ONE
    /// `tracing::warn!` the first time this exact `(tenant, signal, key)` is
    /// seen. The warn-once set is consulted under its own lock; the WARN itself
    /// is emitted after the lock is dropped, so a subscriber's unbounded work
    /// never runs while the lock is held.
    ///
    /// The counter moves on every refusal so a metric shows the condition
    /// persisting; the log fires once per key so a per-query failure does not
    /// flood the log. A re-fold that publishes a new object key is a new key
    /// and warns again; a tenant swept from the set by
    /// [`Catalog::evict_idle_tenants`] warns again on its return.
    fn note_column_stats_decode_refusal(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        key: &str,
        err: &crate::snapshot_format::SnapshotFormatError,
    ) {
        self.column_stats_decode_refusals
            .fetch_add(1, Ordering::Relaxed);
        let first = {
            let mut warned = self.warned_decode_failures.lock();
            warned.insert((*tenant, signal, key.to_string()))
        };
        if !first {
            return;
        }
        match err {
            crate::snapshot_format::SnapshotFormatError::ColumnStatsDecompressedTooLarge {
                declared,
                cap,
            } => {
                tracing::warn!(
                    tenant = %tenant.to_hex(),
                    signal = ?signal,
                    key = %key,
                    declared_uncompressed_bytes = *declared,
                    cap_uncompressed_bytes = *cap,
                    "HEAD references a column-statistics object the reader refused to decode: its \
                     header declares more uncompressed bytes than the decode ceiling. The query \
                     proceeds without column statistics and scans."
                );
            }
            other => {
                tracing::warn!(
                    tenant = %tenant.to_hex(),
                    signal = ?signal,
                    key = %key,
                    error = %other,
                    "HEAD references a column-statistics object the reader refused to decode. The \
                     query proceeds without column statistics and scans."
                );
            }
        }
    }

    /// Evict every per-tenant cache outer-map entry for tenants last touched
    /// before `now_ns - ttl_ns` (ADR-0069 decision 2, idle-tenant state
    /// eviction). Returns the number of tenants evicted.
    ///
    /// A tenant's last touch is stamped in [`Catalog::resolve_impl`] on the
    /// injected `now_ns`; both `now_ns` and `ttl_ns` here are caller-supplied
    /// (the server's idle-tenant sweep loop), so this reads no clock and is
    /// deterministic under test. For each idle tenant every per-tenant cache
    /// map is swept — the commit-record, compaction-record, decoded-HEAD,
    /// decoded-part, and decoded-postings caches — dropping that tenant's whole
    /// outer-map entry. Every one of those caches holds only immutable,
    /// content-addressed or TTL-revalidated state, so an evicted entry is
    /// re-derived on the tenant's next resolve by a re-read, never a wrong
    /// result (the caches are "already reconstructible by definition",
    /// ADR-0069). The byte cache is a process-wide S3-FIFO cache keyed by
    /// content hash, not partitioned per tenant, so it is not swept here; its
    /// own capacity bound reclaims it.
    ///
    /// Admission-controller state is not held by the catalog and is explicitly
    /// out of scope for eviction (ADR-0069 decision 2); nothing here touches it.
    pub fn evict_idle_tenants(&self, now_ns: i64, ttl_ns: i64) -> usize {
        // Collect the idle tenants under the activity lock, then drop the lock
        // before touching the cache locks: never hold two cache-related locks
        // at once, so this can never deadlock against a concurrent resolve.
        // The locks nested inside it are the two warn-once marks locks, taken
        // one at a time; their only other holders
        // (`note_column_stats_decode_refusal`, `note_column_stats_decode_failure`)
        // take no other lock, so activity-then-marks is the only order that
        // exists.
        let idle: Vec<TenantHash> = {
            let mut activity = self.tenant_activity.lock();
            let idle: Vec<TenantHash> = activity
                .iter()
                .filter(|&(_, &last)| now_ns.saturating_sub(last) > ttl_ns)
                .map(|(tenant, _)| *tenant)
                .collect();
            for tenant in &idle {
                activity.remove(tenant);
            }
            // Sweep the decode-refusal warn-once marks (issue #1400) while the
            // activity lock is still held, against the live map: a resolve
            // that stamps a tenant waits for this lock, so its mark can never
            // land between a snapshot and the sweep and be swept as stale.
            // Keyed by (tenant, signal, key); keep only triples whose tenant
            // is still stamped. That drops the idle tenants just removed AND
            // any tenant that never resolved: `load_column_stats` does not
            // stamp activity, so a caller that reaches it without a preceding
            // resolve would otherwise leave its marks with no sweep able to
            // select them. A swept tenant warns again on its next refusal.
            // Runs on every call, not only when `idle` is non-empty, for the
            // same reason.
            self.warned_decode_failures
                .lock()
                .retain(|(tenant, _, _)| activity.contains_key(tenant));
            self.warned_decode_panics
                .lock()
                .retain(|(tenant, _, _)| activity.contains_key(tenant));
            idle
        };
        for tenant in &idle {
            self.cache.evict_tenant(tenant);
            self.compaction_cache.evict_tenant(tenant);
            self.head_cache.evict_tenant(tenant);
            self.decoded.evict_tenant(tenant);
        }
        if let Some(cache) = self
            .column_stats_cache
            .as_ref()
            .filter(|_| !idle.is_empty())
        {
            cache.evict_tenants(&idle);
        }
        idle.len()
    }

    /// `pub(crate)`: lets `snapshot_resolve` share the decoded-postings
    /// cache.
    pub(crate) fn postings_cache(&self) -> &PostingsCache {
        self.decoded.postings()
    }

    /// The byte cache's counters handle (ADR-0046), or `None` when the byte
    /// cache is disabled ([`CatalogConfig::byte_cache_max_bytes`] `== 0`). The server threads this to `/metrics` so the catalog byte cache's
    /// hits/misses/bytes render alongside the fetcher cache's, and a
    /// `--disable-cache` process renders no catalog cache family at all, the
    /// same absence a disabled fetcher cache produces.
    pub fn byte_cache_metrics(&self) -> Option<Arc<ravel_cache::CacheMetrics>> {
        self.byte_cache.as_ref().map(|cache| match cache {
            ByteCache::Ram(ram) => ram.metrics(),
            // The RAM tier's counters, the ones ADR-0046's hit/miss/byte SLIs
            // read; the disk tier keeps its own separate counters.
            ByteCache::Tiered(tiered) => tiered.ram_metrics(),
        })
    }

    /// The byte cache's disk-tier counters handle (ADR-0046), or `None` when the
    /// byte cache is disabled or is RAM-only (no `--cache-dir`). The
    /// counterpart to [`Catalog::byte_cache_metrics`] above: the server threads
    /// this to `/metrics` so the catalog byte cache's disk tier renders under
    /// `cache="catalog",tier="disk"`. `None` for [`ByteCache::Ram`] (there is no
    /// disk tier) and `Some(`[`TieredCache::disk_metrics`]`)` for
    /// [`ByteCache::Tiered`].
    pub fn byte_cache_disk_metrics(&self) -> Option<Arc<ravel_cache::CacheMetrics>> {
        match self.byte_cache.as_ref()? {
            ByteCache::Ram(_) => None,
            ByteCache::Tiered(tiered) => Some(tiered.disk_metrics()),
        }
    }

    /// Live (not cumulative) resident entry count and payload bytes for the
    /// byte cache's RAM tier (ADR-0046, #1170, #2488), or `None` when the byte
    /// cache is disabled. The server threads this to `/metrics` so the catalog
    /// byte cache's residency renders under `cache="catalog"` alongside the
    /// fetcher cache's live residency gauges, the same `(len, total_bytes)`
    /// reading [`ravel_query::ReadCache`]'s RAM tier exposes for that cache.
    pub fn byte_cache_ram_residency(&self) -> Option<(usize, u64)> {
        self.byte_cache.as_ref().map(|cache| match cache {
            ByteCache::Ram(ram) => (ram.len(), ram.total_bytes()),
            ByteCache::Tiered(tiered) => (tiered.ram_len(), tiered.ram_total_bytes()),
        })
    }

    /// Live (not cumulative) resident entry count and payload bytes for the
    /// byte cache's disk tier, or `None` when the byte cache is disabled or
    /// RAM-only (no `--cache-dir`). The counterpart to
    /// [`Catalog::byte_cache_ram_residency`] above: `None` for
    /// [`ByteCache::Ram`] (there is no disk tier) and
    /// `Some((`[`TieredCache::disk_len`]`, `[`TieredCache::disk_total_bytes`]`))`
    /// for [`ByteCache::Tiered`].
    pub fn byte_cache_disk_residency(&self) -> Option<(usize, u64)> {
        match self.byte_cache.as_ref()? {
            ByteCache::Ram(_) => None,
            ByteCache::Tiered(tiered) => Some((tiered.disk_len(), tiered.disk_total_bytes())),
        }
    }

    /// Cumulative column-statistics cache evictions (issue #905): entries the
    /// byte budget ([`CatalogConfig::column_stats_cache_max_bytes`]) dropped to
    /// stay within its limit. The server threads this to `/metrics`. A climbing
    /// value means the cache is UNDERSIZED for the working set of tenants a
    /// process serves, which an operator reads apart from ABSENT statistics (a
    /// load returning `Ok(None)`, which touches no counter): both make a query
    /// scan, but the first is fixed by raising the budget and the second is not.
    /// `0` when the cache is disabled (no cache exists to evict from).
    pub fn column_stats_cache_evictions(&self) -> u64 {
        self.column_stats_cache
            .as_ref()
            .map_or(0, ColumnStatsCache::evictions)
    }

    /// Cumulative column-statistics cache refusals (issue #905): one part's
    /// entry larger than the whole byte budget, so no eviction could make room
    /// and the entry was served but not cached. Distinct from an eviction: it
    /// means the budget is below a SINGLE part's entry, not merely below the
    /// working set. `0` when the cache is disabled.
    pub fn column_stats_cache_refusals(&self) -> u64 {
        self.column_stats_cache
            .as_ref()
            .map_or(0, ColumnStatsCache::refusals)
    }

    /// Cumulative column-statistics DECODE refusals (issue #1400): objects HEAD
    /// referenced that the reader refused to decode (an oversized declared body,
    /// corruption, a crc or header failure). Counted on every occurrence, so a
    /// climbing value means a folded HEAD keeps pointing at an object the reader
    /// cannot open and the tenant is running with NO column statistics; the
    /// matching WARN (once per object key) names the tenant, signal, key, and
    /// for the oversized case the declared and cap bytes. Distinct from
    /// [`Catalog::column_stats_cache_refusals`], which counts a decodable object
    /// too large for the reuse cache's byte budget. Unlike a bare `Ok(None)`
    /// (no HEAD, no stats object), this never fires for legitimately absent
    /// statistics. Independent of the reuse cache, so it counts even when that
    /// cache is disabled. `ravel-server` exports it on `/metrics` as
    /// `ravel_catalog_column_stats_decode_refusals_total`.
    pub fn column_stats_decode_refusals(&self) -> u64 {
        self.column_stats_decode_refusals.load(Ordering::Relaxed)
    }

    /// Cumulative column-statistics part loads the process memory budget
    /// refused (issue #3244), one per refused part load. The part is left
    /// uncovered, or served from a cached entry that lacks a requested
    /// dictionary, and the query scans what the statistics would have
    /// answered. Not a decode refusal: never counted in
    /// [`Catalog::column_stats_decode_refusals`]. `ravel-server` exports it on
    /// `/metrics` as `ravel_catalog_column_stats_budget_skips_total`.
    pub fn column_stats_budget_skips(&self) -> u64 {
        self.column_stats_budget_skips.load(Ordering::Relaxed)
    }

    /// Cumulative column-statistics decode jobs that panicked on the read CPU
    /// gate (issue #2402). Counted on every occurrence, while the matching
    /// WARN fires once per object key: a panic repeats on the same bytes, so a
    /// climbing value means a folded HEAD keeps pointing at an object whose
    /// decode panics and the tenant runs with no column statistics for it.
    /// Not a refusal, so never counted in
    /// [`Catalog::column_stats_decode_refusals`]. A cancelled job is not
    /// counted here or anywhere. `ravel-server` exports it on `/metrics` as
    /// `ravel_catalog_column_stats_decode_panics_total`.
    pub fn column_stats_decode_panics(&self) -> u64 {
        self.column_stats_decode_panics.load(Ordering::Relaxed)
    }

    /// Bytes currently held by the column-statistics cache (issue #905), the
    /// sum of every live part entry's encoded segment bytes as held (cleared
    /// dictionaries cost nothing, issue #3244). Bounded by
    /// [`CatalogConfig::column_stats_cache_max_bytes`]. `0` when the cache is
    /// disabled, and when it is enabled but holds nothing.
    pub fn column_stats_cache_held_bytes(&self) -> u64 {
        self.column_stats_cache
            .as_ref()
            .map_or(0, ColumnStatsCache::held_bytes)
    }

    /// What the commit-record cache holds summed over every tenant (issue
    /// #3513): the charged bytes its eviction is bounded by, per tenant, at
    /// [`CatalogConfig::commit_cache_max_bytes_per_tenant`], and its entry
    /// count. Their ratio is the measured bytes per entry. `ravel-server`
    /// exports both on `/metrics` as `ravel_catalog_record_cache_held_bytes`
    /// and `ravel_catalog_record_cache_entries` with `cache="commit"`.
    pub fn commit_record_cache_totals(&self) -> RecordCacheTotals {
        self.cache.totals()
    }

    /// [`Catalog::commit_record_cache_totals`] for the L1 compaction-record
    /// cache, bounded per tenant at
    /// [`CatalogConfig::compaction_cache_max_bytes_per_tenant`]; exported with
    /// `cache="compaction"`.
    pub fn compaction_record_cache_totals(&self) -> RecordCacheTotals {
        self.compaction_cache.totals()
    }

    /// Hits, misses and evictions of the commit-record cache since the
    /// catalog was built, over every tenant (ADR-3513, process-wide budget
    /// amendment). `ravel-server` exports them as
    /// `ravel_catalog_record_cache_hits_total`,
    /// `ravel_catalog_record_cache_misses_total` and
    /// `ravel_catalog_record_cache_evictions_total` with `cache="commit"`.
    pub fn commit_record_cache_counters(&self) -> RecordCacheCounters {
        self.cache.counters()
    }

    /// [`Catalog::commit_record_cache_counters`] for the L1 compaction-record
    /// cache; exported with `cache="compaction"`.
    pub fn compaction_record_cache_counters(&self) -> RecordCacheCounters {
        self.compaction_cache.counters()
    }

    /// Admissions to the commit-record cache declined since the process
    /// started because this catalog's memory budget
    /// ([`Catalog::with_memory_budget`]) refused the bytes the entry would
    /// hold: an entry the resolve then used uncached, or a cached entry's
    /// derivation (ADR-3513, record-cache charge amendment). Neither fails the
    /// resolve. Exported as `ravel_catalog_record_cache_declined_total` with
    /// `cache="commit"`.
    pub fn commit_record_cache_declined(&self) -> u64 {
        self.cache.declined()
    }

    /// [`Catalog::commit_record_cache_declined`] for the L1 compaction-record
    /// cache; exported with `cache="compaction"`.
    pub fn compaction_record_cache_declined(&self) -> u64 {
        self.compaction_cache.declined()
    }

    /// Cumulative decompressed body bytes of the column-statistics objects
    /// [`Catalog::load_column_stats`] decoded (issue #3244): each object's
    /// declared `body_uncompressed_len`, not its wire size, counted once per
    /// decoded body. A part served from the column-statistics cache decodes
    /// nothing and adds nothing, and so does an object the reader refused to
    /// decode. Counted whether or not the cache then admits the entry. The
    /// fold's own read of the previous fold's objects is not counted.
    /// `ravel-server` exports it on `/metrics` as
    /// `ravel_catalog_column_stats_decoded_bytes_total`.
    pub fn column_stats_decoded_bytes(&self) -> u64 {
        self.column_stats_decoded_bytes.load(Ordering::Relaxed)
    }

    /// `pub(crate)`: exposed for `cache`'s own tests to inspect and seed the
    /// RAM byte cache directly (ADR-0046). Not used by `snapshot_resolve`, which
    /// only ever reaches the byte cache through
    /// [`Catalog::fetch_content_addressed`] -- hence `cfg(test)`, since no
    /// production code path needs this accessor. Panics if the byte cache is
    /// disabled; every caller builds a config with a non-zero byte-cache
    /// budget, so a `None` here is a test-setup bug, not a runtime state.
    ///
    /// RAM-only: it returns the [`ByteCache::Ram`] tier's `Cache`, the only
    /// variant [`Catalog::new`] builds. A test that attaches a disk tier holds
    /// the [`TieredCache`] it injected and asserts on that directly, so this
    /// panics rather than pretend a disk-backed cache is a bare `Cache`.
    #[cfg(test)]
    #[allow(clippy::expect_used)]
    pub(crate) fn byte_cache(&self) -> &Cache<std::convert::Infallible> {
        match self
            .byte_cache
            .as_ref()
            .expect("byte_cache() called on a catalog built with the byte cache disabled")
        {
            ByteCache::Ram(ram) => ram,
            ByteCache::Tiered(_) => {
                panic!("byte_cache() is RAM-only; a tiered byte cache is asserted on directly")
            }
        }
    }

    /// `#[cfg(test)]`: replace the byte cache with a disk-backed
    /// [`TieredCache`], for the acceptance test that proves a corrupt
    /// disk-served hit falls back through this crate's read funnel exactly as a
    /// corrupt store read does (ADR-0046 decision 4). Production attaches a disk
    /// tier through its own wiring (#97); this is the in-test equivalent, which
    /// is why the disk tier need not be reachable from the server yet for the
    /// funnel to already handle it correctly.
    #[cfg(test)]
    pub(crate) fn set_tiered_byte_cache_for_test(&mut self, tiered: TieredCache<Arc<StoreError>>) {
        self.byte_cache = Some(ByteCache::Tiered(tiered));
    }

    /// The per-part column-statistics ceiling (ADR-1413 decision 3): the
    /// fixed bound the fold degrades a part's statistics down to, and the
    /// same bound the v3 reader enforces
    /// ([`crate::snapshot_format::DEFAULT_MAX_COLUMN_STATS_BYTES`]). A test
    /// build may override it via [`Catalog::set_column_stats_part_ceiling_for_test`]
    /// to exercise the degrade loop at a few kilobytes.
    pub(crate) fn column_stats_part_ceiling(&self) -> u64 {
        if let Some(ceiling) = self.column_stats_part_ceiling_override {
            return ceiling;
        }
        crate::snapshot_format::DEFAULT_MAX_COLUMN_STATS_BYTES
    }

    /// Test-only seam: override the per-part column-statistics ceiling this
    /// catalog's fold enforces, so a test can force the degrade loop (or the
    /// no-dictionary-left refusal) at a size far below the real 256 MiB
    /// constant without a multi-hundred-megabyte fixture. `pub`, not
    /// `#[cfg(test)]`, because `ravel-cli`'s own `catalog fold` test needs it
    /// through a normal (non-dev) dependency edge, the same way `fold`
    /// threads `now_ns` as a plain parameter rather than reaching for
    /// `SystemTime::now()` internally: production code never calls this, and
    /// every real caller goes through [`Catalog::column_stats_part_ceiling`],
    /// which returns the real constant whenever no override is set (#1598).
    pub fn set_column_stats_part_ceiling_for_test(&mut self, ceiling: u64) {
        self.column_stats_part_ceiling_override = Some(ceiling);
    }

    /// Resolve a query-time snapshot (docs/catalog-and-mvcc.md "Snapshot
    /// resolution"):
    ///
    /// 1. List every commit prefix for (shard, ingest-hour bucket)
    ///    overlapping `[range.start_ns - max_ingest_lag, now_ns +
    ///    clock_skew_allowance]`, decode and cache the records, and filter
    ///    by event-time overlap with `range`.
    /// 2. For each `min_token`, reconstruct its exact commit key and GET it
    ///    directly (never by re-listing), including its segment even if its
    ///    event range does not overlap `range` (read-your-write). Missing
    ///    after one retry is [`CatalogError::UnsatisfiableToken`].
    ///
    /// `now_ns` is always caller-supplied: this crate never reads a clock.
    ///
    /// Wide windows are traversed by a single per-shard recursive prefix LIST
    /// rather than one LIST per (shard, ingest-hour) bucket (ADR-0056): the
    /// per-bucket loop's cost is `shard_count * hours` and grows with window
    /// width, while the prefix scan is `O(objects / page_size)` and does not.
    /// The prefix path carries a runtime request cap: a scan that would issue
    /// more than
    /// [`CatalogConfig::max_catalog_list_requests`](crate::CatalogConfig::max_catalog_list_requests)
    /// LISTs is refused with [`CatalogError::WindowTooWide`] (the request bound,
    /// enforced at runtime; ADR-0044 decision 3 as amended for
    /// ADR-0056). A wide-but-sparse window is served cheaply; only a scan whose
    /// actual object volume is unsustainable is refused. Callers should still
    /// keep `config.shard_count` bounded.
    pub async fn resolve(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
    ) -> Result<Snapshot, CatalogError> {
        self.resolve_with_accounting(
            tenant,
            signal,
            range,
            min_tokens,
            now_ns,
            &QueryAccounting::new(),
        )
        .await
    }

    /// Like [`Catalog::resolve`], but records every S3 request and cache
    /// access this resolve makes into `accounting` (ADR-0044).
    /// A separate method rather than an added `resolve` parameter: `resolve`
    /// is called from `ravel-query`, `ravel-sql`, and `services/ravel-server`
    /// (out of this task's scope), so its signature and every existing call
    /// site stay exactly as they were; only callers that want accounting
    /// need to switch to this entry point.
    pub async fn resolve_with_accounting(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        accounting: &QueryAccounting,
    ) -> Result<Snapshot, CatalogError> {
        self.resolve_impl(tenant, signal, range, min_tokens, now_ns, None, accounting)
            .await
            .map(|(snapshot, _origins, _generations)| snapshot)
    }

    /// Like [`Catalog::resolve`], but applies postings-based segment pruning
    /// when `name_filter` is `Some`: an
    /// equality `__name__` matcher value from the caller's query.
    ///
    /// Pruning only ever removes snapshot-sourced segments this snapshot's
    /// postings provably do not carry that name; listing- and
    /// `min_token`-sourced segments are never touched (they never pass
    /// through the postings-aware code path at all), and missing or corrupt
    /// postings silently degrade to the same behavior as [`Catalog::resolve`]
    /// (exact semantics by default: approximate
    /// or unavailable pruning data must never fail a query or drop a
    /// segment that a matcher could actually match).
    ///
    /// A separate method rather than a `resolve` parameter: this keeps
    /// `Catalog::resolve`'s existing signature and every call site
    /// (in-crate and external) unchanged, per this ticket's "keep the
    /// `Catalog` public API stable if possible" requirement.
    pub async fn resolve_pruned(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
    ) -> Result<Snapshot, CatalogError> {
        self.resolve_pruned_with_accounting(
            tenant,
            signal,
            range,
            min_tokens,
            now_ns,
            name_filter,
            &QueryAccounting::new(),
        )
        .await
    }

    /// Like [`Catalog::resolve_pruned`], but records every S3 request and
    /// cache access this resolve makes into `accounting` (ADR-0044). See [`Catalog::resolve_with_accounting`] for why this is a
    /// separate method rather than a `resolve_pruned` parameter.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_accounting(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<Snapshot, CatalogError> {
        self.resolve_impl(
            tenant,
            signal,
            range,
            min_tokens,
            now_ns,
            name_filter,
            accounting,
        )
        .await
        .map(|(snapshot, _origins, _generations)| snapshot)
    }

    /// Like [`Catalog::resolve_pruned_with_accounting`], but also returns the
    /// per-segment origin breakdown (ADR-0073 decision 1): sealed-below-
    /// watermark, recent (listed live above the watermark), or
    /// token-resolved. A separate method rather than an added
    /// `resolve_pruned_with_accounting` return value, for the same reason
    /// `resolve_pruned`/`resolve_with_accounting` exist as separate methods
    /// above: that method's signature and every existing call site
    /// (`ravel-sql`'s executor calls it directly) stay exactly as they were.
    /// The recent-hours admission seam (`ravel-query`'s `SegmentAdmission`)
    /// is the only consumer of the returned [`SegmentOrigins`] today.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_admission(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<(Snapshot, SegmentOrigins), CatalogError> {
        self.resolve_impl(
            tenant,
            signal,
            range,
            min_tokens,
            now_ns,
            name_filter,
            accounting,
        )
        .await
        .map(|(snapshot, origins, _generations)| (snapshot, origins))
    }

    /// [`Catalog::resolve_pruned_with_admission`], also returning where the
    /// resolve's wall time went ([`ResolveTimings`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_admission_timed(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<(Snapshot, SegmentOrigins, ResolveTimings), CatalogError> {
        let mut timings = ResolveTimings::default();
        let (snapshot, origins, ..) = self
            .resolve_traced(
                tenant,
                signal,
                range,
                min_tokens,
                now_ns,
                name_filter,
                accounting,
                Extra::Nothing,
                self.window_hour_bounds(range, now_ns),
                &mut timings,
            )
            .await?;
        Ok((snapshot, origins, timings))
    }

    /// Like [`Catalog::resolve_pruned_with_admission`], with the same
    /// parameters, but also returns the parts the sealed segments came from
    /// and each segment's place in them (ADR-3692 decision 1): what the
    /// tier-2 key-index router (`ravel_query::key_index_route`) reads. The
    /// snapshot and origins are what `resolve_pruned_with_admission` returns
    /// for the same call; the handles are built only on this entry and
    /// charged to the catalog's memory budget, so a refused charge fails the
    /// resolve with [`CatalogError::MemoryExhausted`].
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_parts(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<(Snapshot, SegmentOrigins, SnapshotParts), CatalogError> {
        self.resolve_pruned_with_parts_and_generations(
            tenant,
            signal,
            range,
            min_tokens,
            now_ns,
            name_filter,
            accounting,
        )
        .await
        .map(|(snapshot, origins, _generations, parts)| (snapshot, origins, parts))
    }

    /// [`Catalog::resolve_pruned_with_parts`], also returning where the
    /// resolve's wall time went ([`ResolveTimings`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_parts_timed(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<(Snapshot, SegmentOrigins, SnapshotParts, ResolveTimings), CatalogError> {
        let mut timings = ResolveTimings::default();
        let (snapshot, origins, _generations, parts) = self
            .resolve_with_charged_parts(
                tenant,
                signal,
                range,
                min_tokens,
                now_ns,
                name_filter,
                accounting,
                Extra::Parts,
                &mut timings,
            )
            .await?;
        Ok((snapshot, origins, parts, timings))
    }

    /// [`Catalog::resolve_pruned_with_parts`] and
    /// [`Catalog::resolve_pruned_with_generations`] in one resolve: the parts
    /// the key-index router reads and the generation history the ADR-0103
    /// pushdown gate reads both come from the same scan set.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_parts_and_generations(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<
        (
            Snapshot,
            SegmentOrigins,
            Vec<ShardGeneration>,
            SnapshotParts,
        ),
        CatalogError,
    > {
        self.resolve_with_charged_parts(
            tenant,
            signal,
            range,
            min_tokens,
            now_ns,
            name_filter,
            accounting,
            Extra::Parts,
            &mut ResolveTimings::default(),
        )
        .await
    }

    /// [`Catalog::resolve_pruned_with_parts_and_generations`], also returning
    /// where the resolve's wall time went ([`ResolveTimings`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_parts_and_generations_timed(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<
        (
            Snapshot,
            SegmentOrigins,
            Vec<ShardGeneration>,
            SnapshotParts,
            ResolveTimings,
        ),
        CatalogError,
    > {
        let mut timings = ResolveTimings::default();
        let (snapshot, origins, generations, parts) = self
            .resolve_with_charged_parts(
                tenant,
                signal,
                range,
                min_tokens,
                now_ns,
                name_filter,
                accounting,
                Extra::Parts,
                &mut timings,
            )
            .await?;
        Ok((snapshot, origins, generations, parts, timings))
    }

    /// [`Catalog::resolve_pruned_with_parts_and_generations_timed`], and for a
    /// metrics resolve also what a reader of stored rollups checks (ADR-0118
    /// decision (b) steps 4 and 6), on the returned parts:
    /// [`SnapshotParts::rollup_reference`] and
    /// [`SnapshotParts::rollup_hour_digest`]. Taken from the HEAD and parts the
    /// resolve reads anyway, so it issues the same requests; its bytes are
    /// charged with the parts. An entry of a malformed content hash that
    /// overlaps a whole hour of `range` fails this resolve even when
    /// `name_filter` prunes it.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_rollups(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<
        (
            Snapshot,
            SegmentOrigins,
            Vec<ShardGeneration>,
            SnapshotParts,
            ResolveTimings,
        ),
        CatalogError,
    > {
        let mut timings = ResolveTimings::default();
        let (snapshot, origins, generations, parts) = self
            .resolve_with_charged_parts(
                tenant,
                signal,
                range,
                min_tokens,
                now_ns,
                name_filter,
                accounting,
                Extra::PartsWithRollups,
                &mut timings,
            )
            .await?;
        Ok((snapshot, origins, generations, parts, timings))
    }

    /// The resolve behind the `*_with_parts*` entry points and
    /// [`Catalog::resolve_pruned_with_rollups`]: `extra` is one that collects
    /// the part handles, which are charged to the memory budget once the
    /// resolve returns.
    #[allow(clippy::too_many_arguments)]
    async fn resolve_with_charged_parts(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
        extra: Extra,
        timings: &mut ResolveTimings,
    ) -> Result<
        (
            Snapshot,
            SegmentOrigins,
            Vec<ShardGeneration>,
            SnapshotParts,
        ),
        CatalogError,
    > {
        let (snapshot, origins, generations, _head, parts) = self
            .resolve_traced(
                tenant,
                signal,
                range,
                min_tokens,
                now_ns,
                name_filter,
                accounting,
                extra,
                self.window_hour_bounds(range, now_ns),
                timings,
            )
            .await?;
        let parts = parts
            .unwrap_or_else(|| SnapshotParts::new(Vec::new(), vec![None; snapshot.segments.len()]));
        let charge = self.reserve_decoded(parts.heap_bytes(), u64::MAX)?;
        Ok((snapshot, origins, generations, parts.with_charge(charge)))
    }

    /// Like [`Catalog::resolve_pruned_with_admission`], but also returns the
    /// shard-generation history **this resolve itself** computed its scan set
    /// from (ADR-0052 section 4), for the ADR-0103 pushdown eligibility gate.
    ///
    /// The gate (`ravel_query::distrib::pushdown::is_pushdown_eligible`) asks
    /// whether every resolved segment's ingest hour sits inside one
    /// generation's stable interval. ADR-0103 decision 1(b) requires it to read
    /// the same history object the resolve used, never a second store read or a
    /// separately-cached copy: a generation appended between the two reads would
    /// otherwise be invisible to the gate while its segments are already
    /// visible in the resolved set, and the gate would call a
    /// generation-straddling query eligible. Returning the history the resolve
    /// already read makes that skew structurally impossible, and costs no
    /// additional request (`read_scan_generations` runs once per resolve
    /// regardless).
    ///
    /// When head validation performed its one-shot record re-read, the returned
    /// history is the *revalidated* one -- the same one the listing suffix
    /// scanned under, and never staler than the one that validated the head.
    ///
    /// A separate method rather than a changed
    /// `resolve_pruned_with_admission` signature, for the same reason each
    /// `resolve*` variant above is separate: every existing call site
    /// (`ravel-sql`'s executor, `ravel-query`'s admission seam) stays exactly
    /// as it was.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_generations(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<(Snapshot, SegmentOrigins, Vec<ShardGeneration>), CatalogError> {
        self.resolve_impl(
            tenant,
            signal,
            range,
            min_tokens,
            now_ns,
            name_filter,
            accounting,
        )
        .await
    }

    /// [`Catalog::resolve_pruned_with_generations`], also returning where the
    /// resolve's wall time went ([`ResolveTimings`]) and the identity of the
    /// HEAD the resolve read, the value [`SnapshotParts::head`] has for the
    /// same call, and `None` where that is `None`. The identity comes from the
    /// HEAD the resolve decoded, so unlike the entry points that return the
    /// parts this one charges the memory budget for nothing it returns, and
    /// issues the requests of a resolve that returns no identity.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_pruned_with_head_timed(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<
        (
            Snapshot,
            SegmentOrigins,
            Vec<ShardGeneration>,
            Option<HeadIdentity>,
            ResolveTimings,
        ),
        CatalogError,
    > {
        let mut timings = ResolveTimings::default();
        let (snapshot, origins, generations, head, _parts) = self
            .resolve_traced(
                tenant,
                signal,
                range,
                min_tokens,
                now_ns,
                name_filter,
                accounting,
                Extra::Head,
                self.window_hour_bounds(range, now_ns),
                &mut timings,
            )
            .await?;
        Ok((snapshot, origins, generations, head, timings))
    }

    /// Instruments the whole LIST/GET fan-out with the `catalog_resolve` span
    /// (ADR-0044 decision 5). The span lives here rather than on
    /// ravel-query's `resolve_unadmitted` wrapper so that every caller of
    /// `Catalog::resolve*` gets it, including ravel-sql's executor which calls
    /// `resolve_pruned_with_accounting` directly. Per-call `s3_requests`,
    /// `s3_bytes`, and `segments_pruned` are recorded from this resolve's own
    /// `accounting` delta once the fan-out returns, mirroring the
    /// record-after-call pattern in `services/ravel-server`'s request spans.
    /// Only ADR-0044 section 4 allowlist fields (`tenant_hash`) plus per-span
    /// count fields are recorded; never a query, object key, or shard number.
    #[allow(clippy::too_many_arguments)]
    async fn resolve_impl(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
    ) -> Result<(Snapshot, SegmentOrigins, Vec<ShardGeneration>), CatalogError> {
        self.resolve_traced(
            tenant,
            signal,
            range,
            min_tokens,
            now_ns,
            name_filter,
            accounting,
            Extra::Nothing,
            self.window_hour_bounds(range, now_ns),
            &mut ResolveTimings::default(),
        )
        .await
        .map(|(snapshot, origins, generations, ..)| (snapshot, origins, generations))
    }

    /// Every segment filed under an ingest-hour bucket in `[start_hour,
    /// end_hour]` (unix hours, inclusive), whatever its event time: the same
    /// fan-out as [`Catalog::resolve_with_accounting`] (folded snapshot below
    /// the watermark, listing above it, the same supersession and erasure
    /// handling), with the listing window given in ingest hours instead of
    /// derived from an event-time range, and no event-time filter. `end_hour`
    /// is clamped to the hour of `now_ns + clock_skew_allowance_ns`, the same
    /// upper edge a `resolve` window has.
    ///
    /// For callers that select data by when it was ingested rather than by
    /// when it happened (the server's startup cache warm-up, issue #4257): a
    /// tenant whose event times lie years before its ingest time has no
    /// segment in any event-time window anchored at its ingest hours.
    pub async fn resolve_ingest_hours(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        start_hour: u32,
        end_hour: u32,
        now_ns: i64,
        accounting: &QueryAccounting,
    ) -> Result<Snapshot, CatalogError> {
        let all_event_times = TimeRange {
            start_ns: i64::MIN,
            end_ns: i64::MAX,
        };
        let window = self
            .window_hour_bounds(all_event_times, now_ns)
            .map(|(_, max_hour)| (start_hour, end_hour.min(max_hour)))
            .filter(|(start, end)| start <= end);
        self.resolve_traced(
            tenant,
            signal,
            all_event_times,
            &[],
            now_ns,
            None,
            accounting,
            Extra::Nothing,
            window,
            &mut ResolveTimings::default(),
        )
        .await
        .map(|(snapshot, ..)| snapshot)
    }

    /// [`Self::resolve_impl`]'s span and fan-out over the ingest-hour
    /// `window` (`None`: list nothing); `extra` says what to collect beside the
    /// snapshot. `timings` receives this resolve's
    /// parts, `other` being what the fan-out's three timed parts leave of the
    /// whole call.
    #[allow(clippy::too_many_arguments)]
    async fn resolve_traced(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
        extra: Extra,
        window: Option<(u32, u32)>,
        timings: &mut ResolveTimings,
    ) -> Result<Resolved, CatalogError> {
        let started_ns = self.monotonic_clock.now_nanos();
        // Idle-tenant eviction last-touch (ADR-0069 decision 2):
        // stamp this tenant's activity with the caller's injected `now_ns`
        // before the fan-out. Every resolve entry point funnels through here,
        // and the fan-out below is what populates the per-tenant caches the
        // sweep evicts, so stamping first keeps a tenant's last-touch coherent
        // with the cache entries it is about to fill.
        self.tenant_activity.lock().insert(*tenant, now_ns);
        let span = tracing::debug_span!(
            "catalog_resolve",
            tenant_hash = %tenant.to_hex(),
            s3_requests = tracing::field::Empty,
            s3_bytes = tracing::field::Empty,
            segments_pruned = tracing::field::Empty,
        );
        let before = accounting.snapshot();
        let mut parts = ResolveTimings::default();
        let result = self
            .resolve_fanout(
                tenant,
                signal,
                range,
                min_tokens,
                name_filter,
                accounting,
                extra,
                window,
                &mut parts,
            )
            .instrument(span.clone())
            .in_get_phase(GetPhase::Resolve)
            .await;
        // The counts this resolve alone added: its LIST/GET fan-out increments
        // `accounting`, so the after-minus-before delta is this call's own S3
        // cost, not the whole query's (a query fetches segments afterwards on
        // the same handle). `segments_pruned` is read straight off the returned
        // snapshot.
        let after = accounting.snapshot();
        span.record(
            "s3_requests",
            after
                .total_s3_requests()
                .saturating_sub(before.total_s3_requests()),
        );
        span.record(
            "s3_bytes",
            after
                .total_s3_bytes()
                .saturating_sub(before.total_s3_bytes()),
        );
        if let Ok((snapshot, ..)) = &result {
            span.record("segments_pruned", snapshot.segments_pruned);
        }
        let whole = between(started_ns, self.monotonic_clock.now_nanos());
        parts.other = whole.saturating_sub(parts.total());
        *timings = parts;
        result
    }

    #[allow(clippy::too_many_arguments)]
    // issue #730: cut the resolve's LIST round trips above the snapshot
    // watermark from three to one (overlap the erasure LIST, one bounded
    // LIST per shard instead of one per (shard, hour)).
    async fn resolve_fanout(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        range: TimeRange,
        min_tokens: &[CommitToken],
        name_filter: Option<&str>,
        accounting: &QueryAccounting,
        extra: Extra,
        window: Option<(u32, u32)>,
        timings: &mut ResolveTimings,
    ) -> Result<Resolved, CatalogError> {
        let generations_started = self.monotonic_clock.now_nanos();
        // Durable shard_count enforcement on the read path (ADR-0050 section 5): fail before the `0..shard_count` listing loop below if this
        // catalog's configured shard_count disagrees with the (tenant, signal)'s
        // provisioning record, so a lower value never silently drops the shards
        // it omits. A no-op unless enforcement was opted into.
        self.enforce_provisioning_once(tenant, signal, accounting)
            .await?;

        // The generation history for the per-hour scan rule (ADR-0052 section
        // 4), read fresh (see `read_scan_generations`). A corrupt or misfiled
        // record fails the resolve here as a hard `CatalogError`, exactly as
        // `enforce_provisioning_once` above fails on a scalar mismatch: a
        // malformed generation history must never be read as "assume
        // generation 0" and silently under-scan.
        //
        // The original pre-execution refusal (a window whose
        // per-(shard, hour) estimate exceeded `max_catalog_list_requests` was
        // refused here, before any store read) is superseded by the
        // prefix-path routing below (ADR-0056, "INTERACTION 1"): an
        // hour-counting estimate would refuse a wide-but-sparse window whose
        // real cost the prefix scan proves is tiny, the wrong direction to
        // fail closed in. Admission now happens where cost is actually
        // knowable -- routed to the prefix path when the per-bucket estimate
        // would be expensive, and capped at runtime by real LIST count if the
        // prefix scan itself turns out to be too large.
        //
        // Mutable, and returned to the caller at the end of this function: the
        // head-revalidation path below can replace it with a fresher read, and
        // ADR-0103's pushdown eligibility gate must see the very history this
        // resolve computed its scan set from, not a later independent read (a
        // generation appended between the two reads would be invisible to the
        // gate while already visible in the resolved segments).
        let mut generations = self
            .read_scan_generations(tenant, signal, accounting)
            .await?;
        timings.generations = between(generations_started, self.monotonic_clock.now_nanos());
        // Where the records part starts: when the last LIST of the wave
        // returned. Unset until a LIST has run.
        let mut records_from: Option<u64> = None;

        let mut segments: HashMap<String, SegmentRef> = HashMap::new();
        let mut segments_pruned = 0u64;
        // Per-segment origin (ADR-0073 decision 1), keyed the same as
        // `segments` (`data_object_key`). Tagged at each insertion point
        // below, gated the same way `segments.entry(..).or_insert(..)` is:
        // only a genuinely new key gets an origin, so a key already present
        // from an earlier, higher-precedence source (sealed over recent,
        // either over token-resolved) keeps its original tag.
        let mut origin_by_key: HashMap<String, SegmentOrigin> = HashMap::new();
        // Only for [`Extra::parts`]: the window's part handles, and each sealed
        // key's (part, ordinal), recorded by the same insertion gate.
        let mut part_handles = Vec::new();
        let mut count_indexes = CountIndexCarriage::default();
        let mut head_identity = None;
        let mut part_origin_by_key: Option<HashMap<String, SegmentPartOrigin>> =
            extra.parts().then(HashMap::new);
        // ADR-0118 decision (a): rollups hold metrics only.
        let mut rollups = (extra == Extra::PartsWithRollups && signal == Signal::Metrics)
            .then(|| RollupCoverage::new(range));

        // The pending-erasure LIST (ADR-0064 decision 2) is started before the
        // listing fan-out and joined with it, so its round trip overlaps the
        // bucket LISTs instead of following them. It still completes before the
        // Snapshot is built below (the join awaits it), so the visibility bound
        // is unchanged: a `.dreq` durable before this resolve began -- hence
        // before this LIST is even issued -- is always observed. `None` here
        // means no window was listed (no fan-out to overlap), so the LIST runs
        // standalone after the token loop, exactly as before.
        let mut pending_erasure: Option<ErasureState> = None;
        // Every bucket the window listing saw a key of, and whether one of
        // them was its tombstone: the present-token step reads no tombstone
        // key for these.
        let mut tombstoned_buckets = TombstonedBuckets::new();

        if let Some((window_start_hour, window_end_hour)) = window {
            // A snapshot at watermark W serves every window hour <= W
            // straight from its parts; only the suffix above W is listed.
            // No usable snapshot,
            // or a watermark below the window's start, falls back to
            // listing the whole window, unchanged from Phase 1.
            //
            // `name_filter.is_some()` gates the postings GET:
            // the postings object is only ever consulted for an equality
            // `__name__` filter, so a query without one never fetches or
            // decodes it.
            let (window, head, revalidated_generations) = self
                .resolve_snapshot_window(
                    tenant,
                    signal,
                    name_filter.is_some(),
                    // Range-scoped part fetch (ADR-0063): only parts whose hour
                    // range intersects this query window are fetched.
                    window_start_hour,
                    window_end_hour,
                    &generations,
                    accounting,
                    &mut timings.list_wave,
                )
                .await?;
            if extra != Extra::Nothing {
                head_identity = head.map(|head| head.identity()).transpose()?;
            }
            // When head validation performed a one-shot record
            // re-read, its fresher generation history (never staler than the
            // one that validated the head) must drive the Phase 1 scan-set
            // computation below too. Otherwise the listing suffix would scan
            // the stale, narrower range the re-read exists to correct, silently
            // omitting data that landed in a wider generation's shards.
            if let Some(revalidated) = revalidated_generations {
                generations = revalidated;
            }
            let listing_start_hour = match &window {
                Some(window) if window.watermark_hour >= window_start_hour => {
                    let snapshot_end_hour = window_end_hour.min(window.watermark_hour);
                    window.extract_into(
                        tenant,
                        signal,
                        window_start_hour,
                        snapshot_end_hour,
                        &range,
                        name_filter,
                        &mut segments_pruned,
                        &mut segments,
                        part_origin_by_key.as_mut(),
                    )?;
                    if extra.parts() {
                        part_handles = window.part_handles();
                        // ADR-5255 decision 1: count indexes serve logs only.
                        if signal == Signal::Logs {
                            count_indexes = window
                                .count_index_carriage(window_start_hour, snapshot_end_hour)?;
                        }
                    }
                    if let Some(rollups) = rollups.as_mut() {
                        window.collect_rollup_coverage(
                            window_start_hour,
                            snapshot_end_hour,
                            rollups,
                        )?;
                    }
                    // `segments` is empty before this call (the first
                    // population in this branch), so every key it holds
                    // afterwards came from `extract_into`: sealed-below-
                    // watermark, postings-pruned (ADR-0073 decision 1).
                    for key in segments.keys() {
                        origin_by_key.insert(key.clone(), SegmentOrigin::SealedBelowWatermark);
                    }
                    window.watermark_hour.saturating_add(1)
                }
                _ => window_start_hour,
            };
            // Traversal choice (ADR-0056), on the listing suffix actually to be
            // scanned (`[listing_start_hour, window_end_hour]`, after any folded
            // snapshot watermark shortened the low end). The per-bucket loop
            // issues one LIST per (shard, hour) bucket -- one per empty bucket
            // included -- so its cost is `shard_count * listing_hours`; the
            // prefix scan issues `O(objects / page_size)` LISTs regardless of
            // width. Switch to the prefix scan once the suffix is wide enough
            // (config crossover), or once the per-bucket loop would exceed the
            // request ceiling. The latter replaces the pre-execution
            // refusal: instead of refusing an over-wide window, route it to the
            // non-amplifying prefix path (runtime-capped inside
            // `list_window_by_prefix`), so a wide-but-sparse window is served
            // rather than refused (ADR-0056 INTERACTION 1). The per-bucket
            // loop is chosen only when the suffix is within the ceiling, so it
            // can never exceed it.
            //
            // The per-bucket estimate must use the same generation-aware shard
            // bound the prefix path will actually scan (ADR-0052 section 4), not the static `self.config.shard_count`: on a
            // shard-count DECREASE the retiring larger generation's higher
            // shard indices stay in scope for `DEFAULT_SCAN_SLACK_HOURS` past
            // the successor's activation, and both this crossover/ceiling
            // decision and `list_window_by_prefix`'s shard loop must agree on
            // that wider bound so the decision stays consistent with what is
            // scanned.
            let suffix_scan_shards = crate::provisioning::scan_shards_over_range(
                signal,
                &generations,
                listing_start_hour,
                window_end_hour,
                crate::provisioning::DEFAULT_SCAN_SLACK_HOURS,
            );
            let listing_suffix_buckets = u64::from(suffix_scan_shards).saturating_mul(
                u64::from(window_end_hour.saturating_sub(listing_start_hour)).saturating_add(1),
            );
            let use_prefix = listing_start_hour <= window_end_hour
                && (listing_suffix_buckets >= self.config.prefix_list_crossover_requests
                    || listing_suffix_buckets > self.config.max_catalog_list_requests);

            // Overlap the pending-erasure LIST with the listing fan-out
            // (deliverable 1): start it here and `join` it with whichever
            // traversal path runs, so the two round trips share one wave
            // instead of the erasure LIST following the buckets. The joined
            // future is awaited before the Snapshot is built, so ADR-0064's
            // visibility bound is unchanged.
            let erasure_fut = async {
                let state = self.list_erasure_state(tenant, signal, accounting).await;
                (state, self.monotonic_clock.now_nanos())
            };
            let wave_started = self.monotonic_clock.now_nanos();
            if listing_start_hour > window_end_hour {
                // Empty listing suffix: a folded snapshot's watermark covers
                // the whole window, so there is nothing above it to list. The
                // former per-(shard, hour) loop's `for hour in start..=end`
                // range was empty here and issued no LIST; issue none either,
                // so a fully-folded resolve stays entirely GET-based. Only the
                // erasure LIST runs.
                let (erasure, erasure_done) = erasure_fut.await;
                pending_erasure = Some(erasure?);
                timings.list_wave += between(wave_started, erasure_done);
                records_from = Some(erasure_done);
            } else {
                let listed = if use_prefix {
                    let (listed, (erasure, erasure_done)) = tokio::join!(
                        self.list_window_by_prefix(
                            tenant,
                            signal,
                            listing_start_hour,
                            window_end_hour,
                            range,
                            &generations,
                            accounting,
                        ),
                        erasure_fut,
                    );
                    pending_erasure = Some(erasure?);
                    (listed?, erasure_done)
                } else {
                    let (listed, (erasure, erasure_done)) = tokio::join!(
                        self.list_window_bounded(
                            tenant,
                            signal,
                            listing_start_hour,
                            window_end_hour,
                            range,
                            &generations,
                            accounting,
                        ),
                        erasure_fut,
                    );
                    pending_erasure = Some(erasure?);
                    (listed?, erasure_done)
                };
                let ((listed, listed_buckets, lists_done), erasure_done) = listed;
                // The wave ends with its last LIST. Record processing that ran
                // while the `del/` LIST was still out is inside the wave; the
                // records part is what follows it.
                let wave_done = lists_done.max(erasure_done);
                timings.list_wave += between(wave_started, wave_done);
                records_from = Some(wave_done);
                tombstoned_buckets = listed_buckets;
                for (key, segment_ref) in listed {
                    if !segments.contains_key(&key) {
                        origin_by_key.insert(key.clone(), SegmentOrigin::Recent);
                    }
                    segments.entry(key).or_insert(segment_ref);
                }
            }
        }

        // One LIST of `t/<th>/<sig>/del/` per resolve (ADR-0064 decision 2):
        // attach every pending erasure predicate to the snapshot. Runs
        // unconditionally, independent of the segment fan-out and of whether
        // any rewrite pass has physically run yet, so the visibility bound
        // holds -- a `.dreq` durable before this resolve is always seen by it.
        // Empty (the common case) costs exactly one LIST and nothing more. When
        // a window was listed above, this LIST already ran concurrently with
        // the bucket fan-out and is reused here; otherwise it runs now, before
        // the token step, which reads whether any erasure is pending.
        let ErasureState {
            pending: pending_erasure,
            any_completed: erasure_completed,
        } = match pending_erasure {
            Some(state) => state,
            None => {
                let started = self.monotonic_clock.now_nanos();
                let state = self.list_erasure_state(tenant, signal, accounting).await?;
                let done = self.monotonic_clock.now_nanos();
                timings.list_wave += between(started, done);
                records_from = Some(done);
                state
            }
        };

        // Record-absent tokens run first: their fallback adds a replacement's
        // parts unless the set already serves the token's rows, and a present
        // token is left out once the set holds such a part, so the answer does
        // not depend on the order of the tokens (docs/catalog-and-mvcc.md step
        // 5).
        let erasure_pending = !pending_erasure.is_empty();
        let mut present_tokens: Vec<(&CommitToken, SegmentRef)> = Vec::new();
        for token in min_tokens {
            let resolved = match self
                .probe_min_token(tenant, signal, token, &segments, accounting)
                .await
            {
                Ok(Some(segment_ref)) => {
                    present_tokens.push((token, segment_ref));
                    Ok(())
                }
                Ok(None) => {
                    self.resolve_min_token_fallback(
                        tenant,
                        signal,
                        token,
                        &mut segments,
                        &mut origin_by_key,
                        accounting,
                    )
                    .await
                }
                Err(err) => Err(err),
            };
            if let Err(err) = resolved {
                if ravel_invariant::EVALUATES
                    && matches!(err, CatalogError::UnsatisfiableToken { .. })
                {
                    self.assert_token_resolves_across_reshards(tenant, signal, token)
                        .await;
                }
                return Err(err);
            }
            if ravel_invariant::EVALUATES
                && token.shard
                    >= crate::provisioning::active_shard_count(
                        &generations,
                        token.ingest_hour_bucket,
                    )
            {
                ravel_invariant::inv_reachable!(
                    "resharding: a token resolved at a shard index above the active count",
                    token_answer_details(tenant, signal, token, "resolved")
                );
            }
        }
        for (token, segment_ref) in present_tokens {
            self.include_token_l0(
                tenant,
                signal,
                token,
                segment_ref,
                &mut segments,
                &mut origin_by_key,
                &mut tombstoned_buckets,
                erasure_pending,
                erasure_completed,
                accounting,
            )
            .await?;
        }

        let mut segments: Vec<SegmentRef> = segments.into_values().collect();
        // Deterministic total order: the cross-segment dedup provenance order
        // named in docs/catalog-and-mvcc.md (created_unix_ns, writer_epoch,
        // writer_seq), with shard then writer_id as final tiebreaks. writer_id
        // makes the key total over distinct segments: two same-shard segments
        // from different writers can tie on (created_unix_ns, writer_epoch,
        // writer_seq) (seq is monotonic only per (writer_id, epoch, shard),
        // ADR-0010 §3), and without an identity tiebreak the stable sort would
        // otherwise leave them in randomized HashMap iteration order.
        //
        // Mixed L0/L1 levels stay a deterministic total order
        // (docs/catalog-and-mvcc.md "Snapshot resolution"): an L1 part has
        // writer_epoch/seq == 0 and writer_id == nil, so it slots into the
        // same chain by its record's created_unix_ns and gets its
        // input_set_hash then part_index as the final tiebreaks (a level tag
        // separates the two tiebreak families). L0 ordering is unchanged: the
        // appended L1-only key components are constant across L0 refs.
        segments.sort_by_key(segment_sort_key);
        let sorted_at = self.monotonic_clock.now_nanos();
        timings.records += between(records_from.unwrap_or(sorted_at), sorted_at);
        // Every key in `segments` was tagged by the exact same insertion
        // gate that put it there (extract_into's first-population window,
        // or the `!segments.contains_key` checks above), so the lookup
        // below always hits; `SealedBelowWatermark` is the fail-closed
        // default (counted, not exempted) if that invariant is ever wrong.
        let mut origins = SegmentOrigins::default();
        for segment in &segments {
            let origin = origin_by_key
                .remove(&segment.data_object_key)
                .unwrap_or(SegmentOrigin::SealedBelowWatermark);
            origins.push(origin);
        }
        let parts = part_origin_by_key.map(|mut by_key| {
            let origin: Vec<Option<SegmentPartOrigin>> = segments
                .iter()
                .zip(&origins.origins)
                .map(|(segment, origin)| match origin {
                    SegmentOrigin::SealedBelowWatermark => by_key.remove(&segment.data_object_key),
                    SegmentOrigin::Recent | SegmentOrigin::TokenResolved => None,
                })
                .collect();
            if let Some(rollups) = rollups.as_mut() {
                let in_no_part = segments.iter().zip(&origin).filter(|(_, o)| o.is_none());
                rollups.remove_listed(in_no_part.map(|(segment, _)| segment));
            }
            SnapshotParts::new(part_handles, origin)
                .with_count_indexes(count_indexes)
                .with_head(head_identity)
                .with_rollups(rollups)
        });
        Ok((
            Snapshot {
                segments,
                segments_pruned,
                pending_erasure,
            },
            origins,
            generations,
            head_identity,
            parts,
        ))
    }

    /// Upper bound on the store requests a `resolve`/`resolve_pruned` call
    /// for this `(range, now_ns)` window will issue before it has listed
    /// anything, computed without running any part of resolve itself
    /// (ADR-0044 decision 3, "catalog term": computed before
    /// `Catalog::resolve` runs, from `shard_count` and the number of hour
    /// buckets the padded window spans -- both inputs the planner already
    /// holds).
    ///
    /// Two parts:
    ///
    /// - LIST requests: one per `(shard, hour)` pair, i.e. what
    ///   `resolve_impl` issues with no snapshot watermark to shorten the
    ///   listed suffix (a watermark can only narrow the listed range, never
    ///   widen it, so this bound holds whether or not folding has run).
    /// - `SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND`: the snapshot-window path
    ///   (`Catalog::resolve_snapshot_window`) that `resolve_impl` tries first, whenever the window is
    ///   non-empty, before any LIST runs. This is not derivable from
    ///   `shard_count`/hour buckets and is folded in as a documented
    ///   constant instead -- see that constant's doc comment for the open
    ///   gap this leaves (ADR-0044 decision 3 does not account for it).
    ///
    /// The record GETs `resolve` also issues for whatever those LISTs turn up
    /// are not included here: which records exist, and how many, is only
    /// knowable after a LIST actually runs, so they cannot be bounded before
    /// resolve starts.
    ///
    /// This number is a true upper envelope of what `resolve` actually issues
    /// on either traversal path (ADR-0044 decision 3, amended for ADR-0056):
    ///
    /// - The per-bucket loop issues exactly this many LISTs (one per bucket,
    ///   under the sparse-bucket assumption of at most `page_size` objects per
    ///   `(shard, hour)` -- the same assumption that lets this formula count
    ///   one LIST per bucket and ignore intra-bucket pagination).
    /// - The prefix scan (ADR-0056) issues `O(objects / page_size)` LISTs,
    ///   strictly fewer than the per-bucket loop's `shard_count * hours` base
    ///   for any window it is chosen for, so this bound still holds over it.
    /// - `resolve` also issues one unconditional `del/` LIST every call
    ///   (ADR-0064 decision 2), regardless of window emptiness. On the
    ///   non-empty-window branch this is not separately counted here -- it
    ///   rides inside [`SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND`]'s existing
    ///   slack, which still exceeds real usage with it included, so the
    ///   envelope holds without a dedicated term (though with less margin
    ///   than before; a future addition to that path should re-check this).
    ///   On the empty-window branch there is no other slack to absorb it, so
    ///   it is counted explicitly via [`PENDING_ERASURE_LIST_UPPER_BOUND`] --
    ///   without it this branch under-counted (`0` estimated against `1`
    ///   actual), which is the one case where this used to not be a true
    ///   upper envelope.
    ///
    /// It is reported for cost accounting (ADR-0044 decision 3, threaded
    /// through `ravel-query`/`ravel-sql`) and is no longer itself the
    /// admission gate for wide windows: rather than refuse a window whose
    /// per-bucket cost would exceed
    /// [`CatalogConfig::max_catalog_list_requests`](crate::CatalogConfig::max_catalog_list_requests),
    /// `resolve` routes it to the non-amplifying prefix path and caps that
    /// path's LIST count at the same ceiling at runtime (the request
    /// bound preserved). It remains an upper envelope and never a
    /// prediction; a folded tenant's real LIST count is far lower.
    pub fn estimated_catalog_requests(&self, range: TimeRange, now_ns: i64) -> u64 {
        match self.window_hour_bounds(range, now_ns) {
            Some((start_hour, end_hour)) => {
                // One LIST per (shard, hour) pair, but the per-hour shard
                // fan-out is now `scan_count(h)`, not a constant (ADR-0052
                // section 4), so this sums `scan_count(h)` over the window's
                // hours instead of multiplying a single count.
                //
                // This is a pure, I/O-free planner input (ADR-0044 decision 3:
                // computed before resolve runs, from inputs the planner already
                // holds), so it cannot read the provisioning record `resolve`
                // reads fresh. It sums over the process's configured baseline
                // (the single implicit generation 0 at `shard_count`), which
                // equals the pre-ADR-0052 `shard_count * hours`. After a
                // reshard-increase the true per-hour fan-out `resolve` computes
                // can exceed this; the value stays an advisory estimate, not a
                // hard bound (the real fan-out is bounded by resolve's own
                // generation-aware loop, which reads the record).
                let generations = [implicit_generation_zero(self.config.shard_count)];
                let mut list_requests: u64 = 0;
                for hour in start_hour..=end_hour {
                    let scan = crate::provisioning::scan_count(
                        &generations,
                        hour,
                        crate::provisioning::DEFAULT_SCAN_SLACK_HOURS,
                    );
                    list_requests = list_requests.saturating_add(u64::from(scan));
                }
                list_requests.saturating_add(SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND)
            }
            None => PENDING_ERASURE_LIST_UPPER_BOUND,
        }
    }

    /// The newest-ingest-hour probe widths [`Catalog::latest_ingest_hour`]
    /// tries per shard, newest-window-first, each one doubling the last
    /// (issue #1233). The widest entry is [`LATEST_HOUR_MAX_LOOKBACK_HOURS`];
    /// once it also misses, the tenant/signal is reported as having no
    /// ingest within the lookback cap rather than paging through its entire
    /// history.
    const LATEST_HOUR_PROBE_WINDOWS_HOURS: [u32; 7] = [24, 48, 96, 192, 384, 768, 1536];

    /// The widest window [`Catalog::latest_ingest_hour`] will probe: 64 days,
    /// the last entry of `LATEST_HOUR_PROBE_WINDOWS_HOURS`. A tenant whose
    /// latest ingest for a signal is older than this returns `Ok(None)`.
    pub const LATEST_HOUR_MAX_LOOKBACK_HOURS: u32 = 24 * 64;

    /// The newest ingest-hour bucket holding any commit-record-shaped part
    /// (a raw commit record, a compaction record, a rewrite record, or a
    /// tombstone -- any of the four [`BucketEntry`] shapes anchors the hour,
    /// not only a raw ingest) for this tenant and signal, across every
    /// shard, or `None` if it has none within
    /// [`Catalog::LATEST_HOUR_MAX_LOOKBACK_HOURS`] (issue #1233: startup cache
    /// warmup needs this to warm a tenant whose last ingest is older than its
    /// lookback window, rather than always resolving `[now - lookback,
    /// now]`). The returned `bool` is `true` when the winning hour's page(s)
    /// carried at least one non-tombstone entry (a commit, compaction, or
    /// rewrite record): a caller resolving the warm window around a
    /// tombstone-only anchor hour should expect an empty snapshot, since
    /// [`Catalog::process_bucket`] drops a bucket outright the moment it
    /// observes a tombstone, and that emptiness is not evidence of a failed
    /// fetch.
    ///
    /// Probes each shard with a bounded, floored `list_after` starting at
    /// `now - w` for each width `w` in
    /// [`Catalog::LATEST_HOUR_PROBE_WINDOWS_HOURS`], newest first, stopping at
    /// the first width whose probe returns any object: a narrower width
    /// already came back empty, so nothing in this shard falls between it and
    /// the current floor, and the returned page(s) already carry the shard's
    /// true maximum (commit keys sort chronologically by ingest hour, so the
    /// last page of a hit drains to the newest key). This bounds the shard to
    /// at most seven probes -- one for a tenant that ingested in the last
    /// 24h -- each probe draining its pages under
    /// [`CatalogConfig::max_catalog_list_requests`](crate::CatalogConfig::max_catalog_list_requests),
    /// refusing with [`CatalogError::WindowTooWide`] rather than paging a
    /// shard's dense window unboundedly; it never lists the tenant's full
    /// history. The shard set scanned is
    /// [`crate::provisioning::scan_shards_over_range`] over
    /// `[now - LATEST_HOUR_MAX_LOOKBACK_HOURS, now]`, the same mandated
    /// over-a-range derivation every other read path uses (ADR-0052 section
    /// 4, ADR-1101 decision 2): a signal with fixed read shards is probed on
    /// those shards even under a small configured `shard_count`, and a
    /// shard-count decrease keeps a retiring generation's higher indices in
    /// scope for `DEFAULT_SCAN_SLACK_HOURS`. Shards are fanned out
    /// concurrently, `CatalogConfig::resolve_get_concurrency` at a time, the
    /// same bound every other listing fan-out in this file uses.
    ///
    /// This cannot use `list_delimited`: that call has no `start_after` and
    /// no pagination, so it cannot be floored without listing a shard's
    /// entire commit-record prefix on every call, which is the exact
    /// unbounded cost this method exists to avoid. `list_after` is the
    /// in-scope primitive that supports a floor, at the cost of counting
    /// object keys rather than one common prefix per ingest hour; a sparse
    /// shard still resolves in one page per probe.
    ///
    /// An hour text past `now_ns + clock_skew_allowance_ns` is ignored, the
    /// same guard [`Catalog::window_hour_bounds`] applies to a listing
    /// window's upper edge: a clock-skewed or corrupt future-dated bucket
    /// must never masquerade as "most recent". The anchor comes from each
    /// key's ingest-hour bucket alone; no event time is read. A part filed
    /// in an hour ahead of the wall clock can still be the anchor when that
    /// hour is no later than the hour of `now_ns + clock_skew_allowance_ns`
    /// (`max_hour` below), and never when it is later.
    ///
    /// Past the lookback cap this returns `Ok(None)` silently (a `debug!` at
    /// most, carrying the cap): a tenant that simply does not use a signal is
    /// not a warning-worthy event in a library that cannot know the caller's
    /// intent. The caller (`services/ravel-server/src/cache_warm.rs`'s
    /// `log_warm_result`) alone decides the log level a caller should see for
    /// that outcome.
    pub async fn latest_ingest_hour(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        now_ns: i64,
        accounting: &QueryAccounting,
    ) -> Result<Option<(u32, bool)>, CatalogError> {
        self.latest_ingest_hour_unphased(tenant, signal, now_ns, accounting)
            .in_get_phase(GetPhase::Resolve)
            .await
    }

    async fn latest_ingest_hour_unphased(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        now_ns: i64,
        accounting: &QueryAccounting,
    ) -> Result<Option<(u32, bool)>, CatalogError> {
        let max_hour_ns = now_ns.saturating_add(self.config.clock_skew_allowance_ns);
        if max_hour_ns < 0 {
            return Ok(None);
        }
        let max_hour = u32::try_from(max_hour_ns.div_euclid(NS_PER_HOUR)).unwrap_or(u32::MAX);
        let earliest_hour = max_hour.saturating_sub(Self::LATEST_HOUR_MAX_LOOKBACK_HOURS);

        let generations = self
            .read_scan_generations(tenant, signal, accounting)
            .await?;
        let scan_shards = crate::provisioning::scan_shards_over_range(
            signal,
            &generations,
            earliest_hour,
            max_hour,
            crate::provisioning::DEFAULT_SCAN_SLACK_HOURS,
        );

        let shard_results: Vec<Result<Option<(u32, bool)>, CatalogError>> =
            stream::iter(0..scan_shards)
                .map(|shard| {
                    self.latest_ingest_hour_for_shard(tenant, signal, shard, max_hour, accounting)
                })
                .buffered(self.config.resolve_get_concurrency)
                .collect()
                .await;

        let mut latest: Option<(u32, bool)> = None;
        for shard_result in shard_results {
            if let Some((hour, has_ingest_part)) = shard_result? {
                latest = Some(match latest {
                    None => (hour, has_ingest_part),
                    Some((cur_hour, _)) if hour > cur_hour => (hour, has_ingest_part),
                    Some((cur_hour, cur_ingest)) if hour == cur_hour => {
                        (cur_hour, cur_ingest || has_ingest_part)
                    }
                    Some(existing) => existing,
                });
            }
        }
        if latest.is_none() {
            tracing::debug!(
                tenant_hash = %tenant.to_hex(),
                signal = ?signal,
                max_lookback_hours = Self::LATEST_HOUR_MAX_LOOKBACK_HOURS,
                "latest_ingest_hour: no ingest found for tenant/signal within max lookback"
            );
        }
        Ok(latest)
    }

    /// One shard's contribution to [`Catalog::latest_ingest_hour`]: see that
    /// method's doc comment for the probe/bound rationale. The LIST budget
    /// in `self.config.max_catalog_list_requests` is applied PER SHARD here,
    /// counted across every probe of this one shard (a dense window can
    /// otherwise force many pages within a single probe); unlike
    /// [`Catalog::list_window_by_prefix`], whose counter spans the whole
    /// scan, the bound a start-up pays for one tenant and signal is
    /// therefore `shard_count` times that budget.
    async fn latest_ingest_hour_for_shard(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        max_hour: u32,
        accounting: &QueryAccounting,
    ) -> Result<Option<(u32, bool)>, CatalogError> {
        let tenant_prefix = format!("t/{}/", tenant.to_hex());
        let prefix = keys::commit_shard_prefix(tenant, signal, shard)?;
        let cap = self.config.max_catalog_list_requests;
        // Shared rather than a plain local because the fetch hook's future
        // cannot borrow from the hook itself (see `drain_pages`), and the
        // counter spans every probe of this shard. An atomic, not a Cell, so
        // the resolve future this sits inside stays `Send`.
        let lists_issued = AtomicU64::new(0);
        let prefix_ref = prefix.as_str();
        for width_hours in Self::LATEST_HOUR_PROBE_WINDOWS_HOURS {
            let floor_hour = max_hour.saturating_sub(width_hours);
            let start_after = keys::commit_shard_hour_prefix(tenant, signal, shard, floor_hour)?;
            let mut latest: Option<(u32, bool)> = None;
            drain_pages(
                prefix_ref,
                Some(&start_after),
                MAX_LIST_PAGES,
                |start_after: Option<String>, page_token| {
                    let lists_issued = &lists_issued;
                    async move {
                        // Refuse before issuing a page that would exceed the
                        // ceiling, so at most `cap` LISTs are ever issued for
                        // this shard across all its probes (the request bound).
                        let issued = lists_issued.load(Ordering::Relaxed);
                        if issued >= cap {
                            return Err(CatalogError::WindowTooWide {
                                estimate: issued.saturating_add(1),
                                limit: cap,
                            });
                        }
                        let _permits = self.acquire_request_permits(prefix_ref).await?;
                        accounting.record_s3_request(AccountedOp::List);
                        let page = self
                            .store()
                            .list_after(prefix_ref, start_after.as_deref(), page_token)
                            .await;
                        lists_issued.fetch_add(1, Ordering::Relaxed);
                        Ok(page?)
                    }
                },
                |meta: ObjectMeta| {
                    // ADR-0050 §2 isolation assertion, identical to
                    // `list_shard_hours` and `list_window_by_prefix`: every
                    // returned key is under this tenant's prefix or the scan
                    // hard-fails.
                    if !meta.key.starts_with(&tenant_prefix) {
                        self.record_isolation_breach();
                        return Err(CatalogError::FieldMismatch {
                            key: prefix.clone(),
                            field: "list_prefix",
                            expected: tenant_prefix.clone(),
                            actual: meta.key.clone(),
                        });
                    }
                    let (hour, is_tombstone) = match keys::partition_bucket_entry(&meta.key)? {
                        BucketEntry::CommitRecord(k) => (k.ingest_hour_bucket, false),
                        BucketEntry::CompactionRecord(k) => (k.ingest_hour_bucket, false),
                        BucketEntry::RewriteRecord(k) => (k.ingest_hour_bucket, false),
                        BucketEntry::Tombstone(k) => (k.ingest_hour_bucket, true),
                    };
                    // Keys sort chronologically, so the first hour past
                    // `max_hour` (clock skew, a corrupt key) ends this probe:
                    // paging on would spend the budget on the future tail at
                    // every probe width, the same stop `list_shard_hours` takes.
                    if hour > max_hour {
                        return Ok(DrainStep::Stop);
                    }
                    latest = Some(match latest {
                        None => (hour, !is_tombstone),
                        Some((cur, _)) if hour > cur => (hour, !is_tombstone),
                        Some((cur, cur_ingest)) if hour == cur => {
                            (cur, cur_ingest || !is_tombstone)
                        }
                        Some(existing) => existing,
                    });
                    Ok(DrainStep::Continue)
                },
            )
            .await?;
            if latest.is_some() {
                return Ok(latest);
            }
        }
        Ok(None)
    }

    /// The (start_hour, end_hour) ingest-hour bucket range the listing
    /// window covers, inclusive, or `None` if the window is empty. Applies
    /// to every shard alike; callers cross it with `0..shard_count`
    /// themselves.
    fn window_hour_bounds(&self, range: TimeRange, now_ns: i64) -> Option<(u32, u32)> {
        let window_start_ns = range.start_ns.saturating_sub(self.config.max_ingest_lag_ns);
        let window_end_ns = now_ns.saturating_add(self.config.clock_skew_allowance_ns);
        if window_end_ns < 0 {
            return None;
        }
        let start_hour = window_start_ns.div_euclid(NS_PER_HOUR).max(0);
        let end_hour = window_end_ns.div_euclid(NS_PER_HOUR);
        if start_hour > end_hour {
            return None;
        }
        let start_hour = u32::try_from(start_hour).unwrap_or(0);
        let end_hour = u32::try_from(end_hour).unwrap_or(u32::MAX);
        Some((start_hour, end_hour))
    }

    /// List the commit buckets for the listing suffix
    /// `[listing_start_hour, window_end_hour]` with one bounded LIST per shard
    /// (docs/catalog-and-mvcc.md "Snapshot resolution (Phase 1)"), the
    /// non-prefix traversal path. Replaces the former one-LIST-per-(shard,
    /// hour) loop: each shard's below-watermark history is skipped server-side
    /// by a `list_after` start marker and its tail is drained in one wave, so a
    /// full-window resolve over an 8-shard tenant with a 3-hour unsealed tail
    /// costs 8 LISTs, not 24.
    ///
    /// The per-shard LIST bound is the union scan set over the suffix
    /// ([`crate::provisioning::scan_shards_over_range`]): a per-shard LIST
    /// cannot vary its shard bound per hour, so it lists up to the max seen
    /// over the range. A bucket whose shard index is outside its OWN hour's
    /// `scan_count` is then dropped before `process_bucket`, so the INCLUDED
    /// set is exactly the per-`(shard, hour)` loop's -- a retiring larger
    /// generation's higher shards stay listed only for the hours inside their
    /// `DEFAULT_SCAN_SLACK_HOURS` window past a decrease, never beyond it
    /// (ADR-0052 section 4). This makes the resolved snapshot byte-identical to
    /// the old per-bucket loop; it is NOT the prefix scan, which is a documented
    /// over-scanning superset (see [`Catalog::list_window_by_prefix`] and
    /// tests/resharding_prefix_traversal.rs).
    #[allow(clippy::too_many_arguments)]
    async fn list_window_bounded(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        listing_start_hour: u32,
        window_end_hour: u32,
        range: TimeRange,
        generations: &[crate::provisioning::ShardGeneration],
        accounting: &QueryAccounting,
    ) -> Result<(HashMap<String, SegmentRef>, TombstonedBuckets, u64), CatalogError> {
        // Union scan set over the suffix: the widest per-shard bound any hour
        // in the range needs (a per-shard LIST cannot vary per hour), floored
        // at the signal's writer-pinned shards.
        let scan_shards = crate::provisioning::scan_shards_over_range(
            signal,
            generations,
            listing_start_hour,
            window_end_hour,
            crate::provisioning::DEFAULT_SCAN_SLACK_HOURS,
        );
        // One bounded LIST per shard, concurrently under the resolve-wide
        // semaphore (each `list_shard_hours` acquires it per page). Shards
        // partition the key space, so their grouped buckets never collide.
        let shard_groups: Vec<Result<ShardBuckets, CatalogError>> = stream::iter(0..scan_shards)
            .map(|shard| {
                self.list_shard_hours(
                    tenant,
                    signal,
                    shard,
                    listing_start_hour,
                    window_end_hour,
                    accounting,
                )
            })
            .buffered(self.config.resolve_get_concurrency)
            .collect()
            .await;
        let lists_done = self.monotonic_clock.now_nanos();
        let mut grouped: ShardBuckets = HashMap::new();
        for shard_group in shard_groups {
            for ((shard, hour), objs) in shard_group? {
                // Per-hour scan set (ADR-0052 section 4): the union LIST bound
                // over-scans shard indices that THIS hour does not need (a
                // retiring generation's higher shards past their slack window).
                // Drop those buckets so the included set matches the
                // per-(shard, hour) loop exactly, which never listed them.
                // Floored at the signal's writer-pinned shards (ADR-1101
                // decision 2), the same floor the union bound above applies:
                // an unfloored check here would list an alerts/audit writer's
                // pinned shard and then discard it.
                let hour_scan = crate::provisioning::scan_shards_for_hour(
                    signal,
                    generations,
                    hour,
                    crate::provisioning::DEFAULT_SCAN_SLACK_HOURS,
                );
                if shard >= hour_scan {
                    continue;
                }
                grouped.entry((shard, hour)).or_default().extend(objs);
            }
        }

        // Resolve each surviving bucket through the shared per-bucket path,
        // concurrently. resolve_fanout's final deterministic sort makes the
        // result independent of merge order.
        let mut coords: Vec<((u32, u32), Vec<ListedKey>)> = grouped.into_iter().collect();
        let listed_buckets = listed_bucket_tombstones(&coords);
        self.cached_commit_records(tenant, signal, &mut coords, accounting)?;
        let bucket_maps: Vec<Result<HashMap<String, SegmentRef>, CatalogError>> =
            stream::iter(coords)
                .map(|((shard, hour), objs)| async move {
                    self.process_bucket(tenant, signal, shard, hour, objs, range, accounting)
                        .await
                })
                .buffered(self.config.resolve_get_concurrency)
                .collect()
                .await;
        let mut out: HashMap<String, SegmentRef> = HashMap::new();
        for bucket in bucket_maps {
            for (key, segment_ref) in bucket? {
                out.entry(key).or_insert(segment_ref);
            }
        }
        Ok((out, listed_buckets, lists_done))
    }

    /// List one shard's commit buckets for the hours in
    /// `[listing_start_hour, window_end_hour]` with a single bounded LIST,
    /// grouping the keys by `(shard, hour)` for [`Catalog::process_bucket`].
    ///
    /// The scan starts strictly after
    /// `commit_shard_hour_prefix(.., listing_start_hour)`: that prefix string
    /// sorts before every key under `listing_start_hour`, so `list_after`
    /// skips the shard's whole below-watermark history server-side rather than
    /// paging through and discarding it. Paging stops at the first key whose
    /// hour is past `window_end_hour` -- the `YYYYMMDDTHH` hour strings are
    /// fixed-width and sort chronologically (ravel-commit keys), so once one
    /// past-window key appears every later key in the shard is also past it.
    /// Each page issued is one `AccountedOp::List` in `accounting`, so the
    /// request count stays exact.
    async fn list_shard_hours(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        listing_start_hour: u32,
        window_end_hour: u32,
        accounting: &QueryAccounting,
    ) -> Result<ShardBuckets, CatalogError> {
        let tenant_prefix = format!("t/{}/", tenant.to_hex());
        let prefix = keys::commit_shard_prefix(tenant, signal, shard)?;
        let start_after =
            keys::commit_shard_hour_prefix(tenant, signal, shard, listing_start_hour)?;
        let mut grouped: ShardBuckets = HashMap::new();
        let prefix_ref = prefix.as_str();
        drain_pages(
            prefix_ref,
            Some(&start_after),
            MAX_LIST_PAGES,
            |start_after: Option<String>, page_token| async move {
                let _permits = self.acquire_request_permits(prefix_ref).await?;
                accounting.record_s3_request(AccountedOp::List);
                let page = self
                    .store()
                    .list_after(prefix_ref, start_after.as_deref(), page_token)
                    .await;
                Ok(page?)
            },
            |meta: ObjectMeta| {
                // ADR-0050 §2 isolation assertion, identical to
                // `guarded_list_all`: every returned key is under this tenant's
                // prefix or the scan hard-fails.
                if !meta.key.starts_with(&tenant_prefix) {
                    self.record_isolation_breach();
                    return Err(CatalogError::FieldMismatch {
                        key: prefix.clone(),
                        field: "list_prefix",
                        expected: tenant_prefix.clone(),
                        actual: meta.key,
                    });
                }
                let entry = keys::partition_bucket_entry(&meta.key)?;
                let (bshard, bhour) = match &entry {
                    BucketEntry::CommitRecord(k) => (k.shard, k.ingest_hour_bucket),
                    BucketEntry::CompactionRecord(k) => (k.shard, k.ingest_hour_bucket),
                    BucketEntry::RewriteRecord(k) => (k.shard, k.ingest_hour_bucket),
                    BucketEntry::Tombstone(k) => (k.shard, k.ingest_hour_bucket),
                };
                // Past the window's top hour: every later key in this shard is
                // also past it, so stop paging (do not request the next page).
                if bhour > window_end_hour {
                    return Ok(DrainStep::Stop);
                }
                // `start_after` already excluded everything strictly below
                // `listing_start_hour`; this guard is a belt for a marker key
                // that shares the first page with in-window keys.
                if bhour < listing_start_hour {
                    return Ok(DrainStep::Continue);
                }
                grouped
                    .entry((bshard, bhour))
                    .or_default()
                    .push(ListedKey::new(meta.key, &entry));
                Ok(DrainStep::Continue)
            },
        )
        .await?;
        Ok(grouped)
    }

    /// Resolve one `(shard, ingest-hour)` bucket's already-listed keys into its
    /// segment contribution (docs/catalog-and-mvcc.md steps 2-4). Shared
    /// verbatim by both traversal paths (ADR-0056): the per-bucket loop passes
    /// the keys from its per-bucket LIST, the prefix scan passes the keys it
    /// grouped by `(shard, hour)` from its per-shard recursive LIST. The
    /// per-bucket compaction/tombstone/interlock logic is a pure function of
    /// the set of keys in one bucket, so grouping a wider listing by bucket and
    /// running this per group yields the identical snapshot the per-bucket loop
    /// yields -- the property the differential test
    /// pins. An L0 key's `cached` hit is the one the resolve's
    /// [`cached_commit_records`](Self::cached_commit_records) found.
    #[allow(clippy::too_many_arguments)]
    async fn process_bucket(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        hour: u32,
        objects: Vec<ListedKey>,
        range: TimeRange,
        accounting: &QueryAccounting,
    ) -> Result<HashMap<String, SegmentRef>, CatalogError> {
        let mut out: HashMap<String, SegmentRef> = HashMap::new();
        let prefix = keys::commit_shard_hour_prefix(tenant, signal, shard, hour)?;

        // Partition the listed keys by shape (docs/catalog-and-mvcc.md step
        // 2), as the listing parse classified them. An unrecognized shape
        // already failed that parse loudly, never a silent skip (fail-loud on
        // layout drift).
        let mut l0_keys: Vec<(String, Option<CachedCommit>)> = Vec::new();
        let mut compaction_keys: Vec<String> = Vec::new();
        let mut rewrite_keys: Vec<String> = Vec::new();
        let mut has_tombstone = false;
        for listed in objects {
            match listed.kind {
                BucketKind::Commit => l0_keys.push((listed.key, listed.cached)),
                BucketKind::Compaction => compaction_keys.push(listed.key),
                BucketKind::Rewrite => rewrite_keys.push(listed.key),
                BucketKind::Tombstone => has_tombstone = true,
            }
        }

        // Tombstone present: the bucket contributes nothing (ADR-0019,
        // docs/catalog-and-mvcc.md step 3). Observing the tombstone also
        // invalidates this bucket's cached commit and compaction records
        // (ADR-0010 §10's promised trigger), so a later token-fallback GET
        // cannot serve a record the retention sweep is about to remove.
        if has_tombstone {
            self.invalidate_bucket_cache(tenant, &prefix);
            return Ok(out);
        }

        // Load this bucket's records concurrently before the sequential
        // include logic runs. The L0 records are held here for the include
        // logic below rather than re-read through the cache, so a bucket
        // larger than the cache is not read twice; the compaction records are
        // few per bucket and are re-read from their cache. A GET failure
        // surfaces here, before any include runs.
        let l0_records = self
            .prewarm_commit_records(tenant, signal, shard, l0_keys, accounting)
            .await?;
        self.prewarm_compaction_records(tenant, signal, shard, &compaction_keys, accounting)
            .await?;

        // No compaction AND no rewrite record: Phase 1 behavior, every
        // overlapping L0. A rewrite record supersedes inputs exactly as a
        // compaction record does, so its presence alone (even with no
        // compaction record) rules out this fast path.
        if compaction_keys.is_empty() && rewrite_keys.is_empty() {
            for (key, entry) in &l0_records {
                self.include_l0_if_overlaps(tenant, key, entry, &range, &mut out)?;
            }
            return Ok(out);
        }

        // Compaction and/or rewrite record(s) present (docs/catalog-and-mvcc.md
        // step 3; ADR-0064 decision 3). Load every compaction record: collect
        // its input identities into the SINGLE `excluded` set, and remember the
        // newest record's created_unix_ns for the interlock check on unlisted
        // L0s. Parts are included below, after the rewrite supersession pass,
        // so a part a rewrite superseded is never included.
        let mut excluded: HashSet<(String, u64, u64)> = HashSet::new();
        let mut newest_record_created_ns = i64::MIN;
        let mut compaction_records: Vec<(String, Arc<CompactionRecord>)> =
            Vec::with_capacity(compaction_keys.len());
        for ckey in &compaction_keys {
            let record = self
                .load_and_validate_compaction(tenant, signal, shard, ckey, accounting)
                .await?;
            newest_record_created_ns = newest_record_created_ns.max(record.created_unix_ns);
            compaction_records.push((ckey.clone(), record));
        }

        // Load every rewrite record (ADR-0064 decision 3). Same-bucket, key
        // verified against the record's own identity (ADR-0010 §7) inside
        // `load_and_validate_rewrite`.
        let mut rewrite_records: Vec<(String, Arc<RewriteRecord>)> =
            Vec::with_capacity(rewrite_keys.len());
        for rkey in &rewrite_keys {
            let record = self
                .load_and_validate_rewrite(tenant, signal, shard, rkey, accounting)
                .await?;
            newest_record_created_ns = newest_record_created_ns.max(record.created_unix_ns);
            rewrite_records.push((rkey.clone(), record));
        }

        // Resolve every rewrite's supersession into two unified exclusion sets:
        // `excluded` gains the rewrite's effective L0 input identities (its own
        // `inputs`, or those reached by chasing `superseded_record_key`), and
        // `superseded_records` gains the keys of any compaction/rewrite record a
        // rewrite superseded as a whole -- whose output parts must therefore be
        // excluded (overlap harmlessness does NOT hold across a rewrite,
        // ADR-0064 decision 3 point 5). The chase is bounded and cycle-checked;
        // an over-deep or cyclic chain is a typed error, never a hang.
        let mut superseded_records: HashSet<String> = HashSet::new();
        if !rewrite_records.is_empty() {
            let compaction_by_key: HashMap<&str, &CompactionRecord> = compaction_records
                .iter()
                .map(|(k, r)| (k.as_str(), r.as_ref()))
                .collect();
            let rewrite_by_key: HashMap<&str, &RewriteRecord> = rewrite_records
                .iter()
                .map(|(k, r)| (k.as_str(), r.as_ref()))
                .collect();
            for (rkey, record) in &rewrite_records {
                resolve_rewrite_supersession(
                    rkey,
                    record,
                    &prefix,
                    &compaction_by_key,
                    &rewrite_by_key,
                    &mut excluded,
                    &mut superseded_records,
                )?;
            }
        }

        // A superseding record whose predecessor a live rewrite superseded is
        // dropped before selection: its parts re-encode the pre-erasure data.
        let dominated =
            erasure_dominated_compaction_records(&compaction_records, &rewrite_records, &prefix)?;
        let candidates: Vec<(&str, &CompactionRecord)> = compaction_records
            .iter()
            .map(|(k, r)| (k.as_str(), r.as_ref()))
            .filter(|(k, _)| !dominated.contains(k))
            .collect();

        // Overlapping input sets in one bucket (issue #1070): query-time dedup
        // rescues only metrics, so serving both overlapping records' parts
        // returns logs and spans rows twice. Pick one authoritative record per
        // overlap component, after excluding every record a present superseding
        // record supersedes; the excluded records' parts are skipped below and
        // only the AUTHORITATIVE records' inputs join `excluded`, so a loser
        // input no winner names falls through to the raw-L0 pass. Disjoint
        // records are not in conflict and both stay (see
        // [`select_authoritative_compaction_records`] for the coverage
        // argument).
        let selection = select_authoritative_compaction_records(&candidates)?;
        for (ckey, record) in &candidates {
            if selection.is_excluded(ckey) {
                continue;
            }
            for input in &record.inputs {
                excluded.insert((
                    input.writer_id.clone(),
                    input.writer_epoch,
                    input.writer_seq,
                ));
            }
        }

        // Compaction parts: include each non-superseded record's parts
        // (event-bound filtered). A record whose whole output a live rewrite
        // superseded is skipped -- its parts would resurrect erased records.
        for (ckey, record) in &compaction_records {
            if superseded_records.contains(ckey)
                || dominated.contains(ckey.as_str())
                || selection.is_excluded(ckey)
            {
                continue;
            }
            for part in &record.parts {
                let segment_ref = build_l1_segment_ref(record, part, ckey)?;
                let event_range = TimeRange {
                    start_ns: segment_ref.min_event_ts_ns,
                    end_ns: segment_ref.max_event_ts_ns,
                };
                if event_range.overlaps(&range) {
                    out.entry(segment_ref.data_object_key.clone())
                        .or_insert(segment_ref);
                }
            }
        }

        // Rewrite output parts: folded in as L1-equivalent entries exactly as
        // compaction parts are (ADR-0064 decision 3 point 5), unless this
        // rewrite is itself superseded by a newer one (a bucket erased twice,
        // ADR-0064 amendment). A rewrite's parts may be empty (a bucket whose
        // every record matched is rewritten to nothing), which contributes
        // nothing here.
        for (rkey, record) in &rewrite_records {
            if superseded_records.contains(rkey) {
                continue;
            }
            for part in &record.parts {
                let segment_ref = build_rewrite_l1_segment_ref(record, part, rkey)?;
                let event_range = TimeRange {
                    start_ns: segment_ref.min_event_ts_ns,
                    end_ns: segment_ref.max_event_ts_ns,
                };
                if event_range.overlaps(&range) {
                    out.entry(segment_ref.data_object_key.clone())
                        .or_insert(segment_ref);
                }
            }
        }

        // Two compaction records with different input_set_hash in one bucket:
        // disjoint sets both serve above (harmless); overlapping sets resolved
        // to one authoritative record above (issue #1070). Either way this is
        // an interlock anomaly worth alarming on loudly (docs/catalog-and-mvcc.md
        // step 3, §3.6 row 11). A record a present superseding record supersedes,
        // and a compaction record a live rewrite dominates, are expected state
        // until a sweep removes them, not a second input set.
        let input_set_hashes: HashSet<&[u8]> = candidates
            .iter()
            .filter(|(k, _)| !selection.superseded().contains(k))
            .map(|(_, r)| r.input_set_hash.as_slice())
            .collect();
        if input_set_hashes.len() > 1 {
            self.compaction_input_set_conflicts
                .fetch_add(1, Ordering::Relaxed);
            tracing::error!(
                shard,
                hour,
                records = input_set_hashes.len(),
                "compaction interlock breach: sealed bucket holds multiple input sets"
            );
        }

        self.check_rewrite_siblings(shard, hour, &rewrite_records, &superseded_records);

        // L0 records: exclude exactly those named in an input list (a
        // compaction record's inputs, or a rewrite's effective inputs); include
        // any unlisted one normally, raising the interlock metric if it
        // postdates the newest compaction/rewrite record (docs/catalog-and-mvcc.md
        // step 3).
        for (key, entry) in &l0_records {
            let record = &entry.record;
            let identity = (
                record.writer_id.clone(),
                record.writer_epoch,
                record.writer_seq,
            );
            if excluded.contains(&identity) {
                continue;
            }
            if record.created_unix_ns > newest_record_created_ns {
                self.interlock_violations.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    shard,
                    hour,
                    key = %key,
                    "writer-interlock violation: L0 record postdates its bucket's compaction record"
                );
            }
            let event_range = TimeRange {
                start_ns: record.min_event_ts_ns,
                end_ns: record.max_event_ts_ns,
            };
            if event_range.overlaps(&range) {
                let segment_ref = self.l0_segment_ref(tenant, key, entry)?;
                out.entry(segment_ref.data_object_key.clone())
                    .or_insert(segment_ref);
            }
        }
        Ok(out)
    }

    /// The prefix-scan traversal path (ADR-0056): one drained recursive
    /// `list_after` per shard over [`keys::commit_shard_prefix`], grouped
    /// client-side by `(shard, ingest-hour)` and resolved through
    /// [`Catalog::process_bucket`], for the window buckets in
    /// `[listing_start_hour, window_end_hour]`.
    ///
    /// Cost is `O(objects above the watermark / page_size)`, independent of
    /// window width, versus the pre-ADR-0056 one LIST per `(shard, hour)`
    /// bucket (ADR-0056 measurement). Each shard's scan resumes strictly past
    /// the `listing_start_hour` shard-hour prefix via the `list_after` start
    /// marker, so the shard's below-watermark history is skipped server-side
    /// rather than paged through and discarded, exactly as the non-prefix
    /// path ([`Catalog::list_window_bounded`]) does. What the recursive scan
    /// still over-reads is the other end: keys past `window_end_hour`, which
    /// the client-side filter drops. The range resolved is unchanged, only
    /// the scan method (ADR-0056 INTERACTION 2): a key in any in-range bucket,
    /// however far below the window end, is still grouped and resolved.
    ///
    /// The shards drain concurrently, up to
    /// [`CatalogConfig::resolve_get_concurrency`](crate::CatalogConfig::resolve_get_concurrency)
    /// at a time (the bound [`Catalog::list_window_bounded`] uses); pages
    /// within one shard stay sequential, since each page's continuation comes
    /// from the previous one. Before issuing a page, a shard reserves a slot
    /// from one counter shared by every shard, capped at
    /// [`CatalogConfig::max_catalog_list_requests`](crate::CatalogConfig::max_catalog_list_requests).
    /// A refused reservation aborts the whole scan with
    /// [`CatalogError::WindowTooWide`] and drops the other shards' in-flight
    /// pages; a reserved slot is never returned. The bound stays exact: no
    /// scan issues more than the cap, and a scan whose total page count
    /// exceeds it is refused on every run. Which shard is refused, and how
    /// many reserved pages were actually issued before the abort, can vary
    /// between runs. This is the request bound, enforced at runtime on the
    /// one path whose cost is not knowable before listing: a wide-but-sparse
    /// window is served, and only a scan whose actual object volume is
    /// unsustainable is refused. The shards' groups are merged in whatever
    /// order the shards complete. That order is unobservable: a key is grouped
    /// under its own `(shard, hour)`, so no bucket takes keys from two shards
    /// and each bucket keeps its shard's page order, and `resolve_impl` sorts
    /// the resolved segments by [`segment_sort_key`]. The resolved key set
    /// and its order are therefore those of a shard-by-shard drain.
    ///
    /// That page-by-page reservation, and the `list_after` start marker, are why
    /// this path records its own `AccountedOp::List` per page instead of
    /// calling [`Catalog::guarded_list_all`], which takes no start marker and
    /// drains unconditionally. Both share the page loop itself
    /// ([`ravel_object_store::drain_pages`]), so the permit, the accounting,
    /// the ADR-0050 section 2 tenant-prefix assertion, the cross-page dedup,
    /// and the typed refusal of a spinning backend are the same either way
    /// (docs/catalog-and-mvcc.md "Query cost accounting").
    #[allow(clippy::too_many_arguments)]
    async fn list_window_by_prefix(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        listing_start_hour: u32,
        window_end_hour: u32,
        range: TimeRange,
        generations: &[crate::provisioning::ShardGeneration],
        accounting: &QueryAccounting,
    ) -> Result<(HashMap<String, SegmentRef>, TombstonedBuckets, u64), CatalogError> {
        // One recursive LIST per shard, grouping keys by (shard, hour), each
        // shard's scan bounded below the watermark by a `list_after` start
        // marker so it does not page through the shard's whole history before
        // reaching the listing suffix. The shards drain concurrently; every
        // page first reserves a slot from `lists_reserved`, so the runtime
        // request cap is never overshot however the shards interleave.
        let lists_reserved = AtomicU64::new(0);
        let tenant_prefix = format!("t/{}/", tenant.to_hex());
        // Shard bound is the union scan set over every hour in the listing
        // suffix (ADR-0052 section 4), not the static
        // `self.config.shard_count`, and floored at the signal's
        // writer-pinned shards (ADR-1101 decision 2).
        // `scan_shards_over_range` (through `max_scan_count_over_range`) keeps a
        // retiring larger generation's higher shard indices in scope for
        // `DEFAULT_SCAN_SLACK_HOURS` past its successor's activation, so on a
        // shard-count decrease a straggler routed under the old count into an
        // early successor hour is still listed. The non-prefix bounded path
        // ([`Catalog::list_window_bounded`]) uses this same bound; a per-shard
        // recursive LIST cannot vary the bound per hour, so it takes the max
        // over the range.
        let scan_shards = crate::provisioning::scan_shards_over_range(
            signal,
            generations,
            listing_start_hour,
            window_end_hour,
            crate::provisioning::DEFAULT_SCAN_SLACK_HOURS,
        );
        // `buffer_unordered` so a refusal or error from any shard ends the
        // scan at once (dropping the others' in-flight pages) instead of
        // waiting behind an earlier shard. Completion order is not kept: each
        // bucket holds one shard's keys only, and resolve_impl sorts the
        // segments it resolves.
        let shard_groups: Vec<ShardBuckets> = stream::iter(0..scan_shards)
            .map(|shard| {
                let lists_reserved = &lists_reserved;
                let tenant_prefix = tenant_prefix.as_str();
                async move {
                    let buckets = self
                        .list_shard_by_prefix(
                            tenant,
                            signal,
                            shard,
                            listing_start_hour,
                            window_end_hour,
                            tenant_prefix,
                            lists_reserved,
                            accounting,
                        )
                        .await?;
                    Ok::<_, CatalogError>(buckets)
                }
            })
            .buffer_unordered(self.config.resolve_get_concurrency)
            .try_collect()
            .await?;
        let lists_done = self.monotonic_clock.now_nanos();
        let mut grouped: ShardBuckets = HashMap::new();
        for buckets in shard_groups {
            for (coord, objs) in buckets {
                grouped.entry(coord).or_default().extend(objs);
            }
        }

        // Resolve each surviving bucket through the shared per-bucket path,
        // concurrently under the resolve-wide semaphore. Bucket keys never
        // collide across buckets, and resolve_impl's final deterministic sort
        // makes the result independent of merge order.
        let mut coords: Vec<((u32, u32), Vec<ListedKey>)> = grouped.into_iter().collect();
        let listed_buckets = listed_bucket_tombstones(&coords);
        self.cached_commit_records(tenant, signal, &mut coords, accounting)?;
        let bucket_maps: Vec<Result<HashMap<String, SegmentRef>, CatalogError>> =
            stream::iter(coords)
                .map(|((shard, hour), objs)| async move {
                    self.process_bucket(tenant, signal, shard, hour, objs, range, accounting)
                        .await
                })
                .buffered(self.config.resolve_get_concurrency)
                .collect()
                .await;
        let mut out: HashMap<String, SegmentRef> = HashMap::new();
        for bucket in bucket_maps {
            for (key, segment_ref) in bucket? {
                out.entry(key).or_insert(segment_ref);
            }
        }
        Ok((out, listed_buckets, lists_done))
    }

    /// One shard's drain for [`Catalog::list_window_by_prefix`]: its pages in
    /// order, each reserving a slot from `lists_reserved` before it is issued,
    /// grouped by `(shard, hour)` with only the hours in
    /// `[listing_start_hour, window_end_hour]` kept.
    #[allow(clippy::too_many_arguments)]
    async fn list_shard_by_prefix(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        listing_start_hour: u32,
        window_end_hour: u32,
        tenant_prefix: &str,
        lists_reserved: &AtomicU64,
        accounting: &QueryAccounting,
    ) -> Result<ShardBuckets, CatalogError> {
        let cap = self.config.max_catalog_list_requests;
        let prefix = keys::commit_shard_prefix(tenant, signal, shard)?;
        // Skip the shard's below-watermark history server-side: the
        // shard-hour prefix for `listing_start_hour` sorts before every key at
        // or above it, so `list_after` resumes strictly past it.
        let start_after =
            keys::commit_shard_hour_prefix(tenant, signal, shard, listing_start_hour)?;
        let prefix_ref = prefix.as_str();
        let mut grouped: ShardBuckets = HashMap::new();
        drain_pages(
            prefix_ref,
            Some(&start_after),
            MAX_LIST_PAGES,
            |start_after: Option<String>, page_token| async move {
                // Reserve before issuing: the increment and the cap check are
                // one atomic step, so concurrent shards can never both take the
                // last slot (the request bound).
                if let Err(reserved) =
                    lists_reserved.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                        if n < cap { Some(n + 1) } else { None }
                    })
                {
                    return Err(CatalogError::WindowTooWide {
                        estimate: reserved.saturating_add(1),
                        limit: cap,
                    });
                }
                let _permits = self.acquire_request_permits(prefix_ref).await?;
                // Accounted when the page is issued, so a page still in flight
                // when a peer shard's refusal or error drops this future is
                // counted.
                accounting.record_s3_request(AccountedOp::List);
                let page = self
                    .store()
                    .list_after(prefix_ref, start_after.as_deref(), page_token)
                    .await;
                Ok(page?)
            },
            |meta: ObjectMeta| {
                // ADR-0050 §2 isolation assertion, identical to
                // `guarded_list_all`: every returned key is under this
                // tenant's prefix or the scan hard-fails.
                if !meta.key.starts_with(tenant_prefix) {
                    self.record_isolation_breach();
                    return Err(CatalogError::FieldMismatch {
                        key: prefix.clone(),
                        field: "list_prefix",
                        expected: tenant_prefix.to_string(),
                        actual: meta.key,
                    });
                }
                let entry = keys::partition_bucket_entry(&meta.key)?;
                let (bshard, bhour) = match &entry {
                    BucketEntry::CommitRecord(k) => (k.shard, k.ingest_hour_bucket),
                    BucketEntry::CompactionRecord(k) => (k.shard, k.ingest_hour_bucket),
                    BucketEntry::RewriteRecord(k) => (k.shard, k.ingest_hour_bucket),
                    BucketEntry::Tombstone(k) => (k.shard, k.ingest_hour_bucket),
                };
                if bhour < listing_start_hour || bhour > window_end_hour {
                    return Ok(DrainStep::Continue);
                }
                grouped
                    .entry((bshard, bhour))
                    .or_default()
                    .push(ListedKey::new(meta.key, &entry));
                Ok(DrainStep::Continue)
            },
        )
        .await?;
        Ok(grouped)
    }

    /// Look up every listed L0 commit record of every untombstoned bucket in
    /// the record cache, before any bucket issues a GET, and hold the hits for
    /// the rest of the resolve. Done resolve-wide because a bucket's misses
    /// admit records that evict other buckets' entries: looked up bucket by
    /// bucket, a resolve over more records than the cache holds would evict
    /// each cached record before reaching it.
    ///
    /// The only `record_commit_record_cache_hit` site an L0 record reaches:
    /// the include pass reads the decoded records it is handed and never
    /// touches the cache, so each record is credited at most once and a
    /// record this resolve fetched itself is never credited.
    /// `probe_min_token` looks an L0 key up in the cache after the listing
    /// pass, but it credits nothing; a credit added there would double-count
    /// a record this lookup already served.
    fn cached_commit_records(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        buckets: &mut [((u32, u32), Vec<ListedKey>)],
        accounting: &QueryAccounting,
    ) -> Result<(), CatalogError> {
        for ((shard, _hour), objects) in buckets {
            // A tombstoned bucket contributes nothing and drops its cached
            // records in `process_bucket`, so it is not looked up here.
            if objects
                .iter()
                .any(|listed| listed.kind == BucketKind::Tombstone)
            {
                continue;
            }
            for listed in objects.iter_mut() {
                if listed.kind != BucketKind::Commit {
                    continue;
                }
                let key = listed.key.as_str();
                if let Some(entry) = self.cache.get_cached(tenant, key, accounting) {
                    validate_expected_fields(self, &entry.record, tenant, signal, *shard, key)?;
                    accounting.record_commit_record_cache_hit();
                    listed.cached = Some(entry);
                }
            }
        }
        Ok(())
    }

    /// Load every commit record in `keys`, returned in `keys` order, for the
    /// include logic to read in place of the cache. A key that carries its
    /// [`cached_commit_records`](Self::cached_commit_records) hit is taken
    /// from there; the rest are fetched concurrently under the resolve-wide
    /// semaphore. Each record therefore costs at most one GET per resolve
    /// whatever the cache capacity. Returns the first load error.
    async fn prewarm_commit_records(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        keys: Vec<(String, Option<CachedCommit>)>,
        accounting: &QueryAccounting,
    ) -> Result<Vec<(String, CachedCommit)>, CatalogError> {
        let mut loaded: Vec<(usize, String, CachedCommit)> = Vec::with_capacity(keys.len());
        let mut misses: Vec<(usize, String)> = Vec::new();
        for (index, (key, cached)) in keys.into_iter().enumerate() {
            match cached {
                Some(entry) => loaded.push((index, key, entry)),
                None => misses.push((index, key)),
            }
        }
        // Owned keys, not borrowed slice items: a stream closure that
        // borrows each `&String` makes rustc infer a non-higher-ranked
        // lifetime for the future, which then fails to unify with axum's
        // `Handler` blanket impl at the HTTP router (the same "FnOnce is not
        // general enough" wall the prefetch closure in `ravel-query` hit).
        let fetches: Vec<Result<(usize, String, CachedCommit), CatalogError>> =
            stream::iter(misses)
                .map(|(index, key)| async move {
                    self.fetch_commit_record(tenant, signal, shard, &key, accounting)
                        .await
                        .map(|entry| (index, key, entry))
                })
                .buffer_unordered(self.config.resolve_get_concurrency)
                .collect()
                .await;
        for fetch in fetches {
            loaded.push(fetch?);
        }
        loaded.sort_unstable_by_key(|(index, _, _)| *index);
        Ok(loaded
            .into_iter()
            .map(|(_, key, entry)| (key, entry))
            .collect())
    }

    /// Compaction-record counterpart to
    /// [`prewarm_commit_records`](Self::prewarm_commit_records).
    async fn prewarm_compaction_records(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        keys: &[String],
        accounting: &QueryAccounting,
    ) -> Result<(), CatalogError> {
        let loads: Vec<Result<(), CatalogError>> = stream::iter(keys.iter().cloned())
            .map(|key| async move {
                self.load_and_validate_compaction(tenant, signal, shard, &key, accounting)
                    .await
                    .map(|_| ())
            })
            .buffer_unordered(self.config.resolve_get_concurrency)
            .collect()
            .await;
        for load in loads {
            load?;
        }
        Ok(())
    }

    /// Add an L0 commit record's segment ref to `out` if its event range
    /// overlaps `range`. The plain Phase 1 include path, shared by the
    /// no-compaction fast path; `entry` is the cached record and derivation
    /// slot [`prewarm_commit_records`](Self::prewarm_commit_records) loaded.
    fn include_l0_if_overlaps(
        &self,
        tenant: &TenantHash,
        key: &str,
        entry: &CachedCommit,
        range: &TimeRange,
        out: &mut HashMap<String, SegmentRef>,
    ) -> Result<(), CatalogError> {
        let event_range = TimeRange {
            start_ns: entry.record.min_event_ts_ns,
            end_ns: entry.record.max_event_ts_ns,
        };
        if event_range.overlaps(range) {
            let segment_ref = self.l0_segment_ref(tenant, key, entry)?;
            out.entry(segment_ref.data_object_key.clone())
                .or_insert(segment_ref);
        }
        Ok(())
    }

    /// The `SegmentRef` an L0 record resolves to, from its cached derivation
    /// when one is stored, else derived now and stored for the next resolve.
    /// The caller has validated the record's fields against the listing on
    /// this resolve. A failed derivation is returned and never stored, so it
    /// fails every resolve that reaches the record, not only the first.
    fn l0_segment_ref(
        &self,
        tenant: &TenantHash,
        key: &str,
        entry: &CachedCommit,
    ) -> Result<SegmentRef, CatalogError> {
        if let Some(derived) = &entry.derived {
            ravel_commit::declared_stats::observe_declared_stat_drops(
                ravel_commit::declared_stats::StatCarrier::CommitRecord,
                derived.dropped_stats,
            );
            return rederive_l0(key, &entry.record, derived);
        }
        let (segment_ref, derived) = derive_l0(key, &entry.record)?;
        #[cfg(test)]
        self.l0_derivations.fetch_add(1, Ordering::Relaxed);
        self.cache.store_derivation(
            tenant,
            key,
            &entry.record,
            derived,
            self.config.cache_capacity_per_tenant,
            self.config.commit_cache_max_bytes_per_tenant(),
        );
        Ok(segment_ref)
    }

    /// Load, decode, validate, and cache a compaction record, keyed by full
    /// object key, exactly as [`Catalog::load_and_validate`] does for commit
    /// records (docs/catalog-and-mvcc.md step 2). Validation covers
    /// tenant_hash/signal/shard against the (tenant, signal, shard) it was
    /// listed under plus the reconstruct-and-verify of its own key
    /// (ADR-0010 §7).
    pub(crate) async fn load_and_validate_compaction(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Result<Arc<CompactionRecord>, CatalogError> {
        if let Some(cached) = self.compaction_cache.get(tenant, key, accounting) {
            validate_compaction_expected_fields(self, &cached, tenant, signal, shard, key)?;
            return Ok(cached);
        }
        let got = self.guarded_get(key, GetRange::Full, accounting).await?;
        let bytes = got.data.len() as u64;
        let record = record::decode_compaction(got.data.as_ref()).map_err(|e| {
            CatalogError::CompactionRecordDecode {
                key: key.to_string(),
                source: e,
            }
        })?;
        validate_compaction_expected_fields(self, &record, tenant, signal, shard, key)?;
        let record = Arc::new(record);
        self.compaction_cache.insert(
            *tenant,
            key.to_string(),
            record.clone(),
            bytes,
            self.config.cache_capacity_per_tenant,
            self.config.compaction_cache_max_bytes_per_tenant(),
        );
        Ok(record)
    }

    /// Load, decode, and validate a rewrite record (ADR-0064 decision 3). Not
    /// cached: rewrite records are rare (one per erasure batch over a bucket),
    /// so a fresh GET+decode per resolve is cheap and avoids a fifth record
    /// cache. `decode_rewrite` already re-verifies the record's own
    /// `input_set_hash` and its `superseded_record_key` bucket-match on decode;
    /// this additionally checks tenant_hash/signal/shard against the (tenant,
    /// signal, shard) it was listed under and verifies its observed key
    /// reconstructs from its own identity fields (ADR-0010 §7), exactly the
    /// discipline every other record type in the bucket loop gets.
    pub(crate) async fn load_and_validate_rewrite(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Result<Arc<RewriteRecord>, CatalogError> {
        let got = self.guarded_get(key, GetRange::Full, accounting).await?;
        let record = erasure::decode_rewrite(got.data.as_ref()).map_err(|source| {
            CatalogError::RewriteRecordDecode {
                key: key.to_string(),
                source,
            }
        })?;
        validate_rewrite_expected_fields(self, &record, tenant, signal, shard, key)?;
        Ok(Arc::new(record))
    }

    /// List `t/<th>/<sig>/del/` once and decode every pending erasure request
    /// (`.dreq`) into the resolved snapshot's `pending_erasure` (ADR-0064
    /// decision 2). Empty for the common no-erasure case, at the cost of
    /// exactly one LIST and nothing more. `.done` completion records (PII-free
    /// audit evidence) are recognized and skipped; any other shape under `del/`
    /// is layout drift and fails the resolve loudly, never silently dropped.
    ///
    /// Each `.dreq` is decoded and structurally validated (`decode_request`),
    /// and its observed key is verified against the request's own identity
    /// fields (ADR-0010 §7) -- which, since the listed key is already asserted
    /// under this tenant's prefix by `guarded_list_all`, also proves the
    /// request's tenant_hash/signal match this (tenant, signal).
    pub(crate) async fn list_pending_erasure(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        accounting: &QueryAccounting,
    ) -> Result<Vec<ErasureRequest>, CatalogError> {
        self.list_erasure_state(tenant, signal, accounting)
            .await
            .map(|state| state.pending)
    }

    /// [`Self::list_pending_erasure`], also reporting whether the same LIST
    /// found a `.done` completion record.
    async fn list_erasure_state(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        accounting: &QueryAccounting,
    ) -> Result<ErasureState, CatalogError> {
        let prefix = keys::del_prefix(tenant, signal);
        let objects = self.guarded_list_all(tenant, &prefix, accounting).await?;
        let mut pending = Vec::new();
        let mut any_completed = false;
        for meta in objects {
            // Classify by shape: `.dreq` carries a predicate; `.done` is a
            // completion record with no predicate and is skipped; anything else
            // is layout drift.
            if keys::parse_erasure_request_key(&meta.key).is_ok() {
                let got = self
                    .guarded_get(&meta.key, GetRange::Full, accounting)
                    .await?;
                let record = erasure::decode_request(got.data.as_ref()).map_err(|source| {
                    CatalogError::ErasureRequestDecode {
                        key: meta.key.clone(),
                        source,
                    }
                })?;
                keys::verify_erasure_request_key(&record, &meta.key).map_err(|source| {
                    CatalogError::Reconstruction {
                        key: meta.key.clone(),
                        source,
                    }
                })?;
                pending.push(record);
            } else if keys::parse_erasure_completion_key(&meta.key).is_ok() {
                // `.done`: permanent, PII-free audit evidence, no predicate to
                // attach (ADR-0064 decision 1).
                any_completed = true;
            } else {
                return Err(CatalogError::Key(keys::KeyError::UnknownBucketEntryShape(
                    meta.key,
                )));
            }
        }
        Ok(ErasureState {
            pending,
            any_completed,
        })
    }

    /// Drop the cached commit and compaction records for one bucket, keyed by
    /// its `c/<shard>/<hour>/` prefix. The single tombstone-observation
    /// invalidation path (ADR-0010 §10): called from both the listing resolve
    /// and the token fallback the moment a tombstone is seen. Both record
    /// caches key by full object key, and every record in a bucket shares this
    /// prefix, so one prefix drop clears the bucket from both.
    fn invalidate_bucket_cache(&self, tenant: &TenantHash, bucket_prefix: &str) {
        self.cache.invalidate_prefix(tenant, bucket_prefix);
        self.compaction_cache
            .invalidate_prefix(tenant, bucket_prefix);
    }

    /// The token's L0 input when its commit record is present, or `None`
    /// when the record is absent after one retry and the token goes to
    /// [`Self::resolve_min_token_fallback`]. A record-cache hit still costs
    /// one GET, which proves the record present, unless `out` already holds
    /// the token's input: both paths then add nothing for the token.
    async fn probe_min_token(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        out: &HashMap<String, SegmentRef>,
        accounting: &QueryAccounting,
    ) -> Result<Option<SegmentRef>, CatalogError> {
        let key = keys::commit_key_for_token(tenant, signal, token)?;
        // Mutant: validate the token's shard against the active count for its
        // hour instead of resolving the exact key, refusing a straggler.
        if ravel_invariant::inv_mutant!("resharding/token-validated-against-count") {
            let generations = self
                .read_scan_generations(tenant, signal, accounting)
                .await?;
            if token.shard
                >= crate::provisioning::active_shard_count(&generations, token.ingest_hour_bucket)
            {
                return Err(unsatisfiable_token(token));
            }
        }
        // The record cache has no TTL and records are immutable, so a cached
        // record proves the content, not that the record is still present: a
        // sweep may have deleted it after a compaction or rewrite replaced its
        // object. The GET below re-validates presence before it counts; for a
        // cached record it reads one byte, since only presence is in question.
        let cached = self
            .cache
            .get_cached(tenant, &key, accounting)
            .filter(|cached| {
                validate_expected_fields(self, &cached.record, tenant, signal, token.shard, &key)
                    .is_ok()
            });
        if let Some(cached) = &cached
            && set_holds_token_input(token, out)
        {
            return self.l0_segment_ref(tenant, &key, cached).map(Some);
        }

        // Independent retry budgets for the two distinct failure modes. A
        // transient store fault (Throttled/Timeout/Transient) and a NotFound
        // (a real record not yet propagated) are unrelated, so they must not
        // draw from one shared budget: if they did, a transient blip would
        // spend the single NotFound-propagation retry the spec grants
        // (docs/catalog-and-mvcc.md step 4: "Absent after one retry"), so a
        // real but briefly-unpropagated commit would surface as a spurious
        // UnsatisfiableToken, violating read-your-write. NotFound
        // keeps exactly one retry (two probes) as documented; transient
        // errors keep their own independent single retry.
        let mut notfound_retries: u32 = 1;
        let mut transient_retries: u32 = 1;
        let range = if cached.is_some() {
            GetRange::Range(0, 1)
        } else {
            GetRange::Full
        };
        loop {
            match self.guarded_get(&key, range, accounting).await {
                Ok(got) => {
                    if let Some(cached) = &cached {
                        return self.l0_segment_ref(tenant, &key, cached).map(Some);
                    }
                    let bytes = got.data.len() as u64;
                    let record = record::decode(&got.data)?;
                    validate_expected_fields(self, &record, tenant, signal, token.shard, &key)?;
                    ravel_invariant::inv_always!(
                        record::token_for(&record).is_ok_and(|stored| stored == *token),
                        "commit: a commit token never resolves to a stale answer",
                        token_answer_details(tenant, signal, token, "served")
                    );
                    let record = Arc::new(record);
                    self.cache.insert(
                        *tenant,
                        key.clone(),
                        record.clone(),
                        bytes,
                        self.config.cache_capacity_per_tenant,
                        self.config.commit_cache_max_bytes_per_tenant(),
                    );
                    let entry = CachedCommit {
                        record,
                        derived: None,
                    };
                    return self.l0_segment_ref(tenant, &key, &entry).map(Some);
                }
                Err(StoreError::NotFound) if notfound_retries > 0 => {
                    notfound_retries -= 1;
                    tokio::time::sleep(MIN_TOKEN_RETRY_DELAY).await;
                }
                Err(StoreError::NotFound) => {
                    // The commit record is absent after one propagation retry.
                    // Before declaring the token unsatisfiable, try the
                    // compaction/tombstone fallback (docs/catalog-and-mvcc.md
                    // step 5): a swept-post-compaction record is served via its
                    // L1 parts, a tombstoned bucket is satisfied with zero
                    // segments.
                    return Ok(None);
                }
                Err(e) if e.is_retryable() && transient_retries > 0 => {
                    transient_retries -= 1;
                    tokio::time::sleep(MIN_TOKEN_RETRY_DELAY).await;
                }
                Err(e) => return Err(CatalogError::Store(e)),
            }
        }
    }

    /// Add a token's present L0 input to the snapshot set unless the set
    /// already serves its rows: the input itself, or (issue #4418) the output
    /// of a record that replaced it, which the key alone cannot show because
    /// an L1 part and its inputs have different keys.
    #[allow(clippy::too_many_arguments)]
    async fn include_token_l0(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        segment_ref: SegmentRef,
        out: &mut HashMap<String, SegmentRef>,
        origin_by_key: &mut HashMap<String, SegmentOrigin>,
        tombstoned_buckets: &mut TombstonedBuckets,
        erasure_pending: bool,
        erasure_completed: bool,
        accounting: &QueryAccounting,
    ) -> Result<(), CatalogError> {
        if out.contains_key(&segment_ref.data_object_key) {
            return Ok(());
        }
        let included = match self
            .token_input_replacement(
                tenant,
                signal,
                token,
                out,
                tombstoned_buckets,
                erasure_pending,
                erasure_completed,
                accounting,
            )
            .await?
        {
            None => vec![segment_ref],
            Some(replacement) => replacement,
        };
        for segment_ref in included {
            if !out.contains_key(&segment_ref.data_object_key) {
                origin_by_key.insert(
                    segment_ref.data_object_key.clone(),
                    SegmentOrigin::TokenResolved,
                );
            }
            out.entry(segment_ref.data_object_key.clone())
                .or_insert(segment_ref);
        }
        ravel_invariant::inv_always!(
            self.token_rows_served(tenant, signal, token, out).await,
            "commit: a commit token never resolves to a stale answer",
            token_answer_details(tenant, signal, token, "present record")
        );
        Ok(())
    }

    /// What serves the token's L0 input, whose commit record is still
    /// present, in its place (docs/catalog-and-mvcc.md step 5): `None` when
    /// the input itself is added, otherwise the segments to add instead.
    /// The bucket is LISTed and its compaction (cached) and rewrite records
    /// loaded, as the missing-record fallback does. The input stays out when:
    ///
    /// - the bucket is tombstoned: satisfied with zero segments, as the
    ///   missing-record fallback answers;
    /// - `out` already serves the input's rows
    ///   ([`set_serves_token_rows`]): nothing is added;
    /// - otherwise, a live rewrite names the input (the one the
    ///   missing-record fallback picks) and `out` holds nothing that rewrite
    ///   replaced: its parts are added, as the missing-record fallback adds
    ///   them. When `out` does hold an object it replaced, the input itself
    ///   is added, since the rewrite's parts would serve that object's rows a
    ///   second time.
    ///
    /// The bucket LIST runs, for every signal, only when `out` holds an
    /// output part of the bucket, an erasure request is pending, or step 6
    /// listed a `.done` (`erasure_completed`). A rewrite outlives its
    /// request's `.dreq` only after that request completed, so without a
    /// `.done` and without a pending request no rewrite can name the input.
    /// With none of the three, [`Self::token_bucket_tombstoned`] answers
    /// whether the bucket is tombstoned, from the window listing when it
    /// saw the bucket and otherwise from one GET of the bucket's fixed
    /// tombstone key: a tombstone answers zero segments, and its absence adds
    /// the input. A tombstone the bucket LIST shows answers zero segments on
    /// every path.
    #[allow(clippy::too_many_arguments)]
    async fn token_input_replacement(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        out: &HashMap<String, SegmentRef>,
        tombstoned_buckets: &mut TombstonedBuckets,
        erasure_pending: bool,
        erasure_completed: bool,
        accounting: &QueryAccounting,
    ) -> Result<Option<Vec<SegmentRef>>, CatalogError> {
        let bucket_output_in_out = out.values().any(|segment| {
            matches!(segment.level, SegmentLevel::L1 { .. })
                && segment.shard == token.shard
                && segment.ingest_hour_bucket == token.ingest_hour_bucket
        });
        let checked = bucket_output_in_out || erasure_pending;
        if !checked && !erasure_completed {
            let tombstoned = self
                .token_bucket_tombstoned(tenant, signal, token, tombstoned_buckets, accounting)
                .await?;
            return Ok(tombstoned.then(Vec::new));
        }
        let Some(bucket) = self
            .load_token_bucket(tenant, signal, token, accounting)
            .await?
        else {
            return Ok(Some(Vec::new()));
        };
        let identity = token_identity(token);
        let superseded_records = bucket.supersession()?.superseded_records;
        let live_rewrite = bucket.live_rewrite_naming(&superseded_records, &identity)?;
        // Metrics are checked too: query-time dedup removes duplicate samples,
        // not erased ones.
        if !checked && live_rewrite.is_none() {
            return Ok(None);
        }
        // A served part of a superseded rewrite (a stale HEAD) is checked
        // before a live successor is added, which would serve its rows twice.
        if set_serves_token_rows(&bucket, token, out)? {
            return Ok(Some(Vec::new()));
        }
        self.check_rewrite_siblings(
            token.shard,
            token.ingest_hour_bucket,
            &bucket.rewrite_records,
            &superseded_records,
        );
        let Some((rkey, record)) = live_rewrite else {
            return Ok(None);
        };
        // The rewrite's parts also carry the rows of every other input it
        // replaced. While the set still serves one of those from a stale
        // HEAD, its `.dreq` stays pending, so the token's own input is added
        // and the erasure filter drops its erased rows.
        if bucket.set_holds_a_replaced_object(rkey, record, token, out)? {
            return Ok(None);
        }
        record
            .parts
            .iter()
            .map(|part| build_rewrite_l1_segment_ref(record, part, rkey))
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    /// Whether the token's `(shard, ingest_hour)` bucket is tombstoned. A
    /// bucket in `tombstoned_buckets` (the window listing saw it, or an
    /// earlier token of this resolve read its tombstone key) is answered
    /// from there; otherwise one GET of its fixed tombstone key decides, and
    /// is recorded there. NotFound means no tombstone; any other store error
    /// fails the resolve. Observing the tombstone by GET invalidates the
    /// bucket's cached records (ADR-0010 §10), as [`Self::load_token_bucket`]
    /// does.
    async fn token_bucket_tombstoned(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        tombstoned_buckets: &mut TombstonedBuckets,
        accounting: &QueryAccounting,
    ) -> Result<bool, CatalogError> {
        let bucket = (token.shard, token.ingest_hour_bucket);
        if let Some(&tombstoned) = tombstoned_buckets.get(&bucket) {
            return Ok(tombstoned);
        }
        let key =
            keys::retention_tombstone_key(tenant, signal, token.shard, token.ingest_hour_bucket)?;
        let tombstoned = match self.guarded_get(&key, GetRange::Full, accounting).await {
            Ok(_) => true,
            Err(StoreError::NotFound) => false,
            Err(e) => return Err(CatalogError::Store(e)),
        };
        if tombstoned {
            let prefix = keys::commit_shard_hour_prefix(
                tenant,
                signal,
                token.shard,
                token.ingest_hour_bucket,
            )?;
            self.invalidate_bucket_cache(tenant, &prefix);
        }
        tombstoned_buckets.insert(bucket, tombstoned);
        Ok(tombstoned)
    }

    /// LIST the token's `(shard, ingest_hour)` bucket and load its compaction
    /// and rewrite records, or `None` when the bucket is tombstoned. Observing
    /// the tombstone invalidates the bucket's cached records (ADR-0010 §10),
    /// same as the listing path. A rewrite (ADR-0064 decision 3) supersedes
    /// inputs exactly as compaction does, so both kinds are loaded.
    async fn load_token_bucket(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        accounting: &QueryAccounting,
    ) -> Result<Option<TokenBucketRecords>, CatalogError> {
        let prefix =
            keys::commit_shard_hour_prefix(tenant, signal, token.shard, token.ingest_hour_bucket)?;
        let objects = self.guarded_list_all(tenant, &prefix, accounting).await?;
        let mut compaction_keys: Vec<String> = Vec::new();
        let mut rewrite_keys: Vec<String> = Vec::new();
        for meta in objects {
            match keys::partition_bucket_entry(&meta.key)? {
                BucketEntry::Tombstone(_) => {
                    self.invalidate_bucket_cache(tenant, &prefix);
                    return Ok(None);
                }
                BucketEntry::CompactionRecord(_) => compaction_keys.push(meta.key),
                BucketEntry::RewriteRecord(_) => rewrite_keys.push(meta.key),
                BucketEntry::CommitRecord(_) => {}
            }
        }
        let mut compaction_records: Vec<(String, Arc<CompactionRecord>)> = Vec::new();
        for ckey in compaction_keys {
            let record = self
                .load_and_validate_compaction(tenant, signal, token.shard, &ckey, accounting)
                .await?;
            compaction_records.push((ckey, record));
        }
        let mut rewrite_records: Vec<(String, Arc<RewriteRecord>)> = Vec::new();
        for rkey in rewrite_keys {
            let record = self
                .load_and_validate_rewrite(tenant, signal, token.shard, &rkey, accounting)
                .await?;
            rewrite_records.push((rkey, record));
        }
        Ok(Some(TokenBucketRecords {
            prefix,
            compaction_records,
            rewrite_records,
        }))
    }

    /// Token fallback when the exact commit-record GET returned NotFound
    /// after its retry (docs/catalog-and-mvcc.md step 5). The token fully
    /// determines its (shard, ingest_hour) bucket, but not the
    /// `input_set_hash16` a compaction record's key embeds, so this LISTs the
    /// bucket to discover its compaction records and tombstone:
    ///
    /// - Tombstone present: satisfied with zero segments (the data was
    ///   retired, not lost).
    /// - The set already serves the token's rows ([`set_serves_token_rows`]):
    ///   satisfied with nothing added.
    /// - The token's writer identity found in a compaction record's input
    ///   list: satisfied via that record's parts (all of them; the token's
    ///   data is somewhere among them, and read-your-write ignores event
    ///   range just as the L0 exact-token path does).
    /// - A live rewrite whose effective inputs name the token: its parts.
    /// - Otherwise, the set serves every live rewrite whose chain reaches a
    ///   record no longer listed (at least one): satisfied with nothing added.
    /// - None of these: `unsatisfiable token`, unchanged.
    async fn resolve_min_token_fallback(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        out: &mut HashMap<String, SegmentRef>,
        origin_by_key: &mut HashMap<String, SegmentOrigin>,
        accounting: &QueryAccounting,
    ) -> Result<(), CatalogError> {
        let Some(bucket) = self
            .load_token_bucket(tenant, signal, token, accounting)
            .await?
        else {
            // Satisfied with zero segments (ADR-0019 decision 3).
            self.assert_token_never_stale(tenant, signal, token, false, "tombstoned")
                .await;
            return Ok(());
        };
        // A set built from a cached HEAD can still hold the token's swept
        // input, or a replacement's part: a replacement's parts added beside
        // it would serve the token's rows twice.
        if set_serves_token_rows(&bucket, token, out)? {
            self.assert_token_never_stale(tenant, signal, token, false, "served by the set")
                .await;
            return Ok(());
        }
        let token_identity = token_identity(token);
        let TokenBucketSupersession {
            non_authoritative,
            superseded_records,
        } = bucket.supersession()?;

        // Third and last classifier that resolves rewrite supersession; it
        // raises the sibling alarm for the same reason the other two do.
        self.check_rewrite_siblings(
            token.shard,
            token.ingest_hour_bucket,
            &bucket.rewrite_records,
            &superseded_records,
        );

        // A live compaction record whose inputs cover the token: serve its parts.
        for (ckey, record) in &bucket.compaction_records {
            if superseded_records.contains(ckey) || non_authoritative.contains(ckey) {
                continue;
            }
            if names_input(&record.inputs, &token_identity) {
                self.assert_token_never_stale(
                    tenant,
                    signal,
                    token,
                    false,
                    "superseded by compaction",
                )
                .await;
                for part in &record.parts {
                    let segment_ref = build_l1_segment_ref(record, part, ckey)?;
                    if !out.contains_key(&segment_ref.data_object_key) {
                        origin_by_key.insert(
                            segment_ref.data_object_key.clone(),
                            SegmentOrigin::TokenResolved,
                        );
                    }
                    out.entry(segment_ref.data_object_key.clone())
                        .or_insert(segment_ref);
                }
                return Ok(());
            }
        }

        // A live rewrite record whose effective inputs (its own, or chased
        // through `superseded_record_key`) cover the token: serve its erased
        // output parts. This is the read-your-write answer after an erasure
        // rewrite absorbed the token's flush.
        if let Some((rkey, record)) =
            bucket.live_rewrite_naming(&superseded_records, &token_identity)?
        {
            self.assert_token_never_stale(tenant, signal, token, false, "superseded by rewrite")
                .await;
            // Judged unreachable in #4428: the superseded-input sweep holds a
            // rewrite's whole chain group while HEAD names any of it. A set
            // that cannot be judged evaluates nothing.
            ravel_invariant::inv_always_if_known!(
                bucket
                    .set_holds_a_replaced_object(rkey, record, token, out)
                    .ok()
                    .map(|held| !held),
                "commit: a swept-token fallback never adds a rewrite's parts beside an object the rewrite replaced",
                rewrite_fallback_details(tenant, signal, token, out.len())
            );
            for part in &record.parts {
                let segment_ref = build_rewrite_l1_segment_ref(record, part, rkey)?;
                if !out.contains_key(&segment_ref.data_object_key) {
                    origin_by_key.insert(
                        segment_ref.data_object_key.clone(),
                        SegmentOrigin::TokenResolved,
                    );
                }
                out.entry(segment_ref.data_object_key.clone())
                    .or_insert(segment_ref);
            }
            return Ok(());
        }

        // A rewrite chain that reaches a record no longer in the bucket has
        // lost that record's input identities, so the token's rows can sit in
        // a live rewrite that no longer names it. When the set serves every
        // such rewrite, it serves the token's rows whichever one holds them.
        if bucket.every_truncated_rewrite_served(&superseded_records, out)? {
            self.assert_token_never_stale(tenant, signal, token, false, "served by the set")
                .await;
            return Ok(());
        }

        self.assert_token_never_stale(tenant, signal, token, true, "unsatisfiable")
            .await;
        Err(unsatisfiable_token(token))
    }

    /// Asserts TokenNeverServesStale for a token whose answer claims its record
    /// is absent (`reason` names which: tombstoned, superseded, unsatisfiable).
    /// [`token_record_absent`](Self::token_record_absent) returns `None` when it
    /// could not construct a key, and that evaluates nothing rather than reading
    /// an unconstructable key as a present record; the outer `inv_sometimes!`
    /// keeps the whole evidence read inside an assertion the default build
    /// compiles out.
    #[allow(dead_code)]
    async fn assert_token_never_stale(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        nor_tombstone: bool,
        reason: &str,
    ) {
        let _ = (tenant, signal, token, nor_tombstone, reason);
        ravel_invariant::inv_sometimes!(
            match self
                .token_record_absent(tenant, signal, token, nor_tombstone)
                .await
            {
                Some(record_absent) => {
                    ravel_invariant::inv_always!(
                        record_absent,
                        "commit: a commit token never resolves to a stale answer",
                        token_answer_details(tenant, signal, token, reason)
                    );
                    true
                }
                None => false,
            },
            "commit: a commit token's stale-answer evidence read evaluated",
            token_answer_details(tenant, signal, token, reason)
        );
    }

    /// Whether the commit record `token` names is absent from the store,
    /// and, with `nor_tombstone`, its bucket's retention tombstone too: what
    /// a tombstoned, superseded or unsatisfiable answer for a token whose
    /// record was not found claims. Raw HEADs, outside the query's
    /// accounting; a read error other than NotFound is no evidence of
    /// presence and passes. `None` when a key could not be constructed, which
    /// is no evidence either way and evaluates nothing, as the HEAD-error arm
    /// of a flush's abandoned-key recheck does. Only an invariant condition
    /// calls this, and the default build compiles it out.
    #[allow(dead_code)]
    async fn token_record_absent(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        nor_tombstone: bool,
    ) -> Option<bool> {
        let Ok(commit_key) = keys::commit_key_for_token(tenant, signal, token) else {
            return None;
        };
        if self.store().head(&commit_key).await.is_ok() {
            return Some(false);
        }
        if !nor_tombstone {
            return Some(true);
        }
        let Ok(tombstone_key) =
            keys::retention_tombstone_key(tenant, signal, token.shard, token.ingest_hour_bucket)
        else {
            return None;
        };
        Some(self.store().head(&tombstone_key).await.is_err())
    }

    /// Asserts TokenResolvesAcrossReshards for a token the resolve refused as
    /// unsatisfiable: a fresh HEAD of the token's exact commit key, outside
    /// the query's accounting, must find no record. A HEAD that fails other
    /// than NotFound, or a key that cannot be built, evaluates nothing.
    async fn assert_token_resolves_across_reshards(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
    ) {
        let record_absent = match keys::commit_key_for_token(tenant, signal, token) {
            Ok(key) => match self.store().head(&key).await {
                Ok(_) => Some(false),
                Err(StoreError::NotFound) => Some(true),
                Err(_) => None,
            },
            Err(_) => None,
        };
        let _ = &record_absent;
        ravel_invariant::inv_always_if_known!(
            record_absent,
            "resharding: a commit token whose record is durable resolves across a reshard",
            token_answer_details(tenant, signal, token, "unsatisfiable")
        );
    }

    /// Whether `out` serves the rows of a token whose commit record is
    /// present, once the token step has run for it: `out` holds the token's
    /// own level-0 object, or the bucket's fresh reads
    /// ([`token_rows_served_in_bucket`](Self::token_rows_served_in_bucket))
    /// show the rows served or the step's evidence gone. Those reads race
    /// [`EVIDENCE_HEAD_TIMEOUT`](ravel_commit::publish::EVIDENCE_HEAD_TIMEOUT)
    /// and pass on expiry: a slow store is no evidence of a stale answer.
    /// Only an invariant condition calls this, and the default build compiles
    /// it out.
    #[allow(dead_code)]
    async fn token_rows_served(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        out: &HashMap<String, SegmentRef>,
    ) -> bool {
        let own_object = out.values().any(|segment| {
            segment.level == SegmentLevel::L0
                && segment.shard == token.shard
                && segment.ingest_hour_bucket == token.ingest_hour_bucket
                && segment.writer_id == token.writer_id
                && segment.writer_epoch == token.epoch
                && segment.writer_seq == token.seq
        });
        if own_object {
            return true;
        }
        tokio::time::timeout(
            ravel_commit::publish::EVIDENCE_HEAD_TIMEOUT,
            self.token_rows_served_in_bucket(tenant, signal, token, out),
        )
        .await
        .unwrap_or(true)
    }

    /// The bucket half of [`token_rows_served`](Self::token_rows_served),
    /// from one fresh LIST of the token's bucket and a GET of each
    /// compaction and rewrite record in it, read raw from the store outside
    /// the query's accounting and its record caches. It holds when the bucket
    /// is tombstoned and serves no rows, or a compaction or rewrite record
    /// whose inputs (a rewrite's effective inputs) name the token has an
    /// output part in `out` or has no parts at all (an erasure that removed
    /// every row). A sweep may have deleted what the step decided from
    /// since, so it also holds when the token's own commit record is no
    /// longer listed (retention deletes the tombstone last, once the bucket
    /// is empty), when a listed record is gone by its GET, and when a
    /// rewrite's chain ends at a predecessor no longer listed. A read or
    /// decode error is no evidence of a stale answer and passes.
    #[allow(dead_code)]
    async fn token_rows_served_in_bucket(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        token: &CommitToken,
        out: &HashMap<String, SegmentRef>,
    ) -> bool {
        let Ok(prefix) =
            keys::commit_shard_hour_prefix(tenant, signal, token.shard, token.ingest_hour_bucket)
        else {
            return false;
        };
        let Ok(commit_key) = keys::commit_key_for_token(tenant, signal, token) else {
            return false;
        };
        let Ok(objects) = ravel_object_store::list_all(self.store(), &prefix).await else {
            return true;
        };
        let mut bucket = TokenBucketRecords {
            prefix,
            compaction_records: Vec::new(),
            rewrite_records: Vec::new(),
        };
        let mut own_record_listed = false;
        for meta in objects {
            let is_compaction = match keys::partition_bucket_entry(&meta.key) {
                Ok(BucketEntry::Tombstone(_)) => return true,
                Ok(BucketEntry::CompactionRecord(_)) => true,
                Ok(BucketEntry::RewriteRecord(_)) => false,
                Ok(BucketEntry::CommitRecord(_)) => {
                    own_record_listed |= meta.key == commit_key;
                    continue;
                }
                Err(_) => return true,
            };
            let Ok(got) = self.store().get(&meta.key, GetRange::Full).await else {
                return true;
            };
            let data = got.data;
            if is_compaction {
                let Ok(record) = record::decode_compaction(data.as_ref()) else {
                    return true;
                };
                bucket.compaction_records.push((meta.key, Arc::new(record)));
            } else {
                let Ok(record) = erasure::decode_rewrite(data.as_ref()) else {
                    return true;
                };
                bucket.rewrite_records.push((meta.key, Arc::new(record)));
            }
        }
        if !own_record_listed {
            return true;
        }
        let identity = token_identity(token);
        let held =
            |key: Result<String, keys::KeyError>| key.is_ok_and(|key| out.contains_key(&key));
        for (_, record) in &bucket.compaction_records {
            if names_input(&record.inputs, &identity)
                && (record.parts.is_empty()
                    || record
                        .parts
                        .iter()
                        .any(|part| held(keys::reconstruct_l1_part_key(record, part))))
            {
                return true;
            }
        }
        let listed: HashSet<&str> = bucket
            .compaction_records
            .iter()
            .map(|(key, _)| key.as_str())
            .chain(bucket.rewrite_records.iter().map(|(key, _)| key.as_str()))
            .collect();
        for (rkey, record) in &bucket.rewrite_records {
            let Ok((effective_inputs, chain)) = bucket.rewrite_chain(rkey, record) else {
                return true;
            };
            if chain.iter().any(|key| !listed.contains(key.as_str())) {
                return true;
            }
            if effective_inputs.contains(&identity)
                && (record.parts.is_empty()
                    || record
                        .parts
                        .iter()
                        .any(|part| held(keys::reconstruct_rewrite_part_key(record, part))))
            {
                return true;
            }
        }
        false
    }

    /// `pub(crate)`: also called by `fold` to load and validate commit records found by bucket
    /// listing, reusing this cache-first GET+decode+validate path.
    pub(crate) async fn load_and_validate(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Result<Arc<CommitRecord>, CatalogError> {
        if let Some(cached) = self.cache.get(tenant, key, accounting) {
            validate_expected_fields(self, &cached, tenant, signal, shard, key)?;
            return Ok(cached);
        }
        self.fetch_commit_record(tenant, signal, shard, key, accounting)
            .await
            .map(|entry| entry.record)
    }

    /// GET, decode, and validate one commit record and admit it to the
    /// record cache, without consulting the cache first. Returns the decoded
    /// record with `derived: None`: no derivation exists for a record just
    /// fetched, and [`l0_segment_ref`](Self::l0_segment_ref) derives and stores
    /// one when a resolve includes it.
    async fn fetch_commit_record(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        shard: u32,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Result<CachedCommit, CatalogError> {
        let got = self.guarded_get(key, GetRange::Full, accounting).await?;
        let bytes = got.data.len() as u64;
        let record = record::decode(&got.data)?;
        validate_expected_fields(self, &record, tenant, signal, shard, key)?;
        let record = Arc::new(record);
        self.cache.insert(
            *tenant,
            key.to_string(),
            record.clone(),
            bytes,
            self.config.cache_capacity_per_tenant,
            self.config.commit_cache_max_bytes_per_tenant(),
        );
        Ok(CachedCommit {
            record,
            derived: None,
        })
    }
}

/// Deterministic total-order key over a mixed L0/L1 segment set
/// (docs/catalog-and-mvcc.md "Cross-segment duplicate samples" and "Snapshot
/// resolution"). L0 refs keep their exact previous order: the trailing L1
/// discriminator/`input_set_hash`/`part_index` components are constant
/// (0/[0; 32]/0) for every L0 ref, so they never reorder L0-vs-L0. L1 refs
/// carry `writer_epoch`/`writer_seq` == 0 and `writer_id` == nil, so they
/// order by their record's `created_unix_ns` then, past the level tag, by
/// `input_set_hash` then `part_index`.
/// The single implicit generation 0 at `shard_count`, activation hour 0: the
/// generation history of a (tenant, signal) with no reshard, and the fallback
/// a read path uses when provisioning enforcement is off or no provisioning
/// record exists yet (ADR-0052 section 1). `scan_count` over it is
/// `shard_count` for every hour, identical to the pre-ADR-0052 `0..shard_count`
/// fan-out.
fn implicit_generation_zero(shard_count: u32) -> crate::provisioning::ShardGeneration {
    crate::provisioning::ShardGeneration {
        generation: 0,
        shard_count,
        activation_hour: 0,
        appended_unix_ns: 0,
    }
}

fn segment_sort_key(s: &SegmentRef) -> (i64, u64, u64, u32, Uuid, u8, [u8; 32], u32) {
    let (level_tag, input_set_hash, part_index) = match &s.level {
        SegmentLevel::L0 => (0u8, [0u8; 32], 0u32),
        SegmentLevel::L1 {
            input_set_hash,
            part_index,
        } => (1u8, *input_set_hash, *part_index),
    };
    (
        s.created_unix_ns,
        s.writer_epoch,
        s.writer_seq,
        s.shard,
        s.writer_id,
        level_tag,
        input_set_hash,
        part_index,
    )
}

/// What one LIST of a (tenant, signal)'s `del/` prefix found.
struct ErasureState {
    /// Every pending erasure request (`.dreq`), decoded.
    pending: Vec<ErasureRequest>,
    /// Whether a `.done` completion record was listed. A `.dreq` is deleted
    /// only once its `.done` exists, so with neither a `.dreq` nor a `.done`
    /// listed no erasure rewrite can be live without its request pending.
    any_completed: bool,
}

/// Whether each `(shard, ingest_hour)` bucket a resolve has seen is
/// tombstoned, from its window listing or from the present-token step's
/// tombstone GET, so the step reads each bucket's tombstone at most once per
/// resolve and never for a bucket the listing saw.
type TombstonedBuckets = HashMap<(u32, u32), bool>;

/// Every bucket the window listing kept a key of, and whether one of those
/// keys is its tombstone. A bucket it kept no key of is absent, so the
/// present-token step reads that bucket's tombstone key instead.
fn listed_bucket_tombstones(coords: &[((u32, u32), Vec<ListedKey>)]) -> TombstonedBuckets {
    coords
        .iter()
        .map(|(bucket, objects)| {
            let tombstoned = objects
                .iter()
                .any(|listed| matches!(listed.kind, BucketKind::Tombstone));
            (*bucket, tombstoned)
        })
        .collect()
}

/// A token bucket's compaction and rewrite records, as
/// [`Catalog::load_token_bucket`] loaded them.
struct TokenBucketRecords {
    prefix: String,
    compaction_records: Vec<(String, Arc<CompactionRecord>)>,
    rewrite_records: Vec<(String, Arc<RewriteRecord>)>,
}

/// Which of a token bucket's records the token step must not serve.
struct TokenBucketSupersession {
    /// Compaction records a live rewrite dominates or the authoritative
    /// selection excludes.
    non_authoritative: HashSet<String>,
    /// Compaction and rewrite records a live rewrite superseded as a whole.
    superseded_records: HashSet<String>,
}

impl TokenBucketRecords {
    fn supersession(&self) -> Result<TokenBucketSupersession, CatalogError> {
        // Overlapping input sets in this bucket (issue #1171, the same
        // hazard #1070 fixed on the listing path): without this, a token
        // covered by a losing record's inputs is satisfied via that loser's
        // parts even though `process_bucket` never serves them, so a snapshot
        // can carry parts from both overlapping records. Pick one
        // authoritative record per overlap component here too. A superseding
        // record a present one supersedes is excluded the same way, and one a
        // live rewrite dominates is dropped before the selection runs.
        let dominated = erasure_dominated_compaction_records(
            &self.compaction_records,
            &self.rewrite_records,
            &self.prefix,
        )?;
        let candidates: Vec<(&str, &CompactionRecord)> = self
            .compaction_records
            .iter()
            .map(|(k, r)| (k.as_str(), r.as_ref()))
            .filter(|(k, _)| !dominated.contains(k))
            .collect();
        let selection = select_authoritative_compaction_records(&candidates)?;
        let non_authoritative: HashSet<String> = dominated
            .iter()
            .copied()
            .chain(selection.excluded())
            .map(str::to_owned)
            .collect();

        // Which records a live rewrite superseded as a whole (their parts must
        // never be served). No rewrites -> empty set -> exactly the pre-ADR-0064
        // behavior.
        let (compaction_by_key, rewrite_by_key) = self.records_by_key();
        let mut superseded_records: HashSet<String> = HashSet::new();
        let mut discard: HashSet<(String, u64, u64)> = HashSet::new();
        for (rkey, record) in &self.rewrite_records {
            resolve_rewrite_supersession(
                rkey,
                record,
                &self.prefix,
                &compaction_by_key,
                &rewrite_by_key,
                &mut discard,
                &mut superseded_records,
            )?;
        }
        Ok(TokenBucketSupersession {
            non_authoritative,
            superseded_records,
        })
    }

    /// A rewrite's effective inputs: its own, or chased through
    /// `superseded_record_key`.
    fn rewrite_effective_inputs(
        &self,
        rkey: &str,
        record: &RewriteRecord,
    ) -> Result<HashSet<(String, u64, u64)>, CatalogError> {
        self.rewrite_chain(rkey, record)
            .map(|(effective_inputs, _)| effective_inputs)
    }

    /// A rewrite's effective inputs and the keys of the records its
    /// `superseded_record_key` chain replaced as a whole.
    #[allow(clippy::type_complexity)]
    fn rewrite_chain(
        &self,
        rkey: &str,
        record: &RewriteRecord,
    ) -> Result<(HashSet<(String, u64, u64)>, HashSet<String>), CatalogError> {
        let (compaction_by_key, rewrite_by_key) = self.records_by_key();
        let mut effective_inputs: HashSet<(String, u64, u64)> = HashSet::new();
        let mut chain: HashSet<String> = HashSet::new();
        resolve_rewrite_supersession(
            rkey,
            record,
            &self.prefix,
            &compaction_by_key,
            &rewrite_by_key,
            &mut effective_inputs,
            &mut chain,
        )?;
        Ok((effective_inputs, chain))
    }

    /// The first rewrite, in listing order, that no live rewrite superseded
    /// and whose effective inputs hold `identity`: the rewrite the token step
    /// serves for an input, whether its commit record is present or swept.
    fn live_rewrite_naming(
        &self,
        superseded_records: &HashSet<String>,
        identity: &(String, u64, u64),
    ) -> Result<Option<(&str, &RewriteRecord)>, CatalogError> {
        for (rkey, record) in &self.rewrite_records {
            if superseded_records.contains(rkey) {
                continue;
            }
            if self
                .rewrite_effective_inputs(rkey, record)?
                .contains(identity)
            {
                return Ok(Some((rkey, record)));
            }
        }
        Ok(None)
    }

    /// Whether the bucket holds at least one live rewrite whose
    /// `superseded_record_key` chain reaches a record no longer listed, and
    /// `out` holds an output part of every such rewrite (or the rewrite has
    /// no parts: it erased every row).
    fn every_truncated_rewrite_served(
        &self,
        superseded_records: &HashSet<String>,
        out: &HashMap<String, SegmentRef>,
    ) -> Result<bool, CatalogError> {
        let listed: HashSet<&str> = self
            .compaction_records
            .iter()
            .map(|(key, _)| key.as_str())
            .chain(self.rewrite_records.iter().map(|(key, _)| key.as_str()))
            .collect();
        let mut any_truncated = false;
        for (rkey, record) in &self.rewrite_records {
            if superseded_records.contains(rkey) {
                continue;
            }
            let (_, chain) = self.rewrite_chain(rkey, record)?;
            if chain.iter().all(|key| listed.contains(key.as_str())) {
                continue;
            }
            any_truncated = true;
            let mut served = record.parts.is_empty();
            for part in &record.parts {
                served |= out.contains_key(&keys::reconstruct_rewrite_part_key(record, part)?);
            }
            if !served {
                return Ok(false);
            }
        }
        Ok(any_truncated)
    }

    /// Whether `out` holds an object whose rows the rewrite at `rkey` also
    /// serves: a level-0 input of the token's bucket among its effective
    /// inputs, or an output part of a record its chain replaced or of any
    /// other compaction or rewrite record naming one of those inputs.
    fn set_holds_a_replaced_object(
        &self,
        rkey: &str,
        record: &RewriteRecord,
        token: &CommitToken,
        out: &HashMap<String, SegmentRef>,
    ) -> Result<bool, CatalogError> {
        let (effective_inputs, chain) = self.rewrite_chain(rkey, record)?;
        let held_input = out.values().any(|segment| {
            segment.level == SegmentLevel::L0
                && segment.shard == token.shard
                && segment.ingest_hour_bucket == token.ingest_hour_bucket
                && effective_inputs.contains(&(
                    segment.writer_id.to_string(),
                    segment.writer_epoch,
                    segment.writer_seq,
                ))
        });
        if held_input {
            return Ok(true);
        }
        let names_effective_input = |inputs: &[CompactionInputIdentity]| {
            inputs.iter().any(|input| {
                effective_inputs.contains(&(
                    input.writer_id.clone(),
                    input.writer_epoch,
                    input.writer_seq,
                ))
            })
        };
        for (ckey, compaction) in &self.compaction_records {
            if !chain.contains(ckey) && !names_effective_input(&compaction.inputs) {
                continue;
            }
            for part in &compaction.parts {
                if out.contains_key(&keys::reconstruct_l1_part_key(compaction, part)?) {
                    return Ok(true);
                }
            }
        }
        for (other_key, other) in &self.rewrite_records {
            if other_key == rkey {
                continue;
            }
            if !chain.contains(other_key)
                && self
                    .rewrite_effective_inputs(other_key, other)?
                    .is_disjoint(&effective_inputs)
            {
                continue;
            }
            for part in &other.parts {
                if out.contains_key(&keys::reconstruct_rewrite_part_key(other, part)?) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    #[allow(clippy::type_complexity)]
    fn records_by_key(
        &self,
    ) -> (
        HashMap<&str, &CompactionRecord>,
        HashMap<&str, &RewriteRecord>,
    ) {
        (
            self.compaction_records
                .iter()
                .map(|(k, r)| (k.as_str(), r.as_ref()))
                .collect(),
            self.rewrite_records
                .iter()
                .map(|(k, r)| (k.as_str(), r.as_ref()))
                .collect(),
        )
    }
}

fn token_identity(token: &CommitToken) -> (String, u64, u64) {
    (token.writer_id.to_string(), token.epoch, token.seq)
}

/// Whether `out` holds `token`'s level-0 input: the object of the same shard,
/// hour, writer id, writer epoch and writer seq.
fn set_holds_token_input(token: &CommitToken, out: &HashMap<String, SegmentRef>) -> bool {
    out.values().any(|segment| {
        segment.level == SegmentLevel::L0
            && segment.shard == token.shard
            && segment.ingest_hour_bucket == token.ingest_hour_bucket
            && segment.writer_id == token.writer_id
            && segment.writer_epoch == token.epoch
            && segment.writer_seq == token.seq
    })
}

/// Whether `out` already serves the rows of `token`'s level-0 input: it holds
/// that input (same shard, hour, writer id, writer epoch and writer seq), or
/// an output part of a compaction or rewrite record of the token's bucket,
/// live or superseded, that names the input (a rewrite through its effective
/// inputs).
fn set_serves_token_rows(
    bucket: &TokenBucketRecords,
    token: &CommitToken,
    out: &HashMap<String, SegmentRef>,
) -> Result<bool, CatalogError> {
    if set_holds_token_input(token, out) {
        return Ok(true);
    }
    let identity = token_identity(token);
    for (_, record) in &bucket.compaction_records {
        if !names_input(&record.inputs, &identity) {
            continue;
        }
        for part in &record.parts {
            if out.contains_key(&keys::reconstruct_l1_part_key(record, part)?) {
                return Ok(true);
            }
        }
    }
    for (rkey, record) in &bucket.rewrite_records {
        if !bucket
            .rewrite_effective_inputs(rkey, record)?
            .contains(&identity)
        {
            continue;
        }
        for part in &record.parts {
            if out.contains_key(&keys::reconstruct_rewrite_part_key(record, part)?) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn names_input(inputs: &[CompactionInputIdentity], identity: &(String, u64, u64)) -> bool {
    inputs.iter().any(|input| {
        input.writer_id == identity.0
            && input.writer_epoch == identity.1
            && input.writer_seq == identity.2
    })
}

/// Details of a TokenNeverServesStale evaluation; only an invariant
/// assertion reads them.
#[allow(dead_code)]
fn token_answer_details(
    tenant: &TenantHash,
    signal: Signal,
    token: &CommitToken,
    answer: &str,
) -> std::collections::BTreeMap<&'static str, String> {
    std::collections::BTreeMap::from([
        (
            "commit_key",
            keys::commit_key_for_token(tenant, signal, token).unwrap_or_default(),
        ),
        ("token", token.encode()),
        ("answer", answer.to_owned()),
    ])
}

/// Details of a swept-token rewrite-fallback evaluation, `set_len` being the
/// number of objects in the set judged; only an invariant assertion reads
/// them.
#[allow(dead_code)]
fn rewrite_fallback_details(
    tenant: &TenantHash,
    signal: Signal,
    token: &CommitToken,
    set_len: usize,
) -> std::collections::BTreeMap<&'static str, String> {
    std::collections::BTreeMap::from([
        ("tenant", tenant.to_hex()),
        ("signal", format!("{signal:?}")),
        ("shard", token.shard.to_string()),
        ("ingest_hour", token.ingest_hour_bucket.to_string()),
        ("token", token.encode()),
        ("set_len", set_len.to_string()),
    ])
}

fn unsatisfiable_token(token: &CommitToken) -> CatalogError {
    CatalogError::UnsatisfiableToken {
        shard: token.shard,
        writer_id: token.writer_id.to_string(),
        epoch: token.epoch,
        seq: token.seq,
        ingest_hour_bucket: token.ingest_hour_bucket,
    }
}

/// Validate a decoded record's tenant_hash/signal/shard against the
/// (tenant, signal, shard) it was listed or addressed under (ADR-0010 §10:
/// checked on every cache hit and every fresh decode).
///
/// A `tenant_hash` disagreement is an isolation breach (ADR-0050 §2): a
/// commit record listed or addressed under one tenant's prefix that declares
/// another tenant. It is recorded on `ravel_catalog_isolation_breach_total`
/// before the hard `FieldMismatch` is returned, so an operator sees it on the
/// same counter the HEAD and postings breaches increment. The
/// `catalog` handle is threaded in purely to reach that counter; the
/// rejection itself is unchanged.
fn validate_expected_fields(
    catalog: &Catalog,
    record: &CommitRecord,
    tenant: &TenantHash,
    signal: Signal,
    shard: u32,
    key: &str,
) -> Result<(), CatalogError> {
    if record.tenant_hash.as_slice() != tenant.0.as_slice() {
        catalog.record_isolation_breach();
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "tenant_hash",
            expected: tenant.to_hex(),
            actual: format!("{:?}", record.tenant_hash),
        });
    }
    if signal::from_proto(record.signal) != Ok(signal) {
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "signal",
            expected: format!("{signal:?}"),
            actual: format!("{:?}", record.signal),
        });
    }
    if record.shard != shard {
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "shard",
            expected: shard.to_string(),
            actual: record.shard.to_string(),
        });
    }
    Ok(())
}

/// Validate a decoded compaction record's tenant_hash/signal/shard against
/// the (tenant, signal, shard) it was listed or addressed under, and verify
/// its own key reconstructs to the key it was found at (ADR-0010 §7). The
/// compaction-record analog of [`validate_expected_fields`], and like it a
/// `tenant_hash` disagreement is recorded on
/// `ravel_catalog_isolation_breach_total` before the hard `FieldMismatch`
/// (ADR-0050 §2). The `catalog` handle is threaded in purely to reach
/// that counter; the rejection itself is unchanged.
fn validate_compaction_expected_fields(
    catalog: &Catalog,
    record: &CompactionRecord,
    tenant: &TenantHash,
    signal: Signal,
    shard: u32,
    key: &str,
) -> Result<(), CatalogError> {
    if record.tenant_hash.as_slice() != tenant.0.as_slice() {
        catalog.record_isolation_breach();
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "tenant_hash",
            expected: tenant.to_hex(),
            actual: format!("{:?}", record.tenant_hash),
        });
    }
    if signal::from_proto(record.signal) != Ok(signal) {
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "signal",
            expected: format!("{signal:?}"),
            actual: format!("{:?}", record.signal),
        });
    }
    if record.shard != shard {
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "shard",
            expected: shard.to_string(),
            actual: record.shard.to_string(),
        });
    }
    keys::verify_compaction_record_key(record, key).map_err(|source| {
        CatalogError::Reconstruction {
            key: key.to_string(),
            source,
        }
    })?;
    Ok(())
}

/// Validate a decoded rewrite record's tenant_hash/signal/shard against the
/// (tenant, signal, shard) it was listed under, and verify its observed key
/// reconstructs from its own identity fields (ADR-0010 §7). The rewrite-record
/// analog of [`validate_compaction_expected_fields`]; a `tenant_hash`
/// disagreement is recorded on `ravel_catalog_isolation_breach_total` before
/// the hard `FieldMismatch` (ADR-0050 §2).
fn validate_rewrite_expected_fields(
    catalog: &Catalog,
    record: &RewriteRecord,
    tenant: &TenantHash,
    signal: Signal,
    shard: u32,
    key: &str,
) -> Result<(), CatalogError> {
    if record.tenant_hash.as_slice() != tenant.0.as_slice() {
        catalog.record_isolation_breach();
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "tenant_hash",
            expected: tenant.to_hex(),
            actual: format!("{:?}", record.tenant_hash),
        });
    }
    if signal::from_proto(record.signal) != Ok(signal) {
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "signal",
            expected: format!("{signal:?}"),
            actual: format!("{:?}", record.signal),
        });
    }
    if record.shard != shard {
        return Err(CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "shard",
            expected: shard.to_string(),
            actual: record.shard.to_string(),
        });
    }
    keys::verify_rewrite_record_key(record, key).map_err(|source| {
        CatalogError::Reconstruction {
            key: key.to_string(),
            source,
        }
    })?;
    Ok(())
}

/// Build an L1 [`SegmentRef`] from a compaction record and one of its parts,
/// reconstructing the part key from their identity fields (ADR-0010 §7,
/// never a stored string). `observed_ckey` names the compaction record for
/// error messages. The footer of the part object is later verified against
/// these same fields by the reader.
fn build_l1_segment_ref(
    record: &CompactionRecord,
    part: &CompactionPart,
    observed_ckey: &str,
) -> Result<SegmentRef, CatalogError> {
    let data_object_key = keys::reconstruct_l1_part_key(record, part)?;
    let content_hash: [u8; 32] =
        part.content_hash
            .clone()
            .try_into()
            .map_err(|_| CatalogError::FieldMismatch {
                key: observed_ckey.to_string(),
                field: "part content_hash",
                expected: "32 bytes".to_string(),
                actual: format!("{} bytes", part.content_hash.len()),
            })?;
    let input_set_hash: [u8; 32] =
        record
            .input_set_hash
            .clone()
            .try_into()
            .map_err(|_| CatalogError::FieldMismatch {
                key: observed_ckey.to_string(),
                field: "input_set_hash",
                expected: "32 bytes".to_string(),
                actual: format!("{} bytes", record.input_set_hash.len()),
            })?;
    Ok(SegmentRef {
        data_object_key,
        object_size: part.object_size,
        min_event_ts_ns: part.min_event_ts_ns,
        max_event_ts_ns: part.max_event_ts_ns,
        ingest_hour_bucket: record.ingest_hour_bucket,
        sample_count: part.sample_count,
        series_count: part.series_count,
        shard: record.shard,
        content_hash,
        // A part has no writer identity of its own: these are
        // never used for an L1 ref's identity or dedup.
        writer_id: Uuid::nil(),
        writer_epoch: 0,
        writer_seq: 0,
        created_unix_ns: record.created_unix_ns,
        level: SegmentLevel::L1 {
            input_set_hash,
            part_index: part.part_index,
        },
        segment_format_version: part.segment_format_version,
        // ADR-0873 decision 4: a listed L1 part carries its own stamps
        // (CompactionPart field 12), gated against the part's row count.
        declared_column_stats: DeclaredColumnStats::from_validated(
            &ravel_commit::declared_stats::read_compaction_part(part),
        ),
    })
}

/// Maximum length of a `superseded_record_key` chase before the resolver gives
/// up with a typed error (ADR-0064 decision 3, amended), counted in records
/// walked. The same bound applies to a rewrite chain, which may pass through
/// superseding compaction records, and to a chain of superseding compaction
/// records alone (ADR-0066 force 2 amendment). Real chains are one
/// link per erasure batch or re-encode over a bucket and never approach this; a chain this
/// long is corruption or a pathological write pattern, refused rather than
/// looped. Cycles are caught independently by a visited set, so this only
/// bounds acyclic-but-absurd depth.
const MAX_REWRITE_SUPERSESSION_DEPTH: usize = 64;

/// Build an L1-equivalent [`SegmentRef`] from a [`RewriteRecord`] and one of
/// its output parts (ADR-0064 decision 3 point 5: rewrite outputs fold into
/// the snapshot exactly as compaction parts do). The part key is reconstructed
/// from the rewrite's own identity fields (ADR-0010 §7, never a stored
/// string), keyed by the rewrite's `input_set_hash` -- which binds the applied
/// request set (ADR-0064 amendment). The ref carries `SegmentLevel::L1` with
/// that same hash, so it sorts and dedups in the mixed-level snapshot order
/// identically to a compaction part.
fn build_rewrite_l1_segment_ref(
    record: &RewriteRecord,
    part: &CompactionPart,
    observed_rkey: &str,
) -> Result<SegmentRef, CatalogError> {
    let data_object_key = keys::reconstruct_rewrite_part_key(record, part)?;
    let content_hash: [u8; 32] =
        part.content_hash
            .clone()
            .try_into()
            .map_err(|_| CatalogError::FieldMismatch {
                key: observed_rkey.to_string(),
                field: "part content_hash",
                expected: "32 bytes".to_string(),
                actual: format!("{} bytes", part.content_hash.len()),
            })?;
    let input_set_hash: [u8; 32] =
        record
            .input_set_hash
            .clone()
            .try_into()
            .map_err(|_| CatalogError::FieldMismatch {
                key: observed_rkey.to_string(),
                field: "input_set_hash",
                expected: "32 bytes".to_string(),
                actual: format!("{} bytes", record.input_set_hash.len()),
            })?;
    Ok(SegmentRef {
        data_object_key,
        object_size: part.object_size,
        min_event_ts_ns: part.min_event_ts_ns,
        max_event_ts_ns: part.max_event_ts_ns,
        ingest_hour_bucket: record.ingest_hour_bucket,
        sample_count: part.sample_count,
        series_count: part.series_count,
        shard: record.shard,
        content_hash,
        // A part has no writer identity of its own; never used for an L1
        // ref's identity or dedup (see `build_l1_segment_ref`).
        writer_id: Uuid::nil(),
        writer_epoch: 0,
        writer_seq: 0,
        created_unix_ns: record.created_unix_ns,
        level: SegmentLevel::L1 {
            input_set_hash,
            part_index: part.part_index,
        },
        segment_format_version: part.segment_format_version,
        // NEVER carried for a rewrite output (ADR-0873 decision 3): the
        // rewrite dropped rows, so a stamp computed before the drop is stale
        // for the surviving rows. Rewrite writers emit empty stamps today;
        // forcing empty here also refuses a stamped rewrite part from a buggy
        // or future writer until the recompute path lands with its own tests.
        declared_column_stats: DeclaredColumnStats::default(),
    })
}

/// One bucket's compaction records as
/// [`select_authoritative_compaction_records`] resolved them: which records a
/// present superseding record supersedes, which lost their overlap component,
/// and how many records the largest component held once the superseded ones
/// were set aside.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthoritativeSelection<'a> {
    superseded: HashSet<&'a str>,
    losing: HashSet<&'a str>,
    largest_component: usize,
}

impl<'a> AuthoritativeSelection<'a> {
    /// Whether the record at `key` is not authoritative, so its output parts
    /// must be ignored and its inputs do not count as superseded by it.
    pub fn is_excluded(&self, key: &str) -> bool {
        self.superseded.contains(key) || self.losing.contains(key)
    }

    /// Every record key [`Self::is_excluded`] answers `true` for.
    pub fn excluded(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.superseded.iter().chain(self.losing.iter()).copied()
    }

    /// The records a present superseding record names, directly or down a chain
    /// of superseding records.
    pub fn superseded(&self) -> &HashSet<&'a str> {
        &self.superseded
    }

    /// The records that lost their overlap component to another record.
    pub fn losing(&self) -> &HashSet<&'a str> {
        &self.losing
    }

    /// The number of records in the largest overlap component, counted after
    /// the superseded records were excluded: a predecessor and the superseding
    /// record that re-encodes it count as one. Zero for an empty bucket.
    pub fn largest_component(&self) -> usize {
        self.largest_component
    }
}

/// The bucket prefix a record key sits under, for naming a bucket in an error.
fn bucket_label(record_key: &str) -> String {
    match record_key.rsplit_once('/') {
        Some((prefix, _)) => format!("{prefix}/"),
        None => record_key.to_string(),
    }
}

/// A record's input identities, deduplicated.
fn input_identity_set(record: &CompactionRecord) -> HashSet<(&str, u64, u64)> {
    record
        .inputs
        .iter()
        .map(|input| {
            (
                input.writer_id.as_str(),
                input.writer_epoch,
                input.writer_seq,
            )
        })
        .collect()
}

/// Refuse a superseding record whose present predecessor names a different
/// deduplicated input set, as
/// [`CatalogError::CompactionSupersessionInputMismatch`]. Excluding such a
/// predecessor would stop covering an input only it names, and the sweep,
/// whose superseded-input rule ignores rewrite records, could then disagree
/// with the resolver about which inputs are served raw. A predecessor that is not present is
/// not checked.
fn check_version_2_inputs<K, R>(records: &[(K, R)]) -> Result<(), CatalogError>
where
    K: AsRef<str>,
    R: Borrow<CompactionRecord>,
{
    let by_key: HashMap<&str, &CompactionRecord> = records
        .iter()
        .map(|(key, record)| (key.as_ref(), record.borrow()))
        .collect();
    for (key, record) in records {
        let record = record.borrow();
        if record.superseded_record_key.is_empty() {
            continue;
        }
        let Some(predecessor) = by_key.get(record.superseded_record_key.as_str()) else {
            continue;
        };
        if input_identity_set(record) != input_identity_set(predecessor) {
            return Err(CatalogError::CompactionSupersessionInputMismatch {
                key: key.as_ref().to_string(),
                superseded_key: record.superseded_record_key.clone(),
            });
        }
    }
    Ok(())
}

/// The keys of every record in `records` that a present version 2 compaction
/// record names in `superseded_record_key`, following chains of superseding
/// records. A named key that is not present excludes nothing. A present one
/// whose input set differs from the superseding record's is a typed error
/// ([`check_version_2_inputs`]), never an exclusion. Each chain is walked from
/// every superseding record, bounded by [`MAX_REWRITE_SUPERSESSION_DEPTH`]
/// records and checked for a revisit, so a cycle or an over-deep chain is a
/// typed error rather than a guess about which record is live.
fn superseded_by_version_2_records<K, R>(records: &[(K, R)]) -> Result<HashSet<&str>, CatalogError>
where
    K: AsRef<str>,
    R: Borrow<CompactionRecord>,
{
    check_version_2_inputs(records)?;
    let by_key: HashMap<&str, &CompactionRecord> = records
        .iter()
        .map(|(key, record)| (key.as_ref(), record.borrow()))
        .collect();
    let mut superseded: HashSet<&str> = HashSet::new();
    for (start_key, start) in records {
        if start.borrow().superseded_record_key.is_empty() {
            continue;
        }
        let mut visited: HashSet<&str> = HashSet::new();
        let mut current_key: &str = start_key.as_ref();
        let mut current: &CompactionRecord = start.borrow();
        let mut depth = 0usize;
        loop {
            if !visited.insert(current_key) {
                return Err(CatalogError::RewriteSupersessionCycle {
                    key: current_key.to_string(),
                });
            }
            if depth >= MAX_REWRITE_SUPERSESSION_DEPTH {
                return Err(CatalogError::RewriteSupersessionChainTooDeep {
                    bucket: bucket_label(current_key),
                    max: MAX_REWRITE_SUPERSESSION_DEPTH,
                });
            }
            depth += 1;
            let Some((&named_key, &named)) =
                by_key.get_key_value(current.superseded_record_key.as_str())
            else {
                break;
            };
            superseded.insert(named_key);
            current_key = named_key;
            current = named;
        }
    }
    Ok(superseded)
}

/// Version 1 compaction records dropped by the erasure dominance rule, summed
/// over every call of [`erasure_dominated_compaction_records`]: each such
/// record adds one per resolution that reads its bucket. The superseded-input
/// sweep calls [`erasure_dominance`] and does not count. ravel-server renders
/// it as `ravel_catalog_dominated_compaction_records_total`.
static DOMINATED_VERSION_1_RECORDS: AtomicU64 = AtomicU64::new(0);

/// Compaction records [`ErasureDominance::conflicts`] reports, counted the same
/// way: each such record adds one per resolution, however many rewrites it
/// overlaps. ravel-server
/// renders it as `ravel_catalog_erasure_overlap_conflicts_total`.
static ERASURE_OVERLAP_CONFLICTS: AtomicU64 = AtomicU64::new(0);

/// The `(compaction record, rewrite record)` pairs whose conflict has been
/// logged, so a bucket read on every query logs it once. Cleared when it
/// reaches [`CONFLICT_LOG_MEMORY`] entries; the counter counts every sighting.
static CONFLICTS_LOGGED: Mutex<Option<HashSet<(String, String)>>> = Mutex::new(None);

const CONFLICT_LOG_MEMORY: usize = 4096;

/// [`DOMINATED_VERSION_1_RECORDS`], for the `/metrics` renderer.
pub fn dominated_compaction_records_total() -> u64 {
    DOMINATED_VERSION_1_RECORDS.load(Ordering::Relaxed)
}

/// [`ERASURE_OVERLAP_CONFLICTS`], for the `/metrics` renderer.
pub fn erasure_overlap_conflicts_total() -> u64 {
    ERASURE_OVERLAP_CONFLICTS.load(Ordering::Relaxed)
}

/// What [`erasure_dominance`] decided for one bucket.
#[derive(Debug, Default)]
pub struct ErasureDominance<'a> {
    /// Every dominated compaction record, of either version.
    pub dominated: HashSet<&'a str>,
    /// Each version 1 record dominated by coverage, with the key of the live
    /// rewrite record that covers it: the lexicographically smallest one when
    /// several do.
    pub version_1: HashMap<&'a str, String>,
    /// `(compaction record, rewrite record)` for each compaction record, of
    /// either version, that no rewrite's chain names, that is not dominated,
    /// and that shares at least one input with that live rewrite: version 1
    /// records first, then version 2.
    pub conflicts: Vec<(&'a str, String)>,
}

/// The compaction records a live rewrite record dominates
/// (docs/catalog-and-mvcc.md step 3). Every caller drops them before
/// [`select_authoritative_compaction_records`] runs. The selector sees only
/// compaction records, which is why this is a separate step every bucket
/// resolution that has the rewrite records in view calls: snapshot resolution,
/// the token fallback, the index fold, scrub, the erasure completion gate,
/// `migrate`, the superseded-input sweep and the erasure pass's live-record
/// selection.
///
/// See [`erasure_dominance`] for the rule. This wrapper also counts the
/// version 1 records dropped by coverage and the conflicts, and logs each
/// conflict at WARN once per pair.
pub fn erasure_dominated_compaction_records<'a, K, R, RK, RR>(
    compaction_records: &'a [(K, R)],
    rewrite_records: &[(RK, RR)],
    bucket_prefix: &str,
) -> Result<HashSet<&'a str>, CatalogError>
where
    K: AsRef<str>,
    R: Borrow<CompactionRecord>,
    RK: AsRef<str>,
    RR: Borrow<RewriteRecord>,
{
    let outcome = erasure_dominance(compaction_records, rewrite_records, bucket_prefix)?;
    note_erasure_dominance(&outcome, bucket_prefix);
    Ok(outcome.dominated)
}

fn note_erasure_dominance(outcome: &ErasureDominance<'_>, bucket_prefix: &str) {
    DOMINATED_VERSION_1_RECORDS.fetch_add(outcome.version_1.len() as u64, Ordering::Relaxed);
    let conflicting: HashSet<&str> = outcome.conflicts.iter().map(|(key, _)| *key).collect();
    ERASURE_OVERLAP_CONFLICTS.fetch_add(conflicting.len() as u64, Ordering::Relaxed);
    if outcome.conflicts.is_empty() {
        return;
    }
    let mut logged = CONFLICTS_LOGGED.lock();
    let logged = logged.get_or_insert_with(HashSet::new);
    for (compaction_key, rewrite_key) in &outcome.conflicts {
        if logged.len() >= CONFLICT_LOG_MEMORY {
            logged.clear();
        }
        if !logged.insert(((*compaction_key).to_string(), rewrite_key.clone())) {
            continue;
        }
        tracing::warn!(
            bucket = %bucket_prefix,
            compaction_record_key = %compaction_key,
            rewrite_record_key = %rewrite_key,
            "a compaction record shares inputs with a live erasure rewrite that does \
             not cover all of them; it is not dropped, and the bucket may serve rows the \
             rewrite erased or serve rows twice (#4449)"
        );
    }
}

/// The compaction records a live rewrite record dominates
/// (docs/catalog-and-mvcc.md step 3), without the counters and the log line
/// [`erasure_dominated_compaction_records`] adds. A rewrite record is live
/// when no other rewrite's chain names it.
///
/// - A version 1 record (empty `superseded_record_key`) that no rewrite's
///   chain names and whose input identities, a nonempty set, are all among
///   the effective inputs of ONE live rewrite record (the inputs
///   [`resolve_rewrite_supersession`] excludes for that rewrite alone). Such a
///   record and the rewrite were planned over the same inputs, a compaction
///   that published beside the rewrite (ADR-1029, the 2026-11-21 amendment),
///   and the rewrite's parts carry every row of those inputs but the erased
///   ones. Coverage is per rewrite: inputs covered only by the union of two
///   rewrites are not.
/// - A superseding record whose predecessor a rewrite record in the same bucket
///   supersedes, directly or through its chain, or whose predecessor is itself
///   dominated. Its parts are a re-encode of the pre-erasure predecessor and
///   may still hold an erased subject.
///
/// A record of either version that no rewrite's chain names, that is not
/// dominated, and that shares an input with a live rewrite is a conflict,
/// reported in [`ErasureDominance::conflicts`] and otherwise left to the
/// selector. A superseding record carries its predecessor's inputs, so one that
/// re-encodes a conflicting version 1 record conflicts too, and goes on
/// conflicting once a sweep has removed that predecessor.
///
/// The predecessor need not be present: once a sweep has removed it, the
/// rewrite still names it, and the superseding record stays dominated. The
/// rewrite chains are resolved with [`resolve_rewrite_supersession`], so a
/// cyclic or over-deep chain is the same typed error resolution returns;
/// `bucket_prefix` names the bucket in it. A superseding record whose present
/// predecessor names a different input set is refused here too
/// ([`check_version_2_inputs`]): the selector never sees a dominated record,
/// so without this check a mismatch would pass whenever a rewrite names the
/// predecessor.
pub fn erasure_dominance<'a, K, R, RK, RR>(
    compaction_records: &'a [(K, R)],
    rewrite_records: &[(RK, RR)],
    bucket_prefix: &str,
) -> Result<ErasureDominance<'a>, CatalogError>
where
    K: AsRef<str>,
    R: Borrow<CompactionRecord>,
    RK: AsRef<str>,
    RR: Borrow<RewriteRecord>,
{
    let mut outcome = ErasureDominance::default();
    if rewrite_records.is_empty() || compaction_records.is_empty() {
        return Ok(outcome);
    }
    check_version_2_inputs(compaction_records)?;
    let compaction_by_key: HashMap<&str, &CompactionRecord> = compaction_records
        .iter()
        .map(|(key, record)| (key.as_ref(), record.borrow()))
        .collect();
    let rewrite_by_key: HashMap<&str, &RewriteRecord> = rewrite_records
        .iter()
        .map(|(key, record)| (key.as_ref(), record.borrow()))
        .collect();
    let mut rewrite_superseded: HashSet<String> = HashSet::new();
    let mut effective: Vec<RewriteInputs<'_>> = Vec::with_capacity(rewrite_records.len());
    for (key, record) in rewrite_records {
        let mut inputs: HashSet<(String, u64, u64)> = HashSet::new();
        resolve_rewrite_supersession(
            key.as_ref(),
            record.borrow(),
            bucket_prefix,
            &compaction_by_key,
            &rewrite_by_key,
            &mut inputs,
            &mut rewrite_superseded,
        )?;
        effective.push((key.as_ref(), inputs));
    }
    let mut live_rewrites: Vec<RewriteInputs<'_>> = effective
        .into_iter()
        .filter(|(key, _)| !rewrite_superseded.contains(*key))
        .collect();
    live_rewrites.sort_by(|a, b| a.0.cmp(b.0));

    for (key, record) in compaction_records {
        let key = key.as_ref();
        let record = record.borrow();
        if !record.superseded_record_key.is_empty()
            || record.inputs.is_empty()
            || rewrite_superseded.contains(key)
        {
            continue;
        }
        let identities: Vec<(String, u64, u64)> = record
            .inputs
            .iter()
            .map(|input| {
                (
                    input.writer_id.clone(),
                    input.writer_epoch,
                    input.writer_seq,
                )
            })
            .collect();
        let covering = live_rewrites
            .iter()
            .find(|(_, inputs)| identities.iter().all(|id| inputs.contains(id)));
        if let Some((rewrite_key, _)) = covering {
            outcome.dominated.insert(key);
            outcome.version_1.insert(key, (*rewrite_key).to_string());
            continue;
        }
        for (rewrite_key, inputs) in &live_rewrites {
            if identities.iter().any(|id| inputs.contains(id)) {
                outcome.conflicts.push((key, (*rewrite_key).to_string()));
            }
        }
    }

    // Each round marks at least one more record or ends the loop, so this runs
    // at most `compaction_records.len()` rounds whatever the chain shape.
    loop {
        let before = outcome.dominated.len();
        for (key, record) in compaction_records {
            let key = key.as_ref();
            let named = record.borrow().superseded_record_key.as_str();
            if named.is_empty() || outcome.dominated.contains(key) {
                continue;
            }
            if rewrite_superseded.contains(named) || outcome.dominated.contains(named) {
                outcome.dominated.insert(key);
            }
        }
        if outcome.dominated.len() == before {
            break;
        }
    }

    for (key, record) in compaction_records {
        let key = key.as_ref();
        let record = record.borrow();
        if record.superseded_record_key.is_empty()
            || outcome.dominated.contains(key)
            || rewrite_superseded.contains(key)
        {
            continue;
        }
        let identities: Vec<(String, u64, u64)> = record
            .inputs
            .iter()
            .map(|input| {
                (
                    input.writer_id.clone(),
                    input.writer_epoch,
                    input.writer_seq,
                )
            })
            .collect();
        for (rewrite_key, inputs) in &live_rewrites {
            if identities.iter().any(|id| inputs.contains(id)) {
                outcome.conflicts.push((key, (*rewrite_key).to_string()));
            }
        }
    }
    Ok(outcome)
}

/// Select one authoritative compaction record per *overlap component* of a
/// bucket, reporting the records whose output parts must be IGNORED. Shared by
/// snapshot resolution (`process_bucket`), the token fallback, the index fold
/// (`classify_bucket`), the superseded-input sweep, scrub, `migrate` and the
/// erasure completion gate, so every one of them derives identical bucket
/// state.
///
/// Supersession is applied first. A superseding record names, in
/// `superseded_record_key`, the record it re-encodes; every present record so
/// named is excluded before any component is formed, following chains of
/// superseding records (see [`superseded_by_version_2_records`] for the bound,
/// the cycle check and the input-equality check, whose failures are this
/// function's only errors). Left in, a
/// predecessor and its successor would share every input, form one component,
/// and the tie-break below could keep the predecessor. A superseding record whose
/// own predecessor a rewrite record supersedes is removed by the caller before
/// this runs ([`erasure_dominated_compaction_records`]).
///
/// Two compaction records are in conflict when their input sets overlap (share
/// at least one L0 input identity). Query-time dedup by `(series_id, ts)`
/// collapses such an overlap for metrics, but logs and spans have no
/// query-time dedup, so serving both records' parts returns the overlapping
/// rows twice. Records connected transitively by overlap form one component;
/// within each component of two or more records exactly one stays
/// authoritative and the rest are losers. A record overlapping no other
/// (a singleton component) is not in conflict and stays authoritative, so
/// disjoint records keep today's behaviour (both served).
///
/// Tie-break, in order: the LARGEST input set (the count of distinct input
/// identities the record names), then the lexicographically smallest
/// `input_set_hash`, then the record key. Preferring the maximal set is what
/// keeps as much of the bucket as possible inside compacted parts: a record
/// whose input set is a strict superset of another's always wins, so a
/// superset/subset pair leaves no input outside the winner at all. The two
/// fallbacks make the order total; `input_set_hash` is a collision-resistant
/// digest of the record's input identity set, and the key is the impossible
/// exact-hash tie. Every term is a pure function of the record bytes, so every
/// replica, the index fold, the sweep, and the erasure completion gate compute
/// the same winner, with no dependence on wall-clock, listing order, or which
/// compactor won the race.
///
/// Coverage (why dropping a loser's parts loses no data): a loser `L` shares a
/// component with its winner `W`. Each of `L`'s inputs is either also an input
/// of `W` (served inside `W`'s parts) or named by no authoritative record in
/// the bucket (served as a raw L0 segment by the caller's unlisted-L0 pass) --
/// it cannot be an input of another component's winner, since a shared input
/// would have merged the two components. So every L0 input of the bucket is
/// served exactly once: inside exactly one authoritative record's parts, or as
/// one raw L0 segment. A loser-only input therefore stays load-bearing, which
/// is why the sweep treats an input as superseded only where an authoritative
/// record names it, and why the erasure completion gate keeps such an input in
/// its live view.
pub fn select_authoritative_compaction_records<K, R>(
    records: &[(K, R)],
) -> Result<AuthoritativeSelection<'_>, CatalogError>
where
    K: AsRef<str>,
    R: Borrow<CompactionRecord>,
{
    let superseded = superseded_by_version_2_records(records)?;
    let live: Vec<(&str, &CompactionRecord)> = records
        .iter()
        .map(|(key, record)| (key.as_ref(), record.borrow()))
        .filter(|(key, _)| !superseded.contains(key))
        .collect();
    if live.len() < 2 {
        return Ok(AuthoritativeSelection {
            superseded,
            losing: HashSet::new(),
            largest_component: live.len(),
        });
    }
    // Each record's input identities, deduplicated once: the union-find below
    // walks them, and the tie-break counts them. A malformed record naming the
    // same input twice must not thereby claim a larger set.
    let identities: Vec<HashSet<(&str, u64, u64)>> = live
        .iter()
        .map(|(_key, record)| input_identity_set(record))
        .collect();

    // Union-find over record indices: union two records whenever they name the
    // same input identity, so a component is a maximal set of records linked by
    // input-set overlap.
    let mut parent: Vec<usize> = (0..live.len()).collect();
    fn find(parent: &mut [usize], mut x: usize) -> usize {
        while parent[x] != x {
            parent[x] = parent[parent[x]];
            x = parent[x];
        }
        x
    }
    let mut owner: HashMap<(&str, u64, u64), usize> = HashMap::new();
    for (i, inputs) in identities.iter().enumerate() {
        for identity in inputs {
            if let Some(&j) = owner.get(identity) {
                let rj = find(&mut parent, j);
                let ri = find(&mut parent, i);
                if ri != rj {
                    parent[ri] = rj;
                }
            } else {
                owner.insert(*identity, i);
            }
        }
    }

    // Group record indices by component root.
    let mut components: HashMap<usize, Vec<usize>> = HashMap::new();
    for i in 0..live.len() {
        let root = find(&mut parent, i);
        components.entry(root).or_default().push(i);
    }

    // Within each multi-record component keep the maximal-input-set record;
    // every other record in that component is a loser.
    let mut losing: HashSet<&str> = HashSet::new();
    let mut largest_component = 0usize;
    for members in components.values() {
        largest_component = largest_component.max(members.len());
        if members.len() < 2 {
            continue;
        }
        if let Some(&winner) = members.iter().min_by(|&&a, &&b| {
            identities[b]
                .len()
                .cmp(&identities[a].len())
                .then_with(|| live[a].1.input_set_hash.cmp(&live[b].1.input_set_hash))
                .then_with(|| live[a].0.cmp(live[b].0))
        }) {
            for &m in members {
                if m != winner {
                    losing.insert(live[m].0);
                }
            }
        }
    }
    Ok(AuthoritativeSelection {
        superseded,
        losing,
        largest_component,
    })
}

/// Resolve one rewrite record's supersession into the two unified exclusion
/// sets shared with the compaction path (ADR-0064 decision 3, amended). Used
/// by both snapshot resolution (`process_bucket`) and the index fold
/// (`fold.rs`), which must derive identical bucket state.
///
/// - `excluded` gains the rewrite's *effective* L0 input identities: its own
///   `inputs` when set, or -- when `superseded_record_key` is set instead --
///   the inputs of the compaction/rewrite record it names, chased through any
///   rewrite-of-a-rewrite chain until a record with `inputs` set directly is
///   reached. A superseding compaction record on the chain is a link: the chase
///   continues to the record it names.
/// - `superseded_records` gains the key of every compaction/rewrite record a
///   rewrite superseded as a whole, so the caller can exclude that record's
///   output parts (overlap harmlessness does not hold across a rewrite).
///
/// The named predecessor is looked up among the bucket's already-loaded
/// records. A predecessor absent from the live listing (already swept) simply
/// ends the chase: its parts and inputs are no longer live, so there is
/// nothing further to exclude. A chain that revisits a key (cycle) or exceeds
/// [`MAX_REWRITE_SUPERSESSION_DEPTH`] is a typed error, never a hang. Both
/// `decode_rewrite` and `validate_rewrite` already guarantee each record has
/// exactly one of `inputs`/`superseded_record_key` set and that the key parses
/// and names this same bucket, so this walk trusts those invariants.
#[allow(clippy::too_many_arguments)]
/// Resolve one rewrite record's supersession chain into the two exclusion sets
/// a snapshot resolve uses (ADR-0064 decision 3, amended). `excluded` gains the
/// rewrite's effective L0 input identities (its own `inputs`, or those reached
/// by chasing `superseded_record_key`); `superseded_records` gains the keys of
/// any compaction/rewrite record a rewrite superseded as a whole, whose output
/// parts must therefore be excluded (overlap harmlessness does NOT hold across
/// a rewrite). The chase is bounded ([`MAX_REWRITE_SUPERSESSION_DEPTH`]) and
/// cycle-checked; an over-deep or cyclic chain is a typed error, never a hang.
///
/// Exposed for the erasure completion check in `ravel-maintain`: ADR-0064 §4
/// requires the rewrite pass to derive "is this
/// bucket's contribution current" through the SAME supersession logic a
/// snapshot resolve and the fold use -- not a bucket LIST resolved in
/// isolation, and not `ravel-maintain`'s own one-hop `resolve_live_record`,
/// which cannot see an L0 input the query still serves because this chain
/// failed to exclude it (the absent-predecessor / partial-input case §4 names).
/// Routing completion through this exact function is what makes a `.done`
/// impossible to write while a resolvable snapshot still serves the subject.
///
/// It follows a version 2 compaction link but does not check that the version
/// 2 record's inputs equal its predecessor's; a caller must also run
/// [`erasure_dominated_compaction_records`] or
/// [`select_authoritative_compaction_records`] over the bucket, which do.
pub fn resolve_rewrite_supersession(
    start_key: &str,
    start_record: &RewriteRecord,
    bucket_prefix: &str,
    compaction_by_key: &HashMap<&str, &CompactionRecord>,
    rewrite_by_key: &HashMap<&str, &RewriteRecord>,
    excluded: &mut HashSet<(String, u64, u64)>,
    superseded_records: &mut HashSet<String>,
) -> Result<(), CatalogError> {
    #[derive(Clone, Copy)]
    enum Link<'r> {
        Rewrite(&'r RewriteRecord),
        Compaction(&'r CompactionRecord),
    }
    let mut visited: HashSet<String> = HashSet::new();
    let mut current_key = start_key.to_string();
    let mut current = Link::Rewrite(start_record);
    let mut depth = 0usize;
    loop {
        if !visited.insert(current_key.clone()) {
            return Err(CatalogError::RewriteSupersessionCycle { key: current_key });
        }
        // `>=`, not `>`: at most `MAX_REWRITE_SUPERSESSION_DEPTH` records are
        // ever processed by this loop (depth counts records already visited
        // when this check runs, before the current one), matching the
        // constant's own "maximum length of a chase" doc exactly rather than
        // allowing one extra hop past it.
        if depth >= MAX_REWRITE_SUPERSESSION_DEPTH {
            return Err(CatalogError::RewriteSupersessionChainTooDeep {
                bucket: bucket_prefix.to_string(),
                max: MAX_REWRITE_SUPERSESSION_DEPTH,
            });
        }
        depth += 1;

        let superseded_key = match current {
            Link::Rewrite(rewrite) => {
                // Direct-inputs case: terminal. Exclude the raw L0/L1
                // identities.
                if !rewrite.inputs.is_empty() {
                    for input in &rewrite.inputs {
                        excluded.insert((
                            input.writer_id.clone(),
                            input.writer_epoch,
                            input.writer_seq,
                        ));
                    }
                    return Ok(());
                }
                rewrite.superseded_record_key.as_str()
            }
            // A superseding compaction record is a link, not an end: it
            // re-encodes the record it names, whose parts the rewrite also
            // superseded.
            Link::Compaction(compaction) => compaction.superseded_record_key.as_str(),
        };

        // Superseded-record case: the whole named record's output is
        // superseded, so its parts must be excluded.
        superseded_records.insert(superseded_key.to_string());

        if let Some(comp) = compaction_by_key.get(superseded_key) {
            // Exclude its L0 inputs; its parts are already excluded via
            // `superseded_records`. A version 1 record ends the chain; a
            // superseding record's predecessor is chased next.
            for input in &comp.inputs {
                excluded.insert((
                    input.writer_id.clone(),
                    input.writer_epoch,
                    input.writer_seq,
                ));
            }
            if comp.superseded_record_key.is_empty() {
                return Ok(());
            }
            current = Link::Compaction(comp);
        } else if let Some(next) = rewrite_by_key.get(superseded_key) {
            // A prior rewrite record: chase it (rewrite-of-a-rewrite).
            current = Link::Rewrite(next);
        } else {
            // Named predecessor is not live in this bucket (already swept):
            // its inputs and parts are gone, so nothing more to exclude.
            return Ok(());
        }
        current_key = superseded_key.to_string();
    }
}

/// Every resolve-path decode reserves through the catalog, so a refusal takes
/// the decoded-output caches' evict-then-retry pass wherever it is raised. The
/// part and postings paths call the inherent
/// [`Catalog::reserve_decoded`] directly; the column-statistics path
/// ([`crate::column_stats_resolve::fetch_stats_object`]) reaches it through
/// this trait, since it is a free function with no `Catalog` of its own
/// (issue #2107).
impl crate::charged::DecodeReserver for Catalog {
    fn reserve_decoded(
        &self,
        declared: u64,
        ceiling: u64,
    ) -> Result<ravel_memory::Reservation, ravel_memory::MemoryExhausted> {
        Catalog::reserve_decoded(self, declared, ceiling)
    }

    fn owned(&self) -> Box<dyn crate::charged::DecodeReserver + Send> {
        Box::new(self.decode_reserve_handle())
    }
}

/// [`Catalog::reserve_decoded`] detached from the catalog: the same budget,
/// caches and retry counter, held by `Arc` so a decode job running off the
/// caller's task can reserve through it.
struct CatalogDecodeReserver {
    budget: Arc<ravel_memory::MemoryBudget>,
    decoded: Arc<DecodedCaches>,
    retries: Arc<AtomicU64>,
}

impl crate::charged::DecodeReserver for CatalogDecodeReserver {
    fn reserve_decoded(
        &self,
        declared: u64,
        ceiling: u64,
    ) -> Result<ravel_memory::Reservation, ravel_memory::MemoryExhausted> {
        reserve_decoded_evicting(
            &self.budget,
            &self.decoded,
            &self.retries,
            declared,
            ceiling,
        )
    }

    fn owned(&self) -> Box<dyn crate::charged::DecodeReserver + Send> {
        Box::new(CatalogDecodeReserver {
            budget: Arc::clone(&self.budget),
            decoded: Arc::clone(&self.decoded),
            retries: Arc::clone(&self.retries),
        })
    }
}

/// The body of [`Catalog::reserve_decoded`], whose doc is its contract.
fn reserve_decoded_evicting(
    budget: &Arc<ravel_memory::MemoryBudget>,
    decoded: &DecodedCaches,
    retries: &AtomicU64,
    declared: u64,
    ceiling: u64,
) -> Result<ravel_memory::Reservation, ravel_memory::MemoryExhausted> {
    let refusal = match crate::charged::reserve_decoded(budget, declared, ceiling) {
        Ok(reservation) => return Ok(reservation),
        Err(refusal) => refusal,
    };
    // A closed host-memory gate (ADR-2633) refuses every reservation
    // whatever the ledger holds, so giving cached bytes back cannot admit
    // the retry: no pass, no retry, the gate's refusal is the answer.
    if matches!(
        refusal.cause,
        ravel_memory::ExhaustionCause::HostMemory { .. }
    ) {
        return Err(refusal);
    }
    let want = ravel_memory::decoded_charge(declared, ceiling);
    let limit = budget.limit();
    // The test below also refuses this; checking it first skips the two
    // cache locks `reserved_bytes` takes.
    if want > limit {
        return Err(refusal);
    }
    // `held` is read before `reserved`: an entry leaving the caches
    // between the two reads then lowers `reserved` against a `held` that
    // still counts it, which errs toward running the pass.
    let held = decoded.reserved_bytes();
    let held_outside_caches = budget.reserved().saturating_sub(held);
    if held_outside_caches
        .checked_add(want)
        .is_none_or(|total| total > limit)
    {
        return Err(refusal);
    }
    decoded.evict_until_fits(budget, want);
    retries.fetch_add(1, Ordering::Relaxed);
    crate::charged::reserve_decoded(budget, declared, ceiling)
}

/// Derive the `SegmentRef` an L0 commit record resolves to, together with what
/// a later resolve needs to rebuild it without repeating the object-key check
/// or the gated declared-stats read.
fn derive_l0(key: &str, record: &CommitRecord) -> Result<(SegmentRef, L0Derived), CatalogError> {
    let data_object_key =
        keys::verify_object_key(record).map_err(|source| CatalogError::Reconstruction {
            key: key.to_string(),
            source,
        })?;
    let identity = l0_identity(key, record)?;
    // ADR-0873 decision 4: a listed or token-resolved L0 segment carries the
    // stamps of the very record this resolve already read, which is what
    // covers the live tail no fold-built object can reach. The gated read
    // binds the row-count clauses against the record's sample_count.
    let stamps = ravel_commit::declared_stats::read_commit_record(record);
    let derived = L0Derived {
        declared_column_stats: DeclaredColumnStats::from_validated(&stamps),
        dropped_stats: stamps.dropped().len(),
    };
    let segment_ref = l0_ref(
        record,
        data_object_key,
        identity,
        derived.declared_column_stats.clone(),
    );
    Ok((segment_ref, derived))
}

/// Rebuild an L0 record's `SegmentRef` from its stored derivation: the
/// derivation proved the record's `object_key` is its data key, and holds the
/// stamps the gated read kept.
fn rederive_l0(
    key: &str,
    record: &CommitRecord,
    derived: &L0Derived,
) -> Result<SegmentRef, CatalogError> {
    let identity = l0_identity(key, record)?;
    Ok(l0_ref(
        record,
        record.object_key.clone(),
        identity,
        derived.declared_column_stats.clone(),
    ))
}

/// The record's content hash and writer id in their typed forms.
fn l0_identity(key: &str, record: &CommitRecord) -> Result<([u8; 32], Uuid), CatalogError> {
    let content_hash: [u8; 32] =
        record
            .content_hash
            .as_slice()
            .try_into()
            .map_err(|_| CatalogError::FieldMismatch {
                key: key.to_string(),
                field: "content_hash",
                expected: "32 bytes".to_string(),
                actual: format!("{} bytes", record.content_hash.len()),
            })?;
    let writer_id =
        Uuid::parse_str(&record.writer_id).map_err(|_| CatalogError::FieldMismatch {
            key: key.to_string(),
            field: "writer_id",
            expected: "uuid".to_string(),
            actual: record.writer_id.clone(),
        })?;
    Ok((content_hash, writer_id))
}

fn l0_ref(
    record: &CommitRecord,
    data_object_key: String,
    (content_hash, writer_id): ([u8; 32], Uuid),
    declared_column_stats: DeclaredColumnStats,
) -> SegmentRef {
    SegmentRef {
        data_object_key,
        object_size: record.object_size,
        min_event_ts_ns: record.min_event_ts_ns,
        max_event_ts_ns: record.max_event_ts_ns,
        ingest_hour_bucket: record.ingest_hour_bucket,
        sample_count: record.sample_count,
        series_count: record.series_count,
        shard: record.shard,
        content_hash,
        writer_id,
        writer_epoch: record.writer_epoch,
        writer_seq: record.writer_seq,
        created_unix_ns: record.created_unix_ns,
        level: SegmentLevel::L0,
        segment_format_version: record.segment_format_version,
        declared_column_stats,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::collections::BTreeSet;

    use bytes::Bytes;
    use ravel_commit::publish::{self, RetryPolicy};
    use ravel_commit::record::NewCommitRecord;
    use ravel_object_store::InstrumentedStore;
    use ravel_object_store::PutOptions;
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault, Sequence,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{Capabilities, DelimitedList, ListPage, PageToken, PutOutcome};
    use ravel_proto::catalog::v1::ColumnStatsSegment;

    use super::*;

    fn tenant() -> TenantHash {
        TenantHash([0xab; 16])
    }

    /// A `(range, now_ns)` pair whose [`Catalog::window_hour_bounds`] covers
    /// hours `[0, 50]`: wide enough to intersect every single-part fixture
    /// `install_stats` builds (`min_hour: 0, watermark_hour: 10`), for tests
    /// that only care about column-stats reuse/fallback behavior and not
    /// window-scoped part selection itself.
    fn full_window() -> (TimeRange, i64) {
        (
            TimeRange {
                start_ns: 0,
                end_ns: 50 * NS_PER_HOUR,
            },
            50 * NS_PER_HOUR,
        )
    }

    fn content_hash_for(payload: &[u8]) -> [u8; 32] {
        *blake3::hash(payload).as_bytes()
    }

    fn config(shard_count: u32) -> CatalogConfig {
        CatalogConfig {
            shard_count,
            ..Default::default()
        }
    }

    /// A monotonic clock stopped at zero, so no HEAD cache entry expires
    /// between two resolves of one test.
    struct FrozenMono;

    impl ravel_cpu_gate::MonotonicClock for FrozenMono {
        fn now_nanos(&self) -> u64 {
            0
        }
    }

    /// Build, PUT the data object, and publish a fully self-consistent
    /// commit record for one segment under [`Signal::Metrics`]. Each call uses
    /// a fresh writer id. [`publish_segment_for`] is the same for any signal.
    async fn publish_segment(
        store: &MemoryStore,
        shard: u32,
        seq: u64,
        ingest_hour_bucket: u32,
        created_unix_ns: i64,
        min_event_ts_ns: i64,
        max_event_ts_ns: i64,
    ) -> CommitRecord {
        publish_segment_for(
            store,
            Signal::Metrics,
            shard,
            seq,
            ingest_hour_bucket,
            created_unix_ns,
            min_event_ts_ns,
            max_event_ts_ns,
        )
        .await
    }

    /// [`publish_segment`] for an arbitrary signal.
    #[allow(clippy::too_many_arguments)]
    async fn publish_segment_for(
        store: &MemoryStore,
        signal: Signal,
        shard: u32,
        seq: u64,
        ingest_hour_bucket: u32,
        created_unix_ns: i64,
        min_event_ts_ns: i64,
        max_event_ts_ns: i64,
    ) -> CommitRecord {
        publish_segment_for_tenant(
            store,
            tenant(),
            signal,
            shard,
            seq,
            ingest_hour_bucket,
            created_unix_ns,
            min_event_ts_ns,
            max_event_ts_ns,
        )
        .await
    }

    /// [`publish_segment_for`] for an arbitrary tenant, so a fixture can hold
    /// several tenants' data in one store.
    #[allow(clippy::too_many_arguments)]
    async fn publish_segment_for_tenant(
        store: &MemoryStore,
        tenant_hash: TenantHash,
        signal: Signal,
        shard: u32,
        seq: u64,
        ingest_hour_bucket: u32,
        created_unix_ns: i64,
        min_event_ts_ns: i64,
        max_event_ts_ns: i64,
    ) -> CommitRecord {
        let writer_id = Uuid::new_v4();
        let payload = format!("segment-{shard}-{seq}-{writer_id}").into_bytes();
        let content_hash = content_hash_for(&payload);
        let record = record::build(NewCommitRecord {
            tenant_hash,
            signal,
            shard,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: payload.len() as u64,
            content_hash,
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns,
            max_event_ts_ns,
            min_ingest_ts_ns: min_event_ts_ns,
            max_ingest_ts_ns: max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns,
            ingest_hour_bucket,
        })
        .expect("valid record");
        let data_key = keys::reconstruct_data_key(&record).expect("data key");
        publish::put_data_object(store, &data_key, Bytes::from(payload))
            .await
            .expect("put data object");
        publish::publish(store, &record, &RetryPolicy::default())
            .await
            .expect("publish");
        record
    }

    /// ADR-1101 decision 2, the read-side shard floor: the audit writers pin
    /// shards 0 (`AUDIT_HOLD_SHARD`) and 1 (`QUERY_AUDIT_SHARD`) by constant,
    /// and audit is never provisioned, so a `--shards 1` process resolves it
    /// through the implicit generation 0 at count 1. Without the floor the
    /// scan set is shard 0 alone and every query-audit record is silently
    /// missing from the snapshot. `resolve_pruned_with_admission` is the exact
    /// entry point `ravel-sql`'s executor calls for every SQL query.
    ///
    /// FLIP (pre-fix demonstration): make `Signal::fixed_read_shards` return
    /// `0` for `Signal::Audit` (crates/ravel-types/src/lib.rs, the
    /// `Signal::Audit => 2` arm). The key-set assertion then sees only the
    /// shard 0 key, and the LIST count drops from 3 to 2.
    #[tokio::test]
    async fn an_audit_resolve_under_one_configured_shard_lists_the_query_audit_shard() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let hour = 500_000u32;
        let now = i64::from(hour) * NS_PER_HOUR + 30 * 60_000_000_000;

        // One record on each shard the audit writers pin. Written as literals
        // rather than the constants themselves: those live in ravel-maintain,
        // which depends on this crate. `const _` assertions beside each
        // constant pin them to this floor.
        let hold =
            publish_segment_for(&store, Signal::Audit, 0, 1, hour, now, now - 1_000, now).await;
        let query_audit =
            publish_segment_for(&store, Signal::Audit, 1, 1, hour, now, now - 1_000, now).await;

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let accounting = QueryAccounting::new();
        let (snapshot, _origins) = catalog
            .resolve_pruned_with_admission(
                &tenant(),
                Signal::Audit,
                range,
                &[],
                now,
                None,
                &accounting,
            )
            .await
            .expect("audit resolve");

        let resolved: BTreeSet<String> = snapshot
            .segments
            .iter()
            .map(|seg| seg.data_object_key.clone())
            .collect();
        let expected: BTreeSet<String> = [&hold, &query_audit]
            .into_iter()
            .map(|record| keys::reconstruct_data_key(record).expect("data key"))
            .collect();
        assert_eq!(resolved, expected);

        // LIST derivation, config(1) with provisioning enforcement off:
        //   - `read_scan_generations` issues no request (enforcement off, so
        //     the single implicit generation 0 at shard_count 1 is synthesized
        //     with no store read), and the snapshot window path only GETs.
        //   - the window is hours 499998..=500000 (3 hours) and the floored
        //     scan set is 2 shards, so 6 buckets, well under the 720-bucket
        //     prefix crossover: `list_window_bounded` runs and issues one
        //     bounded LIST per shard in `0..2`, one page each (MemoryStore's
        //     default page size is 1000, and there are 2 objects total).
        //   - `list_pending_erasure` drains the empty `del/` prefix in one
        //     page: 1 LIST.
        // Total: 2 + 1 = 3.
        assert_eq!(accounting.snapshot().s3_requests(AccountedOp::List), 3);
    }

    /// The control for
    /// `an_audit_resolve_under_one_configured_shard_lists_the_query_audit_shard`:
    /// the floor is per signal, not a global widening. Logs has no pinned
    /// writers, so the same store and the same `config(1)` scan shard 0 only,
    /// leave a shard 1 record unlisted, and cost exactly one LIST less.
    ///
    /// FLIP (pre-fix demonstration): make `Signal::fixed_read_shards` return
    /// `1` for `Signal::Logs` (add a `Signal::Logs => 1` arm in
    /// crates/ravel-types/src/lib.rs). Nothing changes -- the floor 1 equals
    /// the configured count. Returning `2` for `Signal::Logs` makes both
    /// assertions fail (the shard 1 key appears and the LIST count rises to
    /// 3), which is what pins the per-signal scoping.
    #[tokio::test]
    async fn a_logs_resolve_under_one_configured_shard_lists_only_shard_zero() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let hour = 500_000u32;
        let now = i64::from(hour) * NS_PER_HOUR + 30 * 60_000_000_000;

        let shard_zero =
            publish_segment_for(&store, Signal::Logs, 0, 1, hour, now, now - 1_000, now).await;
        let shard_one =
            publish_segment_for(&store, Signal::Logs, 1, 1, hour, now, now - 1_000, now).await;

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let accounting = QueryAccounting::new();
        let (snapshot, _origins) = catalog
            .resolve_pruned_with_admission(
                &tenant(),
                Signal::Logs,
                range,
                &[],
                now,
                None,
                &accounting,
            )
            .await
            .expect("logs resolve");

        let resolved: BTreeSet<String> = snapshot
            .segments
            .iter()
            .map(|seg| seg.data_object_key.clone())
            .collect();
        let expected: BTreeSet<String> =
            [keys::reconstruct_data_key(&shard_zero).expect("data key")]
                .into_iter()
                .collect();
        assert_eq!(resolved, expected);
        assert!(
            !resolved.contains(&keys::reconstruct_data_key(&shard_one).expect("data key")),
            "logs has no pinned writers, so shard 1 is outside a --shards 1 scan set"
        );

        // Same derivation as the audit case with an unfloored scan set of 1
        // shard: 1 bounded LIST for shard 0, plus 1 for the empty `del/`
        // prefix. Total 2, exactly one fewer than audit's 3.
        assert_eq!(accounting.snapshot().s3_requests(AccountedOp::List), 2);
    }

    /// #1233 finding 7: the newest hour must be found regardless of which
    /// shard holds it, and the count pins the floor's use, not merely the
    /// early return. `hour_old` sits 40h before `max_hour` -- past the first
    /// (24h) probe width, inside the second (48h) one -- so shard 0 must
    /// widen once (2 list calls: a floored 24h miss, then a floored 48h hit)
    /// while shard 1's fresh part hits its first probe (1 list call), for 3
    /// total. An implementation that dropped the `start_after` floor would
    /// still return the correct max (shard 0's unfloored first probe would
    /// list its object directly, without needing to widen), but at 2 total
    /// list calls, not 3 -- this test's exact count of 3 fails the moment
    /// the floor is removed, which the bare early-return check on the
    /// returned hour alone could not catch.
    #[tokio::test]
    async fn latest_ingest_hour_finds_the_newest_hour_across_shards() {
        let memory = MemoryStore::new();
        let max_hour = 500_010u32;
        let hour_old = max_hour - 40;
        let now = i64::from(max_hour) * NS_PER_HOUR + 30 * 60_000_000_000;

        publish_segment(&memory, 0, 1, hour_old, now, now - 1_000, now).await;
        publish_segment(&memory, 1, 1, max_hour, now, now - 1_000, now).await;

        let instrumented = Arc::new(InstrumentedStore::new(memory));
        let catalog = Catalog::new(instrumented.clone(), config(2)).expect("catalog");
        let accounting = QueryAccounting::new();

        let latest = catalog
            .latest_ingest_hour(&tenant(), Signal::Metrics, now, &accounting)
            .await
            .expect("latest_ingest_hour");
        assert_eq!(latest, Some((max_hour, true)));

        // Provisioning enforcement is off (the default `Catalog::new`), so
        // the generation-history read costs nothing: 3 list calls, 0 gets.
        assert_eq!(instrumented.metrics().snapshot().list.calls, 3);
        assert_eq!(instrumented.metrics().snapshot().get.calls, 0);
    }

    /// #1233 finding 1: a tenant whose latest part is older than the first
    /// probe width but inside the second must widen exactly once per shard,
    /// costing 2 * shard_count listings, and still find the true max.
    /// #1233 finding 5: also pins the new path's `AccountedOp::List`
    /// bookkeeping -- one credit per page issued, exactly matching the
    /// instrumented store's own list-call count.
    #[tokio::test]
    async fn latest_ingest_hour_widens_once_for_a_tenant_outside_the_first_probe() {
        let memory = MemoryStore::new();
        let max_hour = 500_010u32;
        // 40h before max_hour: outside the 24h probe width, inside the 48h
        // one, so the 24h probe must miss and the 48h probe must hit.
        let hour = max_hour - 40;
        let now = i64::from(max_hour) * NS_PER_HOUR + 30 * 60_000_000_000;

        publish_segment(&memory, 0, 1, hour, now, now - 1_000, now).await;
        publish_segment(&memory, 1, 1, hour, now, now - 1_000, now).await;

        let instrumented = Arc::new(InstrumentedStore::new(memory));
        let catalog = Catalog::new(instrumented.clone(), config(2)).expect("catalog");
        let accounting = QueryAccounting::new();

        let latest = catalog
            .latest_ingest_hour(&tenant(), Signal::Metrics, now, &accounting)
            .await
            .expect("latest_ingest_hour");
        assert_eq!(latest, Some((hour, true)));

        // Each of the 2 shards misses its 24h probe and hits its 48h probe:
        // 2 * shard_count listings, exactly.
        assert_eq!(instrumented.metrics().snapshot().list.calls, 4);
        assert_eq!(accounting.snapshot().s3_requests(AccountedOp::List), 4);
    }

    /// #1233 finding 1: a tenant with no commit-record parts at all still
    /// costs exactly the full 7-probe sweep per shard before giving up --
    /// there is no cheaper way to prove "nothing newer than the cap exists"
    /// than exhausting every probe width.
    #[tokio::test]
    async fn latest_ingest_hour_is_none_for_a_tenant_with_no_parts() {
        let memory = MemoryStore::new();
        let instrumented = Arc::new(InstrumentedStore::new(memory));
        let catalog = Catalog::new(instrumented.clone(), config(2)).expect("catalog");
        let now = 500_000i64 * NS_PER_HOUR;
        let accounting = QueryAccounting::new();

        let latest = catalog
            .latest_ingest_hour(&tenant(), Signal::Metrics, now, &accounting)
            .await
            .expect("latest_ingest_hour");
        assert_eq!(latest, None);

        // All 7 probe widths miss for each of the 2 shards: 7 * shard_count.
        assert_eq!(instrumented.metrics().snapshot().list.calls, 14);
    }

    /// #1233 finding 1: a part older than the widest (1536h / 64 day) probe
    /// is indistinguishable from "no parts" -- it must not be found, and the
    /// cap must still cost exactly the full 7-probe sweep, not an early
    /// give-up.
    #[tokio::test]
    async fn latest_ingest_hour_ignores_a_part_older_than_the_lookback_cap() {
        let memory = MemoryStore::new();
        let max_hour = 500_010u32;
        // 1600h before max_hour: past the widest (1536h) probe width.
        let hour = max_hour - 1600;
        let now = i64::from(max_hour) * NS_PER_HOUR + 30 * 60_000_000_000;

        publish_segment(&memory, 0, 1, hour, now, now - 1_000, now).await;

        let instrumented = Arc::new(InstrumentedStore::new(memory));
        let catalog = Catalog::new(instrumented.clone(), config(1)).expect("catalog");
        let accounting = QueryAccounting::new();

        let latest = catalog
            .latest_ingest_hour(&tenant(), Signal::Metrics, now, &accounting)
            .await
            .expect("latest_ingest_hour");
        assert_eq!(latest, None);
        assert_eq!(instrumented.metrics().snapshot().list.calls, 7);
    }

    /// #1233 finding 1: pagination inside a hit window must not lose the
    /// maximum. 5 hour buckets in one shard, all inside the 24h probe width,
    /// with `with_page_size(2)` forcing 3 pages (2 + 2 + 1); the newest hour
    /// is on the last page and must still win.
    #[tokio::test]
    async fn latest_ingest_hour_finds_the_max_across_pages_within_a_probe() {
        let memory = MemoryStore::with_page_size(2);
        let max_hour = 500_010u32;
        let now = i64::from(max_hour) * NS_PER_HOUR + 30 * 60_000_000_000;
        let hours = [
            max_hour - 4,
            max_hour - 3,
            max_hour - 2,
            max_hour - 1,
            max_hour,
        ];
        for (seq, hour) in hours.iter().enumerate() {
            publish_segment(&memory, 0, seq as u64, *hour, now, now - 1_000, now).await;
        }

        let instrumented = Arc::new(InstrumentedStore::new(memory));
        let catalog = Catalog::new(instrumented.clone(), config(1)).expect("catalog");
        let accounting = QueryAccounting::new();

        let latest = catalog
            .latest_ingest_hour(&tenant(), Signal::Metrics, now, &accounting)
            .await
            .expect("latest_ingest_hour");
        assert_eq!(latest, Some((max_hour, true)));

        // 5 objects at page_size 2: 3 pages, all on the first (24h) probe.
        assert_eq!(instrumented.metrics().snapshot().list.calls, 3);
    }

    /// #1233 finding 1: a foreign-tenant key surfacing inside
    /// `latest_ingest_hour`'s listing must hard-fail with the same typed
    /// error and isolation-breach counter the sibling listing paths use
    /// (`list_shard_hours`, `list_window_by_prefix`), not be silently
    /// consumed as if it were this tenant's own key.
    #[tokio::test]
    async fn latest_ingest_hour_hard_fails_on_a_foreign_tenant_key() {
        let memory = MemoryStore::new();
        let max_hour = 500_010u32;
        let now = i64::from(max_hour) * NS_PER_HOUR + 30 * 60_000_000_000;
        publish_segment(&memory, 0, 1, max_hour, now, now - 1_000, now).await;

        let target_prefix =
            keys::commit_shard_prefix(&tenant(), Signal::Metrics, 0).expect("commit shard prefix");
        let store = Arc::new(ForeignKeyInjectingStore {
            inner: memory,
            target_prefix,
            foreign_key: format!("t/{}/m/c/s0000/h{max_hour:08}/foreign-key", "f".repeat(32)),
        });
        let catalog = Catalog::new(store, config(1)).expect("catalog");
        let accounting = QueryAccounting::new();

        assert_eq!(catalog.isolation_breaches(), 0);
        let err = catalog
            .latest_ingest_hour(&tenant(), Signal::Metrics, now, &accounting)
            .await
            .expect_err("foreign key must hard-fail");
        match err {
            CatalogError::FieldMismatch { field, .. } => assert_eq!(field, "list_prefix"),
            other => panic!("expected a list_prefix FieldMismatch, got {other:?}"),
        }
        assert_eq!(catalog.isolation_breaches(), 1);
    }

    /// #1233 finding 4: a shard whose newest probe window holds more commit
    /// records than the configured `max_catalog_list_requests` budget must
    /// refuse with `WindowTooWide` rather than paging unboundedly. 3 commit
    /// records at `with_page_size(1)` force 3 pages; a budget of 2 refuses
    /// on the 3rd page, having already issued exactly 2 lists.
    #[tokio::test]
    async fn latest_ingest_hour_refuses_past_the_list_request_budget() {
        let memory = MemoryStore::with_page_size(1);
        let max_hour = 500_010u32;
        let now = i64::from(max_hour) * NS_PER_HOUR + 30 * 60_000_000_000;
        for (seq, hour) in [max_hour - 2, max_hour - 1, max_hour].iter().enumerate() {
            publish_segment(&memory, 0, seq as u64, *hour, now, now - 1_000, now).await;
        }

        let instrumented = Arc::new(InstrumentedStore::new(memory));
        let mut cfg = config(1);
        cfg.max_catalog_list_requests = 2;
        let catalog = Catalog::new(instrumented.clone(), cfg).expect("catalog");
        let accounting = QueryAccounting::new();

        let err = catalog
            .latest_ingest_hour(&tenant(), Signal::Metrics, now, &accounting)
            .await
            .expect_err("budget of 2 must refuse the 3rd page");
        match err {
            CatalogError::WindowTooWide { estimate, limit } => {
                assert_eq!(estimate, 3);
                assert_eq!(limit, 2);
            }
            other => panic!("expected WindowTooWide, got {other:?}"),
        }
        assert_eq!(instrumented.metrics().snapshot().list.calls, 2);
    }

    /// #1233 finding 4: the mirror case, with the budget exactly sufficient
    /// for the same 3-object scan -- must succeed, find the correct hour,
    /// and issue exactly 4 list calls, not 3: `MemoryStore::list_after`
    /// reports `next: Some` on any page that comes back completely full,
    /// even when that page happened to hold the last object, so a 4th,
    /// empty page is required before the shared drain sees a page with no
    /// continuation token and concludes the listing is exhausted. A
    /// budget of 3 refuses on the would-be 4th call (that is exactly
    /// `latest_ingest_hour_refuses_past_the_list_request_budget`, one
    /// object fewer into the same scan); 4 is the true boundary.
    #[tokio::test]
    async fn latest_ingest_hour_succeeds_at_the_list_request_budget_boundary() {
        let memory = MemoryStore::with_page_size(1);
        let max_hour = 500_010u32;
        let now = i64::from(max_hour) * NS_PER_HOUR + 30 * 60_000_000_000;
        for (seq, hour) in [max_hour - 2, max_hour - 1, max_hour].iter().enumerate() {
            publish_segment(&memory, 0, seq as u64, *hour, now, now - 1_000, now).await;
        }

        let instrumented = Arc::new(InstrumentedStore::new(memory));
        let mut cfg = config(1);
        cfg.max_catalog_list_requests = 4;
        let catalog = Catalog::new(instrumented.clone(), cfg).expect("catalog");
        let accounting = QueryAccounting::new();

        let latest = catalog
            .latest_ingest_hour(&tenant(), Signal::Metrics, now, &accounting)
            .await
            .expect("budget of 4 must be exactly sufficient");
        assert_eq!(latest, Some((max_hour, true)));
        assert_eq!(instrumented.metrics().snapshot().list.calls, 4);
    }

    /// Issue #1251: the exact per-resolve count of commit records served from
    /// the local decoded-record cache. Five commit records in five distinct
    /// recent hours, no fold, one catalog so its record cache persists across
    /// resolves. A first resolve over the two most-recent hours warms K = 2
    /// records (cold, so its own delta is 0); a second resolve over all five
    /// then serves exactly those two from cache and fetches the other three, so
    /// its delta is exactly K.
    ///
    /// FLIP: delete the `record_commit_record_cache_hit()` call in
    /// `cached_commit_records` and the `full ..., 2` assertion fails (the
    /// counter stays 0).
    #[tokio::test]
    async fn commit_record_cache_serves_are_counted_exactly_without_a_snapshot() {
        let store = Arc::new(MemoryStore::new());
        // Zero lag/skew so the listing window is exactly [range.start hour,
        // now_ns hour]; range.start then selects how many recent hours (hence
        // records) a resolve lists and prewarms.
        let catalog = Catalog::new(
            store.clone(),
            CatalogConfig {
                max_ingest_lag_ns: 0,
                clock_skew_allowance_ns: 0,
                ..config(1)
            },
        )
        .expect("catalog")
        .with_monotonic_clock(Arc::new(FrozenMono));

        let base_hour = 500_000u32;
        let record_count = 5u32;
        for offset in 0..record_count {
            let hour = base_hour + offset;
            let event = i64::from(hour) * NS_PER_HOUR + 60_000_000_000;
            publish_segment(
                &store,
                0,
                u64::from(offset) + 1,
                hour,
                event,
                event - 1_000,
                event,
            )
            .await;
        }
        let now_ns = i64::from(base_hour + record_count - 1) * NS_PER_HOUR + 30 * 60_000_000_000;

        // Warm the two most-recent hours (K = 2). Cold, so nothing is served
        // from the cache yet: the new counter's delta is 0.
        let warm_start_hour = base_hour + record_count - 2; // covers the last two hours
        let warm_range = TimeRange {
            start_ns: i64::from(warm_start_hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };
        let warm_acc = QueryAccounting::new();
        catalog
            .resolve_with_accounting(
                &tenant(),
                Signal::Metrics,
                warm_range,
                &[],
                now_ns,
                &warm_acc,
            )
            .await
            .expect("warm resolve");
        assert_eq!(
            warm_acc.snapshot().commit_record_cache_hits,
            0,
            "a cold resolve fetches every record it touches, so none is served from cache"
        );
        // Two records fetched cold plus the HEAD GET, whose NotFound the
        // full-window resolve below is then served from the HEAD cache.
        assert_eq!(
            warm_acc.snapshot().s3_requests[ravel_types::accounting::AccountedOp::Get.index()],
            3,
            "a cold resolve over two records issues two record GETs plus the HEAD GET"
        );

        // Full window: the two warmed records are served from cache, the other
        // three are fetched cold. Exactly K.
        let full_range = TimeRange {
            start_ns: i64::from(base_hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };
        let full_acc = QueryAccounting::new();
        catalog
            .resolve_with_accounting(
                &tenant(),
                Signal::Metrics,
                full_range,
                &[],
                now_ns,
                &full_acc,
            )
            .await
            .expect("full resolve");
        let full_snap = full_acc.snapshot();
        assert_eq!(
            full_snap.commit_record_cache_hits, 2,
            "exactly the two pre-warmed commit records are counted as cache serves"
        );
        // The counter's claim is that a counted record cost no GET, and the
        // counter cannot witness that on its own: it is derived from the same
        // lookup whose result it reports, so it agrees with itself either way.
        // The GET count is the independent witness. Five records, two counted
        // as serves, so exactly three record GETs. Anything that lets a counted
        // serve issue a GET after all shows up here as a fourth, which the
        // commit-record assertion above would not notice.
        assert_eq!(
            full_snap.s3_requests[ravel_types::accounting::AccountedOp::Get.index()],
            3,
            "the three unwarmed records are fetched, HEAD's cached absence costs no GET, \
             and the two counted serves fetch nothing"
        );
    }

    /// Issue #1251, the case that broke the old `(hits - (misses - 1)) / 2`
    /// inference: a tenant WITH a folded snapshot HEAD. The sealed hour is
    /// served from the snapshot part; K = 2 commit records published above the
    /// watermark are the only listed commit records. A first resolve warms them
    /// and admits the HEAD to the head cache (its own delta is 0); a second
    /// resolve, at the same `now_ns` so the HEAD probe is a cache hit, serves
    /// both recent records from cache. The HEAD hit does NOT inflate the count:
    /// the delta is exactly K.
    ///
    /// FLIP: add `accounting.record_commit_record_cache_hit()` to the head-cache
    /// hit branch of `read_head` (snapshot_resolve.rs) and this test's
    /// `commit_record_cache_hits, 2` assertion fails (it reads 3, the HEAD probe
    /// folded in) -- the same off-by-one the old inference had.
    #[tokio::test]
    async fn commit_record_cache_serves_are_counted_exactly_with_a_folded_snapshot_head() {
        let store = Arc::new(MemoryStore::new());
        let fold_margin = crate::DEFAULT_MAX_FLUSH_LIFETIME_NS
            + crate::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
            + crate::DEFAULT_FOLD_SAFETY_MARGIN_NS;

        // One sealed hour, folded into a snapshot (HEAD + one part).
        let sealed_hour = 500_000u32;
        let sealed_created = (i64::from(sealed_hour) + 1) * NS_PER_HOUR - 1_000;
        publish_segment(
            &store,
            0,
            1,
            sealed_hour,
            sealed_created,
            sealed_created - 1_000,
            sealed_created,
        )
        .await;
        let fold_now = (i64::from(sealed_hour) + 1) * NS_PER_HOUR + fold_margin;
        let fold_catalog = Catalog::new(store.clone(), config(1)).expect("fold catalog");
        fold_catalog
            .fold(
                &tenant(),
                Signal::Metrics,
                Uuid::new_v4(),
                fold_now,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot HEAD");

        // K = 2 commit records above the watermark (published after the fold, in
        // two later hours), the only listed commit records.
        let recent_hours = [sealed_hour + 10, sealed_hour + 11];
        for (i, &hour) in recent_hours.iter().enumerate() {
            let event = i64::from(hour) * NS_PER_HOUR + 60_000_000_000;
            publish_segment(&store, 0, 2 + i as u64, hour, event, event - 1_000, event).await;
        }
        let now_ns = (i64::from(sealed_hour + 11) + 1) * NS_PER_HOUR + fold_margin;

        // A fresh catalog so both the head cache and the record cache start
        // empty; the same instance across both resolves so they persist.
        let catalog = Catalog::new(store.clone(), config(1)).expect("resolve catalog");
        let range = TimeRange {
            start_ns: i64::from(sealed_hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };

        let warm_acc = QueryAccounting::new();
        catalog
            .resolve_with_accounting(&tenant(), Signal::Metrics, range, &[], now_ns, &warm_acc)
            .await
            .expect("warm resolve");
        assert_eq!(
            warm_acc.snapshot().commit_record_cache_hits,
            0,
            "a cold resolve serves no commit record from cache"
        );

        let hit_acc = QueryAccounting::new();
        catalog
            .resolve_with_accounting(&tenant(), Signal::Metrics, range, &[], now_ns, &hit_acc)
            .await
            .expect("second resolve");
        let hit_snap = hit_acc.snapshot();
        // Exactly why the pooled counter cannot serve as a commit-record figure.
        // Four pooled hits: one per commit record (the resolve-wide lookup in
        // `cached_commit_records` is the only `cache.get` an L0 record gets),
        // plus the decoded snapshot-HEAD probe and the folded part read. The
        // exact total fails if any term moves, including a second touch per
        // commit record.
        assert_eq!(
            hit_snap.cache_hits, 4,
            "pooled hits are 1 per commit record plus the HEAD probe and the part \
             cache, the last two of which the commit-record counter does not count; \
             got {} against {} commit-record serves",
            hit_snap.cache_hits, hit_snap.commit_record_cache_hits
        );
        assert_eq!(
            hit_snap.commit_record_cache_hits, 2,
            "the two recent commit records are counted; the folded HEAD cache hit is not"
        );
    }

    #[tokio::test]
    async fn publish_then_resolve_returns_the_segment() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let record = publish_segment(&store, 0, 1, 500_000, now, now - 1_000, now).await;

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1);
        let seg = &snapshot.segments[0];
        assert_eq!(
            seg.data_object_key,
            keys::reconstruct_data_key(&record).expect("key")
        );
        assert_eq!(seg.shard, 0);
        assert_eq!(seg.content_hash.to_vec(), record.content_hash);
    }

    /// ADR-0046 decision 4, the disk-tier half of the acceptance gate: a
    /// byte-cache hit served from the local disk tier that comes back corrupted
    /// must fall back through this crate's read funnel exactly as a corrupt
    /// store read does -- a typed degrade to full listing, never a wrong result
    /// (compare `snapshot_resolve.rs`'s `corrupt_part_falls_back_to_full_listing`
    /// and `load_one_part`'s hash-mismatch arm, the fallback precedent this
    /// mirrors rather than inventing a new one).
    ///
    /// The hit is forced to be disk-served specifically: the disk tier is seeded
    /// with the part's clean bytes while the RAM tier starts empty and in
    /// corruption mode, so the read falls through RAM into disk, and
    /// `TieredCache` corrupts the disk-served bytes at serve time. The disk
    /// tier's own hit counter proves the corrupt bytes came from disk, not from
    /// an upstream store GET.
    ///
    /// FLIP (pre-fix demonstration): in `fetch_content_addressed`, replace the
    /// `ByteCache::Tiered` arm's `tiered.get_or_fetch(...)` body with a plain
    /// `self.guarded_get(key, GetRange::Full, accounting).await?.data`, so the
    /// funnel never consults the tiered cache. The resolve then reads the clean
    /// part fresh from the store: the disk hit counter does not advance past
    /// `disk_hits_before` (that assertion fails), and the clean part decodes and
    /// is promoted into the decoded part cache (the `part_cache().is_none()`
    /// assertion fails too). Both prove the corrupt disk-served hit only reaches
    /// the funnel when it routes through the tiered handle.
    #[tokio::test]
    async fn corrupt_disk_backed_byte_cache_hit_falls_back_typed() {
        use ravel_cache::DiskCache;

        let store = Arc::new(MemoryStore::new());

        // A sealed ingest hour so `fold` produces a real, content-addressed
        // snapshot part (mirrors `fold.rs`/`cache.rs`'s own seal-time math).
        let hour = 424_242u32;
        let fold_margin = crate::DEFAULT_MAX_FLUSH_LIFETIME_NS
            + crate::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
            + crate::DEFAULT_FOLD_SAFETY_MARGIN_NS;
        let now_ns = (i64::from(hour) + 1) * NS_PER_HOUR + fold_margin;
        let created = now_ns - NS_PER_HOUR;
        let record = publish_segment(&store, 0, 1, hour, created, created - 1_000, created).await;

        let fold_catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        fold_catalog
            .fold(
                &tenant(),
                Signal::Metrics,
                Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot part");

        // The one folded part's key and its real, clean bytes: the exact object
        // the resolve path fetches through `fetch_content_addressed`.
        let part_key = ravel_object_store::list_all(store.as_ref(), "t/")
            .await
            .expect("list")
            .into_iter()
            .map(|meta| meta.key)
            .find(|key| key.contains("/snap/"))
            .expect("fold produced a snapshot part");
        let part_bytes = store
            .get(&part_key, GetRange::Full)
            .await
            .expect("get part")
            .data;
        let content_hash = *blake3::hash(&part_bytes).as_bytes();
        let cache_key = CacheKey::new(tenant().0, content_hash, 0, part_bytes.len() as u64);

        // Disk tier: seeded with the CLEAN part bytes. RAM tier: empty and in
        // corruption mode, so any hit it serves -- including a disk hit read
        // through it -- comes back corrupted (ADR-0046 decision 4). The read
        // must fall through the empty RAM tier into disk to be served, so the
        // hit is disk-served by construction.
        let limits = CacheLimits::new(64 << 20, 10_000, 16 << 20);
        let disk_dir =
            std::env::temp_dir().join(format!("ravel-catalog-bytecache-{}", Uuid::new_v4()));
        let disk = DiskCache::new(disk_dir.clone(), limits);
        disk.insert(cache_key, part_bytes.as_ref());
        assert!(
            disk.get(&cache_key).is_some(),
            "precondition: the part lives on the disk tier"
        );
        let ram: Cache<Arc<StoreError>> = Cache::with_corruption(limits);
        let tiered = TieredCache::new(ram, disk);
        let disk_metrics = tiered.disk_metrics();

        // A fresh catalog with an empty decoded PartCache, so `load_one_part`
        // must consult the byte cache; the disk-backed tiered handle is the byte
        // cache. Production attaches its disk tier the same way in #97.
        let mut catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        catalog.set_tiered_byte_cache_for_test(tiered);

        let range = TimeRange {
            start_ns: i64::from(hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };
        // Baseline the disk hit counter AFTER the precondition `get` above (which
        // already recorded one hit), so the assertion below proves the resolve
        // itself drew from disk, not that any read ever did.
        let disk_hits_before = disk_metrics.snapshot().hits;
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("resolve degrades to listing rather than failing or returning wrong data");

        assert_eq!(
            snapshot.segments.len(),
            1,
            "listing fallback must still find the one published segment"
        );
        assert_eq!(
            snapshot.segments[0].data_object_key,
            keys::reconstruct_data_key(&record).expect("data key"),
            "the fallback resolves the real segment, not the corrupted part's contents"
        );
        assert!(
            disk_metrics.snapshot().hits > disk_hits_before,
            "the resolve's corrupt bytes must have been served from the disk tier through the \
             funnel, not fetched fresh from the store"
        );
        assert!(
            catalog
                .part_cache()
                .get(&tenant(), &part_key, &QueryAccounting::new())
                .is_none(),
            "corrupted bytes must never be promoted into the decoded part cache"
        );

        drop(catalog);
        let _ = std::fs::remove_dir_all(&disk_dir);
    }

    fn synthetic_head(tenant_hash: TenantHash) -> crate::head_identity::DecodedHead {
        ravel_proto::catalog::v1::SnapshotHead {
            format_version: 1,
            tenant_hash: tenant_hash.0.to_vec(),
            signal: ravel_proto::commit::v1::Signal::Metrics as u32,
            shard_count: 1,
            watermark_hour: 1,
            parts: vec![],
            postings: None,
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            shard_generation_count: 1,
            rollups: None,
        }
        .into()
    }

    /// ADR-0069 decision 2: a tenant idle past the TTL has its
    /// per-tenant catalog cache outer-map entry evicted, the evicted state is
    /// re-derived on the next resolve, and an active tenant's cache entry
    /// survives the same sweep. Deterministic via the injected `now_ns`.
    #[tokio::test]
    async fn idle_tenant_catalog_cache_evicted_and_rederived() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        let idle = tenant();
        let active = TenantHash([0x11; 16]);
        let ttl_ns = 100 * NS_PER_HOUR;

        // Publish and resolve a real segment for the idle tenant at t0: the
        // resolve stamps its last-touch and its listing populates the decoded
        // record cache.
        let t0 = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let record = publish_segment(&store, 0, 1, 500_000, t0, t0 - 1_000, t0).await;
        let range = TimeRange {
            start_ns: t0 - 1_000,
            end_ns: t0,
        };
        let cold = catalog
            .resolve(&idle, Signal::Metrics, range, &[], t0)
            .await
            .expect("cold resolve");
        assert_eq!(cold.segments.len(), 1);

        // Seed the decoded-HEAD cache directly for both tenants so each has an
        // observable per-tenant outer-map entry to assert on.
        let acc = QueryAccounting::new();
        let bounds = || crate::cache::HeadCacheBounds {
            now_mono_ns: catalog.monotonic_clock().now_nanos(),
            ttl_ns: i64::MAX,
            capacity: 8,
        };
        catalog.head_cache().insert(
            idle,
            Signal::Metrics,
            Arc::new(synthetic_head(idle)),
            1,
            catalog.monotonic_clock().now_nanos(),
            bounds(),
        );
        catalog.head_cache().insert(
            active,
            Signal::Metrics,
            Arc::new(synthetic_head(active)),
            1,
            catalog.monotonic_clock().now_nanos(),
            bounds(),
        );

        // The active tenant resolves again right before the sweep, so its
        // last-touch is recent while the idle tenant's is still t0.
        let sweep_ns = t0 + ttl_ns + 1;
        catalog
            .resolve(&active, Signal::Metrics, range, &[], sweep_ns)
            .await
            .expect("active resolve at sweep");

        // Sweep: exactly the idle tenant is evicted.
        let evicted = catalog.evict_idle_tenants(sweep_ns, ttl_ns);
        assert_eq!(evicted, 1, "only the idle tenant is evicted");

        // The active tenant's HEAD cache entry survives; the idle tenant's is
        // gone (its whole outer-map entry was dropped).
        assert!(
            catalog
                .head_cache()
                .get(
                    &active,
                    Signal::Metrics,
                    catalog.monotonic_clock(),
                    i64::MAX,
                    &acc
                )
                .is_some(),
            "the active tenant's cache entry survives the sweep"
        );
        assert!(
            catalog
                .head_cache()
                .get(
                    &idle,
                    Signal::Metrics,
                    catalog.monotonic_clock(),
                    i64::MAX,
                    &acc
                )
                .is_none(),
            "the idle tenant's cache entry is evicted"
        );

        // Re-derivation: a resolve for the evicted tenant rebuilds its cache
        // from the store and returns the same segment, byte-identical.
        let warm = catalog
            .resolve(&idle, Signal::Metrics, range, &[], sweep_ns)
            .await
            .expect("re-resolve after eviction re-derives from the store");
        assert_eq!(warm.segments.len(), 1);
        assert_eq!(
            warm.segments[0].data_object_key,
            keys::reconstruct_data_key(&record).expect("key")
        );
    }

    /// A bare `RewriteRecord` naming a `superseded_record_key`, for exercising
    /// `resolve_rewrite_supersession`'s chase guards directly. Field values
    /// other than `superseded_record_key`/`inputs` are irrelevant to the walk,
    /// which trusts the decode-time invariants rather than re-validating.
    fn bare_superseding_rewrite(superseded_key: &str) -> RewriteRecord {
        RewriteRecord {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Metrics) as i32,
            shard: 0,
            ingest_hour_bucket: 0,
            inputs: Vec::new(),
            input_set_hash: vec![0u8; 32],
            parts: Vec::new(),
            drops: Vec::new(),
            created_unix_ns: 0,
            superseded_record_key: superseded_key.to_string(),
            count_index: None,
        }
    }

    #[test]
    fn rewrite_supersession_cycle_is_a_typed_error() {
        // Two rewrite records naming each other: the chase detects the revisit
        // and returns a typed error rather than looping forever. (Honest hash
        // derivation makes a real cycle unconstructable, so this guards the
        // resolver against tampered/corrupt records directly.)
        let k1 = "t/aa/m/c/0000/20260101T00/rw.1111111111111111.cmt".to_string();
        let k2 = "t/aa/m/c/0000/20260101T00/rw.2222222222222222.cmt".to_string();
        let r1 = bare_superseding_rewrite(&k2);
        let r2 = bare_superseding_rewrite(&k1);
        let compaction_by_key: HashMap<&str, &CompactionRecord> = HashMap::new();
        let rewrite_by_key: HashMap<&str, &RewriteRecord> =
            [(k1.as_str(), &r1), (k2.as_str(), &r2)]
                .into_iter()
                .collect();
        let mut excluded = HashSet::new();
        let mut superseded = HashSet::new();
        let err = resolve_rewrite_supersession(
            &k1,
            &r1,
            "bucket",
            &compaction_by_key,
            &rewrite_by_key,
            &mut excluded,
            &mut superseded,
        )
        .expect_err("a supersession cycle must be a typed error");
        assert!(matches!(err, CatalogError::RewriteSupersessionCycle { .. }));
    }

    #[test]
    fn rewrite_supersession_over_deep_chain_is_a_typed_error() {
        // A chain of distinct rewrite records longer than the depth bound is
        // refused rather than walked unboundedly.
        let count = MAX_REWRITE_SUPERSESSION_DEPTH + 5;
        let keys: Vec<String> = (0..=count)
            .map(|i| format!("t/aa/m/c/0000/20260101T00/rw.{i:016x}.cmt"))
            .collect();
        // r[i] supersedes r[i+1]; the last points past the end (absent), but the
        // depth bound trips long before the chase reaches it.
        let records: Vec<RewriteRecord> = (0..count)
            .map(|i| bare_superseding_rewrite(&keys[i + 1]))
            .collect();
        let compaction_by_key: HashMap<&str, &CompactionRecord> = HashMap::new();
        let rewrite_by_key: HashMap<&str, &RewriteRecord> = records
            .iter()
            .enumerate()
            .map(|(i, r)| (keys[i].as_str(), r))
            .collect();
        let mut excluded = HashSet::new();
        let mut superseded = HashSet::new();
        let err = resolve_rewrite_supersession(
            &keys[0],
            &records[0],
            "bucket",
            &compaction_by_key,
            &rewrite_by_key,
            &mut excluded,
            &mut superseded,
        )
        .expect_err("an over-deep supersession chain must be a typed error");
        assert!(matches!(
            err,
            CatalogError::RewriteSupersessionChainTooDeep { .. }
        ));
    }

    /// Pin the depth boundary exactly, not just "deep enough fails": a chain of
    /// `MAX_REWRITE_SUPERSESSION_DEPTH` records is walked to its end, and one
    /// more record is refused. Off by one in either direction would either
    /// reject a legal chain or walk one hop past the documented maximum.
    #[test]
    fn rewrite_supersession_depth_bound_is_exact_at_the_maximum() {
        // A chain of `n` records where r[i] supersedes r[i+1] and the last
        // names an absent predecessor (so the walk terminates cleanly if the
        // depth bound lets it).
        fn chase(n: usize) -> Result<(), CatalogError> {
            let keys: Vec<String> = (0..=n)
                .map(|i| format!("t/aa/m/c/0000/20260101T00/rw.{i:016x}.cmt"))
                .collect();
            let records: Vec<RewriteRecord> = (0..n)
                .map(|i| bare_superseding_rewrite(&keys[i + 1]))
                .collect();
            let compaction_by_key: HashMap<&str, &CompactionRecord> = HashMap::new();
            let rewrite_by_key: HashMap<&str, &RewriteRecord> = records
                .iter()
                .enumerate()
                .map(|(i, r)| (keys[i].as_str(), r))
                .collect();
            let mut excluded = HashSet::new();
            let mut superseded = HashSet::new();
            resolve_rewrite_supersession(
                &keys[0],
                &records[0],
                "bucket",
                &compaction_by_key,
                &rewrite_by_key,
                &mut excluded,
                &mut superseded,
            )
        }

        chase(MAX_REWRITE_SUPERSESSION_DEPTH)
            .expect("a chain of exactly the maximum length must be walked, not refused");
        let err = chase(MAX_REWRITE_SUPERSESSION_DEPTH + 1)
            .expect_err("one record past the maximum must be refused");
        assert!(matches!(
            err,
            CatalogError::RewriteSupersessionChainTooDeep { .. }
        ));
    }

    /// A compaction record at hour 10 whose key follows `hash_byte`, naming
    /// `superseded_key` when that is non-empty (then stamped version 2). The
    /// selector and the chase read only keys, inputs and the supersession
    /// field, so the version 2 hash is not recomputed here.
    fn bare_compaction(hash_byte: u8, superseded_key: &str) -> (String, CompactionRecord) {
        let record = CompactionRecord {
            format_version: if superseded_key.is_empty() { 1 } else { 2 },
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Metrics) as i32,
            shard: 0,
            ingest_hour_bucket: 10,
            level: 1,
            inputs: vec![ravel_proto::commit::v1::CompactionInputIdentity {
                writer_id: Uuid::from_u128(1).to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            }],
            input_set_hash: vec![hash_byte; 32],
            parts: Vec::new(),
            created_unix_ns: 0,
            superseded_record_key: superseded_key.to_string(),
            count_index: None,
        };
        let key = keys::compaction_record_key_for(&record).expect("record key");
        (key, record)
    }

    /// A chain of `n` compaction records where each names the next and the
    /// last is version 1: `records[0]` is the head.
    fn compaction_chain(n: usize) -> Vec<(String, CompactionRecord)> {
        let mut chain: Vec<(String, CompactionRecord)> = Vec::with_capacity(n);
        let mut named = String::new();
        for i in 0..n {
            let (key, record) = bare_compaction(u8::try_from(i).expect("small chain"), &named);
            named = key.clone();
            chain.push((key, record));
        }
        chain.reverse();
        chain
    }

    /// A two-record cycle of superseding compaction records is the typed
    /// `RewriteSupersessionCycle` error on `Catalog::resolve`, never a guess
    /// about which record is live and never a hang. Honest hashing makes such
    /// a cycle unconstructable in stored bytes (each key would have to follow
    /// a hash over the other key), so the two records are placed in the
    /// decoded-record cache, whose hit path re-checks the fields and the key
    /// reconstruction but not the version 2 hash; placeholder objects make the
    /// listing find them.
    ///
    /// Flipped line: `let superseded = superseded_by_version_2_records(records)?;`
    /// in `select_authoritative_compaction_records`, replaced by an empty set.
    /// The resolve then succeeds and serves one of the two records.
    #[tokio::test]
    async fn a_two_record_version_2_cycle_is_a_typed_error_on_resolve() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let (k1, _) = bare_compaction(0x01, "");
        let (k2, _) = bare_compaction(0x02, "");
        let (k1_again, c1) = bare_compaction(0x01, &k2);
        let (k2_again, c2) = bare_compaction(0x02, &k1);
        assert_eq!(
            (k1.as_str(), k2.as_str()),
            (k1_again.as_str(), k2_again.as_str())
        );
        for (key, record) in [(&k1, c1), (&k2, c2)] {
            store
                .put(
                    key,
                    Bytes::from_static(b"cached"),
                    PutOptions::create_if_absent(),
                )
                .await
                .expect("put placeholder");
            catalog.compaction_cache.insert(
                tenant(),
                key.clone(),
                Arc::new(record),
                64,
                catalog.config.cache_capacity_per_tenant,
                catalog.config.compaction_cache_max_bytes_per_tenant(),
            );
        }
        let range = TimeRange {
            start_ns: 10 * NS_PER_HOUR,
            end_ns: 11 * NS_PER_HOUR,
        };
        let err = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                10 * NS_PER_HOUR + NS_PER_HOUR / 2,
            )
            .await
            .expect_err("a supersession cycle must be a typed error");
        assert!(
            matches!(&err, CatalogError::RewriteSupersessionCycle { key } if *key == k1 || *key == k2),
            "{err:?}"
        );
    }

    /// The selector excludes every link of a chain but its head, and a chain
    /// longer than the depth bound is the typed error. The bound is exact: a
    /// chain of `MAX_REWRITE_SUPERSESSION_DEPTH` records is walked, one more
    /// is refused.
    #[test]
    fn selector_chain_walk_is_bounded_exactly() {
        let chain = compaction_chain(3);
        let selection =
            select_authoritative_compaction_records(&chain).expect("a short chain resolves");
        let excluded: HashSet<&str> = selection.excluded().collect();
        assert_eq!(
            excluded,
            HashSet::from([chain[1].0.as_str(), chain[2].0.as_str()])
        );
        assert!(!selection.is_excluded(&chain[0].0));
        assert_eq!(selection.largest_component(), 1);

        select_authoritative_compaction_records(&compaction_chain(MAX_REWRITE_SUPERSESSION_DEPTH))
            .expect("a chain of exactly the maximum length must be walked");
        let err = select_authoritative_compaction_records(&compaction_chain(
            MAX_REWRITE_SUPERSESSION_DEPTH + 1,
        ))
        .expect_err("one record past the maximum must be refused");
        assert!(matches!(
            err,
            CatalogError::RewriteSupersessionChainTooDeep { max, .. }
                if max == MAX_REWRITE_SUPERSESSION_DEPTH
        ));
    }

    /// A superseding record naming an absent key excludes nothing, and a
    /// predecessor with its successor count as one record in the largest
    /// overlap component.
    #[test]
    fn selector_supersession_edges() {
        let (absent_key, _) = bare_compaction(0x70, "");
        let lone = [bare_compaction(0x71, &absent_key)];
        let selection = select_authoritative_compaction_records(&lone).expect("resolves");
        assert_eq!(selection.excluded().count(), 0);
        assert_eq!(selection.largest_component(), 1);

        let chain = compaction_chain(2);
        let selection = select_authoritative_compaction_records(&chain).expect("resolves");
        assert_eq!(selection.largest_component(), 1);
        assert!(selection.losing().is_empty());
        assert_eq!(
            selection.superseded(),
            &HashSet::from([chain[1].0.as_str()])
        );
    }

    /// The rewrite chase treats a superseding compaction record as a link: a
    /// rewrite naming C2, which names C1, supersedes both.
    ///
    /// Flipped line: the `if comp.superseded_record_key.is_empty()` return in
    /// `resolve_rewrite_supersession`, made unconditional (a compaction record
    /// ends the chain, as before). `superseded` is then only `{C2}`.
    #[test]
    fn rewrite_chase_passes_through_a_version_2_record() {
        let chain = compaction_chain(2);
        let (c2_key, c2) = &chain[0];
        let (c1_key, c1) = &chain[1];
        let rewrite = bare_superseding_rewrite(c2_key);
        let rewrite_key = "t/aa/m/c/0000/19700101T10/rw.1111111111111111.cmt";
        let compaction_by_key: HashMap<&str, &CompactionRecord> =
            [(c2_key.as_str(), c2), (c1_key.as_str(), c1)]
                .into_iter()
                .collect();
        let rewrite_by_key: HashMap<&str, &RewriteRecord> =
            [(rewrite_key, &rewrite)].into_iter().collect();
        let mut excluded = HashSet::new();
        let mut superseded = HashSet::new();
        resolve_rewrite_supersession(
            rewrite_key,
            &rewrite,
            "bucket",
            &compaction_by_key,
            &rewrite_by_key,
            &mut excluded,
            &mut superseded,
        )
        .expect("the chain resolves");
        assert_eq!(superseded, HashSet::from([c2_key.clone(), c1_key.clone()]));
        assert_eq!(excluded.len(), 1, "C1 and C2 name the same one input");

        // Dominance reads the same chase: a sibling superseding record naming C1
        // is dominated because the rewrite reached C1 through C2.
        let (sibling_key, sibling) = bare_compaction(0x40, c1_key);
        let compactions = vec![
            chain[0].clone(),
            chain[1].clone(),
            (sibling_key.clone(), sibling),
        ];
        let rewrites = [(rewrite_key, &rewrite)];
        let dominated = erasure_dominated_compaction_records(&compactions, &rewrites, "bucket")
            .expect("dominance resolves");
        assert!(dominated.contains(sibling_key.as_str()), "{dominated:?}");
    }

    fn l0_input(seq: u64) -> ravel_proto::commit::v1::CompactionInputIdentity {
        ravel_proto::commit::v1::CompactionInputIdentity {
            writer_id: Uuid::from_u128(1).to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        }
    }

    /// A version 1 compaction record at hour 10 over the L0 inputs `seqs`.
    fn version_1_over(hash_byte: u8, seqs: &[u64]) -> (String, CompactionRecord) {
        let (_, mut record) = bare_compaction(hash_byte, "");
        record.inputs = seqs.iter().copied().map(l0_input).collect();
        let key = keys::compaction_record_key_for(&record).expect("record key");
        (key, record)
    }

    /// A rewrite record over the raw L0 inputs `seqs`.
    fn raw_rewrite_over(seqs: &[u64]) -> RewriteRecord {
        let mut record = bare_superseding_rewrite("");
        record.inputs = seqs.iter().copied().map(l0_input).collect();
        record
    }

    const REWRITE_A: &str = "t/aa/m/c/0000/19700101T10/rw.aaaaaaaaaaaaaaaa.cmt";
    const REWRITE_B: &str = "t/aa/m/c/0000/19700101T10/rw.bbbbbbbbbbbbbbbb.cmt";

    /// A version 1 record whose inputs one live rewrite covers exactly, or as a
    /// subset, is dominated and attributed to that rewrite; a version 1 record
    /// sharing no input with it is neither dominated nor a conflict.
    #[test]
    fn a_version_1_record_one_rewrite_covers_is_dominated() {
        let exact = version_1_over(0x10, &[1, 2]);
        let subset = version_1_over(0x11, &[2]);
        let disjoint = version_1_over(0x12, &[3]);
        let compactions = vec![exact.clone(), subset.clone(), disjoint.clone()];
        let rewrite = raw_rewrite_over(&[1, 2]);
        let rewrites = [(REWRITE_A, &rewrite)];
        let before = dominated_compaction_records_total();
        let dominated = erasure_dominated_compaction_records(&compactions, &rewrites, "bucket")
            .expect("dominance resolves");
        assert_eq!(
            dominated,
            HashSet::from([exact.0.as_str(), subset.0.as_str()])
        );
        assert!(
            dominated_compaction_records_total() >= before + 2,
            "both coverage-dominated records are counted"
        );
        let outcome =
            erasure_dominance(&compactions, &rewrites, "bucket").expect("dominance resolves");
        assert_eq!(
            outcome.version_1,
            HashMap::from([
                (exact.0.as_str(), REWRITE_A.to_string()),
                (subset.0.as_str(), REWRITE_A.to_string()),
            ])
        );
        assert!(outcome.conflicts.is_empty(), "{:?}", outcome.conflicts);
    }

    /// Coverage is per rewrite: a version 1 record whose inputs two live
    /// rewrites cover only between them is not dominated, and both rewrites
    /// are reported as conflicts.
    ///
    /// Flipped line: the `covering` search in `erasure_dominance`, replaced by
    /// a check against the union of every live rewrite's inputs. The record
    /// is then dominated and this test fails at the first assertion.
    #[test]
    fn coverage_spread_across_two_rewrites_is_not_dominance() {
        let spread = version_1_over(0x20, &[1, 2]);
        let compactions = vec![spread.clone()];
        let first = raw_rewrite_over(&[1]);
        let second = raw_rewrite_over(&[2]);
        let rewrites = [(REWRITE_A, &first), (REWRITE_B, &second)];
        let outcome =
            erasure_dominance(&compactions, &rewrites, "bucket").expect("dominance resolves");
        assert!(
            outcome.dominated.is_empty(),
            "union coverage dominated {:?}",
            outcome.dominated
        );
        assert_eq!(
            outcome.conflicts,
            vec![
                (spread.0.as_str(), REWRITE_A.to_string()),
                (spread.0.as_str(), REWRITE_B.to_string()),
            ]
        );
    }

    /// A version 1 record that shares some but not all of its inputs with a
    /// live rewrite is not dominated; the pair is a conflict, counted once per
    /// record by the counting wrapper.
    ///
    /// Flipped line: `identities.iter().all(..)` in the `covering` search in
    /// `erasure_dominance`, made `any`. The record is then dominated and this
    /// test fails at the first assertion.
    #[test]
    fn partial_coverage_is_a_counted_conflict() {
        let partial = version_1_over(0x30, &[1, 2]);
        let compactions = vec![partial.clone()];
        let rewrite = raw_rewrite_over(&[1]);
        let rewrites = [(REWRITE_A, &rewrite)];
        let before = erasure_overlap_conflicts_total();
        let dominated = erasure_dominated_compaction_records(&compactions, &rewrites, "bucket")
            .expect("dominance resolves");
        assert!(
            dominated.is_empty(),
            "partial coverage dominated {dominated:?}"
        );
        assert!(
            erasure_overlap_conflicts_total() > before,
            "the conflict is counted"
        );
        let outcome =
            erasure_dominance(&compactions, &rewrites, "bucket").expect("dominance resolves");
        assert_eq!(
            outcome.conflicts,
            vec![(partial.0.as_str(), REWRITE_A.to_string())]
        );
    }

    /// A version 1 record a rewrite's chain names is superseded by the chain,
    /// not by coverage: it is neither in the dominated set nor a conflict.
    #[test]
    fn a_version_1_record_a_chain_names_is_unchanged() {
        let named = version_1_over(0x40, &[1, 2]);
        let compactions = vec![named.clone()];
        let rewrite = bare_superseding_rewrite(&named.0);
        let rewrites = [(REWRITE_A, &rewrite)];
        let outcome =
            erasure_dominance(&compactions, &rewrites, "bucket").expect("dominance resolves");
        assert!(outcome.dominated.is_empty(), "{:?}", outcome.dominated);
        assert!(outcome.version_1.is_empty(), "{:?}", outcome.version_1);
        assert!(outcome.conflicts.is_empty(), "{:?}", outcome.conflicts);
    }

    /// A superseding record whose predecessor is a coverage-dominated version 1
    /// record is dominated too, and only the version 1 record is attributed to
    /// the rewrite by coverage.
    #[test]
    fn a_version_2_record_on_a_dominated_version_1_record_is_dominated() {
        let base = version_1_over(0x50, &[1, 2]);
        let (_, mut successor) = bare_compaction(0x51, &base.0);
        successor.inputs = base.1.inputs.clone();
        let successor_key = keys::compaction_record_key_for(&successor).expect("record key");
        let compactions = vec![base.clone(), (successor_key.clone(), successor)];
        let rewrite = raw_rewrite_over(&[1, 2]);
        let rewrites = [(REWRITE_A, &rewrite)];
        let outcome =
            erasure_dominance(&compactions, &rewrites, "bucket").expect("dominance resolves");
        assert_eq!(
            outcome.dominated,
            HashSet::from([base.0.as_str(), successor_key.as_str()])
        );
        assert_eq!(
            outcome.version_1,
            HashMap::from([(base.0.as_str(), REWRITE_A.to_string())])
        );
    }

    /// A superseding record that re-encodes a conflicting version 1 record
    /// shares the same inputs with the live rewrite and is not dominated, so
    /// it is a conflict too, and stays one once its predecessor is gone. The
    /// dominated and version 1 outputs are unchanged.
    ///
    /// Flipped line: the version 2 conflict loop at the end of
    /// `erasure_dominance` removed. Both `conflicts` assertions then fail: the
    /// first finds only the version 1 pair, the second an empty list.
    #[test]
    fn a_version_2_record_over_a_conflicting_record_is_a_conflict() {
        let base = version_1_over(0x60, &[1, 2, 3]);
        let (_, mut successor) = bare_compaction(0x61, &base.0);
        successor.inputs = base.1.inputs.clone();
        let successor_key = keys::compaction_record_key_for(&successor).expect("record key");
        let rewrite = raw_rewrite_over(&[1, 2]);
        let rewrites = [(REWRITE_A, &rewrite)];

        let both = vec![base.clone(), (successor_key.clone(), successor.clone())];
        let outcome = erasure_dominance(&both, &rewrites, "bucket").expect("dominance resolves");
        assert!(outcome.dominated.is_empty(), "{:?}", outcome.dominated);
        assert!(outcome.version_1.is_empty(), "{:?}", outcome.version_1);
        assert_eq!(
            outcome.conflicts,
            vec![
                (base.0.as_str(), REWRITE_A.to_string()),
                (successor_key.as_str(), REWRITE_A.to_string()),
            ]
        );

        let alone = vec![(successor_key.clone(), successor)];
        let outcome = erasure_dominance(&alone, &rewrites, "bucket").expect("dominance resolves");
        assert!(outcome.dominated.is_empty(), "{:?}", outcome.dominated);
        assert_eq!(
            outcome.conflicts,
            vec![(successor_key.as_str(), REWRITE_A.to_string())]
        );
    }

    async fn seed_provisioning_record(store: &MemoryStore, shard_count: u32) {
        use ravel_proto::sys::v1 as sysproto;
        let record = sysproto::ProvisioningRecord {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: sysproto::Signal::Metrics as i32,
            shard_count,
            created_unix_ns: 1,
            generations: Vec::new(),
            format_floors: Vec::new(),
            compat_epoch: 0,
            compat_fenced_unix_ns: 0,
        };
        store
            .put(
                &crate::provisioning::provisioning_key(&tenant(), Signal::Metrics),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("seed provisioning record");
    }

    /// ADR-0082: with provisioning enforcement on (as `build_catalog` sets it),
    /// a resolve for a (tenant, signal) whose recorded generation-0 shard_count
    /// (4) differs from the configured default (2) no longer fails. The record
    /// is present and decodable, so the resolve proceeds and routing uses the
    /// record's own generation history. Before this change the enforcement gate
    /// returned `CatalogError::Provisioning` and the `.expect(...)` on the `Ok`
    /// value below panicked.
    ///
    /// A segment is published on shard 3, outside the configured `shard_count`
    /// (2), and the snapshot is asserted to contain it: `resolve_fanout`
    /// derives its scan width from the record's generation history
    /// (`read_scan_generations`), not from the live config, so a resolver that
    /// (bug) only scans the configured `0..2` shards would still pass a
    /// weaker assertion that just checks the shard-0 segment or the segment
    /// count. FLIP (pre-fix demonstration): in `read_scan_generations`
    /// (this file), replace the `Some(generations) => Ok(generations)` arm's
    /// body with `Ok(vec![implicit_generation_zero(self.config.shard_count)])`,
    /// so a decoded generation history is discarded in favor of the live
    /// `shard_count` (2). The GET for shard 3's segment then never happens,
    /// `shard_3` below is `None`, and the `assert_eq!` on `segments.len()`
    /// fails (1 vs the expected 2).
    #[tokio::test]
    async fn resolve_tolerates_provisioning_record_drift() {
        // Reaches `validate_record` with recorded 4 against live 2, which
        // increments the process-global drift counter; hold the same lock the
        // exact-delta tests hold so a threaded run cannot interleave.
        let _guard = crate::provisioning::tests::SHARD_COUNT_DRIFT_TEST_LOCK
            .lock()
            .await;
        let store = Arc::new(MemoryStore::new());
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        publish_segment(&store, 0, 1, 500_000, now, now - 1_000, now).await;
        // Also published on shard 3, at or above the configured shard_count
        // (2) and reachable only because the record's own generation history
        // (recorded shard_count 4) widens the scan.
        publish_segment(&store, 3, 1, 500_000, now, now - 1_000, now).await;
        // The tenant's data was written under shard_count=4.
        seed_provisioning_record(&store, 4).await;

        // A catalog configured for 2 shards, with enforcement on.
        let catalog = Catalog::new(store.clone(), config(2))
            .expect("catalog")
            .with_provisioning_enforcement();
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("a drifted-but-decodable record must be tolerated (ADR-0082)");
        assert_eq!(
            snapshot.segments.len(),
            2,
            "the resolve serves both published segments rather than refusing"
        );
        let shard_3 = snapshot.segments.iter().find(|s| s.shard == 3);
        assert!(
            shard_3.is_some(),
            "shard 3 is outside the configured shard_count (2); it is only reachable by \
             scanning the record's own generation history (ADR-0082), got shards: {:?}",
            snapshot
                .segments
                .iter()
                .map(|s| s.shard)
                .collect::<Vec<_>>()
        );
    }

    /// Enforcement is opt-in: a catalog built without
    /// `with_provisioning_enforcement` (as every existing direct-construction
    /// caller does) resolves normally even when a disagreeing record exists, so
    /// this change does not alter behavior for those callers.
    #[tokio::test]
    async fn resolve_without_enforcement_ignores_provisioning_record() {
        let store = Arc::new(MemoryStore::new());
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        publish_segment(&store, 0, 1, 500_000, now, now - 1_000, now).await;
        seed_provisioning_record(&store, 4).await;

        let catalog = Catalog::new(store.clone(), config(2)).expect("catalog");
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("enforcement off: resolve ignores the provisioning record");
    }

    /// Issue #729: with provisioning enforcement on, the generation-history
    /// read every resolve performs must be an accounted GET through
    /// `guarded_get`, not a raw `store.get`. Both catalogs are warmed with one
    /// resolve (populating the record/HEAD caches, and memoizing the enforced
    /// catalog's one-shot `shard_count` check), then a second resolve is
    /// measured on each so the two run under identical cache warmth. The only
    /// GET that then differs is the always-fresh generation read: enforcement
    /// off synthesizes generation 0 with no store read, enforcement on reads
    /// the record, so the enforced resolve issues exactly one more GET.
    ///
    /// FLIP (pre-fix demonstration): in `Catalog::read_scan_generations`,
    /// replace `read_generations_accounted(&getter, tenant, signal)` with the
    /// raw `read_generations_from_store(self.store.as_ref(), tenant, signal)`.
    /// The generation GET then bypasses `guarded_get`, `on` stays equal to
    /// `off`, and the `on == off + 1` assertion fails.
    #[tokio::test]
    async fn provisioning_generation_read_is_accounted_get() {
        let store = Arc::new(MemoryStore::new());
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        publish_segment(&store, 0, 1, 500_000, now, now - 1_000, now).await;
        // A record whose shard_count matches the configured value, so the
        // resolve's scan set (and therefore every non-provisioning GET) is
        // identical with enforcement on and off; the only difference is the
        // provisioning read this change accounts for.
        seed_provisioning_record(&store, 1).await;
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };

        // Measure the second resolve of a catalog, after a warm-up resolve, so
        // the record/HEAD caches are populated identically for both variants.
        async fn measured_gets(catalog: &Catalog, range: TimeRange, now: i64) -> u64 {
            catalog
                .resolve(&tenant(), Signal::Metrics, range, &[], now)
                .await
                .expect("warm-up resolve");
            let acc = QueryAccounting::new();
            catalog
                .resolve_with_accounting(&tenant(), Signal::Metrics, range, &[], now, &acc)
                .await
                .expect("measured resolve");
            acc.snapshot().s3_requests(AccountedOp::Get)
        }

        let off_catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_monotonic_clock(Arc::new(FrozenMono));
        let off = measured_gets(&off_catalog, range, now).await;

        let on_catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_monotonic_clock(Arc::new(FrozenMono))
            .with_provisioning_enforcement();
        let on = measured_gets(&on_catalog, range, now).await;

        assert_eq!(
            off, 0,
            "warm resolve GET count with enforcement off: none, HEAD's absence is cached"
        );
        assert_eq!(
            on,
            off + 1,
            "enforcement on adds exactly the generation-history GET, routed through guarded_get"
        );
    }

    /// Issue #729: the resolve-path provisioning read is bounded by the resolve
    /// request semaphore because it funnels through `guarded_get`, which holds a
    /// permit around the store call. A FaultStore hold on the
    /// provisioning-record GET blocks the resolve while that permit is held; a
    /// raw `store.get` would issue the same GET but acquire no permit.
    ///
    /// FLIP (pre-fix demonstration): revert `enforce_provisioning_once` to the
    /// raw `validate_or_adopt(self.store.as_ref(), .., CheckOnly)` call (and
    /// `read_scan_generations` to `read_generations_from_store`). The held
    /// provisioning GET then holds no resolve permit, so `available_permits()`
    /// stays at `DEFAULT_RESOLVE_PREFIX_CONCURRENCY` (the default ceiling)
    /// and the `== DEFAULT_RESOLVE_PREFIX_CONCURRENCY - 1` assertion fails.
    #[tokio::test]
    async fn provisioning_read_holds_a_resolve_semaphore_permit() {
        let mem = MemoryStore::new();
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        publish_segment(&mem, 0, 1, 500_000, now, now - 1_000, now).await;
        seed_provisioning_record(&mem, 1).await;
        let store = Arc::new(FaultStore::new(mem, FaultPlan::empty()));

        // Hold every provisioning-record GET inside the store until released.
        // On a fresh enforcement-on catalog the first such GET is the
        // `shard_count` enforcement check (`enforce_provisioning_once`), which
        // runs before the listing fan-out.
        let gate = store.hold(Op::Get, Some("/prov".to_string()), Occurrence::Always);

        let catalog = Arc::new(
            Catalog::new(store.clone(), config(1))
                .expect("catalog")
                .with_provisioning_enforcement(),
        );
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };

        assert_eq!(
            catalog.request_semaphore.available_permits(),
            crate::config::DEFAULT_RESOLVE_PREFIX_CONCURRENCY,
            "no permit is held before the resolve starts"
        );

        let acc = QueryAccounting::new();
        let acc_task = acc.clone();
        let cat_task = catalog.clone();
        let task = tokio::spawn(async move {
            cat_task
                .resolve_with_accounting(&tenant(), Signal::Metrics, range, &[], now, &acc_task)
                .await
        });

        gate.wait_until_held(1).await;
        assert_eq!(
            gate.held_count(),
            1,
            "the provisioning-record GET is in flight, blocked inside the store"
        );
        assert_eq!(
            catalog.request_semaphore.available_permits(),
            crate::config::DEFAULT_RESOLVE_PREFIX_CONCURRENCY - 1,
            "the held provisioning GET holds a resolve semaphore permit: it routed through \
             guarded_get, not a raw store.get"
        );

        // Release every held provisioning GET (the enforcement check, then the
        // generation-history read) so the resolve runs to completion. Bounded so
        // a resolve that blocks on something other than this gate fails the test
        // instead of hanging the suite.
        let mut spins = 0;
        while !task.is_finished() {
            for id in gate.held() {
                gate.release(id);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            spins += 1;
            assert!(
                spins < 10_000,
                "resolve did not finish after releasing every held provisioning GET"
            );
        }
        let snapshot = task.await.expect("join resolve task").expect("resolve");
        assert_eq!(
            snapshot.segments.len(),
            1,
            "once unblocked the resolve returns the published segment"
        );
    }

    /// Issue #1238: the resolve path's per-bucket prewarm fan-out
    /// (`Catalog::prewarm_commit_records`) issues commit-record GETs
    /// concurrently up to `CatalogConfig::resolve_get_concurrency`, enforced
    /// by the resolve-wide semaphore (`Catalog::request_semaphore`), not a
    /// fixed constant. A `FaultStore` hold on every commit-record GET
    /// (key suffix `.cmt`) lets the test observe the exact number in flight
    /// at once; a plain counter over `MemoryStore` alone could never observe
    /// more than one in flight, since nothing in that path ever yields
    /// control back before completing.
    ///
    /// Checked at two different configured values (8 and 32) so a
    /// coincidental match against one hardcoded fan-out width cannot pass
    /// this test.
    ///
    /// FLIP (pre-fix demonstration): before this change, every one of these
    /// sites read the fixed `MAX_CONCURRENT_REQUESTS = 16` constant
    /// (catalog.rs:45 prior to this change) instead of
    /// `self.config.resolve_get_concurrency`. Configuring 64 against that
    /// code holds the fan-out at 16 in flight forever: `gate.wait_until_held(64)`
    /// never returns and the test hangs instead of asserting `== 64`.
    #[tokio::test]
    async fn resolve_fan_out_reaches_the_configured_concurrency() {
        assert_fan_out_peaks_at(8).await;
        assert_fan_out_peaks_at(32).await;
    }

    /// Publishes `concurrency * 4` commit records into one `(shard, hour)`
    /// bucket -- comfortably more than the configured concurrency, so the
    /// prewarm fan-out has enough keys to saturate the semaphore twice over
    /// -- then asserts the observed peak in-flight commit-record GET count
    /// equals `concurrency` exactly, on two separate waves.
    async fn assert_fan_out_peaks_at(concurrency: usize) {
        let mem = MemoryStore::new();
        let hour = 500_000u32;
        let now = i64::from(hour) * NS_PER_HOUR + 30 * 60_000_000_000;
        let tail = concurrency * 4;
        for seq in 1..=tail as u64 {
            publish_segment(&mem, 0, seq, hour, now, now - 1_000, now).await;
        }
        let store = Arc::new(FaultStore::new(mem, FaultPlan::empty()));
        // Hold every commit-record GET (".cmt"). The provisioning-record GET
        // (`/prov`) and any HEAD/listing calls this resolve issues use a
        // different key shape and pass straight through.
        let gate = store.hold(Op::Get, Some(".cmt".to_string()), Occurrence::Always);

        let catalog = Arc::new(
            Catalog::new(
                store.clone(),
                CatalogConfig {
                    resolve_get_concurrency: concurrency,
                    ..config(1)
                },
            )
            .expect("catalog"),
        );
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let acc = QueryAccounting::new();
        let cat_task = catalog.clone();
        let task = tokio::spawn(async move {
            cat_task
                .resolve_with_accounting(&tenant(), Signal::Metrics, range, &[], now, &acc)
                .await
        });

        wait_until_held_bounded(&gate, concurrency).await;
        assert_eq!(
            gate.held_count(),
            concurrency,
            "exactly the configured number of commit-record GETs are in flight at once \
             (concurrency = {concurrency})"
        );

        // Release the first wave and confirm the fan-out refills to exactly
        // the same bound from the remaining keys, not just once by chance.
        for id in gate.held() {
            gate.release(id);
        }
        wait_until_held_bounded(&gate, concurrency).await;
        assert_eq!(
            gate.held_count(),
            concurrency,
            "the fan-out refills to exactly the configured bound on a second wave \
             (concurrency = {concurrency})"
        );

        let mut spins = 0;
        while !task.is_finished() {
            for id in gate.held() {
                gate.release(id);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            spins += 1;
            assert!(
                spins < 10_000,
                "resolve did not finish after releasing every held commit-record GET \
                 (concurrency = {concurrency})"
            );
        }
        let snapshot = task.await.expect("join resolve task").expect("resolve");
        assert_eq!(
            snapshot.segments.len(),
            tail,
            "every published segment is present once the fan-out drained \
             (concurrency = {concurrency})"
        );
    }

    /// Waits until `n` calls are held, but bounded: `GateHandle::wait_until_held`
    /// parks forever if the fan-out under test never reaches `n`, which turns a
    /// regression (a fan-out site still reading a fixed constant, capped below
    /// `n`) into a hung test run instead of a failing assertion. Panics naming
    /// the observed count on timeout.
    async fn wait_until_held_bounded(gate: &GateHandle, n: usize) {
        if tokio::time::timeout(Duration::from_secs(5), gate.wait_until_held(n))
            .await
            .is_err()
        {
            panic!(
                "held {}, expected {n}: fan-out never reached the configured concurrency \
                 within 5s",
                gate.held_count()
            );
        }
    }

    /// Second acceptance case for the same fix (Issue #1238 review round 2):
    /// `assert_fan_out_peaks_at` above publishes every record into ONE
    /// `(shard, hour)` bucket, so it only exercises
    /// `Catalog::prewarm_commit_records` -- every other `.buffered`/
    /// `buffer_unordered` fan-out site (both call sites inside
    /// `Catalog::list_window_bounded`, `Catalog::list_window_by_prefix`,
    /// `Catalog::prewarm_compaction_records`) iterates a single element
    /// there and cannot prove anything about its width. This drives
    /// `load_snapshot_parts`'s buffered fan-out (`snapshot_resolve.rs`,
    /// the snapshot-part load, the hot path for a FOLDED tenant): fold the
    /// tenant first with `snapshot_part_max_entries: 1` so `concurrency * 4`
    /// distinct sealed hours each seal into their own snapshot part,
    /// comfortably more parts than the configured concurrency, then resolve
    /// over a fresh catalog (empty part cache) and observe the exact number
    /// of part GETs in flight at once.
    ///
    /// FLIP (pre-fix demonstration): this proves only the lower direction --
    /// `guarded_get` acquires `Catalog::request_semaphore`, sized from the
    /// same knob, on every part GET, so a hardcoded width BELOW the
    /// configured value at `load_snapshot_parts`'s fan-out site still fails
    /// this test (revert it to a literal `.buffered(16)`; at
    /// `concurrency = 32` the fan-out never exceeds 16 in flight, so this
    /// fails with "held 16, expected 32" via `wait_until_held_bounded`
    /// instead of hanging CI). A hardcoded width ABOVE the configured value
    /// at that site is masked by the semaphore and still passes; this is
    /// structural, not a gap this test closes.
    #[tokio::test]
    async fn resolve_fan_out_reaches_the_configured_concurrency_after_fold() {
        assert_folded_snapshot_fan_out_peaks_at(32, 128, 32).await;
    }

    /// ADR-3692 decision 1: three sealed parts (one hour each) and one listed
    /// hour above the watermark. Every sealed segment's origin names a part
    /// handle and an ordinal whose entry in that part's own bytes is the same
    /// data key, the listed segment's origin is `None`, and the snapshot and
    /// origins equal what `resolve_pruned_with_admission` returns for the
    /// same call.
    #[tokio::test]
    async fn resolve_pruned_with_parts_returns_origins_parallel_to_segments() {
        let (store, range, now) = three_sealed_parts_and_a_listed_hour().await;

        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let (snapshot, origins, parts) = catalog
            .resolve_pruned_with_parts(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                now,
                None,
                &QueryAccounting::new(),
            )
            .await
            .expect("resolve with parts");
        assert_eq!(snapshot.segments.len(), 4);
        assert_eq!(parts.origin.len(), snapshot.segments.len());
        assert_eq!(parts.parts.len(), 3);
        assert_eq!(parts.charged_bytes(), parts.heap_bytes());
        assert!(parts.heap_bytes() > 0);

        let fresh = Catalog::new(store.clone(), config(1)).expect("catalog");
        let (plain_snapshot, plain_origins) = fresh
            .resolve_pruned_with_admission(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                now,
                None,
                &QueryAccounting::new(),
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot, plain_snapshot);
        assert_eq!(origins, plain_origins);

        let mut part_bytes: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
        let snap_prefix = format!(
            "t/{}/catalog/{}/snap/",
            tenant().to_hex(),
            Signal::Metrics.key_prefix()
        );
        for meta in ravel_object_store::list_all(store.as_ref(), &snap_prefix)
            .await
            .expect("list parts")
        {
            if !meta.key.ends_with(".csnap") {
                continue;
            }
            let bytes = store
                .get(&meta.key, GetRange::Full)
                .await
                .expect("part")
                .data
                .to_vec();
            part_bytes.insert(blake3::hash(&bytes).as_bytes().to_vec(), bytes);
        }

        let mut sealed = 0;
        for ((segment, origin), part_origin) in snapshot
            .segments
            .iter()
            .zip(&origins.origins)
            .zip(&parts.origin)
        {
            match origin {
                SegmentOrigin::SealedBelowWatermark => {
                    sealed += 1;
                    let at = part_origin.expect("a sealed segment names its part");
                    let handle = &parts.parts[at.part as usize];
                    let bytes = part_bytes.get(&handle.blake3).expect("the part object");
                    let decoded = crate::snapshot_format::decode_part(
                        bytes,
                        &crate::snapshot_format::PartLimits::default(),
                    )
                    .expect("decode part");
                    assert_eq!(decoded.entries.len() as u64, handle.entry_count);
                    let from_part = crate::snapshot_resolve::build_segment_ref_from_entry(
                        &tenant(),
                        Signal::Metrics,
                        &decoded.entries[at.ordinal as usize],
                    )
                    .expect("entry");
                    assert_eq!(from_part.data_object_key, segment.data_object_key);
                    assert_eq!(decoded.header.watermark_hour, handle.watermark_hour);
                }
                other => {
                    assert_eq!(*other, SegmentOrigin::Recent);
                    assert_eq!(*part_origin, None, "a listed segment has no part");
                }
            }
        }
        assert_eq!(sealed, 3);
    }

    /// `resolve_pruned_with_parts` builds its handles behind `Extra::Parts`;
    /// every other resolve entry passes another `Extra` and runs the code it ran
    /// before, so its output is unchanged by construction (the equality in
    /// the test above is the output half). This is the cost half: two fresh
    /// catalogs over one store, and the one that did not ask for handles
    /// holds exactly the handles' charge less on the budget.
    #[tokio::test]
    async fn the_other_resolve_methods_are_byte_for_byte_unchanged() {
        let (store, range, now) = three_sealed_parts_and_a_listed_hour().await;
        let plain = Catalog::new(store.clone(), config(1)).expect("catalog");
        let with_parts = Catalog::new(store.clone(), config(1)).expect("catalog");
        let (plain_snapshot, _) = plain
            .resolve_pruned_with_admission(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                now,
                None,
                &QueryAccounting::new(),
            )
            .await
            .expect("resolve");
        let (snapshot, _, parts) = with_parts
            .resolve_pruned_with_parts(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                now,
                None,
                &QueryAccounting::new(),
            )
            .await
            .expect("resolve with parts");
        assert_eq!(snapshot, plain_snapshot);
        assert_eq!(
            with_parts.memory_budget.reserved(),
            plain.memory_budget.reserved() + parts.charged_bytes()
        );
        drop(parts);
        assert_eq!(
            with_parts.memory_budget.reserved(),
            plain.memory_budget.reserved(),
            "the handles' charge is released with them"
        );
    }

    /// Three hours folded into one sealed part each, and one more hour
    /// published above the watermark; returns the store, a range over all
    /// four and the resolve's `now_ns`.
    async fn three_sealed_parts_and_a_listed_hour() -> (Arc<MemoryStore>, TimeRange, i64) {
        let store = Arc::new(MemoryStore::new());
        let base_hour = 500_000u32;
        let margin = crate::DEFAULT_MAX_FLUSH_LIFETIME_NS
            + crate::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
            + crate::DEFAULT_FOLD_SAFETY_MARGIN_NS;
        for offset in 0..3u32 {
            let hour = base_hour + offset;
            let created = (i64::from(hour) + 1) * NS_PER_HOUR - 1_000;
            publish_segment(
                &store,
                0,
                u64::from(offset) + 1,
                hour,
                created,
                created - 1_000,
                created,
            )
            .await;
        }
        let fold_now = (i64::from(base_hour + 2) + 1) * NS_PER_HOUR + margin;
        let fold_catalog = Catalog::new(
            store.clone(),
            CatalogConfig {
                snapshot_part_max_entries: 1,
                ..config(1)
            },
        )
        .expect("fold catalog");
        let report = fold_catalog
            .fold(
                &tenant(),
                Signal::Metrics,
                Uuid::new_v4(),
                fold_now,
                &[],
                None,
            )
            .await
            .expect("fold");
        assert_eq!(report.parts_total, 3);

        let recent_hour = base_hour + 4;
        let created = (i64::from(recent_hour) + 1) * NS_PER_HOUR - 1_000;
        publish_segment(&store, 0, 9, recent_hour, created, created - 1_000, created).await;
        let now = created + 1_000;
        let range = TimeRange {
            start_ns: i64::from(base_hour) * NS_PER_HOUR,
            end_ns: now,
        };
        (store, range, now)
    }

    /// ADR-1733 decision 1, the per-prefix half: every part of one snapshot
    /// sits under that snapshot's single `.../snap/` prefix, and the part
    /// fan-out runs at the ceiling's width, so at a ceiling above the
    /// per-prefix bound it is the per-prefix bound that must decide the peak.
    /// 320 parts and a ceiling of 1,024 leave both other candidates
    /// distinguishable: 128 is neither 320 nor 1,024.
    ///
    /// FLIP: key the per-prefix bound by the shard-hour commit prefix again
    /// (restore `request_key_prefix` to a segment walk returning `None` for
    /// anything that is not `t/<hash>/<signal>/c/<shard>/<hour>/`), and
    /// snapshot parts take no prefix permit at all: only the ceiling holds
    /// them back, and the first assertion fails with a peak far above the 128
    /// expected, bounded only by the 1,024 ceiling and the 320 parts.
    #[tokio::test]
    async fn snapshot_part_fan_out_is_held_to_the_per_prefix_bound() {
        assert_folded_snapshot_fan_out_peaks_at(
            1_024,
            320,
            CatalogConfig::default().resolve_prefix_concurrency,
        )
        .await;
    }

    /// Folds `part_count` sealed hours into one part each, then resolves
    /// through a gate on the part GETs under a ceiling of `ceiling`, and
    /// asserts the fan-out peaks at exactly `expected_peak` twice over.
    async fn assert_folded_snapshot_fan_out_peaks_at(
        ceiling: usize,
        part_count: usize,
        expected_peak: usize,
    ) {
        assert!(
            part_count >= expected_peak * 2,
            "the second wave needs {expected_peak} parts still unfetched"
        );
        let store = Arc::new(MemoryStore::new());
        let base_hour = 500_000u32;
        let last_hour = base_hour + part_count as u32 - 1;
        let fold_margin = crate::DEFAULT_MAX_FLUSH_LIFETIME_NS
            + crate::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
            + crate::DEFAULT_FOLD_SAFETY_MARGIN_NS;
        let now_ns = (i64::from(last_hour) + 1) * NS_PER_HOUR + fold_margin;

        // One entry per hour: at `snapshot_part_max_entries = 1` the fold
        // seals every hour into its own part (fold.rs's
        // `ceiling_crossing_produces_multiple_parts` establishes this split
        // rule), so `part_count` distinct sealed hours produce exactly
        // `part_count` snapshot parts.
        for offset in 0..part_count as u32 {
            let hour = base_hour + offset;
            let created = (i64::from(hour) + 1) * NS_PER_HOUR - 1_000;
            publish_segment(
                &store,
                0,
                u64::from(offset) + 1,
                hour,
                created,
                created - 1_000,
                created,
            )
            .await;
        }

        let fold_cfg = CatalogConfig {
            snapshot_part_max_entries: 1,
            ..config(1)
        };
        let fold_catalog = Catalog::new(store.clone(), fold_cfg).expect("fold catalog");
        let fold_report = fold_catalog
            .fold(
                &tenant(),
                Signal::Metrics,
                Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold");
        assert_eq!(
            fold_report.parts_total, part_count as u64,
            "one entry per hour at snapshot_part_max_entries = 1 seals one part per hour"
        );

        // A fresh store handle (FaultStore around the same underlying
        // MemoryStore) and a fresh Catalog (empty part cache), so
        // `load_snapshot_parts` must fetch every part instead of serving any
        // of them from cache.
        let gated_store = Arc::new(FaultStore::new(store.clone(), FaultPlan::empty()));
        let gate = gated_store.hold(Op::Get, Some(".csnap".to_string()), Occurrence::Always);
        let resolve_catalog = Arc::new(
            Catalog::new(
                gated_store.clone(),
                CatalogConfig {
                    resolve_get_concurrency: ceiling,
                    ..config(1)
                },
            )
            .expect("resolve catalog"),
        );

        let range = TimeRange {
            start_ns: i64::from(base_hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };
        let acc = QueryAccounting::new();
        let cat_task = resolve_catalog.clone();
        let task = tokio::spawn(async move {
            cat_task
                .resolve_with_accounting(&tenant(), Signal::Metrics, range, &[], now_ns, &acc)
                .await
        });

        wait_until_held_bounded(&gate, expected_peak).await;
        assert_eq!(
            gate.held_count(),
            expected_peak,
            "exactly {expected_peak} snapshot-part GETs are in flight at once \
             (ceiling = {ceiling}, parts = {part_count})"
        );

        // Release the first wave and confirm the fan-out refills to exactly
        // the same bound, not just once by chance.
        for id in gate.held() {
            gate.release(id);
        }
        wait_until_held_bounded(&gate, expected_peak).await;
        assert_eq!(
            gate.held_count(),
            expected_peak,
            "the fan-out refills to exactly the same bound on a second wave \
             (ceiling = {ceiling}, parts = {part_count})"
        );

        let mut spins = 0;
        while !task.is_finished() {
            for id in gate.held() {
                gate.release(id);
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            spins += 1;
            assert!(
                spins < 10_000,
                "resolve did not finish after releasing every held snapshot-part GET \
                 (ceiling = {ceiling}, parts = {part_count})"
            );
        }
        task.await.expect("join resolve task").expect("resolve");
    }

    /// Issue #1238: `CatalogConfig::resolve_get_concurrency` defaults to 128,
    /// not the old fixed `MAX_CONCURRENT_REQUESTS = 16`. Measured against
    /// real S3 on a 10,000-record unsealed tail (one cold resolve each,
    /// 10,001 GETs and 13 LISTs at every level -- concurrency-bound, not
    /// request-count-bound): 23.157s at 16, 4.374s at 64, 2.341s at 128. A
    /// silent revert of the default fails this assertion.
    #[test]
    fn resolve_get_concurrency_defaults_to_128() {
        assert_eq!(CatalogConfig::default().resolve_get_concurrency, 128);
    }

    /// Issue #1238: a zero `resolve_get_concurrency` is rejected at
    /// `Catalog::new` with a typed error, never silently clamped to 1 (a
    /// zero-permit semaphore would deadlock every resolve forever, which is
    /// far worse than a rejected startup).
    ///
    /// FLIP (pre-fix demonstration): before this change `Catalog::new` never
    /// read `resolve_get_concurrency` at all (the semaphore was sized from
    /// the fixed `MAX_CONCURRENT_REQUESTS` constant), so this construction
    /// would return `Ok` instead of `Err(CatalogError::InvalidConfig(_))`.
    #[test]
    fn zero_resolve_get_concurrency_is_rejected() {
        let store = Arc::new(MemoryStore::new());
        let result = Catalog::new(
            store,
            CatalogConfig {
                resolve_get_concurrency: 0,
                ..config(1)
            },
        );
        match result {
            Err(CatalogError::InvalidConfig(msg)) => {
                assert_eq!(msg, "resolve_get_concurrency must be > 0");
            }
            Err(other) => panic!("expected CatalogError::InvalidConfig, got {other:?}"),
            Ok(_) => panic!("expected CatalogError::InvalidConfig, got Ok"),
        }
    }

    /// Issue #1238: `resolve_get_concurrency` above
    /// `MAX_RESOLVE_GET_CONCURRENCY` is rejected at `Catalog::new` with a
    /// typed error (past that ceiling, `tokio::sync::Semaphore::new` panics
    /// instead of failing typed).
    ///
    /// FLIP (pre-fix demonstration): deleting the upper-bound `if` block in
    /// `Catalog::new` leaves this test failing with `Ok` instead of
    /// `Err(CatalogError::InvalidConfig(_))`.
    #[test]
    fn resolve_get_concurrency_above_max_is_rejected() {
        let store = Arc::new(MemoryStore::new());
        let result = Catalog::new(
            store,
            CatalogConfig {
                resolve_get_concurrency: crate::config::MAX_RESOLVE_GET_CONCURRENCY + 1,
                ..config(1)
            },
        );
        match result {
            Err(CatalogError::InvalidConfig(msg)) => {
                assert_eq!(
                    msg,
                    "resolve_get_concurrency exceeds MAX_RESOLVE_GET_CONCURRENCY"
                );
            }
            Err(other) => panic!("expected CatalogError::InvalidConfig, got {other:?}"),
            Ok(_) => panic!("expected CatalogError::InvalidConfig, got Ok"),
        }
    }

    /// ADR-1733 decision 1: a zero `resolve_prefix_concurrency` is rejected
    /// at `Catalog::new` with a typed error, for the reason a zero ceiling
    /// is: a zero-permit prefix semaphore would deadlock every request that
    /// lands under a key prefix, which is every request with a separator in
    /// its key.
    ///
    /// FLIP: delete the `resolve_prefix_concurrency == 0` block in
    /// `Catalog::new` and this construction returns `Ok`.
    #[test]
    fn zero_resolve_prefix_concurrency_is_rejected() {
        let store = Arc::new(MemoryStore::new());
        let result = Catalog::new(
            store,
            CatalogConfig {
                resolve_prefix_concurrency: 0,
                ..config(1)
            },
        );
        match result {
            Err(CatalogError::InvalidConfig(msg)) => {
                assert_eq!(msg, "resolve_prefix_concurrency must be > 0");
            }
            Err(other) => panic!("expected CatalogError::InvalidConfig, got {other:?}"),
            Ok(_) => panic!("expected CatalogError::InvalidConfig, got Ok"),
        }
    }

    /// ADR-1733 decision 1: every resolve-path request is keyed by its own
    /// key prefix, the path up to and including its last separator. A commit
    /// record is still keyed by its shard-hour commit prefix, because that is
    /// what its parent path is; a LIST is keyed by the prefix it lists; and
    /// the objects that share one directory (a snapshot's parts, its postings
    /// and column stats) are keyed by that shared directory, which is what
    /// holds their fan-out to the per-prefix bound.
    #[test]
    fn every_request_is_keyed_by_its_own_key_prefix() {
        let hour = "t/aabb/m/c/0000/2026091612/";
        assert_eq!(
            request_key_prefix("t/aabb/m/c/0000/2026091612/000000000123"),
            Some(hour),
            "a commit record is keyed by its shard-hour prefix"
        );
        assert_eq!(
            request_key_prefix(hour),
            Some(hour),
            "a LIST of one shard-hour is keyed by that same prefix"
        );
        assert_eq!(
            request_key_prefix("t/aabb/m/c/0000/"),
            Some("t/aabb/m/c/0000/"),
            "a LIST of a whole shard is keyed by the prefix it lists"
        );
        assert_eq!(
            request_key_prefix("t/aabb/catalog/m/snap/000100.abcdef0123456789.csnap"),
            Some("t/aabb/catalog/m/snap/"),
            "every part of one snapshot shares the prefix that bounds them"
        );
        assert_eq!(
            request_key_prefix("t/aabb/catalog/m/idx/abcdef0123456789.npost"),
            Some("t/aabb/catalog/m/idx/"),
            "postings and column stats share their own prefix"
        );
        assert_eq!(
            request_key_prefix("t/aabb/catalog/m/HEAD"),
            Some("t/aabb/catalog/m/"),
            "a HEAD is keyed by its signal's catalog directory"
        );
        assert_eq!(request_key_prefix("t/aabb/m/c/0000"), Some("t/aabb/m/c/"));
        assert_eq!(request_key_prefix("head"), None, "no separator, no prefix");
        assert_eq!(request_key_prefix(""), None);
    }

    /// ADR-1733 decision 1: prefix semaphores are created lazily and dropped
    /// when idle, so the map is bounded by the prefixes in flight rather than
    /// by the bucket's history. A resolve holds one entry for the shard-hour
    /// it is reading while a GET under that prefix is held inside the store,
    /// and the map is empty again once the resolve finishes.
    ///
    /// FLIP: remove the `live.remove(&prefix)` call in
    /// `RequestPermits::drop` and the after-resolve assertion fails with 1
    /// entry left behind.
    #[tokio::test]
    async fn prefix_semaphores_are_created_lazily_and_dropped_when_idle() {
        let mem = MemoryStore::new();
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        publish_segment(&mem, 0, 1, 500_000, now, now - 1_000, now).await;
        let store = Arc::new(FaultStore::new(mem, FaultPlan::empty()));
        let gate = store.hold(Op::Get, Some("/c/".to_string()), Occurrence::Always);
        let catalog = Arc::new(Catalog::new(store.clone(), config(1)).expect("catalog"));
        assert_eq!(
            catalog.prefix_semaphores_live(),
            0,
            "no prefix has a semaphore before the first request"
        );

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let cat_task = catalog.clone();
        let task = tokio::spawn(async move {
            cat_task
                .resolve(&tenant(), Signal::Metrics, range, &[], now)
                .await
        });

        gate.wait_until_held(1).await;
        assert_eq!(
            catalog.prefix_semaphores_live(),
            1,
            "the shard-hour prefix whose record GET is in flight has a semaphore"
        );
        for id in gate.held() {
            gate.release(id);
        }
        task.await.expect("join resolve task").expect("resolve");
        assert_eq!(
            catalog.prefix_semaphores_live(),
            0,
            "the prefix semaphore is dropped once the prefix goes idle"
        );
    }

    /// Waits until `catalog` has exactly `n` prefix semaphores live, bounded
    /// the same way [`wait_until_held_bounded`] is: a request that never gets
    /// as far as taking its prefix's reference would otherwise hang the run
    /// instead of failing. Panics naming the observed count on timeout.
    async fn wait_until_prefix_semaphores(catalog: &Catalog, n: usize) {
        let reached = async {
            while catalog.prefix_semaphores_live() != n {
                tokio::task::yield_now().await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(5), reached)
            .await
            .is_err()
        {
            panic!(
                "{} prefix semaphores live, expected {n} within 5s",
                catalog.prefix_semaphores_live()
            );
        }
    }

    /// A request cancelled while it waits for a permit must still run the
    /// idle-prefix cleanup. `Catalog::acquire_request_permits` builds the
    /// guard that owns the prefix's reference before either `.await`, so
    /// dropping the future drops the guard and the entry goes with it.
    ///
    /// Two tenants under a ceiling of one: A's commit GET is held inside the
    /// store and holds the only ceiling permit, so B takes its own prefix's
    /// permit (uncontended, a different prefix) and then parks on the
    /// ceiling. Aborting B there is the cancellation the leak needs.
    ///
    /// FLIP: move the `RequestPermits` construction in
    /// `Catalog::acquire_request_permits` back below both `.await`s, filling
    /// its fields from locals as the original did, and the after-abort
    /// assertion fails with 2 prefixes live: B's entry is left in the map
    /// with nothing that will ever remove it.
    #[tokio::test]
    async fn a_request_cancelled_while_waiting_drops_its_prefix_semaphore() {
        let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = store.hold(Op::Get, Some("/c/".to_string()), Occurrence::Always);
        let catalog = Arc::new(
            Catalog::new(
                store.clone(),
                CatalogConfig {
                    resolve_get_concurrency: 1,
                    ..config(1)
                },
            )
            .expect("catalog"),
        );

        let key_a = "t/aaaaaaaaaaaaaaaa/m/c/0000/2026091612/000000000001";
        let key_b = "t/bbbbbbbbbbbbbbbb/m/c/0000/2026091612/000000000001";

        let cat_a = Arc::clone(&catalog);
        let task_a = tokio::spawn(async move {
            let accounting = QueryAccounting::new();
            cat_a.guarded_get(key_a, GetRange::Full, &accounting).await
        });
        wait_until_held_bounded(&gate, 1).await;
        assert_eq!(
            catalog.prefix_semaphores_live(),
            1,
            "A's prefix has a semaphore while its GET is held inside the store"
        );

        let cat_b = Arc::clone(&catalog);
        let task_b = tokio::spawn(async move {
            let accounting = QueryAccounting::new();
            cat_b.guarded_get(key_b, GetRange::Full, &accounting).await
        });
        wait_until_prefix_semaphores(&catalog, 2).await;

        task_b.abort();
        assert!(
            task_b
                .await
                .expect_err("B was aborted while waiting on the ceiling")
                .is_cancelled()
        );
        assert_eq!(
            catalog.prefix_semaphores_live(),
            1,
            "the cancelled request's prefix semaphore is removed, leaving only A's"
        );

        for id in gate.held() {
            gate.release(id);
        }
        // A's key was never written, so its GET reaches the store and comes
        // back `NotFound`. Asserting the outcome keeps the release path
        // honest: a GET that never ran (or failed on a permit) would leave
        // the same empty map as a GET that ran and found nothing.
        let result_a = task_a.await.expect("join A");
        assert!(
            matches!(result_a, Err(StoreError::NotFound)),
            "A's GET runs once released and reports the absent object, got {result_a:?}"
        );
        assert_eq!(
            catalog.prefix_semaphores_live(),
            0,
            "no prefix semaphore outlives the requests that created it"
        );
    }

    /// A request cancelled while it waits for its PREFIX permit must also run
    /// the idle-prefix cleanup. The test above covers a future parked on the
    /// process ceiling, which is the other of the two `.await`s in
    /// `Catalog::acquire_request_permits`; this one enters the prefix wait,
    /// which no other test reaches.
    ///
    /// One prefix under a per-prefix bound of one: A's commit GET is held
    /// inside the store and holds that prefix's only permit, so B, on the same
    /// prefix, parks on the prefix semaphore rather than on the ceiling (which
    /// is the default 128 and has 127 permits free). The in-flight count
    /// before the abort is what pins B as parked THERE.
    ///
    /// Scope note: the `live == 0` assertion at the end cannot fail on its
    /// own, because A shares B's prefix and A's own drop removes the entry
    /// whatever B did. What this test pins is the prefix-wait state and that
    /// leaving it drops both of B's references; the removal itself is pinned
    /// by the two tests above.
    #[tokio::test]
    async fn a_request_cancelled_waiting_on_its_prefix_permit_releases_it() {
        let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = store.hold(Op::Get, Some("/c/".to_string()), Occurrence::Always);
        let catalog = Arc::new(
            Catalog::new(
                store.clone(),
                CatalogConfig {
                    resolve_prefix_concurrency: 1,
                    ..config(1)
                },
            )
            .expect("catalog"),
        );

        let prefix = "t/aaaaaaaaaaaaaaaa/m/c/0000/2026091612/";
        let key_a = "t/aaaaaaaaaaaaaaaa/m/c/0000/2026091612/000000000001";
        let key_b = "t/aaaaaaaaaaaaaaaa/m/c/0000/2026091612/000000000002";

        let cat_a = Arc::clone(&catalog);
        let task_a = tokio::spawn(async move {
            let accounting = QueryAccounting::new();
            cat_a.guarded_get(key_a, GetRange::Full, &accounting).await
        });
        wait_until_held_bounded(&gate, 1).await;
        assert_eq!(
            catalog.prefix_requests_in_flight(prefix),
            Some(1),
            "A alone holds the prefix's only permit while its GET is held"
        );

        let cat_b = Arc::clone(&catalog);
        let task_b = tokio::spawn(async move {
            let accounting = QueryAccounting::new();
            cat_b.guarded_get(key_b, GetRange::Full, &accounting).await
        });
        wait_until_prefix_requests(&catalog, prefix, 2).await;
        assert_eq!(
            gate.held().len(),
            1,
            "B is parked on the prefix permit, so its GET has not reached the store"
        );

        task_b.abort();
        assert!(
            task_b
                .await
                .expect_err("B was aborted while waiting on the prefix permit")
                .is_cancelled()
        );
        assert_eq!(
            catalog.prefix_requests_in_flight(prefix),
            Some(1),
            "the cancelled waiter drops both its references, leaving only A's"
        );

        for id in gate.held() {
            gate.release(id);
        }
        let result_a = task_a.await.expect("join A");
        assert!(
            matches!(result_a, Err(StoreError::NotFound)),
            "A's GET runs once released and reports the absent object, got {result_a:?}"
        );
        assert_eq!(
            catalog.prefix_semaphores_live(),
            0,
            "no prefix semaphore outlives the requests that created it"
        );
    }

    /// Waits until `prefix` has exactly `n` requests in flight, bounded the
    /// same way [`wait_until_prefix_semaphores`] is. Panics naming the
    /// observed count on timeout.
    async fn wait_until_prefix_requests(catalog: &Catalog, prefix: &str, n: usize) {
        let reached = async {
            while catalog.prefix_requests_in_flight(prefix) != Some(n) {
                tokio::task::yield_now().await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(5), reached)
            .await
            .is_err()
        {
            panic!(
                "{:?} requests in flight on {prefix}, expected {n} within 5s",
                catalog.prefix_requests_in_flight(prefix)
            );
        }
    }

    /// ADR-1733 decision 1: two requests leaving one prefix at the same time
    /// must leave no entry behind. `RequestPermits::drop` decides by reference
    /// count, so it releases its OWN reference under the map lock and reads
    /// the count afterwards. Reading the count first instead lets each of two
    /// concurrent droppers see the other's reference still alive, so each
    /// declines to remove and the entry stays resident with nothing left that
    /// would ever remove it.
    ///
    /// FLIP: in `RequestPermits::drop`, read `Arc::strong_count(&semaphore)
    /// == 2` inside the `if` and release the lock before `drop(semaphore)`
    /// (the ordering this replaced), AND widen the window between the two
    /// with a `std::thread::yield_now()`: this then fails on round 0 with 1
    /// prefix semaphore live and 0 requests in flight, which is the leaked
    /// entry. The revert alone does not fail it in practice: the window
    /// between releasing the lock and releasing the reference is a couple of
    /// instructions, and the contender is parked on the mutex, so the losing
    /// interleaving is rare enough that 80,000 drops did not hit it. With the
    /// ordering below, the same widened experiment still passes, because the
    /// two reference releases are serialized by the lock rather than racing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_drops_on_one_prefix_leave_nothing_behind() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Arc::new(Catalog::new(store, config(1)).expect("catalog"));
        // One prefix, and a per-prefix bound wide enough that every request
        // holds a permit at once: the point is the drop, not the wait.
        let key = "t/aabb/catalog/m/snap/000100.abcdef0123456789.csnap";
        let prefix = "t/aabb/catalog/m/snap/";
        let droppers = 16;
        assert!(config(1).resolve_prefix_concurrency >= droppers);

        for round in 0..500 {
            let barrier = Arc::new(tokio::sync::Barrier::new(droppers));
            let tasks: Vec<_> = (0..droppers)
                .map(|_| {
                    let catalog = Arc::clone(&catalog);
                    let barrier = Arc::clone(&barrier);
                    tokio::spawn(async move {
                        let permits = catalog.acquire_request_permits(key).await.expect("permits");
                        barrier.wait().await;
                        drop(permits);
                    })
                })
                .collect();
            for task in tasks {
                task.await.expect("join dropper");
            }
            assert_eq!(
                catalog.prefix_semaphores_live(),
                0,
                "round {round}: {droppers} concurrent drops left {:?} requests on {prefix}",
                catalog.prefix_requests_in_flight(prefix)
            );
        }
    }

    /// Issue #1238: `resolve_get_concurrency` exactly at
    /// `MAX_RESOLVE_GET_CONCURRENCY` is accepted -- the check rejects past
    /// the ceiling, not at it.
    ///
    /// FLIP (pre-fix demonstration): flipping the upper-bound comparison in
    /// `Catalog::new` from `>` to `>=` leaves this test failing with
    /// `Err(CatalogError::InvalidConfig(_))` instead of `Ok`.
    #[test]
    fn resolve_get_concurrency_at_max_is_accepted() {
        let store = Arc::new(MemoryStore::new());
        let result = Catalog::new(
            store,
            CatalogConfig {
                resolve_get_concurrency: crate::config::MAX_RESOLVE_GET_CONCURRENCY,
                ..config(1)
            },
        );
        match result {
            Ok(_) => {}
            Err(err) => panic!("expected Ok at the configured max, got Err({err})"),
        }
    }

    /// End-to-end: an older HEAD (`shard_generation_count` lower
    /// than the reader's history) whose own watermark reaches into hours a
    /// newer, wider generation was already active for must NOT be served
    /// silently. The reader forces one record re-read and, finding the head
    /// still inconsistent, fails closed with a loud `shard_count` mismatch --
    /// never a completed query over the narrower range (which would silently
    /// omit data that landed in the widened shards within the head's watermark).
    #[tokio::test]
    async fn resolve_rejects_older_head_reaching_unknown_generation_hours() {
        let store = Arc::new(MemoryStore::new());
        // gen0 count 4 @ hour 0, then an increase to count 8 @ hour 5.
        crate::provisioning::validate_or_adopt(
            store.as_ref(),
            &tenant(),
            Signal::Metrics,
            4,
            0,
            crate::provisioning::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("create generation 0");
        crate::provisioning::append_generation(store.as_ref(), &tenant(), Signal::Metrics, 8, 5, 0)
            .await
            .expect("append generation 1");

        // A HEAD that knew only generation 0 (shard_generation_count 1,
        // shard_count 4) at watermark 10 -- well past gen1's activation at 5.
        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Metrics) as u32,
            shard_count: 4,
            watermark_hour: 10,
            parts: vec![ravel_proto::catalog::v1::SnapshotPartRef {
                key: "unused-part-never-loaded".to_string(),
                blake3: vec![0u8; 32],
                size: 1,
                entry_count: 0,
                watermark_hour: 10,
                min_hour: 0,
                column_stats: None,
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            }],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let head_bytes = crate::snapshot_format::encode_head(&head).expect("encode head");
        store
            .put(
                &crate::fold::head_object_key(&tenant(), Signal::Metrics),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let catalog = Catalog::new(store.clone(), config(4))
            .expect("catalog")
            .with_provisioning_enforcement();
        let now = 12 * NS_PER_HOUR;
        let range = TimeRange {
            start_ns: 0,
            end_ns: now,
        };
        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect_err(
                "an older head reaching into an unknown generation's active hours must fail closed",
            );
        match err {
            CatalogError::FieldMismatch { field, .. } => assert_eq!(field, "shard_count"),
            other => panic!("expected a shard_count FieldMismatch, got {other:?}"),
        }
    }

    /// End-to-end: when head validation performs a one-shot record
    /// re-read, the fresher generation history it validated against must drive
    /// the Phase 1 listing scan set, not the stale view the resolve first read.
    /// A `NotFoundBlip` on the resolve's own generation read makes its initial
    /// view the single implicit generation 0 (count 4); the HEAD (folded knowing
    /// the reshard, `shard_generation_count` 2) forces a re-read that recovers
    /// the wide view (count 8). The query must then scan shard 5 -- in the
    /// widened range, at an hour past the watermark -- and return the segment
    /// there, not miss it by listing only `0..4`.
    #[tokio::test]
    async fn resolve_reread_widens_listing_scan_set() {
        let inner = MemoryStore::new();
        // gen0 count 4 @ 0, increase to count 8 @ hour 10.
        crate::provisioning::validate_or_adopt(
            &inner,
            &tenant(),
            Signal::Metrics,
            4,
            0,
            crate::provisioning::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("create generation 0");
        crate::provisioning::append_generation(&inner, &tenant(), Signal::Metrics, 8, 10, 0)
            .await
            .expect("append generation 1");

        // Data in shard 5 at hour 11 -- reachable only under the widened count 8.
        let hour = 11u32;
        let event_ts = i64::from(hour) * NS_PER_HOUR + 60_000_000_000;
        let record = publish_segment(&inner, 5, 1, hour, event_ts, event_ts, event_ts).await;
        let data_key = keys::reconstruct_data_key(&record).expect("data key");

        // A valid, empty snapshot part at watermark 10, and a HEAD that knows
        // both generations (shard_generation_count 2, fan-out ceiling 8).
        let signal_num = signal::to_proto(Signal::Metrics) as u32;
        let part_bytes = crate::snapshot_format::encode_part(tenant().0, signal_num, 8, 10, &[])
            .expect("encode part");
        let part_hash = *blake3::hash(&part_bytes).as_bytes();
        let part_key = format!("t/{}/catalog/m/snap/empty.csnap", tenant().to_hex());
        inner
            .put(
                &part_key,
                Bytes::from(part_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put part");
        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 10,
            parts: vec![ravel_proto::catalog::v1::SnapshotPartRef {
                key: part_key,
                blake3: part_hash.to_vec(),
                size: part_bytes.len() as u64,
                entry_count: 0,
                watermark_hour: 10,
                min_hour: 0,
                column_stats: None,
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            }],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 2,
            rollups: None,
        };
        let head_bytes = crate::snapshot_format::encode_head(&head).expect("encode head");
        inner
            .put(
                &crate::fold::head_object_key(&tenant(), Signal::Metrics),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        // Blip the SECOND `/prov` GET (the resolve's own scan-generations read):
        // GET #1 is enforcement's validate, #2 is scan-generations (blipped to
        // NotFound -> the implicit gen0 view), #3 is the head-validation re-read
        // (recovers the wide record).
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
                .with_key_contains("/prov")
                .with_occurrence(ravel_object_store::fault::Occurrence::Nth(2)),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(4))
            .expect("catalog")
            .with_provisioning_enforcement();

        let now = 12 * NS_PER_HOUR;
        let range = TimeRange {
            start_ns: 0,
            end_ns: now,
        };
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve must succeed once the re-read recovers the wide view");

        assert_eq!(
            store.fault_count(Op::Get, FaultKind::NotFoundBlip),
            1,
            "the blip must have fired, exercising the stale-then-re-read path"
        );
        assert!(
            snapshot
                .segments
                .iter()
                .any(|s| s.data_object_key == data_key),
            "the shard-5 segment (in the widened range, past the watermark) must be \
             returned: the re-read's wide generation view must drive the listing scan set"
        );
    }

    /// Regression: a `FreshNoData` result (no record yet) must not be cached as
    /// validated. A query-only catalog resolves an empty-record tenant (passes
    /// as fresh), then a record appears; the next resolve must re-read it rather
    /// than serve from a stale "already validated" cache entry (records are
    /// immutable, so a wrongly-cached miss never re-checks). ADR-0082 makes a
    /// shard_count difference tolerated, so the re-check is proved here with a
    /// corrupt record, which still fails closed: if the earlier `FreshNoData`
    /// had been cached as validated, this second resolve would skip the check
    /// and succeed, so the `.expect_err(...)` below would fail.
    #[tokio::test]
    async fn resolve_rechecks_after_fresh_no_data_until_record_appears() {
        let store = Arc::new(MemoryStore::new());
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        publish_segment(&store, 0, 1, 500_000, now, now - 1_000, now).await;

        // Catalog configured for 2 shards, enforcement on. No provisioning
        // record exists yet: the first resolve sees `FreshNoData` and must pass.
        let catalog = Catalog::new(store.clone(), config(2))
            .expect("catalog")
            .with_provisioning_enforcement();
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("a fresh (no-record) tenant resolves cleanly");
        assert_eq!(snapshot.segments.len(), 1, "first resolve returns the data");

        // A corrupt record now appears at the provisioning key. If the earlier
        // `FreshNoData` had been cached as validated, this resolve would skip the
        // check and serve data; instead it must re-read and fail closed on the
        // undecodable record.
        store
            .put(
                &crate::provisioning::provisioning_key(&tenant(), Signal::Metrics),
                vec![0xFF, 0xFF, 0xFF, 0x07].into(),
                PutOptions::default(),
            )
            .await
            .expect("seed corrupt record");

        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect_err(
                "once a record appears the resolve must re-check and fail closed on corruption",
            );
        assert!(
            matches!(err, CatalogError::Provisioning(_)),
            "expected a provisioning failure from the re-check, got: {err}"
        );
    }

    #[tokio::test]
    async fn resolve_records_list_and_get_requests_into_accounting() {
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let writer_id = Uuid::new_v4();
        let payload = format!("segment-0-1-{writer_id}").into_bytes();
        let content_hash = content_hash_for(&payload);
        let record = record::build(NewCommitRecord {
            tenant_hash: tenant(),
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: payload.len() as u64,
            content_hash,
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: now - 1_000,
            max_event_ts_ns: now,
            min_ingest_ts_ns: now - 1_000,
            max_ingest_ts_ns: now,
            segment_format_version: 1,
            created_unix_ns: now,
            ingest_hour_bucket: 500_000,
        })
        .expect("valid record");
        let data_key = keys::reconstruct_data_key(&record).expect("data key");

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };

        // A separate, uninstrumented catalog over identical data gives the
        // no-accounting baseline: accounting must be pure observation, never
        // a behavior change, so its resolved snapshot must match exactly.
        let plain_store = Arc::new(MemoryStore::new());
        publish::put_data_object(
            plain_store.as_ref(),
            &data_key,
            Bytes::from(payload.clone()),
        )
        .await
        .expect("put data object");
        publish::publish(plain_store.as_ref(), &record, &RetryPolicy::default())
            .await
            .expect("publish");
        let plain_catalog = Catalog::new(plain_store, config(1)).expect("catalog");
        let baseline = plain_catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("baseline resolve");

        // A fresh catalog and a fresh instrumented backend, seeded with the
        // exact same commit record and data object, isolates the resolve
        // under test from the baseline catalog's own caches.
        let instrumented_inner = MemoryStore::new();
        publish::put_data_object(&instrumented_inner, &data_key, Bytes::from(payload))
            .await
            .expect("put data object");
        publish::publish(&instrumented_inner, &record, &RetryPolicy::default())
            .await
            .expect("publish");
        let store = Arc::new(InstrumentedStore::new(instrumented_inner));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        let before = store.metrics().snapshot();
        let accounting = QueryAccounting::new();
        let snapshot = catalog
            .resolve_with_accounting(&tenant(), Signal::Metrics, range, &[], now, &accounting)
            .await
            .expect("accounted resolve");
        let after = store.metrics().snapshot();

        assert_eq!(snapshot.segments, baseline.segments);
        assert_eq!(snapshot.segments_pruned, baseline.segments_pruned);

        let acc = accounting.snapshot();
        let get_calls_diff = after.get.calls - before.get.calls;
        let list_calls_diff = after.list.calls - before.list.calls;
        let get_bytes_diff = after.get.bytes - before.get.bytes;
        let head_calls_diff = after.head.calls - before.head.calls;
        let list_delimited_calls_diff = after.list_delimited.calls - before.list_delimited.calls;
        let delete_calls_diff = after.delete.calls - before.delete.calls;

        // Catalog's two funnels only ever issue GET and LIST: no HEAD,
        // list_delimited, or DELETE call is on the resolve path.
        assert_eq!(head_calls_diff, 0);
        assert_eq!(list_delimited_calls_diff, 0);
        assert_eq!(delete_calls_diff, 0);

        assert_eq!(acc.s3_requests(AccountedOp::Get), get_calls_diff);
        assert_eq!(acc.s3_requests(AccountedOp::List), list_calls_diff);
        assert_eq!(acc.s3_requests(AccountedOp::Head), 0);
        assert_eq!(acc.s3_bytes(AccountedOp::Get), get_bytes_diff);
        assert_eq!(acc.s3_bytes(AccountedOp::List), 0);
        assert_eq!(
            acc.total_s3_requests(),
            get_calls_diff + list_calls_diff + head_calls_diff
        );
        assert_eq!(acc.total_s3_bytes(), get_bytes_diff);

        // At least one LIST (the hour bucket) and one GET (the commit
        // record, or the head probe) actually happened -- otherwise the
        // assertions above would be vacuously true.
        assert!(list_calls_diff >= 1);
        assert!(get_calls_diff >= 1);
    }

    #[tokio::test]
    async fn data_object_without_commit_record_is_never_visible() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        let writer_id = Uuid::new_v4();
        let content_hash = content_hash_for(b"orphan");
        let key = keys::data_key(
            &tenant(),
            Signal::Metrics,
            0,
            writer_id,
            1,
            1,
            &content_hash,
        )
        .expect("data key");
        publish::put_data_object(store.as_ref(), &key, Bytes::from_static(b"orphan"))
            .await
            .expect("put data object");

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        assert!(snapshot.segments.is_empty());
    }

    #[tokio::test]
    async fn duplicate_publish_same_content_hash_is_idempotent_single_segment() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        let payload = b"identical-bytes";
        let content_hash = content_hash_for(payload);
        let record = record::build(NewCommitRecord {
            tenant_hash: tenant(),
            signal: Signal::Metrics,
            shard: 0,
            writer_id: Uuid::new_v4(),
            writer_epoch: 1,
            writer_seq: 1,
            object_size: payload.len() as u64,
            content_hash,
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: now - 100,
            max_event_ts_ns: now,
            min_ingest_ts_ns: now - 100,
            max_ingest_ts_ns: now,
            segment_format_version: 1,
            created_unix_ns: now,
            ingest_hour_bucket: 500_000,
        })
        .expect("valid record");
        let data_key = keys::reconstruct_data_key(&record).expect("data key");
        publish::put_data_object(store.as_ref(), &data_key, Bytes::from_static(payload))
            .await
            .expect("put data object");
        let token1 = publish::publish(store.as_ref(), &record, &RetryPolicy::default())
            .await
            .expect("first publish");
        let token2 = publish::publish(store.as_ref(), &record, &RetryPolicy::default())
            .await
            .expect("retry publish is idempotent");
        assert_eq!(token1, token2);

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1);
    }

    #[tokio::test]
    async fn different_content_hash_same_identity_is_split_brain() {
        let store = Arc::new(MemoryStore::new());
        let now = 500_000 * NS_PER_HOUR;
        let writer_id = Uuid::new_v4();
        let base = NewCommitRecord {
            tenant_hash: tenant(),
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 7,
            object_size: 5,
            content_hash: content_hash_for(b"a"),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: now - 100,
            max_event_ts_ns: now,
            min_ingest_ts_ns: now - 100,
            max_ingest_ts_ns: now,
            segment_format_version: 1,
            created_unix_ns: now,
            ingest_hour_bucket: 500_000,
        };
        let record_a = record::build(base.clone()).expect("valid record a");
        publish::publish(store.as_ref(), &record_a, &RetryPolicy::default())
            .await
            .expect("first publish");

        let mut record_b = record_a.clone();
        record_b.content_hash = content_hash_for(b"b").to_vec();
        let err = publish::publish(store.as_ref(), &record_b, &RetryPolicy::default())
            .await
            .expect_err("must be split-brain");
        assert!(matches!(err, publish::PublishError::SplitBrain { .. }));
    }

    #[tokio::test]
    async fn snapshot_is_stable_after_further_publishes() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let record_1 = publish_segment(&store, 0, 1, 500_000, now, now - 500, now).await;
        let first = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve 1");
        assert_eq!(first.segments.len(), 1);
        let first_key = first.segments[0].data_object_key.clone();
        assert_eq!(
            first_key,
            keys::reconstruct_data_key(&record_1).expect("key")
        );

        publish_segment(&store, 0, 2, 500_000, now, now - 500, now).await;
        let second = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve 2");
        assert_eq!(second.segments.len(), 2);

        // The snapshot returned earlier still names exactly the one segment
        // it was resolved with, unaffected by the later publish (MVCC: a
        // pinned snapshot, not a live view).
        assert_eq!(first.segments.len(), 1);
        assert_eq!(first.segments[0].data_object_key, first_key);
    }

    #[tokio::test]
    async fn event_time_filtering_excludes_out_of_range_segments() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        let in_range = publish_segment(&store, 0, 1, 500_000, now, now - 100, now - 50).await;
        // Same ingest hour (so it IS listed), but its event range does not
        // overlap the query range.
        let _out_of_range = publish_segment(
            &store,
            0,
            2,
            500_000,
            now,
            now - 10_000_000_000,
            now - 9_000_000_000,
        )
        .await;

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1);
        assert_eq!(
            snapshot.segments[0].data_object_key,
            keys::reconstruct_data_key(&in_range).expect("key")
        );
    }

    /// ADR-0010 §2 scenario: a writer with a skewed clock pins an
    /// ingest_hour_bucket well outside the `now`-anchored listing window.
    /// Its commit token still resolves via an exact GET.
    #[tokio::test]
    async fn min_token_resolves_even_when_its_hour_bucket_is_outside_the_listing_window() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        // Listing window (defaults: 2h lag, 5m skew) covers roughly hours
        // [499_997, 500_000]; this bucket is far outside it.
        let skewed_bucket = 500_000 - 10;
        let skewed_created = i64::from(skewed_bucket) * NS_PER_HOUR + 10 * 60_000_000_000;
        let record = publish_segment(
            &store,
            0,
            1,
            skewed_bucket,
            skewed_created,
            skewed_created,
            skewed_created + 1_000,
        )
        .await;
        let token = record::token_for(&record).expect("token");

        let without_token = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve without token");
        assert!(
            without_token.segments.is_empty(),
            "must be outside the listing window"
        );

        let with_token = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect("resolve with token");
        assert_eq!(with_token.segments.len(), 1);
        assert_eq!(
            with_token.segments[0].data_object_key,
            keys::reconstruct_data_key(&record).expect("key")
        );
    }

    #[tokio::test]
    async fn min_token_unsatisfiable_when_commit_record_is_missing() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let token = CommitToken {
            shard: 0,
            writer_id: Uuid::new_v4(),
            epoch: 1,
            seq: 1,
            ingest_hour_bucket: 500_000,
        };
        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[token], now)
            .await
            .expect_err("unsatisfiable");
        assert!(matches!(err, CatalogError::UnsatisfiableToken { .. }));
    }

    #[tokio::test]
    async fn object_key_mismatch_is_fatal_during_resolve() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        let mut record = record::build(NewCommitRecord {
            tenant_hash: tenant(),
            signal: Signal::Metrics,
            shard: 0,
            writer_id: Uuid::new_v4(),
            writer_epoch: 1,
            writer_seq: 1,
            object_size: 10,
            content_hash: content_hash_for(b"x"),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: now - 100,
            max_event_ts_ns: now,
            min_ingest_ts_ns: now - 100,
            max_ingest_ts_ns: now,
            segment_format_version: 1,
            created_unix_ns: now,
            ingest_hour_bucket: 500_000,
        })
        .expect("valid record");
        // object_key is informational; nothing rejects a record whose field
        // does not match its own reconstructed key at publish time (ADR-0010
        // §7: only readers verify it).
        record.object_key = "t/deliberately/wrong/key".to_string();
        publish::publish(store.as_ref(), &record, &RetryPolicy::default())
            .await
            .expect("publish corrupted record");

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect_err("fatal object_key mismatch");
        assert!(matches!(err, CatalogError::Reconstruction { .. }));
    }

    #[tokio::test]
    async fn shard_field_mismatch_against_listing_path_is_detected() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(2)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        let writer_id = Uuid::new_v4();
        let record = record::build(NewCommitRecord {
            tenant_hash: tenant(),
            signal: Signal::Metrics,
            shard: 1,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: 10,
            content_hash: content_hash_for(b"z"),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: now - 100,
            max_event_ts_ns: now,
            min_ingest_ts_ns: now - 100,
            max_ingest_ts_ns: now,
            segment_format_version: 1,
            created_unix_ns: now,
            ingest_hour_bucket: 500_000,
        })
        .expect("valid record");
        // Self-consistent record (shard=1), placed under shard 0's commit
        // path: a cross-wiring bug the per-hit/decode field check must catch
        // (ADR-0010 §10), independent of the object_key check.
        let wrong_shard_key = keys::commit_key(
            &tenant(),
            Signal::Metrics,
            0,
            500_000,
            writer_id,
            record.writer_epoch,
            record.writer_seq,
        )
        .expect("key");
        store
            .put(
                &wrong_shard_key,
                record::encode(&record),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put");

        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect_err("field mismatch");
        assert!(matches!(
            err,
            CatalogError::FieldMismatch { field: "shard", .. }
        ));
    }

    #[tokio::test]
    async fn pagination_is_exercised_and_all_pages_are_returned() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        for seq in 1..=5u64 {
            publish_segment(&store, 0, seq, 500_000, now, now - 100, now).await;
        }
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 5);
    }

    #[tokio::test]
    async fn listing_window_boundary_hours_are_inclusive() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(
            store.clone(),
            CatalogConfig {
                shard_count: 1,
                max_ingest_lag_ns: NS_PER_HOUR,
                clock_skew_allowance_ns: 0,
                ..Default::default()
            },
        )
        .expect("catalog");
        let now = 500_000 * NS_PER_HOUR; // exactly on the hour
        let range = TimeRange {
            start_ns: now,
            end_ns: now,
        };
        // window = [range.start - 1h, now + 0] => hours 499_999..=500_000.
        let at_start_hour = publish_segment(&store, 0, 1, 499_999, now, now, now).await;
        let at_end_hour = publish_segment(&store, 0, 2, 500_000, now, now, now).await;
        let just_outside = publish_segment(&store, 0, 3, 499_998, now, now, now).await;

        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        let found: Vec<_> = snapshot
            .segments
            .iter()
            .map(|s| s.data_object_key.clone())
            .collect();
        assert!(found.contains(&keys::reconstruct_data_key(&at_start_hour).expect("k1")));
        assert!(found.contains(&keys::reconstruct_data_key(&at_end_hour).expect("k2")));
        assert!(!found.contains(&keys::reconstruct_data_key(&just_outside).expect("k3")));
    }

    /// The (shard, hour) listing pass and the per-bucket record
    /// GETs now run concurrently under a semaphore. Concurrency must not drop,
    /// duplicate, or reorder segments: the resolved set must be complete and
    /// its total order deterministic across repeated resolves.
    #[tokio::test]
    async fn parallel_listing_returns_complete_deterministic_snapshot() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(3)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;

        // Many segments across every shard and two in-window hours, each with
        // a distinct created stamp so the ADR-0010 §5 total order is fully
        // determined (no ties left to HashMap iteration order).
        let mut published = Vec::new();
        let mut seq = 1u64;
        for shard in 0..3u32 {
            for hour in [499_999u32, 500_000u32] {
                for _ in 0..4 {
                    let created = i64::from(hour) * NS_PER_HOUR + (seq as i64) * 1_000;
                    let record =
                        publish_segment(&store, shard, seq, hour, created, created, created + 500)
                            .await;
                    published.push(keys::reconstruct_data_key(&record).expect("key"));
                    seq += 1;
                }
            }
        }

        let range = TimeRange {
            start_ns: 499_999 * NS_PER_HOUR,
            end_ns: now,
        };
        let first = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        assert_eq!(
            first.segments.len(),
            published.len(),
            "every published segment must be listed exactly once"
        );
        let found: HashSet<String> = first
            .segments
            .iter()
            .map(|s| s.data_object_key.clone())
            .collect();
        for key in &published {
            assert!(found.contains(key), "missing segment {key}");
        }

        // A second resolve over the same concurrent pass must return the
        // identical order, not a completion-order permutation.
        let second = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        let order1: Vec<&str> = first
            .segments
            .iter()
            .map(|s| s.data_object_key.as_str())
            .collect();
        let order2: Vec<&str> = second
            .segments
            .iter()
            .map(|s| s.data_object_key.as_str())
            .collect();
        assert_eq!(
            order1, order2,
            "concurrent listing must yield a deterministic total order"
        );
    }

    /// A fault on a commit-record GET must still surface as an
    /// error through the concurrent prewarm, never be swallowed into a
    /// silently short snapshot. A permanent GET fault fires on the record read
    /// (the absent HEAD GET degrades to listing as always), and the resolve
    /// fails loudly.
    #[tokio::test]
    async fn a_commit_record_get_fault_surfaces_through_the_concurrent_prewarm() {
        let inner = MemoryStore::new();
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        for seq in 1..=5u64 {
            publish_segment(&inner, 0, seq, 500_000, now, now - 1_000, now).await;
        }
        let plan = FaultPlan::empty().with_rule(Rule::new(
            Op::Get,
            ScriptedFault::Permanent("record get down".into()),
        ));
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect_err("a record GET fault must surface, not be swallowed");
        assert!(matches!(err, CatalogError::Store(_)), "got {err:?}");
        assert!(
            store.fault_count(Op::Get, FaultKind::Permanent) >= 1,
            "the record GET fault must have actually fired"
        );
    }

    /// Regression: the exact-`min_token` GET must give transient
    /// store faults and NotFound propagation blips independent retry
    /// budgets. A transient blip followed by a NotFound blip against a real,
    /// acked commit must still resolve (read-your-write), not surface as
    /// `UnsatisfiableToken`. The `#[92]` `FaultStore` sequencing API scripts
    /// the two distinct faults on one key that a single `Rule` cannot.
    #[tokio::test]
    async fn min_token_transient_then_notfound_still_resolves_the_real_commit() {
        let inner = MemoryStore::new();
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        // Skewed bucket well outside the listing window, so the only GET on
        // the token key comes from the exact-token resolve path (never the
        // listing pass).
        let skewed_bucket = 500_000 - 10;
        let skewed_created = i64::from(skewed_bucket) * NS_PER_HOUR + 10 * 60_000_000_000;
        let record = publish_segment(
            &inner,
            0,
            1,
            skewed_bucket,
            skewed_created,
            skewed_created,
            skewed_created + 1_000,
        )
        .await;
        let token = record::token_for(&record).expect("token");
        let key = keys::commit_key_for_token(&tenant(), Signal::Metrics, &token).expect("key");

        // Script the token GET: first a transient blip, then a NotFound blip,
        // then a scripted pass-through that returns the real record. Under
        // the shared-budget defect the transient consumed the single retry
        // and the NotFound surfaced as UnsatisfiableToken on the second call.
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains(key)
                .then_fault(ScriptedFault::Transient("token get blip".into()))
                .then_fault(ScriptedFault::NotFoundBlip)
                .then_passthrough(),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        let snapshot = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect("valid token must resolve despite a transient then a NotFound blip");
        assert_eq!(snapshot.segments.len(), 1);
        assert_eq!(
            snapshot.segments[0].data_object_key,
            keys::reconstruct_data_key(&record).expect("key")
        );

        // All three scripted steps fired: the transient retry and the
        // NotFound retry drew from independent budgets, then the record read
        // succeeded.
        assert_eq!(store.sequence_progress(0), 3, "all three steps consumed");
        assert_eq!(
            store.fault_count(Op::Get, FaultKind::Transient),
            1,
            "transient blip fired once"
        );
        assert_eq!(
            store.fault_count(Op::Get, FaultKind::NotFoundBlip),
            1,
            "NotFound blip fired once"
        );
    }

    /// The NotFound propagation budget stays at exactly one retry (two
    /// probes) as documented (docs/catalog-and-mvcc.md step 4: "Absent after
    /// one retry"). Two scripted NotFound blips exhaust the budget and
    /// surface `UnsatisfiableToken` as its own typed outcome, even though a
    /// third probe would have found the (present) record. This proves the
    /// fix did not widen the NotFound budget.
    #[tokio::test]
    async fn min_token_two_notfound_blips_surface_unsatisfiable_not_over_probing() {
        let inner = MemoryStore::new();
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        let skewed_bucket = 500_000 - 10;
        let skewed_created = i64::from(skewed_bucket) * NS_PER_HOUR + 10 * 60_000_000_000;
        let record = publish_segment(
            &inner,
            0,
            1,
            skewed_bucket,
            skewed_created,
            skewed_created,
            skewed_created + 1_000,
        )
        .await;
        let token = record::token_for(&record).expect("token");
        let key = keys::commit_key_for_token(&tenant(), Signal::Metrics, &token).expect("key");

        // Two NotFound blips then a pass-through. One retry is documented, so
        // the second NotFound is terminal: the pass-through (step index 2) is
        // never reached even though the record is present.
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains(key)
                .then_fault(ScriptedFault::NotFoundBlip)
                .then_fault(ScriptedFault::NotFoundBlip)
                .then_passthrough(),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        let err = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect_err("two NotFound probes must surface UnsatisfiableToken");
        assert!(matches!(err, CatalogError::UnsatisfiableToken { .. }));

        // Exactly two probes (one retry) fired; the third step was not
        // consumed, proving the NotFound budget was not widened.
        assert_eq!(
            store.sequence_progress(0),
            2,
            "only two NotFound probes; pass-through never reached"
        );
        assert_eq!(
            store.fault_count(Op::Get, FaultKind::NotFoundBlip),
            2,
            "both NotFound blips fired"
        );
    }

    // --- Retention (ADR-0019): tombstone exclusion, token semantics, and the
    // ADR-0010 §10 cache-invalidation-on-tombstone trigger. ---

    /// Write a retention tombstone into a bucket, exactly as ravel-maintain's
    /// retention sweep would.
    async fn write_tombstone(store: &MemoryStore, shard: u32, ingest_hour_bucket: u32) {
        let tombstone = ravel_proto::commit::v1::RetentionTombstone {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Metrics) as i32,
            shard,
            ingest_hour_bucket,
            retired_at_ns: 0,
            retention_window_ns: 0,
            record_count_observed: 0,
        };
        let key = keys::retention_tombstone_key_for(&tombstone).expect("tombstone key");
        store
            .put(
                &key,
                tombstone.encode_to_vec().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put tombstone");
    }

    /// A resolver that lists a tombstone excludes the entire bucket from the
    /// snapshot (ADR-0019 decision 3).
    #[tokio::test]
    async fn tombstoned_bucket_is_excluded_from_resolution() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        publish_segment(&store, 0, 1, 500_000, now, now - 100, now).await;
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };

        // Baseline: the segment resolves.
        let before = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        assert_eq!(before.segments.len(), 1);

        // Tombstone the bucket: it now contributes nothing.
        write_tombstone(&store, 0, 500_000).await;
        let after = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve");
        assert!(after.segments.is_empty(), "tombstoned bucket excluded");
    }

    /// A `min_commit_token` whose bucket is tombstoned resolves as satisfied
    /// with zero segments, not `unsatisfiable token`: the data was retired on
    /// purpose (ADR-0019 decision 3). Uses a skewed bucket outside the listing
    /// window so only the exact-token path is exercised.
    #[tokio::test]
    async fn token_over_tombstoned_bucket_is_satisfied_with_zero_segments() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        let skewed_bucket = 500_000 - 10;
        let skewed_created = i64::from(skewed_bucket) * NS_PER_HOUR + 10 * 60_000_000_000;
        let record = publish_segment(
            &store,
            0,
            1,
            skewed_bucket,
            skewed_created,
            skewed_created,
            skewed_created + 1_000,
        )
        .await;
        let token = record::token_for(&record).expect("token");

        // Retire the bucket and remove the commit record (post physical sweep).
        write_tombstone(&store, 0, skewed_bucket).await;
        let commit_key =
            keys::commit_key_for_token(&tenant(), Signal::Metrics, &token).expect("commit key");
        store
            .delete(&commit_key)
            .await
            .expect("delete commit record");

        let snapshot = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect("tombstoned token is satisfied, not unsatisfiable");
        assert!(snapshot.segments.is_empty(), "satisfied with zero segments");
    }

    /// `(condition, details)` of every captured TokenNeverServesStale
    /// evaluation whose details mention `needle`, or `None` outside the
    /// invariants lane. This crate forwards no `ravel-invariant/capture`
    /// feature, so the gate is an assertion macro, whose condition runs only
    /// when ravel-invariant records evaluations.
    fn token_answers(needle: &str) -> Option<Vec<(bool, String)>> {
        let found = std::cell::RefCell::new(None);
        let _ = needle;
        ravel_invariant::inv_sometimes!(
            {
                *found.borrow_mut() = ravel_invariant::test_support::evaluations(
                    "commit: a commit token never resolves to a stale answer",
                    needle,
                );
                true
            },
            "ravel-catalog test: evaluations are read",
            ""
        );
        found.into_inner()
    }

    /// Asserts `evaluations` are exactly one holding evaluation per answer in
    /// `answers`, in that order.
    fn assert_answers_hold(evaluations: &[(bool, String)], answers: &[&str]) {
        assert_eq!(evaluations.len(), answers.len(), "{evaluations:?}");
        for ((condition, details), answer) in evaluations.iter().zip(answers) {
            assert!(*condition, "{answer}: {evaluations:?}");
            assert!(
                details.contains(&format!("\"{answer}\"")),
                "{answer}: {evaluations:?}"
            );
        }
    }

    const TOKEN_RESOLVES_ACROSS_RESHARDS: &str =
        "resharding: a commit token whose record is durable resolves across a reshard";
    const TOKEN_ABOVE_ACTIVE_COUNT: &str =
        "resharding: a token resolved at a shard index above the active count";

    /// `(condition, details)` of every captured evaluation of `message` whose
    /// details mention `needle`, or `None` outside the invariants lane.
    fn captured(message: &'static str, needle: &str) -> Option<Vec<(bool, String)>> {
        let found = std::cell::RefCell::new(None);
        let _ = (message, needle);
        ravel_invariant::inv_sometimes!(
            {
                *found.borrow_mut() = ravel_invariant::test_support::evaluations(message, needle);
                true
            },
            "ravel-catalog test: evaluations are read",
            ""
        );
        found.into_inner()
    }

    /// Selects mutant `name` on this thread until the returned guard drops;
    /// `None` outside the invariants lane with mutants.
    fn scoped_mutant(name: &'static str) -> Option<Box<dyn std::any::Any>> {
        let guard: std::cell::RefCell<Option<Box<dyn std::any::Any>>> =
            std::cell::RefCell::new(None);
        let _ = name;
        ravel_invariant::inv_sometimes!(
            {
                *guard.borrow_mut() = ravel_invariant::test_support::scoped_mutant(name)
                    .expect("a registered mutant");
                true
            },
            "ravel-catalog test: a mutant is scoped",
            ""
        );
        guard.into_inner()
    }

    /// A straggler after a shard-count decrease: generation 0 routes 2 shards
    /// from hour 0, generation 1 routes 1 shard from hour 10, and a writer
    /// that had not yet refreshed committed at shard 1 in hour 10. Returns the
    /// enforcing catalog, the commit's token, its data key, and a window and
    /// `now_ns` in hour 20 whose listing leaves hour 10 out, so only the
    /// token step can put the commit's data in a snapshot.
    async fn straggler_after_decrease() -> (Catalog, CommitToken, String, TimeRange, i64) {
        let store = Arc::new(MemoryStore::new());
        let (token, data_key, range, now) = publish_straggler_after_decrease(&store).await;
        let catalog = Catalog::new(store, config(2))
            .expect("catalog")
            .with_provisioning_enforcement();
        (catalog, token, data_key, range, now)
    }

    /// The store half of [`straggler_after_decrease`]: provisions the two
    /// generations and publishes the straggler into `store`, and checks that
    /// a resolve of the returned window without the token holds none of the
    /// commit's data.
    async fn publish_straggler_after_decrease(
        store: &Arc<MemoryStore>,
    ) -> (CommitToken, String, TimeRange, i64) {
        crate::provisioning::validate_or_adopt(
            store.as_ref(),
            &tenant(),
            Signal::Metrics,
            2,
            0,
            crate::provisioning::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("create generation 0");
        crate::provisioning::append_generation(
            store.as_ref(),
            &tenant(),
            Signal::Metrics,
            1,
            10,
            0,
        )
        .await
        .expect("append the decrease");
        let hour = 10u32;
        let event_ts = i64::from(hour) * NS_PER_HOUR + 60_000_000_000;
        let record = publish_segment(store, 1, 1, hour, event_ts, event_ts, event_ts).await;
        let token = record::token_for(&record).expect("token");
        let data_key = keys::reconstruct_data_key(&record).expect("data key");
        let now = 20 * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        let listed_only = Catalog::new(store.clone(), config(2))
            .expect("catalog")
            .with_provisioning_enforcement()
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect("resolve without the token");
        assert!(
            listed_only
                .segments
                .iter()
                .all(|s| s.data_object_key != data_key),
            "the listing alone leaves the commit's data out: {:?}",
            listed_only.segments
        );
        (token, data_key, range, now)
    }

    /// TokenResolvesAcrossReshards under its negative config's broken check:
    /// the mutant refuses the straggler's token although its commit record
    /// is durable, and the property is evaluated false. Without the mutant
    /// the same token resolves to the commit's data and the property is never
    /// evaluated false.
    #[tokio::test]
    async fn mutant_token_validated_against_count_breaks_resolution() {
        let (catalog, token, data_key, range, now) = straggler_after_decrease().await;
        let needle = token.encode();
        let mut evaluated_under_mutant = 0;
        if let Some(_mutant) = scoped_mutant("resharding/token-validated-against-count") {
            let err = catalog
                .resolve(
                    &tenant(),
                    Signal::Metrics,
                    range,
                    std::slice::from_ref(&token),
                    now,
                )
                .await
                .expect_err("the mutant refuses the straggler's token");
            assert!(
                matches!(err, CatalogError::UnsatisfiableToken { shard: 1, .. }),
                "got: {err}"
            );
            if let Some(found) = captured(TOKEN_RESOLVES_ACROSS_RESHARDS, &needle) {
                assert_eq!(found.len(), 1, "one evaluation for the refusal: {found:?}");
                assert!(
                    !found[0].0,
                    "TokenResolvesAcrossReshards is evaluated false for the refused straggler: {found:?}"
                );
                evaluated_under_mutant = found.len();
            }
        }
        let snapshot = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect("without the mutant the straggler's token resolves");
        assert!(
            snapshot
                .segments
                .iter()
                .any(|s| s.data_object_key == data_key),
            "the token resolves to its commit's data: {:?}",
            snapshot.segments
        );
        if let Some(found) = captured(TOKEN_RESOLVES_ACROSS_RESHARDS, &needle) {
            assert_eq!(
                found.len(),
                evaluated_under_mutant,
                "the resolving pass evaluates nothing new: {found:?}"
            );
        }
    }

    /// The straggler's token, at shard 1 where hour 10's active count is 1,
    /// resolves to its commit's data without the mutant; the reachable for a
    /// token resolved above the active count fires once and
    /// TokenResolvesAcrossReshards is never evaluated.
    #[tokio::test]
    async fn straggler_token_resolves_above_the_active_count() {
        let (catalog, token, data_key, range, now) = straggler_after_decrease().await;
        let snapshot = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect("the straggler's token resolves");
        assert!(
            snapshot
                .segments
                .iter()
                .any(|s| s.data_object_key == data_key),
            "the token resolves to its commit's data: {:?}",
            snapshot.segments
        );
        let needle = token.encode();
        let Some(reached) = captured(TOKEN_ABOVE_ACTIVE_COUNT, &needle) else {
            return;
        };
        assert_eq!(reached.len(), 1, "{reached:?}");
        let found = captured(TOKEN_RESOLVES_ACROSS_RESHARDS, &needle).expect("capturing");
        assert!(found.is_empty(), "{found:?}");
    }

    /// A token whose commit record was never written is refused, and
    /// TokenResolvesAcrossReshards is evaluated true for that refusal: the
    /// exact-key re-read finds no record.
    #[tokio::test]
    async fn token_resolves_across_reshards_holds_for_a_missing_record() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store, config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR;
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };
        let token = CommitToken {
            shard: 0,
            writer_id: Uuid::new_v4(),
            epoch: 1,
            seq: 1,
            ingest_hour_bucket: 500_000,
        };
        let err = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect_err("unsatisfiable");
        assert!(matches!(err, CatalogError::UnsatisfiableToken { .. }));
        let Some(found) = captured(TOKEN_RESOLVES_ACROSS_RESHARDS, &token.encode()) else {
            return;
        };
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].0, "{found:?}");
    }

    /// A HEAD of the refused token's commit key that fails other than
    /// NotFound evaluates TokenResolvesAcrossReshards not at all. The mutant
    /// refuses the straggler before any read of its commit key, so the one
    /// HEAD on that key is the property's; the first resolve faults it, and
    /// the second, whose HEAD passes, evaluates the property false.
    #[tokio::test]
    async fn token_resolves_across_reshards_failed_head_evaluates_nothing() {
        let Some(_mutant) = scoped_mutant("resharding/token-validated-against-count") else {
            return;
        };
        let inner = Arc::new(MemoryStore::new());
        let (token, _data_key, range, now) = publish_straggler_after_decrease(&inner).await;
        let commit_key =
            keys::commit_key_for_token(&tenant(), Signal::Metrics, &token).expect("commit key");
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Head, ScriptedFault::Permanent("head refused".into()))
                .with_key_contains(commit_key)
                .with_occurrence(Occurrence::Nth(1)),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(2))
            .expect("catalog")
            .with_provisioning_enforcement();
        let needle = token.encode();
        let tenant = tenant();
        let resolve = || {
            catalog.resolve(
                &tenant,
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
        };

        let err = resolve().await.expect_err("the mutant refuses the token");
        assert!(
            matches!(err, CatalogError::UnsatisfiableToken { shard: 1, .. }),
            "got: {err}"
        );
        assert_eq!(
            store.fault_count(Op::Head, FaultKind::Permanent),
            1,
            "the property's HEAD of the commit key failed"
        );
        let Some(found) = captured(TOKEN_RESOLVES_ACROSS_RESHARDS, &needle) else {
            return;
        };
        assert!(
            found.is_empty(),
            "a failed HEAD evaluates nothing: {found:?}"
        );

        let err = resolve().await.expect_err("the mutant refuses the token");
        assert!(
            matches!(err, CatalogError::UnsatisfiableToken { shard: 1, .. }),
            "got: {err}"
        );
        assert_eq!(store.fault_count(Op::Head, FaultKind::Permanent), 1);
        let found = captured(TOKEN_RESOLVES_ACROSS_RESHARDS, &needle).expect("capturing");
        assert_eq!(found.len(), 1, "a passing HEAD evaluates: {found:?}");
        assert!(!found[0].0, "{found:?}");
    }

    /// TokenNeverServesStale is evaluated on the served, tombstoned and
    /// unsatisfiable answers of the exact-token path and holds on each. A
    /// served token is evaluated twice: on its record at the probe, and on
    /// the snapshot once the token step has included it.
    #[tokio::test]
    async fn token_never_serves_stale_is_evaluated_on_resolve() {
        if token_answers("").is_none() {
            return;
        }
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        let resolve = |token: CommitToken| {
            let catalog = &catalog;
            async move {
                catalog
                    .resolve(&tenant(), Signal::Metrics, range, &[token], now)
                    .await
            }
        };
        let skewed = |bucket: u32| i64::from(bucket) * NS_PER_HOUR + 10 * 60_000_000_000;

        let served_bucket = 500_000 - 10;
        let served = publish_segment(
            &store,
            0,
            1,
            served_bucket,
            skewed(served_bucket),
            skewed(served_bucket),
            skewed(served_bucket) + 1_000,
        )
        .await;
        let served_token = record::token_for(&served).expect("token");
        let snapshot = resolve(served_token.clone()).await.expect("served");
        assert_eq!(snapshot.segments.len(), 1);

        let tombstoned_bucket = 500_000 - 11;
        let tombstoned = publish_segment(
            &store,
            0,
            1,
            tombstoned_bucket,
            skewed(tombstoned_bucket),
            skewed(tombstoned_bucket),
            skewed(tombstoned_bucket) + 1_000,
        )
        .await;
        let tombstoned_token = record::token_for(&tombstoned).expect("token");
        write_tombstone(&store, 0, tombstoned_bucket).await;
        store
            .delete(
                &keys::commit_key_for_token(&tenant(), Signal::Metrics, &tombstoned_token)
                    .expect("commit key"),
            )
            .await
            .expect("delete commit record");
        let snapshot = resolve(tombstoned_token.clone()).await.expect("tombstoned");
        assert!(snapshot.segments.is_empty());

        let missing_token = CommitToken {
            shard: 0,
            writer_id: Uuid::new_v4(),
            epoch: 1,
            seq: 1,
            ingest_hour_bucket: 500_000 - 12,
        };
        let err = resolve(missing_token.clone())
            .await
            .expect_err("unsatisfiable");
        assert!(matches!(err, CatalogError::UnsatisfiableToken { .. }));

        for (token, answers) in [
            (&served_token, &["served", "present record"][..]),
            (&tombstoned_token, &["tombstoned"][..]),
            (&missing_token, &["unsatisfiable"][..]),
        ] {
            let evaluations = token_answers(&token.encode()).expect("capturing");
            assert_answers_hold(&evaluations, answers);
        }
    }

    /// The unsatisfiable answer's evidence is the store, not the GETs that
    /// produced the answer: two NotFound blips over a present record make
    /// the resolve answer unsatisfiable, and the property's HEAD finds the
    /// record.
    #[tokio::test]
    async fn token_never_serves_stale_reads_the_store_behind_an_unsatisfiable_answer() {
        if token_answers("").is_none() {
            return;
        }
        let inner = MemoryStore::new();
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        let skewed_bucket = 500_000 - 10;
        let skewed_created = i64::from(skewed_bucket) * NS_PER_HOUR + 10 * 60_000_000_000;
        let record = publish_segment(
            &inner,
            0,
            1,
            skewed_bucket,
            skewed_created,
            skewed_created,
            skewed_created + 1_000,
        )
        .await;
        let token = record::token_for(&record).expect("token");
        let key = keys::commit_key_for_token(&tenant(), Signal::Metrics, &token).expect("key");
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains(key)
                .then_fault(ScriptedFault::NotFoundBlip)
                .then_fault(ScriptedFault::NotFoundBlip),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        let err = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect_err("two NotFound probes surface UnsatisfiableToken");
        assert!(matches!(err, CatalogError::UnsatisfiableToken { .. }));
        assert_eq!(store.fault_count(Op::Get, FaultKind::NotFoundBlip), 2);

        let evaluations = token_answers(&token.encode()).expect("capturing");
        assert_eq!(evaluations.len(), 1, "{evaluations:?}");
        assert!(!evaluations[0].0, "{evaluations:?}");
        assert!(
            evaluations[0].1.contains("\"unsatisfiable\""),
            "{evaluations:?}"
        );
    }

    /// A logs flush L, its commit record still present, and a compaction
    /// record of L's bucket naming L (plus `other_inputs`) with one part, in
    /// the current hour so a resolve lists the bucket. Returns L and the
    /// part's key.
    async fn present_compacted_logs_token(
        store: &MemoryStore,
        names_l: bool,
    ) -> (CommitRecord, String) {
        let hour = 500_000;
        let start = i64::from(hour) * NS_PER_HOUR;
        let l = publish_segment_for(
            store,
            Signal::Logs,
            0,
            1,
            hour,
            start + 1_000,
            start + 1_000,
            start + 2_000,
        )
        .await;
        let other = publish_segment_for(
            store,
            Signal::Logs,
            0,
            2,
            hour,
            start + 1_000,
            start + 1_000,
            start + 2_000,
        )
        .await;
        let identity = |record: &CommitRecord| ravel_proto::commit::v1::CompactionInputIdentity {
            writer_id: record.writer_id.clone(),
            writer_epoch: record.writer_epoch,
            writer_seq: record.writer_seq,
        };
        let inputs = if names_l {
            vec![identity(&l), identity(&other)]
        } else {
            vec![identity(&other)]
        };
        let compaction = CompactionRecord {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Logs) as i32,
            shard: 0,
            ingest_hour_bucket: hour,
            level: 1,
            inputs,
            input_set_hash: vec![0x3c; 32],
            parts: vec![present_compacted_logs_part()],
            created_unix_ns: start + 3_000,
            superseded_record_key: String::new(),
            count_index: None,
        };
        let compaction_key = keys::compaction_record_key_for(&compaction).expect("key");
        store
            .put(
                &compaction_key,
                compaction.encode_to_vec().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put compaction record");
        let part_key =
            keys::reconstruct_l1_part_key(&compaction, &compaction.parts[0]).expect("part key");
        (l, part_key)
    }

    /// TokenNeverServesStale holds for a token whose commit record is present
    /// and whose rows a compaction part serves (issue #4418): the snapshot
    /// holds the part and not the token's own object, and the property
    /// evaluated on the present-record answer finds the part covering it.
    /// The listing cached L's record, so the probe reads no record and the
    /// present-record answer is the only evaluation.
    #[tokio::test]
    async fn token_never_serves_stale_holds_for_a_compacted_present_token() {
        if token_answers("").is_none() {
            return;
        }
        let store = Arc::new(MemoryStore::new());
        let (l, part_key) = present_compacted_logs_token(&store, true).await;
        let token = record::token_for(&l).expect("token");
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let start = 500_000 * NS_PER_HOUR;
        let snapshot = catalog
            .resolve(
                &tenant(),
                Signal::Logs,
                TimeRange {
                    start_ns: start,
                    end_ns: start + NS_PER_HOUR,
                },
                std::slice::from_ref(&token),
                start + 30 * 60_000_000_000,
            )
            .await
            .expect("resolve");
        let keys: Vec<&str> = snapshot
            .segments
            .iter()
            .map(|s| s.data_object_key.as_str())
            .collect();
        assert_eq!(keys, vec![part_key.as_str()], "the part alone serves L");

        let evaluations = token_answers(&token.encode()).expect("capturing");
        assert_answers_hold(&evaluations, &["present record"]);
    }

    /// The present-record predicate is false on a snapshot that serves the
    /// token's rows from nowhere: it holds the token's own object, or a part
    /// of a record naming the token, or the bucket is tombstoned, and nothing
    /// else satisfies it.
    #[tokio::test]
    async fn token_rows_served_is_false_without_the_object_or_a_covering_part() {
        let start = 500_000 * NS_PER_HOUR;
        let range = TimeRange {
            start_ns: start,
            end_ns: start + NS_PER_HOUR,
        };
        let now = start + 30 * 60_000_000_000;
        let store = Arc::new(MemoryStore::new());
        let (l, part_key) = present_compacted_logs_token(&store, true).await;
        let token = record::token_for(&l).expect("token");
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let part = catalog
            .resolve(&tenant(), Signal::Logs, range, &[], now)
            .await
            .expect("resolve")
            .segments
            .into_iter()
            .find(|s| s.data_object_key == part_key)
            .expect("the listing serves the part");
        let snapshot_of = |key: &str, level: SegmentLevel| {
            HashMap::from([(
                key.to_owned(),
                SegmentRef {
                    data_object_key: key.to_owned(),
                    level,
                    writer_id: token.writer_id,
                    writer_epoch: token.epoch,
                    writer_seq: token.seq,
                    ..part.clone()
                },
            )])
        };
        let l1 = part.level.clone();

        assert!(
            !catalog
                .token_rows_served(&tenant(), Signal::Logs, &token, &HashMap::new())
                .await,
            "an empty snapshot"
        );
        assert!(
            !catalog
                .token_rows_served(
                    &tenant(),
                    Signal::Logs,
                    &token,
                    &snapshot_of("t/unrelated/part", l1.clone())
                )
                .await,
            "a part no record naming L published"
        );
        assert!(
            catalog
                .token_rows_served(
                    &tenant(),
                    Signal::Logs,
                    &token,
                    &snapshot_of(&part_key, l1.clone())
                )
                .await,
            "the covering part"
        );
        assert!(
            catalog
                .token_rows_served(
                    &tenant(),
                    Signal::Logs,
                    &token,
                    &snapshot_of("t/own/object", SegmentLevel::L0)
                )
                .await,
            "L's own object"
        );

        let uncovered = Arc::new(MemoryStore::new());
        let (l, part_key) = present_compacted_logs_token(&uncovered, false).await;
        let token = record::token_for(&l).expect("token");
        let catalog = Catalog::new(uncovered.clone(), config(1)).expect("catalog");
        let out = HashMap::from([(
            part_key.clone(),
            SegmentRef {
                data_object_key: part_key.clone(),
                ..part.clone()
            },
        )]);
        assert!(
            !catalog
                .token_rows_served(&tenant(), Signal::Logs, &token, &out)
                .await,
            "a part of a record that does not name L"
        );

        let tombstone = ravel_proto::commit::v1::RetentionTombstone {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Logs) as i32,
            shard: 0,
            ingest_hour_bucket: 500_000,
            retired_at_ns: 0,
            retention_window_ns: 0,
            record_count_observed: 0,
        };
        uncovered
            .put(
                &keys::retention_tombstone_key_for(&tombstone).expect("tombstone key"),
                tombstone.encode_to_vec().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put tombstone");
        assert!(
            catalog
                .token_rows_served(&tenant(), Signal::Logs, &token, &HashMap::new())
                .await,
            "a tombstoned bucket serves no rows"
        );
    }

    fn input_identity(record: &CommitRecord) -> CompactionInputIdentity {
        CompactionInputIdentity {
            writer_id: record.writer_id.clone(),
            writer_epoch: record.writer_epoch,
            writer_seq: record.writer_seq,
        }
    }

    /// A logs rewrite record of shard 0, hour 500,000 applying `request_id`,
    /// over `inputs` or superseding `superseded_record_key`, PUT at its key.
    /// Returns its key.
    async fn put_logs_rewrite(
        store: &MemoryStore,
        inputs: Vec<CompactionInputIdentity>,
        superseded_record_key: &str,
        parts: Vec<CompactionPart>,
        request_id: Uuid,
    ) -> (String, RewriteRecord) {
        let request_id = request_id.to_string();
        let record = RewriteRecord {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Logs) as i32,
            shard: 0,
            ingest_hour_bucket: 500_000,
            input_set_hash: erasure::compute_rewrite_input_set_hash(
                &inputs,
                (!superseded_record_key.is_empty()).then_some(superseded_record_key),
                std::slice::from_ref(&request_id),
            )
            .to_vec(),
            inputs,
            parts,
            drops: vec![ravel_proto::commit::v1::RewriteDrop {
                request_id,
                dropped_count: 1,
            }],
            created_unix_ns: 500_000 * NS_PER_HOUR + 5_000,
            superseded_record_key: superseded_record_key.to_owned(),
            count_index: None,
        };
        let key = keys::rewrite_record_key_for(&record).expect("rewrite key");
        store
            .put(
                &key,
                erasure::encode_rewrite(&record),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put rewrite record");
        (key, record)
    }

    /// The pending logs `.dreq` a rewrite applied.
    async fn put_logs_dreq(store: &MemoryStore, request_id: Uuid) {
        let request = ErasureRequest {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Logs) as i32,
            request_id: request_id.to_string(),
            created_unix_ns: 500_000 * NS_PER_HOUR + 4_000,
            predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
                key: "user".to_string(),
                value: "u-4331".to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        };
        store
            .put(
                &keys::erasure_request_key(&tenant(), Signal::Logs, request_id).expect("dreq key"),
                erasure::encode_request(&request),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put dreq");
    }

    fn snapshot_set(snapshot: &Snapshot) -> HashMap<String, SegmentRef> {
        snapshot
            .segments
            .iter()
            .map(|segment| (segment.data_object_key.clone(), segment.clone()))
            .collect()
    }

    /// Resolves `token` over hour 500,000 at its half hour, so the bucket is
    /// listed.
    async fn resolve_logs_token(catalog: &Catalog, token: &CommitToken) -> Snapshot {
        let start = 500_000 * NS_PER_HOUR;
        catalog
            .resolve(
                &tenant(),
                Signal::Logs,
                TimeRange {
                    start_ns: start,
                    end_ns: start + NS_PER_HOUR,
                },
                std::slice::from_ref(token),
                start + 30 * 60_000_000_000,
            )
            .await
            .expect("resolve")
    }

    /// An erasure that removed every row of L publishes a rewrite with no
    /// parts. With L's commit record present and the `.dreq` pending, the
    /// token step serves those parts, none, in L's place; the property holds
    /// on that empty answer, since the rewrite naming L serves all of its
    /// surviving rows.
    #[tokio::test]
    async fn token_rows_served_holds_for_a_rewrite_that_erased_every_row() {
        let store = Arc::new(MemoryStore::new());
        let start = 500_000 * NS_PER_HOUR;
        let l = publish_segment_for(
            &store,
            Signal::Logs,
            0,
            1,
            500_000,
            start + 1_000,
            start + 1_000,
            start + 2_000,
        )
        .await;
        let request_id = Uuid::from_u128(0xd4331);
        put_logs_dreq(&store, request_id).await;
        put_logs_rewrite(&store, vec![input_identity(&l)], "", Vec::new(), request_id).await;
        let token = record::token_for(&l).expect("token");
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        let snapshot = resolve_logs_token(&catalog, &token).await;
        assert!(
            snapshot.segments.is_empty(),
            "the rewrite erased every row of L: {:?}",
            snapshot.segments
        );
        assert!(
            catalog
                .token_rows_served(&tenant(), Signal::Logs, &token, &snapshot_set(&snapshot))
                .await,
            "a rewrite naming L with no parts serves L's rows"
        );
        if let Some(evaluations) = token_answers(&token.encode()) {
            assert_answers_hold(&evaluations, &["present record"]);
        }
    }

    /// C compacted L and another input, and rewrite R superseded C as a
    /// whole; the token step serves R's part for L. The superseded sweep then
    /// deletes C after its parts, so R's chain ends at a predecessor no
    /// longer listed and names no inputs: the property holds, since the
    /// record that named L was there for the step.
    #[tokio::test]
    async fn token_rows_served_holds_once_a_rewrite_predecessor_is_swept() {
        let store = Arc::new(MemoryStore::new());
        let (l, _) = present_compacted_logs_token(&store, true).await;
        let prefix =
            keys::commit_shard_hour_prefix(&tenant(), Signal::Logs, 0, 500_000).expect("prefix");
        let c_key = ravel_object_store::list_all(store.as_ref(), &prefix)
            .await
            .expect("list")
            .into_iter()
            .map(|meta| meta.key)
            .find(|key| {
                matches!(
                    keys::partition_bucket_entry(key),
                    Ok(BucketEntry::CompactionRecord(_))
                )
            })
            .expect("C is listed");
        let request_id = Uuid::from_u128(0xd4332);
        put_logs_dreq(&store, request_id).await;
        let mut r_part = present_compacted_logs_part();
        r_part.content_hash = vec![0xe1; 32];
        let (_, r) = put_logs_rewrite(&store, Vec::new(), &c_key, vec![r_part], request_id).await;
        let r_part_key = keys::reconstruct_rewrite_part_key(&r, &r.parts[0]).expect("part key");
        let token = record::token_for(&l).expect("token");
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        let snapshot = resolve_logs_token(&catalog, &token).await;
        let out = snapshot_set(&snapshot);
        let served: Vec<&str> = out.keys().map(String::as_str).collect();
        assert_eq!(served, vec![r_part_key.as_str()], "R's part alone serves L");
        assert!(
            catalog
                .token_rows_served(&tenant(), Signal::Logs, &token, &out)
                .await,
            "R's chain names L through C"
        );

        store.delete(&c_key).await.expect("sweep C");
        assert!(
            catalog
                .token_rows_served(&tenant(), Signal::Logs, &token, &out)
                .await,
            "R's chain ends at the swept C"
        );
    }

    /// The part `present_compacted_logs_token` gives its compaction record.
    fn present_compacted_logs_part() -> CompactionPart {
        let start = 500_000 * NS_PER_HOUR;
        CompactionPart {
            part_index: 0,
            first_series_id: vec![0u8; 16],
            last_series_id: vec![0xff; 16],
            content_hash: vec![0x5d; 32],
            object_size: 4096,
            sample_count: 2,
            series_count: 2,
            run_count: 2,
            min_event_ts_ns: start + 1_000,
            max_event_ts_ns: start + 2_000,
            segment_format_version: 1,
            declared_column_stats: Vec::new(),
        }
    }

    /// The step saw L's bucket tombstoned and served no rows, and retention
    /// then swept the bucket: L's commit record first, the tombstone last
    /// once the bucket is empty. The property holds at each stage, from the
    /// listed tombstone and then from L's commit record being gone.
    #[tokio::test]
    async fn token_rows_served_holds_while_retention_sweeps_the_bucket() {
        let store = Arc::new(MemoryStore::new());
        let start = 500_000 * NS_PER_HOUR;
        let l = publish_segment_for(
            &store,
            Signal::Logs,
            0,
            1,
            500_000,
            start + 1_000,
            start + 1_000,
            start + 2_000,
        )
        .await;
        let tombstone = ravel_proto::commit::v1::RetentionTombstone {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(Signal::Logs) as i32,
            shard: 0,
            ingest_hour_bucket: 500_000,
            retired_at_ns: 0,
            retention_window_ns: 0,
            record_count_observed: 1,
        };
        let tombstone_key = keys::retention_tombstone_key_for(&tombstone).expect("tombstone key");
        store
            .put(
                &tombstone_key,
                tombstone.encode_to_vec().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put tombstone");
        let token = record::token_for(&l).expect("token");
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let served = || async {
            catalog
                .token_rows_served(&tenant(), Signal::Logs, &token, &HashMap::new())
                .await
        };

        assert!(served().await, "the tombstoned bucket");
        store
            .delete(&keys::commit_key_for_record(&l).expect("commit key"))
            .await
            .expect("sweep L's commit record");
        assert!(served().await, "the tombstone outlives L's record");
        store
            .delete(&tombstone_key)
            .await
            .expect("sweep the tombstone");
        assert!(served().await, "the swept bucket");
    }

    /// The LIST shows compaction record C, which names L, and C is gone by
    /// its GET: the sweep deleted it after the step read it. The property
    /// holds on the snapshot holding C's part, and the fault proves the GET
    /// answered NotFound.
    #[tokio::test]
    async fn token_rows_served_holds_for_a_record_gone_by_its_get() {
        let inner = Arc::new(MemoryStore::new());
        let (l, part_key) = present_compacted_logs_token(&inner, true).await;
        let token = record::token_for(&l).expect("token");
        let start = 500_000 * NS_PER_HOUR;
        let part = Catalog::new(inner.clone(), config(1))
            .expect("catalog")
            .resolve(
                &tenant(),
                Signal::Logs,
                TimeRange {
                    start_ns: start,
                    end_ns: start + NS_PER_HOUR,
                },
                &[],
                start + 30 * 60_000_000_000,
            )
            .await
            .expect("resolve")
            .segments
            .into_iter()
            .find(|s| s.data_object_key == part_key)
            .expect("the listing serves the part");
        let plan = FaultPlan::empty()
            .with_rule(Rule::new(Op::Get, ScriptedFault::NotFoundBlip).with_key_contains("/l1."));
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        assert!(
            catalog
                .token_rows_served(
                    &tenant(),
                    Signal::Logs,
                    &token,
                    &HashMap::from([(part_key.clone(), part)])
                )
                .await,
            "C, gone by its GET, served L"
        );
        assert_eq!(store.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
    }

    /// Delegates to a [`MemoryStore`] and never answers a LIST.
    struct StalledListStore {
        inner: Arc<MemoryStore>,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for StalledListStore {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: ravel_object_store::PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            self.inner.get(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            _prefix: &str,
            _page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            std::future::pending().await
        }

        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    /// The fresh reads race `EVIDENCE_HEAD_TIMEOUT` and pass on expiry: a
    /// bucket LIST that never answers leaves the property holding, on a
    /// snapshot that would otherwise be false, once the timeout has elapsed.
    #[tokio::test]
    async fn token_rows_served_passes_when_the_fresh_reads_time_out() {
        let inner = Arc::new(MemoryStore::new());
        let (l, _) = present_compacted_logs_token(&inner, true).await;
        let token = record::token_for(&l).expect("token");
        let catalog = Catalog::new(
            Arc::new(StalledListStore {
                inner: inner.clone(),
            }),
            config(1),
        )
        .expect("catalog");
        let unstalled = Catalog::new(inner, config(1)).expect("catalog");
        assert!(
            !unstalled
                .token_rows_served(&tenant(), Signal::Logs, &token, &HashMap::new())
                .await,
            "an empty snapshot"
        );

        let started = std::time::Instant::now();
        assert!(
            catalog
                .token_rows_served(&tenant(), Signal::Logs, &token, &HashMap::new())
                .await,
            "the stalled LIST passes"
        );
        // hygiene-allow: wall-clock -- token_rows_served bounds its reads with
        // tokio's real-time timeout (the catalog's injected clock cannot sleep),
        // so the real elapsed time is the subject: the check gave up only after it.
        assert!(started.elapsed() >= publish::EVIDENCE_HEAD_TIMEOUT);
    }

    /// Observing a tombstone during resolution invalidates that bucket's
    /// cached commit records (ADR-0010 §10). Proven on the token path: a
    /// record cached before the tombstone would otherwise be served straight
    /// from cache (bypassing the tombstone), but the listing pass's
    /// invalidation drops it, so the token then resolves as satisfied-empty.
    #[tokio::test]
    async fn tombstone_observation_invalidates_cached_commit_records() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: now - NS_PER_HOUR,
            end_ns: now,
        };
        // In-window bucket, so the listing pass observes the tombstone.
        let bucket_hour = 500_000;
        let record = publish_segment(&store, 0, 1, bucket_hour, now, now - 100, now).await;
        let token = record::token_for(&record).expect("token");

        // First resolve WITH the token: caches the commit record (listing pass
        // and the exact-token path both populate the record cache).
        let first = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect("resolve");
        assert_eq!(first.segments.len(), 1);

        // Tombstone the bucket and delete the underlying commit record (a
        // mid-sweep state: record gone, tombstone present). The cache still
        // holds the record.
        write_tombstone(&store, 0, bucket_hour).await;
        let commit_key =
            keys::commit_key_for_token(&tenant(), Signal::Metrics, &token).expect("commit key");
        store
            .delete(&commit_key)
            .await
            .expect("delete commit record");

        // Resolve WITH the token again. The listing pass observes the tombstone
        // and invalidates the bucket's cache; the token path then misses the
        // cache, GETs NotFound, falls back, sees the tombstone, and is
        // satisfied with zero segments. Without invalidation, the token path
        // would hit the stale cache and wrongly return the segment.
        let second = catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                range,
                std::slice::from_ref(&token),
                now,
            )
            .await
            .expect("resolve");
        assert!(
            second.segments.is_empty(),
            "invalidated cache: tombstoned bucket serves nothing on the token path"
        );
    }

    /// Wraps a store, injecting one bogus foreign-tenant key into the final
    /// page of the one `list()` call whose prefix matches `target_prefix`:
    /// simulates a backend or key-layout bug a correctly behaving
    /// `MemoryStore` can never itself produce, to exercise the ADR-0050 §2
    /// LIST-prefix assertion in [`Catalog::guarded_list_all`]. Scoped to a
    /// single target prefix, not every listing call, so the test's
    /// `resolve` (which lists several (shard, hour) buckets to cover its
    /// ingest-lag window) sees exactly one violation.
    struct ForeignKeyInjectingStore<S> {
        inner: S,
        target_prefix: String,
        foreign_key: String,
    }

    #[async_trait::async_trait]
    impl<S: ObjectStoreBackend> ObjectStoreBackend for ForeignKeyInjectingStore<S> {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: ravel_object_store::PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            self.inner.get(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            let mut page = self.inner.list(prefix, page).await?;
            if page.next.is_none() && prefix == self.target_prefix {
                page.objects.push(ObjectMeta {
                    key: self.foreign_key.clone(),
                    size: 0,
                    etag: ravel_object_store::Etag(String::new()),
                    version: ravel_object_store::Version(String::new()),
                    last_modified_unix_ms: 0,
                });
            }
            Ok(page)
        }

        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    #[tokio::test]
    async fn list_result_outside_tenant_prefix_is_hard_error() {
        let now = 500_000 * NS_PER_HOUR + 30 * 60_000_000_000;
        // The resolve now lists one bounded LIST per shard (issue #730), so
        // the injection target is the per-shard prefix. `config(1)` has a
        // single shard, so matching shard 0's prefix injects exactly one
        // out-of-tenant key and the test observes exactly one violation.
        let target_prefix =
            keys::commit_shard_prefix(&tenant(), Signal::Metrics, 0).expect("prefix");
        let store = Arc::new(ForeignKeyInjectingStore {
            inner: MemoryStore::new(),
            target_prefix,
            foreign_key: "t/deadbeefdeadbeefdeadbeefdeadbeef/m/c/s0000/h00500000/foreign-key"
                .to_string(),
        });
        let catalog = Catalog::new(store, config(1)).expect("catalog");
        let range = TimeRange {
            start_ns: now - 1_000,
            end_ns: now,
        };

        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now)
            .await
            .expect_err("an out-of-prefix listing result must hard-fail");
        match err {
            CatalogError::FieldMismatch { field, .. } => assert_eq!(field, "list_prefix"),
            other => panic!("expected FieldMismatch, got {other:?}"),
        }
        assert_eq!(catalog.isolation_breaches(), 1);
    }

    /// Hands out the same continuation token on every `list` call, with one
    /// in-order key per page: the spinning backend `guarded_list_all` used to
    /// page against forever before it drained through
    /// [`ravel_object_store::drain_pages`].
    struct RepeatingTokenStore {
        calls: AtomicU64,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for RepeatingTokenStore {
        async fn put(
            &self,
            _key: &str,
            _data: Bytes,
            _opts: ravel_object_store::PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, StoreError> {
            Err(StoreError::Permanent("put not supported".to_string()))
        }

        async fn get(&self, _key: &str, _range: GetRange) -> Result<GetOutcome, StoreError> {
            Err(StoreError::NotFound)
        }

        async fn head(&self, _key: &str) -> Result<ObjectMeta, StoreError> {
            Err(StoreError::NotFound)
        }

        async fn list(
            &self,
            prefix: &str,
            _page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            let seq = self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(ravel_object_store::ListPage {
                objects: vec![ObjectMeta {
                    key: format!("{prefix}{seq:08}"),
                    size: 0,
                    etag: ravel_object_store::Etag(String::new()),
                    version: ravel_object_store::Version(String::new()),
                    last_modified_unix_ms: 0,
                }],
                next: Some(ravel_object_store::PageToken("stuck".to_string())),
                unaddressable: Vec::new(),
            })
        }

        async fn list_delimited(
            &self,
            _prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, StoreError> {
            Err(StoreError::Permanent(
                "list_delimited not supported".to_string(),
            ))
        }

        async fn delete(&self, _key: &str) -> Result<(), StoreError> {
            Ok(())
        }

        fn capabilities(&self) -> ravel_object_store::Capabilities {
            ravel_object_store::Capabilities::mandatory()
        }
    }

    impl RepeatingTokenStore {
        fn list_calls(&self) -> u64 {
            self.calls.load(Ordering::Relaxed)
        }
    }

    /// #1448 finding 2: `guarded_list_all` is the sole LIST funnel for every
    /// query (ADR-0044 decision 2), and it drained with no bound of its own.
    /// A backend that repeats its continuation token must now stop it after
    /// exactly two pages with the typed store error, having credited
    /// `accounting` exactly one LIST per page issued.
    #[tokio::test]
    async fn guarded_list_all_refuses_a_repeated_continuation_token() {
        let prefix = format!("t/{}/m/c/", tenant().to_hex());
        let store = Arc::new(RepeatingTokenStore {
            calls: AtomicU64::new(0),
        });
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let accounting = QueryAccounting::new();

        let err = catalog
            .guarded_list_all(&tenant(), &prefix, &accounting)
            .await
            .expect_err("a repeated continuation token must be a typed error");
        match err {
            CatalogError::Store(StoreError::ListRepeatedToken { prefix: p }) => {
                assert_eq!(p, prefix);
            }
            other => panic!("expected Store(ListRepeatedToken), got {other:?}"),
        }
        assert_eq!(
            store.list_calls(),
            2,
            "the drain detects the repeat on the second page and issues no third"
        );
        assert_eq!(
            accounting.snapshot().s3_requests(AccountedOp::List),
            2,
            "the per-page accounting hook fired once per page issued"
        );
    }

    /// ADR-0050 §2: a commit record and a compaction record whose
    /// tenant_hash disagrees with the prefix they were listed under are the
    /// highest-signal breach the metric must reflect. Both validators must
    /// count the breach on `ravel_catalog_isolation_breach_total`, not merely
    /// reject it. tenant_hash is checked before every other field (and before
    /// key reconstruction for the compaction record), so a foreign hash
    /// reaches exactly the breach branch.
    #[tokio::test]
    async fn record_tenant_hash_mismatch_records_isolation_breach() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store, config(1)).expect("catalog");
        let listed_under = tenant();
        let foreign = TenantHash([0xff; 16]);
        let now = 500_000 * NS_PER_HOUR;

        // A self-consistent commit record for the FOREIGN tenant, validated as
        // if it were listed under this tenant's prefix.
        let writer_id = Uuid::new_v4();
        let payload = b"payload".to_vec();
        let content_hash = content_hash_for(&payload);
        let commit = record::build(NewCommitRecord {
            tenant_hash: foreign,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: payload.len() as u64,
            content_hash,
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: now - 1_000,
            max_event_ts_ns: now,
            min_ingest_ts_ns: now - 1_000,
            max_ingest_ts_ns: now,
            segment_format_version: 1,
            created_unix_ns: now,
            ingest_hour_bucket: 500_000,
        })
        .expect("valid record");

        let err = validate_expected_fields(
            &catalog,
            &commit,
            &listed_under,
            Signal::Metrics,
            0,
            "listed-under-key",
        )
        .expect_err("a commit record naming a foreign tenant must be rejected");
        match err {
            CatalogError::FieldMismatch { field, .. } => assert_eq!(field, "tenant_hash"),
            other => panic!("expected tenant_hash FieldMismatch, got {other:?}"),
        }
        assert_eq!(catalog.isolation_breaches(), 1);

        // A compaction record declaring the foreign tenant. tenant_hash is
        // checked before key reconstruction, so a default-filled record with a
        // foreign hash reaches the breach branch without a reconstructable key.
        let compaction = CompactionRecord {
            tenant_hash: foreign.0.to_vec(),
            signal: signal::to_proto(Signal::Metrics).into(),
            shard: 0,
            ..Default::default()
        };
        let err = validate_compaction_expected_fields(
            &catalog,
            &compaction,
            &listed_under,
            Signal::Metrics,
            0,
            "listed-under-ckey",
        )
        .expect_err("a compaction record naming a foreign tenant must be rejected");
        match err {
            CatalogError::FieldMismatch { field, .. } => assert_eq!(field, "tenant_hash"),
            other => panic!("expected tenant_hash FieldMismatch, got {other:?}"),
        }
        assert_eq!(catalog.isolation_breaches(), 2);
    }

    /// Issue #850, Finding 1: `load_column_stats` routes every GET through the
    /// accounted, semaphore-bounded funnel (`guarded_get`), so the caller's
    /// `QueryAccounting` counts them under `AccountedOp::Get`. The exact charge
    /// is TWO GETs -- the HEAD and the one column-stats object -- and no snapshot
    /// part is fetched (Finding 2). A regression that re-added the raw
    /// `store.get` path would credit zero requests; one that re-added the
    /// per-part GET would credit three. Both fail this assertion.
    #[tokio::test]
    async fn load_column_stats_charges_exactly_two_accounted_gets() {
        let store = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let part_hash = *blake3::hash(b"part-0").as_bytes();
        install_logs_stats(&store, part_hash, 1).await;

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();
        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("load ok")
            .expect("stats present");
        assert_eq!(
            loaded.by_content_hash().len(),
            1,
            "the one segment's stats loaded"
        );

        let snap = acc.snapshot();
        assert_eq!(
            snap.s3_requests(AccountedOp::Get),
            2,
            "exactly the HEAD GET and the column-stats GET, no per-part GET"
        );
        assert_eq!(
            snap.s3_requests(AccountedOp::List),
            0,
            "no listing on this path"
        );
        assert_eq!(
            snap.s3_requests(AccountedOp::Head),
            0,
            "no HEAD op on this path"
        );
        assert_eq!(
            catalog.request_semaphore.available_permits(),
            crate::config::DEFAULT_RESOLVE_PREFIX_CONCURRENCY,
            "every acquired permit was released"
        );
    }

    /// Issue #1976: `resolve_stats_head`'s HEAD GET must surface a
    /// non-`NotFound` failure as a real error, not read as "nothing folded
    /// yet". Caller: `ravel_sql::executor` (via `Catalog::load_column_stats`),
    /// which propagates with `?` straight into the query's own error.
    #[tokio::test]
    async fn load_column_stats_head_get_permanent_failure_surfaces_as_error() {
        let inner = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let part_hash = *blake3::hash(b"part-head-fault").as_bytes();
        install_logs_stats(&inner, part_hash, 1).await;

        let key = crate::fold::head_object_key(&tenant(), signal);
        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Permanent("simulated AccessDenied on idx/*".into()),
            )
            .with_key_contains(key.clone()),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let err = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect_err("a non-NotFound GET failure on the HEAD must surface as an error");
        match err {
            column_stats_resolve::LoadColumnStatsError::Store { key: err_key, .. } => {
                assert_eq!(err_key, key, "error names the failing key");
            }
            other => panic!("expected LoadColumnStatsError::Store, got {other:?}"),
        }
        assert!(
            store.fault_count(Op::Get, FaultKind::Permanent) >= 1,
            "the injected fault must actually have fired"
        );
    }

    /// The counterpart to
    /// `load_column_stats_head_get_permanent_failure_surfaces_as_error`: a
    /// genuine `NotFound` on the HEAD (modeled with `NotFoundBlip`) is the
    /// ordinary "nothing folded yet" case and must still degrade quietly to
    /// `Ok(None)`, exactly as before this fix.
    #[tokio::test]
    async fn load_column_stats_head_get_not_found_blip_still_degrades_to_none() {
        let inner = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let part_hash = *blake3::hash(b"part-head-blip").as_bytes();
        install_logs_stats(&inner, part_hash, 1).await;

        let key = crate::fold::head_object_key(&tenant(), signal);
        let plan = FaultPlan::empty()
            .with_rule(Rule::new(Op::Get, ScriptedFault::NotFoundBlip).with_key_contains(key));
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("a NotFound on the HEAD must degrade to Ok(None), never an error");
        assert!(loaded.is_none());
        assert!(
            store.fault_count(Op::Get, FaultKind::NotFoundBlip) >= 1,
            "the injected fault must actually have fired"
        );
    }

    /// Issue #1976: `resolve_stats_head`'s HEAD GET must degrade quietly on
    /// a retryable failure (`StoreError::is_retryable`), not surface as an
    /// error: the artifact is optional and the query is correct without it,
    /// so a single throttling/timeout blip must not fail the whole query.
    /// The counterpart to
    /// `load_column_stats_head_get_permanent_failure_surfaces_as_error`.
    #[tokio::test]
    async fn load_column_stats_head_get_retryable_failure_degrades_to_none() {
        let inner = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let part_hash = *blake3::hash(b"part-head-retryable").as_bytes();
        install_logs_stats(&inner, part_hash, 1).await;

        let key = crate::fold::head_object_key(&tenant(), signal);
        let plan = FaultPlan::empty()
            .with_rule(Rule::new(Op::Get, ScriptedFault::Timeout).with_key_contains(key.clone()));
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("a retryable failure on the HEAD must degrade to Ok(None), never an error");
        assert!(loaded.is_none());
        assert!(
            store.fault_count(Op::Get, FaultKind::Timeout) >= 1,
            "the injected fault must actually have fired"
        );
    }

    /// Issue #1976: `fetch_stats_object`'s GET of the resolved per-part v3
    /// object must surface a non-`NotFound` failure as a real error, not be
    /// read as "part simply uncovered". Same caller as the HEAD-GET tests
    /// above.
    #[tokio::test]
    async fn load_column_stats_object_get_permanent_failure_surfaces_as_error() {
        let inner = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let part_hash = *blake3::hash(b"part-object-fault").as_bytes();
        install_logs_stats(&inner, part_hash, 1).await;

        let head_bytes = inner
            .get(
                &crate::fold::head_object_key(&tenant(), signal),
                GetRange::Full,
            )
            .await
            .expect("head")
            .data;
        let head = crate::snapshot_format::decode_head(&head_bytes).expect("decode head");
        let stats_key = head
            .parts
            .first()
            .and_then(|p| p.column_stats.as_ref())
            .expect("column_stats ref")
            .key
            .clone();

        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Permanent("simulated AccessDenied on idx/*".into()),
            )
            .with_key_contains(stats_key.clone()),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let err = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect_err("a non-NotFound GET failure on the stats object must surface as an error");
        match err {
            column_stats_resolve::LoadColumnStatsError::Store { key: err_key, .. } => {
                assert_eq!(err_key, stats_key, "error names the failing key");
            }
            other => panic!("expected LoadColumnStatsError::Store, got {other:?}"),
        }
        assert!(
            store.fault_count(Op::Get, FaultKind::Permanent) >= 1,
            "the injected fault must actually have fired"
        );
    }

    /// Issue #1976: `fetch_stats_object`'s GET of the resolved per-part v3
    /// object must degrade quietly on a retryable failure
    /// (`StoreError::is_retryable`), not surface as an error, for the same
    /// reason as `load_column_stats_head_get_retryable_failure_degrades_to_none`.
    #[tokio::test]
    async fn load_column_stats_object_get_retryable_failure_degrades_to_none() {
        let inner = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let part_hash = *blake3::hash(b"part-object-retryable").as_bytes();
        install_logs_stats(&inner, part_hash, 1).await;

        let head_bytes = inner
            .get(
                &crate::fold::head_object_key(&tenant(), signal),
                GetRange::Full,
            )
            .await
            .expect("head")
            .data;
        let head = crate::snapshot_format::decode_head(&head_bytes).expect("decode head");
        let stats_key = head
            .parts
            .first()
            .and_then(|p| p.column_stats.as_ref())
            .expect("column_stats ref")
            .key
            .clone();

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout).with_key_contains(stats_key.clone()),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("a retryable failure on the stats object must degrade quietly, never an error");
        assert!(
            loaded.is_none(),
            "the one part is simply left uncovered, with no other part to load: {loaded:?}"
        );
        assert!(
            store.fault_count(Op::Get, FaultKind::Timeout) >= 1,
            "the injected fault must actually have fired"
        );
    }

    /// The counterpart to
    /// `load_column_stats_object_get_permanent_failure_surfaces_as_error`: a
    /// genuine `NotFound` on the stats object (modeled with `NotFoundBlip`)
    /// must still degrade quietly to the part being left uncovered, exactly
    /// as before this fix.
    #[tokio::test]
    async fn load_column_stats_object_get_not_found_blip_still_degrades_to_none() {
        let inner = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let part_hash = *blake3::hash(b"part-object-blip").as_bytes();
        install_logs_stats(&inner, part_hash, 1).await;

        let head_bytes = inner
            .get(
                &crate::fold::head_object_key(&tenant(), signal),
                GetRange::Full,
            )
            .await
            .expect("head")
            .data;
        let head = crate::snapshot_format::decode_head(&head_bytes).expect("decode head");
        let stats_key = head
            .parts
            .first()
            .and_then(|p| p.column_stats.as_ref())
            .expect("column_stats ref")
            .key
            .clone();

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::NotFoundBlip).with_key_contains(stats_key),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("a NotFound on the stats object must degrade quietly, never an error");
        assert!(
            loaded.is_none(),
            "the one part is simply left uncovered, with no other part to load: {loaded:?}"
        );
        assert!(
            store.fault_count(Op::Get, FaultKind::NotFoundBlip) >= 1,
            "the injected fault must actually have fired"
        );
    }

    /// Write a folded HEAD plus its per-part v3 `.cstat` object (ADR-1413
    /// decision 6, #1600: the v3 per-part ref is the only surviving published
    /// form) for `tenant`/`signal`, whose one segment carries a single I64
    /// `status` column with the exact value `value` (min == max == `value`,
    /// one non-null row). `part_hash` binds the HEAD's part set to the stats
    /// object; reusing the same `part_hash` across calls keeps the part
    /// binding fixed so a re-resolve is driven purely by the stats object's
    /// content hash changing with `value`. The object keys are namespaced by
    /// tenant hex and signal prefix so distinct `(tenant, signal)` installs
    /// never collide in one store.
    /// Returns the installed object's declared `body_uncompressed_len`, the
    /// figure `fetch_stats_object` reserves before decoding it.
    async fn install_stats(
        store: &MemoryStore,
        tenant: TenantHash,
        signal: Signal,
        part_hash: [u8; 32],
        value: i64,
    ) -> u64 {
        let segments = vec![ravel_proto::catalog::v1::ColumnStatsSegment {
            ingest_hour_bucket: 1,
            shard: 0,
            writer_id: part_hash.to_vec(),
            writer_epoch: 1,
            writer_seq: 1,
            columns: vec![ravel_proto::catalog::v1::ColumnStat {
                name: "status".to_string(),
                declared_type: 2,
                non_null_count: 1,
                null_count: 0,
                min: Some(ravel_proto::catalog::v1::ColumnValue {
                    kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(value)),
                }),
                max: Some(ravel_proto::catalog::v1::ColumnValue {
                    kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(value)),
                }),
                dictionary_present: true,
                dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                    value: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(value)),
                    }),
                    count: 1,
                }],
                sum: Some(value),
            }],
        }];
        install_stats_segments(store, tenant, signal, part_hash, &segments).await
    }

    /// [`install_stats`] with the object's segments given: one part bound to
    /// `part_hash` whose `.cstat` carries `segments` in order. Returns the
    /// object's declared `body_uncompressed_len`.
    async fn install_stats_segments(
        store: &MemoryStore,
        tenant: TenantHash,
        signal: Signal,
        part_hash: [u8; 32],
        segments: &[ColumnStatsSegment],
    ) -> u64 {
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();
        let stats_bytes = crate::snapshot_format::encode_column_stats_v3(
            tenant.0,
            signal_num,
            part_hash,
            segments,
            crate::snapshot_format::DEFAULT_MAX_COLUMN_STATS_BYTES,
        )
        .expect("encode v3 column stats");
        let stats_hash = *blake3::hash(&stats_bytes).as_bytes();
        let stats_key = format!("t/{}/catalog/{prefix}/cstat/one.cstat", tenant.to_hex());
        store
            .put(
                &stats_key,
                Bytes::from(stats_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put stats");

        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant.0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 10,
            parts: vec![ravel_proto::catalog::v1::SnapshotPartRef {
                key: format!("t/{}/catalog/{prefix}/snap/empty.csnap", tenant.to_hex()),
                blake3: part_hash.to_vec(),
                size: 1,
                entry_count: 0,
                watermark_hour: 10,
                min_hour: 0,
                column_stats: Some(ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
                    key: stats_key,
                    blake3: stats_hash.to_vec(),
                    size: stats_bytes.len() as u64,
                    segment_count: u32::try_from(segments.len()).expect("a few segments"),
                    part_blake3: vec![part_hash.to_vec()],
                }),
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            }],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let head_bytes = crate::snapshot_format::encode_head(&head).expect("encode head");
        store
            .put(
                &crate::fold::head_object_key(&tenant, signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        crate::snapshot_format::decode_column_stats_header(&stats_bytes)
            .expect("the object this helper just wrote has a readable header")
            .header
            .body_uncompressed_len
    }

    /// [`install_stats`] for the default [`tenant`] on `Signal::Logs`, the
    /// fixture the issue #888 reuse tests were written against. Returns the
    /// installed object's declared `body_uncompressed_len`.
    async fn install_logs_stats(store: &MemoryStore, part_hash: [u8; 32], value: i64) -> u64 {
        install_stats(store, tenant(), Signal::Logs, part_hash, value).await
    }

    /// The exact I64 `status` value carried by the one segment of a loaded
    /// column-stats object built by [`install_logs_stats`].
    fn loaded_value(loaded: &LoadedColumnStats) -> i64 {
        let (_, segment) = loaded.content_hash_segments().next().expect("one segment");
        match &segment.columns[0].min.as_ref().expect("min present").kind {
            Some(ravel_proto::catalog::v1::column_value::Kind::I64(v)) => *v,
            other => panic!("expected an I64 min, got {other:?}"),
        }
    }

    /// One I64 column of [`two_column_segment`]: two non-null rows, both
    /// `value`, with the dictionary present.
    fn i64_column(name: &str, value: i64) -> ravel_proto::catalog::v1::ColumnStat {
        ravel_proto::catalog::v1::ColumnStat {
            name: name.to_string(),
            declared_type: 2,
            non_null_count: 2,
            null_count: 0,
            min: Some(i64_value(value)),
            max: Some(i64_value(value)),
            dictionary_present: true,
            dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                value: Some(i64_value(value)),
                count: 2,
            }],
            sum: Some(2 * value),
        }
    }

    /// The one segment a part written by [`install_parts`] carries: I64
    /// columns `a` and `b`, keyed by `part_hash` as its content hash.
    fn two_column_segment(part_hash: [u8; 32], a: i64, b: i64) -> ColumnStatsSegment {
        ColumnStatsSegment {
            ingest_hour_bucket: 1,
            shard: 0,
            writer_id: part_hash.to_vec(),
            writer_epoch: 1,
            writer_seq: 1,
            columns: vec![i64_column("a", a), i64_column("b", b)],
        }
    }

    /// The encoded length of `segment` with the dictionary of every column not
    /// in `keep` emptied: what a cache entry holding `keep` must charge.
    fn stripped_len(segment: &ColumnStatsSegment, keep: &[&str]) -> u64 {
        let mut segment = segment.clone();
        for column in &mut segment.columns {
            if !keep.contains(&column.name.as_str()) {
                column.dictionary.clear();
            }
        }
        segment.encoded_len() as u64
    }

    /// `name`'s statistics in the record `loaded` holds for `part`.
    fn loaded_column<'a>(
        loaded: &'a LoadedColumnStats,
        part: &[u8; 32],
        name: &str,
    ) -> &'a ravel_proto::catalog::v1::ColumnStat {
        loaded.by_content_hash()[part]
            .columns
            .iter()
            .find(|column| column.name == name)
            .expect("column present")
    }

    /// One part written by [`install_parts`]: its segment as encoded, and the
    /// object's declared `body_uncompressed_len`.
    struct InstalledPart {
        segment: ColumnStatsSegment,
        body_len: u64,
    }

    /// Write one v3 `.cstat` object per `(part_hash, a, b)` (each at its own
    /// key, one [`two_column_segment`] each) and a HEAD listing every part,
    /// part `i` covering hours `[5i, 5i + 4]`, inside [`full_window`] for up
    /// to ten parts. Calling it again with a longer list is the shape a fold
    /// that adds a part leaves: the earlier parts' objects are rewritten byte
    /// for byte, so their declared blake3s do not move.
    async fn install_parts(
        store: &MemoryStore,
        tenant: TenantHash,
        signal: Signal,
        parts: &[([u8; 32], i64, i64)],
    ) -> Vec<InstalledPart> {
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();
        let mut part_refs = Vec::new();
        let mut segments = Vec::new();
        let mut watermark_hour = 0;
        for (i, &(part_hash, a, b)) in parts.iter().enumerate() {
            let min_hour = 5 * i as u32;
            watermark_hour = min_hour + 4;
            let segment = two_column_segment(part_hash, a, b);
            let stats_bytes = crate::snapshot_format::encode_column_stats_v3(
                tenant.0,
                signal_num,
                part_hash,
                std::slice::from_ref(&segment),
                crate::snapshot_format::DEFAULT_MAX_COLUMN_STATS_BYTES,
            )
            .expect("encode v3 column stats");
            let name: String = part_hash[..8].iter().map(|b| format!("{b:02x}")).collect();
            let stats_key = format!("t/{}/catalog/{prefix}/cstat/{name}.cstat", tenant.to_hex());
            store
                .put(
                    &stats_key,
                    Bytes::from(stats_bytes.clone()),
                    PutOptions::default(),
                )
                .await
                .expect("put stats");
            part_refs.push(ravel_proto::catalog::v1::SnapshotPartRef {
                key: format!("t/{}/catalog/{prefix}/snap/{name}.csnap", tenant.to_hex()),
                blake3: part_hash.to_vec(),
                size: 1,
                entry_count: 0,
                watermark_hour,
                min_hour,
                column_stats: Some(ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
                    key: stats_key,
                    blake3: blake3::hash(&stats_bytes).as_bytes().to_vec(),
                    size: stats_bytes.len() as u64,
                    segment_count: 1,
                    part_blake3: vec![part_hash.to_vec()],
                }),
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            });
            let body_len = crate::snapshot_format::decode_column_stats_header(&stats_bytes)
                .expect("the object just written has a readable header")
                .header
                .body_uncompressed_len;
            segments.push(InstalledPart { segment, body_len });
        }
        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant.0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour,
            parts: part_refs,
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let head_bytes = crate::snapshot_format::encode_head(&head).expect("encode head");
        store
            .put(
                &crate::fold::head_object_key(&tenant, signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");
        segments
    }

    /// One `load_column_stats` over [`full_window`] for the default tenant's
    /// logs, returning the result and the GETs it was charged.
    async fn load_counting(
        catalog: &Catalog,
        request: &ColumnStatsRequest,
    ) -> (Arc<LoadedColumnStats>, u64) {
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();
        let loaded = catalog
            .load_column_stats(&tenant(), Signal::Logs, range, now_ns, request, &acc)
            .await
            .expect("load ok")
            .expect("stats present");
        (loaded, acc.snapshot().s3_requests(AccountedOp::Get))
    }

    /// Issue #3244: an entry is one part's summary plus only the dictionaries
    /// asked for so far. A request the entry covers costs the HEAD GET alone;
    /// a dictionary it lacks re-fetches that part's object once, and the new
    /// entry keeps the union, so asking for `b` never drops `a`. The held
    /// bytes are the stripped segment's encoded length, summed here
    /// independently of the cache.
    ///
    /// FLIP: make `PartColumnStats::from_decoded` ignore `previous` (an entry
    /// holding only the latest request's dictionaries); "the union keeps a"
    /// fails, then the held bytes (90 != 98), then the final q02 on `a`
    /// (2 GETs != 1).
    #[tokio::test]
    async fn column_stats_cache_entry_fetches_only_missing_dictionaries() {
        let store = Arc::new(MemoryStore::new());
        let part = *blake3::hash(b"part-a").as_bytes();
        let installed = install_parts(&store, tenant(), Signal::Logs, &[(part, 7, 9)]).await;
        let segment = &installed[0].segment;
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");

        let summary = ColumnStatsRequest::summary_only();
        let q02_a = ColumnStatsRequest::summary_only().with_dictionary("a");
        let q08_b = ColumnStatsRequest::summary_only().with_dictionary("b");

        let (loaded, gets) = load_counting(&catalog, &summary).await;
        assert_eq!(gets, 2, "cold summary: HEAD and the part's object");
        assert!(!loaded.dictionary_loaded("a"));
        assert_eq!(
            catalog.column_stats_cache_held_bytes(),
            stripped_len(segment, &[])
        );
        let summary_stat = loaded_column(&loaded, &part, "a");
        assert!(summary_stat.dictionary.is_empty());
        assert!(summary_stat.dictionary_present, "left as decoded");
        assert_eq!(summary_stat.sum, Some(14), "the summary is kept whole");
        assert_eq!(summary_stat.non_null_count, 2);

        let (loaded, gets) = load_counting(&catalog, &q02_a).await;
        assert_eq!(gets, 2, "the summary entry lacks a's dictionary");
        assert!(loaded.dictionary_loaded("a"));
        assert!(!loaded.dictionary_loaded("b"));
        assert_eq!(
            loaded_column(&loaded, &part, "a").dictionary,
            segment.columns[0].dictionary
        );
        assert!(loaded_column(&loaded, &part, "b").dictionary.is_empty());
        assert_eq!(
            catalog.column_stats_cache_held_bytes(),
            stripped_len(segment, &["a"])
        );

        let (_, gets) = load_counting(&catalog, &q02_a).await;
        assert_eq!(gets, 1, "a's dictionary is held: HEAD only");

        let (_, gets) = load_counting(&catalog, &summary).await;
        assert_eq!(gets, 1, "a summary is covered by any entry");

        let (loaded, gets) = load_counting(&catalog, &q08_b).await;
        assert_eq!(gets, 2, "b's dictionary is not held yet");
        assert!(loaded.dictionary_loaded("a"), "the union keeps a");
        assert!(loaded.dictionary_loaded("b"));
        assert_eq!(
            catalog.column_stats_cache_held_bytes(),
            stripped_len(segment, &["a", "b"])
        );

        let (_, gets) = load_counting(&catalog, &q02_a).await;
        assert_eq!(gets, 1, "a survived the b fetch");

        assert_eq!(catalog.column_stats_cache_evictions(), 0);
        assert_eq!(catalog.column_stats_cache_refusals(), 0);
        assert_eq!(
            catalog.column_stats_decoded_bytes(),
            3 * installed[0].body_len,
            "three fetches, each decoded body counted once"
        );
    }

    /// Issue #3244: entries are per part, keyed by the part's declared
    /// `.cstat` blake3, so a HEAD that gains a third part (what a fold
    /// publishes) costs the HEAD GET plus the new part's object only; the two
    /// parts that did not change are still served from the cache.
    ///
    /// FLIP: in `load_column_stats`, key each entry by a hash of every covered
    /// part's blake3 plus its own (a window-keyed cache); the post-fold load
    /// charges 4 GETs, not 2.
    #[tokio::test]
    async fn column_stats_cache_fetches_only_the_part_a_fold_added() {
        let store = Arc::new(MemoryStore::new());
        let p1 = *blake3::hash(b"part-1").as_bytes();
        let p2 = *blake3::hash(b"part-2").as_bytes();
        let p3 = *blake3::hash(b"part-3").as_bytes();
        install_parts(&store, tenant(), Signal::Logs, &[(p1, 1, 2), (p2, 3, 4)]).await;
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let q02_a = ColumnStatsRequest::summary_only().with_dictionary("a");

        let (_, gets) = load_counting(&catalog, &q02_a).await;
        assert_eq!(gets, 3, "cold: HEAD and both parts' objects");
        let (_, gets) = load_counting(&catalog, &q02_a).await;
        assert_eq!(gets, 1, "warm: HEAD only");

        let installed = install_parts(
            &store,
            tenant(),
            Signal::Logs,
            &[(p1, 1, 2), (p2, 3, 4), (p3, 5, 6)],
        )
        .await;
        let (loaded, gets) = load_counting(&catalog, &q02_a).await;
        assert_eq!(gets, 2, "after the fold: HEAD and the new part's object");
        assert_eq!(loaded.content_hash_segments().count(), 3);
        assert!(loaded.dictionary_loaded("a"));
        assert_eq!(
            catalog.column_stats_cache_held_bytes(),
            installed
                .iter()
                .map(|part| stripped_len(&part.segment, &["a"]))
                .sum::<u64>()
        );
        let (_, gets) = load_counting(&catalog, &q02_a).await;
        assert_eq!(gets, 1, "all three parts held");
    }

    /// Issue #3244: the byte budget is enforced per part entry. A budget
    /// holding one summary entry but not two evicts once over a two-part
    /// load; a budget below one entry refuses it (once per part) and the load
    /// is still answered in full.
    #[tokio::test]
    async fn column_stats_cache_budget_evicts_and_refuses_per_part_entry() {
        let p1 = *blake3::hash(b"budget-1").as_bytes();
        let p2 = *blake3::hash(b"budget-2").as_bytes();
        let entry_bytes = stripped_len(&two_column_segment(p1, 1, 2), &[]);
        assert_eq!(
            entry_bytes,
            stripped_len(&two_column_segment(p2, 1, 2), &[]),
            "both entries weigh the same"
        );
        let summary = ColumnStatsRequest::summary_only();

        let store = Arc::new(MemoryStore::new());
        install_parts(&store, tenant(), Signal::Logs, &[(p1, 1, 2), (p2, 1, 2)]).await;
        let fits_one = Catalog::new(
            store.clone(),
            CatalogConfig {
                column_stats_cache_max_bytes: entry_bytes + entry_bytes / 2,
                ..config(8)
            },
        )
        .expect("catalog");
        let (loaded, gets) = load_counting(&fits_one, &summary).await;
        assert_eq!(gets, 3);
        assert_eq!(loaded.content_hash_segments().count(), 2);
        assert_eq!(fits_one.column_stats_cache_evictions(), 1);
        assert_eq!(fits_one.column_stats_cache_refusals(), 0);
        assert_eq!(fits_one.column_stats_cache_held_bytes(), entry_bytes);

        let too_small = Catalog::new(
            store.clone(),
            CatalogConfig {
                column_stats_cache_max_bytes: entry_bytes - 1,
                ..config(8)
            },
        )
        .expect("catalog");
        install_parts(&store, tenant(), Signal::Logs, &[(p1, 1, 2)]).await;
        let (loaded, gets) = load_counting(&too_small, &summary).await;
        assert_eq!(gets, 2);
        assert_eq!(loaded.content_hash_segments().count(), 1, "served anyway");
        assert_eq!(too_small.column_stats_cache_refusals(), 1);
        assert_eq!(too_small.column_stats_cache_evictions(), 0);
        assert_eq!(too_small.column_stats_cache_held_bytes(), 0);
    }

    /// Write a folded HEAD for `(tenant, signal)` whose one part's field-7
    /// `column_stats` ref points at `stats_key`, holding the oversized-declared
    /// v3 object [`frame_oversized_cstat_v3`] builds (ADR-1413 decision 6,
    /// #1600: the per-part v3 ref is the only surviving published form). The
    /// part's own blake3 binds correctly, so a load's blake3 gate passes and
    /// decode is what refuses (issue #1400). No snapshot part object is
    /// written: this path never fetches one.
    async fn install_oversized_stats(
        store: &MemoryStore,
        tenant: TenantHash,
        signal: Signal,
        part_hash: [u8; 32],
        stats_key: &str,
        declared_len: u64,
    ) {
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();
        let stats_bytes = frame_oversized_cstat_v3(tenant, signal, part_hash, declared_len);
        let stats_hash = *blake3::hash(&stats_bytes).as_bytes();
        store
            .put(
                stats_key,
                Bytes::from(stats_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put oversized stats");

        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant.0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 10,
            parts: vec![ravel_proto::catalog::v1::SnapshotPartRef {
                key: format!("t/{}/catalog/{prefix}/snap/empty.csnap", tenant.to_hex()),
                blake3: part_hash.to_vec(),
                size: 1,
                entry_count: 0,
                watermark_hour: 10,
                min_hour: 0,
                column_stats: Some(ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
                    key: stats_key.to_string(),
                    blake3: stats_hash.to_vec(),
                    size: stats_bytes.len() as u64,
                    segment_count: 0,
                    part_blake3: vec![part_hash.to_vec()],
                }),
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            }],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let head_bytes = crate::snapshot_format::encode_head(&head).expect("encode head");
        store
            .put(
                &crate::fold::head_object_key(&tenant, signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");
    }

    /// The substring both decode-refusal WARN messages carry (issue #1400).
    const DECODE_REFUSAL_WARN: &str = "the reader refused to decode";

    /// A `tracing` layer that flattens every WARN event into one line -- message
    /// first, then each field as `name=value` -- so a test can count WARN lines
    /// and assert one carries the decimal figures a structured `u64` field
    /// emitted.
    #[derive(Clone, Default)]
    struct WarnCapture {
        lines: Arc<Mutex<Vec<String>>>,
    }

    impl WarnCapture {
        /// A fresh capture installed as this thread's default subscriber. An
        /// always-on process-global default goes in first, once: with only
        /// thread-local subscribers, tracing rebuilds callsite interest and
        /// its max-level gate from whichever of them are alive at that
        /// instant, so a sibling test's subscriber coming and going
        /// concurrently can leave a WARN callsite disabled for this thread.
        fn install() -> (Self, tracing::subscriber::DefaultGuard) {
            static GLOBAL: std::sync::Once = std::sync::Once::new();
            GLOBAL.call_once(|| {
                let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
            });
            let capture = Self::default();
            let subscriber = {
                use tracing_subscriber::layer::SubscriberExt;
                tracing_subscriber::registry().with(capture.clone())
            };
            let guard = tracing::subscriber::set_default(subscriber);
            (capture, guard)
        }

        fn lines(&self) -> Vec<String> {
            self.lines.lock().clone()
        }

        fn count_containing(&self, needle: &str) -> usize {
            self.lines
                .lock()
                .iter()
                .filter(|line| line.contains(needle))
                .count()
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCapture {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() != tracing::Level::WARN {
                return;
            }
            let mut visitor = LineVisitor::default();
            event.record(&mut visitor);
            self.lines.lock().push(visitor.finish());
        }
    }

    #[derive(Default)]
    struct LineVisitor {
        message: String,
        fields: Vec<String>,
    }

    impl LineVisitor {
        fn finish(self) -> String {
            let mut line = self.message;
            for field in self.fields {
                line.push(' ');
                line.push_str(&field);
            }
            line
        }
    }

    impl tracing::field::Visit for LineVisitor {
        fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
            self.fields.push(format!("{}={}", field.name(), value));
        }

        fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
            self.fields.push(format!("{}={}", field.name(), value));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if field.name() == "message" {
                self.message = value.to_string();
            } else {
                self.fields.push(format!("{}={}", field.name(), value));
            }
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.message = format!("{value:?}");
            } else {
                self.fields.push(format!("{}={:?}", field.name(), value));
            }
        }
    }

    /// The logs `.cstat` key [`install_oversized_stats`] uses for the default
    /// [`tenant`], distinct across `name` so a re-fold's NEW key is a NEW object.
    fn oversized_stats_key(name: &str) -> String {
        format!(
            "t/{}/catalog/{}/cstat/{name}.cstat",
            tenant().to_hex(),
            Signal::Logs.key_prefix()
        )
    }

    /// Issue #1400, deliverables 1-3: a HEAD that references a column-stats
    /// object whose header declares an uncompressed body over the 256 MiB decode
    /// ceiling makes every load degrade to `Ok(None)`, logs the refusal exactly
    /// ONCE across three loads, counts every one of the three, and names the
    /// declared and cap bytes in the single WARN.
    ///
    /// Prove-the-test: the WARN and the count both flow from
    /// `load_column_stats`'s `FetchOutcome::DecodeRefused(err)` arm calling
    /// `self.note_column_stats_decode_failure(tenant, signal, &resolved.key, &err)`,
    /// which routes a non-gate error to `note_column_stats_decode_refusal`.
    /// Flip that arm to `FetchOutcome::DecodeRefused(_) => return Ok(None)`
    /// (the pre-fix silent degrade) and `count_containing` reads 0 against the
    /// expected 1 while `column_stats_decode_refusals()` reads 0 against the
    /// expected 3.
    #[tokio::test]
    async fn column_stats_decode_refusal_warns_once_and_counts_each() {
        let store = Arc::new(MemoryStore::new());
        let part_hash = *blake3::hash(b"part-0").as_bytes();
        let declared: u64 = 2_000_102_795;
        let stats_key = oversized_stats_key("one");
        install_oversized_stats(
            &store,
            tenant(),
            Signal::Logs,
            part_hash,
            &stats_key,
            declared,
        )
        .await;

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");

        let (capture, _default) = WarnCapture::install();

        let (range, now_ns) = full_window();
        for _ in 0..3 {
            let got = catalog
                .load_column_stats(
                    &tenant(),
                    Signal::Logs,
                    range,
                    now_ns,
                    &ColumnStatsRequest::summary_only(),
                    &QueryAccounting::new(),
                )
                .await
                .expect("load ok");
            assert!(got.is_none(), "a refused decode degrades to Ok(None)");
        }

        assert_eq!(
            catalog.column_stats_decode_refusals(),
            3,
            "counted on every refusal, not once per key"
        );
        assert_eq!(
            capture.count_containing(DECODE_REFUSAL_WARN),
            1,
            "logged exactly once across three loads"
        );

        let cap = crate::snapshot_format::DEFAULT_MAX_COLUMN_STATS_BYTES;
        let warn = capture
            .lines()
            .into_iter()
            .find(|line| line.contains(DECODE_REFUSAL_WARN))
            .expect("the one decode-refusal WARN");
        assert!(
            warn.contains(&declared.to_string()),
            "WARN names the declared uncompressed bytes {declared}: {warn}"
        );
        assert!(
            warn.contains(&cap.to_string()),
            "WARN names the cap uncompressed bytes {cap}: {warn}"
        );
    }

    /// Issue #1400, deliverable 2: after the idle-tenant sweep clears the
    /// warn-once mark, the tenant's next refusal warns again. The tenant is new
    /// state on its return and its operator must be able to see the condition
    /// again.
    #[tokio::test]
    async fn column_stats_decode_refusal_warns_again_after_idle_eviction() {
        let store = Arc::new(MemoryStore::new());
        let part_hash = *blake3::hash(b"part-0").as_bytes();
        let stats_key = oversized_stats_key("one");
        install_oversized_stats(
            &store,
            tenant(),
            Signal::Logs,
            part_hash,
            &stats_key,
            2_000_102_795,
        )
        .await;

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");

        let (capture, _default) = WarnCapture::install();

        let (range, now_ns) = full_window();
        let first = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok");
        assert!(first.is_none());
        assert_eq!(capture.count_containing(DECODE_REFUSAL_WARN), 1);

        // This tenant reached `load_column_stats` directly and never resolved,
        // so it has NO activity record: the sweep must still clear its mark,
        // because a never-stamped tenant is not "active". `evicted` is 0 (no
        // idle tenant was removed); the mark is swept on the activity check.
        // A resolved tenant's mark, by contrast, must survive: stamp an
        // unrelated tenant as active first and check its mark is kept.
        // A DIFFERENT tenant from the fixture's `tenant()` ([0xAB; 16]); the
        // sweep is keyed by tenant, so an equal hash would stamp the tenant
        // under test and void the never-resolved case.
        let other = TenantHash([0x5Cu8; 16]);
        assert_ne!(
            other,
            tenant(),
            "the active control tenant must be distinct"
        );
        catalog.tenant_activity.lock().insert(other, 1_000);
        catalog.warned_decode_failures.lock().insert((
            other,
            Signal::Logs,
            "other-key".to_string(),
        ));
        let evicted = catalog.evict_idle_tenants(1_000, 0);
        assert_eq!(
            evicted, 0,
            "nothing was idle; the never-resolved tenant was never stamped"
        );
        {
            let marks = catalog.warned_decode_failures.lock();
            assert!(
                !marks.iter().any(|(t, _, _)| *t == tenant()),
                "the never-resolved tenant's mark is swept"
            );
            assert!(
                marks.contains(&(other, Signal::Logs, "other-key".to_string())),
                "an active tenant's mark survives the sweep"
            );
        }

        let second = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok");
        assert!(second.is_none());
        assert_eq!(
            capture.count_containing(DECODE_REFUSAL_WARN),
            2,
            "the returned tenant warns again after the sweep"
        );
        assert_eq!(catalog.column_stats_decode_refusals(), 2);
    }

    /// Issue #1400, deliverable 2: a re-fold that publishes a NEW object key for
    /// the same `(tenant, signal)` warns independently of the old key's mark, so
    /// a fresh bad object is never masked by an earlier one.
    #[tokio::test]
    async fn column_stats_decode_refusal_warns_per_object_key() {
        let store = Arc::new(MemoryStore::new());
        let part_hash = *blake3::hash(b"part-0").as_bytes();
        install_oversized_stats(
            &store,
            tenant(),
            Signal::Logs,
            part_hash,
            &oversized_stats_key("one"),
            2_000_102_795,
        )
        .await;

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");

        let (capture, _default) = WarnCapture::install();

        let (range, now_ns) = full_window();
        let first = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok");
        assert!(first.is_none());
        assert_eq!(capture.count_containing(DECODE_REFUSAL_WARN), 1);

        // A re-fold publishes a HEAD pointing at a DIFFERENT key (a different
        // declared length, so a different content hash too).
        install_oversized_stats(
            &store,
            tenant(),
            Signal::Logs,
            part_hash,
            &oversized_stats_key("two"),
            3_000_000_000,
        )
        .await;

        let second = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok");
        assert!(second.is_none());
        assert_eq!(
            capture.count_containing(DECODE_REFUSAL_WARN),
            2,
            "the new key warns even though the tenant/signal already warned"
        );
        assert_eq!(catalog.column_stats_decode_refusals(), 2);
    }

    /// Issue #1400: the store-read arm stays silent. A `(tenant, signal)` with NO
    /// HEAD object returns `Ok(None)` with zero WARN lines and a flat
    /// decode-refusal counter, proving the change did not turn "no statistics"
    /// into noise.
    #[tokio::test]
    async fn absent_head_stays_silent_and_uncounted() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");

        let (capture, _default) = WarnCapture::install();

        let (range, now_ns) = full_window();
        let got = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok");
        assert!(got.is_none(), "no HEAD means no statistics");
        assert_eq!(
            capture.count_containing(DECODE_REFUSAL_WARN),
            0,
            "an absent store object is not a decode refusal"
        );
        assert_eq!(catalog.column_stats_decode_refusals(), 0);
    }

    /// Issue #888, deliverable 2: two consecutive loads against an UNCHANGED
    /// folded HEAD resolve the stats object exactly once. The first load pays
    /// both GETs (HEAD + `.cstat`); the second re-reads HEAD (one GET, to
    /// detect a fold) and serves the cached object, skipping the second GET.
    /// Both return the same statistics.
    ///
    /// Pre-cache demonstration: without the cache the second load also fetches
    /// the stats object, so its accounted GET count is 2, not 1.
    #[tokio::test]
    async fn load_column_stats_reuses_cache_on_unchanged_head() {
        let store = Arc::new(MemoryStore::new());
        let part_hash = *blake3::hash(b"part-0").as_bytes();
        install_logs_stats(&store, part_hash, 42).await;

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");

        let (range, now_ns) = full_window();
        let acc1 = QueryAccounting::new();
        let first = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc1,
            )
            .await
            .expect("load ok")
            .expect("stats present");
        assert_eq!(
            acc1.snapshot().s3_requests(AccountedOp::Get),
            2,
            "first load pays the HEAD GET and the column-stats GET"
        );

        let acc2 = QueryAccounting::new();
        let second = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc2,
            )
            .await
            .expect("load ok")
            .expect("stats present");
        assert_eq!(
            acc2.snapshot().s3_requests(AccountedOp::Get),
            1,
            "unchanged HEAD: only the HEAD GET, the stats object is served from cache"
        );

        assert_eq!(loaded_value(&first), 42);
        assert_eq!(
            loaded_value(&second),
            42,
            "the cached object is the same one"
        );
    }

    /// Issue #888, deliverable 2: a fold that changes the folded HEAD must
    /// re-resolve, never serve the superseded object. Because the stats object
    /// is keyed by its own content hash (not the pinned snapshot), a rewritten
    /// object gets a new `blake3`, misses the cache, and is re-fetched. The
    /// reload pays both GETs again and returns the NEW statistics.
    ///
    /// A cache keyed by anything a fold does not change (the pinned snapshot,
    /// say) would return the stale `42` here.
    #[tokio::test]
    async fn load_column_stats_rereleases_after_head_change() {
        let store = Arc::new(MemoryStore::new());
        let part_hash = *blake3::hash(b"part-0").as_bytes();
        install_logs_stats(&store, part_hash, 42).await;

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");

        let (range, now_ns) = full_window();
        let acc1 = QueryAccounting::new();
        let first = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc1,
            )
            .await
            .expect("load ok")
            .expect("stats present");
        assert_eq!(loaded_value(&first), 42);

        // A new fold: same part set, but the stats object's content changes, so
        // HEAD now references a different `blake3`.
        install_logs_stats(&store, part_hash, 99).await;

        let acc2 = QueryAccounting::new();
        let second = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc2,
            )
            .await
            .expect("load ok")
            .expect("stats present");
        assert_eq!(
            acc2.snapshot().s3_requests(AccountedOp::Get),
            2,
            "a changed HEAD re-resolves: HEAD GET plus a fresh column-stats GET"
        );
        assert_eq!(
            loaded_value(&second),
            99,
            "the reload returns the new object, never the cached stale one"
        );
    }

    fn tenant_n(n: u8) -> TenantHash {
        TenantHash([n; 16])
    }

    /// The records of one part entry for driving [`ColumnStatsCache`]
    /// directly: `segments` content-hash keyed records, each with one I64
    /// column carrying a two-entry dictionary. The content is fixed per count,
    /// so equal counts give entries of identical [`PartColumnStats::heap_bytes`].
    fn make_part_records(
        segments: u8,
    ) -> HashMap<[u8; 32], ravel_proto::catalog::v1::ColumnStatsSegment> {
        (0..segments)
            .map(|i| {
                let segment = ravel_proto::catalog::v1::ColumnStatsSegment {
                    ingest_hour_bucket: 1,
                    shard: 0,
                    writer_id: vec![i; 32],
                    writer_epoch: 1,
                    writer_seq: 1,
                    columns: vec![ravel_proto::catalog::v1::ColumnStat {
                        name: "status".into(),
                        non_null_count: 3,
                        dictionary_present: true,
                        dictionary: vec![
                            ravel_proto::catalog::v1::DictEntry {
                                value: Some(i64_value(200)),
                                count: 2,
                            },
                            ravel_proto::catalog::v1::DictEntry {
                                value: Some(i64_value(500)),
                                count: 1,
                            },
                        ],
                        ..Default::default()
                    }],
                };
                ([i; 32], segment)
            })
            .collect()
    }

    fn i64_value(v: i64) -> ravel_proto::catalog::v1::ColumnValue {
        ravel_proto::catalog::v1::ColumnValue {
            kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(v)),
        }
    }

    /// A summary-only part entry over [`make_part_records`]`(1)`.
    fn make_entry() -> Arc<PartColumnStats> {
        Arc::new(PartColumnStats::from_decoded(
            column_stats_resolve::DecodedStats {
                by_content_hash: make_part_records(1),
                ..Default::default()
            },
            &ColumnStatsRequest::summary_only(),
            None,
        ))
    }

    /// Issue #3244, exact byte accounting: an entry's weight is the exact sum
    /// of its records' encoded protobuf length as held (dictionaries outside
    /// the request stripped), and the cache's held bytes is that sum over its
    /// live entries, not `> 0` and not an entry count.
    ///
    /// Flip to watch it fail: compute `heap_bytes` before `strip_dictionaries`
    /// runs in `PartColumnStats::new` and the summary entry's weight reads the
    /// full records' length, not the stripped one.
    #[test]
    fn column_stats_cache_accounts_exact_held_bytes() {
        let records = make_part_records(3);
        let summary = PartColumnStats::from_decoded(
            column_stats_resolve::DecodedStats {
                by_content_hash: records.clone(),
                ..Default::default()
            },
            &ColumnStatsRequest::summary_only(),
            None,
        );
        let with_status = PartColumnStats::from_decoded(
            column_stats_resolve::DecodedStats {
                by_content_hash: records.clone(),
                ..Default::default()
            },
            &ColumnStatsRequest::summary_only().with_dictionary("status"),
            None,
        );
        // Independently summed, not via heap_bytes: the payload the budget bounds.
        let full: u64 = records
            .values()
            .map(|segment| segment.encoded_len() as u64)
            .sum();
        let stripped: u64 = records
            .values()
            .map(|segment| {
                let mut segment = segment.clone();
                for column in &mut segment.columns {
                    column.dictionary.clear();
                }
                segment.encoded_len() as u64
            })
            .sum();
        assert!(
            stripped < full,
            "the fixture's dictionaries weigh something"
        );
        assert_eq!(
            summary.heap_bytes(),
            stripped,
            "a summary entry weighs its records with every dictionary cleared"
        );
        assert_eq!(
            with_status.heap_bytes(),
            full,
            "an entry holding the status dictionary weighs the full records"
        );

        let cache = ColumnStatsCache::new(1 << 20);
        cache.insert(
            (tenant_n(1), Signal::Logs, [1u8; 32]),
            [1u8; 32],
            Arc::new(summary),
        );
        cache.insert(
            (tenant_n(1), Signal::Logs, [2u8; 32]),
            [2u8; 32],
            Arc::new(with_status),
        );
        let expected = stripped + full;
        assert_eq!(
            cache.held_bytes(),
            expected,
            "held bytes is the exact payload, not an entry count"
        );
    }

    /// Issue #905, the budget evicts at the boundary: a budget of exactly two
    /// entries holds two with no eviction, and the third insert evicts exactly
    /// the least-recently-used one, leaving the exact surviving set.
    ///
    /// Flip to watch it fail: change the eviction guard from `held_bytes + bytes
    /// > self.max_bytes` to `>=` and the two-entry boundary evicts one early, so
    /// `evictions()` reads `1` after the second insert.
    #[test]
    fn column_stats_cache_evicts_lru_at_byte_boundary() {
        let entry = make_entry();
        let b = entry.heap_bytes();
        let cache = ColumnStatsCache::new(2 * b);

        let ka = (tenant_n(1), Signal::Logs, [0xA1; 32]);
        let kb = (tenant_n(2), Signal::Logs, [0xA1; 32]);
        let kc = (tenant_n(3), Signal::Logs, [0xA1; 32]);

        cache.insert(ka, [1u8; 32], Arc::clone(&entry));
        cache.insert(kb, [1u8; 32], Arc::clone(&entry));
        assert_eq!(cache.held_bytes(), 2 * b, "two entries fit exactly");
        assert_eq!(cache.evictions(), 0, "no eviction at the boundary");

        // One over the boundary: evicts the least-recently-used entry (ka).
        cache.insert(kc, [1u8; 32], Arc::clone(&entry));
        assert_eq!(cache.evictions(), 1, "exactly one eviction");
        assert_eq!(
            cache.held_bytes(),
            2 * b,
            "still exactly two entries' bytes"
        );

        assert!(
            cache.get(ka, &[1u8; 32]).is_none(),
            "the least-recently-used entry was evicted"
        );
        assert!(cache.get(kb, &[1u8; 32]).is_some(), "kb survives");
        assert!(
            cache.get(kc, &[1u8; 32]).is_some(),
            "the just-inserted kc survives"
        );
    }

    /// Issue #905, an eviction increments the observability counter by exactly
    /// one. A single insert past a one-entry budget evicts one entry and bumps
    /// `evictions` by exactly one; an object larger than the whole budget is
    /// refused (not evicted) and bumps `refusals` instead.
    ///
    /// Flip to watch it fail: drop the `self.evictions.fetch_add(1, ...)` in
    /// `insert` and the eviction assertion reads `0`.
    #[test]
    fn column_stats_cache_eviction_counter_increments_by_one() {
        let entry = make_entry();
        let b = entry.heap_bytes();

        let cache = ColumnStatsCache::new(b);
        cache.insert(
            (tenant_n(1), Signal::Logs, [0xA1; 32]),
            [1u8; 32],
            Arc::clone(&entry),
        );
        cache.insert(
            (tenant_n(2), Signal::Logs, [0xA1; 32]),
            [1u8; 32],
            Arc::clone(&entry),
        );
        assert_eq!(cache.evictions(), 1, "one eviction, counted once");
        assert_eq!(cache.refusals(), 0, "an eviction is not a refusal");

        // An object larger than the whole budget: refused, not evicted.
        let refuse_cache = ColumnStatsCache::new(b - 1);
        refuse_cache.insert(
            (tenant_n(1), Signal::Logs, [0xA1; 32]),
            [1u8; 32],
            Arc::clone(&entry),
        );
        assert_eq!(refuse_cache.refusals(), 1, "oversized object refused once");
        assert_eq!(
            refuse_cache.evictions(),
            0,
            "nothing to evict for a refusal"
        );
        assert_eq!(
            refuse_cache.held_bytes(),
            0,
            "the oversized object is not cached"
        );
    }

    /// Issue #905, deliverable 4: a query whose statistics were evicted returns
    /// the SAME rows as one that never had them. An evicted entry is a cache
    /// miss that re-fetches the object; no partial or stale statistic reaches
    /// the caller.
    ///
    /// Flip to watch it fail: make `ColumnStatsCache::get` ignore the
    /// `part_blake3`/`stats_blake3` binding and return a still-resident stale
    /// entry, and the `segments` equality against the never-cached load breaks.
    #[tokio::test]
    async fn evicted_column_stats_reload_returns_same_rows() {
        let store = Arc::new(MemoryStore::new());
        let part_a = *blake3::hash(b"part-a").as_bytes();
        let part_b = *blake3::hash(b"part-b").as_bytes();
        let ta = tenant_n(1);
        let tb = tenant_n(2);
        install_stats(&store, ta, Signal::Logs, part_a, 42).await;
        install_stats(&store, tb, Signal::Logs, part_b, 7).await;

        // Control: the cache disabled, so tenant A "never had" cached stats.
        let disabled = Catalog::new(
            store.clone(),
            CatalogConfig {
                shard_count: 8,
                column_stats_cache_max_bytes: 0,
                ..Default::default()
            },
        )
        .expect("catalog");
        let (range, now_ns) = full_window();
        let fresh_a = disabled
            .load_column_stats(
                &ta,
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok")
            .expect("stats present");
        let entry_bytes = fresh_a.heap_bytes();
        assert_eq!(
            disabled.column_stats_cache_evictions(),
            0,
            "a disabled cache never evicts"
        );

        // A budget that holds exactly one entry: loading tenant B evicts A's.
        let catalog = Catalog::new(
            store.clone(),
            CatalogConfig {
                shard_count: 8,
                column_stats_cache_max_bytes: entry_bytes,
                ..Default::default()
            },
        )
        .expect("catalog");

        catalog
            .load_column_stats(
                &ta,
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok")
            .expect("stats present");
        assert_eq!(
            catalog.column_stats_cache_held_bytes(),
            entry_bytes,
            "tenant A's stats are cached"
        );

        catalog
            .load_column_stats(
                &tb,
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok")
            .expect("stats present");
        assert_eq!(
            catalog.column_stats_cache_evictions(),
            1,
            "loading tenant B evicted tenant A's entry"
        );

        // Reload A: its entry was evicted, so this re-fetches (two GETs).
        let acc_reload = QueryAccounting::new();
        let reloaded_a = catalog
            .load_column_stats(
                &ta,
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc_reload,
            )
            .await
            .expect("load ok")
            .expect("stats present");
        assert_eq!(
            acc_reload.snapshot().s3_requests(AccountedOp::Get),
            2,
            "the evicted entry re-fetches: HEAD GET plus a fresh column-stats GET"
        );

        assert_eq!(
            reloaded_a.by_content_hash(),
            fresh_a.by_content_hash(),
            "the evicted-then-reloaded stats equal the never-cached stats, row for row"
        );
        assert_eq!(
            reloaded_a.parts().len(),
            fresh_a.parts().len(),
            "the covered part set is unchanged by eviction"
        );
        assert_eq!(loaded_value(&reloaded_a), 42, "and carry tenant A's value");
    }

    /// A compaction record stamped a future `format_version` is refused by the
    /// resolve read path (`load_and_validate_compaction`, docs/catalog-and-mvcc.md
    /// step 2), not read as version 1. The record is otherwise fully
    /// self-consistent: its identity fields reconstruct its own key, so the
    /// only thing that can reject it is the ADR-0066 decision 2 version gate.
    /// Removing that gate (making `check_format_version` always `Ok`) makes
    /// this test fail: the record then decodes and validates as version 1 and
    /// the call returns `Ok`.
    #[tokio::test]
    async fn resolve_refuses_a_future_version_compaction_record() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let accounting = QueryAccounting::new();
        let tenant = tenant();
        let signal = Signal::Metrics;

        let future = ravel_commit::record::COMPACTION_COUNT_INDEX_FORMAT_VERSION + 1;
        let record = ravel_proto::commit::v1::CompactionRecord {
            format_version: future,
            tenant_hash: tenant.0.to_vec(),
            signal: signal::to_proto(signal).into(),
            shard: 0,
            ingest_hour_bucket: 1,
            input_set_hash: vec![0x11; 32],
            ..Default::default()
        };
        let key = ravel_commit::keys::compaction_record_key_for(&record).expect("key");
        store
            .put(
                &key,
                ravel_commit::record::encode_compaction(&record),
                PutOptions::default(),
            )
            .await
            .expect("seed put");

        let err = catalog
            .load_and_validate_compaction(&tenant, signal, 0, &key, &accounting)
            .await
            .expect_err("a future-version compaction record must be refused, not read as v1");
        assert!(
            err.to_string().contains("compaction record"),
            "the error names the record kind: {err}"
        );
        match err {
            CatalogError::CompactionRecordDecode { source, .. } => match source {
                ravel_commit::record::RecordError::UnsupportedRecordFormatVersion {
                    actual,
                    ..
                } => assert_eq!(actual, future, "the error carries the version seen"),
                other => panic!("expected UnsupportedRecordFormatVersion, got {other:?}"),
            },
            other => panic!("expected CompactionRecordDecode, got {other:?}"),
        }
    }

    /// Publish `per_bucket` commit records into each of `shards` shards in
    /// each of `hours` consecutive ingest hours starting at `base_hour`, seed
    /// a provisioning record for `shards`, and return the `(range, now_ns)`
    /// that covers every record.
    async fn publish_record_grid(
        store: &MemoryStore,
        shards: u32,
        hours: u32,
        per_bucket: u64,
        base_hour: u32,
    ) -> (TimeRange, i64) {
        for hour in base_hour..base_hour + hours {
            let event = i64::from(hour) * NS_PER_HOUR + 60_000_000_000;
            for shard in 0..shards {
                for seq in 1..=per_bucket {
                    publish_segment(store, shard, seq, hour, event, event - 1_000, event).await;
                }
            }
        }
        seed_provisioning_record(store, shards).await;
        let now_ns = i64::from(base_hour + hours - 1) * NS_PER_HOUR + 30 * 60_000_000_000;
        let range = TimeRange {
            start_ns: i64::from(base_hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };
        (range, now_ns)
    }

    fn is_commit_record_key(key: &str) -> bool {
        let file = key.rsplit('/').next().unwrap_or(key);
        file.ends_with(".cmt") && !file.starts_with("l1.") && !file.starts_with("rw.")
    }

    /// Issue #2752: a resolve reads each commit record at most once, whatever
    /// the record-cache cap. 300 unfolded records over 2 shards x 2 hours, with
    /// the per-tenant cap below the record count. A cold resolve issues
    /// exactly one GET per record plus three fixed GETs: the provisioning
    /// enforcement read, the scan-generation read (both of the `prov` key),
    /// and the HEAD probe. A warm resolve issues no GET for a record still in
    /// the cache and exactly one for each record the cap evicted, plus the
    /// scan-generation read (HEAD's absence and the enforcement result are
    /// cached).
    ///
    /// FLIP (raised entry cap): in `fetch_commit_record` and in
    /// `l0_segment_ref`'s `store_derivation` call (both evict), pass
    /// `MAX_CACHE_CAPACITY_PER_TENANT` instead of the configured entry cap.
    /// The byte budget stays at `cap x 900`, and each of the fixture's entries
    /// is charged 896 bytes (864 for the record, 32 for its derivation slot),
    /// so the budget alone holds `floor(cap x 900 / 896)` entries: exactly
    /// `cap` at caps 8 and 13 (8.04, 13.06), which therefore pass, and every
    /// record at cap 299 (299 x 900 = 269,100 >= 300 x 896 = 268,800), where
    /// the warm resolve fetches nothing and the `warm record GETs` assertion
    /// fails. Catching this needs `cap x 4 >= 896`, a cap of at least 224,
    /// which is why the fixture holds 300 records. Passing
    /// `MAX_RECORD_CACHE_BYTES_PER_TENANT` as the byte budget at both sites
    /// as well fails the same assertion at cap 0.
    /// FLIP (re-read warm): make `cached_commit_records` return before it
    /// attaches any cache hit; the warm resolve fetches all 300 and the same
    /// assertion fails at cap 8.
    /// Against the pre-#2752 tree the cold assertion fails (2N + 3).
    #[tokio::test]
    async fn resolve_issues_one_get_per_commit_record_above_the_cache_cap() {
        const SHARDS: u32 = 2;
        const HOURS: u32 = 2;
        const PER_BUCKET: u64 = 75;
        let records = (SHARDS * HOURS) as usize * PER_BUCKET as usize;
        assert_eq!(records, 300);

        for cap in [0usize, 8, 13, 299] {
            let store = Arc::new(KeyLoggingStore::new(MemoryStore::new()));
            let (range, now_ns) =
                publish_record_grid(&store.inner, SHARDS, HOURS, PER_BUCKET, 500_000).await;
            let catalog = Catalog::new(
                store.clone(),
                CatalogConfig {
                    cache_capacity_per_tenant: cap,
                    ..config(SHARDS)
                },
            )
            .expect("catalog")
            .with_monotonic_clock(Arc::new(FrozenMono))
            .with_provisioning_enforcement();
            let prov_key = crate::provisioning::provisioning_key(&tenant(), Signal::Metrics);
            let head_key = crate::fold::head_object_key(&tenant(), Signal::Metrics);

            let resolve = |acc: QueryAccounting| {
                let catalog = &catalog;
                async move {
                    let snapshot = catalog
                        .resolve_with_accounting(
                            &tenant(),
                            Signal::Metrics,
                            range,
                            &[],
                            now_ns,
                            &acc,
                        )
                        .await
                        .expect("resolve");
                    assert_eq!(snapshot.segments.len(), records, "cap {cap}");
                    acc.snapshot().s3_requests[AccountedOp::Get.index()]
                }
            };
            // Split the GETs logged since `from` into per-record counts and
            // the sorted non-record keys.
            let split = |from: usize| {
                let keys = store.get_keys();
                let mut per_record: HashMap<String, usize> = HashMap::new();
                let mut other = Vec::new();
                for key in &keys[from..] {
                    if is_commit_record_key(key) {
                        *per_record.entry(key.clone()).or_default() += 1;
                    } else {
                        other.push(key.clone());
                    }
                }
                other.sort();
                (per_record, other, keys.len())
            };

            let cold_gets = resolve(QueryAccounting::new()).await;
            let (cold_records, cold_other, cold_end) = split(0);
            assert_eq!(cold_gets, records as u64 + 3, "cap {cap}: cold GETs");
            assert_eq!(cold_records.len(), records, "cap {cap}: every record read");
            assert!(
                cold_records.values().all(|&n| n == 1),
                "cap {cap}: no record read twice cold: {cold_records:?}"
            );
            let mut fixed = vec![head_key.clone(), prov_key.clone(), prov_key.clone()];
            fixed.sort();
            assert_eq!(cold_other, fixed, "cap {cap}: the three fixed GETs");

            let warm_gets = resolve(QueryAccounting::new()).await;
            let (warm_records, warm_other, _) = split(cold_end);
            let evicted = records - cap.min(records);
            assert_eq!(
                warm_records.values().sum::<usize>(),
                evicted,
                "cap {cap}: warm record GETs are exactly the evicted records"
            );
            assert!(
                warm_records.values().all(|&n| n == 1),
                "cap {cap}: no record read twice warm: {warm_records:?}"
            );
            assert_eq!(warm_other, vec![prov_key], "cap {cap}: warm fixed GET");
            assert_eq!(warm_gets, evicted as u64 + 1, "cap {cap}: warm GETs");
            assert_eq!(
                catalog.cache.charged_bytes(&tenant()),
                896 * catalog.cache.entry_count(&tenant()) as u64,
                "cap {cap}: every entry is charged the 896 bytes the FLIP arithmetic rests on"
            );
        }
    }

    /// Issue #3513: a catalog that resolves N commit records reports N entries
    /// and the cache's charged bytes on the commit-record totals `/metrics`
    /// exports. Each of the fixture's entries is charged 896 bytes (864 for the
    /// record, 32 for its derivation slot), so a total computed as entries
    /// times the 900-byte planning rate reads 9,000 and fails.
    #[tokio::test]
    async fn commit_record_cache_totals_report_resolved_records_at_their_charge() {
        const RECORDS: u64 = 10;
        let store = Arc::new(MemoryStore::new());
        let (range, now_ns) = publish_record_grid(&store, 1, 1, RECORDS, 500_000).await;
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        assert_eq!(
            catalog.commit_record_cache_totals(),
            RecordCacheTotals::default()
        );

        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), RECORDS as usize);

        let totals = catalog.commit_record_cache_totals();
        assert_eq!(totals.entries, RECORDS);
        assert_eq!(totals.charged_bytes, catalog.cache.charged_bytes(&tenant()));
        assert_eq!(totals.charged_bytes, 896 * RECORDS);
        assert_eq!(
            catalog.compaction_record_cache_totals(),
            RecordCacheTotals::default(),
            "no compaction record was resolved"
        );
        assert_eq!(
            catalog.memory_budget().reserved(),
            896 * RECORDS,
            "the default unlimited budget's ledger holds the charged bytes"
        );
    }

    /// ADR-3513, record-cache charge amendment: the record caches charge the
    /// budget installed by `with_memory_budget` for exactly what they hold,
    /// whether it is installed before or after the other builder calls.
    ///
    /// RED: drop the `self.cache.set_memory_budget(...)` line from
    /// `with_memory_budget` and `reserved()` reads 0.
    #[tokio::test]
    async fn resolved_records_are_charged_to_the_installed_memory_budget() {
        const RECORDS: u64 = 10;
        let store = Arc::new(MemoryStore::new());
        let (range, now_ns) = publish_record_grid(&store, 1, 1, RECORDS, 500_000).await;
        for budget_first in [true, false] {
            let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 30));
            let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
            let catalog = if budget_first {
                catalog
                    .with_memory_budget(Arc::clone(&budget))
                    .with_monotonic_clock(Arc::new(FrozenMono))
                    .with_decoded_cache_max_bytes(1 << 20)
            } else {
                catalog
                    .with_monotonic_clock(Arc::new(FrozenMono))
                    .with_decoded_cache_max_bytes(1 << 20)
                    .with_memory_budget(Arc::clone(&budget))
            };
            let snapshot = catalog
                .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
                .await
                .expect("resolve");
            assert_eq!(snapshot.segments.len(), RECORDS as usize);
            assert_eq!(
                catalog.commit_record_cache_totals().charged_bytes,
                896 * RECORDS,
                "budget first: {budget_first}"
            );
            assert_eq!(
                budget.reserved(),
                896 * RECORDS,
                "budget first: {budget_first}"
            );
        }
    }

    /// ADR-3513, record-cache charge amendment: on a memory budget with no
    /// room left, the resolve still returns the record's segment, the cache
    /// does not hold it, `reserved()` does not move, and the declined counter
    /// reads 1. The budget's own refusal counters do not move either.
    ///
    /// RED: ignore the refused reservation and admit anyway, and the cache
    /// holds one entry; or fail the resolve on it, and `expect` panics.
    #[tokio::test]
    async fn a_full_memory_budget_declines_the_record_and_the_resolve_succeeds() {
        let store = Arc::new(MemoryStore::new());
        let (range, now_ns) = publish_record_grid(&store, 1, 1, 1, 500_000).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1_000));
        let _holder = budget.reserve(1_000).expect("fills the budget");
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(Arc::clone(&budget));
        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("a declined admission fails nothing");
        assert_eq!(snapshot.segments.len(), 1);
        assert_eq!(catalog.cache.entry_count(&tenant()), 0);
        assert_eq!(budget.reserved(), 1_000);
        assert_eq!(catalog.commit_record_cache_declined(), 1);
        assert_eq!(catalog.compaction_record_cache_declined(), 0);
        assert_eq!(budget.accounted_refusals(), 0);
    }

    /// Issue #2752: a commit-record GET that fails during the prewarm surfaces
    /// as the typed store error, and the include pass does not read the record
    /// again: every record key is attempted at most once.
    ///
    /// FLIP (silent retry): in `prewarm_commit_records`, fall back to
    /// `load_and_validate` when `fetch_commit_record` fails; the resolve then
    /// succeeds and `expect_err` fails.
    #[tokio::test]
    async fn prewarm_record_get_failure_surfaces_without_an_include_retry() {
        let mem = MemoryStore::new();
        let (range, now_ns) = publish_record_grid(&mem, 1, 1, 10, 500_000).await;
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("record get".into()))
                .with_key_contains(".cmt")
                .with_occurrence(Occurrence::Nth(4)),
        );
        let store = Arc::new(KeyLoggingStore::new(FaultStore::new(mem, plan)));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_monotonic_clock(Arc::new(FrozenMono));

        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect_err("the faulted record GET fails the resolve");
        assert!(
            matches!(err, CatalogError::Store(StoreError::Permanent(ref m)) if m == "record get"),
            "got {err:?}"
        );
        assert_eq!(
            store.inner.fault_count(Op::Get, FaultKind::Permanent),
            1,
            "the fault fired exactly once"
        );
        let mut per_record: HashMap<String, usize> = HashMap::new();
        for key in store.get_keys() {
            if is_commit_record_key(&key) {
                *per_record.entry(key).or_default() += 1;
            }
        }
        assert!(
            per_record.len() >= 4,
            "the fault was reached: {per_record:?}"
        );
        assert!(
            per_record.values().all(|&n| n == 1),
            "no record GET was retried by the include pass: {per_record:?}"
        );
    }

    /// Test-only decorator that records every `get()` key, in call order, so
    /// a test can assert the EXACT set of objects a load fetched -- not just
    /// how many, which `QueryAccounting`'s `AccountedOp::Get` counter alone
    /// cannot distinguish (it counts, it does not name). Every method
    /// delegates to `inner` unchanged; only `get` is observed.
    struct KeyLoggingStore<S> {
        inner: S,
        get_keys: Mutex<Vec<String>>,
    }

    impl<S> KeyLoggingStore<S> {
        fn new(inner: S) -> Self {
            KeyLoggingStore {
                inner,
                get_keys: Mutex::new(Vec::new()),
            }
        }

        /// Every key `get()` was called with, in call order.
        fn get_keys(&self) -> Vec<String> {
            self.get_keys.lock().clone()
        }
    }

    #[async_trait::async_trait]
    impl<S: ObjectStoreBackend> ObjectStoreBackend for KeyLoggingStore<S> {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            self.get_keys.lock().push(key.to_string());
            self.inner.get(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }
    }

    /// Test-only decorator whose `get` simulates the HTTP requests behind the
    /// call: it adds `requests(range)` to the request tallies in scope, as an
    /// adapter's connector does for a split or retried read, then reads from
    /// `inner`. Every other method delegates unchanged.
    struct TallyingGetStore<S> {
        inner: S,
        requests: fn(&GetRange) -> u64,
        gets: AtomicU64,
    }

    impl<S> TallyingGetStore<S> {
        fn new(inner: S, requests: fn(&GetRange) -> u64) -> Self {
            TallyingGetStore {
                inner,
                requests,
                gets: AtomicU64::new(0),
            }
        }

        /// `get` calls served so far.
        fn gets(&self) -> u64 {
            self.gets.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl<S: ObjectStoreBackend> ObjectStoreBackend for TallyingGetStore<S> {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            for _ in 0..(self.requests)(&range) {
                ravel_object_store::tally_request();
                tokio::task::yield_now().await;
            }
            self.inner.get(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }
    }

    /// The resolve funnel charges the HTTP requests a GET issued beyond its
    /// first (ADR-5171 decision 2): a GET whose call tallies k adds k - 1 to
    /// the handle that takes the logical request, on success and on error,
    /// and leaves the logical request and byte figures as they were.
    ///
    /// FLIP: await `self.store().get(key, range)` in `Catalog::guarded_get`
    /// without `tallied_get` and the first extra-requests assertion reads 0.
    #[tokio::test]
    async fn the_resolve_funnel_charges_a_gets_requests_beyond_its_first() {
        let memory = MemoryStore::new();
        let key = "t/aaaaaaaaaaaaaaaa/m/c/0000/2026091612/000000000001";
        memory
            .put(
                key,
                Bytes::from_static(b"0123456789"),
                PutOptions::default(),
            )
            .await
            .expect("put");
        // A whole-object read is 4 requests, a ranged one 3.
        let store = Arc::new(TallyingGetStore::new(memory, |range| match range {
            GetRange::Full => 4,
            _ => 3,
        }));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

        let accounting = QueryAccounting::new();
        let got = catalog
            .guarded_get(key, GetRange::Full, &accounting)
            .await
            .expect("the GET succeeds");
        assert_eq!(&got.data[..], b"0123456789");
        let snap = accounting.snapshot();
        assert_eq!(snap.s3_get_extra_requests(), 3, "a call of 4");
        assert_eq!(snap.s3_requests(AccountedOp::Get), 1);
        assert_eq!(snap.s3_bytes(AccountedOp::Get), 10);

        catalog
            .guarded_get(key, GetRange::Range(2, 6), &accounting)
            .await
            .expect("the ranged GET succeeds");
        let snap = accounting.snapshot();
        assert_eq!(snap.s3_get_extra_requests(), 3 + 2, "and a call of 3");
        assert_eq!(snap.s3_requests(AccountedOp::Get), 2);
        assert_eq!(snap.s3_bytes(AccountedOp::Get), 14);

        // A failed GET: the call tallied 3 before the store answered NotFound.
        let err = catalog
            .guarded_get(
                "t/aaaaaaaaaaaaaaaa/m/c/absent",
                GetRange::Range(0, 1),
                &accounting,
            )
            .await
            .expect_err("the key is absent");
        assert!(matches!(err, StoreError::NotFound), "{err:?}");
        let snap = accounting.snapshot();
        assert_eq!(
            snap.s3_get_extra_requests(),
            3 + 2 + 2,
            "and the failed call of 3"
        );
        assert_eq!(snap.s3_requests(AccountedOp::Get), 3);
        assert_eq!(
            snap.s3_bytes(AccountedOp::Get),
            14,
            "a failed GET moves no bytes"
        );
        assert_eq!(store.gets(), 3);
        assert_eq!(snap.total_s3_requests(), 3);
    }

    /// A read funnel that charges a query's accounting itself.
    #[derive(Debug, Clone, Copy)]
    enum FunnelSite {
        GuardedGet,
        GuardedListAll,
        LatestIngestHourForShard,
        ListShardHours,
        ListShardByPrefix,
    }

    impl FunnelSite {
        const ALL: [FunnelSite; 5] = [
            FunnelSite::GuardedGet,
            FunnelSite::GuardedListAll,
            FunnelSite::LatestIngestHourForShard,
            FunnelSite::ListShardHours,
            FunnelSite::ListShardByPrefix,
        ];

        fn store_op(self) -> Op {
            match self {
                FunnelSite::GuardedGet => Op::Get,
                _ => Op::List,
            }
        }

        /// Issue this funnel's call; `Err` carries the failure's text.
        async fn call(self, catalog: &Catalog, accounting: &QueryAccounting) -> Result<(), String> {
            const HOUR: u32 = 500_000;
            let (tenant, signal) = (tenant(), Signal::Metrics);
            let prefix = keys::commit_shard_prefix(&tenant, signal, 0).expect("prefix");
            match self {
                FunnelSite::GuardedGet => catalog
                    .guarded_get(&format!("{prefix}object"), GetRange::Full, accounting)
                    .await
                    .map(drop)
                    .map_err(|err| err.to_string()),
                FunnelSite::GuardedListAll => catalog
                    .guarded_list_all(&tenant, &prefix, accounting)
                    .await
                    .map(drop)
                    .map_err(|err| err.to_string()),
                FunnelSite::LatestIngestHourForShard => catalog
                    .latest_ingest_hour_for_shard(&tenant, signal, 0, HOUR, accounting)
                    .await
                    .map(drop)
                    .map_err(|err| err.to_string()),
                FunnelSite::ListShardHours => catalog
                    .list_shard_hours(&tenant, signal, 0, HOUR - 1, HOUR, accounting)
                    .await
                    .map(drop)
                    .map_err(|err| err.to_string()),
                FunnelSite::ListShardByPrefix => catalog
                    .list_shard_by_prefix(
                        &tenant,
                        signal,
                        0,
                        HOUR - 1,
                        HOUR,
                        &format!("t/{}/", tenant.to_hex()),
                        &AtomicU64::new(0),
                        accounting,
                    )
                    .await
                    .map(drop)
                    .map_err(|err| err.to_string()),
            }
        }
    }

    /// GET, LIST and HEAD requests charged, then bytes.
    fn charged(accounting: &QueryAccounting) -> [u64; 4] {
        let snap = accounting.snapshot();
        [
            snap.s3_requests(AccountedOp::Get),
            snap.s3_requests(AccountedOp::List),
            snap.s3_requests(AccountedOp::Head),
            snap.total_s3_bytes(),
        ]
    }

    /// One call at every funnel, in [`FunnelSite::ALL`] order: the GET funnel
    /// charges one GET, each of the four LIST funnels one LIST, none a byte.
    const ONE_CALL_EACH: [[u64; 4]; 5] = [
        [1, 0, 0, 0],
        [0, 1, 0, 0],
        [0, 1, 0, 0],
        [0, 1, 0, 0],
        [0, 1, 0, 0],
    ];

    /// A request dropped while the store holds it was issued, so the query's
    /// accounting counts it, once, at every funnel (issue #3976).
    ///
    /// FLIP: moving a funnel's `record_s3_request` below its store await reads
    /// four zeros for that funnel.
    #[tokio::test]
    async fn a_request_cancelled_after_issue_is_counted_once() {
        let mut counts = Vec::new();
        for site in FunnelSite::ALL {
            let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
            let gate = store.hold(site.store_op(), None, Occurrence::Always);
            let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
            let accounting = QueryAccounting::new();

            tokio::select! {
                biased;
                answer = site.call(&catalog, &accounting) => {
                    panic!("{site:?} answered while its call was held: {answer:?}")
                }
                () = gate.wait_until_held(1) => {}
            }

            counts.push(charged(&accounting));
        }
        assert_eq!(counts, ONE_CALL_EACH);
    }

    /// A request the store fails is counted once, at every funnel.
    #[tokio::test]
    async fn a_failed_request_is_counted_once() {
        let mut counts = Vec::new();
        for site in FunnelSite::ALL {
            let plan = FaultPlan::empty().with_rule(Rule::new(
                site.store_op(),
                ScriptedFault::Permanent("simulated refusal".into()),
            ));
            let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
            let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
            let accounting = QueryAccounting::new();

            let err = site
                .call(&catalog, &accounting)
                .await
                .expect_err("the store refuses the call");

            assert!(err.contains("simulated refusal"), "{site:?}: {err}");
            assert_eq!(
                store.fault_count(site.store_op(), FaultKind::Permanent),
                1,
                "{site:?}"
            );
            counts.push(charged(&accounting));
        }
        assert_eq!(counts, ONE_CALL_EACH);
    }

    /// A content-addressed read served from the byte cache issues no store
    /// call, so it adds no extra request: the cold read charges the GET's
    /// requests beyond its first, and a hot read of the same ref adds nothing.
    #[tokio::test]
    async fn a_byte_cache_hit_adds_no_extra_request() {
        let memory = MemoryStore::new();
        let key = "t/aaaaaaaaaaaaaaaa/m/s/part-0000";
        let body = Bytes::from_static(b"content-addressed part bytes");
        memory
            .put(key, body.clone(), PutOptions::default())
            .await
            .expect("put");
        let store = Arc::new(TallyingGetStore::new(memory, |_| 6));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let tenant = TenantHash([0xAA; 16]);
        let content_hash = *blake3::hash(&body).as_bytes();

        let accounting = QueryAccounting::new();
        for (read, cache_hits) in [("cold", 0), ("hot", 1)] {
            let bytes = catalog
                .fetch_content_addressed(
                    &tenant,
                    key,
                    &content_hash,
                    body.len() as u64,
                    &accounting,
                )
                .await
                .expect("the read succeeds");
            assert_eq!(bytes, body, "{read}");
            let snap = accounting.snapshot();
            assert_eq!(store.gets(), 1, "{read}: one store call in total");
            assert_eq!(snap.s3_requests(AccountedOp::Get), 1, "{read}");
            assert_eq!(
                snap.s3_get_extra_requests(),
                5,
                "{read}: the cold call of 6"
            );
            assert_eq!(snap.cache_hits, cache_hits, "{read}");
        }
    }

    /// Write a **v3** per-part column-stats object covering exactly
    /// `part_hash` with one segment carrying an I64 `status` column at
    /// min == max == `value` (one non-null row), content-hash-keyed at
    /// `content_hash` (v3's 32-byte `writer_id` scheme). Returns the
    /// `SnapshotColumnStatsPartRef` a `SnapshotPartRef.column_stats` (field 7)
    /// entry should carry.
    async fn install_v3_part_stats(
        store: &impl ObjectStoreBackend,
        tenant: TenantHash,
        signal: Signal,
        part_hash: [u8; 32],
        content_hash: [u8; 32],
        value: i64,
        key: &str,
    ) -> ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
        let signal_num = signal::to_proto(signal) as u32;
        let segments = vec![ravel_proto::catalog::v1::ColumnStatsSegment {
            ingest_hour_bucket: 1,
            shard: 0,
            writer_id: content_hash.to_vec(),
            writer_epoch: 1,
            writer_seq: 1,
            columns: vec![ravel_proto::catalog::v1::ColumnStat {
                name: "status".to_string(),
                declared_type: 2,
                non_null_count: 1,
                null_count: 0,
                min: Some(ravel_proto::catalog::v1::ColumnValue {
                    kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(value)),
                }),
                max: Some(ravel_proto::catalog::v1::ColumnValue {
                    kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(value)),
                }),
                dictionary_present: true,
                dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                    value: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(value)),
                    }),
                    count: 1,
                }],
                sum: Some(value),
            }],
        }];
        let stats_bytes = crate::snapshot_format::encode_column_stats_v3(
            tenant.0,
            signal_num,
            part_hash,
            &segments,
            crate::snapshot_format::DEFAULT_MAX_COLUMN_STATS_BYTES,
        )
        .expect("encode v3 column stats");
        let stats_hash = *blake3::hash(&stats_bytes).as_bytes();
        store
            .put(key, Bytes::from(stats_bytes.clone()), PutOptions::default())
            .await
            .expect("put v3 stats");
        ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
            key: key.to_string(),
            blake3: stats_hash.to_vec(),
            size: stats_bytes.len() as u64,
            segment_count: 1,
            part_blake3: vec![part_hash.to_vec()],
        }
    }

    /// Appends a length-delimited field to an already-encoded protobuf
    /// message. Fields 11 and 13 on `SnapshotHead` (ADR-1413 decision 6,
    /// #1600) are `reserved` and have no struct field to set, so this is the
    /// only way to construct a HEAD that still carries one, the way a HEAD
    /// folded before this change would. `SnapshotHead::decode` (a plain
    /// `prost::Message::decode`) skips a field number it does not recognize,
    /// so appending is equivalent to the field having been encoded in its
    /// original position.
    fn append_raw_field(
        mut message_bytes: Vec<u8>,
        field_number: u32,
        field_value: &impl prost::Message,
    ) -> Vec<u8> {
        prost::encoding::encode_key(
            field_number,
            prost::encoding::WireType::LengthDelimited,
            &mut message_bytes,
        );
        let payload = field_value.encode_to_vec();
        prost::encoding::encode_varint(payload.len() as u64, &mut message_bytes);
        message_bytes.extend_from_slice(&payload);
        message_bytes
    }

    /// A well-framed **v3** column-statistics envelope (single `part_blake3`,
    /// matching [`crate::snapshot_format::encode_column_stats_v3`]'s shape)
    /// whose header DECLARES `declared_len` uncompressed body bytes over an
    /// empty body -- the same issue #1400 shape [`frame_oversized_cstat`]
    /// builds for v1, adapted to v3's single-part header so a per-part decode
    /// refusal can be tested the same way a whole-tenant one already is.
    fn frame_oversized_cstat_v3(
        tenant: TenantHash,
        signal: Signal,
        part_hash: [u8; 32],
        declared_len: u64,
    ) -> Vec<u8> {
        use crate::snapshot_format::{COLUMN_STATS_MAGIC, COLUMN_STATS_RESERVED, ZSTD_LEVEL};

        let version: u8 = 3;
        let body = zstd::bulk::compress(b"", ZSTD_LEVEL).expect("compress empty body");
        let header = ravel_proto::catalog::v1::ColumnStatsHeader {
            format_version: u32::from(version),
            tenant_hash: tenant.0.to_vec(),
            signal: signal::to_proto(signal) as u32,
            part_blake3: vec![part_hash.to_vec()],
            segment_count: 0,
            body_uncompressed_len: declared_len,
        };
        let header_bytes = header.encode_to_vec();
        let header_len = header_bytes.len() as u32;

        let mut out = Vec::new();
        out.extend_from_slice(&COLUMN_STATS_MAGIC);
        out.push(version);
        out.extend_from_slice(&COLUMN_STATS_RESERVED);
        out.extend_from_slice(&header_len.to_le_bytes());
        out.extend_from_slice(&header_bytes);
        let header_crc = crc32c::crc32c(&out);

        out.extend_from_slice(&(body.len() as u64).to_le_bytes());
        out.extend_from_slice(&body);
        let body_crc = crc32c::crc32c(&body);
        out.extend_from_slice(&body_crc.to_le_bytes());
        out.extend_from_slice(&header_crc.to_le_bytes());
        out
    }

    /// ADR-1413 decision 2 (#1600): a query window covering exactly K of a
    /// tenant's N (here 3) snapshot parts issues exactly one per-part v3 GET
    /// for each of the K covered parts, plus the one HEAD GET -- never a
    /// whole-object (field 13 or field 11) GET, and never a GET for an
    /// uncovered part. The HEAD also carries stale field-11 and field-13
    /// whole-object poison refs, wire-injected with `append_raw_field` since
    /// both fields are `reserved` and have no struct field to set: exactly
    /// the shape a pre-#1600 fold would have produced. Retiring the fallback
    /// ladder means neither is ever read, covered or not.
    ///
    /// Prove-the-test: the excluded part 'a' carries no field-7 ref at all
    /// (`column_stats: None`), so neither flipping this loop's `for part in
    /// &covered` to `for part in &head.parts` nor reintroducing the genuine
    /// pre-#1600 `needs_fallback` ladder (verified directly against the
    /// pre-#1600 tree, commit `5d40a50`'s parent) changes this fixture's
    /// outcome: both covered parts (b, c) already resolve successfully, so no
    /// fallback of any kind is ever consulted for either, whole-object
    /// machinery present or not. This test instead pins the fixed
    /// covered-part key set and GET count against a poisoned HEAD; the
    /// mutation that DOES break it is `resolve_part_stats_ref`
    /// (`column_stats_resolve.rs`) fabricating a ref from a part's own
    /// blake3 when `column_stats` is absent instead of returning `None` --
    /// verified directly, this leaves the assertions below unaffected too,
    /// because the fabricated ref would only apply to excluded part 'a'; see
    /// [`head_with_only_field_thirteen_yields_no_statistics_and_scans`] for
    /// the fixture where that same mutation (and reintroducing genuine
    /// pre-#1600 code) both do fail.
    #[tokio::test]
    async fn query_over_k_of_n_parts_issues_exactly_k_per_part_gets_and_no_whole_object_get() {
        let inner = MemoryStore::new();
        let signal = Signal::Logs;
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();

        let part_a_hash = *blake3::hash(b"part-a").as_bytes();
        let part_b_hash = *blake3::hash(b"part-b").as_bytes();
        let part_c_hash = *blake3::hash(b"part-c").as_bytes();
        let content_b = *blake3::hash(b"content-b").as_bytes();
        let content_c = *blake3::hash(b"content-c").as_bytes();

        let b_key = format!(
            "t/{}/catalog/{prefix}/cstat/part-b.cstat",
            tenant().to_hex()
        );
        let c_key = format!(
            "t/{}/catalog/{prefix}/cstat/part-c.cstat",
            tenant().to_hex()
        );
        let b_ref =
            install_v3_part_stats(&inner, tenant(), signal, part_b_hash, content_b, 10, &b_key)
                .await;
        let c_ref =
            install_v3_part_stats(&inner, tenant(), signal, part_c_hash, content_c, 20, &c_key)
                .await;

        // Poison whole-tenant v1/v2 objects, bound to all three parts: if the
        // reader ever fell back to either, its key would show up in the log
        // below and the accounted GET count would climb past 3.
        let all_parts = vec![
            part_a_hash.to_vec(),
            part_b_hash.to_vec(),
            part_c_hash.to_vec(),
        ];
        let poison_segments_v1 = vec![ravel_proto::catalog::v1::ColumnStatsSegment {
            ingest_hour_bucket: 1,
            shard: 0,
            writer_id: vec![0xAA; 16],
            writer_epoch: 1,
            writer_seq: 1,
            columns: vec![],
        }];
        let v1_bytes = crate::snapshot_format::encode_column_stats(
            tenant().0,
            signal_num,
            all_parts.clone(),
            &poison_segments_v1,
        )
        .expect("encode v1 poison");
        let v1_hash = *blake3::hash(&v1_bytes).as_bytes();
        let v1_key = format!(
            "t/{}/catalog/{prefix}/cstat/poison-v1.cstat",
            tenant().to_hex()
        );
        inner
            .put(
                &v1_key,
                Bytes::from(v1_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put v1 poison");

        let poison_segments_v2 = vec![ravel_proto::catalog::v1::ColumnStatsSegment {
            ingest_hour_bucket: 1,
            shard: 0,
            writer_id: vec![0xBB; 32],
            writer_epoch: 1,
            writer_seq: 1,
            columns: vec![],
        }];
        let v2_bytes = crate::snapshot_format::encode_column_stats_v2(
            tenant().0,
            signal_num,
            all_parts.clone(),
            &poison_segments_v2,
        )
        .expect("encode v2 poison");
        let v2_hash = *blake3::hash(&v2_bytes).as_bytes();
        let v2_key = format!(
            "t/{}/catalog/{prefix}/cstat/poison-v2.cstat",
            tenant().to_hex()
        );
        inner
            .put(
                &v2_key,
                Bytes::from(v2_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put v2 poison");

        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 29,
            parts: vec![
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-a".to_string(),
                    blake3: part_a_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 9,
                    min_hour: 0,
                    column_stats: None,
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-b".to_string(),
                    blake3: part_b_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 19,
                    min_hour: 10,
                    column_stats: Some(b_ref),
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-c".to_string(),
                    blake3: part_c_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 29,
                    min_hour: 20,
                    column_stats: Some(c_ref),
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
            ],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        // Fields 11 and 13 are `reserved` (ADR-1413 decision 6, #1600) and have
        // no struct field to set; wire-inject them raw so this HEAD is exactly
        // the shape a pre-#1600 fold would have produced, still carrying both
        // stale whole-object poison refs.
        let stale_field_11 = ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
            key: v1_key.clone(),
            blake3: v1_hash.to_vec(),
            size: v1_bytes.len() as u64,
            segment_count: 1,
            part_blake3: all_parts.clone(),
        };
        let stale_field_13 = ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
            key: v2_key.clone(),
            blake3: v2_hash.to_vec(),
            size: v2_bytes.len() as u64,
            segment_count: 1,
            part_blake3: all_parts.clone(),
        };
        let head_bytes = crate::snapshot_format::encode_head(&head).expect("encode head");
        let head_bytes = append_raw_field(head_bytes, 11, &stale_field_11);
        let head_bytes = append_raw_field(head_bytes, 13, &stale_field_13);
        inner
            .put(
                &crate::fold::head_object_key(&tenant(), signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let store = Arc::new(KeyLoggingStore::new(inner));
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();

        // window [12h, 29h] widens (2h max_ingest_lag_ns) to hours [10, 29]:
        // covers parts b and c (watermark 19 and 29, both >= 10) but not a
        // (watermark 9 < 10).
        let range = TimeRange {
            start_ns: 12 * NS_PER_HOUR,
            end_ns: 29 * NS_PER_HOUR,
        };
        let now_ns = 29 * NS_PER_HOUR;

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("load ok")
            .expect("stats present");

        let cstat_gets: Vec<String> = store
            .get_keys()
            .into_iter()
            .filter(|k| k.ends_with(".cstat"))
            .collect();
        assert_eq!(
            cstat_gets.len(),
            2,
            "exactly the two covered parts' v3 objects: {cstat_gets:?}"
        );
        let cstat_set: HashSet<&str> = cstat_gets.iter().map(|s| s.as_str()).collect();
        assert_eq!(
            cstat_set,
            HashSet::from([b_key.as_str(), c_key.as_str()]),
            "the exact key set is the two covered parts, no more, no less"
        );
        assert!(
            !cstat_set.contains(v1_key.as_str()),
            "field 11 (v1) object never fetched"
        );
        assert!(
            !cstat_set.contains(v2_key.as_str()),
            "field 13 (v2) object never fetched"
        );

        assert_eq!(
            acc.snapshot().s3_requests(AccountedOp::Get),
            3,
            "HEAD plus exactly two per-part GETs, no whole-object fallback"
        );

        assert_eq!(
            loaded.by_content_hash().len(),
            2,
            "both covered parts' segments loaded, and only theirs"
        );
        assert!(loaded.by_content_hash().contains_key(&content_b));
        assert!(loaded.by_content_hash().contains_key(&content_c));
    }

    /// BLOCKING regression (issue #1483 review, ADR-1413 T2): `fetch_stats_object`
    /// is shared verbatim by field 11 (v1), field 13 (v2), and a part's field 7
    /// (v3) refs, and `decode_column_stats` only checks an object's envelope
    /// byte against its OWN header, never against which slot the caller read
    /// it from. So a legacy **v1** object -- correctly hashed, correctly
    /// tenant-scoped, and bound to exactly this part's blake3 -- planted under
    /// this part's field-7 (v3) ref used to decode clean and land in the
    /// identity-keyed `segments` map, which `LoadedColumnStats::stat_for`
    /// consults as a GLOBAL fallback for every segment in the query: one
    /// mis-versioned object under one part's v3 slot would silently defeat
    /// per-part scoping for the whole tenant.
    ///
    /// This fixture has exactly one part, whose field-7 ref points at a v1-
    /// encoded object with a matching `part_blake3` and no field 11/13 whole-
    /// object ref anywhere on HEAD to fall back to.
    ///
    /// Prove-the-test: removing the `format_version` check in
    /// `column_stats_resolve::fetch_stats_object`
    /// (crates/ravel-catalog/src/column_stats_resolve.rs) makes this fail:
    /// the v1 object decodes, passes tenant and part-binding checks, and
    /// `load_column_stats` returns `Some` with the segment loaded under
    /// `segments` (by `EntryIdentity`) instead of `None`.
    #[tokio::test]
    async fn v1_object_under_a_v3_field_seven_slot_is_rejected_not_loaded() {
        let store = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();

        let part_hash = *blake3::hash(b"part-mis-versioned").as_bytes();

        // A well-formed v1 object: correctly hashed, correctly tenant-scoped,
        // and bound to exactly this one part -- everything `fetch_stats_object`
        // checks EXCEPT which slot it was read from.
        let segments = vec![ravel_proto::catalog::v1::ColumnStatsSegment {
            ingest_hour_bucket: 1,
            shard: 0,
            writer_id: vec![0xAA; 16],
            writer_epoch: 1,
            writer_seq: 1,
            columns: vec![ravel_proto::catalog::v1::ColumnStat {
                name: "status".to_string(),
                declared_type: 2,
                non_null_count: 1,
                null_count: 0,
                min: Some(ravel_proto::catalog::v1::ColumnValue {
                    kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                }),
                max: Some(ravel_proto::catalog::v1::ColumnValue {
                    kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                }),
                dictionary_present: true,
                dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                    value: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                    }),
                    count: 1,
                }],
                sum: Some(1),
            }],
        }];
        let v1_bytes = crate::snapshot_format::encode_column_stats(
            tenant().0,
            signal_num,
            vec![part_hash.to_vec()],
            &segments,
        )
        .expect("encode v1 stats");
        let v1_hash = *blake3::hash(&v1_bytes).as_bytes();
        let v1_key = format!(
            "t/{}/catalog/{prefix}/cstat/mis-versioned.cstat",
            tenant().to_hex()
        );
        store
            .put(
                &v1_key,
                Bytes::from(v1_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put v1 stats");

        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 10,
            parts: vec![ravel_proto::catalog::v1::SnapshotPartRef {
                key: "unused".to_string(),
                blake3: part_hash.to_vec(),
                size: 1,
                entry_count: 0,
                watermark_hour: 10,
                min_hour: 0,
                // The v1 object above wears a field-7 (v3) ref: same key,
                // same blake3, same part binding a genuine v3 object would
                // carry, but the object itself is v1-encoded.
                column_stats: Some(ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
                    key: v1_key.clone(),
                    blake3: v1_hash.to_vec(),
                    size: v1_bytes.len() as u64,
                    segment_count: 1,
                    part_blake3: vec![part_hash.to_vec()],
                }),
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            }],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let head_bytes = crate::snapshot_format::encode_head(&head).expect("encode head");
        store
            .put(
                &crate::fold::head_object_key(&tenant(), signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();
        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("load ok");

        assert!(
            loaded.is_none(),
            "the mis-versioned v1 object must be rejected, and there is no \
             whole-object ref to fall back to, so the part is simply \
             uncovered: {loaded:?}"
        );
    }

    /// ADR-1413 decision 6 (#1600): a part with no v3 ref (field 7 absent) is
    /// simply uncovered -- the query scans it rather than falling back to a
    /// whole-tenant object. This fixture plants a stale field 13 (v2
    /// whole-tenant) ref bound to both parts, left over from before the
    /// retirement, to prove it is never read: the field-13 GET must never
    /// fire and part y must not appear in the loaded statistics.
    ///
    /// Prove-the-test: reintroducing the deleted field-13 fallback (resolving
    /// `head.column_stats_part` when a part's own ref is absent) makes this
    /// fail: `v2_gets` becomes 1 and part y's content hash appears in
    /// `by_content_hash`.
    #[tokio::test]
    async fn a_part_without_field_seven_is_uncovered_even_with_a_stale_field_thirteen() {
        let inner = MemoryStore::new();
        let signal = Signal::Logs;
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();

        let part_x_hash = *blake3::hash(b"part-x").as_bytes();
        let part_y_hash = *blake3::hash(b"part-y").as_bytes();
        let content_x = *blake3::hash(b"content-x").as_bytes();
        let content_y = *blake3::hash(b"content-y").as_bytes();

        let x_key = format!(
            "t/{}/catalog/{prefix}/cstat/part-x.cstat",
            tenant().to_hex()
        );
        let x_ref =
            install_v3_part_stats(&inner, tenant(), signal, part_x_hash, content_x, 1, &x_key)
                .await;

        // The whole-tenant v2 object, bound to BOTH parts (the binding is
        // every part in HEAD, not just covered ones), carrying only part y's
        // segment -- x already has its own v3 object and must not need this.
        let y_segment = ravel_proto::catalog::v1::ColumnStatsSegment {
            ingest_hour_bucket: 1,
            shard: 0,
            writer_id: content_y.to_vec(),
            writer_epoch: 1,
            writer_seq: 1,
            columns: vec![ravel_proto::catalog::v1::ColumnStat {
                name: "status".to_string(),
                declared_type: 2,
                non_null_count: 1,
                null_count: 0,
                min: Some(ravel_proto::catalog::v1::ColumnValue {
                    kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                }),
                max: Some(ravel_proto::catalog::v1::ColumnValue {
                    kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                }),
                dictionary_present: true,
                dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                    value: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                    }),
                    count: 1,
                }],
                sum: Some(2),
            }],
        };
        let v2_bytes = crate::snapshot_format::encode_column_stats_v2(
            tenant().0,
            signal_num,
            vec![part_x_hash.to_vec(), part_y_hash.to_vec()],
            &[y_segment],
        )
        .expect("encode v2");
        let v2_hash = *blake3::hash(&v2_bytes).as_bytes();
        let v2_key = format!("t/{}/catalog/{prefix}/cstat/whole.cstat", tenant().to_hex());
        inner
            .put(
                &v2_key,
                Bytes::from(v2_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put v2");

        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 19,
            parts: vec![
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-x".to_string(),
                    blake3: part_x_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 9,
                    min_hour: 0,
                    column_stats: Some(x_ref),
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-y".to_string(),
                    blake3: part_y_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 19,
                    min_hour: 10,
                    column_stats: None,
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
            ],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        // Field 13 no longer exists on the generated struct, so a stale
        // whole-tenant ref (as an old, pre-#1600 HEAD would carry) is
        // planted directly on the wire: this is the only way to prove the
        // retired field is ignored on read rather than merely unwritable.
        let stale_field_13 = ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
            key: v2_key.clone(),
            blake3: v2_hash.to_vec(),
            size: v2_bytes.len() as u64,
            segment_count: 1,
            part_blake3: vec![part_x_hash.to_vec(), part_y_hash.to_vec()],
        };
        let head_bytes = append_raw_field(
            crate::snapshot_format::encode_head(&head).expect("encode head"),
            13,
            &stale_field_13,
        );
        inner
            .put(
                &crate::fold::head_object_key(&tenant(), signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let store = Arc::new(KeyLoggingStore::new(inner));
        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("load ok")
            .expect("stats present");

        let v2_gets = store.get_keys().iter().filter(|k| *k == &v2_key).count();
        assert_eq!(
            v2_gets, 0,
            "the stale field-13 object is never fetched: field 13 is retired"
        );
        assert_eq!(
            acc.snapshot().s3_requests(AccountedOp::Get),
            2,
            "HEAD plus part x's own v3 object only; no whole-object GET"
        );

        assert!(
            loaded.by_content_hash().contains_key(&content_x),
            "part x's own v3 record loaded"
        );
        assert!(
            !loaded.by_content_hash().contains_key(&content_y),
            "part y has no field-7 ref, so it is uncovered rather than answered \
             from the stale field-13 fallback"
        );
        assert_eq!(
            loaded.by_content_hash().len(),
            1,
            "only part x's own object contributes statistics"
        );
    }

    /// Issue #1400 extended per part (ADR-1413 decision 2): a covered part
    /// whose own v3 object fails to DECODE (not merely absent) subtracts
    /// that part's coverage from the loaded statistics, while the query
    /// still succeeds -- and the well-formed sibling part's statistics still
    /// load. The refusal warns once and counts once, exactly like the
    /// whole-tenant case (`column_stats_decode_refusal_warns_once_and_counts_each`).
    ///
    /// Prove-the-test: this pins the per-part loop's
    /// `FetchOutcome::DecodeRefused(err) => { self.note_column_stats_decode_failure(tenant,
    /// signal, &resolved.key, &err); }` arm, which leaves the refused part's
    /// records out of the merge and routes the non-gate error to
    /// `note_column_stats_decode_refusal`. Empty that arm to
    /// `FetchOutcome::DecodeRefused(_) => {}` and the refusal-count and WARN
    /// assertions below both fail: `column_stats_decode_refusals()` reads 0
    /// against the expected 1 and `count_containing` reads 0 against the
    /// expected 1.
    #[tokio::test]
    async fn a_part_whose_v3_object_fails_to_decode_subtracts_its_coverage_and_warns() {
        let store = Arc::new(MemoryStore::new());
        let signal = Signal::Logs;
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();

        let part_p_hash = *blake3::hash(b"part-p").as_bytes();
        let part_q_hash = *blake3::hash(b"part-q").as_bytes();
        let content_q = *blake3::hash(b"content-q").as_bytes();

        let p_key = format!(
            "t/{}/catalog/{prefix}/cstat/part-p.cstat",
            tenant().to_hex()
        );
        let corrupt_bytes = frame_oversized_cstat_v3(tenant(), signal, part_p_hash, 2_000_102_795);
        let corrupt_hash = *blake3::hash(&corrupt_bytes).as_bytes();
        store
            .put(
                &p_key,
                Bytes::from(corrupt_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put corrupt v3");

        let q_key = format!(
            "t/{}/catalog/{prefix}/cstat/part-q.cstat",
            tenant().to_hex()
        );
        let q_ref = install_v3_part_stats(
            store.as_ref(),
            tenant(),
            signal,
            part_q_hash,
            content_q,
            7,
            &q_key,
        )
        .await;

        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 19,
            parts: vec![
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-p".to_string(),
                    blake3: part_p_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 9,
                    min_hour: 0,
                    column_stats: Some(ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
                        key: p_key.clone(),
                        blake3: corrupt_hash.to_vec(),
                        size: corrupt_bytes.len() as u64,
                        segment_count: 0,
                        part_blake3: vec![part_p_hash.to_vec()],
                    }),
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-q".to_string(),
                    blake3: part_q_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 19,
                    min_hour: 10,
                    column_stats: Some(q_ref),
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
            ],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let head_bytes = crate::snapshot_format::encode_head(&head).expect("encode head");
        store
            .put(
                &crate::fold::head_object_key(&tenant(), signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");

        let (capture, _default) = WarnCapture::install();

        let (range, now_ns) = full_window();
        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load ok")
            .expect("part q's statistics still load");

        assert_eq!(
            loaded.by_content_hash().len(),
            1,
            "only part q's segment loaded; part p's coverage was subtracted"
        );
        assert!(loaded.by_content_hash().contains_key(&content_q));

        assert_eq!(
            catalog.column_stats_decode_refusals(),
            1,
            "counted once for the one refused part"
        );
        assert_eq!(
            capture.count_containing(DECODE_REFUSAL_WARN),
            1,
            "warned once for the one refused part"
        );
        let warn = capture
            .lines()
            .into_iter()
            .find(|line| line.contains(DECODE_REFUSAL_WARN))
            .expect("the one decode-refusal WARN");
        assert!(
            warn.contains(&p_key),
            "WARN names the refused part's own key: {warn}"
        );
    }

    /// ADR-1413 decision 6 (#1600): a HEAD carrying ONLY a stale field 13
    /// (the retired whole-tenant v2 ref), no field 7 on either part, yields
    /// NO statistics -- the query scans instead, and the field-13 object is
    /// never fetched. Field 13 has no struct field to set (it is `reserved`
    /// on the wire), so the ref is planted with a raw wire append
    /// (`append_raw_field`), the way a HEAD folded before this change would
    /// actually carry one.
    ///
    /// Prove-the-test: verified two ways. (1) Reintroducing the genuine
    /// pre-#1600 `needs_fallback` ladder and its real `head.v1`/`head.v2`
    /// fields (the pre-#1600 tree, commit `5d40a50`'s parent, run with this
    /// exact test body) makes this fail: `loaded` becomes `Some` with both
    /// parts' statistics, at 2 accounted GETs (HEAD plus the one whole-object
    /// fallback), not 1. (2) Against CURRENT code, mutating
    /// `resolve_part_stats_ref` (`column_stats_resolve.rs`) to fabricate a
    /// ref from a part's own blake3 when `column_stats` is absent, instead of
    /// returning `None`, also makes this fail: the accounted GET count climbs
    /// to 3 (HEAD plus one fabricated-ref attempt per part), not 1.
    #[tokio::test]
    async fn head_with_only_field_thirteen_yields_no_statistics_and_scans() {
        let inner = MemoryStore::new();
        let signal = Signal::Logs;
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();

        let part_1_hash = *blake3::hash(b"legacy-part-1").as_bytes();
        let part_2_hash = *blake3::hash(b"legacy-part-2").as_bytes();
        let content_1 = *blake3::hash(b"legacy-content-1").as_bytes();
        let content_2 = *blake3::hash(b"legacy-content-2").as_bytes();

        let segments = vec![
            ravel_proto::catalog::v1::ColumnStatsSegment {
                ingest_hour_bucket: 1,
                shard: 0,
                writer_id: content_1.to_vec(),
                writer_epoch: 1,
                writer_seq: 1,
                columns: vec![ravel_proto::catalog::v1::ColumnStat {
                    name: "status".to_string(),
                    declared_type: 2,
                    non_null_count: 1,
                    null_count: 0,
                    min: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                    }),
                    max: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                    }),
                    dictionary_present: true,
                    dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                        value: Some(ravel_proto::catalog::v1::ColumnValue {
                            kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                        }),
                        count: 1,
                    }],
                    sum: Some(1),
                }],
            },
            ravel_proto::catalog::v1::ColumnStatsSegment {
                ingest_hour_bucket: 1,
                shard: 0,
                writer_id: content_2.to_vec(),
                writer_epoch: 1,
                writer_seq: 1,
                columns: vec![ravel_proto::catalog::v1::ColumnStat {
                    name: "status".to_string(),
                    declared_type: 2,
                    non_null_count: 1,
                    null_count: 0,
                    min: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                    }),
                    max: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                    }),
                    dictionary_present: true,
                    dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                        value: Some(ravel_proto::catalog::v1::ColumnValue {
                            kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                        }),
                        count: 1,
                    }],
                    sum: Some(2),
                }],
            },
        ];
        let v2_bytes = crate::snapshot_format::encode_column_stats_v2(
            tenant().0,
            signal_num,
            vec![part_1_hash.to_vec(), part_2_hash.to_vec()],
            &segments,
        )
        .expect("encode v2");
        let v2_hash = *blake3::hash(&v2_bytes).as_bytes();
        let v2_key = format!(
            "t/{}/catalog/{prefix}/cstat/legacy.cstat",
            tenant().to_hex()
        );
        inner
            .put(
                &v2_key,
                Bytes::from(v2_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put v2");

        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 19,
            parts: vec![
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-1".to_string(),
                    blake3: part_1_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 9,
                    min_hour: 0,
                    column_stats: None,
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-2".to_string(),
                    blake3: part_2_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 19,
                    min_hour: 10,
                    column_stats: None,
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
            ],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let stale_field_13 = ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
            key: v2_key.clone(),
            blake3: v2_hash.to_vec(),
            size: v2_bytes.len() as u64,
            segment_count: 2,
            part_blake3: vec![part_1_hash.to_vec(), part_2_hash.to_vec()],
        };
        let head_bytes = append_raw_field(
            crate::snapshot_format::encode_head(&head).expect("encode head"),
            13,
            &stale_field_13,
        );
        let store = Arc::new(KeyLoggingStore::new(inner));
        store
            .put(
                &crate::fold::head_object_key(&tenant(), signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("load ok");

        assert!(
            loaded.is_none(),
            "field 13 is retired: no per-part ref anywhere yields no statistics, not a \
             whole-object fallback: {loaded:?}"
        );
        assert_eq!(
            acc.snapshot().s3_requests(AccountedOp::Get),
            1,
            "HEAD only; the stale field-13 object is never fetched"
        );
        let v2_gets = store.get_keys().iter().filter(|k| *k == &v2_key).count();
        assert_eq!(v2_gets, 0, "the field-13 object is never fetched");
    }

    /// ADR-1413 decision 6 (#1600): a genuinely pre-#1413 HEAD -- carrying
    /// only the whole-tenant **v1** ref (field 11), no field 13 and no field
    /// 7 anywhere, the only shape a fold from that era could have written --
    /// yields NO statistics under the new reader, and the query scans
    /// instead. `SnapshotColumnStatsRef` (the v1 ref's original message type)
    /// no longer exists in the generated code at all, so the ref is planted
    /// with a raw wire append (`append_raw_field`) using
    /// `SnapshotColumnStatsPartRef`'s identical field shape (key, blake3,
    /// size, segment_count, part_blake3) -- the wire bytes this produces for
    /// field 11 are indistinguishable from what the original v1 message type
    /// would have encoded.
    ///
    /// Prove-the-test: reintroducing a `head.column_stats` (field 11)
    /// fallback read in the per-part resolution loop makes this fail:
    /// `loaded` becomes `Some` with both legacy parts' statistics, and the
    /// v1 object is fetched once instead of never.
    #[tokio::test]
    async fn head_with_only_field_eleven_yields_no_statistics_and_scans() {
        let inner = MemoryStore::new();
        let signal = Signal::Logs;
        let signal_num = signal::to_proto(signal) as u32;
        let prefix = signal.key_prefix();

        let part_1_hash = *blake3::hash(b"pre-1413-part-1").as_bytes();
        let part_2_hash = *blake3::hash(b"pre-1413-part-2").as_bytes();

        // v1 records are identity-keyed (16-byte writer_id), not
        // content-hash-keyed: distinct `writer_seq` tells the two segments
        // apart the way a real pre-#1413 fold would.
        let segments = vec![
            ravel_proto::catalog::v1::ColumnStatsSegment {
                ingest_hour_bucket: 1,
                shard: 0,
                writer_id: vec![0xAA; 16],
                writer_epoch: 1,
                writer_seq: 1,
                columns: vec![ravel_proto::catalog::v1::ColumnStat {
                    name: "status".to_string(),
                    declared_type: 2,
                    non_null_count: 1,
                    null_count: 0,
                    min: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                    }),
                    max: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                    }),
                    dictionary_present: true,
                    dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                        value: Some(ravel_proto::catalog::v1::ColumnValue {
                            kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(1)),
                        }),
                        count: 1,
                    }],
                    sum: Some(1),
                }],
            },
            ravel_proto::catalog::v1::ColumnStatsSegment {
                ingest_hour_bucket: 1,
                shard: 0,
                writer_id: vec![0xAA; 16],
                writer_epoch: 1,
                writer_seq: 2,
                columns: vec![ravel_proto::catalog::v1::ColumnStat {
                    name: "status".to_string(),
                    declared_type: 2,
                    non_null_count: 1,
                    null_count: 0,
                    min: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                    }),
                    max: Some(ravel_proto::catalog::v1::ColumnValue {
                        kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                    }),
                    dictionary_present: true,
                    dictionary: vec![ravel_proto::catalog::v1::DictEntry {
                        value: Some(ravel_proto::catalog::v1::ColumnValue {
                            kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(2)),
                        }),
                        count: 1,
                    }],
                    sum: Some(2),
                }],
            },
        ];
        let v1_bytes = crate::snapshot_format::encode_column_stats(
            tenant().0,
            signal_num,
            vec![part_1_hash.to_vec(), part_2_hash.to_vec()],
            &segments,
        )
        .expect("encode v1");
        let v1_hash = *blake3::hash(&v1_bytes).as_bytes();
        let v1_key = format!(
            "t/{}/catalog/{prefix}/cstat/pre-1413.cstat",
            tenant().to_hex()
        );
        inner
            .put(
                &v1_key,
                Bytes::from(v1_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put v1");

        let head = ravel_proto::catalog::v1::SnapshotHead {
            format_version: crate::snapshot_format::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal_num,
            shard_count: 8,
            watermark_hour: 19,
            parts: vec![
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-1".to_string(),
                    blake3: part_1_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 9,
                    min_hour: 0,
                    column_stats: None,
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
                ravel_proto::catalog::v1::SnapshotPartRef {
                    key: "unused-2".to_string(),
                    blake3: part_2_hash.to_vec(),
                    size: 1,
                    entry_count: 0,
                    watermark_hour: 19,
                    min_hour: 10,
                    column_stats: None,
                    key_index: Vec::new(),
                    retired_hours: Vec::new(),
                },
            ],
            folder_id: Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let stale_field_11 = ravel_proto::catalog::v1::SnapshotColumnStatsPartRef {
            key: v1_key.clone(),
            blake3: v1_hash.to_vec(),
            size: v1_bytes.len() as u64,
            segment_count: 2,
            part_blake3: vec![part_1_hash.to_vec(), part_2_hash.to_vec()],
        };
        let head_bytes = append_raw_field(
            crate::snapshot_format::encode_head(&head).expect("encode head"),
            11,
            &stale_field_11,
        );
        let store = Arc::new(KeyLoggingStore::new(inner));
        store
            .put(
                &crate::fold::head_object_key(&tenant(), signal),
                Bytes::from(head_bytes),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        let acc = QueryAccounting::new();
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                signal,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &acc,
            )
            .await
            .expect("load ok");

        assert!(
            loaded.is_none(),
            "field 11 is retired: no per-part ref anywhere yields no statistics, not a \
             whole-object fallback: {loaded:?}"
        );
        assert_eq!(
            acc.snapshot().s3_requests(AccountedOp::Get),
            1,
            "HEAD only; the stale field-11 object is never fetched"
        );
        let v1_gets = store.get_keys().iter().filter(|k| *k == &v1_key).count();
        assert_eq!(v1_gets, 0, "the field-11 object is never fetched");
    }

    /// One sealed hour folded into a snapshot (HEAD plus one part), for the
    /// decode-reservation tests. Returns the store, a window served from that
    /// part, its `now_ns`, and the part's declared `entries_uncompressed_len`
    /// read straight off the stored object.
    async fn folded_one_part_fixture() -> (Arc<MemoryStore>, TimeRange, i64, u64) {
        let store = Arc::new(MemoryStore::new());
        let fold_margin = crate::DEFAULT_MAX_FLUSH_LIFETIME_NS
            + crate::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
            + crate::DEFAULT_FOLD_SAFETY_MARGIN_NS;
        let sealed_hour = 500_000u32;
        let created = (i64::from(sealed_hour) + 1) * NS_PER_HOUR - 1_000;
        publish_segment(&store, 0, 1, sealed_hour, created, created - 1_000, created).await;
        let now_ns = (i64::from(sealed_hour) + 1) * NS_PER_HOUR + fold_margin;
        Catalog::new(store.clone(), config(1))
            .expect("fold catalog")
            .fold(
                &tenant(),
                Signal::Metrics,
                Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot HEAD");

        let head_bytes = store
            .get(
                &crate::fold::head_object_key(&tenant(), Signal::Metrics),
                GetRange::Full,
            )
            .await
            .expect("HEAD present")
            .data;
        let head = crate::snapshot_format::decode_head(&head_bytes).expect("HEAD decodes");
        assert_eq!(head.parts.len(), 1, "the fixture folds exactly one part");
        let part_bytes = store
            .get(&head.parts[0].key, GetRange::Full)
            .await
            .expect("part present")
            .data;
        let declared = crate::snapshot_format::decode_part_header(&part_bytes)
            .expect("part header decodes")
            .entries_uncompressed_len;
        assert!(declared > 1, "the fixture part has a non-trivial body");

        let range = TimeRange {
            start_ns: i64::from(sealed_hour) * NS_PER_HOUR,
            end_ns: (i64::from(sealed_hour) + 1) * NS_PER_HOUR - 1,
        };
        (store, range, now_ns, declared)
    }

    /// ADR-1702 follow-up task 5 acceptance: with a budget one byte smaller
    /// than the fixture part's declared uncompressed length, the resolve fails
    /// with the typed budget error naming exactly that length, and never falls
    /// back to listing.
    ///
    /// FLIP: replace the `reserve_decoded` match in `load_one_part`
    /// (snapshot_resolve.rs) with a reservation that is never made, and this
    /// resolve succeeds from the part, so `expect_err` fails.
    #[tokio::test]
    async fn catalog_part_decode_reserves_its_output() {
        let (store, range, now_ns, declared) = folded_one_part_fixture().await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(declared - 1));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());

        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect_err("a part whose decoded body does not fit the budget must fail the resolve");
        match err {
            CatalogError::MemoryExhausted(exhausted) => {
                assert_eq!(exhausted.requested, declared, "the part's declared length");
                assert_eq!(exhausted.reserved, 0);
                assert_eq!(exhausted.limit, declared - 1);
            }
            other => panic!("expected CatalogError::MemoryExhausted, got {other:?}"),
        }
        assert_eq!(
            budget.reserved(),
            0,
            "a refused reservation charges nothing"
        );
    }

    /// A part declaring more than the decoder's own ceiling allocates nothing:
    /// `decode_part` refuses it before it allocates. So it is charged 0, and
    /// the decoder's refusal decides the outcome (fall back to listing), even
    /// under a budget with no room at all. Charging the ceiling instead turns
    /// an oversized part into a retryable memory error on every budget with
    /// less than the ceiling free.
    ///
    /// FLIP: make `ravel_memory::decoded_charge` return
    /// `declared.min(ceiling)` and this resolve fails with
    /// `CatalogError::MemoryExhausted(MemoryExhausted { requested: 1,
    /// reserved: 0, limit: 0 })`, so `expect` panics on it.
    #[tokio::test]
    async fn a_part_declaring_more_than_the_ceiling_charges_nothing_and_falls_back_to_listing() {
        let (store, range, now_ns, declared) = folded_one_part_fixture().await;
        // One byte: every fixture part's declared body is over it, so the
        // decoder refuses the part before allocating.
        let refusing = CatalogConfig {
            max_snapshot_part_bytes: 1,
            ..config(1)
        };
        assert!(declared > refusing.max_snapshot_part_bytes);
        let budget = Arc::new(ravel_memory::MemoryBudget::new(0));
        let catalog = Catalog::new(store.clone(), refusing)
            .expect("catalog")
            .with_memory_budget(budget.clone());

        let resolved = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("a part the decoder refuses falls back to listing, it does not fail the query");
        assert!(
            !resolved.segments.is_empty(),
            "the listing fallback must still serve the fixture's segment"
        );
        assert_eq!(budget.reserved(), 0, "a refused decode charges nothing");
    }

    /// Covers the query path's inline tenant comparison in
    /// `snapshot_resolve::load_one_part` (header peeked, tenant compared and
    /// counted, then `reserve_decoded`), not `Catalog::decode_tenant_part`,
    /// whose ordering the `tenant_part` tests pin.
    ///
    /// ADR-0050 §2 against ADR-1702 decision 6: a snapshot part whose own
    /// header names another tenant is an isolation breach, and it stays one
    /// under a budget with no room to decode that part. `load_one_part` reads
    /// the tenant off the peeked header BEFORE it reserves, the same order
    /// `load_snapshot_postings` uses, so a memory refusal can never stand in
    /// for the breach and leave it (and `isolation_breaches()`) unreported.
    ///
    /// FLIP: move the tenant check back below the `reserve_decoded` call in
    /// `load_one_part` (snapshot_resolve.rs) and this resolve fails with
    /// `CatalogError::MemoryExhausted` instead, so the match below panics with
    /// "expected a tenant_hash FieldMismatch, got MemoryExhausted(...)" and
    /// `isolation_breaches()` reads 0.
    #[tokio::test]
    async fn a_foreign_tenant_part_is_a_breach_even_under_a_budget_too_small_to_decode_it() {
        let (store, range, now_ns, declared) = folded_one_part_fixture().await;
        let head_key = crate::fold::head_object_key(&tenant(), Signal::Metrics);
        let head_bytes = store
            .get(&head_key, GetRange::Full)
            .await
            .expect("HEAD present")
            .data;
        let mut head = crate::snapshot_format::decode_head(&head_bytes).expect("HEAD decodes");
        let part_key = head.parts[0].key.clone();
        let part_bytes = store
            .get(&part_key, GetRange::Full)
            .await
            .expect("part present")
            .data;
        let part = crate::snapshot_format::decode_part(
            &part_bytes,
            &crate::snapshot_format::PartLimits::default(),
        )
        .expect("the fixture part decodes");

        // The same entries under a foreign tenant_hash, re-pointed from the
        // HEAD so the blake3 gate that runs before the header check passes and
        // the header check is what the part reaches.
        let foreign = crate::snapshot_format::encode_part_ranged(
            [0xff; 16],
            part.header.signal,
            part.header.shard_count,
            part.header.min_hour,
            part.header.watermark_hour,
            &part.entries,
        )
        .expect("re-encode the fixture part for a foreign tenant");
        head.parts[0].blake3 = blake3::hash(&foreign).as_bytes().to_vec();
        head.parts[0].size = foreign.len() as u64;
        store
            .put(&part_key, Bytes::from(foreign), PutOptions::default())
            .await
            .expect("put the foreign part");
        let rewritten = crate::snapshot_format::encode_head(&head).expect("encode head");
        store
            .put(&head_key, Bytes::from(rewritten), PutOptions::default())
            .await
            .expect("put the re-pointed HEAD");

        let budget = Arc::new(ravel_memory::MemoryBudget::new(declared - 1));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        let err = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect_err("a part naming a foreign tenant must hard-fail the resolve");
        match err {
            CatalogError::FieldMismatch { field, key, .. } => {
                assert_eq!(field, "tenant_hash");
                assert_eq!(key, part_key);
            }
            other => panic!("expected a tenant_hash FieldMismatch, got {other:?}"),
        }
        assert_eq!(
            catalog.isolation_breaches(),
            1,
            "the breach is counted, not swallowed by the budget refusal"
        );
        assert_eq!(budget.reserved(), 0, "nothing was reserved for the part");
    }

    /// A successful resolve charges exactly the part's declared length while
    /// the decoded part is alive (the part cache holds it, and a second resolve
    /// served from that cache charges nothing more), and returns the budget to
    /// exactly its starting figure once the decoded part is dropped.
    #[tokio::test]
    async fn resolve_returns_the_budget_to_its_starting_figure_once_decoded_parts_drop() {
        let (store, range, now_ns, declared) = folded_one_part_fixture().await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 30));
        let starting = budget.reserve(7).expect("the starting figure fits");
        assert_eq!(budget.reserved(), 7);
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());

        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("resolve within budget");
        assert_eq!(snapshot.segments.len(), 1, "the folded segment is served");
        assert_eq!(
            budget.reserved(),
            7 + declared,
            "one part decoded, charged once"
        );

        let again = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("second resolve");
        assert_eq!(again.segments.len(), 1);
        assert_eq!(
            budget.reserved(),
            7 + declared,
            "a part-cache hit decodes nothing and charges nothing more"
        );

        drop(snapshot);
        drop(again);
        drop(catalog);
        assert_eq!(
            budget.reserved(),
            7,
            "dropping the cached decoded part releases exactly its reservation"
        );
        drop(starting);
        assert_eq!(budget.reserved(), 0);
    }

    /// Issue #3244: under a byte bound smaller than the one decoded part, a
    /// resolve still succeeds, the part is not cached, and once the resolve's
    /// result drops the budget is back at its figure from before the resolve,
    /// with the catalog still alive. A second resolve finds nothing cached
    /// and succeeds the same way.
    ///
    /// FLIP: (d) drop the oversize early return in
    /// `DecodedCaches::insert_bounded` (cache.rs); the part is still evicted
    /// by the loop, but `decoded_cache_byte_bound_evictions()` reads 1, not 0.
    #[tokio::test]
    async fn a_part_larger_than_the_byte_bound_resolves_uncached() {
        let (store, range, now_ns, declared) = folded_one_part_fixture().await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 30));
        let starting = budget.reserve(7).expect("the starting figure fits");
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone())
            .with_decoded_cache_max_bytes(declared - 1);
        assert_eq!(catalog.config().decoded_cache_max_bytes, Some(declared - 1));

        let snapshot = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("resolve under the byte bound");
        assert_eq!(snapshot.segments.len(), 1, "the folded segment is served");
        assert_eq!(catalog.part_cache().total_entries(), 0);
        assert_eq!(catalog.decoded_part_cache_reserved_bytes(), 0);
        drop(snapshot);
        assert_eq!(budget.reserved(), 7);

        assert_eq!(catalog.decoded_cache_byte_bound_evictions(), 0);
        assert_eq!(catalog.decoded_cache_byte_bound_refusals(), 1);
        let again = catalog
            .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("second resolve");
        assert_eq!(again.segments.len(), 1);
        assert_eq!(catalog.part_cache().total_entries(), 0);
        drop(again);
        assert_eq!(budget.reserved(), 7);
        assert_eq!(catalog.decoded_cache_byte_bound_evictions(), 0);
        assert_eq!(
            catalog.decoded_cache_byte_bound_refusals(),
            2,
            "the part was refused again on the second resolve"
        );
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
        drop(starting);
        assert_eq!(budget.reserved(), 0);
    }

    /// Issue #3244: the bound set through [`CatalogConfig`] evicts at resolve.
    /// Under a bound of exactly one decoded part, the pruned resolve caches
    /// the part and then the postings object, which evicts the part.
    ///
    /// FLIP: drop the `set_max_bytes` call in [`Catalog::new`] and nothing is
    /// evicted, so `decoded_part_cache_reserved_bytes()` reads `part_len`.
    #[tokio::test]
    async fn the_configured_byte_bound_evicts_at_resolve() {
        let (store, range, now_ns, part_len) = folded_one_part_fixture().await;
        let postings_len = install_fixture_postings(&store).await;
        assert!(
            postings_len <= part_len,
            "the postings object fits the bound"
        );
        let catalog = Catalog::new(
            store.clone(),
            CatalogConfig {
                decoded_cache_max_bytes: Some(part_len),
                ..config(1)
            },
        )
        .expect("catalog");
        let snapshot = catalog
            .resolve_pruned(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                now_ns,
                Some("any_metric"),
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1);
        assert_eq!(
            (
                catalog.decoded_part_cache_reserved_bytes(),
                catalog.decoded_postings_cache_reserved_bytes()
            ),
            (0, postings_len)
        );
        assert_eq!(catalog.decoded_cache_byte_bound_evictions(), 1);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
    }

    /// Adds a postings object bound to [`folded_one_part_fixture`]'s one part
    /// (one name, `any_metric`, one entry) and re-points the HEAD at it, so a
    /// pruned resolve for `any_metric` decodes it. Returns its declared
    /// `body_uncompressed_len`.
    async fn install_fixture_postings(store: &MemoryStore) -> u64 {
        install_postings_for(store, tenant(), 1).await
    }

    /// [`install_fixture_postings`] for an arbitrary tenant and entry count:
    /// one `any_metric` posting over `entry_count` entries of that tenant's
    /// one folded part, under a postings key of its own so several tenants
    /// share one store. Returns its declared `body_uncompressed_len`.
    async fn install_postings_for(
        store: &MemoryStore,
        tenant_hash: TenantHash,
        entry_count: u64,
    ) -> u64 {
        let head_key = crate::fold::head_object_key(&tenant_hash, Signal::Metrics);
        let head_bytes = store
            .get(&head_key, GetRange::Full)
            .await
            .expect("HEAD present")
            .data;
        let mut head = crate::snapshot_format::decode_head(&head_bytes).expect("HEAD decodes");

        // A postings object bound to the fixture's one part, under a HEAD that
        // references it.
        let part_blake3: [u8; 32] = head.parts[0]
            .blake3
            .clone()
            .try_into()
            .expect("32-byte part blake3");
        let postings_bytes = crate::snapshot_format::encode_postings(
            tenant_hash.0,
            signal::to_proto(Signal::Metrics) as u32,
            &[part_blake3],
            entry_count,
            &[crate::snapshot_format::NamePostings {
                name: "any_metric".to_string(),
                ordinals: (0..entry_count).collect(),
            }],
        )
        .expect("encode postings");
        let postings_len = crate::snapshot_format::decode_postings_header(&postings_bytes)
            .expect("postings header decodes")
            .body_uncompressed_len;
        assert!(postings_len > 0);
        let postings_key = format!("postings-reserve-{}", tenant_hash.to_hex());
        store
            .put(
                &postings_key,
                Bytes::from(postings_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put postings");
        head.postings = Some(ravel_proto::catalog::v1::SnapshotPostingsRef {
            key: postings_key,
            blake3: blake3::hash(&postings_bytes).as_bytes().to_vec(),
            size: postings_bytes.len() as u64,
            name_count: 1,
            part_blake3: vec![part_blake3.to_vec()],
        });
        store
            .put(
                &head_key,
                Bytes::from(crate::snapshot_format::encode_head(&head).expect("encode head")),
                PutOptions::default(),
            )
            .await
            .expect("put head");
        postings_len
    }

    /// A pruned resolve charges the postings object's declared uncompressed
    /// body on top of the part's: one byte short of both fails the resolve
    /// with the typed budget error for exactly the postings body, rather than
    /// disabling pruning and decoding uncharged.
    ///
    /// FLIP: drop the `reserve_decoded` call in `load_snapshot_postings` and
    /// the resolve succeeds, failing `expect_err`.
    #[tokio::test]
    async fn postings_decode_reserves_its_output() {
        let (store, range, now_ns, part_len) = folded_one_part_fixture().await;
        let postings_len = install_fixture_postings(&store).await;

        let limit = part_len + postings_len - 1;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        let err = catalog
            .resolve_pruned(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                now_ns,
                Some("any_metric"),
            )
            .await
            .expect_err("postings that do not fit the budget must fail the resolve");
        match err {
            CatalogError::MemoryExhausted(exhausted) => {
                assert_eq!(exhausted.requested, postings_len);
                assert_eq!(exhausted.reserved, part_len, "the decoded part is held");
                assert_eq!(exhausted.limit, limit);
            }
            other => panic!("expected CatalogError::MemoryExhausted, got {other:?}"),
        }
    }

    /// Issue #3244: on the default (unlimited) budget, a pruned resolve leaves
    /// the part cache holding exactly the part's declared length and the
    /// postings cache exactly the postings object's, each read on its own.
    /// Evicting the idle tenant returns both to 0 while a reader still holds
    /// the decoded part: the figures count what the caches hold, not what is
    /// still charged.
    ///
    /// FLIP: read `self.decoded.parts()` in
    /// `decoded_postings_cache_reserved_bytes` and the postings figure reads
    /// the part's declared length instead of the postings object's.
    #[tokio::test]
    async fn decoded_cache_reserved_bytes_read_each_cache_on_the_default_budget() {
        let (store, range, now_ns, part_len) = folded_one_part_fixture().await;
        let postings_len = install_fixture_postings(&store).await;
        assert_ne!(
            part_len, postings_len,
            "the fixture tells the two caches apart"
        );
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        assert_eq!(
            (
                catalog.decoded_part_cache_reserved_bytes(),
                catalog.decoded_postings_cache_reserved_bytes()
            ),
            (0, 0)
        );

        let snapshot = catalog
            .resolve_pruned(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                now_ns,
                Some("any_metric"),
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1);
        assert_eq!(
            (
                catalog.decoded_part_cache_reserved_bytes(),
                catalog.decoded_postings_cache_reserved_bytes()
            ),
            (part_len, postings_len),
            "each cache holds exactly the declared length its one entry reserved"
        );
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
        assert_eq!(catalog.decode_reserve_retries(), 0);

        let part_key = fixture_part_key(&store, tenant()).await;
        let live = catalog
            .part_cache()
            .get(&tenant(), &part_key, &QueryAccounting::new())
            .expect("the part is cached");
        assert_eq!(live.reserved_bytes(), part_len);
        assert_eq!(catalog.evict_idle_tenants(now_ns + 1, 0), 1);
        assert_eq!(
            (
                catalog.decoded_part_cache_reserved_bytes(),
                catalog.decoded_postings_cache_reserved_bytes()
            ),
            (0, 0),
            "an evicted entry leaves the figure although a reader still holds it"
        );
        drop(live);
    }

    /// The `now_ns` at which `sealed_hour` is foldable and resolvable.
    fn fold_now_ns(sealed_hour: u32) -> i64 {
        (i64::from(sealed_hour) + 1) * NS_PER_HOUR
            + crate::DEFAULT_MAX_FLUSH_LIFETIME_NS
            + crate::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
            + crate::DEFAULT_FOLD_SAFETY_MARGIN_NS
    }

    /// A query window covering exactly `sealed_hour`.
    fn sealed_hour_range(sealed_hour: u32) -> TimeRange {
        TimeRange {
            start_ns: i64::from(sealed_hour) * NS_PER_HOUR,
            end_ns: (i64::from(sealed_hour) + 1) * NS_PER_HOUR - 1,
        }
    }

    /// [`folded_one_part_fixture`] for an arbitrary tenant and segment count:
    /// `segments` flushes in `sealed_hour`, folded into one snapshot part.
    /// Returns the part's declared `entries_uncompressed_len`, which grows
    /// with `segments` so a fixture can build a part no budget will admit.
    async fn fold_one_part_for(
        store: &Arc<MemoryStore>,
        tenant_hash: TenantHash,
        sealed_hour: u32,
        segments: u64,
    ) -> u64 {
        let created = (i64::from(sealed_hour) + 1) * NS_PER_HOUR - 1_000;
        for seq in 1..=segments {
            publish_segment_for_tenant(
                store,
                tenant_hash,
                Signal::Metrics,
                0,
                seq,
                sealed_hour,
                created,
                created - 1_000,
                created,
            )
            .await;
        }
        Catalog::new(store.clone(), config(1))
            .expect("fold catalog")
            .fold(
                &tenant_hash,
                Signal::Metrics,
                Uuid::new_v4(),
                fold_now_ns(sealed_hour),
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot HEAD");

        let head_bytes = store
            .get(
                &crate::fold::head_object_key(&tenant_hash, Signal::Metrics),
                GetRange::Full,
            )
            .await
            .expect("HEAD present")
            .data;
        let head = crate::snapshot_format::decode_head(&head_bytes).expect("HEAD decodes");
        assert_eq!(head.parts.len(), 1, "the fixture folds exactly one part");
        let part_bytes = store
            .get(&head.parts[0].key, GetRange::Full)
            .await
            .expect("part present")
            .data;
        crate::snapshot_format::decode_part_header(&part_bytes)
            .expect("part header decodes")
            .entries_uncompressed_len
    }

    /// The key of the one snapshot part `tenant_hash`'s HEAD references.
    async fn fixture_part_key(store: &MemoryStore, tenant_hash: TenantHash) -> String {
        let head_bytes = store
            .get(
                &crate::fold::head_object_key(&tenant_hash, Signal::Metrics),
                GetRange::Full,
            )
            .await
            .expect("HEAD present")
            .data;
        crate::snapshot_format::decode_head(&head_bytes)
            .expect("HEAD decodes")
            .parts[0]
            .key
            .clone()
    }

    /// Issue #2088 acceptance, ADR-1702 decision 6. The decoded-part and
    /// postings caches hold each entry together with its memory reservation,
    /// so under a finite budget other tenants' cached entries can hold the
    /// whole of it. A new tenant's resolve must then still succeed: the caches
    /// give memory back, least-recently-used first across every tenant of
    /// both, and the refused reservation is retried.
    ///
    /// FLIP (pre-fix demonstration): make `Catalog::reserve_decoded`
    /// (catalog.rs) the bare `crate::charged::reserve_decoded(...)` call it
    /// was, with no eviction pass and no retry. The fourth tenant's resolve
    /// then fails with `CatalogError::MemoryExhausted` and the `expect` below
    /// panics with "the caches must give way to a new tenant's decode".
    #[tokio::test]
    async fn a_full_cache_gives_way_to_a_new_tenants_decode() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        // Three tenants fill the caches, the fourth is the one that must not
        // be refused.
        let tenants: Vec<TenantHash> = (0..4u8).map(|i| TenantHash([0x40 + i; 16])).collect();
        let mut charges = Vec::new();
        for tenant_hash in &tenants {
            let part_len = fold_one_part_for(&store, *tenant_hash, sealed_hour, 1).await;
            let postings_len = install_postings_for(&store, *tenant_hash, 1).await;
            charges.push(part_len + postings_len);
        }
        let per_tenant = charges[0];
        assert!(
            charges.iter().all(|charge| *charge == per_tenant),
            "the fixture charges every tenant the same, so the budget arithmetic is exact: \
             {charges:?}"
        );

        // Exactly three tenants' decoded parts and postings fit.
        let budget = Arc::new(ravel_memory::MemoryBudget::new(3 * per_tenant));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());

        for tenant_hash in &tenants[..3] {
            let snapshot = catalog
                .resolve_pruned(
                    tenant_hash,
                    Signal::Metrics,
                    range,
                    &[],
                    now_ns,
                    Some("any_metric"),
                )
                .await
                .expect("a filling tenant resolves within the budget");
            assert_eq!(snapshot.segments.len(), 1);
        }
        assert_eq!(
            budget.reserved(),
            3 * per_tenant,
            "the budget is held entirely by the three filling tenants' cached entries"
        );
        assert_eq!(catalog.part_cache().total_entries(), 3);
        assert_eq!(catalog.postings_cache().total_entries(), 3);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
        assert_eq!(catalog.decode_reserve_retries(), 0);

        let snapshot = catalog
            .resolve_pruned(
                &tenants[3],
                Signal::Metrics,
                range,
                &[],
                now_ns,
                Some("any_metric"),
            )
            .await
            .expect("the caches must give way to a new tenant's decode");
        assert_eq!(
            snapshot.segments.len(),
            1,
            "the new tenant's one folded segment is resolved, not a degraded window"
        );

        // The least-recently-used tenant's part and postings are the two
        // entries that went, one per cache, and nothing else moved.
        assert_eq!(catalog.decoded_cache_memory_evictions(), 2);
        assert_eq!(
            catalog.decode_reserve_retries(),
            2,
            "one retry for the part, one for the postings, and no spinning"
        );
        assert_eq!(catalog.part_cache().entry_count(&tenants[0]), 0);
        assert_eq!(catalog.postings_cache().entry_count(&tenants[0]), 0);
        for tenant_hash in &tenants[1..] {
            assert_eq!(catalog.part_cache().entry_count(tenant_hash), 1);
            assert_eq!(catalog.postings_cache().entry_count(tenant_hash), 1);
        }
        assert_eq!(catalog.part_cache().total_entries(), 3);
        assert_eq!(catalog.postings_cache().total_entries(), 3);
        assert_eq!(
            budget.reserved(),
            3 * per_tenant,
            "the evicted tenant's bytes were returned and the new tenant's charged in their \
             place, so the budget is exactly as full as before"
        );
    }

    /// Eviction ends the cache's claim on a decoded value, never a reader's:
    /// an entry a live resolve still holds an `Arc` to keeps its reservation
    /// until that `Arc` drops, so an eviction pass can empty a cache and free
    /// nothing. The retry is still exactly one, which is what stops it
    /// spinning against memory it cannot reclaim.
    ///
    /// FLIP: make `DecodedTenantCache::remove_lru` (cache.rs) skip an entry a
    /// reader still holds -- put the entry back and return `None` when
    /// `Arc::strong_count(&entry.value) > 1` -- the "do not evict what frees
    /// nothing" rule this test rejects. The pass then drops nothing, so
    /// `decoded_cache_memory_evictions()` below reads 0 instead of 1 and
    /// `part_cache().total_entries()` reads 1 instead of 0.
    #[tokio::test]
    async fn an_evicted_entry_stays_charged_while_a_reader_holds_it() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let holder = TenantHash([0x51; 16]);
        let newcomer = TenantHash([0x52; 16]);
        let held = fold_one_part_for(&store, holder, sealed_hour, 1).await;
        let arriving = fold_one_part_for(&store, newcomer, sealed_hour, 1).await;

        // Room for exactly one decoded part.
        let budget = Arc::new(ravel_memory::MemoryBudget::new(held));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        catalog
            .resolve(&holder, Signal::Metrics, range, &[], now_ns)
            .await
            .expect("the holder resolves within the budget");
        assert_eq!(budget.reserved(), held);

        // A live reader of the cached part, standing in for a resolve still
        // holding its `Arc` when the eviction pass runs.
        let part_key = fixture_part_key(&store, holder).await;
        let live = catalog
            .part_cache()
            .get(&holder, &part_key, &QueryAccounting::new())
            .expect("the holder's part is cached");

        let err = catalog
            .resolve(&newcomer, Signal::Metrics, range, &[], now_ns)
            .await
            .expect_err("no memory can be reclaimed while the reader holds the only entry");
        match err {
            CatalogError::MemoryExhausted(exhausted) => {
                assert_eq!(exhausted.requested, arriving);
                assert_eq!(
                    exhausted.reserved, held,
                    "the evicted entry is still charged: the reader holds it"
                );
                assert_eq!(exhausted.limit, held);
            }
            other => panic!("expected CatalogError::MemoryExhausted, got {other:?}"),
        }
        assert_eq!(catalog.decoded_cache_memory_evictions(), 1);
        assert_eq!(catalog.decode_reserve_retries(), 1, "one retry, not a spin");
        assert_eq!(
            catalog.part_cache().total_entries(),
            0,
            "the pass dropped the entry even though it could not free its bytes"
        );
        assert_eq!(budget.reserved(), held, "still charged, to the live reader");

        drop(live);
        assert_eq!(
            budget.reserved(),
            0,
            "the reservation is released when the last Arc drops, not when the cache \
             forgets the entry"
        );
        let snapshot = catalog
            .resolve(&newcomer, Signal::Metrics, range, &[], now_ns)
            .await
            .expect("the freed budget admits the newcomer");
        assert_eq!(snapshot.segments.len(), 1);
        assert_eq!(budget.reserved(), arriving);
    }

    /// ADR-3326 decision 4, pressure-evictor amendment (issue #4015):
    /// `Catalog::evict_decoded_for_pressure` gives memory back to ANOTHER
    /// consumer's refused reservation, not this catalog's own. It evicts
    /// least-recently-used across every tenant until `want` bytes are freed,
    /// and evicts nothing when `want` exceeds every cached entry's bytes
    /// together, on a catalog whose own budget has room (the default,
    /// unlimited one) and with no decoded-cache byte bound set.
    ///
    /// An implementation that evicts until the budget's reservation fits,
    /// as `evict_until_fits` does, evicts nothing here and returns 0. One
    /// that returns the entry count fails the exact-bytes assertion, and one
    /// that evicts the most recent entry first fails the eviction count.
    #[tokio::test]
    async fn evict_for_pressure_frees_lru_entries_until_want_is_covered() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let tenants: Vec<TenantHash> = (0..3u8).map(|i| TenantHash([0x70 + i; 16])).collect();

        let mut sizes = Vec::new();
        for (i, tenant_hash) in tenants.iter().enumerate() {
            let part_len = fold_one_part_for(&store, *tenant_hash, sealed_hour, i as u64 + 1).await;
            sizes.push(part_len);
        }
        assert!(
            sizes[0] < sizes[1] && sizes[1] < sizes[2],
            "the fixture's segment counts must give three distinct, increasing part sizes: \
             {sizes:?}"
        );

        // No budget configured: the default catalog, so any wrong
        // implementation that leans on the budget's own reservation (W1)
        // has nothing to react to.
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        for tenant_hash in &tenants {
            catalog
                .resolve(tenant_hash, Signal::Metrics, range, &[], now_ns)
                .await
                .expect("resolve fills the part cache");
        }
        assert_eq!(catalog.part_cache().total_entries(), 3);
        let total: u64 = sizes.iter().sum();
        assert_eq!(catalog.decoded_part_cache_reserved_bytes(), total);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);

        // tenants[0] was resolved first and is the least-recently-used
        // entry, and also (by construction) the smallest.
        let want = sizes[0] + 1;
        let freed = catalog.evict_decoded_for_pressure(want);
        assert_eq!(
            freed,
            sizes[0] + sizes[1],
            "one entry's bytes do not cover want, so the pass must take a second"
        );
        assert_eq!(
            catalog.decoded_part_cache_reserved_bytes(),
            sizes[2],
            "only the coldest two entries are released"
        );
        assert_eq!(catalog.decoded_cache_memory_evictions(), 2);
        assert_eq!(catalog.part_cache().entry_count(&tenants[0]), 0);
        assert_eq!(catalog.part_cache().entry_count(&tenants[1]), 0);
        assert_eq!(
            catalog.part_cache().entry_count(&tenants[2]),
            1,
            "the most-recently-used entry stays"
        );

        // A want above everything held cannot be covered, so the pass
        // leaves the caches intact; a want of exactly what is held empties
        // them and returns that total.
        let remaining = sizes[2];
        assert_eq!(catalog.evict_decoded_for_pressure(remaining + 1), 0);
        assert_eq!(catalog.decoded_part_cache_reserved_bytes(), remaining);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 2);
        let freed_rest = catalog.evict_decoded_for_pressure(remaining);
        assert_eq!(freed_rest, remaining);
        assert_eq!(catalog.decoded_part_cache_reserved_bytes(), 0);
        assert_eq!(catalog.part_cache().total_entries(), 0);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 3);

        // A third call against empty caches frees nothing and evicts
        // nothing more.
        assert_eq!(catalog.evict_decoded_for_pressure(1), 0);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 3);
    }

    /// Registers on `budget` what the server's pressure evictor reduces to
    /// with no decoded column-block cache attached: slack 0, and
    /// `Catalog::evict_decoded_for_pressure` asked for the whole `want`.
    /// Returns the freed bytes each call reported, in call order.
    fn register_catalog_pressure_evictor(
        budget: &ravel_memory::MemoryBudget,
        catalog: &Arc<Catalog>,
    ) -> Arc<parking_lot::Mutex<Vec<u64>>> {
        let reported = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = Arc::clone(&reported);
        let weak = Arc::downgrade(catalog);
        let registered = budget.register_evictor(
            Box::new(move |want, _cause| {
                let freed = weak
                    .upgrade()
                    .map_or(0, |catalog| catalog.evict_decoded_for_pressure(want));
                log.lock().push(freed);
                freed
            }),
            0,
        );
        assert!(registered.is_ok(), "the budget had no evictor yet");
        reported
    }

    const HELD_FIXTURE_HOUR: u32 = 500_000;
    const HELD_FIXTURE_TENANT: TenantHash = TenantHash([0x91; 16]);

    /// One folded part for [`HELD_FIXTURE_TENANT`]; returns the store and
    /// the part's declared length, which is its reservation bytes.
    async fn held_part_fixture() -> (Arc<MemoryStore>, u64) {
        let store = Arc::new(MemoryStore::new());
        let part = fold_one_part_for(&store, HELD_FIXTURE_TENANT, HELD_FIXTURE_HOUR, 2).await;
        (store, part)
    }

    /// A catalog charging `budget` whose part cache holds the fixture's one
    /// part, `part` bytes, and a live handle to that cached part standing in
    /// for a resolve still holding it.
    async fn catalog_with_a_held_part(
        store: &Arc<MemoryStore>,
        budget: &Arc<ravel_memory::MemoryBudget>,
        part: u64,
    ) -> (Arc<Catalog>, Arc<crate::charged::ChargedPart>) {
        let catalog = Arc::new(
            Catalog::new(store.clone(), config(1))
                .expect("catalog")
                .with_memory_budget(budget.clone()),
        );
        catalog
            .resolve(
                &HELD_FIXTURE_TENANT,
                Signal::Metrics,
                sealed_hour_range(HELD_FIXTURE_HOUR),
                &[],
                fold_now_ns(HELD_FIXTURE_HOUR),
            )
            .await
            .expect("the fixture tenant resolves within the budget");
        assert_eq!(budget.reserved(), part);
        assert_eq!(catalog.part_cache().total_entries(), 1);
        let part_key = fixture_part_key(store, HELD_FIXTURE_TENANT).await;
        let live = catalog
            .part_cache()
            .get(&HELD_FIXTURE_TENANT, &part_key, &QueryAccounting::new())
            .expect("the fixture's part is cached");
        (catalog, live)
    }

    /// Issue #4015 review: a host-memory gate refusal is admitted by the
    /// budget when the evictor reports at least the gate's shortfall freed,
    /// so `Catalog::evict_decoded_for_pressure` must not report the bytes of
    /// an entry a reader still holds. Here the only cached entry is held and
    /// its bytes would exactly cover the shortfall: the evictor reports 0,
    /// the entry stays cached, and the refusal stands. Once the reader lets
    /// go, the same refusal frees exactly that entry's bytes and is admitted.
    ///
    /// FLIP: in `DecodedTenantCache::unheld_by_use` (cache.rs), drop the
    /// `Arc::strong_count(&entry.value) == 1` filter so the pressure pass
    /// takes held entries too. The held entry is dropped and its bytes
    /// reported, so `try_reserve(1)` is admitted and the `expect_err` below
    /// panics.
    #[tokio::test]
    async fn a_held_entry_frees_nothing_for_a_host_memory_refusal() {
        let (store, part) = held_part_fixture().await;
        assert!(part > 1, "the shortfall below must be above one byte");
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 30));
        let (catalog, live) = catalog_with_a_held_part(&store, &budget, part).await;
        let reported = register_catalog_pressure_evictor(&budget, &catalog);

        // A refused `try_reserve(1)` under this gate has a shortfall of
        // `floor - available + 1`, which is `part`.
        budget.set_host_memory_gate(false, 0, part - 1);
        let refusal = budget
            .try_reserve(1)
            .expect_err("a held entry frees no host memory, so the gate's refusal stands");
        assert_eq!(
            refusal.cause,
            ravel_memory::ExhaustionCause::HostMemory {
                available: 0,
                floor: part - 1,
            }
        );
        assert_eq!(
            *reported.lock(),
            vec![0],
            "the held entry counts as nothing"
        );
        assert_eq!(
            catalog.part_cache().total_entries(),
            1,
            "a held entry stays cached"
        );
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
        assert_eq!(budget.reserved(), part);

        drop(live);
        budget
            .try_reserve(1)
            .expect("the unheld entry frees the gate's whole shortfall");
        assert_eq!(*reported.lock(), vec![0, part], "exactly the entry's bytes");
        assert_eq!(catalog.part_cache().total_entries(), 0);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 1);
        assert_eq!(budget.reserved(), 1, "the entry's reservation came back");
        budget.release(1);
    }

    /// The same held entry under an accounted refusal: the evictor reports 0,
    /// leaves the entry cached and counts nothing, and the refusal stands
    /// with the ledger unchanged.
    ///
    /// FLIP: the one in
    /// `a_held_entry_frees_nothing_for_a_host_memory_refusal`. The refusal
    /// still stands (the held reservation is still on the ledger), but the
    /// evictor reports `part` and the `reported` assertion fails.
    #[tokio::test]
    async fn a_held_entry_frees_nothing_for_an_accounted_refusal() {
        let (store, part) = held_part_fixture().await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(part));
        let (catalog, live) = catalog_with_a_held_part(&store, &budget, part).await;
        let reported = register_catalog_pressure_evictor(&budget, &catalog);

        let refusal = budget
            .try_reserve(1)
            .expect_err("the held entry keeps the whole limit reserved");
        assert_eq!(refusal.cause, ravel_memory::ExhaustionCause::Accounted);
        assert_eq!(refusal.reserved, part);
        assert_eq!(
            *reported.lock(),
            vec![0],
            "the held entry counts as nothing"
        );
        assert_eq!(budget.reserved(), part, "the ledger is unchanged");
        assert_eq!(catalog.part_cache().total_entries(), 1);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
        drop(live);
    }

    /// A pressure pass walks past a held least-recently-used entry to the
    /// next one no reader holds, drops that one, and leaves the held entry
    /// cached.
    ///
    /// FLIP: in `DecodedTenantCache::unheld_by_use` (cache.rs), yield every
    /// entry whether held or not, with 0 reserved bytes for a held one. The
    /// pass then drops the held least-recently-used entry first, so
    /// `entry_count(&tenants[0])` reads 0, not 1.
    #[tokio::test]
    async fn a_pressure_pass_skips_a_held_entry_and_takes_the_next_unheld_one() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let tenants = [TenantHash([0xa1; 16]), TenantHash([0xa2; 16])];
        let mut sizes = Vec::new();
        for (i, tenant_hash) in tenants.iter().enumerate() {
            sizes.push(fold_one_part_for(&store, *tenant_hash, sealed_hour, i as u64 + 1).await);
        }
        let budget = Arc::new(ravel_memory::MemoryBudget::new(1 << 30));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        for tenant_hash in &tenants {
            catalog
                .resolve(tenant_hash, Signal::Metrics, range, &[], now_ns)
                .await
                .expect("resolve fills the part cache");
        }
        assert_eq!(budget.reserved(), sizes[0] + sizes[1]);
        // `get` refreshes recency, so tenant 1's entry is touched after the
        // handle to tenant 0's is taken: tenant 0's stays the
        // least-recently-used entry, and it is the held one.
        let coldest_key = fixture_part_key(&store, tenants[0]).await;
        let live = catalog
            .part_cache()
            .get(&tenants[0], &coldest_key, &QueryAccounting::new())
            .expect("tenant 0's part is cached");
        let warm_key = fixture_part_key(&store, tenants[1]).await;
        let touched = catalog
            .part_cache()
            .get(&tenants[1], &warm_key, &QueryAccounting::new())
            .expect("tenant 1's part is cached");
        drop(touched);

        assert_eq!(catalog.evict_decoded_for_pressure(1), sizes[1]);
        assert_eq!(
            catalog.part_cache().entry_count(&tenants[0]),
            1,
            "the held entry stays cached"
        );
        assert_eq!(catalog.part_cache().entry_count(&tenants[1]), 0);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 1);
        assert_eq!(budget.reserved(), sizes[0], "the unheld entry came back");
        assert_eq!(
            catalog.evict_decoded_for_pressure(1),
            0,
            "only a held entry remains"
        );
        assert_eq!(catalog.decoded_cache_memory_evictions(), 1);
        drop(live);
    }

    /// A decode no budget could ever admit fails on its FIRST refusal, with no
    /// eviction pass and no retry: nothing the caches could give back would
    /// make a part larger than the whole limit fit, so a pass would flush
    /// every tenant's decoded entries on each such query and still refuse.
    ///
    /// FLIP: drop both early returns from `Catalog::reserve_decoded`
    /// (catalog.rs), `want > limit` and the `reserved - held + want > limit`
    /// one that also covers this case, and the pass runs anyway: the
    /// small tenant's cached part is evicted, so
    /// `decoded_cache_memory_evictions()` and `decode_reserve_retries()` below
    /// read 1 instead of 0, `part_cache().total_entries()` reads 0 instead of
    /// 1, and the refusal reports `reserved` 0 instead of the cached part's
    /// bytes.
    #[tokio::test]
    async fn a_decode_larger_than_the_budget_fails_without_evicting() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let small = TenantHash([0x61; 16]);
        let oversized = TenantHash([0x62; 16]);
        let small_len = fold_one_part_for(&store, small, sealed_hour, 1).await;
        let oversized_len = fold_one_part_for(&store, oversized, sealed_hour, 8).await;
        assert!(
            oversized_len > small_len,
            "the second tenant's part must not fit a budget sized for the first: \
             {oversized_len} vs {small_len}"
        );

        let budget = Arc::new(ravel_memory::MemoryBudget::new(small_len));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        catalog
            .resolve(&small, Signal::Metrics, range, &[], now_ns)
            .await
            .expect("the small tenant resolves within the budget");
        assert_eq!(catalog.part_cache().total_entries(), 1);

        let err = catalog
            .resolve(&oversized, Signal::Metrics, range, &[], now_ns)
            .await
            .expect_err("a part larger than the whole budget can never be admitted");
        match err {
            CatalogError::MemoryExhausted(exhausted) => {
                assert_eq!(exhausted.requested, oversized_len);
                assert_eq!(
                    exhausted.reserved, small_len,
                    "the first refusal, reported while the small tenant's part is still cached"
                );
                assert_eq!(exhausted.limit, small_len);
            }
            other => panic!("expected CatalogError::MemoryExhausted, got {other:?}"),
        }
        assert_eq!(
            catalog.decoded_cache_memory_evictions(),
            0,
            "no eviction pass: no amount of eviction admits a part larger than the limit"
        );
        assert_eq!(
            catalog.decode_reserve_retries(),
            0,
            "and so nothing to retry: the first refusal is the answer"
        );
        assert_eq!(
            catalog.part_cache().total_entries(),
            1,
            "the unrelated tenant's cached part survives the refusal"
        );
        assert_eq!(budget.reserved(), small_len);
    }

    /// A decode declaring more than its ceiling is charged 0, and on a budget
    /// a `reserve_unchecked` caller pushed over its limit even 0 bytes are
    /// refused. Cached entries hold reservations on that same budget, so
    /// evicting them can bring it back within its limit, after which the
    /// 0-byte retry succeeds and the decoder's own refusal decides the
    /// outcome (ADR-1702 decision 6).
    ///
    /// Two tenants' parts are cached and the excess is one byte, so evicting
    /// either part admits the charge: the pass stops after one eviction and
    /// leaves the other part cached, rather than emptying the caches.
    ///
    /// FLIP: make `DecodedCaches::evict_until_fits` (cache.rs) loop while
    /// `budget.limit().saturating_sub(budget.reserved()) < want` again, or
    /// return early from `Catalog::reserve_decoded` when `want == 0`, and the
    /// 0-byte reservation below is refused instead of admitted. Make the pass
    /// evict until both caches are empty and the eviction count reads 2.
    #[tokio::test]
    async fn a_zero_charge_over_the_limit_evicts_until_the_budget_admits_it() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let first = TenantHash([0x63; 16]);
        let second = TenantHash([0x66; 16]);
        let first_len = fold_one_part_for(&store, first, sealed_hour, 1).await;
        let second_len = fold_one_part_for(&store, second, sealed_hour, 1).await;
        let cached_len = first_len + second_len;

        let budget = Arc::new(ravel_memory::MemoryBudget::new(cached_len));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        for tenant in [&first, &second] {
            catalog
                .resolve(tenant, Signal::Metrics, range, &[], now_ns)
                .await
                .expect("each tenant resolves within the budget");
        }
        assert_eq!(catalog.part_cache().total_entries(), 2);
        assert_eq!(budget.reserved(), cached_len);

        budget.reserve_unchecked(1);
        assert_eq!(
            budget.reserved(),
            cached_len + 1,
            "the budget is over its limit"
        );

        const CEILING: u64 = 4_096;
        let reservation = catalog
            .reserve_decoded(CEILING + 1, CEILING)
            .expect("evicting one cached part brings the budget within its limit");
        assert_eq!(reservation.size(), 0, "an over-ceiling decode is charged 0");
        assert_eq!(
            catalog.decode_reserve_retries(),
            1,
            "one refusal, one eviction pass, one retry"
        );
        assert_eq!(
            catalog.decoded_cache_memory_evictions(),
            1,
            "the pass stopped as soon as the budget admitted the charge"
        );
        assert_eq!(catalog.part_cache().total_entries(), 1);
        let reserved = budget.reserved();
        assert!(
            reserved == first_len + 1 || reserved == second_len + 1,
            "one part and the one-byte excess stay reserved: {reserved}"
        );
        drop(reservation);
        budget.release(1);
        assert!(budget.reserved() == first_len || budget.reserved() == second_len);
    }

    /// When the over-limit bytes are held by a `reserve_unchecked` the caches
    /// do not own, larger than everything cached, eviction cannot bring the
    /// budget within its limit: no pass runs, no retry is counted, both cached
    /// parts survive, and the first refusal is the answer.
    ///
    /// FLIP: drop the `reserved - held + want > limit` early return from
    /// `Catalog::reserve_decoded` (catalog.rs) and the pass empties both
    /// caches for a retry that is refused anyway: the refusal below reports
    /// `reserved` equal to `foreign` alone, `decode_reserve_retries()` reads 1
    /// and `decoded_cache_memory_evictions()` 2.
    #[tokio::test]
    async fn a_zero_charge_over_the_limit_is_refused_when_eviction_cannot_help() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let first = TenantHash([0x64; 16]);
        let second = TenantHash([0x65; 16]);
        let first_len = fold_one_part_for(&store, first, sealed_hour, 1).await;
        let second_len = fold_one_part_for(&store, second, sealed_hour, 1).await;
        let cached_len = first_len + second_len;

        let budget = Arc::new(ravel_memory::MemoryBudget::new(cached_len));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        for tenant in [&first, &second] {
            catalog
                .resolve(tenant, Signal::Metrics, range, &[], now_ns)
                .await
                .expect("each tenant resolves within the budget");
        }
        assert_eq!(catalog.part_cache().total_entries(), 2);
        assert_eq!(budget.reserved(), cached_len);

        let foreign = cached_len + 1;
        budget.reserve_unchecked(foreign);

        const CEILING: u64 = 4_096;
        let err = catalog
            .reserve_decoded(CEILING + 1, CEILING)
            .expect_err("the foreign reservation alone keeps the budget over its limit");
        assert_eq!(
            err,
            ravel_memory::MemoryExhausted {
                requested: 0,
                reserved: cached_len + foreign,
                limit: cached_len,
                cause: ravel_memory::ExhaustionCause::Accounted,
            },
            "the first refusal, reported with both cached parts still reserved"
        );
        assert_eq!(catalog.decode_reserve_retries(), 0);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
        assert_eq!(catalog.part_cache().entry_count(&first), 1);
        assert_eq!(catalog.part_cache().entry_count(&second), 1);
        budget.release(foreign);
        assert_eq!(budget.reserved(), cached_len);
    }

    /// ADR-2633 task 4 (issue #2732): a decode charge the host-memory gate
    /// refuses runs no eviction pass and is not retried. Two tenants' parts
    /// fill the budget exactly; with the gate closed, a one-byte charge the
    /// ledger could admit after one eviction is refused with the
    /// `HostMemory` cause, `decode_reserve_retries` stays 0, no entry is
    /// evicted, and both parts stay cached. Reopening the gate and repeating
    /// the same charge takes the accounted path: the pass runs, one entry
    /// goes, the retry is counted once, and the charge is admitted.
    ///
    /// FLIP: drop the `HostMemory` early return from `Catalog::reserve_decoded`
    /// (catalog.rs). The gate-closed charge then runs the pass before its
    /// retry is refused again by the gate: the first `assert_eq` fails with
    /// the refusal's `reserved` at one part's bytes against both parts'
    /// (the pass evicted the first tenant's part), and past it
    /// `decode_reserve_retries()` reads 1 against the expected 0.
    #[tokio::test]
    async fn a_host_memory_decode_refusal_runs_no_eviction_pass() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let first = TenantHash([0x66; 16]);
        let second = TenantHash([0x67; 16]);
        let first_len = fold_one_part_for(&store, first, sealed_hour, 1).await;
        let second_len = fold_one_part_for(&store, second, sealed_hour, 1).await;
        let cached_len = first_len + second_len;

        let budget = Arc::new(ravel_memory::MemoryBudget::new(cached_len));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        for tenant in [&first, &second] {
            catalog
                .resolve(tenant, Signal::Metrics, range, &[], now_ns)
                .await
                .expect("each tenant resolves within the budget");
        }
        assert_eq!(catalog.part_cache().total_entries(), 2);
        assert_eq!(budget.reserved(), cached_len);

        // Host available memory below the floor: the gate is closed.
        budget.set_host_memory_gate(false, 0, 1);
        const CEILING: u64 = 4_096;
        let err = catalog
            .reserve_decoded(1, CEILING)
            .expect_err("a closed gate refuses a one-byte decode charge");
        assert_eq!(
            err,
            ravel_memory::MemoryExhausted {
                requested: 1,
                reserved: cached_len,
                limit: cached_len,
                cause: ravel_memory::ExhaustionCause::HostMemory {
                    available: 0,
                    floor: 1,
                },
            },
            "the gate's own refusal, with the ledger untouched"
        );
        assert_eq!(
            catalog.decode_reserve_retries(),
            0,
            "a host-memory refusal runs no eviction pass and no retry"
        );
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
        assert_eq!(catalog.part_cache().entry_count(&first), 1);
        assert_eq!(catalog.part_cache().entry_count(&second), 1);
        assert_eq!(budget.gate_refusals(), 1);
        assert_eq!(budget.accounted_refusals(), 0);

        // The same charge with the gate open is an accounted refusal, and
        // that class keeps the pass and the single retry.
        budget.set_host_memory_gate(true, 1, 1);
        let reservation = catalog
            .reserve_decoded(1, CEILING)
            .expect("one evicted part makes room for a one-byte charge");
        assert_eq!(reservation.size(), 1);
        assert_eq!(
            catalog.decode_reserve_retries(),
            1,
            "the accounted refusal ran the pass and retried once"
        );
        assert_eq!(catalog.decoded_cache_memory_evictions(), 1);
        assert_eq!(catalog.part_cache().entry_count(&first), 0);
        assert_eq!(catalog.part_cache().entry_count(&second), 1);
        assert_eq!(budget.accounted_refusals(), 1);
        drop(reservation);
    }

    /// Issue #2108: on a finite budget shared with other holders, a decode
    /// larger than what the decoded caches hold but within the limit is
    /// refused without an eviction pass when the other holders own the rest:
    /// evicting every cached entry could not admit it.
    ///
    /// FLIP: drop the `reserved - held + want > limit` early return from
    /// `Catalog::reserve_decoded` (catalog.rs) and the pass evicts the small
    /// tenant's part before the retry is refused: the refusal below reports
    /// `reserved` equal to `foreign` alone, `decoded_cache_memory_evictions()`
    /// reads 1, `decode_reserve_retries()` 1, and the small tenant's entry
    /// count 0.
    #[tokio::test]
    async fn a_decode_the_caches_cannot_make_room_for_evicts_nothing() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let small = TenantHash([0x67; 16]);
        let large = TenantHash([0x68; 16]);
        let small_len = fold_one_part_for(&store, small, sealed_hour, 1).await;
        let large_len = fold_one_part_for(&store, large, sealed_hour, 8).await;
        assert!(
            large_len > small_len + 1,
            "the large part must exceed what the caches will hold: {large_len} vs {small_len}"
        );

        // The large part fits the limit, so the whole-limit shortcut does not
        // decide this; what decides it is the other holder's share.
        let limit = small_len + large_len;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        catalog
            .resolve(&small, Signal::Metrics, range, &[], now_ns)
            .await
            .expect("the small tenant resolves within the budget");
        assert_eq!(catalog.part_cache().total_entries(), 1);
        assert_eq!(catalog.decoded.reserved_bytes(), small_len);

        // Another holder of the shared budget (SQL, a fetcher, a live reader).
        let foreign = small_len + 1;
        let other_holder = budget.reserve(foreign).expect("the other holder fits");
        assert_eq!(budget.reserved(), small_len + foreign);

        let err = catalog
            .resolve(&large, Signal::Metrics, range, &[], now_ns)
            .await
            .expect_err("the other holder's share leaves no room the caches could make");
        match err {
            CatalogError::MemoryExhausted(exhausted) => {
                assert_eq!(
                    exhausted,
                    ravel_memory::MemoryExhausted {
                        requested: large_len,
                        reserved: small_len + foreign,
                        limit,
                        cause: ravel_memory::ExhaustionCause::Accounted,
                    },
                    "the first refusal, with the small tenant's part still cached"
                );
            }
            other => panic!("expected CatalogError::MemoryExhausted, got {other:?}"),
        }
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
        assert_eq!(catalog.decode_reserve_retries(), 0);
        assert_eq!(catalog.part_cache().entry_count(&small), 1);
        assert_eq!(catalog.part_cache().total_entries(), 1);
        drop(other_holder);
        assert_eq!(budget.reserved(), small_len);
    }

    /// When the caches do hold enough, the pass still runs and evicts only
    /// what the charge needs: of two cached parts, the least-recently-used one
    /// goes, the retry admits the new decode, and the other part survives.
    ///
    /// FLIP: make the new early return in `Catalog::reserve_decoded`
    /// (catalog.rs) ignore the caches' share, testing
    /// `self.memory_budget.reserved()` instead of `held_outside_caches`, and
    /// the pass never runs: the third tenant's resolve fails its `expect`
    /// with `MemoryExhausted`. Make `DecodedCaches::evict_until_fits`
    /// (cache.rs) evict until both caches are empty and the eviction count
    /// reads 2 and the second tenant's entry count 0.
    #[tokio::test]
    async fn a_decode_the_caches_can_make_room_for_evicts_only_what_it_needs() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let first = TenantHash([0x69; 16]);
        let second = TenantHash([0x6a; 16]);
        let third = TenantHash([0x6b; 16]);
        let lens = [
            fold_one_part_for(&store, first, sealed_hour, 1).await,
            fold_one_part_for(&store, second, sealed_hour, 1).await,
            fold_one_part_for(&store, third, sealed_hour, 1).await,
        ];
        let part_len = lens[0];
        assert!(
            lens.iter().all(|len| *len == part_len),
            "the fixture charges every tenant the same, so the arithmetic is exact: {lens:?}"
        );

        // Two cached parts plus another holder's share fill the budget.
        let foreign = 5;
        let limit = 2 * part_len + foreign;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        for tenant in [&first, &second] {
            catalog
                .resolve(tenant, Signal::Metrics, range, &[], now_ns)
                .await
                .expect("each tenant resolves within the budget");
        }
        let other_holder = budget.reserve(foreign).expect("the other holder fits");
        assert_eq!(budget.reserved(), limit);
        assert_eq!(catalog.decoded.reserved_bytes(), 2 * part_len);

        let snapshot = catalog
            .resolve(&third, Signal::Metrics, range, &[], now_ns)
            .await
            .expect("evicting one cached part admits the third tenant's decode");
        assert_eq!(snapshot.segments.len(), 1);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 1);
        assert_eq!(catalog.decode_reserve_retries(), 1);
        assert_eq!(catalog.part_cache().entry_count(&first), 0);
        assert_eq!(catalog.part_cache().entry_count(&second), 1);
        assert_eq!(catalog.part_cache().entry_count(&third), 1);
        assert_eq!(catalog.decoded.reserved_bytes(), 2 * part_len);
        assert_eq!(budget.reserved(), limit);
        drop(other_holder);
    }

    /// The skip test admits exactly what `try_reserve` admits: when the bytes
    /// held outside the caches plus the charge equal the limit, the pass
    /// runs, evicts the one cached part, and the retry admits the decode.
    ///
    /// FLIP: change `total > limit` in `Catalog::reserve_decoded` to
    /// `total >= limit` and the pass is skipped: the second tenant's resolve
    /// fails its `expect` with `MemoryExhausted`.
    #[tokio::test]
    async fn a_decode_that_fits_exactly_once_the_caches_empty_runs_the_pass() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let now_ns = fold_now_ns(sealed_hour);
        let range = sealed_hour_range(sealed_hour);
        let first = TenantHash([0x6c; 16]);
        let second = TenantHash([0x6d; 16]);
        let lens = [
            fold_one_part_for(&store, first, sealed_hour, 1).await,
            fold_one_part_for(&store, second, sealed_hour, 1).await,
        ];
        let part_len = lens[0];
        assert!(
            lens.iter().all(|len| *len == part_len),
            "the fixture charges every tenant the same, so the arithmetic is exact: {lens:?}"
        );

        // One cached part plus another holder's share fill the budget, and
        // the other holder's share plus one part is exactly the limit.
        let foreign = 5;
        let limit = part_len + foreign;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        catalog
            .resolve(&first, Signal::Metrics, range, &[], now_ns)
            .await
            .expect("the first tenant resolves within the budget");
        let other_holder = budget.reserve(foreign).expect("the other holder fits");
        assert_eq!(budget.reserved(), limit);
        assert_eq!(catalog.decoded.reserved_bytes(), part_len);

        let snapshot = catalog
            .resolve(&second, Signal::Metrics, range, &[], now_ns)
            .await
            .expect("evicting the one cached part admits a charge that fits exactly");
        assert_eq!(snapshot.segments.len(), 1);
        assert_eq!(catalog.decoded_cache_memory_evictions(), 1);
        assert_eq!(catalog.decode_reserve_retries(), 1);
        assert_eq!(catalog.part_cache().entry_count(&first), 0);
        assert_eq!(catalog.part_cache().entry_count(&second), 1);
        assert_eq!(budget.reserved(), limit);
        drop(other_holder);
    }

    /// The declared `body_uncompressed_len` of the one-segment, one-column v3
    /// object [`install_stats`] writes: length-delimited protobuf, so a fixed
    /// figure for a fixed fixture.
    const COLUMN_STATS_DECLARED_BODY_LEN: u64 = 75;

    /// A column-statistics object's segment is charged before it is read: a
    /// budget with no room for it leaves the part uncovered rather than
    /// decoding uncharged, and the query scans it (issue #3244). The skip is
    /// counted on its own counter, not as a decode refusal, since the object
    /// itself was never judged.
    ///
    /// FLIP: restore `Ok(Err(refusal)) => return Err(refusal.into())` in
    /// `fetch_stats_object` and the `expect` below panics on the propagated
    /// budget error; count the skip under `column_stats_decode_refusals` and
    /// the refusal-count assertion fails.
    #[tokio::test]
    async fn column_stats_decode_reserves_its_output() {
        let store = Arc::new(MemoryStore::new());
        let declared =
            install_logs_stats(&store, *blake3::hash(b"part-reserve").as_bytes(), 1).await;
        assert_eq!(declared, COLUMN_STATS_DECLARED_BODY_LEN);
        let budget = Arc::new(ravel_memory::MemoryBudget::new(0));
        let catalog = Catalog::new(store.clone(), config(8))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("a stats object that does not fit the budget leaves its part uncovered");
        assert!(loaded.is_none(), "the one part is uncovered: {loaded:?}");
        assert_eq!(catalog.column_stats_budget_skips(), 1);
        assert_eq!(catalog.column_stats_decode_refusals(), 0);
        assert_eq!(budget.reserved(), 0);
    }

    /// Issue #2107. A column-statistics decode is charged against the same
    /// process budget the decoded part and postings caches hold, so a refusal
    /// must take the same evict-then-retry pass the part and postings decodes
    /// take. Reserved against the bare budget it did not: the load was refused
    /// while cached decoded parts held memory an eviction would have handed
    /// straight back.
    ///
    /// FLIP: make the `DecodeReserver` impl for `Catalog` (catalog.rs) call
    /// `crate::charged::reserve_decoded(&self.memory_budget, declared,
    /// ceiling)`, the bare-budget reservation this replaced. Nothing is then
    /// evicted, and the `expect` below panics with "the caches must give
    /// memory back to a column-statistics decode".
    #[tokio::test]
    async fn a_column_stats_load_makes_the_caches_give_memory_back() {
        let store = Arc::new(MemoryStore::new());
        let sealed_hour = 500_000u32;
        let holder = TenantHash([0x71; 16]);
        let part_len = fold_one_part_for(&store, holder, sealed_hour, 8).await;
        let declared =
            install_logs_stats(&store, *blake3::hash(b"part-cstat-evict").as_bytes(), 1).await;
        assert!(
            part_len >= declared,
            "the cached part must be worth at least the stats body, so dropping it is enough: \
             {part_len} vs {declared}"
        );

        // Room for exactly the holding tenant's decoded part: the statistics
        // body fits only once the part cache gives that part back.
        let budget = Arc::new(ravel_memory::MemoryBudget::new(part_len));
        let catalog = Catalog::new(store.clone(), config(1))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        catalog
            .resolve(
                &holder,
                Signal::Metrics,
                sealed_hour_range(sealed_hour),
                &[],
                fold_now_ns(sealed_hour),
            )
            .await
            .expect("the holding tenant resolves within the budget");
        assert_eq!(
            budget.reserved(),
            part_len,
            "the cached decoded part holds the whole budget"
        );
        assert_eq!(catalog.part_cache().total_entries(), 1);

        let (range, now_ns) = full_window();
        let loaded = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("the caches must give memory back to a column-statistics decode")
            .expect("the fixture's one part carries statistics");
        assert_eq!(loaded_value(&loaded), 1);

        assert_eq!(
            catalog.decoded_cache_memory_evictions(),
            1,
            "exactly the one cached part, and nothing more than the load needed"
        );
        assert_eq!(catalog.part_cache().total_entries(), 0);
        assert_eq!(
            catalog.decode_reserve_retries(),
            1,
            "one refusal, one pass, one retry"
        );
        assert_eq!(
            budget.reserved(),
            0,
            "the load's own reservation is released once the merged result is built"
        );
    }

    /// Installs the default logs fixture for [`tenant`], then replaces its
    /// column-stats object with a v3 object encoded under `object_tenant` and
    /// bound to `object_part`, and re-points the HEAD's stats ref blake3 and
    /// size at it, so the load's blake3 gate passes and the header checks are
    /// what decide.
    async fn install_repointed_stats(
        store: &MemoryStore,
        object_tenant: TenantHash,
        object_part: [u8; 32],
    ) {
        let part_hash = *blake3::hash(b"part-repointed").as_bytes();
        install_logs_stats(store, part_hash, 1).await;
        let head_key = crate::fold::head_object_key(&tenant(), Signal::Logs);
        let head_bytes = store
            .get(&head_key, GetRange::Full)
            .await
            .expect("get head")
            .data;
        let mut head = crate::snapshot_format::decode_head(&head_bytes).expect("decode head");
        let stats_ref = head.parts[0]
            .column_stats
            .as_mut()
            .expect("the fixture's part carries a stats ref");

        let segments = [ravel_proto::catalog::v1::ColumnStatsSegment {
            ingest_hour_bucket: 1,
            writer_id: object_part.to_vec(),
            writer_epoch: 1,
            writer_seq: 1,
            ..Default::default()
        }];
        let stats_bytes = crate::snapshot_format::encode_column_stats_v3(
            object_tenant.0,
            signal::to_proto(Signal::Logs) as u32,
            object_part,
            &segments,
            crate::snapshot_format::DEFAULT_MAX_COLUMN_STATS_BYTES,
        )
        .expect("encode v3 column stats");
        let declared = crate::snapshot_format::decode_column_stats_header(&stats_bytes)
            .expect("the object just encoded has a readable header")
            .header
            .body_uncompressed_len;
        assert!(
            declared > 0,
            "a zero budget must be unable to hold the body"
        );
        store
            .put(
                &stats_ref.key,
                Bytes::from(stats_bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put repointed stats");
        stats_ref.blake3 = blake3::hash(&stats_bytes).as_bytes().to_vec();
        stats_ref.size = stats_bytes.len() as u64;
        store
            .put(
                &head_key,
                Bytes::from(crate::snapshot_format::encode_head(&head).expect("encode head")),
                PutOptions::default(),
            )
            .await
            .expect("put head");
    }

    /// A foreign-tenant stats object is an ADR-0050 section 2 breach and
    /// surfaces as one even when the budget has no room for its body: the
    /// tenant check runs on the peeked header, before the reservation.
    ///
    /// FLIP: move `reserve_decoded` above the header checks in
    /// `fetch_stats_object` and the load returns `Ok(None)` as a budget skip
    /// instead, failing the `expect_err`.
    #[tokio::test]
    async fn foreign_tenant_stats_under_memory_pressure_is_a_tenant_mismatch() {
        let store = Arc::new(MemoryStore::new());
        let foreign = TenantHash([0xEE; 16]);
        assert_ne!(foreign, tenant());
        install_repointed_stats(&store, foreign, *blake3::hash(b"part-repointed").as_bytes()).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(0));
        let catalog = Catalog::new(store.clone(), config(8))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        let (range, now_ns) = full_window();

        let err = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect_err("a foreign-tenant stats object fails the load");
        match err {
            column_stats_resolve::LoadColumnStatsError::TenantHashMismatch {
                expected,
                actual,
                ..
            } => {
                assert_eq!(expected, tenant().to_hex());
                assert_eq!(actual, foreign.to_hex());
            }
            other => panic!("expected LoadColumnStatsError::TenantHashMismatch, got {other:?}"),
        }
        assert_eq!(budget.reserved(), 0);
    }

    /// A stats object bound to a different part than the one naming it is a
    /// stale binding and degrades to no statistics even when the budget has
    /// no room for its body, rather than failing the load.
    ///
    /// FLIP: move `reserve_decoded` above the header checks in
    /// `fetch_stats_object` and the part is counted as a budget skip instead,
    /// failing the skip-count assertion.
    #[tokio::test]
    async fn stale_binding_stats_under_memory_pressure_degrades_to_absent() {
        let store = Arc::new(MemoryStore::new());
        install_repointed_stats(&store, tenant(), *blake3::hash(b"another-part").as_bytes()).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(0));
        let catalog = Catalog::new(store.clone(), config(8))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("a stale binding degrades rather than failing the load");
        let covered = loaded.map_or(0, |l| l.content_hash_segments().count());
        assert_eq!(covered, 0, "the stale-bound object covers nothing");
        assert_eq!(
            catalog.column_stats_budget_skips(),
            0,
            "the binding check runs before any reservation"
        );
        assert_eq!(budget.reserved(), 0);
    }

    /// Issue #3244: an object whose first segment fits the budget and whose
    /// second does not is refused mid-stream. The load leaves the part
    /// uncovered, counts one budget skip and no decode refusal, and the
    /// budget returns exactly to what a foreign holder reserved before the
    /// load: the first segment's kept bytes go back with the refusal.
    ///
    /// FLIP: count the skip under `column_stats_decode_refusals` and the
    /// counter assertions fail (0 != 1, then 1 != 0); `std::mem::forget(meter)`
    /// on the memory-refusal arm of `fetch_stats_object`'s decode closure and
    /// the final `reserved` reads the holder plus the first segment's kept
    /// bytes.
    #[tokio::test]
    async fn a_column_stats_load_refused_mid_stream_releases_what_it_reserved() {
        let store = Arc::new(MemoryStore::new());
        let mut writers = [
            *blake3::hash(b"mid-stream-1").as_bytes(),
            *blake3::hash(b"mid-stream-2").as_bytes(),
        ];
        writers.sort_unstable();
        let first = two_column_segment(writers[0], 1, 2);
        let mut second = two_column_segment(writers[1], 3, 4);
        second
            .columns
            .extend([i64_column("c", 5), i64_column("d", 6)]);
        let first_len = first.encoded_len() as u64;
        let second_len = second.encoded_len() as u64;
        assert!(first_len < second_len, "{first_len} vs {second_len}");
        let first_kept = stripped_len(&first, &[]);
        install_stats_segments(
            &store,
            tenant(),
            Signal::Logs,
            *blake3::hash(b"mid-stream-part").as_bytes(),
            &[first, second],
        )
        .await;

        // Room for the holder, the first segment's working charge and its
        // kept bytes; the second segment's working charge is larger than the
        // first's, so it is refused with the first's kept bytes still held.
        let holder_bytes = 1000;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(
            holder_bytes + first_len + first_kept,
        ));
        let holder = budget.reserve(holder_bytes).expect("the holder fits");
        let catalog = Catalog::new(store.clone(), config(8))
            .expect("catalog")
            .with_memory_budget(budget.clone());
        let (range, now_ns) = full_window();

        let loaded = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("a refusal mid-stream leaves the part uncovered");
        assert!(loaded.is_none(), "the one part is uncovered: {loaded:?}");
        assert_eq!(catalog.column_stats_budget_skips(), 1);
        assert_eq!(catalog.column_stats_decode_refusals(), 0);
        assert_eq!(budget.reserved(), holder_bytes);
        drop(holder);
    }

    /// Issue #3244: a budget refusal is per part. Of two parts, the one the
    /// budget cannot hold is left uncovered and the other still loads: the
    /// result covers exactly the fitting part, with its summaries as written,
    /// and one skip is counted. Either order of the two fetches refuses the
    /// larger part: first, its kept bytes do not fit beside its working
    /// charge; second, its working charge does not fit beside the smaller
    /// part's kept bytes.
    ///
    /// FLIP: restore `Ok(Err(refusal)) => return Err(refusal.into())` in
    /// `fetch_stats_object` and the `expect` panics on the propagated budget
    /// error, the fitting part lost with it.
    #[tokio::test]
    async fn a_budget_refusal_leaves_only_its_own_part_uncovered() {
        let store = Arc::new(MemoryStore::new());
        let refused = *blake3::hash(b"refused-part").as_bytes();
        let fitting = *blake3::hash(b"fitting-part").as_bytes();
        let installed = install_parts(
            &store,
            tenant(),
            Signal::Logs,
            &[(refused, 1 << 40, 1 << 41), (fitting, 1, 2)],
        )
        .await;
        let refused_segment = &installed[0].segment;
        let fitting_segment = &installed[1].segment;
        let limit = fitting_segment.encoded_len() as u64 + stripped_len(fitting_segment, &[]);
        assert!(
            refused_segment.encoded_len() as u64 > fitting_segment.encoded_len() as u64
                && stripped_len(refused_segment, &[]) > stripped_len(fitting_segment, &[]),
            "the refused part is the larger on both charges"
        );
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let catalog = Catalog::new(store.clone(), config(8))
            .expect("catalog")
            .with_memory_budget(budget.clone());

        let (loaded, _) = load_counting(&catalog, &ColumnStatsRequest::summary_only()).await;
        let by_part = loaded.by_content_hash();
        assert_eq!(by_part.keys().collect::<Vec<_>>(), vec![&fitting]);
        let mut expected = fitting_segment.clone();
        for column in &mut expected.columns {
            column.dictionary.clear();
        }
        assert_eq!(*by_part[&fitting], expected);
        assert_eq!(catalog.column_stats_budget_skips(), 1);
        assert_eq!(catalog.column_stats_decode_refusals(), 0);
        drop(by_part);
        drop(loaded);
        assert_eq!(budget.reserved(), 0);
    }

    /// The key and declared blake3 of the stats ref on the default tenant's
    /// logs HEAD's first part.
    async fn first_part_stats_ref(store: &MemoryStore) -> (String, [u8; 32]) {
        let head_key = crate::fold::head_object_key(&tenant(), Signal::Logs);
        let head_bytes = store
            .get(&head_key, GetRange::Full)
            .await
            .expect("get head")
            .data;
        let head = crate::snapshot_format::decode_head(&head_bytes).expect("decode head");
        let stats_ref = head.parts[0]
            .column_stats
            .as_ref()
            .expect("the fixture's part carries a stats ref");
        let blake3 = <[u8; 32]>::try_from(stats_ref.blake3.as_slice()).expect("32-byte blake3");
        (stats_ref.key.clone(), blake3)
    }

    /// Issue #3244: load one part summary-only, let `break_refetch` arrange
    /// that a refetch of its object does not load, then ask for dictionary
    /// `a`. The cached summary-only entry must come back as the part's
    /// statistics, field for field, still without `a`, and stay cached.
    /// Returns the catalog for the caller's own counter checks.
    async fn a_failed_dictionary_refetch_serves_the_cached_entry(
        budget: impl FnOnce(&InstalledPart) -> Option<u64>,
        break_refetch: impl AsyncFnOnce(&MemoryStore, &str),
    ) -> (Catalog, Option<Arc<ravel_memory::MemoryBudget>>) {
        let store = Arc::new(MemoryStore::new());
        let part = *blake3::hash(b"cached-fallback").as_bytes();
        let installed = install_parts(&store, tenant(), Signal::Logs, &[(part, 7, 9)]).await;
        let budget =
            budget(&installed[0]).map(|limit| Arc::new(ravel_memory::MemoryBudget::new(limit)));
        let mut catalog = Catalog::new(store.clone(), config(8)).expect("catalog");
        if let Some(budget) = &budget {
            catalog = catalog.with_memory_budget(Arc::clone(budget));
        }
        let (stats_key, stats_blake3) = first_part_stats_ref(&store).await;

        let (summary, _) = load_counting(&catalog, &ColumnStatsRequest::summary_only()).await;
        assert!(!summary.dictionary_loaded("a"));
        let cached = Arc::clone(&summary.parts()[0]);

        break_refetch(&store, &stats_key).await;
        let (refetched, gets) = load_counting(
            &catalog,
            &ColumnStatsRequest::summary_only().with_dictionary("a"),
        )
        .await;
        assert_eq!(
            gets, 2,
            "the entry lacks a's dictionary, so the object is fetched"
        );
        assert_eq!(refetched.parts().len(), 1);
        assert!(
            Arc::ptr_eq(&refetched.parts()[0], &cached),
            "the cached entry is returned"
        );
        let mut expected = installed[0].segment.clone();
        for column in &mut expected.columns {
            column.dictionary.clear();
        }
        assert_eq!(*refetched.by_content_hash()[&part], expected);
        assert_eq!(
            refetched.by_content_hash()[&part],
            summary.by_content_hash()[&part]
        );
        assert!(!refetched.dictionary_loaded("a"));
        let still_cached = catalog
            .column_stats_cache
            .as_ref()
            .expect("the cache is enabled")
            .get((tenant(), Signal::Logs, stats_blake3), &part)
            .expect("the entry is still cached");
        assert!(
            Arc::ptr_eq(&still_cached, &cached),
            "the cache still holds the original entry"
        );
        (catalog, budget)
    }

    /// Deliverable 3 of issue #3244, budget case: the refetch for `a` is
    /// refused when its kept bytes do not fit beside the segment's working
    /// charge. The budget fits exactly the summary load, one segment plus its
    /// summary-only kept bytes, so the refusal lands with the working charge
    /// held, and that charge must come back too.
    ///
    /// FLIP: drop the `parts.extend(cached)` after the outcome match in
    /// `load_column_stats`, or push the cached entry only on `Absent`, and
    /// the load returns `Ok(None)`, failing `load_counting`'s "stats
    /// present"; `std::mem::forget(meter)` on the memory-refusal arm of
    /// `fetch_stats_object` and `reserved` reads the working charge.
    #[tokio::test]
    async fn a_refetch_the_budget_refuses_serves_the_cached_entry() {
        let (catalog, budget) = a_failed_dictionary_refetch_serves_the_cached_entry(
            |installed| {
                Some(installed.segment.encoded_len() as u64 + stripped_len(&installed.segment, &[]))
            },
            async |_, _| {},
        )
        .await;
        assert_eq!(catalog.column_stats_budget_skips(), 1);
        assert_eq!(catalog.column_stats_decode_refusals(), 0);
        assert_eq!(budget.expect("a budget was set").reserved(), 0);
    }

    /// Deliverable 3 of issue #3244, store case: the refetch for `a` finds
    /// the object gone (a NotFound GET degrades to absent), and the cached
    /// summary-only entry still answers for the part.
    ///
    /// FLIP: drop the `parts.extend(cached)` after the outcome match in
    /// `load_column_stats` and the load returns `Ok(None)`, failing
    /// `load_counting`'s "stats present".
    #[tokio::test]
    async fn a_refetch_that_finds_no_object_serves_the_cached_entry() {
        let (catalog, _) = a_failed_dictionary_refetch_serves_the_cached_entry(
            |_| None,
            async |store, key| {
                store.delete(key).await.expect("delete the stats object");
            },
        )
        .await;
        assert_eq!(catalog.column_stats_budget_skips(), 0);
        assert_eq!(catalog.column_stats_decode_refusals(), 0);
    }

    /// [`folded_one_part_fixture`] plus a postings object bound to its part
    /// ([`install_fixture_postings`]), a logs column-stats object
    /// ([`install_logs_stats`]) and a metrics-meta record, all in one store:
    /// one unit for each catalog decode site on the read gate.
    async fn gated_decode_fixture() -> (Arc<MemoryStore>, TimeRange, i64, [u64; 4]) {
        let (store, range, now_ns, part_len) = folded_one_part_fixture().await;
        let postings_len = install_fixture_postings(&store).await;
        let stats_len =
            install_logs_stats(&store, *blake3::hash(b"part-gated").as_bytes(), 1).await;
        crate::write_metrics_meta(
            store.as_ref(),
            &tenant(),
            &[crate::MetricMetadataEntry {
                family_name: "any_metric".to_string(),
                kind: crate::MetricKind::Counter,
                help: "h".to_string(),
                unit: "u".to_string(),
                updated_unix_ns: 1,
            }],
            None,
        )
        .await
        .expect("write the metrics-meta record");
        let meta_body = store
            .get(&crate::metrics_meta_key(&tenant()), GetRange::Full)
            .await
            .expect("metrics-meta record present")
            .data;
        let meta_len = zstd::zstd_safe::get_frame_content_size(&meta_body)
            .expect("readable zstd frame")
            .expect("the writer declares the content size");
        (
            store,
            range,
            now_ns,
            [part_len, postings_len, stats_len, meta_len],
        )
    }

    /// The four catalog decode sites, in [`gated_decode_fixture`]'s order.
    const CATALOG_SITES: [ravel_cpu_gate::ReadSite; 4] = [
        ravel_cpu_gate::ReadSite::CatalogPart,
        ravel_cpu_gate::ReadSite::CatalogPostings,
        ravel_cpu_gate::ReadSite::CatalogColumnStats,
        ravel_cpu_gate::ReadSite::MetricsMeta,
    ];

    /// Everything a read does against [`gated_decode_fixture`]: a pruned
    /// metrics resolve (part and postings), a logs column-stats load and a
    /// metrics-meta serve read, each on `gate` when one is given. The
    /// metrics-meta read is the free function the query metadata cache calls;
    /// no `Catalog` method reaches it.
    async fn read_gated_fixture(
        store: &Arc<MemoryStore>,
        range: TimeRange,
        now_ns: i64,
        gate: Option<&Arc<ravel_cpu_gate::ReadGate>>,
    ) -> (
        Snapshot,
        Arc<LoadedColumnStats>,
        Vec<crate::MetricMetadataEntry>,
    ) {
        let with_gate = |catalog: Catalog| match gate {
            Some(gate) => catalog.with_read_gate(Arc::clone(gate)),
            None => catalog,
        };
        let metrics = with_gate(Catalog::new(store.clone(), config(1)).expect("catalog"));
        let snapshot = metrics
            .resolve_pruned(
                &tenant(),
                Signal::Metrics,
                range,
                &[],
                now_ns,
                Some("any_metric"),
            )
            .await
            .expect("pruned resolve");
        let logs = with_gate(Catalog::new(store.clone(), config(8)).expect("catalog"));
        let (stats_range, stats_now_ns) = full_window();
        let stats = logs
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                stats_range,
                stats_now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("column-stats load")
            .expect("the fixture part is covered");
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (meta, _version, _reservation) = crate::read_metrics_meta_for_serve_on_gate(
            store.as_ref(),
            &tenant(),
            &budget,
            gate.map(|gate| gate.as_ref()),
        )
        .await
        .expect("metrics-meta read")
        .expect("record present");
        (snapshot, stats, meta)
    }

    /// ADR-1702 follow-up task 6 acceptance: with the inline floor at 0, one
    /// read of the fixture moves `ravel_cpu_gate_jobs_total` by exactly one
    /// for each catalog site (one part, one postings object, one column-stats
    /// object, one metrics-meta body), no other read site moves, and nothing
    /// counts inline.
    ///
    /// FLIP: replace `self.read_gate()` with `None` in the `run_snapshot_decode`
    /// call of `load_one_part` (snapshot_resolve.rs) and `catalog_part` reads
    /// 0 jobs; the same in `load_snapshot_postings` for `catalog_postings`;
    /// pass `None` for the gate to `fetch_stats_object` in `load_column_stats`
    /// for `catalog_column_stats`; call `run_body_decode(None, ...)` in
    /// `read_metrics_meta_for_serve_on_gate` for `metrics_meta`.
    #[tokio::test]
    async fn catalog_resolve_decodes_through_the_read_gate() {
        let (store, range, now_ns, _lens) = gated_decode_fixture().await;
        let gate = crate::read_gate::test_support::gate(0);
        let (snapshot, _stats, _meta) =
            read_gated_fixture(&store, range, now_ns, Some(&gate)).await;
        assert_eq!(snapshot.segments.len(), 1, "the folded segment is served");

        let gate_snapshot = gate.snapshot();
        for site in gate_snapshot.sites {
            let expected_jobs = u64::from(CATALOG_SITES.contains(&site.site));
            assert_eq!(
                (site.jobs, site.inline),
                (expected_jobs, 0),
                "ravel_cpu_gate_jobs_total and ravel_cpu_gate_inline_total for site {}",
                ravel_cpu_gate::GateSite::name(site.site)
            );
        }
        assert_eq!(gate_snapshot.run_count, 4, "four jobs ran to completion");
        assert_eq!(gate_snapshot.running, 0);
        assert_eq!(gate_snapshot.abandoned, 0);
    }

    /// With the default 256 KiB floor, every fixture unit is small, so each
    /// catalog site counts exactly one inline run and no gate job.
    #[tokio::test]
    async fn catalog_decodes_below_the_default_floor_run_inline() {
        let (store, range, now_ns, lens) = gated_decode_fixture().await;
        for (site, len) in CATALOG_SITES.iter().zip(lens) {
            assert!(
                len < ravel_cpu_gate::DEFAULT_INLINE_FLOOR_BYTES,
                "{site:?} fixture unit is {len} bytes, not below the default floor"
            );
        }
        let gate = crate::read_gate::test_support::gate(ravel_cpu_gate::DEFAULT_INLINE_FLOOR_BYTES);
        read_gated_fixture(&store, range, now_ns, Some(&gate)).await;

        for site in gate.snapshot().sites {
            let expected_inline = u64::from(CATALOG_SITES.contains(&site.site));
            assert_eq!(
                (site.jobs, site.inline),
                (0, expected_inline),
                "site {}",
                ravel_cpu_gate::GateSite::name(site.site)
            );
        }
    }

    /// The gate changes where a decode runs, never what it produces: the
    /// resolved snapshot (same segments, same entries), the loaded column
    /// statistics and the metrics-meta entries are identical with no gate and
    /// with a floor-0 gate running every decode on the blocking pool.
    #[tokio::test]
    async fn catalog_resolve_result_is_identical_with_and_without_the_read_gate() {
        let (store, range, now_ns, _lens) = gated_decode_fixture().await;
        let (inline_snapshot, inline_stats, inline_meta) =
            read_gated_fixture(&store, range, now_ns, None).await;
        let gate = crate::read_gate::test_support::gate(0);
        let (gated_snapshot, gated_stats, gated_meta) =
            read_gated_fixture(&store, range, now_ns, Some(&gate)).await;

        assert_eq!(inline_snapshot.segments.len(), 1);
        assert_eq!(gated_snapshot, inline_snapshot);
        assert_eq!(
            gated_stats.by_content_hash(),
            inline_stats.by_content_hash()
        );
        assert_eq!(gated_stats.heap_bytes(), inline_stats.heap_bytes());
        assert_eq!(gated_stats.by_content_hash().len(), 1);
        assert_eq!(gated_meta, inline_meta);
        assert_eq!(gated_meta.len(), 1);
        let jobs: u64 = gate.snapshot().sites.iter().map(|s| s.jobs).sum();
        assert_eq!(jobs, 4, "the gated pass really ran on the gate");
    }

    /// A column-stats decode that fails inside its gate job comes back as the
    /// site's typed decode error: the load takes the same decode-refusal arm
    /// it takes inline (one refusal counted, the part left uncovered), after
    /// exactly one gate job.
    #[tokio::test]
    async fn a_column_stats_decode_failing_in_its_gate_job_is_a_decode_refusal() {
        let store = Arc::new(MemoryStore::new());
        install_oversized_stats(
            &store,
            tenant(),
            Signal::Logs,
            *blake3::hash(b"part-0").as_bytes(),
            &oversized_stats_key("one"),
            2_000_102_795,
        )
        .await;
        let gate = crate::read_gate::test_support::gate(0);
        let catalog = Catalog::new(store.clone(), config(8))
            .expect("catalog")
            .with_read_gate(gate.clone());
        let (range, now_ns) = full_window();
        let loaded = catalog
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("a decode refusal degrades rather than failing the load");
        assert!(loaded.is_none(), "the refused object covers nothing");
        assert_eq!(catalog.column_stats_decode_refusals(), 1);
        assert_eq!(
            crate::read_gate::test_support::counts(
                &gate,
                ravel_cpu_gate::ReadSite::CatalogColumnStats
            ),
            (1, 0),
            "the refused decode ran as one gate job"
        );
    }

    /// The substring of the WARN a cancelled column-stats gate job logs.
    const GATE_JOB_WARN: &str = "decode job on the read CPU gate failed";

    /// The substring of the WARN a panicked column-stats gate job logs.
    const GATE_PANIC_WARN: &str = "decode job panicked on the read CPU gate";

    /// Issue #2402: a column-stats decode job the read CPU gate reports as
    /// cancelled or panicked is not a refusal of the object: it leaves
    /// `column_stats_decode_refusals()` flat and does not spend the key's
    /// refusal latch, so a later genuine refusal of the same key still counts
    /// and still warns. A cancelled job warns on every occurrence; a panicked
    /// one is counted every time and warns once per key.
    ///
    /// Prove-the-test: drop the `if first` guard around the panic WARN in
    /// `note_column_stats_decode_failure` and the panic WARN count reads 2
    /// against the expected 1.
    #[test]
    fn a_failed_column_stats_gate_job_is_not_a_decode_refusal() {
        let catalog = Catalog::new(Arc::new(MemoryStore::new()), config(8)).expect("catalog");
        let (capture, _default) = WarnCapture::install();
        let key = oversized_stats_key("gate");

        for gate_err in [
            ravel_cpu_gate::CpuGateError::Panicked,
            ravel_cpu_gate::CpuGateError::Cancelled,
            ravel_cpu_gate::CpuGateError::Panicked,
            ravel_cpu_gate::CpuGateError::Cancelled,
        ] {
            catalog.note_column_stats_decode_failure(
                &tenant(),
                Signal::Logs,
                &key,
                &crate::snapshot_format::SnapshotFormatError::DecodeJob(gate_err),
            );
        }
        assert_eq!(
            capture.count_containing(GATE_JOB_WARN),
            2,
            "one WARN per cancelled job"
        );
        assert_eq!(
            capture.count_containing(GATE_PANIC_WARN),
            1,
            "one WARN per key for a panicked job"
        );
        assert_eq!(catalog.column_stats_decode_panics(), 2);
        assert_eq!(capture.count_containing(DECODE_REFUSAL_WARN), 0);
        assert_eq!(catalog.column_stats_decode_refusals(), 0);
        assert!(
            !catalog
                .warned_decode_failures
                .lock()
                .contains(&(tenant(), Signal::Logs, key.clone())),
            "a gate failure does not spend the refusal latch"
        );

        catalog.note_column_stats_decode_failure(
            &tenant(),
            Signal::Logs,
            &key,
            &crate::snapshot_format::SnapshotFormatError::ColumnStatsDecompressedTooLarge {
                declared: 2_000_102_795,
                cap: 1,
            },
        );
        assert_eq!(catalog.column_stats_decode_refusals(), 1);
        assert_eq!(
            capture.count_containing(DECODE_REFUSAL_WARN),
            1,
            "the first genuine refusal of the key still warns"
        );
        assert_eq!(catalog.column_stats_decode_panics(), 2);
        assert_eq!(capture.count_containing(GATE_JOB_WARN), 2);
        assert_eq!(capture.count_containing(GATE_PANIC_WARN), 1);
    }

    /// Issue #2402 through `load_column_stats`: a covered part whose
    /// column-stats decode fails on the read CPU gate is left uncovered (the
    /// load returns nothing, so the query scans it, where the same store with
    /// no fault loads the part's statistics), and the failure never reaches the
    /// refusal accounting. Two loads per variant: a cancelled job warns on
    /// both and counts nowhere; a panicked one, run as a real panicking job
    /// on the gate, moves `column_stats_decode_panics()` by exactly one per
    /// failed decode and warns on the first load only.
    ///
    /// Prove-the-test: in `load_column_stats`, change the
    /// `FetchOutcome::DecodeRefused(err)` arm's call to
    /// `self.note_column_stats_decode_refusal(tenant, signal, &resolved.key, &err)`
    /// and `column_stats_decode_refusals()` reads 2 against the expected 0 on
    /// the cancelled pass.
    #[tokio::test]
    async fn load_column_stats_keeps_a_failed_gate_job_out_of_the_refusal_accounting() {
        let store = Arc::new(MemoryStore::new());
        install_logs_stats(&store, *blake3::hash(b"part-gate-fault").as_bytes(), 7).await;
        let (range, now_ns) = full_window();
        let (capture, _default) = WarnCapture::install();

        let control = Catalog::new(store.clone(), config(8))
            .expect("catalog")
            .with_read_gate(crate::read_gate::test_support::gate(0));
        let loaded = control
            .load_column_stats(
                &tenant(),
                Signal::Logs,
                range,
                now_ns,
                &ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load")
            .expect("with no fault the part is covered");
        assert_eq!(loaded_value(&loaded), 7);

        for fault in [
            ravel_cpu_gate::CpuGateError::Cancelled,
            ravel_cpu_gate::CpuGateError::Panicked,
        ] {
            let gate = crate::read_gate::test_support::gate(0);
            let mut catalog = Catalog::new(store.clone(), config(8))
                .expect("catalog")
                .with_read_gate(gate.clone());
            catalog.column_stats_decode_job_fault = Some(fault);
            let warns_before = (
                capture.count_containing(GATE_JOB_WARN),
                capture.count_containing(GATE_PANIC_WARN),
            );
            for _ in 0..2 {
                let loaded = catalog
                    .load_column_stats(
                        &tenant(),
                        Signal::Logs,
                        range,
                        now_ns,
                        &ColumnStatsRequest::summary_only(),
                        &QueryAccounting::new(),
                    )
                    .await
                    .expect("a failed gate job degrades rather than failing the load");
                assert!(loaded.is_none(), "{fault:?}: the part is left uncovered");
            }
            let warns = (
                capture.count_containing(GATE_JOB_WARN) - warns_before.0,
                capture.count_containing(GATE_PANIC_WARN) - warns_before.1,
            );

            assert_eq!(catalog.column_stats_decode_refusals(), 0, "{fault:?}");
            assert!(
                catalog.warned_decode_failures.lock().is_empty(),
                "{fault:?}: the refusal latch is unspent"
            );
            assert_eq!(
                capture.count_containing(DECODE_REFUSAL_WARN),
                0,
                "{fault:?}"
            );
            match fault {
                ravel_cpu_gate::CpuGateError::Panicked => {
                    assert_eq!(catalog.column_stats_decode_panics(), 2);
                    assert_eq!(
                        warns,
                        (0, 1),
                        "the second load of the key logs no second panic WARN"
                    );
                    assert_eq!(catalog.warned_decode_panics.lock().len(), 1);
                    assert_eq!(
                        crate::read_gate::test_support::counts(
                            &gate,
                            ravel_cpu_gate::ReadSite::CatalogColumnStats
                        ),
                        (4, 0),
                        "each load ran the decode and the panicking job on the gate"
                    );
                }
                _ => {
                    assert_eq!(catalog.column_stats_decode_panics(), 0);
                    assert_eq!(warns, (2, 0), "a cancelled job warns on every load");
                    assert!(catalog.warned_decode_panics.lock().is_empty());
                }
            }
        }
    }
}

#[cfg(test)]
mod resolve_timing_tests;

/// Warm-resolve tests for the memoised L0 derivation (issue #3231): a fixture
/// of a few hundred stamped L0 commit records, the shape of the ClickBench
/// tenant's unfolded tail. The timing harness over the same fixture lives in
/// `resolve_timing_tests`.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod resolve_memo_tests {
    use ravel_commit::declared_stats::stamp_commit_record;
    use ravel_commit::publish::{self, RetryPolicy};
    use ravel_commit::record::NewCommitRecord;
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::declared_stats::{DeclaredColumnStat, DeclaredStatType, DeclaredStatValue};

    use super::*;

    const HOUR: u32 = 500_000;
    const SHARDS: u32 = 4;
    pub(super) const RECORDS: u64 = 408;
    pub(super) const SIGNAL: Signal = Signal::Logs;

    pub(super) fn tenant() -> TenantHash {
        TenantHash([0xcb; 16])
    }

    pub(super) fn config() -> CatalogConfig {
        CatalogConfig {
            shard_count: SHARDS,
            ..Default::default()
        }
    }

    /// Four declared columns, all valid against the record's row count: the
    /// stamp a ClickBench flush carries.
    fn stamps(seq: u64) -> Vec<DeclaredColumnStat> {
        let seq = i64::try_from(seq).expect("seq fits i64");
        let i64_stat = |name: &str, min: i64, max: i64| {
            DeclaredColumnStat::new(
                name,
                DeclaredStatType::I64,
                Some(DeclaredStatValue::I64(min)),
                Some(DeclaredStatValue::I64(max)),
                0,
            )
            .expect("valid stat")
        };
        vec![
            i64_stat("EventDate", 15_887 + seq, 15_900 + seq),
            i64_stat("CounterID", 1, 230_000),
            i64_stat("RegionID", 0, 13_000),
            DeclaredColumnStat::new(
                "IsRefresh",
                DeclaredStatType::Bool,
                Some(DeclaredStatValue::Bool(false)),
                Some(DeclaredStatValue::Bool(true)),
                0,
            )
            .expect("valid stat"),
        ]
    }

    /// Record `seq` of the fixture: shards round-robin, two ingest hours.
    fn fixture_record(tenant_hash: TenantHash, seq: u64) -> CommitRecord {
        fixture_record_at(tenant_hash, seq, HOUR + u32::from(seq % 8 >= 4))
    }

    /// Record `seq` in ingest hour `hour`, events inside that hour.
    fn fixture_record_at(tenant_hash: TenantHash, seq: u64, hour: u32) -> CommitRecord {
        let shard = u32::try_from(seq % u64::from(SHARDS)).expect("shard fits u32");
        let start = i64::from(hour) * NS_PER_HOUR;
        let offset = i64::try_from(seq).expect("seq fits i64") * 1_000;
        let writer_id = Uuid::from_u128(0x1000 + u128::from(seq));
        let content_hash = *blake3::hash(format!("segment-{seq}").as_bytes()).as_bytes();
        let mut record = record::build(NewCommitRecord {
            tenant_hash,
            signal: SIGNAL,
            shard,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: 1_000_000 + seq,
            content_hash,
            sample_count: 100_000,
            series_count: 1,
            min_event_ts_ns: start + offset,
            max_event_ts_ns: start + offset + 500,
            min_ingest_ts_ns: start + offset,
            max_ingest_ts_ns: start + offset + 500,
            segment_format_version: 4,
            created_unix_ns: start + offset,
            ingest_hour_bucket: hour,
        })
        .expect("valid record");
        stamp_commit_record(&mut record, &stamps(seq));
        record
    }

    async fn publish_records(store: &MemoryStore, records: &[CommitRecord]) {
        for record in records {
            publish::publish(store, record, &RetryPolicy::default())
                .await
                .expect("publish");
        }
    }

    pub(super) fn commit_key_of(record: &CommitRecord) -> String {
        keys::commit_key(
            &tenant(),
            SIGNAL,
            record.shard,
            record.ingest_hour_bucket,
            Uuid::parse_str(&record.writer_id).expect("uuid"),
            record.writer_epoch,
            record.writer_seq,
        )
        .expect("commit key")
    }

    pub(super) fn window() -> (TimeRange, i64) {
        (
            TimeRange {
                start_ns: i64::from(HOUR) * NS_PER_HOUR,
                end_ns: i64::from(HOUR + 2) * NS_PER_HOUR,
            },
            i64::from(HOUR + 2) * NS_PER_HOUR,
        )
    }

    pub(super) async fn fixture(records: u64) -> (Arc<MemoryStore>, Vec<CommitRecord>) {
        let store = Arc::new(MemoryStore::new());
        let built: Vec<CommitRecord> = (1..=records)
            .map(|seq| fixture_record(tenant(), seq))
            .collect();
        publish_records(&store, &built).await;
        (store, built)
    }

    fn assert_refs_equal(left: &Snapshot, right: &Snapshot, what: &str) {
        assert_eq!(left.segments.len(), right.segments.len(), "{what}: count");
        for (a, b) in left.segments.iter().zip(&right.segments) {
            assert_eq!(a, b, "{what}: {}", a.data_object_key);
        }
    }

    /// (a) A warm resolve served from memoised derivations returns the same
    /// refs, field for field, as the cold resolve that derived them, and as a
    /// resolve on a catalog that never cached anything. Every ref carries the
    /// fixture's four declared-column stamps, so the shared stamp list is
    /// compared too.
    #[tokio::test]
    async fn warm_and_cold_resolves_return_identical_refs() {
        let (store, records) = fixture(RECORDS).await;
        let (range, now) = window();
        let catalog = Catalog::new(store.clone(), config()).expect("catalog");
        let cold = catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("cold resolve");
        assert_eq!(cold.segments.len(), RECORDS as usize);
        for segment in &cold.segments {
            assert_eq!(segment.declared_column_stats.as_slice().len(), 4);
        }
        for pass in 0..3 {
            let warm = catalog
                .resolve(&tenant(), SIGNAL, range, &[], now)
                .await
                .expect("warm resolve");
            assert_refs_equal(&cold, &warm, &format!("warm pass {pass}"));
        }

        let uncached = Catalog::new(
            store.clone(),
            CatalogConfig {
                cache_capacity_per_tenant: 0,
                ..config()
            },
        )
        .expect("uncached catalog");
        let fresh = uncached
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("uncached resolve");
        assert_refs_equal(&cold, &fresh, "uncached catalog");

        // Token-resolved: the min-token path reads the same memo.
        let tokens: Vec<CommitToken> = records
            .iter()
            .map(|record| CommitToken {
                shard: record.shard,
                writer_id: Uuid::parse_str(&record.writer_id).expect("uuid"),
                epoch: record.writer_epoch,
                seq: record.writer_seq,
                ingest_hour_bucket: record.ingest_hour_bucket,
            })
            .collect();
        let with_tokens = catalog
            .resolve(&tenant(), SIGNAL, range, &tokens, now)
            .await
            .expect("token resolve");
        assert_refs_equal(&cold, &with_tokens, "with tokens");
        assert_eq!(catalog.l0_derivations(), RECORDS);

        // A token naming a record whose ingest hour is below the listing
        // window: only the token's exact GET reaches it. The first resolve
        // fetches and derives it, the second is served from the cache and the
        // stored derivation, and the uncached catalog fetches and derives it
        // again; all three agree field for field.
        let unlisted = fixture_record_at(tenant(), RECORDS + 1, HOUR - 100);
        publish_records(&store, std::slice::from_ref(&unlisted)).await;
        let unlisted_token = CommitToken {
            shard: unlisted.shard,
            writer_id: Uuid::parse_str(&unlisted.writer_id).expect("uuid"),
            epoch: unlisted.writer_epoch,
            seq: unlisted.writer_seq,
            ingest_hour_bucket: unlisted.ingest_hour_bucket,
        };
        let tokens = [unlisted_token];
        let fetched = catalog
            .resolve(&tenant(), SIGNAL, range, &tokens, now)
            .await
            .expect("token resolve that fetches");
        assert_eq!(fetched.segments.len(), RECORDS as usize + 1);
        assert_eq!(catalog.l0_derivations(), RECORDS + 1);
        let unlisted_object = unlisted.object_key.clone();
        assert!(
            fetched
                .segments
                .iter()
                .any(|segment| segment.data_object_key == unlisted_object),
            "the token's record is in the snapshot"
        );
        let memoised = catalog
            .resolve(&tenant(), SIGNAL, range, &tokens, now)
            .await
            .expect("token resolve served from the memo");
        assert_eq!(
            catalog.l0_derivations(),
            RECORDS + 1,
            "the second token resolve derived again"
        );
        assert_refs_equal(&fetched, &memoised, "unlisted token, warm");
        let fresh = uncached
            .resolve(&tenant(), SIGNAL, range, &tokens, now)
            .await
            .expect("uncached token resolve");
        assert_refs_equal(&fetched, &fresh, "unlisted token, uncached catalog");
    }

    /// Publish an L1 compaction record in shard 0's `HOUR` bucket that names
    /// the bucket's first two L0 records as inputs, and return those inputs.
    async fn publish_bucket_compaction<'a>(
        store: &MemoryStore,
        records: &'a [CommitRecord],
    ) -> Vec<&'a CommitRecord> {
        let inputs: Vec<&CommitRecord> = records
            .iter()
            .filter(|record| record.shard == 0 && record.ingest_hour_bucket == HOUR)
            .take(2)
            .collect();
        assert_eq!(inputs.len(), 2);
        let compaction = CompactionRecord {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: signal::to_proto(SIGNAL) as i32,
            shard: 0,
            ingest_hour_bucket: HOUR,
            level: 1,
            inputs: inputs
                .iter()
                .map(|record| ravel_proto::commit::v1::CompactionInputIdentity {
                    writer_id: record.writer_id.clone(),
                    writer_epoch: record.writer_epoch,
                    writer_seq: record.writer_seq,
                })
                .collect(),
            input_set_hash: vec![0x3c; 32],
            parts: vec![CompactionPart {
                part_index: 0,
                first_series_id: vec![0u8; 16],
                last_series_id: vec![0xff; 16],
                content_hash: vec![0x5d; 32],
                object_size: 4096,
                sample_count: 200_000,
                series_count: 2,
                run_count: 2,
                min_event_ts_ns: inputs[0].min_event_ts_ns,
                max_event_ts_ns: inputs[1].max_event_ts_ns,
                segment_format_version: 4,
                declared_column_stats: Vec::new(),
            }],
            created_unix_ns: i64::from(HOUR + 1) * NS_PER_HOUR,
            superseded_record_key: String::new(),
            count_index: None,
        };
        let compaction_key = keys::compaction_record_key_for(&compaction).expect("key");
        store
            .put(
                &compaction_key,
                compaction.encode_to_vec().into(),
                ravel_object_store::PutOptions::create_if_absent(),
            )
            .await
            .expect("put compaction record");
        inputs
    }

    /// (a') The same agreement through the compaction-aware include path: a
    /// compaction record in one bucket names two of its L0 records as inputs,
    /// so the bucket's other L0 records are included by
    /// `process_bucket`'s compaction branch rather than the no-compaction
    /// fast path. Warm resolves and an uncached catalog return the cold refs
    /// field for field, and the warm resolves derive nothing.
    #[tokio::test]
    async fn warm_and_cold_resolves_agree_through_the_compaction_path() {
        let (store, records) = fixture(RECORDS).await;
        let inputs = publish_bucket_compaction(&store, &records).await;
        let bucket_l0s = records
            .iter()
            .filter(|record| record.shard == 0 && record.ingest_hour_bucket == HOUR)
            .count() as u64;

        let (range, now) = window();
        let catalog = Catalog::new(store.clone(), config()).expect("catalog");
        let cold = catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("cold resolve");
        assert_eq!(cold.segments.len(), RECORDS as usize - 2 + 1);
        assert_eq!(
            cold.segments
                .iter()
                .filter(|segment| matches!(segment.level, SegmentLevel::L1 { .. }))
                .count(),
            1,
            "the compaction record's part is served"
        );
        for input in &inputs {
            assert!(
                cold.segments
                    .iter()
                    .all(|segment| segment.data_object_key != input.object_key),
                "a compaction input is excluded"
            );
        }
        assert!(bucket_l0s > 2, "the bucket keeps L0s past the inputs");
        assert_eq!(catalog.l0_derivations(), RECORDS - 2);
        for pass in 0..3 {
            let warm = catalog
                .resolve(&tenant(), SIGNAL, range, &[], now)
                .await
                .expect("warm resolve");
            assert_refs_equal(&cold, &warm, &format!("compaction path, warm pass {pass}"));
        }
        assert_eq!(
            catalog.l0_derivations(),
            RECORDS - 2,
            "the warm resolves derived again"
        );
        let uncached = Catalog::new(
            store,
            CatalogConfig {
                cache_capacity_per_tenant: 0,
                ..config()
            },
        )
        .expect("uncached catalog");
        let fresh = uncached
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("uncached resolve");
        assert_refs_equal(&cold, &fresh, "compaction path, uncached catalog");
    }

    /// Issue #3513: resolving through an L1 compaction record moves the
    /// compaction-record totals to that one entry at the cache's charge, and
    /// the commit-record totals count every L0 record the resolve cached.
    #[tokio::test]
    async fn compaction_record_cache_totals_move_when_an_l1_record_is_cached() {
        let (store, records) = fixture(RECORDS).await;
        publish_bucket_compaction(&store, &records).await;
        let (range, now) = window();
        let catalog = Catalog::new(store, config()).expect("catalog");
        assert_eq!(
            catalog.compaction_record_cache_totals(),
            RecordCacheTotals::default()
        );

        catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("resolve");

        let compaction = catalog.compaction_record_cache_totals();
        assert_eq!(compaction.entries, 1);
        assert_eq!(
            compaction.charged_bytes,
            catalog.compaction_cache.charged_bytes(&tenant())
        );
        assert_ne!(
            compaction.charged_bytes,
            crate::config::RECORD_CACHE_ENTRY_BYTES,
            "sanity: the record's charge is not the planning rate"
        );
        let commit = catalog.commit_record_cache_totals();
        assert_eq!(commit.entries, catalog.cache.entry_count(&tenant()) as u64);
        assert_eq!(commit.charged_bytes, catalog.cache.charged_bytes(&tenant()));
    }

    /// (b) Each record's ref is derived exactly once across one cold and N
    /// warm resolves: the counter reads the record count after the cold pass
    /// and never moves again.
    #[tokio::test]
    async fn derivation_runs_once_per_record_across_warm_resolves() {
        const WARM: u64 = 5;
        let (store, _) = fixture(RECORDS).await;
        let (range, now) = window();
        let catalog = Catalog::new(store, config()).expect("catalog");
        catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("cold resolve");
        assert_eq!(catalog.l0_derivations(), RECORDS);
        for _ in 0..WARM {
            catalog
                .resolve(&tenant(), SIGNAL, range, &[], now)
                .await
                .expect("warm resolve");
        }
        assert_eq!(
            catalog.l0_derivations(),
            RECORDS,
            "{WARM} warm resolves over {RECORDS} cached records derived again"
        );
    }

    /// (c) A record whose derivation fails (its `object_key` does not match
    /// the key reconstructed from its identity) fails every resolve that
    /// reaches it, cached or not: neither the error nor its absence is
    /// remembered as a success.
    #[tokio::test]
    async fn an_invalid_derivation_fails_every_resolve() {
        let store = Arc::new(MemoryStore::new());
        let mut bad = fixture_record(tenant(), 1);
        bad.object_key = "t/deliberately/wrong/key".to_string();
        publish_records(&store, &[bad.clone(), fixture_record(tenant(), 5)]).await;
        let catalog = Catalog::new(store, config()).expect("catalog");
        let (range, now) = window();
        for pass in 0..3 {
            let err = catalog
                .resolve(&tenant(), SIGNAL, range, &[], now)
                .await
                .expect_err("an object_key mismatch is fatal on every resolve");
            assert!(
                matches!(err, CatalogError::Reconstruction { .. }),
                "pass {pass}: {err:?}"
            );
        }
        let acc = QueryAccounting::new();
        let entry = catalog
            .cache
            .get_cached(&tenant(), &commit_key_of(&bad), &acc)
            .expect("the bad record is cached");
        assert!(
            entry.derived.is_none(),
            "a failed derivation stores nothing"
        );
    }

    /// A memo hit on a record with a dropped stamp carries exactly the stamps
    /// the cold derivation kept, and the same as a catalog that never cached
    /// the record. The exact per-read count of the drop metric is pinned in
    /// `tests/declared_stat_drop_reobservation.rs`: the metric is process-wide,
    /// and other tests in this binary read defective commit-record stamps
    /// beside this one.
    #[tokio::test]
    async fn a_memo_hit_keeps_the_stamps_a_drop_left() {
        let store = Arc::new(MemoryStore::new());
        let mut record = fixture_record(tenant(), 1);
        // More nulls than the record has rows: dropped against the row count.
        let mut ineligible = record.declared_column_stats[0].clone();
        ineligible.name = "Ineligible".to_string();
        ineligible.null_count = record.sample_count + 1;
        record.declared_column_stats.push(ineligible);
        publish_records(&store, &[record]).await;
        let catalog = Catalog::new(store.clone(), config()).expect("catalog");
        let (range, now) = window();
        let cold = catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("cold resolve");
        let cold_stats = &cold.segments[0].declared_column_stats;
        let kept: Vec<&str> = cold_stats
            .as_slice()
            .iter()
            .map(|stat| stat.name())
            .collect();
        assert_eq!(kept, ["EventDate", "CounterID", "RegionID", "IsRefresh"]);
        for pass in 0..3 {
            let warm = catalog
                .resolve(&tenant(), SIGNAL, range, &[], now)
                .await
                .expect("warm resolve");
            assert_eq!(
                warm.segments[0].declared_column_stats, *cold_stats,
                "warm pass {pass}"
            );
        }
        assert_eq!(catalog.l0_derivations(), 1);
        let uncached = Catalog::new(
            store,
            CatalogConfig {
                cache_capacity_per_tenant: 0,
                ..config()
            },
        )
        .expect("uncached catalog");
        let fresh = uncached
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("uncached resolve");
        assert_eq!(fresh.segments[0].declared_column_stats, *cold_stats);
    }

    /// (e) A record's entry is charged its derivation once the derivation is
    /// stored, by exactly what the derivation holds. Records are first loaded
    /// through the fold's path, which admits them without deriving, so the
    /// resolve that follows adds the derivation charge and nothing else.
    #[tokio::test]
    async fn a_stored_derivation_adds_exactly_its_bytes_to_the_entry_charge() {
        let (store, records) = fixture(RECORDS).await;
        let (range, now) = window();
        let catalog = Catalog::new(store, config()).expect("catalog");
        let acc = QueryAccounting::new();
        for record in &records {
            catalog
                .load_and_validate(
                    &tenant(),
                    SIGNAL,
                    record.shard,
                    &commit_key_of(record),
                    &acc,
                )
                .await
                .expect("load");
        }
        let admitted = catalog.cache.charged_bytes(&tenant());
        catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("resolve");
        let charged = catalog.cache.charged_bytes(&tenant());

        let per_record: Vec<u64> = records
            .iter()
            .map(|record| {
                let (_, derived) = derive_l0(&commit_key_of(record), record).expect("derive");
                crate::cache::l0_derived_resident_bytes(&derived)
            })
            .collect();
        assert_eq!(charged - admitted, per_record.iter().sum::<u64>());

        // Per-record bound from the record alone: the stamp list's Arc with
        // every raw entry kept (two counters, the structs, their names).
        let stat = std::mem::size_of::<DeclaredColumnStat>() as u64;
        for (record, bytes) in records.iter().zip(&per_record) {
            let bound = 2 * std::mem::size_of::<usize>() as u64
                + record
                    .declared_column_stats
                    .iter()
                    .map(|s| stat + s.name.len() as u64)
                    .sum::<u64>();
            assert_eq!(*bytes, bound, "every stamp is valid, so the bound is exact");
        }
        // EventDate, CounterID, RegionID, IsRefresh: 35 bytes of names.
        assert_eq!(per_record[0], 16 + 4 * stat + 35);
        println!(
            "derivation charge per record: {} bytes ({} stamp structs of {stat} + 16 + 35 of \
             names), on top of the {}-byte inline slot admitted with every entry",
            per_record[0],
            4,
            std::mem::size_of::<Option<L0Derived>>(),
        );

        // A second resolve charges nothing more.
        catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("warm resolve");
        assert_eq!(catalog.cache.charged_bytes(&tenant()), charged);
    }

    /// (f) Evicting a record re-derives it on the next resolve: the
    /// derivation went with the record, and the eviction released its bytes.
    #[tokio::test]
    async fn eviction_drops_the_derivation_with_the_record() {
        let (store, records) = fixture(8).await;
        let (range, now) = window();
        let catalog = Catalog::new(store, config()).expect("catalog");
        catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("cold resolve");
        assert_eq!(catalog.l0_derivations(), 8);
        let charged = catalog.cache.charged_bytes(&tenant());

        let bucket = keys::commit_shard_hour_prefix(
            &tenant(),
            SIGNAL,
            records[0].shard,
            records[0].ingest_hour_bucket,
        )
        .expect("prefix");
        let in_bucket = records
            .iter()
            .filter(|r| commit_key_of(r).starts_with(&bucket))
            .count() as u64;
        assert!(in_bucket >= 1);
        catalog.cache.invalidate_prefix(&tenant(), &bucket);
        assert!(catalog.cache.charged_bytes(&tenant()) < charged);

        catalog
            .resolve(&tenant(), SIGNAL, range, &[], now)
            .await
            .expect("resolve after eviction");
        assert_eq!(catalog.l0_derivations(), 8 + in_bucket);
        assert_eq!(catalog.cache.charged_bytes(&tenant()), charged);
    }
}
