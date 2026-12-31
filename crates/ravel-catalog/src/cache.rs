//! Bounded per-tenant cache of decoded commit records, keyed by full object
//! key (docs/catalog-and-mvcc.md step 2, ADR-0010 §10).
//!
//! LRU eviction, the other of the two strategies the ADR allows ("simple LRU
//! or capacity cap per tenant"). The cache outlives any one resolve, so the
//! hot ingest hours a query keeps returning to must not be evicted by a
//! one-off wide scan or a fold's sweep of older buckets, which is exactly
//! what insertion-order eviction does to them. Commit records are immutable
//! once published (Phase 1 has no deletion), so eviction only costs a
//! re-GET+decode on the next miss, never correctness. Field validation
//! against the expected (tenant, signal, shard) happens in the caller on
//! every hit and every fresh decode, not here: the cache only stores and
//! evicts.
//!
//! Both record caches are held to a byte budget as well as an entry cap,
//! because neither record type has a bounded size: `CommitRecord` and
//! `CompactionPart` both carry a `declared_column_stats` list that the format
//! does not cap, and a `CompactionRecord` carries one input identity per
//! compacted L0 segment. Each entry is charged an estimate of its live heap
//! ([`commit_entry_resident_bytes`], [`compaction_entry_resident_bytes`]) and
//! eviction runs until the tenant's summed charge is inside its budget.
//!
//! A `capacity` of 0 is the disabled sentinel (matching
//! [`CatalogConfig::byte_cache_max_bytes`](crate::CatalogConfig::byte_cache_max_bytes)):
//! neither record cache admits anything, with or without a process-wide
//! budget, so every read falls through to a store GET.
//!
//! Each record-cache entry also holds a memory
//! [`Reservation`](ravel_memory::Reservation) for its charge on the process
//! memory budget, and an entry that budget refuses is declined
//! ([`RecordCaches`]). The memory budget only admits or declines an entry;
//! eviction holds the caches to the byte budgets above, and nothing evicts a
//! record-cache entry for memory pressure.
//!
//! The decoded-output caches ([`DecodedCache`], holding snapshot parts and
//! name postings) are bounded differently, because each of their entries
//! carries the memory [`Reservation`](ravel_memory::Reservation) for its own
//! decoded bytes: per tenant by an entry cap, and across every tenant of both
//! caches by the process memory budget itself, which [`DecodedCaches`] hands
//! memory back to when a decode is refused. Their eviction rule is on
//! [`DecodedCache`].
//!
//! Every `get()` below also records a hit or a miss, and a hit's stored byte
//! size, into the caller's [`QueryAccounting`] (ADR-0044): the
//! byte count is the size of the raw object the cached value was originally
//! decoded from, captured once at `insert()` time so a hit never re-derives
//! it. This is the only place cache bytes are counted; a miss falls through
//! to a funnel GET, which counts its own `s3_bytes` instead, so a cached
//! object's bytes are never counted twice.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use ravel_cpu_gate::MonotonicClock;
use ravel_memory::{MemoryBudget, Reservation};
use ravel_proto::commit::v1::{CommitRecord, CompactionRecord};
use ravel_types::accounting::QueryAccounting;
use ravel_types::declared_stats::DeclaredColumnStat;
use ravel_types::{Signal, TenantHash};

use crate::charged::{Charged, ChargedPart, ChargedPostings};
use crate::config::RecordCacheBudget;
use crate::declared_stats::DeclaredColumnStats;
use crate::head_identity::DecodedHead;

/// What an L0 commit record's successful derivation leaves behind: proof that
/// its `object_key` matched the key reconstructed from its identity (so the
/// record's own `object_key` is the segment's data key from then on), and the
/// stamps the gated declared-stats read kept. Kept in the record's cache entry
/// so a later resolve rebuilds the `SegmentRef` from the record without
/// repeating either check. A pure function of the commit key and the
/// immutable record, so it never goes stale while that record stays resident.
#[derive(Debug, Clone)]
pub(crate) struct L0Derived {
    pub(crate) declared_column_stats: DeclaredColumnStats,
    /// Declared-column stamps the gated read dropped while deriving. A hit
    /// re-observes this count, since the drop metric counts reads, not records.
    pub(crate) dropped_stats: usize,
}

/// A commit record as the record cache hands it out: the record, plus its
/// entry's derivation when one has been stored. Only a successful derivation
/// is ever stored; a failure leaves it absent, so every later resolve
/// re-derives and fails again.
#[derive(Clone)]
pub(crate) struct CachedCommit {
    pub(crate) record: Arc<CommitRecord>,
    pub(crate) derived: Option<L0Derived>,
}

/// Charged cost of the derivation slot every commit entry carries inline,
/// admitted with the entry whether or not it is ever filled. Added to an
/// ordinary record's 864 bytes ([`commit_entry_resident_bytes`]) it makes an
/// 896-byte entry, inside
/// [`RECORD_CACHE_ENTRY_BYTES`](crate::config::RECORD_CACHE_ENTRY_BYTES).
const L0_DERIVED_SLOT_BYTES: u64 = std::mem::size_of::<Option<L0Derived>>() as u64;

/// What a stored derivation adds to its entry's charge beyond its inline slot:
/// when any stamp survived the gated read, the shared `Arc<[DeclaredColumnStat]>`
/// (two counters, the structs, and each column name), and nothing otherwise.
/// Measured from the derivation itself rather than estimated from the record,
/// so the charge is exactly what the slot holds.
pub(crate) fn l0_derived_resident_bytes(derived: &L0Derived) -> u64 {
    let stats = derived.declared_column_stats.as_slice();
    if stats.is_empty() {
        return 0;
    }
    2 * std::mem::size_of::<usize>() as u64
        + stats
            .iter()
            .map(|stat| std::mem::size_of::<DeclaredColumnStat>() as u64 + stat.name().len() as u64)
            .sum::<u64>()
}

/// Charged cost of one cached commit entry beyond its variable-length
/// members: the `CommitRecord` struct (about 224 bytes of scalars and
/// `Vec`/`String` headers), its `Arc` allocation, the [`RecordEntry`] wrapper's
/// own fields other than its `derived` slot (charged by
/// [`L0_DERIVED_SLOT_BYTES`]), the key `String` header held twice (the entry
/// map and the recency index) and the two collections' slot overhead. The
/// members that vary in length are charged separately by
/// [`commit_entry_resident_bytes`].
const COMMIT_ENTRY_FIXED_BYTES: u64 = 416;

/// Estimated live heap one cached commit entry holds, the figure
/// [`TenantCache`] evicts against.
///
/// `CommitRecord.declared_column_stats` is a repeated field capped neither by
/// the format (proto/ravel/commit.proto) nor by
/// `ravel_commit::record::validate`, and the tenant-config declared-column path
/// does not bound the count either
/// (`ravel_commit::declared_stats`'s own
/// `an_entry_count_above_any_declared_column_list_is_read_in_full` decodes
/// 4,096 entries in one record), so an entry-count bound does not bound this
/// cache's memory. Each statistic is charged on the same basis a compaction
/// part's is ([`DECLARED_COLUMN_STAT_FIXED_BYTES`] plus its column name, plus
/// the `sum_wide` heap when a wide sum is present), since it is the same
/// `DeclaredColumnMinMax` struct. An estimate, not a measurement of the
/// allocator.
fn commit_entry_resident_bytes(key: &str, record: &CommitRecord) -> u64 {
    let stats: u64 = record
        .declared_column_stats
        .iter()
        .map(|stat| {
            DECLARED_COLUMN_STAT_FIXED_BYTES + stat.name.len() as u64 + stat.sum_wide.len() as u64
        })
        .sum();
    COMMIT_ENTRY_FIXED_BYTES
        + 2 * key.len() as u64
        + record.tenant_hash.len() as u64
        + record.writer_id.len() as u64
        + record.object_key.len() as u64
        + record.content_hash.len() as u64
        + stats
}

/// One cached commit record plus the recency stamp that positions it in
/// [`TenantCache::by_use`].
struct RecordEntry {
    record: Arc<CommitRecord>,
    derived: Option<L0Derived>,
    /// Size of the raw object this was decoded from, captured at insert so a
    /// hit never re-derives it (see the module docs on accounting).
    bytes: u64,
    /// The reservation on the process memory budget for what this entry was
    /// charged at admission ([`commit_entry_resident_bytes`] and
    /// [`L0_DERIVED_SLOT_BYTES`]). Dropped with the entry, so leaving the
    /// cache releases exactly the bytes it was charged.
    charge: Reservation,
    /// The reservation for [`l0_derived_resident_bytes`] once `derived` is
    /// filled.
    derived_charge: Option<Reservation>,
    use_tick: u64,
}

impl RecordEntry {
    /// What this entry is charged against the byte budgets: the sizes of the
    /// reservations it holds; not what a hit reports.
    fn resident_bytes(&self) -> u64 {
        self.charge
            .size()
            .saturating_add(self.derived_charge.as_ref().map_or(0, Reservation::size))
    }
}

#[derive(Default)]
struct TenantCache {
    entries: HashMap<String, RecordEntry>,
    /// Recency index, least-recently-used first: `use_tick -> key`, in step
    /// with `entries`. The tick comes from the shared [`RecordCaches`] clock,
    /// so ticks order entries across tenants and across both caches, which
    /// is what process-budget eviction reads. A tick keeps a touch O(log n)
    /// rather than the O(n) a queue would cost, which matters because a
    /// single resolve over a hot ingest hour touches every entry.
    by_use: BTreeMap<u64, String>,
    /// Summed [`RecordEntry::resident_bytes`] of everything in `entries`.
    charged_bytes: u64,
}

impl TenantCache {
    /// Return the entry for `key` and mark it used at `tick`, or `None` when
    /// absent (an absent key leaves the recency order untouched).
    fn touch(&mut self, key: &str, tick: u64) -> Option<(CachedCommit, u64)> {
        let entry = self.entries.get_mut(key)?;
        let previous = entry.use_tick;
        entry.use_tick = tick;
        let hit = (
            CachedCommit {
                record: entry.record.clone(),
                derived: entry.derived.clone(),
            },
            entry.bytes,
        );
        self.by_use.remove(&previous);
        self.by_use.insert(tick, key.to_string());
        Some(hit)
    }

    /// Admit `record` at recency `tick`, holding `charge` (reserved for
    /// [`commit_entry_admitted_bytes`]), and return what it is charged. A key
    /// already held keeps its stored value (records are immutable), has its
    /// recency refreshed, and is charged nothing more: `charge` is dropped,
    /// releasing it. Eviction is the caller's ([`RecordCaches::settle`]).
    fn insert(
        &mut self,
        key: String,
        record: Arc<CommitRecord>,
        bytes: u64,
        tick: u64,
        charge: Reservation,
    ) -> u64 {
        if self.touch(&key, tick).is_some() {
            return 0;
        }
        let resident_bytes = charge.size();
        self.charged_bytes = self.charged_bytes.saturating_add(resident_bytes);
        self.entries.insert(
            key.clone(),
            RecordEntry {
                record,
                derived: None,
                bytes,
                charge,
                derived_charge: None,
                use_tick: tick,
            },
        );
        self.by_use.insert(tick, key);
        resident_bytes
    }

    /// Store `derived` in the entry holding `record` under `key`, holding
    /// `charge` (reserved for [`l0_derived_resident_bytes`] of it), and return
    /// what it adds to the charge. Adds nothing, and drops `charge`, when
    /// `key` was evicted, holds a different decode of the record, or already
    /// carries a derivation, since then nothing new is held.
    fn store_derivation(
        &mut self,
        key: &str,
        record: &Arc<CommitRecord>,
        derived: L0Derived,
        charge: Reservation,
    ) -> u64 {
        let Some(entry) = self.entries.get_mut(key) else {
            return 0;
        };
        if !Arc::ptr_eq(&entry.record, record) || entry.derived.is_some() {
            return 0;
        }
        let derived_bytes = charge.size();
        entry.derived = Some(derived);
        entry.derived_charge = Some(charge);
        self.charged_bytes = self.charged_bytes.saturating_add(derived_bytes);
        derived_bytes
    }
}

impl Partition for TenantCache {
    fn charged(&self) -> u64 {
        self.charged_bytes
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn lru(&self) -> Option<(u64, u64)> {
        note_partition_inspection();
        let (tick, key) = self.by_use.first_key_value()?;
        Some((
            *tick,
            self.entries.get(key).map_or(0, |e| e.resident_bytes()),
        ))
    }

    fn pop_lru(&mut self) -> Option<u64> {
        let (_, key) = self.by_use.pop_first()?;
        let freed = self.entries.remove(&key).map_or(0, |e| e.resident_bytes());
        self.charged_bytes = self.charged_bytes.saturating_sub(freed);
        Some(freed)
    }
}

/// What a commit entry is charged when it is admitted: the record
/// ([`commit_entry_resident_bytes`]) and its still-empty derivation slot.
fn commit_entry_admitted_bytes(key: &str, record: &CommitRecord) -> u64 {
    commit_entry_resident_bytes(key, record) + L0_DERIVED_SLOT_BYTES
}

/// One tenant's partition of one record cache, as eviction sees it.
trait Partition {
    /// Summed charge of every entry held.
    fn charged(&self) -> u64;
    /// Entries held.
    fn len(&self) -> usize;
    /// The least recently used entry's tick and charge. Implementations call
    /// [`note_partition_inspection`] first, so tests can count inspections.
    fn lru(&self) -> Option<(u64, u64)>;
    /// Drop the least recently used entry and return its charge; `None` when
    /// the partition is empty.
    fn pop_lru(&mut self) -> Option<u64>;
}

/// Evict `partition` least-recently-used first until it holds at most
/// `capacity` entries and `max_bytes` of charge. Returns the entries evicted
/// and the bytes they freed.
fn evict_partition_to<P: Partition>(
    partition: &mut P,
    capacity: usize,
    max_bytes: u64,
) -> (u64, u64) {
    let mut evicted = 0u64;
    let mut freed = 0u64;
    while partition.len() > capacity || partition.charged() > max_bytes {
        let Some(bytes) = partition.pop_lru() else {
            break;
        };
        evicted += 1;
        freed = freed.saturating_add(bytes);
    }
    (evicted, freed)
}

/// What a record cache holds summed over every tenant in the process: the
/// charged residency its eviction is bounded by, and its entry count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecordCacheTotals {
    /// Summed charged bytes, the figure each tenant's eviction holds inside
    /// its byte budget.
    pub charged_bytes: u64,
    /// Summed resident entries.
    pub entries: u64,
}

/// Cumulative lookups and evictions of one record cache since the process
/// started, over every tenant (ADR-3513, process-wide budget amendment).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecordCacheCounters {
    /// Lookups the cache answered.
    pub hits: u64,
    /// Lookups it could not answer. On the resolve path each one is followed
    /// by one GET of the record.
    pub misses: u64,
    /// Entries evicted to hold a tenant inside its own bound: the entry and
    /// byte bound of `CatalogConfig::cache_capacity_per_tenant` when no
    /// process-wide budget is set, or when the per-tenant ceiling is set
    /// under one.
    pub evictions_tenant_ceiling: u64,
    /// Entries evicted to hold every tenant's caches inside the process-wide
    /// budget (`CatalogConfig::record_cache_budget`).
    pub evictions_process_budget: u64,
}

/// Which of the two record caches an operation is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Side {
    Commit = 0,
    Compaction = 1,
}

#[derive(Default)]
struct SideCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    evictions_tenant_ceiling: AtomicU64,
    evictions_process_budget: AtomicU64,
    /// Admissions declined because the process memory budget refused their
    /// reservation: an entry the resolve then used uncached, or the
    /// derivation of a cached commit entry. Neither fails the resolve.
    declined: AtomicU64,
}

impl SideCounters {
    fn snapshot(&self) -> RecordCacheCounters {
        RecordCacheCounters {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions_tenant_ceiling: self.evictions_tenant_ceiling.load(Ordering::Relaxed),
            evictions_process_budget: self.evictions_process_budget.load(Ordering::Relaxed),
        }
    }

    fn declined(&self) -> u64 {
        self.declined.load(Ordering::Relaxed)
    }
}

#[derive(Default)]
struct RecordCachesState {
    commit: HashMap<TenantHash, TenantCache>,
    compaction: HashMap<TenantHash, CompactionTenantCache>,
    /// The next recency tick, shared by every partition of both caches.
    next_tick: u64,
    /// Summed charge of every partition of both caches.
    charged_total: u64,
    /// The per-cache floor of the process-wide budget; `None` without one,
    /// and then `evictable` stays empty.
    floor: Option<u64>,
    /// Every partition of both caches that can give up its least recently
    /// used entry and still hold `floor`, keyed by that entry's tick. Ticks
    /// are unique across partitions, so the first key is the process-budget
    /// victim. Kept in step by [`Self::reindexing`] around every change to a
    /// partition.
    evictable: BTreeMap<u64, (Side, TenantHash)>,
}

#[cfg(test)]
thread_local! {
    /// Calls to [`Partition::lru`] on this thread: every partition inspection
    /// that eviction or victim selection makes, since any choice among
    /// partitions has to read each candidate's least recently used entry.
    static PARTITION_INSPECTIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Count one [`Partition::lru`] call; every implementation calls this first.
fn note_partition_inspection() {
    #[cfg(test)]
    PARTITION_INSPECTIONS.with(|n| n.set(n.get() + 1));
}

/// The tick `partition` is indexed under in [`RecordCachesState::evictable`]:
/// its least recently used entry's, when it can give that entry up and still
/// hold `floor`.
fn evictable_tick<P: Partition>(partition: &P, floor: u64) -> Option<u64> {
    let (tick, bytes) = partition.lru()?;
    (partition.charged().saturating_sub(bytes) >= floor).then_some(tick)
}

impl RecordCachesState {
    fn with_floor(floor: Option<u64>) -> Self {
        RecordCachesState {
            floor,
            ..Default::default()
        }
    }

    fn tick(&mut self) -> u64 {
        let tick = self.next_tick;
        self.next_tick += 1;
        tick
    }

    /// What `tenant`'s partition of `side` is indexed under now.
    fn evictable_tick_of(&self, side: Side, tenant: &TenantHash) -> Option<u64> {
        let floor = self.floor?;
        match side {
            Side::Commit => evictable_tick(self.commit.get(tenant)?, floor),
            Side::Compaction => evictable_tick(self.compaction.get(tenant)?, floor),
        }
    }

    /// Run `change` on the state and bring `tenant`'s partition of `side` up
    /// to date in [`Self::evictable`]. Every change to a partition's entries,
    /// charge or recency goes through here, and changes that one partition
    /// only.
    fn reindexing<R>(
        &mut self,
        side: Side,
        tenant: &TenantHash,
        change: impl FnOnce(&mut Self) -> R,
    ) -> R {
        let before = self.evictable_tick_of(side, tenant);
        let out = change(self);
        let after = self.evictable_tick_of(side, tenant);
        if before != after {
            if let Some(tick) = before {
                self.evictable.remove(&tick);
            }
            if let Some(tick) = after {
                self.evictable.insert(tick, (side, *tenant));
            }
        }
        out
    }

    /// The partition process-budget eviction takes from next: among every
    /// partition of both caches whose least recently used entry it can give
    /// up and still hold the floor, the one whose least recently used entry
    /// is oldest. `None` when no partition can give one up. A lookup of the
    /// first key of [`Self::evictable`], whatever the number of partitions.
    fn process_victim(&self) -> Option<(Side, TenantHash)> {
        self.evictable.first_key_value().map(|(_, victim)| *victim)
    }

    /// [`Self::process_victim`] by examining every partition, the oracle the
    /// index is tested against.
    #[cfg(test)]
    fn process_victim_by_scan(&self, floor: u64) -> Option<(Side, TenantHash)> {
        fn scan<P: Partition>(
            partitions: &HashMap<TenantHash, P>,
            side: Side,
            floor: u64,
            best: &mut Option<(u64, Side, TenantHash)>,
        ) {
            for (tenant, partition) in partitions {
                let Some((tick, bytes)) = partition.lru() else {
                    continue;
                };
                if partition.charged().saturating_sub(bytes) < floor {
                    continue;
                }
                if best.is_none_or(|(oldest, _, _)| tick < oldest) {
                    *best = Some((tick, side, *tenant));
                }
            }
        }
        let mut best = None;
        scan(&self.commit, Side::Commit, floor, &mut best);
        scan(&self.compaction, Side::Compaction, floor, &mut best);
        best.map(|(_, side, tenant)| (side, tenant))
    }
}

/// The commit-record and compaction-record caches of every tenant, behind one
/// lock so that one byte budget can cover both (ADR-3513, process-wide budget
/// amendment). [`RecordCache`] and [`CompactionRecordCache`] are the two views
/// the catalog reads through.
///
/// Without a [`RecordCacheBudget`] each tenant's partition of each cache is
/// held to the entry and byte bound its caller passes, as before the
/// process-wide budget existed. With one, the caller's bound applies only
/// when [`RecordCacheBudget::per_tenant_ceiling`] is set, and after every
/// admission the summed charge of every partition is brought back inside
/// [`RecordCacheBudget::process_max_bytes`] by evicting, across all of them,
/// the least recently used entry of a partition that keeps at least
/// [`RecordCacheBudget::floor_bytes_per_cache`] after giving it up. The lock
/// is held from admission to the end of that eviction, so when the lock is
/// released the total is inside the budget, or no partition can give up an
/// entry without going below its floor.
///
/// Every entry is also charged to the process memory budget (ADR-3513,
/// record-cache charge amendment): each admission reserves the entry's charge
/// with [`MemoryBudget::reserve_best_effort`] before it takes the lock, and the
/// entry holds that [`Reservation`], so it is released, for exactly the bytes
/// charged, whenever the entry leaves (either eviction, prefix invalidation,
/// tenant removal). A refused reservation declines the entry and counts it in
/// its cache's declined count ([`RecordCache::declined`],
/// [`CompactionRecordCache::declined`]); floors do not exempt an entry.
/// Nothing here evicts for memory pressure.
pub(crate) struct RecordCaches {
    state: Mutex<RecordCachesState>,
    budget: Option<RecordCacheBudget>,
    counters: [SideCounters; 2],
    /// The process memory budget entries are charged to; unlimited until
    /// [`RecordCaches::set_memory_budget`].
    memory: RwLock<Arc<MemoryBudget>>,
}

impl RecordCaches {
    /// Both views over one shared store under `budget`.
    pub(crate) fn split(budget: Option<RecordCacheBudget>) -> (RecordCache, CompactionRecordCache) {
        let shared = Arc::new(RecordCaches {
            state: Mutex::new(RecordCachesState::with_floor(
                budget.map(|budget| budget.floor_bytes_per_cache),
            )),
            budget,
            counters: Default::default(),
            memory: RwLock::new(Arc::new(MemoryBudget::unlimited())),
        });
        (
            RecordCache {
                shared: Arc::clone(&shared),
            },
            CompactionRecordCache { shared },
        )
    }

    fn counters(&self, side: Side) -> &SideCounters {
        &self.counters[side as usize]
    }

    /// Charge every later admission to `memory`. Entries already held keep
    /// the reservation they were admitted under.
    pub(crate) fn set_memory_budget(&self, memory: Arc<MemoryBudget>) {
        *self.memory.write() = memory;
    }

    /// Reserve `bytes` on the process memory budget for an admission, or
    /// `None` when it refuses. Called before the state lock is taken, so the
    /// budget is never asked for bytes under it; never runs the budget's
    /// evictor and counts no refusal on the budget.
    fn charge(&self, bytes: u64) -> Option<Reservation> {
        self.memory.read().reserve_best_effort(bytes).ok()
    }

    fn note_declined(&self, side: Side) {
        self.counters(side).declined.fetch_add(1, Ordering::Relaxed);
    }

    /// Whether the caller's per-tenant entry and byte bound applies.
    fn tenant_bound_applies(&self) -> bool {
        self.budget.is_none_or(|budget| budget.per_tenant_ceiling)
    }

    /// Evict after `tenant`'s partition of `side` grew: first to the
    /// per-tenant bound where it applies, then to the process budget.
    fn settle(
        &self,
        state: &mut RecordCachesState,
        side: Side,
        tenant: &TenantHash,
        capacity: usize,
        max_bytes: u64,
    ) {
        if self.tenant_bound_applies() {
            let (evicted, freed) = state.reindexing(side, tenant, |state| match side {
                Side::Commit => state
                    .commit
                    .get_mut(tenant)
                    .map_or((0, 0), |p| evict_partition_to(p, capacity, max_bytes)),
                Side::Compaction => state
                    .compaction
                    .get_mut(tenant)
                    .map_or((0, 0), |p| evict_partition_to(p, capacity, max_bytes)),
            });
            state.charged_total = state.charged_total.saturating_sub(freed);
            self.counters(side)
                .evictions_tenant_ceiling
                .fetch_add(evicted, Ordering::Relaxed);
        }
        let Some(budget) = self.budget else {
            return;
        };
        while state.charged_total > budget.process_max_bytes {
            let Some((victim_side, victim)) = state.process_victim() else {
                break;
            };
            let freed = state.reindexing(victim_side, &victim, |state| match victim_side {
                Side::Commit => state.commit.get_mut(&victim).and_then(Partition::pop_lru),
                Side::Compaction => state
                    .compaction
                    .get_mut(&victim)
                    .and_then(Partition::pop_lru),
            });
            let Some(freed) = freed else {
                break;
            };
            state.charged_total = state.charged_total.saturating_sub(freed);
            self.counters(victim_side)
                .evictions_process_budget
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Summed charge of both caches of every tenant.
    #[cfg(test)]
    pub(crate) fn charged_total(&self) -> u64 {
        self.state.lock().charged_total
    }

    /// Partition inspections ([`Partition::lru`] calls) made on this thread
    /// since the last call, which resets the count.
    #[cfg(test)]
    fn take_partition_inspections(&self) -> u64 {
        PARTITION_INSPECTIONS.with(|n| n.replace(0))
    }

    /// The evictable-partition index as kept, the same set found by examining
    /// every partition, and the victim a full scan picks.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    fn evictable_index_and_scan(
        &self,
    ) -> (
        Vec<(u64, Side, TenantHash)>,
        Vec<(u64, Side, TenantHash)>,
        Option<(Side, TenantHash)>,
    ) {
        let state = self.state.lock();
        let index = state
            .evictable
            .iter()
            .map(|(tick, (side, tenant))| (*tick, *side, *tenant))
            .collect();
        let Some(floor) = state.floor else {
            return (index, Vec::new(), None);
        };
        let commit = state.commit.iter().filter_map(|(tenant, p)| {
            evictable_tick(p, floor).map(|tick| (tick, Side::Commit, *tenant))
        });
        let compaction = state.compaction.iter().filter_map(|(tenant, p)| {
            evictable_tick(p, floor).map(|tick| (tick, Side::Compaction, *tenant))
        });
        let mut scanned: Vec<_> = commit.chain(compaction).collect();
        scanned.sort_by_key(|(tick, _, _)| *tick);
        (index, scanned, state.process_victim_by_scan(floor))
    }

    /// Every non-empty partition of both caches: which cache, which tenant,
    /// its charge, and its least recently used entry's charge.
    #[cfg(test)]
    fn partitions(&self) -> Vec<(Side, TenantHash, u64, u64)> {
        let state = self.state.lock();
        let commit = state
            .commit
            .iter()
            .filter_map(|(t, p)| Some((Side::Commit, *t, p.charged(), p.lru()?.1)));
        let compaction = state
            .compaction
            .iter()
            .filter_map(|(t, p)| Some((Side::Compaction, *t, p.charged(), p.lru()?.1)));
        commit.chain(compaction).collect()
    }
}

/// Decoded-record cache, partitioned by tenant. Process-wide: one `Catalog`
/// is built per process and held for its lifetime, so an entry admitted by one
/// resolve is served to every later resolve over the same object key, which is
/// what makes a repeated resolve over an unsealed ingest hour cost its LISTs
/// and nothing else (issue #783). It shares its store, and any process-wide
/// budget, with the [`CompactionRecordCache`] [`RecordCaches::split`] returns
/// beside it.
pub(crate) struct RecordCache {
    shared: Arc<RecordCaches>,
}

impl Default for RecordCache {
    fn default() -> Self {
        RecordCaches::split(None).0
    }
}

impl RecordCache {
    pub(crate) fn get(
        &self,
        tenant: &TenantHash,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Option<Arc<CommitRecord>> {
        self.get_cached(tenant, key, accounting)
            .map(|cached| cached.record)
    }

    /// [`Self::get`], also handing out the entry's derivation slot.
    pub(crate) fn get_cached(
        &self,
        tenant: &TenantHash,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Option<CachedCommit> {
        let hit = {
            let mut state = self.shared.state.lock();
            let tick = state.tick();
            state.reindexing(Side::Commit, tenant, |state| {
                state
                    .commit
                    .get_mut(tenant)
                    .and_then(|c| c.touch(key, tick))
            })
        };
        let counters = self.shared.counters(Side::Commit);
        match hit {
            Some((cached, bytes)) => {
                counters.hits.fetch_add(1, Ordering::Relaxed);
                accounting.record_cache_hit();
                accounting.add_cache_bytes(bytes);
                Some(cached)
            }
            None => {
                counters.misses.fetch_add(1, Ordering::Relaxed);
                accounting.record_cache_miss();
                None
            }
        }
    }

    /// Admit `record` for `tenant` and evict back inside the bounds (see
    /// [`RecordCaches`]). `capacity` and `max_bytes` are the tenant's own
    /// bound; a `capacity` of `0` admits nothing, with or without a
    /// process-wide budget. When the process memory budget refuses the
    /// entry's charge, the entry is declined (a key already held only has its
    /// recency refreshed).
    pub(crate) fn insert(
        &self,
        tenant: TenantHash,
        key: String,
        record: Arc<CommitRecord>,
        bytes: u64,
        capacity: usize,
        max_bytes: u64,
    ) {
        if capacity == 0 {
            return;
        }
        let charge = self
            .shared
            .charge(commit_entry_admitted_bytes(&key, &record));
        let mut state = self.shared.state.lock();
        let tick = state.tick();
        let Some(charge) = charge else {
            let held = state.reindexing(Side::Commit, &tenant, |state| {
                state
                    .commit
                    .get_mut(&tenant)
                    .and_then(|c| c.touch(&key, tick))
                    .is_some()
            });
            drop(state);
            if !held {
                self.shared.note_declined(Side::Commit);
            }
            return;
        };
        let added = state.reindexing(Side::Commit, &tenant, |state| {
            state
                .commit
                .entry(tenant)
                .or_default()
                .insert(key, record, bytes, tick, charge)
        });
        if added == 0 {
            return;
        }
        state.charged_total = state.charged_total.saturating_add(added);
        self.shared
            .settle(&mut state, Side::Commit, &tenant, capacity, max_bytes);
    }

    /// Keep `derived` with the cached `record` it was derived from (see
    /// [`TenantCache::store_derivation`]), and evict back inside the bounds.
    /// When the process memory budget refuses the derivation's charge, the
    /// derivation is declined and the entry keeps its record alone.
    pub(crate) fn store_derivation(
        &self,
        tenant: &TenantHash,
        key: &str,
        record: &Arc<CommitRecord>,
        derived: L0Derived,
        capacity: usize,
        max_bytes: u64,
    ) {
        let charge = self.shared.charge(l0_derived_resident_bytes(&derived));
        let mut state = self.shared.state.lock();
        let Some(charge) = charge else {
            let would_store = state.commit.get(tenant).is_some_and(|cache| {
                cache
                    .entries
                    .get(key)
                    .is_some_and(|e| Arc::ptr_eq(&e.record, record) && e.derived.is_none())
            });
            drop(state);
            if would_store {
                self.shared.note_declined(Side::Commit);
            }
            return;
        };
        let added = state.reindexing(Side::Commit, tenant, |state| {
            state.commit.get_mut(tenant).map_or(0, |cache| {
                cache.store_derivation(key, record, derived, charge)
            })
        });
        if added == 0 {
            return;
        }
        state.charged_total = state.charged_total.saturating_add(added);
        self.shared
            .settle(&mut state, Side::Commit, tenant, capacity, max_bytes);
    }

    /// Charged residency currently held for `tenant`, the figure eviction
    /// holds inside
    /// [`CatalogConfig::commit_cache_max_bytes_per_tenant`](crate::CatalogConfig::commit_cache_max_bytes_per_tenant).
    #[cfg(test)]
    pub(crate) fn charged_bytes(&self, tenant: &TenantHash) -> u64 {
        self.shared
            .state
            .lock()
            .commit
            .get(tenant)
            .map_or(0, |cache| cache.charged_bytes)
    }

    /// Number of entries currently resident for `tenant`.
    #[cfg(test)]
    pub(crate) fn entry_count(&self, tenant: &TenantHash) -> usize {
        self.shared
            .state
            .lock()
            .commit
            .get(tenant)
            .map_or(0, |cache| cache.entries.len())
    }

    /// Whether `key` is resident for `tenant`, without touching recency or
    /// the counters.
    #[cfg(test)]
    pub(crate) fn contains(&self, tenant: &TenantHash, key: &str) -> bool {
        self.shared
            .state
            .lock()
            .commit
            .get(tenant)
            .is_some_and(|cache| cache.entries.contains_key(key))
    }

    /// The store this view shares with its compaction view.
    #[cfg(test)]
    pub(crate) fn shared(&self) -> &RecordCaches {
        &self.shared
    }

    /// Charge later admissions to both record caches, this view's and the
    /// compaction view sharing its store, to `memory`
    /// ([`RecordCaches::set_memory_budget`]).
    pub(crate) fn set_memory_budget(&self, memory: Arc<MemoryBudget>) {
        self.shared.set_memory_budget(memory);
    }

    /// Drop every cached record for `tenant` whose key starts with `prefix`.
    /// The tombstone-observation invalidation trigger ADR-0010 §10 promises:
    /// when a resolver lists a bucket's retention tombstone, the bucket's
    /// cached commit records are dropped so a later token-fallback GET cannot
    /// serve a record the sweep is about to physically remove. Not counted as
    /// an eviction.
    pub(crate) fn invalidate_prefix(&self, tenant: &TenantHash, prefix: &str) {
        let mut state = self.shared.state.lock();
        let dropped = state.reindexing(Side::Commit, tenant, |state| {
            let Some(cache) = state.commit.get_mut(tenant) else {
                return 0;
            };
            let mut dropped: u64 = 0;
            cache.entries.retain(|k, entry| {
                if k.starts_with(prefix) {
                    dropped = dropped.saturating_add(entry.resident_bytes());
                    false
                } else {
                    true
                }
            });
            cache.charged_bytes = cache.charged_bytes.saturating_sub(dropped);
            cache.by_use.retain(|_, k| !k.starts_with(prefix));
            dropped
        });
        state.charged_total = state.charged_total.saturating_sub(dropped);
    }

    /// Charged residency and entry count summed over every tenant, the
    /// figures `/metrics` reports for this cache.
    pub(crate) fn totals(&self) -> RecordCacheTotals {
        let state = self.shared.state.lock();
        totals_of(&state.commit)
    }

    /// Hits, misses and evictions since the process started.
    pub(crate) fn counters(&self) -> RecordCacheCounters {
        self.shared.counters(Side::Commit).snapshot()
    }

    /// Admissions to this cache the process memory budget declined since the
    /// process started (see [`RecordCaches`]).
    pub(crate) fn declined(&self) -> u64 {
        self.shared.counters(Side::Commit).declined()
    }

    /// Drop the whole per-tenant outer-map entry for `tenant` (ADR-0069
    /// decision 2, idle-tenant state eviction). Returns whether an entry was
    /// present. Safe because commit records are immutable and re-derivable: a
    /// later access re-GETs and re-decodes on a miss, never wrong data. Not
    /// counted as an eviction.
    pub(crate) fn evict_tenant(&self, tenant: &TenantHash) -> bool {
        let mut state = self.shared.state.lock();
        let Some(cache) =
            state.reindexing(Side::Commit, tenant, |state| state.commit.remove(tenant))
        else {
            return false;
        };
        state.charged_total = state.charged_total.saturating_sub(cache.charged_bytes);
        true
    }
}

fn totals_of<P: Partition>(partitions: &HashMap<TenantHash, P>) -> RecordCacheTotals {
    partitions
        .values()
        .fold(RecordCacheTotals::default(), |acc, cache| {
            RecordCacheTotals {
                charged_bytes: acc.charged_bytes.saturating_add(cache.charged()),
                entries: acc.entries.saturating_add(cache.len() as u64),
            }
        })
}

/// Charged cost of one cached compaction entry beyond its variable-length
/// members: the `CompactionRecord` struct, its `Arc` allocation, the key
/// `String` header held twice (map key and order queue) and the two
/// collections' slot overhead. The members that vary in length are charged
/// separately by [`compaction_entry_resident_bytes`].
const COMPACTION_ENTRY_FIXED_BYTES: u64 = 320;
/// Charged cost of one decoded `CompactionInputIdentity`: the struct itself
/// (a `String` header and two `u64`s) as it sits in the `inputs` vector. Its
/// `writer_id` heap allocation is charged on top, per input.
const COMPACTION_INPUT_FIXED_BYTES: u64 = 40;
/// Charged cost of one decoded `CompactionPart` struct as it sits in the
/// `parts` vector: three `Vec<u8>` headers (72), four `u64`s (32), two `i64`s
/// (16), two `u32`s (8) and the `declared_column_stats` vector header (24),
/// which is 152 rounded up to the next multiple of 16. Its byte vectors and
/// statistics are charged on top.
const COMPACTION_PART_FIXED_BYTES: u64 = 160;
/// Charged cost of one decoded `DeclaredColumnMinMax` struct: a `String`
/// header, a `u32` type tag, two optional message-typed extrema, a `u64` null
/// count, and the ADR-4628 statistics (an `Option<i64>` narrow `sum`, a
/// `Vec<u8>` `sum_wide` header, and an `Option<u64>` `zero_count`). Taken as
/// the struct's own `size_of`, so growing the proto re-derives the charge
/// rather than leaving a hand number stale, the way [`L0_DERIVED_SLOT_BYTES`]
/// does. The column name's heap allocation is charged on top, as is the
/// `sum_wide` heap (16 bytes when a wide sum is present), since both are held
/// off the struct. Both record types carry this same struct, so both charge it
/// the same way: on a `CompactionPart` via
/// [`compaction_entry_resident_bytes`], on a `CommitRecord` via
/// [`commit_entry_resident_bytes`].
const DECLARED_COLUMN_STAT_FIXED_BYTES: u64 =
    std::mem::size_of::<ravel_proto::commit::v1::DeclaredColumnMinMax>() as u64;

/// Estimated live heap one cached compaction entry holds, the figure
/// [`CompactionTenantCache`] evicts against.
///
/// A `CompactionRecord` carries one `CompactionInputIdentity` per compacted L0
/// segment and one `CompactionPart` per output object, neither capped by the
/// format (proto/ravel/commit.proto) nor by
/// `ravel_commit::record::validate_compaction`, so its size is not a constant
/// and an entry-count bound does not bound this cache's memory. Same basis as
/// the column-statistics cache's own
/// [`heap_bytes`](crate::column_stats_resolve::LoadedColumnStats::heap_bytes):
/// every struct that is held, plus every heap allocation hanging off it. An
/// estimate, not a measurement of the allocator.
fn compaction_entry_resident_bytes(key: &str, record: &CompactionRecord) -> u64 {
    let inputs: u64 = record
        .inputs
        .iter()
        .map(|input| COMPACTION_INPUT_FIXED_BYTES + input.writer_id.len() as u64)
        .sum();
    let parts: u64 = record
        .parts
        .iter()
        .map(|part| {
            let stats: u64 = part
                .declared_column_stats
                .iter()
                .map(|stat| {
                    DECLARED_COLUMN_STAT_FIXED_BYTES
                        + stat.name.len() as u64
                        + stat.sum_wide.len() as u64
                })
                .sum();
            COMPACTION_PART_FIXED_BYTES
                + part.first_series_id.len() as u64
                + part.last_series_id.len() as u64
                + part.content_hash.len() as u64
                + stats
        })
        .sum();
    COMPACTION_ENTRY_FIXED_BYTES
        + 2 * key.len() as u64
        + record.tenant_hash.len() as u64
        + record.input_set_hash.len() as u64
        + record
            .count_index
            .as_ref()
            .map_or(0, |index| index.blake3.len() as u64)
        + inputs
        + parts
}

struct CompactionEntry {
    record: Arc<CompactionRecord>,
    /// Size of the raw object this was decoded from, for the accounting a hit
    /// records (see the module docs); not what eviction charges.
    bytes: u64,
    /// The reservation on the process memory budget for what this entry is
    /// charged against the byte budgets ([`compaction_entry_resident_bytes`]).
    /// Dropped with the entry, so leaving the cache releases exactly the bytes
    /// it was charged.
    charge: Reservation,
    use_tick: u64,
}

impl CompactionEntry {
    fn resident_bytes(&self) -> u64 {
        self.charge.size()
    }
}

#[derive(Default)]
struct CompactionTenantCache {
    entries: HashMap<String, CompactionEntry>,
    /// Recency index, least-recently-used first, on the shared
    /// [`RecordCaches`] clock, as [`TenantCache::by_use`].
    by_use: BTreeMap<u64, String>,
    /// Summed [`CompactionEntry::resident_bytes`] of everything in `entries`.
    charged_bytes: u64,
}

impl CompactionTenantCache {
    /// Return the record for `key` and mark it used at `tick`.
    fn touch(&mut self, key: &str, tick: u64) -> Option<(Arc<CompactionRecord>, u64)> {
        let entry = self.entries.get_mut(key)?;
        let previous = entry.use_tick;
        entry.use_tick = tick;
        let hit = (entry.record.clone(), entry.bytes);
        self.by_use.remove(&previous);
        self.by_use.insert(tick, key.to_string());
        Some(hit)
    }

    /// Admit `record` at recency `tick` and return what it is charged; a key
    /// already held has its recency refreshed and is charged nothing more.
    /// The charge is [`compaction_entry_resident_bytes`], because a single
    /// compaction record can hold thousands of inputs and so cost hundreds of
    /// times what an ordinary commit-record entry does. Eviction is the
    /// caller's ([`RecordCaches::settle`]).
    /// `charge` is the reservation for that charge, dropped (released) when
    /// the key is already held.
    fn insert(
        &mut self,
        key: String,
        record: Arc<CompactionRecord>,
        bytes: u64,
        tick: u64,
        charge: Reservation,
    ) -> u64 {
        if self.touch(&key, tick).is_some() {
            return 0;
        }
        let resident_bytes = charge.size();
        self.charged_bytes = self.charged_bytes.saturating_add(resident_bytes);
        self.entries.insert(
            key.clone(),
            CompactionEntry {
                record,
                bytes,
                charge,
                use_tick: tick,
            },
        );
        self.by_use.insert(tick, key);
        resident_bytes
    }
}

impl Partition for CompactionTenantCache {
    fn charged(&self) -> u64 {
        self.charged_bytes
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn lru(&self) -> Option<(u64, u64)> {
        note_partition_inspection();
        let (tick, key) = self.by_use.first_key_value()?;
        Some((
            *tick,
            self.entries.get(key).map_or(0, |e| e.resident_bytes()),
        ))
    }

    fn pop_lru(&mut self) -> Option<u64> {
        let (_, key) = self.by_use.pop_first()?;
        let freed = self.entries.remove(&key).map_or(0, |e| e.resident_bytes());
        self.charged_bytes = self.charged_bytes.saturating_sub(freed);
        Some(freed)
    }
}

/// Decoded compaction-record cache, partitioned by tenant and keyed by full
/// object key, like [`RecordCache`] (docs/catalog-and-mvcc.md step 2:
/// compaction records are cached the same way commit records are), bounded in
/// BYTES as well as in entries like [`RecordCache`]: a compaction record's size
/// grows with its input list, so an entry count does not bound its memory (see
/// [`compaction_entry_resident_bytes`] and
/// [`CatalogConfig::compaction_cache_max_bytes_per_tenant`](crate::CatalogConfig::compaction_cache_max_bytes_per_tenant)).
/// Evicts least recently used, and shares its store and any process-wide
/// budget with the [`RecordCache`] beside it ([`RecordCaches`]).
/// Compaction records are immutable once published, so entries are only ever
/// budget evicted, except for one trigger: when a resolver observes a
/// bucket's retention tombstone it drops that bucket's cached compaction
/// records via [`CompactionRecordCache::invalidate_prefix`] (ADR-0010 §10,
/// the same tombstone-observation invalidation as [`RecordCache`]). Exclusion
/// itself already happens at resolution before the cache matters, so this is a
/// hygiene trigger, not a correctness dependency; it keeps a later
/// token-fallback GET from serving a record the sweep is about to remove.
pub(crate) struct CompactionRecordCache {
    shared: Arc<RecordCaches>,
}

impl Default for CompactionRecordCache {
    fn default() -> Self {
        RecordCaches::split(None).1
    }
}

impl CompactionRecordCache {
    pub(crate) fn get(
        &self,
        tenant: &TenantHash,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Option<Arc<CompactionRecord>> {
        let hit = {
            let mut state = self.shared.state.lock();
            let tick = state.tick();
            state.reindexing(Side::Compaction, tenant, |state| {
                state
                    .compaction
                    .get_mut(tenant)
                    .and_then(|c| c.touch(key, tick))
            })
        };
        let counters = self.shared.counters(Side::Compaction);
        match hit {
            Some((record, bytes)) => {
                counters.hits.fetch_add(1, Ordering::Relaxed);
                accounting.record_cache_hit();
                accounting.add_cache_bytes(bytes);
                Some(record)
            }
            None => {
                counters.misses.fetch_add(1, Ordering::Relaxed);
                accounting.record_cache_miss();
                None
            }
        }
    }

    /// Admit `record` for `tenant` and evict back inside the bounds (see
    /// [`RecordCaches`]). `capacity` and `max_bytes` are the tenant's own
    /// bound; a `capacity` of `0` (the `cache_capacity_per_tenant == 0`
    /// disabled sentinel) admits nothing, with or without a process-wide
    /// budget, as on [`RecordCache::insert`].
    pub(crate) fn insert(
        &self,
        tenant: TenantHash,
        key: String,
        record: Arc<CompactionRecord>,
        bytes: u64,
        capacity: usize,
        max_bytes: u64,
    ) {
        if capacity == 0 {
            return;
        }
        let charge = self
            .shared
            .charge(compaction_entry_resident_bytes(&key, &record));
        let mut state = self.shared.state.lock();
        let tick = state.tick();
        let Some(charge) = charge else {
            let held = state.reindexing(Side::Compaction, &tenant, |state| {
                state
                    .compaction
                    .get_mut(&tenant)
                    .and_then(|c| c.touch(&key, tick))
                    .is_some()
            });
            drop(state);
            if !held {
                self.shared.note_declined(Side::Compaction);
            }
            return;
        };
        let added = state.reindexing(Side::Compaction, &tenant, |state| {
            state
                .compaction
                .entry(tenant)
                .or_default()
                .insert(key, record, bytes, tick, charge)
        });
        if added == 0 {
            return;
        }
        state.charged_total = state.charged_total.saturating_add(added);
        self.shared
            .settle(&mut state, Side::Compaction, &tenant, capacity, max_bytes);
    }

    /// Drop every cached compaction record for `tenant` whose key starts with
    /// `prefix` (ADR-0010 §10 tombstone-observation invalidation). Not counted
    /// as an eviction.
    pub(crate) fn invalidate_prefix(&self, tenant: &TenantHash, prefix: &str) {
        let mut state = self.shared.state.lock();
        let dropped = state.reindexing(Side::Compaction, tenant, |state| {
            let Some(cache) = state.compaction.get_mut(tenant) else {
                return 0;
            };
            let mut dropped: u64 = 0;
            cache.entries.retain(|k, entry| {
                if k.starts_with(prefix) {
                    dropped = dropped.saturating_add(entry.resident_bytes());
                    false
                } else {
                    true
                }
            });
            cache.charged_bytes = cache.charged_bytes.saturating_sub(dropped);
            cache.by_use.retain(|_, k| !k.starts_with(prefix));
            dropped
        });
        state.charged_total = state.charged_total.saturating_sub(dropped);
    }

    /// Charged residency currently held for `tenant`, the figure eviction
    /// holds inside
    /// [`CatalogConfig::compaction_cache_max_bytes_per_tenant`](crate::CatalogConfig::compaction_cache_max_bytes_per_tenant).
    #[cfg(test)]
    pub(crate) fn charged_bytes(&self, tenant: &TenantHash) -> u64 {
        self.shared
            .state
            .lock()
            .compaction
            .get(tenant)
            .map_or(0, |cache| cache.charged_bytes)
    }

    /// Number of entries currently resident for `tenant`.
    #[cfg(test)]
    pub(crate) fn entry_count(&self, tenant: &TenantHash) -> usize {
        self.shared
            .state
            .lock()
            .compaction
            .get(tenant)
            .map_or(0, |cache| cache.entries.len())
    }

    /// Charged residency and entry count summed over every tenant, the
    /// figures `/metrics` reports for this cache.
    pub(crate) fn totals(&self) -> RecordCacheTotals {
        let state = self.shared.state.lock();
        totals_of(&state.compaction)
    }

    /// Hits, misses and evictions since the process started.
    pub(crate) fn counters(&self) -> RecordCacheCounters {
        self.shared.counters(Side::Compaction).snapshot()
    }

    /// Admissions to this cache the process memory budget declined since the
    /// process started (see [`RecordCaches`]).
    pub(crate) fn declined(&self) -> u64 {
        self.shared.counters(Side::Compaction).declined()
    }

    /// Drop the whole per-tenant outer-map entry for `tenant` (ADR-0069
    /// decision 2). Returns whether an entry was present. Compaction records
    /// are immutable and re-derivable, so a later miss re-GETs and re-decodes.
    /// Not counted as an eviction.
    pub(crate) fn evict_tenant(&self, tenant: &TenantHash) -> bool {
        let mut state = self.shared.state.lock();
        let Some(cache) = state.reindexing(Side::Compaction, tenant, |state| {
            state.compaction.remove(tenant)
        }) else {
            return false;
        };
        state.charged_total = state.charged_total.saturating_sub(cache.charged_bytes);
        true
    }
}

/// What [`HeadCache`] holds for one (tenant, signal): a decoded HEAD, or the
/// record that a query resolve's HEAD GET returned `NotFound`.
#[derive(Clone)]
pub(crate) enum CachedHead {
    Present(Arc<DecodedHead>),
    Absent,
}

struct HeadCacheEntry {
    head: CachedHead,
    bytes: u64,
    /// Monotonic reading taken at or before the GET that read `head`.
    cached_at_mono_ns: u64,
}

impl HeadCacheEntry {
    /// The same inclusive TTL rule [`HeadCache::get`] serves by.
    fn is_fresh(&self, now_mono_ns: u64, ttl_ns: i64) -> bool {
        let age_ns = now_mono_ns.saturating_sub(self.cached_at_mono_ns);
        i64::try_from(age_ns).is_ok_and(|age_ns| age_ns <= ttl_ns)
    }
}

/// What an insert into [`HeadCache`] is judged against.
#[derive(Clone, Copy)]
pub(crate) struct HeadCacheBounds {
    /// A reading, taken for this insert, of the clock later passed to
    /// [`HeadCache::get`].
    pub(crate) now_mono_ns: u64,
    pub(crate) ttl_ns: i64,
    pub(crate) capacity: usize,
}

/// State behind [`HeadCache`]'s single lock: the entry map plus its
/// insertion order, so capacity-cap eviction can pop the oldest (tenant, signal) pair
/// without a second, separately-lockable structure racing the first.
#[derive(Default)]
struct HeadCacheState {
    entries: HashMap<(TenantHash, Signal), HeadCacheEntry>,
    order: std::collections::VecDeque<(TenantHash, Signal)>,
}

impl HeadCacheState {
    /// Drop every entry [`HeadCache::get`] would no longer serve.
    fn drop_expired(&mut self, now_mono_ns: u64, ttl_ns: i64) {
        self.entries
            .retain(|_, entry| entry.is_fresh(now_mono_ns, ttl_ns));
        let entries = &self.entries;
        self.order.retain(|key| entries.contains_key(key));
    }

    /// Evict the oldest absence, else the oldest entry. Returns false when
    /// the cache is empty.
    fn evict_one_preferring_absence(&mut self) -> bool {
        let entries = &self.entries;
        let position = self
            .order
            .iter()
            .position(|key| {
                entries
                    .get(key)
                    .is_some_and(|entry| matches!(entry.head, CachedHead::Absent))
            })
            .or_else(|| (!self.order.is_empty()).then_some(0));
        let Some(position) = position else {
            return false;
        };
        if let Some(key) = self.order.remove(position) {
            self.entries.remove(&key);
        }
        true
    }
}

/// Decoded-HEAD cache, one entry per (tenant, signal), with a TTL
/// (`head_cache_ttl`, default 30s) and a capacity-cap bound on the number of
/// (tenant, signal) pairs held at once.
///
/// An entry's age is measured on a monotonic clock, never the wall clock
/// (ADR-1133, clock-reading amendment). The caller supplies the insert stamp,
/// read at or before the HEAD GET was issued; [`HeadCache::get`] reads the
/// clock it is handed at the comparison itself, so no earlier reading can
/// under-measure an entry's age.
///
/// An absence entry ([`CachedHead::Absent`]) counts against the same capacity
/// but is only admitted while it evicts nothing: at capacity a new absence is
/// not cached, so it never displaces a present HEAD. A present HEAD inserted
/// at capacity evicts the oldest absence first and the oldest present HEAD
/// only when no absence is held, and an absence never replaces an unexpired
/// present HEAD. Both inserts drop expired entries before judging capacity.
#[derive(Default)]
pub(crate) struct HeadCache {
    state: Mutex<HeadCacheState>,
}

impl HeadCache {
    /// The entry for (tenant, signal) if its age on `clock`, read here, is at
    /// most `ttl_ns` (inclusive).
    pub(crate) fn get(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        clock: &dyn MonotonicClock,
        ttl_ns: i64,
        accounting: &QueryAccounting,
    ) -> Option<CachedHead> {
        let state = self.state.lock();
        let fresh = state.entries.get(&(*tenant, signal)).and_then(|entry| {
            entry
                .is_fresh(clock.now_nanos(), ttl_ns)
                .then(|| (entry.head.clone(), entry.bytes))
        });
        drop(state);
        match fresh {
            Some((head, bytes)) => {
                accounting.record_cache_hit();
                accounting.add_cache_bytes(bytes);
                Some(head)
            }
            None => {
                accounting.record_cache_miss();
                None
            }
        }
    }

    /// Cache `head` for (tenant, signal). `stamp_mono_ns` is a reading of the
    /// same monotonic clock later passed to [`HeadCache::get`], taken at or
    /// before the GET that read `head` was issued. A new pair at capacity
    /// evicts the oldest absence, or the oldest present HEAD when no absence
    /// is held.
    pub(crate) fn insert(
        &self,
        tenant: TenantHash,
        signal: Signal,
        head: Arc<DecodedHead>,
        bytes: u64,
        stamp_mono_ns: u64,
        bounds: HeadCacheBounds,
    ) {
        let capacity = bounds.capacity.max(1);
        let mut state = self.state.lock();
        let entry_key = (tenant, signal);
        if !state.entries.contains_key(&entry_key) {
            if state.entries.len() >= capacity {
                state.drop_expired(bounds.now_mono_ns, bounds.ttl_ns);
            }
            while state.entries.len() >= capacity {
                if !state.evict_one_preferring_absence() {
                    break;
                }
            }
            state.order.push_back(entry_key);
        }
        state.entries.insert(
            entry_key,
            HeadCacheEntry {
                head: CachedHead::Present(head),
                bytes,
                cached_at_mono_ns: stamp_mono_ns,
            },
        );
    }

    /// Record that (tenant, signal) has no HEAD, stamped like
    /// [`HeadCache::insert`]. Replaces an existing absence or an expired
    /// present HEAD for the pair, never an unexpired present HEAD: a GET that
    /// returned NotFound may finish after a peer's GET cached the HEAD
    /// published since. For a pair not yet held it is skipped when the cache
    /// is at capacity after expired entries are dropped, so an absence never
    /// evicts another entry.
    pub(crate) fn insert_absent(
        &self,
        tenant: TenantHash,
        signal: Signal,
        stamp_mono_ns: u64,
        bounds: HeadCacheBounds,
    ) {
        let mut state = self.state.lock();
        let entry_key = (tenant, signal);
        match state.entries.get(&entry_key) {
            Some(entry)
                if matches!(entry.head, CachedHead::Present(_))
                    && entry.is_fresh(bounds.now_mono_ns, bounds.ttl_ns) =>
            {
                return;
            }
            Some(_) => {}
            None => {
                let capacity = bounds.capacity.max(1);
                if state.entries.len() >= capacity {
                    state.drop_expired(bounds.now_mono_ns, bounds.ttl_ns);
                }
                if state.entries.len() >= capacity {
                    return;
                }
                state.order.push_back(entry_key);
            }
        }
        state.entries.insert(
            entry_key,
            HeadCacheEntry {
                head: CachedHead::Absent,
                bytes: 0,
                cached_at_mono_ns: stamp_mono_ns,
            },
        );
    }

    /// Drop every `(tenant, signal)` entry for `tenant` (ADR-0069 decision 2,
    /// idle-tenant state eviction). Returns the number of entries removed (one
    /// per signal held). A decoded HEAD is TTL-revalidated and re-read on a
    /// miss, so eviction only costs a re-read, never correctness.
    pub(crate) fn evict_tenant(&self, tenant: &TenantHash) -> usize {
        let mut state = self.state.lock();
        let before = state.entries.len();
        state.entries.retain(|(t, _), _| t != tenant);
        state.order.retain(|(t, _)| t != tenant);
        before - state.entries.len()
    }
}

/// Monotonic recency clock the decoded-output caches stamp their entries
/// with. The two caches of one [`DecodedCaches`] share one clock, so a
/// memory-pressure eviction pass can order entries by when they were last
/// used rather than by which of the two caches happens to hold them.
#[derive(Default)]
pub(crate) struct RecencyClock(AtomicU64);

impl RecencyClock {
    /// The next stamp. Wrapping is not a concern: a process would have to
    /// touch these caches 2^64 times to reach it.
    fn next(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed)
    }
}

/// One cached decoded value plus the recency stamp that positions it in
/// [`DecodedTenantCache::by_use`].
struct DecodedEntry<V> {
    value: Arc<V>,
    /// Size of the raw object this was decoded from, for the accounting a hit
    /// records (see the module docs). Not the decoded size the value's own
    /// [`Reservation`](ravel_memory::Reservation) charges.
    bytes: u64,
    /// The bytes the value's reservation holds, captured at insert. A
    /// reservation's size never changes, so this stays equal to it.
    reserved_bytes: u64,
    use_tick: u64,
}

struct DecodedTenantCache<V> {
    entries: HashMap<String, DecodedEntry<V>>,
    /// Recency index, least-recently-used first: `use_tick -> key`, in step
    /// with `entries`, the same shape and for the same reason as
    /// [`TenantCache::by_use`].
    by_use: std::collections::BTreeMap<u64, String>,
    /// Summed [`DecodedEntry::reserved_bytes`] of everything in `entries`.
    reserved_bytes: u64,
}

impl<V> Default for DecodedTenantCache<V> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            by_use: std::collections::BTreeMap::new(),
            reserved_bytes: 0,
        }
    }
}

impl<V> DecodedTenantCache<V> {
    /// Return the entry for `key` and mark it used at `tick`, or `None` when
    /// absent (an absent key leaves the recency order untouched).
    fn touch(&mut self, key: &str, tick: u64) -> Option<(Arc<V>, u64)> {
        let entry = self.entries.get_mut(key)?;
        let previous = entry.use_tick;
        entry.use_tick = tick;
        let hit = (entry.value.clone(), entry.bytes);
        self.by_use.remove(&previous);
        self.by_use.insert(tick, key.to_string());
        Some(hit)
    }

    /// Admit `value`, whose reservation holds `reserved_bytes`, and evict
    /// least-recently-used until the tenant holds at most `capacity` entries.
    /// A key already held keeps its stored value (these objects are immutable)
    /// and only refreshes its recency; the offered value is not held, so it
    /// adds nothing to [`Self::reserved_bytes`].
    fn insert(
        &mut self,
        key: String,
        value: Arc<V>,
        bytes: u64,
        reserved_bytes: u64,
        capacity: usize,
        tick: u64,
    ) {
        if self.touch(&key, tick).is_some() {
            return;
        }
        self.entries.insert(
            key.clone(),
            DecodedEntry {
                value,
                bytes,
                reserved_bytes,
                use_tick: tick,
            },
        );
        self.reserved_bytes = self.reserved_bytes.saturating_add(reserved_bytes);
        self.by_use.insert(tick, key);
        while self.entries.len() > capacity.max(1) {
            if self.remove_lru().is_none() {
                break;
            }
        }
    }

    /// The stamp of this tenant's least-recently-used entry.
    fn lru_tick(&self) -> Option<u64> {
        self.by_use.keys().next().copied()
    }

    /// Remove this tenant's least-recently-used entry and return it, so the
    /// caller decides where the value (and so its reservation) is dropped.
    fn remove_lru(&mut self) -> Option<DecodedEntry<V>> {
        let (_, key) = self.by_use.pop_first()?;
        let entry = self.entries.remove(&key)?;
        self.reserved_bytes = self.reserved_bytes.saturating_sub(entry.reserved_bytes);
        Some(entry)
    }

    /// This tenant's entries no reader holds (the cache's `Arc` is the
    /// value's only strong handle), least-recently-used first, as
    /// `(use_tick, reserved_bytes)`.
    fn unheld_by_use(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.by_use.iter().filter_map(|(tick, key)| {
            self.entries
                .get(key.as_str())
                .filter(|entry| Arc::strong_count(&entry.value) == 1)
                .map(|entry| (*tick, entry.reserved_bytes))
        })
    }

    /// Remove the entry stamped `tick` and return it, or `None` when no entry
    /// carries that stamp.
    fn remove_at(&mut self, tick: u64) -> Option<DecodedEntry<V>> {
        let key = self.by_use.remove(&tick)?;
        let entry = self.entries.remove(&key)?;
        self.reserved_bytes = self.reserved_bytes.saturating_sub(entry.reserved_bytes);
        Some(entry)
    }
}

/// Which of [`DecodedCaches`]' two caches a [`PressureCandidate`] sits in.
#[derive(Clone, Copy)]
enum PressureSide {
    Parts,
    Postings,
}

/// An entry no reader holds, as [`DecodedCaches::evict_for_pressure`] found
/// it at the start of its pass.
#[derive(Clone, Copy)]
struct PressureCandidate {
    use_tick: u64,
    side: PressureSide,
    tenant: TenantHash,
    reserved_bytes: u64,
}

/// Append every entry of `tenants` no reader holds to `out`, and return
/// their summed reservation bytes.
fn collect_unheld<V>(
    tenants: &HashMap<TenantHash, DecodedTenantCache<V>>,
    side: PressureSide,
    out: &mut Vec<PressureCandidate>,
) -> u64 {
    let mut sum = 0u64;
    for (tenant, cache) in tenants {
        out.extend(cache.unheld_by_use().map(|(use_tick, reserved_bytes)| {
            sum = sum.saturating_add(reserved_bytes);
            PressureCandidate {
                use_tick,
                side,
                tenant: *tenant,
                reserved_bytes,
            }
        }));
    }
    sum
}

/// The summed [`DecodedEntry::reserved_bytes`] of `entries`.
fn summed_reserved_bytes<V>(entries: &[DecodedEntry<V>]) -> u64 {
    entries
        .iter()
        .fold(0u64, |sum, entry| sum.saturating_add(entry.reserved_bytes))
}

/// Remove `tenant`'s entry stamped `tick`, and the tenant's map entry with
/// it when that was its last, so a later scan does not walk an empty shell.
fn remove_tenant_entry<V>(
    tenants: &mut HashMap<TenantHash, DecodedTenantCache<V>>,
    tenant: &TenantHash,
    tick: u64,
) -> Option<DecodedEntry<V>> {
    let cache = tenants.get_mut(tenant)?;
    let entry = cache.remove_at(tick);
    if cache.entries.is_empty() {
        tenants.remove(tenant);
    }
    entry
}

/// A cache of decoded objects that each carry their own memory reservation
/// ([`crate::charged::Charged`]), partitioned by tenant. The objects are
/// content-addressed and immutable, so an entry never needs invalidating.
///
/// # Eviction rule
///
/// Three bounds, all least-recently-used:
///
/// - Per tenant, the configured entry cap (`snapshot_cache_parts` for
///   [`PartCache`], `postings_cache_entries` for [`PostingsCache`]), applied
///   on insert.
/// - Across every tenant of BOTH caches, on insert, the byte bound
///   (`decoded_cache_max_bytes`, unset by default): after the per-tenant
///   insert, [`DecodedCaches`] drops entries least-recently-used first until
///   the two caches together hold at most that many reservation bytes
///   ([`DecodedEntry::reserved_bytes`], not the raw object size). A value
///   whose own reservation exceeds the bound is not cached at all, so it
///   cannot flush the other entries. The two caches are read under separate
///   locks, so concurrent inserts can leave them briefly above the bound.
/// - Across every tenant of BOTH caches, on memory pressure:
///   [`DecodedCaches::evict_until_fits`] drops entries least-recently-used
///   first until the catalog's own refused decode would fit, and
///   [`DecodedCaches::evict_for_pressure`] drops entries no reader holds,
///   least-recently-used first, for another consumer's refused reservation. Without it, a finite
///   [`ravel_memory::MemoryBudget`] wired into the catalog could be held
///   entirely by other tenants' cached entries, and every later decode would
///   be refused with nothing able to give the memory back. A reservation
///   that would not fit even with both caches empty takes no such pass: see
///   [`crate::Catalog::reserve_decoded`]. Nor does a pressure shortfall
///   larger than the unheld entries' summed reservations: see
///   [`DecodedCaches::evict_for_pressure`].
///
/// An entry evicted by any of these bounds releases its reservation only when the
/// last `Arc` to it drops; [`DecodedCaches::evict_for_pressure`] alone skips
/// an entry a reader holds, so every entry it drops is released at once. A resolve that is still holding the value keeps it
/// charged to the budget after the cache has forgotten it, so an eviction
/// pass can free less than the entries it dropped were charged; the pass
/// bounds itself by the number of entries it removes rather than by the bytes
/// it frees, and so always terminates.
pub(crate) struct DecodedCache<V> {
    tenants: Mutex<HashMap<TenantHash, DecodedTenantCache<V>>>,
    /// Summed [`DecodedTenantCache::reserved_bytes`] across `tenants`,
    /// changed only under that lock, so [`Self::reserved_bytes_unlocked`]
    /// can read it without taking the lock.
    reserved_total: AtomicU64,
    clock: Arc<RecencyClock>,
}

impl<V> Default for DecodedCache<V> {
    fn default() -> Self {
        Self::with_clock(Arc::new(RecencyClock::default()))
    }
}

impl<V> DecodedCache<V> {
    fn with_clock(clock: Arc<RecencyClock>) -> Self {
        Self {
            tenants: Mutex::new(HashMap::new()),
            reserved_total: AtomicU64::new(0),
            clock,
        }
    }

    /// Move [`Self::reserved_total`] from a tenant's `before` to its `after`.
    /// Call only while holding the map lock.
    fn track_reserved(&self, before: u64, after: u64) {
        let _ = self
            .reserved_total
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |total| {
                Some(if after >= before {
                    total.saturating_add(after - before)
                } else {
                    total.saturating_sub(before - after)
                })
            });
    }

    pub(crate) fn get(
        &self,
        tenant: &TenantHash,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Option<Arc<V>> {
        let tick = self.clock.next();
        let hit = self
            .tenants
            .lock()
            .get_mut(tenant)
            .and_then(|c| c.touch(key, tick));
        match hit {
            Some((value, bytes)) => {
                accounting.record_cache_hit();
                accounting.add_cache_bytes(bytes);
                Some(value)
            }
            None => {
                accounting.record_cache_miss();
                None
            }
        }
    }

    /// Bytes the reservations of every entry this cache holds carry, across
    /// every tenant: the most that dropping all of them could return to a
    /// budget. An entry a live resolve also holds an `Arc` to is counted in
    /// full although dropping it frees nothing until that `Arc` goes, so this
    /// is an upper bound on what eviction frees, never an underestimate.
    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.tenants
            .lock()
            .values()
            .fold(0u64, |sum, cache| sum.saturating_add(cache.reserved_bytes))
    }

    /// [`Self::reserved_bytes`] without taking the map lock: the total is
    /// kept in step under it, so a read racing an insert or an eviction sees
    /// the value from one side of it.
    fn reserved_bytes_unlocked(&self) -> u64 {
        self.reserved_total.load(Ordering::Relaxed)
    }

    /// Drop the whole per-tenant outer-map entry for `tenant` (ADR-0069
    /// decision 2). Returns whether an entry was present. These objects are
    /// content-addressed and immutable, so a later miss re-fetches and
    /// re-decodes.
    pub(crate) fn evict_tenant(&self, tenant: &TenantHash) -> bool {
        let mut tenants = self.tenants.lock();
        let Some(removed) = tenants.remove(tenant) else {
            return false;
        };
        self.track_reserved(removed.reserved_bytes, 0);
        drop(tenants);
        drop(removed);
        true
    }

    /// The stamp of the least-recently-used entry across every tenant, or
    /// `None` when nothing is cached.
    fn lru_tick(&self) -> Option<u64> {
        self.tenants
            .lock()
            .values()
            .filter_map(|cache| cache.lru_tick())
            .min()
    }

    /// Drop the least-recently-used entry across every tenant, returning its
    /// [`DecodedEntry::reserved_bytes`], or `None` when nothing is cached.
    /// The evicted value is dropped after the map lock is released: dropping
    /// it frees a whole decoded part or postings object, and running a
    /// deallocation that size under the mutex would hold off every
    /// concurrent `get` and `insert` on this cache for its duration. The
    /// returned bytes are not what returns the memory to the budget -- the
    /// reservation goes back only when the last `Arc` to the value drops,
    /// which is here when no reader holds it and later when one does.
    fn evict_lru_bytes(&self) -> Option<u64> {
        let mut tenants = self.tenants.lock();
        let oldest = tenants
            .iter()
            .filter_map(|(tenant, cache)| cache.lru_tick().map(|tick| (tick, *tenant)))
            .min();
        let (_, tenant) = oldest?;
        let evicted = tenants.get_mut(&tenant).and_then(|c| c.remove_lru());
        // A tenant whose last entry just went leaves no empty shell behind,
        // so a later scan does not walk it.
        if tenants
            .get(&tenant)
            .is_some_and(|cache| cache.entries.is_empty())
        {
            tenants.remove(&tenant);
        }
        if let Some(entry) = &evicted {
            self.track_reserved(entry.reserved_bytes, 0);
        }
        drop(tenants);
        evicted.map(|entry| entry.reserved_bytes)
    }

    /// Number of entries currently resident for `tenant`.
    #[cfg(test)]
    pub(crate) fn entry_count(&self, tenant: &TenantHash) -> usize {
        self.tenants
            .lock()
            .get(tenant)
            .map_or(0, |cache| cache.entries.len())
    }

    /// Whether `key` is resident for `tenant`, without marking it used.
    #[cfg(test)]
    pub(crate) fn contains(&self, tenant: &TenantHash, key: &str) -> bool {
        self.tenants
            .lock()
            .get(tenant)
            .is_some_and(|cache| cache.entries.contains_key(key))
    }

    /// Number of entries currently resident across every tenant.
    #[cfg(test)]
    pub(crate) fn total_entries(&self) -> usize {
        self.tenants
            .lock()
            .values()
            .map(|cache| cache.entries.len())
            .sum()
    }
}

impl<T> DecodedCache<Charged<T>> {
    /// Private: production inserts go through [`DecodedCaches::insert_part`]
    /// and [`DecodedCaches::insert_postings`], which apply the byte bound.
    fn insert(
        &self,
        tenant: TenantHash,
        key: String,
        value: Arc<Charged<T>>,
        bytes: u64,
        capacity: usize,
    ) {
        let tick = self.clock.next();
        let reserved_bytes = value.reserved_bytes();
        let mut tenants = self.tenants.lock();
        let cache = tenants.entry(tenant).or_default();
        let before = cache.reserved_bytes;
        cache.insert(key, value, bytes, reserved_bytes, capacity, tick);
        let after = cache.reserved_bytes;
        self.track_reserved(before, after);
    }
}

/// Decoded snapshot-part cache (`snapshot_cache_parts`). See
/// [`DecodedCache`] for the eviction rule.
pub(crate) type PartCache = DecodedCache<ChargedPart>;

/// Decoded name-postings cache (`postings_cache_entries`). See
/// [`DecodedCache`] for the eviction rule.
pub(crate) type PostingsCache = DecodedCache<ChargedPostings>;

/// The two decoded-output caches a [`Catalog`](crate::Catalog) holds, together
/// with the recency clock they share.
///
/// They are grouped because memory pressure is answered by both at once: a
/// decode refused by the process [`ravel_memory::MemoryBudget`] gives the
/// caches a chance to hand memory back before it fails, and which of the two
/// holds the coldest entry is not something the refused caller should have to
/// know.
pub(crate) struct DecodedCaches {
    parts: PartCache,
    postings: PostingsCache,
    /// Entries dropped by [`Self::evict_until_fits`] and
    /// [`Self::evict_for_pressure`], cumulative.
    memory_evictions: AtomicU64,
    /// The byte bound on [`Self::reserved_bytes`] applied after each insert
    /// (`CatalogConfig::decoded_cache_max_bytes`); `u64::MAX` when unset.
    max_bytes: AtomicU64,
    /// Entries dropped by the byte bound, cumulative. Kept apart from
    /// [`Self::memory_evictions`], which counts only evictions made for a
    /// refused reservation.
    byte_bound_evictions: AtomicU64,
    /// Values not cached because their own reservation exceeds the byte
    /// bound, cumulative. Each one is decoded again on its next use.
    byte_bound_refusals: AtomicU64,
}

impl Default for DecodedCaches {
    fn default() -> Self {
        let clock = Arc::new(RecencyClock::default());
        Self {
            parts: PartCache::with_clock(Arc::clone(&clock)),
            postings: PostingsCache::with_clock(clock),
            memory_evictions: AtomicU64::new(0),
            max_bytes: AtomicU64::new(u64::MAX),
            byte_bound_evictions: AtomicU64::new(0),
            byte_bound_refusals: AtomicU64::new(0),
        }
    }
}

impl DecodedCaches {
    pub(crate) fn parts(&self) -> &PartCache {
        &self.parts
    }

    pub(crate) fn postings(&self) -> &PostingsCache {
        &self.postings
    }

    /// Set the byte bound on the reservation bytes both caches hold together;
    /// `None` removes it. Applied from the next insert on.
    pub(crate) fn set_max_bytes(&self, max: Option<u64>) {
        self.max_bytes
            .store(max.unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// Cache a decoded snapshot part for `tenant` under the per-tenant entry
    /// cap `capacity` and the byte bound. See [`Self::insert_bounded`].
    pub(crate) fn insert_part(
        &self,
        tenant: TenantHash,
        key: String,
        value: Arc<ChargedPart>,
        bytes: u64,
        capacity: usize,
    ) {
        self.insert_bounded(&self.parts, tenant, key, value, bytes, capacity);
    }

    /// Cache a decoded name-postings object for `tenant` under the per-tenant
    /// entry cap `capacity` and the byte bound. See [`Self::insert_bounded`].
    pub(crate) fn insert_postings(
        &self,
        tenant: TenantHash,
        key: String,
        value: Arc<ChargedPostings>,
        bytes: u64,
        capacity: usize,
    ) {
        self.insert_bounded(&self.postings, tenant, key, value, bytes, capacity);
    }

    /// Insert into `cache`, then drop least-recently-used entries across every
    /// tenant of both caches while [`Self::reserved_bytes`] is above the byte
    /// bound. A value whose own reservation exceeds the bound is refused
    /// before the insert, leaving both caches untouched: admitting it and then
    /// evicting would drop every other entry and then it too. Such a value is
    /// counted in [`Self::byte_bound_refusals`]; the caller still uses the
    /// `Arc` it holds. With no bound set, the insert skips the held-bytes
    /// scan, which takes both caches' locks.
    fn insert_bounded<T>(
        &self,
        cache: &DecodedCache<Charged<T>>,
        tenant: TenantHash,
        key: String,
        value: Arc<Charged<T>>,
        bytes: u64,
        capacity: usize,
    ) {
        let max = self.max_bytes.load(Ordering::Relaxed);
        if value.reserved_bytes() > max {
            self.byte_bound_refusals.fetch_add(1, Ordering::Relaxed);
            return;
        }
        cache.insert(tenant, key, value, bytes, capacity);
        if max == u64::MAX {
            return;
        }
        let mut dropped = 0;
        while self.reserved_bytes() > max {
            if !self.evict_one_lru() {
                break;
            }
            dropped += 1;
        }
        self.byte_bound_evictions
            .fetch_add(dropped, Ordering::Relaxed);
    }

    /// Entries dropped by the byte bound since this catalog was built.
    pub(crate) fn byte_bound_evictions(&self) -> u64 {
        self.byte_bound_evictions.load(Ordering::Relaxed)
    }

    /// Values not cached because their own reservation exceeds the byte
    /// bound, since this catalog was built.
    pub(crate) fn byte_bound_refusals(&self) -> u64 {
        self.byte_bound_refusals.load(Ordering::Relaxed)
    }

    /// Drop everything cached for `tenant` in both caches (ADR-0069
    /// decision 2, idle-tenant state eviction).
    pub(crate) fn evict_tenant(&self, tenant: &TenantHash) {
        self.parts.evict_tenant(tenant);
        self.postings.evict_tenant(tenant);
    }

    /// Give memory back until `want` bytes would fit in `budget`, dropping
    /// cached entries least-recently-used first across every tenant of both
    /// caches. Returns how many entries were dropped.
    ///
    /// The loop runs while `budget.reserved() + want` overflows a `u64` or
    /// exceeds `budget.limit()`, the same test
    /// [`ravel_memory::MemoryBudget::try_reserve`] refuses on. A `want` of 0
    /// therefore still evicts on a budget a `reserve_unchecked` caller pushed
    /// over its limit, until eviction brings it back within the limit.
    ///
    /// The loop is bounded by the number of cached entries, not by the bytes
    /// it frees: an entry a live resolve still holds an `Arc` to stays charged
    /// to the budget after this drops it, so a pass can remove every entry and
    /// free nothing. That is what keeps a caller's retry from spinning.
    ///
    /// It terminates because every step removes one entry and stops as soon as
    /// there is none left to remove, whether or not the budget moved. It is
    /// not bounded by the number of entries present when it started: a
    /// concurrent resolve inserting into either cache lengthens the pass, and
    /// under enough concurrent inserts it ends only when `want` fits.
    ///
    /// A caller whose `want` could not fit even with both caches empty must
    /// not call this at all ([`crate::Catalog::reserve_decoded`] returns its
    /// first refusal instead, see [`Self::reserved_bytes`]): the loop
    /// condition would never become false, so the pass would empty both
    /// caches, across every tenant, for a decode no eviction could admit.
    pub(crate) fn evict_until_fits(&self, budget: &ravel_memory::MemoryBudget, want: u64) -> u64 {
        let mut dropped = 0;
        while budget
            .reserved()
            .checked_add(want)
            .is_none_or(|total| total > budget.limit())
        {
            if !self.evict_one_lru() {
                break;
            }
            dropped += 1;
        }
        self.memory_evictions.fetch_add(dropped, Ordering::Relaxed);
        dropped
    }

    /// Give memory back to another consumer's refused reservation
    /// (ADR-3326 decision 4, pressure-evictor amendment): drop entries no
    /// reader holds, least-recently-used first across every tenant of both
    /// caches, until the dropped entries' [`DecodedEntry::reserved_bytes`]
    /// reach `want`, and return their sum. Every byte returned was released
    /// to the budget by the time this returns.
    ///
    /// An entry a resolve still holds an `Arc` to is skipped: it stays cached
    /// and its bytes count for nothing, since removing it would not release
    /// its reservation. This is the decoded column-block cache's rule
    /// (`DecodedColumnCache::evict_for_pressure`), and it is what keeps a
    /// host-memory gate refusal, which the budget admits when the evictor
    /// reports the shortfall freed, from being admitted on bytes that never
    /// came back. [`Self::evict_until_fits`], the catalog's own decode retry,
    /// keeps dropping held entries.
    ///
    /// A shortfall no eviction can cover leaves the caches intact: when
    /// `want` exceeds the summed reservation bytes of every unheld entry,
    /// this drops nothing and returns 0, as
    /// [`crate::Catalog::reserve_decoded`] declines its own pass for a decode
    /// that could not fit with both caches empty. Emptying every tenant's
    /// entries would not admit the refused reservation, so it would only
    /// cost them a re-fetch and re-decode. A `want` exactly equal to that sum
    /// drops every unheld entry. A `want` above every entry's reservation
    /// bytes, held ones included, is refused before either lock is taken,
    /// from the totals each cache keeps under its lock: a closed host-memory
    /// gate asks for far more than the caches hold on every refusal, and
    /// that refusal then costs no `get` or `insert` a wait. The exact sum
    /// over unheld entries is still taken under the locks for any other
    /// `want`, and the candidates are sorted only once it passes.
    ///
    /// The whole pass runs under both caches' map locks, parts then postings
    /// (no other path holds both). Every new handle to a cached value is
    /// cloned by [`DecodedCache::get`] under its map lock, so the set of
    /// unheld entries, and so the reclaimable sum, cannot change while the
    /// pass holds them, and no concurrent resolve can insert an entry for the
    /// pass to take: it walks only the unheld entries present when it
    /// started, at most once each. The dropped values are released after
    /// both locks are, so their deallocation holds off no `get` or `insert`.
    ///
    /// Unlike [`Self::evict_until_fits`] this does not consult the budget's
    /// `reserved()`: the caller is a different consumer's refusal, not this
    /// catalog's own decode. Each dropped entry is counted on
    /// [`Self::memory_evictions`]; a skipped held entry is not.
    pub(crate) fn evict_for_pressure(&self, want: u64) -> u64 {
        if want > self.reserved_bytes_unlocked() {
            return 0;
        }
        let mut parts = self.parts.tenants.lock();
        let mut postings = self.postings.tenants.lock();
        let mut candidates = Vec::new();
        let in_parts = collect_unheld(&parts, PressureSide::Parts, &mut candidates);
        let in_postings = collect_unheld(&postings, PressureSide::Postings, &mut candidates);
        let reclaimable = in_parts.saturating_add(in_postings);
        if want > reclaimable {
            return 0;
        }
        candidates.sort_unstable_by_key(|c| c.use_tick);

        let mut freed = 0u64;
        let mut dropped_parts = Vec::new();
        let mut dropped_postings = Vec::new();
        for candidate in candidates {
            if freed >= want {
                break;
            }
            let removed = match candidate.side {
                PressureSide::Parts => {
                    let entry =
                        remove_tenant_entry(&mut parts, &candidate.tenant, candidate.use_tick);
                    let found = entry.is_some();
                    dropped_parts.extend(entry);
                    found
                }
                PressureSide::Postings => {
                    let entry =
                        remove_tenant_entry(&mut postings, &candidate.tenant, candidate.use_tick);
                    let found = entry.is_some();
                    dropped_postings.extend(entry);
                    found
                }
            };
            if removed {
                freed = freed.saturating_add(candidate.reserved_bytes);
            }
        }
        self.parts
            .track_reserved(summed_reserved_bytes(&dropped_parts), 0);
        self.postings
            .track_reserved(summed_reserved_bytes(&dropped_postings), 0);
        drop(postings);
        drop(parts);
        let dropped = (dropped_parts.len() + dropped_postings.len()) as u64;
        drop(dropped_parts);
        drop(dropped_postings);
        self.memory_evictions.fetch_add(dropped, Ordering::Relaxed);
        freed
    }

    /// Drop the older of the two caches' least-recently-used entries.
    ///
    /// The two peeks take their caches' locks separately, so a concurrent
    /// resolve can make the comparison stale between them; evicting a slightly
    /// newer entry costs a re-fetch and re-decode, never correctness.
    fn evict_one_lru(&self) -> bool {
        self.evict_one_lru_bytes().is_some()
    }

    /// [`Self::evict_one_lru`], returning the evicted entry's reservation
    /// bytes instead of a presence flag.
    fn evict_one_lru_bytes(&self) -> Option<u64> {
        let parts_first = match (self.parts.lru_tick(), self.postings.lru_tick()) {
            (Some(parts), Some(postings)) => parts <= postings,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if parts_first {
            if let Some(bytes) = self.parts.evict_lru_bytes() {
                return Some(bytes);
            }
        } else if let Some(bytes) = self.postings.evict_lru_bytes() {
            return Some(bytes);
        }
        // The chosen cache was emptied between the peek and the eviction, so
        // try the other rather than reporting both empty.
        self.parts
            .evict_lru_bytes()
            .or_else(|| self.postings.evict_lru_bytes())
    }

    /// Bytes the reservations of every entry in both caches carry
    /// ([`DecodedCache::reserved_bytes`]): the most an eviction pass could
    /// return to the budget. Read without holding either cache still, so a
    /// concurrent insert or eviction can move it before the caller acts on it.
    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.parts
            .reserved_bytes()
            .saturating_add(self.postings.reserved_bytes())
    }

    /// [`Self::reserved_bytes`] without taking either cache's lock.
    fn reserved_bytes_unlocked(&self) -> u64 {
        self.parts
            .reserved_bytes_unlocked()
            .saturating_add(self.postings.reserved_bytes_unlocked())
    }

    /// Entries dropped under memory pressure since this catalog was built.
    pub(crate) fn memory_evictions(&self) -> u64 {
        self.memory_evictions.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use bytes::Bytes;
    use ravel_cache::{Cache, CacheKey, CacheLimits, DiskCache, TieredCache};
    use ravel_commit::keys;
    use ravel_commit::publish::{self, RetryPolicy};
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
    use ravel_types::TimeRange;
    use ravel_types::accounting::AccountedOp;

    use super::*;
    use crate::charged::Charged;
    use crate::snapshot_format::{DecodedPart, DecodedPostings};
    use crate::{Catalog, CatalogConfig};

    fn record(tenant_hash: [u8; 16], shard: u32) -> CommitRecord {
        CommitRecord {
            format_version: 1,
            tenant_hash: tenant_hash.to_vec(),
            signal: ravel_proto::commit::v1::Signal::Metrics as i32,
            shard,
            writer_id: uuid::Uuid::new_v4().to_string(),
            writer_epoch: 0,
            writer_seq: 0,
            object_key: String::new(),
            object_size: 0,
            content_hash: vec![0; 32],
            sample_count: 0,
            series_count: 0,
            min_event_ts_ns: 0,
            max_event_ts_ns: 0,
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
            segment_format_version: 1,
            created_unix_ns: 0,
            ingest_hour_bucket: 0,
            declared_column_stats: Vec::new(),
        }
    }

    /// A commit record carrying `columns` declared column statistics, the shape
    /// whose size the entry-count bound could not see: each statistic is a
    /// `DeclaredColumnMinMax` with its own name, and neither
    /// proto/ravel/commit.proto nor `ravel_commit::record::validate` caps how
    /// many a record carries.
    fn record_with_declared_columns(
        tenant_hash: [u8; 16],
        shard: u32,
        columns: usize,
    ) -> CommitRecord {
        CommitRecord {
            declared_column_stats: (0..columns)
                .map(|i| ravel_proto::commit::v1::DeclaredColumnMinMax {
                    name: format!("attr.column_{i:04}"),
                    declared_type: 1,
                    min: None,
                    max: None,
                    null_count: 0,
                    sum: None,
                    sum_wide: Vec::new(),
                    zero_count: None,
                })
                .collect(),
            ..record(tenant_hash, shard)
        }
    }

    /// A budget wide enough that the entry cap is what binds, for the tests
    /// that are about the entry cap.
    const UNBOUNDED_BYTES: u64 = u64::MAX;

    #[test]
    fn miss_then_hit() {
        let cache = RecordCache::default();
        let tenant = TenantHash([1; 16]);
        let accounting = QueryAccounting::new();
        assert!(cache.get(&tenant, "k", &accounting).is_none());
        cache.insert(
            tenant,
            "k".to_string(),
            Arc::new(record([1; 16], 0)),
            42,
            10,
            UNBOUNDED_BYTES,
        );
        assert!(cache.get(&tenant, "k", &accounting).is_some());

        let snap = accounting.snapshot();
        assert_eq!(snap.cache_misses, 1);
        assert_eq!(snap.cache_hits, 1);
        assert_eq!(snap.cache_bytes, 42, "bytes counted once, on the hit only");
    }

    #[test]
    fn capacity_cap_evicts_oldest() {
        let cache = RecordCache::default();
        let tenant = TenantHash([2; 16]);
        let accounting = QueryAccounting::new();
        for i in 0..5 {
            cache.insert(
                tenant,
                format!("k{i}"),
                Arc::new(record([2; 16], 0)),
                1,
                3,
                UNBOUNDED_BYTES,
            );
        }
        // Oldest two evicted, most recent three retained.
        assert!(cache.get(&tenant, "k0", &accounting).is_none());
        assert!(cache.get(&tenant, "k1", &accounting).is_none());
        assert!(cache.get(&tenant, "k2", &accounting).is_some());
        assert!(cache.get(&tenant, "k3", &accounting).is_some());
        assert!(cache.get(&tenant, "k4", &accounting).is_some());
    }

    /// The one case that separates LRU from insertion-order eviction: a read
    /// of the oldest entry protects it, and the next-oldest goes instead. A
    /// hot ingest hour queries keep returning to must survive a wider scan
    /// admitted after it (issue #783), which insertion-order eviction cannot
    /// give.
    #[test]
    fn lru_evicts_the_least_recently_used() {
        let cache = RecordCache::default();
        let tenant = TenantHash([16; 16]);
        let accounting = QueryAccounting::new();
        for i in 0..3 {
            cache.insert(
                tenant,
                format!("k{i}"),
                Arc::new(record([16; 16], 0)),
                1,
                3,
                UNBOUNDED_BYTES,
            );
        }
        // Read the oldest-inserted entry: now the least-recently-used is k1.
        assert!(cache.get(&tenant, "k0", &accounting).is_some());
        cache.insert(
            tenant,
            "k3".to_string(),
            Arc::new(record([16; 16], 0)),
            1,
            3,
            UNBOUNDED_BYTES,
        );

        assert!(
            cache.get(&tenant, "k0", &accounting).is_some(),
            "the re-read entry must survive; insertion-order eviction would have dropped it"
        );
        assert!(
            cache.get(&tenant, "k1", &accounting).is_none(),
            "the least-recently-used entry must be the one evicted"
        );
        assert!(cache.get(&tenant, "k2", &accounting).is_some());
        assert!(cache.get(&tenant, "k3", &accounting).is_some());
    }

    /// A re-insert of a key already held refreshes its recency rather than
    /// being ignored: two concurrent resolves that both miss a key both
    /// insert it, so an ignored re-insert would leave a record the later
    /// resolve just used looking stale to eviction.
    #[test]
    fn reinsert_refreshes_recency() {
        let cache = RecordCache::default();
        let tenant = TenantHash([17; 16]);
        let accounting = QueryAccounting::new();
        for i in 0..3 {
            cache.insert(
                tenant,
                format!("k{i}"),
                Arc::new(record([17; 16], 0)),
                1,
                3,
                UNBOUNDED_BYTES,
            );
        }
        cache.insert(
            tenant,
            "k0".to_string(),
            Arc::new(record([17; 16], 0)),
            1,
            3,
            UNBOUNDED_BYTES,
        );
        cache.insert(
            tenant,
            "k3".to_string(),
            Arc::new(record([17; 16], 0)),
            1,
            3,
            UNBOUNDED_BYTES,
        );

        assert!(cache.get(&tenant, "k0", &accounting).is_some());
        assert!(cache.get(&tenant, "k1", &accounting).is_none());
    }

    /// `0` is the disabled sentinel: nothing is admitted, so every read is a
    /// miss and falls through to a store GET.
    #[test]
    fn zero_capacity_admits_nothing() {
        let cache = RecordCache::default();
        let tenant = TenantHash([18; 16]);
        let accounting = QueryAccounting::new();
        cache.insert(
            tenant,
            "k".to_string(),
            Arc::new(record([18; 16], 0)),
            1,
            0,
            0,
        );
        assert!(cache.get(&tenant, "k", &accounting).is_none());
    }

    #[test]
    fn tenants_are_isolated() {
        let cache = RecordCache::default();
        let a = TenantHash([3; 16]);
        let b = TenantHash([4; 16]);
        let accounting = QueryAccounting::new();
        cache.insert(
            a,
            "k".to_string(),
            Arc::new(record([3; 16], 0)),
            1,
            10,
            UNBOUNDED_BYTES,
        );
        assert!(cache.get(&a, "k", &accounting).is_some());
        assert!(cache.get(&b, "k", &accounting).is_none());
    }

    /// `RECORD_CACHE_ENTRY_BYTES` is the planning rate the derived capacity is
    /// sized against, so it has to bound what an ordinary entry actually
    /// charges. Pins the 864-byte breakdown
    /// `DEFAULT_CACHE_CAPACITY_PER_TENANT`'s documentation states, against real
    /// keys rather than round numbers: a 119-byte commit key held twice, the
    /// fixed struct cost, and the record's own heap (16-byte tenant hash,
    /// 36-byte writer uuid, 126-byte data object key, 32-byte content hash).
    #[test]
    fn the_per_entry_planning_figure_bounds_an_ordinary_records_charge() {
        let tenant = TenantHash([25; 16]);
        let writer_id = uuid::Uuid::from_u128(1);
        let content_hash = [7u8; 32];
        let object_key =
            keys::data_key(&tenant, Signal::Metrics, 0, writer_id, 1, 0, &content_hash)
                .expect("data key");
        let key =
            keys::commit_key(&tenant, Signal::Metrics, 0, 0, writer_id, 1, 0).expect("commit key");
        assert_eq!(key.len(), 119, "the commit key the breakdown is stated for");
        assert_eq!(
            object_key.len(),
            126,
            "the data object key the breakdown is stated for"
        );

        let ordinary = CommitRecord {
            writer_id: writer_id.to_string(),
            object_key,
            content_hash: content_hash.to_vec(),
            ..record([25; 16], 0)
        };
        let charge = commit_entry_resident_bytes(&key, &ordinary);
        assert_eq!(
            charge,
            COMMIT_ENTRY_FIXED_BYTES + 2 * 119 + 16 + 36 + 126 + 32,
            "the charge is the sum of the entry's parts, not a constant"
        );
        assert_eq!(charge, 864);
        assert!(
            charge <= crate::config::RECORD_CACHE_ENTRY_BYTES,
            "the planning rate ({}) must bound an ordinary entry's charge ({charge}), or the \
             derived capacity would promise residency the byte budget cannot give",
            crate::config::RECORD_CACHE_ENTRY_BYTES
        );
    }

    /// The charge is the sum of what the entry actually holds, so a record
    /// carrying declared column statistics is charged for them. Pins the
    /// arithmetic: a flat per-entry constant would make all three of these
    /// equal.
    #[test]
    fn commit_entry_charge_counts_the_declared_column_list() {
        let key = "t/ab/m/c/0000/0/w.1.0.cmt";
        let base = record_with_declared_columns([26; 16], 0, 0);
        let empty = commit_entry_resident_bytes(key, &base);
        assert_eq!(
            empty,
            COMMIT_ENTRY_FIXED_BYTES + 2 * key.len() as u64 + 16 + 36 + 32,
            "a stats-free record is the fixed cost, the key twice, and its own heap"
        );

        // The eight-field proto struct (ADR-4628 added the sum and zero count).
        // Grounded so a silent struct-layout change trips here, not only in the
        // derived KB figures the docs quote.
        assert_eq!(
            DECLARED_COLUMN_STAT_FIXED_BYTES, 128,
            "DeclaredColumnMinMax is 128 bytes with fields 6 to 8"
        );
        // Every generated name is `attr.column_NNNN`, 16 characters, and these
        // columns carry no wide sum, so `sum_wide` adds no heap.
        let per_stat = DECLARED_COLUMN_STAT_FIXED_BYTES + 16;
        for columns in [1usize, 100, 200] {
            let with = record_with_declared_columns([26; 16], 0, columns);
            assert_eq!(
                commit_entry_resident_bytes(key, &with),
                empty + columns as u64 * per_stat,
                "{columns} declared columns must be charged {columns} times over"
            );
        }
        assert_eq!(
            200 * per_stat,
            28_800,
            "a record with 200 declared columns carries about 29 KB of statistics alone, not \
             the 900 bytes the planning rate assumes"
        );
    }

    /// A wide sum (field 7) holds 16 bytes off the struct; a narrow sum (field
    /// 6) is inline. The two records differ only in which sum field the one
    /// column carries, so the charge difference is exactly the `sum_wide`
    /// length. Pins exact charges, not an ordering: a charge that ignored the
    /// `sum_wide` heap would make the two equal.
    #[test]
    fn a_wide_sum_is_charged_its_sixteen_heap_bytes() {
        let key = "t/ab/m/c/0000/0/w.1.0.cmt";
        let column = |sum: Option<i64>, sum_wide: Vec<u8>| {
            ravel_proto::commit::v1::DeclaredColumnMinMax {
                name: "attr.column_0000".to_string(), // 16 bytes
                declared_type: 2,
                min: None,
                max: None,
                null_count: 0,
                sum,
                sum_wide,
                zero_count: None,
            }
        };
        let base = commit_entry_resident_bytes(key, &record_with_declared_columns([28; 16], 0, 0));
        let narrow = CommitRecord {
            declared_column_stats: vec![column(Some(5), Vec::new())],
            ..record([28; 16], 0)
        };
        let wide = CommitRecord {
            declared_column_stats: vec![column(None, vec![0u8; 16])],
            ..record([28; 16], 0)
        };
        let narrow_charge = commit_entry_resident_bytes(key, &narrow);
        let wide_charge = commit_entry_resident_bytes(key, &wide);
        assert_eq!(narrow_charge, base + DECLARED_COLUMN_STAT_FIXED_BYTES + 16);
        assert_eq!(
            wide_charge,
            base + DECLARED_COLUMN_STAT_FIXED_BYTES + 16 + 16
        );
        assert_eq!(
            wide_charge - narrow_charge,
            16,
            "a wide sum's 16 heap bytes, and nothing else, separate the two"
        );
    }

    /// Issue #1735 fix round. The commit-record cache is bounded in BYTES, not
    /// in entries: a few dozen records whose declared-column lists make each of
    /// them more than twenty times the planning rate must evict down to the
    /// budget even though their count stays far below the entry capacity.
    ///
    /// Rules out two wrong implementations. An eviction that compares the entry
    /// COUNT against a byte-derived cap leaves all sixty resident (60 << 1,000)
    /// and the assertion on `charged_bytes` fails at sixty times the per-entry
    /// charge, far over the budget; the assertion is on summed bytes rather
    /// than on length for exactly that reason. A charge that is the flat
    /// `RECORD_CACHE_ENTRY_BYTES` constant instead of a measurement of
    /// `declared_column_stats` also leaves all sixty resident (60 * 900 is
    /// inside a 900,000-byte budget), and fails the proportionality block
    /// below, which pins three different declared-column counts to three
    /// charges that differ by exactly the per-statistic cost.
    #[test]
    fn commit_records_with_large_declared_column_lists_evict_on_bytes() {
        let cache = RecordCache::default();
        let tenant = TenantHash([27; 16]);
        let capacity = 1_000;
        let budget = capacity as u64 * crate::config::RECORD_CACHE_ENTRY_BYTES;
        assert_eq!(budget, 900_000);

        // Fixed-width keys: the charge counts the key itself, so `k9` and `k10`
        // would not cost the same and the total could not be pinned exactly.
        let record = Arc::new(record_with_declared_columns([27; 16], 0, 200));
        let charge = commit_entry_admitted_bytes("k00", &record);
        assert!(
            charge > 28_000,
            "sanity: one such record is charged {charge} bytes, more than thirty times the 900 \
             an entry cap assumes"
        );
        let expected_resident = (budget / charge) as usize;
        assert_eq!(
            expected_resident, 30,
            "sanity: the budget holds exactly thirty of these"
        );

        for i in 0..60 {
            cache.insert(
                tenant,
                format!("k{i:02}"),
                record.clone(),
                1,
                capacity,
                budget,
            );
            assert!(
                cache.charged_bytes(&tenant) <= budget,
                "the charged total must stay inside the budget after every insert"
            );
        }

        assert_eq!(
            cache.charged_bytes(&tenant),
            expected_resident as u64 * charge,
            "residency is pinned to exactly the entries the budget holds, not to \
             'something was evicted'"
        );
        assert_eq!(cache.entry_count(&tenant), expected_resident);
        assert!(
            60 < capacity,
            "the entry cap is never reached here: only the byte bound can have evicted"
        );

        // Least-recently-used first: the thirty earliest keys are gone.
        let accounting = QueryAccounting::new();
        for i in 0..30 {
            assert!(
                cache
                    .get(&tenant, &format!("k{i:02}"), &accounting)
                    .is_none(),
                "k{i:02} must have been evicted"
            );
        }
        for i in 30..60 {
            assert!(
                cache
                    .get(&tenant, &format!("k{i:02}"), &accounting)
                    .is_some(),
                "k{i:02} must still be resident"
            );
        }

        // The charge is measured per entry, not applied as one flat constant:
        // records with different declared-column counts charge proportionally
        // different amounts.
        let none = commit_entry_resident_bytes("k", &record_with_declared_columns([27; 16], 0, 0));
        let half =
            commit_entry_resident_bytes("k", &record_with_declared_columns([27; 16], 0, 100));
        let full =
            commit_entry_resident_bytes("k", &record_with_declared_columns([27; 16], 0, 200));
        let per_stat = DECLARED_COLUMN_STAT_FIXED_BYTES + 16;
        assert_eq!(half - none, 100 * per_stat);
        assert_eq!(full - none, 200 * per_stat);
        assert_eq!(
            full - none,
            2 * (half - none),
            "twice the declared columns is twice the declared-column charge"
        );
    }

    /// The commit cache's per-tenant budget is the derived capacity times the
    /// per-entry planning rate, the figure docs/catalog-and-mvcc.md,
    /// docs/guides/caching.md and docs/guides/operations.md quote: 22.5 MB at
    /// the cap and 9 MB at the floor `--disable-cache` holds.
    #[test]
    fn the_commit_budget_is_the_stated_per_cache_share() {
        let at_cap = CatalogConfig {
            cache_capacity_per_tenant: crate::config::MAX_CACHE_CAPACITY_PER_TENANT,
            ..Default::default()
        };
        assert_eq!(at_cap.commit_cache_max_bytes_per_tenant(), 22_500_000);
        assert_eq!(
            at_cap.commit_cache_max_bytes_per_tenant(),
            at_cap.compaction_cache_max_bytes_per_tenant(),
            "the per-tenant budget is split equally between the two record caches"
        );
        assert_eq!(
            at_cap.commit_cache_max_bytes_per_tenant() * crate::config::RECORD_CACHES_PER_TENANT,
            crate::config::MAX_RECORD_CACHE_BYTES_PER_TENANT,
            "both caches together are the stated 45 MB"
        );

        let at_floor = CatalogConfig {
            cache_capacity_per_tenant: crate::config::DEFAULT_CACHE_CAPACITY_PER_TENANT,
            ..Default::default()
        };
        assert_eq!(at_floor.commit_cache_max_bytes_per_tenant(), 9_000_000);
    }

    /// A tenant whose commit records carry no declared columns is still bounded
    /// by the entry capacity, so the byte bound replaces nothing: both hold.
    #[test]
    fn small_commit_entries_still_evict_on_the_entry_cap() {
        let cache = RecordCache::default();
        let tenant = TenantHash([28; 16]);
        let record = Arc::new(record_with_declared_columns([28; 16], 0, 0));
        let charge = commit_entry_admitted_bytes("k0", &record);
        let budget = 10_000 * charge;

        for i in 0..5 {
            cache.insert(tenant, format!("k{i}"), record.clone(), 1, 3, budget);
        }

        assert_eq!(
            cache.entry_count(&tenant),
            3,
            "the entry cap binds when the entries are small"
        );
        assert_eq!(cache.charged_bytes(&tenant), 3 * charge);
    }

    /// Tombstone-observation invalidation drops the commit cache's charge with
    /// the entries, so a later insert is not evicted against bytes that are no
    /// longer held.
    #[test]
    fn commit_invalidate_prefix_releases_the_charged_bytes() {
        let cache = RecordCache::default();
        let tenant = TenantHash([29; 16]);
        let record = Arc::new(record_with_declared_columns([29; 16], 0, 10));
        let budget = 10_000_000;
        cache.insert(
            tenant,
            "m/c/0/1/a.cmt".to_string(),
            record.clone(),
            1,
            100,
            budget,
        );
        cache.insert(
            tenant,
            "m/c/0/2/b.cmt".to_string(),
            record.clone(),
            1,
            100,
            budget,
        );
        let both = cache.charged_bytes(&tenant);

        cache.invalidate_prefix(&tenant, "m/c/0/1/");

        assert_eq!(cache.entry_count(&tenant), 1);
        assert_eq!(
            cache.charged_bytes(&tenant),
            commit_entry_admitted_bytes("m/c/0/2/b.cmt", &record),
            "the dropped entry's charge is released, not left on the tenant's total"
        );
        assert!(cache.charged_bytes(&tenant) < both);
    }

    /// The derivation of `record`, as the resolve path stores it.
    fn derived_of(record: &CommitRecord) -> L0Derived {
        let stamps = ravel_commit::declared_stats::read_commit_record(record);
        L0Derived {
            declared_column_stats: DeclaredColumnStats::from_validated(&stamps),
            dropped_stats: stamps.dropped().len(),
        }
    }

    /// A commit record carrying `columns` declared column statistics that the
    /// gated read keeps, each named `attr.column_NNNN` (16 bytes).
    fn record_with_valid_stamps(tenant_hash: [u8; 16], columns: usize) -> CommitRecord {
        let stats: Vec<DeclaredColumnStat> = (0..columns)
            .map(|i| {
                DeclaredColumnStat::new(
                    format!("attr.column_{i:04}"),
                    ravel_types::declared_stats::DeclaredStatType::I64,
                    Some(ravel_types::declared_stats::DeclaredStatValue::I64(0)),
                    Some(ravel_types::declared_stats::DeclaredStatValue::I64(9)),
                    0,
                )
                .expect("valid stat")
            })
            .collect();
        let mut record = CommitRecord {
            sample_count: 10,
            ..record(tenant_hash, 0)
        };
        ravel_commit::declared_stats::stamp_commit_record(&mut record, &stats);
        record
    }

    /// The derivation slot every commit entry carries keeps an ordinary
    /// stats-free entry inside the planning rate, and an ordinary record's
    /// derivation adds nothing to it: what the derivation keeps is the
    /// stamp list, and an ordinary record has none.
    #[test]
    fn an_ordinary_entry_with_its_derivation_stays_inside_the_planning_rate() {
        let tenant = TenantHash([27; 16]);
        let writer_id = uuid::Uuid::from_u128(1);
        let content_hash = [7u8; 32];
        let key =
            keys::commit_key(&tenant, Signal::Metrics, 0, 0, writer_id, 1, 0).expect("commit key");
        let ordinary = CommitRecord {
            writer_id: writer_id.to_string(),
            object_key: keys::data_key(&tenant, Signal::Metrics, 0, writer_id, 1, 0, &content_hash)
                .expect("data key"),
            content_hash: content_hash.to_vec(),
            ..record([27; 16], 0)
        };
        assert_eq!(L0_DERIVED_SLOT_BYTES, 32);
        assert_eq!(l0_derived_resident_bytes(&derived_of(&ordinary)), 0);
        let admitted = commit_entry_admitted_bytes(&key, &ordinary);
        assert_eq!(admitted, 864 + 32);
        assert!(
            admitted <= crate::config::RECORD_CACHE_ENTRY_BYTES,
            "an ordinary entry and its derivation ({admitted}) must fit the planning rate ({})",
            crate::config::RECORD_CACHE_ENTRY_BYTES
        );
    }

    /// An entry's derivation lives and dies with its record: evicting the
    /// entry, by the entry cap or by prefix invalidation, drops both and
    /// releases the derivation's charge with the record's, and the key comes
    /// back without one.
    #[test]
    fn eviction_drops_the_derivation_with_the_record() {
        let cache = RecordCache::default();
        let tenant = TenantHash([30; 16]);
        let accounting = QueryAccounting::new();
        let record = Arc::new(record_with_valid_stamps([30; 16], 4));
        let derived = derived_of(&record);
        assert_eq!(derived.declared_column_stats.as_slice().len(), 4);
        // Two counters, then four structs, each named `attr.column_NNNN`.
        let derived_bytes = 16 + 4 * (std::mem::size_of::<DeclaredColumnStat>() as u64 + 16);
        assert_eq!(l0_derived_resident_bytes(&derived), derived_bytes);
        let admitted = commit_entry_admitted_bytes("m/c/0/1/a.cmt", &record);
        cache.insert(
            tenant,
            "m/c/0/1/a.cmt".to_string(),
            record.clone(),
            1,
            2,
            UNBOUNDED_BYTES,
        );
        cache.store_derivation(
            &tenant,
            "m/c/0/1/a.cmt",
            &record,
            derived,
            2,
            UNBOUNDED_BYTES,
        );
        assert_eq!(cache.charged_bytes(&tenant), admitted + derived_bytes);
        assert!(
            cache
                .get_cached(&tenant, "m/c/0/1/a.cmt", &accounting)
                .expect("resident")
                .derived
                .is_some()
        );
        let held_record = Arc::downgrade(&record);
        drop(record);
        assert!(held_record.upgrade().is_some());

        let other = Arc::new(record_with_valid_stamps([30; 16], 4));
        for key in ["m/c/0/2/b.cmt", "m/c/0/2/c.cmt"] {
            cache.insert(
                tenant,
                key.to_string(),
                other.clone(),
                1,
                2,
                UNBOUNDED_BYTES,
            );
        }
        assert!(
            held_record.upgrade().is_none(),
            "the cap evicted the record"
        );
        assert_eq!(
            cache.charged_bytes(&tenant),
            2 * commit_entry_admitted_bytes("m/c/0/2/b.cmt", &other),
            "and released its derivation's charge with it"
        );
        let readmitted = Arc::new(record_with_valid_stamps([30; 16], 4));
        cache.insert(
            tenant,
            "m/c/0/1/a.cmt".to_string(),
            readmitted,
            1,
            3,
            UNBOUNDED_BYTES,
        );
        assert!(
            cache
                .get_cached(&tenant, "m/c/0/1/a.cmt", &accounting)
                .expect("resident")
                .derived
                .is_none(),
            "the derivation went with the evicted entry"
        );

        cache.store_derivation(
            &tenant,
            "m/c/0/2/c.cmt",
            &other,
            derived_of(&other),
            3,
            UNBOUNDED_BYTES,
        );
        let before = cache.charged_bytes(&tenant);
        cache.invalidate_prefix(&tenant, "m/c/0/2/");
        assert_eq!(
            cache.charged_bytes(&tenant),
            before - 2 * commit_entry_admitted_bytes("m/c/0/2/b.cmt", &other) - derived_bytes
        );
    }

    /// ADR-3513, record-cache charge amendment: a derivation is charged to the
    /// process memory budget with its entry, and eviction to the per-tenant
    /// entry cap releases the record's and the derivation's reservations
    /// together. A derivation the budget refuses is declined: the entry keeps
    /// its record alone and the declined counter counts it.
    ///
    /// RED: release only the record's reservation on eviction and
    /// `reserved()` stays `derived_bytes` high after the cap evicts.
    #[test]
    fn a_derivation_is_charged_and_released_with_its_entry() {
        let cache = RecordCache::default();
        let tenant = TenantHash([32; 16]);
        let record = Arc::new(record_with_valid_stamps([32; 16], 4));
        let derived_bytes = l0_derived_resident_bytes(&derived_of(&record));
        let admitted = commit_entry_admitted_bytes("m/c/0/1/a.cmt", &record);
        let memory = Arc::new(ravel_memory::MemoryBudget::new(
            2 * admitted + derived_bytes,
        ));
        cache.set_memory_budget(Arc::clone(&memory));
        cache.insert(
            tenant,
            "m/c/0/1/a.cmt".to_string(),
            record.clone(),
            1,
            1,
            UNBOUNDED_BYTES,
        );
        cache.store_derivation(
            &tenant,
            "m/c/0/1/a.cmt",
            &record,
            derived_of(&record),
            1,
            UNBOUNDED_BYTES,
        );
        assert_eq!(memory.reserved(), admitted + derived_bytes);
        assert_eq!(cache.charged_bytes(&tenant), admitted + derived_bytes);

        // The cap of one evicts a.cmt, record and derivation together.
        cache.insert(
            tenant,
            "m/c/0/1/b.cmt".to_string(),
            record.clone(),
            1,
            1,
            UNBOUNDED_BYTES,
        );
        assert!(!cache.contains(&tenant, "m/c/0/1/a.cmt"));
        assert_eq!(cache.counters().evictions_tenant_ceiling, 1);
        assert_eq!(memory.reserved(), admitted);
        assert_eq!(cache.charged_bytes(&tenant), admitted);

        // Leave less than the derivation's charge free: it is declined.
        let _holder = memory.reserve(admitted + 1).expect("fits");
        cache.store_derivation(
            &tenant,
            "m/c/0/1/b.cmt",
            &record,
            derived_of(&record),
            1,
            UNBOUNDED_BYTES,
        );
        assert_eq!(cache.declined(), 1);
        assert_eq!(cache.charged_bytes(&tenant), admitted);
        assert_eq!(memory.reserved(), 2 * admitted + 1);
        let accounting = QueryAccounting::new();
        assert!(
            cache
                .get_cached(&tenant, "m/c/0/1/b.cmt", &accounting)
                .expect("the record stays")
                .derived
                .is_none()
        );
    }

    /// A derivation is kept only by the entry holding the very decode it was
    /// derived from, and only once: one derived from an evicted-and-refetched
    /// decode, or a second store racing the first, charges nothing.
    #[test]
    fn a_derivation_is_kept_once_and_only_with_its_own_record() {
        let cache = RecordCache::default();
        let tenant = TenantHash([31; 16]);
        let held = Arc::new(record_with_valid_stamps([31; 16], 4));
        let other_decode = Arc::new(record_with_valid_stamps([31; 16], 4));
        cache.insert(tenant, "k".to_string(), held.clone(), 1, 1, UNBOUNDED_BYTES);
        let admitted = cache.charged_bytes(&tenant);
        let derived_bytes = l0_derived_resident_bytes(&derived_of(&held));

        cache.store_derivation(
            &tenant,
            "k",
            &other_decode,
            derived_of(&other_decode),
            1,
            UNBOUNDED_BYTES,
        );
        assert_eq!(cache.charged_bytes(&tenant), admitted);
        cache.store_derivation(&tenant, "k", &held, derived_of(&held), 1, UNBOUNDED_BYTES);
        assert_eq!(cache.charged_bytes(&tenant), admitted + derived_bytes);
        cache.store_derivation(&tenant, "k", &held, derived_of(&held), 1, UNBOUNDED_BYTES);
        assert_eq!(cache.charged_bytes(&tenant), admitted + derived_bytes);
        cache.store_derivation(
            &tenant,
            "gone",
            &held,
            derived_of(&held),
            1,
            UNBOUNDED_BYTES,
        );
        assert_eq!(cache.charged_bytes(&tenant), admitted + derived_bytes);
    }

    /// A compaction record over `inputs` L0 segments, the shape whose size the
    /// entry-count bound could not see: each input is a 36-character uuid
    /// string plus two integers, and nothing in the format or in
    /// `validate_compaction` caps how many a record carries.
    fn compaction_record(tenant_hash: [u8; 16], inputs: usize) -> CompactionRecord {
        CompactionRecord {
            format_version: 1,
            tenant_hash: tenant_hash.to_vec(),
            signal: ravel_proto::commit::v1::Signal::Metrics as i32,
            shard: 0,
            ingest_hour_bucket: 0,
            level: 1,
            inputs: (0..inputs)
                .map(|i| ravel_proto::commit::v1::CompactionInputIdentity {
                    writer_id: uuid::Uuid::from_u128(i as u128).to_string(),
                    writer_epoch: 1,
                    writer_seq: i as u64,
                })
                .collect(),
            input_set_hash: vec![0; 32],
            parts: Vec::new(),
            created_unix_ns: 0,
            superseded_record_key: String::new(),
            count_index: None,
        }
    }

    /// A record that names a count index is charged for its hash bytes.
    #[test]
    fn compaction_entry_charge_counts_the_count_index() {
        let key = "m/c/0/0/abc.cmp";
        let plain = compaction_record([20; 16], 0);
        let mut indexed = plain.clone();
        indexed.count_index = Some(ravel_proto::commit::v1::CountIndexRef {
            kind: 1,
            container_version: 1,
            blake3: vec![7; 32],
            size: 4096,
        });
        assert_eq!(
            compaction_entry_resident_bytes(key, &indexed),
            compaction_entry_resident_bytes(key, &plain) + 32
        );
    }

    /// The charge is the sum of what the entry actually holds, so a record
    /// with an input list is charged for it. Pins the arithmetic:
    /// fixed overhead, the key held twice, the two byte vectors, and per
    /// input its struct plus its 36-character uuid.
    #[test]
    fn compaction_entry_charge_counts_the_input_list() {
        let key = "m/c/0/0/abc.cmp";
        let empty = compaction_entry_resident_bytes(key, &compaction_record([20; 16], 0));
        assert_eq!(
            empty,
            COMPACTION_ENTRY_FIXED_BYTES + 2 * key.len() as u64 + 16 + 32
        );
        let per_input = COMPACTION_INPUT_FIXED_BYTES + 36;
        assert_eq!(
            compaction_entry_resident_bytes(key, &compaction_record([20; 16], 1_800)),
            empty + 1_800 * per_input
        );
        assert_eq!(
            per_input * 1_800,
            136_800,
            "one L1 record over a shard-hour of 1,800 L0 segments is charged about 137 KB, \
             not the 900 bytes an entry-count bound assumes"
        );
    }

    /// Issue #1735 fix round. The compaction cache is bounded in BYTES, not in
    /// entries: a handful of records whose input lists make each of them
    /// hundreds of times the assumed per-entry cost must evict down to the
    /// budget even though their count stays far below the entry capacity.
    ///
    /// Rules out two wrong implementations. An eviction that compares the
    /// entry COUNT against a byte-derived cap leaves all eight resident
    /// (8 << 1,000), so the charged total lands at eight times the per-entry
    /// charge, well over the budget. An eviction applied to the commit-record
    /// cache only leaves this cache on its entry cap, with the same result.
    /// Both fail the exact assertions below, which are on charged bytes.
    #[test]
    fn oversized_compaction_entries_evict_on_bytes_not_count() {
        let cache = CompactionRecordCache::default();
        let tenant = TenantHash([21; 16]);
        let capacity = 1_000;
        let budget = capacity as u64 * crate::config::RECORD_CACHE_ENTRY_BYTES;
        assert_eq!(budget, 900_000);

        let record = Arc::new(compaction_record([21; 16], 1_800));
        let charge = compaction_entry_resident_bytes("c0", &record);
        assert!(
            charge > 100_000,
            "sanity: one such record is charged {charge} bytes, far above the 900 an entry \
             cap assumes"
        );
        let expected_resident = (budget / charge) as usize;
        assert_eq!(
            expected_resident, 6,
            "sanity: the budget holds exactly six of these"
        );

        for i in 0..8 {
            cache.insert(tenant, format!("c{i}"), record.clone(), 1, capacity, budget);
            assert!(
                cache.charged_bytes(&tenant) <= budget,
                "the charged total must stay inside the budget after every insert"
            );
        }

        assert_eq!(
            cache.charged_bytes(&tenant),
            expected_resident as u64 * charge,
            "residency is pinned to exactly the entries the budget holds, not to \
             'something was evicted'"
        );
        assert_eq!(cache.entry_count(&tenant), expected_resident);
        assert!(
            8 < capacity,
            "the entry cap is never reached here: only the byte bound can have evicted"
        );

        // Oldest-first: the two earliest keys are gone, the six newest stay.
        let accounting = QueryAccounting::new();
        for i in 0..2 {
            assert!(
                cache.get(&tenant, &format!("c{i}"), &accounting).is_none(),
                "c{i} must have been evicted"
            );
        }
        for i in 2..8 {
            assert!(
                cache.get(&tenant, &format!("c{i}"), &accounting).is_some(),
                "c{i} must still be resident"
            );
        }
    }

    /// A tenant whose compaction records are small is still bounded by the
    /// entry capacity, so the byte bound replaces nothing: both hold.
    #[test]
    fn small_compaction_entries_still_evict_on_the_entry_cap() {
        let cache = CompactionRecordCache::default();
        let tenant = TenantHash([22; 16]);
        let record = Arc::new(compaction_record([22; 16], 0));
        let charge = compaction_entry_resident_bytes("c0", &record);
        let budget = 10_000 * charge;

        for i in 0..5 {
            cache.insert(tenant, format!("c{i}"), record.clone(), 1, 3, budget);
        }

        assert_eq!(
            cache.entry_count(&tenant),
            3,
            "the entry cap binds when the entries are small"
        );
        assert_eq!(cache.charged_bytes(&tenant), 3 * charge);
    }

    /// Issue #3513: each cache's totals are the charged bytes and entry counts
    /// summed over every tenant, the figures the eviction bound reads, not the
    /// entry count times the 900-byte planning rate. The fixture records carry
    /// declared column statistics or compaction inputs, so no entry is charged
    /// 900 bytes.
    #[test]
    fn record_cache_totals_sum_charged_bytes_and_entries_over_tenants() {
        let commits = RecordCache::default();
        let compactions = CompactionRecordCache::default();
        assert_eq!(commits.totals(), RecordCacheTotals::default());
        assert_eq!(compactions.totals(), RecordCacheTotals::default());

        let a = TenantHash([31; 16]);
        let b = TenantHash([32; 16]);
        for (tenant, count) in [(a, 3), (b, 2)] {
            for i in 0..count {
                commits.insert(
                    tenant,
                    format!("k{i}"),
                    Arc::new(record_with_declared_columns(tenant.0, 0, 4)),
                    1,
                    10,
                    UNBOUNDED_BYTES,
                );
            }
        }
        compactions.insert(
            b,
            "c0".to_string(),
            Arc::new(compaction_record(b.0, 7)),
            1,
            10,
            UNBOUNDED_BYTES,
        );

        let commit_bytes = commits.charged_bytes(&a) + commits.charged_bytes(&b);
        assert_ne!(
            commit_bytes,
            5 * crate::config::RECORD_CACHE_ENTRY_BYTES,
            "sanity: the fixture's charge is not the planning rate"
        );
        assert_eq!(
            commits.totals(),
            RecordCacheTotals {
                charged_bytes: commit_bytes,
                entries: 5,
            }
        );
        let compaction_bytes = compactions.charged_bytes(&b);
        assert_ne!(compaction_bytes, crate::config::RECORD_CACHE_ENTRY_BYTES);
        assert_eq!(
            compactions.totals(),
            RecordCacheTotals {
                charged_bytes: compaction_bytes,
                entries: 1,
            }
        );

        assert!(commits.evict_tenant(&a));
        assert_eq!(
            commits.totals(),
            RecordCacheTotals {
                charged_bytes: commits.charged_bytes(&b),
                entries: 2,
            },
            "an evicted tenant leaves the totals"
        );
    }

    /// `cache_capacity_per_tenant == 0` resolves to a `0` budget, and nothing
    /// stays resident under it.
    #[test]
    fn a_zero_budget_holds_no_compaction_entry() {
        let cache = CompactionRecordCache::default();
        let tenant = TenantHash([23; 16]);
        let accounting = QueryAccounting::new();
        let config = CatalogConfig {
            cache_capacity_per_tenant: 0,
            ..Default::default()
        };
        assert_eq!(config.compaction_cache_max_bytes_per_tenant(), 0);

        cache.insert(
            tenant,
            "c0".to_string(),
            Arc::new(compaction_record([23; 16], 0)),
            1,
            config.cache_capacity_per_tenant,
            config.compaction_cache_max_bytes_per_tenant(),
        );

        assert_eq!(cache.charged_bytes(&tenant), 0);
        assert!(cache.get(&tenant, "c0", &accounting).is_none());
    }

    /// Tombstone-observation invalidation drops the charge with the entries,
    /// so a later insert is not evicted against bytes that are no longer held.
    #[test]
    fn invalidate_prefix_releases_the_charged_bytes() {
        let cache = CompactionRecordCache::default();
        let tenant = TenantHash([24; 16]);
        let record = Arc::new(compaction_record([24; 16], 10));
        let budget = 10_000_000;
        cache.insert(
            tenant,
            "m/c/0/1/a.cmp".to_string(),
            record.clone(),
            1,
            100,
            budget,
        );
        cache.insert(
            tenant,
            "m/c/0/2/b.cmp".to_string(),
            record.clone(),
            1,
            100,
            budget,
        );
        let both = cache.charged_bytes(&tenant);

        cache.invalidate_prefix(&tenant, "m/c/0/1/");

        assert_eq!(cache.entry_count(&tenant), 1);
        assert_eq!(
            cache.charged_bytes(&tenant),
            compaction_entry_resident_bytes("m/c/0/2/b.cmp", &record),
            "the dropped entry's charge is released, not left on the tenant's total"
        );
        assert!(cache.charged_bytes(&tenant) < both);
    }

    /// The per-tenant budget is the derived capacity times the per-entry cost,
    /// the figure docs/guides/caching.md and docs/guides/operations.md quote:
    /// 22.5 MB at the cap and 9 MB at the floor `--disable-cache` holds.
    #[test]
    fn the_compaction_budget_is_the_stated_per_cache_share() {
        let at_cap = CatalogConfig {
            cache_capacity_per_tenant: crate::config::MAX_CACHE_CAPACITY_PER_TENANT,
            ..Default::default()
        };
        assert_eq!(at_cap.compaction_cache_max_bytes_per_tenant(), 22_500_000);
        assert_eq!(
            at_cap.compaction_cache_max_bytes_per_tenant()
                * crate::config::RECORD_CACHES_PER_TENANT,
            crate::config::MAX_RECORD_CACHE_BYTES_PER_TENANT,
            "both caches together are the stated 45 MB"
        );

        let at_floor = CatalogConfig {
            cache_capacity_per_tenant: crate::config::DEFAULT_CACHE_CAPACITY_PER_TENANT,
            ..Default::default()
        };
        assert_eq!(at_floor.compaction_cache_max_bytes_per_tenant(), 9_000_000);
    }

    /// A monotonic clock stopped at one reading.
    struct MonoAt(u64);

    impl MonotonicClock for MonoAt {
        fn now_nanos(&self) -> u64 {
            self.0
        }
    }

    /// Insert bounds at `now_mono_ns` with the 500 ns TTL these tests read
    /// back with.
    fn bounds(now_mono_ns: u64, capacity: usize) -> HeadCacheBounds {
        HeadCacheBounds {
            now_mono_ns,
            ttl_ns: 500,
            capacity,
        }
    }

    fn head(tenant_hash: [u8; 16], watermark_hour: u32) -> DecodedHead {
        ravel_proto::catalog::v1::SnapshotHead {
            format_version: 1,
            tenant_hash: tenant_hash.to_vec(),
            signal: ravel_proto::commit::v1::Signal::Metrics as u32,
            shard_count: 1,
            watermark_hour,
            parts: vec![],
            postings: None,
            folder_id: uuid::Uuid::new_v4().into_bytes().to_vec(),
            created_unix_ns: 0,
            shard_generation_count: 1,
            rollups: None,
        }
        .into()
    }

    #[test]
    fn head_cache_miss_then_hit() {
        let cache = HeadCache::default();
        let tenant = TenantHash([5; 16]);
        let accounting = QueryAccounting::new();
        assert!(
            cache
                .get(&tenant, Signal::Metrics, &MonoAt(1_000), 500, &accounting)
                .is_none()
        );
        cache.insert(
            tenant,
            Signal::Metrics,
            Arc::new(head([5; 16], 10)),
            77,
            1_000,
            bounds(1_000, 10),
        );
        let cached = cache
            .get(&tenant, Signal::Metrics, &MonoAt(1_000), 500, &accounting)
            .expect("hit");
        let CachedHead::Present(cached) = cached else {
            panic!("a present HEAD was inserted");
        };
        assert_eq!(cached.watermark_hour, 10);

        let snap = accounting.snapshot();
        assert_eq!(snap.cache_misses, 1);
        assert_eq!(snap.cache_hits, 1);
        assert_eq!(snap.cache_bytes, 77);
    }

    #[test]
    fn head_cache_expires_after_ttl() {
        let cache = HeadCache::default();
        let tenant = TenantHash([6; 16]);
        let accounting = QueryAccounting::new();
        cache.insert(
            tenant,
            Signal::Metrics,
            Arc::new(head([6; 16], 1)),
            1,
            0,
            bounds(0, 10),
        );
        assert!(
            cache
                .get(&tenant, Signal::Metrics, &MonoAt(500), 500, &accounting)
                .is_some()
        );
        assert!(
            cache
                .get(&tenant, Signal::Metrics, &MonoAt(501), 500, &accounting)
                .is_none()
        );
    }

    #[test]
    fn head_cache_is_keyed_by_signal_too() {
        let cache = HeadCache::default();
        let tenant = TenantHash([7; 16]);
        let accounting = QueryAccounting::new();
        cache.insert(
            tenant,
            Signal::Metrics,
            Arc::new(head([7; 16], 1)),
            1,
            0,
            bounds(0, 10),
        );
        assert!(
            cache
                .get(&tenant, Signal::Logs, &MonoAt(0), 500, &accounting)
                .is_none()
        );
    }

    /// `HeadCache` holds a bounded number of (tenant, signal) entries.
    /// Inserting more tenants than the
    /// configured cap must evict the oldest rather than growing without
    /// limit.
    #[test]
    fn head_cache_capacity_bound_evicts_oldest_tenant() {
        let cache = HeadCache::default();
        let accounting = QueryAccounting::new();
        for i in 0..5u8 {
            let tenant = TenantHash([i; 16]);
            cache.insert(
                tenant,
                Signal::Metrics,
                Arc::new(head([i; 16], u32::from(i))),
                1,
                0,
                bounds(0, 3),
            );
        }
        for i in 0..2u8 {
            let tenant = TenantHash([i; 16]);
            assert!(
                cache
                    .get(&tenant, Signal::Metrics, &MonoAt(0), 500, &accounting)
                    .is_none(),
                "tenant {i} should have been evicted"
            );
        }
        for i in 2..5u8 {
            let tenant = TenantHash([i; 16]);
            assert!(
                cache
                    .get(&tenant, Signal::Metrics, &MonoAt(0), 500, &accounting)
                    .is_some(),
                "tenant {i} should still be cached"
            );
        }
    }

    /// An absence is admitted only while it evicts nothing: at capacity a new
    /// absence is dropped and every present HEAD stays cached, and a later
    /// present insert replaces an absence.
    #[test]
    fn head_cache_absence_never_evicts_a_present_head() {
        let cache = HeadCache::default();
        let accounting = QueryAccounting::new();
        for i in 0..3u8 {
            cache.insert(
                TenantHash([i; 16]),
                Signal::Metrics,
                Arc::new(head([i; 16], u32::from(i))),
                1,
                0,
                bounds(0, 3),
            );
        }
        let newcomer = TenantHash([9; 16]);
        cache.insert_absent(newcomer, Signal::Metrics, 0, bounds(0, 3));
        assert!(
            cache
                .get(&newcomer, Signal::Metrics, &MonoAt(0), 500, &accounting)
                .is_none(),
            "an absence for a new pair is not cached at capacity"
        );
        for i in 0..3u8 {
            assert!(
                matches!(
                    cache.get(
                        &TenantHash([i; 16]),
                        Signal::Metrics,
                        &MonoAt(0),
                        500,
                        &accounting
                    ),
                    Some(CachedHead::Present(_))
                ),
                "present HEAD {i} survives an absence insert at capacity"
            );
        }

        let absent_first = HeadCache::default();
        let held = TenantHash([1; 16]);
        absent_first.insert_absent(held, Signal::Metrics, 0, bounds(0, 3));
        assert!(matches!(
            absent_first.get(&held, Signal::Metrics, &MonoAt(0), 500, &accounting),
            Some(CachedHead::Absent)
        ));
        absent_first.insert(
            held,
            Signal::Metrics,
            Arc::new(head([1; 16], 7)),
            1,
            0,
            bounds(0, 3),
        );
        let Some(CachedHead::Present(present)) =
            absent_first.get(&held, Signal::Metrics, &MonoAt(0), 500, &accounting)
        else {
            panic!("a present insert replaces the absence");
        };
        assert_eq!(present.watermark_hour, 7);
    }

    /// A NotFound GET that finishes after a peer cached the HEAD published
    /// since must not overwrite that HEAD; once the HEAD has expired, an
    /// absence replaces it.
    #[test]
    fn head_cache_absence_never_replaces_an_unexpired_present_head() {
        let cache = HeadCache::default();
        let accounting = QueryAccounting::new();
        let tenant = TenantHash([3; 16]);
        cache.insert(
            tenant,
            Signal::Logs,
            Arc::new(head([3; 16], 4)),
            1,
            100,
            bounds(100, 4),
        );
        // The slow GET was issued before the peer's, so its stamp is older.
        cache.insert_absent(tenant, Signal::Logs, 50, bounds(120, 4));
        let Some(CachedHead::Present(present)) =
            cache.get(&tenant, Signal::Logs, &MonoAt(120), 500, &accounting)
        else {
            panic!("the present HEAD survives a late absence");
        };
        assert_eq!(present.watermark_hour, 4);

        cache.insert_absent(tenant, Signal::Logs, 601, bounds(601, 4));
        assert!(matches!(
            cache.get(&tenant, Signal::Logs, &MonoAt(601), 500, &accounting),
            Some(CachedHead::Absent)
        ));
    }

    /// ADR-2509 decision 3: never-folded tenants cannot push folded tenants'
    /// HEADs out. A present insert at capacity evicts the oldest absence, and
    /// evicts a present HEAD (the oldest) only once no absence is held.
    #[test]
    fn head_cache_present_insert_evicts_an_absence_before_a_present_head() {
        let cache = HeadCache::default();
        let accounting = QueryAccounting::new();
        let present = |i: u8| {
            cache.insert(
                TenantHash([i; 16]),
                Signal::Metrics,
                Arc::new(head([i; 16], u32::from(i))),
                1,
                0,
                bounds(0, 4),
            );
        };
        let held = |i: u8| {
            cache.get(
                &TenantHash([i; 16]),
                Signal::Metrics,
                &MonoAt(0),
                500,
                &accounting,
            )
        };
        let is_present = |i: u8| matches!(held(i), Some(CachedHead::Present(_)));

        present(0);
        cache.insert_absent(TenantHash([1; 16]), Signal::Metrics, 0, bounds(0, 4));
        cache.insert_absent(TenantHash([2; 16]), Signal::Metrics, 0, bounds(0, 4));
        present(3);

        present(4);
        assert!(held(1).is_none(), "the oldest absence goes first");
        assert!(matches!(held(2), Some(CachedHead::Absent)));
        assert!(is_present(0), "the oldest present HEAD outlives absences");

        present(5);
        assert!(held(2).is_none(), "the remaining absence goes next");
        assert!(is_present(0));

        present(6);
        assert!(held(0).is_none(), "with no absence, the oldest HEAD goes");
        for i in [3u8, 4, 5, 6] {
            assert!(is_present(i), "present HEAD {i} stays cached");
        }
    }

    /// Expired entries are dropped before capacity is judged: a cache full of
    /// expired absences and HEADs still admits a new absence.
    #[test]
    fn head_cache_expired_entries_do_not_block_new_absences() {
        let cache = HeadCache::default();
        let accounting = QueryAccounting::new();
        cache.insert_absent(TenantHash([0; 16]), Signal::Logs, 0, bounds(0, 2));
        cache.insert(
            TenantHash([1; 16]),
            Signal::Logs,
            Arc::new(head([1; 16], 1)),
            1,
            0,
            bounds(0, 2),
        );

        let newcomer = TenantHash([2; 16]);
        cache.insert_absent(newcomer, Signal::Logs, 501, bounds(501, 2));
        assert!(matches!(
            cache.get(&newcomer, Signal::Logs, &MonoAt(501), 500, &accounting),
            Some(CachedHead::Absent)
        ));
    }

    /// A present insert at capacity drops an expired entry rather than
    /// evicting an older-inserted HEAD that is still fresh.
    #[test]
    fn head_cache_present_insert_drops_expired_before_evicting_a_fresh_head() {
        let cache = HeadCache::default();
        let accounting = QueryAccounting::new();
        let insert = |i: u8, stamp: u64, now: u64| {
            cache.insert(
                TenantHash([i; 16]),
                Signal::Logs,
                Arc::new(head([i; 16], u32::from(i))),
                1,
                stamp,
                bounds(now, 2),
            );
        };
        insert(0, 400, 400);
        // Inserted second, from a GET stamped earlier: expired first.
        insert(1, 0, 400);
        insert(2, 600, 600);
        assert!(matches!(
            cache.get(
                &TenantHash([0; 16]),
                Signal::Logs,
                &MonoAt(600),
                500,
                &accounting
            ),
            Some(CachedHead::Present(_))
        ));
    }

    /// Below capacity an absence is cached and expires on the same TTL rule as
    /// a present HEAD.
    #[test]
    fn head_cache_absence_is_cached_below_capacity_and_expires() {
        let cache = HeadCache::default();
        let accounting = QueryAccounting::new();
        let tenant = TenantHash([8; 16]);
        cache.insert_absent(tenant, Signal::Logs, 100, bounds(100, 4));
        assert!(matches!(
            cache.get(&tenant, Signal::Logs, &MonoAt(600), 500, &accounting),
            Some(CachedHead::Absent)
        ));
        assert!(
            cache
                .get(&tenant, Signal::Logs, &MonoAt(601), 500, &accounting)
                .is_none()
        );
    }

    fn decoded_part(watermark_hour: u32) -> DecodedPart {
        DecodedPart {
            header: ravel_proto::catalog::v1::SnapshotPartHeader {
                format_version: 1,
                tenant_hash: vec![0; 16],
                signal: ravel_proto::commit::v1::Signal::Metrics as u32,
                shard_count: 1,
                watermark_hour,
                entry_count: 0,
                entries_uncompressed_len: 0,
                min_hour: 0,
                count_indexes: Vec::new(),
            },
            entries: vec![],
        }
    }

    #[test]
    fn part_cache_miss_then_hit() {
        let cache = PartCache::default();
        let tenant = TenantHash([8; 16]);
        let accounting = QueryAccounting::new();
        assert!(cache.get(&tenant, "k", &accounting).is_none());
        cache.insert(
            tenant,
            "k".to_string(),
            Arc::new(Charged::for_test(decoded_part(1))),
            9,
            10,
        );
        assert!(cache.get(&tenant, "k", &accounting).is_some());

        let snap = accounting.snapshot();
        assert_eq!(snap.cache_misses, 1);
        assert_eq!(snap.cache_hits, 1);
        assert_eq!(snap.cache_bytes, 9);
    }

    #[test]
    fn part_cache_capacity_cap_evicts_oldest() {
        let cache = PartCache::default();
        let tenant = TenantHash([9; 16]);
        let accounting = QueryAccounting::new();
        for i in 0..5 {
            cache.insert(
                tenant,
                format!("k{i}"),
                Arc::new(Charged::for_test(decoded_part(1))),
                1,
                3,
            );
        }
        assert!(cache.get(&tenant, "k0", &accounting).is_none());
        assert!(cache.get(&tenant, "k1", &accounting).is_none());
        assert!(cache.get(&tenant, "k2", &accounting).is_some());
        assert!(cache.get(&tenant, "k3", &accounting).is_some());
        assert!(cache.get(&tenant, "k4", &accounting).is_some());
    }

    /// The per-tenant cap evicts LEAST RECENTLY USED, not oldest inserted: a
    /// key read since it was admitted outlives one inserted after it and never
    /// read. Without this the cap cannot be told from insertion order, since
    /// an insert-only sequence evicts the same key either way.
    ///
    /// FLIP: stop restamping in `DecodedTenantCache::touch` (cache.rs) -- have
    /// it return `(entry.value.clone(), entry.bytes)` without writing
    /// `entry.use_tick` or moving the key in `by_use` -- and the cap falls
    /// back to insertion order: "k0" goes and the assert below fails.
    #[test]
    fn part_cache_capacity_cap_evicts_the_least_recently_used() {
        let cache = PartCache::default();
        let tenant = TenantHash([0x21; 16]);
        let accounting = QueryAccounting::new();
        for i in 0..3 {
            cache.insert(
                tenant,
                format!("k{i}"),
                Arc::new(Charged::for_test(decoded_part(1))),
                1,
                3,
            );
        }
        assert!(
            cache.get(&tenant, "k0", &accounting).is_some(),
            "the oldest insert, read once and so now the most recently used"
        );
        cache.insert(
            tenant,
            "k3".to_string(),
            Arc::new(Charged::for_test(decoded_part(1))),
            1,
            3,
        );

        assert!(
            cache.get(&tenant, "k1", &accounting).is_none(),
            "the least recently used key is the one never read, not the oldest insert"
        );
        assert!(cache.get(&tenant, "k0", &accounting).is_some());
        assert!(cache.get(&tenant, "k2", &accounting).is_some());
        assert!(cache.get(&tenant, "k3", &accounting).is_some());
    }

    #[test]
    fn part_cache_tenants_are_isolated() {
        let cache = PartCache::default();
        let a = TenantHash([10; 16]);
        let b = TenantHash([11; 16]);
        let accounting = QueryAccounting::new();
        cache.insert(
            a,
            "k".to_string(),
            Arc::new(Charged::for_test(decoded_part(1))),
            1,
            10,
        );
        assert!(cache.get(&a, "k", &accounting).is_some());
        assert!(cache.get(&b, "k", &accounting).is_none());
    }

    fn decoded_postings() -> DecodedPostings {
        DecodedPostings {
            header: ravel_proto::catalog::v1::SnapshotPostingsHeader {
                format_version: 1,
                tenant_hash: vec![0; 16],
                signal: ravel_proto::commit::v1::Signal::Metrics as u32,
                part_blake3: vec![vec![0; 32]],
                entry_count: 0,
                name_count: 0,
                body_uncompressed_len: 0,
            },
            names: vec![],
        }
    }

    #[test]
    fn postings_cache_miss_then_hit() {
        let cache = PostingsCache::default();
        let tenant = TenantHash([12; 16]);
        let accounting = QueryAccounting::new();
        assert!(cache.get(&tenant, "k", &accounting).is_none());
        cache.insert(
            tenant,
            "k".to_string(),
            Arc::new(Charged::for_test(decoded_postings())),
            13,
            10,
        );
        assert!(cache.get(&tenant, "k", &accounting).is_some());

        let snap = accounting.snapshot();
        assert_eq!(snap.cache_misses, 1);
        assert_eq!(snap.cache_hits, 1);
        assert_eq!(snap.cache_bytes, 13);
    }

    #[test]
    fn postings_cache_capacity_cap_evicts_oldest() {
        let cache = PostingsCache::default();
        let tenant = TenantHash([13; 16]);
        let accounting = QueryAccounting::new();
        for i in 0..5 {
            cache.insert(
                tenant,
                format!("k{i}"),
                Arc::new(Charged::for_test(decoded_postings())),
                1,
                3,
            );
        }
        assert!(cache.get(&tenant, "k0", &accounting).is_none());
        assert!(cache.get(&tenant, "k1", &accounting).is_none());
        assert!(cache.get(&tenant, "k2", &accounting).is_some());
        assert!(cache.get(&tenant, "k3", &accounting).is_some());
        assert!(cache.get(&tenant, "k4", &accounting).is_some());
    }

    /// [`part_cache_capacity_cap_evicts_the_least_recently_used`] for the
    /// other decoded cache: the two share one implementation, and a test on
    /// only one of them would pass a `PostingsCache` wired to a cap of its
    /// own.
    ///
    /// FLIP: the same one in `DecodedTenantCache::touch` (cache.rs); "k0" is
    /// evicted instead of "k1" and the assert below fails.
    #[test]
    fn postings_cache_capacity_cap_evicts_the_least_recently_used() {
        let cache = PostingsCache::default();
        let tenant = TenantHash([0x22; 16]);
        let accounting = QueryAccounting::new();
        for i in 0..3 {
            cache.insert(
                tenant,
                format!("k{i}"),
                Arc::new(Charged::for_test(decoded_postings())),
                1,
                3,
            );
        }
        assert!(
            cache.get(&tenant, "k0", &accounting).is_some(),
            "the oldest insert, read once and so now the most recently used"
        );
        cache.insert(
            tenant,
            "k3".to_string(),
            Arc::new(Charged::for_test(decoded_postings())),
            1,
            3,
        );

        assert!(
            cache.get(&tenant, "k1", &accounting).is_none(),
            "the least recently used key is the one never read, not the oldest insert"
        );
        assert!(cache.get(&tenant, "k0", &accounting).is_some());
        assert!(cache.get(&tenant, "k2", &accounting).is_some());
        assert!(cache.get(&tenant, "k3", &accounting).is_some());
    }

    #[test]
    fn postings_cache_tenants_are_isolated() {
        let cache = PostingsCache::default();
        let a = TenantHash([14; 16]);
        let b = TenantHash([15; 16]);
        let accounting = QueryAccounting::new();
        cache.insert(
            a,
            "k".to_string(),
            Arc::new(Charged::for_test(decoded_postings())),
            1,
            10,
        );
        assert!(cache.get(&a, "k", &accounting).is_some());
        assert!(cache.get(&b, "k", &accounting).is_none());
    }

    /// A memory-pressure eviction orders by the shared recency clock, not by
    /// which of the two caches holds the entry: whichever of a part and a
    /// postings entry was used longer ago is the one that goes, in either
    /// direction.
    ///
    /// FLIP: give [`DecodedCaches`] a clock per cache (`PartCache::default()`
    /// and `PostingsCache::default()` in its `Default` impl, cache.rs) and the
    /// two stamps are no longer comparable: each cache's first entry is
    /// stamped 0, so the part is evicted in both halves and the first assert
    /// below fails.
    #[test]
    fn a_memory_eviction_takes_the_older_entry_from_either_cache() {
        let tenant = TenantHash([0x23; 16]);

        let caches = DecodedCaches::default();
        caches.postings().insert(
            tenant,
            "older-postings".to_string(),
            Arc::new(Charged::for_test(decoded_postings())),
            1,
            10,
        );
        caches.parts().insert(
            tenant,
            "newer-part".to_string(),
            Arc::new(Charged::for_test(decoded_part(1))),
            1,
            10,
        );
        assert!(caches.evict_one_lru());
        assert_eq!(
            caches.postings().total_entries(),
            0,
            "the older postings entry goes first"
        );
        assert_eq!(caches.parts().total_entries(), 1);

        let caches = DecodedCaches::default();
        caches.parts().insert(
            tenant,
            "older-part".to_string(),
            Arc::new(Charged::for_test(decoded_part(1))),
            1,
            10,
        );
        caches.postings().insert(
            tenant,
            "newer-postings".to_string(),
            Arc::new(Charged::for_test(decoded_postings())),
            1,
            10,
        );
        assert!(caches.evict_one_lru());
        assert_eq!(
            caches.parts().total_entries(),
            0,
            "and the older part goes first when the order is the other way round"
        );
        assert_eq!(caches.postings().total_entries(), 1);
    }

    /// Issue #2108: the decoded caches' held figure is the bytes their
    /// entries' reservations carry, exact through an insert, a replacement
    /// offered for a key already held, a capacity eviction, a memory eviction,
    /// and a tenant eviction. The total kept beside the map lock reads the
    /// same at every step.
    ///
    /// FLIP: drop the `reserved_bytes` subtraction in
    /// `DecodedTenantCache::remove_lru` (cache.rs) and the figure after the
    /// capacity eviction reads 70 instead of 50. Add `reserved_bytes` to the
    /// sum on the `touch` early-return path of `DecodedTenantCache::insert`
    /// and it reads 37 instead of 30 after the replacement.
    #[test]
    fn the_held_figure_tracks_every_cached_reservation_exactly() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let charged_part = |bytes: u64| {
            Arc::new(Charged::new(
                decoded_part(1),
                budget
                    .reserve(bytes)
                    .expect("the unlimited budget admits it"),
            ))
        };
        let tenant = TenantHash([0x24; 16]);
        let other = TenantHash([0x25; 16]);
        let caches = DecodedCaches::default();
        assert_eq!(caches.reserved_bytes(), 0);
        assert_eq!(caches.reserved_bytes_unlocked(), 0);

        caches
            .parts()
            .insert(tenant, "a".to_string(), charged_part(10), 1, 2);
        caches
            .parts()
            .insert(tenant, "b".to_string(), charged_part(20), 1, 2);
        assert_eq!(caches.reserved_bytes(), 30);
        assert_eq!(caches.reserved_bytes_unlocked(), 30);

        // A replacement for a held key is not stored, so it adds nothing, and
        // its reservation goes back once the caller drops it. It also marks
        // "a" used, leaving "b" the least-recently-used.
        let replacement = charged_part(7);
        caches
            .parts()
            .insert(tenant, "a".to_string(), Arc::clone(&replacement), 1, 2);
        assert_eq!(caches.reserved_bytes(), 30);
        assert_eq!(caches.reserved_bytes_unlocked(), 30);
        assert_eq!(budget.reserved(), 37);
        drop(replacement);
        assert_eq!(budget.reserved(), 30);

        // A third entry over the cap of 2 pushes out "b".
        caches
            .parts()
            .insert(tenant, "c".to_string(), charged_part(40), 1, 2);
        assert_eq!(caches.parts().total_entries(), 2);
        assert_eq!(caches.reserved_bytes(), 50);
        assert_eq!(caches.reserved_bytes_unlocked(), 50);
        assert_eq!(budget.reserved(), 50);

        caches.postings().insert(
            other,
            "p".to_string(),
            Arc::new(Charged::new(
                decoded_postings(),
                budget.reserve(5).expect("the unlimited budget admits it"),
            )),
            1,
            2,
        );
        assert_eq!(caches.reserved_bytes(), 55);
        assert_eq!(caches.reserved_bytes_unlocked(), 55);

        // The memory eviction takes the oldest entry, "a".
        assert!(caches.evict_one_lru());
        assert_eq!(caches.reserved_bytes(), 45);
        assert_eq!(caches.reserved_bytes_unlocked(), 45);
        assert_eq!(budget.reserved(), 45);

        caches.evict_tenant(&tenant);
        assert_eq!(caches.reserved_bytes(), 5);
        assert_eq!(caches.reserved_bytes_unlocked(), 5);
        caches.evict_tenant(&other);
        assert_eq!(caches.reserved_bytes(), 0);
        assert_eq!(caches.reserved_bytes_unlocked(), 0);
        assert_eq!(budget.reserved(), 0);
    }

    /// A part charged `reserved` bytes against `budget`. Its raw object size
    /// is passed separately on insert, so the two figures can differ.
    fn reserved_part(budget: &Arc<ravel_memory::MemoryBudget>, reserved: u64) -> Arc<ChargedPart> {
        Arc::new(Charged::new(
            decoded_part(1),
            budget.reserve(reserved).expect("the test budget admits it"),
        ))
    }

    fn reserved_postings(
        budget: &Arc<ravel_memory::MemoryBudget>,
        reserved: u64,
    ) -> Arc<ChargedPostings> {
        Arc::new(Charged::new(
            decoded_postings(),
            budget.reserve(reserved).expect("the test budget admits it"),
        ))
    }

    /// Issue #3244: the byte bound is one figure over both caches and every
    /// tenant. Three tenants each insert a part and a postings object of 30
    /// reserved bytes (raw size 1) under a bound of 100; every insert past the
    /// third evicts exactly one entry, the least-recently-used across both
    /// caches and all tenants, leaving the held figure at exactly 90.
    ///
    /// FLIP: (a) bound each tenant's own held bytes instead and no tenant ever
    /// passes 100, so the held figure after insert 4 reads 120, not 90. (b)
    /// bound only the part cache's held bytes and the parts never pass 90, so
    /// the same assert reads 120. (c) compare `DecodedEntry::bytes` (1 per
    /// entry) against the bound and nothing is evicted: 120 again. (e) count
    /// these evictions into `memory_evictions` instead and
    /// `byte_bound_evictions()` reads 0, not 3 (`memory_evictions()` then reads
    /// 3, not 0).
    #[test]
    fn the_byte_bound_evicts_least_recently_used_across_tenants_and_caches() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (a, b, c) = (
            TenantHash([0x31; 16]),
            TenantHash([0x32; 16]),
            TenantHash([0x33; 16]),
        );
        let caches = DecodedCaches::default();
        caches.set_max_bytes(Some(100));

        caches.insert_part(a, "a1".to_string(), reserved_part(&budget, 30), 1, 10);
        assert_eq!(caches.reserved_bytes(), 30);
        caches.insert_postings(b, "b1".to_string(), reserved_postings(&budget, 30), 1, 10);
        assert_eq!(caches.reserved_bytes(), 60);
        caches.insert_part(c, "c1".to_string(), reserved_part(&budget, 30), 1, 10);
        assert_eq!(caches.reserved_bytes(), 90);
        // Using "a1" makes "b1" the least-recently-used.
        assert!(
            caches
                .parts()
                .get(&a, "a1", &QueryAccounting::new())
                .is_some()
        );

        // A postings insert for tenant a evicts tenant b's older postings.
        caches.insert_postings(a, "a2".to_string(), reserved_postings(&budget, 30), 1, 10);
        assert_eq!(caches.reserved_bytes(), 90);
        assert!(!caches.postings().contains(&b, "b1"));
        // A part insert for tenant b evicts tenant c's older part.
        caches.insert_part(b, "b2".to_string(), reserved_part(&budget, 30), 1, 10);
        assert_eq!(caches.reserved_bytes(), 90);
        assert!(!caches.parts().contains(&c, "c1"));
        // A postings insert for tenant c evicts tenant a's part, now oldest.
        caches.insert_postings(c, "c2".to_string(), reserved_postings(&budget, 30), 1, 10);
        assert_eq!(caches.reserved_bytes(), 90);

        assert!(!caches.parts().contains(&a, "a1"));
        assert!(caches.postings().contains(&a, "a2"));
        assert!(caches.parts().contains(&b, "b2"));
        assert!(caches.postings().contains(&c, "c2"));
        assert_eq!(caches.parts().total_entries(), 1);
        assert_eq!(caches.postings().total_entries(), 2);
        assert_eq!(caches.byte_bound_evictions(), 3);
        assert_eq!(caches.memory_evictions(), 0);
        assert_eq!(
            budget.reserved(),
            90,
            "the evicted entries' reservations went back"
        );
    }

    /// Issue #3244: an insert into either cache evicts an older entry held in
    /// the other one, in both directions.
    ///
    /// FLIP: (b) bound the part cache alone and the postings insert in the
    /// first half evicts nothing, so `parts().total_entries()` reads 1, not 0;
    /// bound the postings cache alone and the second half fails the same way.
    #[test]
    fn the_byte_bound_evicts_across_the_two_caches() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let tenant = TenantHash([0x34; 16]);

        let caches = DecodedCaches::default();
        caches.set_max_bytes(Some(50));
        caches.insert_part(
            tenant,
            "part".to_string(),
            reserved_part(&budget, 30),
            1,
            10,
        );
        caches.insert_postings(
            tenant,
            "post".to_string(),
            reserved_postings(&budget, 30),
            1,
            10,
        );
        assert_eq!(caches.parts().total_entries(), 0, "the older part goes");
        assert!(caches.postings().contains(&tenant, "post"));
        assert_eq!(caches.reserved_bytes(), 30);
        assert_eq!(caches.byte_bound_evictions(), 1);

        let caches = DecodedCaches::default();
        caches.set_max_bytes(Some(50));
        caches.insert_postings(
            tenant,
            "post".to_string(),
            reserved_postings(&budget, 30),
            1,
            10,
        );
        caches.insert_part(
            tenant,
            "part".to_string(),
            reserved_part(&budget, 30),
            1,
            10,
        );
        assert_eq!(
            caches.postings().total_entries(),
            0,
            "the older postings go"
        );
        assert!(caches.parts().contains(&tenant, "part"));
        assert_eq!(caches.reserved_bytes(), 30);
        assert_eq!(caches.byte_bound_evictions(), 1);
    }

    /// Issue #3244: a value whose own reservation exceeds the bound is not
    /// cached and evicts nothing; the caller's `Arc` keeps it charged until
    /// dropped.
    ///
    /// FLIP: (d) drop the oversize early return in
    /// `DecodedCaches::insert_bounded` and the insert evicts both earlier
    /// entries and then the oversize one, so `contains(&a, "a1")` fails.
    #[test]
    fn an_entry_larger_than_the_byte_bound_is_not_cached() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (a, b, c) = (
            TenantHash([0x35; 16]),
            TenantHash([0x36; 16]),
            TenantHash([0x37; 16]),
        );
        let caches = DecodedCaches::default();
        caches.set_max_bytes(Some(100));
        caches.insert_part(a, "a1".to_string(), reserved_part(&budget, 30), 1, 10);
        caches.insert_postings(b, "b1".to_string(), reserved_postings(&budget, 30), 1, 10);

        let oversize = reserved_part(&budget, 101);
        caches.insert_part(c, "c1".to_string(), Arc::clone(&oversize), 1, 10);
        assert!(caches.parts().contains(&a, "a1"));
        assert!(caches.postings().contains(&b, "b1"));
        assert!(!caches.parts().contains(&c, "c1"));
        assert_eq!(caches.reserved_bytes(), 60);
        assert_eq!(caches.byte_bound_evictions(), 0);
        assert_eq!(caches.byte_bound_refusals(), 1);
        assert_eq!(budget.reserved(), 161);
        drop(oversize);
        assert_eq!(budget.reserved(), 60);

        // A value of exactly the bound is cached, evicting the other two.
        caches.insert_postings(c, "c2".to_string(), reserved_postings(&budget, 100), 1, 10);
        assert!(caches.postings().contains(&c, "c2"));
        assert_eq!(caches.reserved_bytes(), 100);
        assert_eq!(caches.byte_bound_evictions(), 2);
        assert_eq!(
            caches.byte_bound_refusals(),
            1,
            "a value at the bound is cached"
        );
    }

    /// Issue #3244: with no byte bound, the default, the held bytes are not
    /// limited: only the per-tenant entry caps evict.
    #[test]
    fn no_byte_bound_by_default() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let caches = DecodedCaches::default();
        for i in 0..4u8 {
            let tenant = TenantHash([0x40 + i; 16]);
            caches.insert_part(
                tenant,
                "p".to_string(),
                reserved_part(&budget, 1 << 40),
                1,
                10,
            );
            caches.insert_postings(
                tenant,
                "q".to_string(),
                reserved_postings(&budget, 1 << 40),
                1,
                10,
            );
        }
        assert_eq!(caches.reserved_bytes(), 8 << 40);
        assert_eq!(caches.parts().total_entries(), 4);
        assert_eq!(caches.postings().total_entries(), 4);
        assert_eq!(caches.byte_bound_evictions(), 0);

        // Removing a bound restores the same behaviour.
        caches.set_max_bytes(Some(1));
        caches.set_max_bytes(None);
        caches.insert_part(
            TenantHash([0x50; 16]),
            "p".to_string(),
            reserved_part(&budget, 1 << 40),
            1,
            10,
        );
        assert_eq!(caches.reserved_bytes(), 9 << 40);
        assert_eq!(caches.byte_bound_evictions(), 0);
        assert_eq!(caches.byte_bound_refusals(), 0);
    }

    const PRESSURE_A: TenantHash = TenantHash([0x51; 16]);
    const PRESSURE_B: TenantHash = TenantHash([0x52; 16]);

    /// Both caches over two tenants, least-recently-used first: tenant a's
    /// part "a1" (30 reserved bytes), tenant b's postings "b1" (20), tenant
    /// a's postings "a2" (5), tenant b's part "b2" (100). The returned handle
    /// to "b2" stands in for a resolve holding it, so the unheld entries hold
    /// 55 bytes together and the caches 155.
    fn pressure_fixture(
        budget: &Arc<ravel_memory::MemoryBudget>,
    ) -> (DecodedCaches, Arc<ChargedPart>) {
        let caches = DecodedCaches::default();
        caches.insert_part(
            PRESSURE_A,
            "a1".to_string(),
            reserved_part(budget, 30),
            1,
            10,
        );
        caches.insert_postings(
            PRESSURE_B,
            "b1".to_string(),
            reserved_postings(budget, 20),
            1,
            10,
        );
        caches.insert_postings(
            PRESSURE_A,
            "a2".to_string(),
            reserved_postings(budget, 5),
            1,
            10,
        );
        caches.insert_part(
            PRESSURE_B,
            "b2".to_string(),
            reserved_part(budget, 100),
            1,
            10,
        );
        let live = caches
            .parts()
            .get(&PRESSURE_B, "b2", &QueryAccounting::new())
            .expect("b2 is cached");
        assert_eq!(caches.reserved_bytes(), 155);
        assert_eq!(caches.reserved_bytes_unlocked(), 155);
        assert_eq!(budget.reserved(), 155);
        (caches, live)
    }

    /// Issue #4015 review: a pressure shortfall larger than every unheld
    /// entry's reservation bytes together cannot be covered by eviction, so
    /// the pass leaves every entry of both caches cached, returns 0 and
    /// counts nothing, rather than emptying every tenant for a refusal that
    /// stands anyway.
    ///
    /// FLIP: delete the `if want > reclaimable { return 0; }` early return in
    /// `DecodedCaches::evict_for_pressure`. The pass then drops all three
    /// unheld entries and the first assertion reads 55, not 0.
    #[test]
    fn a_pressure_shortfall_beyond_every_unheld_entry_evicts_nothing() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (caches, live) = pressure_fixture(&budget);

        assert_eq!(caches.evict_for_pressure(56), 0);
        assert_eq!(caches.parts().total_entries(), 2);
        assert_eq!(caches.postings().total_entries(), 2);
        assert_eq!(caches.reserved_bytes(), 155);
        assert_eq!(budget.reserved(), 155);
        assert_eq!(caches.memory_evictions(), 0);

        assert_eq!(
            caches.evict_for_pressure(u64::MAX),
            0,
            "a host-memory shortfall far above the caches frees nothing"
        );
        assert_eq!(caches.reserved_bytes(), 155);
        assert_eq!(caches.memory_evictions(), 0);
        drop(live);
    }

    /// The ceiling is inclusive: a shortfall exactly equal to the unheld
    /// entries' reservation bytes drops every unheld entry, across both
    /// caches and both tenants, and returns exactly that sum. The held entry
    /// stays.
    ///
    /// FLIP: compare `want >= reclaimable` in place of `want > reclaimable`
    /// in `DecodedCaches::evict_for_pressure`. The pass then evicts nothing
    /// and the first assertion reads 0, not 55.
    #[test]
    fn a_pressure_shortfall_equal_to_the_unheld_entries_evicts_them_all() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (caches, live) = pressure_fixture(&budget);

        assert_eq!(caches.evict_for_pressure(55), 55);
        assert!(!caches.parts().contains(&PRESSURE_A, "a1"));
        assert!(!caches.postings().contains(&PRESSURE_B, "b1"));
        assert!(!caches.postings().contains(&PRESSURE_A, "a2"));
        assert!(caches.parts().contains(&PRESSURE_B, "b2"), "held, so kept");
        assert_eq!(caches.parts().total_entries(), 1);
        assert_eq!(caches.postings().total_entries(), 0);
        assert_eq!(caches.memory_evictions(), 3);
        assert_eq!(caches.reserved_bytes(), 100);
        assert_eq!(caches.reserved_bytes_unlocked(), 100);
        assert_eq!(budget.reserved(), 100, "the dropped entries came back");
        drop(live);
    }

    /// A pressure pass takes only the entries present when it starts. A
    /// concurrent insert cannot be placed inside the pass deterministically,
    /// so this pins the bound through the eviction counter: asked for exactly
    /// the starting entries' bytes while another thread inserts, the pass
    /// counts exactly the starting entry count, and every entry the other
    /// thread inserted is still cached, whichever side of the pass each
    /// insert lands on. An insert landing before the pass is newer than every
    /// starting entry, so the least-recently-used walk reaches `want` first.
    #[test]
    fn a_pressure_pass_evicts_only_the_entries_present_when_it_starts() {
        const LATE: u64 = 64;
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (caches, live) = pressure_fixture(&budget);
        drop(live);
        let starting_entries = caches.parts().total_entries() + caches.postings().total_entries();
        assert_eq!(starting_entries, 4);

        let late = TenantHash([0x53; 16]);
        let freed = std::thread::scope(|scope| {
            scope.spawn(|| {
                for i in 0..LATE {
                    caches.insert_postings(
                        late,
                        format!("late-{i}"),
                        reserved_postings(&budget, 1),
                        1,
                        1_000,
                    );
                }
            });
            caches.evict_for_pressure(155)
        });

        assert_eq!(freed, 155);
        assert_eq!(caches.memory_evictions(), starting_entries as u64);
        assert_eq!(caches.parts().total_entries(), 0);
        assert_eq!(caches.postings().entry_count(&late), LATE as usize);
        assert_eq!(caches.postings().total_entries(), LATE as usize);
        assert_eq!(caches.reserved_bytes(), LATE);
        assert_eq!(caches.reserved_bytes_unlocked(), LATE);
        assert_eq!(budget.reserved(), LATE);
    }

    /// Issue #4015 review: a pressure shortfall above every cached entry's
    /// reservation bytes, held entries included, is refused before the pass
    /// takes either cache's map lock, so a closed host-memory gate refusing
    /// every reservation does not hold off each `get` and `insert` behind a
    /// walk that frees nothing. This test holds the parts cache's lock while
    /// another thread asks for one byte more than the caches hold.
    ///
    /// FLIP: delete the `if want > self.reserved_bytes_unlocked() { return
    /// 0; }` pre-check at the top of `DecodedCaches::evict_for_pressure`. The
    /// pass then blocks on the held lock and `recv_timeout` reads
    /// `Err(Timeout)`, not `Ok(0)`.
    #[test]
    fn a_pressure_shortfall_beyond_every_cached_entry_takes_no_lock() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (caches, live) = pressure_fixture(&budget);

        let (sender, receiver) = std::sync::mpsc::channel();
        let outcome = std::thread::scope(|scope| {
            let held = caches.parts().tenants.lock();
            let caches = &caches;
            scope.spawn(move || {
                let _ = sender.send(caches.evict_for_pressure(156));
            });
            let outcome = receiver.recv_timeout(std::time::Duration::from_secs(5));
            drop(held);
            outcome
        });

        assert_eq!(outcome, Ok(0), "refused without waiting on the lock");
        assert_eq!(caches.parts().total_entries(), 2);
        assert_eq!(caches.postings().total_entries(), 2);
        assert_eq!(caches.reserved_bytes(), 155);
        assert_eq!(caches.memory_evictions(), 0);
        drop(live);
    }

    // -----------------------------------------------------------------
    // Byte cache (ADR-0046): Catalog::fetch_content_addressed,
    // consulted from load_one_part/load_snapshot_postings ahead of the
    // decoded PartCache/PostingsCache above.
    // -----------------------------------------------------------------

    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const FOLD_MARGIN_NS: i64 = crate::DEFAULT_MAX_FLUSH_LIFETIME_NS
        + crate::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
        + crate::DEFAULT_FOLD_SAFETY_MARGIN_NS;

    fn byte_cache_tenant() -> TenantHash {
        TenantHash([0x42; 16])
    }

    fn byte_cache_catalog_config(shard_count: u32) -> CatalogConfig {
        CatalogConfig {
            shard_count,
            ..Default::default()
        }
    }

    /// `now_ns` at which ingest hour `hour` has just sealed under default
    /// margins (mirrors `fold.rs`'s own `now_at_seal`, not reachable from
    /// here since it is private to that module's test mod).
    fn now_at_seal(hour: u32) -> i64 {
        (i64::from(hour) + 1) * NS_PER_HOUR + FOLD_MARGIN_NS
    }

    /// Build, PUT the data object, and publish a fully self-consistent
    /// commit record for one L0 segment, so `Catalog::fold` has something
    /// to compact into a real, content-addressed snapshot part.
    async fn publish_one_segment(
        store: &MemoryStore,
        hour: u32,
        created_unix_ns: i64,
    ) -> CommitRecord {
        let writer_id = uuid::Uuid::new_v4();
        let payload = format!("byte-cache-seg-{writer_id}").into_bytes();
        let content_hash = *blake3::hash(&payload).as_bytes();
        let record = record::build(NewCommitRecord {
            tenant_hash: byte_cache_tenant(),
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: payload.len() as u64,
            content_hash,
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: created_unix_ns - 1_000,
            max_event_ts_ns: created_unix_ns,
            min_ingest_ts_ns: created_unix_ns - 1_000,
            max_ingest_ts_ns: created_unix_ns,
            segment_format_version: 1,
            created_unix_ns,
            ingest_hour_bucket: hour,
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

    /// Find the one snapshot part object a fold produced, by its key
    /// convention (`fold::part_object_key`'s `/snap/` segment; not
    /// reachable directly since it is private to that module).
    async fn find_part_key(store: &MemoryStore) -> String {
        ravel_object_store::list_all(store, "t/")
            .await
            .expect("list")
            .into_iter()
            .map(|meta| meta.key)
            .find(|key| key.contains("/snap/"))
            .expect("fold produced a snapshot part")
    }

    #[tokio::test]
    async fn resolve_is_byte_identical_with_and_without_the_byte_cache() {
        let store = Arc::new(MemoryStore::new());
        let hour = 900_000u32;
        let now_ns = now_at_seal(hour);
        publish_one_segment(&store, hour, now_ns - NS_PER_HOUR).await;

        let fold_catalog =
            Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        fold_catalog
            .fold(
                &byte_cache_tenant(),
                Signal::Metrics,
                uuid::Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot part");

        let catalog = Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        let range = TimeRange {
            start_ns: i64::from(hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };

        let cold = catalog
            .resolve(&byte_cache_tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("cold resolve");
        assert_eq!(cold.segments.len(), 1);
        assert!(
            !catalog.byte_cache().is_empty(),
            "cold resolve must have admitted the part into the byte cache"
        );

        let warm = catalog
            .resolve(&byte_cache_tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("warm resolve");

        assert_eq!(
            cold, warm,
            "resolve's contract is unchanged: byte-identical, including segment ordering, \
             cached or not"
        );
    }

    /// ADR-0046: the catalog HEAD is CAS-written and must never be admitted
    /// to the byte cache. Structurally, `read_head` never has a
    /// `content_hash` to pass `Catalog::fetch_content_addressed` (see that
    /// method's doc comment) so it cannot reach the byte cache at all; this
    /// is the runtime regression backstop for that argument. Every resolve
    /// below re-reads (or TTL-revalidates) HEAD through the same
    /// `guarded_get` funnel the byte cache sits behind; if HEAD bytes ever
    /// reached the byte cache, its entry count would grow past the single
    /// content-addressed part across repeated resolves.
    #[tokio::test]
    async fn head_reads_never_populate_the_byte_cache() {
        let store = Arc::new(MemoryStore::new());
        let hour = 900_001u32;
        let now_ns = now_at_seal(hour);
        publish_one_segment(&store, hour, now_ns - NS_PER_HOUR).await;

        let fold_catalog =
            Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        fold_catalog
            .fold(
                &byte_cache_tenant(),
                Signal::Metrics,
                uuid::Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot part");

        let catalog = Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        let range = TimeRange {
            start_ns: i64::from(hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };

        for _ in 0..3 {
            catalog
                .resolve(&byte_cache_tenant(), Signal::Metrics, range, &[], now_ns)
                .await
                .expect("resolve");
        }

        assert_eq!(
            catalog.byte_cache().len(),
            1,
            "only the content-addressed part may ever be admitted; HEAD is fetched on the \
             path above but must never appear in the byte cache"
        );
    }

    #[tokio::test]
    async fn corrupt_byte_cache_entry_falls_back_to_listing_like_a_corrupt_store_read() {
        let store = Arc::new(MemoryStore::new());
        let hour = 900_002u32;
        let now_ns = now_at_seal(hour);
        let record = publish_one_segment(&store, hour, now_ns - NS_PER_HOUR).await;

        let fold_catalog =
            Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        fold_catalog
            .fold(
                &byte_cache_tenant(),
                Signal::Metrics,
                uuid::Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot part");

        let part_key = find_part_key(&store).await;
        let good_bytes = store
            .get(&part_key, GetRange::Full)
            .await
            .expect("get part")
            .data;
        let content_hash = *blake3::hash(&good_bytes).as_bytes();
        let cache_key = CacheKey::new(
            byte_cache_tenant().0,
            content_hash,
            0,
            good_bytes.len() as u64,
        );
        let mut corrupted = good_bytes.to_vec();
        corrupted[0] ^= 0xFF;

        // A fresh catalog: empty decoded PartCache, so load_one_part must
        // consult the byte cache; seeded directly with a corrupt entry at
        // the part's real cache key, bypassing a real store GET entirely.
        let catalog = Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        catalog
            .byte_cache()
            .insert(cache_key, Bytes::from(corrupted));

        let range = TimeRange {
            start_ns: i64::from(hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };
        let snapshot = catalog
            .resolve(&byte_cache_tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("resolve degrades to listing rather than failing or returning wrong data");

        assert_eq!(
            snapshot.segments.len(),
            1,
            "listing fallback must still find the one published segment"
        );
        assert_eq!(
            snapshot.segments[0].data_object_key,
            keys::reconstruct_data_key(&record).expect("data key")
        );
        assert!(
            catalog
                .part_cache()
                .get(&byte_cache_tenant(), &part_key, &QueryAccounting::new())
                .is_none(),
            "corrupted bytes must never be promoted into the decoded part cache"
        );
    }

    #[tokio::test]
    async fn byte_cache_hit_is_counted_and_does_not_also_count_an_s3_request() {
        let store = Arc::new(MemoryStore::new());
        let hour = 900_003u32;
        let now_ns = now_at_seal(hour);
        publish_one_segment(&store, hour, now_ns - NS_PER_HOUR).await;

        let fold_catalog =
            Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        fold_catalog
            .fold(
                &byte_cache_tenant(),
                Signal::Metrics,
                uuid::Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot part");

        let part_key = find_part_key(&store).await;
        let part_bytes = store
            .get(&part_key, GetRange::Full)
            .await
            .expect("get part")
            .data;
        let content_hash = *blake3::hash(&part_bytes).as_bytes();
        let cache_key = CacheKey::new(
            byte_cache_tenant().0,
            content_hash,
            0,
            part_bytes.len() as u64,
        );

        let range = TimeRange {
            start_ns: i64::from(hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };

        // Cold: fresh catalog, byte cache empty. HEAD and the part both
        // come from the store.
        let cold_catalog =
            Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        let cold_accounting = QueryAccounting::new();
        cold_catalog
            .resolve_with_accounting(
                &byte_cache_tenant(),
                Signal::Metrics,
                range,
                &[],
                now_ns,
                &cold_accounting,
            )
            .await
            .expect("cold resolve");
        let cold_snap = cold_accounting.snapshot();

        // Warm: another fresh catalog (empty decoded caches too, so this
        // exercises the byte cache specifically, not PartCache), with the
        // byte cache pre-seeded with the part's real bytes under its real
        // key.
        let warm_catalog =
            Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        warm_catalog.byte_cache().insert(cache_key, part_bytes);
        let warm_accounting = QueryAccounting::new();
        let warm_snapshot = warm_catalog
            .resolve_with_accounting(
                &byte_cache_tenant(),
                Signal::Metrics,
                range,
                &[],
                now_ns,
                &warm_accounting,
            )
            .await
            .expect("warm resolve");
        let warm_snap = warm_accounting.snapshot();

        assert_eq!(warm_snapshot.segments.len(), 1);
        assert_eq!(
            warm_snap.cache_hits,
            cold_snap.cache_hits + 1,
            "the byte cache hit must be counted"
        );
        assert_eq!(
            warm_snap.s3_requests(AccountedOp::Get),
            cold_snap.s3_requests(AccountedOp::Get) - 1,
            "a byte cache hit must skip the store GET the cold path made for the part"
        );
    }

    /// `byte_cache_max_bytes == 0` (the config `--disable-cache`
    /// resolves to) builds a catalog with no byte cache constructed at all,
    /// not a zero-capacity one. Asserts on the absence of the cache handle,
    /// the same style as the fetcher cache's "--disable-cache leaves no cache
    /// constructed" invariant, rather than on a zero hit count. A resolve over
    /// such a catalog still returns the published segment: the byte cache is
    /// an optimization only, so its absence never changes a result.
    #[tokio::test]
    async fn disabled_byte_cache_config_constructs_no_byte_cache() {
        let store = Arc::new(MemoryStore::new());
        let hour = 900_004u32;
        let now_ns = now_at_seal(hour);
        publish_one_segment(&store, hour, now_ns - NS_PER_HOUR).await;

        let disabled_config = CatalogConfig {
            byte_cache_max_bytes: 0,
            ..byte_cache_catalog_config(1)
        };

        let fold_catalog = Catalog::new(store.clone(), disabled_config).expect("catalog");
        fold_catalog
            .fold(
                &byte_cache_tenant(),
                Signal::Metrics,
                uuid::Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot part");

        let catalog = Catalog::new(store.clone(), disabled_config).expect("catalog");
        assert!(
            catalog.byte_cache_metrics().is_none(),
            "byte_cache_max_bytes == 0 must construct no byte cache, so there is no \
             counters handle to expose"
        );

        // An enabled catalog over the same store must, by contrast, expose the
        // handle: the assertion above is proving a disable, not a permanently
        // absent feature.
        let enabled = Catalog::new(store.clone(), byte_cache_catalog_config(1)).expect("catalog");
        assert!(
            enabled.byte_cache_metrics().is_some(),
            "a non-zero byte_cache_max_bytes must construct the byte cache and expose \
             its counters handle"
        );

        let range = TimeRange {
            start_ns: i64::from(hour) * NS_PER_HOUR,
            end_ns: now_ns,
        };
        let snapshot = catalog
            .resolve(&byte_cache_tenant(), Signal::Metrics, range, &[], now_ns)
            .await
            .expect("resolve succeeds with the byte cache disabled");
        assert_eq!(
            snapshot.segments.len(),
            1,
            "the resolve must still find the one published segment with no byte cache"
        );
    }

    /// `byte_cache_ram_residency` (#2488) must report the live entry count and
    /// payload bytes a real insert charged, not a config-derived guess: the
    /// server's `/metrics` `cache="catalog"` residency gauges (ADR-0046) read
    /// straight off this accessor, so a wrong reading here would under- or
    /// over-report what is actually resident.
    #[test]
    fn byte_cache_ram_residency_reports_bytes_a_real_insert_charged() {
        let store = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(store, byte_cache_catalog_config(1)).expect("catalog");

        assert_eq!(
            catalog.byte_cache_ram_residency(),
            Some((0, 0)),
            "an empty byte cache must report valid zeros, not a missing reading"
        );

        let payload = Bytes::from_static(b"issue-2488-residency-payload");
        let cache_key = CacheKey::new(byte_cache_tenant().0, [0x7a; 32], 0, payload.len() as u64);
        catalog.byte_cache().insert(cache_key, payload.clone());

        assert_eq!(
            catalog.byte_cache_ram_residency(),
            Some((1, payload.len() as u64)),
            "residency must reflect exactly the one entry and its payload bytes the insert \
             charged"
        );
        assert_eq!(
            catalog.byte_cache_disk_residency(),
            None,
            "a RAM-only byte cache (no --cache-dir) has no disk tier to report"
        );
    }

    /// The RAM-only test above cannot catch `ram_len`/`disk_len` (or their byte
    /// counterparts) being swapped between [`Catalog::byte_cache_ram_residency`]
    /// and [`Catalog::byte_cache_disk_residency`]: with no disk tier, the disk
    /// side always reads `None` regardless of which accessor reads which field.
    /// A tiered cache with a DIFFERENT entry count on each tier is the only way
    /// to prove the wiring, not just that each accessor returns something.
    ///
    /// Prove-the-test: swap the bodies of `byte_cache_ram_residency` and
    /// `byte_cache_disk_residency` in `catalog.rs` (or just the `tiered.ram_len()`
    /// / `tiered.disk_len()` calls inside them) and this test fails, since 1 and
    /// 2 land on the wrong side.
    #[tokio::test]
    async fn byte_cache_tiered_residency_reports_ram_and_disk_separately() {
        let limits = CacheLimits::new(64 << 20, 10_000, 16 << 20);

        // RAM tier: one entry, inserted directly so the disk tier is never
        // touched by it.
        let ram: Cache<Arc<StoreError>> = Cache::new(limits);
        let ram_payload = Bytes::from_static(b"issue-2488-tiered-ram-payload");
        let ram_key = CacheKey::new(
            byte_cache_tenant().0,
            [0x11; 32],
            0,
            ram_payload.len() as u64,
        );
        ram.insert(ram_key, ram_payload.clone());

        // Disk tier: two entries, inserted directly so the RAM tier stays at
        // the single entry above. RAM and disk entry counts now differ (1 vs
        // 2), so a swap between the two accessors is observable.
        let disk_dir = std::env::temp_dir().join(format!(
            "ravel-catalog-tiered-residency-{}",
            uuid::Uuid::new_v4()
        ));
        let disk = DiskCache::new(disk_dir.clone(), limits);
        let disk_payload_a = b"issue-2488-tiered-disk-payload-a".as_slice();
        let disk_payload_b = b"issue-2488-tiered-disk-payload-bb".as_slice();
        let disk_key_a = CacheKey::new(
            byte_cache_tenant().0,
            [0x22; 32],
            0,
            disk_payload_a.len() as u64,
        );
        let disk_key_b = CacheKey::new(
            byte_cache_tenant().0,
            [0x33; 32],
            0,
            disk_payload_b.len() as u64,
        );
        disk.insert(disk_key_a, disk_payload_a);
        disk.insert(disk_key_b, disk_payload_b);
        let disk_total_bytes = (disk_payload_a.len() + disk_payload_b.len()) as u64;

        let tiered = TieredCache::new(ram, disk);
        let mut catalog = Catalog::new(Arc::new(MemoryStore::new()), byte_cache_catalog_config(1))
            .expect("catalog");
        catalog.set_tiered_byte_cache_for_test(tiered);

        assert_eq!(
            catalog.byte_cache_ram_residency(),
            Some((1, ram_payload.len() as u64)),
            "the RAM tier holds exactly the one entry inserted directly into it"
        );
        assert_eq!(
            catalog.byte_cache_disk_residency(),
            Some((2, disk_total_bytes)),
            "the disk tier holds exactly the two entries inserted directly into it"
        );

        let _ = std::fs::remove_dir_all(&disk_dir);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod process_budget_tests {
    //! The process-wide record-cache budget (ADR-3513, process-wide budget
    //! amendment): one byte budget over both caches of every tenant, a
    //! per-cache floor eviction never takes a tenant below, and least recently
    //! used order across tenants and caches above the floors.

    use std::collections::HashMap;

    use proptest::prelude::*;

    use super::*;
    use crate::CatalogConfig;

    fn record(tenant: TenantHash) -> Arc<CommitRecord> {
        Arc::new(CommitRecord {
            format_version: 1,
            tenant_hash: tenant.0.to_vec(),
            signal: ravel_proto::commit::v1::Signal::Logs as i32,
            writer_id: "00000000-0000-0000-0000-000000000000".to_string(),
            content_hash: vec![0; 32],
            segment_format_version: 1,
            ..Default::default()
        })
    }

    fn wide_record(tenant: TenantHash, columns: usize) -> Arc<CommitRecord> {
        let mut wide = (*record(tenant)).clone();
        wide.declared_column_stats = (0..columns)
            .map(|i| ravel_proto::commit::v1::DeclaredColumnMinMax {
                name: format!("c{i:03}"),
                declared_type: 1,
                ..Default::default()
            })
            .collect();
        Arc::new(wide)
    }

    fn compaction(tenant: TenantHash, inputs: usize) -> Arc<CompactionRecord> {
        Arc::new(CompactionRecord {
            format_version: 1,
            tenant_hash: tenant.0.to_vec(),
            signal: ravel_proto::commit::v1::Signal::Logs as i32,
            level: 1,
            inputs: (0..inputs)
                .map(|i| ravel_proto::commit::v1::CompactionInputIdentity {
                    writer_id: uuid::Uuid::from_u128(i as u128).to_string(),
                    writer_epoch: 1,
                    writer_seq: i as u64,
                })
                .collect(),
            input_set_hash: vec![0; 32],
            ..Default::default()
        })
    }

    /// Every key the tests use has the same length, so every plain record is
    /// charged the same.
    fn key(prefix: char, i: usize) -> String {
        format!("{prefix}{i:04}")
    }

    /// What one plain record under a [`key`] is charged.
    fn entry_bytes() -> u64 {
        commit_entry_admitted_bytes(&key('k', 0), &record(TenantHash([0; 16])))
    }

    fn budget(process_max_bytes: u64, floor_bytes_per_cache: u64) -> RecordCacheBudget {
        RecordCacheBudget {
            process_max_bytes,
            floor_bytes_per_cache,
            per_tenant_ceiling: false,
        }
    }

    /// A per-tenant bound the process budget ignores unless the ceiling is
    /// set: one entry.
    const TENANT_CAPACITY: usize = 1;
    const TENANT_MAX_BYTES: u64 = 1;

    fn insert(cache: &RecordCache, tenant: TenantHash, key: String) {
        cache.insert(
            tenant,
            key,
            record(tenant),
            1,
            TENANT_CAPACITY,
            TENANT_MAX_BYTES,
        );
    }

    fn held(cache: &RecordCache, tenant: &TenantHash, prefix: char, n: usize) -> Vec<usize> {
        (0..n)
            .filter(|&i| cache.contains(tenant, &key(prefix, i)))
            .collect()
    }

    /// A busy tenant growing past the budget evicts, in least recently used
    /// order over both tenants, the quiet tenant's entries above its floor and
    /// its own cold entries, and never takes the quiet tenant below its floor.
    ///
    /// Floor one entry, budget ten. Recency, oldest first, after the setup:
    /// q0 q1 q2 q3 b0 b1 b2 b3 q4 q5 (q4 and q5 read again after b3). Busy
    /// inserts b4..b13, one eviction each: q0..q3 (older than any busy
    /// entry), then b0..b3 (older than q4), then q4 (the quiet tenant's last
    /// entry above its floor), then b4, since the quiet tenant is at its floor.
    #[test]
    fn a_busy_tenant_evicts_in_lru_order_and_never_below_the_quiet_tenants_floor() {
        let e = entry_bytes();
        let (cache, _) = RecordCaches::split(Some(budget(10 * e, e)));
        let quiet = TenantHash([1; 16]);
        let busy = TenantHash([2; 16]);
        let accounting = QueryAccounting::new();
        for i in 0..6 {
            insert(&cache, quiet, key('q', i));
        }
        for i in 0..4 {
            insert(&cache, busy, key('b', i));
        }
        assert!(cache.get(&quiet, &key('q', 4), &accounting).is_some());
        assert!(cache.get(&quiet, &key('q', 5), &accounting).is_some());
        assert_eq!(cache.shared().charged_total(), 10 * e, "at the budget");
        assert_eq!(cache.counters().evictions_process_budget, 0);

        let mut expected_victims: Vec<(char, usize)> = Vec::new();
        expected_victims.extend((0..4).map(|i| ('q', i)));
        expected_victims.extend((0..4).map(|i| ('b', i)));
        expected_victims.push(('q', 4));
        expected_victims.push(('b', 4));
        for (step, victim) in expected_victims.iter().enumerate() {
            insert(&cache, busy, key('b', 4 + step));
            let (prefix, i) = *victim;
            let owner = if prefix == 'q' { &quiet } else { &busy };
            assert!(
                !cache.contains(owner, &key(prefix, i)),
                "insert of b{} evicts {prefix}{i}",
                4 + step
            );
            assert!(cache.shared().charged_total() <= 10 * e);
            assert!(
                cache.charged_bytes(&quiet) >= e,
                "the quiet tenant never goes below its floor"
            );
        }
        assert_eq!(held(&cache, &quiet, 'q', 6), vec![5], "the floor stays");
        assert_eq!(held(&cache, &busy, 'b', 14), (5..14).collect::<Vec<_>>());
        assert_eq!(cache.entry_count(&quiet), 1);
        assert_eq!(cache.entry_count(&busy), 9);
        let counters = cache.counters();
        assert_eq!(counters.evictions_process_budget, 10);
        assert_eq!(counters.evictions_tenant_ceiling, 0);
        assert_eq!(counters.hits, 2);
        assert_eq!(counters.misses, 0);
    }

    /// When the floors of every tenant add up past the budget, the floors
    /// win: each tenant keeps its floor and the total stays above the budget.
    /// Three tenants at a four-entry floor against a ten-entry budget hold
    /// twelve entries.
    #[test]
    fn floors_win_when_tenants_times_floor_exceed_the_budget() {
        let e = entry_bytes();
        let (cache, _) = RecordCaches::split(Some(budget(10 * e, 4 * e)));
        let tenants = [
            TenantHash([1; 16]),
            TenantHash([2; 16]),
            TenantHash([3; 16]),
        ];
        for i in 0..6 {
            for tenant in tenants {
                insert(&cache, tenant, key('k', i));
                assert!(
                    cache.charged_bytes(&tenant) >= (i as u64 + 1).min(4) * e,
                    "no tenant is taken below its floor"
                );
            }
        }
        for tenant in &tenants {
            assert_eq!(cache.entry_count(tenant), 4, "each tenant holds its floor");
            assert_eq!(held(&cache, tenant, 'k', 6), vec![2, 3, 4, 5]);
        }
        assert_eq!(cache.shared().charged_total(), 12 * e, "above the budget");
        assert_eq!(cache.counters().evictions_process_budget, 6);
    }

    /// With the per-tenant ceiling set, a tenant is still held to its entry
    /// bound under a process budget that would hold far more.
    #[test]
    fn the_per_tenant_ceiling_binds_under_a_larger_process_budget() {
        let e = entry_bytes();
        let tenant = TenantHash([1; 16]);
        for (ceiling, expected) in [(true, 5), (false, 8)] {
            let (cache, _) = RecordCaches::split(Some(RecordCacheBudget {
                per_tenant_ceiling: ceiling,
                ..budget(1_000 * e, 0)
            }));
            for i in 0..8 {
                cache.insert(tenant, key('k', i), record(tenant), 1, 5, 5 * 900);
            }
            assert_eq!(cache.entry_count(&tenant), expected, "ceiling={ceiling}");
            let counters = cache.counters();
            assert_eq!(counters.evictions_tenant_ceiling, 8 - expected as u64);
            assert_eq!(counters.evictions_process_budget, 0);
        }
    }

    /// One budget covers both caches: a compaction entry is evicted by commit
    /// admissions once it is the least recently used entry above a floor, and
    /// a compaction read refreshes its recency.
    #[test]
    fn the_budget_spans_both_caches_in_one_lru_order() {
        let e = entry_bytes();
        let tenant = TenantHash([1; 16]);
        let c = compaction(tenant, 4);
        let ce = compaction_entry_resident_bytes(&key('c', 0), &c);
        let (commits, compactions) = RecordCaches::split(Some(budget(3 * e + 2 * ce, 0)));
        let accounting = QueryAccounting::new();
        compactions.insert(tenant, key('c', 0), c.clone(), 1, 1, 1);
        compactions.insert(tenant, key('c', 1), c.clone(), 1, 1, 1);
        for i in 0..3 {
            insert(&commits, tenant, key('k', i));
        }
        assert!(
            compactions
                .get(&tenant, &key('c', 0), &accounting)
                .is_some()
        );
        insert(&commits, tenant, key('k', 3));
        assert_eq!(compactions.entry_count(&tenant), 1, "c1 was least recent");
        assert!(
            compactions
                .get(&tenant, &key('c', 0), &accounting)
                .is_some()
        );
        assert!(
            compactions
                .get(&tenant, &key('c', 1), &accounting)
                .is_none()
        );
        assert_eq!(commits.entry_count(&tenant), 4);
        assert_eq!(compactions.counters().evictions_process_budget, 1);
        assert_eq!(compactions.counters().hits, 2);
        assert_eq!(compactions.counters().misses, 1);
        assert_eq!(commits.counters().evictions_process_budget, 0);
    }

    /// Without a process-wide budget the compaction-record cache evicts least
    /// recently used on its per-tenant bound too: a read of the oldest entry
    /// keeps it past the next admission, which evicts the entry read least
    /// recently instead.
    #[test]
    fn the_compaction_cache_evicts_least_recently_used_without_a_budget() {
        let tenant = TenantHash([1; 16]);
        let c = compaction(tenant, 4);
        let (_, compactions) = RecordCaches::split(None);
        let accounting = QueryAccounting::new();
        compactions.insert(tenant, key('c', 0), c.clone(), 1, 2, u64::MAX);
        compactions.insert(tenant, key('c', 1), c.clone(), 1, 2, u64::MAX);
        assert!(
            compactions
                .get(&tenant, &key('c', 0), &accounting)
                .is_some()
        );
        compactions.insert(tenant, key('c', 2), c, 1, 2, u64::MAX);
        assert_eq!(compactions.entry_count(&tenant), 2);
        for (i, held) in [(1, false), (0, true), (2, true)] {
            assert_eq!(
                compactions
                    .get(&tenant, &key('c', i), &accounting)
                    .is_some(),
                held,
                "c{i}"
            );
        }
        assert_eq!(compactions.counters().evictions_tenant_ceiling, 1);
        assert_eq!(compactions.counters().evictions_process_budget, 0);
    }

    /// `cache_capacity_per_tenant == 0` turns both record caches off under a
    /// process-wide budget too: neither admits an entry, so nothing is
    /// charged, evicted or served.
    #[test]
    fn a_zero_capacity_admits_nothing_to_either_cache_under_a_budget() {
        let config = CatalogConfig {
            cache_capacity_per_tenant: 0,
            record_cache_budget: Some(RecordCacheBudget::new(1_000_000_000)),
            ..Default::default()
        };
        let (commits, compactions) = RecordCaches::split(config.record_cache_budget);
        let tenant = TenantHash([1; 16]);
        let accounting = QueryAccounting::new();
        commits.insert(
            tenant,
            key('k', 0),
            record(tenant),
            1,
            config.cache_capacity_per_tenant,
            config.commit_cache_max_bytes_per_tenant(),
        );
        compactions.insert(
            tenant,
            key('c', 0),
            compaction(tenant, 4),
            1,
            config.cache_capacity_per_tenant,
            config.compaction_cache_max_bytes_per_tenant(),
        );
        assert_eq!(commits.entry_count(&tenant), 0);
        assert_eq!(compactions.entry_count(&tenant), 0);
        assert_eq!(commits.shared().charged_total(), 0);
        assert!(commits.get(&tenant, &key('k', 0), &accounting).is_none());
        assert!(
            compactions
                .get(&tenant, &key('c', 0), &accounting)
                .is_none()
        );
        for counters in [commits.counters(), compactions.counters()] {
            assert_eq!(counters.evictions_tenant_ceiling, 0);
            assert_eq!(counters.evictions_process_budget, 0);
        }
    }

    /// `tenants` tenants each holding two entries at a two-entry floor, under
    /// a one-entry budget: the total is above the budget and no partition can
    /// give an entry up.
    fn tenants_at_their_floors(tenants: usize) -> RecordCache {
        let e = entry_bytes();
        let (cache, _) = RecordCaches::split(Some(budget(e, 2 * e)));
        for t in 0..tenants {
            let tenant = TenantHash((t as u128).to_le_bytes());
            insert(&cache, tenant, key('k', 0));
            insert(&cache, tenant, key('k', 1));
        }
        assert_eq!(cache.shared().charged_total(), 2 * tenants as u64 * e);
        assert_eq!(cache.counters().evictions_process_budget, 0);
        cache
    }

    /// With every tenant at its floor and the total above the budget, the
    /// partition inspections ([`Partition::lru`] calls, counted on this thread)
    /// one admission makes do not depend on the number of tenants, at 4 and at
    /// 400: a newcomer under its floor costs 1 (re-keying its own partition,
    /// which had none to inspect before), and an admission that puts a single
    /// partition above its floor costs 4 (2 to re-key it on admission, 2 to
    /// re-key it after its one eviction). Victim selection itself inspects
    /// nothing. A selection that examined every partition would add one
    /// inspection per tenant to each admission.
    #[test]
    fn an_admission_over_tenants_at_their_floors_inspects_a_bounded_number_of_partitions() {
        for tenants in [4, 400] {
            let cache = tenants_at_their_floors(tenants);
            cache.shared().take_partition_inspections();

            let newcomer = TenantHash([0xff; 16]);
            insert(&cache, newcomer, key('k', 0));
            assert_eq!(
                cache.shared().take_partition_inspections(),
                1,
                "{tenants} tenants: a newcomer under its floor"
            );
            assert_eq!(cache.counters().evictions_process_budget, 0);

            let first = TenantHash(0u128.to_le_bytes());
            insert(&cache, first, key('k', 2));
            assert_eq!(
                cache.shared().take_partition_inspections(),
                4,
                "{tenants} tenants: one partition above its floor"
            );
            assert_eq!(cache.counters().evictions_process_budget, 1);
            assert_eq!(held(&cache, &first, 'k', 3), vec![1, 2]);
        }
    }

    /// One admission that evicts `k` entries makes `1 + 2k` partition
    /// inspections ([`Partition::lru`] calls, counted on this thread) however
    /// many tenants there are, 13 for the six evictions here at 4 tenants and
    /// at 30: 1 to key the newcomer's new partition and 2 to re-key each
    /// victim. 30 tenants each hold three entries at a one-entry floor,
    /// filling the budget, and a newcomer admits one record charged as
    /// several. A selection that examined every partition would add one
    /// inspection per tenant to each eviction.
    #[test]
    fn a_run_of_evictions_inspects_two_partitions_per_eviction() {
        let e = entry_bytes();
        let newcomer = TenantHash([0xff; 16]);
        let wide = wide_record(newcomer, 20);
        let wide_bytes = commit_entry_admitted_bytes(&key('w', 0), &wide);
        let k = wide_bytes.div_ceil(e);
        assert_eq!(k, 6, "the wide record is charged as six plain ones");
        for tenants in [4, 30] {
            let (cache, _) = RecordCaches::split(Some(budget(3 * tenants * e, e)));
            for t in 0..tenants {
                let tenant = TenantHash(u128::from(t).to_le_bytes());
                for i in 0..3 {
                    insert(&cache, tenant, key('k', i));
                }
            }
            cache.shared().take_partition_inspections();

            cache.insert(
                newcomer,
                key('w', 0),
                wide.clone(),
                1,
                TENANT_CAPACITY,
                TENANT_MAX_BYTES,
            );
            assert_eq!(cache.counters().evictions_process_budget, k);
            assert_eq!(
                cache.shared().take_partition_inspections(),
                13,
                "{tenants} tenants: 1 + 2 per eviction"
            );
            assert!(cache.shared().charged_total() <= 3 * tenants * e);
        }
    }

    /// Under a process budget that never binds, an admission makes 2
    /// partition inspections ([`Partition::lru`] calls, counted on this
    /// thread) re-keying the admitting partition, and 4 when the per-tenant
    /// ceiling is set and evicts an entry, since the ceiling's eviction
    /// re-keys that partition once more, at 4 tenants and at 400. Rebuilding
    /// the index from every partition after the ceiling's eviction would add
    /// one inspection per tenant.
    #[test]
    fn the_per_tenant_ceiling_re_keys_only_the_admitting_partition() {
        let e = entry_bytes();
        for (ceiling, inspections, evicted) in [(false, 2, 0), (true, 4, 1)] {
            for tenants in [4u128, 400] {
                let (cache, _) = RecordCaches::split(Some(RecordCacheBudget {
                    per_tenant_ceiling: ceiling,
                    ..budget(1_000 * tenants as u64 * e, 0)
                }));
                for t in 0..tenants {
                    let tenant = TenantHash(t.to_le_bytes());
                    cache.insert(tenant, key('k', 0), record(tenant), 1, 1, u64::MAX);
                }
                cache.shared().take_partition_inspections();

                let first = TenantHash(0u128.to_le_bytes());
                cache.insert(first, key('k', 1), record(first), 1, 1, u64::MAX);
                assert_eq!(
                    cache.shared().take_partition_inspections(),
                    inspections,
                    "ceiling={ceiling}, {tenants} tenants"
                );
                let counters = cache.counters();
                assert_eq!(counters.evictions_tenant_ceiling, evicted);
                assert_eq!(counters.evictions_process_budget, 0);
            }
        }
    }

    #[derive(Debug, Clone)]
    enum Op {
        Commit { tenant: u8, key: u8, columns: u8 },
        Compaction { tenant: u8, key: u8, inputs: u8 },
        GetCommit { tenant: u8, key: u8 },
        GetCompaction { tenant: u8, key: u8 },
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            (0u8..4, 0u8..40, 0u8..6).prop_map(|(tenant, key, columns)| Op::Commit {
                tenant,
                key,
                columns
            }),
            (0u8..4, 0u8..10, 0u8..12).prop_map(|(tenant, key, inputs)| Op::Compaction {
                tenant,
                key,
                inputs
            }),
            (0u8..4, 0u8..40).prop_map(|(tenant, key)| Op::GetCommit { tenant, key }),
            (0u8..4, 0u8..10).prop_map(|(tenant, key)| Op::GetCompaction { tenant, key }),
        ]
    }

    /// The largest charge any [`Op`] admits: a commit record with five
    /// declared columns, or a compaction record with eleven inputs.
    fn max_entry_bytes() -> u64 {
        let t = TenantHash([0; 16]);
        commit_entry_admitted_bytes(&key('k', 0), &wide_record(t, 5)).max(
            compaction_entry_resident_bytes(&key('c', 0), &compaction(t, 11)),
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Under any interleaving of tenants, admissions to either cache and
        /// lookups, once a call returns:
        /// - a lookup, or an admission of a key already held, leaves the total
        ///   unchanged (it can reorder recency, so it is not where eviction
        ///   runs);
        /// - after an admission that charged bytes, the total is within the
        ///   budget, or no partition can give up its least recently used
        ///   entry and keep its floor;
        /// - no partition the call shrank is below its floor;
        /// - when the budget holds every partition's floor plus its largest
        ///   entry (eight partitions here), the total is within the budget.
        #[test]
        fn charged_bytes_stay_within_the_budget_or_the_floors(
            budget_entries in 0u64..40,
            floor_entries in 0u64..6,
            ops in proptest::collection::vec(op(), 1..200),
        ) {
            let e = entry_bytes();
            let process_max_bytes = budget_entries * e;
            let floor = floor_entries * e;
            let (commits, compactions) =
                RecordCaches::split(Some(budget(process_max_bytes, floor)));
            let shared = commits.shared();
            let floors_fit = process_max_bytes >= 8 * (floor + max_entry_bytes());
            let accounting = QueryAccounting::new();
            for op in ops {
                let total_before = shared.charged_total();
                let before: HashMap<(Side, TenantHash), u64> = shared
                    .partitions()
                    .into_iter()
                    .map(|(side, tenant, charged, _)| ((side, tenant), charged))
                    .collect();
                match op {
                    Op::Commit { tenant, key: k, columns } => {
                        let t = TenantHash([tenant; 16]);
                        commits.insert(
                            t,
                            key('k', usize::from(k)),
                            wide_record(t, usize::from(columns)),
                            1,
                            TENANT_CAPACITY,
                            TENANT_MAX_BYTES,
                        );
                    }
                    Op::Compaction { tenant, key: k, inputs } => {
                        let t = TenantHash([tenant; 16]);
                        compactions.insert(
                            t,
                            key('c', usize::from(k)),
                            compaction(t, usize::from(inputs)),
                            1,
                            TENANT_CAPACITY,
                            TENANT_MAX_BYTES,
                        );
                    }
                    Op::GetCommit { tenant, key: k } => {
                        let _ = commits.get(&TenantHash([tenant; 16]), &key('k', usize::from(k)), &accounting);
                    }
                    Op::GetCompaction { tenant, key: k } => {
                        let _ = compactions.get(&TenantHash([tenant; 16]), &key('c', usize::from(k)), &accounting);
                    }
                }
                let after = shared.partitions();
                let total = shared.charged_total();
                prop_assert_eq!(
                    total,
                    after.iter().map(|(_, _, charged, _)| charged).sum::<u64>()
                );
                let none_evictable = after
                    .iter()
                    .all(|(_, _, charged, lru)| charged.saturating_sub(*lru) < floor);
                let admitted = before.len() != after.len()
                    || after.iter().any(|(side, tenant, charged, _)| {
                        before.get(&(*side, *tenant)).is_none_or(|was| charged != was)
                    });
                if admitted {
                    prop_assert!(total <= process_max_bytes || none_evictable);
                } else {
                    prop_assert_eq!(total, total_before);
                }
                if floors_fit {
                    prop_assert!(total <= process_max_bytes);
                }
                for (side, tenant, charged, _) in &after {
                    if let Some(was) = before.get(&(*side, *tenant))
                        && charged < was
                    {
                        prop_assert!(*charged >= floor, "a shrunk partition keeps its floor");
                    }
                }
                for (side, tenant) in before.keys() {
                    let still = after.iter().any(|(s, t, _, _)| s == side && t == tenant);
                    prop_assert!(still || floor == 0, "a partition emptied below a floor");
                }
            }
        }
    }

    /// Every way a partition changes, for the evictable-partition index.
    #[derive(Debug, Clone)]
    enum IndexOp {
        Commit { tenant: u8, key: u8, columns: u8 },
        Compaction { tenant: u8, key: u8, inputs: u8 },
        GetCommit { tenant: u8, key: u8 },
        GetCompaction { tenant: u8, key: u8 },
        Derive { tenant: u8, key: u8, columns: u8 },
        InvalidateCommit { tenant: u8, decade: u8 },
        InvalidateCompaction { tenant: u8, key: u8 },
        EvictCommitTenant { tenant: u8 },
        EvictCompactionTenant { tenant: u8 },
    }

    fn index_op() -> impl Strategy<Value = IndexOp> {
        prop_oneof![
            4 => (0u8..4, 0u8..40, 0u8..6).prop_map(|(tenant, key, columns)| IndexOp::Commit {
                tenant,
                key,
                columns
            }),
            3 => (0u8..4, 0u8..10, 0u8..12).prop_map(|(tenant, key, inputs)| {
                IndexOp::Compaction { tenant, key, inputs }
            }),
            3 => (0u8..4, 0u8..40).prop_map(|(tenant, key)| IndexOp::GetCommit { tenant, key }),
            2 => (0u8..4, 0u8..10).prop_map(|(tenant, key)| IndexOp::GetCompaction { tenant, key }),
            2 => (0u8..4, 0u8..40, 1u8..4).prop_map(|(tenant, key, columns)| IndexOp::Derive {
                tenant,
                key,
                columns
            }),
            1 => (0u8..4, 0u8..4).prop_map(|(tenant, decade)| IndexOp::InvalidateCommit {
                tenant,
                decade
            }),
            1 => (0u8..4, 0u8..10).prop_map(|(tenant, key)| IndexOp::InvalidateCompaction {
                tenant,
                key
            }),
            1 => (0u8..4).prop_map(|tenant| IndexOp::EvictCommitTenant { tenant }),
            1 => (0u8..4).prop_map(|tenant| IndexOp::EvictCompactionTenant { tenant }),
        ]
    }

    /// A derivation keeping `columns` declared column statistics.
    fn derivation(tenant: TenantHash, columns: usize) -> L0Derived {
        let stats: Vec<DeclaredColumnStat> = (0..columns)
            .map(|i| {
                DeclaredColumnStat::new(
                    format!("attr.column_{i:04}"),
                    ravel_types::declared_stats::DeclaredStatType::I64,
                    Some(ravel_types::declared_stats::DeclaredStatValue::I64(0)),
                    Some(ravel_types::declared_stats::DeclaredStatValue::I64(9)),
                    0,
                )
                .expect("valid stat")
            })
            .collect();
        let mut stamped = CommitRecord {
            sample_count: 10,
            ..(*record(tenant)).clone()
        };
        ravel_commit::declared_stats::stamp_commit_record(&mut stamped, &stats);
        let validated = ravel_commit::declared_stats::read_commit_record(&stamped);
        L0Derived {
            declared_column_stats: DeclaredColumnStats::from_validated(&validated),
            dropped_stats: validated.dropped().len(),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Under any interleaving of admissions to either cache, lookups,
        /// derivations, prefix invalidations and tenant removals, with or
        /// without the per-tenant ceiling, the evictable-partition index
        /// holds exactly the partitions a scan of every partition finds able
        /// to give up their least recently used entry, at that entry's tick,
        /// and so picks the victim the scan picks.
        #[test]
        fn the_evictable_index_agrees_with_a_scan_of_every_partition(
            budget_entries in 0u64..40,
            floor_entries in 0u64..6,
            ceiling in any::<bool>(),
            ops in proptest::collection::vec(index_op(), 1..200),
        ) {
            let e = entry_bytes();
            let (commits, compactions) = RecordCaches::split(Some(RecordCacheBudget {
                per_tenant_ceiling: ceiling,
                ..budget(budget_entries * e, floor_entries * e)
            }));
            let shared = commits.shared();
            let accounting = QueryAccounting::new();
            let (capacity, max_bytes) = (6, 8 * e);
            for op in ops {
                match op {
                    IndexOp::Commit { tenant, key: k, columns } => {
                        let t = TenantHash([tenant; 16]);
                        commits.insert(
                            t,
                            key('k', usize::from(k)),
                            wide_record(t, usize::from(columns)),
                            1,
                            capacity,
                            max_bytes,
                        );
                    }
                    IndexOp::Compaction { tenant, key: k, inputs } => {
                        let t = TenantHash([tenant; 16]);
                        compactions.insert(
                            t,
                            key('c', usize::from(k)),
                            compaction(t, usize::from(inputs)),
                            1,
                            capacity,
                            max_bytes,
                        );
                    }
                    IndexOp::GetCommit { tenant, key: k } => {
                        let _ = commits.get(&TenantHash([tenant; 16]), &key('k', usize::from(k)), &accounting);
                    }
                    IndexOp::GetCompaction { tenant, key: k } => {
                        let _ = compactions.get(&TenantHash([tenant; 16]), &key('c', usize::from(k)), &accounting);
                    }
                    IndexOp::Derive { tenant, key: k, columns } => {
                        let t = TenantHash([tenant; 16]);
                        let k = key('k', usize::from(k));
                        if let Some(cached) = commits.get_cached(&t, &k, &accounting) {
                            commits.store_derivation(
                                &t,
                                &k,
                                &cached.record,
                                derivation(t, usize::from(columns)),
                                capacity,
                                max_bytes,
                            );
                        }
                    }
                    IndexOp::InvalidateCommit { tenant, decade } => {
                        commits.invalidate_prefix(&TenantHash([tenant; 16]), &format!("k{decade:03}"));
                    }
                    IndexOp::InvalidateCompaction { tenant, key: k } => {
                        compactions.invalidate_prefix(&TenantHash([tenant; 16]), &key('c', usize::from(k)));
                    }
                    IndexOp::EvictCommitTenant { tenant } => {
                        commits.evict_tenant(&TenantHash([tenant; 16]));
                    }
                    IndexOp::EvictCompactionTenant { tenant } => {
                        compactions.evict_tenant(&TenantHash([tenant; 16]));
                    }
                }
                let (index, scanned, scan_victim) = shared.evictable_index_and_scan();
                prop_assert_eq!(&index, &scanned);
                prop_assert_eq!(
                    index.first().map(|(_, side, tenant)| (*side, *tenant)),
                    scan_victim
                );
                prop_assert_eq!(
                    shared.charged_total(),
                    shared.partitions().iter().map(|(_, _, charged, _)| charged).sum::<u64>()
                );
                prop_assert_eq!(shared.memory.read().reserved(), shared.charged_total());
            }
        }
    }

    /// ADR-3513, record-cache charge amendment: the process memory budget's
    /// `reserved()` is the caches' charged total after every admission, and
    /// every way an entry leaves (eviction under the process budget, prefix
    /// invalidation, tenant removal) lowers both by exactly the bytes the
    /// entry was charged.
    ///
    /// Tenant A holds commit entries a0 (plain, `e`), a1 (wide, `w`) and a2
    /// (`e`) and compaction entry c0 (`x`); tenant B holds b0 (`e`). That is
    /// the whole process budget, floor 0. B then admits b1 (`w`), which
    /// evicts a0 and a1, the two least recently used. Invalidating A's `a`
    /// prefix drops a2, removing A's compaction partition drops c0, and
    /// removing B's commit partition drops b0 and b1.
    ///
    /// RED: release nothing on eviction (drop `charge` out of the entries and
    /// leak it) and `reserved()` after b1 reads `e + w` high; release the
    /// 900-byte planning rate per entry instead of the charge and it reads
    /// `e + w - 1,800` off.
    #[test]
    fn the_memory_budget_holds_exactly_the_charged_bytes_through_every_exit() {
        let a = TenantHash([0x41; 16]);
        let b = TenantHash([0x42; 16]);
        let e = entry_bytes();
        let w = commit_entry_admitted_bytes(&key('a', 1), &wide_record(a, 10));
        let x = compaction_entry_resident_bytes(&key('c', 0), &compaction(a, 3));
        assert_eq!(
            (e, w, x),
            (542, 1_862, 606),
            "the charges this test rests on"
        );
        let process_max = 3 * e + w + x;
        let (commits, compactions) = RecordCaches::split(Some(budget(process_max, 0)));
        let memory = Arc::new(MemoryBudget::new(1 << 30));
        commits.set_memory_budget(Arc::clone(&memory));
        let ledger = |expected: u64| {
            assert_eq!(commits.shared().charged_total(), expected, "charged total");
            assert_eq!(memory.reserved(), expected, "reserved on the budget");
        };

        let admit = |tenant: TenantHash, k: String, record: Arc<CommitRecord>| {
            commits.insert(tenant, k, record, 1, TENANT_CAPACITY, TENANT_MAX_BYTES);
        };
        admit(a, key('a', 0), record(a));
        admit(a, key('a', 1), wide_record(a, 10));
        admit(a, key('a', 2), record(a));
        compactions.insert(
            a,
            key('c', 0),
            compaction(a, 3),
            1,
            TENANT_CAPACITY,
            TENANT_MAX_BYTES,
        );
        admit(b, key('b', 0), record(b));
        ledger(3 * e + w + x);
        // Admitting a key already held charges nothing more.
        admit(b, key('b', 0), record(b));
        ledger(3 * e + w + x);

        admit(b, key('b', 1), wide_record(b, 10));
        assert!(!commits.contains(&a, &key('a', 0)));
        assert!(!commits.contains(&a, &key('a', 1)));
        assert!(commits.contains(&a, &key('a', 2)));
        assert_eq!(commits.counters().evictions_process_budget, 2);
        ledger(2 * e + w + x);

        commits.invalidate_prefix(&a, "a");
        assert_eq!(commits.entry_count(&a), 0);
        ledger(e + w + x);

        assert!(compactions.evict_tenant(&a));
        ledger(e + w);

        assert!(commits.evict_tenant(&b));
        ledger(0);
        assert_eq!(commits.declined(), 0);
        assert_eq!(compactions.declined(), 0);
    }

    /// A budget with no room left declines the entry: nothing is cached,
    /// `reserved()` does not move, the declined counter counts it, and a key
    /// already held is only touched, not counted. Floors do not exempt an
    /// entry: the partition is empty, far below its floor.
    ///
    /// RED: admit without reserving (or ignore the refusal) and the entry is
    /// held with the budget unchanged; skip the count and `declined` reads 0.
    #[test]
    fn a_full_memory_budget_declines_the_entry_and_counts_it() {
        let a = TenantHash([0x43; 16]);
        let e = entry_bytes();
        let x = compaction_entry_resident_bytes(&key('c', 0), &compaction(a, 3));
        let (commits, compactions) = RecordCaches::split(Some(budget(100 * e, 10 * e)));
        assert!(x >= e, "after one commit entry neither fits: {e}, {x}");
        let memory = Arc::new(MemoryBudget::new(2 * e - 1));
        commits.set_memory_budget(Arc::clone(&memory));

        insert(&commits, a, key('k', 0));
        assert!(commits.contains(&a, &key('k', 0)));
        assert_eq!(memory.reserved(), e);

        insert(&commits, a, key('k', 1));
        compactions.insert(
            a,
            key('c', 0),
            compaction(a, 3),
            1,
            TENANT_CAPACITY,
            TENANT_MAX_BYTES,
        );
        assert!(!commits.contains(&a, &key('k', 1)));
        assert_eq!(compactions.entry_count(&a), 0);
        assert_eq!(memory.reserved(), e, "a declined entry reserves nothing");
        assert_eq!(commits.shared().charged_total(), e);
        assert_eq!(commits.declined(), 1);
        assert_eq!(compactions.declined(), 1);
        assert_eq!(
            memory.accounted_refusals(),
            0,
            "a declined entry is not a refusal on the budget"
        );

        // Fill the budget so the held key's own charge would be refused too:
        // re-admitting it refreshes it and counts nothing.
        let _holder = memory.reserve(e - 1).expect("the rest of the budget");
        insert(&commits, a, key('k', 0));
        assert!(commits.contains(&a, &key('k', 0)));
        assert_eq!(commits.declined(), 1);
        assert_eq!(memory.reserved(), 2 * e - 1);
    }
}
