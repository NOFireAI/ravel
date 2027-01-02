//! Catalog configuration (docs/catalog-and-mvcc.md).

use std::time::Duration;

use crate::snapshot_format;

/// Default `max_ingest_lag`: 2 hours, in nanoseconds.
pub const DEFAULT_MAX_INGEST_LAG_NS: i64 = 2 * 60 * 60 * 1_000_000_000;
/// Default `clock_skew_allowance`: 5 minutes, in nanoseconds.
pub const DEFAULT_CLOCK_SKEW_ALLOWANCE_NS: i64 = 5 * 60 * 1_000_000_000;
/// Floor on decoded commit records cached per tenant, in entries. Not named
/// in the ADR, which allows "simple LRU or capacity cap per tenant"; the
/// cache is an LRU (crate::cache).
///
/// The capacity actually configured is derived per deployment by
/// [`derive_cache_capacity_per_tenant`] from `shard_count` and
/// `max_flush_delay`: `shards * signals * flushes_per_hour *
/// hot_region_hours`, clamped between this floor and the `25_000`-entry cap
/// `MAX_CACHE_CAPACITY_PER_TENANT`. It holds as much of a tenant's unsealed
/// hot-region tail -- the part every query touches, since no fold has sealed
/// it yet -- as those 25,000 entries cover, and a repeated resolve re-issues
/// no per-record GET while the tail stays inside the bound (issue #783, issue
/// #1735). Read that as "up to 25,000 records of tail", not "the tail": three
/// things put a real tail over the bound.
///
/// * The cap. At the shipped defaults the uncapped derivation is already
///   `4 * 6 * 1800 * 3` = 129,600 entries and the clamp returns 25,000, so a
///   default deployment that really does ingest six signals across four
///   shards for three unsealed hours is over the bound by the derivation's
///   own estimate.
/// * The size trigger. `flushes_per_hour` counts the age trigger only. A
///   shard also flushes the moment its estimated object bytes reach
///   `ravel_ingest::IngestConfig::target_bytes` (8 MiB by default),
///   whatever its age, so a high-volume tenant seals more records per
///   shard-hour than `ceil(3600 / max_flush_delay_secs)` assumes. The
///   derivation cannot see ingest rate, so that term is a lower bound on
///   records per shard-hour rather than the worst case.
/// * The byte budget. The capacity is an entry CAP, not a guaranteed
///   residency: the cache evicts on whichever of the entry cap and the byte
///   budget binds first, so a tenant whose records carry declared column
///   statistics holds proportionally fewer than `capacity` of them. That is
///   the point of the byte bound -- memory stays inside the stated figure
///   whatever the records look like -- and it is why the capacity buys a bound
///   on cost, not a promise about hit rate.
///
/// Past the bound the tenant pays one GET per record the cache could not
/// hold, on every resolve (a resolve still reads each listed L0 record at
/// most once; a `min_token` lookup after an eviction re-reads its own),
/// which is what `a_bound_below_the_hot_region_loses_the_saving` in
/// tests/hot_record_cache.rs pins. The byte bound never over-allocates, but
/// it is not free of a hit-rate cost the old flat entry count did not have:
/// each declared column statistic adds at least
/// `DECLARED_COLUMN_STAT_FIXED_BYTES` to an entry's charge, as
/// `commit_entry_charge_counts_the_declared_column_list` in cache.rs pins, so
/// a tenant whose records carry them holds fewer records than the flat 10,000
/// the old constant held for everyone, and a wide-column tenant whose
/// unsealed tail no longer fits re-reads that tail on each resolve. That is
/// the trade the bound makes: a memory figure the code enforces, in place of
/// an entry count that promised nothing about bytes. This constant is the
/// saturating
/// floor `derive_cache_capacity_per_tenant` never returns below, so a
/// deployment with very few shards and a very long flush delay still gets the
/// same protection the fixed constant used to give everyone.
///
/// An ordinary commit-record entry costs about 896 bytes, which
/// [`RECORD_CACHE_ENTRY_BYTES`] rounds up to 900: 864 for the record and 32
/// for the inline slot that keeps the record's L0 derivation. The record's 864
/// is a 119-byte commit key held twice (the map key and the recency index),
/// the 224-byte decoded `CommitRecord` plus 210 bytes of its own heap (16-byte
/// tenant hash, 36-byte writer uuid, 126-byte data object key, 32-byte content
/// hash), and the two maps' slot overhead. That is a PLANNING figure for a record
/// carrying no declared column statistics; what each cache enforces is the
/// byte budget below, charged per entry against what the entry actually holds
/// (`the_per_entry_planning_figure_bounds_an_ordinary_records_charge` in
/// `crate::cache` pins the 864 and
/// `an_ordinary_entry_with_its_derivation_stays_inside_the_planning_rate` the
/// 896 against the constant).
///
/// The capacity sizes TWO per-tenant caches, not one
/// (`RECORD_CACHES_PER_TENANT`), and each is held to an equal share of the
/// per-tenant budget: `capacity * RECORD_CACHE_ENTRY_BYTES` bytes, 22.5 MB
/// each at the 25,000-entry cap. Neither is bounded by its entry count alone,
/// because neither record type has a bounded size:
///
/// * The commit-record cache (`crate::cache::RecordCache`) is bounded at
///   [`CatalogConfig::commit_cache_max_bytes_per_tenant`].
///   `CommitRecord.declared_column_stats` is a repeated field capped neither by
///   the format (proto/ravel/commit.proto) nor by validation nor by the
///   tenant-config declared-column path, so a record carrying 200 declared
///   columns charges roughly 29 KB rather than 900 bytes, more than thirty
///   times the planning figure
///   (`commit_records_with_large_declared_column_lists_evict_on_bytes` in
///   `crate::cache` pins that charge). It charges each entry an estimate of its
///   live heap (`crate::cache::commit_entry_resident_bytes`) and evicts
///   least-recently-used until the summed charge is inside the budget; the
///   entry count is capped at the capacity as well, so both bounds hold.
/// * The L1 compaction-record cache (`crate::cache::CompactionRecordCache`) is
///   bounded at [`CatalogConfig::compaction_cache_max_bytes_per_tenant`], the
///   same share. A `CompactionRecord` carries one `CompactionInputIdentity` per
///   compacted L0 segment, capped neither by the format nor by
///   `ravel_commit::record::validate_compaction`, so one L1 record over a
///   shard-hour that sealed 1,800 L0 records holds about 1,800 inputs and
///   charges roughly 137 KB, about 150 times the planning figure
///   (`oversized_compaction_entries_evict_on_bytes_not_count` in
///   `crate::cache` pins that charge). Under an
///   entry-count bound that cache could exceed its share of the figure below
///   by two orders of magnitude before evicting anything. It charges
///   `crate::cache::compaction_entry_resident_bytes` per entry and evicts
///   oldest-first, with the entry count capped at the capacity as well.
///
/// So the worst case per actively-queried tenant is `capacity *
/// RECORD_CACHE_ENTRY_BYTES * RECORD_CACHES_PER_TENANT`: at the cap, 25,000 *
/// 900 * 2 = 45 MB (22.5 MB per cache), reclaimed by the idle-tenant sweep
/// ([`Catalog::evict_idle_tenants`](crate::Catalog::evict_idle_tenants)). Both
/// halves are enforced by their byte budget, so 45 MB is a bound the eviction
/// paths hold rather than an estimate of a typical entry times a count.
///
/// This is not one of the ADR-1170 carved caches: it is not a share of
/// `memory_budget_bytes`, it is a per-tenant bound sized from ingest
/// cadence, and its footprint scales with how many tenants are actively
/// queried, not with a fixed process-wide ceiling. That is what the cap is
/// for: an operator multiplies 45 MB by the number of tenants queried
/// concurrently (100 of them is 4.5 GB worst case) and compares that with
/// what is left of the host after ADR-1170's carved shares, rather than
/// against a number that also moves with `--shards`.
///
/// `0` is the disabled sentinel: nothing is admitted and every record read
/// falls through to a store GET, matching
/// [`CatalogConfig::byte_cache_max_bytes`]'s own `0` sentinel. `0` is passed
/// explicitly (never derived) when the cache is meant to be off.
pub const DEFAULT_CACHE_CAPACITY_PER_TENANT: usize = 10_000;

/// Memory budget the derived capacity is capped at, per actively-queried
/// tenant, across BOTH caches the capacity bounds. 45 MB.
///
/// The cap exists because the derivation multiplies shard count by signal
/// count by flush cadence and so grows without bound on a wide deployment:
/// `--shards 64` at the shipped 2-second cadence derives 2,073,600 entries
/// uncapped, 3.7 GB per actively-queried tenant, with nothing process-wide to
/// stop a second tenant costing the same again. Capping in BYTES rather than
/// in entries is what makes it checkable: whatever `--shards` and
/// `--max-flush-delay` are set to, one actively-queried tenant costs at most
/// this, so the operator's question is only how many tenants are queried at
/// once (100 of them is 4.5 GB worst case). These caches sit OUTSIDE
/// ADR-1170's carved shares -- their bounds are per-tenant, not slices of
/// `memory_budget_bytes` -- so that product is what to subtract from what the
/// host has left after the carved fetch, catalog-byte and SQL shares, not
/// something already inside them.
///
/// 45 MB is chosen against that multiplication rather than against a single
/// tenant's appetite: it keeps a 100-tenant working set inside single-digit
/// GB on the 30 GiB reference box ADR-1170 measures, while still holding
/// three signals' worth of an ordinary tenant's unsealed tail.
pub const MAX_RECORD_CACHE_BYTES_PER_TENANT: u64 = 45_000_000;

/// Cap on the value [`derive_cache_capacity_per_tenant`] returns, in entries:
/// [`MAX_RECORD_CACHE_BYTES_PER_TENANT`] divided by what one entry costs in
/// each of the two caches. 25,000 entries. Deliberately above the
/// [`DEFAULT_CACHE_CAPACITY_PER_TENANT`] floor, so the clamp cannot invert.
///
/// Neither cache is denominated in entries alone: each is held to the product
/// [`CatalogConfig::commit_cache_max_bytes_per_tenant`] /
/// [`CatalogConfig::compaction_cache_max_bytes_per_tenant`] in BYTES, because
/// neither record type has a bounded size (see
/// [`DEFAULT_CACHE_CAPACITY_PER_TENANT`]). This entry cap is the second bound
/// each also carries, and the unit the derivation is expressed in.
///
/// The cost of the cap is stated rather than hidden: a tenant whose unsealed
/// tail exceeds 25,000 records does not get the whole tail cached, and pays
/// one GET per uncached record on every resolve (docs/catalog-and-mvcc.md,
/// and `a_bound_below_the_hot_region_loses_the_saving` in
/// tests/hot_record_cache.rs). The cap bounds the cache's memory, not how
/// often one resolve reads a listed record (once) and not what the resolve
/// holds while it runs: the records found resident stay referenced for the
/// listing pass's lifetime (at most this budget) and each in-flight bucket holds
/// its fetched records until its include pass ends, `resolve_get_concurrency`
/// buckets at a time, per concurrent resolve. The levers for it are a
/// coarser `max_flush_delay` or fewer shards, both of which shrink the tail
/// itself, or a larger per-tenant byte budget
/// ([`derive_cache_capacity_per_tenant_within`], exposed by `ravel-server`'s
/// `--catalog-record-cache-max-bytes-per-tenant`), which raises this ceiling
/// for that deployment.
pub const MAX_CACHE_CAPACITY_PER_TENANT: usize = (MAX_RECORD_CACHE_BYTES_PER_TENANT
    / (RECORD_CACHE_ENTRY_BYTES * RECORD_CACHES_PER_TENANT))
    as usize;

/// Signal streams whose commit records share one tenant's cache partition.
///
/// The record caches are keyed by `TenantHash` alone
/// (`crate::cache::RecordCache`), not by `(tenant, signal)`, so every signal a
/// tenant ingests holds its unsealed tail in the same LRU and the per-signal
/// tails add up. Shard indices are per (tenant, signal) as well, so the worst
/// case is one record per shard per signal per flush cycle. Six, one per
/// `ravel_types::Signal` variant, pinned against the enum by
/// `signal_streams_matches_the_signal_enum` below so a new variant fails a
/// test rather than silently shrinking the derivation. (Alerts and audit do
/// not fan out over `shard_count` at all: their writers pin fixed shard
/// indices, one shard for alerts and two for audit
/// (`ravel_types::Signal::fixed_read_shards`), so counting them at the full
/// shard count is an over-estimate for any deployment with two or more
/// shards, never an under-estimate.)
pub const SIGNAL_STREAMS: u64 = 6;

/// Hours of a tenant's ingest timeline that can be unsealed at once.
///
/// A fold may seal ingest hour `H` only `max_flush_lifetime +
/// clock_skew_allowance + fold_safety_margin` after `H` ends (ADR-0020),
/// which at the defaults is 1h + 5m + 15m = 1h20m. The oldest unsealed hour
/// can therefore have STARTED 2h20m ago, so an unsealed tail spans up to
/// 2.34 hours of ingest; 3 is that rounded up. Every record in it is read by
/// every query over the tail, because no snapshot part covers it yet.
///
/// Like the flush-cadence term in [`derive_cache_capacity_per_tenant`], this
/// is a lower bound on the tail rather than its worst case: it assumes the
/// default seal parameters ([`DEFAULT_MAX_FLUSH_LIFETIME_NS`] 1h,
/// [`DEFAULT_CLOCK_SKEW_ALLOWANCE_NS`] 5m,
/// [`DEFAULT_FOLD_SAFETY_MARGIN_NS`] 15m), which the server's catalog takes
/// from `CatalogConfig::default()`; `--gc-max-flush-lifetime` feeds the
/// compactor, not this catalog. A catalog built with a longer
/// `max_flush_lifetime` has a longer tail, which this term under-counts.
/// Under-counting only ever shrinks the derived capacity, never grows it, so
/// it cannot over-allocate; what it costs is hit rate on the tail that no
/// longer fits, the same trade the byte bound makes above. At the shipped flush cadence
/// [`MAX_CACHE_CAPACITY_PER_TENANT`] decides the result whatever this term
/// says.
pub const HOT_REGION_HOURS: u64 = 3;

/// Bytes one cached record entry is budgeted at, the figure the operator-facing
/// footprints in this module and in docs/guides/operations.md are computed
/// from, and the per-entry rate each cache's byte budget is `capacity` times.
/// See [`DEFAULT_CACHE_CAPACITY_PER_TENANT`] for the breakdown.
///
/// It is a planning rate, not a per-entry cap: a cache charges each entry what
/// that entry actually holds and evicts against the summed charge, so an
/// ordinary 896-byte commit entry leaves headroom under it and a record
/// carrying declared column statistics costs more than one of these and takes
/// more than one entry's worth of the budget.
pub const RECORD_CACHE_ENTRY_BYTES: u64 = 900;

/// Number of per-tenant caches [`CatalogConfig::cache_capacity_per_tenant`]
/// sizes: the commit-record cache
/// ([`CatalogConfig::commit_cache_max_bytes_per_tenant`]) and the L1
/// compaction-record cache
/// ([`CatalogConfig::compaction_cache_max_bytes_per_tenant`]). Each gets an
/// equal share, so a per-tenant worst case is this many times capacity times
/// [`RECORD_CACHE_ENTRY_BYTES`].
pub const RECORD_CACHES_PER_TENANT: u64 = 2;

/// Derive the per-tenant record-cache capacity (in entries) from the tenant's
/// shard count and the deployment's configured `max_flush_delay` (issue
/// #1735). See [`DEFAULT_CACHE_CAPACITY_PER_TENANT`] for the rationale and
/// the memory figures. The result is
///
/// ```text
/// shards * SIGNAL_STREAMS * ceil(3600 / max_flush_delay_secs) * HOT_REGION_HOURS
/// ```
///
/// clamped into `DEFAULT_CACHE_CAPACITY_PER_TENANT ..=
/// MAX_CACHE_CAPACITY_PER_TENANT`: one commit record per shard per signal per
/// flush cycle, over as many hours as can be unsealed at once, never below
/// what the old fixed constant guaranteed and never above the capped
/// per-tenant memory footprint. The signal term is load-bearing rather than
/// cosmetic: the caches are partitioned by tenant, not by (tenant, signal),
/// so a tenant ingesting metrics, logs and spans keeps three tails resident
/// at once and a single-signal derivation under-sizes it by that multiple
/// (`a_multi_signal_tenant_resolves_its_unsealed_tail_without_record_gets`
/// in tests/hot_record_cache.rs is red without it).
///
/// At the shipped 2-second cadence the cap is what decides the result,
/// whatever `--shards` is: one shard alone derives `1 * 6 * 1800 * 3` =
/// 32,400, already above the 25,000-entry cap. The shard and cadence terms
/// only move the value at coarser cadences, from about 2.6 seconds at one
/// shard and about 10.4 seconds at four. Do not expect `--shards` to change
/// the number a default-cadence deployment runs with.
///
/// `max_flush_delay` of zero (or a duration so short it would otherwise
/// overflow) saturates to the cap rather than dividing by zero or panicking;
/// a deployment configuring a zero flush delay is already rejected elsewhere
/// (`ravel-server`'s `Cli::validate`), so this is defense in depth, not a
/// path exercised in practice.
///
/// This is [`derive_cache_capacity_per_tenant_within`] at the default
/// [`MAX_RECORD_CACHE_BYTES_PER_TENANT`] budget.
pub fn derive_cache_capacity_per_tenant(shards: u32, max_flush_delay: Duration) -> usize {
    derive_cache_capacity_per_tenant_within(
        shards,
        max_flush_delay,
        MAX_RECORD_CACHE_BYTES_PER_TENANT,
    )
}

/// [`derive_cache_capacity_per_tenant`] under a per-tenant byte budget other
/// than [`MAX_RECORD_CACHE_BYTES_PER_TENANT`] (ADR-3513). The derived value is
/// clamped into `DEFAULT_CACHE_CAPACITY_PER_TENANT ..= budget_bytes /
/// (RECORD_CACHE_ENTRY_BYTES * RECORD_CACHES_PER_TENANT)`, so each of the two
/// caches gets a byte budget of `capacity * RECORD_CACHE_ENTRY_BYTES`, at most
/// half of `budget_bytes`. At the default budget the ceiling is
/// [`MAX_CACHE_CAPACITY_PER_TENANT`] and every value is unchanged.
///
/// The floor wins over the budget: a budget too small to hold the floor in
/// both caches (below 18 MB) returns [`DEFAULT_CACHE_CAPACITY_PER_TENANT`]
/// rather than panicking. `ravel-server` refuses a budget below
/// [`MAX_RECORD_CACHE_BYTES_PER_TENANT`] before it gets here.
pub fn derive_cache_capacity_per_tenant_within(
    shards: u32,
    max_flush_delay: Duration,
    budget_bytes: u64,
) -> usize {
    let floor = DEFAULT_CACHE_CAPACITY_PER_TENANT as u64;
    let ceiling = (budget_bytes / (RECORD_CACHE_ENTRY_BYTES * RECORD_CACHES_PER_TENANT)).max(floor);
    let flush_secs = max_flush_delay.as_secs_f64();
    let flushes_per_hour: u64 = if flush_secs > 0.0 {
        (3_600.0 / flush_secs).ceil() as u64
    } else {
        u64::MAX
    };
    let derived = u64::from(shards)
        .saturating_mul(SIGNAL_STREAMS)
        .saturating_mul(flushes_per_hour)
        .saturating_mul(HOT_REGION_HOURS)
        .clamp(floor, ceiling);
    usize::try_from(derived).unwrap_or(usize::MAX)
}

/// Floor of the process-wide record-cache budget's per-tenant guarantee, per
/// cache, in charged bytes (ADR-3513, process-wide budget amendment):
/// [`DEFAULT_CACHE_CAPACITY_PER_TENANT`] entries at the
/// [`RECORD_CACHE_ENTRY_BYTES`] planning rate, 9,000,000 bytes. Process-budget
/// eviction never takes one tenant's commit or compaction cache below this
/// charge, so one tenant's two caches together keep 18,000,000 bytes.
pub const RECORD_CACHE_FLOOR_BYTES_PER_CACHE: u64 =
    DEFAULT_CACHE_CAPACITY_PER_TENANT as u64 * RECORD_CACHE_ENTRY_BYTES;

/// Smallest derived process-wide record-cache budget: two tenants' worth of
/// [`MAX_RECORD_CACHE_BYTES_PER_TENANT`], 90,000,000 bytes (ADR-3513,
/// process-wide budget amendment).
pub const MIN_RECORD_CACHE_PROCESS_BYTES: u64 = 2 * MAX_RECORD_CACHE_BYTES_PER_TENANT;

/// Share of the process memory budget the derived process-wide record-cache
/// budget takes, in percent (ADR-3513, process-wide budget amendment).
pub const RECORD_CACHE_PROCESS_MEMORY_PERCENT: u64 = 2;

/// Most of the process memory budget the derived record-cache budget's
/// [`MIN_RECORD_CACHE_PROCESS_BYTES`] minimum may take, in percent: on a
/// memory budget below 900,000,000 bytes the minimum would take more than
/// this, so the derived budget is this share instead (ADR-3513, process-wide
/// budget amendment).
pub const RECORD_CACHE_PROCESS_MAX_MEMORY_PERCENT: u64 = 10;

/// The default process-wide record-cache budget for a process whose memory
/// budget is `memory_budget_bytes`: [`RECORD_CACHE_PROCESS_MEMORY_PERCENT`] of
/// it, truncated, and never below [`MIN_RECORD_CACHE_PROCESS_BYTES`] unless
/// that minimum is more than [`RECORD_CACHE_PROCESS_MAX_MEMORY_PERCENT`] of
/// the memory budget, where that share is the minimum instead. So 2% from a
/// 4,500,000,000-byte memory budget up, 90,000,000 bytes from 900,000,000 to
/// there, and 10% below. A process whose memory budget is unknown runs
/// without a process-wide budget (`CatalogConfig::record_cache_budget` is
/// `None`), so this has no input there.
pub fn derive_record_cache_process_max_bytes(memory_budget_bytes: u64) -> u64 {
    let percent = |p: u64| {
        u64::try_from(u128::from(memory_budget_bytes) * u128::from(p) / 100).unwrap_or(u64::MAX)
    };
    let minimum =
        MIN_RECORD_CACHE_PROCESS_BYTES.min(percent(RECORD_CACHE_PROCESS_MAX_MEMORY_PERCENT));
    percent(RECORD_CACHE_PROCESS_MEMORY_PERCENT).max(minimum)
}

/// One byte budget over both record caches of every tenant in the process
/// (ADR-3513, process-wide budget amendment).
///
/// With it set, each tenant's commit and compaction caches grow as its
/// resolves need, charged at what each entry holds, until the summed charge of
/// every cache of every tenant passes [`Self::process_max_bytes`]. Eviction
/// then takes the least recently used entry, across every tenant and both
/// caches, from a cache that keeps at least [`Self::floor_bytes_per_cache`]
/// after giving it up. When no cache can give one up, the floors win and the
/// total stays above the budget.
///
/// This budget is not a reservation. Each entry, with or without it, reserves
/// its charge on the catalog's memory budget
/// ([`Catalog::with_memory_budget`](crate::Catalog::with_memory_budget)) while
/// it is held, and is declined when that budget refuses (ADR-3513,
/// record-cache charge amendment).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordCacheBudget {
    /// The process-wide charge the eviction holds both caches of every
    /// tenant to, floors permitting.
    pub process_max_bytes: u64,
    /// What process-budget eviction leaves each tenant's cache, per cache.
    /// [`RECORD_CACHE_FLOOR_BYTES_PER_CACHE`] in a server.
    pub floor_bytes_per_cache: u64,
    /// Whether [`CatalogConfig::cache_capacity_per_tenant`] and its two byte
    /// shares still bound each tenant's caches under this budget (the
    /// `--catalog-record-cache-max-bytes-per-tenant` ceiling). `false`: no
    /// per-tenant bound, only the process budget.
    pub per_tenant_ceiling: bool,
}

impl RecordCacheBudget {
    /// A budget of `process_max_bytes` at the server's floor, with no
    /// per-tenant ceiling.
    pub fn new(process_max_bytes: u64) -> Self {
        RecordCacheBudget {
            process_max_bytes,
            floor_bytes_per_cache: RECORD_CACHE_FLOOR_BYTES_PER_CACHE,
            per_tenant_ceiling: false,
        }
    }

    /// How many tenants' floors (both caches) the budget holds before the
    /// floors win.
    pub fn tenant_floors_held(&self) -> u64 {
        let per_tenant = self
            .floor_bytes_per_cache
            .saturating_mul(RECORD_CACHES_PER_TENANT);
        self.process_max_bytes
            .checked_div(per_tenant)
            .unwrap_or(u64::MAX)
    }
}

/// Default `max_flush_lifetime`: 1 hour, in nanoseconds. The GC interlock
/// (ADR-0010 §11) forbids publishing a commit record after this long past
/// its ingest hour's end; the seal watermark relies on that bound (ADR-0020).
pub const DEFAULT_MAX_FLUSH_LIFETIME_NS: i64 = 60 * 60 * 1_000_000_000;
/// Default `fold_safety_margin`: 15 minutes, in nanoseconds. Extra padding
/// past `max_flush_lifetime + clock_skew_allowance` before a fold trusts an
/// ingest hour to be sealed (ADR-0020).
pub const DEFAULT_FOLD_SAFETY_MARGIN_NS: i64 = 15 * 60 * 1_000_000_000;
/// Default `head_cache_ttl`: 30 seconds, in nanoseconds (ADR-0020).
pub const DEFAULT_HEAD_CACHE_TTL_NS: i64 = 30 * 1_000_000_000;
/// Default bound on decoded snapshot parts cached per tenant. Parts are
/// content-addressed and immutable, so this cache never invalidates on
/// write, only evicts by capacity.
pub const DEFAULT_SNAPSHOT_CACHE_PARTS: usize = 32;
/// Default bound on decoded name-postings objects cached per tenant.
/// Postings objects are content-addressed and immutable, same eviction
/// rationale as [`DEFAULT_SNAPSHOT_CACHE_PARTS`].
pub const DEFAULT_POSTINGS_CACHE_ENTRIES: usize = 32;
/// Default bound on the total number of (tenant, signal) entries
/// [`crate::cache::HeadCache`] holds at once, process-wide (without this bound the
/// cache would grow one entry per (tenant,
/// signal) with no limit on the number of tenants). `Signal` has at most a
/// handful of variants, so this bound admits thousands of actively-queried
/// tenants per process before the oldest (tenant, signal) pair is evicted.
pub const DEFAULT_HEAD_CACHE_CAPACITY: usize = 10_000;
/// Default total byte budget for the byte cache (ADR-0046 decisions 1-2): the
/// RAM tier of raw, content-addressed bytes consulted at `guarded_get`-adjacent
/// call sites before a store GET, ahead of decode into a [`crate::cache::PartCache`]
/// or [`crate::cache::PostingsCache`] entry. 512 MiB, twice
/// [`DEFAULT_MAX_SNAPSHOT_PART_BYTES`](snapshot_format::DEFAULT_MAX_SNAPSHOT_PART_BYTES),
/// enough headroom for a handful of hot parts and postings objects at once.
pub const DEFAULT_BYTE_CACHE_MAX_BYTES: u64 = 512 << 20;
/// Default entry-count bound for the byte cache. Modest: entries are whole
/// parts/postings objects, not small pages, so a large count is never needed
/// to fill [`DEFAULT_BYTE_CACHE_MAX_BYTES`].
pub const DEFAULT_BYTE_CACHE_MAX_ENTRIES: usize = 512;
/// Default per-entry byte cap for the byte cache, matching the largest object
/// class it admits
/// ([`DEFAULT_MAX_SNAPSHOT_PART_BYTES`](snapshot_format::DEFAULT_MAX_SNAPSHOT_PART_BYTES) ==
/// [`DEFAULT_MAX_POSTINGS_BYTES`](snapshot_format::DEFAULT_MAX_POSTINGS_BYTES), both 256 MiB).
pub const DEFAULT_BYTE_CACHE_MAX_ENTRY_BYTES: u64 = 256 << 20;
/// Default total byte budget for the column-statistics reuse cache (issue
/// #905): the decoded `.cstat` objects the resolve path caches per covered
/// part (issue #3244) so a repeated eligible plan against an unchanged part
/// skips its stats-object GET (ADR-0850, issue #888). A `.cstat` payload
/// scales with a tenant's declared typed columns times its live segments, and
/// before this budget the map grew one such entry per served tenant for the
/// process lifetime, with nothing reclaiming an active tenant's entry and
/// nothing reporting the footprint. 64 MiB holds a handful of active tenants'
/// current stats at once; the least-recently-used entry is evicted past it and
/// the eviction is counted
/// ([`Catalog::column_stats_cache_evictions`](crate::Catalog::column_stats_cache_evictions)),
/// so an operator who sees that counter climbing knows to raise this.
pub const DEFAULT_COLUMN_STATS_CACHE_MAX_BYTES: u64 = 64 << 20;
/// Default ceiling on the pre-execution catalog-request estimate
/// (`Catalog::estimated_catalog_requests`, ADR-0044 decision 3): a resolve whose `shard_count * hour_buckets +
/// SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND` exceeds this is refused before any
/// LIST is issued. 100,000 catalog requests permits roughly an 11-year window
/// at `shard_count = 1` and roughly 8.5 months at `shard_count = 16`, while
/// refusing the epoch-width `start: 0.0` query (about 496,089 LISTs at a
/// single shard) that motivated the guard. Sized to catch runaways, not to
/// cap a tuned deployment; a wider worst case raises the field.
pub const DEFAULT_MAX_CATALOG_LIST_REQUESTS: u64 = 100_000;
/// Default `snapshot_part_max_entries`: the tail part seals once its
/// accumulated entry count reaches this bound and the next fold starts a
/// fresh tail (ADR-0063 section 1, "Sealing policy"). 250,000 entries is
/// about 27 MB raw / 8 MB compressed at the measured 100-115 B/entry, well
/// under [`snapshot_format::DEFAULT_MAX_SNAPSHOT_PART_BYTES`]'s decode cap.
/// Splits are always at hour boundaries, so a single hour larger than this
/// still produces one oversized (but decode-cap-bounded) part.
pub const DEFAULT_SNAPSHOT_PART_MAX_ENTRIES: usize = 250_000;
/// Default `fold_bucket_concurrency`: the number of per-(shard, hour) bucket
/// discovery LISTs a single fold keeps in flight at once, and the number of
/// one bucket's L0 commit-record GETs it keeps in flight (ADR-0063 section 3,
/// mirroring the resolve path's in-flight bound), and the most metrics objects
/// it reads at once for name postings. 8 matches the resolve path's fan-out
/// order without saturating a small backend.
pub const DEFAULT_FOLD_BUCKET_CONCURRENCY: usize = 8;
/// Default `key_index_build_max_pairs`: 8,000,000 (entry, key8) pairs (see
/// [`CatalogConfig::key_index_build_max_pairs`] for the bound a pass holds
/// under it; ADR-3692 decision 5).
pub const DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS: u64 = 8_000_000;
/// The fold's 2 GB peak RSS band (ADR-3939, A1), which the repair's default
/// section hold cap leaves room for under the pair budget.
const KEY_INDEX_REPAIR_RSS_BAND_BYTES: u64 = 2_000_000_000;
/// The upper-bound estimate of one held one-block pair's bytes
/// (docs/catalog-and-mvcc.md, "Pair budget"; see
/// [`CatalogConfig::key_index_build_max_pairs`]).
const KEY_INDEX_HELD_PAIR_BYTES: u64 = 88;

/// The default repair section hold cap for the pair budget `max_pairs`: the
/// 2 GB RSS band less 88 B for each pair a pass may hold,
/// `max(0, 2,000,000,000 - 88 x max_pairs)` bytes, so the held sections and
/// the pairs at the 88 B estimate stay within the band together.
/// 1,296,000,000 at the default 8,000,000 pairs, 592,000,000 at 16,000,000,
/// and 0 from 22,727,273 pairs up.
pub fn derived_key_index_repair_hold_bytes(max_pairs: u64) -> u64 {
    KEY_INDEX_REPAIR_RSS_BAND_BYTES
        .saturating_sub(max_pairs.saturating_mul(KEY_INDEX_HELD_PAIR_BYTES))
}
/// Default `metrics_label_index_max_ratio_ppm`: 10,000 parts per million, a
/// ratio of 0.01: ADR-3694 decision 2's `KEY_INDEX_LEAF_BYTES_CAP` of 1% of
/// a part's data bytes. The ADR-3694 Stage 1 acceptance amendment (row 7)
/// measured leaf bytes at 0.77% of the re-encoded parts' data bytes.
pub const DEFAULT_METRICS_LABEL_INDEX_MAX_RATIO_PPM: u32 = 10_000;
/// Default `metrics_series_index_max_ratio_ppm`: 10,000 parts per million, a
/// ratio of 0.01, ADR-4146 decision 2's predicted cap on the three series
/// fields of a part together (owner decision 2).
pub const DEFAULT_METRICS_SERIES_INDEX_MAX_RATIO_PPM: u32 = 10_000;
/// Default `fold_reconcile_window_hours`: how far back of the previous fold's
/// watermark the post-fold reconcile pass re-lists commit buckets to catch a
/// compaction record or retention tombstone that landed in an hour already
/// sealed and folded (ADR-0063 section 4). 26 covers `protection_horizon`
/// (24 h, the age gate before the sweeper may delete a superseded compaction
/// input) plus slack, so any late record whose supersession could invalidate
/// a folded snapshot entry is observed by a reconcile pass before its inputs
/// can be physically deleted. A late record older than this bound is not
/// picked up: a stated, bounded staleness tradeoff, not a bug.
pub const DEFAULT_FOLD_RECONCILE_WINDOW_HOURS: u32 = 26;
/// Default `protection_horizon_ns`, mirrored from ravel-maintain's
/// `DEFAULT_PROTECTION_HORIZON_NS` (`max_query_duration` 1h + `grace` 24h +
/// `clock_skew_allowance` 5m = 25h05m). ravel-catalog cannot depend on
/// ravel-maintain (the dependency runs the other way, and ravel-maintain
/// already mirrors [`DEFAULT_MAX_INGEST_LAG_NS`] from this crate for the same
/// reason), so the value is duplicated here and this comment is the sync
/// contract. The fold uses it only to size the bounded retention-frontier
/// reconcile band (ADR-0020, docs/catalog-and-mvcc.md); a drift from a
/// deployment's true horizon only widens or narrows that bounded band and is
/// never a correctness property, because the sweep's HEAD-reachability gate
/// (crates/ravel-maintain/src/retention.rs) is the actual delete blocker.
pub const DEFAULT_PROTECTION_HORIZON_NS: i64 = 25 * 3_600 * 1_000_000_000 + 5 * 60 * 1_000_000_000;
/// Default `frontier_reconcile_max_hours`: the per-fold cap on how many
/// retention-frontier hours the reconcile pass re-lists (ADR-0020, the
/// retirement-frontier half of the delete-blocker mechanism). Deliberately far
/// above `DEFAULT_PROTECTION_HORIZON_NS` expressed in hours (~25), so in steady
/// state (the frontier advances one hour per hour, folds run far more often
/// than once per hour) the fold never defers a frontier hour and every
/// retention tombstone is observed well within the protection horizon of being
/// written. The cap bounds only the recovery case (a shortened retention
/// window or a long-stopped folder produces a backlog of frontier hours): the
/// oldest `frontier_reconcile_max_hours` are reconciled this fold and the
/// remainder is carried to the next fold, never silently skipped
/// ([`crate::FoldReport::frontier_hours_deferred`]). 168 = seven days of
/// hourly buckets.
pub const DEFAULT_FRONTIER_RECONCILE_MAX_HOURS: u32 = 168;
/// Default crossover at which `Catalog::resolve` switches from the non-prefix
/// bounded LIST path to the per-shard recursive prefix scan (ADR-0056).
/// Expressed in per-bucket request units, i.e. the number of `(shard, hour)`
/// buckets the listing suffix spans. Both paths now list one bounded LIST per
/// shard, resuming strictly after the watermark via `start_after`, so both
/// cost `O(objects above the watermark / page_size)` and neither pages
/// through a shard's below-watermark history. The remaining difference is only
/// how each drains a shard: the non-prefix path stops each shard at the first
/// hour past the window; the prefix scan has every page reserve a slot in one
/// resolve-wide request cap before it is issued, which is what a very wide
/// window wants. Both list their shards concurrently (ADR-2509), and under the
/// reservation the prefix scan's bound stays exact: a window over the cap is
/// refused on every run, though which shard reaches it can vary. 720 is thirty
/// days of hourly buckets at
/// `shard_count = 1`. Purely a performance heuristic -- both paths return
/// identical snapshots and both respect [`DEFAULT_MAX_CATALOG_LIST_REQUESTS`],
/// so any value is correct.
pub const DEFAULT_PREFIX_LIST_CROSSOVER_REQUESTS: u64 = 720;
/// Default `resolve_prefix_concurrency`: the number of resolve-path
/// object-store requests one key prefix may have in flight at once (ADR-1733
/// decision 1), via a semaphore created for that prefix on demand. A
/// request's prefix is its key up to and including the last separator, so a
/// commit record is bounded by its shard-hour commit prefix
/// `t/<tenant_hash>/<signal>/c/<shard>/<ingest_hour>/`, a snapshot's parts by
/// the `snap/` directory they share, and a LIST by the prefix it lists.
/// 128, derived from a measured S3 GET round trip of about 30ms: 128
/// requests in flight sustain roughly 128 / 0.030s ~= 4,300 GET/s, under S3's
/// published guidance of about 5,500 GET/s per prefix, which is stated per
/// prefix and is what this bound is stated against. Measured end to end on a
/// 10,000-record unsealed tail (one cold resolve each, 10,001 GETs and 13
/// LISTs at every concurrency level -- request count does not move, only the
/// number of concurrency-bound rounds does): 23.157s at 16 (the prior fixed
/// constant), 4.374s at 64, 2.341s at 128.
///
/// It has no CLI flag: the guidance does not vary by deployment, and a flag
/// is added only if a measurement shows a backend that needs one.
pub const DEFAULT_RESOLVE_PREFIX_CONCURRENCY: usize = 128;

/// Upper bound on `resolve_get_concurrency`, the process ceiling, enforced by
/// both [`crate::Catalog::new`] (typed
/// [`CatalogError::InvalidConfig`](crate::CatalogError::InvalidConfig)) and
/// `ravel-server`'s `Cli::validate`. At the ~30ms per-round GET latency
/// [`DEFAULT_RESOLVE_PREFIX_CONCURRENCY`]'s doc comment measures against,
/// 4,096 in flight sustains roughly 4,096 / 0.030s ~= 136,000 GET/s, about
/// twenty-five times S3's published per-prefix guidance of ~5,500 GET/s.
/// Nothing above this is a sane operator value; anything above it is a typo.
/// The bound sits here for that arithmetic, not for tokio's sake: tokio's own
/// ceiling (`Semaphore::MAX_PERMITS`, `usize::MAX >> 3`) is far above it, and
/// only a value past that would panic in `Semaphore::new`; with a bound, both
/// the typo and that extreme fail with a typed error at startup.
pub const MAX_RESOLVE_GET_CONCURRENCY: usize = 4_096;

/// Catalog configuration.
///
/// `shard_count` is immutable per generation; the generation history is
/// append-only; the shard-index domain of hour `h` is `0..scan_count(h)`
/// (ADR-0052, online resharding, superseding ADR-0010 §9's "immutable per
/// (tenant, signal)"). Existing data is never moved or re-keyed by a reshard;
/// a reshard appends a new `(generation, shard_count, activation_hour)` entry
/// to the durable provisioning record under `CasVersion`, and readers derive
/// the per-hour shard fan-out from that history via
/// [`crate::scan_count`] rather than from this single value.
///
/// This field is the process's configured baseline, equal to generation 0's
/// count. It is not merely a static config that resolvers trust blindly:
/// ADR-0050 section 5 makes it a durable, startup-checked property. A
/// (tenant, signal)'s first write pins it in a provisioning record at
/// `t/<tenant_hash>/<sig>/prov` ([`crate::validate_or_adopt`]); every later
/// ingest, catalog, and maintain touch validates this configured value
/// against that record's scalar `shard_count` and refuses (static tenant) or
/// fails the request (dynamic tenant) on disagreement. The read-side scan set
/// for any hour, however, comes from the generation history, not this field,
/// so a resharded tenant is resolved over the correct per-hour shard range
/// even though this configured baseline never changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogConfig {
    /// Number of shards for the (tenant, signal) this catalog serves. See
    /// the struct docs: immutable per (tenant, signal), never hot-reloaded,
    /// and validated at startup/first-touch against the durable provisioning
    /// record (ADR-0050 section 5).
    pub shard_count: u32,
    /// How far behind `range.start_ns` the commit listing window extends,
    /// in nanoseconds. Default 2h ([`DEFAULT_MAX_INGEST_LAG_NS`]).
    pub max_ingest_lag_ns: i64,
    /// Padding added past `now_ns` for the listing window's upper bound, to
    /// absorb writer clock skew, in nanoseconds. Default 5m
    /// ([`DEFAULT_CLOCK_SKEW_ALLOWANCE_NS`]).
    pub clock_skew_allowance_ns: i64,
    /// Entry-count bound on decoded commit records cached per tenant, evicted
    /// least-recently-used. `0` disables the cache entirely. Neither record
    /// cache rests on this count alone: entries of both have no bounded size,
    /// so each cache also carries a byte budget of this many times
    /// [`RECORD_CACHE_ENTRY_BYTES`]
    /// ([`commit_cache_max_bytes_per_tenant`](Self::commit_cache_max_bytes_per_tenant),
    /// [`compaction_cache_max_bytes_per_tenant`](Self::compaction_cache_max_bytes_per_tenant)),
    /// and evicts on whichever binds first. Default
    /// [`DEFAULT_CACHE_CAPACITY_PER_TENANT`], which carries the per-entry size
    /// and the hot-region sizing rationale.
    pub cache_capacity_per_tenant: usize,
    /// One byte budget over both record caches of every tenant (ADR-3513,
    /// process-wide budget amendment). `None`: each tenant's caches are held
    /// to [`cache_capacity_per_tenant`](Self::cache_capacity_per_tenant) and
    /// its two byte shares and nothing bounds the process total. `Some`: see
    /// [`RecordCacheBudget`]; the per-tenant bound then applies only when
    /// [`RecordCacheBudget::per_tenant_ceiling`] is set. Default `None`.
    pub record_cache_budget: Option<RecordCacheBudget>,
    /// Longest a writer may take to publish a commit record after its
    /// ingest hour ends, in nanoseconds. Part of the seal-watermark margin (ADR-0020). Default
    /// [`DEFAULT_MAX_FLUSH_LIFETIME_NS`].
    pub max_flush_lifetime_ns: i64,
    /// Extra margin added past `max_flush_lifetime_ns +
    /// clock_skew_allowance_ns` before a fold trusts an ingest hour to be
    /// sealed, in nanoseconds. Default [`DEFAULT_FOLD_SAFETY_MARGIN_NS`].
    pub fold_safety_margin_ns: i64,
    /// How long a decoded HEAD may be served from cache before `resolve`
    /// re-reads it, in nanoseconds. For the resolve itself a stale cache only
    /// widens the listed suffix by up to this much. It is also a correctness
    /// input for physical deletes (ADR-1133): a query can be handed a HEAD
    /// that still names an object for up to this long after the HEAD stops
    /// naming it, and ADR-1133's sweeper delete gate is specified against
    /// `sys/gc`'s recorded `head_cache_ttl_ns`, not this field. A query
    /// process must not run with a value above that recorded one, and
    /// `ravel-server` query-mode startup refuses to start if it does. Default
    /// [`DEFAULT_HEAD_CACHE_TTL_NS`].
    pub head_cache_ttl_ns: i64,
    /// Bound on decoded snapshot parts cached per tenant. Default
    /// [`DEFAULT_SNAPSHOT_CACHE_PARTS`].
    pub snapshot_cache_parts: usize,
    /// Resource cap applied to a snapshot part's declared decompressed size
    /// at resolve time. Default
    /// [`snapshot_format::DEFAULT_MAX_SNAPSHOT_PART_BYTES`].
    pub max_snapshot_part_bytes: u64,
    /// Resource cap applied to a name-postings object's declared
    /// decompressed body size at decode time. Default [`snapshot_format::DEFAULT_MAX_POSTINGS_BYTES`].
    pub max_postings_bytes: u64,
    /// Bound on decoded name-postings objects cached per tenant.
    /// Default [`DEFAULT_POSTINGS_CACHE_ENTRIES`].
    pub postings_cache_entries: usize,
    /// Bound on the reservation bytes the decoded snapshot-part cache and the
    /// decoded name-postings cache hold together, across every tenant
    /// (issue #3244). After an insert, entries of either cache are evicted
    /// least-recently-used across every tenant until the two together hold at
    /// most this many bytes; a decoded value whose own reservation is larger
    /// is not cached. `None`, the default, sets no byte bound: only the
    /// per-tenant entry caps above apply. [`crate::Catalog::new`] reads it;
    /// [`crate::Catalog::with_decoded_cache_max_bytes`] sets it afterwards.
    pub decoded_cache_max_bytes: Option<u64>,
    /// Bound on the total number of (tenant, signal) entries
    /// [`crate::cache::HeadCache`] holds at once, process-wide. Default
    /// [`DEFAULT_HEAD_CACHE_CAPACITY`].
    pub head_cache_capacity: usize,
    /// Total byte budget for the byte cache (ADR-0046), the RAM tier of raw
    /// content-addressed bytes consulted ahead of a store GET for snapshot
    /// parts and postings objects. Default [`DEFAULT_BYTE_CACHE_MAX_BYTES`].
    ///
    /// `0` is the disabled sentinel: [`crate::Catalog::new`] then builds no
    /// byte cache at all, so a resolve reads every content-addressed object
    /// straight through [`crate::Catalog`]'s store funnel with no RAM tier in
    /// front of it and no cache hit/miss accounting for it. This is how the
    /// server's `--disable-cache` reaches the catalog byte cache, not just the
    /// fetcher cache; it is the byte-cache analogue of building
    /// the query fetchers with no `Cache` attached.
    pub byte_cache_max_bytes: u64,
    /// Entry-count bound for the byte cache. Default
    /// [`DEFAULT_BYTE_CACHE_MAX_ENTRIES`].
    pub byte_cache_max_entries: usize,
    /// Per-entry byte cap for the byte cache; an object larger than this is
    /// never admitted. Default [`DEFAULT_BYTE_CACHE_MAX_ENTRY_BYTES`].
    pub byte_cache_max_entry_bytes: u64,
    /// Total byte budget for the column-statistics reuse cache (issue #905),
    /// the decoded `.cstat` objects cached on the
    /// [`crate::Catalog::load_column_stats`] path, one entry per covered part's
    /// object (issue #3244). Each entry holds its part's summaries and only the
    /// dictionaries statements have asked for. The budget is over the bytes
    /// actually held (each entry's encoded segment bytes, as held; their sum is
    /// [`crate::Catalog::column_stats_cache_held_bytes`]), not an entry count:
    /// a `.cstat` payload's size varies by orders of magnitude across parts and
    /// tenants, so an entry-count bound would not bound memory. When admitting
    /// a freshly decoded entry would exceed this, the least-recently-used
    /// entries are evicted first, each counted by
    /// [`crate::Catalog::column_stats_cache_evictions`], so an undersized budget
    /// is observable rather than silent; one part's entry larger than the whole
    /// budget is not cached at all and counted by
    /// [`crate::Catalog::column_stats_cache_refusals`]. Eviction only ever
    /// forces a cache miss and a re-fetch of that part, never a partial or
    /// stale statistic reaching the exact MIN/MAX path.
    ///
    /// `0` is the disabled sentinel, matching
    /// [`byte_cache_max_bytes`](Self::byte_cache_max_bytes): [`crate::Catalog::new`]
    /// then builds no column-stats cache at all, so every eligible load
    /// re-fetches the stats object with no reuse and no eviction accounting.
    /// Default [`DEFAULT_COLUMN_STATS_CACHE_MAX_BYTES`].
    pub column_stats_cache_max_bytes: u64,
    /// Ceiling on catalog LISTs per resolve (ADR-0044 decision 3, as amended
    /// by ADR-0056). A window whose pre-execution estimate
    /// ([`Catalog::estimated_catalog_requests`](crate::Catalog::estimated_catalog_requests))
    /// exceeds this is not refused before listing: it is routed to the prefix
    /// scan, where every page reserves a slot against this ceiling before it is
    /// issued and a refused reservation fails the resolve with
    /// [`CatalogError::WindowTooWide`](crate::CatalogError::WindowTooWide). So
    /// the prefix scan of one resolve never issues more than this many LISTs,
    /// however many shards it lists concurrently. Fail-closed: over the ceiling
    /// the query is refused, never silently narrowed. Default
    /// [`DEFAULT_MAX_CATALOG_LIST_REQUESTS`].
    pub max_catalog_list_requests: u64,
    /// Crossover, in `(shard, hour)` bucket units, at which `Catalog::resolve`
    /// switches from the non-prefix bounded LIST path to the per-shard
    /// recursive prefix scan (ADR-0056). When the listing suffix spans at least
    /// this many buckets (`shard_count * listing_hours`), the prefix scan is
    /// used. Both paths issue one bounded `list_after` per shard, resuming
    /// strictly after the watermark, so neither pages through a shard's
    /// below-watermark history; narrower windows keep the non-prefix path,
    /// which stops each shard at the first hour past the window, while the
    /// prefix scan has every page reserve a slot in a resolve-wide request cap
    /// before it is issued. Both list their shards concurrently, and the
    /// reservation keeps the prefix scan's bound exact: a window over the cap is
    /// refused on every run, though which shard reaches it can vary. A
    /// performance heuristic only: both paths
    /// return identical snapshots and both respect
    /// [`max_catalog_list_requests`](Self::max_catalog_list_requests). Default
    /// [`DEFAULT_PREFIX_LIST_CROSSOVER_REQUESTS`].
    pub prefix_list_crossover_requests: u64,
    /// Entry-count ceiling at which the fold seals the current tail part and
    /// starts a fresh one (ADR-0063 section 1). Once a tail's accumulated
    /// entries reach this, the next hour boundary seals it into an immutable
    /// sealed part carried by reference on later folds, and a new tail
    /// accumulates past it. Default [`DEFAULT_SNAPSHOT_PART_MAX_ENTRIES`].
    pub snapshot_part_max_entries: usize,
    /// Number of per-(shard, hour) bucket discovery LISTs the fold keeps in
    /// flight at once, and of one bucket's L0 commit-record GETs (ADR-0063
    /// section 3); the records merge in listing order. Bounds the fold's
    /// concurrent discovery and record I/O, mirroring the resolve path's
    /// in-flight semaphore. Also the most metrics objects the fold reads at
    /// once for its name postings.
    /// Default [`DEFAULT_FOLD_BUCKET_CONCURRENCY`].
    pub fold_bucket_concurrency: usize,
    /// Whether the fold builds per-part key-index leaves (`.kidx`, ADR-2707
    /// decision 4). Off by default, kept off by ADR-3692's Stage 1
    /// measurement (an advancing fold's cost grows with the tail): when on, every part
    /// the fold re-encodes has each entry's KEY_IDX section read by ranged
    /// GET, and the tail part is re-encoded on every fold that advances the
    /// watermark. When on, the fold also seals a part at every UTC day
    /// boundary (ADR-3939 decision 1), so the tail holds only the latest UTC
    /// day with entries and a sealed day part keeps its leaves. When off the
    /// fold reads no section, writes no leaf, and a
    /// part it re-encodes carries no `key_index` refs; a part carried forward
    /// by reference keeps the refs it has. Since the switch also sets the
    /// partition, every process folding a tenant must agree on it
    /// (docs/catalog-and-mvcc.md, "Rollout of the day seal"). Default `false`.
    pub build_key_index_leaves: bool,
    /// Most (entry, key8) pairs the leaf build holds at once for one part,
    /// read from KEY_IDX sections and carried from previous parts' leaves
    /// together (ADR-3692 decision 5, the #3704 amendments). Every field the
    /// build indexes gets a share, `max(1, max_pairs / F)` with `F` the
    /// number of those fields, whether or not it is still building. The
    /// share is fixed once the first pass has read every section; during
    /// that first pass a section that names a field the tenant did not
    /// declare adds a field and lowers the share, and a field that already
    /// held pairs under the larger share keeps what it held, so on that
    /// first pass a field can hold above its final share and the part's
    /// total can pass `F x (max(share, R) + 1)` by about the number of
    /// fields declared before it. Each pass holds for each field, from where its
    /// last pass ended, the longest run of whole key8s whose pairs fit the
    /// share, or that one key8 whole when its own pairs exceed it, and closes
    /// every leaf slice it opened before the next pass starts; each later
    /// pass reads the sections again and decodes the carried leaves its range
    /// overlaps. A field's pass count is the greedy partition of its
    /// ascending key8 runs into groups of at most its share, `ceil(P /
    /// share)` only when no key8 is shared between entries, and the build
    /// takes as many passes as its slowest field; a field rebuilt after a
    /// later pass found a new uncovered entry passes again.
    ///
    /// Bound: on every pass, for each field, the heap pairs at their peak
    /// plus the pairs of a slice left open across the pass end are at most
    /// `max(share, R) + 1`, `R` the field's largest key8 run, and the open
    /// slice is always 0. `fold::tests::
    /// every_pass_holds_at_most_its_share_open_slice_included` pins it. The
    /// leaves depend on the budget: they equal a build from scratch at the
    /// same budget, and a one-pass build only when every field fits its
    /// share.
    ///
    /// Per held pair, an upper-bound estimate of 88 B for a one-block pair:
    /// the 40-byte `KeyIndexLeafEntry` (pinned by
    /// `a_held_pair_is_forty_bytes_in_the_heap_buffer`), counted twice
    /// because the heap buffer grows to at most twice the most pairs it held
    /// (pinned per pass), plus a `Vec<u32>` whose capacity is exactly its
    /// blocks (pinned per pass), 4 B a block requested. The 8 B the binaries'
    /// allocator, jemalloc, charges a one- or two-block `Vec` is its smallest
    /// size class and is not pinned here. The pass sorts its pairs in the
    /// heap buffer, copying none (pinned by
    /// `a_pass_sorts_its_pairs_in_the_heap_buffer`).
    ///
    /// A metrics fold also holds, from its postings build, the LABEL_DICT
    /// pairs of objects it fetched whole, against a second allowance of the
    /// same `max_pairs`, on top of the pass's pairs: only for the entries of
    /// parts the CAS attempt builds a leaf for, never for a part reused by
    /// reference or already built by an earlier attempt, and each part's
    /// pairs are released once its leaf is built. An object whose pairs would
    /// take the held total past `max_pairs` is not held and its leaf build
    /// reads it by range (pinned by
    /// `held_label_dict_pairs_stay_within_key_index_build_max_pairs` and
    /// `a_reconciled_metrics_fold_holds_no_pairs_for_reused_parts`).
    ///
    /// Outside both: the leaf bytes as stored of every previous part with
    /// leaves that overlaps the part, held per pass, not for the whole
    /// build: per source and field the lowest slice from the load before the
    /// first pass and each later slice from the pass that fetches it, until
    /// a pass starts past it. That is at most two slices per field per source
    /// when the previous slices were cut under the same budget from the same
    /// pairs and each previous pass wrote one slice, and up to a source's
    /// whole previous leaf set when its entries in the part are few
    /// (docs/catalog-and-mvcc.md, "Incremental tail build"); one decoded
    /// frame of one previous leaf at a time; the KEY_IDX or LABEL_DICT
    /// sections in flight, up to `fold_bucket_concurrency`; the pass's
    /// encoded leaves until their PUTs; and per-entry bookkeeping. Default
    /// [`DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS`]; 0 is read as 1.
    pub key_index_build_max_pairs: u64,
    /// The most bytes of KEY_IDX sections the `--rebuild-key-index` repair
    /// (`Catalog::rebuild_key_index`) keeps for one part across that part's
    /// build passes, so a held entry's section is read once rather than in
    /// every pass (issue #4376). Entries are held in part order until the
    /// next one would take the held bytes past this, and each held section
    /// is also reserved against the catalog's memory budget, a refusal ending
    /// the holding the same way; an entry not held is read by range in every
    /// pass. `Some(0)` holds nothing. `None`, the default, is
    /// [`Self::key_index_repair_hold_cap`]'s derivation from
    /// [`Self::key_index_build_max_pairs`]. The fold's own build holds no
    /// section and ignores this.
    pub key_index_repair_hold_bytes: Option<u64>,
    /// ADR-3694 decision 2's switch: whether the fold also builds the metrics
    /// `label_value` key-index leaf, keyed by key8 of every LABEL_DICT string
    /// (label names and values) of each metrics object, read by range (a
    /// footer GET or two, then one GET of that section), from the object
    /// bytes the fold holds from its postings build (see
    /// [`Self::key_index_build_max_pairs`]), or carried from the leaves of
    /// the previous parts it overlaps.
    /// Takes effect only together with [`Self::build_key_index_leaves`]; with
    /// either off the fold reads no LABEL_DICT and writes no metrics leaf.
    /// While the tenant has a pending metrics erasure request the fold
    /// writes no metrics leaf. Default `true` (the ADR-3694 Stage 1
    /// acceptance amendment), so it follows [`Self::build_key_index_leaves`].
    pub metrics_label_index: bool,
    /// The byte cap on one part's metrics `label_value` leaves, as parts per
    /// million of the summed object sizes of the part's entries: a part whose
    /// leaves would exceed it gets no `label_value` leaf. Default
    /// [`DEFAULT_METRICS_LABEL_INDEX_MAX_RATIO_PPM`] (a ratio of 0.01).
    /// Stored as an integer so the config stays `Eq`.
    pub metrics_label_index_max_ratio_ppm: u32,
    /// ADR-4146 decision 2's switch: whether the fold also builds the three
    /// metrics series-index fields (`series_label`, `series_class` and
    /// `class_objects`) of every metrics part it re-encodes, from each
    /// object's SERIES_IDS and stored label sets, read from the object bytes
    /// its postings build holds, from one ranged read of the catalog
    /// sections, or carried from the previous part's series leaves. Takes
    /// effect only where [`Self::metrics_label_index`] and
    /// [`Self::build_key_index_leaves`] are both on. While the tenant has a
    /// pending metrics erasure request the fold writes no series leaf.
    /// Default `false`: turning it on is an owner decision taken on the
    /// ADR's acceptance run.
    pub metrics_series_index: bool,
    /// The byte cap on one part's three series-index fields together, as
    /// parts per million of the summed object sizes of the part's entries: a
    /// part whose series leaves would exceed it gets none of the three.
    /// Default [`DEFAULT_METRICS_SERIES_INDEX_MAX_RATIO_PPM`] (a ratio of
    /// 0.01). Separate from [`Self::metrics_label_index_max_ratio_ppm`], so
    /// the series fields never uncover `label_value`.
    pub metrics_series_index_max_ratio_ppm: u32,
    /// How far back of the previous fold's watermark the post-fold reconcile
    /// pass re-lists commit buckets, in hours (ADR-0063 section 4). Each fold
    /// re-lists the window `[watermark_hour_old - fold_reconcile_window_hours,
    /// watermark_hour_old]` to catch a compaction record or retention
    /// tombstone that landed in an already-sealed, already-folded hour, which
    /// the incremental path (hours strictly after the old watermark) never
    /// rediscovers. A late record older than this bound is a stated, bounded
    /// staleness tradeoff, never applied. Default
    /// [`DEFAULT_FOLD_RECONCILE_WINDOW_HOURS`].
    pub fold_reconcile_window_hours: u32,
    /// Protection horizon in nanoseconds, used by the fold ONLY to size the
    /// bounded retention-frontier reconcile band (ADR-0020,
    /// docs/catalog-and-mvcc.md). The frontier reconcile catches a retention
    /// tombstone that lands in an hour `R` days behind the watermark, far
    /// outside [`fold_reconcile_window_hours`](Self::fold_reconcile_window_hours):
    /// the fold re-lists snapshot-named hours at or approaching the tenant's
    /// retirement frontier (derived from the tenant's durable retention window
    /// and this horizon) so the snapshot stops naming a bucket before the
    /// retention sweep's own horizon lets it delete that bucket's objects. Not
    /// a correctness input: a value that drifts from a deployment's true
    /// horizon only resizes the bounded band, and the sweep's HEAD-reachability
    /// gate is the actual delete blocker. Default
    /// [`DEFAULT_PROTECTION_HORIZON_NS`].
    pub protection_horizon_ns: i64,
    /// Per-fold cap on retention-frontier hours the reconcile pass re-lists
    /// (ADR-0020). Bounds the recovery case (a shortened retention window or a
    /// long-stopped folder): the oldest capped hours are reconciled this fold
    /// and the remainder is carried to the next fold and reported on
    /// [`crate::FoldReport::frontier_hours_deferred`], never silently skipped.
    /// Default [`DEFAULT_FRONTIER_RECONCILE_MAX_HOURS`].
    pub frontier_reconcile_max_hours: u32,
    /// Ceiling on the object-store requests (LISTs and record GETs) this
    /// `Catalog` keeps in flight across every tenant, shard and hour at once,
    /// via a per-instance semaphore (`Catalog::request_semaphore`) every
    /// resolve-path request takes a permit from (ADR-1733 decision 1).
    ///
    /// `ravel-server` builds exactly one `Catalog` and shares it (via `Arc`
    /// clone, so one underlying semaphore) across every request, so this is
    /// the process ceiling there, and `--catalog-resolve-concurrency` sets
    /// it; unset, `ravel-server` derives it from the process's query
    /// concurrency (ADR-1733 decision 2). A CLI invocation or a test that
    /// builds its own `Catalog` gets a per-instance ceiling instead, which is
    /// what a single-process-per-invocation caller wants.
    ///
    /// This is a ceiling on the aggregate, not a per-prefix bound: what any
    /// one key prefix may have in flight is
    /// [`Self::resolve_prefix_concurrency`], and a request holds both permits
    /// before it is issued. Must be greater than zero;
    /// [`crate::Catalog::new`] rejects `0` with
    /// [`CatalogError::InvalidConfig`](crate::CatalogError::InvalidConfig)
    /// rather than silently clamping it to 1, and rejects anything above
    /// [`MAX_RESOLVE_GET_CONCURRENCY`]. Default
    /// [`DEFAULT_RESOLVE_PREFIX_CONCURRENCY`]: one prefix's worth, the value
    /// a `Catalog` resolving a single shard-hour can use anyway.
    pub resolve_get_concurrency: usize,
    /// Number of resolve-path requests any one key prefix may have in flight
    /// at once (ADR-1733 decision 1). Every request is keyed, by its key up
    /// to and including the last separator: a commit record by its shard-hour
    /// commit prefix `t/<tenant_hash>/<signal>/c/<shard>/<ingest_hour>/`, a
    /// snapshot's parts by the `snap/` directory they share, its postings and
    /// column stats by their `idx/` directory, and a LIST by the prefix it
    /// lists. So no fan-out puts more than this many requests on one prefix,
    /// however high [`Self::resolve_get_concurrency`] is set.
    ///
    /// Prefix semaphores are created on demand and dropped once the prefix
    /// goes idle, so the map holds one entry per prefix in flight rather than
    /// one per prefix in the bucket's history. Must be greater than zero;
    /// [`crate::Catalog::new`] rejects `0` the same way it rejects a zero
    /// ceiling. Default [`DEFAULT_RESOLVE_PREFIX_CONCURRENCY`].
    pub resolve_prefix_concurrency: usize,
}

impl CatalogConfig {
    /// One record cache's equal share of the per-tenant byte budget:
    /// [`cache_capacity_per_tenant`](Self::cache_capacity_per_tenant) times
    /// [`RECORD_CACHE_ENTRY_BYTES`]. 22.5 MB at the 25,000-entry cap, 9 MB at
    /// the 10,000-entry floor `--disable-cache` holds. Two caches hold a share
    /// each ([`RECORD_CACHES_PER_TENANT`]), so the per-tenant total is twice
    /// this: [`MAX_RECORD_CACHE_BYTES_PER_TENANT`] at the cap.
    fn record_cache_share_bytes_per_tenant(&self) -> u64 {
        u64::try_from(self.cache_capacity_per_tenant)
            .unwrap_or(u64::MAX)
            .saturating_mul(RECORD_CACHE_ENTRY_BYTES)
    }

    /// Byte budget the commit-record cache is held to, per tenant: one share
    /// of the per-tenant budget
    /// ([`record_cache_share_bytes_per_tenant`](Self::record_cache_share_bytes_per_tenant)).
    ///
    /// That cache cannot be bounded by an entry count alone:
    /// `CommitRecord.declared_column_stats` is a repeated field with no cap in
    /// the format and none in validation, so one entry can cost many times
    /// [`RECORD_CACHE_ENTRY_BYTES`] (see
    /// [`DEFAULT_CACHE_CAPACITY_PER_TENANT`]). `crate::cache::RecordCache`
    /// charges each entry an estimate of its live heap and evicts
    /// least-recently-used until the sum is within this.
    ///
    /// `0` follows the `cache_capacity_per_tenant == 0` disabled sentinel:
    /// nothing is admitted at all.
    pub fn commit_cache_max_bytes_per_tenant(&self) -> u64 {
        self.record_cache_share_bytes_per_tenant()
    }

    /// The repair's section hold cap:
    /// [`key_index_repair_hold_bytes`](Self::key_index_repair_hold_bytes)
    /// when set, otherwise [`derived_key_index_repair_hold_bytes`] of
    /// [`key_index_build_max_pairs`](Self::key_index_build_max_pairs), at
    /// least 1.
    pub fn key_index_repair_hold_cap(&self) -> u64 {
        self.key_index_repair_hold_bytes.unwrap_or_else(|| {
            derived_key_index_repair_hold_bytes(self.key_index_build_max_pairs.max(1))
        })
    }

    /// Byte budget the L1 compaction-record cache is held to, per tenant: the
    /// other share of the same budget
    /// ([`record_cache_share_bytes_per_tenant`](Self::record_cache_share_bytes_per_tenant)).
    ///
    /// That cache cannot be bounded by an entry count either: a
    /// `CompactionRecord` carries one input identity per compacted L0 segment
    /// with no cap in the format, so one entry can cost hundreds of times
    /// [`RECORD_CACHE_ENTRY_BYTES`] (see
    /// [`DEFAULT_CACHE_CAPACITY_PER_TENANT`]). `crate::cache::CompactionRecordCache`
    /// charges each entry an estimate of its live heap and evicts oldest-first
    /// until the sum is within this.
    ///
    /// `0` follows the `cache_capacity_per_tenant == 0` disabled sentinel:
    /// nothing stays resident.
    pub fn compaction_cache_max_bytes_per_tenant(&self) -> u64 {
        self.record_cache_share_bytes_per_tenant()
    }
}

impl Default for CatalogConfig {
    fn default() -> Self {
        CatalogConfig {
            shard_count: 1,
            max_ingest_lag_ns: DEFAULT_MAX_INGEST_LAG_NS,
            clock_skew_allowance_ns: DEFAULT_CLOCK_SKEW_ALLOWANCE_NS,
            cache_capacity_per_tenant: DEFAULT_CACHE_CAPACITY_PER_TENANT,
            record_cache_budget: None,
            max_flush_lifetime_ns: DEFAULT_MAX_FLUSH_LIFETIME_NS,
            fold_safety_margin_ns: DEFAULT_FOLD_SAFETY_MARGIN_NS,
            head_cache_ttl_ns: DEFAULT_HEAD_CACHE_TTL_NS,
            snapshot_cache_parts: DEFAULT_SNAPSHOT_CACHE_PARTS,
            max_snapshot_part_bytes: snapshot_format::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
            max_postings_bytes: snapshot_format::DEFAULT_MAX_POSTINGS_BYTES,
            postings_cache_entries: DEFAULT_POSTINGS_CACHE_ENTRIES,
            decoded_cache_max_bytes: None,
            head_cache_capacity: DEFAULT_HEAD_CACHE_CAPACITY,
            byte_cache_max_bytes: DEFAULT_BYTE_CACHE_MAX_BYTES,
            byte_cache_max_entries: DEFAULT_BYTE_CACHE_MAX_ENTRIES,
            byte_cache_max_entry_bytes: DEFAULT_BYTE_CACHE_MAX_ENTRY_BYTES,
            column_stats_cache_max_bytes: DEFAULT_COLUMN_STATS_CACHE_MAX_BYTES,
            max_catalog_list_requests: DEFAULT_MAX_CATALOG_LIST_REQUESTS,
            prefix_list_crossover_requests: DEFAULT_PREFIX_LIST_CROSSOVER_REQUESTS,
            snapshot_part_max_entries: DEFAULT_SNAPSHOT_PART_MAX_ENTRIES,
            fold_bucket_concurrency: DEFAULT_FOLD_BUCKET_CONCURRENCY,
            build_key_index_leaves: false,
            key_index_build_max_pairs: DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
            key_index_repair_hold_bytes: None,
            metrics_label_index: true,
            metrics_label_index_max_ratio_ppm: DEFAULT_METRICS_LABEL_INDEX_MAX_RATIO_PPM,
            metrics_series_index: false,
            metrics_series_index_max_ratio_ppm: DEFAULT_METRICS_SERIES_INDEX_MAX_RATIO_PPM,
            fold_reconcile_window_hours: DEFAULT_FOLD_RECONCILE_WINDOW_HOURS,
            protection_horizon_ns: DEFAULT_PROTECTION_HORIZON_NS,
            frontier_reconcile_max_hours: DEFAULT_FRONTIER_RECONCILE_MAX_HOURS,
            resolve_get_concurrency: DEFAULT_RESOLVE_PREFIX_CONCURRENCY,
            resolve_prefix_concurrency: DEFAULT_RESOLVE_PREFIX_CONCURRENCY,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use ravel_types::Signal;

    /// The derived process-wide record-cache budget is 2% of the memory
    /// budget, 90,000,000 bytes where 2% is less, and 10% where 90,000,000
    /// would be more than that: the three bands meet at 4,500,000,000 and
    /// 900,000,000 bytes of memory budget.
    #[test]
    fn the_process_record_cache_budget_derives_in_three_bands() {
        for (memory_budget, expected) in [
            (30_756_311_040, 615_126_220),
            (27_775_004_672, 555_500_093),
            (4_500_000_000, 90_000_000),
            (4_500_000_050, 90_000_001),
            (1_000_000_000, 90_000_000),
            (900_000_000, 90_000_000),
            (899_999_990, 89_999_999),
            (268_435_456, 26_843_545),
            (0, 0),
            (u64::MAX, 368_934_881_474_191_032),
        ] {
            assert_eq!(
                derive_record_cache_process_max_bytes(memory_budget),
                expected,
                "memory budget {memory_budget}"
            );
        }
    }

    /// Issue #4376: the repair's default section hold cap is
    /// `max(0, 2,000,000,000 - 88 x key_index_build_max_pairs)`:
    /// 1,296,000,000 B at the default 8,000,000 pairs and 592,000,000 B at
    /// 16,000,000, 64 B at the last budget that leaves room and 0 past it,
    /// with no overflow at `u64::MAX`. An explicit setting wins, 0 included,
    /// and a budget of 0 is read as 1.
    #[test]
    fn the_repair_hold_cap_derives_from_the_pair_budget() {
        assert_eq!(
            derived_key_index_repair_hold_bytes(8_000_000),
            1_296_000_000
        );
        assert_eq!(derived_key_index_repair_hold_bytes(16_000_000), 592_000_000);
        assert_eq!(derived_key_index_repair_hold_bytes(22_727_272), 64);
        assert_eq!(derived_key_index_repair_hold_bytes(22_727_273), 0);
        assert_eq!(derived_key_index_repair_hold_bytes(u64::MAX), 0);
        assert_eq!(
            CatalogConfig::default().key_index_repair_hold_cap(),
            1_296_000_000
        );
        let at = |max_pairs, hold| CatalogConfig {
            key_index_build_max_pairs: max_pairs,
            key_index_repair_hold_bytes: hold,
            ..CatalogConfig::default()
        };
        assert_eq!(
            at(16_000_000, None).key_index_repair_hold_cap(),
            592_000_000
        );
        assert_eq!(at(0, None).key_index_repair_hold_cap(), 1_999_999_912);
        assert_eq!(at(16_000_000, Some(0)).key_index_repair_hold_cap(), 0);
        assert_eq!(at(16_000_000, Some(7)).key_index_repair_hold_cap(), 7);
    }

    /// Pins the derivation at the shipped ingest defaults (`shard_count` 4,
    /// `max_flush_delay` 2s, issue #1735): `4 shards * 6 signals * ceil(3600
    /// / 2) flushes * 3 hours = 129_600` uncapped, which the 45 MB per-tenant
    /// budget caps at 25,000.
    #[test]
    fn derive_at_ingest_defaults_is_the_cap() {
        let uncapped = 4 * SIGNAL_STREAMS * 1_800 * HOT_REGION_HOURS;
        assert_eq!(uncapped, 129_600, "the shipped defaults derive this much");
        assert!(
            uncapped > MAX_CACHE_CAPACITY_PER_TENANT as u64,
            "sanity: the cap is what decides the shipped default"
        );
        assert_eq!(
            derive_cache_capacity_per_tenant(4, Duration::from_secs(2)),
            25_000
        );
    }

    /// The signal term is what the fix adds (issue #1735 fix round): at one
    /// shard on a 4-second cadence, `1 * 6 * 900 * 3 = 16_200` entries, clear
    /// of both the floor and the cap, where the single-signal derivation
    /// (`1 * 900 * 3 = 2_700`) would have fallen back to the 10,000 floor.
    #[test]
    fn derive_folds_the_signal_count_in() {
        assert_eq!(
            derive_cache_capacity_per_tenant(1, Duration::from_secs(4)),
            16_200
        );
        assert_eq!(
            16_200 / SIGNAL_STREAMS as usize,
            2_700,
            "without the signal term the derivation would floor at 10,000 instead"
        );
    }

    /// A single shard on a coarse hour-long flush cadence derives well below
    /// the old fixed constant; the floor keeps it from going lower still.
    #[test]
    fn derive_never_goes_below_the_default_floor() {
        assert_eq!(
            derive_cache_capacity_per_tenant(1, Duration::from_secs(3_600)),
            DEFAULT_CACHE_CAPACITY_PER_TENANT
        );
    }

    /// A zero flush delay would otherwise divide by zero; it must saturate
    /// into the cap, not into `usize::MAX`.
    #[test]
    fn derive_saturates_on_a_zero_flush_delay() {
        assert_eq!(
            derive_cache_capacity_per_tenant(4, Duration::ZERO),
            MAX_CACHE_CAPACITY_PER_TENANT
        );
    }

    /// `--shards 64`, the case that motivated the cap: 2,073,600 entries
    /// uncapped, 3.7 GB per actively-queried tenant across the two caches the
    /// bound sizes. Capped it is 25,000 entries and exactly the 45 MB budget,
    /// the figure docs/guides/operations.md quotes.
    #[test]
    fn a_64_shard_deployment_is_capped_at_the_stated_memory_budget() {
        let uncapped = 64 * SIGNAL_STREAMS * 1_800 * HOT_REGION_HOURS;
        assert_eq!(uncapped, 2_073_600);
        assert_eq!(
            uncapped * RECORD_CACHE_ENTRY_BYTES * RECORD_CACHES_PER_TENANT,
            3_732_480_000,
            "uncapped, one tenant would cost 3.7 GB across both caches"
        );

        let capped = derive_cache_capacity_per_tenant(64, Duration::from_secs(2));
        assert_eq!(capped, 25_000);
        assert_eq!(
            capped as u64 * RECORD_CACHE_ENTRY_BYTES * RECORD_CACHES_PER_TENANT,
            MAX_RECORD_CACHE_BYTES_PER_TENANT,
            "the capped capacity is exactly the 45 MB per-tenant budget"
        );
        assert_eq!(MAX_RECORD_CACHE_BYTES_PER_TENANT, 45_000_000);
    }

    /// The derivation as it stood before the budget became a parameter,
    /// written out independently so the comparison below is not the new
    /// function compared with itself.
    fn derivation_before_the_budget_parameter(shards: u32, max_flush_delay: Duration) -> usize {
        let flush_secs = max_flush_delay.as_secs_f64();
        let flushes_per_hour: u64 = if flush_secs > 0.0 {
            (3_600.0 / flush_secs).ceil() as u64
        } else {
            u64::MAX
        };
        let derived = u64::from(shards)
            .saturating_mul(SIGNAL_STREAMS)
            .saturating_mul(flushes_per_hour)
            .saturating_mul(HOT_REGION_HOURS)
            .clamp(10_000, 25_000);
        usize::try_from(derived).unwrap_or(usize::MAX)
    }

    /// At the default 45 MB budget the budgeted derivation returns exactly
    /// what the derivation returned before the budget became a parameter,
    /// across shard counts and flush delays that land on the floor, in
    /// between, and on the cap.
    #[test]
    fn derive_within_the_default_budget_matches_the_old_derivation() {
        let delays = [
            Duration::ZERO,
            Duration::from_millis(100),
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_millis(2_600),
            Duration::from_secs(4),
            Duration::from_secs(10),
            Duration::from_secs(30),
            Duration::from_secs(60),
            Duration::from_secs(3_600),
        ];
        let mut seen = std::collections::BTreeSet::new();
        for shards in [0, 1, 2, 3, 4, 8, 16, 64, 256, u32::MAX] {
            for delay in delays {
                let old = derivation_before_the_budget_parameter(shards, delay);
                assert_eq!(
                    derive_cache_capacity_per_tenant_within(
                        shards,
                        delay,
                        MAX_RECORD_CACHE_BYTES_PER_TENANT
                    ),
                    old,
                    "shards {shards}, delay {delay:?}"
                );
                assert_eq!(
                    derive_cache_capacity_per_tenant(shards, delay),
                    old,
                    "shards {shards}, delay {delay:?}"
                );
                seen.insert(old);
            }
        }
        assert!(seen.contains(&10_000), "the spread reaches the floor");
        assert!(seen.contains(&25_000), "the spread reaches the cap");
        assert!(
            seen.iter().any(|v| *v > 10_000 && *v < 25_000),
            "the spread reaches a value between floor and cap: {seen:?}"
        );
    }

    /// ADR-3513's worked figure: a 400 MB budget at 2 shards and a 100 ms
    /// flush delay. Uncapped that derives `2 * 6 * 36_000 * 3 = 1_296_000`
    /// entries; the budget caps it at `400_000_000 / (900 * 2) = 222_222`,
    /// which gives each of the two caches a byte budget of `222_222 * 900 =
    /// 199_999_800` bytes, the half of the budget less the 200-byte
    /// remainder of the entry division.
    #[test]
    fn a_400_mb_budget_at_2_shards_and_100_ms_holds_222_222_entries() {
        let capacity =
            derive_cache_capacity_per_tenant_within(2, Duration::from_millis(100), 400_000_000);
        assert_eq!(capacity, 222_222);

        let config = CatalogConfig {
            cache_capacity_per_tenant: capacity,
            ..CatalogConfig::default()
        };
        assert_eq!(config.commit_cache_max_bytes_per_tenant(), 199_999_800);
        assert_eq!(config.compaction_cache_max_bytes_per_tenant(), 199_999_800);
        let half = 400_000_000 / RECORD_CACHES_PER_TENANT;
        assert!(config.commit_cache_max_bytes_per_tenant() <= half);
        assert!(half - config.commit_cache_max_bytes_per_tenant() < RECORD_CACHE_ENTRY_BYTES);
    }

    /// A larger budget only raises the ceiling: a derivation below the
    /// default cap, and one on the floor, are unchanged by it.
    #[test]
    fn a_larger_budget_moves_only_the_ceiling() {
        assert_eq!(
            derive_cache_capacity_per_tenant_within(1, Duration::from_secs(4), 400_000_000),
            16_200
        );
        assert_eq!(
            derive_cache_capacity_per_tenant_within(1, Duration::from_secs(3_600), 400_000_000),
            DEFAULT_CACHE_CAPACITY_PER_TENANT
        );
        assert_eq!(
            derive_cache_capacity_per_tenant_within(4, Duration::from_secs(2), 400_000_000),
            129_600,
            "the shipped defaults' uncapped derivation fits inside 400 MB"
        );
    }

    /// The floor holds whatever the budget: a budget below the 18 MB the floor
    /// costs in both caches, zero included, returns the floor rather than
    /// panicking on an inverted clamp.
    #[test]
    fn derive_within_never_goes_below_the_floor() {
        for budget in [0, 1, 17_999_999, 18_000_000, 18_000_001] {
            for (shards, delay) in [(1, Duration::from_secs(3_600)), (64, Duration::ZERO)] {
                assert_eq!(
                    derive_cache_capacity_per_tenant_within(shards, delay, budget),
                    DEFAULT_CACHE_CAPACITY_PER_TENANT,
                    "budget {budget}, shards {shards}, delay {delay:?}"
                );
            }
        }
        assert_eq!(
            derive_cache_capacity_per_tenant_within(1, Duration::from_secs(3_600), u64::MAX),
            DEFAULT_CACHE_CAPACITY_PER_TENANT
        );
    }

    /// The clamp cannot invert: the cap sits above the floor.
    #[test]
    fn the_cap_is_above_the_floor() {
        const { assert!(MAX_CACHE_CAPACITY_PER_TENANT > DEFAULT_CACHE_CAPACITY_PER_TENANT) };
    }

    /// `SIGNAL_STREAMS` is the `Signal` variant count, not a number that
    /// drifts. The exhaustive match fails to compile on a new variant, and
    /// the length assertion fails if the constant is not updated with it.
    #[test]
    fn signal_streams_matches_the_signal_enum() {
        let all = [
            Signal::Metrics,
            Signal::Logs,
            Signal::Spans,
            Signal::Profiles,
            Signal::Alerts,
            Signal::Audit,
        ];
        for signal in all {
            match signal {
                Signal::Metrics
                | Signal::Logs
                | Signal::Spans
                | Signal::Profiles
                | Signal::Alerts
                | Signal::Audit => {}
            }
        }
        assert_eq!(all.len() as u64, SIGNAL_STREAMS);
    }
}
