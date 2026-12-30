# ADR-3513: An operator-set byte budget for the per-tenant record caches

- Status: Accepted (2026-10-30)
- Date: 2026-10-30
- Refs: #3513, #3492, #3476, #1236, ADR-1170, ADR-1199, ADR-3492

Amends: ADR-1170 (decision 3's hard carves)

## Context

ADR-3492 decision 0 attributed the GETs the logs benchmark's stored-rows poll
issues. The harness runs `SELECT count(*) AS n FROM logs` over the last seven
days every 15 s, one poll at a time. Every GET is a resolve-phase commit-record
GET: `count(*)` is answered from each commit record's `sample_count`, and no
data object is read (`crates/ravel-sql/tests/logs_count_get_attribution.rs`).
For N unfolded commit records:

- a cold query issues N commit-record GETs plus the catalog HEAD, and the
  server's provisioning check adds one more;
- a repeat query issues none while N fits the per-process commit-record cache,
  and N minus the cache's entry bound on every query once it does not;
- after a fold, a query reads the HEAD and one snapshot part.

The cache bound is derived from shard count and flush delay
(`derive_cache_capacity_per_tenant`, `crates/ravel-catalog/src/config.rs`) and
clamped so the commit-record cache and the L1 compaction cache together stay
within 45 MB per tenant (`MAX_RECORD_CACHE_BYTES_PER_TENANT`) at 900 bytes per
entry (`RECORD_CACHE_ENTRY_BYTES`). That is 25,000 entries. No flag moves it.

A fold seals an ingest hour only `max_flush_lifetime` plus the clock-skew
allowance and the fold safety margin after the hour ends, and
`max_flush_lifetime` cannot go below the ingest floor without a code change
(#1236). On the benchmark bucket, the fold wrote the snapshot that seals hour
`20261030T00` at 02:44:56, 1 h 45 min after the hour ended (`gcloud storage
ls -l` of `catalog/l/snap/`, measured 2026-10-30). So the unfolded tail holds
the current hour plus up to about 1 h 45 min of earlier commits, about
2 h 45 min at worst.

ADR-3492 decision 8 runs the benchmark's strict row at 2 shards and a 100 ms
flush delay, about 20 commit records per second. Its unfolded tail reaches
about 200,000 records, eight times the cache. Each poll would then re-read up
to about 175,000 records. At the Run 2 rate of 2.4k GETs/s that is about
$83 a day of GCS class B requests per polled tenant (2,400 x 86,400 / 1,000 x
$0.0004), and the reads take CPU on the ingesting node. The same cost reaches
every logs query over the unsealed tail, not only `count(*)`: every plan
resolves every listed record.

ADR-3492 decision 0 says a fix that caches resolved commit records across
queries is a separate decision record. This is that record.

## Decision

### 1. One flag sets the per-tenant record-cache byte budget

`--catalog-record-cache-max-bytes-per-tenant <bytes>` sets the byte budget the
commit-record cache and the L1 compaction cache share per tenant. It replaces
the 45 MB constant in the clamp. Each cache gets half, as today
(`RECORD_CACHES_PER_TENANT` = 2), and the entry bound is the derived capacity
clamped to `budget / (900 x 2)`. (Corrected by the implementation amendment
at the end of this file: each cache gets at most half, `--gc-max-flush-lifetime`
does not lengthen the tail, and only gateway mode refuses the flag.)

- Unset, the budget is 45 MB and every figure is today's. (Since the
  process-wide budget amendment at the end of this file, that holds only
  where the process has no process-wide budget; unset under one, there is no
  per-tenant ceiling.)
- A value below 45 MB is refused at startup, because a lower cap would make
  the entry bound smaller than today's for every deployment whose derived
  bound is the 25,000-entry cap now. (A floor exists at all because the
  derivation never returns below `DEFAULT_CACHE_CAPACITY_PER_TENANT`, 10,000
  entries, about 18 MB across both caches.)
- The budget is a ceiling over the derivation, not a size the caches take:
  the entry bound is `min(derived, budget / 1800)`, and the derivation counts
  shards, signals, flushes per hour at `--max-flush-delay` and hot hours. At
  the shipped 4 shards and 2 s delay it derives 129,600 entries, so a 400 MB
  budget gives 129,600 entries, not 222,222. Where the derivation under-counts
  the real tail (size-triggered flushes, which its cadence term does not
  model, or a `--gc-max-flush-lifetime` above the default), the derivation,
  not the budget, is the binding term.
- `--disable-cache` keeps its meaning: the record caches stay at the flat
  10,000-entry floor and the flag is refused beside it.

### 2. The budget stays outside ADR-1170's shares, and startup says so

The record caches sit outside ADR-1170's carved shares today: their bound is
per actively queried tenant, and the operator subtracts the per-tenant figure
times the number of tenants queried at once from what the host has left
(`MAX_RECORD_CACHE_BYTES_PER_TENANT`'s doc,
`crates/ravel-catalog/src/config.rs`). That stays so. A per-tenant budget
cannot be charged against a process budget without knowing how many tenants
are queried, which is the process-wide follow-up below. (The process-wide
budget amendment at the end of this file is that follow-up: the default is
now one budget carved from the process memory budget.)

The startup log names the budget, the entry bound it gives, and the
worst case for one actively queried tenant. Two gauges report what the record
caches hold, summed over tenants, per cache (commit, compaction): the charged
bytes and the entry count. Their ratio is the measured bytes per entry, which
the 900-byte planning rate (`RECORD_CACHE_ENTRY_BYTES`, "a planning rate, not
a per-entry cap") only estimates: records carrying declared column statistics
charge more, and the caches evict on charged bytes. The `--disable-cache` help and
the operations guide that state today's 45 MB figure state the flag beside
it.

### 3. The benchmark sizes it from the measured tail and says so

The ADR-3492 exit run sizes the flag in bytes, not entries. Before the
measured run, a short run at the decision-8 configuration reads the gauges
above and takes the commit cache's charged bytes per entry. The budget is the
peak tail (about 200,000 records) times that figure times 2 caches, plus 25%,
and never below 400 MB, which is the same sum at the 900-byte planning rate
with 11% margin. The write-up states the measured bytes per entry, the value
set, the worst-case memory it allows per tenant, the flush cadence that
creates the tail, and the per-query `unfolded_records_served_from_cache`
figures that show whether the cache held the tail. It also states what the flag does not remove: the first poll after a
process start reads every unfolded record; about one HEAD GET every second
poll (30 s HEAD cache, 15 s poll); and one LIST page per 1,000 commit keys.
The sizing arithmetic is corrected by the implementation amendment at the end
of this file.

```mermaid
flowchart LR
  Q[count poll every 15 s] --> R[resolve]
  R --> H[catalog HEAD and snapshot]
  R --> T[unfolded tail: commit records]
  T -->|in cache| C[(record cache, budget from flag)]
  T -->|past the budget| G[GET per record, every poll]
  F[fold, about 1 h 45 min after the hour] -->|moves sealed hours| H
```

## Rejected alternatives

1. **Answer `count(*)` from a running summary.** A per-shard running count
   changes the write path, and ADR-1199 already rejects writer-owned live
   manifests. An aggregate kept in query memory is a cache with the same
   restart behaviour as this one and helps only metadata-only plans. An
   incremental partial fold of the tail is ADR-1199 decision 3, specified
   and held behind its measured gate (decision 4).
2. **Raise the 45 MB constant for everyone.** The per-tenant worst case
   multiplies by the number of actively queried tenants; a deployment with
   many quiet tenants would pay for a tail only one hot tenant has.
3. **An entry-count flag.** The cap is already in bytes, and records that
   carry declared column statistics are larger than 900 bytes, so an entry
   count would misstate the memory it allows.
4. **Shorten `max_flush_lifetime`.** It shrinks the tail for every tenant and
   process, but lowering the ingest floor needs its own decision (#1236).

## Consequences

- A deployment with a dense unsealed tail can stop re-reading it on every
  query, at a memory ceiling it chooses; the derivation can bind below that
  ceiling (decision 1). No startup check bounds that cost
  against the process budget, as today; the operator multiplies it by the
  tenants queried at once.
- The budget is per tenant: a process with many actively queried tenants
  multiplies it. A process-wide budget with a per-tenant floor is the
  follow-up that removes that multiplication (the process-wide budget
  amendment at the end of this file).
- The cache is per process and starts cold; a restart or another query
  process pays the full tail once.
- The benchmark's per-query `io` figures (`unfolded_segments_resolved`,
  `unfolded_records_served_from_cache`) become evidence for ADR-1199
  decision 4's gate.

## Amendment (2026-10-30): the implementation amendment (#3513)

<!-- amendment-applies: sections="1. One flag sets the per-tenant record-cache byte budget|3. The benchmark sizes it from the measured tail and says so" pointer="implementation amendment" -->

Building the flag (#3513) corrected four statements in decisions 1 and 3.

- **Each cache gets at most half, not half.** A cache's byte budget is the
  entry bound times 900 bytes. When the clamp binds, that is up to 899 bytes
  below half the budget (199,999,800 bytes each at 400 MB); when the
  derivation binds, it is further below.
- **`--gc-max-flush-lifetime` does not lengthen the catalog's tail.** It feeds
  the compactor (`CompactorConfig::max_flush_lifetime_ns`). The server's
  catalog folds and resolves with the seal durations of
  `server_catalog_config_base`, `CatalogConfig::default()`, and the capacity
  derivation does not read the flag. Decision 1's example of an under-counted
  tail is size-triggered flushes only.
- **Only `--mode gateway` refuses the flag.** Gateway reads no record cache.
  `--mode maintain` accepts it, because maintain's folds read commit records
  through the record cache.
- **Decision 3's arithmetic.** At the 900-byte planning rate the sizing rule
  (peak tail times bytes per entry times 2 caches, plus 25%) gives 450 MB for
  a 200,000-record tail. 400 MB is the floor, not the same sum: it holds that
  tail at the planning rate with 11% margin.

## Amendment (2026-12-11, #3853): the process-wide budget amendment

<!-- amendment-applies: sections="1. One flag sets the per-tenant record-cache byte budget|2. The budget stays outside ADR-1170's shares, and startup says so|Consequences" pointer="process-wide budget amendment" -->

This is the process-wide budget amendment. It builds the follow-up the
Consequences name, as the default, and replaces parts of decisions 1 and 2.

**Why.** The logs benchmark's harness runs a count over the last seven days
every 15 s and must run at defaults. At the default the per-tenant
commit-record cache holds 25,000 records (45 MB per tenant shared by the two
caches at 900 bytes per entry), and the unfolded tail on the benchmark node
reaches about 130,000 records at about 18 commits per second. Every poll then
re-reads the tail minus 25,000 records, about 105,000 GETs per poll, about
7,000 per second, which took more than one core from an ingesting node
(measured 2026-12-11, #3853).

**D1. One process-wide budget.** `--catalog-record-cache-max-bytes` sets one
byte budget `B` over both record caches (commit and compaction) of every
tenant (`CatalogConfig::record_cache_budget`). Unset, when the process memory
budget is known, `B` is 2% of it and never below 90,000,000 bytes, two
tenants of the old 45 MB (`derive_record_cache_process_max_bytes`,
`crates/ravel-catalog/src/config.rs`). One departure from the design as
dispatched: on a memory budget below 900,000,000 bytes the 90,000,000-byte
minimum would be more than 10% of it, so the derived `B` is 10% there. Without
that clamp an explicit `--memory-budget-bytes` below about 132 MB, which
starts today, would be refused, because the four carves would reach the
budget (decision 3 of ADR-1170). The derived figure is 2% from a
4,500,000,000-byte memory budget up and 90,000,000 bytes between 900,000,000
and that (`the_process_record_cache_budget_derives_in_three_bands`). When the
memory budget is unknown there is no process-wide budget and every figure is
the pre-amendment one: 45 MB per tenant and the derived entry bound.

**D2. No derived entry bound under it.** With `B` on, a tenant's caches are no
longer capped by the derived entry bound: the derivation models a flush
cadence that size-triggered flushes exceed (decision 1), so it binds below the
real tail. A tenant's caches grow as its resolves need, each entry charged at
what it holds, until the process total reaches `B`. This replaces decision 1's
"the entry bound is `min(derived, budget / 1800)`" wherever `B` is on and the
per-tenant flag is unset.

**D3. A per-tenant floor and one least-recently-used order.** Each tenant's
cache keeps a floor of 10,000 entries at the 900-byte planning rate,
9,000,000 bytes per cache and 18,000,000 per tenant
(`RECORD_CACHE_FLOOR_BYTES_PER_CACHE`). Both caches of every tenant now share
one store, one lock and one recency clock (`RecordCaches`,
`crates/ravel-catalog/src/cache.rs`), and the compaction-record cache evicts
least recently used rather than in insertion order. After each admission that
puts the total above `B`, eviction takes the least recently used entry across
every tenant and both caches, from a cache that keeps at least its floor after
giving it up, until the total is inside `B` or no cache can give one up. The
order is exact, not approximated: the (tenant, cache) partitions that can give
up their least recently used entry are kept in one index ordered by that
entry's recency tick (`RecordCachesState::evictable`), brought up to date on
every admission, lookup, derivation, prefix invalidation, eviction and tenant
removal that changes the partition, at a cost logarithmic in the partition's
entries and in the number of indexed partitions. Each eviction takes the
index's first partition and reads no other, so the partitions an admission
inspects (reads the least recently used entry of) are bounded per admission,
independent of the number of tenants: each re-keying inspects the one
partition it re-keys at most twice, and an admission re-keys only the
admitting partition (once more when the per-tenant ceiling applies, 2
inspections without it and 4 with it, at 4 tenants and at 400:
`the_per_tenant_ceiling_re_keys_only_the_admitting_partition`) and each
victim it evicts.
With every tenant at its floor and the total above `B`, an admission that
leaves every partition at or below its floor makes 1 inspection and one that
puts a single partition above it, which then evicts once, makes 4, at 4
tenants and at 400
(`an_admission_over_tenants_at_their_floors_inspects_a_bounded_number_of_partitions`),
and an admission that evicts six entries makes 13, at 4 tenants and at 30
(`a_run_of_evictions_inspects_two_partitions_per_eviction`). Choosing each
victim by examining every partition instead makes 6 and 402 in the first
case and 43 and 199 in the second, and both tests fail on it. A lookup
only refreshes recency and never evicts. When the floors of the tenants actively queried add up past
`B`, the floors win: `B` holds `B / 18,000,000` tenants' floors (33 at the
30 GiB reference host's 601,295,421 bytes), and past that each tenant keeps
up to 18,000,000 bytes, above `B`. Startup logs `B`, the floor per cache and
per tenant, and the number of tenants' floors `B` holds on the `catalog record
caches sized` line; the caching guide states the arithmetic.

What the code guarantees, as the property test states it
(`charged_bytes_stay_within_the_budget_or_the_floors`): when an admission
returns, the total is within `B`, or no cache can give up its least recently
used entry and keep its floor; no cache that an admission shrank is below its
floor; and when `B` holds every partition's floor plus its largest entry, the
total never exceeds `B`.

**D4. The per-tenant flag is a ceiling under it.**
`--catalog-record-cache-max-bytes-per-tenant`, when set, keeps its meaning: a
per-tenant ceiling with the entry bound it gave before, applied under `B`, and
the smaller binds (`RecordCacheBudget::per_tenant_ceiling`). Unset, there is
no per-tenant ceiling while `B` is on. `--disable-cache` keeps its meaning:
the caches stay at the flat 10,000-entry floor with no process-wide budget,
and startup refuses either record-cache flag beside it. The new flag is
refused in `--mode gateway`, as the per-tenant flag is, and refused at `0`.

**D5. Inside the process memory budget.** The record-cache charge amendment
below retires this D5: `B` is no longer a hard carve, and the caches charge
the shared budget for what they hold. This replaces decision 2's "That
stays so". `B` is the fourth hard carve of ADR-1170 decision 3, beside the
fetcher, catalog byte and column-statistics caches: `memory_hard_caps_bytes`
includes it, so it comes out of the shared SQL and fetch remainder, and the
startup refusal counts it and names its flag. No existing share's percentage
moved. The remainder shrinks by `B`, and the derived SQL pools, which ADR-1170's
available-memory amendment caps at 90% of the remainder, move only where that
cap already binds or comes to bind. On a 32 GB host
(`MemTotal` 32,903,794,688 bytes, the ADR-1170 reference):

- with the budget derived from `MemTotal`, 30,756,311,040 bytes, `B` is
  615,126,220; the four carves come to 10,457,145,752 and the remainder falls
  from 20,914,291,508 to 20,299,165,288, whose 90% (18,269,248,759) is still
  above the 16,451,897,344-byte SQL pools, which do not move;
- with the budget derived from `MemAvailable` (27,775,004,672 bytes in
  ADR-1170's run), `B` is 555,500,093; the remainder falls from 18,887,003,178
  to 18,331,503,085 on a remote store and from 19,164,753,225 to
  18,609,253,132 on a loopback one, and 90% of either stays above the SQL
  pools (16,498,352,776 on the remote store), which do not move
  (`loopback_carve_on_the_reference_box_is_24_percent_of_the_available_budget`).

On an 8 GiB host the cap already binds, and the derived SQL pools fall from
3,942,779,978 to 3,826,815,862 bytes (`small_host_resolves_proportional_settings`).
ADR-1170's amendment of this date records the fourth carve in its own text.

**D6. Counters.** Each record cache counts hits, misses and evictions, the
evictions by reason (`tenant_ceiling`, `process_budget`):
`ravel_catalog_record_cache_hits_total{cache}`,
`ravel_catalog_record_cache_misses_total{cache}` and
`ravel_catalog_record_cache_evictions_total{cache,reason}`, beside the two
gauges. On the resolve path each commit-record miss is followed by one GET,
so misses per query that stay above the commits published since the previous
query show a tail past the budget.

**The benchmark node, from the code.** On a 32 GB host `B` is 615,126,220
bytes with the memory budget derived from `MemTotal` (555,500,093 from
`MemAvailable` in ADR-1170's run). A logs commit record with no declared column
statistics is charged 896 bytes, measured by
`unfolded_poll_with_the_process_budget_below_the_tail` in
`crates/ravel-sql/tests/logs_count_get_attribution.rs`; records carrying
declared column statistics charge more, about 29 KB at 200 columns. With the
compaction cache empty, 615,126,220 bytes hold 686,524 such records (619,977 at
555,500,093), five times the 130,000-record tail; a 130,000-record tail fits
while its records average up to 4,731 bytes each (4,273). Once warm, a poll
then GETs only the commits published since the previous one: 270 per 15 s
poll at 18 commits per second, against about 105,000 (130,000 minus 25,000)
before. These are predictions from the code, not a measurement on the node.

**Why this is not rejected alternative 2.** Raising the 45 MB constant for
everyone multiplies it by the number of actively queried tenants, so a
deployment with many quiet tenants would pay for a tail only one hot tenant
has. A process-wide budget removes that multiplication: one figure, carved from
the process memory budget, bounds every tenant together, and a quiet tenant
holds only what its queries read, down to its floor.

**Tests.** `crates/ravel-sql/tests/logs_count_get_attribution.rs`: the
growing-tail arm (bound 200, tail 300, 300, 350, 400, 450) issues 300, 0, 50,
50, 50 commit-record GETs at the default with a known memory budget; 300, 1,
51, 101, 151 with `B` one entry below the tail over a floor below it; 300, 0,
50, 50, 50 with that `B` at the server's floor, which holds the tail; and the
pre-amendment 300, 100, 150, 200, 250 with no process-wide budget. Each arm
also asserts that the miss counter equals the commit-record GETs and that the
eviction counters move by the stated reason. `crates/ravel-catalog/src/cache.rs`
pins the two-tenant least-recently-used order, the floors-win total, the
per-tenant ceiling under a larger `B`, the shared order across both caches,
the property test above, the two victim-selection counts in D3, a property
test that the index holds exactly the partitions a scan of every partition
finds evictable and so picks the scan's victim
(`the_evictable_index_agrees_with_a_scan_of_every_partition`), and that a
`cache_capacity_per_tenant` of 0 admits nothing to either cache under `B`
(`a_zero_capacity_admits_nothing_to_either_cache_under_a_budget`).

## Amendment (2026-12-15, #5247): the record-cache charge amendment

<!-- amendment-applies: sections="Amendment (2026-12-11, #3853): the process-wide budget amendment" pointer="record-cache charge amendment" -->

This is the record-cache charge amendment. It retires D5 of the process-wide
budget amendment and leaves D1 to D4 and D6 as they are, with one note on D1:
its 10% band on a memory budget below 900,000,000 bytes stays, but the reason
D1 gives for it, that the four carves would otherwise reach a small budget,
no longer holds once `B` is not a carve. The band now keeps the caches from
charging more than 10% of a small budget.

**Why.** D5 carved `B` out of the shared SQL and fetch remainder whether or
not the record caches held anything. It recorded that the SQL pools do not
move on the 32 GB reference host, where 90% of the remainder stays above
them, and that they shrink on an 8 GiB host, where that cap binds, and judged
the shrink acceptable; it did not consider an explicit
`--memory-budget-bytes`, under which the same cap binds on a large host. With
an explicit budget, or wherever that cap binds, the SQL pools shrink by
up to `B`, and the shared pool's limit shrinks by `B` on every host. On the
ClickBench kit (c6a.4xlarge, `--memory-budget-bytes 25769803776`, `B`
515,396,075) the shared pool's limit fell from 17,781,164,607 to
17,265,768,532 bytes and `sql_max_query_bytes` from 16,003,048,146 to
15,539,191,678. q33 (`GROUP BY "WatchID", "ClientIP"`) was refused by the
process budget, whose limit is the shared pool's, about 2.6 s into each hot
try, when the statement's first attempt had asked 9,353,725,360 bytes of the
SQL accountant (`first_attempt_asked_bytes` on the spill-retry log line),
and was answered by the spill retry: 7.37 s and 7.69 s hot against 3.30 s
and 3.29 s, in two paired runs. On 0.37.0 the same statement ran in memory,
its aggregate's intermediate bytes as the SQL accountant tracks them
(`peakIntermediateBytes`) reaching 11,853,825,600. Neither figure is the
pool's high-water mark: the rest of the pool at the refusal was held by the
scan's fetch reservations and the catalog's decoded caches, which the
evidence does not split, so the figures do not by themselves show the carve
flipping the statement. The run that does is the third: with
`--catalog-record-cache-max-bytes 90000000` the statement ran in memory
again at 3.31 s against 3.26 s, every other figure unchanged. The record
caches' own bytes were not sampled; the tenant has about 1,400 data objects
and their commit records at about 900 bytes each, so they held on the order
of a megabyte of a 515,396,075-byte carve (issue #5247; runs
`clickbench-20261215T155436Z-92217-21884`,
`clickbench-20261215T155448Z-92425-8800` and
`clickbench-20261215T194056Z-8971-19409`).

**C1. `B` is not a hard carve.** `memory_hard_caps_bytes` no longer includes
`B`, so the remainder and the derived SQL pools are what they were before the
process-wide budget amendment. The startup refusal no longer counts a derived
`B`. An explicit `--catalog-record-cache-max-bytes` above the remainder is
refused at startup, naming the flag and the remainder, because the caches
could never charge it in full. The startup line that sizes the caches says
that `B` is charged to the shared budget, not carved.

**C2. The caches charge the shared budget for what they hold.** With a known
process memory budget, each admission reserves the entry's charged bytes on
the process budget before it takes the record caches' lock, with a call that
never runs the budget's evictor and counts no refusal, as a fallback that
fails nothing (`MemoryBudget::reserve_best_effort`). Every later growth of
an entry's charged bytes reserves the same way first: a stored derivation
(`store_derivation`, which adds the L0 decode's resident bytes to the
entry) reserves what it adds, and when that reservation is refused the
derivation is not stored and the entry keeps its record. One rule covers
every reservation taken before the lock: when the call returns, the
reservation is cut to the bytes the call actually charged, and released in
full when it charged nothing, whether or not the call reached the lock. An
admission charges nothing when the key is already held or when the
per-tenant capacity is 0 (D4); a derivation charges nothing when its entry was evicted
before the store, holds a different decode, or already carries a
derivation. The
reservations are released when the entry leaves the caches, by eviction
under `B` or the per-tenant ceiling, by prefix invalidation or by tenant
removal, for exactly the bytes it was charged, derivations included. A
refused admission makes the caches decline the entry: the resolve returns
its record uncached and fails nothing, and the decline is counted
(`ravel_catalog_record_cache_declined_total{cache}`). An
entry inside a tenant's floor is charged and can be declined like any other:
the floor bounds eviction, not admission. With no known budget, under
`--disable-cache` or in `--mode gateway`, nothing changes.

**C3. No eviction for memory pressure.** The server's pressure evictor does
not ask the record caches for bytes. A held entry leaves only by the rules of
D3 and D4. A memory-heavy statement therefore cannot empty the logs poll's
cached tail (130,000 records, about 117 MB at 896 bytes each), which is the
reason `B` exists; it is refused or spills against the bytes the caches
really hold instead.

**What this does not change.** The ingest buffer is outside the memory budget
and bounded by its own flag; the caches reserve only on the budget, so they
do not move ingest's shed point. On a derived budget the overhead reserve
subtracted before the budget covers the buffer (ADR-1170's amendment of
2026-10-05, #2607); an explicit `--memory-budget-bytes` subtracts no reserve,
and the operator sizing it leaves the buffer's room, as before this
amendment. A decline
happens only while the shared pool is full at that moment; the next resolve
of the same record admits it once the pool has room, so a decline adds a GET
per poll only while the pool stays full across polls.

**Rejected: pressure eviction (C3's alternative).** Letting the pressure
evictor take record-cache bytes would give a heavy statement a few more MB
on a host where the caches are small, and on the logs benchmark node would
evict the 117 MB tail to its floor, 10,000 entries per cache, so the next
polls would GET about 120,000 records each (the 130,000-record tail less
the 10,000-entry floor), the load `B` was built to stop.

**Rejected: a smaller default `B`.** A carve of any size moves the edge
without removing it: a statement within the carve of the limit still
spills, and the caches still carve what they do not hold.

**Tests the implementation adds.** The remainder and the SQL pools equal the
figures with `B` unset, on a known budget; the budget's reserved bytes equal
the caches' charged total exactly after admissions, a repeated admission of
a held key, stored derivations, a derivation that stores nothing (its entry
evicted first, or already carrying one), evictions, invalidation and tenant
removal; a
budget with no room declines the admission, and a refused derivation is not
stored, the resolve returning its record either way while reserved bytes do
not move; the pressure evictor frees no record-cache byte.
