# ADR-1170: One process-wide memory budget for ravel-server

Status: Accepted (2026-10-14).
Partly implemented: decisions 1 and 2 are in `crates/ravel-memory/src/lib.rs`
and the fetchers under `crates/ravel-query/src/`, decisions 3 and 4 in
`services/ravel-server/src/config.rs` and
`services/ravel-server/src/metrics.rs`; decision 3's measured overhead
reserve is not built (`MEMORY_OVERHEAD_RESERVE_BYTES` is a provisional
2 GiB placeholder pending the #1256 calibration run).

Amends: ADR-1702 (the decode-refusal and eviction-skip amendments' sentences that no deployment reaches them)
Amended-by: ADR-0022, ADR-2023, ADR-2414, ADR-2633, ADR-3326, ADR-3513, ADR-4714

## Context

Issue #1170, the design gate that epic #1191 names as its last item.

`ravel-server` derives its memory ceilings from the host (#1141, PR #1166) and
enforces each in a different component that knows nothing of the others. The
kernel has killed the server three times on the reference box for it, and a
10-connection diagnostic window on that box reproduces the kill on demand.

### What was measured

Reference box: c6a.4xlarge, 16 cores, 30 GiB, ClickBench tenant of 2,617
objects and 11.24 GB, `a0eedfbf` with the allocator and cache residency gauges
from `Refs: #1170`, 10 concurrent connections for 600 s.

The read cache fills to the whole corpus in 41 s and never evicts, because its
cap (then 80% of MemTotal, 26.3 GB) is larger than the corpus. On top of that
floor the query and fetch working set oscillates between 3.9 and 15.0 GB, then
recedes. It is concurrent demand, not a leak. The kill lands when a spike meets
the floor.

A sweep over the cache cap, same window:

| cache cap | error ratio | peak RSS | peak non-cache |
| --- | --- | --- | --- |
| 4 GiB | 3.5% | 20.0 GB | 18.1 GB |
| 6 GiB | 3.9% | 24.6 GB | 20.8 GB |
| 8 GiB | 4.4% | 23.7 GB | 18.3 GB |
| 12 GiB | 99.7% | 24.8 GB | 17.2 GB |
| unbounded | 99.8% | killed | 15.0 GB |

The load-bearing column is `peak non-cache`: 17 to 21 GB **regardless of the
cache cap**. The query and fetch working set for ten connections is about
20 GB and is independent of cache sizing, so the constraint is a subtraction,
`cache <= usable - query demand - overhead`, and 80% could never satisfy it.
That first fix has landed: `CACHE_MEMORY_PERCENT` is 25
(`services/ravel-server/src/config.rs:1578`, commit `0964b01d`, with the sweep
table in its doc comment).

Two things the sweep does NOT establish, and this ADR takes both seriously.
Capping the cache does not make the server stable: every arm was dead by the
end of its window, the 6 GiB arm surviving 600 s and dying eight minutes later
while idle. And the residual 3 to 4% of errors are not one known-bad statement;
they spread across q15-q19 and q31-q35.

A separate A/B with the fetch policy as the only variable, at concurrency 256:
whole-object fetches complete 43 of 43 at 19.4 GB peak; ranged fetches are
killed at statement 31 with the kernel reporting 31.1 GB. The ranged path is
the one that cuts cold query time by 46% (#1185). It is unusable as a default
because nothing bounds its memory.

### What the code does today

Verified against the tree at `4e5c0ea8`.

- **Derivation** is one pure function, `resolve_performance_defaults`
  (`config.rs:1762-1865`), over `HostProfile { cores, mem_total_bytes }`, where
  `mem_total_bytes` is already capped by cgroup v2 `memory.max` or v1
  `memory.limit_in_bytes` (`config.rs:1467-1513`). Shares: fetch cache 25%,
  catalog cache 5%, SQL per-query 25% (now 50%, see the per-query SQL share
  amendment below), SQL per-tenant 50%, with exact-integer
  tests (`config.rs:4896-4904`). The per-query share nests inside the
  per-tenant share (`crates/ravel-sql/src/memory.rs:321-336` charges the same
  bytes to both), so the sum for one tenant is 80%, not 130%. The per-tenant
  share is per `TenantHash` (`crates/ravel-sql/src/executor.rs:459-470`), so N
  active tenants can reserve N x 50%.
- **Two of the four ceilings are eviction caps, not reservations.** The fetch
  cache and the catalog byte cache are the same `ravel_cache::Cache` type;
  `S3Fifo::insert` evicts to bounds (`crates/ravel-cache/src/s3fifo.rs:144-192,
  251-273`) and never fails. Neither cache can be asked to shed to a target: the
  public surface is `get`, `insert`, `get_or_fetch`, `len`, `total_bytes`, and
  `evict_to_bounds` is private with one caller. A hit is a `Bytes` refcount
  bump (`cache.rs:43-46`), so evicting an entry frees nothing until every
  reader drops it.
- **The SQL pool has one fallible seam.** `TenantDelegatingPool::try_grow`
  (`memory.rs:321-348`) charges query then tenant and returns
  `ResourcesExhausted` on refusal; `grow` (`memory.rs:264-310`) cannot decline,
  because DataFusion's `MemoryReservation::resize` and its join operators call
  it with unchecked deltas, so it records a `CeilingBreach` that the query
  stream turns into a typed error on its next poll (`executor.rs:1805-1815`).
  Every reservation ravel-sql itself makes uses `try_grow` (`scan.rs:598,
  736`, `logs_scan.rs:3118, 3156, 3181`, `late_materialization.rs:769, 782`,
  `spans_scan.rs:776`, `alerts_scan.rs:350`, `audit_scan.rs:281`), including
  the scan reservation #837 and ADR-0954 found non-spillable. The pool can
  consult only its tenant accountant, its breach cell and its accounting; the
  accountant's own doc (`memory.rs:68-75`) reserves the seam: "When a
  process-wide accountant lands, this becomes a thin adapter over it."
- **In-flight fetch bytes are charged to nothing.** The `GetLimiter`
  (`crates/ravel-query/src/limiter.rs:29-31`) bounds GETs in flight, a count.
  Permits are released before decode (`fetcher.rs:731-754`,
  `log_fetcher.rs:1017-1019`); the bytes outlive the permit. RSEG's
  `ensure_ranges` (`fetcher.rs:995-1073`) issues every coalesced run in one
  `join_all` and retains every response in `FetchedRegions`; RLOG's block-range
  path assembles the whole object (`ObjectAssembler`, `log_fetcher.rs:3041-3047`,
  `covering_read` 3432-3499) and `fetch_blocks` / `fetch_chunk_ranges` join
  every range at once (5322, 4971). The `AssemblyBufferPool`
  (`log_fetcher.rs:2893-2905`) is a free-list bounding idle buffers, not live
  ones. ADR-0996 states the bound as "formally unbounded `permits x
  object_size`" until #1007, and #1007 has not landed.
- **The startup log names each ceiling and no aggregate**
  (`ResolvedPerformanceDefaults::emit`, `config.rs:1876-1953`). There is no
  gauge for SQL or fetch reservations; `TenantMemoryAccountant::reserved`
  has no caller in the server. The allocator gauge
  `ravel_process_allocator_bytes{stat="resident"}` and
  `ravel_cache_resident_bytes` exist (`services/ravel-server/src/metrics.rs:
  2427-2568`).

### Constraints a governor has to satisfy

Found by review of a draft that did not, recorded on the ticket, and confirmed
by the code above:

1. Reservations must follow allocation ownership, not request lifetime. A GET
   completing frees nothing; the assembler and the retained `Bytes` own the
   memory through decode and scan.
2. The minimum-progress unit is not knowable at admission. Object sizes and
   selected ranges come from resolve and planning.
3. `join_all` cannot degrade. Both fetch paths launch every range and retain
   every result; "reserve less and lower concurrency" is not available without
   a scheduler rewrite, and for RSEG a lower concurrency retains the same total.
4. The ceiling cannot be RSS. MemTotal and `memory.max` are kill boundaries;
   DataFusion's `grow` allocates before a breach is detectable. The honest
   claim is "tracked allocations are bounded, with a measured overhead
   reserve". A gate on host available memory now refuses reservations under
   that ceiling: see the host-memory gate amendment below.

And the standing rule from ADR-0954: exact result via bounded spill, or a typed
failure, never a partial answer.

## Decision

One process-wide accountant that the existing per-tenant accountants adapt to,
a byte reservation at the fetch layer where the unit is known, a static carve so
the startup sum is under the budget by construction, and the aggregate made
visible. Four parts; the first two are the substance.

### 1. `MemoryBudget`, a process-wide accountant

A new leaf crate, `ravel-memory`, with no store I/O and no dependency beyond
std. `MemoryBudget { limit, reserved: AtomicU64 }` exposes two shapes over one
counter, because its two consumers account differently:

- Counter operations for the SQL adapter: `try_reserve(n) -> Result<(),
  MemoryExhausted>` (a CAS against `limit`), `reserve_unchecked(n)` (the
  infallible path, may overshoot), and `release(n)`. `TenantMemoryAccountant`
  already keeps grow and shrink as separate counter operations
  (`memory.rs:105-130`) and `TenantDelegatingPool` already forwards every
  DataFusion `grow`, `try_grow` and `shrink` to it 1:1 with rollback on
  refusal (`memory.rs:264-348`; a held aggregate's shrink is the one
  exception, see the aggregate hold amendment below, which the DataFusion
  55.2 hold amendment below narrows to the legacy aggregate stream and the
  last-release hold amendment below extends to the migrated final and
  single-stage streams' shrink to zero; the migrated aggregate streams are
  charged a factor above what they ask for, and the process counter alone
  can carry an envelope for their next doubling, off by default, see the
  reserve-ahead amendment below); the
  adapter forwards
  each of those to the
  process counter with the same delta, in the same order, so process-level
  bytes track SQL bytes exactly (apart from the envelope, per the reserve-ahead
  amendment): tenant then process on the way up, process
  then tenant on the way down, and a refusal at either level rolls the other
  back before surfacing as `ResourcesExhausted`. No guard is held across a
  query; the counters are the ledger, as they are today.
- An RAII `Reservation` guard for the fetch layer, a thin wrapper that calls
  `try_reserve` on construction and `release` on drop. Ownership follows the
  guard, which follows the allocation: whoever holds the buffer holds the
  guard. That is constraint 1 by construction for buffers, and the SQL
  adapter's explicit shrink is constraint 1 for reservations DataFusion
  resizes.

The per-tenant ceiling stays as a fairness limit nested inside the process
limit, so N tenants can no longer reserve N x 50%.

The infallible `grow` path keeps its shape: `reserve_unchecked` records the
overshoot into the process counter and `CeilingBreach` trips exactly as today,
so a DataFusion-internal overshoot ends in a typed error on the stream's next
poll (`executor.rs:1805-1815`). What that path cannot promise is stated, not
hidden: the bytes are allocated before the breach is visible, and a delta larger
than the headroom between the budget and the kill boundary kills the process
before the next poll runs. The overshoot per poll is bounded by what DataFusion
allocates between two polls of the query stream, one batch per partition, so
the exposure is `partitions x max batch bytes` per query, and it ADDS across
statements that reach `grow` in the same interval. The bound that matters is
therefore the aggregate, `max_concurrent_queries x partitions x max batch
bytes`, where `max_concurrent_queries` is the server's existing admission cap
(`--max-concurrent-queries`, `services/ravel-server/src/config.rs:483`,
enforced by `QueryAdmissionController`). The overhead reserve in decision 3
must exceed that aggregate; a deployment that leaves the cap unset has an
unbounded exposure, and the startup aggregate line in decision 4 says so in
words rather than printing a number that is not a bound. The acceptance in
decision 4 says what a kill that slips through counts as.

### 2. A fetch byte reservation at the points where the unit is known

The fetch layer reserves from the same budget before it issues, at the sites
where the byte count is known before the GET:

- RSEG: the sum of coalesced run lengths in `ensure_ranges`, reserved once
  before the `join_all`, guard stored alongside `FetchedRegions`.
- RLOG block-range, as first decided (the 2026-09-28 ranged-read amendment
  below retires it): the object size at `ObjectAssembler` construction, guard
  owned by the assembler; and the summed range lengths before the `join_all`
  in `fetch_blocks` and `fetch_chunk_ranges`.
- RLOG whole-object: the object size at the `GetRange::Full` sites in
  `fetch_accounted` and `whole_object_bytes`.

A refusal is a typed `FetchMemoryExhausted`, mapped to the query's existing
error path, never a smaller fetch and never a partial result. This is
constraint 3 taken at its word: a `join_all` path that cannot degrade must
refuse before it issues, and it refuses with the unit it actually needs, which
is constraint 2 answered by reserving at fetch time rather than at admission.
Reservations are released when the buffer is dropped, not when the GET
completes.

Buffers outlive the fetch layer, so the guard needs a handoff rule, and the
rule is: **every LIVE byte is under at least one of three ledgers at every
instant, the cache cap, a fetch guard, or an SQL reservation; a handoff may
put a byte under two, and that overlap is accounted rather than tolerated, but
no byte may ever be under none.** Coverage is the invariant and a gap is the
violation; the overlap is measured by `handoff_overlap` so `unique` can
subtract it. "Exactly one" was the original wording and it contradicted the
handoff cases immediately below it. Concretely:

- A fetched buffer handed to an SQL scan is charged by that scan's own
  `try_grow` (the `LogScanStream` reservation over pending and emitted buffers,
  `crates/ravel-sql/src/logs_scan.rs:2992-3068`, and `scan.rs:598` for RSEG),
  which now reaches the same process budget through the adapter. The fetch
  guard is released only after that `try_grow` has succeeded, so the bytes are
  double-counted from the handoff until the buffer drops (see the 2026-09-06
  amendment below, which corrects an earlier "width of one call" reading) and
  never uncounted. A `try_grow`
  refusal at handoff drops the buffer and surfaces the SQL error; the fetch
  guard's release follows the drop.
- A buffer inserted into a cache is covered by the cache's hard cap from the
  insert onward; the fetch guard is released after the insert. A `Bytes` that a
  reader retains after the cache evicts it is covered by that reader's ledger:
  the SQL reservation for a scan, the fetch guard for a consumer without a
  pool (PromQL today), which is why the guard rides with the `Bytes` in
  `FetchedRegions` rather than with the request.
- A buffer that reaches no consumer (an error between fetch and handoff) is
  released by the guard's drop, as any RAII value is.

The static cache carve bounds residency, not references; the handoff rule is
what bounds the references, and it is what a review of a draft without it
found missing.

Concurrency knobs stop being the only thing bounding fetch memory. Raising
`--store-get-concurrency` to 256 with a ranged policy becomes a throughput
choice whose memory cost is charged and refused, instead of the kernel's
problem. That is the precondition ADR-1196 needs before a latency-first policy
can be a default.

#### Amendment (2026-09-06, Refs: #1254)

<!-- amendment-applies: sections="2. A fetch byte reservation at the points where the unit is known|3. A static carve under one number" pointer="2026-09-06 amendment" -->

Reviewing the implemented fetch reservations against the text above found two
claims that describe an intended design the code does not implement. The
decision stands; these correct its accounting description and record the sites
that are not yet reserved or tracked.

1. **The SQL cross-boundary overlap lasts the buffer's life, not "the width of
   one call."** The bullet above says a fetched buffer handed to an SQL scan has
   its fetch guard "released only after that `try_grow` has succeeded, so the
   bytes are double-counted for the width of one call." The fetch layer cannot
   do this: it returns the `Bytes` before the SQL layer calls `try_grow`, and
   the guard rides inside those `Bytes` (`attach_reservation` /
   `Bytes::from_owner`, `log_fetcher.rs`, `span_fetcher.rs`). So on the SQL
   path the fetch reservation and the scan's `try_grow` reservation coexist for
   the whole life of the buffer in the scan, releasing only when the consumer
   drops the `Bytes`, not for one call. This is the same lifetime
   `docs/query-engine.md` already describes.

2. **`unique` is not exact by construction.** Decision 3 defines
   `unique = cache_resident + sql_reserved + fetch_reserved - handoff_overlap`
   and calls it exact. `handoff_overlap` counts only overlaps that call
   `Reservation::mark_handed_off`, and the only site that does is a cache
   *insert* (`Source::Upstream`, `log_fetcher.rs`/`span_fetcher.rs`). Two real
   overlaps are therefore not in the gauge, so `unique` overstates the tracked
   total by their size:
   - the SQL cross-boundary overlap from correction 1 (fetch guard riding in the
     returned `Bytes` while the scan also holds its `try_grow`), never marked;
   - a cache **hit** (`Source::Cache`), where the returned buffer is the resident
     cache entry and the fetch guard reserves the same bytes the cache cap
     already holds. This one is now marked in both fetchers, so the residual `d`
     below was believed to be the SQL boundary alone -- the first 2026-09-13
     amendment below found a third untracked site (`covering_read`'s insert
     branch), and the second found a fourth class (RSEG's `ensure_ranges` plus
     every `ObjectAssembler`-based multi-GET path), so that is no longer the
     case; the reasoning is kept because it is the same shape and because a hit
     was as real an overlap as an insert all along.

   The direction is an overcount of `unique` by the untracked overlap `d`, and
   that overcount does not stop at the decision-4 acceptance assertion: decision
   3's frozen reserve is `max_t(resident_t - unique_t) x 1.25` (plus margin),
   calibrated from the SAME overstated `unique_t`. Subtracting a too-large
   `unique_t` understates `resident_t - unique_t` by `d` at calibration time, so
   the frozen reserve is itself undersized by about `1.25 x d`, not merely
   `unique`'s term in the assertion. At acceptance time the same overcount raises
   `unique_t` by `d` again, so the assertion's RHS, `unique_t + reserve`, nets to
   about `0.25 x d` BELOW what it would be with an exact `unique`: the assertion
   is tighter than intended, not looser, because the reserve lost more to the
   overcount than the `unique_t` term gained back. A tighter assertion is not
   free slack: the frozen reserve is also required to exceed the `partitions x
   max batch bytes` exposure from decision 1 (the infallible-`grow` overshoot
   bound), and an `1.25 x d`-undersized reserve can fail to clear that bound
   even where it looks like it clears the acceptance band, which is a safety
   property, not headroom to spend. The calibration run must therefore do one
   of two things, not silently ship the 1.25 constant unchanged: either mark
   the handoff at the remaining untracked site first (the SQL boundary) so
   calibration measures an exact `unique` and the reserve is derived from the
   true `resident_t - unique_t`, or, if calibration still runs against the
   overstated `unique`, measure and record the residual `d` (now the SQL
   cross-boundary overlap alone, sampled the same way as
   `ravel_memory_handoff_overlap_bytes` would if it covered it) and widen the
   multiplier to cover `1.25 x d` on top of the existing margin, with that
   arithmetic in the constant's doc comment. Making `unique` exact means
   marking the handoff at these two sites too (or subtracting them another
   way), which is follow-up work; until it lands, the reserve derivation must
   account for `d` explicitly rather than assume the overcount is harmless.

**Known-unreserved / not-yet-enforcing sites** (the budget observes nothing at
these until a finite budget is wired and, for the last two, the overlap is
marked):

- RSPAN fetchers and every fetcher `build_sql_state` constructs
  (`services/ravel-server/src/query.rs`) reserve against their default
  `MemoryBudget::unlimited()`: `QueryEngine::with_memory_budget` reaches only its
  `fetcher` and `log_fetcher`, and no server task installs a finite budget yet.
  (See the decision 2 server amendment below: `ravel-server` now installs the
  process budget on its PromQL, fragment and cache-warm fetchers.
  The SQL fetcher amendment below records that `build_sql_state`'s fetchers,
  the server's only RSPAN fetcher among them, now reserve against it too.)
- The SQL cross-boundary overlap is untracked by `handoff_overlap`. The
  cache-hit overlap was too, and is now marked at every cache-hit call site,
  and `covering_read`'s own cache-insert branch and RSEG's `ensure_ranges`
  reservation are now marked too (2026-09-13 second amendment below). The
  residual is the SQL boundary plus a materially larger, previously
  unenumerated class: every `ObjectAssembler`-based multi-GET reservation in
  `log_fetcher.rs` (see the second amendment), not the SQL boundary alone.
- **Idle assembly buffers.** The invariant above is stated over LIVE bytes for
  a reason: `AssemblyBuffer::drop` returns its allocation to
  `AssemblyBufferPool`'s free list, not to the allocator, so those bytes stay
  resident under none of the three ledgers. This is structural to every RLOG
  path, not to any one of them, and it is bounded separately by
  `MAX_IDLE_ASSEMBLY_BUFFERS` and `MAX_IDLE_ASSEMBLY_BYTES` per fetcher, which
  is why it is a known gap rather than an unbounded one. It matters most at the
  coverage crossover, which drops its assembler before the covering read
  reserves fresh: the reservation figure is then one object while residency is
  briefly two, until the pool hands that buffer to the next read or evicts it.
  Anything comparing `resident_t` against reserved totals, decision 4's
  acceptance assertion included, must count the pool's idle bytes on the
  resident side or it will read the difference as an accounting error. (The
  pool is gone since the 2026-09-28 ranged-read amendment below, and this gap
  with it.)

#### Amendment (2026-09-13, Refs: #1170)

<!-- amendment-applies: sections="Amendment (2026-09-06, Refs: #1254)" pointer="first 2026-09-13 amendment" -->

The 2026-09-06 amendment above marked cache hits in the whole-object funnel
(`log_fetcher.rs`/`span_fetcher.rs`, `Source::Cache`) and concluded that doing
so left the SQL boundary as the only untracked overlap. That conclusion
undercounted by one call site: `BlockRangeFetcher::covering_read`'s
single-GET branch (`log_fetcher.rs`, used both directly and by
`whole_object_bytes`'s above-threshold segmented funnel) also returns a
cache-resident buffer on a hit, and left it unmarked. That branch is now
marked too.

Marking it exposed a second, distinct gap the whole-object funnel does not
have: `covering_read`'s single-GET branch also leaves a cache **insert**
(`cached_extent` returning `live == true`, the `Source::Upstream` equivalent)
unmarked. The whole-object funnel and both `span_fetcher` call sites mark
their insert arm (the original decision-2 behavior); `covering_read` never
did. Reproduced directly: a fetch of an object above the suffix-probe window
(so the probe and the covering read land on different cache keys) and below
`max_fetch_run_bytes` (so it takes the single-GET branch) leaves
`handoff_overlap()` at `0` while the covering read's buffer is held, though
the same bytes just went to cache with the store's own eviction cap covering
them.

So after this amendment the untracked residual `d` in decision 2's `unique`
expression is the SQL cross-boundary overlap (still unmarked) **plus**
`covering_read`'s cache-insert overlap (also still unmarked), not the SQL
boundary alone. Both are the same shape as an already-marked site elsewhere
in the same file, so closing either is a mirror of existing code, not new
design; neither is done in this amendment; the reserve derivation must
account for both terms of `d`, or mark both sites, before decision 3's
`1.25 x d` sizing can be measured against a value smaller than what the
calibration run linked from decision 2 already computes. (Both were marked
by the second amendment below, which also found a fourth and larger
untracked class, so this paragraph's residual is no longer current.)

#### Amendment (2026-09-13, second pass, Refs: #1170)

<!-- amendment-applies: sections="Amendment (2026-09-06, Refs: #1254)|Amendment (2026-09-13, Refs: #1170)|3. A static carve under one number" pointer="second amendment" -->

Both sites the amendment above left open are now marked:
`covering_read`'s single-GET cache-insert branch (`log_fetcher.rs`), and a
site this ADR never enumerated at all -- RSEG's
`SegmentFetcher::ensure_ranges` (`fetcher.rs`), whose reservation covers a
`join_all`-coalesced batch of ranges that `guarded_get` routes through
`cached_get` whenever a cache is configured, on a hit or a miss alike. This
ADR's residual discussion has only ever tracked the RLOG (`log_fetcher.rs`)
and RSPAN (`span_fetcher.rs`) paths; RSEG had the identical shape of gap and
was simply never audited for it. Both fixes decide handoff from
`self.cache.is_some()` at the batch level rather than from any individual
sub-fetch's `Source`/`live` result, since `mark_handed_off` is idempotent and
whole-reservation-granularity, and every cache-eligible sub-range in such a
batch becomes cache-resident (hit or insert) whenever a cache exists at all.

Closing those two was the prompt for a full sweep of every `reserve_fetch`
call site in `ravel-query` (fetcher.rs, log_fetcher.rs, span_fetcher.rs),
grepping `reserve_fetch`, `mark_handed_off`, and the cache-`Source`/`live`
discriminant together. The result is that the residual does **not** shrink
to the SQL boundary alone: it shrinks by two sites and grows by a fourth,
previously undocumented class, which is materially larger than either fixed
site. Every `ObjectAssembler`-based multi-GET reservation in `log_fetcher.rs`
leaves `mark_handed_off` uncalled on every branch, hit or miss:

- `covering_read`'s own segmented branch (`log_fetcher.rs`, the
  `ObjectAssembler` loop past the single-GET early return): the reservation
  moves into the assembler and neither the hit nor the miss arm of its
  per-range `cached_extent` call marks it.
- `fetch_object_with_footer`'s asm-owned reservation.
- `fetch_object_v4` and the helpers it feeds (`fetch_blocks`,
  `fetch_chunk_ranges`): `fetch_chunk_ranges` and `fetch_blocks` each also
  hold their own *transient* pre-`join_all` reservation, the same shape
  `ensure_ranges` had, also unmarked.
- Inside `fetch_blocks`, a raw `cache.get`/`cache.insert` pair (the
  already-resident-from-probe branch) that never goes through
  `reserve_fetch` or a reservation at all: verified bytes are inserted into
  the cache with no ledger overlap recorded on either side, because there is
  no reservation live at that point to mark.

`ObjectAssembler` exposes no method to mark handoff on the `Reservation` it
owns, so none of these close with a one-line mirror of this round's fix; each
needs either a handoff-marking method added to `ObjectAssembler` or a
restructure of the call site. None of this is fixed in this pass -- it is
scope beyond the two sites this round closed -- and it is reported rather
than silently patched, per this repo's contradiction/bug-outside-scope rule.

So after this second amendment the untracked residual `d` in decision 2's
`unique` expression is the SQL cross-boundary overlap (still unmarked, and
outside `ravel-query`) **plus** the `ObjectAssembler`-based multi-GET class
above (also still unmarked, and larger in call-site count than either of the
two sites this round closed), not the SQL boundary alone. The reserve
derivation must account for both terms, or close the `ObjectAssembler` class,
before decision 3's `1.25 x d` sizing can be measured against a value smaller
than what the calibration run linked from decision 2 already computes. (The
2026-09-28 ranged-read amendment below closes the `ObjectAssembler` class.)

### 3. A static carve under one number

`resolve_performance_defaults` derives one `memory_budget_bytes` from the
cgroup-capped effective memory minus an overhead reserve. The caches keep
hard eviction caps carved from it (they cannot shed, so they cannot share);
the catalog's column-statistics cache is the third such carve, see the
column-statistics carve amendment below. The catalog's record caches were
the fourth (see the record-cache carve amendment below) until the
record-cache charge amendment below: they still cannot shed, so instead of a
carve they charge the shared budget only for the bytes they hold and decline
an entry that does not fit;
SQL and fetch draw from the remainder through the accountant (the catalog's
decodes draw from it as fetch, see the catalog decode charge amendment
below), with the
per-tenant ceiling as the fairness bound within it. The sum of hard caps plus
the shared remainder equals the budget by construction, and startup refuses a
flag combination whose hard caps alone exceed it (the 2026-09-07 amendment
below exempts `--disable-cache` from this refusal). On a loopback store the
fetch cache takes its own share, and `--cache-max-bytes` no longer sizes the
catalog cache: see the loopback amendment below, and the loopback share
amendment for the share's current value. A gateway derives no budget
and is not refused: see the gateway amendment below. The budget no longer
starts from all of `MemTotal` on a host without a cgroup limit: see the
available-memory amendment below.

The overhead reserve is a measured number, not a guess, and it is measured in
a calibration run that is separate from, and frozen before, the acceptance
runs, so the acceptance assertion is not circular. Calibration: parts 1, 2 and
4 landed, the budget set to unlimited so nothing is refused, the same
10-connection window; the reserve is the maximum over the window of
`ravel_process_allocator_bytes{stat="resident"}` minus the UNIQUE tracked
total, plus a 25% margin, rounded up to the next 256 MiB, and it must exceed
the `partitions x max batch bytes` exposure in decision 1. The 2026-09-07
amendment below records that the value landed as a round placeholder, not
yet this measured figure.

The unique total is not the sum of the ledgers, because the handoff rule
deliberately lets a buffer sit in two ledgers for the width of one call, and a
sum that counts those bytes twice overstates what is tracked and undersizes
the reserve. The fetch layer therefore keeps one more gauge,
`ravel_memory_handoff_overlap_bytes`: a fetch guard adds its size to it the
moment the receiving `try_grow` or cache insert succeeds and subtracts it on
its own drop, so the gauge is exactly the bytes currently in two ledgers.
`unique = cache_resident + sql_reserved + fetch_reserved - handoff_overlap`,
and the same expression is what the acceptance assertion in decision 4
subtracts.

This paragraph originally said that expression was exact by construction. It is
exact only if every overlap is marked, which the first implementation did not
achieve: see the 2026-09-06 amendment and the two 2026-09-13 amendments under
decision 2. Cache hits are now marked at
every call site, and so are `covering_read`'s cache-insert branch and RSEG's
`ensure_ranges` reservation (2026-09-13, second amendment), but two classes of
overlap remain unmarked: the SQL cross-boundary one, where the fetch guard and
the scan's `try_grow` both cover the buffer, and every `ObjectAssembler`-based
multi-GET reservation in `log_fetcher.rs` (also the second amendment), a
larger class than either site just closed. (The 2026-09-28 ranged-read
amendment below marks that class.) Until both are marked, `unique` is
an upper bound, the reserve derived from it is undersized by roughly 1.25
times their combined residual, and the calibration run must either mark them
first or measure the residual and widen the multiplier. The margin covers
allocator slack and sampling, not accounting
overlap, so it cannot be leaned on to absorb this. That value lands as a
constant in the derivation with the calibration figures in its doc comment, the
way `CACHE_MEMORY_PERCENT` carries the sweep, in a commit that precedes the
first acceptance run. The acceptance runs then use the frozen value and can
fail against it: resident above `budget + reserve` in acceptance means an
allocation that calibration did not see, which is a finding, not a recalibration.

### 4. The aggregate, visible and asserted

- `emit` logs one more line: the budget, the sum of hard caps, the shared
  remainder, and the overhead reserve, with `source=`.
- Gauges: `ravel_memory_budget_bytes`, `ravel_memory_reserved_bytes{component=
  "sql"|"fetch"}`, and `ravel_memory_handoff_overlap_bytes` (the bytes
  currently in two ledgers, so the unique tracked total is computable), beside
  the existing cache residency and allocator gauges.
- Pre-registered acceptance, same box, same tenant, same 600 s window at 10
  connections, three consecutive runs after the reserve is frozen: every
  over-budget query ends in a typed error, `ResourcesExhausted` (which is also
  what a `CeilingBreach` surfaces as: the breach is the mechanism that records
  an infallible-`grow` overshoot, and the query stream maps it to the same
  `SqlError::ResourcesExhausted` on its next poll, `executor.rs:1805-1815,
  1961-1980`) or `FetchMemoryExhausted`;
  error ratio at or below the 6 GiB arm's 3.9%; and, pointwise over every
  sample `t` of the window, `resident_t <= unique_t + frozen reserve`, which is
  `max_t(resident_t - unique_t) <= frozen reserve` with both figures from the
  SAME scrape, never a peak of one against a peak of the other, where unique
  subtracts the handoff overlap gauge; the runs set `--max-concurrent-queries`
  to the window's connection count (10) so the exposure bound is finite and
  the reserve is checked against it; and zero kernel kills attributable to a tracked ledger. A kill is
  attributable to the infallible `grow` path only if the SUM of the unchecked
  deltas in the breach records of every statement in flight at the kill (each
  statement's stream records its own `CeilingBreach`) exceeds the reserve;
  several deltas each below the reserve that add past it are exactly the
  aggregate case, and are attributed the same way. Such a kill is itself a
  finding against the reserve's sizing, recorded and re-run, not accepted. A run that survives with resident above the band has an untracked
  allocation and fails the gate.

```mermaid
flowchart TD
    M["effective memory<br/>(MemTotal capped by cgroup)"] --> R["overhead reserve<br/>(measured)"]
    M --> B["memory budget"]
    B --> C1["fetch cache cap<br/>hard, evicts, cannot shed"]
    B --> C2["catalog cache cap<br/>hard, evicts, cannot shed"]
    B --> P["shared remainder<br/>MemoryBudget accountant"]
    P --> T1["tenant A ceiling<br/>(fairness, nested)"]
    P --> T2["tenant B ceiling"]
    T1 --> S["SQL try_grow<br/>typed ResourcesExhausted"]
    P --> F["fetch reservation<br/>before join_all<br/>typed FetchMemoryExhausted"]
    S -.->|"DataFusion grow()<br/>infallible"| X["CeilingBreach<br/>typed error next poll"]
    F --> G["guard owned by<br/>assembler / FetchedRegions<br/>released on drop"]
```

### What lands where

| Part | Crates |
| --- | --- |
| `MemoryBudget`, `Reservation`, `MemoryExhausted` | new `ravel-memory` |
| Accountant adapter, process counter in `grow` overshoot | ravel-sql |
| Fetch reservations, `FetchMemoryExhausted` | ravel-query |
| Carve, startup refusal, `emit` aggregate, gauges | ravel-server |
| Docs: query-engine memory section, operations guide, flag reference | docs |

The PromQL path has no memory pool at all today (`memory.rs:167-169`); its
fetch buffers are covered by part 2 through the shared fetcher, and a PromQL
pool is out of scope here.

## Rejected alternatives

**Cache eviction under SQL pressure (the ticket's shape 1).** Wrong trigger,
wrong lever. The bytes that spike are fetch buffers, which no SQL pool sees, so
SQL pressure is not the signal that precedes the kill. The caches have no shed
API, the pool has no handle to them, and evicting an entry frees nothing while
a reader holds the `Bytes`. It could act only on `try_grow`, leaving the
infallible `grow` overshoot untouched.

**Static caps only, SQL share derived from memory minus cache ceilings (shape
3).** Pure arithmetic in the existing derivation, exactly testable, and it
brings one tenant's startup sum under 100%. It bounds nothing that was
measured: fetch bytes stay uncharged, N tenants still multiply, `grow`
overshoot is untouched. Part 3 of the decision keeps its arithmetic and adds
the accountant it lacks.

**Reserve at admission.** The unit is unknown there (constraint 2). A
worst-case reservation at admission serialises every query behind the largest
possible object; a small one arrives too late to prevent the hold-and-wait it
was meant to prevent.

**Reserve per request and release on GET completion.** Undercounts exactly at
the peak: the assembler and the retained regions own the bytes through decode
and scan (constraint 1).

**Lower concurrency under pressure instead of refusing.** Not an available
behaviour on either fetch path; `join_all` launches everything and retains
everything, and for RSEG a lower width retains the same total (constraint 3).

**Use RSS or `memory.max` as the ceiling.** Kill boundaries, not budgets;
`grow` has already allocated by the time a breach is visible (constraint 4).
The budget bounds tracked allocations and the acceptance test measures the
residual against a stated reserve. (The rejection stands; the acceptance
moved: see the host-memory gate amendment below.)

**Land #1007 first.** It bounds the whole-object path's resident size by
decoding per sub-range. The configuration that was killed at 31.1 GB routes
ranged and never reaches that path, so #1007 is worth doing and is not the
unblocker; the ticket's own correction says so.

**A PromQL memory pool in the same change.** Real gap, separate ADR.

## Consequences

Over-budget work fails with a typed error naming the component instead of the
kernel killing the process, and the process survives to answer the next query.
The startup log states one number that the operator can compare with the box.

The ranged fetch policy becomes admissible as a default candidate, because its
memory is now a charged, refused quantity rather than an unbounded one; that is
the gate ADR-1196 waits behind.

Costs, named: a new leaf crate; an atomic add and subtract on every fetch
issue and drop and on every SQL reservation; refusals on queries that used to
succeed by overshooting into headroom another component was not using. The
last is the point, and the acceptance band says how many refusals are
acceptable.

A residual the design does not remove: DataFusion's infallible `grow` can
allocate past the budget before the next poll detects it, so process survival
is guaranteed for tracked allocations and bounded, not guaranteed, for that
path, by the overhead reserve exceeding `partitions x max batch bytes`. A
budget that made that path fallible would need a DataFusion change or a
pool that lies to `resize`, which desynchronises the reservation; neither is
taken here. A host-memory gate that trips the breach on that path while it is
closed is planned: see the host-memory gate amendment below.

Report only, found while verifying: ADR-0107's 2026-09-05 amendment said the
RLOG whole-object funnel issues GETs without a permit; `fad582c7` closed
that, `docs/query-engine.md`'s "GET concurrency (ADR-1195)" section is
current, and the amendment has since been corrected to match.

## Amendment 2026-09-07 (issue #1255): decisions 3 and 4 landed

<!-- amendment-applies: sections="3. A static carve under one number" pointer="2026-09-07 amendment" -->

Decisions 3 and 4 landed in `ravel-server`. `resolve_performance_defaults`
derives `memory_budget_bytes` from cgroup-capped effective memory minus
`MEMORY_OVERHEAD_RESERVE_BYTES` (both in
`services/ravel-server/src/config.rs`); both cache carves rebase
onto it; startup refuses with a typed `MemoryBudgetExceeded` rather than
clamping when an explicit `--cache-max-bytes` pushes the two hard caps above
the budget; `emit` logs the derivation one line per figure; and `/metrics`
exposes `ravel_memory_budget_bytes`, `ravel_memory_reserved_bytes{component=
"sql"|"fetch"}`, and `ravel_memory_handoff_overlap_bytes` in every mode.

`--disable-cache` is outside the carve and outside the refusal. The process
then builds neither cache (`store::build_cache` returns `None`,
`query::build_catalog` forces the byte cache's `0` sentinel), so both hard
caps are `0`, the remainder is the whole budget, and `check_memory_budget`
returns `Ok`. Decision 3's "hard caps plus remainder equals the budget"
identity still holds; what changes is that the caps are not the two resolved
cache ceilings on that path. The refusal cannot fire on a process that holds
no cache memory, which is what keeps `--disable-cache` usable as the remedy
the caching guide names it as, and what keeps a container whose effective
memory is at or below the overhead reserve (budget `0`, caps `0`, refused by
the `>=` comparison with no flag able to satisfy it) starting as it did
before this decision landed. That is the one path allowed to run with a `0`
remainder, and `emit` WARNs on it. (Since the small-host reserve amendment
below, a derived budget under 256 MiB, including the `0` of a container at
or below its reserve, refuses with its own message unless `--disable-cache`
is set.)

Decision 1's accountant adapter is also already in place in `ravel-sql`
(`TenantMemoryAccountant::with_process_budget`, `crates/ravel-sql/src/
memory.rs`), forwarding each tenant `grow`/`try_grow`/`shrink` to the same
process-wide counter this amendment's gauges read; `SqlExecutor` and
`MetricsState` now share one `Arc<ravel_memory::MemoryBudget>` instance built
from `memory_remainder_bytes` (`ServerConfig::process_memory_budget_bytes` is
filled from it in `services/ravel-server/src/main.rs`, and `start` builds the
single `Arc` in `services/ravel-server/src/lib.rs`), so `component="sql"`
reads real reservations, not a placeholder.

One process-wide counter for every tenant means a cross-tenant cascade,
which the accountant wiring above does not state on its own: once any one
tenant's infallible `grow` (`reserve_unchecked`'s saturating add) pushes the
shared counter above `limit`, every OTHER tenant's next `try_reserve(n > 0)`
-- including a 1-byte one -- also fails, until the first tenant's `shrink`
releases enough for the counter to fall back under `limit`. This follows
directly from `reserve_unchecked` and `try_reserve`'s `reserved + n <= limit`
comparison (`crates/ravel-memory/src/lib.rs`), and it is faithful to decision
1 as designed, not a new defect introduced by landing it: decision 1
deliberately made `grow` infallible and shared the counter process-wide, and
a cascade is the necessary consequence of both choices together. A later
acceptance run (M5) must count cascade-caused `try_grow` refusals separately
from the breaching tenant's own `grow` overshoot: pooling the two into one
error-rate figure hides whether a band was blown by one tenant's breach or
by the cascade it triggered against every other tenant sharing the counter.

(See the decision 2 server amendment below: this paragraph no longer holds.)
Decision 2 has not landed in the server: `ravel-query`'s fetchers do reserve
fetch bytes and mark their cache handoffs, but each one carries a private
`MemoryBudget::unlimited` unless a caller installs a shared instance, and
`ravel-server` installs it on none of them. So nothing reserves against the
budget these gauges read, and both `component="fetch"` and
`ravel_memory_handoff_overlap_bytes` always read `0`. That is the one
piece decisions 3 and 4 depend on without providing: the fetch-side kill this
ADR opened with is not yet charged or refused by anything landed here, only
observed through the existing allocator and cache-residency gauges as before.

`MEMORY_OVERHEAD_RESERVE_BYTES` is, as landed, the round provisional 2 GiB
that its own doc comment in `services/ravel-server/src/config.rs` names a
placeholder (that comment also states the calibration rule that will
replace it), not the measured
figure decision 3 specifies and a frozen calibration run would produce.
Decision 1's aggregate
exposure bound for the infallible `grow` path, `max_concurrent_queries x
partitions x max batch bytes`, must stay under whatever reserve is in force
for that path's blast radius to stay bounded; that inequality has not been
checked, because the calibration run decision 3 specifies has not been made,
and a deployment that leaves `--max-concurrent-queries` unset carries an
unbounded left-hand side against this constant right-hand side today. Landing
decisions 3 and 4 narrows the regression this ADR opened with (the
25%-of-MemTotal cache carve, `#1395`) without yet closing the kill this ADR
analyzes: an infallible-`grow` overshoot is still bounded only by a
provisional constant, and fetch-layer memory is still uncharged until
decision 2 lands and a calibration run freezes the reserve against it. The
small-host reserve amendment below takes a quarter of effective memory capped
at the 2 GiB, so less below 8 GiB, or the memory the mode holds outside the
budget when that is more, which is above 2 GiB at an ingest ceiling above
1.75 GiB; the 2 GiB value itself is still this uncalibrated placeholder.

## Amendment 2026-09-26 (issue #1255): decision 2 reaches the server

<!-- amendment-applies: sections="Amendment (2026-09-06, Refs: #1254)|Amendment 2026-09-07 (issue #1255): decisions 3 and 4 landed" pointer="decision 2 server amendment" -->

`ravel-server` now installs the process `MemoryBudget` on the PromQL
`QueryEngine`, on the distributed `FragmentService` (both the remote-worker
path and the coordinator's local path) and on the cache warm pass, the same
`Arc` the SQL executor receives. PromQL-path RSEG and RLOG fetches therefore
reserve against it: `component="fetch"` and
`ravel_memory_handoff_overlap_bytes` read real values while a fetch is held,
and a fetch that needs more than the remaining budget fails with
`FetchMemoryExhausted`, returned as 503 (422 now: see the host-memory gate
amendment below). A refused warm fetch is skipped and logged, not a startup
failure.

Still unreserved against this budget: the RSPAN fetcher and every fetcher
`build_sql_state` constructs, which keep their private
`MemoryBudget::unlimited()` (no longer true: see the SQL fetcher amendment
below). The M5 reserve calibration (#1256) remains open.

## Amendment (2026-09-26, ADR-2023): a loopback fetch-cache share and a catalog cache sized on its own

<!-- amendment-applies: sections="3. A static carve under one number" pointer="loopback amendment" -->

Decision 3's 25% fetch-cache share stays for every deployment except one whose
store is on loopback. There the fetch cache derives at a larger share, measured
against the concurrent phase before it ships (ADR-2023, #2014). The loopback
share amendment below lowers it to 24%, under the remote 25%.
`--cache-max-bytes` bounds the fetch cache only; the catalog byte cache derives
at its own share unless `--catalog-cache-max-bytes` sets it. The refusal of a
combination whose caps exceed `memory_budget_bytes` is unchanged.

## Amendment (2026-09-28): a ranged read reserves what it holds

<!-- amendment-applies: sections="2. A fetch byte reservation at the points where the unit is known|Amendment (2026-09-06, Refs: #1254)|Amendment (2026-09-13, second pass, Refs: #1170)|3. A static carve under one number" pointer="2026-09-28 ranged-read amendment" -->
<!-- amendment-supersedes: phrase="the object size at `ObjectAssembler` construction" pointer="2026-09-28 ranged-read amendment" -->

Issue #2066 measured what decision 2's object-sized reservation stood for. As
measured in that issue's heap profile, on a tenant of roughly 16 MB log objects
read byte-minimal on S3, 2,948 MiB of the 4,011 MiB live at q29's peak sat in
the assembly buffers of about 180 ranged reads in flight across 32 partitions,
each buffer the length of the whole object however few bytes the read placed in
it. None of it was cache, and ten concurrent queries pushed the server into
swap. That profile is not in this repository: the figures above are its report,
not something a checked-in fixture reproduces.

A ranged RLOG read now holds only the regions it placed. `ObjectAssembler`
keeps each placed region as the `Bytes` it was given, at its absolute offset,
with no copy (the version-4 runs and sections are the fetched buffers
themselves; version 3's per-block split still copies each verified block out
of its run), and hands the reader a source over exactly those regions
(`ravel_logseg::SparseObject`); a read of any other range inside the object
fails typed with `LogSegError::Unplaced`. There is no object-sized buffer and no buffer pool,
so the idle-buffer gap recorded under the 2026-09-06 amendment is gone with
them. The RLOG block-range bullet of decision 2 becomes:

- Each GET that places bytes reserves its own length before it is issued: the
  suffix probe, a footer chase, each directory section or section span, and
  the tail placed for a carried footer. The version-4 chunk runs reserve their
  summed length once before the `join_all` in `fetch_chunk_ranges`, as
  before; that guard is now the durable one, because the run buffers are the
  placed regions. The version-3 `fetch_blocks` reserves the summed length of
  the blocks it places and, transiently, the summed run length, both before
  its `join_all`. A cache hit placed with no GET reserves its length before it
  is placed.
- The guards travel with the placed regions, in the assembler and then in the
  bytes it hands the reader, and release when the last clone of those bytes
  drops. A refusal is a typed `FetchMemoryExhausted` and the refused GET is
  never issued; the regions the read had already placed release as the
  assembler drops.
- The coverage crossover still drops the assembler before the covering read
  reserves the object. `covering_read`'s segmented branch keeps its
  whole-object reservation, since a covering read holds every byte, but keeps
  each sub-range as fetched instead of copying it into an object-sized buffer.

With a cache configured every placed region is offered to the cache, so every
assembler guard is marked handed off whether or not the cache admitted it,
the same convention the whole-object funnel already follows. A hit and an
admitted miss really are the cache's own entry held under both ledgers; a
value the cache refused (over its single-entry cap) and a disk-tier hit that
allocated afresh are not, so `handoff_overlap` bounds the overlap from above
rather than counting it exactly. That closes the `ObjectAssembler`-based class
the 2026-09-13 second amendment left unmarked; the SQL cross-boundary overlap
is the residual that remains.

`BlockRangeFetcher::assembly_buffer_stats` keeps its gauge with the new
meaning: `live_bytes` is the placed bytes assembled reads hold, and
`peak_live_bytes` its high-water mark. The pool counters (`allocated`,
`reused`, `zeroed_bytes`) are retired.

## Amendment (2026-09-29, issue #2086): the SQL path's fetchers reserve against the budget

<!-- amendment-applies: sections="Amendment (2026-09-06, Refs: #1254)|Amendment 2026-09-26 (issue #1255): decision 2 reaches the server" pointer="SQL fetcher amendment" -->

`build_sql_state` (`services/ravel-server/src/query.rs`) now installs the
process `MemoryBudget` on the three fetchers it builds, the RSEG metrics, RLOG
logs and RSPAN spans fetchers, the same `Arc` the SQL executor already held.
That RSPAN fetcher is the only one `ravel-server` builds, so no server fetcher
outside tests still reserves against a private unlimited budget. A SQL fetch
the budget cannot admit fails with `FetchMemoryExhausted` and answers 503
(`unavailable`) over HTTP, distinct from the SQL memory pool's own refusal,
which answers 422 (both answer 422 now: see the host-memory gate amendment
below). The tests
`a_sql_{metrics,logs,spans}_fetch_over_the_process_budget_is_refused_and_the_process_keeps_serving`
and `sql_logs_query_reserves_a_nonzero_fetch_gauge_while_the_get_is_held` in
`services/ravel-server/src/tests.rs` pin each fetcher's wiring through the
real HTTP router.

The SQL cross-boundary overlap named under decision 2 is now charged in
production. A SQL scan charges the batches it decodes to the SQL pool, which
draws on this same budget, while the fetch guard for the bytes they were
decoded from may still be live, so the two ledgers can count overlapping
bytes and `handoff_overlap` does not see it. `unique` overcounts by that
overlap; the M5 reserve calibration (#1256) has to account for it as the
decision 2 text above already requires.

## Amendment (2026-09-30): a gateway uses no memory budget

<!-- amendment-applies: sections="3. A static carve under one number" pointer="gateway amendment" -->

Decision 3 derived the budget, and refused startup against it, in every mode.
Only three modes use it. `all` and `query` build the query surface: the fetcher
cache, the SQL executor and the fetchers that reserve against the shared
accountant. `maintain` folds through the catalog, so its catalog byte cache
holds memory. `gateway` builds no query surface and runs no fold, so nothing in
it reads through either cache or reserves against the accountant, and it was
refused anyway: under a cgroup memory limit of 2 GiB or less the budget
derives to `0`, the two carves to `0`, and the `>=` comparison refused a
process that claimed none of that memory. (Under the small-host reserve
amendment below, the other modes derive a positive budget under such a limit
and start once it is a little over 341 MiB; a gateway still derives none.)

`--mode gateway` now derives no budget. `memory_budget_bytes` and the shared
remainder resolve to `u64::MAX`, the hard caps to `0`, and each cache ceiling
to its explicit flag (source `flag`) or else `0` (source `not-applicable`).
No
overhead reserve is subtracted, `check_memory_budget` does not refuse, and the
startup log prints one line saying the budget is not applicable in gateway mode
in place of the four budget figures. `ravel_memory_budget_bytes` on a gateway's
`/metrics` reads `u64::MAX`, the unlimited value, since nothing reserves there.
Every other mode derives, carves and refuses exactly as decision 3 and the
amendments above describe, with the same message.

## Amendment (2026-10-03, ADR-2414 decision B1): the per-query SQL share is the tenant's share

<!-- amendment-applies: sections="What the code does today" pointer="per-query SQL share amendment" -->
<!-- amendment-supersedes: phrase="SQL per-query 25%" pointer="per-query SQL share amendment" -->

The derived per-query SQL pool is now 50% of `MemTotal`, equal to the
per-tenant share, so a lone statement may use the tenant's whole SQL share
(`SQL_QUERY_MEMORY_PERCENT` in `services/ravel-server/src/config.rs`; 16,106,127,360
bytes each on the 30 GiB reference host). The per-query pool still nests
inside the per-tenant pool, so the per-tenant total and the 80% sum for one
tenant are unchanged. A second concurrent statement no longer has a guaranteed
quarter of memory; it gets what the first left. An explicit
`--sql-max-query-bytes` still wins: over an explicit `--sql-tenant-max-bytes`
it is clamped to that ceiling, and over a derived or fallback tenant ceiling it
raises the ceiling to match, as before. An operator who wants the earlier
split sets the flag to half the tenant ceiling, 25% of `MemTotal`. The reasoning and the measured statement that motivated it
are in ADR-2414. The derived SQL pools are now also capped by the budget's
shared remainder: see the available-memory amendment below.

## Amendment (2026-10-03, issue #2367): the budget starts from available memory

<!-- amendment-applies: sections="3. A static carve under one number|Amendment (2026-10-03, ADR-2414 decision B1): the per-query SQL share is the tenant's share" pointer="available-memory amendment" -->

**What was measured.** On the 32 GB reference host, at `v0.21.0`, ten
concurrent connections running ClickBench's statement mix got the server
OOM-killed three times in 600 s, each time at 28.86 to 28.96 GB anonymous RSS.
The full result is on issue #2367. The derived budget there was 30,756,311,040
bytes: `MemTotal` (32,903,794,688) minus the 2 GiB overhead reserve. The same
host ran two object stores (minio and the ClickBench entry's RustFS) holding
2.0 to 2.4 GB between them. The upstream ClickBench entry runs RustFS on the
host it benchmarks, so a store on the same box is a shipping configuration,
not a test artefact. Budget plus co-resident memory came to 32.8 to 33.2 GB on
a 32.9 GB host, before the kernel. Decision 3 derives the budget as if the
server were alone on the host, and on that host it was not.

**Decision.**

1. On a host with no cgroup memory limit, `memory_budget_bytes` is derived
   from what is free when the server starts:
   `min(MemTotal - RESERVE, max(floor, MemAvailable + own_rss - RESERVE))`,
   every subtraction saturating, where `RESERVE` is
   `MEMORY_OVERHEAD_RESERVE_BYTES` and `own_rss` is the server's resident set
   at the moment of derivation. The `min` is a stated rule, not a consequence
   of the arithmetic. `MemAvailable` is a kernel estimate that counts
   reclaimable page cache, and `own_rss` includes file-backed pages that the
   page cache already counts, so `MemAvailable + own_rss` can exceed
   `MemTotal`; the `min` keeps the budget at or below the old figure.
   `MemAvailable` counting page cache also means a host whose page cache is
   merely warm does not shrink the budget. Under a cgroup limit nothing
   changes: the limit is already the server's share, and memory outside the
   cgroup does not count against it. (A limit on an ancestor cgroup that other
   processes share is the exception since ADR-4714: see the cgroup chain
   amendment below.)

   The host profile must carry what this branch needs. Today it holds one
   figure, `MemTotal` already capped by the cgroup limit, with no record of
   which won. It gains the uncapped `MemTotal`, the cgroup limit when one is
   set, and `MemAvailable`. The derivation applies item 1 only when no
   cgroup limit is set, and logs which branch it took. `/proc/meminfo` is
   not cgroup-aware, so applying the `MemAvailable` term inside a container
   would size the budget from the host's free memory, which this item
   forbids.

   The floor is 1 GiB. The 2026-09-07 amendment refuses startup only when
   the hard caps reach the budget, and the derived caps are fixed shares of
   the budget (30%, or 45% on loopback), so that refusal fires only at a
   budget of exactly 0. That happens when `MemAvailable + own_rss` is at or
   below the reserve, for example when a co-resident process holds nearly
   all of the host. Any budget above 0 starts, so the floor exists to keep
   that case from being a refusal. 1 GiB rather than the smallest value
   that starts is a usability choice: a budget that can serve a small
   statement. In the case it covers, free memory is at or below the
   reserve, so it accepts up to 1 GiB of overcommit, bounded and logged,
   where a 25% floor would have accepted gigabytes. The floor sits under
   the `min`, so it never lifts the budget above `MemTotal - RESERVE`. A
   host too small to fit the reserve still derives 0 and is still refused,
   as before this amendment. (The small-host reserve amendment below scales
   the reserve under 8 GiB and lifts it to the memory held outside the
   budget; a derived budget under 256 MiB, 0 included, now
   refuses with its own message instead.) When the floor binds, the derivation logs a
   warning naming the `MemAvailable` reading and `--memory-budget-bytes` as
   the remedy.
2. `--memory-budget-bytes` sets the budget explicitly and wins over both
   derivations. It is the escape hatch for a co-resident process that starts
   after the server, which a startup reading cannot see. Its resolved value is
   logged with `source="flag"`, like every other performance flag.
3. The derived SQL pools (`sql_tenant_max_bytes` and `sql_max_query_bytes`,
   50% of `MemTotal` each since the B1 amendment) are capped at 90% of the
   budget's shared remainder after the cache carve. The fetch ledger draws
   from the same remainder, including the SQL path's own fetchers, and a
   fetch the remainder cannot admit answers 503 (the SQL fetcher amendment
   above; 422 now, see the host-memory gate amendment below). A cap at the whole remainder would let one tenant at its ceiling
   leave the fetch side nothing, so 10% stays outside the SQL ceiling. The
   10% is a minimum headroom, not a figure sized to peak fetch demand. In
   the #2367 run, fetch reservations reached 16.98 GB on their own, and SQL
   reservations 14.19 GB, and no 5 s sample showed both high at once. A fetch that arrives while
   a tenant sits at its ceiling and the remaining 10% is already reserved
   still answers 503 (422 now: see the host-memory gate amendment below).
   The cap removes the case where the fetch side has no
   headroom at all; it does not size fetch concurrency. An explicit flag is
   not capped. The derivation logs whether the cap applied,
   as `clamped` does today.

On the reference host, with `MemAvailable` at 29,922,488,320 bytes read with no
Ravel process running, the budget is about 27,775,004,672 bytes. How it carves
depends on the store, because ADR-2023 gives a loopback store a larger fetcher
cache:

| store | fetcher cache | catalog cache | shared remainder | derived SQL pools |
|---|---|---|---|---|
| real S3 (the #1248 reference passes) | 25%, about 6.94 GB | about 1.39 GB | 19,442,503,271 | 16,451,897,344, not capped (90% of the remainder is 17,498,252,943) |
| loopback (the ClickBench entry's local RustFS) | 40%, 11,110,001,868 | 1,388,750,233 | 15,276,252,571 | **13,748,627,313, capped by item 3** |

The loopback row is the case item 3 exists for: 90% of the remainder after the
larger cache carve is below 50% of `MemTotal` (the loopback share amendment
below changes this row: at 24% the cap no longer binds). Both pool values are above q33's
measured peak reservation of 10,855,811,936 bytes, so the claim of 43 of 43
statements in the stock configuration still holds by derivation on both stores.
It is re-measured stock on that host before this lands.

The loopback fetcher cache falls from 12.3 GB to 11.11 GB. ADR-2023 sized its
40% share to hold the corpus, then 11.24 GB, and 11.11 GB would not. The corpus
the entry loads is now smaller, 9,844,635,064 bytes on v0.21.0 (#1248, the
v0.21.0 fresh-box result), so the reduced share still holds it. That is a
property of the current corpus and not of the share: a corpus above about
11.1 GB, or a host with less free memory, would leave warm runs reading part of
the store again. The figures that move with this amendment are in
`docs/internal/clickbench.md`, the configuration guide, the reference runbook
and ADR-2023's sizing paragraph, which gains a pointer here.

The derived figures now depend on a `MemAvailable` reading, so two stock passes
on the same host can resolve different ceilings. A published stock result
records the `MemAvailable` reading next to the resolved `performance default
resolved` lines. Two passes compared against each other (an A/B, a regression
check) pin `--memory-budget-bytes` to one value, so the budget is not the
variable that differs between them.

**What this does not fix.** The same run measured live jemalloc allocations
at least 9.25 GB above everything the ledgers reserved, even with both cache
ceilings counted as full. No memory refusal was logged, so the accounted total
never reached its ceiling before the kernel acted. A budget that fits the host
is a floor: it removes the case where perfect accounting would still overcommit
the host. It does not bound memory the ledgers never see (narrowed, not
closed, by the host-memory gate amendment below: the gate reads host
available memory, so growth the ledgers never see can still close it).
That remains issue #2367, which stays open on attributing those allocation
sites and charging them to a ledger.

**Rejected.** Measuring co-resident processes by name (rustfs, minio) was
rejected: it is a list that is wrong on the next host. Re-deriving the budget
periodically while the server runs was also rejected: a budget that shrinks
under reservations already granted would have to revoke them, and this
decision keeps the budget fixed for the life of the process, as decision 3
does.

## Amendment (2026-10-05): the overhead reserve scales on small hosts (issue #2607)

<!-- amendment-applies: sections="Amendment 2026-09-07 (issue #1255): decisions 3 and 4 landed|Amendment (2026-09-30): a gateway uses no memory budget|Amendment (2026-10-03, issue #2367): the budget starts from available memory" pointer="small-host reserve amendment" -->

**What was found.** With default flags, `ravel-server` refused to start on
any host or container with 2 GiB of memory or less. On a t3a.small (`MemTotal`
1,912 MiB) the fixed 2 GiB reserve is more than the host has, so `MemTotal -
RESERVE` saturates to 0, the `min` of the available-memory amendment holds the
budget at 0 whatever the 1 GiB floor says, and startup refused with the
`cache_max_bytes` message, which names a flag that cannot help.

**Decision.**

1. The reserve is `max(min(MEMORY_OVERHEAD_RESERVE_BYTES, memory / 4),
   floor)`, where `memory` is what the derivation starts from: the cgroup
   limit under a cgroup memory limit, otherwise `MemTotal`. `floor` is the
   memory the process holds outside the budget, which the reserve must cover
   whatever the host's size: `NON_BUDGET_BASELINE_BYTES` (256 MiB), plus the
   resolved `--max-ingest-buffer-bytes` ceiling in a mode that holds the
   ingest buffer (`all`; a gateway holds it too but derives no budget). The
   ingest buffer is bounded by that flag and sits outside the budget, so
   without this term a quarter of a small host (478 MiB on a t3a.small) is
   less than the 512 MiB default ceiling alone. The floor wins over the
   2 GiB constant: an ingest ceiling above 1.75 GiB puts the floor above
   2 GiB, and the reserve is then the floor at every host size, so the
   budget, the ingest ceiling and the baseline fit in memory for every
   bounded ceiling. Under `0`, which leaves the buffer unbounded, the memory
   it holds cannot be accounted, and `floor` is the 2 GiB constant, so the
   reserve is 2 GiB at every host size. The 256 MiB baseline is
   uncalibrated, like the 2 GiB constant: it is a provisional allowance for
   the allocator, thread stacks and the runtime, not a measured figure.
   Every site that subtracts the reserve uses this rule: the three derived
   branches of `resolve_performance_defaults` (`derived-cgroup`,
   `derived-available` in both of its terms, and `derived`), and
   `ravel_maintain::host_memory_budget_bytes`, which `ravel-cli maintain`
   derives its merge budget from at the baseline floor alone, since it holds
   no ingest buffer. The rule is `effective_memory_overhead_reserve_bytes` in
   `crates/ravel-maintain/src/config.rs`, and the floor is
   `non_budget_floor_bytes` in `services/ravel-server/src/config.rs`; the
   2 GiB constant stays and now caps the quarter-of-memory term. The
   resolved reserve is logged as `memory_overhead_reserve_bytes` on a
   derived budget; a `--memory-budget-bytes` or fallback budget subtracts no
   reserve and does not log one.
2. At an ingest ceiling of 1.75 GiB or less (the default is 512 MiB), a
   host or container with a `MemTotal` (or cgroup memory limit) of 8 GiB or
   more is unchanged byte for byte: a quarter of 8 GiB is the 2 GiB
   constant, at or above the floor. So are the merge-target derivations at
   the default 20 GiB merge cursor budget, since below 8 GiB the host less
   its reserve is under 20 GiB either way and the merge budget is 0 in both.
   A larger ingest ceiling in `all` makes the reserve the floor at every
   size, so the budget is smaller than the fixed 2 GiB gave by the floor's
   excess over 2 GiB: a 3 GiB ceiling takes a 3.25 GiB reserve and derives a
   4,864 MiB budget on an 8 GiB host where the fixed reserve derived 6 GiB.
   That is the intended correction, not a regression: the old figure plus
   the ingest ceiling and the baseline came to 9.25 GiB. A nominal 8 GiB instance
   usually reports less: cloud providers commonly show a `MemTotal` of about
   7.6-7.8 GiB after firmware and kernel reservations, which is below the
   8 GiB line and falls on the scaled side, with its reserve about 50-100 MiB
   lower than the fixed 2 GiB.
3. A derived budget below 256 MiB (`MIN_DERIVED_MEMORY_BUDGET_BYTES`)
   refuses to start, before the hard-cap check, with its own message. It
   names `MemTotal` or the cgroup limit, the reserve taken from it, the
   resulting budget, and `--memory-budget-bytes` as the remedy, and not the
   cache caps. When the ingest term set the reserve, it also names
   `--max-ingest-buffer-bytes`, since lowering it is what leaves a larger
   budget. The smallest memory that starts is 512 MiB in `query` and
   `maintain` (the 256 MiB baseline reserve plus the 256 MiB minimum) and
   1 GiB in `all` at the default ingest ceiling (a 768 MiB reserve plus the
   minimum); in `all` it is the floor plus the minimum at any bounded
   ceiling, 3,584 MiB at a 3 GiB ceiling. An explicit
   `--memory-budget-bytes` is not held to this minimum, and neither is
   `--disable-cache`, which keeps the 2026-09-07 amendment's path for a
   container too small to cache: such a process starts and `emit` WARNs that
   the shared budget is below the minimum. A gateway derives no budget and is
   not checked.
4. The 1 GiB floor stays under the `min`, as the available-memory amendment
   states, so it still never lifts the budget above `MemTotal - RESERVE`; a
   600 MiB host in `query` derives 344 MiB (a 256 MiB reserve), not 1 GiB.

On the t3a.small (`MemTotal` 1,912 MiB), per mode, with default flags:

- `all`: the floor is 256 MiB plus the 512 MiB ingest ceiling, 768 MiB
  (805,306,368 bytes), above a quarter, so the reserve is 768 MiB and
  `MemTotal - RESERVE` is 1,144 MiB. With no cgroup limit the budget is
  `min(1,144 MiB, max(1 GiB, MemAvailable + own_rss - 768 MiB))`, between
  1 GiB and 1,144 MiB depending on what is free at startup; under a cgroup
  limit of the same size it is 1,144 MiB. At `--max-ingest-buffer-bytes
  134217728` the floor is 384 MiB and a quarter sets the reserve, as in
  `query`; at `0` the reserve is 2 GiB and the server refuses.
- `query` and `maintain`: no ingest buffer, so a quarter, 478 MiB
  (501,219,328 bytes), is above the 256 MiB baseline and sets the reserve.
  `MemTotal - RESERVE` is 1,434 MiB, and with no cgroup limit the budget is
  between 1 GiB and 1,434 MiB.
- `gateway`: no budget is derived and nothing is reserved.

At the 1 GiB floor the fetcher cache is 256 MiB, the catalog cache
53,687,091 bytes, and the shared remainder 751,619,277 bytes, in every mode
that derives a budget.

The zero-budget arm of the `cache_max_bytes` refusal is now reached only by
an explicit `--memory-budget-bytes 0`, and its message says so.

The 2 GiB constant is still the uncalibrated placeholder the 2026-09-07
amendment describes, and neither a quarter of memory nor the 256 MiB baseline
is more measured than it is. Decision 3's calibration run replaces all three;
until then, a small host's reserve is a proportion chosen so the budget is
positive, held at or above the memory it must cover outside the budget, not a figure
shown to cover the allocator and stacks on that host.

## Amendment (2026-10-09, #2633): an aggregate's shrink can be held

<!-- amendment-applies: sections="1. `MemoryBudget`, a process-wide accountant" pointer="aggregate hold amendment" -->

The decision says `TenantDelegatingPool` forwards every DataFusion `grow`,
`try_grow` and `shrink` to the counters 1:1. One shrink is no longer
forwarded at once: a `GroupedHashAggregateStream[..]` consumer that cannot
spill keeps its shrunk bytes charged until it unregisters, and its next
grow draws on them before charging anything new. The bytes stay counted in
every query, tenant and process figure the whole time, so the budgets never
read lower than what is live; they can read higher, by at most the
aggregate's own peak reservation, from its first shrink until its stream is
dropped. ADR-0102's aggregate hold amendment records why `can_spill`
selects it. The DataFusion 55.2 hold amendment below narrows which consumers
carry that name.

## Amendment (2026-10-10, #2720): on DataFusion 55.2 the hold covers only the legacy aggregate stream

<!-- amendment-applies: sections="1. `MemoryBudget`, a process-wide accountant|Amendment (2026-10-09, #2633): an aggregate's shrink can be held" pointer="DataFusion 55.2 hold amendment" -->

DataFusion 55.2 runs most grouped aggregates on migrated streams that keep
an emitted batch reserved until the last `batch_size` slice is cut from it
and register consumers under other names, so `TenantDelegatingPool`
forwards their `grow`, `try_grow` and `shrink` to the counters 1:1, as
decision 1 states. (The last-release hold amendment below corrects this:
the migrated final and single-stage streams resize their reservation to
zero as they return the last slice, and the pool holds that shrink.) The
held shrink of the #2633 amendment now arises only
from the legacy `GroupedHashAggregateStream`, which DataFusion 55.2 still
runs for the shapes `AggregateExec::execute_typed` has not migrated and
marks unable to spill (a single-stage aggregate with a limit or over ordered
input, or a partial-reduce stage under a finite pool); for those, the
budgets can still read above what is live, by the same bound. ADR-0102's DataFusion 55.2
hold amendment lists the shapes and the test that pins both halves. The
exception goes away when Ravel runs a DataFusion release whose
`execute_typed` no longer falls back to the legacy stream
(apache/datafusion#25902).

## Amendment (2026-10-11, ADR-2633): a host-memory gate in front of the budget

<!-- amendment-applies: sections="Constraints a governor has to satisfy|Rejected alternatives|Consequences|Amendment 2026-09-26 (issue #1255): decision 2 reaches the server|Amendment (2026-09-29, issue #2086): the SQL path's fetchers reserve against the budget|Amendment (2026-10-03, issue #2367): the budget starts from available memory" pointer="host-memory gate amendment" -->
<!-- amendment-supersedes: phrase="returned as 503" pointer="host-memory gate amendment" -->
<!-- amendment-supersedes: phrase="answers 503 (`unavailable`) over HTTP" pointer="host-memory gate amendment" -->
<!-- amendment-supersedes: phrase="a fetch the remainder cannot admit answers 503" pointer="host-memory gate amendment" -->
<!-- amendment-supersedes: phrase="still answers 503" pointer="host-memory gate amendment" -->

ADR-2633 (as amended 2026-10-11, #2806 and #2838) adds a gate that samples
the host's available memory (`MemAvailable`, and under a finite cgroup memory
limit the smaller of that and the cgroup's headroom) every 100 ms
(`--memory-gate-interval-ms`), forces a jemalloc purge while the reading is
below a purge floor (`--memory-gate-purge-available-bytes`, default the
smaller of twice the close floor and a quarter of host memory, at most once
per 5 s, `--memory-gate-purge-min-interval-ms`), and closes once
`--memory-gate-close-after-samples` consecutive readings (default 3) are
below a close floor (`--memory-gate-min-available-bytes`, default
`min(max(512 MiB, 2 % of host memory), host memory / 8)`), until one reading
is back at or above it. The gate decides on host available memory, not on
the process's resident size: `stats.resident` is still read, exported and
acted on by the purge, and decides nothing. The mark at 70 % of
`--memory-budget-bytes` that ADR-2633 first accepted, and its
`--memory-gate-high-water-percent` flag, were superseded by its #2806
amendment before any release carried them. The gate is off in `gateway`
mode, with a fallback-sized budget, in a build whose allocator is not
jemalloc, when `MemAvailable` or `MemTotal` cannot be read, and under
`--disable-memory-gate`.

A closed gate refuses every `MemoryBudget::try_reserve` of more than zero
bytes with the budget's typed error and the `HostMemory` cause, counted on
`ravel_memory_gate_refusals_total{site="reserve"}` apart from the ledger's
own refusals on `ravel_memory_budget_refusals_total`. That covers decision
2's fetch reservations, the SQL pool's fallible `try_grow` and the catalog
decode charge. ADR-2633 task 3 (#2731) is pending: it adds a bounded
admission wait on a closed gate (`--memory-gate-wait-ms` is resolved and
stamped, not yet read) and has the infallible `grow` path trip its breach
while the gate is closed, which is what would narrow the residual the
Consequences name. Until it lands a closed gate refuses a reservation at
once, `grow` still reserves unchecked, and the `admission` and `grow` sites
of the gate counter and the `grow` site of the budget counter read 0 (the
budget counter has no `admission` site).

Constraint 4 and the rejected "RSS as the ceiling" alternative stand for the
ceiling itself: the gate is a bound under the kill boundary, not a ceiling.
The acceptance is ADR-2633's criteria (a) to (d) of its #2806 amendment: the
ClickBench concurrent error ratio at most 0.10 on a stock c6a.4xlarge (re-run
under the #2838 amendment's own bars), q33 to q35 answering on a warm server,
no process killed at a 27 GB budget on a 32 GB host with the gate's refusals
carrying the host-memory cause, and purges bounded by the minimum interval;
peak VmRSS is a reported figure beside them, not a band. The available-memory
amendment's "What this does not fix" is partly superseded: the purge returns
retained memory the ledgers never see, and the gate refuses reservations while
host available memory is low whatever holds it. Attributing and charging the
live part stays open (#2367).

Every `FetchMemoryExhausted` and every `CatalogError::MemoryExhausted`,
accounted or gate, answers 422, not 503 (ADR-2633 section 5, landed by task 4,
#2732): over the SQL and PromQL HTTP APIs as 422 `execution`, and on Flight
SQL as `FailedPrecondition`, the status the SQL pool's own refusal takes, with
the budget's own message. This retires the 503 in decision 2's server
amendment, the SQL fetcher amendment, and both 503 sentences in the
available-memory amendment's decision 3. Out of scope and unchanged: a DDL
`LOCATION` snapshot whose footer read the budget refuses still answers 503
when that read alone fits the budget's limit, and 422 when it does not
(`DdlExecuteError::Snapshot` in `crates/ravel-sql/src/ddl.rs`, #2840).

## Amendment (2026-10-12, ADR-2023 issue #2683 amendment): the loopback fetch-cache share is 24%

<!-- amendment-applies: sections="3. A static carve under one number|Amendment (2026-09-26, ADR-2023): a loopback fetch-cache share and a catalog cache sized on its own|Amendment (2026-10-03, issue #2367): the budget starts from available memory" pointer="loopback share amendment" -->

This is the loopback share amendment. ADR-2023's issue #2683 amendment lowers
the loopback fetch-cache share from 40% to 24% of `memory_budget_bytes`, one
point under decision 3's 25% remote share, which is unchanged. A loopback
store's remainder is therefore one point larger than a remote store's, not 15
points smaller, and the 90% remainder cap on the derived SQL pools no longer
binds there on the reference box: the remainder is 19,720,253,318 bytes, its
90% is 17,748,227,986, and both pools stay at 16,451,897,344.

The loopback fetcher cache on that box falls to 6,666,001,121 bytes, which
no longer holds the 9,844,635,064-byte corpus the available-memory amendment
sized the 40% share against. A 7 GB cache, 23.8% of a 29.4 GB budget,
measured the same hot sum as the 40% share (59.92 s against 59.90 s,
ADR-2023's issue #2683 amendment), so on that corpus the set the warm runs
re-read fit in 7 GB; 6.67 GB itself was not measured.

## Amendment (2026-10-22, issue #3200): the operator pins the query budget below the pod's memory limit

<!-- amendment-applies: none reason="adds an operator decision on top of the available-memory and small-host reserve amendments; every server rule they state stands as written and no earlier wording is retired" -->

**What was found.** Under concurrent SQL a query process can exceed its
budget by about the budget's own size. The #3181 heap profiles (readout:
https://github.com/NOFireAI/ravel/issues/3181#issuecomment-6340826606) found
up to 12.7 GB of live DataFusion aggregation state and `ravel_sql::logs_scan`
dictionary arrays that the budget never charges, at a 24 GiB budget with ten
connections. Allocator-retained pages come on top of that (ADR-2633, below),
and PR #3194 put both figures in the configuration guide.

A larger pod limit does not help on its own. The operator rendered no
`--memory-budget-bytes`, so under a cgroup limit the server derives the budget
as the limit minus the reserve (`derived-cgroup`, available-memory amendment
item 1, with the reserve of the small-host reserve amendment). Raising the
limit raises the budget with it, by the whole increase from 8 GiB up and by
three quarters of it below, and leaves the slack at the reserve: a quarter
of the limit below 8 GiB, 2 GiB from 8 GiB up. The
uncharged state grows with the budget, so no limit is large enough while the
budget derives from it. The operator also had no way to set the budget:
`--memory-budget-bytes` has no `env =` binding, and the RavelCluster CRD has
no per-tier args field.

**Decision.**

1. `spec.query.memoryBudgetBytes` (optional, bytes, minimum 1) renders
   `--memory-budget-bytes <value>` on the query container and nowhere else.
   Unset, the query Deployment renders byte for byte as before. The gateway
   claims no budget (gateway amendment). Maintain gets no field: #3181
   profiled the query path, so maintain's uncharged state is unmeasured, not
   cleared.
2. With the field set, the operator compares the query container's
   `resources.limits.memory` with two figures. `held` is what `--mode query`
   keeps outside the budget: `NON_BUDGET_BASELINE_BYTES`, 256 MiB, which
   `non_budget_floor_bytes` returns in a mode that holds no ingest buffer
   (small-host reserve amendment). `headroom` is memory for what the budget
   does not charge.
   - **A hard floor that refuses.** No limit, a limit that does not parse as
     a Kubernetes quantity, or a limit below `budget + held` is refused. Such a
     pod cannot hold the budget and the baseline even if every allocation were
     charged. The operator does not apply the query Deployment: a running one
     stays exactly as it is and none is created. It reports `Degraded` with
     reason `QueryMemoryBudgetExceedsLimit` (`QueryMemoryLimitUnparseable`
     for a limit that does not parse), naming the field, the limit, the
     budget and `held`. Gateway and maintain keep reconciling.
   - **A reported, overridable headroom that does not refuse.** A limit at
     or above the floor but below `budget + held + headroom` still renders
     and rolls the query Deployment, and reports `Degraded` with reason
     `QueryMemoryHeadroomLow`, giving the limit, `budget + held` and the
     headroom, and naming `spec.query.memoryHeadroomBytes` as the override.
     The headroom is an estimate from one workload, not a floor the pod
     provably needs, so it reports rather than refuses, like an incomplete
     `distributedQuery` block. A deployment that measured less sets
     `memoryHeadroomBytes`, which replaces the default.
3. The default headroom is one function in the operator
   (`default_query_memory_headroom`), so it changes in one place. It is
   provisional:

   `headroom(B) = ceil(0.53 * B) + ceil(min(B, 8 GiB) * 6.6 / 8)`

   - The SQL state term is from #3181: up to 12.7 GB uncharged at a
     24 GiB budget with ten connections. 0.53 is 12.7 divided by 24, a GB
     figure over a GiB budget; in bytes the measured ratio is 0.49, so the
     term is about 7.5% above it. It assumes the uncharged state scales
     linearly with the budget, which was measured at one budget and one
     concurrency.
   - The retention term is from ADR-2633's Context, measured at an 8 GB
     budget with ten connections over 20 ClickBench files. Peak retention
     (jemalloc `resident` minus `allocated`) was 2.54 to 6.54 GB across the
     six runs under "What was measured" and 6.00 and 6.63 GB in the two runs
     with the aggregate hold. Retention follows allocator churn, not the
     budget value, so from 8 GiB up the term stays at that upper bound,
     6.6 GiB (7,086,696,039 bytes, just above the 6.63 GB measured).
   - Below 8 GiB the retention term scales down with the budget, at 6.6/8
     of it. Retained pages are freed allocations the allocator keeps, so they
     cannot exceed what the process allocated at its peak, and a smaller
     budget bounds that peak lower. The linear scaling itself is
     unmeasured: no profile exists below an 8 GB budget. A small-budget
     cluster should measure its own peak resident set under its own
     concurrency and set `memoryHeadroomBytes` from it.
   - C-library allocations, the third uncharged source the configuration
     guide names, are in neither term.

   The default is 2,182,380,259 bytes at a 1.5 GiB budget and
   20,744,692,041 bytes at 24 GiB, the configuration guide's "about 20 GB".
   It is a workaround for #3181. When 0.26 charges the SQL state to the
   budget, the SQL term drops and the default changes here and in the
   operator function.
4. The stg-1 query pods (NOFireAI/engineering#1834) are the worked example:
   budget 1.5 GiB (1,610,612,736), limit 3.5 Gi (3,758,096,384), request
   2 Gi. The floor is 1,879,048,192 bytes and the limit clears it, so the
   Deployment rolls. Floor plus the default headroom is 4,061,428,451 bytes,
   above the limit, so the cluster reports `QueryMemoryHeadroomLow`: the pod
   has 1.75 GiB above the floor where the default asks for about 2.03 GiB.
   With a derived budget at the old 2 Gi limit the slack was 512 MiB.

**Ranking.** A pass reports one `Degraded` entry. The refusal ranks below a
missing audit-token key and a missing distributed-query Secret, whose query
pods could not start at all, and above a withheld maintain Deployment, since
it holds back the Deployment that serves reads. The headroom report ranks
last, below a router render error: every other reason describes something
not running as the spec asks, while a cluster with low headroom runs exactly
as asked.

**Rejected.** A per-tier `extraArgs` field (NOFireAI/engineering#1846) would
pin the budget but give the operator nothing to check the limit against.
Refusing on the headroom as well as the floor was rejected: the headroom is
measured on one workload and partly extrapolated, and a refusal there would
block a cluster whose own measurement shows it is safe.

## Amendment (2026-10-23, #3181): the migrated final and single-stage streams' last release is held

<!-- amendment-applies: sections="1. `MemoryBudget`, a process-wide accountant|Amendment (2026-10-10, #2720): on DataFusion 55.2 the hold covers only the legacy aggregate stream" pointer="last-release hold amendment" -->

The DataFusion 55.2 hold amendment says the migrated streams keep an
emitted batch reserved until the last `batch_size` slice is cut from it.
They keep it reserved while they cut slices, but `FinalHashAggregateStream`
and `SingleHashAggregateStream` resize their reservation to zero as they
return the last slice, and that slice still points into the whole
materialized output (`datafusion-physical-plan` 55.2,
`aggregates/hash_stream.rs` and `aggregates/single_stream.rs`, the
`ProducingOutput` handler). A trace measured on #3181 (comment 6361507509)
read 124 MiB live with 0 reserved.

`TenantDelegatingPool` now holds that shrink for a consumer named
`FinalHashAggregateStream[..]` or `SingleHashAggregateStream[..]` that
cannot spill, when the reservation's size after the shrink is zero.
`MemoryReservation` lowers its own size before it calls the pool, so a zero
there marks the last release. A shrink that leaves the reservation above
zero is released at once, as before, and the legacy stream's hold is
unchanged. The held bytes are released when the consumer unregisters, as
the legacy hold's are, so cancellation still returns every byte; until then
the budgets can read above what is live by at most the stream's own peak
reservation. A consumer that can spill is not held, for the reason
ADR-0102's aggregate hold amendment gives. The ordered and partial-reduce
amendment below says why the ordered partial and partial-reduce streams,
which also shrink to zero, are not selected.

The unit tests in `crates/ravel-sql/src/memory.rs`
(`a_final_aggregate_shrink_to_zero_is_held_until_it_unregisters`,
`a_spillable_final_aggregate_releases_its_last_shrink` and
`a_non_aggregate_unspillable_consumer_releases_its_last_shrink`) pin the
selection, and `the_last_emitted_slice_stays_reserved_until_it_is_dropped`
in `crates/ravel-sql/tests/aggregate_emit_reservation.rs` pins it through
the production pool: after a `GROUP BY` planned with a final aggregate has
returned its last batch, the pool still reserves at least that batch's
bytes, and it returns to zero once the batch and the stream drop.

## Amendment (2026-10-23, #3181): the migrated aggregate streams are charged ahead of what they ask for

<!-- amendment-applies: sections="1. `MemoryBudget`, a process-wide accountant" pointer="reserve-ahead amendment" -->

Decision 1 has `TenantDelegatingPool` forward every DataFusion `grow`,
`try_grow` and `shrink` to the tenant and process counters 1:1, so process
bytes track SQL bytes exactly. DataFusion 55.2's migrated hash aggregate
streams grow their reservation only after `aggregate_batch` has already
grown the group table and the accumulator `Vec`s, and ask for less than
those allocations hold, so a 1:1 forward leaves the doubling in flight on no
ledger. In `crates/ravel-sql/tests/group_by_reservation_lag.rs` the
32-partition string-key `COUNT(*)` row's live bytes led the pool's reserved
figure by 84.6-94.7 MiB in five runs on DataFusion 54.1, and led reserved
plus envelope by 5.8-12.2 MiB in three runs on DataFusion 55.2 with the
factor and the envelope on (`AggregateReserveAhead::WITH_ENVELOPE`).
(The layout envelope amendment below removes `WITH_ENVELOPE`, sizes the
envelope from the plan's layout and turns it on in the default.)

For consumers named `PartialHashAggregateStream[..]`,
`FinalHashAggregateStream[..]` or `SingleHashAggregateStream[..]`, the pool
now forwards two things that differ from decision 1
(`AggregateReserveAhead` in `crates/ravel-sql/src/memory.rs`, set by
`SqlConfig::aggregate_reserve_ahead`):

- Every grow and shrink is charged at `undercount_factor` (default 1.25)
  times the bytes asked, on the query, tenant and process counters alike, so
  those three still move together and still roll back together.
- While a consumer builds, until its first shrink, it can carry an envelope
  for its next doubling. The envelope is available and off by default:
  `AggregateReserveAhead::DEFAULT` sets both envelope terms to 0, so no
  envelope is charged and `sql_memory_aggregate_envelope_bytes()` stays 0,
  until the envelope is sized from each stream's layout (#3181; at
  multiplier 5 and 32 partitions a ClickBench q33 run would be charged about
  21.1 GB against an 18.3 GB process remainder and refused).
  (The layout envelope amendment below replaces the two sentences around this one.)
  `AggregateReserveAhead::WITH_ENVELOPE` carries the designed envelope: `envelope_size_factor x S` (2.43) while its
  asked size `S` is under 8 MiB, else the smaller of that and
  `envelope_multiplier x J_max` (5), where `J_max` is its largest
  single grow. The next block of whichever structure doubles next is at most
  4 x `J_max` (a `Vec` realloc that moves) or 4.86 x `J_max` (a hashbrown
  rehash with the old table live). Only the `W` largest envelopes charged
  to one `MemoryBudget` are reserved, on that process counter alone, where
  `W` is `min(available_parallelism, SQL partition count)` of the first pool
  that reserves an envelope on it: at most that many streams run
  `aggregate_batch` at once. The envelope is in no query or tenant figure,
  so the process counter now reads above the sum of the tenant counters by
  the envelope bytes, which `ravel_sql::sql_memory_aggregate_envelope_bytes()`
  returns.

With the envelope on, a checked grow moves the envelope first: a doubling the process budget
cannot hold is refused as `ResourcesExhausted` before any counter is charged
for it, and a charge the query or tenant ceiling then refuses puts the
envelope back. The envelope is released at the consumer's first shrink, when
it unregisters, and when its pool drops. `AggregateReserveAhead::OFF`
restores decision 1's 1:1 forwarding for every consumer; a value that fails
`AggregateReserveAhead::validate` is replaced by the default with a warning.
The legacy `GroupedHashAggregateStream` and every other consumer are
forwarded as before.

The unit tests in `crates/ravel-sql/src/memory.rs` pin the arithmetic and
the ledgers: `the_default_charges_the_factor_and_no_envelope` for the
default, and, under `WITH_ENVELOPE` (renamed and re-pinned by the layout envelope amendment below),
`the_envelope_is_five_times_the_largest_step_and_covers_both_doublings`,
`a_consumer_under_eight_mebibytes_carries_the_size_bound`,
`only_the_w_largest_envelopes_in_the_process_are_on_the_budget`,
`a_doubling_that_does_not_fit_the_budget_is_refused_before_it_is_made`,
`the_envelope_is_released_at_the_first_shrink_and_at_unregister`,
`a_pool_dropped_mid_build_releases_its_envelopes`; and
`the_opt_out_charges_every_consumer_one_to_one`. The ignored matrix in
`crates/ravel-sql/tests/group_by_reservation_lag.rs` runs under
`WITH_ENVELOPE` (the default, since the layout envelope amendment below) and measures what is left:
the gap between live bytes and the pool's reserved figure plus the envelope.

## Amendment (2026-10-24, #3181): the ordered partial and partial-reduce streams are outside the last-release hold

<!-- amendment-applies: sections="Amendment (2026-10-23, #3181): the migrated final and single-stage streams' last release is held" pointer="ordered and partial-reduce amendment" -->

The last-release hold selects the final and single-stage streams only.
`OrderedPartialAggregateStream` also drops its table and resizes to zero
before it emits its last batch, and is not held because its state is
bounded to the groups still open under the input order and its output feeds
an exchange that reserves what it buffers. `PartialReduceHashAggregateStream`
also resizes to zero, and is not held because it never runs under Ravel:
`should_use_partial_reduce_hash_stream` (`datafusion-physical-plan` 55.2,
`aggregates/mod.rs`) returns false for any pool whose `memory_limit` is
`MemoryLimit::Finite`, which `TenantDelegatingPool` always reports.

## Amendment (2026-10-24, #3181): the aggregate envelope is sized from the plan's layout and on by default

<!-- amendment-applies: sections="Amendment (2026-10-23, #3181): the migrated aggregate streams are charged ahead of what they ask for" pointer="layout envelope amendment" -->
<!-- amendment-supersedes: phrase="WITH_ENVELOPE" pointer="layout envelope amendment" -->

The reserve-ahead amendment's envelope was `5 x J_max`, which charged a
ClickBench q33 run at 32 partitions about 21.1 GB against an 18.3 GB process
remainder, so it shipped off by default. It is now sized from each stream's
layout and `AggregateReserveAhead::DEFAULT` carries it (factor 1.25, table
multipliers 5.0 and 4.9, `Vec` multiplier 2.1, size factor 2.43, unknown
layout multiplier 5.0). The `WITH_ENVELOPE` constant is removed;
`AggregateReserveAhead::OFF` still forwards every consumer one to one with
no envelope.

`AggregateProfileRule` in `crates/ravel-sql/src/memory.rs` calls
`plan_aggregate_profile` on the physical plan and sets the result on the
query's `TenantDelegatingPool`. It is the last physical optimizer rule of
every session `build_session_with_tables` builds, so it reads the plan that
runs, and every path that plans through such a session gets a profile
before execution: the SQL and Flight SQL executor, EXPLAIN ANALYZE, and the
ES|QL `FROM` and `ROW` paths, the last of which collects a `DataFrame`
without going through the executor. A profile is either
a layout, `(entry_size, W, w_max)`, or Unknown. `entry_size` is the group
table's bytes per bucket: 16 for primitive and multi-column keys, 32 for a
single string-view key. `W` is the per-group bytes of every structure that
grows with the group count (the key column, its views, each accumulator
state), and `w_max` the widest single one. A plan with several aggregates
takes Unknown if any is Unknown, else the layout with the largest
`w_max / W`. A group-values or accumulator type the derivation does not
recognise is Unknown.

Each grow is matched against its own size, within 3%, to a table step
`7/8 x 2^k x entry_size` or a `Vec` step `2^k x W`; the pool keeps the
largest of each, `J_t` and `J_v`. The groups only grow while a stream
builds, so a per-batch grow that lands on a low rung is not its next step
and does not lower the envelope. A building stream's envelope, at asked size
`S`, is `2.43 x S` while `S` is under 8 MiB, else
`min(2.43 x S, max(m_t x J_t, 2.1 x J_v x (1 + w_max / W)))`, with `m_t`
5.0 for 16-byte entries and 4.9 for 32-byte ones. The table term covers a
rehash with the old table live; the `Vec` term covers every state `Vec`
reallocating once with the widest still in flight. A stream with an Unknown
profile, no profile, or no matched step falls back to `5 x J_max`. A layout
reported by capacity takes a third bound (see the capacity share amendment
below). Which
envelopes are reserved is unchanged: the largest
`min(available_parallelism, SQL partition count)` in the process.

The unit tests in `crates/ravel-sql/src/memory.rs` pin the arithmetic:
`the_q33_series_classify_to_two_chains_and_the_envelope_is_the_larger_next_block`,
`an_unknown_profile_falls_back_to_five_times_the_largest_step`,
`a_delta_that_matches_both_ladders_takes_the_larger_multiplier`,
`a_delta_off_both_ladders_by_more_than_three_percent_is_not_a_step`,
`a_low_rung_grow_does_not_shrink_the_envelope`,
`the_default_charges_the_factor_and_carries_the_envelope` and
`a_reserve_ahead_with_no_envelope_terms_charges_the_factor_alone`; the tests
listed in the reserve-ahead amendment now run under the default.
`the_aggregate_profile_of_the_six_measured_statements` in
`crates/ravel-sql/src/executor.rs` pins the profile derived from six
ClickBench statements' plans, and
`the_esql_path_installs_the_aggregate_profile` and
`the_esql_row_path_installs_the_aggregate_profile` there pin that both
ES|QL paths set it. `the_aggregate_profile_rule_is_the_last_physical_optimizer_rule`
in `crates/ravel-sql/src/session.rs` pins the rule's place. The ignored matrix in
`crates/ravel-sql/tests/group_by_reservation_lag.rs` sets the derived
profile the same way and samples every row at 1 ms.

That matrix does not meet #3181's 16 MiB bar on the gap between live bytes
and reserved plus envelope. In four `--release` runs on a 16 vCPU amd64
host, the unreserved part of the q33-shaped row's largest build-phase live
step stayed under the envelope held at that sample, but 6 to 9 of the 14
Ravel rows read over 16 MiB in each run: in the emit phase (the q33-shaped
row read 271 to 916 MiB, a stream's materialized output and not something
the envelope covers), and in the build phase of the 8-partition string-key
rows (up to 80.0 MiB). One run of the matrix on the reserve-ahead
amendment's code and sampler, `5 x J_max` included, read over 16 MiB on 8
of its 14 Ravel rows on that host.

## Amendment (2026-10-24, #3181): the aggregate envelope is bounded by its capacity share

<!-- amendment-applies: sections="Amendment (2026-10-24, #3181): the aggregate envelope is sized from the plan's layout and on by default" pointer="capacity share amendment" -->

q33's two ladders are one set: its table steps are `14 x 2^k` and its `Vec`
steps, with `W` 56, are `56 x 2^j = 14 x 2^(j + 2)`. Every grow matches
both, `J_t = J_v = J_max`, and the layout envelope reads
`max(5 x J_max, 2.1 x J_max x 72 / 56) = 5 x J_max`, the same envelope that
refused serial q33 at 32 partitions.

A layout now carries `capacity_accounted`, true when the group table and
every `Vec` in `W` report their bytes by capacity: DataFusion 55.2's
primitive single-key and multi-column group values (string-view columns
included) and every accumulator the derivation classifies. The single
string-view key map reports its views by length and is false. For such a
layout, with `g` groups, entry size `s`, table capacity `C_t` and asked size
`S`: the table holds between `g` and `2g` entries and reports between
`s x (C_t - 12)` and `s x C_t` (`insert_accounted` bumps by 16 entries into
a table that becomes 28, then by the capacity); every `Vec` holds between
`g` and `2g` groups, so the `Vec` family reports between `W x g` and
`2W x g`. With the table and the `Vec`s inside `S`, the next table block,
twice its `8/7 x C_t` buckets at `s + 1` bytes plus a 16-byte control tail,
is at most `16/7 x (s + 1) x (2S / (W + 2s) + 12) + 16`, and the next `Vec`
transient at most `(S + 12s) x 2(W + w_max) / (2W + s)`. The larger of the
two is the share bound, and a building stream's envelope from 8 MiB is
`min(2.43 x S, ladder bound, share bound)`. The size bound under 8 MiB, the
`5 x J_max` fallback for an Unknown profile, and the ladder bound for a
layout not reported by capacity are unchanged. `S` is the asked size, not
the charged `1.25 x S`. For q33 the share bound is `1.125 x (S + 192)`.
These q33 figures are for a `W` of 56; the q33 width amendment restates
them for the 65 that #3838 made it, and the eight-byte sum amendment
returns q33 to 56 and to these figures.

The `Vec` term takes the `Vec` that moves to hold at most `A_v / W` groups,
which holds while one batch adds fewer than `S x s / ((2W + s)(W + s))`
groups: for q33 about `S / 576`, 14,563 groups at 8 MiB. A layout with a
wider `W` near 8 MiB can add a batch past that, and its `Vec` term can then
fall short by up to `(W + w_max)` bytes per excess group. Group-sized
memory outside `W` is not in the bound: hashbrown control bytes and empty
buckets past the counted entries (covered for the next block by the table
term), a nullable key's or `SUM`'s validity bitmap (about one bit per group,
its next block left to the slack), and the collision lists of the
multi-column map.

`the_q33_layout_with_coinciding_ladders_takes_the_capacity_share_bound`,
`a_view_key_layout_does_not_take_the_capacity_share_bound` and
`the_share_bound_reads_asked_not_charged_bytes` in
`crates/ravel-sql/src/memory.rs` pin the bound, its scope, and its input;
`the_aggregate_profile_of_the_six_measured_statements` in
`crates/ravel-sql/src/executor.rs` pins `capacity_accounted` for q33, q19
and q17 (true) and q34, q35 and q14 (false).

## Amendment (2026-10-25, issue #3244): the column-statistics cache is the third hard carve

<!-- amendment-applies: sections="3. A static carve under one number" pointer="column-statistics carve amendment" -->

This is the column-statistics carve amendment. The catalog's
`ColumnStatsCache`, which holds decoded `.cstat` statistics (ADR-1413), was
sized by the catalog's fixed 64 MiB default and sat outside the budget. It is
now the third hard carve beside the fetcher and catalog caches:
`COLUMN_STATS_CACHE_MEMORY_PERCENT` is 2, and the server derives
`column_stats_cache_max_bytes` as 2% of `memory_budget_bytes`, which is
601,295,421 bytes on the reference budget of 30,064,771,072. The share does
not change on a loopback store. `--column-stats-cache-max-bytes` overrides
it, a gateway resolves it to 0, and a host whose memory cannot be read
falls back to the catalog's 64 MiB default, as the other two caches fall
back to theirs.

The cap is a term of `memory_hard_caps_bytes` and so comes out of the
remainder, and the startup refusal counts it with the other two caps,
naming each figure and its flag. The refusal's exemptions are unchanged:
`--disable-cache` builds none of the three caches, hands the catalog a
column-statistics cap of 0 and charges no ceiling, and a gateway derives no
budget. The column-statistics cache has no disk tier, so it does not enter
the SQL spill path's read-cache figure, which bounds that tier.

The share is 2 because it admits the largest single entry measured today.
Until ADR-1413's per-part entries land, the cache holds one decoded entry
per (tenant, signal, query window hour bounds), so one tenant queried over
several distinct windows holds one whole-tenant-sized entry per window, and
an entry larger than the cap is served but not cached, so every query
reads and decodes the whole `.cstat` object again. The whole-tenant entry
on the reference host was 266,736,092 bytes (measured 2026-10-25, issue
#3244 comment 6397066052); 2% of the reference budget is 601,295,421 bytes
and holds two such entries, so two concurrent windows over that tenant stay
cached and a third evicts the least recently used. 2% of the
available-memory budget on the same host, 27,775,004,672 bytes, is
555,500,093 and also holds two. 1%, about 278 to 301 MB on those budgets,
would leave the entry less than 13% of headroom to grow. Once per-part entries land (issue #3244 plan step 2), an
entry is one part's statistics rather than a tenant's, and the share is
expected to be slack rather than the bound that decides what is cached.

`column_stats_cache_derives_two_percent_of_the_reference_budget`,
`hard_caps_are_the_exact_sum_of_the_three_caches` and
`startup_refuses_when_the_column_stats_cap_reaches_the_budget` in
`services/ravel-server/src/config.rs`, and
`build_catalog_for_server_applies_the_column_stats_cache_cap` in
`services/ravel-server/src/query.rs`, pin the derivation, the sum, the
refusal, and the value reaching the catalog.

## Amendment (2026-10-26, issue #3244): catalog decodes are charged to the shared budget

<!-- amendment-applies: sections="3. A static carve under one number" pointer="catalog decode charge amendment" -->

This is the catalog decode charge amendment. `crate::start` in
`services/ravel-server/src/lib.rs` now builds the server's catalog with
`Catalog::with_memory_budget` on the same `Arc<MemoryBudget>` the query
engine, the SQL executor and the fetchers hold, rather than leaving the
catalog on its default unlimited budget. The catalog's snapshot-part and
name-postings decodes on the resolve path, its column-statistics loads, and
the fold's decode of a tenant's previous postings object each reserve their
declared uncompressed length against that one number before they decode.
The fold's decode of each previous snapshot part is charged the same way
(issue #3320): `load_part_entries` in `crates/ravel-catalog/src/fold.rs`
reserves the part's declared `entries_uncompressed_len` before it decodes
the part, and the fold holds that reservation for the rest of the fold
attempt, as long as it holds the decoded entries. A refusal fails that
tenant's fold tick with `MemoryExhausted` instead of rebuilding from the
commit layout, and the next tick retries. The key-index rebuild loads parts
through the same function and is charged the same way.

The snapshot-part readers outside the fold and the query path are charged
the same way (issue #3548). `Catalog::decode_tenant_part` in
`crates/ravel-catalog/src/tenant_part.rs` reserves a part's declared
`entries_uncompressed_len` after the part header's tenant check and before
the decode, so a part naming another tenant is reported as an isolation
breach whatever the budget holds. `load_covering_postings` (the scrub's
covering-postings load) keeps each covered part's reservation in the
`LoadedCoveringPostings` it returns, released when that value drops; the
scrub drops it before its seal-divergence tier decodes the same parts.
`verify_seal_divergence` (the scrub's seal-divergence tier and `ravel-cli
catalog verify`) and `snapshot_coverage` (the load's `--fold-after-load`
coverage check) hold every part's reservation until they return. The scrub
charges the server's own catalog, and so the shared budget. The CLI builds
its catalog on the default unlimited budget, where the charge never refuses.

The measurement it rests on: on the ClickBench hits tenant, folded, at 10
concurrent connections (issue #3244 comment 6423368682), the decoded part
and postings caches peaked at 924,705 bytes, while SQL and fetch reached 0.96
of the shared budget with 9 budget refusals, all with the catalog unwired.
About 1 MB of decoded catalog state joins a pool already that full, so a part
or postings decode is refused only at the moments the pool is nearly
exhausted by everything else. That run's process budget was 20.48 GB (the
same comment), so the 924,705-byte peak is about 0.45% of the 1% bound
below (about 204.8 MB) and far under 1% of the budget.

The server bounds the decoded part and postings caches together at 1% of
the budget (`CATALOG_DECODED_CACHE_BUDGET_DIVISOR` in
`services/ravel-server/src/lib.rs`, through ADR-1702's decoded-cache byte
bound amendment), because SQL's reservations cannot make those caches give
memory back. Cached catalog decodes therefore hold at most 1% of the shared
pool once each insert's eviction completes, absent concurrent inserts. The
bound caps what the caches hold, not what is charged: a decode still in use
by a query stays charged until that query drops it, whether it is cached or
not. A part or postings object whose charge is larger than 1% of the budget
is not cached; it is decoded again on each query that needs it and counted
on `ravel_catalog_decoded_cache_byte_bound_refusals_total`, and entries the
bound evicts are counted on
`ravel_catalog_decoded_cache_byte_bound_evictions_total`. The size at which
the bound starts refusing scales with the budget: about 10.7 MB of decoded
charge for a 1 GiB budget, about 204.8 MB for the 20.48 GB one above. A
tenant whose parts or postings decode larger than that pays a decode on
every query that reads them, which shows as a rising refusals counter. With
a budget under 100 bytes the bound is 0, so no part or postings object with
a nonzero charge is cached. Where the budget is unlimited (below), including
the fallback budget of a host whose memory size cannot be read, no bound is
set and both counters read 0.

A separate carve for the catalog's decodes was considered and rejected. A
carve must admit the largest object the decoders accept, 256 MiB for each
of `DEFAULT_MAX_SNAPSHOT_PART_BYTES`, `DEFAULT_MAX_POSTINGS_BYTES` and
`DEFAULT_MAX_COLUMN_STATS_BYTES`, or it refuses a legal object on every
query that reads it. It would take at least 256 MiB from the remainder SQL
draws on to hold about 1 MB.

What a refusal does, by decode kind:

- A snapshot part or name postings decode on a query's resolve fails the
  query with `CatalogError::MemoryExhausted`, which answers 422 `execution`
  over HTTP as the host-memory gate amendment states for every catalog
  refusal. Before the refusal is final the catalog evicts its decoded part
  and postings cache entries until the charge fits and retries once, and
  skips that pass when no eviction could admit the charge (ADR-1702's
  eviction-skip amendment).
- A column-statistics load the budget refuses leaves its part uncovered and
  the query scans it, counted on
  `ravel_catalog_column_stats_budget_skips_total` (issue #3244 step 3b,
  ADR-1702's column-statistics budget-skip amendment).
- A fold tick whose previous-postings decode is refused fails for that
  tenant with the typed error, logged at warn as "catalog fold failed", and
  does not advance the HEAD; the next tick retries it. A previous postings
  object that no eviction could admit, because the bytes held outside the
  decoded caches leave no room for it or it is larger than the whole
  limit, is refused the same way on every tick, and that tenant's fold
  stays failed while that holds. For an object larger than the whole limit
  it always holds, so that tenant's fold does not advance until the budget
  is raised (ADR-1702 decision 6). The scheduled fold runs in `all` and
  `maintain` modes.
- A scrub tick whose covering-postings load or seal-divergence check is
  refused skips that tier for the tick as it does a transient read failure:
  the typed `MemoryExhausted` error is logged (the covering load at error,
  the seal-divergence check at warn), no anomaly is counted, and the next
  tick retries. The scrub runs in `maintain` mode.
- `ravel-cli catalog verify` and the load's coverage check return the
  refusal as an error, which fails the command. On the CLI's unlimited
  budget it does not occur.

The host-memory gate amendment's gate sits in front of the same budget, so
the catalog inherits it. A catalog decode the gate refuses (the
`HostMemory` cause) skips the eviction pass and fails at once as a budget
refusal: dropping cached entries frees bytes the ledger counts, not the host
memory the gate measured (this sentence and the next are superseded by the
pressure-evictor counter amendment below). Such a refusal moves neither
`ravel_catalog_decode_reserve_retries_total` nor
`ravel_catalog_decoded_cache_memory_evictions_total`.

A catalog decode's charge is a `ravel_memory::Reservation`, so it reports
under `ravel_memory_reserved_bytes{component="fetch"}`
(`MemoryBudget::fetch_reserved`), not under a component of its own. The part
and postings caches keep each entry's reservation for as long as they hold
the entry, so the cached share stays in that figure, and
`ravel_catalog_decoded_cache_reserved_bytes{cache="part"|"postings"}` splits
it by cache.

The budget the catalog charges is the shared remainder,
`process_memory_budget_bytes`. It is finite in every mode except `gateway`
whenever `--memory-budget-bytes` is set or the host's memory size can be
read. It is unlimited in `gateway` mode (the gateway amendment) and on a
host whose memory size cannot be read with no `--memory-budget-bytes`, where
the remainder starts from `u64::MAX`; there the catalog's behaviour is
unchanged, no decoded-cache byte bound is set, and
`ravel_catalog_decode_reserve_retries_total`,
`ravel_catalog_decoded_cache_memory_evictions_total` and the two byte-bound
counters read 0 (the pressure-evictor counter amendment below names the one
case where the evictions counter moves there).

`a_part_decode_over_the_process_budget_answers_422`,
`the_catalog_charges_the_servers_own_budget` and
`the_fetch_gauge_counts_the_catalogs_held_decodes` in
`services/ravel-server/tests/catalog_memory_budget_e2e.rs` pin the 422 with
the budget's own figures through `ravel_server::start`, the shared `Arc`
against a copy of its size, and the fetch gauge against the decoded-cache
gauge. `a_part_over_one_percent_of_the_budget_is_not_cached` in the same file
pins the 1% bound: under a 1,000,000-byte budget the fixture's part is
decoded on each query, refused by the cache and released with the query,
while its postings object is cached.
`a_refused_postings_decode_fails_the_tick_and_the_next_tick_retries`
in `services/ravel-server/src/fold.rs` pins the fold tick.
`a_refused_part_decode_fails_verify_and_coverage_with_the_declared_charge`,
`every_part_charge_is_held_while_the_entries_are_resident`,
`a_part_decode_evicts_the_resolve_cache_to_fit` and
`a_foreign_part_is_a_breach_under_an_empty_budget` in
`crates/ravel-catalog/src/seal_divergence.rs`, and
`a_refused_part_decode_fails_loudly_with_the_declared_charge`,
`the_covered_entries_stay_charged_until_the_value_drops` and
`a_foreign_part_is_a_breach_under_an_empty_budget` in
`crates/ravel-catalog/src/covering_postings.rs`, pin the readers' charges.
`a_refused_covering_decode_skips_the_postings_tier_until_a_tick_with_room`
and `a_refused_seal_divergence_decode_skips_the_tier_until_a_tick_with_room`
in `services/ravel-server/src/scrub.rs` pin the scrub's skip and retry.

## Amendment (2026-11-05, #3838): q33's aggregate width is 65

<!-- amendment-applies: sections="Amendment (2026-10-24, #3181): the aggregate envelope is bounded by its capacity share" pointer="q33 width amendment" -->

The capacity share amendment derived q33's figures with `W` 56. #3838 made
an integer `SUM` keep a checked state of 17 bytes per group where the
built-in kept 8, so q33's `W` is `8 + 8 + 8 + 17 + 24 = 65`; `w_max` stays
16 and the entry size `s` stays 16. The 56 derivation stands as the history
of q33 before #3838 and as a synthetic layout whose ladders coincide.

With `W` 65 the two ladders no longer coincide. A `Vec` step `65 x 2^j`
sits 16% above the table step `56 x 2^j` and 42% below `112 x 2^j`, and a
table step `56 x 2^m` sits 13.8% below the `Vec` step `65 x 2^m`, all
outside the 3% step tolerance, so no grow counts for both and `J_t` and
`J_v` move apart. The ladder bound reads
`max(5 x J_t, 2.1 x J_v x 81 / 65)`, a `Vec` factor of 2.6169. The share
bound's `Vec` term is `(S + 192) x 2 x 81 / 146 = 81/73 x (S + 192)`, about
`1.1096 x (S + 192)`, and its table term
`16/7 x 17 x (2S / 97 + 12) + 16`, about `0.8012 x S + 482`, is the smaller
of the two from `S` about 872 bytes, so q33's share bound is
`81/73 x (S + 192)`. `1.125 x (S + 192)` is no longer q33's share bound; it
still bounds q33's envelope from above, since 81/73 is under 1.125. The
`Vec` term holds while one batch adds fewer than
`S x 16 / (146 x 81) = S / 739.125` groups, 11,349 at 8 MiB, where the
56-wide figures were `S / 576` and 14,563.

Neither bound binds for every stream. A stream whose steps start at the
8 MiB table step, `14 x 2^19, 65 x 2^19, ..., 14 x 2^21, 65 x 2^21`, asks
289,931,264 bytes with `J_t` 29,360,128 and `J_v` 136,314,880; its
envelopes read 17,836,278, 45,958,007, 62,246,845, 137,873,593,
170,451,270 and 321,704,767, the last the share bound, under the ladder
bound 356,725,556 and the size bound 704,532,972. A stream grown from a
224-byte table step through `14 x 2^k` and `65 x 2^k` for `k` 4 to 21 takes
the ladder bound at each of its 11 steps from 8 MiB: the first at
10,353,424 bytes asked, an envelope of 11,147,674 against a share bound of
11,488,259, and the last at 331,348,752 asked, 356,725,556 against
367,661,158.

`the_q33_layout_keeps_its_ladders_apart_and_takes_the_smaller_bound` in
`crates/ravel-sql/src/memory.rs` pins these figures for the 65-wide layout,
and `the_q33_layout_with_coinciding_ladders_takes_the_capacity_share_bound`
keeps the 56-wide case under its old name as the synthetic coinciding
layout. `the_aggregate_profile_of_the_six_measured_statements` in
`crates/ravel-sql/src/executor.rs` pins q33's layout at 16, 65, 16. The
eight-byte sum amendment below returns q33's `W` to 56; these 65-wide
figures stand for a synthetic layout.

## Amendment (2026-11-06, #3845): q33's aggregate width is 56 again

<!-- amendment-applies: sections="Amendment (2026-10-24, #3181): the aggregate envelope is bounded by its capacity share|Amendment (2026-11-05, #3838): q33's aggregate width is 65" pointer="eight-byte sum amendment" -->

ADR-0022's eight-byte checked sum amendment keeps the grouped checked
integer `SUM` at one `i64` or `u64` per group and a validity bit, promoting
a group that leaves that width to an `i128` in a side table that is not a
`Vec` of a group width. The memory estimate reads the sum as 8, as it reads
the built-in's, and leaves its bitmap and side table out of `W` as it
leaves the built-in's bitmap out. q33's `W` is `8 + 8 + 8 + 8 + 24 = 56`;
`w_max` stays 16 and `s` stays 16. The q33 width amendment's 65 was the
#3844 layout, under which q33 failed the process memory budget (issue
#3845).

With `W` 56 the two ladders coincide again (`56 x 2^j = 14 x 2^(j + 2)`),
and the capacity share amendment's figures are q33's, recomputed from the
layout rather than carried over: the share bound's `Vec` term is
`(S + 192) x 2 x (56 + 16) / (2 x 56 + 16) = 1.125 x (S + 192)`, and it
holds while one batch adds fewer than
`S x 16 / ((2 x 56 + 16)(56 + 16)) = S / 576` groups, 14,563 at 8 MiB
(`8,388,608 x 16 / 9,216`, rounded down). The six-step stream of that
amendment, `14 x 2^19, 56 x 2^19, ..., 14 x 2^21, 56 x 2^21`, asks
256,901,120 bytes and ends at an envelope of 289,013,976, the share bound,
under the ladder bound `5 x 117,440,512`.

`the_q33_layout_with_coinciding_ladders_takes_the_capacity_share_bound` in
`crates/ravel-sql/src/memory.rs` now runs on q33's layout and asserts its
`W` of 56 and the 14,563 groups; the 65-wide figures moved to
`a_65_wide_layout_keeps_its_ladders_apart_and_takes_the_smaller_bound` over
a synthetic layout. `the_aggregate_profile_of_the_six_measured_statements`
in `crates/ravel-sql/src/executor.rs` pins q33's layout at 16, 56, 16.

## Amendment (2026-11-10, issue #4015): the pressure evictor moves the catalog's evictions counter

<!-- amendment-applies: sections="Amendment (2026-10-26, issue #3244): catalog decodes are charged to the shared budget" pointer="pressure-evictor counter amendment" -->
<!-- amendment-supersedes: phrase="Such a refusal moves neither" pointer="pressure-evictor counter amendment" -->
<!-- amendment-supersedes: phrase="and the two byte-bound counters read 0" pointer="pressure-evictor counter amendment" -->

This is the pressure-evictor counter amendment. ADR-3326's pressure-evictor
amendment (issue #4015) registers one evictor on the process budget,
whenever the budget is bounded and, under an unlimited budget, whenever the
decoded column-block cache is on. A reservation the budget refuses, from
any consumer and for either exhaustion cause, asks the decoded column-block
cache and then the catalog's decoded part and postings caches
(`Catalog::evict_decoded_for_pressure`) to give memory back before the
budget retries it. The catalog decode charge amendment above described the
catalog's caches answering only the catalog's own refused decode, and three
of its statements no longer hold:

- Where the evictor is registered, a catalog decode the host-memory gate
  refuses no longer fails at once. The evictor runs inside that refusal
  like any other, and the
  budget admits the reservation on the ledger alone when the evictor reports
  at least the gate's shortfall freed. The catalog's own eviction pass and
  retry are still skipped for that cause, so
  `ravel_catalog_decode_reserve_retries_total` still does not move.
- `ravel_catalog_decoded_cache_memory_evictions_total` counts the entries
  the pressure evictor drops as well as those the catalog's own retry
  drops. It moves on a SQL scan's, a fetcher's or a live reader's refusal,
  and on a host-memory gate refusal.
- Under an unlimited budget it still reads 0 unless the decoded
  column-block cache is on: that cache installs the evictor there, and the
  host-memory gate's refusals reach it. The retries counter and the two
  byte-bound counters still read 0 there.

The catalog's pressure pass takes only entries no reader holds. An entry a
resolve still holds an `Arc` to stays cached and counts neither as freed
bytes nor on the evictions counter, because removing it would not release
its reservation. Without that rule a host-memory refusal would be admitted
on the bytes of an entry nothing had released, while the host stayed below
the gate's floor. The catalog's own retry keeps dropping held entries, and
counts them, as before.

The counter's HELP text in `services/ravel-server/src/metrics.rs` states
all of this, and `the_fetch_gauge_counts_the_catalogs_held_decodes` in
`services/ravel-server/tests/catalog_memory_budget_e2e.rs` pins it.
`a_held_entry_frees_nothing_for_a_host_memory_refusal`,
`a_held_entry_frees_nothing_for_an_accounted_refusal` and
`a_pressure_pass_skips_a_held_entry_and_takes_the_next_unheld_one` in
`crates/ravel-catalog/src/catalog.rs` pin the held-entry rule, and
`a_host_memory_refusal_evicts_the_catalog_cache` in
`services/ravel-server/src/pressure_evictor.rs` pins the counter moving on
a host-memory gate refusal.

## Amendment (2026-12-11, #3853): the catalog's record caches are the fourth hard carve

<!-- amendment-applies: sections="3. A static carve under one number" pointer="record-cache carve amendment" -->

This is the record-cache carve amendment. The record-cache charge amendment
below retires its carve. The catalog's commit-record and
compaction-record caches sat outside the budget with a per-tenant byte
budget (ADR-3513 decision 2). ADR-3513's process-wide budget amendment gives
them one process-wide byte budget, `catalog_record_cache_max_bytes`, and makes
it the fourth hard carve beside the fetcher, catalog and column-statistics
caches. The server derives it as 2% of `memory_budget_bytes`, never below
90,000,000 bytes and never above 10% of the budget (ADR-3513 has the
arithmetic). `--catalog-record-cache-max-bytes` overrides it, a gateway and
`--disable-cache` resolve it to none, and a host whose memory cannot be read
falls back to the per-tenant budget with no process-wide figure.

The figure is a term of `memory_hard_caps_bytes`, so it comes out of the
remainder, and the startup refusal counts it with the other three caps,
naming its figure and its flag. No other share moves. On the reference host
the remainder shrinks by the new carve: with the available-memory budget of
27,775,004,672 bytes the carve is 555,500,093, and the remainder falls from
18,887,003,178 to 18,331,503,085 on a remote store and from 19,164,753,225 to
18,609,253,132 on a loopback one. 90% of either is still above the derived SQL
pools, so they do not move there. On an 8 GiB host, where the 90% cap already
binds, the derived SQL pools fall from 3,942,779,978 to 3,826,815,862 bytes.

`process_record_cache_budget_derives_and_is_a_hard_carve` and
`process_record_cache_budget_counts_in_the_startup_refusal` in
`services/ravel-server/src/config.rs`, and
`build_catalog_for_server_applies_the_process_record_cache_budget` in
`services/ravel-server/src/query.rs`, pin the derivation, the sum, the
refusal, and the value reaching the catalog.

## Amendment (2026-12-15, #5247): the record-cache charge amendment

<!-- amendment-applies: sections="3. A static carve under one number|Amendment (2026-12-11, #3853): the catalog's record caches are the fourth hard carve" pointer="record-cache charge amendment" -->

This is the record-cache charge amendment. It retires the record-cache carve
amendment's carve; ADR-3513's record-cache charge amendment has the decision
and the measurement behind it. The hard carves are three again: the fetcher,
catalog byte and column-statistics caches. `memory_hard_caps_bytes` no longer
includes the record caches' process-wide budget `B`, so the remainder and the
derived SQL pools are the figures from before the carve. On the ClickBench
kit the carve lowered the shared pool's limit and the SQL pools by up to
`B`, a GROUP BY was refused by the process budget and answered by the spill
retry, and a run with `B` set to 90,000,000 is what ties the refusal to the
carve; ADR-3513's amendment has the figures and their basis (issue #5247).

The record caches now draw on the shared remainder like the catalog's
decodes, but only for the bytes they hold: each admission and each stored
derivation reserves its bytes before the caches' lock, without running the
evictor, keeps only what it actually charged, and a refused reservation makes
the caches decline the entry or skip the derivation rather than fail the
resolve. The pressure
evictor does not take record-cache bytes. The startup refusal no longer
counts a derived `B`, and refuses an explicit `--catalog-record-cache-max-bytes`
above the remainder.

## Amendment (2026-12-28, ADR-4714, #5625): the cgroup chain amendment

<!-- amendment-applies: sections="Amendment (2026-10-03, issue #2367): the budget starts from available memory" pointer="cgroup chain amendment" -->

The available-memory amendment reads "a cgroup memory limit" as one figure
at the fixed path under `/sys/fs/cgroup`, and treats any such limit as the
server's own share. ADR-4714 changes both.

1. **Where the limit comes from.** The limit is the smallest finite limit
   over the process's own cgroup and each ancestor up to the cgroup mount
   point, resolved from `/proc/self/cgroup` and `/proc/self/mountinfo`
   (`ravel_maintain::cgroup`). The fixed paths are read only when that
   resolution fails. A limit above the root of a private cgroup namespace
   is not visible to the process and is not read.
2. **Own limit.** When the only finite limit is on the process's own
   cgroup, or the topmost cgroup of the chain carries one, the budget is
   the limit (capped by `MemTotal`) minus the reserve and `MemAvailable` is
   not consulted: the available-memory amendment's rule, unchanged, logged
   `derived-cgroup`. Every deployment that read a limit through the fixed
   path with one cgroup mount is in this case.
3. **Shared limit.** When a cgroup that is not the process's own carries a
   finite limit and the topmost one does not, other processes may share the
   limit, so it is not the server's share. The budget is the smaller of the
   limit minus its reserve and the figure item 1 of the available-memory
   amendment derives from the uncapped `MemTotal`, with the available term
   the smaller of `MemAvailable` and the chain's headroom at startup. The
   reserve in that figure is on the uncapped `MemTotal` basis. Logged
   `derived-cgroup-shared`. When the uncapped `MemTotal` cannot be read the
   budget is the limit minus its reserve under `derived-cgroup`.

The host profile gains the directory the limit came from, which of the two
cases applies, and the chain's headroom at startup. ADR-4714 decision 3 has
the full table and the reasoning for the reserve's basis.
