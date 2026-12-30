# ADR-2414: narrow projections read ranged on S3, and a lone statement gets the tenant's SQL share

Status: Accepted (2026-10-14). Issue #2414.
Amends ADR-2023 (the cost-based fetch policy's rate and the projection
break-even); it is Accepted and carries an amendment section pointing here,
added together with this document. ADR-1170 (the derived per-query SQL
share) is still Proposed, so task B1 edits its share in place and cites this
ADR there. (See the ADR-1170 status correction below: B1 landed as an
amendment section, and ADR-1170 has been Accepted since 2026-10-14.)
ADR-0954 (spill) is not amended: see decision B2. No persistent format
changes.

Amends: ADR-0088 (the per-query SQL share), ADR-0102 (a full drain's read route), ADR-0904 (decision 3), ADR-0996 (the cost-based rate), ADR-1170 (the per-query SQL share), ADR-1196 (decision 1), ADR-2023 (the cost-based rate and the projection break-even)
Amended-by: ADR-0954, ADR-1195

Implemented: A1 to A3 in `crates/ravel-query/src/config.rs`,
`crates/ravel-query/src/log_fetcher.rs` and `crates/ravel-sql/src/logs_scan/`,
B1 in `services/ravel-server/src/config.rs`, B2 as revised by the #2416
amendment, and B3 in `docs/internal/clickbench-aws-runbook.md`. The
coverage-verdict amendment (2026-12-22) is implemented in
`crates/ravel-query/src/log_fetcher.rs` and
`crates/ravel-sql/src/logs_scan/`, and is built: server runs on #5398
measured every row of its Expected table within band (2026-12-24).

## Context

The full reference-suite run on real S3 (issue #1248, main `affb0260e`, the
16-vCPU 32 GB reference box, the compacted tenant of 219 RLOG v5 objects,
7,741,962,796 bytes, 99,997,497 rows, 104 declared typed columns) measured
the read path with per-run accounting, cold (server restart and page-cache
drop before each statement). Two findings, both reproduced with one variable
changed at a time (Stage 0 comments on issues #862 and #837):

1. A one-column statement, `SELECT COUNT(*) FROM logs WHERE "AdvEngineID"
   <> 0`, costs the same under every shipped configuration, for different
   reasons:

   | configuration | wall | scan GETs | wire bytes | decompressed bytes |
   |---|---|---|---|---|
   | default (`cost-based`, 32 partitions) | 7,201 ms | 240 | 7,741,962,796 | 184,108,825 |
   | `latency-first`, 256 store GETs in flight, 8 partitions | 8,150 ms | 918 | 194,213,453 | 220,576,798 |
   | `latency-first`, 256 in flight, 219 partitions (one per segment) | 992 ms | 918 | 194,213,453 | 220,576,798 |
   | `latency-first` via `--fetch-concurrency 256` (256 partitions) | 7,809 ms | 699 | 137,029,034 | 4,656,911,808 |

   - The default policy reads every object whole: the `s3-intra-region-2026`
     store cost profile prices transfer at zero, `resolve_cost_based_rate`
     returns `u64::MAX`, and `LogSegmentFetcher::ranged_projection_pays`
     fails at its first comparison for any projection. The statement is
     network-bound at 1.07 GB/s.
   - The ranged read moves 2.5% of the bytes and decompresses within 20% of
     the whole-object figure, but the whole-segment fast path walks a
     partition's segments one at a time, so its wall time is the number of
     round trips per partition (918 over 8 partitions is about 115 each)
     times the request latency (about 70 ms measured from the box), not the
     bytes. One partition per segment is the only configuration that lets
     the fetch concurrency do its work.
   - When the partition count exceeds the segment count, the fast path
     refuses (`FewerSegmentsThanPartitions`) and `owned_work` deals single
     blocks to partitions, about 56 per object; every open decodes the
     directory sections again (SKIP_IDX, PAGE_DIR and FIELD_DIR in
     `fetch_object_v4`, all four in `RlogReader::from_source`, PAGE_DIR a
     third time for the read gate's `max_block_uncompressed_len`). About
     12,200 opens times three PAGE_DIR decodes is the 4.66 GB. This is also
     why the tuned arm lost on the compacted layout in #1248 after winning on
     the 2,617-object L0 layout.

2. The statement `SELECT "WatchID", "ClientIP", COUNT(*) AS c,
   SUM("IsRefresh"), AVG("ResolutionWidth") FROM logs GROUP BY "WatchID",
   "ClientIP" ORDER BY c DESC LIMIT 10` (q33) is refused under the stock
   configuration: it reserves 10,855,811,936 bytes at peak (about 100M
   groups at 108 bytes), the derived per-query pool is 25% of memory
   (8,225,948,672 on the reference box), and the per-tenant pool, 50%
   (16,451,897,344), would hold it. With a 16 GiB per-query pool it runs in
   10.6 s cold and 10.1 s warm. ADR-0954's spill would not apply either: its
   eligibility predicate (`plan_nodes_are_spill_classifiable`) does not
   admit a `Sort` node, which the statement's `ORDER BY ... LIMIT` carries.

## Decision

### Track A: narrow projections

A1. **Directories are decoded once per (query, segment) on every route.**
The striped path carries the decoded footer directories (STREAM_DIR,
FIELD_DIR, SKIP_IDX, PAGE_DIR) beside the footer in the per-segment plan
state, and both `fetch_object_v4` and `RlogReader::from_source` take them
from there; the read gate's job size comes from the already-decoded
`PageDir` rather than a third decode. Striping deals whole row groups, not
single blocks, so a row group's dictionaries are decoded once per partition
that owns it. Pinned by an accounting test on a multi-row-group fixture
scanned with more partitions than segments: for a 1-of-N projection the
plan phase charges each segment's four directories exactly once (their
`uncomp_len` read off the footer), the scan phase charges only the
projected pages (what a whole-object reader reports for the same
projection), and the two together equal one whole-object decode; today the
striped scan phase alone exceeds that by (blocks - 1) times the directory
total. The route also applies to every predicated statement the
whole-segment fast path refuses (block predicates, pending erasure, a
window the segment does not contain), not only when partitions exceed
segments.

A2. **A partition's ranged reads are pipelined across its segments.** The
whole-segment fast path prefetches the ranges of its next segments while the
current one decodes, bounded by its share of the store GET concurrency
(`store_get_concurrency / partitions`, at least 2), so a partition's wall
time is its bytes over its share of throughput, not its round trips times
the latency. By the coverage-verdict amendment below, read-ahead
on a full drain under `cost-based` with a profile-derived rate waits for the
statement's route decision; the pin below runs a fetcher with no break-even
and stands. Pinned by a
`FaultStore::hold` test: with a partition owning
three segments and the first segment's range GET held, the second segment's
range GETs are issued before the hold releases; today they are not.
Within one statement a current open is reported refused by the fetch memory
budget only if the budget refused it twice, the second time after every
unconsumed prefetch of every partition of the statement had been dropped and
the statement's pipeline turned off (narrowed since: see the fan-out narrowing
amendment below). Across statements the budget stays
fail-fast: another statement's prefetches can hold the bytes, and that
refusal is typed and reported like any contended reservation.

A3. **The cost-based policy carries a time term, so a narrow projection on
S3 reads ranged.** A request's cost in bytes is the bytes one connection
transfers during one request's latency, `request_latency *
per_connection_throughput`, from the store cost profile beside its prices
(the reference profile records the figures measured from the reference box:
about 70 ms and about 90 MB/s, so about 6.3 MB per request). The resolved
rate under `cost-based` is the time-derived rate whenever the price-derived
one saturates (a profile with zero byte prices, which is where
`resolve_cost_based_rate` short-circuits to `u64::MAX` today), and the
larger of the two when both are finite; a saturated rate is therefore only
possible on a profile that records neither prices nor timings.
`resolve_cost_based_rate` thus returns a finite rate on the intra-region
profile, `saturates_routing` is false, and the routing threshold stays at
its configured value (512 KiB by default). The projection break-even is NOT
that threshold: today the engine always sets `logs_block_range_threshold`,
and `effective_whole_object_threshold` returns the configured value
verbatim, so a finite rate alone would make `ranged_projection_pays`
compare the saved bytes against 512 KiB and read a 3 MB L0 object ranged,
the shape ADR-2023 measured as a threefold concurrent throughput loss. So
under `cost-based`, and only there, `ranged_projection_pays` takes the
larger of the configured routing threshold and five request costs as its
break-even (three request costs, 18,900,000 bytes, since the three-request-cost amendment below):
a 35 MB object at a 3% projection saves 34 MB against a 31 MB
break-even and reads ranged; a 3 MB L0 object saves under 3 MB and reads
whole; an explicit `--logs-block-range-threshold` still bounds the
block-range routing it was written for. The break-even applies only when
`cost-based` took the rate from the profile (its price term or its time
term). An explicit `--logs-request-cost-bytes` replaces that rate and keeps
the configured routing threshold as the break-even, because ADR-0996
promises that a deployment setting the flag keeps exactly the routing it had
under ADR-0904; the end-to-end test
`an_explicit_request_cost_flag_keeps_its_deployment_on_the_ranged_route`
pins it. `byte-minimal` and `latency-first`
keep today's break-even (the configured threshold) and today's rate: they
exist to read ranged wherever bytes are saved, and this decision does not
touch them. The rate drives a third decision
too: the coalescing gap, `max(request_cost_bytes, DEFAULT_LOG_COALESCE_GAP)`,
which no caller pins, so on the reference profile it becomes about 6.3 MB
instead of the byte-minimal rate's 1.9 MB. That is the same trade stated
once (fetching up to one request cost of unwanted bytes to save one
request), so it stands, but it means the ranged bytes of a narrow
projection under the default will sit above the 2.5% measured under
`latency-first`; the A3 acceptance pins the coalesced byte count at the
reference profile's gap on a fixture with ranges spaced on both sides of
it, and the measurement wave reports the figure beside the wall time. The
startup line names which term produced the rate and the break-even in
force. The partition count is unchanged (derived from cores); with A2 that
is enough.

Expected on the reference box after A1 to A3 (pre-registered on #1248
before A3's run): the one-column statement under 2 s cold at 32 partitions
(see the three-request-cost amendment below for the read shape the five-request-cost
break-even gave that statement and the 1.97 s it measured at three),
the stock cold suite under 200 s over the same 42 statements the 241.4 s
baseline covers, with q33 reported beside it under its own band (B3), and
the tuned arm re-registered for 35 MB objects with partitions at most the
segment count.

### Track B: q33 in the stock configuration

B1. **The derived per-query SQL pool is the tenant's share.**
`SQL_QUERY_MEMORY_PERCENT` becomes 50, equal to `SQL_TENANT_MEMORY_PERCENT`
(whose doc comment, "twice the per-query share so the per-tenant ceiling
admits concurrent queries without the per-query clamp binding", is rewritten
in the same change, since it would then be false),
so a lone statement may reserve the tenant's whole SQL share. The tenant
total is unchanged and the per-statement cap is removed: the per-query pool
nests inside the per-tenant pool, which refuses the byte that would exceed
50%, so N statements share the same total they share today, but a second
concurrent statement no longer has a guaranteed quarter of memory; it gets
what the first left. The ten-connection envelope (#2367) does not move,
because the tenant pool bounds the sum. An explicit `--sql-max-query-bytes`
still wins: over an explicit `--sql-tenant-max-bytes` it is clamped to that
ceiling, and over a derived or fallback tenant ceiling it raises the ceiling
to match, the existing rule. On the reference box q33 then runs inside
16,451,897,344 against its 10.86 GB peak.

B2. **Spill eligibility for the `Sort` node is not changed here.** ADR-0954
excludes `Sort` for a recorded reason this ADR cannot answer: an external
merge sort returns the same rows, but there is no proof its tie order
equals the in-memory sort's, and row order is part of an `ORDER BY` result
(`executor.rs`, the classifier's own comment). q33's `ORDER BY c DESC
LIMIT 10` has ties by construction (most groups count 1), so admitting the
node on the aggregate's exactness alone would let a spilled run return a
different top ten. Admitting it needs a tie-order proof: a sort key the
plan proves total, or the group keys appended as a deterministic tiebreak
before the sort when spill is on. That belongs with the spill default work
on issue #2416, which this ADR leaves to its own decision. On hosts whose
tenant share is below q33's peak the statement therefore still refuses
after this ADR; the reference box is covered by B1.

B3. **q33 is a measured statement.** The reference-suite registration on
#1248 carries q33 in the stock arm with a pre-registered band (about 11 s
cold, 10 s warm from Stage 0); a null for it is a miss. The acceptance
script in `docs/internal/clickbench-aws-runbook.md` asserts the statement
set by identity before it reads any band (`EXPECTED_MEASURED = 42` and
`EXPECTED_FAILED_Q = {"q33"}`, written
for the budget B1 removes), so the measurement wave changes those to 43
measured and no expected failure in the same change that records the
figures, and the 42-statement bands keep their baseline for comparability
while q33 is reported as a 43rd row.

## Rejected alternatives

- **Enable spill by default.** Needs a scratch location and a scratch
  ceiling the server has no derivation for, and the statement fits in memory
  on the reference box once the per-query share is right. Spill stays the
  operator's lever for smaller hosts, and the `Sort` admission it needs for
  this statement is decided with it on issue #2416. (Superseded: see the
  issue #2416 spill amendment below, which turns spill on by default under
  `--cache-dir`.)
- **A streaming top-k for q33.** The running `COUNT` is a lower bound on a
  group's final count and not monotone with the final order, so no exact
  short-cut exists over an unsorted scan (noted on #837).
- **Raise only the tenant share.** The refusal comes from the per-query
  ceiling; 25% was chosen so two statements could sit at the ceiling at once
  inside the 50% tenant share and a second always had room, and the tenant
  pool already bounds the sum by refusing the byte over 50%.
- **Derive the partition count from the segment count per query.** It fixes
  the ranged fast path's latency bound for this corpus but not the general
  case (a query over 10,000 segments cannot run 10,000 partitions), and it
  leaves the striped path's amplification in place for any query whose
  segment count is below the partition count. A2 fixes the fast path at any
  partition count; A1 fixes the striped path.
- **Make `latency-first` the default on S3.** It is byte-minimal with an
  operator-chosen concurrency, so it would read 3 MB L0 objects ranged where
  the whole read is cheaper, and ADR-2023 measured a threefold concurrent
  throughput loss from a ranged default on a loopback store. The time term
  lets the existing break-even decide per object.

## Consequences

- Narrow projections on S3 move their columns' bytes and finish in the time
  those bytes take, on objects where the bytes they skip exceed the
  break-even (three request costs since the three-request-cost amendment below).
  On the whole-segment fast path a wide statement reads
  an object whole when it fails the break-even, as before; under the
  three-request-cost amendment below fewer objects fail it (at half the
  columns by count, an object above 37.8 MB now routes ranged, where five
  request costs needed 63 MB). On the
  planned route an object at or below the break-even is read whole with no
  probe, but an object above it pays the tail probe and directory reads
  before the coverage crossover decides, so a wide statement there whose
  surviving ranges cover at least 75% of such an object reads it whole after
  the probe.
- A query whose partition count exceeds its segment count no longer pays a
  directory decode per block; the striped route costs what the fast path
  costs plus one fetch-side directory read per segment.
- A lone statement can use the tenant's whole SQL share; the operator who
  wants the old split sets `--sql-max-query-bytes` to half the tenant
  ceiling, 25% of memory.
- Spill eligibility is unchanged; a `Sort` over an aggregate still refuses
  spill until the tie-order question is answered on issue #2416. (Superseded:
  see the issue #2416 spill amendment below, which admits that `Sort` once
  its key is made total.)
- The store cost profile gains two measured constants per profile (request
  latency, per-connection throughput) with the date and host they were
  measured on; a profile without them keeps the price-only rate.

```mermaid
flowchart LR
    Q[statement, projection f] --> P{partitions vs segments}
    P -->|partitions <= segments| F[whole-segment fast path]
    P -->|partitions > segments| S[striped path]
    F --> R{ranged_projection_pays?<br/>saved bytes > max(routing threshold, 5 x request cost)<br/>3 x request cost since the three-request-cost amendment}
    R -->|yes, A3 time term| RG[ranged column reads<br/>A2: pipelined per partition]
    R -->|no| W[whole-object GET]
    S --> D[A1: directories decoded once per segment<br/>row groups dealt whole]
    RG --> X[decode projected pages, dictionaries once per row group]
    W --> X
    D --> X
```

## Amendment (2026-10-03): spill on by default under --cache-dir, and the Sort admitted (issue #2416)

<!-- amendment-applies: sections="Rejected alternatives|Consequences" pointer="issue #2416 spill amendment" -->

This is the issue #2416 spill amendment. Two statements above no longer
hold; both now carry a pointer here, and the rest of this ADR stands.

- The rejected alternative "Enable spill by default" is superseded. The
  server now derives both things that alternative lacked: with `--cache-dir`
  set and no spill environment, spill goes under
  `<cache-dir>/sql-spill/<instance-id>` with a ceiling derived from the
  volume's free bytes and the memory budget, and `--sql-spill off` turns it
  off. ADR-0954's cache-dir spill default amendment records the rules.
- The consequence "a `Sort` over an aggregate still refuses spill" is
  superseded. A `Sort` directly over a spill-exact aggregate, or over a
  projection directly over one, now has the aggregate's group keys appended
  as trailing tiebreak terms, which makes its key total, and is then
  spill-eligible. That is the tie-order proof decision B2 asked for. The
  terms are appended whatever the spill setting, so a statement of q33's
  shape returns the same top ten with spill forced and with spill off.

Decision B2 itself stands as a record of what this ADR did not change.

## Amendment (2026-10-04): the cost-based projection break-even is three request costs (issue #2555)

<!-- amendment-applies: sections="Track A: narrow projections|Consequences" pointer="three-request-cost amendment" -->
<!-- amendment-supersedes: phrase="five request costs" pointer="three-request-cost amendment" -->

This is the three-request-cost amendment. Decision A3 set the cost-based
projection break-even at five request costs; it is now three. A3, the first
Consequences bullet and the diagram carry a pointer here, and the rest of
this ADR stands.

**Why three.** A whole read costs one request and S bytes; a ranged read
costs k requests and b bytes. At a rate of r bytes per request the ranged
read pays when (k - 1) * r + b < S, that is when the bytes it skips, S - b,
exceed (k - 1) * r. Five request costs is that inequality with k = 6, taken
from the 5.46 GETs per object measured on q20 on an older layout, the figure
`WHOLE_OBJECT_REQUEST_MULTIPLE` records. On the reference tenant a
one-column projection measured 4.19 GETs per object under `latency-first`
(918 over 219 objects) and 4.40 under `cost-based` for the 107 objects that
read ranged, moving 0.89 to 0.95 MB per object. With those figures the
inequality puts the break-even between 3.19 and 3.40 request costs (20.1 to
21.4 MB). The constant is a whole number of request costs, and three
(`COST_BASED_RANGED_REQUESTS` = 4) was chosen over four and over two by its
outcome on the reference tenant's sizes, not derived. At four request costs
about 51 objects would still read whole and the statement would move 14 to
16 percent of the corpus (estimated from the size histogram). At two, only 3
to 5 more objects would flip than at three (estimated the same way). At
three, measured on the reference box before this amendment merged: the
one-column statement issues 877 scan GETs and moves 343,883,059 wire bytes,
4.4 percent of the corpus, in 1.97 s cold, and the stock cold suite takes
130.3 s over the 42-statement basis against 149.5 and 155.0 s for two runs
of the unamended build in the same session (issue #2555).

**What five request costs produced.** At 31,500,000 bytes on the reference
profile, the 112 of those 219 objects at or below about 32.4 MB (the size at
which a 3-of-114 projection skips 31,500,000 bytes) read whole. The
statement as a whole, those 112 whole reads plus the ranged reads of the
other 107 objects, issued 583 GETs and moved 2,919,327,365 wire bytes, 37.7
percent of the 7,741,962,796-byte corpus, where the ranged read of all 219
objects moves 194,213,453.

**The new break-even.** When `cost-based` takes its rate from the profile
(its price term or its time term), the break-even is
max(routing threshold, 3 * request cost): 18,900,000 bytes on the reference
profile, whose request cost is the time term's 6,300,000. The whole-segment
fast path compares it with the bytes it expects to skip, the object size less
its count-ratio estimate of the projected bytes (`ranged_projection_pays`).
The plan phase (`plan_whole_object_bound`) and the ranged fetch's size
crossover know no projection and compare it with the object size, so an
object of 18,900,000 bytes or less reads whole on both, and the planned route
probes an object above it before the coverage crossover decides.

**Not changed.** An explicit `--logs-request-cost-bytes` still derives no
break-even and keeps the routing threshold in its place, whatever its value.
`request-minimal`, `byte-minimal` and `latency-first` resolve as before. The
0.75 coverage crossover, the coalescing gap (one request cost, at least
64 KiB), and ADR-0904's derived crossover (`WHOLE_OBJECT_REQUEST_MULTIPLE`
request costs, still 5) are unchanged. A 3 MB L0 object still reads whole:
one request cost, 6,300,000 bytes, already exceeds it, so no projection of it
skips three.

**Known limit.** The fast path's projected fraction is a ratio of column
counts, not of bytes. A statement narrow by count and wide by bytes (a few
columns holding most of an object's bytes) is estimated to skip more than it
does and is routed ranged; if its pages then cover 75% of the object the
coverage crossover reads it whole after the probe and directory reads, and
below that it pays the ranged requests for a smaller saving than estimated.
The coverage-verdict amendment below routes a full drain's
later segments whole when most of its first ranged opens read whole.
Lowering the break-even from five request costs to three widens the band of
object sizes where that misroute can happen. On the reference box the two
wide statements of the suite moved inside their noise (4.83 and 6.02 s cold
against 4.86 and 6.36 s), and three selective statements were 0.1 to 0.45 s
slower cold in the one sweep taken, not attributed. The one-column
statement A3 expected under 2 s measured 1.97 s cold in a probe and 2.05 s
in the sweep: at the band's edge, not inside it with margin, because with
877 requests over 32 partitions it is bound by requests, not bytes.

Pinned by `the_cost_based_break_even_is_three_request_costs` (ravel-query
config), `a_3mb_l0_object_reads_whole_on_the_reference_profile`,
`a_30mb_object_reads_ranged_narrow_and_whole_wide` and
`the_planned_route_reads_an_object_under_the_break_even_whole` (ravel-query
`log_fetch_bound`), the fetch half of
`a_30mb_object_reads_ranged_narrow_and_whole_wide` (ravel-sql
`logs_fast_path_projection_routing`), and
`an_explicit_request_cost_flag_keeps_its_deployment_on_the_ranged_route`
(ravel-server `logs_fetch_policy_e2e`).

## Correction (2026-10-15): ADR-1170 is Accepted, and B1 amended it (issue #3016)

<!-- amendment-supersedes: phrase="is still Proposed, so task B1 edits its share in place" pointer="ADR-1170 status correction" -->

The status paragraph's sentence on ADR-1170 was written on 2026-10-03, while
ADR-1170 was Proposed, as the plan for decision B1. B1 landed the same day
(PR #2431, merged with this ADR's PR #2415) and did not edit ADR-1170's share
in place: it added the section "Amendment (2026-10-03, ADR-2414 decision B1):
the per-query SQL share is the tenant's share" at the end of ADR-1170, with an
inline pointer beside the retired per-query figure in that ADR's "What the
code does today", and that amendment cites this ADR. ADR-1170 moved to
Accepted on 2026-10-14 and is partly implemented; its own status line names
the decisions that are built. Decision B1 is unchanged.

## Amendment (2026-11-07): a retried open its own fan-out refused narrows the fan-out (issue #3899)

<!-- amendment-applies: sections="Track A: narrow projections" pointer="fan-out narrowing amendment" -->

This is the fan-out narrowing amendment. Decision A2's refusal rule above
stopped at the retry: a retry the budget refused again failed the statement,
even when the bytes were held by the statement's own sibling partitions, each
holding the segment it was draining. On a 4 GB host, ClickBench row 9
(`SELECT "RegionID", COUNT(DISTINCT "UserID") ... GROUP BY "RegionID"`), a
predicate-free full-window scan on this fast path, ran within about 16 MB of
the fetch limit: it was refused a 19 MB fetch in one server lifetime and
answered in another that derived 10 MB more budget.

Now, when a retried fast-path open is refused while sibling partitions hold
current opens, the statement's fan-out is narrowed: from then on at most as
many partitions as held one at that moment hold a current open at a time, and
the refused partition waits at the front of a queue for the next turn, which
comes when a sibling finishes its segment, then issues the open again. A
sibling that finishes a segment while a partition waits queues behind it. Only
the order and concurrency of the opens change, never what they read. The wait
is bounded at 30 seconds, because a turn needs the sibling's consumer to keep
polling it; a refused partition still waiting then returns its refusal. A
waiting partition whose own wait has passed the bound no longer holds up the
partitions queued behind it, so a sibling pays the bound once rather than at
each of its segments. A refused retry with no sibling holding a current open is returned as before,
unless a sibling finished a segment since the retry was issued, in which case
the open is issued once more. Across statements nothing changes: the budget
stays fail-fast.

Pinned by `an_open_refused_by_its_own_fan_out_waits_for_a_turn`,
`a_budget_below_one_open_still_returns_the_typed_refusal`,
`a_narrowed_wait_is_bounded` and `a_stale_narrowed_head_delays_a_sibling_once`
(ravel-sql `logs_scan::scan`). The scan counts each narrowing in
`fan_out_narrowings`, which `SqlStats::scan_timing` sums over partitions.

## Amendment (2026-12-22): a full drain routes on its own coverage verdicts (issue #5398)

<!-- amendment-applies: sections="Track A: narrow projections|Amendment (2026-10-04): the cost-based projection break-even is three request costs (issue #2555)" pointer="coverage-verdict amendment" -->

Status: built (2026-12-24); implemented 2026-12-22, and "today" below means
before that change. Every row of the Expected table below was measured
within band against pre-registrations on #5398: the request counts in run
srv3 (comment 8012061692), the full-scan timing in run srv4 (comment
8039278238) and the A3 statement on the reference box (comment 8037686717).

This is the coverage-verdict amendment. It changes how a full drain on the
whole-segment fast path (ADR-0102's #5335 amendment: no pushed fetch, no
limit hint, no confirmed TopK) chooses between a ranged and a whole-object
open, and when decision A2's read-ahead may start on one. The static deal
(a fetch, a limit hint or a confirmed TopK) is unchanged. So are
`ranged_projection_pays`, the break-even, the 0.75 coverage crossover and
every query answer: only the route of later segments and the timing of
read-ahead change. It applies only where decision A3's break-even does:
`cost-based` with the rate taken from the profile. `byte-minimal`,
`latency-first`, `request-minimal` and a deployment with an explicit
`--logs-request-cost-bytes` route and read ahead exactly as before, so A3's
promises to them stand. `byte-minimal` exists to read ranged wherever bytes
are saved, and this rule trades bytes for requests.

**Why.** The three-request-cost amendment's known limit, a statement narrow by
column count and wide by bytes, is the shape of the searchbench full scans.
Nine of them read `body`, `ts` and `stream_ref`, 3 of the tenant's 13 object
columns (10 fixed and 3 declared by the searchbench load), so the count
ratio is 0.23 and every object above 24.57 MB routes ranged: 263 of 395.
Q58 reads one more column, so its cut is 27.30 MB and 252 objects route
ranged. `body` holds most of each object's bytes, so every one of those
opens reads the whole object after its probe. Without the read cache each
costs exactly one more GET than request-minimal (688 to 691 against 425 to
428 per statement, 677 to 680 for Q58; issue #5398 comment 7930678285).
The route saves no bytes. What it adds is a probe per object and A2's
read-ahead, which runs only behind a ranged open and claims only ranged
queue heads. At 64 partitions and 64 GET permits, the srv2 server run spent
9 to 12.5 s per round of 30 calls with the network idle and at least 6 cores
busy, against 1.1 to 2.6 s with every object read whole. While busy, the
network ran at the same 1.87 GB/s in every cell. With every object read
whole, the ten statements took 85.41 s at 64/64 against 85.96 s at 32/32;
on this route they took 91.95 s against 85.39 s (comment 7928994101). The
catalog carries no per-column byte sizes (`SegmentRef`), so the estimate
cannot be weighted by bytes before any I/O without a catalog format change.

**Decision.** Each full drain decides its route once, from a fixed sample of
its own ranged opens, shared by its partitions:

- **Sample.** The sample is the first S segments of the drain that
  `ranged_projection_pays` routes ranged, in the order partitions take them
  from the queue, where S is the smaller of the statement's partition count
  and the number of such segments. Read-ahead claims nothing before the
  decision, so only takes fill the sample. The queue is taken from its head
  in order, largest first, so the sample is the S largest ranged-routed
  segments whatever order their opens finish in.
- **Verdicts.** A fast-path ranged open reaches the fetcher through
  `tenant_bytes_with_footer` and `fetch_object_with_footer_impl`, which sends
  a version-4 object to `fetch_object_v4`. There, after the probe and
  directory reads and before any data read, the coverage crossover decides.
  It either sends the open to `read_v4_whole` (either of its two crossovers;
  `BlockRangeStats::whole_object` is then set), which records a covered
  verdict, or places ranges, which records a ranged verdict. The verdict is
  recorded when the crossover decides, not when the open resolves, and once
  per open: a retry or an `attrs_raw` reopen of the same segment does not
  record a second one. A sample open that ends without a verdict (an error,
  an object below version 4, or an open that read nothing) counts as ranged.
- **Decision.** When every sample open has a verdict or has ended, the route
  is decided, once: if covered verdicts are more than half of the sample,
  every segment taken after the decision that `ranged_projection_pays`
  routes ranged is opened whole, with no probe; otherwise every segment
  taken after it routes as today. A tie routes as today. The decision is
  final for the statement.
- **Before the decision.** No read-ahead is claimed. A take past the sample
  does not wait for the decision, because the decision can need a sibling
  partition's consumer to keep polling it: the take opens ranged, as today.
  After a decision for whole opens no read-ahead is claimed, since A2 claims
  only ranged heads; after the other decision A2 runs as today.
- **Wake-up.** A partition that skips a read-ahead claim because the route
  is undecided registers its waker with the statement, and the decision
  wakes every registered partition. On the next poll after that wake, the
  partition tops up read-ahead whether its current ranged open is still
  pending or already draining. Today `top_up_prefetch` runs only when an
  open resolves or is pending, so without this a partition whose open
  resolved before the decision would decode that segment with no
  read-ahead.

So the decision, and the route of every segment taken after it, depends on
the sample's coverage and the partition count, not on which probe finishes
first. The number of ranged opens does depend on timing: a take past the
sample before the decision adds one, and the rule does not bound how many
there are. On a drain whose partitions are all polled, a partition takes its
second segment only after its first open has read its data, and on the
reference drains that open reads 24.57 MB or more after its probe, so the
sample's probe and directory reads have normally finished by then and the
drain issues about S ranged opens.

**Not chosen.**

- Weighting the fraction by per-column bytes from the catalog: it needs a
  catalog format change and the ingest and fold work to fill it, for a
  figure the statement's own first probe already measures.
- A fixed weight per column (`body` heavy): a guess about one tenant's data.
- Letting read-ahead claim whole-object heads past the route boundary: of the
  9 to 12.5 s per round it would address only the pauses at the boundary,
  3.7 to 5.6 s, and not decode finishing after the call's last byte.
- A running count, switching at the first take where covered verdicts lead:
  at one covered verdict to none it switches, and one-way, so on a tenant of
  mixed coverage the route, GET count and bytes moved would depend on which
  probe finished first and could differ between identical cold runs.
- Deciding without holding read-ahead: every partition would claim a ranged
  read-ahead behind its first open before the decision, so at 64 partitions
  the 128 largest objects, 7.70 GB of 13.61 GB, would still be read with
  read-ahead.
- Letting read-ahead claims fill the sample: `top_up_prefetch` claims on the
  first pending poll of a partition's current open, so at 64 partitions the
  first partitions polled would fill the 64-segment sample with their takes
  and claims, and the rest would take past it before the decision, ranged.
- A take past the sample waiting for the decision: the decision can need a
  sibling partition's consumer to keep polling it, the dependency the fan-out
  narrowing amendment bounds at 30 seconds.
- `request-minimal` as the default policy: it gives up the ranged route for
  the statements that save bytes on it (decision A3).

**Cost.** On a tenant whose objects differ in how much of them one
projection covers, the route of every later segment follows the majority of
the S largest. When most of those read whole, a later segment that would have
read ranged below 0.75 coverage is opened whole: it moves up to its whole
size where the ranged read would have moved its projected pages, and pays one
request where the ranged read would have paid several. When most of the
sample reads ranged, later covered segments keep today's probe. Because S is
the partition count, the same statement on the same tenant can route its
later segments differently at 32 and at 64 partitions. Under ADR-1195's
aggregate partition amendment (issue #5398) the count follows the
statement's shape and host, so a statement still routes the same way on
every run.

The hold costs every full drain that does read ranged, the statements A2
exists for. A partition's read-ahead starts at the wake after the decision
instead of with its first open: after the slowest sample open's probe and
directory reads, about one to two request latencies (70 ms each on the
reference profile) when the sample's opens start together. Without the
wake-up it would start only when the partition's own open next resolved,
about three latencies, and that alone reaches the band below. The A3
one-column statement (`SELECT COUNT(*) FROM logs WHERE "AdvEngineID" <> 0`)
is such a drain, since a `NumNotEq` arm is route-neutral. It is bound by
requests and measured 1.97 s cold in a probe and 2.05 s in the sweep, at the
edge of A3's under-2 s band. It may move by up to about 0.2 s.

**Expected** (predicted from the srv2 cells in comment 7928994101, then
measured against pre-registrations on #5398; the measured column cites the
comment that reports each figure):

| figure | expected | miss | basis | measured |
|---|---|---|---|---|
| ten full scans, sum at 64/64 over 32/32 (cost-based, cache on) | about 0.99 | above 1.02 | predicted from the request-minimal cells, 0.994, comment 7928994101 | 0.9995 (old binary 1.068), srv4, comment 8039278238 |
| ten full scans, sum at 32/32 | 85.4 s plus or minus 3% | outside | predicted from the cost-based cell, 85.39 s, comment 7928994101; base-a rounds spread 292 to 300 s | 85.42 s, srv4, comment 8039278238 |
| GETs per full scan without the cache | request-minimal count plus at most the partition count | above | predicted from the decision; counts in comment 7930678285 | exactly plus 32 at 32/32 and plus 64 at 64/64, every statement, srv3, comment 8012061692 |
| ranged opens per full scan | at most the partition count | above | predicted from the decision: the sample's opens, with no take past the sample before the decision | one per partition, read from the no-cache GET count above (the HTTP stats carry no open counts), srv3, comment 8012061692 |
| the A3 one-column statement, route | ranged and whole open counts as today | any change | predicted: its sample's verdicts are ranged, so the route stays as today | unchanged, read from the scan GETs and scan wire bytes (the HTTP stats carry no open counts): identical for both binaries, 800 and 312,736,692 on every try, comment 8037686717 |
| the A3 one-column statement, cold wall | at most 0.2 s above its 2.05 s sweep figure | above | predicted from the hold with the wake-up, one to two request latencies | median 1.953 s, 0.032 s below the old binary's in the same session, comment 8037686717 |

**What this makes false elsewhere, fixed with the code change.** The
`logs_scan` module doc says every relevant segment is opened "through the
read route chosen for it below" and that a cold full drain's GET count
equals the static deal's; both gain the full-drain exception. ADR-0102's
#5335 amendment says the same two things and carries a pointer here, as
does ADR-0904 decision 3 ("opens by column chunk ... exactly when").
`docs/query-engine.md` describes the route as the column-count estimate
followed only by the per-object coverage crossover (the projected-fraction
paragraph of the break-even section), and says a partition issues its next
segments' ranged opens each time after the current open has been polled
("The ranged fast path's per-partition pipeline"); both gain the full-drain
sample and decision. The `ranged_opens` row in
`crates/ravel-bench/cost_regression_bands.toml` pins request-minimal at zero
and is unchanged.

**Tests the code change adds.** In ravel-sql `logs_scan`:

- A full drain over objects narrow by count and wide by bytes, partitions
  polled in turn, issues S ranged opens and then only whole opens with no
  probe, and claims no read-ahead.
- The same drain over objects narrow by bytes too opens every one ranged,
  claims no read-ahead before the decision and claims it as today after.
- A mixed drain whose sample holds one covered object among ranged ones,
  run twice with the covered object's probe finishing first and then last:
  in both runs every segment taken after the decision routes as today.
- A mixed drain whose sample is mostly covered, run with the ranged objects'
  probes finishing first and then last: in both runs every segment taken
  after the decision opens whole.
- A static-deal scan of the first fixture routes exactly as today.
- A ranged full drain whose first open resolves before the decision claims
  read-ahead on the wake after the decision, without waiting for its next
  segment's open.
- The first fixture under `byte-minimal`, and under `cost-based` with an
  explicit `--logs-request-cost-bytes`, routes and reads ahead exactly as
  today.

The tests the three-request-cost amendment names are expected to stand.
Decision A2's pins, `a_partition_prefetches_its_next_segments_ranges` and
`the_share_is_at_least_two`, and the prefetch tests
`a_fallback_reopen_drains_the_prefetches_behind_it` and
`a_prefetch_refused_by_the_memory_budget_reopens_sequentially` (ravel-sql
`logs_scan::scan`) build their fetcher with `ranged_fetcher`, which sets no
projection break-even. That is a configuration this rule leaves unchanged,
so they stand, and they keep showing that the pipeline is untouched outside
`cost-based`. The code change adds `cost-based` variants of the two A2 pins,
with a profile-derived break-even, whose route is decided before the held
GET. The server-level check follows `logs_fetch_policy_e2e`, which already
asserts both open counters.

```mermaid
flowchart LR
    T[full drain takes or claims a segment] --> P{ranged_projection_pays?}
    P -->|no| W[whole-object open]
    P -->|yes| S{in the first S ranged-routed segments?}
    S -->|yes| R[ranged open: probe, directories]
    S -->|no| D{route decided?}
    D -->|no| R
    D -->|yes: most of the sample covered| W
    D -->|yes: otherwise| R
    T -.-> H{read-ahead claim: route decided?}
    H -->|no| N[not claimed]
    H -->|yes| A[A2 claim, ranged heads only]
    R --> C{coverage crossover}
    C -->|covered| CW[sample open: record covered; read whole]
    C -->|ranged| CR[sample open: record ranged; place ranges]
```
