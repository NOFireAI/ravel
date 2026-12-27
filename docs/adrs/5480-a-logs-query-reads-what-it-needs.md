# ADR-5480: A logs query reads what it needs, not what object size and partition count dictate

Status: Accepted (2026-12-25); partly implemented (decisions 3, 4, 5 and 7, and the size order amendment).
Decision 6 is withdrawn (block queue withdrawal amendment, 2026-12-27).
Epic #5480. The number is the epic issue number. It changes no persistent
format, no commit protocol and no object size.

## Context

The engineering review of 2026-12-25 names this its third design finding:
the bytes and requests a query spends follow the object's size and the SQL
partition count, where they should follow the statement. The review asks
to keep the two-object commit, to let selectivity, the remaining `LIMIT`,
request prices and latency decide the read, to bound speculative I/O apart
from decode parallelism, and to charge any extra range GETs. It warns that
a global policy switch helps one statement and hurts another.

The tree at `c8ae7488a` does this:

- An object at or under 18.9 MB is read whole. The bound is
  3 x (70 ms x 90 MB/s), two constants of the cost profile
  (crates/ravel-types/src/cost_profile.rs:169-179). Server parts average
  7.16 MB, so none is range-read.
- Off the TopK threshold route, segments under the bound skip planning
  only when there are at least as many as partitions (ADR-2677's
  partition-count amendment, `skips_sub_bound_plans`,
  crates/ravel-sql/src/logs_scan/plan.rs:645-671). Otherwise the plan pass
  reads each one whole, and every partition waits for the whole pass.
- On the whole-segment fast path, a scan with no pushed fetch and no
  active TopK reads ahead `max(permits / partitions, 2)` ranged opens per
  partition (`fast_path_prefetch_share`,
  crates/ravel-sql/src/logs_scan/scan.rs:469). Every other scan has a share
  of 1, which is no read-ahead. Neither has a byte or request budget of its
  own, and the first wave of a scan opens one unit per partition.
- A time-ordered TopK reads each candidate L0 object whole (issue #5355).
  Stage A of ADR-5173 gives compacted objects row-group units. An L0
  object is usually one row group, so it gets nothing from stage A.

### Measured bottlenecks

Each row is wire bytes the answer did not need. (The wire figures are of
completed reads only, and Q82's is far too low: see the interface correction
below.)

| Statement | Arm | GETs | Wire | Cold seconds | Source |
|---|---|---|---|---|---|
| Q81, `LIMIT 100`, no `ORDER BY` | 16 partitions | 21 | 2 MB | 0.181 | issue #5467 body; sweep in issue #5463, comment 8048289044 |
| Q81 | 32 partitions, the derived default on 16 cores | 61 | 261 MB | 0.313 | same |
| Q82, `regexp_like`, `LIMIT 100` | 16 partitions | | 28 MB | 0.22 | issue #5467 body |
| Q82 | 32 partitions | | 58 MB | 0.33 | same |
| Q10, selective scan | cost-based, the default | 1,916 | 13.39 GB | 7.57 | issue #5466, comment 8053570045 |
| Q10 | byte-minimal | 4,246 | 3.50 GB | 4.75 | same |
| Q69, `ORDER BY ts DESC LIMIT` | cost-based | | | 1.36 | issue #5072, comment 8047118481 |
| Q69 | byte-minimal | | | 3.08 | same |
| q27, `ORDER BY ts LIMIT 10`, uncompacted | 8,424 small L0 objects | | 0.33 GB | 0.301 | issue #5355 body; run in issue #5200, comment 7879141815 |
| q27 | 1,053 large L0 objects | | 1.38 GB | 1.029 | same |

Q81's 260 MB is the plan pass reading 16 to 31 objects whole because the
scan held fewer of them than its 32 partitions (issue #5467, comment
8052220070). Q82 has no plan pass: more partitions open more segments
before the `LIMIT` ends the scan. Q10 moves 9.9 GB of columns and blocks it
does not want, because every part is under the bound. Q69 shows the other
side: byte-minimal as a global policy plans about 1,873 parts before the
TopK bound applies.

### Already decided elsewhere

- **Issue #5466, the per-object read decision.** An amendment to ADR-2677
  decision 2 is in review as PR #5477, with its bands pre-registered on the
  issue (comments 8053231861 and 8053570045).
- **No TopK partition cap** (ADR-5173's open question 2 amendment, issue
  #5463).
- **Exact-typed aggregates plan at their own partition count** (ADR-1195's
  aggregate partition amendment). Decided there; its code is issue #5398.

## Decision

```mermaid
flowchart TD
    S[logs statement] --> T{confirmed ts TopK?}
    T -->|yes| TR[threshold route, ADR-5173 stage A: unchanged, no cap]
    TR --> L0{candidate at or under the whole-object bound?}
    L0 -->|no| RG[row-group units]
    L0 -->|yes, decision 6 on| BL[object entry, expanded to block entries when taken]
    L0 -->|yes, decision 6 off| WH[one unplanned whole read]
    T -->|no| LIM{carries a fetch or a limit hint?}
    LIM -->|yes| D3[decision 3: one sub-bound segment is enough to skip the plan pass, when the limit is under the rows those segments hold]
    D3 --> D45[decisions 4 and 5: bounded start under the speculative budget, expand on low yield]
    LIM -->|no| FS[full scan or aggregate: every read is needed, permits bound it as today]
    D45 --> OBJ
    FS --> OBJ[per object: whole, or probe and ranges, by ADR-2677 as amended for #5466]
```

(The "decision 6 on" branch is withdrawn: see the block queue withdrawal
amendment below.)

### 1. The reader changes; the format and the commit do not

Blocks of 8,192 records inside row groups of 32 blocks already give a
reader small prunable units inside a larger object. Nothing here needs a
larger L0 object, a new section or a second commit object.

### 2. The per-object read is ADR-2677's to decide, inside three limits

Issue #5466 and PR #5477 own the rule that lets a scan probe and
range-read an object under the bound when the bytes it wants are a small
part of it. This ADR does not restate that rule. It sets what the rule must
keep, as the owner decided on 2026-12-25:

- Prices come from the operator's settings and from what the scan itself
  measured. A tenant cannot set the policy, and no part of it is settable
  per request. ADR-0904 decision 4 stands.
- Every probe and every range is charged as a request under the phase that
  issued it.
- The default changes only if every pre-registered band holds.

Its implementing task takes a place in the planner queue below.

### 3. A limited scan needs one small segment to skip the plan pass

`skips_sub_bound_plans` uses `needed = 1`, as the threshold route already
does, for a scan that meets both of these:

- it carries a fetch or a limit hint of `n` rows;
- `n` is less than the summed row counts of its sub-bound segments, taken
  from the catalog entries the scan already holds. An entry with no row
  count counts as zero.

Its sub-bound segments are then never read whole in the plan pass. Every
other scan keeps `needed = target_partitions`: a full scan, an aggregate,
and a statement whose limit is at least the rows those segments hold. In
a scan made only of sub-bound segments, a limit that large cannot end the
scan before every one of them is read, so skipping their plans would save
no bytes and would cost the striping the partition-count amendment exists
for. A scan that also holds larger segments is the accepted exception: its
limit can fill from those alone, and the plan pass still reads the small
ones whole, as it does today.

One cost is accepted. An unplanned segment has one owner. A statement with
a small limit and a rare predicate, over fewer sub-bound segments than
partitions, reads every segment anyway, and after this change each is
decoded by one partition where today its blocks are striped over all of
them. Decision 5's widening does not recover that, because an unplanned
segment is not split. The segments are at most 18.9 MB each. C3's
acceptance and its bands include that statement: a rare predicate with
`LIMIT 100` over 4 sub-bound segments at 32 partitions with a read cache
wired. Its band is written on issue #5467 from main's figure before the
run, and a miss sends the rule back here.

One thing is checked first. The code read behind this (issue #5467,
comment 8052220070) ran no EXPLAIN, so whether Q81's scan carries
`limit_hint=100` is not known. Run R4 traces Q81 at 16, 24 and 32
partitions with decision 7's route fields before the task is specified. If
Q81 carries neither, the task is respecified on that result and this
decision's text is amended.

Expected: Q81's plan pass reads no whole object at 16, 24 and 32
partitions (`planWholeObjectWireBytes` is 0). Its total GETs and wire at
32 partitions are banded on issue #5467 after R4, which shows what the
skip route's scan phase moves at 24. The reference is the 16-partition
row, 21 GETs and 2 MB. The first wave of a limited scan can still open
every unplanned object it holds, and Q81 holds 16 to 31, so the bound on
that wave is decision 4's, and the 64-partition band belongs to it. (That
band is withdrawn: see the interface correction below.)

### 4. Speculative I/O has a budget of its own

A read is speculative when the statement has not yet shown that it needs
it: a read-ahead open, or a first-wave open of an unplanned object, in a
scan that a `LIMIT` can end early. Such reads draw from a budget in bytes
and in requests, one for each scan (see the interface correction below). The budget does not derive from
`--sql-partition-count` or from the decode gate.

- It binds a scan that carries a fetch or a limit hint and is not on the
  threshold route. A full scan or an aggregate needs every read it issues,
  and the GET permits bound it as today.
- For a scan with a pushed fetch there is no read-ahead today, so the
  budget acts on its first wave of opens. Read-ahead is paced only for a
  scan that carries a limit hint and no fetch.
- The first wave is the case decision 3 hands over: Q81 holds 16 to 31
  unplanned objects and would open one per partition. Its band at 32 and
  at 64 partitions, in unplanned whole-object opens before the limit
  fills, is written on issue #5490 before the run.
- It does not bind the threshold route. ADR-5173's amendment of 2026-12-25
  measured that route across partition counts and decided against a cap.
- It paces. It never refuses a statement and never truncates a result, so
  it is not one of ADR-5060 decision 7's budgets, which stay report-only.
- (The statement this is for, its band, and the order of the tasks are
  changed by the interface correction below. The budget alone missed that
  band: see the size order amendment below.)
- Starting values are 64 MiB and 8 requests in flight (predicted), set by
  `ravel-server` flags. Against 32 GET permits, the request figure binds
  small ranged reads and the byte figure binds whole-object opens: seven
  of Q81's 9 MB objects at once, not 31. The stats report the bytes and
  requests drawn and the waits on the budget.

### 5. An unordered LIMIT starts small and widens on low yield

A limited scan off the threshold route opens units up to the speculative
budget, not one wave per partition. When the rows returned per unit opened
say the limit will not fill from what is open, it doubles the units in
flight, up to every partition.

The result is checked against an oracle: the rows are a subset of the full
scan's rows, there are exactly `min(n, total)` of them, and filters,
erasure and dedup apply as in a full scan. The acceptance test runs that
check at 1, 16, 32 and 64 partitions.

Expected, at 32 partitions, cold (predicted): Q82 at most 35 MB of wire,
against 58 MB. (Both figures, and the doubling step, are replaced by the
interface correction below. Which objects are opened first is changed by the
size order amendment below.)

The plan barrier stays. Streaming the plan pass into the scan (issue
#3081) would retire it for every shape and is a larger change.

### 6. A time-ordered TopK takes blocks from a small object

(Withdrawn before any of it was built: see the block queue withdrawal
amendment below.)

This authorizes part of ADR-5173's stage B: block entries for objects at
or under the whole-object bound, which is the shape of an uncompacted L0
object. Row-group units of larger objects stay as stage A left them.

ADR-5173 names three inputs to a stage B decision. Two are in.

| Input | Answer | Source |
|---|---|---|
| Open question 1, the cost of a small ranged GET | not measured | the stage A re-measure did not run it (issue #5173, comment 7757101863) |
| Open question 2, how far a 32-partition scan goes past the needed units | inside `2 x P` at every count, 38 at most | ADR-5173, open question 2 amendment |
| Open question 6, where the bytes go | of 6.96 GB over the eight statements, cold: 2.45 GB unit reads, 2.76 GB small objects read whole, 1.75 GB plan reads | issue #5173, comment 7757101863 |

That re-measure recommended against starting stage B, because a block
queue over row-group units can shrink only the 2.45 GB. This decision
agrees for those units and leaves them alone. It goes after the 2.76 GB,
the small objects read whole, and after the L0 case of issue #5355.
ADR-5173 says that case needs the read of a small object stated and "no
block queue". A stated read of a small object recovers the columns the
statement does not project. Block entries add pruning by time inside the
object, and how much that gives is not known: rows sort by stream first.
The owner chose on 2026-12-25 to build the block entries without measuring
that first.

ADR-5173 lists seven conditions on the ADR that decides stage B. This is
how each is met.

| ADR-5173 condition | Rule here |
|---|---|
| 1. Every queue entry has a stated pair, and a close never passes an entry without one | An object under the bound enters the queue as one entry keyed by its catalog `ts` pair. When it is taken, one tail read expands it into block entries keyed by each block's level-0 `min_ts` and `max_ts`. An entry with an absent or inverted pair, and a KEY_IDX-probed object, have no pair: they sort ahead of every entry that has one, in both directions, and are never excluded. The sort key of every other entry is the value the bound test reads |
| 2. No latch | A take is one block, every time. Nothing widens after a count of takes |
| 3. A unit of several blocks is specified and tested | There is none. A block is taken at most once, and the property test models that. The price is requests: an object whose blocks all survive costs up to its block count times `3 x c` ranges where it cost one GET. The ranged GET measurement and the bands decide whether that holds. If it does not, the ADR-5173 amendment specifies a take of several blocks, with this condition's tests, before any code |
| 4. The read of a block of a small object is stated | The block's projected pages and their dictionary pages, as ranges with a 64 KiB gap. The size crossover does not apply to a block unit. Blocks are admitted to the read cache one by one |
| 5. Figures use the real column count | `ts` and `stream_ref` are always read: 4 stored columns for the eight TopK statements, 5 for Q69. At most `3 x c` ranges a block, and a bridged-byte budget of `(3 x c - 1) x 65,536` |
| 6. Each statement's band comes from its own baseline | Written on issue #5355 before the run, for q25 and q27 on both L0 arms and for Q68 to Q75 |
| 7. Its changes to other ADRs are listed in full | Under "Changes to other ADRs" below |

Five more rules follow from today's evidence and from the queue as it is
built.

- **No eager plan.** No tail read of an object precedes the bound that
  could exclude it. An object is expanded when it is taken, not before.
  Q69 under byte-minimal is what an eager plan costs.
- **An expansion in flight holds the queue open.** Today's queue has a
  fixed length once published and only shrinks, so a partition that finds
  it empty is done (crates/ravel-sql/src/logs_scan/plan.rs, `UnitQueue`).
  Expansion breaks that: while an object's tail read is in flight, its
  blocks are in no queue, and some may sort ahead of the current head.
  So while any expansion is outstanding, no partition closes the queue on
  an excluded head, and no partition treats an empty queue as the end. A
  partition in that position waits and is woken when an expansion ends.
  An expansion ends when its blocks are published, and also when it fails
  or is dropped, so a waiter cannot hang on one that never publishes. A
  failed or dropped expansion fails the statement with its error: the
  object's blocks were never read, so no partition may finish as if they
  had been. The
  ADR-5173 amendment states the waiting state against the code, which has
  none today. The property test models expansions in flight, failed ones
  included, and compares the top `k` with a full scan's.
- **The first task is ADR-5173's open question 1**: the wall time of
  2,000 ranged GETs at 16 KiB, 64 KiB, 512 KiB and 3.4 MB through the
  server's own adapter at 32 permits. ADR-5173 makes this the first task of
  whatever decides stage B, and its re-measure (issue #5173, comment
  7757101863) did not include it. The result sets the smallest object that
  is expanded. Under it, an object keeps its one whole read.
- **The second task is the text.** An amendment to ADR-5173 states the
  queue rules above against the code as it stands, with every file and
  line, and passes the fleet review before any code task is specified.
- **Off by default.** It is built behind a setting. The default changes
  only if every band on issue #5355 holds on both L0 arms, with identical
  rows, and Q68 to Q75 on compacted data are no more than 5 percent
  slower.

Order carries correctness here, where it carries none in stage A. This is
the one high-risk task of the epic. It goes out alone.

### 7. Each scan reports the route it took

The query stats gain, per logs scan: the count of segments at or under the
bound, the `needed` it was compared with, whether their plans were
skipped, and the route taken. The unplanned route also records its open
shape (issue #2826). These fields change no routing input. Runs R4 and R5
read them.

The searchbench adapter keeps the per-phase GET counts it drops today
(issue #5405), so a run can check a request budget per phase.

### 8. How a read change is measured

This is run R5. After each read change lands, one paired cold suite runs
on one m8gd.4xlarge against the kept 1B tenant, old binary and new in
alternating order. The bands are on the change's issue before the box
starts. It reads decision 7's route fields and the per-phase GET counts.

- No statement class gets slower to improve the mean. The guard set is
  Q01, Q07, Q31, Q66, Q68, Q69, Q72 and Q73, each at most 5 percent slower.
- Rows are identical.
- Requests stay within the per-phase budget the change's issue states.

## Rejected alternatives

- **Keep one process-wide policy and nothing else.** Selective scans keep
  reading 7 MB parts whole. Q10's 9.9 GB stays.
- **Byte-minimal as the global default.** It wins Q10 and loses Q69 (3.08 s
  against 1.36 s) and Q07 (8 percent slower). This is the switch the review
  warns against.
- **The small fix for #5467 and nothing more.** It removes Q81's plan
  reads and leaves Q82, which has no plan pass.
- **Go straight to streaming plans (#3081).** It retires the plan barrier
  for every shape. It is the largest change on the list and gives Q81
  nothing soon.
- **Count the larger segments' runs toward the partition count** (candidate
  B on issue #5467). More general, and it needs a suite run to show it
  does not move full scans.
- **Measure L0 block pruning before building decision 6.** This was the
  recommendation. The owner chose to build. The cost of being wrong is
  bounded by "off by default" and by the bands. (Decision 6 is withdrawn: see
  the block queue withdrawal amendment below.)
- **A cap on a TopK's units in flight.** Decided against on 2026-12-25 in
  ADR-5173, on a five-point sweep.
- **Larger L0 objects, or a new index section.** The format already has
  the units. A format change would be a frozen-contract change for a
  reader-side problem.

## Consequences

- A limited statement stops paying for its partition count. Q81 at the
  default reads megabytes where it read 261 MB.
- Three more settings on `ravel-server`: two for the speculative budget
  and one for block units. Flag parsing is within 8 KiB of its stack limit
  (issue #5444), which lands first under epic #5479.
- An unordered `LIMIT` may return a different valid set of rows than it
  does today. SQL allows that. Guides that show such a statement's output
  need a check.
- Decision 6 may land and prune little. Then it stays off, and issue #5355
  records the measurement. (It does not land, and there is no setting for
  block units: see the block queue withdrawal amendment below.)
- Every task here edits the logs scan planner in `ravel-sql`, so they land
  one at a time, and they share that queue with the task for issue #5466.

## Changes to other ADRs

- **ADR-2677, the partition-count amendment (2026-10-11).** Narrowed by
  decision 3: a scan with a fetch or a limit hint under the rows its
  sub-bound segments hold needs one such segment. The amendment is written by decision 3's task, after PR #5477
  lands, because both edit that file. The same task corrects the two stale
  code pointers issue #5467 reports there.
- **ADR-3326, the serve-if-fits amendment.** A note: withholding
  serve-if-fits now also follows the skip of decision 3.
- **ADR-5173, "Stage B".** Decided for objects at or under the
  whole-object bound by decision 6. The amendment that states it, written
  by decision 6's second task, also lists what stage B changes: ADR-5009
  decision 1 and the first item of its 2026-12-13 text, ADR-2414 A1 to A3,
  ADR-0904 decision 3 and ADR-0996 decision 2 (a block-exact read is not
  priced by the request cost), ADR-5087 decision 1, and ADR-2677's
  threshold-route amendment of 2026-12-15 (a segment under the bound is no
  longer unplanned on that route when decision 6 is on). (None of these ADRs
  changes: see the block queue withdrawal amendment below.)
- **ADR-0904 decision 4, ADR-5060 decision 7, ADR-0102's plan barrier.**
  Unchanged.
- **ADR-0102, the #5335 amendment.** Narrowed by the size order amendment
  below: a fast-path scan that a limit can end early is dealt in ascending
  object size.

## Task decomposition

C4 and C5 are one task: see the interface correction below.

Final ids and sub-issues are set after approval. The planner queue is the
order below. The task for issue #5466 belongs to the session that opened
PR #5477, and nothing here is dispatched into `ravel-sql` while it is in
flight. (C7 ends after its first step: see the block queue withdrawal
amendment below.)

| ID | Title | Crates | Acceptance test | Risk |
|---|---|---|---|---|
| C1 | Decision 7: issue #5405, per-phase GET counts in the searchbench adapter | benchmarks | phase keys sum to the total GET count in `searchbench.test.sh` | low |
| C2 | Decision 7: the route fields, with issue #2826 | ravel-sql | `stats_json::tests::plan_route_reports_sub_bound_count_and_needed` | low |
| C3 | Decision 3: issue #5467. The epic's reachability test: it runs through the SQL entry point | ravel-sql | `logs_limit_route::limited_scan_reads_no_whole_object_in_plan`, at 16, 24 and 32 partitions; `logs_limit_route::limit_at_or_above_segment_rows_keeps_the_plan`, where the plan pass still reads the small objects whole; and the accepted-cost statement (a rare predicate with `LIMIT 100` over 4 sub-bound segments at 32 partitions with a read cache), run and reported against its band on issue #5467 | medium |
| C4 | Decision 4: the speculative budget | ravel-query, ravel-sql, ravel-server | `logs_scan::scan::tests::read_ahead_stays_within_budget_at_any_partition_count`, and `logs_limit_route::first_wave_of_unplanned_opens_stays_within_budget`, over more unplanned segments than the budget admits, at 32 and 64 partitions | medium |
| C5 | Decision 5: bounded start and expansion | ravel-sql | `logs_limit_route::low_yield_expands_and_matches_oracle` | medium |
| C8 | The code for ADR-1195's aggregate partition amendment, issue #5398. Decided and built outside this epic; listed for its place in the queue | ravel-sql | as that amendment states | medium |
| C7 | Decision 6: issue #5355, in three steps: the ranged GET measurement, the ADR-5173 amendment, the build | ravel-sql, ravel-query | `logs_topk_threshold_fetch::small_l0_objects_fetch_only_admissible_blocks`, and a property test, against a full-scan oracle, in which no block is taken twice, no close passes an entry without a pair, and neither a close nor an empty-queue exit happens while an expansion is in flight | high: order carries correctness |

C3's test must fail against a rule that still needs one segment per
partition, and against one that skips the plans of a scan whose limit is
at least the rows its sub-bound segments hold. C5's must fail against a
scan that returns a row the full scan does not.

## Correction (2026-12-26): the interface correction, decisions 4 and 5 are for Q82 and land together (#5490, #5491)

<!-- amendment-applies: sections="Measured bottlenecks|3. A limited scan needs one small segment to skip the plan pass|4. Speculative I/O has a budget of its own|5. An unordered LIMIT starts small and widens on low yield|Task decomposition" pointer="interface correction" -->

This is the interface correction. The statement counters add a GET's bytes
when its body has arrived in full, so a read that a satisfied limit abandons
adds no bytes (issue #5545). The wire figures behind decisions 4 and 5 came
from those counters. Run R6 read the network interface around each call
instead, after decision 3 was built.

| Statement, 32 partitions, cold | Interface MB | Counter MB | Abandoned MB | Seconds | Source |
|---|---|---|---|---|---|
| Q81 | 17.2 | 2.6 | 13.2 | 0.178 | issue #5480, comment 8093186112 |
| Q82 | 490.4 | 57.9 | 428.2 | 0.333 | same comment 8093186112 |
| the six others with a `LIMIT` and no `ORDER BY` | 143.3 to 413.3 | 133.9 to 381.2 | 3.2 to 19.8 | 0.274 to 0.542 | same comment 8093186112 |

**Decision 4 is for Q82, not for Q81.** Decision 3 already took Q81's first
wave down to 17 MB. Q82 is a pushed fetch on the whole-segment fast path:
each of the 32 partitions opens its first segment at once. The 58 MB that the
counter shows at the median is one or two objects read to the end. The limit is then full,
and the other opens are dropped part way. That is the first wave
that decision 4's second bullet describes.

**Decisions 4 and 5 land in one change.** The compacted log objects of this
tenant have a median of 37 MB and the largest is 112 MB (the tenant's
listing, run R6). A budget of 64 MiB admits one of them at a time. Alone,
that would serialise a scan whose limit does not fill: a rare match under a
`LIMIT` would lose the parallelism of 32 partitions. Decision 5's widening is
what prevents it, so neither ships without the other.

**The budget is lifted once, and wholly.** It replaces decision 5's doubling.
A scan starts under the budget. As soon as one unit has been drained and the
statement still wants rows, the budget stops applying to that scan: every
waiting partition opens at once, those opens draw on neither the bytes nor
the requests, and the scan runs from there as it does today.

The moment is the poll that finds the first unit exhausted. That poll comes
after the unit's last batch was handed up, or after the unit emitted nothing.
The budget is lifted in it whether or not the partition has another unit: a
partition that owns one object ends its stream there and is not polled again.
What is checked in that poll depends on the scan:

- With a pushed fetch, the scan's rows are the statement's rows. The budget
  is lifted if the rows that all partitions emitted are fewer than the fetch.
- With a limit hint only, an inexact filter sits above the scan, and the scan
  cannot know how many of its rows that filter keeps. Its own count says
  nothing and is not used. The budget is lifted without a check.

The second case can lift the budget early. An operator that buffers, such as
a round-robin repartition, polls the scan ahead of the filter, so a first
unit that fills the limit can still be found exhausted before the scan is
dropped. The waiting partitions then open and are abandoned, at no more than
today's cost.

**What it can cost.** A scan whose first unit does not fill the limit pays
that one unit, opened and drained by one partition, before the others start.
It pays it once, whatever its rows look like. At `k` units a partition that is
about `1/k` more time. The worst case is one unit a partition and no match,
where the scan takes about twice today's time. Two other rules were
considered and lose:

- *Doubling.* From one open object to 32 partitions it takes five rounds,
  each a full object read.
- *Opening as many units as the yield so far says are needed.* When the first
  unit returns 99 of 100 rows and no other returns any, it opens one object a
  round. The objects are sorted by stream, so matches do cluster like that.

The price is a scan whose first unit returns some rows and not enough. It
then opens at full width and abandons what it abandons today.

**What the budget is and whom it binds.** This replaces the wording of
decision 4 where they differ.

- *Scope.* The budget, its count of units in flight, the count of emitted
  rows and the lift belong to one execution of one scan node, not to the
  statement. A statement with two limited scans under a join would hang on a
  shared budget: the join does not poll one side until the other is done, so
  a unit admitted on the side that is not polled would keep the other side
  waiting. A node that runs again starts a new budget.
- *Which scans.* Only one whose limit is below the summed row counts of its
  relevant segments: the comparison of decision 3, over all of them and not
  only the small ones. A larger limit needs every read.
- *Which units.* A segment on the whole-segment fast path and an unplanned
  unit draw on the budget. A planned unit does not, but finding one exhausted
  lifts the budget as any other does.
- *How long.* A unit takes one admission before its first open. It covers
  every reopen of that unit. It is returned, and waiters are woken, when the
  unit is exhausted, when its partition reaches its fetch, and when the
  stream fails or is dropped. An open that returns no scan counts as
  exhausted. A read-ahead that a revocation drops returns its own. With a
  pushed fetch, an admission returned after the emitted rows reached the
  fetch is not handed on: nothing more is needed.
- *One object is always admitted.* A unit larger than the byte budget is
  admitted when no other unit of the scan is. Without that rule a 112 MB
  object could never start.
- *Order.* A partition takes its unit, then the admission, and then its turn
  in the fetch-memory fan-out. One that waits for an admission holds no turn
  and no reserved bytes. In the other order the waiters look like siblings
  that hold memory, a refused open waits for them, they wait for its
  admission, and the statement fails when the refusal times out. A read-ahead
  has its admission already and stays in its slot until the turn, where a
  revocation can reach it.
- *Memory refusals.* The budget must not fail a statement that succeeds
  today. Few partitions hold a turn while the budget binds, so a refused open
  can find no sibling to wait for, which today ends the statement. If
  partitions are waiting for an admission at that point, the refusal lifts
  the budget and queues behind them instead. And a refusal under the budget
  narrows the fan-out to the few that hold a turn: the lift restores it to
  the partition count, and a later refusal narrows it again.
- *Read-ahead.* The lift also wakes a partition whose read-ahead was held.

**Bands, on medians of cold tries, counted at the interface.** They replace
the figures of decisions 4 and 5.

| Statement | Partitions | Interface MB | Seconds, new over old | Source |
|---|---|---|---|---|
| Q82 | 32 | at most 80, from 490.4 | at most 1.10 | predicted: one object in flight, 37 MB at the median. The figure varies: the opens that completed in run R6 read 21 to 146 MB a call |
| Q82 | 64 | at most 80, from 347.6 | at most 1.10 | predicted: the budget does not follow the partition count |
| Q82's shape with a regular expression that matches nothing | 32 | at most 1.02 of the old figure | at most 1.10 | predicted: one unit more, over the units a partition that the readout states |
| Q76 to Q81 and Q83 | 32 | at most the old figure | at most 1.05 | predicted: none has a first wave of large objects |

(Run R7 missed the first two rows: see the size order amendment below.)

The third row is the one that can sink the design. If it misses, the budget
is lifted sooner, when the first unit has handed up a stated share of its
blocks without filling the limit, before anything else is changed. A run at
one unit a partition is reported beside it, against the predicted factor of
two.

Decision 3 hands decision 4 a band for Q81 at 64 partitions. It is withdrawn:
run R6 read 15.5 MB there, against 17.2 MB at 32 (issue #5480, comment
8093186112), so there is nothing left to bound. Q82 at 64 takes its place.

The acceptance test of C5 gains two cases: no row matches, and the first unit
returns one row fewer than the limit while no other unit returns any. In both
the scan reaches its full width after its first drained unit. Both cases run
on a scan with a pushed fetch and on one with a limit hint only, where the
first unit emits more rows than the limit and the filter above keeps too few.
Both run with several units a partition and with one unit a partition. A
third case joins two limited scans, each with more units than its budget
admits, and must finish. A fourth has the first open refused fetch memory
while other partitions wait for an admission, and must complete at full
width.
The test must fail against a scan that doubles, against one that sizes its
next opens by the yield, against one that keeps the budget, against one that
compares the hint with its own row count, and against one that waits for the
partition to be polled again.

## Amendment (2026-12-27): the size order, a limited scan opens its smallest objects first (#5490, #5491)

<!-- amendment-applies: sections="4. Speculative I/O has a budget of its own|5. An unordered LIMIT starts small and widens on low yield|Correction (2026-12-26): the interface correction, decisions 4 and 5 are for Q82 and land together (#5490, #5491)" pointer="size order amendment" -->

This is the size order amendment. Run R7 measured the budget of decisions 4
and 5 as built, on and off, with one binary.

| Statement | Partitions | Interface MB, off to on | Band | Seconds, on over off | Source |
|---|---|---|---|---|---|
| Q82 | 32 | 428.8 to 362.8 | at most 80: missed | 0.946 | issue #5480, comment 8124659514 |
| Q82 | 64 | 378.3 to 292.4 | at most 80: missed | 0.991 | same comment 8124659514 |
| Q82's shape, matching nothing | 32 | 13,956 to 13,914 | at most 1.02 of off: met | 1.004 | same comment 8124659514 |
| the same at one object a partition | 34 | 1,449.5 to 1,451.7 | reported | 0.982 | same comment 8124659514 |

**Why it missed.** The budget holds back the first wave until one unit has
been drained. In 37 of the 40 cold calls that unit was drained without
filling the limit, the budget was lifted, and the scan opened at full width.
The other three calls read 35 to 44 MB. The rows Q82 wants come from two of
the tenant's 17 sources, and a compacted object holds the streams of one
source or a few. By an inspection of all 395 objects, 190 hold enough matches
to fill the limit and the others hold none. A small object is drained first,
so it is the small objects without a match that lift the budget.

Lifting it later does not help. In a replay over the 395 objects, a rule
that waits until one or two objects' worth of rows has been drained leaves
the median at 32 partitions between 116 and 576 MB.

**The change is the order.** A scan the budget may bind, on the whole-segment
fast path, takes its relevant segments in ascending `object_size`, ties by
snapshot index, and deals them to its partitions as before: segment `j` in
that order goes to partition `j mod n`. "May bind" is the interface
correction's test: a fetch or a limit hint below the summed row counts of the
relevant segments, and no confirmed TopK. The order applies whether or not
the budget is switched on. Every other scan keeps its order. The catalog
entry already carries the size, so nothing is read to decide it.

An object that holds no match then costs a small read to rule out, where
today it costs whatever object the snapshot order put there. The 32 smallest
objects of this tenant are 42 MB together, and 10 of them can fill Q82's
limit.

It carries no correctness. A `LIMIT` with no `ORDER BY` may return any valid
rows, and every segment is still visited if the limit does not fill. Which
rows come back changes, as Consequences already says.

**It narrows ADR-0102.** That ADR's #5335 amendment kept the snapshot order
for a fast-path scan under a fetch limit or a limit hint, and said that object
size orders a full drain's queue and nothing else. Its size order amendment,
written with this one, says what changes there. The `j mod n` deal stays.

**What it costs.** A source that is found only in large objects loses: its
scan drains the small objects first and finds nothing in them. The replay
ran each of the 17 sources as the match at 32 partitions, with 20 percent and
with 0.1 percent of the source's rows matching. In 28 of the 34 cases some
object fills the limit; the table is over those. In the other six every
object is read under either order.

| Order and budget | Seconds, summed over 28 cases | Cases over 1.10 of the snapshot order at the same budget | Worst case, the same comparison | Source |
|---|---|---|---|---|
| snapshot order, no budget | 23.8 | | | predicted: replay |
| snapshot order, budget (the shipped default) | 24.5 | | | predicted: replay |
| size order, no budget | 10.5 | 4 | 1.53 | predicted: replay |
| size order, budget (the default after this) | 11.0 | 5 | 1.57 | predicted: replay |

The worst case is not a bound. A scan whose matches sit only in the last
objects of the new order, and in the first of the old one, reads nearly
everything where it read little. No order avoids that without knowing where
the matches are, and the old order has the same case with the objects
swapped. The replay is a model: it puts today's Q82 at 537 MB and 595 MB
where R7 read 428.8 and 378.3. It ranks the rules; it does not set a band.

The replay does not cover a second loss. A statement whose every row matches
opens as many of the smallest objects as it takes to hold its limit, where one
large object could have filled it. It shows where many objects hold only a few
rows each, as a quiet tenant's uncompacted hours can. This tenant is not such a
case: its smallest object has 3 rows and the next has 872. Every statement of
run R9 filters its rows, so R9 does not measure this loss.

**Rejected.**

- *Alternate the smallest object left with the next in snapshot order.* It
  was meant to bound the loss. In the replay its worst case is 1.88, and its
  sum is 13.1 seconds.
- *A lift that waits for more drained rows.* Above.
- *Skip an object by its stream directory.* It would need the predicate to
  name a stream label. Q82's does not.

**The budget stays on.** It missed its byte band, and in run R7 it slowed no
statement past its time band. Q82 read 15 percent less with it at 32
partitions and 23 percent less at 64. Once the size order is in, the replay
shows it matter only where a tenant has no small object: over the 262 objects
above 25 MB, the size order reads 828 MB alone and 55 MB with the budget. Run
R9 checks that it still costs nothing beside the size order.

**Bands of run R9**, on medians of cold tries, counted at the interface. Four
cells a statement: the old and the new order, each with the budget off and
on. The old order is a binary of the commit before the one that builds this.

| Statement | Partitions | Interface MB, new order | Seconds, new order over old, same budget | Source |
|---|---|---|---|---|
| Q82 | 32 and 64 | at most 80 | at most 1.00 | predicted: 2 to 13 MB in the replay |
| Q82's shape with a pattern that matches nothing | 32 | at most 1.02 of the old order | at most 1.10 | predicted: every object is read either way |
| Q82's shape, with the regular expression on `service.name`, matching every row of `valkey-cart` and no other | 32 | reported | at most 1.75 | predicted: 1.53 with the budget off and 1.57 with it on, in a replay with every row of the source matching |

The third row's prediction is a further replay, beside the 34 cases above. With
every row of a source matching, all 17 sources have an object that fills the
limit, and `valkey-cart` is the worst of them, as it is at 20 percent. 21
objects hold enough of its rows, and none of them is among the first 32 in size
order. A regular expression on `service.name` is evaluated above the scan, so
this scan carries a limit hint where Q82's carries a pushed fetch. It still
takes the fast path and the size order. The run confirms both with the scan
counters: `fastPathScans` 1 and `scansWithLimitHint` 1. The budget is then
lifted at the first drained unit without a check, as the interface correction
says for a hint.

Q76 to Q81 and Q83 take the planned route, where nothing changes (`fastPathScans`
is 0 in all their calls of run R7), so they are not run again.

If the third row misses, the size order is withdrawn. If Q82 misses its bytes,
the readout says why before anything else changes.

**Acceptance test.** Over segments whose sizes run against the snapshot
order, a limited scan opens the smallest first, at a pushed fetch and at a
limit hint, with the budget on and off. A full drain, a confirmed TopK and a
scan whose limit is at least the rows its segments hold keep the order they
have. The rows are checked against the oracle of decision 5. The test must
fail against a scan that keeps the snapshot order, against one that sorts
largest first, and against one that applies the new order to a scan with a
confirmed TopK.

## Amendment (2026-12-27): the block queue withdrawal, decision 6 is not built (#5355)

<!-- amendment-applies: sections="Decision|6. A time-ordered TopK takes blocks from a small object|Rejected alternatives|Consequences|Changes to other ADRs|Task decomposition" pointer="block queue withdrawal amendment" -->

This is the block queue withdrawal amendment. Decision 6 is withdrawn before
any of it was built. A time-ordered TopK keeps reading an object at or under
the whole-object bound with one whole read. No setting for block units is
added, and the ADRs that decision 6 would have changed stay as they are.

Decision 6 was chosen before two things were known.

**The objects did not grow.** ADR-5200's decision 2 would have made uncompacted
objects several times larger at high ingest rates, and it did not ship (client
sweep amendment). The trigger still cuts an object at 8 MiB of uncompressed
estimate, about 1 MB stored and 10,341 rows. A block holds 8,192 records, so
such an object has one or two blocks. There is almost nothing inside it to
skip. The large-object arm of issue #5355 came from a load with a larger target
than the default.

**A small range is not cheap.** Run R8 is the first step of task C7:

| Figure | L0 set (median 3.0 MB) | L1 set (median 7.2 MB) | Source |
|---|---|---|---|
| wall per GET of 64 KiB, 32 permits | 0.998 ms | 0.856 ms | issue #5355, comment 8124716506 |
| wall per MB of a whole read | 0.586 ms | 0.547 ms | computed from the same run: 1.625 ms at 2.77 MB, 3.923 ms at 7.17 MB |
| one small GET is worth | 1.7 MB | 1.6 MB | computed from the two rows above |
| object at which 5 small GETs cost one whole read | 8.5 MB | 7.8 MB | computed from the rows above |

Expanding an object costs a tail read and then its first block. At one range a
column that is five GETs for a statement that reads four stored columns, and
six for Q69, which reads five (estimated; the most a block can take is 12, and
15 for Q69, plus one for the tail). The largest uncompacted object of
the two kept tenants is 5.8 MB, and a default one is about 1 MB. So a whole
read is cheaper for both.

R8 moved about 1.8 GB/s, above the instance's 7.5 Gbit/s baseline. At the
baseline a byte costs about twice as much, and five GETs break even at 4 to 5
MB (estimated). That is still well above a default object.

It would also have been the epic's one task in which order carries
correctness. That risk now has no gain to set against it.

**What is left.** The small compacted objects read whole (2.76 GB in the
table of decision 6) are near break-even at 7 MB. Reading only their wanted
columns by range needs no block queue. That is issue #5599, with nothing to
build until a deployment is measured where bytes are dear.

**When to look again.** Both of these have to hold: an accepted decision makes
default uncompacted objects larger than about 8 MB, which is some ten blocks in
one row group, and a run with bands written first shows a time-ordered TopK
over them limited by bandwidth.
