# ADR-5480: A logs query reads what it needs, not what object size and partition count dictate

Status: Accepted (2026-12-25); implemented (2026-12-31: decisions 3, 4, 5 and 7, and the first wave amendment).
Decisions 1, 2 and 8 ask for no code here.
Decision 6 is withdrawn (block queue withdrawal amendment, 2026-12-27).
The size order is withdrawn (first wave amendment, 2026-12-28).
Epic #5480. The number is the epic issue number. It changes no persistent
format, no commit protocol and no object size.

Amends: ADR-0102 (the order of a limited fast-path scan), ADR-2677 (decision 2, the limited scan), ADR-3326 (serve-if-fits for a limited scan), ADR-5173 (stage B and open question 1)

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
  band: see the size order amendment below. The order that amendment chose
  is withdrawn: see the first wave amendment below.)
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
interface correction below. Which objects are opened first was changed by the
size order amendment below. That order is withdrawn, and the first wave
amendment below says what is opened first now.)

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
  object size. (That order is withdrawn. The first wave amendment below says
  how such a scan is dealt.)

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

(The order this amendment chose is withdrawn. Run R9 missed the third row of
its bands, and the first wave amendment below replaces the order. The
measurements and the reasoning here stand as the record.)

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
entry already carries the size, so nothing is read to decide it. (Withdrawn:
see the first wave amendment below.)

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
the readout says why before anything else changes. (The third row missed: see
the first wave amendment below.)

**Acceptance test.** Over segments whose sizes run against the snapshot
order, a limited scan opens the smallest first, at a pushed fetch and at a
limit hint, with the budget on and off. A full drain, a confirmed TopK and a
scan whose limit is at least the rows its segments hold keep the order they
have. The rows are checked against the oracle of decision 5. The test must
fail against a scan that keeps the snapshot order, against one that sorts
largest first, and against one that applies the new order to a scan with a
confirmed TopK. (Replaced by the acceptance test of the first wave amendment
below.)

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

## Amendment (2026-12-28): the first wave, one wave of small objects replaces the size order (#5490, #5491)

<!-- amendment-applies: sections="4. Speculative I/O has a budget of its own|5. An unordered LIMIT starts small and widens on low yield|Changes to other ADRs|Amendment (2026-12-27): the size order, a limited scan opens its smallest objects first (#5490, #5491)" pointer="first wave amendment" -->

This is the first wave amendment. Earlier sections say "first wave" for
whatever each partition opens first. Here "the wave" is one set of segments,
defined under "The rule" below.

The size order amendment said in advance that the size order is withdrawn if
the third row of run R9's bands misses. Run R9 measured the size order as
built (PR #5601, commits `37d99115d` to `81f4bba33`, in no release) against
the commit before it, `0605d6229`. Medians of 20 cold tries, counted at the
interface.

| Statement | Partitions | Budget | Interface MB, old to new | Seconds, old to new | New over old | Band | Source |
|---|---|---|---|---|---|---|---|
| Q82 | 32 | off | 422.9 to 17.8 | 0.285 to 0.073 | 0.26 | 80 MB and 1.00: met | issue #5480, comment 8131236791 |
| Q82 | 32 | on | 433.8 to 9.7 | 0.319 to 0.080 | 0.25 | 80 MB and 1.00: met | same comment 8131236791 |
| Q82 | 64 | off | 312.0 to 20.4 | 0.230 to 0.072 | 0.32 | 80 MB and 1.00: met | same comment 8131236791 |
| Q82 | 64 | on | 312.1 to 11.8 | 0.258 to 0.078 | 0.30 | 80 MB and 1.00: met | same comment 8131236791 |
| Q900, Q82's shape matching nothing | 32 | off | 13,941 to 13,904 | 10.10 to 9.08 | 0.90 | 1.02 of old and 1.10: met | same comment 8131236791 |
| Q900 | 32 | on | 13,914 to 13,930 | 10.17 to 8.98 | 0.88 | 1.02 of old and 1.10: met | same comment 8131236791 |
| Q901, every row of `valkey-cart` | 32 | off | 899 to 1,127 | 0.534 to 1.176 | 2.20 | 1.75: missed | same comment 8131236791 |
| Q901 | 32 | on | 798 to 1,124 | 0.516 to 1.195 | 2.31 | 1.75: missed | same comment 8131236791 |

**The rule fired.** By the letter of the pre-registration (issue #5480,
comment 8128403712) Q901's times are void: its drift stamp read 0.853 where
0.92 to 1.08 was allowed. The row is still read as missed, for three reasons.

- The cause shows in counts that no drift changes. The size order opened 128
  objects before the limit filled, where the old order opened 44 and 42. It
  scanned 9,706 and 9,699 blocks, where the old order scanned 366 and 253.
- The ratio is above 1.75 in both halves of the run: 1.93 and 2.26 with the
  budget off, 2.35 and 1.94 with it on.
- The stamp was unsound for this statement. Q901 in the old order took 0.39
  to 0.94 s with the budget off, by which object filled the limit first. It
  compared the later ten of those tries with the earlier ten. Of all
  splits of the same 20 tries into two tens, 48.6 percent fall outside 0.92
  to 1.08.

So the size order is withdrawn, as the size order amendment said it would be.

**What the size order won and where it lost.** Q82's gain came from the first
opens alone. At 32 partitions the size order issued 32 to 39 GETs a try for
Q82 with the budget off, and 8 to 39 with it on. The 32 smallest objects of
this tenant are 42.3 MB together.
Q901's loss came from every round after the first. The smallest object that
holds enough `valkey-cart` rows is the 127th smallest, so the scan opened
four rounds of objects, 128 in all, before one filled the limit. Under the
size order such a statement has no bound short of every smaller object.

Q900 was 10 to 12 percent faster, which nobody predicted. The size order
dealt the bytes more evenly: the largest partition's share fell from 608 to
484 MB. That gain is the deal's, not the wave's, and it goes with the size
order.

**The rule.** It applies to the scans the size order applied to: a scan on
the whole-segment fast path that a limit can end early. That is a pushed
fetch or a limit hint below the summed row counts of the relevant segments,
and no confirmed TopK. It applies with the budget on and with it off. Every
other scan keeps the order it has.

- `n` is the number of partitions the deal uses. On the fast path that is the
  partition count, because a scan with fewer relevant segments than
  partitions does not take the fast path.
- `k` is the smaller of `n` and the process's GET permits
  (`--store-get-concurrency`). It is the configured count, not the permits
  free at that moment.
- `S` is 4 MiB, 4,194,304 bytes. It is a constant, not a flag.

1. Take the `k` smallest relevant segments by `object_size`, ties by snapshot
   index.
2. If each of them is at most `S`, they are the wave. The segment of size
   rank `j`, counted from 0, is the first unit of partition `j`. Partitions
   `k` to `n - 1` get no wave segment.
3. If one of them is larger than `S`, there is no wave.
4. Each partition then takes its snapshot share: the relevant segments whose
   place among the relevant segments, counted in snapshot order, is
   `p mod n`. It takes them in snapshot order, without the segments of the
   wave.

With no wave the deal is the one `main` had before PR #5601. A unit names its
segment by the snapshot index, as before. The catalog entry carries the size,
so nothing is read to decide the wave.

It carries no correctness. A `LIMIT` with no `ORDER BY` may return any valid
rows, and every segment is still visited if the limit does not fill. Which
rows come back can differ from the size order's and from the snapshot
order's.

**What follows from the rule.** These hold by construction. The acceptance
test pins the first three, and a partition that owns nothing.

- Every relevant segment has one owner and is opened once.
- A partition opens at most one object ahead of its snapshot share, and that
  object is at most `S`.
- Behind its wave segment a partition's queue is its snapshot queue without
  the wave's segments, in the same order. So a segment outside the wave has
  ahead of it, in its partition, the wave segment and a subset of what the
  snapshot deal put ahead of it.
- Partitions do not own equal numbers of units. On this tenant a partition
  owns 11 to 14 at 32 partitions, where the snapshot deal gives 12 or 13. A
  partition from `k` up whose whole snapshot share is in the wave owns
  nothing and ends at once.

How many objects a scan opens before its limit fills does not follow from
the queues. It depends on the budget and on which reads end first. "The
second loss" below gives it by case.

**Why each part.**

- *One wave.* Q82's gain was the first opens. Each further wave adds the
  reads of one more object in a partition to a statement the wave does not
  fill.
- *The snapshot share is kept, not dealt again.* A deal that puts the wave at
  the front of one order and deals that order `j mod n` moves 376 of this
  tenant's 395 segments to another partition at 32 partitions. This rule
  moves 31. Under such a deal a statement that the old order answered from a
  partition's first object can find that object behind a large one.
- *A cap on each object.* Without it the wave is the size order's first round
  on a tenant that has no small object, and a partition waits for whatever
  the smallest objects happen to be.
- *Whole or none.* A wave that leaves some partitions on their snapshot share
  lets those partitions' large objects start first. With the budget on, one
  of them can be the unit every other partition waits for.
- *No wider than the GET permits.* A permit is held from the request until
  the body has arrived. With more partitions than permits a wave of `n` takes
  two rounds through the permits, and the second round is the larger objects.
- *Rank `j` on partition `j`.* In run R9's budget counters, of the admitted
  first units over 30 MB, 152 belonged to partitions 0 to 15 and 13 to
  partitions 16 to 31. So the smallest objects sit where the first opens tend
  to go.

**What it costs and what it keeps**, in the replay over the 395 objects at 32
partitions. The 28 cases are those of the size order amendment's table, and
the replay is the one that table came from, with this rule added. "Loss" is
the largest increase in seconds over the snapshot order in any case. The
replay is a model, as that amendment says: it ranks rules and sets no figure
by itself. It put the size order's Q901 at 1.53 with the budget off and at
1.56 to 1.59 with it on, where run R9 measured 2.20 and 2.31.

With the budget off nothing in the replay is random, and a cell is one
value. With the budget on, the partitions ask for their first admission in a
random order, a cell is the median of 15 tries, and the figures move with
the seed. The rows with the budget on give the range over 12 seeds. The size
order amendment's table printed one seed: 24.5, 11.0, 5 cases and 1.57.

| Order | Budget | Q82, MB and seconds | Seconds summed over 28 cases | Cases over 1.10 of the snapshot order | Worst case | Loss, seconds | Q901's shape | Source |
|---|---|---|---|---|---|---|---|---|
| snapshot order | off | 537.0, 0.404 | 23.83 | | | | 1.00 | predicted: replay |
| size order | off | 6.2, 0.072 | 10.49 | 4 | 1.53 | 0.376 | 1.53 | predicted: replay |
| the wave | off | 6.2, 0.072 | 17.18 | 0 | 1.04 | 0.044 | 1.01 | predicted: replay |
| snapshot order | on | 365 to 557, 0.374 to 0.446 | 24.33 to 24.52 | | | | 1.00 | predicted: replay, 12 seeds |
| size order | on | 2.3 to 6.3, 0.070 to 0.074 | 11.01 to 11.10 | 4 to 6 | 1.56 to 1.59 | 0.350 to 0.390 | 1.56 to 1.59 | predicted: replay, 12 seeds |
| the wave | on | 2.3 to 6.3, 0.070 to 0.074 | 17.69 to 17.93 | 0 to 2 | 1.08 to 1.45 | 0.040 to 0.046 | 1.07 to 1.08 | predicted: replay, 12 seeds |

With the budget on, the wave's count over 1.10 and its worst ratio are
draws on short statements, and the loss in seconds is what holds. In 3 of
the 12 seeds the worst case is 1.45: one case, 20 percent of `checkout`,
takes 0.110 s where the snapshot order takes 0.076 s. In the other nine it
is 1.08 to 1.13, which is 0.082 to 0.086 s against 0.076 s. The loss is
0.040 to 0.046 s in every seed.

With the replay fitted to run R9's Q901 (16 cores, a 1,900 MB/s link, the
decode cost doubled), the size order's Q901 is 2.18 and the wave's is 1.03
with the budget off and 1.09 with it on. That fit is one parameter, set on
this statement, and it fits no other: it puts Q900 at 20 s where run R9
measured 10 s. Across three models, the table's, the fitted one and one
with 16 cores and the faster link alone, the wave's worst case with the
budget off is 1.04 to 1.07 and its loss 0.044 to 0.064 s. With the budget
on, the three were run with one seed each: one case over 1.10, at 1.11, and
a loss of 0.042 to 0.050 s. No figure for the wave is measured.

Three sets of replay figures in this amendment come from a replay that can
be run again: the table above with the paragraphs just before and after it,
the two tables of the second loss below, and the 300 tries of Q901's shape.
Every other replay figure comes from an earlier copy of it, which added a
cap on cores and a cap on GETs in flight and was not kept: the three
models, the size order's second loss, the rotated and random orders, 64
partitions, and the rejected rules. Where the budget is on, each of those is
one seed, and the table shows how far a seed moves a ratio.

What the wave keeps:

- *Q82.* Its first 32 opens are the size order's, so the replay gives it the
  size order's figures.
- *A bound, with conditions.* With the budget off, GET permits not fewer than
  the partitions, and no other scan holding them, a partition first waits for
  the reads of one object of at most `S`, and then goes on to its snapshot
  share. That is one GET when the object is read whole. A ranged read takes a
  footer probe and then its ranges, and an object with an `attrs_raw` page can
  be read again. The permits are the whole process's, so another statement or
  another scan can hold some. With fewer permits than partitions the first
  object of its snapshot share can also wait for a permit behind the first
  objects of partitions `k` to `n - 1`, and no bound is stated: see "More
  partitions than permits" below. The replay reads a wave object with a single
  whole-object GET. In its model that GET takes at most 0.15 s for a 4 MiB
  object while 32 objects share the link, and 0.19 s with the decode cost
  doubled. A wider wave leaves each object less of the link: a wave of 64
  objects of 4 MiB takes 0.23 s there. The largest wave object of this tenant
  is 2.79 MB, and a wave of 32 objects of that size takes 0.11 s. This tenant's
  own wave is mostly smaller objects, and its largest loss in the table above
  is 0.044 s. Under the budget a partition that is not among the first admitted
  waits for the lift as well, which comes when the first wave object is read to
  its end.
- *The second loss is bounded by the reads of one object of at most `S` with
  the budget off, GET permits not fewer than the partitions, and no other scan
  holding them. With the budget on, which is the default, or with fewer
  permits free, it has no bound.* The second loss
  is a statement whose every row matches, over many objects of a few rows
  each. In each partition's queue the wave puts one object ahead of the
  object the snapshot order opens first. What that costs depends on the
  budget, in opens, in bytes and in time.
  - With the budget off, every partition opens its wave object and then the
    first object of its snapshot share: 64 opens against 32 in the replay,
    which is `k` more. With GET permits not fewer than the partitions, and
    no other scan holding them, each partition first waits for the reads of
    one object of at most `S`. That is one GET when the object is read whole.
    A ranged read takes a footer probe and then its ranges, and an object
    with an `attrs_raw` page can be read again. The replay has the
    single whole-object GET alone: at most 0.15 s in its model at 32
    partitions, as "A bound, with conditions" has it. The first table below
    has 0.030 s in every row, which is that GET for a wave object of 1,700
    bytes, the cheapest wave the rule allows.
  - With the budget on, the snapshot order answers such a statement from
    its first admitted units: as many of 8 as fit under 64 MiB together, and
    at least one. The first one read to its end fills the limit, and the
    budget is not lifted. Under the wave the first admitted units are wave
    objects. One of them read to its end with the limit unfilled lifts the
    budget. Every waiting partition then starts, and each partition goes on
    to its snapshot share with no admission. The object that fills the
    limit is then read while the first snapshot object of every other
    partition shares the link with it. So the statement loses what the
    budget saved it, in time as well as in opens and in bytes, and it can
    lose more: a partition that is not among the first admitted waits for
    the lift and then for its own wave object. With small first snapshot
    objects and wave objects of a few kB the added time is a few hundredths
    of a second. With large first snapshot objects it is most of the time
    the statement takes with the budget off.

  The replay on six constructed tenants, at 32 partitions and `LIMIT 100`.
  Each has 2,000 objects of one row and 1,700 bytes, last in the snapshot
  order, behind the objects named. A cell is seconds, opens and MB. No row
  is measured.

  | Objects first in the snapshot order | Budget off, snapshot order | Budget off, the wave | Budget on, snapshot order | Budget on, the wave | Budget on, the wave over the snapshot order |
  |---|---|---|---|---|---|
  | 48 of 2 MB | 0.108, 32, 64 | 0.138, 64, 64 | 0.082, 8, 16 | 0.112, 64, 16 | 1.37 |
  | the 395 of this tenant | 0.084, 32, 26 | 0.114, 64, 26 | 0.074, 4 to 5, 4.6 to 5.5 | 0.108 to 0.144, 64, 11 to 62 | 1.46 to 1.95 |
  | 48 of 8 MB | 0.228, 32, 256 | 0.258, 64, 256 | 0.118, 8, 64 | 0.198, 64, 148 | 1.68 |
  | 48 of 16 MB | 0.388, 32, 512 | 0.418, 64, 512 | 0.168, 4, 64 | 0.358, 64, 404 | 2.13 |
  | 395 of 38 MB, the size of this tenant's median object | 0.828, 32, 1,216 | 0.858, 64, 1,216 | 0.306, 1, 38 | 0.798, 64, 1,108 | 2.61 |
  | 32 of 60 MB | 1.268, 32, 1,920 | 1.298, 64, 1,920 | 0.444, 1, 60 | 1.238, 64, 1,812 | 2.79 |

  On these six tenants, with the budget off the wave is 1.02 to 1.36 of the
  snapshot order and 0.030 s more in each. With the budget on it adds 0.030
  to 0.070 s on the first two tenants and 0.08 to 0.79 s on the other four.
  Beside the snapshot order with the budget off, the wave with the budget on
  is 0.004 to 0.060 s slower on the first two tenants and 0.030 s faster on
  the other four. The second row is a range over 12 seeds, and no other row
  moves with the seed.

  Those figures are for wave objects of 1,700 bytes. The rule admits wave
  objects up to `S`, and the cost grows with their size. The same replay
  with 200 objects of one row and 4 MiB as the small ones:

  | Objects first in the snapshot order | Budget off, snapshot order | Budget off, the wave | Budget on, snapshot order | Budget on, the wave | Budget on, the wave over the snapshot order |
  |---|---|---|---|---|---|
  | 48 of 4.3 MB | 0.154, 32, 138 | 0.304, 64, 272 | 0.096, 8, 34 | 0.248, 40, 169 | 2.58 |
  | 48 of 5 MB | 0.168, 32, 160 | 0.318, 64, 294 | 0.100, 8, 40 | 0.252, 40, 174 | 2.52 |
  | 48 of 8 MB | 0.228, 32, 256 | 0.378, 64, 390 | 0.118, 8, 64 | 0.270, 40, 198 | 2.29 |
  | 48 of 16 MB | 0.388, 32, 512 | 0.538, 64, 646 | 0.168, 4, 64 | 0.338, 64, 293 | 2.01 |
  | 395 of 38 MB | 0.828, 32, 1,216 | 0.978, 64, 1,350 | 0.306, 1, 38 | 0.778, 64, 997 | 2.54 |
  | 32 of 60 MB | 1.268, 32, 1,920 | 1.418, 64, 2,054 | 0.444, 1, 60 | 1.218, 64, 1,701 | 2.74 |

  With the budget off the wave is 0.150 s more in every row, which is 1.12
  to 1.97 of the snapshot order. With the budget on it adds 0.152 to 0.774
  s. Beside the snapshot order with the budget off, the wave with the
  budget on is 0.042 to 0.094 s slower in the first three rows and 0.050 s
  faster in the other three. No row moves with the seed. With wave objects
  of 2.79 MB, the size of this tenant's largest, the wave with the budget
  off is 0.110 s more in each of the six. At 64 partitions with a wave of
  64 objects of 4 MiB, behind objects of 4.3 and of 8 MB, it is 0.234 s
  more with the budget off, and 3.0 to 3.5 times the snapshot order with
  the budget on. These rows are the largest costs the replay was given.
  They are not a bound.

  The replay stops every GET the moment the limit fills, so the bytes of a
  real scan are not established. At a `LIMIT` of 10,000 on the first two
  tenants, the size order reaches up to 25 times the snapshot order's time
  and up to 2,034 opens. Those two figures are from the earlier copy of the
  replay.

  The 64 is `n + k`, and it is a count on those tenants, not a bound. The
  rows with 40 opens end before every partition has opened its snapshot
  object. Where the count is 64,
  the first snapshot object read to its end fills the limit, after every
  partition has opened its own. A scan returns with fewer opens when a
  snapshot object fills the limit before every partition has opened one:
  the acceptance test's fixture ends with 24 to 32 at 16 partitions. It
  opens more when a partition's snapshot object is read to its end with the
  limit unfilled. Nothing holds a partition back with the budget off or
  after the lift, so that partition opens its next object, and the one
  after, while a larger object that will fill the limit is still being
  read. No replay and no test covers that case, and its opens are not
  established.

  No release carries the budget: `v0.40.0`, the newest tag, has neither its
  flags nor its changelog fragment. That release opens an object in every
  partition at the start, as `main` does with the budget off. So against it the
  wave costs a partition the reads of one object of at most `S` on a server
  that runs with the budget off and GET permits not fewer than the partitions,
  while no other scan holds them: one GET when the object is read whole. It can
  be more when the object is read in ranges or has an `attrs_raw` page. What
  the wave loses under the default budget is first a saving that no release has
  shipped. Beside that release, the wave under the default budget is from 0.050
  s faster to 0.094 s slower in the two tables above, by the sizes of the wave
  objects and of the first snapshot objects. The figures are for a pushed
  fetch. Under a limit hint a unit read to its end lifts the budget whatever it
  returned, so the snapshot order keeps its 8 opens only when the limit fills
  before its first unit ends, and the wave can cost such a scan the same.
- *The budget's slow tries go when `k` equals `n`.* With the budget on, the
  first unit admitted holds the others until it is drained. In the old order
  that unit can be a large object: 4 of run R9's 20 old-order tries of Q901
  took 1.35 to 2.23 s. With a wave on every partition no first unit is over
  `S`. Over 300 replayed tries of Q901's shape, 10 to 13 percent took over
  1 s in the snapshot order, by the seed, and none with the wave.

What it gives up:

- *Q900's 10 to 12 percent.* The wave leaves each partition its snapshot
  share, so a scan that reads every object takes the old order's time.
- *About half of the size order's modelled gain over the 28 cases*: 17.2 s
  against 23.8 for the snapshot order and 10.5 for the size order.
- *Any gain where one of the `k` smallest objects is over `S`.* The wave is
  whole or absent. This tenant has 42 objects of at most 4 MiB: its 43rd
  smallest is 4.21 MB and its 64th 7.84 MB. So it has a wave while `k` is at
  most 42. On a store that is not a loopback endpoint, a server with 4 or more
  cores derives both `--sql-partition-count` and `--store-get-concurrency` at
  twice its cores, so this tenant has a wave up to 21 cores and none from 22.
  On a loopback endpoint the derived partition count stops at 32, so the wave
  stays. At 64 partitions with 64 permits, which is what 32 cores derive on a
  store that is not a loopback endpoint, Q82 reads what it read before
  PR #5601. On a loopback endpoint 32 cores derive 32 partitions and 64
  permits, and Q82 has a wave of 32. The 64-partition cells of runs R9 and R10
  have 32 permits, so they have a wave of 32 and say nothing about a server
  with 64 of each. Run R10 reports one part with 64 permits.
- *The budget's saving for a statement that its first admitted unit fills,
  where the wave does not fill it.* Under the default budget, against `main`
  before PR #5601, such a statement opens 40 to 64 objects in the replay at
  32 partitions where it opened 1 to 8, and it moves the bytes those opens
  carry. With wave objects of 1,700 bytes it takes 1.37 to 2.79 times as
  long, which is 0.030 to 0.79 s more, by the size of the first snapshot
  objects. With wave objects of 4 MiB it takes 2.01 to 2.74 times as long,
  0.15 to 0.77 s more. At 64 partitions with a wave of 64 objects of 4 MiB
  it takes 3.0 to 3.5 times as long on the two tenants replayed. That can
  be more than the budget saved. Neither the count nor the
  time is a bound: "The
  second loss" above says when the opens are fewer and when they are more.
  No run measures this, run R10 included.
- *A ratio under 1.10 for a statement the snapshot order answers in under
  0.1 s.* With the budget off the wave costs a partition the reads of its
  wave object. In the replay, where that is a single whole-object GET, it is
  0.030 s for wave objects of 1,700 bytes and 0.150 s for wave objects of 4
  MiB at 32 partitions. In the replay of the second loss that is up to 1.36
  of the snapshot order for the first and up to 1.97 for the second, over
  the 1.10 the table above counts. With the budget on the ratio in the
  first table of the second loss is 1.37 to 2.79, and from its second
  tenant on it is over the 1.40 of run R10's band for Q901. With wave
  objects of 4 MiB it is 2.01 to 2.74 at 32 partitions and up to 3.5 at
  64. The bound is the reads of one object of at most `S`, not a ratio, and
  it holds only with the budget off, GET permits not fewer than the
  partitions, and no other scan holding them. Those reads are one GET when the
  object is read whole, and can be more when it is read in ranges or has an
  `attrs_raw` page.
- *The 0 of 28.* That count is partly the luck of this snapshot order. Over
  eight rotations and eight random orders of the objects, in two models and
  with the budget off, 28 to 52 of 360 ratios pass 1.10 and the worst is 1.23
  to 1.56. The loss stays at or under 0.14 s. With the budget on it reaches
  0.28 s in one rotated order.

**More partitions than permits.** Run R9's 64-partition cells ran with 32
permits. There the deal does not decide which objects open first, the
permits do, under every order, the snapshot order included. The bound of the
reads of one wave object does not hold there, and none is stated in its
place. A permit is
held across the GET. After the wave the first snapshot objects of partitions
`k` to `n - 1` hold the permits, and those of the wave's partitions queue
behind them. The replay at 64 partitions and 32 permits, over the 28 cases
with the budget off: a wave of 64 has 8 cases over 1.10 and a worst case of
1.78 to 1.83. The wave of this rule, 32 wide, with first opens in random
order, has 1 case over 1.10 in each of three models, a worst case of 1.19 to
1.20 and a loss of 0.22 to 0.34 s. With partition 0 asking first, in the one
model run that way, it has 2 cases, a worst case of 1.42 and a loss of 0.44
s. With the budget on its worst case is 1.14 to 1.15 in random order and
1.53 with partition 0 first. Those cases, worst cases and losses are from
the earlier copy of the replay and were not run again. Q901's shape is 0.78
to 0.92 of the snapshot order with the wave of 32. Which partition gets a
permit first is not modelled from the code, so these figures rank the two
and bound nothing.

**The budget beside the wave.** The budget is unchanged and stays on. It
admits whichever partitions ask first, up to 8 units and 64 MiB, not the 8
smallest objects. In run R9, where each partition's first unit was the one
the wave gives it, the 8 units admitted summed 4.06 to 14.31 MB where the 8
smallest are 1.83 MB. The other wave segments open at the lift.
What the wave changes under the budget: when `k` equals `n`, every
partition's first unit is a wave segment, so the unit the others wait for is
at most `S`. When `k` is below `n`, a partition from `k` up starts on its
snapshot share and its first object can be the one admitted. The wave also
changes what lifts the budget. A wave segment read to its end with the limit
unfilled lifts it, where a large first unit that filled the limit did not.
"The second loss" above has what that costs.

**Read-ahead is not held back.** A scan with a limit hint reads ahead
behind an open that is read in ranges, for as long as the next object of its
partition is read in ranges too. A partition holds at most its prefetch
share of such opens, counting the one it is draining. The share is the GET
permits divided by the partitions, and at least 2. So it reads one object
ahead while the permits are fewer than three times the partitions, which
covers a server that derives both settings and every cell of run R10, and
more with more permits: up to 63 ahead at 256 permits and 4 partitions. If a wave
segment and the object behind it are both read in ranges, the partition
opens the two together. Under the budget the read-ahead needs an admission
and never goes ahead of a partition that is waiting for one, so it mostly
opens at the lift. The object behind is the first of the partition's snapshot share,
which the snapshot order opened at the start too. So such a scan does not
get the wave's saving. Under
`cost-based` at the reference profile, with `--logs-wanted-bytes-reads` off
(the default), no wave segment is read in ranges: the projection break-even
is 18.9 MB and `S` is 4 MiB. Under a policy whose break-even is the routing
threshold, a wave segment above that threshold with a narrow projection is.
A scan with a pushed fetch does not read ahead. No run and no replay covers
the ranged case.

**Rejected.** A figure with the budget on in this list is from one seed.

- *Keep the size order.* The rule that withdraws it was written before the
  result. Its loss has no bound.
- *Go back to the snapshot order and stop.* Q82 reads 312 to 434 MB again,
  and the budget's slow tries stay.
- *The wave at the front of one order, dealt `j mod n`.* It needs no new
  queue builder. It deals every partition again: worst case 1.57 to 1.68 on
  this order, and up to 5.39 with a loss of 3.1 s over random orders.
- *A wave of `n` with no cap.* The first proposal. At 64 partitions with 32
  permits it has 8 of 28 cases over 1.10. On this tenant without its objects
  under 5 MB the worst case is 1.29 to 1.58, and without those under 25 MB it
  is 2.06 to 3.35, which is the size order's loss.
- *A cap on the wave's total bytes.* Ten objects of 5 to 8 MB fit under 64
  MiB and cost up to 0.36 s. Each partition waits for its own object, so the
  cap has to be on each.
- *Cut the wave at the first object over the cap.* The partitions it leaves
  out keep their snapshot heads. At 64 partitions with 32 permits the worst
  case is 1.40 to 1.55. At 32 partitions with the budget on, 3.7 percent of
  tries of Q901's shape take over 1 s.
- *Two or three waves.* Two put 4 to 7 of the 28 cases over 1.10, with a
  worst case of 1.24 to 1.40.
- *The size order continued under a size bound.* At 4 MB it has 3 or 4 cases
  over 1.10, and it has no bound on the second loss.
- *The smallest wave object on the partition whose first snapshot object is
  smallest, alone or only where it is at most an eighth of that object.* With
  the budget off it has the wave's count over 1.10 and a larger loss, 0.058
  s against 0.044 s. With the budget on it has 2 of the 28 cases over 1.10
  and a worst case of 1.44 to 1.45 in each of the three models, where the
  wave had 1.11 at the same seed. The wave reaches 1.45 in 3 of 12 seeds, so
  the two differ in how often and not in how far, and this rule was not run
  over seeds.
- *The wave, then the rest dealt to the partition with the fewest bytes.* It
  keeps Q900's gain and deals every partition again: 3 to 5 cases over 1.10,
  worst 1.56 to 1.66.
- *`S` at 8 MiB.* It would give this tenant a wave of 64 at 64 permits. In
  the replay that wave puts Q901's shape at 1.18 to 1.25 and 3 to 5 of 17
  sources over 1.10, and on a tenant whose 32 smallest objects reach 7.63 MB
  it puts 8 to 17 of 45 cases over 1.10.
- *Hold read-ahead behind a wave segment.* It would add the wait for the wave
  segment's reads to a hint scan on the ranged route, which no run measures.

**Not established.** The wave on real storage. The cost of a scan with a
limit hint in the replay, which fits Q901 only with the decode cost doubled.
Who gets a permit or an admission first, which decides the 64-partition
figures. The wait for a permit when the permits are fewer than the
partitions. Read-ahead beside a ranged wave segment. 64 partitions with 64
permits, which run R10 reports and does not band. The second loss on real
storage: its opens, and under the budget its time and the bytes of the opens
that follow the lift.
How many objects a scan opens when a partition's snapshot object ends with
the limit unfilled before another fills it.
Any tenant but this one: the tenants without small objects and those
of the second loss are constructed. `S`: this tenant needs at least 2.79 MB,
and the constructed tenants show a loss from about 4.8 MB.

**Bands of run R10**, on medians of cold tries, counted at the interface. Six
cells a statement: the old order (`0605d6229`), the size order (the parent on
`main` of the commit that builds this) and the wave, each with the budget off
and on. A band compares the wave with the old order at the same budget. Q82
has 20 tries a cell, Q901 40 and Q900 10. `store_get_concurrency` is 32 in
every one of those cells, and a stamp voids the run if one resolves another
count. So the wave is the same 32 objects, 818 blocks, at 32 and at 64
partitions.

One more part is reported and has no band: Q82 at 64 partitions with
`--store-get-concurrency 64`, in the old order and with the wave, each with
the budget off and on, 10 tries a cell. This tenant has no wave there, so
both binaries deal in snapshot order. The readout gives its bytes and
seconds beside those of the cells with 32 permits.

| Statement | Partitions | Figure | Band | Expected | Source |
|---|---|---|---|---|---|
| Q82 | 32 and 64 | interface MB, the wave | at most 80 | 10 to 45 | predicted: replay with 5 to 20 ms of bytes after the limit fills; the size order read 9.7 to 20.4 in comment 8131236791 |
| Q82 | 32 and 64 | seconds over old | at most 1.00 | 0.25 to 0.40 | predicted: the size order's figures in comment 8131236791 |
| Q900 | 32 | interface MB over old | at most 1.02 | 0.99 to 1.01 | predicted: every object is read under either order |
| Q900 | 32 | seconds over old | at most 1.05 | 0.97 to 1.03 | predicted: replay 1.000 to 1.005; two samples of run R9's old cell at 10 tries differ by 0.96 to 1.04 |
| Q901 | 32 | scan GETs | at most old + 48 | old + 28 to 34 | predicted: `k` is 32, and the band is `k` plus 16. Run R9's old cells, resampled to 40 tries: a wave that adds up to 40 opens misses old + 48 in at most 0.01 percent of 20,000 draws, one that adds 44 in 1.5 percent with the budget off and 8 to 9 percent with it on, one that adds 64 in every draw |
| Q901 | 32 | blocks scanned | at most old + 1,600 | old + 700 to 950 | predicted: the wave holds 818 blocks and the replay adds 706 to 952; resampled with 818 or 950 added, none of 20,000 draws passes 1,600 and the largest is 1,519 |
| Q901 | 32 | seconds over old | at most 1.40 | 1.01 to 1.25 | predicted: replay 1.01 with the budget off and 1.07 to 1.08 with it on, and 1.02 to 1.09 over three models of an earlier copy; 1.24 if the whole wave is decoded before anything else |
| Q901 | 32 | seconds, the wave with the budget on over old with it off | at most 1.40 | 1.05 to 1.30 | predicted: the old order with the budget on has slow tries that can carry its median |

Q901 at 64 partitions is reported and has no band: its scan GETs, its
blocks and its time. No run has measured Q901 at 64 in any order. With more
partitions than GET permits the old order's own figures depend on which
partitions get a permit first, and the spread of its median there is not
known. The replay puts the wave at old + 28 to 29 GETs there and a wave of
64 at old + 57 to 60. It ranks rules and bounds nothing, so no band rests on
it.

Two readings hold Q901 at 64: scan GETs above old + 48 at the median, or a
ratio of seconds whose whole 95 percent interval is above 1.40. Held means
that the issues stay open until the owner has read the readout, and that the
wave is not withdrawn on it. A count above old + 48 has two possible causes.
The wave was wider than the rule. Or partitions from `k` up, which have no
wave object, opened further objects of their snapshot share while the others
waited for the reads of theirs. The records hold counts and bytes and no list
of the objects opened. So the readout sets the added GETs beside the added scan
bytes and says which cause they point to, or that they do not separate the
two: the 33rd to 64th smallest objects are 3.09 to 7.84 MB each, and this
tenant's median object is 38.2 MB. The width of the wave is pinned by the
acceptance test `the_wave_is_no_wider_than_the_get_permits`, not by this run.

A row with a ratio is read in three ways. Met: the ratio of medians is at or
under the band. Missed: it is above the band and so is its whole 95 percent
interval, taken by resampling the tries of each cell. Undecided: it is above
the band and the interval reaches the band. A count that misses its band
settles its row whatever the time says.

| Outcome | Then |
|---|---|
| a stamp that voids the run misses | the run decides nothing: nothing closes and nothing is withdrawn. The readout says which stamp and why, and the run is repeated once |
| every row under a band met, none void or undecided, and nothing at 64 held | the first wave stays. #5490 and #5491 close if conditions 2 and 3 of the list below hold as well |
| Q901 at 32 misses a count or its time | the first wave is withdrawn and a limited scan goes back to the snapshot order |
| Q82 misses its bytes | both issues stay open, and the readout says which opens carry the bytes before anything else changes |
| Q82's or Q900's time misses, or Q900's bytes | both stay open. The readout names the layer the split points to |
| a stamp voids a statement, its bytes and counts with its times | every row of that statement is void. Nothing closes and nothing is withdrawn on it, and the statement is run again alone, once |
| a row is undecided, or a stamp voids its times | nothing closes and nothing is withdrawn on that row. Its statement is run again alone, once |
| Q901's GETs or its time at 64 are held | nothing closes until the owner has read the readout. The wave is not withdrawn on it. The readout says whether the wave was wider than the rule or partitions from `k` up opened further objects, or that the records do not separate the two |
| a second void: the repeated run is void, a statement run again alone is void, or the reported part is void when run again, by the same stamp or by another | there is no third run under this pre-registration. Nothing closes and nothing is withdrawn. The readout names the stamp and the commit or the cause, and the owner decides |

No release tag is cut between the merge of the first wave and the readout of
run R10. If one must be cut, the commit that builds the wave and the three
commits of the size order are reverted first, so that a miss on Q901
withdraws nothing that a release carries.

A statement run again alone has the same three binaries, and that
statement's cells and bands. Q82 and Q900 have run R10's tries. Q901 has 60
tries a cell, at 32 and at 64 partitions as in run R10. The reported part is
not in it.

The rerun carries the stamps that read its own records, and no stamp that
reads another statement's. Those are: the listing and the three binaries;
the rounds for its cells and tries; `ok` and the rows; the interface
readings and the idle half second; the partitions and the 32 GET permits;
the budget; the route; the binary of every arm; and that statement's own
byte, control and drift stamps. The two stamps on Q901's GETs, that the
orders are the ones named and that the wave cells opened a wave, apply only
when Q901 is the statement. When it is Q82 or Q900, the record of each
arm's binary is the one check that the wave arm ran the wave. The rerun's
statement, tries and stamps are posted on issue #5480 before its box
starts.

Its result stands for the rows that were void or undecided. A row that run
R10 met or missed keeps that verdict. Q901's rows at 64 are read from the
rerun only if run R10's were void, and a hold there is a hold as in run
R10. The rerun is read in two ways, not three: a ratio of medians at or
under the band is met, and one above it is missed. A rerun that a stamp
voids is not a result, and it is not repeated: the last row of the table
applies.

A second void is read as a cause and not as chance. The size order and the
wave are builds of `main`, and the old order is pinned at `0605d6229`. A
commit that lands on `main` between `81f4bba33` and the wave can move a
control of the size order, and it then fails in every run of the same three
binaries. On run R9's records each control and each drift stamp fails with
nothing wrong in about 1 percent of resamples or fewer.

The time band of Q901 at 32 is 1.40, and the rule does not withdraw at 1.40
sharply. The rates are from a model on run R9's old-order tries of Q901.
The old cell is a resample of them to 40 tries, and the wave cell is another
resample with a fixed delay added. With the budget on, the tries are the old
order's with the budget on, and the row takes the worse verdict of its two
denominators. At a true ratio of 1.56 the first run reads the row as missed
in 48 to 56 percent of runs with the budget off and in 33 to 34 percent with
it on, and as undecided in most of the rest. At 1.75 it reads missed in 94
to 99 percent. Counting the rerun, the row ends as missed in 95 to 98
percent of runs at 1.56, in 52 to 60 percent at 1.45, in 31 to 33 percent at
1.40, and in at most 1 percent at 1.25, the top of what is expected. A row
whose times a stamp voided goes to the rerun with no first verdict. At 1.25
such a row reads as missed in none of the runs with the budget off and in 8
to 9 percent with it on.

The band on Q901's GETs at 32 is old + 48. A miss on it withdraws the wave
on one median, with no interval and no rerun. Nothing in the rule holds the
wave's opens to old + `k`. The old order opens 44 and 42 objects for 32
partitions, and how many a scan opens behind a wave is not established. So
the band is `k` plus 16: it passes a wave that adds up to 8 opens more than
`k`, and it reads a second wave of `k` as missed. The rates are from run
R9's old-order tries of Q901, each cell resampled to 40 tries, 20,000
draws, two seeds. The wave cell is the old order's tries with the budget
off plus a fixed count, at both budgets, because the first wave object read
to its end lifts the budget. With the budget on that cell is counted
against the old order with the budget on, whose median in run R9 was 2
lower. That is why the expected count reaches old + 34 and the rates with
the budget on are the higher ones.

| Opens the wave adds | Missed, budget off | Missed, budget on |
|---|---|---|
| 32, which is `k` | none | none |
| 36 | none | none |
| 40 | at most 0.01 percent | none |
| 44 | 1.5 percent | 8 to 9 percent |
| 48 | 40 percent | 79 percent |
| 64, a second wave | all | all |
| 84, the size order in run R9 | all | all |

A wave that adds 44 opens or more, with its time inside 1.40, can therefore
be withdrawn on its count alone.

Issues #5490 and #5491 close when all three of these hold, and not before:

1. Every row under a band in run R10 is met, none is void or undecided, and
   neither Q901's GETs nor its time at 64 partitions is held. A run that was
   void counts by its repeat, and a row that was void or undecided by its
   rerun. A hold ends when the owner has read the readout and says so.
2. The reported part with 64 GET permits is not void, in run R10 or when it
   is run again.
3. The issue for the case with no wave is open and holds the figures of the
   reported part.

**Result of run R10 (2026-12-31).** Every row under a band is met, none is
void or undecided, nothing at 64 partitions is held and no stamp missed. The
first wave stays, #5490 and #5491 are closed, and the hold on a release tag is
lifted. Q82 reads 5 to 17 MB in 0.24 to 0.33 of the old order's time. Q901 at
32 partitions takes 1.04 times the old order's time with the budget off and
1.25 with it on, where the size order took 1.96 and 2.24. The wave does cost
time there: the 95 percent interval of the 1.25 is 1.07 to 1.47. With 64 GET
permits this tenant has no wave and Q82 reads what it read before (#5756). The
readout is comment 8238022392 on issue #5480.

Run R9's figures cannot stand in for condition 1, because they measure an
order that is withdrawn. Condition 3 is there because the two issues close
on cells that have a wave. On this tenant a server whose partition count and
GET permits are both over 42 has none, and Q82 reads there what it read
before PR #5601. The issue of condition 3 is opened with the pull request
that builds this, by whoever opens that pull request, under the title "A
limited logs scan has no first wave when one of its k smallest objects is
over 4 MiB". It states that case and this tenant's figures: 42 objects of at
most 4 MiB, so no wave from 22 cores up with derived settings on a store that
is not a loopback endpoint. On a loopback endpoint the derived partition count
stops at 32, so the wave stays. Run R10's
pre-registration names it by number. After the run the four lines of the
reported part are posted on it as a comment, and the readout links that
comment. What the reported part reads does not hold the two issues open. If
its stamp misses, the part is void: it withdraws nothing and it is run again
alone, once.

The run does not cover the second loss: this tenant's second smallest object
holds 872 rows, so a `LIMIT 100` whose every row matches fills inside the
wave. The acceptance test covers its opens on constructed fixtures, with the
budget off and on. Nothing measures its time or its bytes, and under the
default budget, or with fewer GET permits than partitions, its time has no
stated bound: "The second loss" above has the replay's figures.
A tenant with no wave is covered by the tests, and for this tenant by the
reported part.

**Acceptance test.** Through the SQL entry point. Each item names the budget
it runs with.

- Over segments whose sizes do not follow the snapshot order, a limited
  scan's first opens are the `k` smallest, and the object a partition opens
  next is the first of its snapshot share that is not in the wave. At a
  pushed fetch and at a limit hint. With the budget off the first opens are
  the whole wave. With it on they are 8 members of the wave, and the rest
  have opened once the first is read to its end. At 32 partitions the
  fixture has five snapshot shares with two wave members each: a partition
  whose whole share is in the wave opens nothing after its wave object, and
  one whose share starts with a wave member opens the next object of the
  share (`a_limited_scan_opens_one_wave_of_its_smallest_objects`).
- With fewer GET permits than partitions the wave is as wide as the permits.
  With the budget off (`the_wave_is_no_wider_than_the_get_permits`).
- A statement whose every row matches, over many objects of one row each
  that follow larger ones in the snapshot order, at a pushed fetch, with
  reads held and the oldest released first. With the budget off at 4
  partitions it has opened 8
  objects when it returns: the 4 of the wave and the 4 large ones, which are
  the 4 the snapshot order opens first, and the first of them released fills
  the limit (`a_scan_whose_every_row_matches_opens_at_most_one_wave_more`).
- The same shape with the budget on, at 16 partitions and 8 requests, at a
  pushed fetch. 8 wave objects are in flight first. The first one released
  leaves the fetch unfilled and lifts the budget, the other 8 wave objects
  open, and the statement returns after more than 16 and at most 32 objects
  were opened. The 32 is `n + k`, and it holds on this fixture because each
  partition's first snapshot object fills the fetch: it is not a bound on
  other data. Over wave objects that each fill the fetch it returns after 8,
  with the budget not lifted
  (`a_wave_object_that_leaves_the_fetch_unfilled_lifts_the_budget`). No test
  runs the snapshot order under the budget on that fixture. Its first units
  there would be the large objects, each of which fills the fetch.
- A full drain, a confirmed TopK and a scan whose limit is at least the rows
  its segments hold keep the order they have, with the budget on and off
  (`a_scan_no_limit_can_end_early_keeps_its_order`).
- The rows are checked against the oracle of decision 5, with the budget on
  and off (`a_first_wave_scan_returns_rows_of_the_full_scan`).

In the crate, where a test can set the cap and the sizes: one of the `k`
smallest over the cap leaves the snapshot deal, a larger object outside the
`k` smallest does not, also when it is among the `n` smallest and the
permits are fewer than the partitions, the wave is cut after the window
filter, ties go by snapshot index, and a scan built with no setter call
carries the cap of 4,194,304 bytes
(`the_first_wave_is_the_k_smallest_each_under_the_cap_or_none`,
`a_partition_opens_its_wave_segment_then_its_snapshot_share`,
`a_scan_with_no_wave_is_dealt_in_snapshot_order`,
`the_default_cap_is_four_mebibytes`).

The tests must fail against each of these: the snapshot order kept; the size
order as built; the wave at the front of one order dealt `j mod n`; two
waves; a wave of `n` when the permits are fewer; a wave of the budget's 8
requests; a wave with no cap; a wave cut at the first object over the cap; a
cap on the wave's summed bytes; a wave cut before the window filter; a wave
segment left in its snapshot share as well; the wave applied to a scan with
a confirmed TopK; and the cap tested on the `n` smallest when the permits
are fewer.

**It changes ADR-0102.** That ADR's size order amendment says such a scan
visits its segments in ascending `object_size` and deals that order
`j mod n`. Its first wave amendment, written with this one, replaces that.
