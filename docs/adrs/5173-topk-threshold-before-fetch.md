# ADR-5173: A TopK on `ts` applies its threshold before the fetch

Status: Proposed (2026-12-15). Issue #5173, epic #5164. The number is the
issue number. This ADR changes no persistent format and no query answer. It
changes which bytes an `ORDER BY ts [DESC] LIMIT k` over `logs` fetches, and
in what order. Code references are to the tree at `ec16c82`; the issue's
trace was written at `67dfcf6f2`, which is not an object in the checkout
this ADR was written from, so every line below was re-read at `ec16c82`.

## Context

### What the scan does today

A logs scan under a confirmed TopK on `ts` reads the sort's dynamic filter
as a bound on `ts` (`TopKThreshold`, `TsBound`,
crates/ravel-sql/src/logs_scan/threshold.rs:6-89). It applies the bound at
two places, and only the first saves a fetch.

1. **Before a unit is opened**, against the segment's catalog span. The
   test is `bound.excludes(seg.min_event_ts_ns, seg.max_event_ts_ns)`
   (crates/ravel-sql/src/logs_scan/scan.rs:2225-2231). It runs for every
   unit a partition takes, on the fast path and on the planned route alike,
   and it reads the segment's span whatever the unit holds.
2. **Inside an opened unit**, before each block decode:
   `skip_excluded_blocks` walks the opened scan's block bounds
   (threshold.rs:335-344, called from scan.rs:2432-2436 and
   scan.rs:1588-1598). The scan it walks is already open, so the block's
   bytes are already fetched.

Three routes reach those two tests.

- **Fast path.** A statement with no block-level predicate, or with only
  `Contains` and `BodyMatch` content arms, whose window contains every
  relevant segment takes `whole_segment_fast_path`
  (crates/ravel-sql/src/logs_scan/mod.rs:3255-3282, `route_predicate_free`
  at mod.rs:1694-1708). It has no plan pass. Segments are dealt whole to
  partitions in `topk_visit_order` (threshold.rs:352-365, used at
  mod.rs:3872), and each is opened whole or by column chunk
  (`open_segment_fast`, scan.rs:340-346). A TopK on `ts` with no content
  predicate takes the same path.
- **Planned route with a read cache.** Under a confirmed TopK the plan
  sorts every surviving row group of every segment by its blocks' greatest
  maximum `ts` (descending) or least minimum (ascending) and publishes
  them into one shared queue (`global_order`,
  crates/ravel-sql/src/logs_scan/plan.rs:1541-1586; `PlanCounts::assemble`
  at plan.rs:1128-1142 builds it only when `stripe_blocks` holds, which is
  `fetcher.has_cache()`, mod.rs:2654). Under a descending TopK every row
  group is its own unit (`global_runs`, plan.rs:1604-1641). The keys
  `group_min_ts` and `group_max_ts` (plan.rs:147-150, 186-193) order the
  units and nothing else: `OwnedSeg` (plan.rs:1645-1688) carries no bound,
  so the skip in point 1 still tests the segment's span.
- **Segments at or under the plan bound.** A segment at or under
  `plan_whole_object_bound()` is not planned when the scan holds at least
  as many of them as partitions (`skips_sub_bound_plans`, plan.rs:596-616;
  `may_skip_plan`, plan.rs:741-743). It is one unit keyed by the segment's
  own bound (plan.rs:1550-1562) and is read whole (`open_segment_whole`,
  scan.rs:279-299).

The ranged read behind a planned unit already takes a block list. The
subset open passes `OwnedBlocks` (crates/ravel-query/src/log_fetcher.rs:
5418-5422), and `fetch_object_v4` keeps only the owned candidates
(log_fetcher.rs:9289, 9343). What it is given today is a whole row group,
and the candidate filter at line 9289 reads the window and the numeric
arms only: the TopK bound never reaches it.

Three rules in the fetch layer then decide how many bytes a block list
costs, and each can undo a narrow list.

- **The size crossover.** An object at or under
  `effective_projection_break_even()` is read whole before any directory is
  consulted (log_fetcher.rs:8583-8611). Under `cost-based` that is three
  request costs, 18,900,000 bytes (crates/ravel-query/src/config.rs:
  695-703, `COST_BASED_RANGED_REQUESTS` at config.rs:536).
- **The coalescing gap.** Two wanted extents closer than
  `effective_coalesce_gap()` become one GET (log_fetcher.rs:6858-6861,
  applied at log_fetcher.rs:9732 and 9769). The gap is the request cost:
  6,300,000 bytes under `cost-based` on the reference profile (config.rs:
  1108).
- **The coverage crossover.** A read whose coalesced runs cover 0.75 of
  BLOCKS reads the object whole; a partition's share that covers 0.75 of
  its own span reads the span as one range (`DEFAULT_LOG_COVERAGE_THRESHOLD`,
  log_fetcher.rs:5034; applied at log_fetcher.rs:9452-9464). The ratio is
  taken over the runs the gap already bridged (`bridged_run_bytes`,
  log_fetcher.rs:9763-9777).

Pages are column-major inside a row group, with chunks in ascending
`column_id` order (crates/ravel-logseg/src/page_dir.rs:132-141). The
projected columns of the measured statements are `ts` (column 0),
`severity_text` (4) and `body` (5) (crates/ravel-logseg/src/record.rs:
18-27); `service.name` comes from the stream directory. A block's pages in
those three chunks are separated by the rest of the `ts` chunk, by all of
columns 1 to 3, and by the `body` pages of every earlier block of the
group. All of it lies inside one row group, so every hole is smaller than
a 6,300,000-byte gap and one block's pages become one range from its `ts`
page to its `body` page.

### The measurement

Issue #5173, comment 7718192079. Run `s0t-20261214T233733Z`, binary at
`67b4ea691`, one m8gd.4xlarge reading S3 in us-east-1, adapter flags
`--cache-max-bytes 1073741824 --cache-admit tail --decoded-cache-max-bytes
0` plus `--mode query`, default fetch policy (`cost-based`, request cost
6,300,000 bytes). The tenant holds 395 L1 objects, 13,614,109,271 bytes,
122,269 blocks of up to 8,192 rows and 4,019 row groups; its timestamps
span 1,764 s and its objects are sorted by stream. All eight statements
are `ORDER BY ts DESC LIMIT 100` with a window that contains every
segment (benchmarks/searchbench/ravel/queries.sql:160-175). Second cold
try of each:

| statement | wall | wire GB | HTTP GETs | blocks in opened segments | blocks decoded | skipped by threshold after fetch | blocks at or above the final threshold | row groups holding them |
|---|---|---|---|---|---|---|---|---|
| Q68 | 1.02 s | 1.11 | 218 | 21,594 | 486 | 2,851 | 580 | 516 |
| Q69 | 3.76 s | 5.16 | 2,126 | 117,241 | 304 | 35,804 | 231 | 229 |
| Q70 | 2.35 s | 3.52 | 1,568 | 115,092 | 135 | 24,308 | 210 | 209 |
| Q71 | 1.61 s | 2.13 | 1,110 | 116,924 | 97 | 22,657 | 316 | 314 |
| Q72 | 0.71 s | 0.91 | 222 | 18,266 | 96 | 3,774 | 332 | 330 |
| Q73 | 0.80 s | 0.56 | 267 | 57,484 | 88 | 7,713 | 82 | 82 |
| Q74 | 5.08 s | 7.26 | 772 | 57,594 | 441 | 57,153 | 234 | 232 |
| Q75 | 2.56 s | 3.36 | 1,703 | 115,427 | 131 | 20,377 | 239 | 237 |

Every figure in this section is from that comment unless it is marked
derived. The last two columns come from the block directories alone,
before any predicate, and count every stream.

- Q74 is the body-regex statement on the fast path: 1 resolve GET, 227
  scan GETs, 7.26 GB, no plan GETs. Its 772 HTTP GETs are those 227 reads
  as the S3 adapter issues them: a `GetRange::Full` above 8 MiB is
  `ceil(size / 8 MiB)` requests, a caller-sized range is one
  (crates/ravel-object-store/src/s3.rs:2505-2530, 795-819; issue #5171).
- Q69, Q70, Q71 and Q75 are `has_word` statements on the planned route:
  288 plan GETs and 0.37 GB, then 1.8 to 4.8 GB in the scan phase to
  decode 97 to 304 blocks.
- Q68, Q72 and Q73 name one `service.name`.
- The scan decodes about 1.7 times the blocks the final threshold needs
  (Q74: 370 to 441 decoded against 234), because the threshold tightens as
  the scan goes.
- Candidate blocks sit about one per row group (231 blocks in 229 groups
  for Q69). A candidate block is one stream's tail.
- The projected columns' stored page bytes are 7.82 GB over the tenant.
  Derived: 7.82 GB / 122,269 blocks = 63,957 bytes per block, 7.82 GB /
  4,019 groups = 1.946 MB per row group, and 13,614,109,271 / 4,019 =
  3.387 MB for a whole row group.
- Derived: fetching the row groups that hold a decoded block is 1,778
  blocks x 1.946 MB = 3.46 GB over the eight statements, against 24.01 GB
  today (the wire column summed); the decoded blocks alone are 1,778 x
  63,957 bytes = 0.114 GB.
- With `--cache-admit tail` the tail sections of the 288 objects above the
  plan bound are in the read cache after warm-up. The other 107 are at or
  under the bound and are not planned.
- A `LIMIT` with no `ORDER BY` stops early and is not affected: 7 GETs and
  0.05 GB for that shape on the same tenant.

Derived, and used in decision 1: an ordinary least-squares fit of the wall
column on the wire and GET columns over the eight rows gives wall = 0.25 s
+ 0.666 s per GB - 0.000012 s per GET, with residuals of at most 0.23 s.
The request term is zero within the fit's noise. On this box, at these
request counts (218 to 2,126 per statement), the wall time of these
statements is their wire bytes.

### Where the tree differs from the issue's trace

Nothing in the trace is contradicted at `ec16c82`. Four things it does not
say shape the design.

1. **"ADR-2677 decision 6" is a name the code uses, not a decision the ADR
   states.** ADR-2677's decision 6 is a table of three offline
   measurements (docs/adrs/2677-clickbench-floor-fetch-and-pruning.md:
   266-277). The ordered block skip is task T7 of its Plan, issue #2694
   (lines 481, 500-504). The rule itself (which filter shapes bound `ts`,
   the strict comparison, the visit order, the descending case of issue
   #5067) is written down only in code comments (threshold.rs:6-34,
   mod.rs:25-39), in ADR-0102's #3080 text
   (docs/adrs/0102-intra-segment-scan-partitioning-and-spill-policy.md:
   784-795) and in docs/query-engine.md:820-846.
2. **The planned route already publishes one row group per unit under a
   descending TopK** (plan.rs:1594-1600, issue #5067). The unit is narrow
   already; what is missing is a bound on the unit and a fetch that stays
   as narrow as the bound makes it.
3. **There is one heap.** Ravel plans with `repartition_sorts` off
   (crates/ravel-sql/src/session.rs:682), so the TopK is one sort over a
   coalesce of the scan's partitions, and a scan with an active TopK
   threshold gets no per-partition TopK
   (crates/ravel-sql/src/logs_scan/partition_topk.rs:11-13, 96-101). Every
   partition reads the same filter.
4. **The fast path already turns its prefetch off under a confirmed TopK**
   (mod.rs:3958-3968), for the reason this ADR generalises: a prefetch
   opens a segment before the threshold that could skip it is read.

## Decision

The decisions are numbered as the issue asks them. Decision 5 lists the
earlier decisions this one changes and points at their texts below;
decisions 7, 8 and 9 are the last three sections of this ADR.

Throughout, **the threshold route** means a logs scan for which all three
hold:

- its TopK on `ts` is confirmed (`active_topk`,
  crates/ravel-sql/src/logs_scan/mod.rs:2505-2507; confirmation at
  threshold.rs:246-256 and 283-324);
- a read cache is wired (`stripe_blocks`, mod.rs:2654), the gate the
  global row-group order already uses (plan.rs:1137);
- the fetch policy is not `request-minimal`, which saturates ranged
  routing by design (crates/ravel-query/src/config.rs:688-694).

`P` is the scan's partition count. The server derives its fetch
concurrency as two per core, 32 on a 16-core host
(services/ravel-server/src/config.rs:5862-5870, 6712-6713), and the
adapter sets no partition flag (benchmarks/searchbench/ravel/start:39);
`P` = 32 on the measured box is predicted from that, and T5 reads it off
the run before it applies a band.

```mermaid
flowchart TD
  R["resolve: catalog snapshot"] --> PL["plan pass: tail sections of every<br/>relevant object above 512 KiB"]
  PL --> Q["threshold queue: one entry per surviving block,<br/>DESC by block max ts, ASC by block min ts"]
  Q --> T{"a partition takes:<br/>read the current bound"}
  T -->|"no bound, narrow start not spent"| B["fetch the head block, block-exact"]
  T -->|"no bound, narrow start spent"| G["fetch what is left of the head block's<br/>row group, policy coalescing"]
  T -->|"bound does not exclude the head"| B
  T -->|"bound excludes the head"| S["stop: every remaining block is excluded,<br/>counted as skipped before fetch"]
  B --> D["before each decode: read the bound again,<br/>skip or decode"]
  G --> D
  D --> H["rows reach the one TopK heap,<br/>which publishes a tighter bound"]
  H --> T
```

### 1. The unit of fetch is one block, with a rule that widens it to the row group

On the threshold route a unit is one block: the projected pages of that
block and the dictionary pages of the chunks they sit in
(`projected_page_ranges`, crates/ravel-logseg/src/page_dir.rs:717-753).
It is fetched by a **block-exact read**, which differs from today's ranged
read in three ways and in nothing else:

- extents are coalesced only when the hole between them is at most
  `DEFAULT_LOG_COALESCE_GAP`, 64 KiB
  (crates/ravel-query/src/log_fetcher.rs:5001), not the policy's gap;
- the size crossover (log_fetcher.rs:8583-8611) is not applied;
- the coverage crossover (log_fetcher.rs:9452-9464) is computed over the
  runs that narrow gap produces, so it joins a read only when wanted pages
  cover 0.75 of the span.

The unit widens to **what is left of the head block's row group**, read
with today's policy coalescing, in two cases. Both are counted, and a scan
that widens stays widened.

- **(a) No bound after the narrow start.** The scan has taken `4 x P`
  single blocks and the filter still bounds nothing. Predicted for `P` =
  32: 128 blocks, 128 x 63,957 = 8.2 MB and 128 x 3 = 384 ranges, before a
  statement whose predicate matches few rows goes back to today's reads.
- **(b) More single-block takes than the plan has surviving row groups.**
  After that many, every further take is a row group. A scan therefore
  issues at most one block-exact read per surviving row group on top of
  today's opens. Predicted worst case on the measured tenant: 4,019 x
  63,957 = 257 MB over a 7.82 GB projected scan, 3.3% more bytes.

A widened unit is the head block plus every untaken block of its row group
the current bound does not exclude. The queue stays ordered by block, so
decision 2's stop is unchanged.

**The unit's shape.** The measured statements project `ts`,
`service.name`, `severity_text` and `body`. The late-materialization
rewrite needs more than eight surplus columns
(crates/ravel-sql/src/config.rs:38-48, applied at
crates/ravel-sql/src/late_materialization.rs:383-385), so it does not fire
and the scan reads all of them in one phase. `service.name` is not a
stored column of BLOCKS; Q69 also reads `severity_num` (column 3) for its
numeric arm (benchmarks/searchbench/ravel/queries.sql:163). A block has at
most two pages per column (page_dir.rs:37-40) and a chunk at most one
dictionary page (page_dir.rs:115-117), so a block is at most 3 extents
per stored column read: 9 for three columns, 12 for Q69's four.
Predicted typical shape, not checked against the tenant's
directories (open question 5): 3 ranges, namely the `ts` page, the
`severity_text` dictionary page with the block's id page, and the `body`
page.

**Request counts and wire bytes, scan phase only, all predicted.** The
block counts are the measured columns of the Context table; bytes per
block and per row group are the derived tenant averages (63,957 bytes;
1.946 MB projected; 3.387 MB whole). "Needed" is the blocks at or above
the final threshold, "decoded" the blocks the scan decodes today.

| unit and coalescing | Q69 GETs | Q69 wire | Q74 GETs | Q74 wire |
|---|---|---|---|---|
| today, measured (whole statement) | 2,126 | 5.16 GB | 772 | 7.26 GB |
| block, block-exact, needed blocks | 231 x 3 = 693 | 231 x 63,957 = 14.8 MB | 234 x 3 = 702 | 15.0 MB |
| block, block-exact, decoded blocks | 304 x 3 = 912 | 19.4 MB | 441 x 3 = 1,323 | 28.2 MB |
| block, policy gap, fenced at its row group | 229 to 231 | 14.8 MB to 231 x 3.387 = 782 MB | 232 to 234 | 15.0 MB to 793 MB |
| row group, projected chunks | 229 x 2 = 458 | 229 x 1.946 = 446 MB | 232 x 2 = 464 | 451 MB |
| row group, policy gap | 229 | at most 229 x 3.387 = 776 MB | 232 | at most 786 MB |
| block, policy gap, no fence | today's reads | today's bytes | today's reads | today's bytes |

The fourth row is one range per block, from its `ts` page to its `body`
page, across everything between them; its bytes depend on where in its
group each block sits, which the inputs do not say. The last row is why
a block list alone changes nothing: candidates sit one per row group,
about 3.39 MB apart, under the 6.3 MB gap, so the runs fuse across groups
and the 0.75 crossover then reads the object.

**Why the block, on these figures.** The Context fit prices a GET at zero
and a gigabyte at 0.67 s on this box, so the design removes bytes first.
The reference profile's 70 ms per request
(docs/adrs/2414-fetch-rule-inputs-not-new-fetch-rules.md:110-156) cannot
be this box's price: Q69's 2,126 GETs at 70 ms are 148.8 permit-seconds,
and 32 permits over its 3.76 s wall supply at most 120.3. Bytes are also
memory: every ranged run is reserved against the query's budget before it
is issued (log_fetcher.rs:9825-9826). What the figures do not settle is
the new regime. A block-exact read trades each row group's megabytes for
two more requests, the scan becomes bound by requests instead of bytes,
and the fit has no data there. Open question 1 measures it, and names the
constant (the narrow gap) that would move if a small range costs more
than predicted.

### 2. How the bound reaches the fetch

**Route.** On the threshold route `whole_segment_fast_path` refuses with a
new `FastPathRejection::TopKThreshold`, tested after the four existing
reasons (mod.rs:3259-3280) so the counter names exactly the statements
this ADR moves. Every relevant segment above `block_range_threshold()`
(512 KiB, log_fetcher.rs:1940-1942) is planned; the sub-bound exemption of
`skips_sub_bound_plans` (plan.rs:596-616) does not apply on this route.
The same narrowing of a bound from the plan bound to the block-range
threshold already exists for the KEY_IDX probe (log_fetcher.rs:1994-2011).
A statement the fast path would have taken has no block predicate, so its
plan read is the directory-only one (`plan_segment_fast`,
log_fetcher.rs:3378-3451); a `BodyMatch` arm is stripped from the plan's
query (`plan_pass_query`, plan.rs:105-122) and stays a per-row test in the
reader.

**Where the per-block bounds come from.** From SKIP_IDX level 0, which
stores `record_count`, `min_ts` and `max_ts` per block
(crates/ravel-logseg/src/skip_index.rs:36-46) in a tail section, outside
BLOCKS (docs/log-segment-format.md:127-160). The plan already reads it to
build its row-group keys (plan.rs:184-193). It copies each surviving
block's bounds into the plan at that point, as it does the group keys,
because the directories may be released before the scan runs.

**Order.** One shared threshold queue replaces the row-group queue on this
route. It holds one entry per surviving block: segment, block index, row
count, `min_ts`, `max_ts`. Descending, entries are sorted by `max_ts`
descending; ascending, by `min_ts` ascending; ties by segment then block.
A block with inverted bounds sorts first in both directions, because
`TsBound::excludes` never excludes it (threshold.rs:82-88). A take reads
the current bound (`topk_bound`, threshold.rs:229-231) and then:

- if the bound excludes the head entry, it excludes every entry behind
  it, since they are sorted by the value the test reads. The queue closes.
  Every remaining entry is counted once as skipped before fetch and its
  rows as consumed, as the segment skip does today (scan.rs:2225-2231);
- otherwise the take owns the head block, or the widened unit of
  decision 1.

**Depth.** One unit in flight per partition, so at most `P` fetches are
outstanding, and no prefetch beyond the unit being decoded: the prefetch
share stays 1 on this route as it is on the fast path under a TopK
(mod.rs:3958-3968). Each block-exact read is about three GETs, so 32
partitions ask for about 96 against 32 store permits; the store's permit
queue is the limit, not the scan (open question 2).

**Tightening across partitions.** There is one heap and one filter
(Context, point 3). Every partition reads the bound when it takes and
again before each decode (scan.rs:2432-2436 and 1588-1598, unchanged), so
a row any partition delivers tightens every partition's next take. No
per-partition bound exists and none is added.

**What is read before a threshold exists.** The catalog resolve; the plan
pass (one suffix probe per object, the directory sections the probe did
not cover, and BLOOM, POSTINGS or KEY_IDX when the predicate reads them);
then the newest `4 x P` blocks one at a time; then row groups, newest
first, until the filter bounds `ts`. The bound forms only once `k` rows
have passed every operator between the scan and the sort; a `FilterExec`
above the scan holds rows back until it has a batch
(crates/ravel-sql/tests/logs_topk_threshold_skip.rs:33-40), which open
question 7 measures.

**What this does not bound.** Fetches issued before a bound tightens are
not recalled. If every decoded row reached the heap at once, `P`
partitions would take at most `P` blocks more than one partition would:
the take of the queue's `i`-th block sees a bound formed from at least
the first `i - P` blocks, and one partition stops at the first block that
the bound formed from all earlier ones excludes. Rows do not reach the
heap at once (a `FilterExec` batches them, and partitions hand batches to
the sort through a channel), so the band table allows `2 x P`, and open
question 3 measures the real figure. A fetched block the bound has since
excluded is skipped before decode, as today.

### 3. Exactness

The answer is the rows the same statement returns with the route off, for
every `k`, direction and partition count.

**Invariant.** A block is left unread only when `TsBound::excludes(min_ts,
max_ts)` holds for a bound read from the confirmed TopK filter, where
`min_ts` and `max_ts` are that block's stored bounds. Each clause is
upheld by code that exists today and that this ADR does not change:

- **Stored bounds cover every row of the block**, a late-arriving row
  included: pruning soundness, docs/log-segment-format.md:1875-1881. A
  late row widens its own block's bounds; it does not hide behind the
  segment's or a neighbour's.
- **The comparison is strict and inverted bounds prove nothing**
  (threshold.rs:82-88). A block whose bound equals the threshold is read,
  so a row that ties on `ts` and wins on a later key is seen. `DESC` reads
  the block maximum against a floor, `ASC` the minimum against a ceiling.
- **The bound is never tighter than the filter** (`ts_ceiling`,
  `ts_floor`, threshold.rs:156-225): a shape they do not recognise bounds
  nothing.
- **The filter is a TopK's, in the direction read** (`ConfirmTopKThreshold`
  and `confirmed_direction`, threshold.rs:246-324). `ASC NULLS FIRST` is
  not confirmed and `DESC NULLS FIRST` only over a non-nullable `ts`.
- **An exclusion is final.** The filter is `lit(true)` until the heap
  holds `k` rows and only tightens after (threshold.rs:9-11), so a block
  excluded at one take is excluded at every later one. The post-fetch
  skip already depends on this.

What follows from it:

- **Fewer than `k` matching rows.** The filter never leaves `lit(true)`,
  `topk_bound` is `None`, nothing is excluded, and the queue drains: every
  surviving block is read, by decision 1's widened units.
- **A window that covers part of a segment.** The plan's survivors are
  the blocks the window and the block predicates admit
  (log_fetcher.rs:9289); the reader still tests each row against the
  window. The threshold removes only blocks no row of which can enter the
  heap.
- **Order and unit size carry no correctness.** A block not excluded is
  fetched and decoded by some take, in any order. The queue's order only
  makes the stop a single comparison.
- **The stop is the same test applied in order**, not a new rule: it is
  valid only because the queue is sorted by the field the test reads. The
  acceptance test of T2 is built to fail a queue sorted by anything else.
- **A wrong fetch cannot become a wrong row.** A decode of a block whose
  pages were not placed is a typed error
  (crates/ravel-logseg/src/reader.rs:1604-1608).
- **Row refs are unaffected.** A phase-1 scan addresses a block by its
  position in the survivor list (scan.rs:1186-1220), which the plan's
  survivors define and the take order does not.
- **Erasure.** A pending erasure removes rows after decode and never adds
  one, so it cannot make an excluded block needed.

### 4. What does not change

- A scan with no TopK, and a `LIMIT` with no `ORDER BY`: there is no
  dynamic filter, only the limit hint
  (crates/ravel-sql/src/logs_scan/limit_hint.rs:10-30). The 7-GET shape
  stays as measured.
- A TopK whose leading key is not the bare `ts` column: no threshold is
  kept (threshold.rs:97-103).
- A sort the confirmation drops (`ASC NULLS FIRST`, or a filter from a
  join or an aggregate): unconfirmed, so no skip, snapshot order, prefetch
  as without it (threshold.rs:29-34).
- A scan with no read cache wired: the segment-granular route and the
  fast path, as today.
- The `request-minimal` policy: every read stays one whole-object GET.
- An object at or under 512 KiB: read whole on every route.
- A scan off the threshold route keeps ADR-2677's plan bound and
  sub-bound exemption, the three crossovers and the policy's gap.
- The post-fetch skip (`skip_excluded_blocks`), the segment-span skip for
  an unplanned unit, ADR-0774's two phases, the L0 chunk-run cap
  (`chunk_run_cap`, log_fetcher.rs:10840-10845), the etag pin and per-page
  checksums.
- `--cache-admit tail` admission: a BLOCKS range is not admitted
  (ADR-5087 decision 1); block-exact reads are BLOCKS ranges.
- Every persistent format. SKIP_IDX already carries the bounds.

### 5. Earlier decisions this changes

ADR-2677 (decision 2, its partition-count text, and Plan task T7 that the
code cites as decision 6), ADR-0102 (#3080 text), ADR-2414 (A1, A2, A3),
ADR-0904 (decision 3), ADR-0996 (decision 2 and its two later texts on the
request cost), ADR-5087 (decisions 1 and 4) and ADR-4991 (the LIMIT
leak-check text). "Changes to other ADRs" below gives each text and the
task that applies it. Nothing in ADR-0774 changes; open question 8 says
what was found there.

### 6. Cost reporting

- **Phase.** A plan read of an object this ADR newly plans is charged to
  `plan`, as every plan read is (`plan_fetcher`, scan.rs:35-39), and lands
  in the plan entry's tail-section split
  (crates/ravel-sql/src/stats_json.rs:39-46). A block-exact read is
  charged to `scan` (`QueryPhase::Scan`,
  crates/ravel-query/src/phase_accounting.rs:61-80) as
  `ExtentClass::Data` (log_fetcher.rs:9835). No phase is added.
- **Which bytes.** Wire bytes as transferred, including the holes of at
  most 64 KiB a block-exact run bridges. The fetcher already counts a
  ranged run's bridged bytes and the GETs that bridged any
  (log_fetcher.rs:9862-9870), but the statement's stats carry that split
  on the `plan` entry only (stats_json.rs:40-46, 87-100). This ADR adds
  `bridgedWireBytes` and `bridgedGetRequests` to the `scan` entry, with
  the plan entry's meaning. Retries and the per-GET split of a whole read
  are counted as they are today.
- **The existing counter that shows the threshold applied before the
  fetch** is `segmentsSkippedByThreshold`: units never opened
  (mod.rs:1933-1941, stats_json.rs:299). On the measured run the work
  shows in the other counter, `blocksSkippedByThreshold` (after the fetch,
  2,851 to 57,153 per statement). After this ADR the first rises and the
  second falls to the order of `P`.
- **New counters.** Under `stats.pruning`: `blocksSkippedBeforeFetch`
  (the blocks of the closed queue; the unit count stays in
  `segmentsSkippedByThreshold`), and `thresholdBlockUnits` and
  `thresholdGroupUnits` (takes of each kind). As a scan metric beside the
  four existing rejection names (mod.rs:1744-1753):
  `fast_path_rejected_topk_threshold`.
- **Plan-shape rule**, for a scan whose explain line shows
  `topk_threshold=ts DESC` or `ASC` and whose `thresholdGroupUnits` is 0.
  The budget is stated against what the statement itself reports:
  - `blocksSkippedByThreshold <= blocksScanned + 4 x P`: a statement may
    fetch and then skip no more blocks than it decodes, plus the narrow
    start;
  - scan-phase GETs `<= 3 x c x thresholdBlockUnits`, where `c` is the
    number of stored columns the scan reads (the extent bound of
    decision 1; `c` is at most 4 for the eight statements), plus the
    probe-labelled GETs the scan entry also counts (stats_json.rs:48-56);
  - scan-phase `bridgedWireBytes <= (3 x c - 1) x 65,536 x
    thresholdBlockUnits`: a unit of `3 x c` extents has one hole fewer,
    each at most 64 KiB. A read that bridged at the policy's gap spans
    megabytes per unit and fails this.

  A statement missing any key the rule reads fails it. A statement with
  `thresholdGroupUnits > 0` is outside the rule and is listed by name in
  the report, so a widening is seen and not averaged away.

## Rejected alternatives

Figures are predicted from the Context table and its derived averages
unless they say measured.

**Unit of fetch (decision 1).**

- **The row group, as today, with a bound on the unit.** It needs only
  the bound at take time and no change to the fetch. Q69 would read 229 x
  1.946 = 446 MB of projected chunks, and Q74 451 MB, to decode blocks
  whose pages total 14.8 MB and 15.0 MB. Rejected: about 30 times the
  bytes that are needed, and at the fitted 0.67 s per GB still 0.3 s of
  wall per statement for bytes no row comes from. It stays as the widened
  unit, where a loose threshold makes its request count the better trade.
- **One block, coalesced at the policy's gap, fenced at its row group.**
  One GET per block, which is the fewest requests of any narrow design
  (229 to 231 for Q69). Rejected as the default because its bytes are not
  bounded by what is wanted: one range from a block's `ts` page to its
  `body` page carries the rest of the `ts` chunk, columns 1 to 3 whole,
  and every earlier block's `body` page, up to 3.387 MB per block and 782
  MB for Q69. Whether its request saving pays on the box is open
  question 1, which is why the gap of a block-exact read is one named
  constant.
- **One block at the policy's gap with no fence.** Rejected because it is
  today's behaviour: the runs fuse across row groups and the coverage
  crossover reads the object (decision 1, last table row).
- **One block always, with no widening rule.** Rejected on the worst case.
  A statement whose threshold forms and stays loose would take every
  surviving block one at a time: up to 122,269 x 3 = 366,807 GETs on the
  measured tenant, against 4,019 row-group opens today.
- **Row-group units narrowed to their non-excluded blocks at take time,
  in row-group order.** It reuses the existing queue. Rejected: before a
  bound exists nothing is excluded, so the first `P` takes read `P` whole
  row groups (32 x 1.946 = 62 MB and about 32 x 30.4 = 973 blocks decoded
  against the 82 to 580 the final threshold needs), and a row group's key
  is its best block, so a group is opened for one block and the bound
  then keeps the other 29 only if they tie.
- **Under a bound, take the head block together with its row group's
  other non-excluded blocks.** Rejected as the rule while a bound exists:
  a loose early bound excludes little, so the first units carry most of a
  row group, and once the bound is tight the candidates sit one per group
  and there is nothing to combine. It is the widened unit, where it
  belongs.

**How the bound reaches the fetch (decision 2).**

- **A second directory pass for the fast path, separate from the plan
  pass.** Rejected: the plan pass already reads SKIP_IDX, orders units,
  shares one queue across partitions and charges its reads to `plan`. A
  second pass would be a second owner of unit order, with its own
  accounting to keep equal.
- **A static floor computed from the directories before the scan starts**
  (sum row counts newest first until `k` are covered, then drop every
  block below that block's minimum). No fetch is needed to form it.
  Rejected as the mechanism: it is sound only with no row predicate, so
  it helps none of the eight measured statements. It can be added later
  as a second source of the same bound without touching the queue.
- **Leave objects at or under the plan bound unplanned.** Rejected: an
  unplanned object is one unit read whole (scan.rs:279-299). The measured
  tenant has 107 such objects of at most 18,900,000 bytes each, up to
  2.02 GB that a threshold tighter than the segment's span cannot avoid.
  ADR-2677 decision 2 skips their plans because the scan reads such an
  object whole whatever the plan says (2677, lines 147-152). A block-exact
  read does not, so the premise is gone on this route.
- **A prefetch of the next units while the bound is loose.** Rejected:
  a prefetched unit is fetched before the bound that would skip it is
  read, which is the defect this ADR removes. The store's permits are
  already oversubscribed about three times at depth one (decision 2).
- **Recalling an in-flight fetch when the bound tightens.** Rejected for
  now: it needs cancellation through the fetch reservation and the
  store's permit queue, and the bytes at stake are at most `P` blocks per
  tightening step. Open question 3 measures the overshoot first.
- **A per-partition TopK under the scan to tighten sooner.** Rejected:
  the scan already feeds one heap (Context, point 3) and
  `partition_topk.rs:96-101` leaves a thresholded scan alone on purpose.

**Configuration.**

- **A server flag for the narrow gap or the narrow start.** Rejected: an
  operator has no observation to set either from, and ADR-0904 decision 3
  already records that derived fetch decisions move together. Both are
  compiled constants until open questions 1 and 4 give a reason to move
  them.
- **Turn the route on with no read cache wired.** Rejected for this ADR:
  without a cache every plan read is paid on every statement, the
  existing global order has the same gate (plan.rs:1137), and no
  measurement of that configuration is in hand.

## Consequences

Predicted unless marked measured; the band table carries the arithmetic.

- **Bytes.** The eight statements move 24.01 GB today (measured, the wire
  column summed). Their scan phases are predicted at no more than 0.26 GB
  together (the band table's scan column summed), plus plan and probe
  reads of at most 0.41 GB per statement that reads BLOOM and at most
  0.10 GB per statement that does not.
- **Requests rise for some statements.** Today Q68 issues 218 GETs and
  Q74 772. On the threshold route every object above 512 KiB gets a plan
  read (395 on this tenant) and every block about three ranges. Q68 can
  reach 2,000 or more. The design accepts that on the fit of the Context
  section and names the measurement that would overturn it (open
  question 1).
- **The plan pass covers 107 more objects on this tenant.** Their tail
  sections become plan reads, and under `--cache-admit tail` cache
  entries, where ADR-5087's admission rule allows (see its text below).
  The plan-carry rule of ADR-2677 decision 2 no longer covers them on
  this route, so T1 must make a plan read of an object between 512 KiB
  and the break-even a tail read and not a whole-object read.
- **The fast path loses its TopK statements when a cache is wired.** A
  `ts`-ordered TopK with no predicate, or with only a body `LIKE` or
  regex, pays a plan pass it did not pay before. On a tenant whose
  objects are few and small that is a net cost: at most one probe of 128
  to 256 KiB per object (log_fetcher.rs:4919-4969). Open question 6
  measures it cold and warm.
- **A statement whose threshold never forms costs more than today, by a
  bounded amount:** the narrow start (8.2 MB and 384 ranges at `P` = 32)
  and the plan reads of objects the fast path would not have planned.
- **Bytes read under a threshold are no longer the same on every try.**
  Which blocks are fetched before the bound tightens depends on how the
  partitions interleave. The rows do not. Any check that compares a
  statement's cold bytes across tries has to leave these statements'
  scan bytes out, as ADR-4991 already does for a `LIMIT` with no `ORDER
  BY`; T4 does that.
- **Memory.** A unit reserves its runs' bytes (log_fetcher.rs:9825-9826):
  about 64 KB per partition in place of a row group or an object. The
  threshold queue holds one entry of five integers per surviving block,
  predicted 122,269 x 40 bytes = 4.9 MB on the measured tenant when
  nothing is pruned, charged to the query's budget like the plan it
  replaces.
- **Two more constants in the fetch layer** (the narrow gap and the
  narrow start), neither operator-visible.
- **Documentation.** docs/query-engine.md:812-846 describes the unit
  order and the skip and is normative for ravel-sql; T2 rewrites it in
  the same change. The module docs of `logs_scan` (mod.rs:14-78) and
  `threshold.rs` name "ADR-2677 decision 6"; T2 points them here.
- **No format, proto, key layout or catalog change,** and no change to
  what a query returns.

## Expected figures for the re-measure

This is the pre-registration for T5: the eight statements on the same
tenant, box type and adapter flags as the measured run, second cold try,
with the binary that carries T1 to T4. T5 copies it to issue #5173 before
the first statement runs. Every "today" figure is the Context table's
(issue #5173, comment 7718192079). Every band is predicted, by this
arithmetic:

- **Blocks.** A block whose stored maximum is at or above the final
  threshold cannot be excluded at any point of any exact scan, so today's
  scan decoded every such surviving block. One partition on the threshold
  queue takes only such blocks (a block below the final threshold is
  behind every block that can raise the bound to it). So one partition
  needs at most `n` = the smaller of two measured columns: blocks decoded
  today, and blocks at or above the final threshold. The upper band is `n
  + 2 x P` = `n + 64` (decision 2, the unbounded part).
- **Scan bytes.** Upper = blocks upper x 2 x 63,957 bytes: twice the
  tenant's mean projected bytes per block, because a candidate block is
  one stream's tail and need not be a mean block.
- **Scan GETs.** Upper = blocks upper x 4: the predicted 3 ranges and one
  spare. The hard bound of decision 6 is 9 or 12 per block.
- **Plan and probe bytes.** ADR-5087 measures the tenant's tail sections
  at 0.398 GB (docs/adrs/5087-cache-tail-sections-between-tries.md:44-46).
  This ADR takes that as every byte outside BLOCKS, which is how that
  ADR's admission rule defines a tail; T5 checks it against `ravel-cli
  rlog footprint` before it applies a band. A
  cold statement reads each tail section at most once, plus a suffix
  probe that reaches into BLOCKS on the 56 objects whose tail is under
  128 KiB (5087, lines 242-251): 56 x 131,072 = 7.3 MB. Upper for a
  statement that reads BLOOM: 0.41 GB. A statement that reads no BLOOM
  reads at most one probe of 256 KiB per object (395 x 262,144 = 104 MB)
  and the directory sections a probe missed (SKIP_IDX and PAGE_DIR, 10.9
  MB over the tenant): 0.115 GB.
- **Plan GETs.** Measured: 288 plan GETs for 288 planned objects. The
  107 newly planned objects add one or two each: 395 to 502. With no
  BLOOM read, 395 to 790.
- **Wire.** Plan and probe upper + scan upper + 0.01 GB for the resolve
  read and rounding. Lower = the measured 0.37 GB plan read where the
  statement has one; for Q74 the smallest probe, 395 x 131,072 = 0.05 GB.
- **HTTP GETs.** Lower = 1 resolve + 395 plan + 1 scan. Upper = 1 + plan
  upper + scan upper.

Q68, Q72 and Q73 name a `service.name`. Their per-phase lines are not
among this ADR's inputs, so their plan cost is bounded from above only:
bytes as for their class, GETs as today's whole count plus 2 x 107 for the
newly planned objects. Their lower bounds are open. T5 replaces these
three rows with bands built from the baseline run's per-phase lines, on
the issue, before it measures; until then the rows below are the widest
honest statement.

| statement | today: wire GB, GETs, decoded | blocks fetched, band | scan wire, band | wire GB, band | HTTP GETs, band | source |
|---|---|---|---|---|---|---|
| Q68 | 1.11, 218, 486 | 1 to 486 + 64 = 550 | at most 70.4 MB | above 0, at most 0.41 + 0.07 + 0.01 = 0.49 | 3 to 218 + 214 + 2,200 = 2,632 | today: comment 7718192079; bands predicted |
| Q69 | 5.16, 2,126, 304 | 1 to 231 + 64 = 295 | at most 37.7 MB | 0.37 to 0.46 | 397 to 1 + 502 + 1,180 = 1,683 | today: comment 7718192079; bands predicted |
| Q70 | 3.52, 1,568, 135 | 1 to 135 + 64 = 199 | at most 25.5 MB | 0.37 to 0.45 | 397 to 1 + 502 + 796 = 1,299 | today: comment 7718192079; bands predicted |
| Q71 | 2.13, 1,110, 97 | 1 to 97 + 64 = 161 | at most 20.6 MB | 0.37 to 0.45 | 397 to 1 + 502 + 644 = 1,147 | today: comment 7718192079; bands predicted |
| Q72 | 0.91, 222, 96 | 1 to 96 + 64 = 160 | at most 20.5 MB | above 0, at most 0.41 + 0.02 + 0.01 = 0.44 | 3 to 222 + 214 + 640 = 1,076 | today: comment 7718192079; bands predicted |
| Q73 | 0.56, 267, 88 | 1 to 82 + 64 = 146 | at most 18.7 MB | above 0, at most 0.115 + 0.019 + 0.01 = 0.15 | 3 to 267 + 214 + 584 = 1,065 | today: comment 7718192079; bands predicted |
| Q74 | 7.26, 772, 441 | 1 to 234 + 64 = 298 | at most 38.1 MB | 0.05 to 0.115 + 0.038 + 0.01 = 0.17 | 397 to 1 + 790 + 1,192 = 1,983 | today: comment 7718192079; bands predicted |
| Q75 | 3.36, 1,703, 131 | 1 to 131 + 64 = 195 | at most 24.9 MB | 0.37 to 0.45 | 397 to 1 + 502 + 780 = 1,283 | today: comment 7718192079; bands predicted |
| all eight | 24.01, 7,986, 1,778 | at most 2,004 | at most 256 MB | at most 3.06 | at most 12,168 | today: comment 7718192079, summed; bands predicted, summed |

"Blocks fetched" is `thresholdBlockUnits`; blocks decoded
(`blocksScanned`) and blocks skipped after the fetch
(`blocksSkippedByThreshold`) sum to it and each sits in the same band.

Three more figures are asserted on each of the eight, present exactly
once:

| figure | band | source |
|---|---|---|
| `thresholdGroupUnits` | 0 to 0 | predicted: today's scans decode at most 486 blocks, and a bound is expected inside the 128-block narrow start |
| `fast_path_rejected_topk_threshold` | 1 for Q74, 0 for the other seven | predicted: Q74 is the one statement on the fast path in comment 7718192079; the seven are refused earlier, at mod.rs:3262-3264 |
| rows returned | 100 to 100 | predicted: every statement is `LIMIT 100`; the inputs do not carry row counts, so T5 pins each from the baseline run and a statement with fewer matches keeps its own count |

What the table predicts and what it does not:

- The eight statements' wire bytes fall from 24.01 GB to at most 3.06 GB,
  and their scan phases from the bulk of that to at most 0.26 GB.
- HTTP GETs can rise: the summed upper band is 12,168 against 7,986
  today. Q68 and Q74 are expected to issue more requests than today.
- **No wall-time band is given.** The fit of the Context section has no
  request term because today's statements are bound by bytes; the new
  shape is bound by requests, where the fit has no data. A wall figure
  derived from it would be a guess. T5 reports wall beside the bands, and
  open question 1 is the measurement that would let a later ADR state
  one.
- A `thresholdGroupUnits` above 0 is a miss even when the bytes are in
  band: it says a bound did not form in the narrow start, and the first
  check is open question 4, not the code.

Preconditions T5 verifies and stamps into its report, before the first
statement and again after any step that can change state: the binary's
SHA at a path that names it; the tenant's object count, bytes and block
count against 395, 13,614,109,271 and 122,269; the on-object format
version; the catalog folded to the last write; the adapter flags of the
measured run; `P`; and that each cold try starts with an empty read
cache.

## Changes to other ADRs

This ADR edits no other file. Each entry below is the text a task adds to
the named ADR as a dated section, in the form docs/adrs/README.md
("Amending an ADR") requires: the new section carries an applies marker
naming the listed sections, and each listed section gains a sentence that
uses the pointer phrase. "The threshold route", "block-exact read" and
"widened unit" are the terms of decisions 1 and 2 above.

### ADR-2677: decision 2, its partition-count text, and Plan task T7

Applied by T2. Sections: "2. A segment is read once: no plan phase for an
object the scan reads whole anyway"; "Plan"; "Amendment (2026-10-11):
sub-bound segments skip the plan only when they fill the partitions".
Pointer phrase: "threshold-route amendment".

> Decision 2 leaves a segment at or under `plan_whole_object_bound()`
> unplanned because the scan reads it whole whatever the plan says. On
> the threshold route of ADR-5173 (a confirmed `ts` TopK, a read cache
> wired, a fetch policy other than `request-minimal`) the scan does not:
> its unit is one block, fetched by a block-exact read with no size
> crossover. On that route every relevant segment above
> `block_range_threshold()` is planned at every partition count, the
> plan read of a segment between the two bounds reads its tail sections
> and not the object, and neither decision 2's rule nor the
> partition-count narrowing applies. Off that route both stand as
> written, with their tests.
>
> Plan task T7 (#2694) shipped the ordered block skip that the code
> cites as "decision 6". It skips a block after the block's bytes are
> fetched. ADR-5173 specifies the skip from here on: the stored bounds
> it reads, the strict comparison, the order of units, and the fetch
> that follows the bound. Decision 6 of this ADR is the measurement
> table it always was.

### ADR-0102: the #3080 text and the #693 part 3 fast path

Applied by T2. Sections: "Amendment (2026-10-21, #3080): partitions take
whole units from one queue instead of the `i % n` deal"; "Amendment
(2026-08-26, #693 part 3): predicate-free full-window whole-segment
assignment". Pointer phrase: "threshold-queue amendment".

> On the threshold route of ADR-5173 the units of a confirmed `ts` TopK
> are no longer the global deal's runs of row groups. The plan publishes
> one queue entry per surviving block, ordered by the block's stored
> maximum `ts` descending under a descending TopK and by its stored
> minimum ascending under an ascending one. A partition takes the head
> entry when it finishes its unit, reads the TopK's current bound first,
> and closes the queue when the bound excludes the head. A unit is one
> block, or the rest of the head block's row group once ADR-5173
> decision 1 widens it. Take-next ownership, the declared partition
> count, the release of carried state by its last owner, and the
> exactly-one-owner property are unchanged; a segment may now be opened
> once per block taken from it. The #3192 alternation already leaves a
> confirmed TopK alone and still does.
>
> The predicate-free fast path of the #693 part 3 text refuses a scan on
> the threshold route, with the reason `fast_path_rejected_topk_threshold`.
> Without a read cache, or under `request-minimal`, a TopK statement
> keeps the fast path and its visit order.

### ADR-2414: A1, A2 and A3

Applied by T2. Sections: "Track A: narrow projections"; "Amendment
(2026-10-04): the cost-based projection break-even is three request costs
(issue #2555)". Pointer phrase: "block-exact amendment".

> A1 says striping deals whole row groups, not single blocks, so a row
> group's dictionaries are decoded once per partition that owns it. On
> the threshold route of ADR-5173 a unit is a single block, and a row
> group's dictionary pages are fetched and decoded once per unit that
> reads a block of it. Directories are still decoded once per (query,
> segment). A1's accounting test keeps its figures off that route.
>
> A2's prefetch belongs to the whole-segment fast path, which a scan on
> the threshold route does not take. Such a scan has one unit in flight
> per partition and no prefetch.
>
> A3's time term sets the coalescing gap and, through the break-even,
> the size crossover. A block-exact read uses neither: its gap is the
> compiled 64 KiB and it applies no size crossover. A3 is unchanged for
> every other read, the widened unit included.

### ADR-0904: decision 3

Applied by T1. Sections: "3. Blast radius: the three derived decisions
move together, on purpose". Pointer phrase: "block-exact amendment".

> One read is outside the three derived decisions. A block-exact read
> (ADR-5173 decision 1) coalesces at the compiled 64 KiB gap, applies no
> size crossover, and takes its coverage ratio over the runs that gap
> produces, at any value of the request cost. The knob still moves the
> three decisions together for every other read. Decision 4's invariant
> holds for a block-exact read as for any other: the rows are the same
> at every knob value, and only the reads differ.

### ADR-0996: decision 2 and its two texts on the request cost

Applied by T1. Sections: "2. The fetch policy: `request-minimal |
byte-minimal | cost-based`"; "Amendment (2026-10-03, ADR-2414): the
time-term amendment to the cost-based rate"; "Amendment (2026-10-04,
ADR-2414, issue #2555): the three-request-cost break-even amendment".
Pointer phrase: "block-exact amendment".

> Under `cost-based` and `byte-minimal` a scan on the threshold route of
> ADR-5173 fetches one block at a time by a block-exact read. That read
> is not priced by the policy: it issues one range per run of wanted
> pages closer than 64 KiB, whatever the request cost and the break-even
> are. The policy's gap, coverage crossover and size crossover apply to
> every other read, and to the widened unit of ADR-5173 decision 1.
> `request-minimal` turns the threshold route off: every read stays one
> whole-object GET. The ledger of decision 3 charges a block-exact read
> to the scan phase like any ranged read.

### ADR-5087: decisions 1 and 4

Applied by T4. Sections: "1. A tail-only admission scope for the read
cache"; "4. The leak check keeps its purpose, on the bytes it is about";
"Consequences". Pointer phrase: "threshold-route amendment".

> A scan on the threshold route of ADR-5173 plans every relevant object
> above 512 KiB, so under `--cache-admit tail` the tail sections of
> objects at or under the plan bound enter the tier too (107 more
> objects on the kept `otel_logs_1b` tenant), under the admission rule
> as it stands: a probe that shares a byte with BLOCKS is still not
> admitted, so the 56 objects with tails under 128 KiB are probed again
> on every such statement. A block-exact read is a BLOCKS range and is
> not admitted.
>
> The bytes a statement on that route reads past its plan depend on how
> its partitions interleave before the bound tightens, so its hot and
> cold tries are not comparable byte for byte. `judge` leaves a
> statement out of the leak check when its stats line reports
> `thresholdBlockUnits + thresholdGroupUnits > 0`, and counts it in
> `leak_unchecked`. The key is the stats line and not the SQL text, so a
> statement that stops taking the route returns to the check on its
> own. The `hot_tail_section_ratio` figures still cover these
> statements' plan reads.

### ADR-4991: the LIMIT leak-check text

Applied by T4. Sections: "Decision"; "Amendment (2026-12-09): the leak
check leaves out a LIMIT with no ORDER BY". Pointer phrase:
"threshold-route leak-check amendment".

> The LIMIT leak-check text says a LIMIT with an ORDER BY returns the
> same rows on every try and stays in the check. The rows are the same;
> under ADR-5173 the bytes are not, because a `ts`-ordered TopK fetches
> block by block against a bound that tightens at a rate the partitions'
> timing sets. `judge` leaves out every statement whose stats line
> reports threshold units (ADR-5087 as amended by ADR-5173) and counts
> it in `leak_unchecked`. The 1B band of `leak_unchecked` becomes [0,
> 48]: Q68 to Q83 over 3 rounds. The `hot_cache_leaks` band stays [0,
> 0] on the statements the check covers.

### Looked at and left alone

- **ADR-0774.** Its phases, row refs and Fetch-phase accounting are
  unchanged. Its row fetch reads a block list through the same gap and
  coverage rules this ADR sets aside for the scan (open question 8).
- **ADR-2066** (the chunk-run cap carried in ADR-0996). An L0 read stays
  capped at four runs (`chunk_run_cap`, log_fetcher.rs:10840-10845), so a
  block-exact read of an L0 object may bridge more than 64 KiB. The
  measured tenant holds L1 objects only; the second and third budgets of
  decision 6's rule are stated for scans that open no L0 object.
- **ADR-3072** (take-next ownership) and **ADR-1170** (the fetch
  reservation): used as they are.

## Task decomposition

Four waves. No wave holds two tasks in one crate, and no file is named by
two tasks; each task adds its own `changelog.d` fragment. Risk is high
where a defect can change an answer.

| ID | Wave | Title | Crates | Risk | Deps |
|---|---|---|---|---|---|
| T1 | 1 | The block-exact read, and a plan read that stays in the tail between the two bounds | ravel-query | medium | none |
| T2 | 2 | The threshold queue: plan every object, order by block, read the bound at the take | ravel-sql | high | T1 |
| T3 | 3 | The route is reachable through the HTTP SQL endpoint under `--cache-admit tail` | ravel-server | low | T2 |
| T4 | 3 | The kit reads the new counters: leak check, shape rule, bands | benchmarks/searchbench | low | T2 |
| T5 | 4 | Re-measure Q68 to Q75 on the box | operator | low | T1 to T4 |

### T1: the block-exact read (ravel-query)

Predicted files: `crates/ravel-query/src/log_fetcher.rs`,
`crates/ravel-query/src/phase_accounting.rs`,
`docs/adrs/0904-request-cost-latency-knob.md`,
`docs/adrs/0996-request-cost-aware-fetching.md`, one `changelog.d`
fragment.

Adds a read mode to the subset open that takes a block list and applies
decision 1's three rules, a plan-read entry whose whole-object bound is
`block_range_threshold()`, and the scan-phase bridged split of
decision 6. No caller in a shipping path until T2; nothing off the new
entry points changes.

Acceptance tests, in `log_fetcher.rs`'s test module over a recording
store, under `cost-based` with the request cost at 6,300,000:

- `a_block_exact_read_issues_only_its_blocks_page_ranges`. An object
  under the 18,900,000-byte break-even with three row groups; the read
  names one block in the middle of the second group. It asserts the exact
  list of GET ranges against the block's page extents read off PAGE_DIR
  and merged at 64 KiB, that the bytes fetched are their sum, and that
  the decoded block equals the same block decoded from a whole-object
  read, compared by bit pattern. It must fail against (i) a read that
  keeps the size crossover, which issues one whole-object GET, and (ii) a
  read that coalesces at `effective_coalesce_gap()`, which issues one
  range from the `ts` page to the `body` page.
- `a_block_exact_coverage_ratio_counts_wanted_pages_only`. A block whose
  pages cover under 0.75 of their span. It must fail against a ratio
  taken over bridged runs, which reads the span as one range.
- `a_threshold_plan_read_between_the_bounds_stays_in_the_tail`. An object
  between 512 KiB and the break-even. It asserts the plan read's ranges
  share no byte with BLOCKS beyond the suffix probe, and the plan entry's
  `wholeObjectWireBytes` is 0. It must fail against (i) a plan read still
  gated on `plan_whole_object_bound()` and (ii) one that reads the object
  whole and reports it as a tail read.

### T2: the threshold queue (ravel-sql)

Predicted files: `crates/ravel-sql/src/logs_scan/plan.rs`, `scan.rs`,
`mod.rs` and `threshold.rs`; `crates/ravel-sql/src/stats_json.rs` and
`executor.rs`; new `crates/ravel-sql/tests/logs_topk_threshold_fetch.rs`
with its proptest seed file; re-pinned figures in
`crates/ravel-sql/tests/logs_topk_global_block_order.rs`,
`topk_threshold_skip_order.rs`, `logs_topk_threshold_skip.rs`,
`logs_has_word_plan_bytes.rs` and `logs_selective_scan_amplification.rs`;
`docs/query-engine.md`; `docs/adrs/2677-clickbench-floor-fetch-and-pruning.md`,
`docs/adrs/0102-intra-segment-scan-partitioning-and-spill-policy.md` and
`docs/adrs/2414-read-path-narrow-projections-and-stock-memory-for-the-reference-suite.md`;
one `changelog.d` fragment.

Decisions 2, 3 and 6 and the widening rule of decision 1. A test whose
pinned unit order or count moves is re-pinned in this task with the
reason in the commit message; none is deleted.

Acceptance tests, in `logs_topk_threshold_fetch.rs`. The fixture extends
the one in `logs_topk_threshold_skip.rs`: several streams per segment so
block bounds are not monotone inside a segment, a late segment, blocks
that tie on `ts`, and objects on both sides of the plan bound. The store
records every GET's key and byte range per phase.

- `blocks_the_threshold_excludes_are_never_fetched`, descending and
  ascending. Hand-driven as `topk_threshold_skip_order.rs` drives its
  scan: one partition, the test publishes the bound through the sort's
  own dynamic filter at a fixed point. It asserts the exact list of
  scan-phase ranges issued after the publish (the pages of the blocks the
  bound does not exclude, in queue order), `blocksSkippedBeforeFetch`
  equal to the excluded blocks' count, and `blocksSkippedByThreshold`
  equal to 0. It must fail against (i) a take that tests the segment's
  span or the row group's key and fetches the group, (ii) a queue ordered
  by row group or segment that stops at the first excluded head, which
  leaves a newer block of an interleaved stream unread and returns other
  rows than the oracle, and (iii) a non-strict comparison, which drops
  the tying block and fails the two-key variant.
- `threshold_fetch_returns_the_oracle_rows`. End to end through
  `ravel_sql::build_session`, pushdown on against pushdown off, at 1, 2
  and 8 partitions: ties with a second sort key, a late row, a window
  that cuts a segment, fewer than `k` matches, `k` larger than a block, a
  pending erasure, `ASC NULLS FIRST` (which must not take the route). It
  must fail against (i) a queue that hands one block to two takes and
  (ii) a route that drops the reader's window test for a block it
  fetched alone.
- `a_threshold_that_never_forms_widens_to_row_groups`. Fewer than `k`
  matches at 2 partitions. It asserts `thresholdBlockUnits` equal to 8,
  every later unit a group unit, each block decoded once, and the rows of
  the oracle. It must fail against (i) a scan that never widens and (ii)
  a widened unit that takes a block an earlier unit already took.
- `every_surviving_block_is_taken_once_or_excluded_once`, a proptest in
  `plan.rs` over random block bounds (inverted ones included), partition
  counts and non-loosening bound sequences. It must fail against a stop
  that counts the head but not the entries behind it.

What these add over the two existing tests the issue names:

- `crates/ravel-sql/tests/logs_topk_threshold_skip.rs` compares an oracle
  run with a skipping run and records, per key, the first GET and the
  GET count (its `Run` struct, lines 364-376). It records no byte range,
  so it passes today, when every skipped block's bytes were fetched. The
  new tests pin the ranges.
- `q73_shape_plans_from_the_tail_sections`
  (crates/ravel-sql/tests/logs_has_word_plan_bytes.rs:2340-2390) pins the
  plan's tail bytes and the rows, and says at lines 2387-2389 that it
  leaves block counts unpinned because they depend on interleaving. The
  hand-driven test removes the interleaving and pins them; the plan-read
  test of T1 pins the objects between the bounds, which that test's
  fixture does not hold.

### T3: reachability through the server (ravel-server)

Predicted files: new
`services/ravel-server/tests/sql_topk_threshold_fetch.rs` (feature
`sql`); `services/ravel-server/src/query.rs` only if a counter does not
reach the response.

Acceptance test `a_ts_topk_over_http_fetches_blocks_not_objects`: a
server whose cache is built by the shipping `build_cache` with
`--cache-admit tail`, as
`services/ravel-server/tests/cache_admit_tail.rs:524` does, answering a
Q69-shaped and a Q74-shaped statement on the HTTP SQL endpoint. It
asserts, from the response's `stats`: `thresholdBlockUnits` above 0 and
`thresholdGroupUnits` 0; scan-phase wire bytes equal to the pinned sum of
the fetched blocks' pages; the rows of the same server started with no
cache; and on a second run, plan tail bytes served from the cache while
every block byte comes from the store and the cache holds no BLOCKS
range. It must fail against (i) a route gated on a cache that admits
data extents, which a tail-scope server never takes, and (ii) a
block-exact read admitted to the tail-scope cache.

This is the end-to-end test through a real entry point. It adds the
cache scope and the HTTP stats over T2's tests, which build a session
directly.

### T4: the kit (benchmarks/searchbench)

Predicted files: `benchmarks/searchbench/kit/judge`,
`benchmarks/searchbench/kit/lib/sbkit.py`,
`benchmarks/searchbench/kit/prereg.toml`,
`benchmarks/searchbench/kit/kit.test.sh`,
`benchmarks/searchbench/ravel/query`,
`docs/adrs/4991-searchbench-on-s3.md`,
`docs/adrs/5087-cache-tail-sections-between-tries.md`.

The adapter's stats line gains `thresholdBlockUnits`,
`thresholdGroupUnits`, `blocksSkippedBeforeFetch`,
`blocksSkippedByThreshold`, `blocksScanned` and the scan entry's
`bridgedWireBytes`. `judge` keys the leak-check exemption on the first
two, applies decision 6's rule with `c` declared per statement in
`prereg.toml`, and carries the band table above for `otel_logs_1b`.

Acceptance: `kit.test.sh` cases. (a) A hot try at half its cold try's
data bytes is a LEAK without threshold units and is counted in
`leak_unchecked` with them; it must fail against an exemption keyed on
the statement's text. (b) A threshold-route line missing
`thresholdBlockUnits`, or with no declared `c`, fails the rule; it must
fail against a reader that takes a missing key as 0. (c) A line whose
`bridgedWireBytes` exceeds its budget fails, and one with
`thresholdGroupUnits` above 0 is listed and not judged by the rule.

### T5: the re-measure (operator)

Runs the kit's 1B round with the binary carrying T1 to T4. Before the
first statement it posts this ADR's band table to issue #5173, replaces
the Q68, Q72 and Q73 rows from the baseline's per-phase lines, and stamps
the preconditions listed under the table. It then runs the measurements
of the open questions below, one variable at a time. Acceptance: every
band judged, every figure present exactly once, and each open question
answered on the issue with its output quoted.

## Open questions

Each is a question the code and the inputs cannot answer, with the
measurement that does. All run on the box of the measured run, same
tenant and adapter flags, second cold try, and change one variable. T5
writes the expected figure on issue #5173 before each.

1. **What does a small ranged GET cost on this box, and is 64 KiB the
   right gap for a block-exact read?** The fit has no request term at 218
   to 2,126 GETs of megabytes each; the new shape is hundreds to
   thousands of GETs of tens of kilobytes. Measurement: two binaries that
   differ in one constant, the block-exact gap at 64 KiB against a gap
   that bridges one block's pages into a single range inside its row
   group. Q68 and Q74, three rounds. Predicted for Q74's scan phase: 702
   to 1,192 GETs and at most 38 MB at 64 KiB; 232 to 298 GETs and at most
   793 MB bridged. Read wall, scan-phase wall, GETs and wire bytes. If
   the bridged build wins on wall on both statements by more than the
   spread between rounds, the constant moves and decision 1's table is
   restated.
2. **Are 32 store GET permits the limit once a unit is three small
   ranges?** Measurement: the T1 to T4 binary at
   `--store-get-concurrency` 32, 64 and 96, Q68 to Q75. Read wall and
   scan-phase wall; bytes and GETs must not move, and if they do the run
   is measuring something else.
3. **How far past the needed blocks does a 32-partition scan go?**
   Predicted at most `2 x P` = 64. Measurement: `thresholdBlockUnits`
   minus `n` of the band table, per statement, at `--sql-partition-count`
   1, 8 and 32. At one partition the excess isolates the delay between
   the scan and the heap; the growth with `P` is the interleaving.
4. **Is `4 x P` the right narrow start?** None of the eight statements is
   predicted to spend it. Measurement: a `ts`-ordered TopK whose predicate
   matches sparsely on this tenant (T5 picks a body regex and records its
   match count first), on two binaries with the start at `4 x P` and `16
   x P`. Read `thresholdGroupUnits`, scan-phase GETs and wire bytes.
5. **How many ranges is one block, and how far apart are its pages?**
   Predicted 3. Measurement: per-column chunk and page sizes of columns 0
   to 5 from `ravel-cli rlog footprint` over the tenant, and scan-phase
   GETs over `thresholdBlockUnits` from the re-measure. A ratio near 2
   or near 4 says which pages the 64 KiB gap joins.
6. **What does planning the other 107 objects cost, cold and hot?**
   Predicted for Q74 cold: 395 to 790 plan GETs and 0.05 to 0.115 GB,
   where it has none today. Hot: plan tail bytes from the cache except
   the probes ADR-5087's rule does not admit, at least 56 x 131,072 = 7.3
   MB per statement. Measurement: Q74's plan entry on its cold and hot
   tries, and the tail-cache ratio figures the kit already reports.
7. **Does a filter above the scan hold the bound back for Q68, Q72 and
   Q73?** A `FilterExec` hands on rows only when it has a batch.
   Measurement: the one-partition run of question 3 for those three; an
   excess over `n` at one partition is that delay and nothing else.
8. **Does ADR-0774's row fetch pay the same gap?** Its phase 2 reads a
   block list through the policy's gap and coverage rules, which this
   ADR sets aside for the scan only. Measurement: a variant of Q73 that
   selects enough columns to cross the eight-column threshold; read the
   `fetch` entry's wire bytes against 100 rows' blocks at the tenant's
   bytes per block. A figure in megabytes per block is the same defect in
   another phase and gets its own issue.
