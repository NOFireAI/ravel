# ADR-5173: A TopK on `ts` applies its threshold before the fetch

Status: Accepted (2026-12-15) for stage A, after an independent review
returned "accept with changes" and the draft was revised. Stage B is
described and not decided. Issue #5173, epic #5164. The number
is the issue number. This ADR changes no persistent format and no query
answer. It changes which bytes an `ORDER BY ts [DESC] LIMIT k` over `logs`
fetches. Code references are to the tree at `ec16c82`; the issue's trace
was written at `67dfcf6f2`, which is not an object in the checkout this ADR
was written from, so every line below was re-read at `ec16c82`.

Amends: ADR-0102 (the predicate-free fast path under a `ts` TopK), ADR-2677 (Plan task T7, the partition-count rule), ADR-4991 (the LIMIT leak check), ADR-5087 (decision 4)
Amended-by: ADR-5480

The design is staged. **Stage A** is what this ADR decides and decomposes
into tasks: the TopK bound is tested against each existing planned unit
before that unit is fetched, and a statement the fast path takes today is
moved onto the planned route only where the catalog cannot already separate
its objects. **Stage B**, a queue of single blocks with a block-exact read,
is kept below as a later stage and is not decided here.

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
  group is its own unit; under an ascending one a partition's consecutive
  row groups of one segment merge into a run (`global_runs`,
  plan.rs:1604-1641). The keys `group_min_ts` and `group_max_ts`
  (plan.rs:147-150, 186-193) order the units and nothing else: `OwnedSeg`
  (plan.rs:1645-1688) carries no bound, so the skip in point 1 still tests
  the segment's span.
- **Segments at or under the plan bound.** A segment at or under
  `plan_whole_object_bound()` is not planned when the scan holds at least
  as many of them as partitions (`skips_sub_bound_plans`, plan.rs:596-616;
  `may_skip_plan`, plan.rs:741-743). It is one unit keyed by the segment's
  own bound (plan.rs:1550-1562) and is read whole (`open_segment_whole`,
  scan.rs:279-299). A query with KEY_IDX arms probes such a segment above
  512 KiB first and leaves it unplanned unless a key is absent
  (plan.rs:879-896, 962-966). With fewer such segments than partitions
  they are planned, and the plan reads each whole (the fallback of
  crates/ravel-query/src/log_fetcher.rs:2806-2835).

**What a planned unit costs today.** The subset open passes the unit's
blocks as `OwnedBlocks` (log_fetcher.rs:5418-5422) and `fetch_object_v4`
keeps only the owned candidates (log_fetcher.rs:9289, 9343). Three facts
about that read matter here.

- **It is already fenced at the unit.** The projected pages of every
  surviving block in a row group the unit does not own are fences, and the
  unit's runs are never bridged, coalesced or joined by the coverage
  crossover across one (log_fetcher.rs:9296-9343). A unit that shares its
  object with another unit never reads the object whole
  (log_fetcher.rs:9452-9459). So a row-group unit is one run from its
  first wanted page to its last, and a unit that held a single block
  would be one run inside that block's row group. No new read mode is
  needed to keep a narrow unit narrow.
- **Inside the fence it bridges at the policy's gap.** Two wanted extents
  closer than `effective_coalesce_gap()` become one GET
  (log_fetcher.rs:6858-6861, applied at log_fetcher.rs:9732 and 9769).
  The gap is the request cost: 6,300,000 bytes under `cost-based` on the
  reference profile (crates/ravel-query/src/config.rs:1108). Pages are
  column-major inside a row group, with chunks in ascending `column_id`
  order (crates/ravel-logseg/src/page_dir.rs:132-141), and every hole
  inside one row group is smaller than that gap. A row-group unit is
  therefore one GET from the start of its first projected chunk to the
  end of its last.
- **The size crossover comes first.** An object at or under
  `effective_projection_break_even()` is read whole before any directory
  is consulted (log_fetcher.rs:8583-8611), whatever block list the open
  carries. Under `cost-based` that is three request costs, 18,900,000
  bytes (config.rs:695-703, `COST_BASED_RANGED_REQUESTS` at
  config.rs:536). The whole read is `ExtentClass::Data` and is not
  admitted under `--cache-admit tail`
  (docs/adrs/5087-cache-tail-sections-between-tries.md:76-84), so every
  unit of such an object that has no carried copy reads the object again.

The third rule is the coverage crossover: a read whose coalesced runs
cover 0.75 of BLOCKS reads the object whole, and a partition's share that
covers 0.75 of its own span reads the span as one range
(`DEFAULT_LOG_COVERAGE_THRESHOLD`, log_fetcher.rs:5034; applied at
log_fetcher.rs:9452-9464), with the ratio taken over the runs the gap
already bridged (`bridged_run_bytes`, log_fetcher.rs:9763-9777).

**The columns a statement reads.** Every column selection resolves to
`ts` and `stream_ref` whatever the statement names
(crates/ravel-logseg/src/columns.rs:186-190). The measured statements
project `ts`, `service.name`, `severity_text` and `body`
(benchmarks/searchbench/ravel/queries.sql:160-175); `service.name` comes
from the stream directory through `stream_ref`. So they read four stored
columns: `ts` (0), `stream_ref` (2), `severity_text` (4) and `body` (5)
(crates/ravel-logseg/src/record.rs:18-27). Q69 also reads `severity_num`
(3) for its comparison, five in all. The first projected chunk is `ts` and
the last is `body`, so a row-group unit's one GET carries columns 0 to 5
of its group, the unprojected `observed_ts` chunk included, and leaves
out columns 6 and up.

### The measurement

Issue #5173, comment 7718192079. Run `s0t-20261214T233733Z`, binary at
`67b4ea691`, one m8gd.4xlarge reading S3 in us-east-1, adapter flags
`--cache-max-bytes 1073741824 --cache-admit tail --decoded-cache-max-bytes
0` plus `--mode query`, default fetch policy (`cost-based`, request cost
6,300,000 bytes). The tenant holds 395 L1 objects, 13,614,109,271 bytes,
122,269 blocks of up to 8,192 rows and 4,019 row groups; its timestamps
span 1,764 s and its objects are sorted by stream. All eight statements
are `ORDER BY ts DESC LIMIT 100` with a window that contains every
segment (queries.sql:160-175). Second cold try of each:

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
  The 227 are a mix of the two: `ravel_store_get_unverified_total` reads
  149 for the try, the whole-object reads the adapter split, and the
  other 78 were one request each: a whole object at or under the split
  bound, or one caller-sized run of an object above the 64 MiB fetch-run
  bound (crates/ravel-query/src/config.rs:401), which is read as more
  than one run. `segmentsSkippedByThreshold` reads 190 for the try, so
  the scan opened 205 of the 395 objects and the segment-span skip
  already keeps 190 closed on this tenant (issue #5173, comment
  7720947206).
- Q69, Q70, Q71 and Q75 are `has_word` statements on the planned route:
  288 plan GETs and 0.37 GB, then 1.8 to 4.8 GB in the scan phase to
  decode 97 to 304 blocks.
- Q68, Q72 and Q73 name one `service.name`. The adapter declares a
  `service.name` key index, and ADR-5087 records Q73 and Q76 reading
  KEY_IDX (lines 277-279 of that ADR's file); Q76 is Q68's filter with no
  `ORDER BY` (queries.sql:176-177). Inferred from that for Q68 and Q72,
  recorded for Q73: these three take the KEY_IDX route, where a planned
  object's units hold only the blocks the key is in.
- Q68, Q69, Q72 and Q73 keep a `FilterExec` above the scan: an equality
  on `service.name` and a comparison on `severity_num` are pushed down as
  `Inexact` (crates/ravel-sql/src/logs_pushdown.rs:474-517). That filter
  hands rows to the sort a batch at a time.
- The scan decodes about 1.7 times the blocks the final threshold needs
  (Q74: 370 to 441 decoded against 234), because the threshold tightens as
  the scan goes.
- Candidate blocks sit about one per row group (231 blocks in 229 groups
  for Q69). A candidate block is one stream's tail.
- The stored page bytes of `body`, `ts` and `severity_text` are 5.242,
  2.492 and 0.086 GB over the tenant, 7.82 GB together. That figure
  leaves out `stream_ref`, which every statement reads, and
  `severity_num`, which Q69 reads; neither column's size is among this
  ADR's inputs. Derived: 7.82 GB / 4,019 groups = 1.946 MB per row group
  for the three columns, 7.82 GB / 122,269 blocks = 63,957 bytes per
  block, and 13,614,109,271 / 4,019 = 3.387 MB for a whole row group. A
  row-group unit's one GET (columns 0 to 5) is between the two: more
  than 1.946 MB and less than 3.387 MB on average.
- Derived: fetching the row groups that hold a decoded block is 1,778
  blocks x 1.946 MB = 3.46 GB over the eight statements, against 24.01 GB
  today (the wire column summed), about 7 times less. The decoded blocks
  alone are 1,778 x 63,957 bytes = 0.114 GB, about 200 times less.
- With `--cache-admit tail` the tail sections of the 288 objects above the
  plan bound are in the read cache after warm-up. The other 107 are at or
  under the bound; there are more of them than partitions, so they are
  not planned and each is one whole-object unit. Derived: at most 107 x
  18,900,000 bytes = 2.02 GB. Their real total size is not among this
  ADR's inputs, and neither is the number of them each statement read.
- A `LIMIT` with no `ORDER BY` stops early and is not affected: 7 GETs and
  0.05 GB for that shape on the same tenant.

Derived, and used for the wall bands: an ordinary least-squares fit of
the wall column on the wire and GET columns over the eight rows gives wall
= 0.25 s + 0.666 s per GB - 0.000012 s per GET, with residuals of at most
0.23 s. The request term is zero within the fit's noise. On this box, at
these request counts (218 to 2,126 per statement, each a megabyte or
more), the wall time of these statements is their wire bytes. By the same
fit one whole row group, 3.387 MB, is 2.3 ms of wall.

### Where the tree differs from the issue's trace

Nothing in the trace is contradicted at `ec16c82`. Five things it does not
say shape the design.

1. **"ADR-2677 decision 6" is a name the code uses, not a decision the ADR
   states.** ADR-2677's decision 6 is a table of three offline
   measurements (lines 266-277 of that ADR's file under docs/adrs/). The
   ordered block skip is task T7 of its Plan, issue #2694 (lines 481,
   500-504). The rule itself (which filter shapes bound `ts`,
   the strict comparison, the visit order, the descending case of issue
   #5067) is written down only in code comments (threshold.rs:6-34,
   mod.rs:25-39), in ADR-0102's #3080 text
   (docs/adrs/0102-intra-segment-scan-partitioning-and-spill-policy.md:
   784-795) and in docs/query-engine.md:820-846.
2. **The planned route already publishes one row group per unit under a
   descending TopK** (plan.rs:1594-1600, issue #5067), and the ranged read
   already keeps that unit to one fenced run. What is missing is a bound
   on the unit: the take tests the segment's span, which on a tenant
   sorted by stream covers the whole window for most objects.
3. **There is one heap.** Ravel plans with `repartition_sorts` off
   (crates/ravel-sql/src/session.rs:682), so the TopK is one sort over a
   coalesce of the scan's partitions, and a scan with an active TopK
   threshold gets no per-partition TopK
   (crates/ravel-sql/src/logs_scan/partition_topk.rs:11-13, 96-101). Every
   partition reads the same filter.
4. **The fast path already turns its prefetch off under a confirmed TopK**
   (mod.rs:3958-3968), because a prefetch opens a segment before the
   threshold that could skip it is read.
5. **Units without per-block bounds exist on the planned route.** An
   unplanned object, KEY_IDX-probed or not, is keyed by the raw catalog
   bound with no test for an inverted span (plan.rs:1550-1562), while a
   row group with an absent or inverted block bound is keyed `i64::MAX`
   or `i64::MIN` (plan.rs:1488-1511) and `TsBound::excludes` never
   excludes an inverted pair (threshold.rs:82-88). The three conventions
   agree only while the key orders units and decides nothing.

### What the review changed

The first draft of this ADR made the unit one block, read by a new
block-exact mode, taken from a shared queue that closed when the bound
excluded its head. The review accepted the direction and refused the
tasks as written. Its findings are closed in the sections below; the
decision they forced is the staging.

- The measurement says a row-group unit removes about 7 times the bytes
  and a block unit about 200 times. But the draft's own bands put the
  scan phases of its design at no more than 0.26 GB of a 3.06 GB cold
  try, the rest being plan reads that neither unit removes. Most of the
  saving is in the first factor of 7.
- A row-group unit needs no queue of blocks, no closing rule and no new
  read mode. It removes a fetch on the same test the scan already applies
  after the fetch, one unit at a time, with no ordering argument.
- The block queue carried the two findings that could change answers (a
  close over entries with no bounds, and widened units taking blocks
  twice), a route regression, and a request count that rose several
  times over in a regime where no cost of a small GET is measured.

## Decision

The decisions are numbered as the issue asks them. Each of decisions 1 to
6 states stage A in full. Stage B follows them as a deferred stage.
Decision 5 lists the earlier decisions stage A changes and points at
their texts below; decisions 7, 8 and 9 are the band, other-ADR and task
sections of this ADR.

**Stage A in one paragraph.** A unit of the planned route carries the
pair of `ts` values that bound its own blocks, and a partition that takes
a unit tests the TopK's current bound against that pair before it opens
the unit. A unit the bound excludes is not fetched. The units, their
order, their owners and the read that fetches one are today's. Two route
rules make the test reachable where it pays: a statement the fast path
takes today moves to the planned route when the catalog's spans do not
already separate its objects, and an object at or under the plan bound
stays one whole-object unit at every partition count.

Throughout, **the threshold route** means a logs scan for which both
hold:

- its TopK on `ts` is confirmed (`active_topk`,
  crates/ravel-sql/src/logs_scan/mod.rs:2505-2507; confirmation at
  threshold.rs:246-256 and 283-324);
- a read cache is wired (`stripe_blocks`, mod.rs:2654), the gate the
  global row-group order already uses (plan.rs:1137).

`P` is the scan's partition count. The server derives its fetch
concurrency as two per core, 32 on a 16-core host
(services/ravel-server/src/config.rs:5862-5870, 6712-6713), and the
adapter sets no partition flag (benchmarks/searchbench/ravel/start:36-39);
`P` = 32 on the measured box is predicted from that, and T6 reads it off
the run before it applies a band.

```mermaid
flowchart TD
  R["resolve: catalog snapshot"] --> F{"fast path conditions hold,<br/>some object is above the plan bound,<br/>and more than P catalog spans overlap?"}
  F -->|"no: spans separate the objects"| FP["fast path as today:<br/>whole objects in visit order,<br/>segment-span skip"]
  F -->|"yes, or the statement is planned today"| PL["plan pass, as today: tail sections of<br/>every object above the plan bound"]
  PL --> Q["one shared queue, today's order:<br/>row-group units with their ts pair,<br/>unplanned objects with their catalog span"]
  Q --> T{"a partition takes a unit:<br/>does the current bound<br/>exclude the unit's pair?"}
  T -->|"yes"| S["not fetched: counted as skipped<br/>before fetch, rows counted as consumed"]
  T -->|"no, or no bound, or no pair"| B["fetch the unit with today's read:<br/>one fenced run per row group"]
  B --> D["before each decode: read the bound again,<br/>skip or decode (unchanged)"]
  D --> H["rows reach the one TopK heap,<br/>which publishes a tighter bound"]
  H --> T
  S --> T
```

### 1. The unit of fetch is today's unit, and it carries its own bound

Stage A adds no unit and resizes none.

- **Descending.** A unit is one surviving row group of one planned
  segment (`global_runs`, plan.rs:1604-1641).
- **Ascending.** A unit is a run of row groups of one segment, as the
  deal merges them today (the same function, its ascending arm). The
  pair below is taken over the whole run. A run of several groups is
  excluded only when every group in it is, so an ascending scan saves
  less than a descending one; open question 5 measures it.
- **An object at or under the plan bound** is one unplanned unit, read
  whole once.

Every unit carries a **pair**, the two values the exclusion test reads
for it. The table is the whole definition; there is no other kind of
unit on the threshold route (`PlanCounts::units` returns the global runs
whenever a global order exists, plan.rs:1237-1239).

| kind of unit | where it is published | the pair the test reads | when it carries no pair |
|---|---|---|---|
| planned run of row groups (`UnitBlocks::Groups`) | plan.rs:1308-1320 | the least SKIP_IDX level-0 `min_ts` and the greatest `max_ts` over the blocks the unit owns (its `indices`: the survivors, or the KEY_IDX probe's subset of them) | any block it owns has no level-0 entry, or an entry with `min_ts > max_ts` |
| unplanned object at or under the plan bound (`UnitBlocks::Unplanned`) | plan.rs:1292-1305 | the catalog span, `min_event_ts_ns` and `max_event_ts_ns`, as today | never; an inverted span is a pair the test never excludes |
| unplanned object the KEY_IDX probe left (plan.rs:962-966) | plan.rs:1292-1305 | the catalog span, as today | never; as above |
| whole segment on the fast path (off the threshold route) | mod.rs:3872-3880 | the catalog span, as today | never; as above |

The test is `TsBound::excludes(min, max)` (threshold.rs:82-88) on that
pair and nothing else. **A unit with no pair is never excluded before
its fetch.** An inverted pair is never excluded either, by the `min <=
max` clause of the test itself. The pair is not the sort key: a row group
with an unbounded block sorts by `i64::MAX` or `i64::MIN`
(plan.rs:1488-1511), and those sentinels are never handed to the test.
The plan computes each row group's pair where it computes the group's
keys (plan.rs:184-193), because the directories may be released before
the scan runs, and a run's pair is folded from its groups' pairs when the
run is published (plan.rs:1308-1320).

**Why the pair is taken over the blocks the unit owns.** A block the plan
pruned is not read by the unit, so its bounds say nothing about the rows
the unit can deliver. On the KEY_IDX route a unit's blocks are the key's
blocks, and a pair over the whole row group would keep a unit whose only
recent block belongs to another service.

**The read.** A unit that is not excluded is opened as today: the subset
open with `OwnedBlocks`, coalesced at the policy's gap, fenced at the
other units' pages, with the size and coverage crossovers as they stand
(Context, "What a planned unit costs today"). Stage A adds no read mode,
no gap constant and no latch.

**Objects at or under the plan bound.** On the threshold route such an
object is one unplanned unit at every partition count:
`skips_sub_bound_plans` (plan.rs:596-616) answers yes whatever the count
of such objects. Three reasons.

- A row-group unit of such an object reads the whole object
  (log_fetcher.rs:8583-8611). Under `--cache-admit tail` that read is not
  admitted, so several units of one object read it several times unless a
  carried copy is held (the carry is bounded to `P` objects,
  plan.rs:985-1003). One unit reads it once.
- Its per-block bounds would cost a plan read, and for an object every
  block of which survives they add nothing: the union of all blocks'
  bounds is the catalog span.
- Planning it today reads it whole in the plan phase, before any
  threshold exists (decision 2, "What is read before a threshold
  exists").

The partition-count rule exists so that few unplanned objects do not
leave partitions idle. Under a confirmed TopK every partition takes from
one shared queue, so an unplanned unit idles nobody. Off the threshold
route the rule stands.

**Request counts and wire bytes of the candidate units, scan phase,
predicted.** The block and group counts are the Context table's; bytes
are the derived tenant averages (63,957 bytes per block for three
columns; 1.946 MB of three columns and 3.387 MB whole per row group).

| unit and read | Q69 GETs | Q69 wire | Q74 GETs | Q74 wire |
|---|---|---|---|---|
| today, measured (whole statement) | 2,126 | 5.16 GB | 772 | 7.26 GB |
| stage A: row group, today's read, groups holding a needed block | 229 | 229 x 1.946 = 446 MB to 229 x 3.387 = 776 MB | 232 | 451 MB to 786 MB |
| stage B: one block, today's read (one fenced run) | 231 | 14.8 MB to 782 MB | 234 | 15.0 MB to 793 MB |
| stage B: one block, 64 KiB gap, at 4 ranges (5 for Q69) | 231 x 5 = 1,155 | above 14.8 MB | 234 x 4 = 936 | above 15.0 MB |

The last row's byte figures are lower bounds because 63,957 bytes leaves
out `stream_ref` (and `severity_num` for Q69). Its range counts are one
per stored column read; the hard bound is three extents per column
(two pages and a dictionary page, page_dir.rs:37-40, 115-117), 12 per
block and 15 for Q69.

### 2. How the bound reaches the fetch

**At the take.** `OwnedSeg` (plan.rs:1645-1688) gains the unit's pair.
The take at scan.rs:2225-2231 tests that pair in place of the segment's
span. For an unplanned unit the pair is the span, so that unit's test is
today's test. A unit the bound excludes is counted and its rows are
counted as consumed, as the segment skip does today.

**Where the pairs come from.** SKIP_IDX level 0 stores `record_count`,
`min_ts` and `max_ts` per block
(crates/ravel-logseg/src/skip_index.rs:36-46) in a tail section, outside
BLOCKS (docs/log-segment-format.md:127-160). The plan already reads it
for its row-group keys (plan.rs:184-193). No read is added.

**Order.** Today's (`global_order`, plan.rs:1541-1586). In stage A
**order carries no correctness**: every unit is tested on its own pair
when it is taken, the queue never closes, and a unit that is not
excluded is fetched by whichever partition took it. Order decides only
how soon the bound tightens. The scan ends when the queue is empty, each
unit having been fetched or individually excluded.

**Which statements leave the fast path.** `whole_segment_fast_path`
(mod.rs:3255-3282) refuses with a new `FastPathRejection::TopKThreshold`
when all of these hold, tested after its four existing reasons
(mod.rs:3259-3280) so the counter names exactly the statements this ADR
moves:

- the scan is on the threshold route;
- at least one relevant segment is one the plan pass plans
  (`plans_segment`, log_fetcher.rs:2033-2035);
- **the catalog's spans do not separate the objects**: more than `P`
  relevant segments have spans that share an instant. Call that count
  the overlap depth `D`: the greatest number of relevant segments whose
  inclusive spans `[min_event_ts_ns, max_event_ts_ns]` contain one
  common `ts`. The function already walks every relevant segment's span
  with no I/O; `D` is one sort of the span ends.

Otherwise the statement keeps the fast path, its visit order
(`topk_visit_order`, threshold.rs:352-365) and its segment-span skip.

**Why `D` against `P`.** On the fast path each partition opens its first
object before any bound exists, so `P` objects are opened whatever the
spans are. Once the heap holds `k` rows the span skip closes every
object whose span lies wholly beyond the bound, and at most `D` spans
contain any one bound. With `D <= P` the fast path therefore opens about
`P` to `2 x P` objects however many the window holds, and pays no plan
read. The planned route pays one probe per planned object in the window
before its first row. On a tenant of `N` time-disjoint objects that is
`N` probes against at most `2 x P` opens, and it is worst where `N` is
largest. With `D > P` the span skip cannot do the separating (on the
measured tenant Q74 opened 205 objects) and the per-unit pairs can.

**Predicted GETs on a tenant with time-disjoint objects** (`D` = 1), for
a statement the fast path takes, at `P` = 32 and any `N` of at least 32:
0 plan GETs and 32 to 64 objects opened, where the route of the first
draft issued at least `N` plan GETs first. An object above 8 MiB read
whole is `ceil(size / 8 MiB)` HTTP requests (s3.rs:2505-2530): at this
tenant's mean of 34.5 MB, 5 each, 160 to 320 HTTP GETs, plus the one
resolve GET. No such tenant is measured; T3 pins the fixture's figure
(64 objects, 4 partitions: no plan GET, at most 8 objects touched) and
open question 4 names the measurement.

**The fetch policy.** Stage A adds no read, so every read on the route
is priced by the resolved policy as it is today, an explicit
`--logs-request-cost-bytes` included. That flag sets the gap and, with no
cost-based break-even, the size crossover at five request costs
(config.rs:664-690, 695-703; log_fetcher.rs:6858-6885), and through
`plan_whole_object_bound()` (log_fetcher.rs:2013-2016) which objects are
planned. Under `request-minimal`, or an explicit cost that saturates
routing, `block_range_threshold` is `u64::MAX` (config.rs:686-694), no
object is planned, the second condition above fails, and the statement
keeps the fast path. The route honours the knob because it has nothing
of its own to price.

**Depth.** One unit in flight per partition, so at most `P` fetches are
outstanding. The planned route has no prefetch, and the fast path's
share stays 1 under a TopK (mod.rs:3958-3968).

**Tightening across partitions.** There is one heap and one filter
(Context, point 3). Every partition reads the bound when it takes and
again before each decode (scan.rs:2432-2436 and 1588-1598, unchanged), so
a row any partition delivers tightens every partition's next take. No
per-partition bound exists and none is added.

**What is read before a threshold exists.** In order:

1. The catalog resolve.
2. The plan pass, complete, for every relevant object above the plan
   bound. Every partition waits for it (plan.rs:788-790). A statement on
   the route takes one of these branches per object:
   - *directory-only* (`plan_segment_fast`, log_fetcher.rs:2686-2702): no
     block predicate and a window that contains the object. This is the
     branch of a statement moved off the fast path with no predicate or
     with only a body regex, whose `BodyMatch` arm is stripped from the
     plan's query (`plan_pass_query`, plan.rs:105-122);
   - *skip-decidable* (log_fetcher.rs:2728-2732): numeric prune arms, a
     content list of `Contains` arms only, or both together
     (`plan_contains_only_decidable`, log_fetcher.rs:394-411). A moved
     statement with a body `LIKE` takes it;
   - *keyed tail* (`plan_segment_keyed`, log_fetcher.rs:3003-3019, 3083-
     3099): `has_word`, numeric, attribute-equality, stream-attribute or
     KEY_IDX arms. Q68 to Q73 and Q75 take it today.

   None of the three reads a BLOCKS byte beyond what a suffix probe
   overlaps.
3. **The whole-object fallback** (log_fetcher.rs:2806-2835) reads BLOCKS
   in the plan phase. A statement on the route can reach it three ways.
   - *An object at or under the plan bound that the scan plans.* Today
     that happens when the scan holds fewer such objects than partitions
     (plan.rs:596-616): up to `P - 1` objects of up to 18,900,000 bytes,
     586 MB at `P` = 32, read before any bound exists. Stage A removes
     this case on the route: decision 1 leaves such an object unplanned
     at every count, so it is read only if its span survives the bound.
   - *An object whose catalog span is inverted* (the guards at
     log_fetcher.rs:2687-2688, 2728-2729 and 3093-3099). The code calls
     it structurally unreachable. Stage A leaves it: the object is
     planned whole and its units carry pairs from its real block bounds.
   - *A plan query with a content arm no tail section decides*: an
     equality on `body`, or a `Contains` beside another kind of arm
     (`plan_from_tail_sections`, log_fetcher.rs:476-507;
     `plan_contains_only_decidable`, log_fetcher.rs:394-410). Such a
     statement is on the planned route today and reads every object
     above the bound whole in its plan. Stage A changes none of its plan
     reads; its units still skip. It is counted (`plan_full_reads`, the
     plan entry's `wholeObjectWireBytes`) and the shape rule of
     decision 6 lists it.

   A statement stage A moves off the fast path reaches none of the
   three: its window contains every relevant object with an ordered span
   (mod.rs:3271-3276), its content arms are `Contains` and `BodyMatch`
   only (mod.rs:1694-1708), and no object at or under the bound is
   planned. So a moved statement's plan reads no BLOCKS byte.
4. The first units. Each of `P` partitions takes one before any row has
   reached the heap, newest first. Unplanned objects sort by their
   catalog bound, which on a tenant whose objects span the window puts
   them at the head of the queue: they are read whole unless their span
   is excluded, as today.

The bound forms only once `k` rows (`k` plus the offset under `LIMIT k
OFFSET m`) have passed every operator between the scan and the sort. A
`FilterExec` above the scan, which Q68, Q69, Q72 and Q73 keep, holds its
rows until it has a batch
(crates/ravel-sql/tests/logs_topk_threshold_skip.rs:33-40). A row-group
unit on the measured tenant holds about 30.4 x 8,192 = 249,000 rows, so
one unit fills an 8,192-row batch when 3.3% of its rows pass the filter.
Today's scan already runs under that delay with these units, and the
bands below are built from what it decoded.

**What this does not bound.** Fetches issued before a bound tightens are
not recalled. A unit taken under a loose bound is fetched whole; if the
bound then excludes all of its blocks they are skipped before decode, as
today, and the unit was fetched for nothing. Decision 6 counts those
units and the band table allows `2 x P` of them.

### 3. Exactness

The answer is the answer the same statement gives with the route off, for
every `k`, offset, direction and partition count, in the sense SQL fixes
it: see "Ties at the cut" below.

**Invariant.** A unit is left unfetched only when `TsBound::excludes(min,
max)` holds for a bound read from the confirmed TopK filter, where `min`
and `max` are that unit's pair as decision 1's table defines it. Each
clause is upheld by code that exists today:

- **A pair covers every row its unit can deliver.** A block's stored
  bounds cover every row of the block, a late-arriving row included
  (pruning soundness, docs/log-segment-format.md:1875-1881), a planned
  unit delivers rows only from the blocks it owns, and its pair is the
  union of their bounds. A segment's catalog span covers every row of
  the segment (threshold.rs:349-351); the window prune already depends
  on that (`ts_range_relevant`, log_fetcher.rs:2037-2048).
- **The comparison is strict, and an inverted or missing pair proves
  nothing** (threshold.rs:82-88; decision 1). A unit whose pair equals
  the threshold is fetched, so a row that ties on `ts` and wins on a
  later key is seen. `DESC` reads the pair's maximum against a floor,
  `ASC` its minimum against a ceiling.
- **The bound is never tighter than the filter** (`ts_ceiling`,
  `ts_floor`, threshold.rs:156-225): a shape they do not recognise bounds
  nothing.
- **The filter is a TopK's, in the direction read** (`ConfirmTopKThreshold`
  and `confirmed_direction`, threshold.rs:246-324). `ASC NULLS FIRST` is
  not confirmed and `DESC NULLS FIRST` only over a non-nullable `ts`.
- **An exclusion is final, and that needs only a valid bound, not a
  monotone filter.** A bound is valid when the heap already holds `k`
  rows that beat every row the bound excludes. A heap's worst row only
  improves, so a row some valid bound excluded is in no later heap and
  not in the answer, whatever the filter publishes afterwards. The
  comment at threshold.rs:9-11 says the filter is `lit(true)` until the
  heap is full and only tightens after; stage A needs the first half and
  validity, which the post-fetch skip needs today. Neither is pinned by a
  test against DataFusion's own sort ("What the review could not
  determine", item 1); T1 adds that test.

What follows from it:

- **Order and unit size carry no correctness.** Stage A has no rule that
  reads the queue's order: no close, no stop, no "everything behind the
  head". A unit that is not excluded at its own take is fetched and its
  blocks pass the unchanged per-block test before decode.
- **Every block is decoded at most once.** A unit has one owner, the
  partition that took it from the queue (plan.rs:1365-1367), and stage A
  changes neither the units nor the take. A skipped unit is dropped, not
  returned to the queue.
- **Fewer than `k` matching rows.** The filter never leaves `lit(true)`,
  `topk_bound` is `None`, nothing is excluded, and every unit is fetched
  as today.
- **`LIMIT k OFFSET m`.** The sort keeps `k + m` rows and the filter
  bounds nothing until it holds them. No rule here reads `k`.
- **A window that covers part of a segment.** The plan's survivors are
  the blocks the window and the block predicates admit
  (log_fetcher.rs:9289); the reader still tests each row against the
  window.
- **A late-materialized statement.** Its phase-1 scan carries the TopK's
  filter (crates/ravel-sql/src/late_materialization.rs:406-410) and takes
  the same units through the same test. A phase-1 scan addresses a block
  by its position in the survivor list (scan.rs:1186-1220), which the
  plan defines and a skipped unit does not shift.
- **The moved statements.** A statement that leaves the fast path runs
  the planned route its shape already runs when the fast path refuses it
  for another reason, such as fewer segments than partitions
  (mod.rs:3277-3279): the plan query drops the `BodyMatch` arm
  (plan.rs:105-122) and the reader still evaluates it per row.
- **An object at or under the plan bound** is opened by
  `open_segment_whole` (scan.rs:279-299), the open it gets today when
  such objects fill the partitions.
- **Erasure.** A pending erasure removes rows after decode and never adds
  one, so it cannot make an excluded unit needed.

**Ties at the cut.** When several matching rows tie on `ts` at the `k`-th
position and the statement has no further sort key, SQL does not say
which of them are returned, and two exact scans may return different
ones. The existing differential test selects `ts` alone for that reason
(threshold.rs:1150-1153). So "the same rows" is false there, and every
comparison this ADR asks for is tie-aware: the two answers hold the same
multiset of `ts` values, and they hold the same row for every `ts` value
that is unique among the statement's matching rows. With a second sort
key that makes the order total, the rows are equal outright.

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
- The `request-minimal` policy, and an explicit request cost that
  saturates routing: every read stays one whole-object GET and a
  fast-path statement keeps the fast path.
- A fast-path statement on a tenant whose catalog spans separate its
  objects (`D <= P`), or with no object above the plan bound.
- The units, their order and their owners; the plan bound; the plan
  reads of every statement that is planned today; the subset open, the
  three crossovers and the policy's gap.
- The post-fetch skip (`skip_excluded_blocks`), ADR-0774's two phases,
  the L0 chunk-run cap (`chunk_run_cap`, log_fetcher.rs:10840-10845), the
  etag pin and per-page checksums.
- `--cache-admit tail` admission (ADR-5087 decision 1).
- Every persistent format. SKIP_IDX already carries the bounds.

### 5. Earlier decisions this changes

Stage A changes four, and each change is small.

- **ADR-2677**: the partition-count text of decision 2 (on the threshold
  route an object at or under the plan bound is unplanned at every
  count), and Plan task T7, which the code cites as "decision 6" (this
  ADR specifies the skip from here on).
- **ADR-0102**: the #3080 text (a take tests the unit's own pair) and the
  #693 part 3 text (the fast path's new refusal).
- **ADR-5087**: decision 4 (which bytes of a statement that skipped units
  the leak check compares).
- **ADR-4991**: the LIMIT leak-check text gets a pointer to that. No band
  it sets is widened.

"Changes to other ADRs" below gives each text and the task that applies
it. Stage A changes nothing in ADR-5009, ADR-2414, ADR-0904, ADR-0996 or
ADR-0774. Stage B would change the first four; the stage B section says
how.

### 6. Cost reporting

- **Phase.** No read is added and no read changes phase. A plan read is
  charged to `plan` (`plan_fetcher`, scan.rs:35-39), a unit's read to
  `scan` (`QueryPhase::Scan`,
  crates/ravel-query/src/phase_accounting.rs:61-80) as
  `ExtentClass::Data` (log_fetcher.rs:9835).
- **The existing counter that shows the threshold applied before a
  fetch** is `segmentsSkippedByThreshold`: units never opened, of every
  kind (mod.rs:1933-1941, crates/ravel-sql/src/stats_json.rs:299). On the
  measured run the work shows in the other counter,
  `blocksSkippedByThreshold` (after the fetch, 2,851 to 57,153 per
  statement). After stage A the first rises and the second falls to the
  blocks of fetched units that the bound excluded before their decode.
- **New counters**, under `stats.pruning`:
  - `blocksSkippedBeforeFetch`: the owned blocks of planned units
    skipped at the take;
  - `thresholdUnitsFetched`: planned units opened under a confirmed
    TopK;
  - `thresholdUnitsDecoded`: of those, the units with at least one block
    decoded. The difference is the units fetched for nothing;
  - `unplannedSegmentsOpened`: the existing scan metric (mod.rs:1942-
    1945), which the stats do not carry today.
- **New byte figures**, on the `scan` entry, each inside that entry's
  `s3GetWireBytes` and `s3GetRequests`: `thresholdUnitWireBytes` with
  `thresholdUnitGetRequests`, and `unplannedWireBytes` with
  `unplannedGetRequests`. Each counts wire bytes as transferred by the
  GETs the named kind of open issued, bridged holes included, cache-served
  bytes excluded, retries counted as today. Without the split a statement's
  scan bytes cannot be told apart from the whole objects stage A leaves
  alone.
- **The route decision is visible.** A scan metric beside the four
  existing rejection names (mod.rs:1744-1755),
  `fast_path_rejected_topk_threshold`, and the overlap depth `D` on the
  scan's explain line whenever the scan has a confirmed TopK and a read
  cache, so a statement that kept the fast path says why.
- **Plan-shape rule**, for a scan whose explain line shows
  `topk_threshold=ts DESC` or `ASC` and a read cache. Each budget is
  stated against what the statement itself reports:
  - `thresholdUnitsFetched - thresholdUnitsDecoded <= 2 x P`: at most
    two units per partition were fetched and then wholly excluded;
  - under `DESC`, `thresholdUnitGetRequests <= 2 x
    thresholdUnitsFetched`: a row-group unit is one fenced run, plus one
    spare for a tail section its carry did not hold. An `ASC` run of
    several groups is outside this budget and is listed;
  - under `DESC`, `thresholdUnitWireBytes <= thresholdUnitsFetched x`
    the largest row group of the tenant, which T5 reads from the
    footprint: a unit is one row group and its run stays inside it. Two
    cases are outside this budget and are listed, not failed. An `ASC`
    unit is a run of several row groups and may read that many. And a
    unit that owns every surviving row group of its object may take the
    coverage crossover, which decision 1 keeps, and read the object
    whole (log_fetcher.rs:9460-9464);
  - the plan entry's `wholeObjectWireBytes` is 0. A statement that fails
    this took the whole-object fallback of decision 2 and is listed by
    name, with its `plan_full_reads`.

  A statement missing any key the rule reads fails it.

### Stage B: a queue of blocks and a block-exact read (deferred, not decided here)

(Not started: see the open question 1 amendment below.)

This is the first draft's design, kept as the next stage with the
review's findings folded in. **Nothing in this section is decided, and no
task below builds any of it.** It is decided, or dropped, by a later ADR
after two measurements: stage A's re-measure (T6) and the cost of a small
ranged GET on the box (open question 1).

**What it would add over stage A.**

- A unit of one block: the projected pages of that block and the
  dictionary pages of the chunks they sit in (`projected_page_ranges`,
  page_dir.rs:717-753).
- One shared queue with an entry per surviving block, sorted by the
  value the test reads, which may close when the bound excludes its
  head.
- A read that does not bridge a block's pages across the rest of its row
  group. Today's read of a one-block unit is already one fenced run
  inside the block's row group (Context), so "one block, policy gap,
  fenced" needs no new mode; a block-exact mode (a 64 KiB gap, no size
  crossover, coverage taken over that gap's runs) is needed only to drop
  the bytes between a block's pages.
- A plan bound lowered to 512 KiB, so objects at or under 18,900,000
  bytes get block entries too.

**What the review requires of it before it can be decided.** These are
conditions on a later ADR, recorded here so the work is not lost.

1. *Every kind of queue entry is defined, with its pair, and a close
   never passes an entry that has none.* A block entry reads its level-0
   `min_ts` and `max_ts`. A block with an absent or inverted entry, an
   unplanned object, and a KEY_IDX-probed object each need a stated pair
   or a stated "none", exactly as decision 1's table does for units. An
   entry with no pair, or an inverted one, sorts ahead of every entry
   that has one in both directions and is never excluded; the sort key
   of every other entry is the one value the test reads for it
   (today's unplanned key is the raw catalog bound, plan.rs:1550-1562,
   which is not that value when the span is inverted). Only then is "the
   bound excludes the head, so it excludes everything behind it" true.
   Order carries correctness in stage B, where it carries none in
   stage A, and the text must say so in one place.
2. *The unit a take reads follows what the take holds, with no latch.* A
   rule that widens after a fixed number of single-block takes and then
   stays widened would misfire on Q68, Q69, Q72 and Q73: their
   `FilterExec` releases rows a batch at a time
   (logs_pushdown.rs:474-517), a single 8,192-row block seldom fills a
   batch, so the count runs out before the bound forms and the scan
   reads row groups from then on. A single block is read as a single
   block whenever it is taken.
3. *A unit of several blocks under an existing bound is specified and
   tested*: it removes entries that are not at the head, and a block
   taken twice would put a duplicate row in the top `k`. The acceptance
   fixture must tell the unit rules apart, which the eight-segment,
   six-block fixture of
   crates/ravel-sql/tests/logs_topk_threshold_skip.rs:14-28 cannot. The
   property test must model the multi-block take.
4. *The read of a block of a small object is stated.* With the size
   crossover in place every unit of an object at or under 18,900,000
   bytes reads the object whole, uncached under `--cache-admit tail`
   (log_fetcher.rs:8583-8611). The first draft's "3.3% more bytes" was
   false for the 107 objects it newly planned.
5. *Every figure uses the real column count.* A scan reads `ts` and
   `stream_ref` always (columns.rs:186-190), so the eight statements read
   4 stored columns and Q69 reads 5, not 3 and 4. A block is at most 3
   extents per column: 12 ranges, 15 for Q69. Predicted typical: one per
   column, 4 and 5. The bridged-byte budget of a block-exact unit is
   `(3 x c - 1) x 65,536` bytes.
6. *Each statement's band is derived from its own baseline*, as the
   stage A bands below are.
7. *Its changes to other ADRs are listed in full*: ADR-5009 decision 1
   and the first item of its 2026-12-13 text
   (docs/adrs/5009-has-word-reads-what-it-needs.md:80-83, 204-206), which
   limit the tail plan to objects above the whole-object bound; ADR-2414
   A1 to A3; ADR-0904 decision 3 and ADR-0996 decision 2, because a
   block-exact read is not priced by the request cost; ADR-5087
   decision 1 for the newly planned tails.

**Its request cost, restated with the real column count.** The first
draft's bands summed to at most 2,004 blocks over the eight statements.
At 4 ranges and one spare per block (6 for Q69's 5 columns, 295 blocks)
the scan phases are at most 1,709 x 5 + 295 x 6 = 10,315 GETs, and with
the draft's resolve and plan figures (4,152 together) at most 14,467 HTTP
GETs against 7,986 today. At S3's list price of 0.0004 USD per 1,000
GETs that is 0.0058 USD per pass of the eight against 0.0032 USD today,
for scan bytes predicted to fall from stage A's level to about 0.26 GB.

**Which stage A figures would justify it.**

- *For.* On the hot try, which the kit judges, `thresholdUnitWireBytes`
  is the larger part of the statement's wire bytes on at least four of
  the eight statements, and open question 1 finds that the extra small
  GETs of a block cost less wall than the bytes they remove. By the
  Context fit a whole row group is 2.3 ms of wall, so a block's three or
  four extra ranges must together cost less than that at the box's
  concurrency.
- *Against, and pointing elsewhere.* `unplannedWireBytes` is the larger
  part: then the next step is the plan bound and the read of a small
  object, which is item 4 above and needs no block queue. Or the plan
  entry is the larger part: then no unit of any size helps.
- *Against.* `thresholdUnitsFetched` sits near the units that hold a
  needed block and the statements' walls are within the fit's 0.25 s
  intercept plus their plan time: the bytes left to remove are not worth
  a request count that rises several times over.

## Rejected alternatives

Figures are predicted from the Context table and its derived averages
unless they say measured.

**Unit of fetch (decision 1).**

- **One block per unit now, with its queue and read (stage B in one
  step).** This was the first draft. Rejected as the first step, not as
  a direction. It carried both answer-changing findings and the request
  rise, for bytes that are mostly not there to remove on a cold try: the
  draft banded its own scan phases at 0.26 GB of 3.06 GB. Its argument
  against the row group, "about 30 times the bytes that are needed",
  compares scan bytes alone. That holds on a hot try, where the plan is
  served from the cache, and for Q74, which has no BLOOM read. On a cold
  `has_word` statement the plan's 0.37 GB is paid under either unit.
- **Row-group units narrowed, at the take, to the blocks the bound does
  not exclude.** It needs no queue change. Rejected for stage A: before
  a bound exists nothing is excluded, and under a tight bound the
  candidates sit one per group, so the narrowed read is still one run
  from that block's `ts` page to its `body` page, anywhere from the
  block's own bytes to the group's columns 0 to 5. What it saves depends
  on the block-exact gap, which is stage B's question, and it would add a
  second place where a block is dropped before its fetch.
- **Plan the objects at or under the plan bound for their block
  bounds.** The first draft did, at 512 KiB. Rejected: each row-group
  unit of such an object reads the object whole and uncached
  (log_fetcher.rs:8583-8611), and where every block survives the blocks'
  bounds add nothing to the catalog span. It also moves ADR-5009's
  bound. One unplanned unit per object reads it at most once.
- **Keep the partition-count rule for those objects on the route.**
  Rejected: with fewer of them than partitions each is read whole in the
  plan phase, before any threshold, up to 586 MB at `P` = 32
  (decision 2).
- **Make an ascending unit one row group, as a descending one is.**
  Rejected for stage A: it changes the unit shape and the number of
  opens per segment for every ascending TopK, a second behaviour change
  with its own tests, and no ascending statement is measured. Open
  question 5 measures what the merged run costs.
- **Test both the segment's span and the unit's pair at the take.**
  Rejected: one pair per kind of unit keeps the definition a table. For
  a planned unit with bounds the pair lies inside the span, so the span
  test adds nothing; for one without, it would exclude on evidence the
  unit's own blocks do not give.

**How the bound reaches the fetch (decision 2).**

- **Refuse the fast path for every confirmed TopK with a cache.** The
  first draft did. Rejected: a statement with no block predicate, a body
  `LIKE` or a regex would plan every object in its window before its
  first row. On a tenant whose objects are disjoint in time the span
  skip opens about one object per partition today; the draft's route
  costs one probe per object, and it is worst where objects are many.
- **Plan lazily in visit order, and stop planning once the bound
  excludes the next object's span.** It would bound the plan reads on
  any tenant. Rejected for stage A. The plan pass is one shared pass
  every partition awaits (plan.rs:788-790) and the global order sorts
  the row groups of all segments together (plan.rs:1541-1586), so a lazy
  pass is a new shared structure, and its stop is an ordering argument
  of the kind stage A avoids. Where spans overlap deeply it cannot stop
  early; where they do not, the fast path already does what it would.
- **A static floor computed from the directories before the scan
  starts.** Sound only with no row predicate, so it helps none of the
  eight statements. It can be added later as a second source of the
  same bound.
- **A prefetch of the next units while the bound is loose.** Rejected: a
  prefetched unit is fetched before the bound that would skip it is
  read, which is the defect this ADR removes.
- **Recalling an in-flight fetch when the bound tightens.** Rejected for
  now: it needs cancellation through the fetch reservation and the
  store's permit queue. Decision 6 counts the units it would have saved.
- **A per-partition TopK under the scan to tighten sooner.** Rejected:
  the scan already feeds one heap (Context, point 3) and
  `partition_topk.rs:96-101` leaves a thresholded scan alone on purpose.

**The kit's leak check (the ADR-5087 text below).**

- **Leave a statement on the route out of the leak check.** The first
  draft did. Rejected: ADR-5087 decision 4 says the plan phase is not
  exempted wholesale, and a statement's plan whole-object bytes, its
  probe and its fetch phase do not vary with the threshold.
- **Leave the check as it is.** Rejected on arithmetic: a try fetches
  between `n` and `n + 2 x P` units, so two tries of Q73 (`n` = 88) can
  stand at 88 / 152 = 0.58, under the check's 0.9, with no cache
  involved.

**Configuration.**

- **A server flag for the overlap depth at which the fast path is
  refused.** Rejected: an operator has no observation to set it from.
  It is a comparison against `P`, and open question 4 measures whether
  `P` is the right side of it.
- **Turn the route on with no read cache wired.** Rejected for this ADR:
  the existing global order has the same gate (plan.rs:1137) and no
  measurement of that configuration is in hand.

## Consequences

Stage A only. Predicted unless marked measured; the band tables carry the
arithmetic.

- **Bytes.** The eight statements move 24.01 GB today (measured, the wire
  column summed). The measurement's own estimate for a row-group unit is
  3.46 GB of scan bytes, about 7 times less. The bands below are upper
  bounds, not that estimate: at most 7.00 GB in planned units, at most
  9.04 GB once the plan reads are added, and at most 18.32 GB with the
  one term this ADR cannot size, the whole-object reads of the 107
  objects at or under the plan bound.
- **Those 107 objects are the largest unknown.** Stage A reads each at
  most once and only if its catalog span survives the bound, as today,
  so it neither adds to nor removes from what they cost. The new byte
  split reports them apart, and "Stage B" says what follows if they turn
  out to dominate.
- **Requests fall for seven statements and may rise for one.** A planned
  statement issues a subset of today's reads. Q74 leaves the fast path:
  it gains a plan pass of 288 to 576 GETs and trades the 227 scan reads
  of 205 objects for row-group units, at most 1,908 HTTP GETs against 772 today.
- **A fast-path TopK statement pays a plan pass where the spans overlap
  more than `P` deep and some object is above the plan bound.** That is
  one suffix probe of 128 to 256 KiB per planned object
  (log_fetcher.rs:4919-4969), at most 0.09 GB on the measured tenant,
  cached after the first statement under `--cache-admit tail`. Where the
  spans separate the objects it pays nothing and reads what it reads
  today.
- **A statement whose threshold never forms** reads every unit, as
  today. If it was moved off the fast path it has also paid the plan
  pass, and it reads row-group runs of columns 0 to 5 where the fast
  path read whole objects or column chunks.
- **A tenant with fewer small objects than partitions stops reading them
  in the plan phase** on this route. Each is read once in the scan, or
  not at all when its span is excluded.
- **An ascending TopK saves less than a descending one**, because its
  units are runs of several row groups (decision 1).
- **Bytes read under a threshold are not the same on every try.** Which
  units are fetched before the bound tightens depends on how the
  partitions interleave. The answer does not (decision 3). The kit's
  leak check compares cold and hot bytes, so it has to leave these
  statements' scan bytes out when units were skipped; T5 does that and
  nothing wider.
- **Memory.** One pair of two integers per surviving row group: 4,019 x
  16 bytes = 64 KB on the measured tenant, held with the plan.
- **Documentation.** docs/query-engine.md:812-846 describes the unit
  order and the skip and is normative for ravel-sql; T1 to T3 each
  update it for their own change. The module docs of `logs_scan`
  (mod.rs:14-78) and `threshold.rs` name "ADR-2677 decision 6"; T1
  points them here.
- **No format, proto, key layout or catalog change,** and no change to
  what a query returns.

## Expected figures for the re-measure

This is the pre-registration for T6: the eight statements on the same
tenant, box type and adapter flags as the measured run, with the binary
that carries T1 to T5. T6 copies it to issue #5173 before the first
statement runs. Every "today" figure is the Context table's (issue
#5173, comment 7718192079), which is the second cold try. Every band is
predicted, for stage A only, by this arithmetic.

- **Units fetched** (`thresholdUnitsFetched`). Today's scan takes the
  same units in the same order under the same filter delays and tests
  each block before its decode. A unit stage A decodes from holds a
  block that passes that test, a block sits in one unit, so the units
  decoded from are at most the blocks decoded today. Added to that are
  the units fetched and then wholly excluded, allowed at `2 x P` = 64.
  Upper = blocks decoded today + 64. No lower band is given: the only
  one the inputs support is 1, which cannot fail. This derivation holds
  for the seven statements that are planned today. It does not hold for
  Q74, which has no planned units today: it opens whole segments in
  visit order, so its 441 decoded blocks were measured under another
  order and another timing of the bound than the row-group order stage
  A puts it on. Q74's units and unit-wire figures in the tables are
  therefore an assumption and not a band, and so is every Q74 cell
  computed from them, in the cold table and the hot one: wire less
  unplanned, wire, HTTP GETs and wall. T6 reports Q74's row and does
  not fail a run on it. What can fail for Q74 is its rows, its
  `fast_path_rejected_topk_threshold` figure and the shape rule of
  decision 6. T6 replaces Q74's row with bands taken from the first
  stage-A run before a later run is judged on it.
- **Unit wire** (`thresholdUnitWireBytes`). Upper = units upper x 3.387
  MB, the tenant's mean whole row group: under `DESC`, which all eight
  statements are, a unit's one run is columns 0 to 5 of its group and
  stays inside the group unless the coverage crossover of decision 6
  applies. For Q68, Q72 and Q73
  a unit holds only the key's blocks and reads less than that, by an
  amount the inputs do not give, so their figure is also capped at
  today's whole wire.
- **Unplanned wire** (`unplannedWireBytes`). The 107 objects at or under
  the plan bound, each read whole at most once: at most 107 x 18,900,000
  bytes = 2.02 GB a statement. Stage A does not change which of them a
  statement reads. T6 replaces 2.02 GB with the catalog's sum of their
  sizes before it measures.
- **Plan wire and GETs.** Unchanged for the seven statements that are
  planned today: 288 GETs and 0.37 GB measured for Q69, Q70, Q71 and
  Q75. Q74 gains the directory-only plan of 288 objects: one probe of
  131,072 to 262,144 bytes each and the directory sections a probe
  missed (SKIP_IDX and PAGE_DIR, 10.9 MB over the tenant, 5087 lines
  44-46), so 288 x 131,072 = 0.04 GB to 288 x 262,144 + 10.9 MB = 0.09
  GB, in 288 to 576 GETs.
- **Wire less unplanned bytes.** Plan + unit wire + 0.01 GB for the
  resolve read and rounding. This is the figure stage A controls.
- **Wire.** That, plus the unplanned term, and never more than today's.
  Lower = the plan read: a cold try under it did not start from an
  empty cache.
- **HTTP GETs.** 1 resolve + plan + 2 per unit (its run and one spare,
  the budget of decision 6) + 3 per unplanned object (`ceil(18,900,000 /
  8 MiB)`, s3.rs:2505-2530), 321 for 107 objects. Lower = 1 + plan.
- **Q68, Q72 and Q73.** Their per-phase lines are not among this ADR's
  inputs. Stage A issues a subset of the reads they issue today, so
  their wire and GETs are banded at today's figures from above and have
  no lower band, and T6 replaces these three rows from the baseline
  run's per-phase lines, on the issue, before it measures.
- **Wall, one-sided.** For the seven planned statements stage A issues a
  subset of today's requests in today's order, so the band is today's
  wall plus 0.23 s, the largest residual of the Context fit, standing in
  for a round-to-round spread the inputs do not give. Q74 changes its
  requests, so its band is built from the fit: 0.25 + 0.666 x 3.83 GB +
  0.23 = 3.03 s, plus its 576 plan probes at the reference profile's 70
  ms with 32 in flight, 576 x 0.07 / 32 = 1.26 s. No lower wall band is
  given: nothing here bounds how fast a statement may get.
- **GET cost.** At S3's list price, 0.0004 USD per 1,000 GETs, the
  change at the upper band against today. S3 does not price the bytes
  of a GET read inside its region, so the byte saving is time, 0.666 s
  per GB by the fit, and is shown in GB beside it.

Cold try (the kit's first try after a restart; the Context table's
second cold try is the baseline):

| statement | today: wire GB, GETs, decoded, wall | units fetched, band | unit wire, band | wire less unplanned, band | wire GB, band | HTTP GETs, band | wall, band | GET cost change, bytes saved at the upper band | source |
|---|---|---|---|---|---|---|---|---|---|
| Q68 | 1.11, 218, 486, 1.02 s | at most 486 + 64 = 550 | at most 1.11 GB (550 x 3.387 = 1.86, capped) | at most 1.11 GB | at most 1.11 | at most 218 | at most 1.25 s | 0 USD, 0 GB | today: comment 7718192079; bands predicted |
| Q69 | 5.16, 2,126, 304, 3.76 s | at most 304 + 64 = 368 | at most 368 x 3.387 = 1.25 GB | at most 0.37 + 1.25 + 0.01 = 1.63 GB | 0.37 to 1.63 + 2.02 = 3.65 | 289 to 1 + 288 + 736 + 321 = 1,346 | at most 3.99 s | -780 GETs = -0.00031 USD, 1.51 GB | today: comment 7718192079; bands predicted |
| Q70 | 3.52, 1,568, 135, 2.35 s | at most 135 + 64 = 199 | at most 199 x 3.387 = 0.67 GB | at most 0.37 + 0.67 + 0.01 = 1.05 GB | 0.37 to 1.05 + 2.02 = 3.07 | 289 to 1 + 288 + 398 + 321 = 1,008 | at most 2.58 s | -560 GETs = -0.00022 USD, 0.45 GB | today: comment 7718192079; bands predicted |
| Q71 | 2.13, 1,110, 97, 1.61 s | at most 97 + 64 = 161 | at most 161 x 3.387 = 0.55 GB | at most 0.37 + 0.55 + 0.01 = 0.93 GB | 0.37 to 2.13 (0.93 + 2.02 = 2.95, capped at today's) | 289 to 1 + 288 + 322 + 321 = 932 | at most 1.84 s | -178 GETs = -0.00007 USD, 0 GB | today: comment 7718192079; bands predicted |
| Q72 | 0.91, 222, 96, 0.71 s | at most 96 + 64 = 160 | at most 160 x 3.387 = 0.54 GB | at most 0.91 GB | at most 0.91 | at most 222 | at most 0.94 s | 0 USD, 0 GB | today: comment 7718192079; bands predicted |
| Q73 | 0.56, 267, 88, 0.80 s | at most 88 + 64 = 152 | at most 152 x 3.387 = 0.51 GB | at most 0.56 GB | at most 0.56 | at most 267 | at most 1.03 s | 0 USD, 0 GB | today: comment 7718192079; bands predicted |
| Q74 | 7.26, 772, 441, 5.08 s | assumed, not a band: 441 + 64 = 505 | assumed, not a band: 505 x 3.387 = 1.71 GB | at most 0.09 + 1.71 + 0.01 = 1.81 GB | 0.04 to 1.81 + 2.02 = 3.83 | 289 to 1 + 576 + 1,010 + 321 = 1,908 | at most 3.03 + 1.26 = 4.29 s | +1,136 GETs = +0.00045 USD, 3.43 GB | today: comment 7718192079; bands predicted |
| Q75 | 3.36, 1,703, 131, 2.56 s | at most 131 + 64 = 195 | at most 195 x 3.387 = 0.66 GB | at most 0.37 + 0.66 + 0.01 = 1.04 GB | 0.37 to 1.04 + 2.02 = 3.06 | 289 to 1 + 288 + 390 + 321 = 1,000 | at most 2.79 s | -703 GETs = -0.00028 USD, 0.30 GB | today: comment 7718192079; bands predicted |
| all eight | 24.01, 7,986, 1,778, 17.89 s | at most 2,290 | at most 7.00 GB | at most 9.04 GB | at most 18.32 | at most 6,901 | at most 18.71 s | -1,085 GETs = -0.00043 USD of today's 0.0032 USD, 5.69 GB | today: comment 7718192079, summed; bands predicted, summed |

The "wire GB" column is wide because of the 2.02 GB term, and for Q71
that term alone exceeds what stage A can be shown to save. The columns
that can miss are the three to its left. A run in which "wire less
unplanned" is in band and "wire" is near its upper bound has measured
the unplanned objects, not stage A.

A fetched unit costs at least one GET. For Q68 the HTTP GET band (218)
is below the units band (550), so the GET band is the one that can fail
there and T6 treats Q68's units band as informative. For Q72 and Q73
the units band (160 and 152) is below the GET band (222 and 267), and
either can fail. Q74's row is outside this reasoning: all of it is an
assumption, as the units-fetched derivation says.

**The hot try**, which is the figure the kit judges on
(`hot_geomean_s`, benchmarks/searchbench/kit/judge:335-338). A hot try
differs from a cold one in its plan: the tails are in the read cache. No
BLOCKS byte is admitted, so the unit and unplanned terms are the cold
ones.

- **Plan wire, hot.** At most 5% of the cold plan read, the kit's own
  bound on `hot_tail_section_ratio_plan`
  (benchmarks/searchbench/kit/prereg.toml:161-164), plus the probes the
  admission rule refuses, at most 56 x 131,072 = 7.3 MB (5087 lines
  242-251): 0.05 x 0.37 + 0.007 = 0.03 GB, and 0.02 GB for Q74.
- **Plan GETs, hot.** At most those 56 probes.
- **Wall, hot, one-sided.** No hot figure of today's run is among the
  inputs, so the band is the Context fit on the hot wire band: 0.25 +
  0.666 x wire + 0.23. The fit was made on cold tries; T6 replaces this
  column with the baseline's hot walls plus its round spread before it
  measures.

| statement | units fetched, band | wire less unplanned, hot band | wire GB, hot band | HTTP GETs, hot band | wall, hot band | source |
|---|---|---|---|---|---|---|
| Q68 | at most 550 | at most 1.11 GB | at most 1.11 | at most 218 | at most 0.48 + 0.666 x 1.11 = 1.22 s | predicted from comment 7718192079 |
| Q69 | at most 368 | at most 0.03 + 1.25 + 0.01 = 1.29 GB | at most 1.29 + 2.02 = 3.31 | at most 1 + 56 + 736 + 321 = 1,114 | at most 0.48 + 0.666 x 3.31 = 2.68 s | predicted from comment 7718192079 |
| Q70 | at most 199 | at most 0.03 + 0.67 + 0.01 = 0.71 GB | at most 0.71 + 2.02 = 2.73 | at most 1 + 56 + 398 + 321 = 776 | at most 0.48 + 0.666 x 2.73 = 2.30 s | predicted from comment 7718192079 |
| Q71 | at most 161 | at most 0.03 + 0.55 + 0.01 = 0.59 GB | at most 2.13 (0.59 + 2.02 = 2.61, capped at today's cold wire) | at most 1 + 56 + 322 + 321 = 700 | at most 0.48 + 0.666 x 2.13 = 1.90 s | predicted from comment 7718192079 |
| Q72 | at most 160 | at most 0.91 GB | at most 0.91 | at most 222 | at most 0.48 + 0.666 x 0.91 = 1.09 s | predicted from comment 7718192079 |
| Q73 | at most 152 | at most 0.56 GB | at most 0.56 | at most 267 | at most 0.48 + 0.666 x 0.56 = 0.85 s | predicted from comment 7718192079 |
| Q74 | assumed, not a band: 505 | at most 0.02 + 1.71 + 0.01 = 1.74 GB | at most 1.74 + 2.02 = 3.76 | at most 1 + 56 + 1,010 + 321 = 1,388 | at most 0.48 + 0.666 x 3.76 = 2.98 s | predicted from comment 7718192079 |
| Q75 | at most 195 | at most 0.03 + 0.66 + 0.01 = 0.70 GB | at most 0.70 + 2.02 = 2.72 | at most 1 + 56 + 390 + 321 = 768 | at most 0.48 + 0.666 x 2.72 = 2.29 s | predicted from comment 7718192079 |
| all eight | at most 2,290 | at most 7.61 GB | at most 17.23 | at most 5,453 | at most 15.31 s | predicted from comment 7718192079, summed |

For Q68, Q72 and Q73 the hot bands are the cold ones: their plan is not
among the inputs, so nothing can be taken off for it.

More figures are asserted on each of the eight, on every try, present
exactly once:

| figure | band | source |
|---|---|---|
| `thresholdUnitsFetched - thresholdUnitsDecoded` | 0 to 64 | predicted: `2 x P`, decision 2, "What this does not bound" |
| `thresholdUnitGetRequests` | at most 2 x `thresholdUnitsFetched` | predicted: one fenced run per row-group unit and one spare, log_fetcher.rs:9296-9343 |
| plan entry `wholeObjectWireBytes` | 0 to 0 | predicted: none of the eight takes the whole-object fallback, decision 2 |
| `unplannedSegmentsOpened` | 0 to 107 | predicted: the objects at or under the plan bound, comment 7718192079 |
| `fast_path_rejected_topk_threshold` | above 0 for Q74, 0 for the other seven | predicted: Q74 is the one statement on the fast path in comment 7718192079; the seven are refused earlier, at mod.rs:3262-3264 |
| overlap depth `D` on Q74's explain line | above 32 | predicted: Q74's fast path opened 205 objects (issue #5173, comment 7720947206), which a depth of 32 or less would have held near 64; T6 computes `D` from the catalog first |
| rows returned | 100 to 100, and tie-aware equal to the baseline's rows | predicted: every statement is `LIMIT 100`; T6 compares the rows as decision 3 defines, against rows captured from the baseline binary |

What the tables predict and what they do not:

- Stage A's own bytes, planned units plus plan, fall to at most 9.04 GB
  cold and 7.61 GB hot over the eight, from a share of today's 24.01 GB
  that the inputs do not split. The measurement's estimate for the unit
  bytes is 3.46 GB; the 7.00 GB band is that estimate's ceiling, taken
  at whole row groups and today's decode counts.
- HTTP GETs fall for seven statements and rise for Q74, by at most
  1,136, which is 0.00045 USD an execution at list price.
- Wall has an upper band and no lower one. A wall above its band with
  bytes in band says requests cost more than the fit priced them, and
  the first check is Q74's plan probes.
- A statement whose `thresholdUnitsFetched - thresholdUnitsDecoded` is
  above 64 missed even when its bytes are in band: partitions are
  fetching further ahead of the bound than predicted, and that figure is
  an input to the stage B decision.

Preconditions T6 verifies and stamps into its report, before the first
statement and again after any step that can change state: the binary's
SHA at a path that names it, and the baseline binary's at its own; the
tenant's object count, bytes and block count against 395, 13,614,109,271
and 122,269; the count and summed size of the objects at or under
18,900,000 bytes, against 107 and at most 2.02 GB; the largest row group
and the stored bytes of columns 2 and 3 from `ravel-cli rlog footprint`;
the overlap depth `D` of the statements' window; the on-object format
version; the catalog folded to the last write; the adapter flags of the
measured run; `P`; and that each cold try starts with an empty read
cache.

## Changes to other ADRs

This ADR edits no other file. Each entry below is the text a stage A task
adds to the named ADR as a dated section, in the form docs/adrs/README.md
("Amending an ADR") requires: the new section carries an applies marker
naming the listed sections, and each listed section gains a sentence that
uses the pointer phrase. "The threshold route", "pair" and "overlap
depth" are the terms of decisions 1 and 2 above. Only what stage A needs
is here; what stage B would change is listed in its own section and
applied by nobody.

### ADR-2677: the partition-count text of decision 2, and Plan task T7

Sections: "2. A segment is read once: no plan phase for an object the
scan reads whole anyway"; "Plan"; the 2026-10-11 section, "sub-bound
segments skip the plan only when they fill the partitions". Pointer
phrase: "threshold-route text". T1 applies the second paragraph, T2 the
first.

> On the threshold route of ADR-5173 (a confirmed `ts` TopK with a read
> cache wired) a segment at or under `plan_whole_object_bound()` is
> unplanned at every partition count, not only when such segments fill
> the partitions. Every partition of such a scan takes from one shared
> queue, so an unplanned segment leaves none idle, and planning it would
> read it whole before the TopK has a threshold that could skip it. It is
> one unit, read whole at most once, and skipped when the bound excludes
> its catalog span. Decision 2 and the bound are unchanged; off that
> route the partition-count rule stands as written, with its tests.
>
> Plan task T7 (#2694) shipped the ordered block skip that the code
> cites as "decision 6". It skips a block after the block's bytes are
> fetched. ADR-5173 specifies the skip from here on: the pair of stored
> bounds each kind of unit is tested on, the strict comparison, and the
> test at the take that keeps an excluded unit from being fetched.
> Decision 6 of this ADR is the measurement table it always was.

### ADR-0102: the #3080 text and the #693 part 3 fast path

Sections: the 2026-10-21 section for #3080, "partitions take whole units
from one queue instead of the `i % n` deal"; the 2026-08-26 section for
#693 part 3, "predicate-free full-window whole-segment assignment".
Pointer phrase: "threshold-pair text". T1 applies the first paragraph, T3
the second.

> Under a confirmed `ts` TopK with a read cache, every unit the plan
> publishes carries the pair of `ts` values its exclusion test reads
> (ADR-5173 decision 1): for a run of row groups, the least stored
> minimum and greatest stored maximum of the blocks the unit owns, and
> none when one of them has no bound or an inverted one; for an
> unplanned segment, its catalog span. A partition that takes a unit
> reads the TopK's current bound and does not open a unit whose pair
> the bound excludes. The units, their order, take-next ownership, the
> declared partition count, the release of carried state by its last
> owner and the exactly-one-owner property are unchanged. The order
> decides how soon the bound tightens and nothing else.
>
> The predicate-free fast path of the #693 part 3 text refuses a scan
> on the threshold route, with the reason
> `fast_path_rejected_topk_threshold`, when at least one relevant
> segment is above `plan_whole_object_bound()` and more than
> `target_partitions` relevant segments have catalog spans that share an
> instant. A TopK statement keeps the fast path, its visit order and its
> segment-span skip when its spans separate its segments, when no
> segment is planned (which includes `request-minimal`), and without a
> read cache.

### ADR-5087: decision 4

Sections: "4. The leak check keeps its purpose, on the bytes it is
about". Pointer phrase: "threshold-scan text". Applied by T5.

> A `ts`-ordered TopK that skips units before their fetch (ADR-5173)
> reads a number of units that depends on how its partitions interleave
> before the bound tightens: between `n` and `n + 2 x P`. Its scan bytes
> therefore differ between tries with no cache involved; for Q73 (`n` =
> 88, `P` = 32) two honest tries can stand at 88 / 152 = 0.58, under the
> check's 0.9. When a statement's stats line reports
> `segmentsSkippedByThreshold` or `blocksSkippedBeforeFetch` above 0 on
> either try being compared, so that a skipped unit of any kind counts,
> an unplanned whole object included,
> `judge` leaves the scan entry's `s3GetWireBytes` out of both tries'
> data bytes, and nothing else. The plan phase's whole-object and
> bridged-gap bytes and the fetch phase's bytes stay in the comparison
> as this decision states them, so the plan phase is still not exempted
> wholesale and neither is the statement. Such a statement is not
> counted in `leak_unchecked`. It is counted in `leak_scan_exempt`, with
> a 1B band of [0, 24]: Q68 to Q75 over 3 rounds. The key is the stats
> line and not the SQL text, so a statement that stops skipping units
> returns to the full check on its own. The caches are configured per
> server, so a scan-phase leak would still show on the statements the
> check covers in full.

### ADR-4991: the LIMIT leak-check text

Sections: the 2026-12-09 section, "the leak check leaves out a LIMIT
with no ORDER BY". Pointer phrase: "threshold-scan leak-check text".
Applied by T5. No band this ADR sets is widened.

> The LIMIT leak-check text says a LIMIT with an ORDER BY returns the
> same rows on every try and stays in the check. It does stay in the
> check. Under ADR-5173 a `ts`-ordered TopK that skipped units before
> their fetch has its scan-phase wire bytes, and only those, left out of
> the comparison (ADR-5087 decision 4, threshold-scan text), and is
> counted in `leak_scan_exempt`, 1B band [0, 24]. The `leak_unchecked`
> band stays [0, 24], Q76 to Q83 over 3 rounds, and the
> `hot_cache_leaks` band stays [0, 0].

### Looked at and left alone by stage A

- **ADR-5009.** Its decision 1 and the first item of its 2026-12-13
  text limit the tail plan to objects above the whole-object bound
  (lines 80-83 and 204-206 of that ADR's file). Stage A keeps that
  bound. The first draft lowered it without listing this ADR; stage B
  would have to.
- **ADR-0904 and ADR-0996.** Stage A issues no read the request cost
  does not price. An explicit `--logs-request-cost-bytes` moves the gap,
  the size crossover and the plan bound together on this route as on
  every other (config.rs:664-690), and a value that saturates routing
  keeps a statement on the fast path (decision 2, "The fetch policy").
  Stage B's block-exact read would ignore the knob and would have to say
  so in both.
- **ADR-2414.** A1's row-group units, A2's prefetch and A3's break-even
  are used as they stand.
- **ADR-0774.** Its phases, row refs and Fetch-phase accounting are
  unchanged; its phase-1 scan takes units through the same test
  (decision 3).
- **ADR-2066** (the chunk-run cap carried in ADR-0996). An L0 read stays
  capped at four runs (`chunk_run_cap`, log_fetcher.rs:10840-10845). The
  GET budget of decision 6 holds under it: one run per row-group unit is
  under the cap.
- **ADR-3072** (take-next ownership) and **ADR-1170** (the fetch
  reservation): used as they are.
- **ADR-3326.** See "What the review could not determine", item 4.

## Task decomposition

Stage A only, plus its re-measure. Six waves. No wave holds two tasks in
one crate; the four ravel-sql tasks are sequential, so a file two of
them name is never edited by two at once. Each task adds its own
`changelog.d` fragment. **No task carries more than one behaviour change
that can alter rows**, and each names it. Risk is medium where a defect
can change an answer: each such change removes a fetch on a test the scan
already applies after the fetch, or moves a statement between two routes
that both exist today.

| ID | Wave | Title | Crates | Risk | Deps |
|---|---|---|---|---|---|
| T1 | 1 | A unit carries its `ts` pair, and the take tests it | ravel-sql | medium | none |
| T2 | 2 | On the threshold route an object at or under the plan bound is one unplanned unit | ravel-sql | medium | T1 |
| T3 | 3 | The fast path refuses a TopK whose catalog spans do not separate its objects | ravel-sql | medium | T1, T2 |
| T3b | 4 | The scan byte split of decision 6: a unit open has its own accounting handle, and the four byte figures | ravel-sql | low | T3 |
| T4 | 5 | The route is reachable through the HTTP SQL endpoint under `--cache-admit tail` | ravel-server | low | T3b |
| T5 | 5 | The kit: new stats keys, the scan-byte leak exemption, the shape rule, row capture, bands | benchmarks/searchbench | low | T3b |
| T6 | 6 | Re-measure Q68 to Q75, compare their rows, and measure a small ranged GET | operator | low | T1 to T5 |

T3 waits for T2 because a statement moved off the fast path must not
meet the whole-object plan read of a small object (decision 2).

**The oracle.** T1 creates
`crates/ravel-sql/tests/logs_topk_threshold_fetch.rs` and its helper
`assert_matches_oracle`, which T2, T3 and T4 reuse. It runs a statement
through `ravel_sql::build_session` with TopK filter pushdown on and off,
as `logs_topk_threshold_skip.rs` does (its lines 7-11), and asserts:

- the tie-aware comparison of decision 3: equal multisets of `ts`, and
  equal rows for every `ts` that is unique among the matching rows;
  equal rows outright when the sort keys are total;
- that every block is decoded at most once and none is lost:
  `blocksScanned + blocksSkippedByThreshold + blocksSkippedBeforeFetch`
  plus the blocks of unplanned units skipped at the take equals the
  surviving blocks the fixture defines, and the scan's `rows_consumed`
  (mod.rs:483) equals the snapshot's row count;
- that the recording store saw no GET for a unit counted as skipped.

The fixture is new, because the eight-segment, six-block one cannot hold
these cases: several row groups per segment, several streams per segment
so block bounds are not monotone inside one, a late segment, rows that
tie on `ts` across blocks and segments at the cut, a declared key column
with a key index, and objects in three size classes (at or under the
block-range threshold, between it and the plan bound, above the plan
bound), with the two bounds set through the fetcher so small fixtures
reach them.

### T1: the unit's pair and the test at the take (ravel-sql)

The one behaviour change that can alter rows: a planned unit whose own
pair the bound excludes is not fetched.

Predicted files: `crates/ravel-sql/src/logs_scan/plan.rs`, `scan.rs`,
`mod.rs` and `threshold.rs`; `crates/ravel-sql/src/stats_json.rs` and
`executor.rs`; new `crates/ravel-sql/tests/logs_topk_threshold_fetch.rs`;
the proptest seed file under `crates/ravel-sql/proptest-regressions/`;
re-pinned figures in
`crates/ravel-sql/tests/logs_topk_global_block_order.rs`,
`topk_threshold_skip_order.rs` and `logs_topk_threshold_skip.rs`;
`docs/query-engine.md`; the files of ADR-2677 and ADR-0102 under
`docs/adrs/`; one `changelog.d` fragment.

It also adds, with no effect on rows, the three counters of decision 6
that its own tests read: `blocksSkippedBeforeFetch`,
`thresholdUnitsFetched` and `thresholdUnitsDecoded`. The byte figures of
decision 6 and `unplannedSegmentsOpened` are T3b's, so that this task
carries one change to the scan's accounting and not two. A test whose
pinned skip count moves is re-pinned with the reason in the commit
message; none is deleted.

Acceptance tests:

- `a_unit_the_bound_excludes_is_never_fetched`, descending and
  ascending, in `logs_topk_threshold_fetch.rs`. Hand-driven as
  `topk_threshold_skip_order.rs` drives its scan (its `drive`, line
  444): one partition, the test publishes the bound through the sort's
  own dynamic filter at a fixed point. It asserts the exact list of
  scan-phase GET ranges issued after the publish (one run per unit whose
  pair the bound does not exclude, in queue order),
  `blocksSkippedBeforeFetch` equal to the excluded units' owned blocks,
  and the oracle. It must fail against (i) a take that still tests the
  segment's catalog span, which fetches every unit of a segment whose
  span straddles the bound, and (ii) a pair taken from the first block
  of the unit, or of an ascending run's first row group, which excludes
  a unit holding a newer block of an interleaved stream and returns
  other rows than the oracle. A third variant, a non-strict comparison,
  must fail the case with ties and a second sort key.
- `a_unit_with_an_unbounded_block_is_never_excluded`, in `plan.rs` over
  synthetic level-0 entries, since the writer cannot produce them: a
  group with an absent entry, a group with an inverted entry, and an
  unplanned unit with an inverted catalog span. It asserts each carries
  no pair, or an inverted one, and is fetched under every bound in both
  directions. It must fail against (i) a pair folded over the bounded
  blocks only, and (ii) the sort key's `i64::MAX` or `i64::MIN` sentinel
  handed to the test as the pair's other end.
- `threshold_fetch_returns_the_oracle_rows`, end to end at 1, 2 and 8
  partitions, every case through `assert_matches_oracle`: descending and
  ascending; `ts` alone with ties at the cut; ties with a second sort
  key; `LIMIT` with `OFFSET`; a late row; a window that cuts a segment;
  fewer than `k` matches; `k` larger than a unit; a pending erasure; a
  late-materialized `SELECT *`, whose phase-1 scan carries the filter; a
  statement with a `FilterExec` above the scan (a `severity_num`
  comparison); a statement on the KEY_IDX route, over a planned object
  and a probed one; an object at or under the block-range threshold;
  `ASC NULLS FIRST`, which must skip nothing. It must fail against (i) a
  pair read from level 0 by a block's position in the survivor list
  where the unit's `indices` are whole-object block numbers, which reads
  another block's bounds once any block is pruned, and (ii) a skipped
  unit whose rows are not counted as consumed, or which is returned to
  the queue and fetched by a second take.
- `every_unit_is_fetched_once_or_excluded_once`, a proptest in `plan.rs`
  over random block bounds (inverted and absent ones included), random
  groupings into units, partition counts and sequences of valid bounds
  in any order, loosening included. It asserts each unit is fetched or
  excluded exactly once and that no excluded unit holds a row of the
  model's top `k`. It must fail against (i) a floor tested against the
  pair's minimum, and (ii) an exclusion decided from the unit's sort key.
- `the_topk_filter_bounds_nothing_before_k_rows_and_every_bound_is_met`,
  in `logs_topk_threshold_fetch.rs`. It drives DataFusion's own sort
  with a fetch over a hand-fed stream and reads `topk_bound` after every
  batch. It asserts no bound before `k` rows (`k + m` with an offset)
  have been fed, and for every bound read after that, that at least `k`
  fed rows lie on the kept side of it. It records whether any bound was
  looser than the one before, and fails if one was, so a dependency
  upgrade that breaks the comment at threshold.rs:9-11 is seen. It must
  fail against (i) a bound read from an unconfirmed filter and (ii) a
  floor read where the sort is ascending.

What these add over the two existing tests the issue names:

- `crates/ravel-sql/tests/logs_topk_threshold_skip.rs` compares an oracle
  run with a skipping run and records, per key, the first GET and the
  GET count (its `Run` struct, lines 364-376). It records no byte range,
  so it passes today, when every skipped block's bytes were fetched. The
  new tests pin the ranges.
- `q73_shape_plans_from_the_tail_sections`
  (crates/ravel-sql/tests/logs_has_word_plan_bytes.rs:2348-2390) pins the
  plan's tail bytes and the rows, and says at lines 2387-2389 that it
  leaves block counts unpinned because they depend on interleaving. The
  hand-driven test removes the interleaving and pins them.

### T2: small objects stay one unit on the route (ravel-sql)

The one behaviour change that can alter rows: on the threshold route an
object at or under the plan bound is unplanned whatever the count of such
objects.

Predicted files: `crates/ravel-sql/src/logs_scan/plan.rs`;
`crates/ravel-sql/tests/logs_topk_threshold_fetch.rs`;
`docs/query-engine.md`; the file of ADR-2677; one `changelog.d`
fragment.

Acceptance tests, in `logs_topk_threshold_fetch.rs`, on a fixture with
fewer objects at or under the plan bound than partitions:

- `small_objects_are_one_unplanned_unit_under_a_topk`. It asserts the
  plan entry's `wholeObjectWireBytes` and `plan_full_reads` are 0, that
  the recording store saw exactly one whole-object GET for each small
  object the bound did not exclude and none for one it did, and the
  oracle. It must fail against (i) the partition-count rule left in
  force on the route, which reads each small object whole in the plan,
  and (ii) small objects planned and published one row group at a time,
  which under a tail-scope cache reads an object once per unit.
- `a_keyed_plan_on_the_route_reads_no_blocks_byte`. A `has_word`
  statement and one with a key arm: the plan's ranges share no byte with
  BLOCKS beyond a suffix probe, a small object above the block-range
  threshold gets its KEY_IDX probe and stays unplanned, and each unit's
  pair equals the bounds computed from the fixture. It must fail against
  (i) a small object sent through the whole-object plan read and (ii) a
  probed object dropped from the queue when its key is present.
- `without_a_topk_the_count_rule_stands`: the same fixture with no
  `ORDER BY` plans the small objects as today. It must fail against a
  rule keyed on the read cache alone.

### T3: the fast path's refusal (ravel-sql)

The one behaviour change that can alter rows: a statement the fast path
takes today runs the planned route when decision 2's three conditions
hold.

Predicted files: `crates/ravel-sql/src/logs_scan/mod.rs` and
`threshold.rs`; `crates/ravel-sql/tests/logs_topk_threshold_fetch.rs`;
re-pinned figures in `crates/ravel-sql/tests/logs_topk_threshold_skip.rs`
and `logs_selective_scan_amplification.rs` where a pinned route moves;
`docs/query-engine.md`; the file of ADR-0102; one `changelog.d`
fragment.

Acceptance tests, in `logs_topk_threshold_fetch.rs`:

- `time_disjoint_objects_keep_the_fast_path`. 64 objects above the plan
  bound with pairwise disjoint spans inside the window, plus 8 objects
  outside the window whose spans all overlap one another; 4 partitions;
  `ORDER BY ts DESC LIMIT k` with no predicate, `k` rows inside the
  newest object. It asserts no plan-phase GET, at most 8 distinct objects
  touched, `fast_path_rejected_topk_threshold` equal to 0, an overlap
  depth of 1 on the explain line, and the oracle. This pins decision 2's
  predicted band at the fixture's size. It must fail against (i) a
  refusal for every confirmed TopK with a cache, which probes all 64
  objects, and (ii) a depth counted over every segment of the snapshot,
  which the 8 outside the window push above 4.
- `overlapping_spans_refuse_the_fast_path_under_a_topk`. More than `P`
  objects above the plan bound whose spans share an instant; a statement
  with no predicate, one with a body `LIKE`, one with a body regex. It
  asserts `fast_path_rejected_topk_threshold` above 0, the exact
  scan-phase GET list under a hand-published bound (as T1's first test),
  and the oracle. It must fail against (i) a refusal tested ahead of the
  four existing reasons, which reports this reason for a statement with
  a partial window, and (ii) a refusal that never fires, which reads
  whole objects where the list holds unit runs.
- `a_moved_statement_plans_from_its_tail_on_every_branch`. The three
  statements above take the directory-only branch (no predicate, and the
  regex once its arm is stripped) and the skip-decidable one (the
  `LIKE`); a `has_word` statement takes the keyed tail one. For each it
  asserts the plan's ranges share no byte with BLOCKS beyond a suffix
  probe and the plan entry's `wholeObjectWireBytes` is 0. It must fail
  against (i) a `BodyMatch` arm left in the plan's query, which sends
  every object to the whole-object plan read, and (ii) a moved statement
  on a tenant with fewer small objects than partitions before T2's rule,
  which reads them whole in the plan.
- `the_fast_path_stays_when_nothing_is_planned`: every object at or
  under the plan bound, and the same statements under `request-minimal`.
  It asserts the fast path's GET list unchanged. It must fail against a
  refusal that does not test `plans_segment`.
- Three cases added to `threshold_fetch_returns_the_oracle_rows` for the
  moved shapes, one of them with a decoded cache wired and a `LIKE`
  statement ("What the review could not determine", item 4).

### T3b: the scan byte split (ravel-sql)

No behaviour change and no change to rows.

Predicted files: `crates/ravel-sql/src/logs_scan/scan.rs` and `mod.rs`;
`crates/ravel-sql/src/stats_json.rs` and `executor.rs`;
`docs/query-engine.md`; one `changelog.d` fragment.

It gives each unit open its own accounting handle, merged into the scan
entry when the unit finishes, as the plan pass does for its probes
(plan.rs:907-913), and reports the byte figures of decision 6 on the
`scan` entry: `thresholdUnitWireBytes` with `thresholdUnitGetRequests`,
and `unplannedWireBytes` with `unplannedGetRequests`. It adds
`unplannedSegmentsOpened` to `stats.pruning`.

Acceptance test: `the_scan_entry_splits_unit_and_unplanned_bytes`, in
`logs_topk_threshold_fetch.rs`, at one partition over the T1 fixture. It
asserts, with exact figures, that the two byte figures sum to the scan
entry's `s3GetWireBytes` less the bytes of any other open the entry
holds, that each equals the bytes of the GET ranges the recording store
saw for that kind of open, and that the scan entry's `s3GetRequests` and
`s3GetWireBytes` are what they were before this task for the same
statement. It must fail against (i) a handle merged into the plan entry
and (ii) a unit's bytes charged both to its own figure and to the
unplanned one.

### T4: reachability through the server (ravel-server)

No behaviour change.

Predicted files: new
`services/ravel-server/tests/sql_topk_threshold_fetch.rs` (feature
`sql`); `services/ravel-server/src/query.rs` only if a counter does not
reach the response.

Acceptance test `a_ts_topk_over_http_skips_units_before_their_fetch`: a
server whose cache is built by the shipping `build_cache` with
`--cache-admit tail`, as
`services/ravel-server/tests/cache_admit_tail.rs:372` does, started with
`--sql-partition-count 1`, answering a Q69-shaped and a Q74-shaped
statement on the HTTP SQL endpoint. **One partition, because the bytes a
threshold scan reads depend on how partitions interleave**: with one,
the take order and the bound each take sees are fixed, and the scan
bytes can be pinned. It asserts, from the response's `stats`:
`blocksSkippedBeforeFetch` and `thresholdUnitsFetched` equal to the
fixture's pinned counts; the scan entry's `thresholdUnitWireBytes` equal
to the pinned sum of the fetched units' runs; the rows of the same
server started with no cache; and on a second run, plan tail bytes
served from the cache while every unit byte comes from the store and the
cache holds no BLOCKS range. It must fail against (i) a route gated on a
cache that admits data extents, which a tail-scope server never takes,
and (ii) a new stats key that does not reach the HTTP response, which a
reader taking a missing key as 0 would pass.

This is the end-to-end test through a real entry point. It adds the
cache scope and the HTTP stats over T1 to T3's tests, which build a
session directly.

### T5: the kit (benchmarks/searchbench)

No behaviour change in the product.

Predicted files: `benchmarks/searchbench/kit/judge`,
`benchmarks/searchbench/kit/lib/sbkit.py`,
`benchmarks/searchbench/kit/prereg.toml`,
`benchmarks/searchbench/kit/kit.test.sh`,
`benchmarks/searchbench/ravel/query`,
`docs/adrs/4991-searchbench-on-s3.md`,
`docs/adrs/5087-cache-tail-sections-between-tries.md`.

- The adapter's stats line gains the counters and byte figures of
  decision 6 and the scan entry's `s3GetWireBytes`.
- `judge` applies the ADR-5087 text above (the scan-byte exemption and
  `leak_scan_exempt`), applies decision 6's shape rule, and carries both
  band tables for `otel_logs_1b`.
- The adapter keeps each statement's returned rows per try. It prints
  them today and records only their count
  (benchmarks/searchbench/ravel/query:102-119), and `judge` checks no
  row content. A new `kit/compare-rows` takes two runs and applies
  decision 3's tie-aware comparison per statement.

Acceptance: `kit.test.sh` cases. (a) A hot try at half its cold try's
scan bytes is a LEAK when neither try reports
`segmentsSkippedByThreshold` or `blocksSkippedBeforeFetch` above 0. It
is counted in `leak_scan_exempt` when one does, in two cases: a try
that reports `blocksSkippedBeforeFetch` above 0, and a try that skipped
only unplanned whole objects and reports `segmentsSkippedByThreshold`
above 0 with `blocksSkippedBeforeFetch` at 0. A hot try at half its
cold try's plan whole-object bytes is a LEAK in every case. It must
fail against an exemption keyed on the statement's text, against one
keyed on `blocksSkippedBeforeFetch` alone, and against one that drops
the whole statement. (b) A
threshold-route line missing `thresholdUnitsFetched` fails the shape
rule; it must fail against a reader that takes a missing key as 0. (c) A
line with plan `wholeObjectWireBytes` above 0 is listed by name. (d)
`compare-rows` passes two answers that differ only in which of two rows
tying on `ts` at the cut they kept, fails two that differ in a row whose
`ts` is unique, and fails two whose `ts` multisets differ; it must fail
against a byte-for-byte comparison and against one that compares `ts`
values only.

### T6: the re-measure (operator)

Runs the kit's 1B round with the binary carrying T1 to T5. Before the
first statement it posts this ADR's band tables to issue #5173, replaces
the Q68, Q72 and Q73 rows and the hot wall column from the baseline's
lines, replaces the 2.02 GB term with the catalog's sum, and stamps the
preconditions listed under the tables. It captures the baseline's rows
by running the baseline binary (`67b4ea691`, at the path that names it)
on the same tenant, and runs `compare-rows` between that and the new
binary's rows for all eight statements. It then runs the measurements of
the open questions, one variable at a time. Acceptance: every band
judged, every figure present exactly once, `compare-rows` clean on all
eight, each open question answered on the issue with its output quoted,
and a recommendation on stage B argued from the three figures its
section names.

## What the review could not determine

Six things the review left open, with what this revision found in the
tree and what would settle each.

1. **Whether the dynamic filter is monotone and stays true until `k`
   rows are held.** It rests on DataFusion. threshold.rs:9-11 is a
   comment. `threshold_needs_a_leading_bare_ts_and_a_full_heap`
   (threshold.rs:596-619) feeds a hand-built filter, not the sort's;
   `heap_never_full_skips_nothing`
   (crates/ravel-sql/tests/logs_topk_threshold_skip.rs:731-740) and
   `differential_against_the_unpruned_path` (threshold.rs:1156-1202) pin
   outcomes that would break if it failed badly, and neither reads the
   filter's sequence. Stage A needs less than monotonicity (decision 3:
   no bound before `k` rows, and every bound valid when read). Settled
   by T1's `the_topk_filter_bounds_nothing_before_k_rows_and_every_bound_is_met`,
   which pins both and also fails on a loosening.
2. **The real number of ranges per block.** A stage B figure: stage A's
   unit is one run whatever its pages are. Settled by T6's footprint
   precondition, which reads the per-column page and chunk sizes of
   columns 0 to 5 and so says which of a block's pages a 64 KiB gap
   joins.
3. **Live GETs per single-block open, for tail and section placement.**
   Not determined. The stage A counterpart is the spare GET a unit may
   need when its segment's tail sections were not carried (the carry is
   bounded, plan.rs:817-827). Settled for stage A by
   `thresholdUnitGetRequests` over `thresholdUnitsFetched` on T6's cold
   and hot tries; for stage B by a recording-store test of a one-block
   subset open with and without a carried footer and sections, in that
   stage's own ADR.
4. **The interaction with ADR-3326's decoded cache.** The measured
   adapter runs with `--decoded-cache-max-bytes 0`, so no figure here
   covers it. In the tree, a unit's open attaches the decoded cache
   after its fetch (scan.rs:294-296), so a unit skipped at the take
   neither reads nor fills it. A `Contains` statement awaits a
   serve-if-fits verdict on the fast path (mod.rs:3888-3905) and gets
   one from the plan pass on the planned route (`deferred_cap`,
   plan.rs:92-97). Not determined: whether a `LIKE` statement that T3
   moves gets the same verdict on both routes. Settled by T3's oracle
   case with a decoded cache wired, which also asserts the verdict.
5. **RLOG objects with no PAGE_DIR.** `row_groups` gives a block it
   cannot place its own group (plan.rs:1696-1698), so under a descending
   TopK every block of such an object is its own unit and its pair is
   that block's bounds: the test of decision 1 is sound there. The
   subset open ignores the block list on the version-3 path
   (log_fetcher.rs:8485-8488), so what such a unit reads was not
   determined, nor whether the writer still produces such an object.
   Settled by an oracle case over one, from the writer or from the
   corpus under `crates/ravel-compat-tests/corpus/`; T1 adds it or
   reports that neither can supply one.
6. **Whether the 7.82 GB projected-bytes figure includes `stream_ref`.**
   It does not: it is `body`, `ts` and `severity_text`, 5.242 + 2.492 +
   0.086 GB. Every scan also reads `stream_ref`, and Q69 `severity_num`.
   The stage A bands do not use the figure (they are taken at the whole
   row group, 3.387 MB); the 3.46 GB estimate does, and is low by those
   chunks and by the `observed_ts` chunk a unit's run bridges. Settled
   by T6's footprint precondition for columns 1, 2 and 3.

## Open questions

Each is a question the code and the inputs cannot answer, with the
measurement that does. All run on the box of the measured run, same
tenant and adapter flags, and change one variable. T6 writes the expected
figure on issue #5173 before each. Questions 1, 2 and 6 are the inputs
to the stage B decision.

1. **What does a small ranged GET cost on this box?** The Context fit
   has no request term at 218 to 2,126 GETs of a megabyte or more each.
   Stage B would issue thousands of GETs of tens of kilobytes, and Q74's
   plan probes under stage A are 288 to 576 GETs of 128 to 256 KiB.
   Measurement, with no product change: through the object-store adapter
   the server uses, at 32 permits, 2,000 ranged GETs at each of 16 KiB,
   64 KiB, 512 KiB and 3.4 MB, at random offsets of the tenant's objects;
   report wall per GET and per GB at each size. Predicted if bytes were
   all that counted: 2.3 ms for a 3.4 MB range and under 0.1 ms for a
   64 KiB one. The reference profile's 70 ms a request, one at a time,
   is the other end. If no tool issues such reads through that adapter,
   T6 says so and the measurement becomes the first task of the stage B
   ADR. (Answered: see the open question 1 amendment below.)
2. **How far past the needed units does a 32-partition scan go?**
   Predicted at most `2 x P` = 64. Measurement: `thresholdUnitsFetched -
   thresholdUnitsDecoded` per statement at `--sql-partition-count` 1, 8
   and 32. At one partition the excess isolates the delay between the
   scan and the heap; the growth with `P` is the interleaving. (It does
   not: at one partition the counter cannot see that delay. See the open
   question 2 amendment below.)
3. **Does a filter above the scan hold the bound back for Q68, Q69, Q72
   and Q73?** A `FilterExec` hands on rows only when it has a batch.
   Predicted: no more than a unit per partition, because one row-group
   unit fills a batch at a 3.3% match rate (decision 2). Measurement:
   the one-partition run of question 2 for those four, against Q70,
   which has no such filter.
4. **Is `P` the right side of the overlap-depth comparison?** The
   measured tenant has one depth, predicted far above 32. Measurement:
   `D` for every tenant T6 can reach, from the catalog alone, and for
   any with `D` at or under 32, the GETs and wire of a no-predicate
   `ORDER BY ts DESC LIMIT 100` against decision 2's predicted 32 to 64
   objects opened. Until such a tenant is measured the rule is
   conservative in one direction only: where it keeps the fast path, the
   statement reads what it reads today.
5. **What does an ascending TopK save with merged runs?** Measurement:
   Q70 and Q74 with `ORDER BY ts ASC`, reading `thresholdUnitsFetched`,
   `thresholdUnitWireBytes` and the row groups per fetched unit, beside
   their descending forms. A unit wire several times the descending one
   is the case for one row group per ascending unit.
6. **How much of each statement is the 107 small objects?** Measurement:
   `unplannedSegmentsOpened` and `unplannedWireBytes` per statement, cold
   and hot, beside `thresholdUnitWireBytes` and the plan entry. This
   says which of stage B's three outcomes applies.
7. **What does the plan pass cost Q74, cold and hot?** Predicted cold:
   288 to 576 plan GETs and 0.04 to 0.09 GB, where it has none today.
   Hot: at most 0.02 GB. Measurement: Q74's plan entry on its cold and
   hot tries, and the tail-cache ratio the kit already reports.
8. **Does ADR-0774's row fetch pay the policy's gap for a block list?**
   Its phase 2 reads a block list through the same gap and coverage
   rules a unit's read uses. Measurement: a variant of Q73 that selects
   enough columns to cross the eight-column threshold
   (crates/ravel-sql/src/config.rs:38-48); read the `fetch` entry's wire
   bytes against 100 rows' blocks. A figure in megabytes per block is
   the same cost in another phase and gets its own issue.

## Amendment (2026-12-25): open question 2 answered, and no TopK partition cap yet (issue #5463)

<!-- amendment-applies: sections="Open questions" pointer="open question 2 amendment" -->

This is the open question 2 amendment. It corrects one sentence of open
question 2 and leaves the stage A decision as written.

Issue #5463 asked whether a scan under a confirmed TopK should cap its
units in flight, because the `ORDER BY ts DESC LIMIT 100` statements read
more at 64 partitions than at 32 in the #5194 suite runs. A sweep of
`--sql-partition-count` at 1, 8, 16, 32 and 64 answered it (issue #5463,
comment 8048289044). The run used one m8gd.4xlarge, main `b220cccf0`, 32
GET permits and the 1B searchbench tenant, against the pre-registration in
comment 8047360408.

**The queue.** Fetched, unplanned and skipped units add up to the same
count for each statement at every partition count and cold try. The scan
opens a prefix of one shared queue, and the prefix grows about linearly
with the partition count.

**Open question 2.** Predicted at most `2 x P`. Measured, as
`thresholdUnitsFetched - thresholdUnitsDecoded` per statement at the cold
median:

| statement | P = 1 | P = 8 | P = 16 | P = 32 | P = 64 | source |
|---|---|---|---|---|---|---|
| Q68 | 0 | 2 | 8 | 12 | 20 | issue #5463, comment 8051890084 |
| Q69 | 0 | 3 | 10 | 20 | 38 | issue #5463, comment 8051890084 |
| Q70 | 0 | 0 | 0 | 0 | 1 | issue #5463, comment 8051890084 |
| Q71 | 0 | 0 | 0 | 1 | 5 | issue #5463, comment 8051890084 |
| Q72 | 0 | 2 | 7 | 12 | 25 | issue #5463, comment 8051890084 |
| Q73 | 0 | 2 | 2 | 7 | 26 | issue #5463, comment 8051890084 |
| Q74 | 0 | 2 | 4 | 6 | 7 | issue #5463, comment 8051890084 |
| Q75 | 0 | 0 | 2 | 2 | 14 | issue #5463, comment 8051890084 |

Every statement stays inside `2 x P` at every count, and the run's band
check found no cold try above it (comment 8048289044). The largest is 38,
Q69 at 64 partitions.

**Open question 3 stays open.** Question 2 assumed the one-partition excess
isolates the delay between the scan and the heap; it does not. The bound is
tested at the take and again before each block decode, so a unit counts as
fetched and not decoded only when the bound tightens between those two
points. At one partition no other partition feeds the heap while the
unit's GET is pending, so the counter reads 0 whether or not the filter
delays the bound. The zeros above are measured, and they do not show that
the filter leaves the bound alone. A figure that sees the delay, such as
the units decoded at one partition against the number the final threshold
needs, answers it.

**No cap on this evidence.** Below 32 partitions these statements are bound
by decode parallelism. Summed over Q68 to Q75 on the 16-core host, 16
partitions took 1.32 times as long as 32 for 4% fewer GETs and 6% fewer
wire bytes, so a cap below 32 costs more time than it saves in reads.

A cap at 32 would change two kinds of deployment. One sets
`--sql-partition-count` above 32. The other is a host with more than 16
cores on a real object store, whose derived count is `max(8, 2 x cores)`
for every statement (64 on 32 cores). On the measured host, 64 partitions
against 32 took 1.041 of the time, inside the run's noise threshold of
0.0775, for 85 more GETs (3%) and 332 MB more wire (5%) over the eight;
Q73 alone went from 58 to 80 GETs and from 233 to 301 MB. A host with more
cores has more decode parallelism, and a 16-core run does not say whether
64 partitions gain there. So no cap is added now. ADR-1195's aggregate
partition amendment calls for a run on a second host size. That run
measures Q68 to Q83 at 32 and at the host's derived count, and a cap is
proposed again if they read more there without running faster.

## Amendment (2026-12-27): open question 1 answered, and stage B is not started (#5355)

<!-- amendment-applies: sections="Stage B: a queue of blocks and a block-exact read (deferred, not decided here)|Open questions" pointer="open question 1 amendment" -->

This is the open question 1 amendment. Run R8 of epic #5480 timed ranged GETs
through the server's adapter at 32 permits, three rounds of 2,000 a size, on an
m8gd.4xlarge. Medians of wall time per GET:

| Size | L0 set (median object 3.0 MB) | L1 set (median object 7.2 MB) | Source |
|---|---|---|---|
| 16 KiB | 0.914 ms | 0.769 ms | issue #5355, comment 8124716506 |
| 64 KiB | 0.998 ms | 0.856 ms | issue #5355, comment 8124716506 |
| 512 KiB | 1.110 ms | 0.961 ms | issue #5355, comment 8124716506 |
| 3.4 MB | 1.879 ms | 1.906 ms | issue #5355, comment 8124716506 |

The question predicted 2.3 ms for 3.4 MB and under 0.1 ms for 64 KiB if bytes
were all that counted. They are not: a 64 KiB GET costs half of a 3.4 MB one,
as much as 1.6 to 1.7 MB of a whole read.

**Stage B is not started.** ADR-5480 had authorized it for objects at or under
the whole-object bound and withdraws that (its block queue withdrawal
amendment, which has the reasons and what would reopen it). For row-group
units of larger objects the re-measure's recommendation stands: a block queue
could shrink only their 2.45 GB of the 6.96 GB read (issue #5173, comment
7757101863).
