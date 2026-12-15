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

## Rejected alternatives

## Consequences

## Expected figures for the re-measure

## Changes to other ADRs

## Task decomposition

## Open questions
