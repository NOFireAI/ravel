# ADR-5173: A TopK on `ts` applies its threshold before the fetch

Status: Proposed (2026-12-15), revised the same day after an independent
review returned "accept with changes". Issue #5173, epic #5164. The number
is the issue number. This ADR changes no persistent format and no query
answer. It changes which bytes an `ORDER BY ts [DESC] LIMIT k` over `logs`
fetches. Code references are to the tree at `ec16c82`; the issue's trace
was written at `67dfcf6f2`, which is not an object in the checkout this ADR
was written from, so every line below was re-read at `ec16c82`.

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
  (plan.rs:881-894, 905-910). With fewer such segments than partitions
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

PENDING: context-2

## Decision

PENDING: decision

## Rejected alternatives

PENDING: rejected

## Consequences

PENDING: consequences

## Expected figures for the re-measure

PENDING: figures

## Changes to other ADRs

PENDING: other-adrs

## Task decomposition

PENDING: tasks

## What the review could not determine

PENDING: undetermined

## Open questions

PENDING: open-questions
