# ADR-0118: an exact rollup tier for long-range metrics, bound to the acceleration matrix

Status: Proposed (2026-12-01). Ticket #118, epic #4749.

Builds on ADR-3694 (decision 8: exact acceleration is a matrix and an
oracle, no lossy tier; decision 6: the L2 trigger), the exact acceleration
matrix in `docs/query-engine.md` and its test
`crates/ravel-promql/tests/exact_hour_statistics.rs`, ADR-0593 (L2, the
cross-hour exact run-merge, which owns the name L2), ADR-0913 (the `.magg`
pattern: immutable, snapshot-bound, HEAD-protected derived objects),
ADR-0849 (the snapshot-bound index plane and its lifecycle rule), ADR-0103
(the staleness-after-merge rule), ADR-0019 (retention per ingest hour),
ADR-4561 (the late-commit fence), ADR-4747 (the erasure boundary for
statistics-bearing objects) and ADR-4233 (the retained-data compatibility
contract).

Migration classes touched (ADR-0066 decision 4), per placement option of
decision (a):

- Option A1, the chosen one (catalog-side rollup parts named through a
  manifest from HEAD): class B only, two new derived catalog objects and a
  HEAD that carries a new field.
- Option A2 (catalog-side, referenced from `SnapshotPartRef`): class B.
- Option A3 (data-side objects under a new key prefix): class A for the
  objects and class C for any record that publishes them.
- Option A4 (a record reusing `CompactionRecord`): class C, and class A for
  its objects.

This draft changes no code and no format. It is written for the owner to
answer its questions; no task below starts before approval.

## Context

Line numbers below are approximate, read in this tree (dispatch base, the
commit "docs(cli): say what an advancing run reports for an unnamed refold
hour"). GitHub and object-storage facts come from the dispatch brief of
this task, which quoted them; they are cited by comment id or `s3://` path
and were not re-read here.

### What #118 asks, and how it was split

Issue #118 (open, p2) says that compaction merges within one ingest hour
only, that no key shape exists above one hour, and that a 30-day dashboard
query opens at least one object per hour per shard. It asks for "a second
compaction tier that merges L1 parts across a configurable window (day,
week) for data past a configurable age, at lower sample resolution".

Comment 5396007275 (2026-08-24) splits it in two: (a) a cross-hour exact
merge, now ADR-0593; (b) resolution reduction, which "saves bytes only"
and "if built, it wants to be opt-in and visible, not a transparent tier".
It says count, min and max "merge exactly (min/max under ADR-0023's total
order)" and that "rate/increase/quantile_over_time are not recoverable
from a rollup at all".

Comment 5433209737 (2026-08-27) sets the design requirements, quoted:
"Rollup segments are immutable and produced during maintenance"; "Each
rollup records its resolution and its source coverage in metadata";
"Requests needing min_commit_token visibility read raw"; "Never combine
raw and rollup values for the same time range". Its acceptance: list the
supported and the rejected functions; counter resets and native
histograms correct with known-answer tests; "Erasure and retention process
both raw and rollup objects. A rollup derived from erased raw data is a
deletion leak"; rollup results match raw exactly on a fixture; "A
long-range query moves measurably less S3 data than raw evaluation, stated
against a pre-registered band".

### What ADR-3694 decided

Decision 8 (`docs/adrs/3694-long-range-metrics-exact-economics.md` near
433 to 448): the epic delivers the operator matrix as a document and a
differential test, not a rollup object; "A persistent rollup object, exact
or lossy, is a later ADR that cites this matrix; a lossy resolution, when
it comes, is a request-time opt-in with the resolution and coverage in the
response, never a default. Requests with `min_commit_token` read raw
whatever the matrix says." This is that later ADR, for the exact case
only. Its rejected alternative "A downsampled tier now" (near 480 to 482)
stands: this ADR proposes no lossy tier.

Decision 6 (near 402 to 415) schedules ADR-0593's L2 only when resolve plus
plan plus probe GETs are at least 40 % of `mb_long_range_7d_avg`'s GETs
"after decisions 1 to 3". #3694 comment 6704570952 (2026-11-07, run
mb-h1-20261106T123918Z-78d8e8fa3, L0, no compaction) recorded that share as
1.00 (2 resolve GETs and 17,460 plan GETs, 3,986 MB, no probe or scan) on a
statement graded incorrect at 113 ULP. Whether that run had decisions 1 to
3 in place, and so meets the trigger, is not established, and no change in
this tree schedules L2 (ADR-0593's status line, near 3 to 4, still reads
"implementation not scheduled").

ADR-3694's Context (near 130 to 139) records a finding this ADR depends on
for one option: `CompactionRecord.format_version = 2` already means
"`superseded_record_key` set" (`proto/ravel/commit.proto` near 132 and 145
to 151), so any new record reusing `CompactionRecord` needs version 3 or a
flag.

The #3865 correction to ADR-3694 (near 720 to 732) fixes what "an erasure
is pending" means on metrics: a `.dreq` request listed under `del/`;
`.done` records do not count. This ADR uses that reading throughout.

### What the matrix proves

`docs/query-engine.md` "Exact acceleration matrix" (near 5249 to 5488)
states, for each range-vector function, whether its value over a window
`(eval - range, eval]` is rebuilt bit for bit from per-hour sufficient
statistics. Its test (`crates/ravel-promql/tests/exact_hour_statistics.rs`,
2,372 lines, 82 `#[test]` functions counted in this tree) splits the window
into hour segments `(kH, (k+1)H]`, computes each row's statistic in the
test, combines them and compares with `Evaluator::instant` by bit pattern.
Four facts from that section bound everything below:

1. It proves hour segments only. Nothing in it proves a day segment.
2. "Their partial edge hours are summarised from the window's raw samples
   with the same statistic, so an accelerated read of such a window still
   reads its edge hours raw" (near 5280 to 5284).
3. Staleness markers are dropped before segmenting, and "The order of that
   drop relative to the cross-segment dedup (ADR-0103's amendment requires
   the marker to be filtered after `merge_soa_runs` picks the winner at a
   timestamp) is not exercised: no fixture in the test file has two samples
   at one timestamp" (near 5272 to 5278).
4. The statistics are computed inside the test. "For the scalar rows no
   library code computes a statistic" (near 5262 to 5263). A rollup tier
   needs the statistic and the combination as library code, tested by the
   same oracle.

### What exists in the tree

- Compaction keys are per ingest hour: `l1_part_key` builds
  `t/<tenant>/<signal>/l1/<shard>/<ingest_hour>/...rseg` and
  `compaction_record_key` builds `.../c/<shard>/<ingest_hour>/l1.<h16>.cmt`
  (`crates/ravel-commit/src/keys.rs` near 517 to 562). No key above one
  hour exists.
- Snapshot entries and compaction parts carry event-time bounds:
  `SnapshotEntry.min_event_ts_ns` and `max_event_ts_ns`
  (`proto/ravel/catalog.proto` near 37 to 38), `CompactionPart` fields 9
  and 10 (`proto/ravel/commit.proto` near 115 to 116).
- `SnapshotHead` (`proto/ravel/catalog.proto` near 112 to 147) uses fields
  1 to 10, reserves 11 and 13, and leaves 12 for ADR-0913's
  `SnapshotMaterializationRef` (comment near 140 to 141). The next free
  number is 14. `SnapshotPartRef` (near 149 to 185) ends at field 9,
  `retired_hours`; the next free number is 10.
- `head_format_version_for` (`crates/ravel-catalog/src/snapshot_format/head.rs`
  near 25 to 31) returns 2 exactly when a part ref carries a retired hour,
  else 1; `HEAD_FORMAT_VERSIONS` is `[1, 2]` (near 20), and `validate_head`
  rejects any other version (near 58 to 60).
- `sweep_unreferenced_catalog_objects` (`crates/ravel-maintain/src/sweep.rs`
  near 4214 to 4320) lists `catalog/<signal>/snap/` and
  `catalog/<signal>/idx/` only (near 4229 to 4234; the prefixes near 4436
  to 4448), takes its reference set from HEAD, and deletes an unnamed
  object once it is older than `protection_horizon_ns`, subject to the
  lease and legal-hold check (near 4261 to 4278).
- `data.stats` phases are resolve, plan, probe, scan, keyIndex and fetch
  (`crates/ravel-query/src/phase_accounting.rs` near 16 to 40 and 57 to
  90).
- The default `--max-ingest-lag` is 2 h (`services/ravel-server/src/config.rs`
  near 3995 to 4010; `DEFAULT_MAX_INGEST_LAG_NS`,
  `crates/ravel-catalog/src/config.rs` near 7). The MetricsBench harness
  sets 45 d (`deploy/metricsbench/README.md` near 132 to 136 and 284).
- A fold seals ingest hour `H` only `max_flush_lifetime +
  clock_skew_allowance + fold_safety_margin` after `H` ends, 1 h + 5 min +
  15 min = 1 h 20 min at the defaults (`crates/ravel-catalog/src/config.rs`
  near 206 to 208 and 325 to 332). This ADR calls that sum the seal margin.
- ADR-4561 (Accepted 2026-12-01) leaves a late commit record served and
  kept beside the compaction record of a sealed bucket (decision R6,
  `docs/adrs/4561-late-commit-fence.md` near 90 to 101).
- ADR-0019 retires whole ingest-hour buckets: "Enforcement unit is the
  ingest-hour bucket" (`docs/adrs/0019-age-based-retention.md` near 40 to
  45), and the resolver excludes a tombstoned bucket entirely (near 58 to
  60).

## The baseline

## Decision

### (a) The rollup object

### (b) Eligibility

### (c) No silent approximation

### (d) Build, supersession and sweep

### (e) Erasure and legal hold

### (f) Retention and late data

### (g) Cost, as predictions

## Options considered

## Consequences

## Residuals

## Open owner questions

## Contradictions found, reported and not fixed

## Format rule answers

## Test plan

## Task decomposition

## What this draft did not read
