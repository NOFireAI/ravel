# ADR-0118: an exact rollup tier for long-range metrics, bound to the acceleration matrix

Status: Accepted (2026-12-04). Ticket #118, epic #4749. Its 2026-12-30 amendment changes ADR-5060 decision 9, and the amendment
to ADR-4747 that decision (e) needs (task A1) landed in ADR-4747 on
2026-12-30.

Amends: ADR-4747 (the rollup as a carrier and in the completion rule), ADR-5060 (decision 9, when the rollup tier is built)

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
hour"), except the erasure and retention citations to ADR-4747,
`erasure_rewrite.rs`, `sweep.rs`, `catalog.rs` and `snapshot_resolve.rs`,
which were re-read on `main` at the commit "docs(adr): state the locked
HEAD bound and the tombstone case in 4628" and resolve only there. GitHub and object-storage facts come from the dispatch brief of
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
"Requests needing `min_commit_token` visibility read raw"; "Never combine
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
only. Its rejected alternative "A downsampled tier now" (near 484 to 486)
stands: this ADR proposes no lossy tier.

Decision 6 (near 402 to 415) schedules ADR-0593's L2 only when resolve plus
plan plus probe GETs are at least 40 % of `mb_long_range_7d_avg`'s GETs
"after decisions 1 to 3" (since withdrawn: see the L2 trigger correction
below). #3694 comment 6704570952 (2026-11-07, run
mb-h1-20261106T123918Z-78d8e8fa3, L0, no compaction) recorded that share as
1.00 (2 resolve GETs and 17,460 plan GETs, 3,986 MB, no probe or scan) on a
statement graded incorrect at 113 ULP. The comment calls 1.00 "Decision
6's input ... at the baseline" and says "the trigger itself is evaluated in
Stage 1 (T8) after T2, T3 and T5", so that figure is not the trigger's
evaluation; whether T8 evaluated it is not established here, and no change in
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
   reads its edge hours raw" (near 5275 to 5278).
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
  near 4234 to 4340) lists `catalog/<signal>/snap/` and
  `catalog/<signal>/idx/` only (near 4249 to 4254; the prefixes near 4456
  to 4468), takes its reference set from HEAD, and deletes an unnamed
  object once it is older than `protection_horizon_ns`, subject to the
  lease check (near 4291 to 4295) and the legal-hold re-read at
  `batch.admit` (near 4338 to 4340).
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
  near 8 to 9, 206 to 208 and 325 to 332). This ADR calls that sum the fold
  seal delay. It is not ADR-4561's seal margin, which is 65 min
  (`max_flush_lifetime + clock_skew_allowance`,
  `CompactorConfig::seal_margin_ns`, `crates/ravel-maintain/src/config.rs`
  near 2816).
- ADR-4561 (Accepted 2026-12-01) leaves a late commit record served and
  kept beside the compaction record of a sealed bucket (decisions R4 and
  R6, `docs/adrs/4561-late-commit-fence.md` near 80 to 101).
- ADR-0019 retires whole ingest-hour buckets: "Enforcement unit is the
  ingest-hour bucket" (`docs/adrs/0019-age-based-retention.md` near 40 to
  45), and the resolver excludes a tombstoned bucket entirely (near 58 to
  60). In the code that holds for the listing path, which checks the
  tombstone (`crates/ravel-catalog/src/catalog.rs` near 3192 and 3921 to
  3936); a snapshot-served hour drops its entries only once a fold has
  recorded it in `retired_hours` (`extract_into`,
  `crates/ravel-catalog/src/snapshot_resolve.rs` near 126 to 157), and a
  HEAD folded before the tombstone keeps naming them until then (#4747
  comment 7316771251).

## The baseline

Measured 2026-12-01 on #3941: readout comment 7312711199, detail comment
7312712575, the two corrections to both in comment 7313468170 (the rollup's
baseline is the windowed pass, not the series listing; the slow windows
opened 56 to 60 segments), pre-registration comment 7306697188, run
mb-3941r-20261201T092735Z-c3ef576ff, outputs under
`s3://ravel-clickbench-e28771/metricsbench/mb-3941r-20261201T092735Z-c3ef576ff/out-run/`
(`stamps.json`, `readback-l1.json`). Run r resumed run
mb-3941l1d-20261124T013820Z-6291f81c4 (run d) at its compaction step. Every
row names what it counts. "Derived" rows give their arithmetic and were
not measured.

| Figure | Value | What it counts | Measured or derived | Source |
|---|---|---|---|---|
| Series | 10,000 | MetricsBench `history` profile series, 15 s interval | measured 2026-11-24 | run d ingest report, `s3://ravel-clickbench-e28771/metricsbench/mb-3941l1d-20261124T013820Z-6291f81c4/out-run/ingest.json` |
| Event span | 30 days, 2,592,000 s, 172,800 points per series | event time written | measured 2026-11-24 | same |
| Points generated | 1,724,541,945 (1,728,000,000 declared) | points the generator sent | measured 2026-11-24 | same |
| Accepted float samples | 1,552,087,844 | float samples admitted, none rejected | measured 2026-11-24 | same |
| Accepted native histograms | 172,454,101 | histogram samples admitted, none rejected | measured 2026-11-24 | same |
| Accepted total | 1,724,541,945 | 1,552,087,844 + 172,454,101, equal to points generated | derived | arithmetic on the two rows above |
| Histogram series-equivalents | about 998 | 172,454,101 / 172,800 = 997.998 | derived | arithmetic; so the read-back's 1,000 histogram series are among the 10,000 |
| Float series-equivalents | about 8,982 | 1,552,087,844 / 172,800 = 8,981.99 | derived | arithmetic |
| Shards | 4 | shard count of the tenant | measured 2026-12-01 | detail comment 7312712575, per-bucket table |
| Ingest hours | 498745 to 498750, 6 hours | ingest hours holding the backfill | measured 2026-12-01 | detail comment 7312712575: 498746 to 498749 compacted by run r, 498745 and 498750 already compacted by run d |
| Buckets | 24 | shard x ingest hour, 4 x 6; not the 2,880 (4 x 720) a live 30-day ingest would make | derived | arithmetic |
| Event days per ingest hour | about 5 on an even split; not established per hour | 30 event days over 6 ingest hours. The hours are not equal: the 16 buckets of hours 498746 to 498749 hold 7 parts each and the 8 of hours 498745 and 498750 one each (L1 parts row), and `segmentsOpened` in `readback-l1.json` steps at windows 8, 15 and 22 of each probe, which fits about 7 event days in each middle hour | derived | arithmetic; the event bounds of each hour and part were not read |
| Ingest hours one event day spans, steady state, 2 h lag | at most 27 | one hour before the day (the 10 min future-skew bound), the day's 24, and 2 for the lag; the brief's own figure is 24 to 26; which boundary convention the admission hour uses was not read | derived | arithmetic on `docs/consistency-model.md` near 513 to 520 |
| L0 data objects | 87,609 | data objects at L0, inherited from run d | measured 2026-11-24 | `stamps.json`, `ravel_only.l0.objects.data` |
| L0 object bytes | 20,000,162,508 B | stored object bytes at L0, inherited from run d | measured 2026-11-24 | `stamps.json` |
| L1 parts | 120 | parts after compaction: 8 published by run d on image 7a92b76, 112 written by run r (7 per bucket in 16 buckets), 32 of them on keys run d had PUT without publishing | measured 2026-12-01 | readout comment 7312711199 |
| L1 object bytes | 11,986,560,171 B | sum of catalog `object_size` over the 120 parts | measured 2026-12-01 | readout comment 7312711199 |
| L1 over L0 bytes | 0.599 | 11,986,560,171 / 20,000,162,508 | derived | arithmetic; not attributable to compaction alone (last row) |
| Parts per bucket | 5 on average: 7 in each of 16 buckets, 1 in each of 8 | 120 / 24 | derived | arithmetic; the per-bucket counts are in the L1 parts row |
| Series listing, wall | 1,675 ms | `/api/v1/series` over L1, 10,000 of 10,000 series, first cold call | measured 2026-12-01 | `readback-l1.json` |
| Series listing, requests | 240 GETs (230 fetch misses, 10 catalog), 235,386,986 B returned by successful GETs | process-wide store counters (`process_store_get_delta`, `process_store_get_bytes_delta`), because a listing carries no per-statement stats; the bytes are object bytes with a ranged read counted as its range, not wire bytes (readout comment 7312711199) | measured 2026-12-01 | `readback-l1.json`; a control the rollup should leave unchanged, since a rollup answers range functions, not series discovery |
| Windowed counts | 90 calls | 3 probes (two float, one histogram) x 30 one-day `count_over_time` windows, each selector matching 1 to 2 series (median 1); the oldest window of each probe has a `range_ms` of 86,385,001, 15 s short of a day | measured 2026-12-01 | `readback-l1.json` |
| Window alignment | each ends 5,265,000 ms (01:27:45) past a UTC midnight, 1,665,000 ms (27 min 45 s) past an hour | where each one-day window ends; successive windows step back one day | measured 2026-12-01 | `readback-l1.json` |
| Windowed counts, wall | 9,634 to 23,684 ms, median 11,274 ms | wall per call over the 90 | measured 2026-12-01 | `readback-l1.json` |
| Segments opened per call | 29 to 60, median 31 over the 90 (31, 32 and 31 per probe; counted with commit tokens, 25 to 56 without: see the overtaken-statements amendment below) | `accounting.segmentsOpened` per statement | measured 2026-12-01 | `readback-l1.json`, `readback.query_stats`, each statement's `data.stats` |
| Store GETs per call | 9 to 15, median 9 | `accounting.s3GetRequests`, equal to the phases' `s3GetRequests` summed | measured 2026-12-01 | same |
| Wire bytes per call | median 37 B, max 2,021,790 B (a histogram call) | GET wire bytes: the phases' `s3GetWireBytes` summed, equal to `accounting.s3GetBytes` | measured 2026-12-01 | same; comment 7313468170 |
| LISTs per call | 5 to 9, median 5 | `accounting.s3ListRequests` | measured 2026-12-01 | same |
| Probe bytes from cache per call | 52,118,593 to 115,072,795 B | the probe phase's `cacheServedBytes`: object bytes served from the server's cache, not wire bytes | measured 2026-12-01 | same |
| Plan bytes from cache per call | 1.6 to 3.7 MB (1,638,400 to 3,696,572 B) | the plan phase's `cacheServedBytes` | measured 2026-12-01 | same |
| Decompressed bytes per call | 0.66 to 1.33 MB per float call, 4.8 to 9.6 MB per histogram call (660,877 to 1,329,240 B and 4,782,035 to 9,648,416 B) | `accounting.decompressedBytes`: decompressed sample bytes | measured 2026-12-01 | same |
| What bounds the windows | probing about 30 segment catalogs from cache, not store requests or wire bytes (Run A: decoded one after another behind one read-gate permit; see the overtaken-statements amendment below) | the ratio of the probe-from-cache bytes to the wire bytes above | derived | the four rows above |
| Slow windows | windows 8, 15 and 22 of each probe (0-based): 56 to 60 segments, 20.9 to 23.7 s | `segmentsOpened` of those calls; the detail comment says 56 to 59, which comment 7313468170 corrects to 56 to 60 | measured 2026-12-01 | `readback-l1.json`; detail comment 7312712575; comment 7313468170. The readout says why is not established. Hypothesis, derived and not tested: such a window crosses from one ingest hour's parts into the next (an even split of 30 days over 6 ingest hours would put a boundary about every 5 windows, and 8, 15 and 22 are 7 apart; the event span of each ingest hour was not read, so this neither confirms nor refutes it) |
| Server memory | 5.82 GiB peak of an 8 GiB cap (6 GiB budget) | ravel-server resident memory during the windowed counts, 30 s samples | measured 2026-12-01 | readout comment 7312711199 (5.82 GiB, 8 GiB cap); detail comment 7312712575 (6 GiB budget) |
| Compaction wall | 43.8 min (2,628,038 ms) | compaction of 16 buckets | measured 2026-12-01 | readout comment 7312711199 (43.8 min); `stamps.json` `stage1.l1_compact.wall_ms` and detail comment 7312712575 (ms) |
| L1 fold wall | 57.5 min (3,447,508 ms) | the fold over the L1 parts | measured 2026-12-01 | readout comment 7312711199 (57.5 min); `stamps.json` `stage1.l1_fold.wall_ms` and detail comment 7312712575 (ms) |
| L0 read-back | a 504 at 120,005 ms after 48,199 GETs and 10,959,775,376 B | the same read-back on run d at L0 | measured on run d | readout comment 7312711199 |

Limits the readout states, carried here: one cold call each, so no
variance; run, image and machine all differ from the L0 run, so the
L1-minus-L0 change is not attributable to compaction alone. No 30-day range
query and no 30-day window was run on either level: every 30-day figure in
this ADR "from L1" is derived, and is marked so.

The geometry matters to every cost formula below. The baseline is a
backfill: 24 buckets, each L1 part holding the several event days of its
ingest hour (about five on an even split; derived, since no part's event
bounds were read). A live
tenant at the 2 h default lag would hold one event day in up to 27 ingest
hours per shard (derived above), each part spanning a few event hours. The
predictions in decision (g) state which geometry they assume.

## Decision

Accepted (2026-12-04). Each subsection states the rule, the options
weighed and why one won, and the owner question it rests on, if any
("Open owner questions" below). The tier is called the rollup tier everywhere in this ADR, never
L2: ADR-0593 owns that name.

Out of scope, by decision: a tier coarser than the one chosen in (a) (a
week or month object, or per-day statistics as a second level); any
approximation or lossy resolution (ADR-3694 decision 8 makes that a
request-time opt-in in its own ADR); recording rules; ADR-0593's exact L2.

### (a) The rollup object

(A histogram row's schema family has a third state, for an hour that holds
more than one family: see the absent-object amendment below.)

**Rule.** A rollup is a set of immutable catalog objects for one tenant,
signal `metrics` and one UTC event day `D`, across all shards. It holds,
for each series with a sample in `D`, one row per event hour of `D` that
holds a sample, and each row holds the sufficient statistics the matrix
names for the rows the tier serves (decision (b)), at hour resolution.

What a float hour row holds, each field named from the matrix's
"Sufficient statistic" column, with the fixed widths the cost formula of
decision (g) uses:

| Field | Width | Matrix rows it serves |
|---|---|---|
| sample count | 4 B | `count_over_time`, `present_over_time`, `absent_over_time`, and the count of `delta`, `increase`, `rate` |
| the hour's own `min_over_time` fold | 8 B | `min_over_time` |
| the hour's own `max_over_time` fold | 8 B | `max_over_time` |
| first sample, timestamp and value | 16 B | `resets`, `changes`, `delta`, `increase`, `rate` |
| last sample, timestamp and value | 16 B | `last_over_time`, `resets`, `changes`, `irate`, `idelta`, `delta`, `increase`, `rate` |
| second-last sample, timestamp and value | 16 B | `irate`, `idelta` |
| in-hour reset count (adjacent pairs with `b < a`) | 4 B | `resets`, and the witness for the `increase` and `rate` condition |
| in-hour changes count (adjacent pairs with `b != a`, two NaNs equal) | 4 B | `changes` |
| reset correction: the earlier value of each in-hour reset pair, summed in time order | 8 B | `increase`, `rate` |

That is 84 B per row (4 + 8 + 8 + 16 + 16 + 16 + 4 + 4 + 8), so 2,016 B
per series and day when all 24 hours hold samples (derived). A row carries
no sum, compensated sum, moment or quantile state: the RAW ONLY rows are
never answered from a rollup (decision (b)), so storing their statistics
would add bytes and no answer.

A native-histogram hour row holds, from the matrix's histogram table: the
sample count; the schema family (exponential, or custom with one set of
bounds, stored by value so bit-pattern equality can be tested); the
hour's minimum scale; the first, last and second-last histogram with their
timestamps; the in-hour reset count (`FloatHistogram::detect_reset`) and
changes count (not `FloatHistogram::equals`); and the reset correction, the
earlier histogram of each in-hour reset pair summed in time order. Its
width depends on the bucket count of the stored histograms, which this
ADR does not know for the baseline tenant (decision (g)).

A row also records which sample kinds the series held in that hour. An
hour in which one series holds both float and histogram samples is
stored as "mixed" with no statistics, and is read raw (decision (b)).

**Layout.** Two new object kinds under the existing
`t/<tenant>/catalog/metrics/idx/` prefix, which the catalog sweep already
lists (`sweep.rs` near 4249 to 4254 and 4466 to 4468):

- A rollup part, suffix `.rday`, key `idx/<day>.<hash16>.rday`, content
  addressed. A versioned envelope with a checksum per section, holding:
  the label dictionary and the series metadata of the series it covers,
  sorted by series id (canonical series identity, ADR-0005), so a selector
  is matched inside the rollup and no raw segment is opened to resolve it;
  a row index from series to the byte offset of its rows; and the rows,
  24 hour slots per series behind a presence bitmap. A day is cut into
  parts by series-id range under a byte ceiling, the L1 part shape
  (`first_series_id`, `last_series_id`, `proto/ravel/commit.proto` near
  108 to 109).
- A rollup manifest, suffix `.rroot`, one per HEAD edition that names any
  rollup, content addressed. For each day it lists the day, the 24 hourly
  coverage digests and the ingest-hour range of its sources (below), and
  for each part its key, blake3, size, series-id range and the offsets of
  its dictionary and row index, so a reader issues ranged GETs without a
  footer read.
- `SnapshotHead` field 14, a `SnapshotRollupRef` (manifest key, blake3,
  size). Absent means no rollup, and a reader reads raw. Because HEAD
  carries a new field, a HEAD that carries it is version 3 ("Format rule
  answers").

**Source coverage, and how a day finds its parts.** Rollups are per event
day while parts are per ingest hour. Each event hour of a day's rollup
binds to the exact set of snapshot entries, of every shard, whose
event-time bounds (`SnapshotEntry.min_event_ts_ns` and `max_event_ts_ns`,
`proto/ravel/catalog.proto` near 37 to 38) overlap that hour under the
overlap test the resolve applies (`docs/catalog-and-mvcc.md` near 3703 to
3704 and 4008 to 4011), each entry identified by its content hash
(`SnapshotEntry.content_hash`, field 7, near 35), with the entries of
retired hours (`SnapshotPartRef.retired_hours`, near 177 to 185) left out
as resolve leaves them out. Each `.rday` part's header stores the sorted
lists, for inspection and audit; the manifest stores only the blake3 of
each hour's list (the hourly coverage digest) and the ingest-hour range the
day's sources sit in, so the manifest a reader GETs per statement grows by
about 800 B per day (24 digests of 32 B and the range), not by the source
count. The builder finds the entries through those bounds, searching only
ingest hours from `start(D) - max_future_skew` to `end(D) +
max_ingest_lag`, where the admission bounds can have put a sample of `D`
(`docs/consistency-model.md` near 513 to 520): at most 27 ingest hours per
shard at the 2 h default (derived in the baseline table), and about 1,105
on the bench's 45 d (derived: 45 x 24 + 24 + 1). The reader recomputes each
served hour's list from the snapshot it resolved for the statement and
uses the hour only when the digests are equal.

The binding is per hour, not per day, because a statement's resolve keeps
only the entries that overlap its window: every entry overlapping a whole
hour inside the window is in the resolved set, but an entry that overlaps
only the part of the day outside the window may not be, so a per-day
digest would fail on every window that covers part of a day. A late
commit, a compaction, an erasure rewrite, a retention tombstone or a
retired hour each changes the lists of the hours it touches, so each makes
those hours unusable without any other check. This is the "source coverage
in metadata" #118 comment 5433209737 asks for; the "resolution" it asks to
be recorded is an envelope field, one hour in version 1.

Why entries and not parts: a series' samples for one event hour can sit in
several entries (several ingest hours, or an L1 part beside a late L0
record, ADR-4561 R6), and the evaluator merges them, dedups equal
timestamps and only then drops staleness markers (ADR-0103's amendment,
`docs/adrs/0103-order-insensitive-aggregation-pushdown.md` near 415 to
430). Per-entry or per-part statistics of the same hour cannot be combined
exactly: a sample count double-counts a duplicate, and `changes`, `resets`
and `irate` need the adjacent pairs of the merged stream. So a row is
computed from the merged stream of every source of its hour, and the
rollup binds to all of them at once.

**Options weighed.**

- Resolution. (i) Per-hour statistics in one object per event day (chosen):
  keeps the matrix's hour proof as it is, lets a window use any whole hour
  and read only its partial edge hours raw, and keeps the rate condition at
  one reset per hour. (ii) Per-day statistics: about 24 times fewer rows,
  but the matrix proves no day segment, so the matrix test would first
  need day segments as its own task; under it the `increase`, `rate` and
  histogram-rate condition becomes at most one reset per day, which a
  restarted process breaks more often; and a window can use only whole
  days, so a one-day window not aligned to midnight reads all of itself
  raw. (iii) One object per event hour: the same rows in 24 times as many
  objects, so 24 times the GETs per day read. (i) wins on proof and
  coverage at a storage cost decision (g) states.
- Placement. A1, the chosen catalog-side manifest above. A2, a rollup bound
  to one snapshot part's blake3, the ADR-0913 `.magg` shape (ADR-0913
  section 2a, `docs/adrs/0913-declared-exact-materialisation.md` near 217
  to 247), referenced from `SnapshotPartRef` field 10: it inherits a proven
  lifecycle, but a part covers a range of ingest hours (ADR-0063) and a
  day's sources span up to 27 of them across part boundaries, and per-part
  statistics of one hour do not combine (above). A3, data-side objects
  under a new key prefix (for example `t/<tenant>/m/r/<day>/`): no listing
  reaches it today, so the resolver needs a new LIST per query and the
  sweep a new deletion path; retention and erasure are per ingest hour and
  the day key fits neither (ADR-0593 decision 4 hit the same wall for
  cross-hour records); and it needs a new versioned binary layout and key
  prefix. A4, a record reusing `CompactionRecord` (for example `level = 3`)
  in the hourly namespace: version 2 is taken, so it needs version 3 or a
  flag, and an event-day object has no single ingest hour to live under.
  A1 wins because it is derived data like `.cstat` and `.kidx`, is
  protected and swept by the mechanism that already protects and sweeps
  them, and costs one HEAD field and two object kinds.

**Owner question.** Question 4 (per-hour or per-day) if the evidence of
decision (g) does not settle it. The recommendation is per-hour.

### (b) Eligibility

(Rules 10 to 14, for the shared fetch, the plan, both evaluation paths,
segment admission and distributed queries, are in the build-now amendment
below. Step 7's open point is closed, and a named object that the store no
longer holds is covered, in the absent-object amendment below.)

**The matrix, copied.** The two tables below are copied from
`docs/query-engine.md` "Exact acceleration matrix" (near 5349 to 5370 and
5380 to 5410) with every column, unchanged. The float table has 20 rows
and the native-histogram table 29, 49 in all (counted in this tree). The
copy is for the reader of this ADR; the normative matrix stays in
`docs/query-engine.md`, and a row that changes there changes what the tier
may serve.

| Function | Verdict | Sufficient statistic | Condition | Test |
|---|---|---|---|---|
| `count_over_time` | EXACT | hour sample count, summed as an integer | none | `count_over_time_exact_from_hour_counts` |
| `min_over_time` | EXACT | the hour's own `min_over_time` fold (`min_over_time` in `functions/over_time.rs`), folded again over the hours in time order | none | `min_over_time_exact_from_hour_fold` |
| `max_over_time` | EXACT | the hour's own `max_over_time` fold, folded again over the hours in time order | none | `max_over_time_exact_from_hour_fold` |
| `last_over_time` | EXACT | the hour's last sample | none | `last_over_time_exact_from_hour_last_sample` |
| `present_over_time` | EXACT | whether the hour holds a sample | none | `present_over_time_exact_from_hour_presence` |
| `absent_over_time` | EXACT | whether the hour holds a sample | none | `absent_over_time_exact_from_hour_presence` |
| `resets` | EXACT | in-hour count of adjacent pairs with `b < a`, plus the hour's first and last value so that each boundary pair is counted | none | `resets_exact_from_hour_pairs_and_edges` |
| `changes` | EXACT | in-hour count of adjacent pairs with `b != a` (IEEE `!=`, with two NaNs counting as equal, `changes` in `functions/rate.rs`), plus the hour's first and last value | none | `changes_exact_from_hour_pairs_and_edges` |
| `irate` | EXACT | the hour's last two samples, timestamps included | none | `irate_exact_from_hour_last_two_samples` |
| `idelta` | EXACT | the hour's last two samples, timestamps included | none | `idelta_exact_from_hour_last_two_samples` |
| `delta` | EXACT | first and last sample with timestamps, and the sample count; the combination ports `extrapolated_rate` (`functions/rate.rs`) | none | `delta_exact_from_hour_endpoints` |
| `increase` | EXACT UNDER CONDITION | first and last sample with timestamps, the sample count, and the earlier value of each in-hour reset pair summed in time order; boundary resets and hour sums are added in time order, then extrapolated as `extrapolated_rate` does | at most one counter reset inside each hour segment (a reset across an hour boundary counts toward neither hour); fails on `two_resets_one_hour` over `(0m,120m]`, evaluator `0x402401dca01dca00`, combined `0x402401dca01dca01` | `increase_exact_with_one_reset_per_hour`, `increase_condition_fails_on_two_resets_in_one_hour` |
| `rate` | EXACT UNDER CONDITION | as `increase` | as `increase`; fails on `two_resets_one_hour` over `(0m,120m]`, evaluator `0x3f56c38a61fb357a`, combined `0x3f56c38a61fb357b` (the matrix now pins evaluator `0x3f56c38a61fb357b` and combined `0x3f56c38a61fb357c`: see the overtaken-statements amendment below) | `rate_exact_with_one_reset_per_hour`, `rate_condition_fails_on_two_resets_in_one_hour` |
| `sum_over_time` | RAW ONLY | per-hour compensated sum (`kahan_sum_inc`), combined by the same compensated sum over the hours | differs on `rounding` over `(0m,180m]`, evaluator `0x405c5147ae147ae2`, combined `0x405c5147ae147ae1` | `sum_over_time_raw_only_compensated_hour_sums_differ` |
| `avg_over_time` | RAW ONLY | per-hour incremental mean times the hour count, compensated sum over the hours, divided by the total count | differs on `rounding` over `(0m,180m]`, evaluator `0x4022e0da740da742`, combined `0x4022e0da740da741` | `avg_over_time_raw_only_weighted_hour_means_differ` |
| `stdvar_over_time` | RAW ONLY | per-hour compensated Welford `(count, mean, M2)`, merged by Chan's pairwise formula | differs on `rounding` over `(0m,180m]`, evaluator `0x4087624c8ae66094`, combined `0x4087624c8ae66095` | `stdvar_over_time_raw_only_merged_hour_moments_differ` |
| `stddev_over_time` | RAW ONLY | as `stdvar_over_time`, then the square root | differs on `rounding` over `(0m,180m]`, evaluator `0x403b5ad6eadfdf79`, combined `0x403b5ad6eadfdf7a` | `stddev_over_time_raw_only_merged_hour_moments_differ` |
| `quantile_over_time` | RAW ONLY | per-hour quantile, combined by the same quantile over the hour results; only the window's full multiset of values reproduces the evaluator, and that is the raw data | differs on `rounding` over `(0m,180m]` at 0.5, evaluator `0x3fd3333333333333` (0.3), combined `0x3fe0000000000000` (0.5) | `quantile_over_time_raw_only_median_of_hour_medians_differs` |
| `predict_linear` | RAW ONLY | per-hour regression sums `(n, Σx, Σy, Σxy, Σx²)`, `x` in seconds from the evaluation timestamp, added over the hours | differs on `rounding` over `(0m,180m]` at 600 s, evaluator `0x401303a9f975b340`, combined `0x401303a9f975b348` | `predict_linear_raw_only_summed_hour_moments_differ` |
| `deriv` | RAW ONLY | as `predict_linear`, with `x` measured from the window's first sample | differs on `rounding` over `(0m,180m]`, evaluator `0xbf4baa157caa451d`, combined `0xbf4baa157caa4526` | `deriv_raw_only_summed_hour_moments_differ` |

| Function | Kind | Verdict | Sufficient statistic | Condition | Test |
|---|---|---|---|---|---|
| `histogram_count(increase(h[w]))` | exponential | EXACT UNDER CONDITION | first and last histogram with timestamps, the sample count, the hour's minimum scale, and the earlier histogram of each in-hour reset pair (`FloatHistogram::detect_reset`) summed in time order; the combination ports `histogram_rate` and its extrapolation with the library's `copy_to_scale`, `sub_assign`, `add_assign` and `mul` | at most one histogram reset inside each hour segment; fails on `hist_two_resets_one_hour` over `(0m,120m]`, evaluator `0x403401dca01dca00`, combined `0x403401dca01dca01` | `histogram_count_exact_with_one_reset_per_hour`, `histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_count(increase(h[w]))` | custom | EXACT UNDER CONDITION | as exponential | as exponential; fails on `hist_custom_two_resets_one_hour` over `(0m,120m]`, evaluator `0x403401dca01dca00`, combined `0x403401dca01dca01` | `histogram_count_custom_buckets_exact_with_one_reset_per_hour`, `custom_histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_sum(rate(h[w]))` | exponential | EXACT UNDER CONDITION | as `histogram_count` | as `histogram_count`; fails on both exponential two-reset fixtures over `(0m,120m]`, evaluator `0x3f56c38a61fb357b`, combined `0x3f56c38a61fb357c` | `histogram_sum_exact_with_one_reset_per_hour`, `histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_sum(rate(h[w]))` | custom | EXACT UNDER CONDITION | as `histogram_count` | as `histogram_count`; fails on `hist_custom_two_resets_one_hour` over `(0m,120m]`, evaluator `0x3f56c38a61fb357b`, combined `0x3f56c38a61fb357c` | `histogram_sum_custom_buckets_exact_with_one_reset_per_hour`, `custom_histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_quantile(0.9, rate(h[w]))` | exponential | EXACT UNDER CONDITION | as `histogram_count`, then `histogram::histogram_quantile` | as `histogram_count`; fails on `hist_two_resets_one_hour_offset` over `(0m,120m]`, evaluator `0x400feaf9372573ad`, combined `0x400feaf9372573ab` | `histogram_quantile_exact_with_one_reset_per_hour`, `histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `histogram_quantile(0.9, rate(h[w]))` | custom | EXACT UNDER CONDITION | as exponential | as `histogram_count`; on `hist_custom_two_resets_one_hour` over `(0m,120m]` the quantile agrees (`0x3fe0000000000000`) while `histogram_count` and `histogram_sum` of the same reduced histogram differ, so the row keeps the condition | `histogram_quantile_custom_buckets_exact_with_one_reset_per_hour`, `custom_histogram_rows_condition_fails_on_two_resets_in_one_hour` |
| `delta` | exponential | EXACT | first and last histogram with timestamps, the sample count and the hour's minimum scale; no reset correction | none | `delta_histogram_exact_from_hour_endpoints` |
| `delta` | custom | EXACT | as exponential | none | `delta_custom_histogram_exact_from_hour_endpoints` |
| `irate` | exponential | EXACT | the hour's last two histograms, timestamps included; the combination ports `instant_value_hist` | none | `irate_histogram_exact_from_hour_last_two_samples` |
| `irate` | custom | EXACT | as exponential | none | `irate_custom_histogram_exact_from_hour_last_two_samples` |
| `idelta` | exponential | EXACT | as `irate` | none | `idelta_histogram_exact_from_hour_last_two_samples` |
| `idelta` | custom | EXACT | as `irate` | none | `idelta_custom_histogram_exact_from_hour_last_two_samples` |
| `resets` | exponential | EXACT | in-hour count of adjacent pairs where `detect_reset` holds, plus the hour's first and last histogram so that each boundary pair is counted | none | `resets_histogram_exact_from_hour_pairs_and_edges` |
| `resets` | custom | EXACT | as exponential | none | `resets_custom_histogram_exact_from_hour_pairs_and_edges` |
| `changes` | exponential | EXACT | in-hour count of adjacent pairs that are not `FloatHistogram::equals`, plus the hour's first and last histogram | none | `changes_histogram_exact_from_hour_pairs_and_edges` |
| `changes` | custom | EXACT | as exponential | none | `changes_custom_histogram_exact_from_hour_pairs_and_edges` |
| `count_over_time` | exponential | EXACT | hour sample count, summed as an integer | none | `count_over_time_histogram_exact_from_hour_counts` |
| `count_over_time` | custom | EXACT | as exponential | none | `count_over_time_custom_histogram_exact_from_hour_counts` |
| `present_over_time` | exponential | EXACT | whether the hour holds a histogram | none | `present_over_time_histogram_exact_from_hour_presence` |
| `present_over_time` | custom | EXACT | as exponential | none | `present_over_time_custom_histogram_exact_from_hour_presence` |
| `absent_over_time` | exponential | EXACT | whether the hour holds a histogram | none | `absent_over_time_histogram_exact_from_hour_presence` |
| `absent_over_time` | custom | EXACT | as exponential | none | `absent_over_time_custom_histogram_exact_from_hour_presence` |
| `last_over_time` | exponential | EXACT | the hour's last histogram | none | `last_over_time_histogram_exact_from_hour_last_sample` |
| `last_over_time` | custom | EXACT | as exponential | none | `last_over_time_custom_histogram_exact_from_hour_last_sample` |
| `sum_over_time` | exponential | RAW ONLY | per-hour `sum_histograms`, combined by `sum_histograms` over the hour sums | differs on `hist_two_resets_one_hour` and `hist_two_resets_one_hour_offset` over `(34m,167m]`, and on `hist_staleness` over `(0m,180m]`, `(0m,120m]` and `(34m,167m]` | `sum_over_time_histogram_raw_only_hour_sums_differ` |
| `sum_over_time` | custom | RAW ONLY | as exponential | differs on `hist_custom_buckets` over `(0m,180m]`, `(0m,120m]` and `(34m,167m]`, and on `hist_custom_two_resets_one_hour` over `(34m,167m]` | `sum_over_time_custom_histogram_raw_only_hour_sums_differ` |
| `avg_over_time` | exponential | RAW ONLY | as `sum_over_time`, divided by the total count | differs on the same fixtures and windows as `sum_over_time` | `avg_over_time_histogram_raw_only_hour_sums_differ` |
| `avg_over_time` | custom | RAW ONLY | as exponential | differs on the same fixtures and windows as `sum_over_time` | `avg_over_time_custom_histogram_raw_only_hour_sums_differ` |
| `min_over_time`, `max_over_time`, `stddev_over_time`, `stdvar_over_time`, `quantile_over_time`, `predict_linear`, `deriv` | both | NO VALUE | none: `histogram_over_time` drops the series (`HistOverTime::Drop`) | none | `float_only_range_functions_drop_histogram_windows` |

**Rows the tier serves.** Every EXACT row (11 float, 18 histogram) and
every EXACT UNDER CONDITION row (2 float, 6 histogram), with the condition
checked through a stored witness (below). The NO VALUE row is served by
dropping a histogram series, as the evaluator does, which the row's test
pins. The RAW ONLY rows (7 float, 4 histogram) are never served: a
statement using one reads raw. Counted from the tables: 11 + 2 + 7 = 20
float rows; 18 + 6 + 4 + 1 = 29 histogram rows. For native histograms the
tier serves exactly the forms the matrix names (`histogram_count(increase(...))`,
`histogram_sum(rate(...))`, `histogram_quantile(0.9, rate(...))` and the
bare `delta`, `irate`, `idelta`, `resets`, `changes`, `count_over_time`,
`present_over_time`, `absent_over_time` and `last_over_time`). Any other
form, a bare `rate(h[w])` returning a histogram or `histogram_quantile` at
another level among them, reads raw until the matrix adds its row. A
subquery as the range argument reads raw: the matrix has no row for it
(near 5471 to 5474).

**How the planner proves a statement eligible.** All of these, decided
before any rollup byte is fetched, except the per-series checks of step 7,
which read the rows and, for the kind rule and the reset count of a raw
hour, that hour's raw samples:

1. **Shape.** The range argument is a matrix selector under a served row.
   Outer aggregation and arithmetic are unchanged: they consume the same
   per-series values whichever source produced them.
2. **No `min_commit_token`.** A request carrying one reads raw, whatever
   the matrix says (ADR-3694 decision 8, near 446 to 448).
3. **No pending erasure.** No `.dreq` request is among the resolved
   snapshot's pending erasures for the tenant and signal; `.done` records
   do not count (ADR-3694, #3865 correction, near 720 to 732). A pending
   request applies query-time exclusion to raw records, which a rollup
   cannot apply, so the whole statement reads raw.
4. **A rollup manifest.** HEAD names one, it decodes, its blake3 and
   version check. Otherwise raw.
5. **The window, per evaluation step.** With `t` the step's time, or the
   `@` value when the selector carries one, the window is
   `(t - offset - range, t - offset]`. A range function selects exactly
   its window: the plan carries the matrix selector's own `range`, and the
   instant lookback applies only to instant selectors
   (`crates/ravel-promql/src/plan.rs` near 27 to 31;
   `Evaluator::eval_matrix_selector`, `crates/ravel-promql/src/eval.rs`
   near 1241 to 1252, takes `window_start` as the selection time less
   `range`). So lookback plays no part in eligibility. The whole hours
   `(kH, (k+1)H]` inside the window are candidates; the partial hours at
   each edge are read raw, as the matrix prescribes. A window shorter than
   one whole hour reads raw.
6. **Coverage, per hour.** A candidate hour of day `D` is served only when
   the manifest lists `D` and that hour's coverage digest equals the digest
   recomputed from the statement's resolved snapshot (decision (a)), taken
   after the event-time filter and before any selector routing or
   dictionary pruning (ADR-3694 decisions 1 to 3), which drop entries for
   reasons a rollup does not share. Otherwise that hour reads raw, for
   every series.
7. **Per series and hour.** For each matched series, a row stored as
   "mixed" makes that hour raw. A series that holds float samples in some
   hours of the window and histogram samples in others, however each hour
   is read (rollup row, raw edge hour or raw stale hour), sends the
   statement raw as a whole: the matrix's float and histogram fixtures are
   disjoint, so it proves no window in which a series changes kind. For
   `increase`, `rate` and the six histogram rate rows (three forms, each
   for both schema kinds), a row whose in-hour reset count is 2 or more
   fails the condition, and that hour is raw. A raw hour is raw for every series
   of the statement, so the combination sees one source per hour.
   **Open point, not proven by the matrix.** The matrix's condition holds
   for every hour segment, the raw edge hours included, and a raw hour
   "summarised ... with the same statistic" sums its reset corrections
   inside the hour, which is the combination that fails on
   `two_resets_one_hour` (the `increase` and `rate` rows,
   `exact_hour_statistics.rs` near 1021 to 1045). So reading a two-reset
   hour raw is exact only if that hour feeds its corrections to the
   combination one by one in time order, and no fixture proves that mixed
   form; and the rule above checks the witness on rollup rows, not on raw
   edge or stale hours. Until task R1 adds a fixture that proves a form, the
   default of decision (c) applies: a statement under one of these eight
   rows whose window holds an hour, rollup or raw, with two or more resets
   reads raw as a whole.
8. **Staleness.** The builder computes each row from the merged stream of
   the hour's sources after `merge_soa_runs` picks the winner at each
   timestamp and only then drops `STALE_NAN_BITS` markers (ADR-0103's
   amendment, near 415 to 430), and a raw hour does the same. The matrix
   has never exercised that order (Context, fact 3). Task P1 adds the
   missing fixture, two samples at one timestamp across two sources with a
   marker winning one and losing the other, and no row is served before it
   passes.
9. **Native-histogram schema families.** Each row carries its family. A
   window whose hours differ in family gives no value, on both paths; the
   matrix pins that (`histogram_rows_exact_where_the_window_mixes_schemas_or_bounds`,
   near 5321 to 5330), so mixing is served, not refused.

A range query applies steps 5 to 7 per step; rows read for one step are
reused by the others.

**Raw edge hours against "never combine raw and rollup values for the same
time range".** Each hour of a window is answered by exactly one source, a
rollup row or the raw samples of that hour, and the hour results are
combined by the one combination the matrix proves for hour segments,
whatever computed them. No time range is answered from both. Read as "for
the same time range", the requirement holds. Read as "within one
statement", it would forbid every unaligned window, which is most of them
(each baseline window ends 27 min 45 s past an hour), and the matrix
itself prescribes raw edge hours. This ADR takes the first reading and
reports the tension ("Contradictions found").

**Owner question.** None for the rule itself.

### (c) No silent approximation

(Two refusal causes and the phase-name pin are added in the build-now
amendment below. What "absent" means for a named object is fixed in the
absent-object amendment below.)

**Rule.** Raw is the default. A statement, an hour or a day is answered
from a rollup only when every step of decision (b) proves it exact;
anything not proven reads raw, and a rollup that is absent, stale,
undecodable, of an unknown version or failing its checksum subtracts its
own coverage and is read raw, never as an error. There is no code path in
this design that returns a value the raw path would not return, so there
is nothing to opt into: the reader is on wherever a rollup exists. Which
tenants get rollups built is owner question 3.

**What the statement says.** Each statement's `data.stats` says which tier
answered, per phase:

- A new phase, `rollup`, beside resolve, plan, probe, scan, keyIndex and
  fetch (`QueryPhase`, `crates/ravel-query/src/phase_accounting.rs` near
  57 to 90), carrying the requests, wire bytes and cache-served bytes of
  the manifest and rollup-part reads. The raw hours' reads stay in the
  phases that issue them today, so the two tiers' costs are never pooled.
- A `rollup` block: hours answered from rollups, hours read raw split by
  cause (edge, stale coverage, witness, mixed kinds), and,
  when the whole statement read raw, the one refusal cause (shape, RAW
  ONLY row, `min_commit_token`, pending erasure, no manifest, a series
  changing sample kind across the window, or an hour with two or more
  resets under one of the eight conditioned rows; decision (b) step 7).

A process flag turns the reader off for a differential comparison and
for an operator who wants raw reads; it changes no answer, only cost.

**Options weighed.** A per-request opt-in was rejected because the tier
returns the raw answer bit for bit (decision (b) and the test plan), so an
opt-in would only hide the saving; ADR-3694 decision 8 asks for an opt-in
for a lossy resolution, which this ADR does not propose. Reporting the
tier in a response header only was rejected: the per-phase split is where
every other read cost is reported, and the MetricsBench read-back reads
`data.stats` (ADR-3694 decision 5).

**Owner question.** None.

### (d) Build, supersession and sweep

(Rules 6 to 8, for a named object the sweep has deleted or the fold
cannot use, are in the absent-object amendment below. Rule 3's adoption
gains a check there. The builder correction below changes rules 1 and 2: the
builder names days with a HEAD write of its own and not in the fold's next
edition, and a bucket too small to compact needs no compaction record.)

**Rule.**

1. **Who builds.** The fold process, after it publishes a HEAD, builds
   rollups for settled days that lack a current one, under a per-fold
   budget of decoded bytes and days, and names them in its next HEAD
   edition after recomputing each day's hourly coverage digests from that
   edition's snapshot. A day any of whose hours' coverage changed in
   between is not named; its parts stay unnamed and are swept. A build failure drops that day for
   that fold and never fails the fold, the ADR-0913 section 7 rule (near
   685 to 737). A runaway build pauses the builder for the tenant and is
   reported; the fold's own work never waits on it.
2. **From which parts.** From every source entry in the day's coverage,
   whatever its level: L0, L1, a late L0 record beside a compaction record
   (ADR-4561 R6) or a rewrite part. Exactness comes from coverage equality,
   not from the level. To avoid building twice, a day is settled only when
   (i) every ingest hour that can hold a sample of the day is sealed
   (decision (f)), (ii) every sealed bucket holding a source entry has its
   compaction record, apart from late records, and (iii) no pending
   erasure request may overlap the day (decision (e)).
3. **Keys.** `.rday` and `.rroot` keys carry the first 16 hex digits of
   the blake3 of the object's bytes, in the `<hash16>` slot the catalog
   keys already have (`docs/catalog-and-mvcc.md` near 27 to 31; how
   `.cstat` and `.kidx` derive their `hash16` was not read). The build is
   deterministic (series sorted by id, fixed field order, fixed compression
   settings), so
   two builders of one coverage write the same bytes to the same key, and a
   create-if-absent `AlreadyExists` is success.
4. **Supersession.** A fold whose snapshot changes the coverage of any
   hour of a day drops that day from the manifest in the same HEAD CAS. Old `.rday` and
   `.rroot` objects become unnamed; nothing is rewritten in place.
5. **Sweep.** `sweep_unreferenced_catalog_objects` already lists `idx/`.
   Its reference set is extended to decode the HEAD-named manifest and add
   every named `.rday` key, ADR-0913 section 2c's decode-the-root choice
   (near 283 to 312), and it fails closed, deleting nothing, when the
   manifest is named and cannot be read, as it does for an undecodable HEAD
   (`sweep.rs` near 4220 to 4222). That sweep change lands before any fold
   names a rollup ("Format rule answers").

**Options weighed.** Compaction was rejected as the builder: it works on
one bucket `(shard, ingest hour)` at a time (`keys.rs` near 517 to 562),
and a day needs up to 27 ingest hours of every shard. A separate
maintenance pass was rejected for now: it recreates ADR-0849 section 1a's
carrier problem (objects no HEAD names, made by one stage for another to
adopt) and needs its own discovery LIST; the fold already holds the
snapshot the coverage is computed from and is the only stage that
publishes HEAD. Its cost is real: on the baseline the fold already took
57.5 min, and a first build decodes every sample of every settled day once
(1,724,541,945 points for the 30 days, measured on ingest). Building from
L1 only was rejected because a late record (ADR-4561) stays L0 for good
beside its bucket's compaction record, so an L1-only build of such a day
would never match its coverage.

**Owner question.** Question 2 (whether ADR-0593's L2 lands first). L2
rewrites L1 parts into cross-hour parts, which changes every content hash
it touches and so makes every rollup over those hours stale until rebuilt.

### (e) Erasure and legal hold

(The rule for a tombstoned bucket and the text of task A1 are settled in
the build-now amendment below. What "pending" means in rule 2, and how
long the tier reads raw under rule 6, are fixed in the absent-object
amendment below. The overlap test of rule 2 is in the builder correction
below.)

A rollup row holds sample values verbatim (the min and max folds, the
first, last and second-last samples) and sums from which a value can be
recovered (the reset correction). It is derived data that can give back an
erased value, a sixth carrier beside the five ADR-4747 names. #118 comment
5433209737: "A rollup derived from erased raw data is a deletion leak".

**Rule.**

1. **Query side.** While a `.dreq` request is pending for the tenant and
   signal, every statement reads raw (decision (b), step 3). Query
   exclusion is therefore the raw path's, unchanged.
2. **Build side.** The builder does not build a day that a pending
   request's window may overlap, using the overlap test the
   erasure-request sweep uses (`bucket_may_overlap`, ADR-4561 R9, near 115
   to 121); a request with no window overlaps every day.
3. **Invalidation.** An erasure rewrite supersedes the inputs it rewrote,
   and its rewrite part has a new content hash. The refold ADR-4747
   decision (a) asks for replaces those entries in the snapshot, so every
   hour whose coverage held a superseded entry no longer matches, and the
   fold drops each such day from the manifest in that same CAS (decision
   (d), rule 4).
   The day is rebuilt later from the rewritten entries, which hold no
   erased value, once rule 2 allows.
4. **Completion.** ADR-4747's rule, as amended for the fold race (#4790),
   is that a request completes only when "the current HEAD of the tenant
   and signal names no snapshot entry for an object that the request's
   rewrites superseded" (ADR-4747 decision (a), rule 1, near 293 to 302),
   and that HEAD is present and readable and its version differs from the
   first-sight version of "the live record at the head of each chain the
   check gates (the record that superseded the chain)", for every such
   chain gated for the request (the fold race amendment's decision, near
   1552 to 1580). The
   first-sight state is in `crates/ravel-maintain` (`ErasureFirstSights`,
   `erasure_rewrite.rs` near 3648 to 3740, #4792). The server half that
   keeps it across passes and gates `.done` on it (ADR-4747 task W2) has
   since landed (#4801; ADR-4747's two 2026-12-02 corrections). This
   ADR adds: and every rollup day
   that the manifest named by that same HEAD lists, whose source ingest-hour
   range holds a bucket the request rewrote, carries for each of its hours
   the coverage digest recomputed from that HEAD's own snapshot entries.
   (ADR-4747's correction of 2026-12-31 widens "a bucket the request
   rewrote" to every bucket the check judges, for the days the request's
   window covers.)
   Those entries hold no superseded entry once rule 1 passes, so matching
   digests prove the day holds none either. The check reads HEAD and the
   covering `.csnap` parts already: once per tenant and signal through the
   cache form, and once per bucket call in the per-call form the server
   uses today (ADR-4747's implementation correction, near 1865 to 1877).
   (The server now uses the cache form at both sites: see the
   overtaken-statements amendment below.)
   It adds one GET of the manifest per HEAD read that names one, plus one
   GET of each further `.csnap` part a checked day's ingest-hour range
   reaches (up to 27 hours at the default lag), and withholds `.done` when
   any of those GETs fails, as for HEAD. A bucket under a retention
   tombstone is not covered: ADR-4747's check returns clear for it before
   any HEAD read (`erasure_rewrite.rs` near 3345 to 3349; the fold race
   amendment's residual 18, near 1830), and #4747 comment 7316771251
   records that `.done` can then be written while HEAD still names that
   bucket's entries. A rollup day built from such a bucket has the same
   gap until the owner chooses a rule there; task A1 follows that rule. Rule 3 makes the added check pass whenever the entry check
   passes; it exists so that a
   fold defect cannot let `.done` stand while a named rollup still holds
   an erased value.
5. **Physical stage.** A dropped `.rday` or `.rroot` is unnamed, and the
   catalog sweep deletes it once it is older than `protection_horizon`,
   the path ADR-4747 decision (e) gives stale `.cstat` and `.kidx` objects.
   `.done` does not wait for that delete (ADR-4747 decision (a), rule 2). A
   rollup part built but never named is swept the same way.
6. **Legal hold.** A hold on catalog keys pauses the catalog sweep's
   deletes (ADR-4747 decision (c)), so stale rollups under it stay, are
   counted in that decision's held count (which ADR-4747's implementation
   correction, near 1919 to 1926, moves to its server half, since landed
   in #4823),
   and are never served (unnamed,
   and their coverage no longer matches). It does not defer `.done`. A hold
   on a bucket's data keys defers the rewrite, so the request stays
   pending and the tier reads raw for the tenant and signal until it
   completes.

**Options weighed.** Refusing every rollup build while any request is
pending was rejected: a request can stay pending for days (the 72 h
`erasure_rewrite_deadline`, `docs/consistency-model.md` near 902), and an
unrelated day has no reason to wait. Rewriting the affected rollup in place
was rejected: objects are immutable, and a rebuild from rewritten entries
is the same work. Leaving the completion check unchanged and relying on
rule 3 alone was rejected because a `.done` is a compliance claim, and
ADR-4747 decision (a) already reads HEAD for the same reason.

**ADR-4747 needs an amendment.** ADR-4747 (Accepted 2026-12-01) names
five carriers (near 3 to 7) and its completion rule names no rollup, so
rules 4 and 5 above are not ADR-4747's rules until an amendment adds the
rollup as a sixth carrier and rule 4's condition to its decision (a).
ADR-4747 now carries the fold race amendment to decision (a) (approved on
#4747, comment 7313262770; landed as #4790) and a correction section
(#4796); the rollup amendment is written against decision (a) as amended
and against the owner's answer to #4747 comment 7316771251 on tombstoned
buckets (task A1).
Erasure semantics are the owner's, so that amendment is approved by the
owner, not by approval of this ADR alone.

**Owner question.** None beyond approving the ADR-4747 amendment of task
A1, which follows ADR-4747's own rules.

### (f) Retention and late data

(How the fold applies rule 1 is in the fold reading correction below, and how
the builder applies rules 1 and 3 in the builder correction below.)

**Rule.**

1. **Retention.** A tombstone retires one ingest-hour bucket, and the
   resolver excludes it whole (ADR-0019 decisions 1 and 3, near 40 to 60);
   a retired hour on a part (`retired_hours`) does the same for its
   entries, and a snapshot-served hour is excluded only that way, once a
   fold has observed the tombstone (Context). A rollup is per event day,
   so the two units differ. The
   coverage rule settles it: once a bucket holding a source entry of day
   `D` is excluded, the coverage of every hour of `D` its entries overlap
   no longer matches, the tier reads those hours raw, and the next fold
   drops `D` from the manifest in the CAS that stops naming the bucket's
   entries. A day any of whose source buckets is
   retired is not rebuilt: it is at the end of its retention, and the raw
   path serves its remaining samples. The retired samples leave the rollup
   tier within one fold of the tombstone plus `protection_horizon` plus one
   catalog sweep (derived from rules (d) 4 and 5), the same bound as a
   stale `.cstat`.
2. **Late data.** A late commit record whose event span overlaps a day
   that has a rollup adds an entry to the coverage of each hour of `D` it
   overlaps once a snapshot includes it, so those hours read raw from then
   on and the next fold drops `D`.
   The builder rebuilds `D` with the late record as a source once `D` is
   settled again. A late record that no snapshot includes yet is read by
   neither path; the coverage rule makes the rollup and raw agree on what
   they see.
3. **When a day is buildable.** At `end(D) + max_ingest_lag`, rounded up to
   the end of that ingest hour, plus the fold seal delay (1 h 20 min at the
   defaults, Context), plus the next fold. At the 2 h default that is about
   `end(D) + 4 h 20 min` (derived: the hour holding `end(D) + 2 h` ends at
   most 3 h after `end(D)`, plus 1 h 20 min). Compaction under ADR-4561
   plans a bucket at `end(H) + 65 min + 60 s` at the earliest (R1 and R3,
   near 64 to 82), inside that. On the bench's 45 d lag the rule gives
   `end(D) + 45 d` and more, so no day of a 30-day run would ever be
   built; an operator override lets a backfilled tenant build a day once
   its source buckets are sealed and compacted. The override changes when
   a day is built, never what is served, because coverage is checked on
   every read.
4. **A stale rollup at read time.** Each hour whose coverage no longer
   matches reads raw, per decision (b) step 6; the day's other hours are
   still exact, because their sources are unchanged, and are served until
   the fold drops the day. No part of a stale hour is used.

**Options weighed.** Binding retention to the rollup itself (an event-day
tombstone) was rejected: ADR-0019's tombstone is per ingest hour and
durable, and a second retention unit would let the rollup tier keep data
the raw tier has dropped, or the reverse. Rebuilding a partly retired day
was rejected as churn with no reader. Waiting for the late-commit fence's
own cutoff alone was rejected: it bounds compaction's inputs, not when a
day's set of ingest hours is closed, which `max_ingest_lag` decides.

**Owner question.** None.

### (g) Cost, as predictions

Every figure in this subsection is a prediction to be checked later, under
CLAUDE.md "Measurement and cost discipline": it is posted on #118 as a
pre-registration, the raw-tier rows before task M1 runs and the
rollup-side rows before task R8 runs, and a figure outside its range is a
miss, investigated before anything is built on it. None was measured.

**Storage formula.** Per tenant and event day, before compression:

    S_day = 84 x H_f + R_h x H_h + M_day + C_day

with `H_f` and `H_h` the float and histogram series-hours that hold a
sample, `R_h` the bytes of a histogram row, `M_day` the dictionary, series
metadata and row index of the day's parts, and `C_day` the hourly
coverage lists in the part headers (32 B per source entry for each hour
it overlaps). A series sampled in all 24
hours costs 2,016 B of float rows a day (24 x 84).

Applied to the baseline tenant (derived, using the series-equivalents of
the baseline table):

- Float rows: 8,982 x 2,016 = 18,107,712 B a day, 543,231,360 B for 30
  days, 4.53 % of the 11,986,560,171 B of L1. The brief's cross-check, all
  10,000 series as float rows, gives 10,000 x 30 x 2,016 = 604,800,000 B,
  5.05 % (about 5.0 %) of L1; it over-counts, because about 998 of the
  series are histograms.
- Histogram rows: four histograms (first, last, second-last, reset
  correction) and about 17 B of counts, scale and family per row. `R_h`
  is not established for the bench's histograms. A basis for a range: the
  baseline decompressed 4.8 to 9.6 MB per histogram call against 0.66 to
  1.33 MB per float call, a ratio of 7.2 to 7.3, so a decoded histogram
  sample is about 7.2 times a float sample; taking a float sample as 16 B
  decoded (an assumption, not read) gives about 116 B per histogram and
  `R_h` about 480 B. With `R_h` from 240 to 960 B, 998 series give
  998 x 24 x 30 x `R_h` = 172,454,400 to 689,817,600 B for 30 days,
  344,908,800 B at 480 B.
- `M_day` is not established: no label-set byte figure for the profile was
  read. The baseline bounds it loosely from above: the probe served 1.59
  to 2.17 MB of segment catalog per opened segment over the 90 calls, the
  lowest and highest per-call ratio (55,539,964 B over 35 segments on
  window 29 of the second float probe, 62,814,690 B over 29 on window 0 of
  the first; recomputed from `readback-l1.json`; the calls with the least
  and most probe bytes, 52,118,593 B over 29 and 115,072,795 B over 58,
  give 1.80 and 1.98 MB), for about 357 to 417 series per part (2,500 series
  per shard over the 7 parts, one of them small, of a compacted bucket,
  derived; 500 on the 5-part average), so at most about 3.8 to 6.1 KB per
  series and part, which includes run indexes a rollup does not carry.

**Where the windows' edges leave the saving.** Each baseline window ends
27 min 45 s past an hour, so a one-day window
`(01:27:45 on day D-1, 01:27:45 on day D]` holds 23 whole hours (02:00 on
D-1 to 01:00 on D) and two partial edge hours, 32 min 15 s and 27 min 45 s
long, which are read raw (derived). On the backfilled baseline each edge
hour sits in the same one or two ingest hours of each shard as the rest of
the window, and each L1 part's event bounds span the several event days
of its ingest hour (derived from the geometry; the per-part bounds were
not read), so the resolve's event-time overlap filter on entries
(`docs/catalog-and-mvcc.md` near 3703 to 3704 and 4008 to 4011) drops no
part. Inside a part, "An L1 part holds one run per series spanning the
whole hour" (ADR-3694 Context, near 127 to 129); on this backfill the hour
holds several event days, so a run spans them all (derived). So the two raw edges open about the segments the whole window
opens today, and on these 90 windows the tier is predicted to save almost
nothing. Aligned windows, 30-day windows and a live ingest geometry are
where it is predicted to save; under the 2 h default lag an edge hour sits
in at most 4 ingest hours per shard (the hour before it for the 10 min
future skew, its own, and 2 for the lag) against at most 27 for a whole
day (derived), so the raw edges of a one-day window open about
2 x 4 / 27, roughly 0.3, of the window's raw segments, and of a 30-day
window about 8 / 723, about 1 % (derived, assuming each part's event
bounds narrow to its ingest hour's few event hours; not testable on this
baseline).

**Predictions.** "L1" means the measured figure of the same call in
`readback-l1.json`; a cold read is one with nothing in the read cache.

| Figure | Geometry | Predicted value | Miss if | Basis |
|---|---|---|---|---|
| Float row size | any | 84 B per series-hour, 2,016 B per series-day | the builder's uncompressed row-byte counter differs from 84 x series-hours | predicted; field widths of decision (a) |
| Baseline float rows, 30 days | backfill | 543,231,360 B before compression | outside 543,231,360 B +/- 1 % (series-hours with no sample only lower it) | predicted; 8,982 x 2,016 x 30 |
| Baseline histogram rows, 30 days | backfill | 344,908,800 B before compression | outside 172,454,400 to 689,817,600 B | predicted; 998 x 24 x 30 x `R_h`, `R_h` 240 to 960 B |
| Rollup bytes stored, 30 days, all objects | backfill | at most 15 % of L1, 1,797,984,026 B | above 1,797,984,026 B | predicted; the ceiling owner question 5 recommends; float and histogram rows at their upper ends are 1,233,048,960 B, so it holds only if `M_day` and `C_day` stay below 564,935,066 B (about 565 MB) for 30 days, which is not established (the loose upper bound above, 10,000 series x 30 days x 6.1 KB, allows about 1.8 GB) |
| One-day unaligned windows: hours from rollup and raw edges per call | backfill | 23 and 2 | any other split | predicted; window arithmetic above |
| One-day unaligned windows: rollup-phase GETs per cold call | backfill | 5 (1 manifest, 2 per day, 2 days) | more than 5 | predicted; layout of decision (a) |
| One-day unaligned windows: segments opened per call | backfill | 0.8 to 1.0 x L1 (29 to 60, median 31 to 32, counted with commit tokens: see the overtaken-statements amendment below) | below 0.8 x or above 1.0 x L1 | predicted; edges open the window's parts |
| One-day unaligned windows: probe bytes from cache per call | backfill | 0.8 to 1.0 x L1 (52,118,593 to 115,072,795 B) | outside 0.8 to 1.0 x L1 | predicted; same parts probed |
| One-day unaligned windows: store GETs per call | backfill | L1 (9 to 15) plus 0 to 5 | more than L1 plus 5 | predicted; edges unchanged, rollup reads added |
| One-day unaligned windows: wall, median of 90 | backfill | 9,019 to 12,401 ms (0.8 to 1.1 x 11,274 ms) | outside that range | predicted; probe-bound as at L1 |
| One-day aligned windows (end on an hour; not in the baseline): segments opened | backfill | 0 | any | predicted; no raw hour |
| One-day aligned windows: rollup-phase GETs per cold call | backfill | 3 when the window is a UTC day, 5 otherwise (2 days touched) | more than 5 | predicted; layout of decision (a) |
| One-day aligned windows: wall, median | backfill | at most 2,819 ms (25 % of the unaligned L1 median) | above 2,819 ms | predicted; the probe, the measured bound, is gone |
| 30-day unaligned window: hours from rollup and raw edges | backfill | 719 and 2 | any other split | predicted; 22 + 29 x 24 + 1 whole hours |
| 30-day unaligned window: rollup-phase GETs, cold | backfill | 63 (1 + 2 x 31 days) | more than 63 | predicted; layout of decision (a) |
| 30-day unaligned window: segments opened, raw tier only | backfill | 120, every L1 part | below 100 or above 120 | predicted; every part's event span overlaps 30 days |
| 30-day unaligned window: segments opened with rollups | backfill | 29 to 60 (the edges of one one-day window; 25 to 56 without commit tokens: see the overtaken-statements amendment below) | above 60 | predicted; edges as in the one-day rows |
| 30-day unaligned window: probe bytes from cache, raw tier only | backfill | 190 to 260 MB | outside 150 to 300 MB | predicted; 120 x 1.59 to 2.17 MB per segment |
| 30-day unaligned window: wall with rollups | backfill | 5 to 25 s | above 25 s | predicted; edges as in a one-day call plus 63 small reads (the raw-tier wall Run A predicts: see the overtaken-statements amendment below) |
| 30-day aligned window: segments opened, and rollup-phase GETs cold | backfill | 0 and 61 (1 + 2 x 30) | any segment, or more than 61 GETs | predicted; no raw hour |
| Series listing | backfill | unchanged: 240 GETs, 235,386,986 B cold | any change attributable to the tier | predicted; the tier serves no listing |
| First build of the 30 days | backfill | 22 to 88 min of fold-process time, one-off | above 88 min | predicted; 0.5 to 2 x the 43.8 min compaction, which reads and re-encodes the same samples |

Every rollup-phase GET row above assumes one `.rday` part per day. The
part byte ceiling is not set here (task R2 sets it); with `P` parts in a
day that a statement's selector reaches, a cold call reads one manifest
GET plus 2 x `P` GETs per day touched (1 + 2 x `P` x 31 for the
unaligned 30-day window) instead of 2 per day, and those rows are posted again
with `P` known before R8 runs.

No wire-byte figure for the rollup phase is predicted, because `M_day` is
not established; the structural miss is that a selector matching at most
2 series reads a whole `.rday` part. The task that builds the codec
(R2) measures `M_day` on the bench's label set, and the wire-byte range is
posted with the rollup-side rows before R8.

**What this says for building now.** On the measured baseline windows the
tier is predicted to change almost nothing, because they are unaligned and
the backfill puts every edge hour in the window's own parts. Its predicted
saving is on aligned windows, on 30-day windows and on a live geometry,
none of which has been measured at L1. That is owner question 1.

**Owner question.** Question 1 (build now) and question 5 (storage).

## Options considered

The per-decision options are in each subsection. These are the options for
the tier as a whole.

1. **No rollup tier: ADR-3694 decisions 1 to 5 and L1 only.** Costs
   nothing to build. Kept as the default for every statement the tier
   cannot prove, and as the recommendation for now (owner question 1),
   because the baseline that exists does not show the tier paying for
   itself. Not chosen as the final answer, because #118's acceptance asks
   for a design that moves "measurably less S3 data" on long ranges, and on
   a live geometry a 30-day window spans on the order of 720 ingest hours
   per shard at L1 (derived: 30 x 24 plus the lag hours).
2. **ADR-0593's L2 instead.** Exact by construction and already designed.
   It lowers objects per covering hour, by a factor of at most N for N
   merged hours (ADR-0593 decision 5, near 109 to 116), and leaves every
   sample to be decoded, so a 30-day `rate` still decodes 30 days of
   samples. Complementary, not a substitute; owner question 2 orders them.
3. **The lower-resolution tier #118's body asks for.** Rejected by ADR-3694
   decision 8 and its rejected alternative "A downsampled tier now" (near
   484 to 486), and out of scope here. A lossy tier would also have no
   bitwise oracle, which is what makes this design checkable.
4. **ADR-0913's declared materialisation, extended to metrics.** Declared
   per tenant, per-part monoid states. Rejected: the state is bound to one
   snapshot part, and order-dependent hour statistics of one series do not
   combine across parts (decision (a)); and a declaration model adds a
   tenant-facing contract the matrix does not need, since the served rows
   are fixed by the matrix, not by tenants.
5. **Statistics written as synthetic series into RSEG.** Reuses the
   segment reader. Rejected: a synthetic series needs an identity (a class
   D domain change or a label convention a user could collide with), a
   histogram reset correction is not a sample, and an RSEG object is a
   class A family whose versions are certified, which a derived and
   rebuildable object does not need.
6. **A query-result cache per hour.** Rejected: it lives in process memory
   or on local disk, which no durability may depend on, it is lost on
   restart, and it needs the same invalidation rules (erasure, retention,
   late data) without the immutable-object discipline that makes them
   checkable.
7. **The design above.** Chosen: per-hour statistics of the matrix's
   proven rows, in immutable catalog objects per event day, bound to the
   exact source entries, protected by HEAD and swept by the existing
   catalog sweep, served only on proof.

## Consequences

- An aligned long window over settled days is answered from one manifest
  GET and two ranged GETs per day touched, with no segment opened for its
  whole hours (predicted, decision (g)). A window not aligned to an hour
  still reads its two edge hours raw.
- Every answer is the raw answer bit for bit, and `data.stats` says per
  phase which tier answered and why any hour read raw.
- HEAD gains a version 3, which a build that reads only versions 1 and 2
  refuses (`validate_head`, `head.rs` near 56 to 60). Readers ship before
  any writer, and the fold writes version 3 only after `catalog-head` is
  activated at 3 ("Format rule answers").
- Storage grows: predicted 4.5 % of L1 bytes for float rows on the
  baseline, and up to 15 % with histograms and metadata (decision (g)).
- The fold process does more work: a first build decodes every settled
  day once, predicted 22 to 88 min on the baseline (decision (g)), and
  every later compaction, erasure rewrite, late record or L2 rewrite of a
  day's sources makes that day rebuild.
- Erasure gains a sixth carrier, which ADR-4747 does not list until the
  amendment of task A1 lands. Completion reads the rollup manifest, and
  the stale objects follow ADR-4747's physical stage. Retention reaches the
  tier through coverage, within one fold plus `protection_horizon` plus one
  catalog sweep.
- The catalog sweep decodes one more object per pass, the manifest, and
  fails closed when it cannot.
- The series listing is unchanged: the tier serves range functions, not
  series discovery.

## Residuals

(Residual 10 is closed, and residuals 11 to 13 are added, in the
absent-object amendment below. Residual 14 is added in the model correction
below.)

1. **`M_day` is unknown.** The dictionary and series-metadata bytes per day
   decide the rollup phase's wire bytes; no figure exists (decision (g)).
2. **Unaligned windows on a backfilled tenant gain about nothing.** The raw
   edges open the window's own parts (decision (g)). ADR-0815's clustered
   compaction, which narrows per-part event bounds, would change that; it
   is Proposed and not scheduled here.
3. **Rollups are not routed.** A statement reads each touched day's
   dictionary section; the `.kidx` label-value leaves of ADR-3694 decision
   2 do not index rollup parts. Adding that is a later change.
4. **The staleness and dedup order** is unproven until task P1 lands, and
   no row is served before it.
5. **Hour granularity.** A window never avoids its partial edge hours; a
   sub-hour statistic is out of scope.
6. **Coverage recomputation** runs per statement over the resolved entries
   of each served hour; its CPU cost is not measured.
7. **The read cache.** Whether the query-node read cache (ADR-0046) holds
   `idx/` objects was not verified, so the warm-call figures of decision
   (g) assume it does; a cold-only figure holds either way.
8. **Rollback.** A build that reads HEAD versions 1 and 2 only refuses a
   version 3 HEAD. How a deployment steps back after activation (stopping
   the fold from naming rollups so the next HEAD is version 1 or 2 again)
   follows ADR-4233 and ADR-0531's rollback stance, which this draft did
   not read; task R2 states it.
9. **A day spanning a reshard.** A rollup covers all shards of a day, so a
   series whose samples land in two shards inside one day after a
   resharding (ADR-0052; that a series can change shard was taken from
   ADR-0052's index title, not read in the ADR) is still one merged stream; its coverage spans both generations' entries. Only
   test plan item 1's fixtures cover it, and they hold no reshard.
10. **A raw hour with two resets.** Whether an hour read raw beside rollup
    hours keeps `increase`, `rate` and the six histogram rate rows exact when it
    holds two or more resets is not proven (decision (b) step 7, open
    point). Until task R1 proves a form, such a statement reads raw as a
    whole.

## Open owner questions

Real decisions only. Each has a recommendation and what changes under the
other answer. (The answer to question 1 was replaced on 2026-12-30, and
the tombstoned-bucket rule was asked: see the build-now amendment below.)

Approval of this ADR approves the recommendations below unless the owner
says otherwise. The owner approved the ADR on 2026-12-04 with the
recommended answer to each question (#118): (1) build nothing of the tier
yet, run tasks P1 and M1, and schedule R1 to R7 only when M1 shows a
30-day window at L1 above 25 s or above 300 MB of probe bytes from cache;
(2) no ordering between this tier and ADR-0593's L2; (3) rollups are built
at first only for tenants named by a maintenance process flag; (4) per-hour
resolution; (5) up to 15 % of L1 bytes per tenant. The approval does not
cover the ADR-4747 amendment of task A1 or the rule for tombstoned
buckets it waits for; the owner approves both on their own
(decision (e)).

1. **Build the tier now?** The evidence: the baseline windows are bound by
   probing about 30 segment catalogs from cache, not by store requests or
   wire bytes (baseline table); they are unaligned, and on the backfilled
   geometry their raw edge hours open about the same parts the whole
   window does, so the tier is predicted to save almost nothing on them
   (decision (g)); ADR-3694 decision 6's trigger was recorded only on an
   L0 run whose answer was graded incorrect, and whether it is met is not
   established (the trigger is withdrawn: see the L2 trigger correction
   below); no 30-day window and no aligned window has been measured at
   L1. **Recommendation:** approve the design, and build nothing of the
   tier yet. Run task P1 (the matrix's missing fixture, useful whatever the
   answer) and task M1 (the pre-registered measurement of aligned and
   unaligned one-day and 30-day windows at L1, with the predictions of
   decision (g) posted first). Schedule R1 to R7 when M1 shows a 30-day
   window at L1 above 25 s or above 300 MB of probe bytes from cache. The
   wall arm is the expected trigger; the byte arm can fire only when
   decision (g)'s prediction (190 to 260 MB) misses, and is kept as a guard
   for that case. (Run A predicts the raw-tier wall: see the
   overtaken-statements amendment below.)
   **Under the other answer:** R1 to R7 start in the order of the task
   table; the first measurable saving would be on aligned or 30-day
   windows, and the storage and fold cost of decision (g) is paid before
   that saving has been measured.
2. **Does ADR-0593's L2 land first?** L2 rewrites L1 into cross-hour parts,
   so every rollup over the rewritten hours goes stale and is rebuilt
   (decision (d)). Nothing in this design depends on L2, and L2's own
   preconditions (the `CompactionRecord` version collision, erasure
   replication) are unresolved. **Recommendation:** no ordering between the
   two; if both are scheduled, the rollup builder's first run waits until
   L2 has rewritten the hours it will cover, so the first build is not
   thrown away. **Under the other answer (L2 first):** the rollup tasks wait
   for ADR-0593's four follow-ups, rollups then read L2 parts with no
   design change, and the edge-hour cost of decision (g) changes with L2's
   part geometry, which would need its own prediction.
3. **On by default, or opt-in per tenant?** The reader is on wherever a
   rollup exists, since it changes no answer (decision (c)). The question is
   which tenants get rollups built. **Recommendation:** opt-in per tenant
   at first, through a maintenance process flag naming the tenants, so no
   tenant config field is added; on by default only after M1 and one
   opted-in tenant's measured storage and fold time fall inside the
   predictions. **Under the other answer:** every tenant pays the storage
   and the first-build decode of decision (g), including tenants that never
   run a long-range query.
4. **Per-hour or per-day resolution?** Asked only if the evidence of M1
   does not settle it. **Recommendation:** per-hour (decision (a)): the
   matrix proves it today, a window uses any whole hour, and the rate
   condition stays one reset per hour. **Under per-day:** a task extending
   the matrix test to day segments comes first; storage falls by about 24
   times; the rate condition becomes one reset per day; and a window not
   aligned to midnight reads all its partial days raw, which on the
   baseline windows is the whole window.
5. **The storage cost.** Predicted 4.53 % of L1 bytes for float rows on
   the baseline, and at most 15 % of L1 with histogram rows and metadata
   (decision (g)). **Recommendation:** accept up to 15 % of L1 bytes per
   tenant; above it, the tier is not turned on by default for any tenant
   until the cause is known. **Under a lower ceiling:** rows would have to
   drop fields, and each dropped field removes the matrix rows it serves
   (the second-last sample removes `irate` and `idelta`; the histogram rows
   remove every histogram row).

## Contradictions found, reported and not fixed

Each was re-read at the place cited. None is fixed by this ADR.

1. **#118's body against ADR-3694 decision 8.** The body asks for a tier "at
   lower sample resolution"; ADR-3694 decision 8 (near 446 to 448) makes a
   lossy resolution "a request-time opt-in ... never a default", and its
   rejected alternative "A downsampled tier now" (near 484 to 486) rejects
   building one now.
2. **#118 comment 5396007275 against the matrix, twice.** It says
   "rate/increase/quantile_over_time are not recoverable from a rollup at
   all"; the matrix rates `rate` and `increase` EXACT UNDER CONDITION (at
   most one reset per hour segment) and only `quantile_over_time` RAW ONLY
   (`docs/query-engine.md` near 5362 to 5368). It puts min and max "under
   ADR-0023's total order"; the matrix uses PromQL's own `min_over_time`
   and `max_over_time` folds and tests `f64::total_cmp` as a wrong
   combination (near 5436 to 5438), and ADR-0103's amendment excluded
   `total_cmp` because it differs from PromQL on NaN and signed zero
   (`docs/adrs/0103-order-insensitive-aggregation-pushdown.md` near 396 to
   410).
3. **"Never combine raw and rollup values for the same time range"
   (comment 5433209737) against the matrix's raw edge hours.** The matrix
   says an accelerated read of an unaligned window "still reads its edge
   hours raw" (near 5275 to 5278). Decision (b) reads the requirement as
   per time range and reports the other reading here.
4. **ADR-3694's status.** Its status line reads "Status: Proposed" (near
   3), while its epic #3694 closed on 2026-11-13 (from the dispatch brief;
   not re-read on GitHub). (Resolved since: see the L2 trigger correction
   below.)
5. **ADR-0913's status.** The file says "Status: Accepted (2026-08-30)"
   (`docs/adrs/0913-declared-exact-materialisation.md` near 3), while its
   index row in `docs/adrs/README.md` says Proposed.
6. **The #3941 readout's baseline for the rollup.** The readout (comment
   7312711199, as quoted in the brief) names the series listing as the
   rollup's baseline; a rollup answers range functions, not series
   discovery, so the listing is a control the tier should leave unchanged.
   Comment 7313468170 on #3941 since corrects the readout to the same
   effect: the rollup's baseline is the windowed pass.
7. **#118's premise against the baseline geometry.** #118 says a 30-day
   query "opens at least one object per hour per shard"; the measured
   tenant was backfilled into 24 buckets (6 ingest hours x 4 shards), not
   2,880, so that premise does not describe the one baseline that exists.
8. **The epic's working name.** Epic #4749's working name "daily L2 rollup"
   (from the brief) uses L2, which ADR-0593 owns for a cross-hour exact
   run-merge recorded at `CompactionRecord` level 2 (near 76 to 80).
9. **ADR-3694 decision 8's description of the condition.** It says the
   matrix would state "exact under a condition (window aligned to hour
   boundaries, no staleness marker inside the window, no counter reset)"
   (near 438 to 440); the matrix that landed states "at most one counter
   reset inside each hour segment", handles unaligned windows by raw edge
   hours, and drops staleness markers before segmenting (near 5268 to 5284
   and 5362).
10. **Two L2 triggers.** ADR-0593 decision 5 makes "the bench's 80% gate"
    (L1 bytes above 80 % of L0 bytes, near 49 and 114) the trigger for
    scheduling L2; ADR-3694 decision 6 (near 404 to 408) schedules it on a
    40 % share of resolve, plan and probe GETs (resolved since: see the L2
    trigger correction below). On the baseline L1 is 59.9
    % of L0 (derived), so the first gate is not met there.
11. **ADR-0913's HEAD field 11.** Section 2a says field 12 takes "the
    `SnapshotColumnStatsRef` shape at field 11" and that "fields 9 and 11"
    carry the absence rule (near 240 to 245); field 11 is now reserved,
    retired by ADR-1413 decision 6 (`proto/ravel/catalog.proto` near 132 to
    136).

## Format rule answers

(The `sys/compat` family and the meaning of R4's activation precondition
are fixed in the build-now amendment below.)

This draft changes no format. The answers below are for each placement
option of decision (a), the chosen one first, against CLAUDE.md
"Invariants" and `.claude/skills/format-change/SKILL.md`. The baseline
release is v0.34.0 (`docs/compatibility.md` near 20 to 23), and from the
baseline on a release that introduces version N+1 of a family ships the
reader and the writer for N and N+1 (ADR-4233,
`docs/adrs/4233-retained-data-compatibility-contract.md` near 129 to 132
and 172 to 176), so the release that first writes a rollup is inside that
window.

**A1, chosen: `.rday` and `.rroot` under `idx/`, named through
`SnapshotHead` field 14.**

- Bullets that apply. (1) "A change to a versioned binary layout bumps that
  layout's version: ... the envelopes of the catalog's binary objects": a
  new catalog object kind is a new layout, so each of `.rday` and `.rroot`
  gets its own envelope with a magic and a version, starting at 1, and
  every later change bumps it. (2) "A catalog HEAD change raises the HEAD
  version for a HEAD that carries the new field (ADR-4233, H2)": field 14
  is new, so `head_format_version_for` (`head.rs` near 25 to 31) returns 3
  exactly when field 14 is present, whatever the part refs carry, and
  otherwise what it returns today (2 with a retired hour, else 1);
  `HEAD_FORMAT_VERSIONS` becomes `[1, 2, 3]`. A version-3 reader knows
  retired hours too, so version 3 implies version 2's semantics. Field 14
  is free: 1 to 10 are used, 11 and 13 reserved, 12 claimed by ADR-0913
  (`proto/ravel/catalog.proto` near 112 to 147). The number 3 assumes
  this is the next HEAD field to ship: ADR-0913's field 12 falls under
  the same HEAD bullet, and whichever of the two is built first takes 3
  and the other the next version. (3) "The object key layout gets a new
  prefix": read as not triggered, by precedent rather than by a stated
  rule; the objects take new suffixes under the existing `idx/` prefix,
  the shape ADR-0849 decision 1 and ADR-0913 section 2a used, and `docs/catalog-and-mvcc.md`'s key layout (near 27 to
  31) gains two rows. (4) The new proto messages (`SnapshotRollupRef`, the
  manifest's day entry, the part header) are new records, so no field
  number is reused or renumbered.
- The two-condition test, for the record, on field 14 if it were an
  ordinary record field: an older reader that ignores it reads raw, so
  answers are unchanged; an older fold that rewrites HEAD without it
  unnames every rollup, which the sweep then deletes, and answers are
  still unchanged (raw). Both conditions hold, but the HEAD bullet governs
  HEAD regardless, and the version raise is what stops an older fold from
  silently unnaming rollups or an older completion check from writing
  `.done` without reading the manifest: an older build refuses a version-3
  HEAD (`validate_head`, `head.rs` near 56 to 60).
- Dual-reader question. The release that introduces the tier reads HEAD
  {1, 2, 3} and `.rday`/`.rroot` {1}, and its writers emit HEAD by content
  at or below the active `catalog-head` version, which is a
  content-versioned ceiling (`docs/compatibility.md` near 113 to 135): the
  fold names a rollup only when `catalog-head` is active at 3, and
  otherwise builds nothing. Whether `.rday` and `.rroot` become new
  `sys/compat` families beside `csnap`, `npost`, `cstat` and `kidx`, and
  whether a build that does not know a family name tolerates it in
  `sys/compat`, was not read; task R2 answers both before any writer.
  Every new exported version constant gets a row in
  `docs/compatibility.md`'s inventory in the same change.
- Readers before writers, in this order: (i) every HEAD reader (query
  nodes, maintenance, `ravel-cli`) accepts version 3 and decodes both
  objects; the catalog sweep protects manifest-named parts and fails
  closed on an unreadable manifest; the erasure completion check reads the
  manifest (tasks R2, R3); (ii) an operator activates `catalog-head` at 3;
  (iii) the fold builds and names rollups (task R4). An older sweeper meeting
  a version-3 HEAD fails closed, as for any HEAD it cannot decode: its
  `read_head_reference` calls `decode_head`, which rejects an unknown
  version, and on that error the pass deletes nothing (`sweep.rs` near
  4399 to 4416, and the doc comment near 4220 to 4222), so it never
  deletes a named part.
- Migration class B, derived catalog objects. The class B rule "the release
  that drops a catalog version rebuilds parts below its window from commit
  records on its first fold" does not fit as written: a rollup is rebuilt
  from data objects, not commit records. A release that drops a `.rday`
  version treats those objects as absent (raw), and the fold rebuilds the
  days in the new version, at the first-build cost of decision (g).
- Checksums: every section of `.rday` and `.rroot` that a reader
  interprets is under a checksum it verifies on its access path, including
  the row index and each ranged read (format-change step 4).

**A2: a rollup bound to one part, referenced from `SnapshotPartRef`.** The
same HEAD bullet: field 10 is free (`retired_hours` is 9, near 177 to
185), and a HEAD carrying it is version 3 by `head_format_version_for`.
The object needs its own envelope and version as in A1. Class B.

**A3: data-side objects under a new key prefix.** "The object key layout
gets a new prefix": for example `t/<tenant>/m/r/<day>/`, with a new row in
`docs/catalog-and-mvcc.md`. "A change to a versioned binary layout bumps
that layout's version": a new layout with its own trailer version, which
as a data object is a class A family under ADR-4233 and so would need the
certification regime (`docs/compatibility.md` near 116). Any record that
publishes the objects is class C, and if it is a new proto message it adds
no field to an existing one.

**A4: a record reusing `CompactionRecord`.** "Any other proto record may
add a field ... only when both" conditions hold. An older reader that
ignores a new flag field (number 12 is the next free one; the last is
`superseded_record_key = 11`, `proto/ravel/commit.proto` near 151) would
read the rollup record as an L1 compaction record, exclude its inputs and
serve its objects as data, which changes query answers. So the record
must stamp a higher version exactly when it carries the field, the
`ProvisioningRecord` format_version 4 pattern, and that version is 3,
because 2 already means `superseded_record_key` is set (near 132 and 145
to 151; ADR-3694 Context, near 133 to 139). `compaction-record` is a
content-versioned ceiling (`docs/compatibility.md` near 77 and 130 to
133), so version 3 is written only once activated. Class C for the record,
class A for its objects.

**A tenant opt-in field (owner question 3, not recommended).** Tenant
config is a CAS-mutable record outside `sys/compat` (`docs/compatibility.md`
near 87). An older reader ignoring the field builds nothing, so the tier
reads raw; an older writer rewriting the config without it stops building,
and existing rollups decay by coverage to raw. Query answers, durability,
retention and fencing are unchanged, so it would be an additive field with
no bump. The recommendation is a process flag, which touches no format.

**`data.stats` and the `rollup` phase** are a response shape, not a
persistent format.

**Format-change procedure, steps 5 to 7.** Property tests over both
objects, with corrupt and truncated inputs giving typed errors (test plan);
`ravel-cli catalog inspect` prints both (task R7); no class A family's
version changes, so no format-bump changelog fragment is due under step 7.

## Test plan

(The model, the runtime properties, the mutants, the Antithesis workload
and the end-to-end test are added in the build-now amendment below. The
row `two_resets_in_one_hour_send_that_hour_raw` loses its "otherwise"
branch in the absent-object amendment below.)

Written by the implementing tasks, over `MemoryStore` objects written by
the real writers (ingest, compaction, the erasure rewrite) and folded and
built by the real fold, with `FaultStore` where a failure path is named
and its counters asserted, and a counting store where requests are
pinned. Every figure is asserted exactly, bit patterns through
`f64::to_bits`, and each test is shown failing against both wrong
implementations before it lands.

| Decision | Test | File | Wrong implementation 1 it rules out | Wrong implementation 2 it rules out |
|---|---|---|---|---|
| (b) | `staleness_marker_dropped_after_cross_source_dedup` (task P1): two sources hold one timestamp, a `STALE_NAN` marker winning it in one fixture and losing it in another; every EXACT float row's hour statistic, combined, equals `Evaluator::instant` bit for bit | `crates/ravel-promql/tests/exact_hour_statistics.rs` | Markers dropped before the merge, so a losing real sample is counted | The marker kept as a sample (the `Stale::Keep` branch) |
| (a), (b) | `rollup_answers_equal_raw_on_every_matrix_fixture`: every matrix fixture ingested, compacted, folded and built; each served row over each fixture window evaluated with the reader on and off; every result equal by bit pattern, and the `rollup` block reports the exact hours from rollups for each window | `crates/ravel-query/tests/rollup_exact.rs` (new) | `increase` and `rate` combined with every reset correction summed once, which differs on `reset_at_window_start` over `(0m,180m]` (matrix, near 5422 to 5430) | `min_over_time` and `max_over_time` combined under `f64::total_cmp`, which differs on the fixture `*_rejects_total_order_combination` names (matrix, near 5436 to 5438) |
| (b) | `two_resets_in_one_hour_send_that_hour_raw`: `two_resets_one_hour` over `(0m,120m]`; `increase` gives evaluator bits `0x402401dca01dca00`, `rate` `0x3f56c38a61fb357a` (now `0x3f56c38a61fb357b`: see the overtaken-statements amendment below); the `rollup` block reports exactly 1 hour raw by witness and 1 from rollups, once task R1's fixture proves that mixed form, and otherwise reports the whole statement raw (decision (b) step 7, open point) | same file | The witness ignored, which gives the matrix's combined `0x402401dca01dca01` | The two-reset hour read raw but summarised with the hour statistic, which gives the same combined bits as the first |
| (b) | `unaligned_window_reads_exactly_its_two_edge_hours_raw`: a window `(t - 1d, t]` with `t` 27 min 45 s past an hour reports 23 hours from rollups and 2 raw edge hours, with `count_over_time` and `changes` equal to raw | same file | Edges rounded out to whole hours from rollups, which over-counts `count_over_time` | Each edge read raw and its whole hour also taken from the rollup, which counts the edge's samples twice |
| (b), (e) | `token_and_pending_erasure_read_raw`: with a `min_commit_token`, and separately with one `.dreq` listed, the statement issues zero `rollup`-phase requests on a counting store and reports the refusal cause; with only a `.done` listed it is served from rollups | same file | The token ignored when coverage happens to match | `.done` counted as pending, which disables the tier for good after a tenant's first erasure (ADR-3694, #3865 correction) |
| (f) | `late_commit_makes_the_day_raw_until_rebuilt`: a day built; a late L0 record (stamped past the ADR-4561 cutoff) lands in a sealed source bucket; the next statement reports exactly the hours the late record overlaps as stale, reads them raw, serves the day's other hours from the rollup and counts the late sample; after a fold and a rebuild the day is served again and the late sample is in its rows | `crates/ravel-catalog/src/fold/tests/rollup_coverage.rs` (new) | Coverage taken from compaction records and L1 parts only, which misses the late L0 record beside them | Coverage limited to the day's own 24 ingest hours, which misses a source in a lag hour |
| (e) | `erasure_refold_leaves_no_rollup_holding_the_erased_value`: a subject's series in day `D`, built; erase, rewrite, refold: the fold's HEAD names no day whose coverage holds a superseded entry; after the rebuild no row holds the erased min, max, first, last or second-last bit pattern; past the horizon the catalog sweep deletes exactly the stale `.rday` parts and `.rroot` the test lists | `crates/ravel-maintain/tests/erasure_rollup.rs` (new) | A fold that leaves the stale day named, relying on the reader's coverage check alone; the extended completion check must then withhold `.done`, which the test asserts | A sweep that ignores the manifest and deletes live `.rday` parts (the test asserts the named parts survive) |
| (e) | `completion_reads_the_rollup_manifest_once_per_head_read`: over a counting store and one request over six buckets of one tenant and signal, the cache form reads the manifest exactly once and the per-call form exactly six times, once with each HEAD read, as ADR-4747's `the_completion_check_reads_head_once_per_tenant_and_signal` pins for HEAD; with a `FaultStore` failing the first manifest GET, `.done` is withheld and the fault counter reads exactly 1 in either form | same file | The manifest read once per `.csnap` part or per checked day instead of once per HEAD read | A failed manifest GET read as "no rollups", which writes `.done` |
| (b) | `mixed_schema_families_give_no_value_on_both_paths`: `hist_custom_beside_exponential` and `hist_custom_bounds_change` over their mixed windows give no value with the reader on and off, and a single-family window of the same series gives the same value on both | `crates/ravel-query/tests/rollup_exact.rs` | The schema family not stored, so the rollup combines across families and returns a value | A mixed window sent raw as a whole (the test asserts its hours are read from rollups) |
| (c) | `data_stats_names_the_tier_per_phase`: a window that is exactly one UTC day, cold on a counting store: resolve as for raw, plan 0, probe 0, scan 0, `rollup` 3 GETs (1 manifest, 2 for one day); warm, `rollup` 0 GETs and the same cache-served bytes; an unaligned window: `rollup` 5 GETs and the edge hours' requests under plan, probe and scan | same file | Rollup reads charged to the probe phase | A footer read per part, which gives 4 cold `rollup` GETs per day |
| (d) | `two_builds_of_one_coverage_write_one_key`: two folders build the same day from the same snapshot; both PUTs target one key, the second returns `AlreadyExists` and counts as success, and exactly one `.rday` object exists | `crates/ravel-catalog/src/fold/tests/rollup_coverage.rs` | A build that writes a creation time into the object, so two keys | Series written in hash-map order, so two byte layouts |
| (f) | `a_retired_source_bucket_drops_the_day_and_never_rebuilds`: a tombstone on one source bucket of `D`; the next fold drops `D`; three later folds build nothing for `D`; statements read `D` raw | same file | Coverage that ignores `retired_hours`, so the day stays named | A rebuild of the remaining sources, which the rule forbids |
| Format | `head_version_is_three_exactly_when_rollups_are_named`: field 14 present gives 3 with or without retired hours, absent gives today's 1 or 2; a version-3 HEAD fails a build whose read set is `[1, 2]` with the typed newer-version error | `crates/ravel-catalog/src/snapshot_format/head.rs` test module | Version 3 stamped on every HEAD | Version 2 kept when both retired hours and field 14 are present |
| Format | `rday_and_rroot_round_trip_and_reject_corruption` (proptest, seed file checked in): every row field round-trips by bit pattern, NaN payloads and `-0.0` included; every truncation and single-bit flip gives a typed error | `crates/ravel-catalog/src/snapshot_format/` test module of the new codec | A checksum that skips the row index | A decoder that panics on a short section |

## Task decomposition

(The order of these tasks, three added tasks and R4's precondition are
restated in the build-now amendment below.)

Each task is one crate or a small file set and one behaviour change. Gate
tiers and disk floors follow `.claude/skills/fleet-task-spec/SKILL.md`
(near 778 to 789, "Every spec also declares its gate tier and disk
floor"): script-only is 10 GB; executor is 40 GB when
`scripts/gates.sh --tier executor -p <crate> --dry-run` runs no lane and
60 GB when it runs one or more. The dry runs, in this tree on 2026-12-01,
all exit 0 (a lane run is a command beyond the crate's own clippy,
nextest and doctest runs and the closure's one `cargo check`):

| Crate | Cargo commands | Lane runs | Floor |
|---|---|---|---|
| ravel-promql | 4 | 0 | 40 |
| ravel-query | 4 | 0 | 40 |
| ravel-catalog | 7 | 3: two invariants clippy runs, the invariants nextest run | 60 |
| ravel-maintain | 7 | 3: two invariants clippy runs, the invariants nextest run | 60 |
| ravel-server | 12 | 8: clippy with `sql`, `agents`, `mcp`, `mcp,agents`, `flight-sql`, `esql` and the invariants features, and one nextest run with all of them | 60 |
| ravel-cli | 6 | 3: invariants clippy, `sql-explain` clippy, one nextest run with both (no closure `cargo check`) | 60 |

Could start before approval; neither prejudges an owner question.

| Task | Files | Work | After | `gate_tier` | `disk_floor_gb` |
|---|---|---|---|---|---|
| P1 | `crates/ravel-promql/tests/exact_hour_statistics.rs`, the matrix section of `docs/query-engine.md` | the missing fixture: two samples at one timestamp across two sources, a staleness marker winning and losing; the matrix's gap sentence (near 5272 to 5278) updated | none | executor (`-p ravel-promql`) | 40 |
| M1 | `deploy/metricsbench` (`run.sh`'s read-back statement list and a `stage1-bands` file for the new statements, with `tests/run.test.sh`), then a bench run on the baseline tenant | aligned and unaligned one-day and 30-day windows at L1, each statement's own `data.stats` recorded; decision (g)'s L1-side predictions posted on #118 before the run | none | script-only | 10 |

Wait for the owner's approval and owner question 1.

| Task | Files | Work | After | `gate_tier` | `disk_floor_gb` |
|---|---|---|---|---|---|
| R1 | `crates/ravel-promql` (a new hour-statistics module, the matrix test) | the row statistic and the combination for every served row as library code; the matrix test computes both through it and keeps the evaluator as the oracle; a fixture for a window with a raw hour holding two resets beside rollup hours (decision (b) step 7, open point) | P1 | executor (`-p ravel-promql`) | 40 |
| A1 | `docs/adrs/4747-erasure-boundary-for-statistics-bearing-objects.md` | the ADR-4747 amendment that this ADR's decision (e) asks for: the rollup as a sixth carrier, and rule 4's condition added to ADR-4747 decision (a), written against decision (a) as the fold race amendment (#4790) and the correction section (#4796) state it, including the first-sight condition, and against the owner's rule for tombstoned buckets (#4747 comment 7316771251) | approval, the owner's rule for tombstoned buckets, and the owner's approval of the amendment text | script-only | 10 |
| R2 | `proto/ravel/catalog.proto`, `crates/ravel-catalog` (`snapshot_format/head.rs`, the new `.rday` and `.rroot` codecs), `docs/catalog-and-mvcc.md`, `docs/compatibility.md` | the reader side: HEAD read set `[1, 2, 3]` and `head_format_version_for`, both codecs with checksums and proptests, the `sys/compat` family answer and the rollback statement of "Format rule answers"; no writer | approval | executor (`-p ravel-catalog`) | 60 |
| R3 | `crates/ravel-maintain` (`sweep.rs`, `erasure_rewrite.rs`, tests), the `.done` row of `docs/consistency-model.md`, `docs/deletion-and-gc.md` | the catalog sweep protects manifest-named parts and fails closed on an unreadable manifest, the completion check reads the manifest (decision (e) rule 4) | R2, A1 | executor (`-p ravel-maintain`) | 60 |
| R4 | `crates/ravel-catalog` (`fold.rs`, a rollup build module, tests) | the builder: coverage, settled days, the per-fold budget, the build override, the erasure refusal, supersession in the HEAD CAS (decisions (d), (e), (f)) | R1, R3, and a release carrying R2 and R3 deployed with `catalog-head` activated at 3 | executor (`-p ravel-catalog`) | 60 |
| R5 | `crates/ravel-query` (the PromQL read path, `phase_accounting.rs`, a rollup reader module, tests), with a `crates/ravel-promql` seam if the planner needs one, and the matrix section of `docs/query-engine.md` | eligibility (decision (b)), coverage recomputation, the reader, raw hours combined with rollup hours, the `rollup` phase and block (decision (c)) | R1, R2 | executor (`-p ravel-query -p ravel-promql`) | 40 |
| R6 | `services/ravel-server` (`config.rs` flags, the maintenance wiring, the `data.stats` JSON), `docs/guides/` | the per-tenant build flag, the reader-off flag, the settle override, the build metrics, and rollups in the catalog sweep's held count once ADR-4747's server half adds that count (that count has landed: see the overtaken-statements amendment below) | R4, R5 | executor (`-p ravel-server`) | 60 |
| R7 | `services/ravel-cli` (`catalog.rs`) | `catalog inspect` prints the manifest and each rollup part | R2 | executor (`-p ravel-cli`) | 60 |
| R8 | `deploy/metricsbench` | the read-back records the `rollup` phase; M1's statements run with rollups built, against decision (g)'s rollup-side predictions posted first | R6 | script-only | 10 |

Not planned: per-day statistics, a coarser tier, routing rollup parts
through `.kidx` leaves, and anything lossy.

## What this draft did not read

- GitHub: issue #118 and its comments 5396007275 and 5433209737, the #3941
  readout, detail and pre-registration comments (7312711199, 7312712575,
  7306697188), #3694 comment 6704570952, epic #4749 and the closing date of
  #3694. All are quoted from the dispatch brief of this task.
- Object storage: `stamps.json`, `readback-l1.json` and run d's
  `ingest.json` under the `s3://` paths of the baseline table. Every
  baseline figure is quoted from the brief, and which output file holds
  each figure is as the brief says, or the readout comment where it did
  not say.
- Checked before this ADR landed, outside the draft: the windowed-pass
  rows of the baseline table were recomputed from a copy of
  `readback-l1.json`, and `stamps.json`'s wall and L0 byte figures read;
  the quotes from #118, comments 5396007275 and 5433209737, #3694 comment
  6704570952 and #3941 comment 7313468170 were checked against GitHub; and
  the closing date of #3694 (2026-11-13) was confirmed. `ingest.json` was
  not read.
- The per-part event bounds of the baseline's L1 parts, which decide
  whether its edge hours can be pruned; decision (g) derives them from the
  geometry.
- The MetricsBench label set, so `M_day`; the read-back code of
  `deploy/metricsbench/run.sh`.
- ADR-4233 and ADR-0531 (the rollback stance for an activated version),
  ADR-0052 (whether a series changes shard after a reshard), ADR-0815,
  ADR-0046 (which objects the read cache holds), ADR-0005, ADR-0063,
  ADR-0066, ADR-0092 and ADR-1413, beyond the lines cited.
- `ravel_catalog::compat` (`KNOWN_FAMILIES`) and how a build treats an
  unknown family name in `sys/compat`.
- How the fold reads metrics objects today, and so what a rollup build
  adds to the fold beyond the decode of decision (d).
- The PromQL read path in `crates/ravel-query` (the engine's resolve,
  plan, probe and scan calls), which task R5 changes.
- How `.cstat` and `.kidx` derive the `hash16` in their keys.
- Which ingest hour a sample is filed under at the exact boundary
  `event_ts = ingest_ts - max_ingest_lag`, which moves the "at most 27
  ingest hours" bound by one.

## Amendment (2026-12-04, #4868): four statements the tree and Run A have overtaken

<!-- amendment-applies: sections="The baseline|(b) Eligibility|(e) Erasure and legal hold|(g) Cost, as predictions|Open owner questions|Test plan|Task decomposition" pointer="overtaken-statements amendment" -->

This section records four statements above that the tree or a later
measurement has overtaken, and one condition that has since been met.
Issue #4868 lists them. It changes no decision, no band, no owner answer
and no format. Code and documents are read on `main` at e64513925.

### The rate row's bits

Decision (b)'s copy of the matrix row for `rate` gives evaluator
`0x3f56c38a61fb357a` and combined `0x3f56c38a61fb357b`, and test-plan row
(b), `two_resets_in_one_hour_send_that_hour_raw`, gives the `rate`
evaluator as `0x3f56c38a61fb357a`. The matrix in `docs/query-engine.md`
now reads evaluator `0x3f56c38a61fb357b` and combined
`0x3f56c38a61fb357c` for that row, and
`rate_condition_fails_on_two_resets_in_one_hour` in
`crates/ravel-promql/tests/exact_hour_statistics.rs` asserts those two
values. The matrix and its test hold the current bits; the copy above
holds the earlier pair. The other 48 rows of the copy equal the matrix's,
line for line. The copy's introduction keeps the normative matrix in
`docs/query-engine.md`, so tasks R1 and R5, which work on the matrix test
and the matrix section, take the bits from there, not from this copy.

### Rule 4's HEAD read

Rule 4 of decision (e) says the completion check reads HEAD "once per
bucket call in the per-call form the server uses today". The server no
longer calls the per-call form. The erasure pass (`erasure_rewrite_pass`
in `services/ravel-server/src/maintain.rs`) builds one
`SnapshotReachability` after its last gather and judges every gathered
bucket through it with `judge_erasure_completion`. The invariant evidence,
`served_after_completion` in the same file, builds one per call and judges
each bucket through `bucket_erasure_completion_with_reach`. The per-call
form, `bucket_erasure_completion` in
`crates/ravel-maintain/src/erasure_rewrite.rs`, which builds a fresh cache
for each bucket, has no caller in `services/ravel-server`. ADR-4747's
first 2026-12-02 correction records the same ("The pass's HEAD cache").
So the server reads HEAD for this check through one cache per pass and
one per call, not one per bucket call. Rule 4's added manifest GET per
HEAD read, and test row (e), which covers both forms, are unchanged.

### The baseline's segment counts

The baseline's row "Segments opened per call", "29 to 60, median 31 over
the 90", was counted by a read-back that sent one `min_commit_token` per
shard, four in all, on every call (#4802 comment 7393205953). The resolve
adds a token's segment even when its event range does not overlap the
window, and leaves it out once the resolved set holds a part of the
token's replacement (`crates/ravel-catalog/src/catalog.rs`). On this
compacted catalog that adds each token's L0 object to every window but the
newest of each probe. Without tokens the same 90 windows open 25 to 56
segments: 4 fewer in 87 windows and the same number in the other 3 (the
same comment; Run A's readout, #4802 comment 7392623597, gives 25 and 56
as the minimum and maximum in both regimes), median 27 (Run A's window
bodies, run mb-4802a-20261203T202358Z-25ae97b1e). M1's predictions say
Run B sends no tokens (#118 comment 7396828893). ADR-4802 records the
same for its own Context in its section "The segment counts in Context".

Decision (g)'s one-day row predicts 0.8 to 1.0 times L1, where L1 is the
token-bearing count of the same call. Without tokens and with no rollup,
the same calls open 0.86 to 1.0 times that count (25 of 29 at the low
end, and the newest window of each probe unchanged), inside the row's
range. Its 30-day row with rollups predicts 29 to 60, the edges of one
one-day window; without tokens that edge range is 25 to 56, and its miss,
above 60, is unchanged. No band moves. Under decision (b) step 2 a request
that carries a `min_commit_token` reads raw, so a read-back sent as the
baseline's was would read raw even with rollups built.

### The 30-day wall at the raw tier

Decision (g) gives no raw-tier wall for the 30-day unaligned window; it
predicts only the wall with rollups, 5 to 25 s. Owner question 1's
approved answer schedules R1 to R7 when M1 shows a 30-day window at L1
above 25 s or above 300 MB of probe bytes from cache, and names the wall
arm the expected trigger without a figure. Run A gives one, as a
prediction: no 30-day window has been run at L1. Across Run A's 180
one-day windows the wall is about 413 ms times the segments opened, and a
segment's catalog decode runs for about 0.44 s on the blocking pool
(#4802 comment 7393205953). The comment's figure for the 30-day row is 41
to 56 s: about 120 segments at the baseline's 344 to 468 ms per segment
with the four token objects left out of each count (derived in #118
comment 7396828893). ADR-4802's pre-registered row for the same window,
36 to 56 s, divides by counts that include the token objects (its section
"What Run B adds after Run A"). M1's predictions, posted on #118 as
comment 7396828893, keep that registered row and its band to decide a
miss, set Run A's 41 to 56 s and a derived 46.7 to 48.3 s beside it, and
expect the wall arm to fire. The trigger is still read from M1's
measurement.

The baseline's row "What bounds the windows" gives probing about 30
segment catalogs from cache, and owner question 1 cites the same evidence.
Run A puts the window's time in those catalog decodes, run one after
another. The read gate has one permit on the 2-CPU server (its default is
`max(1, cores - 1)` in `services/ravel-server/src/config.rs`), so a
window's decodes queue behind each other (#4802 comment 7393205953).
Issue #4861 records the read-gate finding.

### R6's held count

Task R6's row adds rollups to the catalog sweep's held count "once
ADR-4747's server half adds that count". That count has landed in #4823:
the server publishes `ravel_maintain_catalog_objects_held_by_legal_hold`
(`services/ravel-server/src/maintain.rs`), as rule 6 of decision (e)
already says. The condition is met; adding rollups to that count is still
R6's work.

Refs: #4868, #118, #4802, #4823, #4861

## Amendment (2026-12-30, #5723): the tier is built now, with the rules the read path needs and a verification plan

<!-- amendment-applies: sections="Open owner questions|Task decomposition|(b) Eligibility|(c) No silent approximation|(e) Erasure and legal hold|Format rule answers|Test plan" pointer="build-now amendment" -->

Epic #5723. This amendment changes one owner answer, adds rules to
decisions (b) and (c) that the read path needs and the ADR did not state,
replaces the task table's order with waves, and adds a verification plan.
It changes no object layout, no matrix row, no band of decision (g) and no
other owner answer. Decisions (a), (d), (e) and (f) stand as written.

### Where this came from

Epic #5723 started from a proposal for a different tier: buckets of 5
minutes and 1 hour, a new `RAGG` segment format under new data-side key
prefixes, one catalog HEAD per resolution, a rollup reference on
`CompactionRecord`, a `ravel_resolution` request parameter with `auto` as
the default, `rate` and `increase` within 1 % of the raw answer, and
rollup retention longer than raw retention. Each part of it meets a
decision already made:

| Proposal | What already decides it |
|---|---|
| A lower resolution served by default | ADR-3694 decision 8: a lossy resolution is a request-time opt-in in its own ADR, never a default. "Options considered" 3 here. |
| Data-side objects under new key prefixes | Placement option A3, rejected in decision (a). |
| A rollup reference on `CompactionRecord` | Placement option A4, rejected in decision (a). Version 3 and field 12 of that record are now taken by ADR-5255's count index. |
| Statistics computed inside one bucket's compaction | Decision (a), "Why entries and not parts": one event hour is spread over several ingest-hour buckets and can hold a late L0 record beside an L1 part, and per-part statistics of one hour do not combine exactly. |
| `sum_over_time` and `avg_over_time` served | RAW ONLY in the matrix. |
| A commit token pins only its own hour and later hours to raw | Decision (b) step 2: a request with a token reads raw as a whole. A token's hour is an ingest hour, not an event hour. |
| Rollups kept after raw data is retired | Decision (f) rule 1: a day with a retired source bucket is dropped and never rebuilt. |

The owner chose on 2026-12-30 to build this ADR's tier instead (#5723).
The proposal's verification plan (a TLA+ model, runtime invariants with
mutants, an Antithesis workload) is kept and mapped onto this ADR's
mechanisms in "Verification" below.

### Owner question 1 is answered again: build now

The approved answer of 2026-12-04 was to build nothing until task M1 showed
a 30-day window at L1 above 25 s or above 300 MB of probe bytes from cache.
M1 has not run: its statements are in MetricsBench Run B leg H (#4821),
and #4821 is open with no readout on 2026-12-30. No 30-day window has been
measured at L1. The raw-tier figures for that window are still the
predictions of decision (g) and of ADR-4802 (120 segments, 190 to 260 MB,
36 to 56 s).

The owner's answer of 2026-12-30 replaces it: tasks R1 to R8 are scheduled
now, without the M1 trigger. Two things follow.

- M1's raw-tier rows are still measured, in the same run as task R8's
  rollup-side rows, so each band of decision (g) is read against a raw
  figure taken on the same binary and box. The raw-tier predictions are
  already posted (#118 comment 7396828893).
- ADR-5060 (Accepted 2026-12-13) says "ADR-0118 rollups stay unbuilt (M3
  rejected until decode and routing are fixed and a live trigger fires on
  an exact, useful query shape)", because the measured metrics cost is
  serial catalog decode and none of MetricsBench's long-range statements is
  rollup-exact. Both reasons still hold as facts. This answer overrides
  the conclusion, and ADR-5060 carries a pointer to it. What it costs is
  stated in "Consequences of building now" below.

Owner answers 2 to 5 stand: no ordering with ADR-0593's L2, rollups built
only for tenants a maintenance process flag names, per-hour resolution, and
at most 15 % of L1 bytes per tenant.

### Rules added to decision (b)

(Rules 11, 13 and 14 are changed, and the closing paragraph on step 7 is
answered, in the absent-object amendment below.)

The ADR's "What this draft did not read" lists the PromQL read path. Read
on `main` at 28ff8b8cd, it has five properties decision (b) has to answer.

10. **One fetch per matcher set.** The engine fetches once per distinct
    matcher set and every selector over that set reads one sample pool
    (`prefetch_metric_plans` and `MergedSource`,
    `crates/ravel-query/src/engine.rs`). A matcher set is served from
    rollups only when every selector of the statement over that set is the
    range argument of a served row. Otherwise the whole matcher set reads
    raw, with the cause "shared selector". Rollup rows never enter the
    sample pool: they reach the evaluator through their own source, keyed
    by selector plan and matrix row, so no other selector can read them as
    samples.
11. **The plan names the rows.** A verdict belongs to a form, a function
    and a sample kind, not to a function name: `rate(m[w])` is served
    under condition for floats, a bare `rate(h[w])` over native
    histograms reads raw, and `histogram_quantile(0.9, rate(h[w]))` is
    served where the same call with another quantile is not (decision
    (b), "exactly the forms the matrix names"). So `SelectorPlan`
    (`crates/ravel-promql/src/plan.rs`) carries two rows for its
    selector, each of which may be none: the float row, from the function
    the selector is the range argument of, and the histogram row, from
    the enclosing form when it is one the matrix's histogram table names.
    The sample kind is not known when the plan is built. It is read from
    the rows: a series and hour whose row is of a kind for which the plan
    carries no row sends the statement raw as a whole, with the cause
    "sample kind not served under this form". Two tests hold this. One
    fails when a function of `FAMILIES`
    (`crates/ravel-promql/src/functions/mod.rs`) has no float verdict of
    served, served under condition, or raw only. The other holds the
    histogram forms as a list and fails when that list and the histogram
    table of the matrix differ in a form or a verdict.
12. **Both evaluation paths.** A range function is evaluated with one read
    over the whole grid at the top level and once per step under an
    aggregation. Both call one combination function of task R1's library.
    Test plan item `rollup_answers_equal_raw_on_every_matrix_fixture` runs
    every served row in both positions.
13. **Segment admission counts raw segments only.** `max_segments` is
    enforced at resolve, on every sealed segment of the window. With the
    reader on, the order is: resolve, the manifest GET, coverage (steps 5
    and 6), then admission over the segments that overlap an hour read
    raw. A statement the tier serves is not refused for segments it will
    not open. Step 7 has two halves, and admission sits between and
    after them:
    - (i) The row checks of step 7 run on the rollup rows read: a mixed
      row, a series that changes sample kind among them, the reset
      witness, and rule 11's kind check. They can turn a rollup hour raw
      or send the statement raw as a whole.
    - (ii) Admission runs over the raw set as it then stands: the edge
      hours, the stale hours and the hours (i) turned raw, or every
      segment of the window when (i) sent the statement raw.
    - (iii) The raw hours are opened, and step 7's checks on raw samples
      run: the kind rule and the reset count of a raw hour.
    - (iv) When (iii) sends the statement raw as a whole, the statement
      starts again as a raw statement. Admission runs over every segment
      of the window, and then every segment is read for the whole
      window, the ones opened at (ii) included: a segment is cut by
      ingest hour, so one opened for an edge hour can hold samples of an
      hour that was on the rollup until (iii), and at (ii) only its
      edge-hour samples were taken. The samples kept from (ii) are not
      merged into the second read. A statement refused at (iv) fails
      with the refusal it gets today.

    So a statement that ends up raw is refused exactly when it is refused
    today, after it has opened at most the segments (ii) admitted. The
    series and sample limits are unchanged and apply to raw samples; a
    rollup row counts as one sample for `max_samples`.
14. **Distributed queries.** The tier choice runs at the coordinator before
    the distribution gate. The gate and the slices see only the segments
    of raw hours. Rollup objects are read by the coordinator alone and
    charged to the `rollup` phase. A worker never reads a rollup. The
    gate runs where admission runs under rule 13, at (ii) and again at
    (iv). At (iv) the statement is distributed, or not, as a raw
    statement over its whole window, and the results of slices
    dispatched after (ii) are dropped, for the reason rule 13 (iv)
    gives. Task R5's test
    `one_segment_spans_a_two_reset_edge_hour_and_a_rollup_hour` holds
    this: one segment overlaps an edge hour with two resets and the
    whole hour beside it, and the answer with the reader on equals the
    answer with it off, bit for bit.

Step 7's open point stands. Task R1's fixture decides whether an hour with
two or more resets is read raw beside rollup hours, or sends the statement
raw as a whole.

### Rules added to decision (c)

(The cause "rollup object absent" is added in the absent-object amendment
below.)

- The whole-statement refusal causes gain "shared selector" (rule 10),
  "sample kind not served under this form" (rule 11) and
  "manifest unreadable", which is step 4's failure when HEAD names a
  manifest that does not decode or fails its checksum or version check.
  "No manifest" stays the cause when HEAD names none.
- The six phase names are pinned by a test
  (`crates/ravel-query/src/http/mod.rs`). The change that adds the `rollup`
  phase changes that pin to seven names in the same commit.
- A worker's spend arrives pooled and is charged to scan. That is
  unchanged, and by rule 14 it never holds a rollup read.

### Format rule answers: what is now fixed

- `SnapshotHead` field 14 and HEAD version 3 are still free on `main`
  (`proto/ravel/catalog.proto`, `HEAD_FORMAT_VERSIONS` is `[1, 2]`).
  ADR-5255 kept its reference out of HEAD so that this stays so
  (ADR-5060, the ADR-5255 amendment).
- The note under option A4 that `CompactionRecord` version 3 is free is
  overtaken: ADR-5255 took version 3 and field 12. It affects only the
  rejected option.
- `sys/compat` has 13 families and `didx` is the newest. A new family
  starts at version 0, which means "write nothing". Task R2 adds one
  family, `rollup`, for the `.rday` and `.rroot` envelopes together,
  starting at 0, whose version 1 requires `catalog-head` at 3. The fold
  builds and names rollups only when both are active. One family and not
  two, because neither object is ever written without the other.
- Task R4's wait for "a release carrying R2 and R3 deployed with
  `catalog-head` activated at 3" is a rule for running the writer, not for
  merging it. R4 merges after R2 and R3. Its code reads the active
  versions from `sys/compat` and builds nothing below them, as the count
  index's publish gate does (`count_index_gate`,
  `crates/ravel-maintain/src/publish.rs`). An operator activates the two
  families only on a deployment where every HEAD reader runs a release
  with R2 and R3.

### Task A1: the erasure text for ADR-4747 and the tombstoned bucket

Decision (e) leaves two things to the owner. Both are asked here, once.

- **The ADR-4747 amendment.** A1 adds the rollup to ADR-4747's value
  inventory as one more carrier (ADR-5255 has added the count index since
  this ADR called the rollup the sixth), and adds rule 4's condition to
  ADR-4747 decision (a): `.done` is withheld while the manifest named by
  the HEAD the check read lists a day, whose source ingest-hour range
  holds a bucket the request rewrote, with an hour whose coverage digest
  differs from the one recomputed from that HEAD's snapshot entries, and
  withheld when a manifest GET fails. (The scope was widened on
  2026-12-31: see ADR-4747's correction of that date.)
- **The tombstoned bucket.** ADR-4747's check returns clear for a bucket
  under a retention tombstone before it reads HEAD (its residual 18,
  "Unchanged"). **Recommendation:** the rollup follows that rule as it
  stands and A1 adds no clause for it. A rollup hour is served only while
  its coverage digest matches the entries the statement resolved, so it
  is servable exactly as long as the raw entries of that bucket are. The
  tier adds no value a raw read of the same snapshot would not return,
  and the fold that records the retired hour drops the day in the same
  CAS (decision (f) rule 1). **Under the other answer** (the check reads
  the manifest before the tombstone return): `.done` waits on rollups
  where it does not wait on the raw entries they were built from, and
  every completion check of a tombstoned bucket costs a HEAD read and a
  manifest GET it does not cost today.

Approval of this amendment approves A1's text on those terms and the
recommended tombstone rule. A1 still lands as its own pull request against
ADR-4747.

### Verification

(`NamedPartsExist`, its mutant and workload scenario 5 are replaced, and the
wording of `NoErasedValueServedAfterDone` is widened, in the absent-object
amendment below. The model's builder steps, its HEAD version and one more
invariant are in the HEAD version correction below.)

The model, the properties and the workload follow the method of ADR-4326:
a TLA+ area under `formal/tla/`, a traceability table that
`scripts/check-tla.sh traceability` resolves, one runtime property per
invariant in `crates/ravel-invariant`, and one mutant per property that is
shown to falsify it.

```mermaid
flowchart LR
  subgraph fold[fold process]
    F1[fold publishes HEAD] --> B1[build settled day: PUT .rday parts]
    B1 --> B2[PUT .rroot manifest]
    B2 --> F2[next HEAD CAS names manifest, field 14]
    F2 -. coverage changed .-> D1[drop day in same CAS]
  end
  subgraph store[object storage]
    H[(HEAD)]
    P[(.rday / .rroot)]
    S[(snapshot entries)]
  end
  F2 --> H
  B1 --> P
  B2 --> P
  subgraph query[query node]
    Q1[resolve snapshot] --> Q2[GET manifest]
    Q2 --> Q3{hour digest equals recomputed?}
    Q3 -- yes --> Q4[rollup rows]
    Q3 -- no --> Q5[raw samples]
  end
  H --> Q1
  S --> Q1
  P --> Q2
  subgraph maintain[maintain process]
    E1[erasure completion check] --> E2{manifest names a stale day?}
    E2 -- yes --> E3[withhold .done]
    W1[catalog sweep] --> W2{named by HEAD manifest?}
    W2 -- no, past horizon --> W3[delete]
  end
  H --> E1
  H --> W1
```

**The model.** `formal/tla/rollup/RollupLifecycle.tla` extends
`formal/tla/common/RavelObjectStore.tla` and reuses the lifecycle area's
erasure and sweep actions rather than restating them. It has one HEAD, not
one per tier. Constants for the checked configuration: two shards, one
event day of two hours plus one unsealed hour, two series (one kept, one
erased), two fold workers, one reader with a cached HEAD. Each multi-step
operation is two or more actions so a crash or another worker can land
between them:

- build: PUT the parts and the manifest, then the HEAD CAS that names
  them;
- fold supersession: a HEAD CAS that changes an hour's entries drops the
  day in that CAS;
- late commit into a sealed source bucket;
- erasure: request pending, rewrite published, refold, completion check,
  `.done`;
- retention tombstone, then the fold that records the retired hour;
- catalog sweep under the protection horizon;
- read: resolve from a cached HEAD, GET the manifest, choose a source per
  hour.

Invariants, each named for what this ADR decides:

| Invariant | Decision | States |
|---|---|---|
| `RollupHourMatchesResolvedEntries` | (b) step 6, (f) rule 4 | a reader takes an hour from a rollup only when the stored digest equals the digest of the entries it resolved |
| `TokenStatementReadsRaw` | (b) step 2 | a statement with a commit token takes no hour from a rollup |
| `PendingErasureReadsRaw` | (b) step 3, (e) rule 1 | while a request is pending no statement takes an hour from a rollup |
| `DoneImpliesNoStaleDayNamed` | (e) rule 4 | when `.done` exists, the HEAD the check read names no day with a stale hour that the request's window covers and whose source ingest-hour range holds a judged bucket (the scope is ADR-4747's correction of 2026-12-31; this row first said "over a rewritten bucket") |
| `ChangedHourDropsDay` | (d) rule 4, (e) rule 3 | after any HEAD write, the manifest that HEAD names lists no day with an hour whose digest differs from the digest of that HEAD's own entries |
| `OneSourcePerHour` | (b), "each hour is answered by exactly one source" | every hour of a statement's window is read from exactly one of rollup and raw, for every series |
| `RawOnlyRowReadsRaw` | (b), the matrix | a statement under a RAW ONLY row takes no hour from a rollup |
| `NamedPartsExist` | (d) rule 5 | every part of a manifest named by HEAD, or by a reader's HEAD cached within the protection horizon, exists in the store |
| `RetiredDayNeverRenamed` | (f) rule 1 | a day with a retired source bucket is in no later manifest |

Seven of the nine are decided by one guard each, and the negative
configuration of each is the model with that guard removed. Two are a
second check behind the fold, and a correct fold never lets them fail:

- `DoneImpliesNoStaleDayNamed`. `ChangedHourDropsDay` already keeps a
  stale day out of every HEAD, and decision (e) rule 4 says the manifest
  check exists for a fold defect. Its negative configuration switches off
  both the fold's drop and the completion check's manifest read.
- `RollupHourMatchesResolvedEntries`. A reader resolves hours at or below
  the HEAD watermark from the parts of the same HEAD that names the
  manifest, so there the digests agree whenever `ChangedHourDropsDay`
  holds. They can differ, with a correct fold, in two situations: a
  source entry in an ingest hour above the watermark, which resolve
  lists from the store (a day built under the settle override, or a
  late record in a bucket the fold has not yet reached), and the listing
  fallback when a snapshot part cannot be read. The model has the first.
  Its negative configuration removes the reader's digest check alone.

A tenth, `NoErasedValueServedAfterDone`
(after `.done`, no hour a reader with a HEAD read after it takes from a
rollup was computed from a superseded entry), is checked by TLC and has
no negative configuration of its own: three guards stand in front of it
(`ChangedHourDropsDay`, `DoneImpliesNoStaleDayNamed` and
`RollupHourMatchesResolvedEntries`), and removing any one of them leaves
it true.

One temporal property under weak fairness of the fold and the sweep:
`StaleDayEventuallyDroppedAndSwept`, a day whose coverage changed is
eventually in no manifest and its parts are eventually deleted.

Left out of the proposal's model because this design has no such thing: a
second and third HEAD, a tier per resolution, a compaction record that
binds a rollup, a token rule by hour, a retention period per tier, and a
toggle that deactivates a `sys/compat` family (activation only raises a
version).

**Runtime properties and mutants.** Each of the nine guarded invariants
is one `always` property in `crates/ravel-invariant`, placed at the site
of its guard, with a `sometimes` property that shows the guarded branch
was reached, and one mutant under `antithesis-mutants`. A process runs at
most one mutant (`RAVEL_ANTITHESIS_MUTANT`). Each mutant below falsifies
its own property alone, except `rollup-done-skips-manifest`, whose case
follows the table. The rows follow the order of the invariant table:

| Property | Reached when | Mutant |
|---|---|---|
| a rollup hour's digest equals the recomputed one | an hour read raw for stale coverage | `rollup-skip-coverage-check`: the reader trusts the manifest |
| a token statement issues no `rollup` request | a token statement on a tenant with rollups | `rollup-ignore-commit-token` |
| a pending erasure issues no `rollup` request | a statement while a `.dreq` is listed | `rollup-ignore-pending-erasure` |
| `.done` is written only with no stale day named | `.done` withheld on a stale day | `rollup-done-skips-manifest` |
| a HEAD the fold writes names no day with a changed hour | a fold drops a day in the CAS that changes its entries | `rollup-fold-keeps-stale-day` |
| each hour has one source | a statement with rollup hours and two raw edge hours | `rollup-edge-hour-also-from-rollup`: the edge hour is read raw and its whole hour is also taken from the rollup |
| a RAW ONLY row issues no `rollup` request | `sum_over_time` on a tenant with rollups | `rollup-serve-raw-only-row` |
| a part named by HEAD is never deleted | the sweep deletes an unnamed part | `rollup-sweep-ignores-manifest` |
| the builder names no day with a retired source bucket | a build refused for a retired bucket | `rollup-rebuild-retired-day` |

`rollup-done-skips-manifest` changes behaviour only when a HEAD names a
stale day, which a correct fold never writes. In the workload it is
falsified by a pair: the fold worker's process runs
`rollup-fold-keeps-stale-day` and the process that runs the erasure
completion check runs `rollup-done-skips-manifest`. Scenario 3 pins the
two roles to different processes for that run. In task V2 the crate test
`completion_withholds_done_on_a_hand_built_stale_head`
(`crates/ravel-maintain/tests/erasure_rollup.rs`) shows the property go
false under the mutant over a HEAD the test builds by hand, and that
test is also where its reached-branch property is hit outside the
paired run.

`rollup-skip-coverage-check` is reached only in the two situations named
under the invariant table. Scenario 2 produces both. The test plan row
`late_commit_makes_the_day_raw_until_rebuilt` places its late record in
one of them: for a record in a bucket at or below the watermark no
statement sees stale hours, because the fold that first shows the record
to a reader drops the day in the same CAS.

`NoErasedValueServedAfterDone` has no site and no mutant. The workload's
driver checks it end to end in scenario 3 (ADR-4326 decision 1), and this
ADR makes no claim that a single mutant falsifies it: with any one of its
three guards mutated the other two still hold it. Task V3 adds its row to
the traceability table as a driver cell. The area's `.tsv` has nine
lines, one per negative configuration, each naming a mutant, and no
`none:` line.

A mutant is accepted only with the test or run that shows its property
fail, recorded in the area's `antithesis-mutants.tsv` (#4552 is the case
of a mutant that never falsified its property).

**The Antithesis workload.** `antithesis/rollup-lifecycle`, on the
`antithesis/catalog-maintenance` topology: two query nodes with their own
HEAD caches, two maintain and fold workers, the object store and the fault
relay. One query node runs with the reader on and one with it off. The
driver keeps the acknowledged samples and erasures as ground truth. Every
comparison is by bit pattern; there is no tolerance. Scenarios:

1. A fold worker is killed between the part PUTs and the HEAD CAS while
   the other builds the same day. Always: HEAD names only parts that
   exist; both builds of one coverage write one key. Sometimes: an
   unnamed part is swept.
2. Late commits land in a sealed source bucket while one query node's
   HEAD cache is stale. So that a reader sees a record the manifest does
   not cover, the run also builds a day under the settle override and
   then writes a record of that day into an ingest hour above the HEAD
   watermark, and it makes one snapshot part unreadable so that resolve
   falls back to listing. Always: a token statement returns the late
   sample; a statement whose snapshot holds the late record, read
   against a manifest whose digest for an hour does not cover that
   record, reads that hour raw. Sometimes: a day is dropped, rebuilt and served again.
3. An erasure is requested while a day over the erased series is being
   built. Always: no statement returns an erased value after `.done`
   from either node; `.done` is never written with a stale day named.
   Sometimes: a build is refused for a pending request. For the paired
   mutant run, one maintain process is pinned as the fold worker and the
   other as the erasure worker.
4. Counters with one reset and with two resets inside an hour, NaN
   payloads, `-0.0`, staleness markers that win and lose a timestamp,
   over three days, with unaligned windows. Always: the reader-on answer
   equals the reader-off answer bit for bit at the same snapshot, for
   every served row. Sometimes: one statement reads rollup hours and raw
   edge hours.
5. A retention tombstone lands on a source bucket of a built day.
   Always: no GET of a rollup part returns not-found on a node whose HEAD
   cache is inside the protection horizon; the day is in no later
   manifest. Every clock jump across a sweep horizon holds deletes for
   the HEAD cache lifetime first (#4571).
6. Both fold workers contend on HEAD. Always: no rollup is named while
   `catalog-head` is below 3 or `rollup` is at 0. Sometimes: a build's
   HEAD CAS is lost and retried.

The node with the reader off answers from raw at its own snapshot, so the
two nodes are compared only at a snapshot both hold; between such points
the driver's ground truth is the oracle.

### Consequences of building now

- The 30-day raw-tier figure is still a prediction when the first tier
  code lands. If task R8's raw rows miss decision (g)'s raw-tier bands,
  the rollup-side bands are re-derived and reposted before they are read.
- The cost ADR-5060 measured, about 0.44 s of catalog decode per segment
  opened behind one read-gate permit (#4861), is not reduced per segment
  by this tier. The tier lowers the number of segments a long window
  opens, and only for served rows over whole hours. A dashboard of
  `avg_over_time` or `sum_over_time` gains nothing.
- On the backfilled baseline tenant an unaligned one-day window is
  predicted to open 0.8 to 1.0 times the segments it opens today
  (decision (g)). The predicted saving is on aligned windows and on
  30-day windows.
- Decision (g)'s storage and first-build costs are paid for each tenant
  the maintenance flag names, before any saving is measured for it.

### Tasks, in waves

(Task scopes change, and task V4 is added, in the absent-object amendment
below.)

The task table of "Task decomposition" stands for scope, files, gate tier
and disk floor, with these changes: R1 also carries rule 11 (the plan
names the row, and the `FAMILIES` verdict test); R2 adds the `rollup`
family; R5 carries rules 10, 12, 13 and 14; R4 merges after R2 and R3 with
no deployment in between; M1 is folded into R8. Three tasks are added.

| Task | Files | Work | After |
|---|---|---|---|
| V1 | `formal/tla/rollup/`, `formal/tla/README.md`, the area lists of `.github/workflows/ci.yml` and `.github/workflows/tla-nightly.yml`, `scripts/check-tla.test.sh` where it pins those lists | the model, its smoke, live and exhaustive configurations and one negative configuration per invariant. No `traceability.md`: `scripts/check-tla.sh` accepts no row without a Rust path that exists, and skips an area that has no table and is not enrolled | approval |
| V2 | `crates/ravel-invariant`, the property sites in `ravel-catalog`, `ravel-maintain` and `ravel-query`, `formal/tla/rollup/traceability.md` and `antithesis-mutants.tsv`, `formal/tla/TRACEABILITY.md` | the nine site properties, their reached-branch properties and mutants, each mutant shown failing; the traceability table without the row of `NoErasedValueServedAfterDone`, and the `.tsv` with one line per negative configuration | R3, R4, R5 |
| V3 | `antithesis/rollup-lifecycle`, `formal/tla/rollup/traceability.md`, `formal/tla/TRACEABILITY.md` | the workload and its six scenarios; the traceability row of `NoErasedValueServedAfterDone` as a driver cell, which the check accepts only once the workload directory holds its message | R6, V2 |

No two tasks of one wave share a crate, and a task that touches a format,
erasure or the builder rides alone.

| Wave | Tasks | Why this grouping |
|---|---|---|
| 1 | R1 (ravel-promql), A1 (ADR-4747 text), V1 (formal) | no shared file; none needs another |
| 2 | R2 (ravel-catalog, proto) | format boundary, alone |
| 3 | R3 (ravel-maintain) | erasure completion and sweep, alone |
| 4 | R4 (ravel-catalog) | the builder, alone |
| 5 | R5 (ravel-query), R7 (ravel-cli) | R5's tests read days the real fold built, so it follows R4; its promql seam is R1's, already landed |
| 6 | R6 (ravel-server) | wiring, flags, the end-to-end test |
| 7 | V2 (ravel-invariant and three crates) | cross-crate, alone |
| 8 | V3 (antithesis), R8 (metricsbench) | no shared file |

R6 carries the test that shows the tier reachable from the shipping
binary: `rollup_serves_a_day_through_the_http_handler` in
`services/ravel-server/tests/`, modelled on
`promql_query_range_prunes_non_holders_by_label_index`
(`services/ravel-server/tests/metrics_label_index_routing.rs`). It
ingests, compacts with the real `compact_bucket`, folds and builds with
the real fold under the maintenance flag, then sends `query_range` to the
real router over a recording store, with the reader on and off. It
asserts equal bits, the `rollup` block's hour counts, zero segments
opened for an aligned UTC day and 3 `rollup` GETs cold. No test in the
tree today drives ingest, compaction and a PromQL request over HTTP
together.

Refs: #5723, #118, #4821, #5060

## Amendment (2026-12-30, #5723): a named rollup object the store no longer holds, and three results of task R1

<!-- amendment-applies: sections="(a) The rollup object|(b) Eligibility|(c) No silent approximation|(d) Build, supersession and sweep|(e) Erasure and legal hold|Residuals|Test plan|Amendment (2026-12-30, #5723): the tier is built now, with the rules the read path needs and a verification plan" pointer="absent-object amendment" -->

(Four statements of this amendment are corrected, and rule 8 gains one
case, in the model correction below. How the fold reads rules 7 and 8 and
decision (f) rule 1 is in the fold reading correction below.)

Epic #5723. Wave 1 of the build found one hole in this ADR and settled
three points it had left to task R1. This amendment closes the hole and
records the three. It changes no object layout, no matrix row, no band of
decision (g) and no owner answer. It was decided by the session that runs
the epic, on the evidence below, and not by the owner; the owner approved
the build-now amendment, not this text.

### The hole: HEAD can name an object the sweep has deleted

Task V1's model and its review found that `NamedPartsExist` (build-now
amendment, "Verification") does not follow from decision (d) rule 5 and
decision (e) rule 5. The catalog sweep deletes an object that no HEAD
names once it is older than `protection_horizon`, and it takes the age
from the object's `last_modified`, which is the time of its PUT and not
the time HEAD stopped naming it. The sweep's own comment says what follows
from that: "adoption-via-`AlreadyExists` never refreshes `last_modified`,
so an object's age says nothing about whether a fold is about to adopt
and name it" (`crates/ravel-maintain/src/sweep.rs` near 4350). Three
interleavings each end with a
HEAD that names an object the store does not hold:

1. **A reader's cached HEAD.** A day is named for longer than the horizon.
   A query node caches HEAD. A fold drops the day. The sweep's next pass
   deletes the parts at once, because they are old. The node's cached HEAD
   still names them. The same holds for a `.rroot` that a later manifest
   replaced.
2. **An adopted object.** A builder's create-if-absent PUT returns
   `AlreadyExists` on a part or manifest that was written more than a
   horizon ago and is not named (decision (d) rule 3 calls that success).
   The object stays unnamed until the builder's next HEAD edition. The
   sweep may delete it in between, and the edition then names it.
3. **Between the sweep's re-verify and its delete.** The shipped sweep
   reads HEAD again before it deletes, and the delete is a second request
   (`crates/ravel-maintain/src/sweep.rs`, the comment on the remaining
   window near 4354). A builder that adopts the object and wins its CAS
   between the two leaves HEAD naming a deleted object.

The first is the race `.csnap` parts already have, and the shipped resolver
tolerates it: it reads HEAD again once and then falls back to listing. The
second and third exist for `.csnap` too, and the fold heals them by
rebuilding the part. This ADR gave the rollup neither answer. It did say
the opposite of `NamedPartsExist` once: decision (c) reads an absent
rollup raw, "never as an error". So one of the two had to give, and the
invariant does.

**Decision.** The sweep is unchanged: it keeps `last_modified` as the age,
and no unnamed-since marker is added for `.rday` or `.rroot`. A named
object that is absent is made harmless on the read side and is healed by
the fold.

Added to decision (c). "Absent" covers a GET that returns not-found for
the `.rroot` HEAD names or for a `.rday` the manifest lists. A not-found
manifest is step 4's failure and the statement reads raw. A not-found
`.rday` is found where the rows are read, at rule 13 step (i), before any
admission: it sends the statement raw as a whole there, and admission
then runs once, at step (ii), over every segment of the window. Both
carry the cause "rollup object absent", which is not "manifest
unreadable": the first is a sweep race and heals alone, the second is a
damaged object. Neither is an error, and neither is retried within the
statement.

Added to decision (d). Rules 6 and 7 run in every fold that writes a HEAD
while the HEAD it replaces names a manifest. They are part of carrying
the manifest forward, not of the builder, so they run when the builder is
paused and for a tenant the maintenance flag no longer names. A fold that
writes no HEAD runs neither, and this amendment adds no HEAD write. A
fold over a HEAD it cannot decode names no manifest. `ravel-cli catalog
fold --rebuild-key-index` writes a HEAD by copying it, field 14
included, and changes no entry; it is not a fold for these rules. Rule 8
is the builder's, and applies to every create-if-absent PUT of a `.rday`
or `.rroot`, whatever the old HEAD names.

A manifest GET that fails any other way (a 5xx, a timeout) fails the
fold, as a failed GET of a previous snapshot part does today. It is not
read as absent and the manifest is neither dropped nor carried forward
on it. A failed LIST fails nothing and drops nothing for a missing part
in that fold.

6. **The fold drops what it cannot find.** The fold reads the manifest the
   old HEAD names. When that GET returns not-found, the new HEAD names no
   manifest, and every day is unbuilt. When the manifest reads, the fold
   lists the `.rday` keys under `idx/`, and a day with a part that the
   listing does not hold is dropped from the manifest in the same CAS. A
   listing judges only the manifest that was read before the listing
   began: when the CAS is lost, the retry does not reuse the listing for
   a newer manifest, it lists again. So a fold drops a day with a missing
   part exactly when it completed a listing that began after the part
   was deleted; a fold whose LIST failed writes its HEAD and still names
   the day. A dropped day is rebuilt under the builder's budget like
   any unbuilt day: the missing part gets a fresh PUT, and the day's
   parts that are still stored are adopted under rule 8. The extra cost
   is one LIST walk of `idx/` per CAS attempt of each such fold
   (predicted: the pages the catalog sweep already pays for that prefix;
   task R4 measures it).
7. **A manifest that reads and cannot be used.** The fold reads it a
   second time. When it again fails its checksum or does not decode at a
   version this build knows, the new HEAD names no manifest, and the
   builder builds again. A manifest whose version or magic marks it as
   written by a newer build is different, and ADR-4233 decision 4 (H1)
   governs it: the fold fails its cycle, writes nothing, and does not
   unname, overwrite or rebuild over the object, as the shipped fold does
   for a newer `.csnap`, `.npost`, `.cstat` or `.kidx`. So an older fold
   process that meets a newer manifest makes no progress for that tenant
   and signal until it is upgraded, and until then the catalog sweep and
   a `.done` that needs the manifest wait under rule 5. That is the cost
   H1 already accepts for every catalog object.
8. **Adoption is verified.** When a create-if-absent PUT of a `.rday` or
   `.rroot` returns `AlreadyExists`, the builder reads the object and
   checks its bytes against the key's hash before it names it. Rule 3
   called that return success without a read. The check exists because
   the key is the hash of the correct bytes: a damaged object under that
   key would otherwise be adopted again after every drop, and rule 7
   would drop it again at the next fold, with no end. When the bytes do
   not match, the builder names nothing under that key. The day, or for a
   `.rroot` the manifest, stays unnamed until the catalog sweep deletes
   the object, which it does once the object is unnamed and older than
   the horizon, and a catalog legal hold stops that delete (decision (e)
   rule 6). The cost is one whole-object GET per adoption (predicted).
   Adoption has three causes: two builders of one coverage, a retry
   after a crash, and the heal itself. After rule 6 drops a day its
   surviving parts are adopted, and after a lost or unusable manifest
   every `.rday` still stored is, one GET each. Those parts are unnamed
   and often older than the horizon, so the sweep can delete one before
   it is named again (interleaving 2); rule 6 then drops that day once
   more and the part is PUT fresh, so it ends. A damaged key costs more:
   its hash is known only after the build, so each builder pass decodes
   the day again, PUTs and reads, until the sweep deletes the object,
   about a horizon for a fresh object and without end under a catalog
   legal hold, and that work comes out of the per-fold budget. A builder
   may keep the damaged key in memory and skip its day for the life of
   the process; nothing may depend on that memory.

Rule 5 stands: while HEAD names a manifest the sweep cannot read, the
sweep deletes nothing, for that tenant and signal, `.csnap`, `.cstat` and
`.kidx` objects included. Rules 6 and 7 end that state at the next fold
that writes a HEAD, except for a manifest of a newer build, where it
lasts until the fold process is upgraded. The same holds for the `.done`
that ADR-4747's rollup amendment withholds while the manifest cannot be
read.

**The bounds, stated once.** A fold whose watermark has not advanced, and
that holds no hour open and has no re-fold request, returns before it
loads the snapshot and writes no HEAD (`Catalog::fold`,
`crates/ravel-catalog/src/fold.rs`). The watermark advances by ingest
hour. A lost manifest is unnamed by the next fold that writes a HEAD. A
missing part is unnamed by the next fold that writes a HEAD after it
completed a listing begun after the delete; a fold whose LIST failed
does not count. So the next fold that counts can be about an hour away, plus
the fold's own duration (57.5 min on the baseline), and longer while an
operator seal or a quiet held-open range keeps the watermark still. This
ADR gives no upper figure for that case.
Until then a HEAD-named object the store
does not hold stays named, statements over it read raw, and the sweep
and `.done` wait if the object is the manifest. Being unnamed is not
being served again: the day is served from a rollup only after it is
rebuilt, which waits for the builder's budget and for decision (e)
rule 2, and a request stays pending under that rule for at least a
`protection_horizon` after its `.done`.

**Not healed here.** A named `.rday` that is present and damaged is read
raw by decision (c), which subtracts that part's own coverage, and is
dropped by nothing in this amendment: the listing finds it, and the fold
does not read parts. It blocks neither the sweep nor `.done`, which read
only the manifest. It stays named until its day is dropped for another
reason (residual 13). The `rollup` block counts its hours raw under a
new cause, "damaged part".

**Two earlier sentences this overrides.** Decision (c) says an absent
rollup "subtracts its own coverage". That stands for a damaged part and
for a stale day. For a not-found `.rday` the whole statement reads raw
instead, as above. Decision (e) rule 6 says that under a hold on data
keys the tier reads raw "until it completes". By step 3 it reads raw for
as long as the `.dreq` is listed, which is at least a horizon after
`.done`.

**Options weighed.** Extending ADR-1133's unnamed-since marker to `.rday`
and `.rroot` would close interleaving 1 and neither of the others. A
builder that refuses to adopt an object older than the horizon less a
margin would narrow interleaving 2 and leave 3. Both add a mechanism and
still need the read-side rule and the heal, so neither is taken. The cost
of this choice is the bounds above, and after a lost manifest every day
is rebuilt (decision (g): a first build is predicted at 22 to 88 min on
the baseline).

### Three results of task R1

1. **Step 7's open point is closed.** R1's fixture
   `raw_hour_with_two_resets_beside_rollup_hours`
   (`crates/ravel-promql/tests/exact_hour_statistics.rs`) reads an hour
   with two resets raw beside hours taken from rows and gets the
   evaluator's bits for `increase` and `rate`, and for the six histogram
   rate rows. A raw hour feeds its reset corrections to the combination
   one at a time in time order, as the evaluator does; a row holds only
   their sum. So the rule of step 7 stands without its default: a row
   whose in-hour reset count is 2 or more makes that hour raw, and the
   statement is not sent raw for it. A raw hour needs no reset witness,
   whatever its reset count. Residual 10 is closed.
2. **Rules 13 and 14 follow.** In rule 13, step (iii) no longer checks the
   reset count of a raw hour. Two checks are left there, both on the raw
   samples: the kind rule (a series that changes sample kind across the
   window), and rule 11's kind check, which until now read only rows. A
   series can hold samples in raw hours alone, so a raw sample of a kind
   for which the plan carries no row, such as a native histogram under a
   bare `rate(m[w])`, sends the statement raw as a whole with the cause
   "sample kind not served under this form". Step (iv) runs when either
   check fires. Decision (c)'s list of whole-statement refusal causes
   loses "an hour with two or more resets under one of the eight
   conditioned rows": that is now an hour read raw, counted under
   "witness". The test plan's
   `two_resets_in_one_hour_send_that_hour_raw` loses its "otherwise"
   branch and asserts 1 hour raw by witness and 1 from rollups. Rule 14's test
   `one_segment_spans_a_two_reset_edge_hour_and_a_rollup_hour` keeps its
   name and its assertion, equal bits with the reader on and off, and no
   longer reaches step (iv). Task R5 adds
   `a_raw_hour_changes_sample_kind_and_the_statement_restarts`, which
   does: one segment overlaps an edge hour in which a series turns from
   float to histogram and the whole hour beside it.
3. **Rule 11's carrier.** The plan walk returns each `SelectorPlan` with
   its float row and its histogram row in a wrapper, `PlannedSelector`
   (`plan_selectors_with_rows`), and `plan_selectors` is a projection of
   the same walk. Rule 11 said `SelectorPlan` carries the rows; either
   carrier satisfies the rule, and task R5 may move the fields. A
   selector under a subquery at any depth carries no row and reads raw,
   which is wider than decision (b)'s "direct argument" and safe.

One addition to decision (a). A histogram hour can hold histograms of
more than one schema family. Its row's family is then "mixed-family", a
third state beside exponential and custom, and not the "mixed" of an
hour with both sample kinds, which stores no statistics and reads raw. A
mixed-family row is served. It stores no reset correction. Under `delta`
and the three histogram rate forms a window that holds it gives no
value, on both paths, which is what the evaluator returns for a window
that mixes families. The other served rows return what the evaluator
returns: `irate` and `idelta` look only at the window's last two
histograms. `idelta` gives no value when those two differ in family or
are custom with different bounds. `irate` gives no value only for two
custom histograms with different bounds, and treats an exponential and
a custom one as a reset. The rest, such as `count_over_time`, `last_over_time`, `resets` and
`changes`, return their values (`combine_histogram` and `instant_value`,
`crates/ravel-promql/src/hour_stats/histogram.rs`). Step 9's sentence
that such a window "gives no value" is narrowed to this.
Task R2's codec
needs the third state. It also refuses a count that does not fit the
4 bytes of decision (a) on encode, and validates every row on decode: the
library's counts are 8 bytes wide and its sums are unchecked.

### Verification, as changed

`NamedPartsExist` is withdrawn. Three properties take its place:

| Property | Kind | States |
|---|---|---|
| `SweepDeletesOnlyUnnamed` | safety | the sweep deletes a `.rday` or `.rroot` only when the HEAD it read before the delete, and the manifest that HEAD names, do not name it |
| `AbsentObjectReadsRaw` | safety | a statement that gets not-found for a named `.rroot` or `.rday` takes no hour from a rollup |
| `AbsentObjectEventuallyUnnamed` | liveness, under weak fairness of the fold and of the watermark's advance | a HEAD-named object the store does not hold is eventually named by no HEAD |

The mutant `rollup-sweep-ignores-manifest` now pairs with
`SweepDeletesOnlyUnnamed`. One mutant is added,
`rollup-reader-serves-past-absent-part`, for `AbsentObjectReadsRaw`: the
reader keeps the hours of the day's other parts when one part is
not-found. Nine guarded invariants less one plus the two safety
properties is ten, with ten mutants; the liveness property has no site
and no mutant, like `StaleDayEventuallyDroppedAndSwept`. So the area's
`.tsv` has ten lines where the build-now amendment says nine, and task V2
has ten site properties where it says nine.

Workload scenario 5 is replaced, and it is interleaving 1. A day is built
and named, and the driver ages it past the sweep horizon, following
#4571's rule for that clock jump (HEAD writes are frozen and HEAD has
held still for the cache lifetime and its margin before the jump), and
then lets both nodes refresh their HEAD. With no further clock jump, the
HEAD cache of the node with the reader on is held stale, a retention
tombstone lands on a source
bucket of the day, the fold drops the day and the sweep runs. Always: a
statement on either node returns the raw answer and no error; the day is
in no later manifest; a HEAD-named object the store does not hold is
named by no HEAD after two folds that each wrote a HEAD following a
completed listing begun after the delete (a fold whose LIST the fault
relay failed is not counted). Sometimes: a GET of a
rollup object returns not-found, and the statement that got it carries
the cause "rollup object absent". Any other clock jump across a sweep
horizon keeps #4571's rule: a cache's age runs on a monotonic clock
that a jump does not move, so without the hold a sweep can delete a raw
input a cached HEAD still serves, and the raw fallback with it.

Task V1's model lands with `NamedPartsExist` and states as constants the
assumptions that invariant needs; its README names them as assumptions
this ADR did not make true. Task V4 replaces the invariant with the three
properties above and removes those constants.

Scenario 1's first Always changes with it. "HEAD names only parts that
exist" becomes: a HEAD-named object the store does not hold is named by
no HEAD after two folds counted as in scenario 5 above, and no statement
fails or differs from raw meanwhile.
The crash of that scenario followed by an adoption is interleaving 3.

`NoErasedValueServedAfterDone` is widened. The build-now amendment
worded it for "a reader with a HEAD read after" `.done`, named three
guards, and said that removing any one of them leaves it true. That is
true of the form it covers, and TLC agrees: with the digest check, the
fold's drop or the completion check removed, one or two at a time, it
finds no violation, and with all three removed it finds one 16 states in
(`formal/tla/rollup/results.md`, measured 2026-12-30). The property now
covers every statement resolved after `.done`, a reader holding an older
HEAD included. What covers that reader is decision (b) step 3: a request
is pending for as long as its `.dreq` is listed, and the sweep removes a
`.dreq` only a `protection_horizon` after its `.done`
(`crates/ravel-maintain/src/sweep.rs`, the request-record rule). The
digest check does not cover it, because it compares the old day with the
entries of the same old HEAD. So the wider form has a fourth guard, the
pending test, and that guard decides it alone: with the test removed and
the other three in place, TLC finds a statement that takes an erased
value 14 states in, in a trace that needs a HEAD cached before `.done`.
Two sentences of the build-now amendment are narrowed to the form they
were written for: that removing any one guard leaves the property true,
and that each mutant falsifies its own property alone. For the wider
form the mutant `rollup-ignore-pending-erasure` falsifies both
`PendingErasureReadsRaw` and this property. The property still has no
negative configuration and no mutant of its own: the three guards of the
narrower form each leave it true alone, and the fourth already has
both.

The property holds only for a reader whose cached HEAD is younger than
the horizon. The model states that as a constant, with a configuration
that fails without it. The defaults are 30 s against 25 h 5 min
(`DEFAULT_HEAD_CACHE_TTL_NS`, `DEFAULT_PROTECTION_HORIZON_NS`), and
nothing refuses a configuration that inverts them (residual 12).

The builder's "pending" in decision (e) rule 2 is the same test as the
reader's: a listed `.dreq`, whether or not its `.done` exists.

The model's `exhaustive.cfg` leaves the late commit out so that the
search ends: with a crash, a tombstone, an unsealed record and an erasure
it ends at 7,308,446 distinct states (`formal/tla/rollup/bands.tsv`,
measured 2026-12-30). A late commit with an erasure and no crash is
searched to the end in `positive/late-commit.cfg`, at 4,832,513 distinct
states (same file). A late commit beside a crash, a
tombstone or an unsealed record has not been. Task V4 restores the full
event set under a measured budget.

### Residuals added

11. **Raw reads, a paused sweep and a waiting `.done` after a delete.**
    Between the delete of a named object and the fold that unnames it
    (rule 6, and for a part only a fold with a completed listing),
    statements over the day read raw, and if the object is the
    manifest the catalog sweep deletes nothing for the tenant and signal
    and a `.done` that needs the manifest waits. The bound is given under
    "The bounds, stated once" and is not measured.
12. **The recorded `head_cache_ttl` is not checked against
    `protection_horizon`.** The erasure property above needs a cached
    HEAD to be younger than the horizon. A query process refuses a TTL
    above the one `sys/gc` records (`validate_query_head_cache_ttl`,
    `crates/ravel-maintain/src/gc_config.rs`), and the defaults are far
    apart, but no check compares the recorded TTL with the recorded
    horizon. Reported, not fixed here.
13. **A damaged `.rday` stays named.** It reads raw and nothing drops it
    ("Not healed here").

### Tasks, as changed

| Task | Change |
|---|---|
| R2 | the third schema family state; range check on encode and row validation on decode |
| R3 | no change to the sweep's age rule; its tests add a named manifest that is not-found (the sweep deletes nothing) beside the undecodable one |
| R4 | decision (d) rules 6 to 8, with tests `the_fold_drops_a_manifest_the_store_lost`, `the_fold_drops_a_day_with_a_missing_part`, `a_lost_cas_does_not_reuse_the_listing`, `an_unusable_manifest_is_unnamed_after_a_second_read`, `a_manifest_of_a_newer_build_fails_the_fold` and `a_damaged_object_under_the_key_is_not_adopted`, and the measured LIST cost |
| R5 | the "rollup object absent" cause and both of its paths; step (iii) with rule 11's check on raw samples and without the raw-hour reset check; the test of result 2 |
| V2 | ten site properties and ten mutants, with the two safety properties that replace `NamedPartsExist` |
| V3 | scenario 5 as above |
| V4 (new) | `formal/tla/rollup/`: the three properties in place of `NamedPartsExist`, the absent-object read and the fold's drop as actions, the new negative configuration, the three sweep assumption constants removed, a watermark that advances (V1's does not move, and the new liveness property needs it to), and the full event set in `exhaustive.cfg` under a measured budget. After V1; it shares no file with R2 and rides in wave 2 |

Refs: #5723, #5726, #5728

## Correction (2026-12-30, #5779): what the model of the absent-object amendment found

<!-- amendment-applies: sections="Amendment (2026-12-30, #5723): a named rollup object the store no longer holds, and three results of task R1|Residuals" pointer="model correction" -->

Task V4 modelled the amendment above with the sweep as shipped
(`formal/tla/rollup/`). All ten safety properties hold (eleven were
checked: see the HEAD version correction below). The model corrects four
statements and finds one case rule 8 does not cover. Like the amendment,
this was decided by the session that runs the epic and not by the owner.

1. **The liveness property.** "A HEAD-named object the store does not
   hold is eventually named by no HEAD" is false as worded. The sweep
   deletes a `.rroot`, one builder's CAS names the day, and a second
   builder of the same coverage PUTs the `.rroot` again: the object is
   back, with the same bytes because the key is their hash, and the day
   stays named (`unenrolled/absent-object-restored.cfg`). The property is
   `AbsentObjectEventuallyUnnamed`: such an object is eventually named by
   no HEAD, or the store holds it again. Workload scenarios 1 and 5 take
   the same wording.
2. **Rule 8's "so it ends".** It ends only when less than a
   `protection_horizon` passes between the PUT of an object and the CAS
   that names it. Otherwise the round can repeat without end: a builder
   PUTs the objects, the sweep deletes one before the CAS names it, the
   fold drops the day, and a builder starts again
   (`unenrolled/heal-cycle.cfg`). A builder names what it PUT in its next
   HEAD edition, about an hour later against a default horizon of
   25 h 5 min, so a fresh PUT is far inside the bound. What can exceed it
   in every round is HEAD editions more than a horizon apart, from a
   watermark that does not move or a stalled fold, or adopted objects
   older than the horizon that lose the race with the sweep each time.
   Statements read raw throughout and no safety property fails. No rule
   is added. The bound is stated here and in residual 14.
3. **Rule 8, one case added.** The builder's read of an object after
   `AlreadyExists` can return not-found, because the sweep deleted it in
   between. The builder then PUTs it again, create-if-absent, and treats
   the outcome as it would the first PUT: created is a fresh object, and
   `AlreadyExists` is verified again.
4. **Two figures.** With the three guards of the narrower erasure
   property removed and the pending test in place, TLC finds a violation
   17 states in, not 16. The 14 states for the pending test alone stand
   (`formal/tla/rollup/results.md`, measured 2026-12-30).
5. **The exhaustive configuration.** The paragraph that says
   `exhaustive.cfg` leaves the late commit out describes task V1's model.
   V4's holds all four events and one crash and ends with no violation at
   26,562,507 distinct states (`formal/tla/rollup/bands.tsv`, measured
   2026-12-30 in one run with 2 workers, under a 5,400 s budget). The
   nightly workflow's first run of it is its first on a hosted runner.
   The sentence "Task V1's model lands with `NamedPartsExist`" is history
   for the same reason: V4 replaced that invariant and removed the three
   sweep assumption constants.

### Residual added

14. **The heal has no end if naming always comes a horizon late.** See
    point 2. Nothing detects the repetition; the `rollup` block's
    "rollup object absent" count is the signal an operator has.

Refs: #5723, #5779

## Correction (2026-12-30, #5776): ADR-3694's 40 % L2 trigger is withdrawn

<!-- amendment-applies: sections="What ADR-3694 decided|Contradictions found, reported and not fixed|Open owner questions" pointer="L2 trigger correction" -->

This is the L2 trigger correction. Three passages give ADR-3694 decision
6's trigger, a 40 % share of resolve, plan and probe GETs, as a live rule:
"What ADR-3694 decided", item 10 of the contradictions list, and the
evidence listed under open owner question 1. All three describe ADR-3694 as
it read when this ADR was written. The trigger has since been withdrawn
(#4867, owner ruling of 2026-12-30; ADR-3694 carries its own L2 trigger
correction): ADR-0593's gate, L1 bytes above 80 % of L0 bytes, alone governs
when L2 is scheduled. Contradiction 10 is therefore resolved. So is
contradiction 4: ADR-3694's status line now reads Accepted (2026-11-13).

The trigger was one piece of the evidence for the first answer to owner
question 1, "build nothing of the tier yet". That answer was replaced on
2026-12-30 ("Owner question 1 is answered again: build now"). Decisions (a)
to (g) do not use the 40 % figure.

Refs: #5776

## Correction (2026-12-31, #5731): how the fold reads three rules

<!-- amendment-applies: sections="Amendment (2026-12-30, #5723): a named rollup object the store no longer holds, and three results of task R1|(f) Retention and late data" pointer="fold reading correction" -->

Task R4a built decision (d) rules 4, 6 and 7 and the PUT of rule 8 in the
catalog fold (`crates/ravel-catalog/src/fold/rollup_carry.rs`). Three
places needed a reading. Decided by the session that runs the epic, not by
the owner.

1. **Rule 7, "version or magic".** Only the version marks a manifest as
   written by a newer build. ADR-4233 fixes a family's magic for good, so
   an unknown magic is damage: the manifest is read a second time and then
   unnamed, like one that fails its checksum. A manifest that lists a part
   of a newer part version counts as a newer build's, and the fold fails.
2. **Rule 8, the repeated PUT.** The rule and its added case give no bound
   on "PUT again". The fold stops after four PUTs, fails, and leaves HEAD
   as it was. The next fold starts over.
3. **Decision (f) rule 1.** A retired hour anywhere in a day's source
   ingest-hour range, both ends included, drops the day, even when every
   coverage digest still matches. The builder has to refuse the same days
   by the same test. Otherwise it rebuilds a day that the next fold drops.

A case the ADR does not name: a manifest, or a listed key, that belongs to
another tenant is an isolation breach (ADR-0050 section 2) and fails the
fold.

Refs: #5731, #5723

## Correction (2026-12-31, #5790): the builder names a day with a HEAD write of its own

<!-- amendment-applies: sections="(d) Build, supersession and sweep|(e) Erasure and legal hold|(f) Retention and late data" pointer="builder correction" -->

Task R4b built decision (d) rules 1 to 3 as a library call,
`Catalog::build_rollups` (`crates/ravel-catalog/src/fold/rollup_builder.rs`).
No server path calls it yet. Decided by the session that runs the epic, not by
the owner.

**What changes in rule 1.** The rule has the fold name a built day in its next
HEAD edition. That edition can be an hour away, because a fold whose watermark
did not move writes no HEAD, and the built day would have to be kept in memory
from one fold to the next. The builder instead reads HEAD, builds, PUTs the
parts and the manifest, and CASes a copy of the HEAD that is current then. The
copy differs in field 14, `folder_id` and the format version its content gives,
and in nothing else
(`naming_changes_only_the_reference_the_writer_id_and_the_version`). The model
of the absent-object amendment checked this form (in part: see the HEAD version
correction below).

It costs one HEAD write for each pass that names or drops a day, whatever the
number of days, and none for a pass that changes nothing. A fold in flight at
that moment loses its CAS and lists again.

**What stays.** The digests are recomputed for every day, built or listed,
against the entries of the HEAD the write replaces, and a day that differs is
left out (`naming_recomputes_every_day_against_the_head_it_writes`). A lost CAS
repeats the read of HEAD, of the manifest, of the erasure requests and the
judgement, and not the builds.

**A HEAD version must not come back.** The first-sight rule of ADR-4747 lets
`.done` be written once HEAD's version differs from the one first seen, because
a fold that listed before the rewrite then loses its CAS. On a store that
derives a version from the bytes, two writes that change only field 14 could
bring the first version back: one names a day, a later one leaves it out again
because its part is gone, and the bytes are the first ones. The fold in flight
wins its CAS and publishes the entry of an object the rewrite superseded, after
`.done` (`a_head_put_back_byte_for_byte_admits_a_stale_fold_after_done`, which
copies HEAD by hand and shows the case). So every CAS attempt of a naming write
carries a fresh `folder_id`
(`no_naming_write_restores_an_earlier_head`,
`a_fold_in_flight_across_two_naming_writes_cannot_publish_a_stale_entry`).
`created_unix_ns` is not touched: the server's `head_is_fresh` reads it as the
time of the last fold, and a new value would make the scheduler skip folds.
No reader decides on `folder_id`: `ravel-cli` prints it, and
`canonical_head_digest` zeroes it before it hashes. The builder itself compares
it with a new id, to refuse a repeat. The rule for all writers of HEAD is in ADR-4747's
HEAD writer correction.

The crate makes no randomness, so the caller passes the source of ids. One that
comes back within a call, or that HEAD carries already, fails the pass
(`an_id_handed_out_twice_is_refused`). A repeat across two calls is not detected.

**A request acknowledged after the listing.** An attempt reads HEAD and then
lists the erasure requests. A request that lands after that listing is not seen,
and the manifest can name a day that holds its value. `.done` still waits, with
the one exception below: the
request's rewrite supersedes an object, HEAD names that object until a fold
takes the rewrite up, and the completion check withholds `.done` while it does.
A naming write adds no entry, so it cannot end that wait. The fold that takes
the rewrite up changes the day's digests and drops the day in the same CAS, or
loses to the naming write, reads HEAD again and drops it then
(`a_request_acknowledged_after_the_last_listing_holds_its_done`).

The exception is a source bucket that retention tombstones after the pass listed
it. The completion check judges no tombstoned bucket, so `.done` can be written
while HEAD still names the bucket's entries and a day built from them. Decision
(e) rule 4 states this gap for a rollup day, and ADR-4747 accepts it for the
entries (residual 18). The day goes when a fold takes the tombstone up. The
builder's own listing refuses a bucket that is tombstoned by then
(`one_unsettled_bucket_of_several_keeps_the_day_raw`).

**How the builder reads the rules that left room.**

1. *Rule (d) 2 (i) and (f) 3, sealed.* An hour is sealed when it is at or below
   HEAD's watermark and at or below the hour the seal margin alone reaches at
   the pass's clock. An operator's seal can raise the watermark past hours a
   fold still holds open. The override of (f) 3 leaves out the wait for
   `max_ingest_lag` and keeps the rest.
2. *Rule (d) 2 (ii), compacted. This correction changes the rule.* As written,
   every bucket that holds a source needs its compaction record. The compactor
   writes none for a bucket with fewer inputs than `min_compaction_inputs` (2 by
   default), so a quiet shard would have kept its days raw for good. The clause
   is there to avoid building a day twice; exactness comes from the digests. The
   rule is now: a sealed source bucket without a tombstone is settled when its
   listing holds a compaction or rewrite record, or fewer commit records that the
   compactor would take as inputs than its minimum
   (`a_bucket_too_small_to_compact_is_settled`,
   `the_builder_and_the_compactor_agree_on_a_bucket_too_small_to_compact`). The
   count is of the LIST and not of HEAD's entries, which can lack a record that
   landed after the fold. A commit record that the late-commit fence keeps out
   of every plan (ADR-4561 R2) is not counted, so a bucket of late records alone
   is settled. The caller passes the minimum. A value other than the compactor's,
   or a compactor that runs with its late-commit fence off and so compacts late
   records too, costs a rebuild and changes no answer. Two kinds of bucket stay unsettled
   although no compaction record comes: one the compactor refuses for a reason
   its listing does not show, such as inputs it cannot write, and one whose
   listing holds no record at all
   (`a_bucket_that_lists_no_record_is_not_settled`).
3. *Rule (e) 2, the overlap.* A request overlaps a day when its own window can
   hold a sample of the left-open day. `bucket_may_overlap`, which the rule
   names, answers for an ingest bucket and would block days the request cannot
   reach. A request is pending while its record is listed, also beside its
   `.done` (`a_listed_request_with_a_done_still_blocks_its_day`).
4. *Rule (f) 1, a day at the end of its retention.* "Not rebuilt" cannot be
   read off HEAD alone. A metrics fold without key-index leaves removes the
   entries of a tombstoned bucket and records no retired hour, so HEAD shows the
   day with fewer sources and nothing else. The builder also leaves out a day
   once its first instant plus the tenant's retention is past
   (`a_retired_source_bucket_drops_the_day_and_never_rebuilds`). That leaves out
   days whose samples were older than the retention when they arrived. The end
   of the day's first ingest hour would be too late a bound: retention retires a
   bucket once its newest event is past, and an ingest hour before the day can
   hold a source whose newest event is minutes into it
   (`a_day_past_the_retention_of_its_first_instant_is_not_named_again`). A
   bucket retired for another reason than the current retention, such as a
   retention raised after the tombstone, is not seen.
5. *Rule (d) 3, the key is taken by other bytes.* The day is skipped and the key
   reported. The object is not overwritten, so the day stays raw until the sweep
   deletes it.

**A day that fails must not stop the others.** Rule (d) 1 bounds the days of a
pass. Taken oldest first, the same days would use up that bound in every pass
when their builds always fail, as over a corrupt source, and no newer day would
be built. The request therefore names the day to begin at, the pass goes on from
the oldest day after the newest, and the report names the first day a limit cut
off (`a_day_that_always_fails_does_not_keep_the_others_from_being_named`). The
caller keeps that day in memory. A second limit bounds the LISTs of source
buckets; the first day a pass judges may exceed it, so a day with more buckets
than the limit can still be built
(`the_list_limit_cuts_a_day_off_and_the_next_pass_starts_there`).

**A part that is gone.** Each naming attempt lists the stored parts, whether HEAD
names a manifest or not, and leaves out a built day whose part is not there
(`a_first_manifest_does_not_name_a_part_the_sweep_deleted`). The sweep can still
delete a part between that listing and the CAS; the absent-object amendment
covers a named object that is gone.

Refs: #5790, #5723

## Correction (2026-12-31, #5877): the model derives HEAD's version from its content

<!-- amendment-applies: sections="Amendment (2026-12-30, #5723): the tier is built now, with the rules the read path needs and a verification plan|Correction (2026-12-30, #5779): what the model of the absent-object amendment found|Correction (2026-12-31, #5790): the builder names a day with a HEAD write of its own" pointer="HEAD version correction" -->

This is the HEAD version correction. It changes the model in
`formal/tla/rollup/` and three statements about it. No decision and no code
changes.

1. **HEAD's version.** The model gave each HEAD write a new version from a
   counter, so no version could come back and the case of the builder
   correction was outside it. The version is now the content of HEAD, which
   includes a writer id, as an S3 ETag is a hash of the bytes. The model has the
   first-sight rule of ADR-4747, a sweep step that deletes the input a rewrite
   superseded, and a fold that can be held across two naming writes.
2. **The builder's order.** The build-now amendment lists the build as "PUT the
   parts and the manifest, then the HEAD CAS". The shipped attempt reads HEAD,
   its manifest and the stored parts, then lists the erasure requests, then PUTs
   the manifest, then CASes on the version of that HEAD, and judges built and
   listed days alike. The builder correction says that the model checked this
   form. It had checked the separate HEAD write, but not the second listing of
   the requests, the drop of a listed day, or an attempt that repeats without a
   new build. It has them now.
3. **The count of properties.** "All ten safety properties hold" in the model
   correction leaves one out. That model checked eleven: ten that each have a
   guard and a negative configuration, and `NoErasedValueServedAfterDone`. With
   the invariant of the next point it is twelve.

**One invariant is added.** `DoneImpliesNoSupersededEntryNamed`: once `.done`
exists, HEAD names no object the request's rewrite superseded. It is about the
current HEAD, and `DoneImpliesNoStaleDayNamed` is about the HEAD the completion
check read.

**Two negative configurations are added.** `naming-write-keeps-writer-id`
violates the new invariant. `completion-returns-early-without-chain` violates
`DoneImpliesNoStaleDayNamed`; as with `completion-skips-manifest`, the fold's
drop is switched off beside it, because a correct fold names no stale day. So the
area has twelve negative configurations, where the absent-object amendment gives
task V2 ten mutants. Whether each of the two gets a mutant is for that task.

**The figures** of point 5 of the model correction are those of the model before
this change. `exhaustive.cfg` now ends with no violation at 34,591,901 distinct
states under a budget of 7,200 s (`formal/tla/rollup/bands.tsv`, measured
2026-12-31 in one run with 2 workers).

**The new invariant rests on an assumption.** The first sight protects a chain
only while the object it superseded is stored. Once that object is deleted,
nothing but the age gate of the superseded-input sweep keeps an older fold from
naming it. The model states this as a constant: no HEAD write that lists the
object is in flight when the sweep deletes it. Without it
(`unenrolled/fold-outlives-horizon.cfg`) `.done` is written while HEAD names a
deleted object. This is residual 17 of ADR-4747. Nothing in the code enforces
the bound.

Refs: #5877, #5735, #5723
