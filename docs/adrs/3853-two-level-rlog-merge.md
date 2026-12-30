# ADR-3853: Two-level RLOG merge for many-input buckets

- Status: Accepted
- Date: 2026-11-05
- Refs: #3853, #3819, #3854, #3855, #3856, #3492, ADR-0018, ADR-0032, ADR-0046, ADR-0065, ADR-0699, ADR-0979, ADR-1029, ADR-1702, ADR-2135, ADR-3492, ADR-3819

Amends: ADR-0032 (the input read concurrency default), ADR-0060 (decision 1, `ravel-server`'s log writer), ADR-0065, ADR-0109, ADR-0979, ADR-1702 (compaction encodes on idle cores leave the read gate), ADR-3819
Amended-by: ADR-5213

## Context

ADR-3819 made the RLOG L0 to L1 merge read each input once by holding the
inputs' row groups resident and emitting the streams in ranges, each range a
pass that decodes every block once. On the bucket that motivated it, the
merge never takes that path. Code lines below are on `origin/main`
9b61011bf.

### Stage 0 numbers

Measured 2026-11-05 on GKE n2d-standard-32 against the logs-benchmark bucket
`nofire-production-logsbench-ravel-buffered-r2`, image `manual-ad0ab23` (main
at the #3836 head). Full write-ups: #3819 comments 6660371946 and
6660709107; the epic body of #3853 repeats them.

| unit | inputs | raw | mode | result | source |
|---|---|---|---|---|---|
| hour 498271, shard 0 | 17,066 | 3.9 GB | cursor (`largest_stream_pass_bytes=171164619526`, `hot_streams=2477`) | not finished | comment 6660371946 |
| hour 498273, shard 0 | 19,177 | 16.7 GiB | cursor | stopped after 64 min at 8 reads in flight and after 34 min at 64, both unfinished | comment 6660371946 |
| hour 498274, both shards | about 230 per shard | 0.39 GiB per shard | resident | 520 s, CPU-bound on one core, about 23k records/s (derived) | comment 6660709107 |

Other facts from the same runs:

- Catalog load costs about 6.6 GETs per input: 17 min at 8 in flight, 4.5
  min at 64 in flight, pinned at one core (comment 6660371946). #3855 serves
  the sections from the suffix probe, and #3856 raises the default read
  concurrency from 8 to 32; #3854 gives ravel-cli a tracing subscriber so
  the merge's mode line is visible from `compact-bucket`.
- GCS from the node is latency-bound: 16, 72 and 108 MB/s at 8, 32 and 64
  reads in flight (comment 6660371946).
- Each L0 object holds about 0.7 s of data, about 10.9k records in 1 to 4
  blocks, and about 2,440 of the 2,477 streams. A block spans about 1,800
  streams (comment 6660709107).
- The process working set sits at 5.9 to 6.6 GiB throughout hour 498274
  (about 230 inputs per shard) as well as on the 17k and 19k-input hours
  (measured 2026-11-05). That term is unexplained. Nothing in this ADR is
  sized on an explanation of it; it is an open item for the profile.

### Why the plan is cursor

`plan_merge` (`crates/ravel-maintain/src/rlog.rs:1440`) prices a stream as
the sum, over every input carrying it, of `pass_block_cost` of each
candidate block (`rlog.rs:1491-1537`). Candidate blocks come from SKIP_IDX's
per-block `min_stream_ref` and `max_stream_ref`
(`crates/ravel-logseg/src/ranged.rs:334-345`). On an L0 whose blocks are cut
every 8,192 records of `(stream_ref, ts)`-sorted rows, every block carries
about 1,800 streams, so every stream's candidate set is one block per input
and its estimate is `N x ceiling(one block)`: 171 GB against 3.9 GB raw on
hour 498271, 10 MB per input. No budget holds one stream, `hot_split`
(`rlog.rs:1635-1645`) marks all 2,477 hot, the hot cursor charge leaves no
pass budget, and the plan is cursor (`rlog.rs:1587-1605`).

The charge is not a planning artefact. A pass holds, per input, the whole
decoded block its streams fall in: `block_rows_for_refs`
(`ranged.rs:556-600`) decodes the entire block and the view owns it
(`StreamBlockRows.block`, `ranged.rs:683-700`), and `run_stream_pass`
pushes an unexhausted view into `held` with its heap charge
(`rlog.rs:1989-1996`) and keeps it until the pass pops its last wanted row
(the drained assertion at `rlog.rs:2058-2065`). So the memory floor of a
stream-major pass on this geometry is `N x h`, `h` the decoded heap of one
block. `h` is not measured on a real block. The ADR-3819 fixture figure of
108 bytes per record gives 0.9 MB. The ceiling `block_decode_ceiling_bytes`
(`rlog.rs:820-845`) prices a block by its two per-row terms, `16 B x rows x
total_cols` (`DECODED_CELL_BYTES`, `rlog.rs:704`, `831-833`) and `40 B x rows
x string_cols` (`DECODED_STRING_SLOT_BYTES`, `rlog.rs:711`, `834-836`), plus
the string pages' `uncomp_len` and a slot-spine term that does not scale with
rows (`48 B x total_cols x 5 x 2`, `rlog.rs:838-842`, 32.6 KB at 68 column
ids). On this schema (8,192 rows, 68 column ids, 35 string columns, about
2 MB of strings) the ceiling is `8.9 MB + 11.5 MB + 2 MB`, about 22 MB, and
`h` lies between the two figures. At N = 19,177 the floor is between 17 GB
and 422 GB. No ceiling admits it, no admission rule lowers
it, and a per-stream row count in the format (which the format does not
carry: STREAM_DIR has `first_blk` and `last_blk`,
`docs/log-segment-format.md:264-265`) would not lower it either.

Cursor mode on this geometry costs `N x S` block GETs and `N x S` whole-block
decodes: 47.5 million on hour 498273, each decoding 8,192 rows to emit about
4, a decode overhead of about 1,600x over the records (derived). Holding the
raw bytes resident removes the GETs and keeps the decodes.

### The objective

Compaction throughput at or above ingest throughput: about 134k records/s
per tenant on the benchmark (two shards of about 242M records per hour,
derived at 74 stored bytes per record). Plus a per-unit band for a
240M-record shard-hour. Five minutes per unit on 32 cores is out of reach:
`5 min x 32 cores` is 9,600 core-seconds, or 40 us per record for the whole
merge, and the single-level resident merge already costs 43.5 us per record
on hour 498274 (1 / 23k). A two-level merge costs more than one level.
Reaching five minutes per unit needs either about 50 cores or a decode and
merge cost well under 10 us per record, which only the profile can show.

## Decision

The merge of a many-input bucket runs in two levels. Level 1 merges
contiguous groups of a few hundred inputs into sorted runs on local scratch,
each group through the unchanged `merge_catalogs`, several groups in
parallel. Level 2 merges the runs into the final L1 parts in today's exact
record order, with part encodes pipelined behind the merge. Range workers at
level 2 are a second phase, gated on the first phase's measurement.

### D0. Refuse or route

Before this ADR's merge ships, a bucket whose plan is cursor and whose
predicted decoded rows exceed 16 times its record count is refused with a
typed error, `MergeGeometryUnsupported`, naming the inputs, streams, blocks,
records and predicted decoded rows. The prediction is the sum over every
stream and every input of the candidate blocks' `record_count`, which
`plan_merge` already walks. The refusal happens after the catalog phase and
before the first block GET; the claim is released; the server's maintain
memo records the outcome as terminal for the bucket under the running
binary version so the tick does not rebuild it, and a counter
`ravel_maintain_compaction_refused_total{reason="geometry"}` moves. A
bucket whose cursor plan is under that ratio (few streams per block, a hot
stream) keeps running cursor mode as today. Today's behaviour on the
refused buckets is a merge that holds a claim for days and issues tens of
millions of GETs; a loud refusal is better than that until the fix lands.

After this ADR's merge ships, the same plan routes instead: a plan that is
resident over all inputs runs the single-level merge as today; any other
plan (fetch-per-pass or cursor over all inputs) runs the two-level merge
(an eligible unkeyed bucket may take a one-pass scatter route instead; see
the scatter route amendment below). (With a second knob set, a resident or
fetch-per-pass unit may try that route before the single-level merge; see
the widened route measurement amendment below.) The refusal remains for a two-level
plan that cannot run: a group size under 2, a level-2 plan that is
neither resident nor fetch-per-pass at one level-1 worker (D4's
constraint (b) fails at `W1 = 1`), or scratch headroom below the unit's
need (D2). The error names which of the three.

A cursor plan predicting at most 10 million decoded rows is neither refused
nor routed, whatever its ratio (see the D0 floor amendment below).

### D1. Group merges

Inputs in canonical order are cut into contiguous groups of `G`. `G` is the
largest value for which the shipped planner takes the resident path with one
pass for the group, constraint (a):

```
G x (raw per input + price(the input's blocks)) + run target <= C
```

where `C = U / W1` is the per-worker ceiling, `U` the unit's
`merge_resident_ceiling_bytes` (the 20 GiB `merge_cursor_budget_bytes`
default, `crates/ravel-maintain/src/config.rs:1573`, divided by
`--maintain-unit-concurrency` in ravel-server,
`services/ravel-server/src/config.rs:8715-8716`: 5 GiB at the default
concurrency 4, 20 GiB at 1 and for `compact-bucket`), `W1` the number of
level-1 workers (D4), the run target the fixed 256 MiB of D4, and `price` the
sum of `pass_block_cost` over the input's blocks, since one pass over the
whole group holds every block of every input. Each group is merged by
`merge_catalogs` exactly as a bucket is merged today, into a run (D2), with
`input_set_hash` of the whole bucket and the group index in the run's name.
The group's record sequence is today's sequence restricted to the group,
since the planner and the passes are the same code.

`price` is the ADR-0979 ceiling today: about 29 MB per hour-498273 input
(22 MB for its 8,192-row block and 7 MB for its 2,696-row block, Context).
When the profile reports `decoded_heap_bytes` of a real block, the plan
gains a measured-ratio term and prices a block at that figure, `h`, instead.
The sizing table is in D4, because `G`, the run count `R = N / G` and `W1`
constrain each other through level 2 (D3) (the #3873 amendment counted `R` in
run parts; the #3943 correction counts runs, one per group, at two blocks
each).

### D2. Scratch runs

A run is an RLOG object written by the frozen writer with transient
settings: `zstd_level 1`, `PageChoice::Estimated`, `group_target_blocks 1`,
all existing `RlogConfig` fields (`crates/ravel-logseg/src/writer.rs:92-109`).
One block per row group matters: a loc names a whole row group (ADR-0699)
and a fetch-per-pass pass at level 2 refetches the group per pass, 32x the
bytes it uses at the default. A group's run is one or more run parts, cut by
the run memory target the same way L1 parts are cut. A run may be written
without token blooms (see the run token bloom amendment below).

Runs are also written at a 1,024-record block target (#4107), the existing
`block_target_records` field, transient like the settings above and set by
`rlog_run_block_target_records` on the compactor config (zero is refused
before the run's first store request). Level 2's read side is `R x 2 x
price(run block)` (D3), and a pass holds at least one block per run, so the
run block is the unit level 2 pays for. At the writer default of 8,192
records the measured run block was 29,668,214 bytes (#3853 comment
6710864023, run 2); at 1,024 records it is predicted to be about 3.7 MB.
Published parts keep the writer default. An unkeyed bucket, and a keyed
stream that does not batch at either target, publishes byte-identical parts
either way. The exception is ADR-2135 batch-major emission (D3): in a keyed
bucket (`width_ns > 1`) both level-2 paths cut each stream's run-part
carriers into batches by reservation, and a carrier's reservation
(`reservation_of_locs`: twice its largest stored row group, plus its largest
block decode ceiling, plus its locs' metadata) changes with the run block
target: the first two terms shrink with it and the metadata term grows with
the block count. So a keyed stream that batches may batch, order and cut its
parts differently at another target. Either way the output is exact and conserves every record.

Runs live in a per-process scratch directory behind a scratch
`ObjectStoreBackend` over that directory, so `load_catalog_from_object` and
`merge_catalogs` run over runs unmodified. The directory is a cache and
nothing else:

- it is wiped when the process starts and when the unit ends, whatever the
  outcome;
- no run is published, listed by the catalog, or read by another process;
- a crash loses the runs and the unit restarts from the L0 objects, which
  remain the only source of truth. No durability and no recovery path
  depends on the directory, which is the posture of the query-node disk
  cache (`docs/consistency-model.md`, "Physical bytes gone from query-node
  disk caches", ADR-0046);
- before the first block GET the merge computes the unit's scratch need as
  1.3 times the inputs' object sizes, which the catalog probes return, and
  refuses with a typed error naming the need and the free space when the
  directory cannot hold it. It never falls back to cursor mode. (Which of
  these refusals the scan retries, and the error for a free figure that
  cannot be read, are in the #3873 amendment.) The 1.3 was set for
  8,192-record runs; 1,024-record runs (above) can cost more scratch per
  record, since each block gives zstd level 1 8x fewer records to compress
  and pays its own page directory and stats. Measured in the
  unit fixture, 2026-11-11
  (`run_block_target_scratch_writes_stay_within_the_need` in
  `crates/ravel-maintain/src/rlog.rs`): 60 log-line inputs of 3,227,563
  stored bytes wrote 3,269,638 bytes of runs at 1,024 records (1.013 times
  the inputs, 0.78 of the need) and 3,092,325 at 8,192 (0.958 times), a
  1,024 to 8,192 ratio of 1.057. The test asserts both targets stay within
  the admitted need and the ratio stays at or under 1.15. So 1.3 still
  covers 1,024-record runs on the fixture, with about 28% of the inputs'
  size to spare. The fixture's synthetic lines likely compress better than
  a production tenant's, so it does not settle production's ratio, which
  M1 (#3961) measures.

The scratch directory is a new config input: `--scratch-dir` on
`ravel-cli maintain compact-bucket` and `compact-tenant`, and a field on
the operator's maintain Deployment that mounts an ephemeral volume
(Consequences). With no directory configured, the two-level route refuses
(D0); the single-level merge is unaffected. The scatter route keeps a
second kind of scratch in the same directory, private columnar extents
rather than RLOG runs, under the same lock and wipe rules (see the scatter
route amendment below).

Why local scratch rather than transient objects or memory is in Rejected
alternatives.

### D3. Level 2 over runs

Level 2 loads the run parts' catalogs from the scratch store and merges them
with the same planner and passes under the unit ceiling `U`. Every run
carries every stream, so a stream's level-2 estimate is `R x price(one run
block)`, and level 2 plans fetch-per-pass only under constraint (b):

```
R x price(one run block) + reads in flight + final part target <= U
```

Solved for the run count, (b) is `R <= (U - reads in flight - final part
target) / price(one run block)`. What `R` counts and how many blocks each
run is priced at are in the #3943 correction. Reads in flight at level 2 is
`input_read_concurrency` run row groups, and a run row group is one block
of at most 1 MB stored at zstd 1, so 32 MB at the #3856 default of 32. A
run block of 8,192 rows costs the same 22 MB as an L0 block at ceiling
pricing and `h` at measured-ratio pricing. D4's table evaluates the bound
beside each row's `R`. A run of 1.2M records has about 148 blocks and about
17 streams per block, so a pass
covers about 17 streams, decodes each run block once, and reads about 1.6
times the run bytes from local disk across the unit (block-aligned groups,
boundary blocks twice). The run block cost and the per-block figures here
describe phase A's 8,192-record runs; D2 now writes runs at 1,024 records,
so a run block is predicted to be about 8x smaller, and a run to hold about
8x as many blocks with about 8x fewer streams each. A level-2 plan that
fails (b) is refused (D0), never run as a cursor merge over the runs. All
predicted.

The emitted sequence is today's. Groups are contiguous in canonical input
order, a run stores equal-key ties in push order, and the level-2 tie-break
`(ts bucket, run index)` therefore orders two records the way
`(ts bucket, input index)` orders them today. Part cuts run on that sequence
unchanged, so every L1 part keeps its bytes and its content-addressed key.
The cut at each record range start is one of those part cuts, and both
routes split the sequence at it identically (the range workers amendment).
One exception is stated rather than hidden: a keyed bucket whose per-bucket
reservation sum exceeds `merge_cursor_budget_bytes` is emitted batch-major
today (ADR-2135 decision 2, `reservation_batches`,
`rlog.rs:3561-3611`), and the batches over runs differ from the batches over
inputs. An unkeyed bucket never batches (`rlog.rs:3566-3568`, one batch at
`width_ns <= 1`), and the logs benchmark is unkeyed. A keyed bucket with
`R` near 870 runs (D4's 20 GiB ceiling row) at 37 MB per cursor reaches 32
GB per stream, above the 20 GiB budget, so the exception is live for a keyed many-input bucket at
ceiling pricing; the phase A fixture includes one such bucket and pins its
output as the two-level sequence, not today's.

Part encodes stop blocking the merge. Today a closed part's encode runs on
the read gate (`MaintainReadGate::run`,
`crates/ravel-maintain/src/read_gate.rs:31-45`, a capped `spawn_blocking` in
ravel-server and inline in ravel-cli) and the merge awaits it
(`rlog.rs:2289-2296`), so decode and encode never overlap. Level 2 hands a
closed builder to the gate and continues merging into the next builder,
with at most `E` builders in flight (`E` is 2 by default; derived per unit
instead, see the #3873 amendment), each charged to the tracker's writer term, and awaits the oldest only when the next close
would exceed `E`. Parts are still PUT in `part_index` order. The sequence,
the cuts and the bytes do not change. This pipeline runs at one level-2
worker; several range workers each encode inline (see the range workers
amendment).

### D4. Parallel groups

Level-1 groups run `W1` at a time as tokio tasks (their store and scratch
calls served on the unit's own task, see the #3873 amendment). `W1` is at most the
unit's core share (the usable cores divided by `--maintain-unit-concurrency`
in ravel-server, all usable cores for `compact-bucket`: 8 at the server
defaults on the 32-core reference box, 32 at concurrency 1; how
`compact-tenant` states it is in the core share amendment), and the plan
takes the largest `W1` at or under that share (now derived jointly with `W2`, see the range workers amendment) for which D1's constraint (a)
and D3's constraint (b) both hold, since a larger `W1` lowers `C`, which
lowers `G`, which raises `R` until level 2 no longer fits. The per-merge
budgets are divided per worker: `merge_cursor_budget_bytes` and
`merge_resident_ceiling_bytes` over `W1`, and the run memory target is a
fixed 256 MiB per builder, not derived from host memory, so the number of
level-1 builders does not move the final parts. The final part memory target
is unchanged and still derived as ADR-2135's 2026-10-02 amendment states.
`MergeCursorBudgetExceeded` stays fail-closed per worker. The
`MergeMemoryTracker` becomes one instance per worker, and the unit's report
sums their high-water marks. In a `--mode all` process that is ingesting,
the cores divided are the maintenance CPU share's, not all usable cores
(see the CPU share amendment).

Predicted sizing on hour 498273. Every cell follows from these inputs and
rounding rules, all in MB (10^6 bytes): N = 19,177; raw 0.9 MB per input;
an input's blocks priced at 29 MB (22 + 7, Context) at ceiling pricing or
`2h` at measured-ratio pricing, so the per-input term of (a) is 29.9 MB or
`0.9 + 2h`; a run block priced at 22 MB or `h`; run target 268 MB (256
MiB); final part target 268 MB at concurrency 4 and 1,074 MB (1 GiB) at
concurrency 1; reads in flight 32 MB; `U` 5,369 MB (5 GiB) or 21,475 MB
(20 GiB). `C = U / W1` and `G` round down, `R = N / G` rounds up (the #3873
amendment recomputes `R` and `W1`, and the #3943 correction prices each run at
two blocks and recomputes the bound and `W1`), the bound
is (b) solved for `R` and rounded down, and `W1` is the largest value at or
under the core share whose `R` is at or under the bound.

| U, cores per unit | pricing | W1 | C | G | R | (b) bound on R | source |
|---|---|---|---|---|---|---|---|
| 5,369 MB, 8 (server defaults) | ceiling | 1 | 5,369 | 170 | 113 | 230 | predicted |
| 5,369 MB, 8 | h = 3 MB | 8 | 671 | 58 | 331 | 1,689 | predicted |
| 21,475 MB, 32 (concurrency 1, compact-bucket) | ceiling | 23 | 933 | 22 | 872 | 925 | predicted |
| 21,475 MB, 32 | h = 3 MB | 32 | 671 | 58 | 331 | 6,789 | predicted |

The server-defaults ceiling row admits no second worker: at `W1 = 2`, `C` is
2,684, `G` 80 and `R` 240, above the bound. So at ceiling pricing and the
server defaults, level 1 runs on one core per unit, and parallelism comes
from the four units the server merges at once. The measured-ratio term is
what buys level-1 parallelism inside a unit; any other `h` follows from the
same formulas, and the profile's `h` decides. Every row keeps the actual
pass memory per worker under `C` by construction; the actual figure is
`G x (raw per input + 2h)` and is reported, not planned.

Every worker ticks the claim checkpoints at the merge loop head and at each
part boundary (`rlog.rs:1752-1760`, `2312-2320`). The `ClaimGuard` is
shared and serializes renewals behind its own lock
(`crates/ravel-maintain/src/claim_guard.rs:294-309`). A checkpoint that
cancels sets a token every worker polls at its next checkpoint, so one
stolen claim stops the unit; the lease still only has to exceed one part
encode plus PUT, as ADR-1029 decision 3 states.

### D5. Range workers (gated)

Phase B splits level 2 into stream ranges, each merged by its own worker
with its own passes and its own builder. It ships only when phase A's
measurement shows the serial level-2 merge below the objective:

| figure | phase B ships if | source |
|---|---|---|
| level-2 records/s with pipelined encode, one unit, hour 498273 | below 134k | predicted; measured after phase A |

Ranges are cut by a data-derived quantum from the run catalogs (the sum of
the candidate blocks' `record_count` over the range; each stream's exact
record count instead, see the range workers amendment), never by the worker
count, and consumed from a queue by `W2` workers (assigned in contiguous
blocks instead, see the range workers amendment), so two nodes with
different core counts produce the same parts (the same cuts and windows,
and the same bytes outside the keyed batch-major exception, see the range
workers amendment). Each range starts a fresh
part and owns `K` part-index slots (a window proportional to its records
instead, see the range workers amendment): range `r` writes parts
`r x K .. r x K + K - 1`, `K` 16 by default, and a range that would need a
seventeenth part fails with a typed error before encoding it. The key
format caps `part_index` at 9,999 (`crates/ravel-commit/src/keys.rs:108-112`),
so a unit of more than 625 ranges fails the same way (a unit of more than
10,000 x the quantum records instead, see the range workers amendment); hour
498273 at today's part size needs about 100 ranges. Whether anything reads part indexes as
contiguous (the record, the fold, the sweep) is checked in the phase B
ticket before the rule is fixed; the range workers amendment records the
readers it checked.

The final part memory target does not depend on `W2`: it is a part-close
trigger (`rlog_memory_target_bytes`, `rlog.rs:2201`), so dividing it by a
worker count would cut parts at different records on nodes with different
core counts. A range worker encodes its closed parts inline, not through
D3's pipelining (when there are several, see the range workers amendment):
the parallelism across ranges replaces it, and it keeps the builder count
at `W2`. `W2` is bounded by memory (replaced by each worker's read side in
the range workers amendment): the largest value
such that `W2 x final part target` is at most half of
`merge_memory_budget_bytes` (`crates/ravel-maintain/src/config.rs:1115`),
and at most the unit's cores. On the 30 GB reference box at concurrency 1
the derived target is 1 GiB and the budget 8 GiB, so `W2 = 4`; at a 256 MiB
target set by the operator, `W2 = 16` with parts four times smaller. These
two figures follow from the replaced bound.
Whether phase B at either `W2` beats phase A's pipelined level 2 is what
phase A's measurement answers; it is not derived here. Both the target and
`W2`'s bound are part-split settings in the sense of ADR-0979's 2026-10-02
amendment, and the phase B amendment records the bound; the target's
derivation is untouched.

Range-aligned cuts change part boundaries, so phase B re-pins the golden
content-hash vectors. Convergence does not depend on them: a racing
compactor on another version publishes under `CreateIfAbsent`,
`resolve_already_exists` compares only `input_set_hash`
(`crates/ravel-maintain/src/publish.rs:393-420`), and the loser's parts age
out under the unreferenced-part sweep.

### D6. Counters and bands

The merge's per-unit report gains counters, each named by what it counts:
`level1_block_decodes` and `level2_block_decodes` (whole blocks decoded),
`scratch_write_bytes` and `scratch_read_bytes` (bytes the scratch backend
wrote and read, uncompressed on neither side, as stored), `level1_passes`
and `level2_passes`, `level1_groups`, and GETs per input in the catalog and
block phases from the request ledger (`RequestPhase`,
`crates/ravel-maintain/src/request_ledger.rs:81-121`). Scratch traffic is
not a store request and is never pooled into the ledger's phases. The
#4140 amendment adds `level2_workers_predicted`. The unit cost report
amendment at the end of this ADR adds request latency by phase and has
`ravel-server` log the report for each unit.

Bands for hour 498273, shard 0 (N = 19,177, about 242M records, 16.7 GiB).
Every figure is predicted; the profile task 108ffe3b (bin
`rlog_compaction_profile` in ravel-bench) and the first phase A run on this
bucket replace the predictions. The per-unit wall band and the phase B gate
are not derived here: they depend on the profile's split and on `W1` and
`W2`, and phase A's first run on this bucket measures them, with the band
pre-registered on #3853 before that run.

| figure | band | miss if | source |
|---|---|---|---|
| GETs, catalog plus block, per input | 1 with #3855 landed, at most 2 | above 2 | predicted |
| bytes read from GCS | 16.7 GiB, within 2% | outside | predicted |
| `level1_block_decodes` | the inputs' block count, within 5% | outside | predicted |
| `level2_block_decodes` | the run parts' block count, within 10% (boundary blocks twice) | above 1.3x | predicted |
| `scratch_write_bytes` | 1.0 to 1.3 x raw | outside | predicted for this bucket; the unit fixture at 1,024-record runs wrote 1.013 x its inputs' object sizes, measured 2026-11-11 (D2) |
| `scratch_read_bytes` | 1.2 to 2.0 x `scratch_write_bytes` | outside | predicted |
| peak working set, one unit, W1 level-1 workers | W1 x (G x (raw per input + 2h) + 256 MiB) plus the unexplained 6 GiB | above U plus 8 GiB | predicted |
| per-unit wall, one unit on 32 cores | set from phase A's first run; pre-registered on #3853 before it | above the pre-registered band | predicted |
| throughput, server defaults (4 units in flight on 32 cores) | at or above 134k records/s | below 134k | predicted |

The CPU cost per record follows from two inputs. Today's single-level cost
is 43.5 us per record (measured 2026-11-05, hour 498274). `f` is the share
of that in page trials and zstd, which the profile measures. Level 1 encodes
runs at zstd 1 and `Estimated`, taken as a quarter of today's encode
(predicted), so it costs `(1 - f) x 43.5 + f x 43.5 / 4` us per record;
level 2 encodes final parts at today's settings and costs 43.5 us. (Today's
settings here mean zstd 9 and `Exhaustive`, which the rows below assume;
final parts now use zstd 3 and `Estimated`, see the final-part settings
amendment at the end of this ADR.)

| | f = 0.75 | f = 0.5 | source |
|---|---|---|---|
| level 1 per record | 19.0 us | 27.2 us | predicted |
| both levels per record | 62.5 us | 70.7 us | predicted |
| core-seconds per 242M-record unit | 15,100 | 17,100 | predicted |
| cores to sustain 134k records/s | 8.4 | 9.5 | predicted |
| cores for five minutes per unit | 50 | 57 | predicted |

That last row is why five minutes per unit is out of reach on 32 cores:
the two-level merge needs 15,100 to 17,100 core-seconds per unit, and 32
cores deliver 9,600 in five minutes, 40 us per record, under the 43.5 us of
one level alone. The cores-to-sustain row is why the throughput objective
is within reach: about nine of the node's 32 cores, before any I/O wait or
imperfect scaling, which phase A's run measures.

What the profile must show for each part of the decision to stand:

| profile figure | decides | source |
|---|---|---|
| `decoded_heap_bytes` of a real 8,192-row block | which D4 row applies: G, R and W1, and whether the plan gains a measured-ratio term | predicted 0.9 to 22 MB |
| decode, merge, page-trial and zstd shares of 43.5 us | whether phase A alone meets the objective (it delivers `1 / (decode + merge)` records/s at level 2) or D5 ships | predicted |
| zstd 9 against 3 and 1, `Exhaustive` against `Estimated`, per record | whether level-1 runs cost a quarter of today's encode, and the deferred phase C decision on final-part settings | predicted |
| catalog decode CPU per input | #3855's expected catalog phase | predicted |
| GET throughput past 64 in flight | the I/O floor | predicted |

Phase C, final-part encode settings (`Estimated`, which ADR-3492 measured
at most 10% larger at ingest, and the zstd level ADR-2135 decision 4 sets to
9), is deferred to the profile and is not decided here. (Decided since, by
issue #3878; see the final-part settings amendment at the end of this ADR.)

## Rejected alternatives

- **Adaptive admission inside the shipped modes.** The floor of a stream-major
  pass is `N x h` whatever the estimate says; a runtime measure would find
  it after allocating it. Lost on arithmetic: 17 to 422 GB at N = 19,177.
- **A tighter per-block estimate alone.** Even at the optimistic 0.9 MB per
  block the pass needs 17 GB for one unit. Lost on the same arithmetic.
- **Per-stream row counts in the format.** An ADR and a trailer version bump
  that leave the floor where it is: the pass still holds one block per
  input. Lost because it does not move the number.
- **Stream-range workers over all N inputs, no fan-in.** Every worker
  decodes every input's block for its range, so decode work is `W x` and
  memory is `W x N x h`: the decode of every block repeats on every worker,
  so the wall never drops below one worker's full decode whatever `W` is,
  while two levels decode each block once per level. Lost on decode
  multiplicity.
- **Runs as transient objects in the bucket.** About 2,000 PUTs and GETs per
  unit, cheap, but a new object class under the frozen key layout
  (`docs/catalog-and-mvcc.md`), an orphan sweep rule and a lifecycle entry in
  the bucket contract: an ADR on the key layout for no functional gain. It
  is the fallback if a maintain pod cannot be given scratch disk.
- **Runs in memory.** 17 to 20 GiB of runs per unit does not fit beside the
  20 GiB cursor budget on the 30 GB reference box, and grows with the hour.
- **Time-sliced final parts, one level.** Publishing each group's output as
  final parts halves the CPU and needs no scratch, but every part then spans
  all 2,477 streams: a stream-filtered query opens every part of the hour,
  about 800 at today's 17 to 25 MB parts, and each part's STREAM_DIR is 180
  KB instead of a few entries. The query path owns that decision and it
  waits for larger parts, which the row-form part builder caps at roughly 17
  MB stored per GiB of memory target on this schema (ADR-3819, decoded over
  stored 55 to 67).
- **Partial compaction records, multi-level records.** The resolver already
  serves two records with disjoint input sets, with an alarm
  (`docs/catalog-and-mvcc.md`, "Racing compactors"), but the driver refuses a
  bucket with any record (`crates/ravel-maintain/src/compact.rs:681-682`),
  the record has no level above 1, and the rewrite fence and the
  superseded-input sweep rest on one record set per bucket. A catalog-model
  ADR with new convergence states, for compaction before the hour seals,
  which nothing asked for. Kept as the follow-up.
- **Bigger L0 objects at ingest, alone.** At 8 MiB objects N falls about 10x,
  and streams per block fall with it, but the planner still sees `N x one
  block` per stream (about 44 GB at 2,000 inputs) and fetch-per-pass on
  one-row-group objects refetches the whole object per pass. Worth doing
  under an ingest ADR (why the objects hold 0.7 s of data when
  `max_flush_delay` is 2 s and `target_bytes` is 8 MiB is that ADR's first
  question); not a fix for this one.
- **Phase B first.** Range workers without fan-in are the third bullet;
  range workers over runs change part boundaries, so they re-pin the golden
  vectors, and the measurement that says whether they are needed does not
  exist until phase A runs.

## Consequences

- A many-input unit reads each input once (one GET per input with #3855),
  decodes each L0 block once and each run block about once, and runs on
  `W1` cores at level 1. The merge CPU is about 1.5x the single-level cost
  (predicted) because the runs are decoded and merged a second time; the run
  encode is cheap by construction.
- Final L1 parts keep their bytes and keys in phase A. The byte-identity
  tests keep their pins: `streaming_merge_output_is_byte_identical_to_stable_sort_order`
  (`rlog.rs:8638`), `differential_part_hashes_match_the_pre_columnar_cursor`
  (`rlog.rs:8920`), `differential_check` (`rlog.rs:11554`),
  `same_inputs_same_bytes_and_keys` in `tests/rlog_determinism.rs` and
  `tests/determinism.rs`. A new fixture of many-stream inputs (N above G,
  so the two-level route runs) asserts the two-level output equals the
  single-level output under a ceiling large enough to hold it. Phase B
  re-pins the vectors and keeps the equality test only for N at or below G.
- A maintain pod needs an ephemeral volume. The operator's maintain
  Deployment (`deploy/k8s/operator/`) mounts none today; it gains a scratch
  volume field, sized at 1.3 times the largest unit's raw bytes times
  `--maintain-unit-concurrency`, about 90 GB for four units of this
  bucket's largest hour. Without it, those units are refused (D0) rather
  than run as cursor merges. The 1.3 holds for 1,024-record runs on the
  unit fixture (D2); M1 (#3961) measures it on production data.
- The merge's memory terms change: per-worker catalogs (G of them, not N),
  per-worker resident raw and pass rows under a per-worker ceiling, `E`
  encoding builders at level 2. ADR-3819's amendment, in this branch, names
  the `N x h` floor and the measured cursor plan. ADR-0065 decision 4 gains
  an amendment with phase A's tracker changes that names the floor and the
  per-worker division of the budgets; that division is documented nowhere
  until then.
- The 6 GiB working set is unexplained and stays in the report as a term of
  its own until the profile names it.
- The ADR-3819 commitments row for hours 08 and 09 is a measured miss; its
  replacement is D6's band table.
- `changelog.d/3819.fixed.md` is rewritten in this branch to claim what
  shipped: three read modes, taken when a block carries few streams, with
  the per-stream cursor merge kept otherwise. The two-level merge gets its
  own fragment when it lands.

### Not in this ADR

- Phase C, final-part encode settings, deferred to the profile (since
  moved out of phase C; see the final-part settings amendment).
- Cross-merge admission, a shared budget concurrent units wait on (#3825).
- The ingest-side L0 geometry (why 0.7 s per object), a separate ADR.
- Partial and multi-level compaction records.

```mermaid
flowchart LR
  subgraph l0[L0 inputs in canonical order]
    I1["inputs 0 to G-1"] --> W1a
    I2["inputs G to 2G-1"] --> W1b
    I3["inputs ... to N-1"] --> W1c
  end
  subgraph level1[level 1: W1 group merges in parallel]
    W1a["one GET per input, resident plan, one pass, merge_catalogs unchanged"] --> R1[("run 0 parts, scratch dir, zstd 1")]
    W1b["same"] --> R2[("run 1 parts")]
    W1c["same"] --> R3[("run R-1 parts")]
  end
  subgraph level2[level 2: merge over the runs]
    R1 --> P["fetch-per-pass planner over run parts: about 17 streams per pass, each run block decoded once"]
    R2 --> P
    R3 --> P
    P --> E["stream-major sequence, today's order and cuts"]
    E --> B1["builder"] --> X1["encode on the read gate, E in flight, PUT in part order"]
    E -. "phase B: range r, parts r*K.." .-> B2["builder per range"] --> X2["encode, PUT"]
  end
  X1 --> C["compaction record, CreateIfAbsent"]
  X2 --> C
```

## Amendment (2026-11-06): the final-part settings amendment (#3878)

<!-- amendment-applies: sections="D6. Counters and bands|Not in this ADR" pointer="final-part settings amendment" -->

Phase C's final-part encode settings are decided ahead of the two-level
merge, in issue #3878, and no longer wait on the phase C profile. Every L1
merge path (resident, fetch-per-pass and cursor) and the erasure rewrite
write their parts at zstd 3 with `Estimated`, in place of zstd 9 with
`Exhaustive`; ADR-2135 and ADR-3492 carry the matching amendments. Level-1
runs keep D2's settings.

The measurement is #3853 comment 6670968041, on a synthetic logs-benchmark
hour of 230 inputs and 2.74M records, where writing parts is about 80% of
merge CPU. zstd 3 cut merge wall time from 173 s to 131 s (-24%) for 1.8%
more L1 bytes, and `Estimated` cut encode-thread CPU from 144 s to 102 s
(-29%) for 0.6% more bytes.

D6's per-record cost rows (level 1 per record, both levels per record,
core-seconds per unit, cores to sustain 134k records/s and cores for five
minutes per unit) assumed final parts at zstd 9 and `Exhaustive`, priced
at the 43.5 us single-level figure measured under those settings. They are
not re-derived here: they stay as predicted, and they overstate the level-2
cost by the share of encode the two changes removed.

## Amendment (2026-11-06): parallel level-1 workers and a derived encode depth (#3873)

<!-- amendment-applies: sections="D1. Group merges|D2. Scratch runs|D3. Level 2 over runs|D4. Parallel groups" pointer="#3873 amendment" -->
<!-- amendment-supersedes: phrase="`R = N / G`" pointer="#3873 amendment" -->
<!-- amendment-supersedes: phrase="`E` is 2 by default" pointer="#3873 amendment" -->

This records how D3 and D4 shipped, in issue #3873, corrects how D1,
D3 and D4 count `R`, and states two cases of D2's headroom refusal.

**`R` counts run parts.** The #3943 correction supersedes this paragraph,
its table and the paragraph after it: `R` counts runs, at two blocks each.
D2 cuts each group's run into parts at the run
memory target, and every run part is a level-2 input, so constraint (b)'s
term is `R x price(one run block)` with `R` the number of run parts, not the
number of groups `N / G`. A group of `G` inputs whose decoded bytes sum to
`S` writes `ceil(S / run target)` parts, at least 1. Level 2 checks (b)
against the run parts level 1 actually wrote, and D4's derivation predicts
them from each input's decoded bytes (the sum of its blocks' prices) before
level 1 reads a block. D4's table, recomputed with `R` in run parts, an
input's decoded bytes at 29 MB at ceiling pricing or `2h` = 6 MB at
measured-ratio pricing, and every other input and rounding rule as D4 states:

| U, cores per unit | pricing | W1 | C | G | R (run parts) | (b) bound on R | source |
|---|---|---|---|---|---|---|---|
| 5,369 MB, 8 (server defaults) | ceiling | 1 | 5,369 | 170 | 2,143 | 230 | predicted |
| 5,369 MB, 8 | h = 3 MB | 8 | 671 | 58 | 661 | 1,689 | predicted |
| 21,475 MB, 32 (concurrency 1, compact-bucket) | ceiling | 1 | 21,475 | 709 | 2,083 | 925 | predicted |
| 21,475 MB, 32 | h = 3 MB | 32 | 671 | 58 | 661 | 6,789 | predicted |

At ceiling pricing no worker count at or under the share fits (b): a group
of 170 inputs decodes to about 4.9 GB, 19 run parts, and a group of 709 to
about 20.6 GB, 77 parts. The derivation finds no `W1`, and the unit is
refused by (b) before level 1 reads a block (D0), so hour 498273 does not
merge in two levels at ceiling pricing under either ceiling, and level 1 is
not paid for first. The ceiling rows of D4's
table (`W1` 1 with 113 runs, and `W1` 23 with 872) held only with `R`
counting groups. The measured-ratio rows keep their `W1`, with 661 run
parts (330 groups of 2 parts and one of 1) against bounds of 1,689 and
6,789. The core share, `G`, `R` and `W1` of every row are pinned by the unit test
`level1_workers_and_encode_builders_at_the_production_shape`.

**Level-1 workers (D4).** (The range workers amendment derives `W1` jointly with `W2` instead.) `W1` is the largest count at or under the unit's
core share for which constraint (a) at `C = U / W1` leaves a group of at
least 2 and the predicted run parts keep (b)'s part term,
`R x price(the inputs' largest block) + reads in flight + final part target`,
at or under `U` (the #3943 correction counts runs and prices two blocks
each, here and in level 2's own check below). When no count does, the unit
is refused before level 1
reads a block, with the check `PredictedLevelTwoFit` and its figures at one
worker, the count with the largest groups and so the fewest run parts.
The core share was derived as the usable cores
over `budget / U`; the core share amendment replaces that with the stated
`unit_concurrency`. `CompactorConfig::level1_workers` names `W1`
outright, wins over the derivation and skips that prediction. Either way
level 2 checks (b) again against the run parts level 1 actually wrote,
which the prediction prices from the inputs and can overstate. Each worker
is its own tokio task, so the groups' decode and merge run on as many
runtime threads as there are workers; each takes the next group index from
a shared counter, and its run-part encodes still go through the read gate.
The input store and the unit's scratch are held by reference on the unit's
own task, so a worker reaches them through a channel that task serves: every
store and scratch call still runs on the unit's task, and once the unit's
merge returns or is dropped, which aborts the workers, no worker call
reaches either. A worker's run-part writes are counted in the ledger when
the worker issues them, as `scratch_write_bytes` and `scratch_writes`.
Each worker merges under
its own copy of the config with `merge_cursor_budget_bytes / W1` and `C`,
with its own `MergeMemoryTracker`; the unit's tracker raises each of its
high-water marks to at least the sum of the workers' and keeps each
worker's peak. The run memory target
is not divided. `W1` and the group size are on the `rlog two-level merge`
log line and `level1_workers` in the request ledger.

**Headroom refusals (D2).** Each running unit reserves its need in its
scratch directory, and a unit is admitted when the free bytes less what the
process's other units hold reserved cover its need. A refusal the free
bytes alone would have admitted, `free >= need` with `free - reserved <
need`, is caused only by those reservations, which end with their units, so
the scan memo does not hold it and the next tick evaluates the bucket
again. A refusal where `free < need`, and an out-of-space scratch write the
figures do not explain, stay terminal for the process as before. A
`statvfs` of the scratch directory that fails, at admission or when an
out-of-space write is reported, is the error `ScratchFreeUnreadable` naming
the directory and the failure, never a free figure of zero.

**Claims and failures (D4).** The `ClaimGuard` is shared, and a lost claim
is sticky in it: every worker's own next checkpoint, at the merge loop head
or a part boundary, returns cancel. The workers also share a stop token.
The first error any worker returns, a lost claim among them, sets it, and
every other worker checks it when it starts a group and immediately before
each run-part PUT, so none issues another run-part PUT once it is set.
Workers run at once, so a run-part PUT another worker issued between the
failing call and the moment the failing worker sets the token still
completes. The unit returns that
first error; a lost claim ends the unit `Cancelled` with its publish
`Abandoned`, and the scratch unit is removed either way.

**`E` is derived (D3).** D3 fixed `E` at 2. Writing parts is about 80% of
merge CPU (the #3853 comment 6670968041 measurement the #3878 amendment
cites), so two builders leave level 2 encoding on about one core. `E` is
now computed once per unit, after (b) holds (the #4123 correction replaces
this formula):

```
E = max(2, min(core share, (U - resident - reads in flight) / final part target))
```

where `resident` is the larger of `R x price(one run block)` and the largest
level-2 stream estimate, the same term (b) compares (`R x 2 x price(one run
block)` with `R` in runs, the #3943 correction). `E` is on the
`rlog two-level merge` log line and is `encode_builders` in the request
ledger. Parts are still PUT in `part_index` order, and the tracker's writer
term carries every builder in flight, not only the open one. The floor of 2
can take the writer term one final part target past the single one (b)
reserves (the #4123 correction states the bound that holds), when `U`
leaves room for fewer than two parts beside the resident side; (b) itself
is unchanged.

## Correction (2026-11-07): constraint (b) counts runs at two blocks per run (#3943)

<!-- amendment-applies: sections="D1. Group merges|D3. Level 2 over runs|D4. Parallel groups|Amendment (2026-11-06): parallel level-1 workers and a derived encode depth (#3873)" pointer="#3943 correction" -->
<!-- amendment-supersedes: phrase="`R` counts run parts" pointer="#3943 correction" -->

The #3873 amendment counted `R` in run parts, pricing one block for every
part of every run. Level 1 writes a run stream by stream, and D2 cuts it
into parts at the run memory target, so a stream smaller than a part sits in
one part of a run, or in two when a cut falls inside it, and a larger stream
is priced by its level-2 stream estimate, the other side of (b)'s maximum:
level 2 never needs a block from every part of a run for one stream.
Counting parts multiplied the term
by the parts per run, and refused buckets whose level 2 fits, hour 498273
at ceiling pricing under both ceilings among them.

Constraint (b) counts runs, `R = ceil(N / G)`, one per group whatever its
part count, and prices each run at two blocks:

```
R x 2 x price(one run block) + reads in flight + final part target <= U
```

D4's derivation evaluates it before level 1 with the inputs' largest block
at ADR-0979 ceiling pricing (`pass_block_cost`), and refuses the unit with
`PredictedLevelTwoFit` when no worker count fits; the refusal names `P`,
`G`, `R` and the two blocks per run beside the price, reads in flight, the
final part target and `U`, at one worker. Level 2 checks it again after
level 1 with the largest block of the runs it wrote: `resident` is the
larger of `R x 2 x price(one run block)` and the largest level-2 stream
estimate, a cursor-mode level-2 plan is still refused, and the refusal
`LevelTwoFit` names the runs and the two blocks per run. `E`'s `resident`
is that same term. The prediction is one-sided by construction: before
level 1 no per-stream size is known (a stream's catalog entry carries its
first and last block only), so it has no stream-estimate side, and a bucket
with one stream larger than its runs' blocks can pass it, pay for level 1,
and then be refused by `LevelTwoFit`. That costs one level-1 pass of reads
and scratch writes, never an overcommitted level 2. The parts level 1 wrote stay on the
`rlog two-level merge` log line as `run_parts`, beside `runs`.

Since #4107 runs are written at 1,024 records (D2), but this prediction
still prices a run block at the inputs' largest block, which ingest writes
at the 8,192-record default (repriced since, see the range workers amendment). Its run-block term is therefore about 8x high
(predicted), on the safe side: the price it uses did not change with #4107,
so it refuses no unit and picks no different `W1` than before #4107, while
`LevelTwoFit` after level 1 checks the real run blocks. Units that would now
fit but are refused here stay refused as they were. #4108 (ADR-3853 phase
B) reprices this term at the run block target in the joint `W1`/`W2`
derivation.

D4's table, recomputed with `R` in runs and the bound as (b) solved for `R`,
`(U - reads in flight - final part target) / (2 x price(one run block))`
rounded down, every other input and rounding rule as D4 states:

| U, cores per unit | pricing | W1 | C | G | R (runs) | (b) bound on R | source |
|---|---|---|---|---|---|---|---|
| 5,369 MB, 8 (server defaults) | ceiling | 1 | 5,369 | 170 | 113 | 115 | predicted |
| 5,369 MB, 8 | h = 3 MB | 8 | 671 | 58 | 331 | 844 | predicted |
| 21,475 MB, 32 (concurrency 1, compact-bucket) | ceiling | 14 | 1,533 | 42 | 457 | 462 | predicted |
| 21,475 MB, 32 | h = 3 MB | 32 | 671 | 58 | 331 | 3,394 | predicted |

At the server defaults and ceiling pricing one worker fits: at `W1 = 2`,
`G` is 80 and `R` 240, above 115. At 20 GiB and ceiling pricing 14 workers
fit: at 15, `C` is 1,431, `G` 38 and `R` 505, above 462. The measured-ratio
rows keep their `W1`. The unit test
`level1_workers_and_encode_builders_at_the_production_shape` pins every
row's `G`, `R` and `W1`, and
`level2_fit_counts_runs_and_prices_two_blocks_per_run` pins the shape of
issue #3943 (19,177 inputs, a 29,769,629-byte block, 54,132,381 bytes in
flight, a 1,572,864,000-byte final part, `U` of 21,474,836,480 bytes, and a
per-input cost of 50,000,000 bytes the test states): `W1` 6, `G` 66, `R`
291, and a term of 18,952,920,459 bytes. That test also merges a fixture
whose runs are each cut into 20 parts in two levels, under a ceiling the
parts at one block each exceed, and refuses a ceiling that holds its runs
at one block each and not at two.

## Amendment (2026-11-07): the D0 floor amendment (#3905)

<!-- amendment-applies: sections="D0. Refuse or route" pointer="D0 floor amendment" -->

D0's ratio alone refused buckets that are cheap to merge: 2 inputs whose
one block each carries 20 streams predict 800 decoded rows for 40 records,
a ratio of 20, and were refused, and since the refusal is memoized until the
process restarts, never retried. D0 now has an absolute floor,
`MIN_GEOMETRY_PREDICTED_DECODED_ROWS`, of 10,000,000 predicted decoded rows.
A cursor plan predicting at or below the floor runs as a cursor merge: it is
neither refused nor routed to the two-level merge, whatever its ratio.
Above the floor D0 is unchanged. The refusal and the routing read one
predicate, so the floor applies to both or neither.

The floor's value is predicted, not measured: 10 million decoded rows is a
few seconds of decode at the profile's per-row cost, which a cursor merge
can afford however amplified it is. No measurement sets it.
`CompactorConfig::geometry_floor_decoded_rows` carries it, defaulting to the
constant; no flag sets it, and only tests lower it, to reach D0 with
fixtures far smaller than the floor.

The amendment also states one case of D2's headroom accounting. A unit
whose scratch subdirectory cannot be removed when it ends, its wipe having
failed, keeps a charge of the bytes it wrote (not its need, which it may
never have reached) against the scratch directory, marked as an orphan's.
The orphan's bytes are counted once. Admission leaves orphan charges out of
the reserved figure, because its free figure already sees the orphan's
bytes on disk (the bytes under the directory under a cap, `statvfs`
without one). The in-run cap check counts the orphan charge, because its
baseline is the bytes outside every unit subdirectory and so does not see
them. A process locks its scratch directory once, before its first unit,
so the charge stays until the process restarts: the next process's lock
removes the orphan from disk, and that process starts with no charges.

## Amendment (2026-11-08): the unit's core share is stated, not inferred (#3934)

<!-- amendment-applies: sections="D4. Parallel groups|Amendment (2026-11-06): parallel level-1 workers and a derived encode depth (#3873)" pointer="core share amendment" -->
<!-- amendment-supersedes: phrase="The core share is the usable cores" pointer="core share amendment" -->

The #3873 amendment derives the core share as the usable cores divided by
the units `merge_cursor_budget_bytes` runs at once, the budget over the
resident ceiling. That ratio is the unit concurrency only where ravel-server
sets it: ravel-server keeps the cursor budget and divides the ceiling by
`--maintain-unit-concurrency`, while
`ravel-cli compact-tenant --bucket-concurrency N` divides both by N, so the
ratio was 1 and every bucket took all usable cores. `CompactorConfig` now
carries the unit concurrency explicitly in `unit_concurrency`: ravel-server
sets it to `--maintain-unit-concurrency` and `compact-tenant` to
`--bucket-concurrency`, and the core share is the usable cores divided by
it, at least 1. `level1_workers` still names `W1` outright and wins over
the derivation. D4's figures, 8 workers at the server defaults on the
32-core reference box and 32 at concurrency 1, are unchanged. The CPU share
amendment bounds the cores divided in a `--mode all` process while it
ingests.

## Amendment (2026-11-11): the range workers amendment, level 2 on `W2` workers (#4108)

<!-- amendment-applies: sections="D3. Level 2 over runs|D4. Parallel groups|D5. Range workers (gated)|Amendment (2026-11-06): parallel level-1 workers and a derived encode depth (#3873)|Correction (2026-11-07): constraint (b) counts runs at two blocks per run (#3943)" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="consumed from a queue by `W2` workers" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="`W2 x final part target` is at most half of" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="A range worker encodes its closed parts inline, not through" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="takes the largest `W1` at or under that share" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="`W1` is the largest count at or under the unit's" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="Its run-block term is therefore about 8x high" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="the candidate blocks' `record_count` over the range" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="owns `K` part-index slots" pointer="range workers amendment" -->
<!-- amendment-supersedes: phrase="a unit of more than 625 ranges" pointer="range workers amendment" -->

Phase B ships in issue #4108: level 2 runs on `W2` range workers, each
merging its own contiguous share of the unit's stream ranges into its own
parts, and `W1` and `W2` are derived together. `CompactorConfig` carries
both counts; `ravel-cli maintain compact-tenant` and `compact-bucket` set
them with `--level1-workers` and `--level2-workers` (#4109), `ravel-server`
with `--maintain-level1-workers` and `--maintain-level2-workers` (#4110),
and a configured count overrides the derived one. This amendment settles the
three points D5 left open or stated wrongly, and records how the rest of D5
shipped.

**Each worker's read side bounds `W2`.** D5 bounded `W2` by its builders
alone, `W2 x final part target` at most half of
`merge_memory_budget_bytes`. A level-2 worker also holds constraint (b)'s
read side over every run, so one worker needs

```
need = R x 2 x price(one run block) + reads in flight + final part target
```

and `W2` workers fit `U` when `W2 x need <= U`. Each worker plans its
passes within `U / W2` (under it less one final part target since the
#4123 correction) with its own `MergeMemoryTracker`, and the unit's
tracker raises each of its high-water marks to at least the workers' sum,
as level 1's does, so the sum of what the workers' plans admit, each
worker's read side and its one builder, stays within `U`. That bounds the
plans, not the unit's peak: at `W2 = 1` level 2 keeps D3's pipeline, whose
`E` is sized from the room beside the resident side and reads in flight
without the pass budget, so the writer term and the pass rows share one
room (the #4123 correction plans them apart); on the padded range fixture that peaks at 2,770,910 bytes against `U`
= 2,139,680 with `E` = 16 (issue #4123, present at 059209f). At `W2 > 1`
each worker encodes inline with one builder, counted in `need`. Level-2
workers keep the full `merge_cursor_budget_bytes`, not a `W2`th of it:
`reservation_batches` cuts a keyed bucket's batch-major batches by it
(ADR-2135), so dividing it would move the emitted sequence with `W2`. Each
worker's plan is still drawn under `U / W2` (less its builder's final part
target since the #4123 correction), and level 2 runs no worker whose plan
is a cursor merge.
`each_range_worker_plans_under_its_share_of_the_ceiling` pins the share
on a unit whose last ranges hold most of the bytes, and the parts test
below pins the unit's mark at or above the workers' sum. Before
level 1 the run block is priced at the run block target, not at the inputs'
largest block: the inputs' highest price per record times the records a run
block holds (the #4140 amendment prices it at the 99th percentile instead),
`rlog_run_block_target_records` or a whole group's largest
inputs if fewer. The prediction `PredictedLevelTwoFit` uses that price.
After level 1, level 2 checks `need` again against the runs it actually
wrote, with `resident` the larger of the runs' term and the largest
level-2 stream estimate (the #3943 correction), and `LevelTwoFit` names the
ceiling one worker plans under, `U / W2`.

**`W1` and `W2` are derived jointly.** More level-1 workers cut smaller
groups, so more runs, so a larger `need` per level-2 worker. For each `W1`
from 1 to the unit's core share whose ceiling `U / W1` leaves constraint
(a) a group of at least 2,

```
W2(W1) = min(core share, floor(U / need(W1)))
```

and the pair kept is the one with the smallest `1/W1 + 1/W2`, ties to the
smaller `W1` (fewer runs, less scratch). When no `W1` admits one level-2
worker, the unit is refused with `PredictedLevelTwoFit` before level 1
reads a block, as before. `level1_workers` still names `W1` outright, wins
over the derivation and skips the prediction; level 2 then takes the core
share, capped by what the measured `need` fits. `level2_workers` names
`W2`: the derivation keeps only the `W1` at which that many workers fit
`U`, and `Some(0)` is refused, like a zero range quantum,
with `InvalidRlogLevel2Setting` before the run's first store request.
After level 1 a derived `W2` is capped at the range count and at what the
measured `need` fits (the #4140 amendment starts it from the core share, not
from the predicted `W2`), then lowered one worker at a time until every
worker's plan avoids the cursor mode; it is refused only when one worker
does not fit `U`. A configured `W2` is capped at the range count and
refused with its worker ceiling, `U / W2`, when it does not fit.

Predicted on the 19,177-input shape the #3961 plan prices (P 107.7 MB, a
run block of 3.74 MB, 18 MB in flight, final parts of 1,573 MB, run target
268 MB), every figure in MB (10^6 bytes) and rounded down; the unit test
`joint_derivation_scores_every_level1_count_by_both_levels` pins `G`, `R`,
`W2`, the score and the chosen pair:

| U, cores per unit | W1 | G | R | need | W2 | 1/W1 + 1/W2 | source |
|---|---|---|---|---|---|---|---|
| 21,474 MB, 32 | 1 | 196 | 98 | 2,324 | 9 | 1.111 | predicted |
| 21,474 MB, 32 | 2 | 97 | 198 | 3,072 | 6 | 0.666 | predicted |
| 21,474 MB, 32 | 3 | 63 | 305 | 3,872 | 5 | 0.533 | predicted |
| 21,474 MB, 32 | 4 (kept) | 47 | 409 | 4,650 | 4 | 0.500 | predicted |
| 21,474 MB, 32 | 5 | 37 | 519 | 5,473 | 3 | 0.533 | predicted |
| 21,474 MB, 32 | 6 | 30 | 640 | 6,378 | 3 | 0.500 | predicted |
| 21,474 MB, 32 | 7 | 25 | 768 | 7,335 | 2 | 0.642 | predicted |
| 5,368 MB, 8 (server defaults) | 1 (kept) | 47 | 409 | 4,650 | 1 | 2.000 | predicted |
| 5,368 MB, 8 | 2 | 22 | 872 | 8,113 | 0 | none | predicted |

At 20 GiB, `W1` 6 ties `W1` 4 at 0.5 and loses to the smaller count, and
every `W1` above 7 has `W2` at most 2 and scores above 0.5. At the server
defaults `W1 = 2` already leaves `need` above `U`, so the pair is (1, 1):
phase B gains nothing per unit there, and the server's parallelism stays
its four units, as D4 says for level 1. The same test pins that a
configured `W2` of 9 is taken at `W1` 1 and one of 10 fits no `W1`. The
unit test `level1_workers_and_encode_builders_at_the_production_shape`
re-pins D4's shapes under the joint rule, at run blocks of 1,024 records:
measured-ratio pricing gives (4, 5) at a share of 8 and (17, 11) at 32,
ceiling pricing (1, 1) and (3, 4).

**Ranges, contiguous assignment and carried views.** Every RLOG compaction
cuts its merged stream order into ranges by a record quantum,
`rlog_range_records` (2,500,000 by default, predicted: about 97 ranges for
hour 498273's 242 million records), on the single-level route as on the
two-level one. Walking the streams in order, each stream adds its exact
record count, and a range closes after the stream at which the range's
records reach the quantum; a stream at or over the quantum closes a range
of its own, and the last range may be short. On the two-level route level 1
tallies each stream's records, the tally must sum to `T`, the inputs'
footer `record_count` total, or the unit fails with `Invariant`, and level
2 cuts the ranges from the tally to assign them. On both routes the part
sink counts each stream's records as it emits them and cuts at the same
stream ends; a range worker whose sink cut a different number of ranges
than it was assigned fails with `Invariant`. The cut reads the stream
counts and the quantum alone, never `W1`, `W2`, the level-1 groups or the
run settings. Worker `w` of
`W2` takes ranges `[w x n / W2, (w + 1) x n / W2)` of the `n` ranges, a
contiguous block, in place of D5's shared queue. Within a worker a decoded
block whose rows run past a pass's last stream is not released: its
unexhausted view is carried into the worker's next pass, across a range
boundary too, so each such block is decoded once per worker unless it is
released first. The carried view keeps the charge it was decoded under, and
the next pass's cut counts it, so it adds no memory term. When the carried
charges and the first stream's other blocks together exceed the pass
budget, the cut releases every carried view that stream does not read
before the pass decodes, and counts only the views it keeps: the pass then
starts from at most the stream's own estimate, which is within the budget,
exceeded only by a kept view whose heap estimate came in over its decode
ceiling (`pass_cut_releases_carried_views_the_first_stream_does_not_use`,
`a_carried_view_never_takes_a_pass_over_its_budget`). Before a hot stream's
cursor merge, whose charge is priced without carried views, the worker
releases them all. A released view's block is decoded again by the pass
that next reads it, and a block straddling two workers' streams is decoded
by each, so level 2 decodes at most `run_blocks + W2 x R + R x hot_streams`
blocks plus the released views per unit; with no hot stream and no release
that is `run_blocks + W2 x R`.

A unit's cut positions and part-index windows are a function of its input
set and its part-split settings, the range quantum among them: the
single-level route and the two-level route at every `W1` and `W2` cut at
the same records and number each range in the same window, on any host
that resolves the same settings. Every range start closes the part in
progress, and each range numbers its parts in its own window (below). The
routes and worker counts also publish the same keys and bytes, with one
exception, D3's: a keyed bucket's batch-major streams (ADR-2135 decision
2), where batches cut over level-1 runs differ from batches cut over the
inputs and level 1 batches under `merge_cursor_budget_bytes / W1`, so such
a stream may cut its parts differently by route and by `W1`; its range
starts and windows still match.
`every_route_and_worker_count_publishes_the_same_parts` pins that on the
2,400-record fixture at a quantum of 600: the single-level route resident
and fetch per pass, and the two-level route at `(W1, W2)` of (1, 1),
(1, 2), (4, 1) and (4, 2), each publish part indexes 0, 1, 2, 2500, 2501,
2502, 5000, 5001, 5002, 7500, 7501 and 7502, three parts in each of the 4
ranges. Every input block of that fixture carries all 40 streams, so no
ceiling plans fetch per pass in more than one pass; the cutter sees stream
ends only, and `range_cutter_closes_at_stream_ends_and_numbers_from_the_record_share`
pins it on stream totals alone.
`every_route_numbers_a_range_past_the_quantum_alike` pins the same claim
where each range holds more records than the quantum and the single-level
route runs in two passes: 60 inputs of 40 one-record streams in blocks of
20 streams, a quantum of 10 and a part key of 240 indexes, so each of the
40 ranges holds 60 records against a window of 1 index at its open, and the
single-level route resident in one pass and in two and the two-level route
at (1, 1), (1, 2) and (4, 2) each publish part indexes `6r` and `6r + 1`
for range `r`, with equal keys and bytes.
`range_workers_emit_the_same_parts_at_every_worker_count` pins `W2` 1, 2
and 4 against the single-level merge at the same quantum, and
`range_cuts_do_not_depend_on_level1_workers_or_run_settings` level 1's
workers, run blocks and run target. A unit under the quantum is one range
numbered `0, 1, 2, ...`, as before, which
`two_level_merge_matches_single_level_bytes_and_keys` pins against the
single-level merge at the default quantum. No ravel-maintain test pins a
golden content-hash vector of a unit over the quantum, and no
ravel-maintain compaction fixture holds 2,500,000 records, so none was
re-pinned. The cut costs at most one extra part per range on every route,
since a range start splits at most one part in two: predicted, hour
498273's about 560 parts become at most about 657, and M1's parts band is
560 to 660 (#3961). Compaction cuts through `RlogCodec::build_parts`, so a
format migration of a unit over the quantum cuts the same way. The erasure
rewrite, which drops records, and the force-2 rewrite, whose parts make no
identity claim with a compaction's, do not cut.

**Part-index windows.** A unit of `T` records numbers each range's parts
in a window of the part key's 10,000 indexes that grows with the records
the range has emitted. With `index(x) = floor(10,000 x x / T)`, computed in
128 bits, a range starting after `before` records numbers its parts from
`index(before)`, and a part it would open after `emitted` of the unit's
records must sit under `max(index(before + Q), index(emitted))`, or under
10,000 when fewer than `Q` records remain after `before`; a part at or past
that limit is refused with `PartRangeWindow` before its builder opens, so
its records are never encoded and it is never PUT. Both routes know
`before` and `emitted` exactly when a part opens. The windows are disjoint:
a range other than the last closes after some `e >= before + Q` records,
since it closes only once its records reach `Q`, and the next range starts
at `index(e)`; every part the range opened did so after at most `e - 1`
records, so its index is under `max(index(before + Q), index(e - 1))`,
which is at most `index(e)` because `index` does not decrease. The last
range's limit is at most 10,000, so every index is under 10,000. A range
that overshoots `Q` with a large stream gets the overshoot's share of the
indexes as it emits it, instead of being refused once its parts pass `Q`'s
share. Every window holds at least one index at its open while
`T <= 10,000 x Q`, 25 billion records at the default quantum; a unit past
that is refused with `PartKeySpace` from the inputs' footer sum before
either route reads a block or encodes a part. Phase A failed a unit of more
than 10,000 parts with `PartIndexOutOfRange` at the PUT of part 10,000,
after encoding it. The windows are disjoint within the same 10,000
indexes, so such a unit has a range needing more parts than its window
holds, and it is refused here before that part is encoded.

A range's `k`th part opens at index `index(before) + k` after the records
of its first `k` parts, so past the `index(before + Q) - index(before)`
indexes its window holds at its open, a part is refused only when the
range's earlier parts average under about `T / 10,000` records. Parts of at
least `2T / 10,000` records are never refused, which
`range_parts_are_disjoint_and_dense_enough_parts_are_never_refused`
checks over random stream shapes, quanta, key spaces and part sizes. On
hour 498273 (97 ranges, about 560 parts, about 242M records) a window holds
103 indexes at its open and a range needs about 6 parts; past the 103, a
part is refused only when its range's parts average under about 24,200
records, against about 432,000 for the unit's average part, about 18 times
denser.

| hour 498273, shard 0 | figure | source |
|---|---|---|
| indexes per window at its open, `floor(10,000 x 2,500,000 / T)` | 103 | predicted; `T` about 242M, D6's bands for hour 498273 |
| records per index, `T / 10,000` | about 24,200 | predicted; `T` about 242M, D6's bands for hour 498273 |
| parts per range, about 560 parts over 97 ranges | about 6 | predicted; parts from the #3853 run 2 comment 6710864023 |
| records per part, `T` over about 560 parts | about 432,000, about 18x the records per index | predicted; parts from the #3853 run 2 comment 6710864023 |
| parts after the forced cuts, at most one per range | at most about 657, band 560 to 660 | predicted; owner decision C on #3961, comment 6792081807 |

Both refusals end the unit with nothing published and no compaction record
written, on both routes, and neither is `TwoLevelUnsupported`, since no
route could publish the unit. Neither aborts the pass that met it: the same
build refuses the unit again, so `scan_and_compact` counts it in
`geometry_unsupported` and holds its hour as the cursor's first held hour,
and the maintain pass counts it there too, still runs the bucket's
retention, and holds the bucket as `TerminalState::GeometryUnsupported` in
its memo, in memory only like every geometry refusal, while the shard's
later hours compact. The run releases its claim as a refused outcome does.
`a_part_key_space_refusal_is_terminal_and_the_next_hour_compacts` pins
that for `PartKeySpace` on both passes, with the next tick reading nothing
for the held bucket, and
`a_range_window_refusal_is_terminal_and_the_next_hour_compacts` for
`PartRangeWindow` on the maintain pass. The migrate walk is not covered:
it still returns either refusal as its error.

`a_range_needing_more_parts_than_its_window_is_refused_before_encoding`
pins the per-part refusal on the two-level route with a part key of 4
indexes, windows [0, 2) and [2, 4);
`a_range_past_the_quantum_widens_its_window_with_its_records` pins the
widening on the cutter, a range of 500 records against a quantum of 300
numbering parts 0 to 45 past its opening window [0, 30), and the refusal
it still makes at part 30 when its parts hold 5 records;
`level2_workers_are_capped_at_the_ranges_and_a_unit_past_the_key_space_is_refused`
pins the key-space refusal on the two-level route at 3 indexes, together
with a configured `W2` of 8 capped at 4 ranges, and
`the_single_level_route_refuses_a_unit_past_the_key_space_before_a_put`
pins it on the single-level route. A unit under the quantum is one range
with the window [0, 10,000): its parts and bytes are unchanged, and its one
change is that a part past 9,999 is refused typed before it is encoded
instead of failing at its PUT. The readers of `part_index` were checked for contiguity: the key's
`format_part_index` (four digits) and `reconstruct_l1_part_key` in
ravel-commit, the fold's `writer_epoch` and `snapshot_resolve`'s rebuild of
it in ravel-catalog, the snapshot order's tiebreak, the sweep and the
reachability walk in ravel-maintain, and the query's L0 identity guard and
record lookup in ravel-query. Each reads an index as a value, none as a
position, so gaps between ranges are allowed.

**`Level2Stop`.** Level 2 shares a stop token like level 1's. The first
error any range worker returns, a lost claim among them, sets it, and every
worker checks it before each range and immediately before each part PUT,
so none issues another part PUT once it is set; a PUT already issued when
it is set still completes. The unit returns that first error. Parts already
PUT are content-addressed orphans no record references, and the
unreferenced-part sweep ages them out. The compaction record is written
once, by the unit after every worker has returned, under `CreateIfAbsent`,
as before. `a_failed_level2_worker_stops_every_level2_worker` pins it.

**Encode.** One level-2 worker keeps D3's pipeline with `E` builders, so
the server defaults encode as before (the #4123 correction plans its passes
beside them). Several encode each closed part
inline, one builder per worker, the final part target its fit was checked
with.

**Counters.** `level2_workers` and `level2_ranges` are in the request
ledger and on the `rlog two-level merge`, `compaction store requests by
phase` and `compaction merge ended` log lines; the #4140 amendment adds
`level2_workers_predicted` beside them.

## Amendment (2026-11-14): the #4140 amendment, `W2` re-derived after level 1 and a robust run-block price

<!-- amendment-applies: sections="D6. Counters and bands|Amendment (2026-11-11): the range workers amendment, level 2 on `W2` workers (#4108)" pointer="#4140 amendment" -->
<!-- amendment-supersedes: phrase="highest price per record" pointer="#4140 amendment" -->

Hour 498272 ran both shards through the range workers amendment's joint
derivation, with these results (M1, issue #4140):

| | shard 0 | shard 1 | source |
|---|---|---|---|
| inputs | 24,239 | 24,719 | M1, issue #4140 |
| raw | 10.49 GB | 10.79 GB | M1, issue #4140 |
| chosen `(W1, W2)` | (6, 5) | (2, 2) | M1, issue #4140 |
| level-2 records/s, against 134k | 178.2k | 74.5k | M1, issue #4140 |
| per-worker ceilings | 3.58 GB and 4.29 GB | 10.7 GB at both levels | M1, issue #4140 |
| measured `run_block_bytes` | 3,776,885 | 3,800,408 | M1, issue #4140 |

The two shards wrote run blocks within 1% of each other, yet shard 1 ran
level 2 on 2 workers at 74.5k records/s and shard 0 on 5 at 178.2k. The
per-worker ceilings put `U` at 20 GiB for both (20 GiB / 6 = 3.58 GB, / 5 =
4.29 GB, / 2 = 10.7 GB). Two things let a prediction made before level 1
decide level 2. The prediction priced the run block at the inputs' highest
price per record, so one block over few records set the price for the
whole unit. And after level 1 a derived `W2` was capped at the predicted
one, so the measured runs could lower `W2` but never raise it.

**`W2` is re-derived from the measured runs.** After level 1 a derived `W2`
is `min(core share, floor(U / need))` with `need` measured from the runs
level 1 wrote (the #3943 correction's terms), capped at the range count,
at least 1, and then lowered one worker at a time until no worker's plan is
a cursor merge, as before. The predicted `W2` no longer bounds it. A
configured `level2_workers` still wins: it is capped at the range count
only, and refused with its worker ceiling when it does not fit
(`level2_worker_count`, `crates/ravel-maintain/src/rlog.rs:3777`).
Re-deriving moves no range: the ranges are cut from the per-stream record
tally and `rlog_range_records` alone, and their part-index windows from
the unit's records, before `W2` is chosen
(`crates/ravel-maintain/src/rlog.rs:4306`,
`crates/ravel-maintain/src/rlog.rs:4310`); `W2` only decides which worker
takes which ranges.

Predicted at hour 498272's geometry, with M1's input counts, its `W1`, its
measured run blocks and `U` of 20 GiB, and with the terms M1 does not
report taken from the #3943 shape (a per-input cost of 50 MB, 54,132,381
bytes in flight, final parts of 1,572,864,000 bytes, a 256 MiB run target,
a core share of 32); `level2_rederives_its_workers_from_the_measured_runs`
pins every figure:

| | shard 0 | shard 1 | source |
|---|---|---|---|
| `G` at `U / W1` | 66 | 209 | predicted |
| runs `R` | 368 | 119 | predicted |
| `need` per level-2 worker | 4,406,783,741 bytes | 2,531,493,485 bytes | predicted |
| re-derived `W2` | 4 | 8 | predicted |

The same test pins configured counts of 1, 2, 5 and 9 used unchanged, even
where one worker's `need` does not fit, and 9 capped at 4 ranges.

**The prediction prices the 99th percentile.** Before level 1 the run
block is priced at the price per record at which the inputs' cheapest
blocks, sorted by price per record, first hold 99% of the input records
(`level1_block_rate`), times the records a run block holds. A block over
few records then cannot set the price: a block that holds 1% of the records
or fewer is priced only if it is among the cheapest. The prediction still
admits only what fits. Level 1 is bounded by constraint (a), `G x per_input
+ run_target <= U / W1`, which reads each input's whole raw and decoded
cost and never the price per record, so no price lets a level-1 worker
pass `U / W1`, and with every input at the outlier's price the percentile
is that price, the maximum. Level 2 is checked again after level 1 against
the measured `need`, and a unit the prediction admitted whose runs do not
fit is refused with `LevelTwoFit`, after a level-1 pass, the one-sided
trade the #3943 correction already accepts.
`level1_block_rate_leaves_out_blocks_over_few_records` pins the percentile,
the uniform case at the maximum, and constraint (a) for the `W1` both the
robust and the outlier price derive on the 19,177-input shape.
`an_outlier_input_block_moves_no_level2_worker_count` adds one input
holding a single record at more than 10x the other blocks' price per record
to the two-level fixture and asserts that `W1`, the runs and `W2` are those
of the unit without it, derived (`W1` 1, 3 runs, `W2` 4 where the
prediction gave 3) and configured (`W2` 2).

**Counters.** `level2_workers_predicted` is the predicted `W2` when the
re-derived one differs from it and `W2` was derived, and 0 otherwise. It is
in the request ledger and on the `rlog two-level merge`, `compaction store
requests by phase` and `compaction merge ended` log lines, beside
`level2_workers`, which is the count level 2 ran.

## Correction (2026-11-14): the #4123 correction, one range worker's builders and passes never share room

<!-- amendment-applies: sections="Amendment (2026-11-06): parallel level-1 workers and a derived encode depth (#3873)|Amendment (2026-11-11): the range workers amendment, level 2 on `W2` workers (#4108)" pointer="#4123 correction" -->
<!-- amendment-supersedes: phrase="computed once per unit, after (b) holds" pointer="#4123 correction" -->
<!-- amendment-supersedes: phrase="can take the writer term one final part target past the single one (b)" pointer="#4123 correction" -->
<!-- amendment-supersedes: phrase="worker's plan is still drawn under `U / W2`" pointer="#4123 correction" -->

The #3873 amendment sized `E` from the room `U` leaves beside level 2's
resident side and reads in flight, and level 2 at `W2 = 1` then planned its
passes under the whole of `U`. The plan's pass budget is `U` less the held
raw bytes or the reads in flight and the largest hot-stream cursor charge
`c` (`crates/ravel-maintain/src/rlog.rs:4957`,
`crates/ravel-maintain/src/rlog.rs:4966`): it does not take out the `E`
final parts, so the builders and the pass rows were admitted against the
same room. The plan's floor does not reserve it either: the floor is
compared with the room (`crates/ravel-maintain/src/rlog.rs:4956`,
`crates/ravel-maintain/src/rlog.rs:4967`), not subtracted from the budget.
On the padded range fixture at `W2 = 1` the unit peaked at 2,770,910 bytes
against `U` = 2,139,680 with `E` = 16 (#4108 executor report, issue
#4123). That `U` does not reproduce on this tree: the padded fixture's own
per-input cost now gives `U` = 3,131,168, where the passes never fill the
budget and the same 16 builders peak at 2,801,023, under it (measured
2026-11-14). Under the range fixture's ceiling, 1,145,168 bytes, they do:
`E` = 7 and a peak of 1,339,571 (measured 2026-11-14).

**The two options.** Issue #4123 offers two. Option (1) keeps the plan and
takes `E` after it, `max(2, min(core share, (U - resident - reads in
flight - pass budget) / final part target))`. The pass budget already holds
everything `U` leaves after the reads and `c`, so that room is at most `c`
less `resident`, and `E` is the floor of 2 on every unit whose largest
stream is not on cursors: on the fixture above the room is 0 against a pass
budget of 1,105,892 and `E` is 2 (measured 2026-11-14). That undoes the
#3873 amendment's encode parallelism to remove an overshoot. Option (2)
keeps `E` and plans the passes under `U - (E - 1) x final part target`.
This correction takes option (2) and reserves all `E` builders, not `E -
1`: since the plan's floor is not taken out of its budget, reserving `E -
1` leaves the open builder sharing room with the passes, one final part
target past `U` (predicted from the budget formula above; on the fixture
the passes did not reach that room and the `E - 1` variant stayed under
`U`, measured 2026-11-14).

**The rule.** For one range worker, `k` starts at the most builders whose
final parts fit beside the read side, `min(core share, (U - resident -
reads in flight) / final part target)` (`level2_encode_builders`, which no
longer applies the floor), and the worker's plan is drawn under `U - k x
final part target`; while that plan is a cursor merge `k` drops by one.
`E = max(2, k)`. With no `k` of 1 or more off the cursor path the plan is
the one under the whole `U`, as before, with `E` = 2. So the read side the
plan admits and the `k` builders reserved beside it sum to `U`, and only
the floor of 2 adds builders without room: the unit passes `U` by at most
`(2 - k)` final part targets, one when `k` is 1 and two when `k` is 0.
Constraint (b) puts one final part beside the read side, so the first `k`
tried is at least 1. A builder still closes at its target plus the record
that crosses it, as the writer term always has. Refusals do not move: the
plan under the whole `U` is the last one tried, and a unit is refused only
when that plan is a cursor merge, as before (`level2_pipeline_plan`,
`crates/ravel-maintain/src/rlog.rs:1928`). Choosing `k` plans up to `k`
times over resident metadata, no store request.

`one_range_worker_keeps_its_builders_and_passes_under_the_ceiling` runs the
padded range fixture at `W2 = 1` under 16 cores and the range fixture's
ceiling and asserts `E` = 7 and a unit peak, every term the tracker counts,
at or under `U`; with the #3873 formula it fails at 1,339,571 (measured
2026-11-14). A smaller pass budget can cut more passes over the same runs:
`two_level_merge_matches_single_level_bytes_and_keys` now pins 8 level-2
passes where it pinned 7, at 4 cores, with the same part keys, content
hashes and bytes, and every run block still decoded once. The core share
now moves `level2_passes`: `k` starts at `min(core share, fit)`
(`crates/ravel-maintain/src/rlog.rs:1916`,
`crates/ravel-maintain/src/rlog.rs:1918`) and the plan is drawn under `U -
k x final part target` (`crates/ravel-maintain/src/rlog.rs:1937`,
`crates/ravel-maintain/src/rlog.rs:1942`), so the same unit on hosts with
different core counts can report different `level2_passes`, a host
difference and not a regression. That test pins the core share at 4 for
this reason. At `W2 > 1` the core share already moved the pass count
through `W2`.

**At `W2 > 1`, each worker's builder beside its passes.** Each range
worker encodes inline with one builder, counted in `need`. Before this
correction it planned its passes under the whole `U / W2`, whose pass
budget does not take that builder out, so a worker whose passes filled
their budget could pass `U / W2` by one final part target and the unit
could pass `U` by `W2 x final part target`. The #4140 amendment raises a
derived `W2` from the joint prediction toward the core share
(`crates/ravel-maintain/src/rlog.rs:3777`), and so raises that sum: at its
shard 1 geometry `W2` goes from 2 to 8, and the overshoot from 3,145,728,000
to 12,582,912,000 bytes against a `U` of 21,474,836,480 (predicted, final
parts of 1,572,864,000 bytes). Now each worker's plan is drawn under `U /
W2` less one final part target
(`crates/ravel-maintain/src/rlog.rs:3827`,
`crates/ravel-maintain/src/rlog.rs:3832`), as the one-worker rule reserves
its `k` builders. The plan's pass budget and reads, or its held raw bytes,
stay within that reduced ceiling, and the builder's part takes the rest:
each worker stays within `U / W2` and the unit within `U`, with no floor
exception, since a worker holds exactly one builder. A builder still
closes at its target plus the record that crosses it, as the writer term
always has. Since the plan compares its floor, one final part target, with
the reduced ceiling, a worker now needs `U / W2` to hold two final part
targets plus its reads in flight (its held raw bytes when resident) and
largest hot-stream cursor charge
(`crates/ravel-maintain/src/rlog.rs:4956`,
`crates/ravel-maintain/src/rlog.rs:4967`). A derived `W2` is the largest
count that fits this: it starts at the #4140 amendment's count and is
lowered one worker at a time while a worker's read side does not fit `U /
W2` or its plan is a cursor merge, never below 1 (`crates/ravel-maintain/src/rlog.rs:3841`). At the #4140
amendment's shard 1 geometry, 7 workers leave 3,067,833,782 bytes each,
under two final part targets, so `W2` is at most 6 there, not 8
(predicted). A configured `level2_workers` is not lowered: one that fit
before and does not fit this rule is refused after level 1 with
`LevelTwoFit`, whose `ceiling_bytes` is still the worker's share `U / W2`
(`crates/ravel-maintain/src/rlog.rs:3842`).

`range_workers_plan_their_passes_beside_their_builder` runs 60 inputs of
40 evenly padded streams with a final part target of 294,912 bytes under
`U` = 1,488,718 and 3 cores: the read side admits 3 workers, but under `U
/ 3` less a part target the plans are cursor merges, so the unit runs 2,
and the unit's peak and each worker's peak stay within `U` and `U / 2`.
Planned under the whole `U / 3`, as before, the unit ran 3 workers and
peaked at 1,638,811 bytes, each worker past `U / 3`; with the builder
reserved but 3 workers kept, the assertion that `W2` is 2 fails (measured
2026-11-14).
`a_configured_level2_worker_count_unfit_beside_its_builder_is_refused`
configures 3 on the same unit, whose `need` fits `U / 3`, and asserts the
`LevelTwoFit` refusal at `U / 3` with no part published; before this
correction it compacted.

## Amendment (2026-12-06): the run token bloom amendment, runs may omit token blooms (#4901)

<!-- amendment-applies: sections="D2. Scratch runs" pointer="run token bloom amendment" -->

D2 writes a run with the published parts' bloom scope, so every run block
stages, hashes and inserts the same tokens a published block does. Level 2
reads none of them. The published parts' scope is recovered from an L0
input before level 1 starts (`read_bloom_scope` in
`merge_catalogs_with_geometry`, `crates/ravel-maintain/src/rlog.rs:1423`,
ahead of the `two_level_merge` call at
`crates/ravel-maintain/src/rlog.rs:1517`), level 2 decodes every run block
it merges and evaluates no predicate against it, and the published writer
rebuilds every BLOOM from the merged records (docs/log-segment-format.md,
"Compaction (L0 → L1)"). No query reads a run (D2).

So a run may be written without token blooms. `CompactorConfig` gains
`rlog_run_token_blooms`. At `true`, the default, runs are written as D2
states. At `false`, each run's BLOOM has an empty covered-column list and
one minimum filter (512 bits, none set) per block, and the writer stages
and hashes no token. That is a valid version-5 object: the BLOOM parser
accepts a covered count of 0, and a reader scans every column of such an
object instead of pruning on it
(`without_token_blooms_writes_empty_covered_list_and_empty_filters` in
`crates/ravel-logseg/src/bloom_coverage_tests.rs`). No format change and no
format ADR is needed.

The setting is the writer builder `RlogWriter::without_token_blooms`, not a
`BloomScope` value, so neither a tenant's configured scope nor the scope
`read_bloom_scope` recovers from an input can select it. Published parts
keep their covered set in both states: `token_blooms` is fixed at `true`
for the published writer (`crates/ravel-maintain/src/rlog.rs:1432`) and
taken from the config only for the run writer
(`crates/ravel-maintain/src/rlog.rs:4155`).
`runs_without_token_blooms_publish_the_same_parts` in
`crates/ravel-maintain/src/rlog.rs` compacts one two-level fixture both
ways and asserts the same part keys and bytes, the inputs' covered set on
every published part, and an empty covered list with no set bit on every
run at `false`. Runs still carry KEY_IDX; only BLOOM changes.

Expected effect, predicted and not measured (benchmarks/rlog-compaction/
profile-4141.md, "Follow-up" item 2): the bloom-staging leaves hold 81
sampled core-s over both levels' encode, about 15 us/record. If half of
that is level 1's, level 1 drops by about 7.5 us/record, about 15% of its
50.6 us/record.

No command-line flag sets the field yet, so no production caller changes
behaviour. The A/B measurement and any change of the default are
follow-ups on #4901.

## Amendment (2026-12-06): the scatter route amendment, one decode and one encode per row for unkeyed buckets (#4937)

<!-- amendment-applies: sections="D0. Refuse or route|D2. Scratch runs" pointer="scatter route amendment" -->

D0 routes every plan that is not resident over all inputs to the two-level
merge, and D2 gives that merge one kind of scratch, RLOG runs. On a real
shard-hour the two-level merge decodes and encodes every row twice, once
per level, and costs more than a same-node budget allows. This amendment
adds a second route for eligible buckets: each L0 row is decoded once into
columnar fragments on local scratch and encoded once into the published
part. It is the route of the #3853 phase 4 plan (#3853 comment 7462992289,
"Phase 4 plan adopted"). None of it is built yet; the plan's tasks T4a
(scratch extent codec), T4b (ordering iterator) and T5 (the route and its
fallback in `crates/ravel-maintain/src/rlog.rs`) build it, and it stays off
until the gates under "Activation" pass.

Every figure below is marked measured, with the #3853 comment it comes
from, or predicted.

### Why: the measured evidence

- **Nothing can be copied.** A census of a real sealed shard-hour
  (`sustain-b32`, shard 0, hour 499044: 12,405 inputs, 114,276,494 rows,
  1,221 streams) found 0 copyable rows in the current L0 block layout, and
  at most 1.4% (1.57M rows) even with per-stream chunks cut at 60 s windows
  (measured, #3853 comment 7461435549; the rerun in comment 7462827829
  confirms 0). So the route copies nothing: it decodes and re-encodes
  every row.
- **The order has to be restored.** Read in canonical order, 34,453,824
  rows (30.1%) are out of order within their stream, all 1,221 streams have
  at least one such row (measured, comment 7461435549), and a row sits up
  to 6 inputs behind the earliest input carrying a larger ts in its stream
  (measured, comment 7462827829, which corrects the earlier lower bound
  of 3). So the route re-sorts; it cannot assume in-order input.
- **What a row costs on real parts.** Re-encoding six published L1 parts
  (2,522,308 records, one repetition, n2d-standard-8) cost 28.67 us/record
  to decode through `rebuild_record`, 23.25 us/record to encode through the
  row path (`push`, what compaction does today) and 16.84 us/record through
  `push_columnar` (15.50 encode plus 1.34 batch build). Every arm
  reproduced every part byte for byte (measured, comment 7461107692).
- **What the two-level merge costs.** The 0.37.0 release compacted one
  real shard-hour (114,022,374 rows, 12,052 inputs) at 52.7 us/row on an
  n2d-standard-32 (level 1 24.6, level 2 27.8; measured, comment
  7455624886) and at 64.1 us/row on an n2d-standard-8 (level 1 31.8,
  level 2 31.8; measured, comment 7455939326). Each level pays roughly one
  decode and one encode.

The plan's maintenance budget is 20.8 us/row (predicted, an engineering
target: 4.5 for L0 decode and gather, 2.0 for ordering and scratch, 13.5
for the final encode, 0.8 for catalog and publish; comment 7462992289).

### S1. The route

For an eligible bucket (S2) that D0 would send to the two-level merge, and
with the knob of S6 on, the unit runs these steps instead of levels 1
and 2:

1. **Scatter.** Each L0 input is read and decoded once, in canonical order.
   Its decoded blocks are turned into per-stream columnar fragments with
   `RowBlock::gather` (`crates/ravel-logseg/src/reader.rs`, PR #4931),
   which builds a `ColumnarLogBatch` from a decoded block without a
   `LogRecord` per row. (The route as built gathers with the ranged
   gatherer instead; see the #4963 correction below.)
2. **Spill.** The fragments are written to private extents in the unit's
   scratch directory (S4).
3. **Order.** For each output range, the stream's fragments are read back
   and restored to the order the existing merge emits: the head-pick key
   `(ts.div_euclid(W), canonical input ordinal)`
   (`crates/ravel-maintain/src/rlog.rs`), then each input's stored row
   order. `W` is the merge width. An eligible bucket has `W` = 1 ns (S2),
   so for it the order is `(ts, canonical input ordinal, source row
   ordinal)`. A route that ordered a bucket with a wider `W` by exact `ts`
   would not reproduce the merge's bytes, which is one reason keyed buckets
   are not eligible. Duplicates are kept: two rows with equal content are
   two records, as everywhere else in compaction.
4. **Encode.** Each range is encoded once through the existing
   `RlogWriter::push_columnar` (`crates/ravel-logseg/src/writer.rs`; now
   `push_runs` on that writer, see the run-space input amendment below) and
   published by the existing part sink and compaction record path.

Step 3's order is the order the existing merger already pushes for an
unkeyed bucket: `(ts, input_index)` with each input's rows in their stored
order (the module documentation of `crates/ravel-maintain/src/rlog.rs`),
and the writer stores `(stream_ref, ts)` with ties kept in push order
(`crates/ravel-logseg/src/writer.rs`, the stable `sort_by` on the row
path). So the published parts keep the RLOG v5 layout, the same part-cut
estimator, the same range boundaries (`rlog_range_records`) and the same
part-index windows per range. At identical settings, a scatter build
publishes the same part keys and bytes as the existing merger. T5's
acceptance is that equality, asserted on fixtures and on a real hour (S6).
The part-cut estimator sees the same records in the same order; S3 states
what that requires of a builder that has no `LogRecord`.

### S2. Eligibility and fallback

- **Eligible:** a bucket in which no input carries a sort descriptor. A
  descriptor always names 1 to `MAX_SORT_KEY_COLUMNS` key columns and a
  bucket width of one hour or more (`SortDescriptor` and
  `SortBucketWidth` in `crates/ravel-logseg/src/footer.rs`), so only a
  bucket with no descriptor at all has no key columns, a merge width `W`
  of 1 ns and the output order `(stream_ref, ts)`. This is necessary, not
  sufficient: the route refuses other units too (the #4963 correction
  below).
- **Not eligible:** a bucket in which any input carries a sort
  descriptor, whether every input carries one or only some do. They take the existing two-level route, as does
  every bucket while the knob is off. A plan resident over all inputs keeps
  the single-level merge whatever the bucket (unless a second knob sends an
  eligible one to the route first; see the widened route measurement
  amendment below).
- **Ordering budget.** Step 3 holds, for one stream at a time, the
  fragments of every input whose ts span overlaps the rows being emitted.
  A range whose overlap would exceed the route's ordering budget is built
  by the existing two-level route instead. The range cut and each range's
  part-index window do not depend on the route (the range workers
  amendment above), so a fallback range publishes the same parts as a
  scatter range would. How T5 obtains that range's runs is its own
  choice; this amendment fixes only that the fallback is the existing,
  tested code. (The route as built falls back per unit, not per range;
  see the #4963 correction below.)
- **Counted.** The unit reports how many rows each route built, so the
  fallback share is a figure, not an inference.

The fallback share has a bound in the plan: at 64.1 us/row for fallback
rows (measured, P0c, comment 7455939326) against the 20.8 us/row budget,
at most 2.8% of rows can fall back before the weighted cost passes 22
us/row (predicted, comment 7462992289: `(1 - f) x 20.8 + f x 64.1 <= 22`
gives `f <= 1.2 / 43.3`, about 2.8%).

### S3. Why ADR-0979's objection to alternative E no longer applies

ADR-0979 rejected a columnar gather-merge (its alternative E) because it
needed a bespoke encode path that would fork the one writer ADR-0032
shares between L0 and L1: FIELD_DIR rebuild under the 1,000-column cap,
`attrs_raw` overflow, Bloom sizing and the POSTINGS rebuild. The scatter
route has no separate encoder. Its only encoder is `push_columnar` on the
same `RlogWriter` (see the run-space input amendment below: now `push_runs`
on that writer, with the single-writer argument restated there), so field
assignment, overflow, Bloom, POSTINGS, SKIP_IDX and KEY_IDX stay in the
shared writer. What the route adds is the read side (gather into
fragments) and the ordering of fragments, neither of which writes a
published byte.

Two per-part figures are not the writer's today: the merge's part builder
computes the part-cut estimate (`estimate_record`) and accumulates the
declared-column stats stamped into the compaction record
(`DeclaredStatAccum::observe_record`) from each `LogRecord` it pushes, in
`crates/ravel-maintain/src/rlog.rs`. The scatter route has no `LogRecord`,
so it computes both from columnar rows and must reproduce them exactly:
a different estimate moves a part cut, and a different stamp changes the
compaction record. T5 either shares one implementation between the two
builders or asserts equality per part, and the differential in S6
compares the compaction record as well as the parts.

The objection's premise is checked by measurement, not assumed: the
writer-path A/B reproduced six real published parts byte for byte through
`push_columnar` (comment 7461107692). Those were L1 parts re-encoded, not
an hour built from L0. So real-hour byte parity, both routes over the same
real L0 hour, is a precondition for turning the route on by default (S6).

### S4. Scratch extents

The fragments live in extents under the unit's directory in `scratch_dir`:

- **Private and disposable.** No extent is published, listed by the
  catalog or read by another process. An extent starts with a magic and a
  format byte; that pair identifies the codec and refuses a foreign or
  stale file with a typed error. It is not a versioned contract: the
  process wipes the directory at start and holds its lock while it runs
  (D2), so a process reads only extents it wrote itself, and the format
  byte may change in any release without an ADR. The RLOG layout, the proto schemas and the key
  layout are untouched, so no RLOG version bump is needed.
- **Owned by the unit.** Extents follow D2's rules and ADR-0065's two-level
  merge amendment: the process's exclusive lock on `scratch_dir`, the wipe
  at process start and at unit end whatever the outcome, and removal of
  every unit directory the process did not create.
- **Admitted and enforced.** Before its first block GET the unit reserves
  a route-specific amount of scratch, sized from the route's measured peak
  live bytes (what the extents hold at once), not from its cumulative
  write traffic. The two differ: the two-level merge wrote 18.3 GB of runs
  over its life on a 6.89 GB hour, 2.7 times the input (measured, comment
  7455624886), while D2 reserves 1.3 times the inputs. The scatter factor
  is set from the offline differential's measured peak (S6), not predicted
  here. Every extent write checks the unit's live scratch bytes against
  that reservation and refuses with a typed error before it would pass
  it, so the route does not depend on the volume running out of space to
  stop. (The route as built sizes its reservation as D2 does and charges
  cumulative writes, not live bytes; see the #4963 correction below.)
- **Rebuilt, never recovered.** A crash or restart loses the extents, and
  the unit starts again from the immutable L0 objects in object storage
  (GCS on the benchmark). No durability and no recovery path reads an
  extent.

### S5. Memory

Two figures govern the route's memory, and they are different kinds of
bytes.

- **Process RSS target: 8-12 GiB for one unit** (predicted, not
  measured). This is resident set size, the same kind of figure as the
  two-level merge's measured peaks of 16.5 GiB on 32 vCPU and 17.5 GiB on
  8 vCPU (comments 7455624886 and 7455939326). It covers everything the
  process holds while the unit runs: the largest stream's ordering window
  (S2), the input reads in prefetch (as built, the row groups of a spill
  worker's read window; see the spill read-ahead amendment below; and of
  its carry, the next group's first input; see the spill carry amendment
  below), the
  in-flight part encoders, the
  spill buffers that batch fragment writes, and allocator and runtime
  overhead. It is a target, not a bound the route enforces: it is not
  charged to the tracker and not compared with `U`.
- **Tracked bytes, bounded by `U`.** The route charges to the same
  `MergeMemoryTracker` and the same unit ceiling `U` as the other routes
  only the categories that tracker already accounts: fetched block bytes
  (the input reads in prefetch; what the spill fetches ahead and what
  bounds it is in the spill read-ahead amendment below, and for the next
  group's first input in the spill carry amendment below), decoded
  residency (the ordering window's
  fragments held for the stream being emitted), and the writer's buffer
  estimate (each in-flight part encoder). Spill buffers and allocator
  overhead are not tracked; the tracker reads no RSS (ADR-0065 decision
  4's acceptance test). A range
  whose tracked ordering window would pass `U` falls back (S2) rather
  than running over the ceiling. (As built, a window carry over the
  budget sends the whole unit back; see the #4963 correction below. The
  route sizes its workers, encode tasks and window budget so that their
  tracked bytes fit `U`; see the #4982 correction below.)

The two are separate on purpose: at the server defaults `U` is 5,368 MB
(the D4 derivation table), below the RSS target, so a route that charged
its whole working set to `U` would never admit there.

### S6. Activation

The route sits behind a compactor knob, off by default; T5 names it. It
stays off by default until both of these pass:

- **The offline differential.** Both routes compact the same real hour at
  identical settings and publish identical part bytes and keys. This run
  also measures the peak live scratch bytes S4 sizes from and the
  fallback share S2 bounds.
- **The four-cycle co-located run.** Four consecutive hourly cycles at the
  benchmark rate with ingest and maintenance on one node, scored as the
  plan's task T7 states (comment 7462992289).

Until then no production caller changes behaviour, and D0 to D6 describe
what runs. (The scatter default amendment below turns the route on by
default in `ravel-server` and records where each of these gates stands.)

## Correction (2026-12-07): the #4963 correction, the scatter route as built

<!-- amendment-applies: sections="Amendment (2026-12-06): the scatter route amendment, one decode and one encode per row for unkeyed buckets (#4937)" pointer="#4963 correction" -->

Issue #4963 built the route of the scatter route amendment in
`crates/ravel-maintain/src/rlog/scatter.rs`. The merge in
`crates/ravel-maintain/src/rlog.rs` calls it for a compaction unit that D0
would send to the two-level merge, when `CompactorConfig::rlog_scatter_route`
is on. That field is S6's knob, it is off by default, and no command-line
flag sets it yet (the scatter default amendment below turns it on by
default and adds the server's flags). Five statements of the scatter route amendment do not
describe what was built. This correction states what runs. S3 and S6 stand.

- **S1, step 1: the gatherer.** The spill does not call `RowBlock::gather`.
  It reads each block with `RlogRangeReader::block_rows_for_refs` and
  gathers all of the block's rows with the ranged gatherer,
  `StreamBlockRows::gatherer` then `RangedGatherer::gather`
  (`crates/ravel-logseg/src/ranged.rs`). That gatherer also builds a
  `ColumnarLogBatch` without a `LogRecord` per row.
- **S2: the fallback is per unit.** S2 has the two-level route build a range
  whose ordering window would pass the budget, while the scatter route
  builds the rest. This version has no per-range fallback. A refusal sends
  the whole unit to the two-level merge. The route first closes its scratch
  unit and gives back its reservation, and every refusal comes before its
  first part PUT. A unit is never split between the two routes, so
  `scatter_rows` and `fallback_rows` each count whole units. The window
  budget is checked for every stream by a planning pass over the spilled
  fragments (`plan_windows`) before the build starts. The pass lists one
  scratch range's chunk entries at a time, keeps nothing it decodes past
  that range, and charges the listed entries to the merge memory tracker
  when one is installed. A stream that would
  carry more than the budget into its next window refuses the unit, with
  the label `carry_over_budget`. The last sentence of S5 changes the same
  way: an ordering window over its budget sends back the unit, not a range.
- **S2: eligibility is necessary, not sufficient.** A bucket in which no
  input carries a sort descriptor can still be refused. The route also
  refuses a unit in these cases:
  - the stored-size target is below the memory split target, where the row
    path closes parts on an exact-encode probe that the route does not
    reproduce;
  - range cutting is off;
  - no scratch directory is configured;
  - a gathered row carries a residual attribute whose `(name, type)` has no
    column in its input object (column overflow);
  - the unit holds more distinct dynamic column `(name, type)` pairs than
    the writer's column cap;
  - a stream's window carry passes the budget;
  - scratch admission refuses the need, or an extent write would pass the
    need or the scratch cap.

  Each case has a stable `fallback_reason` label (`ScatterRefusal::label`).
  `docs/guides/operations/maintenance.md` lists the labels. A spilled row
  total that differs from the inputs' footers is a defect, not a property
  of the unit: `spill_inputs` returns it as an invariant error, and the run
  fails without falling back.
- **S4: what is enforced.** S4 has every extent write check the unit's live
  scratch bytes against the reservation. This version charges every extent
  write, cumulatively, against D2's need. It then charges the write against
  the scratch cap when `--maintain-scratch-max-bytes` is set, as D2's run
  writes are charged. A write that would pass either is refused before it
  is made, with the label `scratch_need` or `scratch_cap`. Nothing is given
  back to that charge while the unit runs, and the build writes no scratch.
  So the figure checked is the spill's total write traffic, not its live
  bytes.
- **S4: how the reservation is sized.** S4 sizes the reservation from the
  route's measured peak live bytes, set by S6's offline differential. That
  measurement has not run. This version reserves D2's need, 1.3 times the
  stored bytes of the unit's inputs, through the same admission as the
  two-level merge. The 1.3 is D2's figure, not a scatter measurement.

Measured on test fixtures, 1.3 is too small when groups are small. The
spill writes one fragment per stream per group, so its write traffic grows
with the number of groups. In the differential test
(`crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`),
with one input per group, the spill wrote 228,800 bytes over 114,143 stored
bytes on F1 (2.0 times) and 313,859 bytes over 104,420 on F2 (3.0 times).
On F2 with seven groups it wrote 146,315 bytes (1.4 times). At the default
group memory on F1 it wrote 17,432 to 29,394 bytes (0.15 to 0.26 times).
Each run above 1.3 times passes D2's need, so at those settings the route
refuses with `scratch_need` and the two-level merge builds the unit. The
test pins that a group per input spills more than 1.3 times the stored
bytes, and that this refusal gives back the reservation before the
two-level merge's admission (its F7 case). These are small fixtures, not a
real hour, and S6's offline differential still sets the factor.

**Measured after the route was built (2026-12-07; issue #3853 has the
runs).** Two statements above are narrower than they read.

- *The scratch need.* A real shard-hour of the logs benchmark
  (117,538,281 records, 12,481 inputs, 57 column pairs) spilled
  13,263,867,491 bytes over the 8,174,362,867 stored bytes its need is
  taken from, 1.62 times; a synthetic
  bucket of the same width (5,979,022 records, 600 inputs) spilled 3.275
  times. Both are above D2's 1.3, so at the default need the route refuses
  such a unit with `scratch_need` and the two-level merge builds it (the
  scatter default amendment below raises the route's default need to 300
  percent). The runs that built through the route set a larger need. Both factors were
  measured with zstd scratch pieces; the lz4 scratch amendment below gives
  the factors with lz4 pieces.
- *The memory ceiling.* S2's "rather than running over the ceiling" holds
  only while each range worker's share of the unit's memory covers what its
  segments reserve. The route derives its range workers from the unit's
  cores. With 16 workers on the synthetic bucket each share was below one
  segment's reservation, the window budget saturated to 1 byte, every
  fragment became its own window, and peak tracked memory reached
  10,427,406,505 bytes against a 4,294,967,296-byte ceiling; the output was
  still identical. With 32 workers on a real shard-hour the same saturation
  made the planning pass refuse the unit with `carry_over_budget` after the
  spill had run. With 8 workers and the same memory the route built that
  hour in 1,256 windows. Issue #4982 tracks the derivation; until it lands
  the route is not safe to turn on where a unit's memory is small against
  its cores. (The route now sizes its workers to the ceiling; see the #4982
  correction below.)

## Correction (2026-12-07): the #4982 correction, the scatter route's workers fit the ceiling

<!-- amendment-applies: sections="Amendment (2026-12-06): the scatter route amendment, one decode and one encode per row for unkeyed buckets (#4937)|Correction (2026-12-07): the #4963 correction, the scatter route as built" pointer="#4982 correction" -->

S5 bounds the route's tracked bytes by `U`, and the route as #4963 built it
did not size its workers to that bound. It ran one range worker per core of
the unit's share, gave each worker `U / W`, and took the window budget as
what was left of that share after the encode tasks' parts, saturating at
one byte. In the 16-core run issue #4982 records, at `U` =
4,294,967,296 bytes, each of 16 range workers had a share of 268,435,456
bytes, below the part target of 1,160,184,320, so the window budget was 1
byte. The build opened 108,750 windows, against 1,250 at one worker, and
tracked a peak of 10,427,406,505 bytes, 2.4 times `U` (the #4963
correction's measurements above). The output was identical, at 32 % more
CPU than one worker.

This correction states how the route sizes itself
(`RoutePlan::new` in `crates/ravel-maintain/src/rlog/scatter.rs`). `S` is a
range worker's share `U / W` and `P` the memory split target.

- **The window floor.** A quarter of `S`, rounded up, is kept for the
  ordering window. The rest must hold at least two parts at `P`, the one
  being cut and the one being encoded, so a worker fits when
  `(S - ceil(S / 4)) / P >= 2`, which needs `S` of at least `8P / 3`.
- **Encode tasks.** `E` is the parts that rest holds, capped at the core
  share.
- **Window budget.** `S - max(E, 2) * P`, which is at least the quarter
  floor and, at the smallest share that fits, at least `2P / 3`.
- **Range workers.** `W` is the core share when it fits, otherwise the
  largest count that does, down to one. A configured `level2_workers`
  count is used as given and is not lowered.
- **Refusal.** When one worker does not fit, or the configured count does
  not, the route refuses the unit before the spill with the label
  `worker_memory`, and the two-level merge builds it.
- **Spill workers.** The spill runs the largest count, up to the core
  share (up to the physical cores plus one for a unit on the low-priority
  pool: see the low-priority amendment below), whose group memory,
  `min(256 MiB, U / W)`
  (512 MiB in place of 256 since the group memory amendment below),
  or the largest input's
  decode estimate when that is larger, fits `U` across the count. When the
  largest input alone passes `U`, the route refuses with `worker_memory`
  for the spill stage. (That count prices decoded bytes only. The fetched
  bytes a worker holds beside them, and why reading ahead adds no term to
  it, are in the spill read-ahead amendment below. The spill carry
  amendment below cuts the groups at that group memory less the largest
  input's fetched bytes; the count and the group memory are as here.)
- **The after-plan estimate.** The sized counts can be lower than the core
  share, so the estimate of issue #4927 at those counts can pass the
  lifetime where it did not before (the route lifetime model amendment
  prices the route with its own model instead). With unit admission on,
  such a unit is refused before any scratch is created, with the label
  `estimate_over_lifetime`. The route's check records no abandon on the
  run's deadline and counts nothing, so the two-level merge's own
  after-plan check, at its own worker counts, either builds the unit or
  counts the run's abandon as `estimate_after_plan`.
- **The log line.** `scatter route built the unit` reports `spill_workers`,
  `group_memory_bytes`, `range_workers`, `encode_tasks`,
  `window_budget_bytes` and `worker_share_bytes`, and for each stage
  whether the core share, the ceiling or a configured count set its worker
  count (`spill_worker_bound`, `range_worker_bound`). (The low-priority
  amendment below adds a fourth value of `spill_worker_bound`,
  `physical_cores`, and the fields `cpu_low_priority` and
  `cpu_sched_policy`.)

The encode task, spill worker and group memory counts above are what the
route derives when no knob is set; a configured spill worker count, group
memory or encode task count replaces the derived one, as the measurement
knobs amendment below states.

Why a quarter: it is the largest floor that keeps the measured run on the
route at one worker. At `U` = 4,294,967,296 and `P` = 1,160,184,320 the
derivation gives one range worker of two encode tasks and a window budget
of 1,974,598,656 bytes. A half floor would need `S` of at least `4P`, which
is 4,640,737,280 bytes, and would refuse that unit. A floor of `S / k`
leaves a budget of `2P / (k - 1)` at the smallest share that fits, so a
smaller floor shrinks the budget toward the one-fragment windows above. At 8 workers
and a large budget the same shard-hour held 143 MB at its peak over 1,256
windows of 117,538,281 rows, so the window budget at one worker is not
expected to bind there.

Two charges of the build changed with it
(`crates/ravel-maintain/src/rlog/scatter_build.rs`). The open part is now
charged before the parts the cutter closed are queued: a closed part was
charged twice, once as queued and once in the open estimate taken before
the cut. And the batch of emitted rows is now handed to the part cutter at
each window's end. That batch is not charged while it fills, and it was
handed on only at 8,192 rows or at the stream's end, so it could hold
several windows' rows.

What stays loose: a window can pass its budget by its last fragment, and a
part can pass its target by its last row. The batch of rows is not charged
while it fills. Spill buffers and allocator overhead stay untracked as S5
says.

Measured on the differential fixture F9
(`crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`:
60 inputs of 40 streams, 2,400 fragments, 16 cores) at `U` = 564,667 and
`P` = 70,519:

- **This derivation.** 3 range workers of 2 encode tasks, peak tracked
  491,340 bytes, each worker at most 163,780 against a share of 188,222,
  and 80 windows. The spill ran 13 workers, set by the ceiling. The output
  is the two-level merge's.
- **The #4963 derivation.** 16 range workers, a 1-byte window budget, 2,400
  windows and a peak of 1,134,982 bytes, 2.0 times `U`.
- **Workers capped by memory with no window floor.** 4 range workers, a
  128-byte window budget, 2,400 windows and a peak of 568,173 bytes.
- **This derivation without the two charge changes.** A peak of 593,814
  bytes. With the batch change alone it was 611,260.

At twice that `U` the derivation still picks 3 range workers, with 40
windows, one per stream, and a peak of 734,382 against `U` of 1,129,334.
These are test fixtures; the shard-hour figures above are from the issue.

## Amendment (2026-12-09): the lz4 scratch amendment, scatter scratch factors with lz4 pieces (#4976)

<!-- amendment-applies: sections="Correction (2026-12-07): the #4963 correction, the scatter route as built" pointer="lz4 scratch amendment" -->

Issue #4976 made scratch frames lz4 blocks by default instead of zstd
level 1, as S4 lets the scratch format change in any release. An lz4 piece
is larger than a zstd one, so the scratch factors of the #4963
correction's "Measured after the route was built" bullet move.

- *The synthetic bucket* (5,979,022 records, 600 inputs, 57 attribute
  fields, one worker) spilled 5.213 times its stored bytes at 256 MiB
  groups, up from the 3.275 the #4963 correction gives, and 3.148 times at
  4 GiB groups, up from 2.245. Source:
  `benchmarks/rlog-compaction/scatter-scratch-2026-12-07.md`, Result table.
- *The real shard-hour's 1.62 times* was measured with zstd pieces and has
  not been measured with lz4 pieces. It is stale. The synthetic bucket's
  factor rose 1.59 times at 256 MiB groups (5.213 over 3.275) and 1.40
  times at 4 GiB groups (3.148 over 2.245). The shard-hour's factor is
  expected to rise by a similar ratio, to about 2.3 to 2.6 times; that
  range is predicted, not measured. (Measured since, at 1.985 to 2.015
  times: see the real shard-hour scratch amendment below.)

An operator sizing the scratch the route needs, the scratch volume and
`--maintain-scratch-max-bytes`, sizes from the lz4 factors, and for a real
hour allows for the 1.62 rising by a similar ratio until it is measured
again (it has been: see the real shard-hour scratch amendment below, which
keeps sizing at the 300 percent need). Every factor here is above D2's 1.3, so at the default need the
route still refuses such a unit with `scratch_need` (at the 130 percent
default this amendment had; the scatter default amendment below sets
300).

## Amendment (2026-12-10): the run-space input amendment, the scatter route's writer takes constant cells once per run (#3853)

<!-- amendment-applies: sections="Amendment (2026-12-06): the scatter route amendment, one decode and one encode per row for unkeyed buckets (#4937)" pointer="run-space input amendment" -->
<!-- amendment-supersedes: phrase="encoded once through the existing `RlogWriter::push_columnar`" pointer="run-space input amendment" -->
<!-- amendment-supersedes: phrase="Its only encoder is `push_columnar`" pointer="run-space input amendment" -->

The scatter route amendment's S1 step 4 encodes each range through
`RlogWriter::push_columnar`, and S3 rests the single-writer argument on
that entry point being the route's only encoder. As built, the emit stage
calls `push_columnar` once per emitted slice
(`crates/ravel-maintain/src/rlog/scatter_emit.rs:732`), and the gather,
the spill's partition builder and the emit stage's append before it handle
each attribute cell of each row separately
(`crates/ravel-logseg/src/ranged.rs:948`,
`crates/ravel-maintain/src/rlog/scatter_spill.rs:698-701`,
`crates/ravel-maintain/src/rlog/scatter_build.rs:1641`). Most of those
cells are constant over a stream's run of rows within one input (R0). This
amendment replaces the route's batch with a run-form batch, in which a cell
constant over a run is held once for the run, and replaces the writer's
entry point with `RlogWriter::push_runs`. Published objects stay byte for
byte what they are today. None of it is built yet; the #3853 run-space plan
builds it, and S6 of the scatter route amendment still governs when the
route turns on. This amendment names the plan's tasks RS-L1 to RS-L6,
RS-S1 to RS-S3, RS-M0 and RS-M1 (L1, S1, M0 and so on in the plan), so that
none reads as a section label of this ADR, a level-1 object or the earlier
M1 (#3961); RS-M0 is the census of pull request #5010's
`run-census-2026-12-10.md`.

**No persistent format changes.** The RLOG layout
(docs/log-segment-format.md), the proto schemas, series identity, commit
tokens and the object key layout are untouched, and no version is bumped.
The only byte layout that changes is the private scratch extent (R7 below),
which S4 already places outside the frozen formats.

### R0. Why: the measured go decision

Every figure here is marked measured, with its source, derived from
measured figures, with the arithmetic, or predicted.

- **Dropping constant cells halves the route's CPU per row.** With every
  stream-constant attribute cell dropped from the input, the scatter route's
  CPU per row was 0.515 of the full bucket's on a synthetic bucket of the
  benchmark's shape, and 0.521 on 30 real L0 objects from a 120k benchmark
  step (measured, the `benchmarks/rlog-compaction/` reports of pull request
  #5010). A run-form batch keeps the cells but pays for a constant cell
  once per run, so it is expected to approach that ratio from above, the
  closer the longer the runs (predicted; R6 gives the model).
- **Constant cells are the bulk, and runs are short.** Over a stream's run
  of rows within one input, 0.728 of attribute cells were constant; a stream
  carried 9.2 rows per object on average; and an 8,192-row batch held up to
  247 distinct sets of constant values at a minimum run length of 1 to 4
  rows (measured, the census in the same #5010 reports). On the real hour
  of the scatter route amendment (114,276,494 rows, 12,405 inputs, 1,221
  streams; measured, #3853 comment 7461435549) a stream has about 7.5 rows
  per input if every stream appears in every input (derived:
  114,276,494 / 12,405 / 1,221 = 7.55), and about 93,600 rows per published
  stream-hour on average (derived: 114,276,494 / 1,221 = 93,592).

So the input side sees short runs and many sets, and the writer sees long
runs and few. R6 exists because of the first.

### R1. One writer, one build function

S3's argument stands on a narrower claim than "the only entry point is
`push_columnar`": it needs one writer and one build function, so that
ADR-0979's bespoke encode path does not come back. This amendment keeps
both.

- **One `RlogWriter`, one build function.** `push_runs` and
  `push_columnar` feed the same columnar build, today
  `build_object_columnar` (`crates/ravel-logseg/src/writer.rs:1376`).
  `push_columnar(b)` becomes `push_runs(RunLogBatch::from_cells(b))`, a
  batch with an empty run tier, so there is one code path, not two kept
  equal by tests.
- **The same helpers, called per set instead of per row.** Field
  assignment (the distinct `(name, type)` set truncated at
  `max_dynamic_columns`, `writer.rs:1479-1510`), `attrs_raw` overflow,
  Bloom sizing and staging, POSTINGS, SKIP_IDX and KEY_IDX come from the
  helpers the columnar build uses today. A constant cell reaches each of
  them once per constant set (per set, per stream and block for the stamped
  sections) instead of once per row. A slot that any cell-form, overflow or
  residual occurrence touches anywhere in the object stays per row.
- **The proof sits in the gate.** The writer-level parity proptest of R5
  runs in `ravel-logseg`'s gate, so a divergence between the run tier and
  the cell tier fails there.

The row path (`push`, `build_object`) is unchanged and outside this
amendment; ADR-0109 decision 5 keeps ingest off run batches (the run-space
input amendment of ADR-0109).

### R2. The `RunLogBatch` contract

`RunLogBatch` (new module `crates/ravel-logseg/src/run_batch.rs`) wraps a
`ColumnarLogBatch` and adds a run tier. It is a wrapper because
`ColumnarLogBatch` is built by struct literal outside its crate and cannot
gain fields (`crates/ravel-logseg/src/columnar_batch.rs:2048-2052`). Its
fields are private behind a validating constructor, so it can gain fields
later. The run tier holds run columns (each a `(name, type)` with a table
of distinct present values), constant sets (one value entry per run column
the set names; set 0 is empty), and a run list (a set id and an exclusive
row end per run, ascending, the last equal to the row count). All run
columns share one run list: an input boundary then costs one set-id compare,
not one compare per column.

1. **Meaning is `to_columnar()`.** A row in run `k` carries, for each pair
   of `k`'s set, the cell `(name, type)` with that table value, plus its
   cell-tier cells. Every consumer must produce exactly what it produces
   for `to_columnar()` of the batch.
2. **Presence.** A cell is present when its `(name, type)` is in the row's
   set or its cell-tier validity bit is set, and never both for one
   `(name, type)` on one row. Absent means neither. A present empty string
   is a zero-length table entry.
3. **Mixing.** A column may be run-form on some rows and cell-form on others
   in one batch. One name with two types counts as two `(name, type)`
   occurrences, as it does today.
4. **Sparse columns** stay cell-form with their validity bitmap
   (`DynColumn::validity`, `columnar_batch.rs:605`) unless constant over a
   run.
5. **Dictionary columns.** A cell-form column keeps its `StrColumnDict`
   (`columnar_batch.rs:620`); a run column's table is its dictionary.
6. **Typed columns.** A table is I64, F64, Bool or bytes, as a cell column
   is. F64 identity is by `to_bits`. A bytes entry keeps a nested `List` or
   `Map` original as a cell does.
7. **Residual attributes** stay per row in the wrapped batch, unchanged.
8. **Non-canonical input is legal.** Equal adjacent runs, duplicate table
   values and unreferenced entries are all valid, and mean what their
   expansion means. `from_cells(b)` has no run columns and one run of set 0.

### R3. Where a constant cell is paid once per run

Decode keeps today's decoded arrays and detects runs on them, one integer
compare per cell (a constant page, an RLE run or a one-entry dictionary
yields a run directly). The ranged gatherer gains `gather_runs` beside
`gather` (`crates/ravel-logseg/src/ranged.rs:948`): within a stream run of a
block, a column constant and present on every row joins that run's set when
the run reaches the minimum run length (R6); otherwise it stays cell-form.
(That per-run rule is no longer the default: see the consistent columns
amendment below.)
The spill's partition builder, today a `ColumnarBatchBuilder`
(`crates/ravel-maintain/src/rlog/scatter_spill.rs:698-701`), becomes a
`RunBatchBuilder`, and the scratch payload carries the run tier (R7).
Read-back returns a `RunLogBatch`, validated per table entry and per run.

The ordering iterator is unchanged: it reads only an input ordinal, a ts
and a row ordinal per row and yields row ranges
(`crates/ravel-maintain/src/rlog_scatter_order.rs:97-137`). A set's identity
is its content, interned at the destination, so equal sets from different
inputs form one output run. The emit stage maps each fragment set once,
and the part cutter takes the byte sum and cell count per set. The writer
gives every row one object-wide set id after its stable sort, then probes
the object dictionary once per table entry and stamps constant slots once
per (set, stream, block). Fixed columns, the sort, the cut scans, body and
severity blooms, id bit-packing and cell-form cells stay per row.

### R4. Byte identity

Each item names what keeps the published bytes, or the compaction record,
identical to `push_columnar` of the expanded batch.

1. **Row order and ties.** The route's order (S1 step 3) and the writer's
   stable sort by `(stream_ref, ts)`, ties kept in push order
   (`crates/ravel-logseg/src/writer.rs:1783-1796`), are untouched. Slicing
   clips runs and never reorders rows.
2. **Part cut.** The per-row part estimate is reproduced exactly, row by
   row, including the attribute-slot term, which is not linear in the cell
   count (`crates/ravel-maintain/src/rlog/scatter_emit.rs:252-309`, the
   slot term at 305-307). A set contributes its byte sum and cell count to
   every row of the run; the slot term is computed per row. Saturating adds
   of non-negative terms do not depend on their order.
3. **Block cut.** The writer cuts blocks on the same per-row estimate
   (`writer.rs:1806-1838`), fed from the same per-row figure.
4. **Column assignment and overflow.** The distinct `(name, type)` set is
   taken into the same `BTreeSet` over both tiers of every batch pushed
   into the object, plus the stream-level-only columns the build grants
   (`writer.rs:1485-1492`), and truncated at the same budget
   (`writer.rs:1479-1510`). That set is known only inside
   `build_object_columnar`, once every batch is pushed, so a run column
   past the budget is expanded to cells at the start of the build, after
   the object-wide set is known, and never per batch at push time: a
   column inside the budget for the batch that carries it can fall past it
   once later batches or the stream grants join the set. Overflow then sees
   what it sees today.
5. **Page choice.** Pages are chosen on exact candidate sizes, the earlier
   candidate winning a tie (`crates/ravel-logseg/src/rlog_codec.rs:370-381`),
   with the string candidates ordered by the dictionary heuristic over
   present values (`rlog_codec.rs:495-497`). The first version fills value
   vectors per run and calls the existing stagers, so they see identical
   inputs. A run-aware stager (task RS-L6) must join equal runs that become
   adjacent once absent rows drop out.
6. **Group dictionary.** A column keeps its group dictionary when
   `2 * distinct <= present` (`writer.rs:3978`) and the dictionary form is
   strictly smaller (`writer.rs:4032`), under the entry cap and the
   dictionary budget, past which the column's dictionary is dropped
   (`writer.rs:3940-3949`). A run charges `present` and the id bytes by its
   run length, at the same check points.
7. **Dictionary order.** Entries are sorted bytewise before ids are
   assigned (`writer.rs:3981-3982`), so intern order, which a run tier
   changes, does not reach the bytes.
8. **Statistics.** NumStat values fold in the same order within a slot, so
   -0.0 and NaN payloads land as they do today; `null_count` is charged by
   run length.
9. **POSTINGS.** A term maps to a set of blocks and the per-field cap test
   is monotone in distinct terms (`writer.rs:2077-2089`), so stamping a
   term once per block adds what stamping it per row adds. The hazard is a
   constant stamp on a row whose slot another occurrence overrides, which
   would add a term; the slot mask of R1 keeps those slots per row.
10. **KEY_IDX.** Keys are sorted and deduplicated per block
    (`crates/ravel-logseg/src/key_index.rs:176-185`).
11. **BLOOM.** The builder stages a set of distinct keys
    (`writer.rs:2104-2111`), so staging a key once per (set, block) sets the
    same bits, and `m_bits` comes from the block's distinct
    `(column_id, token)` count (docs/log-segment-format.md, BLOOM), which
    staging once per set does not change.
12. **Validation.** A value `ColumnarLogBatch::validate`
    (`columnar_batch.rs:776`) refuses as a cell is refused as a table entry.
13. **Compaction record.** Declared-column stats are folded per set, per
    part, to the figures the per-row fold gives (`DeclaredCells` and
    `DeclaredStatAccum::observe_batch`, `scatter_emit.rs:315` and 453).
14. **Window count.** Windows move only where fragments are read; output
    does not depend on them (the #4982 correction above: identical output at
    108,750 windows and at 1,250).
15. **FIELD_DIR counters.** A column's `present` count rises once per
    present cell (`writer.rs:1975`), and `null_count` is the row count less
    it (`writer.rs:2245-2246`); a run charges `present` by its run length.
    `present_blocks` rises once per block in which the column has at least
    one present cell (`writer.rs:2173`); a block counts once whether its
    rows carry the column run-form, cell-form or both.

### R5. The proofs

- **Writer level.** A new proptest,
  `crates/ravel-logseg/tests/rlog_run_parity.rs`, asserts that
  `push_runs(b)` and `push_columnar(b.to_columnar())` write identical bytes,
  with its seed file checked in. Its required corpus, which ADR-0109's
  run-space input amendment points to rather than repeats:
  - both `PageChoice` values (`Exhaustive` and `Estimated`);
  - non-canonical batches (R2 item 8): equal adjacent runs, duplicate
    table values and unreferenced entries;
  - a column run-form on some rows and cell-form on others (R2 item 3);
  - a run column past the column budget (R4 item 4);
  - several batches pushed into one object, each arm pushing the same
    sequence, including a run column inside the budget within its own
    batch that falls past it only once the other batches and the
    stream-level-only columns join the object-wide set (R4 item 4);
  - batches at and past the per-batch distinct-set cap (R6).

  Its model is `crates/ravel-logseg/tests/rlog_columnar_row_parity.rs`. It
  runs in `ravel-logseg`'s gate.
- **Route level.** The scatter differential
  (`crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`,
  fixtures F1 to F9, which compare segment keys, segment bytes and
  compaction record bytes against the two-level merge) runs over the
  run-form route, plus fixtures shaped for runs: values constant per
  stream, one column changing mid-run, one column absent in some inputs, a
  name run-form in one stream and cell-form or overflowed in another. The
  build's row-path comparison
  (`crates/ravel-maintain/src/rlog/scatter_build.rs:2507` and its cross
  test at 2595) stays as the third leg.

### R6. The set-count bound

A run-form batch is cheaper only while sets are few against rows. The
census measured up to 247 distinct sets per 8,192 rows at a minimum run
length of 1 to 4 (R0), about one set per 33 rows, where per-set interning
and per-set stamps stop paying for themselves. So the bound is required
from the first version, not added after a measurement:

- **Minimum run length.** A column joins a run's set only when the run has
  at least the minimum number of rows; shorter runs stay cell-form.
- **Per-batch distinct-set cap.** A builder that would pass the cap of
  distinct sets in one batch carries the rest of that batch's constant
  cells cell-form.
- **Cell-form fallback.** Both fall back to the cell tier, which means the
  same rows (R2 item 1), so the bound changes cost and never bytes; the
  writer-level parity proptest covers batches at and past the cap (R5).

The values are set from task RS-M0's census. The starting values are a
minimum run length of 4 and a cap of 256 distinct sets per 8,192 rows
(predicted, the #3853 run-space design review). The cap does not apply to
the spill's gather of input blocks, and the CPU model below was refuted by
the first measurements; see the run-form measurements correction below.

**The CPU model.** The predicted CPU ratio against the full bucket is

`1 - s x min(1, a / d) x (1 - 1/L)`

with `a` the share of attribute cells admitted run-form (measured under
the per-run rule; the consistent columns amendment below makes that rule
non-default, and the run-form measurements correction below withdraws
this model), `L` the mean admitted run length, and `s` and `d` taken from one dropping arm on one
data set: `s` is one minus that arm's measured B over A, and `d` is the
share of attribute cells that arm dropped. Both arms drop the cells
constant over their whole stream: the real arm through
`drop_stream_constant_cells` (`crates/ravel-bench/src/run_census.rs:479` on
pull request #5010), the synthetic arm by leaving out the cluster rule's
fields constant for the stream over the whole bucket. So `d` is the
whole-stream share, not the share constant over a run. The ratio `a / d`
is capped at 1: a run-form cell that the arm did not drop (constant over
its run but not over its whole stream) has no measured saving behind it,
so the saving is not extrapolated past what was dropped. With the cap, the
model never predicts below the arm's own B over A.

For the real L0 objects, `s` = 0.479 (one minus 0.521) and `d` = 0.705
(6,925,504 of 9,821,340 cells), both measured in
`run-census-2026-12-10.md` on pull request #5010. For a synthetic bucket of
the cluster shape, `s` = 0.485 (one minus 0.515) and `d` = 0.819, measured
in `run-space-ablation-2026-12-09.md` on the same pull request. The real
form, at the census's own `a` and `L` (measured, the census table of
`run-census-2026-12-10.md`):

| m | `a` | `L` | `min(1, a / 0.705)` | `1 - 1/L` | Predicted CPU ratio | 0.82 form | Source |
|---|---|---|---|---|---|---|---|
| 1 | 0.728 | 9.15 | 1 (capped, 1.033) | 0.891 | 0.573 | 0.617 | predicted; `a`, `L` measured in run-census-2026-12-10.md, #5010 |
| 2 | 0.728 | 9.16 | 1 (capped, 1.033) | 0.891 | 0.573 | 0.617 | predicted; `a`, `L` measured in run-census-2026-12-10.md, #5010 |
| 4 | 0.723 | 9.29 | 1 (capped, 1.026) | 0.892 | 0.573 | 0.618 | predicted; `a`, `L` measured in run-census-2026-12-10.md, #5010 |
| 8 | 0.588 | 10.64 | 0.834 | 0.906 | 0.638 | 0.685 | predicted; `a`, `L` measured in run-census-2026-12-10.md, #5010 |

The `a` column above was measured under the per-run rule, which the
consistent columns amendment below made non-default, and the run-form
measurements correction below withdraws the model; the numbers stand as
registered. The predicted ratio is
`1 - 0.479 x min(1, a / 0.705) x (1 - 1/L)`; the 0.82 column is `1 - 0.485 x (a / 0.82) x (1 - 1/L)`, the census's own
predicted column. At m = 1 to 4 the cap binds, so the prediction is
`1 - 0.479 x (1 - 1/L)`, above the measured floor of 0.521 by the run
form's one value per run.

RS-M0's pre-registration used the earlier form,
`1 - 0.485 x (a / 0.82) x (1 - 1/L)`, which divided by the synthetic
cluster shape's share and was evaluated at `a` = 0.82, a share the real
census does not reach; its verdict, no kill, holds under the corrected
form too: the highest corrected prediction is 0.638 (m = 8), below the
0.75 re-plan line, and the set count and B over A kills do not depend on
the model.

The plan stops and re-plans when RS-M0's census puts the predicted ratio
above 0.75 at every m, that is `min(1, a / 0.705) x (1 - 1/L)` below 0.522
(derived: 0.25 / 0.479), which for `a` at or below 0.705 is
`a x (1 - 1/L)` below 0.368 (derived: 0.705 x 0.522); or above 256 distinct
sets per 8,192 output rows. Task RS-M1 holds the route between 10.5 and
13.3 us/row (predicted band, the #3853 run-space design review), failing
on either side; the corrected 0.573 at m = 4 applied to the census's arm A
mean of 19.418 us/row gives 11.1 us/row (predicted), inside it.

### R7. The scratch format

The scratch payload gains the run tier: run-column tables, sets and a run
list addressed by row, so a piece read clips runs. That is a new scratch
FORMAT, the next after the one this tree writes (`FORMAT` is 3,
`crates/ravel-maintain/src/rlog_scratch_extent.rs:133`), so 4. S4 lets the
scratch format change in any release without an ADR; it is stated here for
the record. A frame of an older format is refused as
`ExtentError::StaleFormat` (`rlog_scratch_extent.rs:219`, the check at
1833), and scratch is wiped at process start (D2), so no process reads
another build's frames.

## Amendment (2026-12-10): the measurement knobs amendment, scatter route knobs for the profile binary (#4976)

<!-- amendment-applies: sections="Correction (2026-12-07): the #4982 correction, the scatter route's workers fit the ceiling" pointer="measurement knobs amendment" -->

`CompactorConfig` carries four knobs for the scatter route: the spill's
worker count (`rlog_scatter_spill_workers`) and group memory
(`rlog_scatter_group_memory_bytes`), the encode tasks per range worker
(`rlog_scatter_encode_tasks`) and the scratch need percentage
(`rlog_scatter_scratch_need_percent`). The first three are unset by
default and the fourth defaults to D2's 130 (300 since the scatter
default amendment below), so the #4982 correction's
derivation holds as written unless one is set.
(Its 256 MiB default is 512 MiB since the group memory amendment below.)

- A set spill worker count runs as given, even above the core share, and
  the route refuses the unit as `worker_memory` when those workers do not
  fit `U` together.
- A set group memory bounds a derived spill worker count.
- A set encode task count lowers a derived range worker count until each
  share holds that many parts above the window floor.
- The log line `scatter route built the unit` also reports what set the
  group memory and the encode tasks (`group_memory_bound`,
  `encode_task_bound`).

No command-line flag or server option sets the knobs; the profile binary
`rlog_compaction_profile` does.

## Amendment (2026-12-11): the consistent columns amendment, which columns may join a run's set (#3853)

<!-- amendment-applies: sections="Amendment (2026-12-10): the run-space input amendment, the scatter route's writer takes constant cells once per run (#3853)" pointer="consistent columns amendment" -->

R3 of the run-space input amendment admitted a column to a stream run's
constant set whenever the column was present and equal on every row of that
run. That rule is now `RunAdmit::EveryRun` and is no longer the default of
`RangedGatherer::gather_runs`.

**Why.** On 30 real L0 objects of a logs benchmark a stream's consecutive
runs almost never shared a set under that rule: 26,583 sets for 29,142
runs (#3853 comment 7607793563). A stream attribute changing value is not
the cause: between consecutive runs of one stream a value changed at 3 of
34,729 boundaries. The sets differ because of 36,624 flips, a column
constant over one run and not over the next, spread over ten
low-cardinality columns that vary per row and are constant over a run of
about nine rows by chance; with those ten left out of the set a stream has
one set (#3853 comment 7611027245). Sets that never repeat cannot join
downstream, so every scratch fragment carries sets of its own and the
writer sees runs of about ten rows instead of stream-long ones.

**The rule.** Within one `gather_runs` call a column may join constant sets
only if it is consistent over every qualifying run of that call: on each
run of at least the minimum run length it is either present and equal on
every row, or absent on every row. A column that is mixed in any
qualifying run (present with two values, or present on some rows only)
stays cell-form on every row of the call. This is
`RunAdmit::ConsistentColumns`, the default of `RunGatherConfig`
(`crates/ravel-logseg/src/ranged.rs`; the first pass of `plan_runs` in
`crates/ravel-logseg/src/gather.rs` decides it). Consequences:

- A call holding a single qualifying run admits as `EveryRun` does.
- A column constant for some streams and wholly absent for others is
  admitted; the runs where it is absent do not list it.
- A stream-constant column that changes value inside one run is left out
  for that call only, at the cost of that call's saving. It also costs the
  join: a column excluded for one call and admitted for another leaves the
  stream with a set content in each call that differs from the other, so
  the two do not join downstream.
- Expansion is unchanged: `gather_runs(r).to_columnar()` equals
  `gather(r)` under both rules, so the rule changes cost and never bytes
  (R2 item 1).

**Measured**, on a fixture of 600 nine-row runs with 21 stream-constant
and 8 per-row columns (the test `measure_consistent_admission` in
`crates/ravel-logseg/tests/rlog_run_gather.rs`, measured 2026-12-11):

| Per-row columns constant over a run | Run-form share of attribute cells, EveryRun | ConsistentColumns | Distinct set contents per stream, EveryRun | ConsistentColumns | Gather CPU per row, ConsistentColumns over EveryRun | Source |
|---|---|---|---|---|---|---|
| rarely (probability 0.056) | 0.7383 | 0.7241 | 2.307 | 1.000 | 0.958 | measured 2026-12-11, measure_consistent_admission |
| mostly (probability 0.944) | 0.9843 | 0.7241 | 2.413 | 1.000 | 1.031 | measured 2026-12-11, measure_consistent_admission |

The real objects are in the first regime: their share constant over a run
is 0.728 and over the whole stream 0.705
(`benchmarks/rlog-compaction/run-census-2026-12-10.md`). In the second
regime the rule gives up the cells the old rule carried by chance; that is
its purpose, and the share it leaves is the stream-constant share.

**What this does to R6.** R6's `a`, the share of attribute cells admitted
run-form, and the rows of its table (0.728, 0.728, 0.723, 0.588 at m = 1,
2, 4, 8) were measured under `EveryRun`. Under `ConsistentColumns` the
admitted share on that data is not yet measured; it is bounded above by
the old figure and expected near the whole-stream share. Any use of R6's
`a` after this amendment needs the share re-measured under the default
rule, and the effect of this rule on the route's CPU is measured with the
spill change that first calls `gather_runs`.

## Correction (2026-12-11): the run-form measurements correction, what the first run-form stages measured (#3853)

<!-- amendment-applies: sections="Amendment (2026-12-10): the run-space input amendment, the scatter route's writer takes constant cells once per run (#3853)" pointer="run-form measurements correction" -->

The run-space input amendment's R6 set a set-count cap for every run-form
batch and predicted the route's CPU from a model. The first two run-form
stages have been measured, and both parts of R6 change. R1 to R5 and R7
stand: every measurement below published byte-identical output. The
figures marked "before the port" were taken with the build still reading
fragments through the expanding reads and the gather under the per-run
admission rule; those marked "after the port" with both stages in run form
under the consistent columns rule.

**The cap is lifted wherever a batch's runs come from an input block, and
kept for the build's output batches.** R6 states the cap per 8,192 rows of
a batch, and it was sized from output windows. An input block of the
benchmark's shape holds about 610 stream runs in about 5,600 rows, each run
with its own set, so at 256 sets per 8,192 rows the gather refused more
than half of a block's runs and kept the per-run work for the rest. The
spill's cap therefore refuses a set to no run of at least the minimum
length (a block of `n` rows holds at most `n / 4` such runs), in its gather
and in the partition's `RunBatchBuilder` alike; which columns join a run's
set stays the gather's admission rule, by default the consistent columns
rule. Both take the cap of one set per 4
rows (`spill_gather_config` and `RunBatchBuilder::with_set_cap` in
`crates/ravel-maintain/src/rlog/scatter_spill.rs`), so a scratch fragment
may carry up to one set per 4 rows. The build's `RunBatchBuilder`, whose
batches the part cutter hands to the part writers, keeps R6's cap.

| Spill's gather | Run-form share of attribute cells | Spill CPU per input row, against main | Source |
|---|---|---|---|
| R6's cap, 256 sets per 8,192 rows, before the port | 0.316 | 1.107 | benchmarks/rlog-compaction/run-form-spill-2026-12-11.md, aarch64 host |
| every run admitted, before the port | 0.723 | 0.926 | benchmarks/rlog-compaction/run-form-spill-2026-12-11.md, diagnostic arm, aarch64 host |
| every run admitted, before the port | 0.723 | 0.910 | benchmarks/rlog-compaction/run-form-spill-diagnosis-2026-12-11.md, x86_64 host |
| every run admitted, consistent columns rule, after the port | 0.701 | 0.885 | benchmarks/rlog-compaction/run-form-spill-2026-12-11.md, "After the port", x86_64 host |

**The CPU model is withdrawn.** R6's model took its saving from an arm
that deletes the constant cells from the L0 objects. That arm also removes
those cells' page decode, their scratch bytes and their share of every
fragment's column work, and run form keeps all three. Measured against
the model's 0.573 for the route on the real objects:

| Stage | Input and fragment size | CPU per input row, against main | Source |
|---|---|---|---|
| spill | 30 real L0 objects, 27.6 rows per fragment | 0.910 | benchmarks/rlog-compaction/run-form-spill-diagnosis-2026-12-11.md |
| spill | 30 real L0 objects, 138 rows per fragment | 0.816 | benchmarks/rlog-compaction/run-form-spill-diagnosis-2026-12-11.md |
| spill | cluster-shape synthetic, 49.8 rows per fragment | 0.795 | benchmarks/rlog-compaction/run-form-spill-diagnosis-2026-12-11.md |
| spill | cluster-shape synthetic, 797 rows per fragment | 0.726 | benchmarks/rlog-compaction/run-form-spill-diagnosis-2026-12-11.md |
| build, with the spill in run form, before the port | 30 real L0 objects | 0.805 | #3853 comment 7609274662 |
| route, both stages in run form, before the port | 30 real L0 objects | 0.835 | #3853 comment 7609274662 |
| build, after the port | 30 real L0 objects, 27.6 rows per fragment | 0.727 | benchmarks/rlog-compaction/run-form-spill-2026-12-11.md, "After the port" |
| route, after the port | 30 real L0 objects, 27.6 rows per fragment | 0.777 | benchmarks/rlog-compaction/run-form-spill-2026-12-11.md, "After the port" |
| route, after the port | cluster-shape synthetic, 797 rows per fragment | 0.728 | benchmarks/rlog-compaction/run-form-spill-2026-12-11.md, "After the port" |

So run form as built saved about a sixth of the route's CPU on the real
objects before the port and about 0.22 after it, not the 0.427 the model
gave. R6's predicted route cost of 11.1 us/row and task RS-M1's band of
10.5 to 13.3 us/row are withdrawn, and no figure replaces them until one is
measured. The re-plan line of 0.75 was stated for the model's prediction;
the measured 0.835, and 0.777 after the port, are recorded here against it
without a verdict. Of the two readings below that say where the cost was,
the first is now built (the consistent columns amendment) and the second
is not.

**Sets break on chance, not on changing values.** On the real objects a
stream's consecutive runs almost never share a set: 26,583 sets for 29,142
runs. The cause is not a stream attribute that changes. Between
consecutive runs of one stream a value changed at 3 of 34,729 boundaries;
what breaks the sets is 36,624 flips, a column that is constant over one
run and not over the next, spread over ten low-cardinality columns that
vary per row and are constant over a run of about nine rows by chance.
With those ten columns left out of the set a stream has one set
(benchmarks/rlog-compaction/run-form-spill-diagnosis-2026-12-11.md,
Question A). Which columns may join a set is therefore part of the
bound, beside the minimum run length; the consistent columns amendment
above decides the rule. Under it the real objects' spill wrote 12,209 sets
for 13,118 runs over 12,210 fragments, and admitted 0.701 of attribute
cells run-form, the share that amendment left to measure
(benchmarks/rlog-compaction/run-form-spill-2026-12-11.md, "After the
port").

**A fragment has a run-tier cost of its own.** The spill's loss at small
fragments is cost per fragment and column: about 16 to 20 us of run-tier
work per fragment, against the 27 to 138 rows a fragment of the real
objects holds
(benchmarks/rlog-compaction/run-form-spill-diagnosis-2026-12-11.md,
Questions B and C).

**What the window budget counts.** With both stages in run form, the
spill records for each fragment `fragment_cost` of the run-form batch it
pushes: the batch's heap, cell tier and run tier together, plus a source
row ordinal and an order key per row
(`crates/ravel-maintain/src/rlog/scatter_build.rs`). The build holds every
loaded fragment as the `RunLogBatch` the scratch reader returns and never
expands it. It charges each fragment, against the window budget and to its
range worker's tracker alike, the larger of the recorded cost and the same
figure over the batch it read back (`Held::charge`): the reader allocates
its own buffers, so the two heaps can differ. `window_budget_bytes` therefore
counts what a window holds in run form, and the window's tracked decoded
bytes are exactly what it counts. S5 bounds the route's tracked bytes by
`U` through that budget, which the route sizes so that a range worker's
window and parts fit its share of `U` (the #4982 correction), and the
bound holds for that reason, loose by one fragment per window as the
#4982 correction states. A fragment read back that holds more than was
recorded can make its window load fewer fragments than `plan_windows`
replayed; the build follows its charges, not the plan, and goes on unless
a carry passes the budget. The build log counts such fragments
(`fragments_past_recorded`), and every scatter differential fixture
asserts zero. The unit test
`each_fragment_is_charged_the_larger_of_recorded_and_read_back`
(`crates/ravel-maintain/src/rlog/scatter_build.rs`) pins both sides of
the charge: under recorded costs below what every fragment reads back as,
each fragment is charged its cost as read back and the build's windows
outnumber the plan's, and under recorded costs at or above it each is
charged the recorded cost and the plan's windows and carry are the
build's. The test
`scatter_windows_charge_at_most_the_budget_and_one_fragment`
(`crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`)
pins, on three fixtures (F11's long runs with columns absent on odd
inputs, a fixture past R6's set cap, and a high-flip fixture with no
run-form cell), that the tracker's peak for the build equals the most a
window counted and is at most the window budget plus the largest
fragment's charge.

## Amendment (2026-12-11): the scatter default amendment, the route on by default with scratch defaults (#3853)

<!-- amendment-applies: sections="Amendment (2026-12-06): the scatter route amendment, one decode and one encode per row for unkeyed buckets (#4937)|Correction (2026-12-07): the #4963 correction, the scatter route as built|Amendment (2026-12-09): the lz4 scratch amendment, scatter scratch factors with lz4 pieces (#4976)|Amendment (2026-12-10): the measurement knobs amendment, scatter route knobs for the profile binary (#4976)" pointer="scatter default amendment" -->
<!-- amendment-supersedes: phrase="the fourth defaults to D2's 130" pointer="scatter default amendment" -->

Three defaults change, so that a `ravel-server` process that runs the
maintenance loop (`--mode maintain`, or `--mode all` without
`--disable-maintenance`: `Cli::runs_maintenance` in
`services/ravel-server/src/config.rs`) with no scratch flag builds a
many-input logs unit through the scatter route.

**The route is on by default.** `CompactorConfig::rlog_scatter_route`
defaults to `true`. `ravel-server` takes `--maintain-rlog-scatter` and
`--no-maintain-rlog-scatter`, and the later of the two wins.
`ravel-cli maintain` keeps the route off (`build_compactor_config` in
`services/ravel-cli/src/maintain.rs` sets it to `false`), so its cost
report's level split still describes the merge it ran. On a real
shard-hour of the logs benchmark the two-level merge cost 46.25
microseconds of CPU per row and the route 20.52 (issue #3853), and the
route's output is byte-identical to the two-level merge's (the differential
tests in `crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`,
and `benchmarks/rlog-compaction/output-identity-bisect-2026-12-11.md`). S2's
fallback is unchanged: every refusal (`ScatterRefusal::label` in
`crates/ravel-maintain/src/rlog/scatter.rs` names each one) comes before the
route's first segment PUT, gives back the route's scratch, and lets the
two-level merge build the whole unit.

**S6's gates.** S6 set two gates for this default; neither has passed as
written, and this amendment decides to turn the route on without the
second.

- The offline differential is met in part. The route and the merge it
  replaces publish identical bytes on every differential fixture, on the
  600-input synthetic bucket (scatter against two-level) and on 30 real L0
  objects of a logs benchmark (scatter against the single-level merge the
  default ceiling plans for them)
  (`benchmarks/rlog-compaction/output-identity-bisect-2026-12-11.md`). A
  differential over a whole real shard-hour has not been run.
- The four-cycle co-located run has not passed. Co-located runs with the
  route on were made: 13 units, every one built by the route, over about
  five hours at 110,000 lines per second with no dropped lines (#3853
  comment 7485945794); a run at 120,000 lines per second in which every
  unit was built by the route and compaction fell behind by about 15
  minutes per hour (#3853 comments 7498018752 and 7500250238); and a ramp
  with the route on by default in which every unit was built by the route
  (#3853 comment 7536003188). Those runs used images built from side
  branches of this work, not from `main`. Compaction keeping up at 120,000
  lines per second has not been achieved.

The decision: the keep-up score no longer gates this default. It measures
whether the node has enough CPU for ingest and compaction together, which
the route improves and does not decide. The route is on by default because
on a real shard-hour it costs less than half the CPU of the merge it
replaces (20.52 against 46.25 microseconds per row, issue #3853) and
publishes the same bytes on every input it has been compared on, and
because every refusal falls back to the two-level merge and the
record-count conservation gate at publish (`publish_record` in
`crates/ravel-maintain/src/publish.rs`) aborts before the compaction record
is written, so a fault fails toward the two-level merge or toward
publishing nothing. The whole-hour differential remains owed: it is to be
run with the first deployment image that carries this default, and its
result recorded in this ADR. Until then an operator who wants the old path
passes `--no-maintain-rlog-scatter`, and `--no-maintain-scratch-dir` as well
to restore the previous release's behaviour in full (below).

**The route's need is 300 percent.** `rlog_scatter_scratch_need_percent`
defaults to 300 (`DEFAULT_RLOG_SCATTER_SCRATCH_NEED_PERCENT` in
`crates/ravel-maintain/src/config.rs`), from the lz4 scratch amendment's
factors: a real shard-hour spilled 1.62 times its stored bytes with zstd
pieces and is predicted, not re-measured, at 2.3 to 2.6 times with lz4
pieces, and the synthetic bucket spilled 5.213 times at 256 MiB groups.
300 is chosen to admit the real-hour shape with margin and still refuse the
synthetic worst case: a spill that writes past 3 times its stored bytes is
refused as `scratch_need` and the two-level merge builds the unit. (The
real hour has been measured since, at 1.985 to 2.015 times: see the real
shard-hour scratch amendment below.) If a real hour spills more than the
prediction, the cost is the spill work the route
discards before that refusal, not a wrong or missing output. The two-level
merge keeps D2's 130 percent: its `scratch_need_percent` in
`crates/ravel-maintain/src/rlog.rs` does not read the knob (the F10 case of
the differential tests fails when it does).

**A maintenance process has a scratch directory by default, when it can
have one safely.** Without `--maintain-scratch-dir` or
`--no-maintain-scratch-dir`, a process that runs the maintenance loop
resolves `ravel-maintain-scratch-<pid>-<suffix>` under the system temporary
directory (`std::env::temp_dir`, so `TMPDIR` or `/tmp`) as a first
candidate (`Cli::resolve_maintain_scratch_dir_in` in
`services/ravel-server/src/config.rs`), the suffix 64 random bits in 16
lowercase hex digits (`random_suffix` in
`services/ravel-server/src/maintain_scratch.rs`). A configured directory
wins. A process that does not run the loop (`--mode gateway`,
`--mode query`, `--mode all --disable-maintenance`) resolves none, so it
creates no default directory and sweeps no sibling, and has the route off
(the server tests
`startup_establishes_the_default_only_where_the_maintenance_loop_runs` and
`maintain_mode_defaults_to_a_temp_scratch_dir_and_the_scatter_route`). It
refuses at startup each of `--maintain-scratch-dir`,
`--no-maintain-scratch-dir`, `--maintain-scratch-max-bytes`,
`--maintain-rlog-scatter` and `--no-maintain-rlog-scatter`, as it refuses
`--maintain-key-file` and `--background-migrate` (`Cli::validate`; the
server test `scratch_flags_are_refused_where_no_maintenance_loop_runs`). The suffix is in the name so that no
other local user can create the path first and leave the process without
scratch (the server test
`a_directory_at_the_old_predictable_name_does_not_stop_the_process` fails
with the suffix removed). The process id in the name is for an operator
reading the listing; the sweep of rule 5 does not decide by it, because a
restarted container usually runs under the id its previous run had and an
unrelated process can hold a dead owner's id. Two processes on
one host get two directories, and so never meet in D2's `scratch_locked`
refusal, even with one id in two pid namespaces, because a path that exists
is never used (rule 2; the server test
`two_processes_with_one_id_get_two_directories`).
`establish_maintain_scratch` in
`services/ravel-server/src/maintain_scratch.rs` then decides at startup, by
the six rules below; rule 6 also governs the directory after startup.

1. **Best effort.** The temporary directory is shared and may be read-only
   (an operator-rendered pod's root filesystem is), missing or hostile, so
   the default never stops startup. When the candidate cannot be created,
   verified, locked or capped by the rules below, the process logs one
   warning naming the directory and the reason, clears
   `CompactorConfig::scratch_dir` and runs as a process with no scratch
   directory does: a unit that needs scratch is refused under
   `reason="geometry"`. A configured `--maintain-scratch-dir` stays strict:
   `prepare_maintain_scratch_dir` creates it and a failure stops startup.
2. **Private and verified.** The temporary directory must be a directory,
   and one that group or other users may write to must carry the sticky bit,
   so no other user can rename or remove an entry this user owns. The
   candidate is created with mode `0700` by a create call that fails if
   anything exists at the path, and a path that exists is never used,
   whatever it is: the next try takes a fresh suffix
   (`secure_default_scratch_dir`). The directory is created under the name
   with `.staging` appended, which no sweep examines, and takes the default
   name only once rule 3's lock is held, by a rename that fails if anything
   exists at the name (`renameat2` with `RENAME_NOREPLACE`). The new
   directory is opened and must be
   owned by the process's effective uid with no group or other permission
   bits. No step follows a symlink at the path's final component: the
   directory is opened with `O_NOFOLLOW`, the owner lock file inside it is
   opened with `O_NOFOLLOW` through that descriptor, and `remove_dir_all`
   does not follow symlinks.
3. **Owned for the life of the process.** Once verified, and while the
   directory still has its staging name, the process creates
   `ravel-scratch-owner.lock` in it, takes its lock without waiting and holds
   it until it exits or rule 6 replaces the directory (`DefaultScratch`,
   kept by `main` and the maintenance loop). It then renames the directory to
   the default name and checks that the name still names the directory it
   locked (device and inode). A name that exists, a held lock or a removed,
   replaced or moved directory sends it to a fresh name, up to
   `SECURE_ATTEMPTS` (8) names in all, with a 100 ms pause after a held lock
   or a removed, replaced or moved directory; a try that does not secure its
   directory removes its staging directory while that name still names it. This is a separate file from D2's
   `ravel-scratch.lock`, which ravel-maintain takes at the first merge and
   would refuse as `scratch_locked` if the server already held it.
4. **A default cap.** Without `--maintain-scratch-max-bytes`, the default
   directory's cap is half the bytes available to this user on its
   filesystem at startup (`statvfs` `f_bavail` times `f_frsize`, divided by
   2, rounded down), read after the sweep below. The one startup line
   `maintenance: scratch directory resolved` carries the directory, the cap
   (`max_bytes`) and the bytes available it was derived from
   (`available_bytes`). Half leaves the other half of a filesystem the process shares
   with everything else on the host. A half of zero is the best-effort
   warning. A configured directory keeps no cap unless the flag is given.
   The admission still reads the filesystem's free bytes on every unit, so
   the cap bounds the directory and does not replace that check.
5. **A sweep that touches only what this user's dead processes left.** A
   restarted process resolves a new directory, so once its own is secured,
   and only when the default directory is in use, it sweeps the siblings
   under the temporary directory named exactly
   `ravel-maintain-scratch-<pid>-<suffix>` (the id in decimal digits, a dash,
   16 lowercase hex digits, nothing after them; `default_scratch_dir_pid`)
   (`sweep_stale_default_scratch_dirs`). It examines a sibling only through
   a descriptor opened with `O_NOFOLLOW`, and leaves one that is not a real
   directory, and the one directory this process established, compared by
   device and inode, before opening anything inside it; it skips one that
   another user owns. For every other sibling the owner lock decides,
   whatever process id the name carries: the id is no veto either way, so a
   restarted container, which usually runs under the id its previous run
   had, reclaims that run's directory where the temporary directory
   survived the restart, and a dead owner's directory is
   reclaimed when an unrelated live process has taken its id. It opens the
   sibling's owner lock file with `O_NOFOLLOW` and never creates one. It
   removes the sibling only while holding that lock, taken without waiting,
   and only when the path still names the directory it opened; a sibling
   whose lock is held is skipped. A sibling with no owner lock file is
   skipped, never removed: rule 2 gives a directory its default name only
   with the file in it, so such a sibling was not made by this naming. The
   race with a starting process is closed by rules 2 and 3: a starting
   process takes its lock while the directory has its staging name, which
   the sweep never examines, and gives it the default name only after, so
   every directory under a default name either has a live owner holding its
   lock or has none (the server test
   `a_directory_being_secured_is_invisible_to_a_sweep_until_locked` runs a
   sweep between the lock file's creation and its lock, and fails when the
   directory is built under its default name). A process killed between
   creating its staging directory and renaming it leaves that staging
   directory, holding at most an empty lock file, which no sweep removes. An error reading one listing
   entry skips that entry, and one on a sibling skips that sibling. One
   info line reports the count, paths and bytes removed and each sibling
   skipped with its reason (the server test
   `a_restarted_container_reclaims_its_previous_directory`).
6. **Not created again, not trusted once changed.** The server records
   the directory's device, inode and owner on the compactor as an
   established root (`CompactorConfig::established_scratch_root`, a
   `ravel_maintain::EstablishedScratchRoot`); a configured directory has
   none, and keeps D2's create-on-demand. The established directory can
   change under a running process: an age-based temporary-file cleaner
   removing an idle directory is the ordinary cause, and an administrator,
   or another process of this user, can remove, replace or chmod it.
   ravel-maintain does not create an established root, so a removed one is
   not recreated with the process umask at a known path for units to write
   into, and a unit does not write into a directory another user put there
   in the meantime. Before a unit writes anything under it, both the
   two-level merge and the route (`prepare_and_lock_scratch_root` in
   `crates/ravel-maintain/src/rlog.rs`), and again when the unit creates
   its own subdirectory (`ScratchUnit::open`), open the path with
   `O_NOFOLLOW` and require the recorded device and inode, the recorded
   owner and no group or other permission bits
   (`verify_established_root` in `crates/ravel-maintain/src/scratch_root.rs`);
   the subdirectory is created through that descriptor, and the path is
   checked a third time once the unit's scratch store has opened it. One
   window remains, outside ravel-maintain: the store (`ScratchStore::open`
   in `crates/ravel-object-store/src/scratch.rs`) opens the subdirectory by
   path with `create_dir_all`, so a root removed between the unit's
   `mkdirat` and that call is created again, empty, with the process umask;
   the third check then refuses the unit and removes the subdirectory, and
   the empty directory stays until a person removes it (it has no owner
   lock file, so rule 5 skips it). The unit's later writes go by path as
   well; rule 2's temporary-directory requirement is what keeps another
   user from swapping the directory while a unit runs. A missing path, a
   symlink, another directory, or a changed owner or mode refuses the unit
   with `MaintainError::ScratchRootChanged`, counted under
   `ravel_maintain_compaction_refused_total{reason="scratch_root_changed"}`,
   before the first block GET and with nothing written under the path. The
   refusal is not a failure of the pass, and the maintain memo does not hold
   it, so the next pass tries the bucket again. The refusal is recorded on
   the established root, and before each maintenance pass the server reads
   it back (`DefaultScratch::recover`, which the maintenance loop awaits on
   tokio's blocking pool through `recover_off_worker`, so its filesystem
   calls and retry pause never stall an async worker; the server test
   `the_loop_recovers_on_the_blocking_pool`): it establishes a fresh directory by
   rules 2 and 3 under the same temporary directory, makes it the
   established root, holds its owner lock in place of the old one and logs
   one warning naming the old directory, what was found and the new
   directory. The startup cap is kept. One call establishes at most one
   directory, and it runs once per pass, so a process establishes at most
   one fresh directory per pass; a removed directory costs the units that
   needed scratch in the pass that found it. When no fresh directory can be
   established, rule 1 applies: one warning with the reason, and the process
   runs without a scratch directory from then on.

`--no-maintain-scratch-dir` resolves no directory, so no default is created,
capped or swept. With `--no-maintain-rlog-scatter` it restores the previous
release's maintenance behaviour in full; `--no-maintain-rlog-scatter` alone
leaves the two-level merge a scratch directory, the default one when none is
configured. The operator renders `--maintain-scratch-dir` and
`--maintain-scratch-max-bytes` only with `spec.maintain.scratch`, and its
read-only root filesystem leaves an operator-rendered pod without it on the
best-effort warning path, running as before the default existed.

**Invariant check: no durability, no recovery path and no startup depends on
the scratch directory.**

- Nothing durable is read from it. Extents and runs are read only by the
  unit that wrote them, inside one run (S4), and the published state is the
  bucket's immutable L0 objects until the compaction record that names the
  new segments is published.
- Startup does not depend on the default directory (rule 1). The server
  test `an_unusable_temp_dir_starts_without_scratch_and_warns_once` pins a
  missing, a non-directory and a read-only temporary directory to one
  warning and no scratch directory.
- No process's sweep removes a directory a running process holds, and the
  process id in a name decides nothing. The sweep removes only under the
  sibling's owner lock, which its owner takes before the directory has its
  default name and holds to exit or to its replacement under rule 6 (rules
  2, 3 and 5), never opens the lock of the directory its own process
  established, and never follows a symlink or touches another user's
  directory. A restarted process under its previous run's id removes that
  run's directory, whose lock died with it (the server tests
  `a_stale_sibling_named_for_this_process_id_is_removed`,
  `a_stale_sibling_named_for_a_running_id_is_removed`,
  `a_sibling_whose_owner_lock_is_held_survives_whatever_its_id` and
  `this_process_s_own_directory_is_never_swept_by_its_own_sweep`).
- It is wiped of other processes' units. The first merge that uses the
  directory takes the process's lock and removes every unit directory there
  (`lock_scratch_dir` in `crates/ravel-maintain/src/rlog.rs`), and each unit
  removes its own directory when it ends (`ScratchUnit::close`).
- A missing or failing scratch falls back or fails closed, never
  publishes. No configured directory is refused as `no_scratch_dir`
  (`precheck` in `crates/ravel-maintain/src/rlog/scatter.rs`). A configured
  directory removed under a running process is created again before the
  route or the two-level merge locks it (`prepare_and_lock_scratch_root`),
  with `create_dir_all` and the process umask, as D2 has it. The default
  directory is not created again by a unit (rule 6, with its one stated
  window): a unit that finds it missing,
  replaced, a symlink or opened to other users is refused under
  `scratch_root_changed` with nothing written under the path (the
  ravel-maintain tests
  `a_removed_established_root_is_refused_and_not_recreated`,
  `a_replaced_established_root_is_refused_and_left_untouched` and
  `a_symlinked_established_root_is_refused`), and the next pass runs with a
  fresh directory (the server e2e test
  `a_removed_default_scratch_dir_costs_one_refused_unit`). Too little free
  space at admission is `scratch_headroom`, and a write past the need or
  past the cap is `scratch_need` or `scratch_cap`; each falls back to the
  two-level merge. A scratch I/O error, a directory another process holds
  and a changed default directory are not refusals of the route: the run
  fails, or the unit is counted under `scratch_locked` or
  `scratch_root_changed`, before any compaction record is published, and a
  later pass tries the bucket again from its L0 objects.

## Amendment (2026-12-12): the route lifetime model amendment, the scatter route's lifetime check prices the route (#3853)

<!-- amendment-applies: sections="Correction (2026-12-07): the #4982 correction, the scatter route's workers fit the ceiling" pointer="route lifetime model amendment" -->
<!-- amendment-supersedes: phrase="the estimate of issue #4927 at those counts" pointer="route lifetime model amendment" -->

The #4982 correction's after-plan estimate priced a route run with the
two-level merge's model of issue #4927 (`estimate_unit_levels_secs`):
`rows x 28.2 / min(W1 x 0.9, share) + rows x 29.8 / min(W2 x 0.9, share)`
core-microseconds, with the route's spill and range worker counts in place
of `W1` and `W2`. At 2 and 2 workers on a share of 2 that is 32.22
microseconds per row. The route is a different algorithm and runs faster
than that model says, so the check refused units the route would finish.
On an n2d-standard-8 holding compaction to 2 cores while it ingested
120,000 log lines/s, `ravel-server` refused shard 2's unit of 108,515,090
rows with an estimated finish of 3,609,615 ms and shard 1's unit of
109,822,045 rows with one of 3,650,131 ms (3,538.710 s remaining plus
111.4 s elapsed), against a lifetime of 3,600,000 ms. The two-level merge's
own after-plan check then abandoned each run, and each unit was planned,
read and refused again on every pass.

**Decision.** The route's after-plan check prices the route with its own
model (`estimate_route_secs` and `route_estimate_past_lifetime` in
`crates/ravel-maintain/src/compact.rs`), the remaining seconds of its spill
and build after its plan:

`rows x 13.1 / min(Ws, share) + rows x 7.6 / min(Wr, share)`
microseconds (for a unit under the unit CPU budget, and for no other, the
idle cores amendment below prices the build as `rows x 20.1 / share`
instead), with `Ws`
and `Wr` the spill and range worker counts and each
divisor at least 1. (Under the low-priority amendment below a unit's `Ws`
can pass its share; `min(Ws, share)` then prices the spill at the share, so
the extra workers change no figure this check computes.) The constants
(`ROUTE_MODEL_SPILL_WORKER_US_PER_ROW`, `ROUTE_MODEL_BUILD_WORKER_US_PER_ROW`)
are worker-microseconds per input row, wall seconds times workers over
rows, so the two-level model's 0.9 busy cores per worker does not apply.
Each is the upper end of five route units, rounded up to one decimal. The
units ran on the same node, cores and load as the refusals above, each at
2 spill workers and 2 range workers on a share of 2; the plan ends at the
`rlog merge read mode` line, where the check runs, the spill at `scatter
spill wrote the unit's rows to scratch` and the build at `scatter route
built the unit`:

| rows | inputs | plan s | spill s | build s | spill worker-us per row | build worker-us per row | source |
|---|---|---|---|---|---|---|---|
| 61,378,050 | 5,470 | 57.7 | 388.6 | 223.0 | 12.66 | 7.27 | issue #3853 comment 7658540811, measured 2026-12-12 |
| 62,922,314 | 5,641 | 58.9 | 409.2 | 237.4 | 13.01 | 7.55 | issue #3853 comment 7658540811, measured 2026-12-12 |
| 63,889,905 | 5,710 | 61.6 | 415.9 | 238.8 | 13.02 | 7.47 | issue #3853 comment 7658540811, measured 2026-12-12 |
| 63,117,280 | 5,594 | 59.4 | 407.0 | 233.7 | 12.90 | 7.41 | issue #3853 comment 7658540811, measured 2026-12-12 |
| 105,493,203 | 9,379 | 93.9 | 669.5 | 383.5 | 12.69 | 7.27 | issue #3853 comment 7658540811, measured 2026-12-12 |

The per-row figures are wall seconds times 2 workers over rows, not
measured CPU. The model predicts the five units' spill plus build at 635.3
s to 1,091.9 s, and they measured 0.96 to 0.99 of it. It gives shard 1's
109,822,045 row unit 1,136.658 s after its plan, so 112 s into its run the
route's check no longer refuses it; 338,000,000 rows at the same counts and
elapsed time are refused with a finish of 3,610,300 ms. Worker counts other
than 2 and a node with no ingest load are predicted, not measured. (The
five units ran before the spill read its inputs ahead, so the spill
constant is predicted to be conservative since; see the spill read-ahead
amendment below.)

**Unchanged.** The check keeps the #4982 correction's shape: it runs once
the worker counts are sized and before scratch is reserved, refuses only
with unit admission on, records no abandon on the run's deadline and
counts nothing, so after a refusal the two-level merge's own
`estimate_after_plan` check decides at its own worker counts. That check,
admission's unit price and `estimate_unit_wall_secs` keep the two-level
model, and admission prices a unit with it whether or not the route will
build the unit. (Since the route price amendment below, admission prices
the one-unit grant of a unit that can take the route with this amendment's
route model when the unit is planned under a limited share plan.) The
in-run deadline checks, `between_levels` and
`before_part_put`, compare the clock against the lifetime and use no
estimate.

## Amendment (2026-12-11): the CPU share amendment, compaction yields cores to ingest in the default mode (#3853)

<!-- amendment-applies: sections="D4. Parallel groups|Amendment (2026-11-08): the unit's core share is stated, not inferred (#3934)" pointer="CPU share amendment" -->

D4 and the core share amendment divide all usable cores among the units a
process runs at once. Since `--mode all`, the default, runs the maintenance
loop (#5046), that process's units compete with ingest on the same cores.

**Why.** A benchmark of an image with that default on one node with 8 vCPU,
ingest ramping from 10,000 to 180,000 log lines per second, showed that
whenever compaction units ran they took the CPU ingest needed. Compaction
ran at the default unit concurrency of 4 with cores derived from the whole
machine, so units used up to all 8 threads. At the 110,000 step the stored
rate fell to 98,000, and 8.5 million lines were dropped over the run;
between units ingest tracked its target up to 160,000 with none dropped.

**The share.** A process that ingests and runs the maintenance loop
(`--mode all` without `--disable-maintenance`), with unit admission on,
installs a CPU share policy on its unit pacing. While it ingests, its units together may use
`--maintain-cpu-share` of the usable cores, a fraction from 0.1 to 1,
default 0.25 (0.375 since the default share amendment below),
rounded up to whole cores and at least 1
(`ravel_maintain::cpu_share::share_cores`): 2 of 8, 4 of 16, 1 of 4. The usable
cores are the host's available parallelism, as before. A plan below the
whole machine bounds two things:

- The cores `CompactorConfig::unit_core_share` divides. That bounds every
  derivation that reads the core share: D4's `W1`, the range workers
  amendment's `W2` and its level-2 encode builders, and the scatter route's
  spill decode workers, range workers and encode tasks per range worker.
  (Under the low-priority amendment below, the spill decode workers of a
  unit on the low-priority pool are bounded by the physical cores plus one
  instead; its range workers and encode tasks are still bounded here.)
- How many units run at once: admission admits at most as many logs and
  audit units as the share has cores, and the server's per-tenant fan-out
  starts at most that many `(signal, shard)` units, both never more than
  `--maintain-unit-concurrency`. A unit needs at least one core of the
  share.

A share of 1.0 is not a limited plan and derives exactly what no share
derives. `--mode maintain` installs no policy and keeps the whole machine,
since it ingests nothing.

**The share needs admission.** Only admission prices a unit, and only
admission widens a unit the share would hold below the cores its lifetime
needs. Without it the share would still bound a unit's cores, and the
deadline checks, which stay on, would abandon a unit too large for those
cores on every tick of a node that never goes idle. So with
`--no-maintain-unit-admission` the server installs no share policy and logs
one warn line, `maintenance CPU share is off because unit admission is
off`, and an explicit `--maintain-cpu-share` below 1.0 together with
`--no-maintain-unit-admission` is refused at startup with an error naming
both flags.

**Why a quarter.** The node in the benchmark lost ingest whenever units
ran on all 8 cores, and kept up between them, so ingest at its peak needs
most of the machine. A quarter leaves three quarters to ingest and queries,
rounding up keeps at least one core for compaction on any host so the
backlog still moves, and on 8 cores it gives the units two cores: two units
at a time on one core each, or one alone on two. Only the quarter was measured; no
other fraction was. (The default share amendment below measures three
eighths beside the quarter and moves the default there.)

**Idle widening.** Every call to the process-wide in-flight ingest limit,
admitted or shed, records the time of an ingest request: each OTLP HTTP,
OTLP gRPC and Remote Write request and each OTAP batch. A process counts its
own startup as one. Idle is the wall-clock time since the latest. A unit is
planned once, when it starts: with idle at least
`--maintain-ingest-idle-secs` (default 60) it gets the whole machine,
otherwise the share. The plan is a value on the unit's own run config, so a
running unit keeps the share it was planned under; a change in ingest
activity reaches only units planned after it. A fan-out takes its bound when
it starts. `--maintain-ingest-idle-secs 0` is refused at startup, since every
unit would then be planned on the whole machine while ingest runs;
`--maintain-cpu-share 1.0` is the way to turn the share off.

**Deadline widening.** The share is a ceiling that a unit's deadline can
raise, by the least amount that meets it. When admission finds no grant on
the share's cores at which a logs or audit unit planned under the share fits
its limit (by default 0.6 of the lifetime, 2,160 s), and no other admitted
unit is running, it searches upward from one core above the share to the
usable cores for the smallest count at which a lone unit (`k = 1`, the whole
merge budget) fits, and plans the unit there with reason
`deadline_widening`. A unit that fits at no count up to the whole machine
and cannot take the scatter route is force-admitted on the whole machine,
the path it took before this amendment, with the grant and cores it got
then. Without widening, a unit that fits
only above the share would be force-admitted on the share, and one whose
estimate there also passes the lifetime, when it merges in two levels,
stopped by the after-plan estimate check on every tick of a node that never
goes idle: the share lowers the size at which a unit joins that class by the
core ratio. Widening straight to the whole machine would bring back the
ingest loss the share removes. (Since the route-first amendment below, a
unit that can take the scatter route is held on the share instead, and
only a unit that cannot take it is widened.)

**The share route.** A unit that fits at no count up to the whole machine
but can take the scatter route is force-admitted alone on the share's
cores, at `k = 1` with the whole merge budget, with reason `share_route`.
"Can take the route" means two things at admission. The route is available
under the process's configuration, which is one predicate
(`rlog::scatter_route_available`): the compactor's `rlog_scatter_route`
switch, and the configuration half of the route's first check (a scratch
directory, the stored-size target not below the memory split target, range
cutting on, as compaction always runs it), shared as one function with
that check. And the bucket's learned state holds neither of the two records
below. The predicate covers nothing about the unit. The merge calls the
route only for a unit whose geometry D0 refuses, the unit bound for the
two-level merge, and the route's own checks run there, at merge time, among
them an input's sort descriptor, the sizing of its workers under the unit's
ceiling, its lifetime estimate and its scratch need. So a `share_route`
unit is not always built by the route. One whose geometry merges in one
level runs that merge on the share's cores, and the route is not called.
One the route refuses goes to the two-level merge on those cores.

Two records on the bucket's learned state keep such a unit from being held
on the share attempt after attempt (the route price amendment below adds a
third, for a run admitted on the route model's price). Every refusal the
route returns is
recorded (`route_refused`), since each sends the whole unit to the
two-level merge on the share's cores. The first lifetime abandon of a run
planned `share_route` is recorded too (`share_route_abandoned`), at
whichever check stops it: an in-merge deadline check
(`check_run_deadline`: the route's check after its spill, the two-level
merge's check between its levels, and the check before a part PUT in the
route's build and in either merge), the two-level merge's after-plan
estimate check, or publish's lifetime check. A run planned with any other
reason records no abandon (since the route price amendment below, a run
admitted on the route model's price and planned `share` records one of its
own, `route_priced_abandoned`). Admission prices a bucket with either record as
a unit that cannot take the route: deadline widening, and the whole machine
when no count fits. Without the first record, a unit the route keeps
refusing would be held on the share and stopped after the two-level merge's
plan on every tick. Without the second, a unit the lifetime abandoned on
the share's cores was priced with the same inputs on its next attempt and
planned `share_route` on the same cores again, where the lifetime could
abandon it again, attempt after attempt on a node that does not go idle.
Nothing clears either record, a publish included:
each lasts as long as the bucket's learned state, which the process keeps
in memory for 256 buckets, dropping the one added first. A unit the route
builds needs no record. (Pinned by the ravel-maintain tests
`f1_share_route_abandoned_after_the_spill_is_widened_next`,
`a_share_route_unit_abandoned_in_a_one_level_merge_is_widened_next`,
`a_share_route_unit_abandoned_at_publish_is_widened_next`,
`a_share_route_unit_stopped_by_the_after_plan_estimate_is_widened_next`,
`a_lifetime_abandon_of_a_share_run_records_nothing` and
`a_share_route_abandon_is_kept_until_the_bucket_is_forgotten`.)

The scatter default amendment turns the route on in a `ravel-server`
process that runs the maintenance loop and gives it a scratch directory by
default, so there a unit that fits at no count takes this path. It takes
the path without the route under `--no-maintain-rlog-scatter`, with no
scratch directory (`--no-maintain-scratch-dir`, or a default directory that
could not be established), and in `ravel-cli maintain`, which keeps the
route off.

A widened unit and a `share_route` unit run alone. Each is admitted only
when no admitted unit runs, holds the whole merge budget, and is marked
exclusive by admission, so every logs or audit unit that asks while it runs
is deferred with `no_slots`, even where the budget it leaves would cover
that unit's grant. A `share_route` unit already uses all of the share's
cores, so a unit beside it would pass the share. Units outside admission
(metrics and spans compaction, sweeps) run beside it within the fan-out's
bound, as beside any unit.

The route's lifetime check (`route_estimate_past_lifetime`) is the one the
route lifetime model amendment decides: it prices the route's spill and
build with that amendment's route model at the route's worker counts. On a
share of 2 with a budget that does not hold them lower those are 2 spill
and 2 range workers (the ravel-maintain test
`route_plan_sizes_from_the_cpu_share`; a unit on the low-priority pool of
the low-priority amendment below can run more spill workers, which the
model's `min(Ws, share)` prices the same), 10.35 microseconds per row (16.6
for a unit under the unit CPU budget, which the idle cores amendment below
prices with a second model; this paragraph's figures are those with the
budget off). With no
time elapsed before the check, 108,000,000 rows finish at 1,117.8 s and
117,000,000 rows at 1,210.95 s, inside the 3,600 s lifetime, and the route
proceeds; 348,000,000 rows finish at 3,601.8 s and the route refuses them.
At a share of 2 it refuses from 347,826,087 rows (pinned by the
ravel-maintain test
`route_lifetime_check_at_the_share_for_the_benchmark_units`). The history
behind that amendment: on a share of 2 of 8 cores the check it replaced,
which priced the route with the two-level model, refused two units of about
108.5 million and 109.8 million rows as `estimate_over_lifetime` while the
route built a unit of about 105.5 million rows in 1,147 s (measured
2026-12-12, issue #3853 comment 7658540811). So the route builds a unit
planned `share_route` only when this check passes. When it refuses, the
refusal is recorded and the bucket's next attempt is planned without the
route, which is the intended outcome for a unit the route's estimate says
cannot finish on the share.

An hour of 120,000 log lines/s is 432,000,000 rows, four units of
108,000,000 rows when four shards hold it evenly. The route's check admits
such a unit on a share of 2, as above. The five units of the route lifetime
model amendment's table were built on the share's 2 cores under that ingest
rate at 89,188 to 91,981 rows/s, rows over their plan, spill and build
seconds, about 90,000 rows/s (measured 2026-12-12, issue #3853 comment
7658540811). At 90,000 rows/s a 108,000,000 row unit takes 1,200 s, and
four of them, built one at a time as `share_route` units are, take 4,800 s,
longer than the hour they arrive in (arithmetic on the measured rate; no
run has measured that backlog). That is an input to the choice of the
share's default, and this amendment does not change it. (The default share
amendment below measures the backlog at 2 and at 3 of 8 cores and changes
the default.)

On 8 cores at the default share (0.25 here, 2 cores; see the default share
amendment below), a unit of run D's shape (117,000,000 rows)
with its stream estimate known is predicted at 3,870.6 s alone on the
share's 2 cores, 2,614.0 s on 3 and 1,985.6 s on 4, and is planned on 4
(predicted, pinned by the ravel-maintain test
`deadline_widening_plans_run_d_at_the_least_cores_that_fit`; since the
route-first amendment below, only when it cannot take the scatter route,
and on the share's 2 cores with reason `share_route` when it can; since the
route price amendment below, with reason `share` when it can, its one-unit
grant being priced at 1,210.95 s there). Admission
prices level 2 at one worker until an earlier attempt of the bucket has
measured its stream estimate, and at that price the same unit fits at no
count (5,807.6 s on 2, 4,432.9 s on 8). Its first attempt runs on the whole
machine when it cannot take the route, and on the share's 2 cores with
reason `share_route` when it can (pinned by the ravel-maintain tests
`without_the_route_a_unit_that_fits_nowhere_takes_the_whole_machine` and
`share_route_holds_a_first_attempt_on_the_share_when_no_count_fits`). (Since
the route price amendment below, a first attempt that can take the route is
priced at 1,210.95 s on the share's 2 cores by the route model, fits, and is
planned `share` there; the second test plans a larger unit.) When
the merge calls the route for it there, the route's lifetime check does not
refuse 117,000,000 rows with no time elapsed (1,210.95 s, above; 1,942.2 s
for a unit under the unit CPU budget, the idle cores amendment below), so the
route builds the unit on those 2 cores when its other checks pass too.
After a route refusal, or after a lifetime abandon of the
`share_route` run, its next attempt runs on the whole machine
(`a_route_refusal_prices_the_next_attempt_without_the_route`,
`a_share_route_abandon_is_kept_until_the_bucket_is_forgotten`).
`ravel_maintain_compaction_deadline_widened_total` counts the units planned
`deadline_widening`, one per admitted attempt. A `share_route` unit is not
counted; an attempt of its bucket planned `deadline_widening` after a
recorded route refusal or `share_route` abandon is counted. Each
widened unit's plan line carries `share_cores`, `share_estimate_secs`,
`widened_estimate_secs` and `deadline_fits` beside the chosen
`cpu_share_cores`.

**Logs.** Each unit that runs logs `compaction unit planned under a CPU
share` with `cpu_share_reason` (`share`, `idle_widening`, `maintain_mode`,
`deadline_widening` or `share_route`), `cpu_share_cores`, `usable_cores`,
`unit_concurrency` and `unit_core_share`. The two-level and scatter plan
lines carry the reason and the share's cores.

**Measured effect**, same node and ramp:

| Build | Compaction cores while ingesting | First ingest target the stored rate fell short of | Source |
|---|---|---|---|
| before this amendment | all 8, at unit concurrency 4 | about 110,000 lines per second (98,000 stored, 8.5 million lines dropped) | measured 2026-12-09, issue #3853 |
| an earlier build of this amendment, default share, every unit held to the share | 2 of 8 | about 135,000 lines per second | measured 2026-12-10, issue #3853 |
| this amendment, `--maintain-cpu-share 1.0` | all 8 | about 110,000 lines per second, as before | predicted |

The 135,000 figure was measured on a build that held every unit to the
share's 2 cores, a unit that fit at no core count included. This amendment
holds a unit there when it fits at the share, or when it fits at no count
and can take the scatter route. A unit that fits only above the share runs
past it, as does one that fits at no count and cannot take the route, and
ingest competes with that unit for the extra cores while it runs. No run
has measured ingest against deadline widening. (The route-first amendment
below records the run that did.)

**Consequences.** Compaction in a default-mode process is slower while it
ingests, and its backlog drains mostly in idle periods (written for the
0.25 default; the default share amendment below has the measured hours at
both shares). A unit's admission
estimate is priced at its share of the share's cores, so a large unit is
more often admitted alone at k = 1. One that fits at no grant on the share
is widened to the least cores at which it fits (only when it cannot take
the scatter route, since the route-first amendment below). Only one that fits at no
count up to the whole machine is admitted with an estimate past the limit:
on the share's cores when it can take the scatter route, else on the whole
machine. (Since the route-first amendment below, a unit that can take the
scatter route is admitted on the share's cores past the limit whether or
not a higher count fits. Since the route price amendment below, such a unit
is past the limit only when the route model's price of its one-unit grant
is.) The deadline checks end it if it overruns the lifetime, as before
(predicted, not measured), and a `share_route` unit they end is planned
without the route on its next attempt. Not bounded by the share: worker counts set by flag, encode
tasks multiplied across range workers, the one closed part a level-2 worker
encodes while its next fills, and the read CPU gate, whose permits queries
share and which is sized at startup; units run on the runtime threads
ingest uses, so the share bounds how much work is started, not which
threads run it. (Under the low-priority amendment below, the steps the unit
CPU budget counts, of a scatter route unit held on the share, run on the
maintenance CPU pool's threads instead, and its part encodes and read-backs
take no read gate permit.)

## Amendment (2026-12-13): the unit cost report amendment, each server unit logs its store cost and request latency (#3853)

<!-- amendment-applies: sections="D6. Counters and bands" pointer="unit cost report amendment" -->

D6 put the merge's counters in a per-unit report built on the request
ledger. Until this amendment only `ravel-cli` logged that report:
`ravel-server` installed no ledger, so a unit's store cost was not in its
log.

**Why.** On a node with 8 vCPU ingesting 120,000 log lines per second,
scatter route units whose inputs an earlier attempt had already read spilled
about 35% faster, about 40 to 50 ms of worker time per input, at lower CPU
(measured, issue #3853 comment 7677072593). The server logged no per-unit
store cost, so the difference could not be attributed to store requests, to
their latency, or to neither.

**Decision.**

1. One ledger per unit run. The compaction driver counts each run into the
   ledger its caller installed, or into one it makes for that run. The
   server's shared compactor configuration is not changed, and units that
   run at the same time do not share a ledger. The run's ledger counts from
   the bucket listing on, so the listing, the commit-record reads, the floor
   read and the claim are in it.
2. The server reports per unit. `CompactorConfig::unit_request_report`, off
   by default, is set by `ravel-server`. With it on and no ledger installed,
   a run whose merge started logs the report once when it ends, whatever the
   merge returned. A visit that stops before the merge logs nothing. A run
   with an installed ledger reports on every outcome, as `ravel-cli` runs
   did before.
3. Latency per phase. The ledger keeps, per phase, the count of timed
   requests, the sum of their durations and the longest one, in nanoseconds.
   A duration is a call-site duration on the tokio clock: from the compactor
   issuing the request to the compactor observing its result, including time
   the request's future was not polled. It is not the store's own latency,
   which `ravel-object-store` measures around the store call. The claim
   protocol issues up to three requests inside one `ravel-fleet` call, so
   the `coordinate` phase times a claim call as one span.
4. Two lines. `compaction store requests by phase` keeps its fields and
   gains `bucket`, the bucket's commit prefix. A second line, `compaction
   store request latency by phase`, carries `bucket`, `signal`, `shard`,
   `ingest_hour_bucket`, `outcome` and, for each of the phases `list`,
   `record_read`, `catalog_read`, `block_read`, `part_put`, `publish`,
   `coordinate` and `floor_read`, `<phase>_timed_requests`,
   `<phase>_latency_ns_sum` and `<phase>_latency_ns_max`.

**Consequences.** The latency figures are a separate report
(`RunLatencyReport`), not fields of `RunRequestReport`. A compaction run now
has a ledger from its bucket listing on, whether or not one was installed,
so each of its store requests reads the clock twice and updates three
atomics beyond the one or two it updated before. A claim call does that once
for the up to three requests it issues. Code that runs outside a
compaction run with no ledger installed, such as the erasure rewrite, starts
no request timer. The two lines do not by themselves explain the 35%
difference: they give each unit's request count, wire bytes and call-site
latency per phase, which a comparison of a first attempt with a repeated
one needs. No run has made that comparison yet.

## Amendment (2026-12-13): the spill read-ahead amendment, a spill worker fetches its group's next inputs while it decodes (#3853)

<!-- amendment-applies: sections="Amendment (2026-12-06): the scatter route amendment, one decode and one encode per row for unkeyed buckets (#4937)|Correction (2026-12-07): the #4982 correction, the scatter route's workers fit the ceiling|Amendment (2026-12-12): the route lifetime model amendment, the scatter route's lifetime check prices the route (#3853)" pointer="spill read-ahead amendment" -->
<!-- amendment-supersedes: phrase="the input reads in prefetch" pointer="spill read-ahead amendment" -->

S5 counts "the input reads in prefetch" in both of its figures, and the
#4982 correction sizes the spill's workers by decoded bytes alone. Neither
described the spill as #4963 built it. A spill worker took one input at a
time: it awaited the input's row group GETs, up to `input_read_concurrency`
of them in flight, then awaited the input's decode, and issued nothing
meanwhile. With one row group per input that is one GET in flight per worker
while it fetches and none while it decodes. No input's fetch began before
the input before it had been decoded. The first test named under Tests
below, run against that worker, finds one GET held where it expects four.

**Why.** On a node with 8 vCPU ingesting 120,000 log lines per second,
route units whose inputs an earlier attempt had already read spilled about
35% faster, about 40 to 50 ms of worker time per input, at lower CPU (the
unit cost report amendment above; issue #3853 comment 7677072593). A worker that waits for each input's fetch before it decodes
it cannot overlap the two, whatever the fetch costs.

**Decision.** `crates/ravel-maintain/src/rlog/scatter_spill.rs`:

1. **The window.** Inside the group it holds, a spill worker keeps a window
   of the inputs after the one it is decoding, in canonical order, with
   their row group GETs issued. The first input of a group is fetched with
   nothing to decode. (No longer always: the spill carry amendment below
   has a worker claim its next group early and fetch that input ahead.)
   The workers claim groups from one shared counter, so
   a worker does not know its next group while it works on one, and that
   group's inputs are not counted in this group's memory. The window does
   not reach past its group.
2. **One poll loop.** The worker polls the decode's join handle and the
   window's GETs together. A stream buffered on the worker's own task
   advances only when the worker polls it, so GETs issued ahead through one
   would not progress while the worker awaited the decode.
3. **The request cap.** A worker has at most `input_read_concurrency` GETs
   in flight, the current input's included. That is the count the claim
   renewal spacing (`lease_renewal_spacing` in
   `crates/ravel-maintain/src/rlog.rs`) allows for between two checkpoints,
   so that derivation stands as written. The core share is not a term.
4. **The byte rule.** Read-ahead reserves nothing. An input's fetched bytes
   (its row groups' catalog lengths, summed) are charged to the tracker's
   fetched term when the input enters the window, set to the landed length
   as each row group lands, and released as that row group's blocks are
   gathered, or when the window is dropped. Input `j` enters the window
   ahead of the current input only while `raw(j) <= estimate(j)` and
   `ahead_raw + raw(j) <= ahead_estimate + estimate(j)`, where `estimate`
   is the input's group price (its blocks' decoded ceilings) and the
   `ahead` terms sum over the inputs already ahead. The group plan counts
   every input of the group at its estimate against the group memory `G`,
   and an input ahead has decoded nothing, so its fetched bytes take room
   the plan already counts. The first condition is stricter than the sum
   alone: inputs leave the front of the window one at a time, and an input
   over its estimate admitted on an earlier input's slack would outlast
   it. The spill's sizing, `W` and `G`, is unchanged. A smaller `U` gives a
   smaller `G`, shorter groups and a shorter window, down to none for a
   group of one input. An input over its estimate is fetched once it is the
   current input. Nothing is refused. (The spill carry amendment below
   keeps `W` and `G` and cuts the groups at `G` less the largest input's
   fetched bytes.)
5. **A stopped worker.** A worker checks the level's stop token and the
   spill's first error before it hands each input to its decode, as well as
   before each group. A worker that stops or fails inside a group drops its
   window first: the GETs in flight are dropped unfinished, the row groups
   landed and not yet decoded are freed, and the window's charge guard
   releases what it had charged. It then waits for a decode still running,
   so the worker's writer is removed on the blocking pool as before. The
   run's deadline is still checked after the spill (`between_levels`), not
   inside it.
6. **Figures.** The `scatter spill wrote the unit's rows to scratch` line
   gains `spill_wall_ns`, `fetch_wait_ns` (the time the workers waited for
   a GET with no decode of their own running, summed over the workers),
   `read_ahead_inputs_max` and `read_ahead_bytes_peak` (the most inputs,
   and the most fetched bytes, one worker had ahead of its current input).
   Both times are on the tokio clock. The `scatter route built the unit`
   line repeats them, the wait as `spill_fetch_wait_ns`.
7. **The route model.** `ROUTE_MODEL_SPILL_WORKER_US_PER_ROW` stays 13.1.
   It was measured without read-ahead, so the route's after-plan estimate
   is predicted to be conservative for the spill by whatever wait the
   window removes. It is recalibrated from a run, not from the prediction
   below.

**Predicted effect.** No run has measured the window yet.

| figure | value | source |
|---|---|---|
| worker time per input a repeated attempt saved | 40 to 50 ms | issue #3853 comment 7677072593 |
| rows per input, five route units | 11,154 to 11,283, taken as 11,200 | rows over inputs in the route lifetime model amendment's table; issue #3853 comment 7658540811, measured 2026-12-12 |
| spill worker time per row, the same units | 12.66 to 13.02 microseconds, taken as 13.0 | the same table; issue #3853 comment 7658540811, measured 2026-12-12 |
| spill worker time per input | 145.6 ms | 11,200 rows at 13.0 microseconds, from the two rows above; comment 7658540811 |
| spill worker time per row with 40 to 50 ms removed from every input | 8.5 to 9.4 microseconds | predicted: `(145.6 - 50) / 11,200` and `(145.6 - 40) / 11,200` |
| inputs per group at the measured shape | about 6 | predicted; `inputs` over `groups` on a unit's spill line is the check |
| spill worker time per row when one input in 6 keeps its wait | 9.3 to 10.0 microseconds | predicted: five sixths of 40 to 50 ms removed, `(145.6 - 41.7) / 11,200` and `(145.6 - 33.3) / 11,200` |

(The group length is at the 256 MiB default of that time; groups are longer
since the group memory amendment below.)

Both per-row predictions assume the 40 to 50 ms is time a worker waited
for a fetch. The measurement does not say so. `fetch_wait_ns` on a unit's
spill line is the figure that would.

**Unchanged.** The spill issues the same GETs, one per row group holding a
candidate block, each once, for the same bytes. The cap on GETs in flight,
the core share, `W`, `G`, the scratch need and the route model's constants
are as they were, and the route publishes the same bytes. What can rise is
a worker's tracked peak: the fetched bytes of its group's later inputs are
now held while the earlier ones decode, where before they had not been
fetched yet. Each enters the window at no more than its own estimate.

**Tests.** In `crates/ravel-maintain/src/rlog/scatter_spill.rs`:

- `a_worker_reads_the_next_inputs_ahead_while_it_decodes`: hold gates on
  the store's GETs, one worker, 10 one-row-group inputs in one group,
  `input_read_concurrency` 4. Four GETs are held before any is released,
  four again after each release while an input is left to issue, their
  keys in canonical order, 10 GETs in all, and the rows and fragments equal
  those of the same group spilled with nothing read ahead.
- `fetches_of_a_group_overlap_on_the_clock`: each GET takes a fixed delay
  on a paused clock. The spill's wall time and its workers' fetch wait are
  exactly 3 delays at 4 GETs in flight, 1 at 32 and 10 at 1.
- `the_request_cap_spans_the_inputs_of_a_window`: 41 inputs of 120 row
  groups in one group at 3 GETs in flight, each GET a fixed delay on a
  paused clock. The store sees at most 3 in flight, each row group is
  fetched once and the spill takes exactly 40 delays.
- `the_group_share_bounds_the_inputs_read_ahead`: the group memory pinned
  at 4, 2 and 1 inputs' estimates gives `read_ahead_inputs_max` of 3, 1
  and 0.
- `an_input_is_admitted_ahead_within_its_estimate` and
  `an_input_over_its_estimate_waits_for_its_turn`: the byte rule as a
  table, and an input priced one byte under its fetched bytes, which is
  not fetched ahead and holds back the inputs behind it.
- `a_stop_between_inputs_drops_the_window_and_its_charges`: the level's
  stop token set with four GETs in flight. The tracker's live terms return
  to zero, the three GETs still gated never reach the store and no further
  GET is issued.

In `crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`,
`f1_scatter_reads_a_whole_group_ahead_and_publishes_the_two_level_bytes`:
60 inputs in one group with 59 ahead publish the two-level merge's
objects, with one block read per input.

## Amendment (2026-12-14): the default share amendment, the default CPU share is 3 of 8 cores (#3853)

<!-- amendment-applies: sections="Amendment (2026-12-11): the CPU share amendment, compaction yields cores to ingest in the default mode (#3853)" pointer="default share amendment" -->
<!-- amendment-supersedes: phrase="default 0.25" pointer="default share amendment" -->
<!-- amendment-supersedes: phrase="Only the quarter was measured" pointer="default share amendment" -->

The CPU share amendment set the default of `--maintain-cpu-share` to a
quarter, 2 of 8 cores, with the quarter the one fraction measured. It
recorded one input to the choice of the default and did not act on it: its
arithmetic said an hour of 120,000 log lines/s takes longer than an hour to
compact on 2 cores, and no run had measured that backlog.

**Decision.** The default of `--maintain-cpu-share` is 0.375
(`ravel_maintain::cpu_share::DEFAULT_MAINTAIN_CPU_SHARE`), 3 of 8 cores.
The rest of the CPU share amendment stands as written: the rounding, the two
things a limited plan bounds, idle widening, deadline widening, the share
route and the share's need for unit admission. `--maintain-cpu-share 0.25`
gives the share that was the default.

**Why: the measurement.** Two n2d-standard-8 nodes ran in parallel on `main`
at 54acb48bd. Each ingested 120,000 log lines/s into GCS for 7 hours with
buffered acknowledgements, on its own empty bucket. One ran the default
share of the time, 2 of 8 cores, and the other `--maintain-cpu-share 0.375`,
3 of 8 (measured 2026-12-14, issue #3853 comment 7691181615). A full hour at
that rate is about 432 million rows.

| Figure | Band at 2 of 8 cores | Band at 3 of 8 cores | Source |
|---|---|---|---|
| Wall time to compact one full hour | 3,587 to 3,668 s | 2,977 to 3,044 s | measured 2026-12-14, issue #3853 comment 7691181615 |
| Rows compacted per second over a full hour | 117,800 to 120,400 | 141,900 to 145,100 | measured 2026-12-14, issue #3853 comment 7691181615 |
| Compaction time over the 3,600 s the hour arrived in | 99.6 to 101.9% | 82.7 to 84.6% | the wall times of the first row over 3,600, measured 2026-12-14, issue #3853 comment 7691181615 |
| Stored lines over sent lines, per 5-minute window | at least 0.998 | at least 0.998 | measured 2026-12-14, issue #3853 comment 7691181615 |
| Lines dropped | 0 | 0 | measured 2026-12-14, issue #3853 comment 7691181615 |
| Process CPU, 10-minute maximum, of 8 cores | 6.28 | 7.16 | measured 2026-12-14, issue #3853 comment 7691181615 |

At 2 of 8 the backlog grew by about a minute an hour. At 3 of 8 every hour
was compacted before the next became eligible, with 15.4 to 17.3% of the
hour to spare (100% less the third row). Ingest was unaffected on both
nodes. Of the two shares measured, three eighths is the one at which
compaction kept up, so it is the default.

The measured hours at 2 of 8 took less than the 4,800 s of the CPU share
amendment's arithmetic, which priced four units at the route's measured
90,000 rows/s. This amendment does not explain the difference. Both say the
same thing about a share of 2 at that rate: compaction does not gain on
ingest.

**Not measured.** Both runs were on 8 vCPU nodes at one ingest rate. No node
of another size was measured, and the default changes what such a node
gives compaction, since `share_cores` rounds up:

| Usable cores | Share's cores at 0.25 | Share's cores at 0.375 |
|---|---|---|
| 1 | 1 | 1 |
| 2 | 1 | 1 |
| 4 | 1 | 2 |
| 5 | 2 | 2 |
| 8 | 2 | 3 |
| 16 | 4 | 6 |

(Pinned by the ravel-maintain tests `share_cores_rounds_a_quarter_up` and
`share_cores_rounds_three_eighths_up`.) A 4-core node gives compaction half
its cores while it ingests, where it gave a quarter, and whether ingest
holds there is not known. The measurement held one rate for 7 hours. It did
not repeat the ingest ramp of the CPU share amendment's Measured effect
table, so it does not give the ingest rate at which the stored rate first
falls short at 3 of 8.

**Consequences.** On 8 cores a default-mode process that ingests plans its
units on 3 cores and starts at most 3 `(signal, shard)` units at once, where
it was 2 and 2 (the ravel-server test
`maintain_cpu_share_bounds_the_fan_out_only_in_all`). The process used more
of the node in the measurement, a 10-minute maximum of 7.16 of 8 cores
against 6.28.

The CPU share amendment's worked figures for a share of 2 stay true of a
share of 2, which is no longer the default: the route's worker counts and
lifetime figures at 2 spill and 2 range workers, and the run D walk-through.
They were not recomputed for a share of 3, with one exception that follows
from figures already pinned. A unit of run D's shape with its stream
estimate known is predicted at 2,614.0 s alone on 3 cores, past the 2,160 s
limit, and at 1,985.6 s on 4, so under the default share it is planned on 4
cores by deadline widening, as it was under a share of 2 (predicted; the
estimates are pinned by `deadline_widening_plans_run_d_at_the_least_cores_that_fit`,
and the search from one core above the share is
`decide_admission_under_plan`). Since the route-first amendment below that
holds only when the unit cannot take the scatter route; when it can, it is
held on the share's 3 cores with reason `share_route`. (Since the
route price amendment below, when it can take the route its one-unit grant
is priced at 807.3 s on those 3 cores, fits, and is planned `share`.)

**Tests.** In `crates/ravel-maintain/src/cpu_share.rs`,
`the_default_share_is_three_eighths` pins the constant's bits and
`the_default_share_gives_three_of_eight_cores` pins the table's third
column through the constant. In
`services/ravel-server/src/config.rs`,
`maintain_cpu_share_defaults_to_three_of_eight` pins that a server given no
flag resolves a share of exactly 0.375 and plans 3 of 8 cores. The
ravel-maintain pacing tests of the CPU share amendment run at a share of
0.25 stated in the test, not at the default, so they keep pinning what that
amendment says about a share of 2.

## Amendment (2026-12-14): the spill carry amendment, a spill worker fetches its next group's first input ahead (#3853)

<!-- amendment-applies: sections="Amendment (2026-12-06): the scatter route amendment, one decode and one encode per row for unkeyed buckets (#4937)|Correction (2026-12-07): the #4982 correction, the scatter route's workers fit the ceiling|Amendment (2026-12-13): the spill read-ahead amendment, a spill worker fetches its group's next inputs while it decodes (#3853)" pointer="spill carry amendment" -->
<!-- amendment-supersedes: phrase="The first input of a group is fetched with nothing to decode" pointer="spill carry amendment" -->

The spill read-ahead amendment keeps a worker's read window inside the
group it holds, so each group's first input was fetched with no decode
running. S5 and that amendment describe the spill's fetches that way. This
amendment has a worker claim its next group before it is done with the
current one and fetch that group's first input ahead, and it corrects both
descriptions.

**Why.** With the read window in place, a full-hour unit at 3 spill workers
still reported a fetch wait of about 15 ms per input, about 144 s summed
over its workers (`spill_fetch_wait_ns`; issue #3853 comment 7691181615).
About one input in six is a group's first, and a group's first input is
waited for over its whole GET, about 78 ms: about 1,600 groups make about
125 s of the 144 s. One input's decode takes about 94 ms, longer than the
GET, so a GET issued one decode earlier has landed by the time its input
is needed. The figures are that comment's. None was measured again for
this amendment.
(They are at the 256 MiB default of that time, 512 MiB since the group
memory amendment below, which makes fewer groups.)

**Decision.** `crates/ravel-maintain/src/rlog/scatter_spill.rs`:

1. **The carry.** A worker claims the next unclaimed group from the shared
   counter and admits that group's first input once all of these hold: its
   window has issued every GET of its own group, it holds no such input
   already, one of its `input_read_concurrency` GETs is free, it is not
   stopped, and rules 4 and 5 allow it. Admitting the input charges its
   fetched bytes and issues its row group GETs as the cap allows. That
   input is the worker's carry. A worker holds one at most. When the
   worker has pushed its group, the window of the claimed group starts
   with the carried input as its first, its GETs landed or still in
   flight and its charge moved to the window.
2. **Polling.** The carry's GETs are polled in the loop that polls the
   decode and the window's GETs, the window's first, and beside the
   group's push, which the worker is otherwise parked on.
3. **The request cap.** The carry's GETs count against
   `input_read_concurrency` with the window's, so a worker still has at
   most that many in flight, the count the claim renewal spacing allows
   for. A landed row group of the carry counts toward that spacing as one
   of the window's does.
4. **The byte rule.** An input is carried only while `raw <= estimate`
   for it, as for an input ahead inside a group, and `group_estimate + raw
   <= G`, where `group_estimate` sums the estimates of the group the
   worker holds and `G` is the group memory. To leave that room the group
   plan cuts groups at `G - R` instead of `G`, where `R` is the largest
   fetched bytes of any one input of the unit. A group still holds at
   least one input, so a group of one input priced over `G - R` can leave
   less than the next input's fetched bytes, and that input is then not
   carried. `W` and `G` are sized as before. An input with no row group to
   fetch is not carried.
5. **Which groups.** A worker claims a group ahead only when it may carry
   the group's first input; any other group stays on the shared counter
   for the worker that asks next. The last `W - 1` groups are never
   claimed ahead: with as many groups as workers each worker takes one,
   where a worker claiming ahead would take two and leave another worker
   with none. A group claimed ahead stays with its worker even when
   another worker runs out of groups first. A fixed queue of groups per
   worker was rejected: it gives up that balancing for every group, where
   the carry gives it up for one group per worker at a time.
6. **A stopped worker.** A worker that stops or fails drops its carry with
   its window: the carry's GETs in flight are dropped unfinished, its
   landed row groups are freed and its charge is released. A carry GET
   that fails while the worker pushes a group fails the worker once the
   push has returned its state.
7. **Figures.** The `scatter spill wrote the unit's rows to scratch` line
   and the `scatter route built the unit` line gain `spill_carry_inputs`,
   the inputs admitted to a carry. `read_ahead_inputs_max` and
   `read_ahead_bytes_peak` count a worker's carry with the inputs ahead in
   its window.
8. **The route model.** `ROUTE_MODEL_SPILL_WORKER_US_PER_ROW` stays 13.1,
   measured before the read window and before the carry. It is
   recalibrated from a run, not from the prediction below.

**Predicted effect.** No run has measured the carry yet.

| figure | value | source |
|---|---|---|
| fetch wait per input with the read window | about 15 ms | issue #3853 comment 7691181615 |
| fetch wait summed over the workers, a full-hour unit at 3 spill workers | about 144 s | issue #3853 comment 7691181615 |
| groups in that unit | about 1,600 | issue #3853 comment 7691181615 |
| one row group GET | about 78 ms | issue #3853 comment 7691181615 |
| one input's decode | about 94 ms | issue #3853 comment 7691181615 |
| wait on group-first inputs | about 125 s of worker time, about 42 s of wall at 3 workers | predicted: 1,600 groups at 78 ms, and that over 3 |
| fetch wait left when every group's first input is carried and has landed in time | about 19 s | predicted: 144 s less 125 s |

The last row is a floor, not an expectation. Each worker's first group,
the last `W - 1` groups and any input the byte rule refuses keep their
wait, and a carry admitted late in a short group can still be in flight
when its group starts. `spill_carry_inputs` over `groups` on a unit's
spill line says how many groups were carried, and `fetch_wait_ns` what
wait was left.

**Unchanged.** The spill issues the same GETs, one per row group holding a
candidate block, each once, for the same bytes. The cap on GETs in flight,
the core share, `W`, `G`, the scratch need percentage and the route
model's constants are as they were, and the route publishes the same
bytes. Three things change besides when a GET is issued. Groups are cut at
`G - R`, so a unit can be cut into more groups, and so more fragments,
than before; the scratch bytes at the new cut were not measured. A group
claimed ahead is bound to its worker. And a worker's tracked peak can rise
by its carry's fetched bytes, which rule 4 holds within `G` together with
the group's estimates. As before the carry, a group of one input holds its
own fetched bytes beside its whole estimate, so its tracked peak can pass
`G` by those bytes with or without a carry.

**Tests.** In `crates/ravel-maintain/src/rlog/scatter_spill.rs`, over six
inputs of one row group and one estimate each unless stated:

- `a_worker_fetches_the_next_groups_first_input_while_it_decodes`: hold
  gates on the store's GETs, one worker, groups of two inputs. Inputs 0, 1
  and 2 are held before any is released. With the runtime's one blocking
  thread parked so that input 1's decode cannot finish, the only GET held
  is input 2's, the next group's first. A worker with no carry holds none
  there. Two inputs are carried over the three groups.
- `the_next_groups_first_fetch_overlaps_on_the_clock`: one-input groups,
  each GET a 40 ms delay on a paused clock. The spill's wall time and
  fetch wait are exactly 3 delays, 120 ms, with five inputs carried, where
  a worker with no carry takes 6 delays, 240 ms. At
  `input_read_concurrency` 1 it takes exactly 6 delays and the store never
  has two GETs in flight.
- `a_group_is_claimed_ahead_only_while_a_get_is_free` and
  `the_request_cap_spans_the_window_and_the_carry`: at a cap of 2 over
  groups of two inputs, the next group's first input is neither fetched
  nor charged while both GETs are in flight; and 41 inputs of 120 row
  groups in 11 groups at a cap of 3 keep at most 3 GETs in flight, with
  each row group fetched once, 10 inputs carried and the tracked peak
  within the group memory.
- `an_input_is_carried_within_its_estimate_and_the_share` and
  `an_input_over_its_estimate_is_not_carried`: the byte rule as a table,
  and an input priced one byte under its fetched bytes, which is not
  carried: four inputs carried in exactly 4 delays where five take 3.
- `the_group_share_bounds_the_inputs_read_ahead`: a group memory of `k`
  estimates and `R` cuts groups of `k` inputs and carries 1, 2 and 5
  inputs at `k` of 4, 2 and 1; one of 4 estimates cuts groups of 3; one of
  a single estimate carries nothing. The tracked peak is within the group
  memory for groups of two or more inputs.
- `the_carry_is_fetched_while_its_worker_pushes`: with the worker's push
  held inside the scratch allowance, the carry's released GET reaches the
  store.
- `a_worker_leaves_the_last_groups_to_the_other_workers`: three workers
  over three groups each write fragments and carry nothing.
- `a_stop_drops_the_carry_and_its_charges` and
  `a_failed_carry_get_fails_the_spill_and_releases_its_charges`: the
  level's stop token set, or the carry's GET failed by the store, with
  three GETs in flight. The tracker's live terms return to zero and the
  GETs still gated never reach the store.

The differential tests of
`crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`
are unchanged and compare the route's objects with the two-level merge's.
Their settings include group memories that cut several groups per worker:
one run of them with a temporary marker at the admission (2026-12-14)
admitted 115 inputs to a carry. No test pins that count.

## Amendment (2026-12-14): the unit CPU budget amendment, a route unit's CPU-bound steps can be bounded to its core share (#3853)

<!-- amendment-applies: none reason="adds a setting that is off by default; with it off every step runs where the earlier amendments say it runs, and no earlier wording is retired" -->

The CPU share amendment bounds a unit through the worker counts the scatter
route derives from the unit's core share: the spill's workers, the build's
`W` range workers and its `E` encode tasks. Those counts do not bound the
threads the workers keep busy at once. Each range worker reads its windows on
the blocking pool, runs its window step (order, append and cut) on its own
task, and keeps its own closed parts encoding on the read gate. A unit
planned on 3 cores can therefore run more than 3 CPU-bound steps at a time.

**Why: the measurement.** An 8 vCPU node at the default share of 3 cores
ingested at 140,000 and at 160,000 log lines/s. It dropped lines during the
build stage of every compaction unit and during the spill of none (measured
2026-12-14, issue #3853 comment 7708324800). The figures of one unit's
`scatter route built the unit` line:

| Figure | Value | Source |
|---|---|---|
| Rows | 68,539,087 | measured 2026-12-14, issue #3853 comment 7708324800 |
| Plan | `range_workers=3`, `encode_tasks=3`, `encode_task_bound="cores"` | measured 2026-12-14, issue #3853 comment 7708324800 |
| Build wall time | 263 s | measured 2026-12-14, issue #3853 comment 7708324800 |
| `encode_ns` | 923.3 s, 3.5 cores over the build | measured 2026-12-14, issue #3853 comment 7708324800; the cores are 923.3 over 263 |
| `read_ns`, `order_ns`, `append_ns` and `cut_ns` together | 453.4 s, 1.7 cores over the build | measured 2026-12-14, issue #3853 comment 7708324800; the cores are 453.4 over 263 |
| The two together | 1,376.7 s, about 5.2 cores against a share of 3 | the two rows above, summed |
| Build wall time under a budget of 3 permits | 393 to 459 s | predicted, not measured: the planning read for issue #3853 (fleet task a0fd3a82) |

The 459 s is the 1,376.7 s of the sixth row over 3 cores. The 393 s is the
planning read's lower figure, which this amendment does not derive again.

**Decision.**

B1. *The setting.* `CompactorConfig::rlog_unit_cpu_budget`, default `false`,
which `ravel-server` sets from `--maintain-unit-cpu-budget`. When it is set,
a unit the scatter route takes has a budget of as many permits as the core
share its plan was derived from (`RoutePlan::new`), at least 1. The spill
and the build draw on the one budget.

B2. *What holds a permit.* Each of these steps holds one permit for as long
as it runs, and waits when none is free:

- in the spill, each input's decode, and each group's partition and push to
  the scratch extents. An input a worker fetched ahead as its next group's
  carry (the spill carry amendment above) is decoded as that group's first
  input, by the same step as any other input, so its decode holds a permit
  too;
- in the build, each range worker's entry listing, each window's scratch read,
  each window step (order, append and cut), each part's encode, and each
  part's read-back (its footer and content hash, before the PUT). The encode
  is the `RlogWriter::finish_compacted_with_encode_stats` call, which also
  returns the part's encode section times and bloom staging counts.

B3. *Where the steps run.* With the budget on, the window step runs on
tokio's blocking pool. With it off it runs on the range worker's own task,
as before. The spill's steps, the entry listings and the scratch reads run
on the blocking pool either way (but not for a unit on the low-priority
pool: the low-priority amendment below runs every step of B2 on the
maintenance CPU pool, with the budget off, and its encodes and read-backs
ask no read gate). An encode and a read-back take their permit
before they ask the read gate (ADR-1702) and give it back once the gate has
returned, so the gate runs at most the budget's count of the unit's jobs at
once. A part under the gate's inline floor, and every part of a compactor
with no read gate, still encodes on its encode task's thread and is read
back on its range worker's, as before, with the permit held.

B4. *What holds none.* Object store requests, opening, finishing and
dropping a scratch extent, releasing scratch, the window plan's replay
(`plan_windows`) and the spill's read-ahead, its carry's GETs included, take
no permit. A worker polls its carry's GETs while its group's push waits for
a permit and while the push runs. A unit the route refuses is built by the
two-level merge, which takes none either.

B5. *The same parts.* The window step is one function with the budget on
and off. It stops at the first batch whose cut closes a part, so the part is
queued behind the worker's encoding parts, and its tracker charges are made,
before the rows after it are cut. The published parts, their order and their
bytes are those of the route with no budget.

B6. *Failures.* A step that returns an error fails the unit with that error,
as with no budget. A panic in an entry listing, a scratch read or a window
step resumes in the range worker that asked for it. A panic in a spill step
is the invariant error a panicked scratch task already was, and a panic in
an encode is the read gate's error, as before. The step's permit is given
back in each case.

B7. *The fields.* The `scatter route built the unit` line carries four
fields, all 0 with the budget off (except `cpu_wait_ns` for a unit on the
low-priority pool, which the low-priority amendment below counts with the
budget off):

| Field | Meaning |
|---|---|
| `cpu_budget_cores` | The budget's permits. 0 with the budget off. |
| `cpu_peak_running` | The most permits held at once. |
| `cpu_wait_ns` | The time callers waited for a permit, summed over the waits that got one. |
| `cpu_busy_ns` | The time the steps ran, summed over the steps. A step is timed from its first instruction on the thread that runs it, so the wait for a permit, for a blocking thread and for the read gate is not in it. |

**Not in this amendment.** The route model's constants and
`estimate_route_secs` stand as the route lifetime model amendment left them.
They were measured on builds with no budget, so with the budget on the model
does not price the longer build the table's last row predicts, and the
route's `estimate_over_lifetime` check and unit admission are expected to
price a budgeted unit short (the idle cores amendment below gives the
route's check a second model for a unit under the budget, a build's CPU
cost over its share; unit admission is still expected to price one short,
and with the budget off the constants and `estimate_route_secs` stand).
Thread priority is unchanged: a budgeted step
runs at the priority of the pool it runs on (the idle cores amendment below
adds a second tier of permits whose steps run at low priority, and which
changes what B3 says of the read gate and what B7's fields count). The
default stays off until a follow-up moves the steps to low-priority
threads. (The low-priority amendment below moves a unit's steps to
low-priority threads under a setting of its own, which is refused together
with the budget; the budget's default stays off. The foreground protection
amendment below fixes the run and the rule that decide that default.)

**Not measured.** No run has measured the budget: not a build's wall time
under it, and not whether ingest still drops lines during a budgeted build.

**Tests.** In `crates/ravel-maintain/src/unit_cpu.rs`,
`wait_and_busy_are_exact_for_two_steps_contending_for_one_core` pins
`cpu_wait_ns` and `cpu_busy_ns` on an injected clock, and
`no_more_steps_run_at_once_than_the_budget_has_cores`,
`a_panicking_step_gives_its_permit_back` and
`a_dropped_waiter_takes_no_permit` pin the permits. In
`crates/ravel-maintain/src/rlog/scatter_build.rs`,
`a_budget_of_three_runs_three_steps_at_once_and_no_budget_runs_more` builds
at `W` 3 and `E` 3 with each worker's first encode held inside its body, and
a count taken inside the steps themselves peaks at exactly 3 under a budget
of 3 and above 3 with none;
`the_read_gate_runs_no_more_of_a_units_encodes_than_its_budget` pins B3's
bound on the gate;
`a_budget_of_one_runs_one_step_at_a_time_and_builds_the_same_parts` pins B5
across no budget and budgets of 3 and 1;
`a_window_step_stopped_by_a_part_close_resumes_where_it_stopped` pins it for
a window of 20,000 rows whose step stops at a part close and is taken up
again, and pins B3's first two sentences on a one-thread runtime, where
every window step runs on the range worker's thread with no budget and no
step does under one; and
`a_failed_or_panicking_step_fails_the_build_and_gives_its_permit_back` pins
B6 for the build. In `crates/ravel-maintain/src/rlog/scatter_spill.rs`,
`a_budget_of_two_runs_two_spill_steps_at_once_and_no_budget_runs_more` and
`a_failed_or_panicking_spill_step_fails_the_spill_and_gives_its_permit_back`
pin B2 and B6 for the spill, and
`a_carried_inputs_decode_runs_under_the_unit_budget` pins B2 for a carried
input: 4 workers under a budget of 2 over 41 one-input groups carry at
least one input (34 in one run on 2026-12-14; the test asserts more than 0),
the budget hands out exactly 82 permits for the 41 decodes and 41 pushes,
and the most steps at once is exactly 2. The scatter differential test
`f2_scatter_under_a_unit_cpu_budget_publishes_the_same_bytes_and_logs_its_figures`
compares every object a unit leaves with no budget and under budgets of 3
and 1, and pins B7's fields. In each of its three legs the line also carries
every `encode_sections_*_ns` field, the five bloom staging counts and
`spill_carry_inputs` exactly once, and the staging counts are equal across
the legs;
`f1_scatter_reads_a_whole_group_ahead_and_publishes_the_two_level_bytes`
checks the four budget fields once each, all 0, beside the encode fields on
a line with the budget off. In `services/ravel-server/src/config.rs`,
`maintain_unit_cpu_budget_is_off_unless_the_flag_is_given` pins B1's default
and the flag.

## Amendment (2026-12-15): the real shard-hour scratch amendment, a real shard-hour spills about 2 times its stored bytes with lz4 pieces (#4976)

<!-- amendment-applies: sections="Amendment (2026-12-09): the lz4 scratch amendment, scatter scratch factors with lz4 pieces (#4976)|Amendment (2026-12-11): the scatter default amendment, the route on by default with scratch defaults (#3853)" pointer="real shard-hour scratch amendment" -->

The lz4 scratch amendment left the real shard-hour's factor with lz4
pieces unmeasured and predicted it at about 2.3 to 2.6 times, from the
1.62 times measured with zstd pieces. The scatter default amendment chose
the 300 percent need on that prediction. This amendment records the
measurement and changes no decision.

Every unit the scatter route built in the def6 ceiling runs wrote 1.985 to
2.015 times its inputs' stored bytes to scratch. That is 14 units of 65 to
145 million rows, on one logs-benchmark corpus at 140,000 and 160,000
lines/s, with the default 256 MiB group memory
(512 MiB since the group memory amendment below). The factor is the spill
line's `scratch_bytes` over the route line's `stored_bytes`. Source:
`benchmarks/rlog-compaction/scatter-scratch-def6-2026-12-14.md`.

The measured factor is below the predicted range. It is also below the
300 percent need, with a third of the need to spare, so no unit was
refused as `scratch_need`. The 300 percent default stands:
- it admits the measured real hours with margin;
- it refuses the synthetic bucket's 5.213 times at 256 MiB groups, which
  then takes the two-level merge.

The measured factor is what a unit writes, not what admission requires.
The route admits a unit only when its 300 percent need is free, and
otherwise refuses it as `scratch_headroom`. The scratch volume and
`--maintain-scratch-max-bytes` are therefore still sized at 3 times the
largest unit's stored input bytes. A volume sized at the measured 2 times
would make the route refuse every unit at admission.

## Amendment (2026-12-14): the idle cores amendment, a route unit may run above its share on idle low-priority cores (#3853)

<!-- amendment-applies: sections="Amendment (2026-12-12): the route lifetime model amendment, the scatter route's lifetime check prices the route (#3853)|Amendment (2026-12-11): the CPU share amendment, compaction yields cores to ingest in the default mode (#3853)|Amendment (2026-12-14): the unit CPU budget amendment, a route unit's CPU-bound steps can be bounded to its core share (#3853)" pointer="idle cores amendment" -->
<!-- amendment-supersedes: phrase="price a budgeted unit short" pointer="idle cores amendment" -->

The unit CPU budget amendment holds a route unit's CPU-bound steps to its
core share. That keeps the unit off the cores ingest needs, and it leaves
idle whatever cores neither of them uses.

**Why: the figures.** They are the ones this change was specified from, on
the 8 vCPU node of the unit CPU budget amendment at its default share of 3
cores:

| Figure | Value | Source |
|---|---|---|
| Ingest cost | 26 to 27 core-microseconds per log line | issue #3853 comments 7708324800, 7711001564 and 7708833018 |
| Compaction cost | 24 to 28 core-microseconds per row | issue #3853 comments 7708324800, 7711001564 and 7708833018 |
| Cores ingest needs at 140,000 log lines/s | about 3.7 | the first row times 140,000: 3.64 to 3.78 |
| Cores left idle beside ingest and a unit on its share | about 1.3 of 8 vCPUs; no physical core of 4 under the measured idle CPU amendment | 8 less 3.7 less 3 |
| Time to compact an hour ingested at 140,000 log lines/s | 4,103 s, against the 3,600 s it arrives in | issue #3853 comments 7708324800, 7711001564 and 7708833018 |

**Decision.**

I1. *The setting.* `CompactorConfig::rlog_unit_cpu_idle_cores`, default
`false`, which `ravel-server` sets from `--maintain-unit-cpu-idle-cores`. It
acts only on a unit that has a CPU budget (B1): with
`rlog_unit_cpu_budget` off it changes nothing. `ravel-server` refuses to
start with `--maintain-unit-cpu-idle-cores` and no
`--maintain-unit-cpu-budget`, with a message naming both flags.

I2. *Two tiers.* With the setting on, a unit's budget has two tiers. The
share's permits are B1's, per unit and unchanged. The idle tier has no
permits of its own: the process bounds it. The process counts the permits
held under every budgeted unit, of either tier (`ProcessCpu` in
`crates/ravel-maintain/src/unit_cpu.rs`), and hands out an idle permit only
while that count is below the usable cores (and, since the measured idle
CPU amendment below, only while the process's measured CPU leaves an idle
physical core beyond the idle permits held). A unit whose share is every
usable core has no idle tier. A step of B2 that asks while a share permit
of its unit is free takes it. One that finds none free takes an idle permit
when the process's count allows one. One that is refused waits for a share
permit of its unit or for the count to allow an idle permit, whichever
comes first. A step holds one permit, of one tier, for as long as it runs.

A per-unit count of idle permits, the usable cores less the share for each
unit, was specified first and rejected in review. Four units with a share
of 2 each on 8 cores would each have had 6 idle permits beside the 8 share
permits they hold together, and the pool of I3 would have run up to 6
low-priority steps beside 8 at the default priority.

The process bounds the idle tier only. A share permit is handed out as B1
says, whatever the process's count is, so a share step does not wait for
an idle step, which runs at low priority. The cost is that the count can pass
the usable cores: when a unit starts steps on its share while other units
hold idle permits, more permits than usable cores are held until those idle
steps return, by at most the share permits taken since. No idle permit is
handed out while the count is at or above the usable cores. A share permit
given back while a step of its unit waits goes to that step and stays
counted in between.

I3. *Where an idle step runs.* On the process's maintenance CPU pool
(`MaintainCpuPool` in `crates/ravel-maintain/src/unit_cpu.rs`): threads
named `ravel-maint-cpu-N`, started once, by the first unit that has an idle
tier, as many as there are usable cores and at least 1, whatever that
unit's share is. The permits of I2 bound the work and not the threads, so a
thread with no job waits on the pool's queue; each is started with a stack
of 2 MiB (`MAINTAIN_CPU_STACK_BYTES`). On Linux each
thread sets its own nice value to 19 before it takes a job (after the idle
policy since the idle policy amendment below), through
`rustix::process::setpriority_process`, with no `unsafe` code; on Linux that
call applies to the calling thread. On any other target the nice value is
left as it is, and the pool runs its jobs at the priority its threads
started with (but no idle permit is handed out off Linux since the measured
idle CPU amendment, so there the pool runs no step). The pool owns its
threads for the life of the process and
never borrows one of tokio's blocking pool: an unprivileged thread cannot
lower its nice value again (the planning read for issue #3853, fleet task
a0fd3a82; no test here checks it), and the blocking pool also runs the
write gate's ingest encodes (ADR-1702). A thread that cannot set its
priority takes no job, and when none can the unit runs on its share alone
and the process logs a warning. Units that run at once share the one pool.
A step that holds an idle permit can wait for a pool thread when the pool
started fewer threads than it asked for; that wait is in none of I7's
figures. A step
under a share permit runs where B3 says, at the priority of the pool it
runs on. (The low-priority amendment below runs steps on this pool with no
idle tier: the first unit of that kind starts the pool, and when no thread
of it runs at low priority such a unit takes no permit at all, as with
that amendment's setting off.)

I4. *The read gate.* A part's encode or read-back that holds an idle permit
runs on the maintenance CPU pool and does not ask the read gate, so it
holds no gate permit a query could use while it runs at nice 19. One that
holds a share permit is a read gate job, as B3 says. (Every encode and
read-back of a unit on the low-priority pool leaves the gate the same way:
the low-priority amendment below.)
ADR-1702's idle-tier amendment records the same from the gate's side. The
gate's inline floor does not apply on the idle tier: a part under the floor
that holds an idle permit is encoded on the pool.

I5. *The same parts.* Which tier a step runs under changes where it runs
and nothing it computes. The published parts, their order and their bytes
are those of the route with no budget.

I6. *Failures.* A step that returns an error fails the unit with that
error. A panic in a step under an idle permit resumes in the task that
asked for it (`UnitCpuPermit::run`): for an entry listing, a scratch read, a
window step or a read-back that is the range worker, and for an encode it
is the encode's task, from which the range worker that lands the part
resumes it. So an idle-tier encode that panics panics its range worker,
where a share-tier one is the read gate's error (B6). A panic in a spill
step is the invariant error of B6 on either tier. The pool's thread
outlives a panicking step and the step's permit is given back.

I7. *The fields.* The `scatter route built the unit` line carries three
more fields, all 0 with the setting off (five since the measured idle CPU
amendment, which adds `cpu_idle_busy_oncpu_ns` and, beside B7's
`cpu_busy_ns`, `cpu_busy_oncpu_ns`):

| Field | Meaning |
|---|---|
| `cpu_idle_cores` | The usable cores less the unit's share: the most idle permits the unit could hold at once, an upper bound it shares with every other budgeted unit of the process and not a count reserved for it. 0 with the setting off, with no budget, and for a unit whose share is every usable core. |
| `cpu_idle_peak_running` | The most idle permits the unit held at once. |
| `cpu_idle_busy_ns` | The time the unit's steps ran under an idle permit, summed over the steps, timed as `cpu_busy_ns` is. |

With an idle tier, B7's `cpu_peak_running` and `cpu_busy_ns` count the
share's permits and the steps under them only, and `cpu_wait_ns` is the
wait for a permit of either tier. (For a unit on the low-priority pool of
the low-priority amendment below, the idle fields are above 0 with this
setting off and with no budget: `cpu_idle_cores` is its permits, the usable
cores, and the other idle fields count every step it ran.)

I8. *The route model under the budget.* For a unit under the unit CPU
budget (B1), and for no other, the route's lifetime check
(`route_estimate_past_lifetime`) prices the spill and build with a second
model, `estimate_budgeted_route_secs`:

`rows x 13.1 / min(Ws, share) + rows x 20.1 / share`

microseconds, each divisor at least 1. `Ws` is the spill worker count, and
the range worker count does not enter it. The spill term is the route
lifetime model amendment's. With the budget off, which is the default, the
check prices a unit with that amendment's model, `estimate_route_secs`,
`rows x 13.1 / min(Ws, share) + rows x 7.6 / min(Wr, share)`, and this
amendment changes neither its constants nor any figure it gives. The budget
chooses the model: the idle cores setting of I1 does not. The budgeted build
constant, `ROUTE_MODEL_BUDGETED_BUILD_CORE_US_PER_ROW`, stands beside the
default model's `ROUTE_MODEL_BUILD_WORKER_US_PER_ROW` and is the CPU time
of one measured build over its rows:

| Figure | Value | Source |
|---|---|---|
| Rows | 68,539,087 | measured 2026-12-14, issue #3853 comment 7708324800 |
| `read_ns` | 255.8 s | measured 2026-12-14, issue #3853 comment 7708324800 |
| `order_ns` | 16.3 s | measured 2026-12-14, issue #3853 comment 7708324800 |
| `append_ns` | 153.1 s | measured 2026-12-14, issue #3853 comment 7708324800 |
| `cut_ns` | 28.2 s | measured 2026-12-14, issue #3853 comment 7708324800 |
| `encode_ns` | 923.3 s | measured 2026-12-14, issue #3853 comment 7708324800 |
| The five together | 1,376.7 core-seconds | the five rows above, summed |
| Per row | 20.09 core-microseconds, 20.1 rounded up to one decimal | 1,376.7 over 68,539,087 |
| Per row after the encode changes of pull requests #5152, #5160 and #5161, merged since | about 18.0 to 19.1 core-microseconds | predicted, not measured |

The budgeted model prices a unit on its share only. The idle cores are not
reserved for it, so no part of the estimate counts them. Its build term
gives the measured build 459.2 s, the 1,376.7 core-seconds over 3 cores
rounded as the constant is, and that build took 263 s with no budget. A
build with no budget runs more steps at once than its share has cores (the
unit CPU budget amendment's measurement), so it finishes sooner than the
budgeted term says: 263 s is 0.57 of 459.2 s. The five units of the route
lifetime model amendment's table, also built with no budget, are priced by
the budgeted model at 1,018.9 s to 1,751.2 s for their spill and build, and
measured 0.60 to 0.62 of that. No build under the budget has been measured
against the term, which is why it applies to a budgeted unit alone: every
measured build ran with no budget, and the default model is the one fitted
to builds of that kind.

A finding this amendment reports and does not act on: the default model's
build term gives the measured build 68,539,087 x 7.6 / 3 = 173.6 s at its 3
range workers on a share of 3, and the build took 263 s.

Under the budget, at 2 spill workers on a share of 2 (16.6 microseconds per
row), 108,000,000 rows finish at 1,792.8 s and 117,000,000 at 1,942.2 s
with no time elapsed, and the check refuses from 216,867,470 rows. With the
budget off at 2 spill and 2 range workers on that share it refuses from
347,826,087, as before. So the route takes a unit of 280,000,000 rows with
the budget off and refuses it as `estimate_over_lifetime` with the budget
on. Under the budget the 109,822,045 row unit is priced at 1,823.0 s after
its plan, and at 8 spill workers on 8 cores (4.15 microseconds per row)
348,000,000 rows finish at 1,444.2 s. The budgeted build term is not the
larger of the two at every worker count: at 1 range worker on a share of 3
it is 20.1 / 3 = 6.7 microseconds per row against the default model's 7.6.
Unit admission and `estimate_unit_wall_secs` keep the two-level model, with
the budget on or off. (Since the route price amendment below, admission
prices the one-unit grant of a unit that can take the route with the route
model, and with this amendment's budgeted model when the budget is on.)

**Predicted effect.** No run has measured the idle tier.

| Figure | Value | Source |
|---|---|---|
| Ingest rate one 8 vCPU node sustains with its compaction keeping up, idle cores on, at the pre-C2 compaction cost | 138,000 to 152,000 log lines/s | predicted, issue #3853 comment 7708833018, whose label "pre-C2" is |
| The same after C2 | 144,000 to 169,000 log lines/s | predicted, issue #3853 comment 7708833018 |

**Not measured.** A build's wall time with idle cores on, whether ingest
still drops lines beside one, and how much of the idle tier a unit gets
while the node ingests. A nice 19 thread is meant to get little of a core
that threads at the default priority also want, so the idle tier
guarantees a unit nothing: the compaction backlog is what tells an
operator whether it is enough (the operations guide names the two gauges
to watch).

**Defaults.** `--maintain-unit-cpu-budget` and
`--maintain-unit-cpu-idle-cores` both stay off, and with both off the
route's lifetime check prices a unit as it did before this amendment (I8).
A benchmark of ingest beside compaction with both on decides whether either
default changes; this amendment changes neither. (The foreground protection
amendment below names the run that decides the budget's default. The idle
tier is not an arm of it.)

**Tests.** In `crates/ravel-maintain/src/unit_cpu.rs`, on Linux,
`an_idle_step_runs_at_nice_19_on_a_pool_thread_and_a_share_step_does_not`
reads the nice value back with `rustix::process::getpriority_process`: 19 in
a step under an idle permit, on a thread named `ravel-maint-cpu-N`, and the
value the test started with (0 in the run of 2026-12-14) in four steps
under share permits, on a tokio worker and on the test's thread.
`a_step_takes_an_idle_permit_only_when_no_share_permit_is_free` pins I2 for
one unit of 2 on 5 usable cores, with the permits held on both tiers and
the room left on the process checked after every grant, and a share permit
given back to a waiter still counted before the waiter holds it.
`two_units_of_two_on_six_cores_run_six_steps_at_once_and_never_seven` pins
I2 across units: two units of 2 on 6 usable cores, every step held inside
its body, run 6 steps at once, 2 share permits per unit and 2 idle permits
in all, a fourth step of each unit is refused, and the process's count and
a count taken inside the steps both peak at exactly 6 over the run. Against
a per-unit idle count that test fails with 8 permits held.
`four_units_of_two_on_eight_cores_start_an_idle_step_only_below_eight` pins
the case the per-unit count was rejected for: with the 8 share permits held
every unit's third step is refused, one idle step starts once 7 are held,
and the count peaks at 8.
`a_share_step_is_not_refused_by_idle_steps_that_started_before_it` pins
what I2 does not bound: a unit of 2 on 6 cores holds 2 share and 4 idle
permits, a second unit's 2 share permits make 8, and the next idle permit
is handed out only when 5 are held.
`busy_time_is_counted_on_the_tier_a_step_ran_under` pins I7's two busy
figures on an injected clock;
`a_panicking_idle_step_gives_its_permit_back_and_keeps_its_thread` pins I6
for `UnitCpuPermit::run` and the pool's thread;
`an_idle_step_logs_to_its_callers_dispatcher` pins the tracing dispatcher;
and `a_units_idle_cores_are_the_usable_cores_above_its_share` pins I7's
`cpu_idle_cores` and I3's thread count, 8 for a first unit with a share of
7 of 8 cores. In `crates/ravel-maintain/src/rlog/scatter_build.rs`,
`a_budget_of_two_with_three_idle_cores_runs_five_steps_at_once_and_never_six`
builds with five range workers under a share of 2, alone on a process of 5
usable cores, each
worker's first encode held inside its body: a count taken inside the steps
peaks at exactly 5, the share's permits at exactly 2 and the idle tier's at
exactly 3, and under a budget of 2 with no idle tier the count peaks at 2
and the idle figures are 0; both publish the row path's parts.
`an_encode_under_an_idle_permit_is_no_read_gate_job` pins I4: with five
encodes held, the read gate's running count peaks at exactly 2, and its
compaction jobs plus the encodes and read-backs that ran under idle permits
(38 of 66 in the run of 2026-12-14; the test asserts at least 3) are two
per part. The scatter differential test
`f2_scatter_on_idle_cores_publishes_the_same_bytes_and_logs_its_figures`
compares every object a unit leaves with no budget, with the idle setting
and no budget, under the budget alone and under both, and pins I7's
fields: on a share of 2 of 8 cores `cpu_idle_cores` is 6, and the unit,
alone on its process, starts each idle step with fewer than 8 permits
held. In `crates/ravel-maintain/src/compact.rs`,
`budgeted_route_model_build_term_is_the_measured_units_core_cost`,
`budgeted_route_model_prices_the_five_measured_units`,
`budgeted_route_model_follows_the_spill_workers_and_the_share`,
`budgeted_route_check_admits_the_measured_unit`,
`budgeted_route_check_refuses_a_unit_past_its_lifetime_by_size`,
`budgeted_route_check_refuses_a_unit_past_its_lifetime_by_elapsed_time` and
`budgeted_route_lifetime_check_at_the_share_for_the_benchmark_units` pin
I8's budgeted model, and
`the_unit_cpu_budget_alone_moves_the_route_check_to_the_budgeted_model`
pins which model the check uses: on 280,000,000 rows it does not refuse
with the budget off and refuses with it on, with the idle cores setting on
and off. The route lifetime model amendment's tests there
(`route_model_reproduces_the_five_measured_units`,
`route_model_follows_worker_counts_and_share`,
`route_check_admits_the_measured_unit`,
`route_check_refuses_a_unit_past_its_lifetime_by_size`,
`route_check_refuses_a_unit_past_its_lifetime_by_elapsed_time` and
`route_lifetime_check_at_the_share_for_the_benchmark_units`) run with the
budget off and pin the default model's figures as that amendment states
them. In
`services/ravel-server/src/config.rs`,
`maintain_unit_cpu_idle_cores_need_the_unit_cpu_budget` pins I1.

## Amendment (2026-12-15): the measured idle CPU amendment, the idle tier admits a step only on measured idle physical cores (#5202)

<!-- amendment-applies: sections="Amendment (2026-12-14): the idle cores amendment, a route unit may run above its share on idle low-priority cores (#3853)" pointer="measured idle CPU amendment" -->
<!-- amendment-supersedes: phrase="the pool runs its jobs at the priority its threads started with" pointer="measured idle CPU amendment" -->
<!-- amendment-supersedes: phrase="carries three more fields" pointer="measured idle CPU amendment" -->

The idle cores amendment bounds the idle tier by a count of permits alone.
Ingest holds no permit, so its load was invisible to that count: on the
8-vCPU, 4-core node of the def7 run, ingest used about 4 vCPU while units
held up to 5 idle permits, and one unit's idle steps ran 1,984 s of wall
time for 524 s on a CPU (issue #5202). ADR-5213 decision 10 puts this fix
in scope as task T9, before the cluster run. Both flags stay off by
default; this amendment changes nothing at default configuration.

**Decision.**

M1. *A second condition.* The process (`ProcessCpu` in
`crates/ravel-maintain/src/unit_cpu.rs`) hands out an idle permit only
while I2's count allows one and its CPU source measures at least one idle
core more than the idle permits already held, over every budget. A step
asks the source only when it finds no share permit of its unit free; a
waiter asks again when a permit is given back and once per 250 ms window.
With the budget or the idle setting off, no step asks.

M2. *The measurement.* On Linux the source (`ProcSelfCpu`) reads the
process's user and system time from `/proc/self/stat`, less the time of the
`ravel-maint-cpu-N` threads from `/proc/self/task/<tid>/stat`, over the
window between two reads on the process's monotonic clock, at least 250 ms
apart. It measures the process and not the node, since the usable cores
are the process's and nice 19 orders threads only within one cgroup. A
read more than two windows after the last one starts a new window and
gives no measurement, so no figure averages a stretch with no ask. Until
two reads a window apart have succeeded there is no measurement, and with
none no idle permit is handed out.

M3. *Share steps the figure has not seen.* The figure lags: a share step
that started after its window began ran for at most part of that window.
The process counts the share steps running, each from its first
instruction on the thread it runs on to its return or unwind, not from
when its permit was handed out, and the source records that count with
each read it takes. Before the comparison of M1, the figure loses one core
for each share step more running now than when the window began:
max(0, running now - running at the window's start). Steps that return and
are replaced inside the window take nothing off, since the window already
counted their slots' CPU, and a permit handed out before the window began
whose step waits at the read gate or in the blocking pool's queue counts
once its step starts. Idle permits need no such step: the figure leaves
the pool's threads out, and M1 already counts every idle permit held.

M4. *Capacity.* The idle CPU is the capacity less the measured load. The
capacity is the physical cores that the CPUs of the process's affinity
mask (`sched_getaffinity`) sit on, one per distinct
`/sys/devices/system/cpu/cpu<N>/topology/thread_siblings_list`, capped by
the usable cores. The usable cores are `available_parallelism`, the lower
of the mask's CPUs and the cgroup CPU quota floored to whole cores (at
least 1), so the cap is the quota: 4 on a host of 8 vCPUs on 4 cores that the process owns whole, 4
under a quota of 4 cores on a 64-vCPU, 32-core host, and 4 for a mask of
one vCPU on each of 4 cores. A nice-19 step on the SMT sibling of a busy
core takes execution units from the thread beside it, which nice cannot
arbitrate, so siblings are not counted twice. With the mask or the topology
unreadable the capacity is the usable cores, logged once.

M5. *Off Linux.* The source (`NoCpuSource`) measures nothing, so a unit is
built with no idle tier and the pool of I3 is not started: every step
waits for a share permit, as under the budget alone, and `cpu_idle_cores`
is 0.

M6. *The fields.* Each timed step also records its thread's on-CPU time
from `CLOCK_THREAD_CPUTIME_ID`, read inside its wall interval. The
`scatter route built the unit` line carries `cpu_busy_oncpu_ns` beside
`cpu_busy_ns` and `cpu_idle_busy_oncpu_ns` beside `cpu_idle_busy_ns`, all
0 with no budget and off Linux (on Linux `cpu_idle_busy_oncpu_ns` is also
above 0 for a unit on the low-priority pool of the low-priority amendment
below, which has no budget). A step's on-CPU time is at most its wall
time up to the skew between the two clocks.

**Consequence.** On the 8-vCPU, 4-core node at the default share of 3, the
capacity is 4 cores. An idle request comes only when the unit's 3 share
permits are all held. With its 3 CPU-bound share steps running through the
window, the measured load holds them and ingest, and M3 takes nothing more
off: the idle CPU is about 4 - 3 - 3.7 for ingest at 140,000 log lines/s,
below zero, read as none, so no idle permit is handed out while ingest runs
at that rate. The predicted ingest rates in the idle cores amendment's
Predicted effect table assumed about 1.3 idle vCPUs and do not hold under
M4. On a host of 8 cores that are not SMT siblings, the same unit beside
ingest using 2 cores leaves about 8 - 3 - 2 = 3 idle cores, so up to 3
idle permits, with 6 permits held against I2's 8 usable cores.

**Tests.** In `crates/ravel-maintain/src/unit_cpu.rs`:
`no_idle_permit_while_the_cpu_source_reports_the_cores_busy` and
`idle_permits_stop_at_the_measured_idle_capacity_not_at_the_usable_cores_less_the_share`
pin M1; `a_waiting_step_takes_an_idle_permit_once_the_source_measures_one`
the window re-ask; `a_budget_with_no_idle_tier_never_asks_the_cpu_source`
the flags off;
`the_proc_source_measures_the_process_less_its_idle_tier_threads_on_physical_cores`
and `the_host_source_measures_this_process` M2's arithmetic and the host
read; `a_read_more_than_two_windows_after_the_last_gives_no_idle_permit` the
window bound, and it fails with the bound removed;
`share_steps_started_since_the_window_began_count_against_the_measured_idle_cpu`,
`share_steps_replaced_inside_the_window_take_no_core_off_the_measured_idle_cpu`
and `a_share_permit_handed_out_before_the_window_counts_once_its_step_starts`
pin M3, the last two failing against a count of share permits handed out
since the window began, and
`the_share_steps_running_return_to_zero_once_every_step_returns` its
count;
`capacity_is_the_physical_cores_of_the_affinity_mask_capped_by_the_usable_cores`
pins M4 on fixture topologies;
`a_process_that_cannot_measure_its_cpu_hands_out_no_idle_permit` and
`a_process_that_cannot_measure_its_cpu_builds_no_idle_tier` pin M5;
and `a_step_reports_its_on_cpu_time_beside_its_wall_time` pins M6. The
scatter differential test
`f2_scatter_idle_tier_follows_the_measured_cpu_and_logs_on_cpu_time` pins
M1 and M6 through the route's own line.

## Amendment (2026-12-18): the route-first amendment, a unit that can take the scatter route is held on the share, not widened (#5325)

<!-- amendment-applies: sections="Amendment (2026-12-11): the CPU share amendment, compaction yields cores to ingest in the default mode (#3853)|Amendment (2026-12-14): the default share amendment, the default CPU share is 3 of 8 cores (#3853)" pointer="route-first amendment" -->

The CPU share amendment widens a unit planned under the share past the
share when it fits at no grant on the share's cores but fits on more: the
least count above the share at which a lone unit fits, with reason
`deadline_widening`. It holds a unit on the share for the scatter route
(`share_route`) only when the unit fits at no count up to the whole
machine. It said that no run had measured ingest against deadline
widening. This amendment records the run that did, and changes which of
the two a unit that can take the route gets.

**Why: the measurement.** Three n2d-standard-8 nodes ran image
`def9-2bb8c46f2` on default settings at 150,000, 160,000 and 170,000 log
lines/s, each with an ingest ramp into its first hour (measured 2026-12-18,
issue #5316 comment 7830812017). The ramp hour held fewer rows than a full
hour, so its units were small enough that some fit the 2,160 s limit on 4
or 8 cores but not on the share's 3. Lines dropped are the load writer's
`logbench_lines_dropped_total` increments over 01:05 to 01:35Z, the window
that held the ramp hour's compaction, scraped every 20 s. Each arm held its
target through the window: sent and dropped lines together came to about 149,900,
160,100 and 169,983 lines/s over 01:11 to 01:35Z.

| Arm | Ramp-hour units | Lines dropped, 01:05 to 01:35Z | Source |
|---|---|---|---|
| 150,000 lines/s | 3 `share_route` on 3 cores, 1 `deadline_widening` on 8 | 5,931,200, all in the scrapes from 01:20:20 to 01:22:40; the 8-core unit ran from 01:17:21 to 01:22:30, and the `share_route` units before and after it dropped none | measured 2026-12-18, issue #5329 |
| 160,000 lines/s | 4 `deadline_widening` on 4 cores | 13,745,328, in four bursts, each from 2 to 3 minutes before one widened unit's built line to the scrape after it | measured 2026-12-18, issue #5329 |
| 170,000 lines/s | 4 `share` on 3 cores (they fit the limit there) | 0 | measured 2026-12-18, issue #5329 |

Every burst fell in the last minutes of a widened unit, where the route
builds its parts. The build runs `encode_tasks` per range worker, and both
counts follow the unit's cores (the CPU share amendment lists encode tasks
across range workers among what the share does not bound): 3 range workers
with 3 encode tasks each on the share's 3 cores, 4 with 4 on 4 cores, and 8
with 7 on 8 cores, from the units' built lines.

Widening bought the units little. Each was built by the scatter route,
and the time from its plan line to the route's "built the unit" line was:

| Units | Rows per unit | Planned to built | Rows per second | Source |
|---|---|---|---|---|
| 150k arm, `share_route`, 3 cores (3 units) | 57,978,136 to 58,868,434 | 365.0 to 375.4 s | 156,828 to 158,829 | measured 2026-12-18, issue #5328 |
| 160k arm, `deadline_widening`, 4 cores (4 units) | 48,724,719 to 50,715,606 | 303.6 to 325.5 s | 155,806 to 160,511 | measured 2026-12-18, issue #5328 |
| 150k arm, `deadline_widening`, 8 cores (1 unit) | 56,558,945 | 308.6 s | 183,268 | measured 2026-12-18, issue #5328 |
| 170k arm, `share`, 3 cores (4 units) | 38,924,156 to 40,515,641 | 264.4 to 283.8 s | 142,756 to 147,223 | measured 2026-12-18, issue #5328 |

On the 150k node, the 8-core unit built at 183,268 rows/s against 156,828
to 158,829 for the `share_route` units on 3 cores before and after it,
about 16% faster, and it was the only unit of the hour during which ingest
dropped lines. Across nodes, the 160k node's units on 4 cores built at the
same rate as the 150k node's on 3; the two nodes ingested at different
rates, so that comparison is weaker. Admission had priced these units at 2,164 to 2,615 s on the share
(their `share_estimate_secs`), about seven times what they took, because it
prices the two-level merge and the route built them (issue #5328 tracks the
estimate, and the route price amendment below changes it). So the deadline
that widening protected was not at risk, and
the cores it took were the ones ingest needed.

**Decision.** In `decide_admission_under_plan`, a unit planned under the
share (reason `share`, a limited plan) that fits at no grant on the share's
cores, with no other admitted unit running, is decided by whether it can
take the scatter route, the same `route` the CPU share amendment's share
route reads (`rlog::scatter_route_available`, and no `route_refused` or
`share_route_abandoned` record on the bucket's learned state; nor, since
the route price amendment below, a `route_priced_abandoned` record):

```mermaid
flowchart TD
    A[unit planned under the share fits at no grant on the share's cores] --> B{can take the scatter route?}
    B -- yes --> C["share_route: force-admitted alone on the share's cores, k = 1"]
    B -- no --> D{fits at a count above the share?}
    D -- yes --> E["deadline_widening: the least count that fits"]
    D -- no --> F["deadline_widening: the whole machine, fits false"]
```

1. It can take the route: it is force-admitted alone on the share's cores
   at `k = 1` with the whole merge budget, with reason `share_route`,
   whether or not a count above the share would fit. This was the CPU share
   amendment's path for a unit that fits at no count; it is now the path
   for every unit that can take the route.
2. It cannot: unchanged. Admission searches upward from one core above the
   share for the least count at which a lone unit fits and plans it there
   with reason `deadline_widening`, and a unit that fits at no count is
   force-admitted on the whole machine.

The upward search still runs for a unit held on the share, only to report
it: the plan line's `deadline_fits` says whether some count above the share
would have fit, as it does for a widened unit, so a reader can tell a unit
held on the share by this amendment (`share_route` with `deadline_fits`
true) from one that fit nowhere (`deadline_fits` false). Such a unit is
admitted with an estimate past the admission limit, so it logs the same
warn line as every forced admit.
`ravel_maintain_compaction_deadline_widened_total` keeps its meaning, the
units planned `deadline_widening`, and so no longer counts a unit that can
take the route. Nothing else in the CPU share amendment changes: idle
widening, a unit that fits at some grant on the share, the exclusivity of
a widened or `share_route` unit, and the two learned records. (The
route price amendment below adds a third record and prices the one-unit
grant of a unit that can take the route with the route model.)

**Why the learned records are enough.** The CPU share amendment's reason
for widening was a unit that fits only above the share and would be
stopped on every tick of a node that never goes idle. A unit held on the
share that the route then cannot build is covered by the two records that
amendment already keeps. A refusal by the route is recorded
(`route_refused`), and the first lifetime abandon of a `share_route` run is
recorded (`share_route_abandoned`). Either sends the bucket's next attempt
down path 2. So the cost of holding a unit on the share is at most one
attempt that does not finish, for a unit the route refuses or that
overruns its lifetime there. The route's own lifetime check prices the
route with the route model, so it refuses a unit that cannot finish on the
share's cores before the unit spends its lifetime.

**Rejected: gate widening on ingest load.** Issue #5325 asked for widening
to stop while ingest is under load. A unit planned with reason `share` is
already one planned while ingest was active, within the last
`--maintain-ingest-idle-secs`; a process idle longer gets idle widening
first. A load gate would therefore need a second state, "active and
loaded", read from a signal this crate does not have (the ingest
admission's pending bytes or the memory gate, in ravel-ingest and
ravel-server), a threshold no run has calibrated, and a decision taken once
at plan time for a unit that then runs for minutes while the load moves.
In the measurement above, widening a route unit bought at most 16% of its
build time and cost ingest millions of lines at each rate measured, so the
simpler rule removes the cause without a new signal.

**Rejected: widen only when the share estimate passes the lifetime.**
Comparing the share estimate with the whole lifetime rather than the
admission limit would have held the measured units on the share, since
2,615 s is under 3,600 s. It keeps the decision on an estimate seven times
high for route units, so a larger route unit would still be widened for
a deadline it was not at risk of missing. It also changes what the
admission limit means for units that cannot take the route, which the
measurement says nothing about.

**Rejected here, tracked separately: price route units with the route
model.** With an estimate that matched the route, the measured units would
have fit at the share and been planned `share`. That fixes admission's
deferrals too, and is issue #5328. It needs admission to know, before the
merge, whether a unit's geometry sends it to the two-level merge and
whether the route's merge-time checks will pass. This amendment does not
depend on it. (The route price amendment below prices the one-unit grant
without knowing either, and records a lifetime abandon of a run admitted on
that price, so a miss costs one attempt.)

**Consequences.**

- On an 8-core node at the default share, every unit planned while ingest
  is active that can take the route is planned on the share's 3 cores, and
  its workers and encode tasks are derived from 3. The CPU share
  amendment's list of what the share does not bound still applies, so this
  bounds the work the unit starts, not the CPU it uses. Whether that
  leaves ingest drop-free at 150,000 lines/s is predicted from the tables
  above, not measured; a rerun at that rate is the acceptance for issue
  #5329.
- This amendment alone may not reach that. In the same 150,000 lines/s arm,
  one full-hour unit of eight shed ingest in the last 7 minutes of its build
  while planned on the share's 3 cores, with 3 range workers of 3 encode
  tasks each and the unit CPU budget off (`cpu_budget_cores=0`, the
  default), so holding a unit on the share is not enough by itself (issue
  #5326 comment 7832760498). Whether bounding the build's CPU to the share
  with `--maintain-unit-cpu-budget` removes that burst is measured there
  before any default changes. (The foreground protection amendment below
  names the run that decides the default.)
- A route unit that would have fit on 4 cores and not on 3 takes about as
  long as before, by the table above. One that would have fit only on more
  cores than that takes longer, by up to the 16% the single 8-core unit
  measured (predicted from one unit).
- Still widened while ingest is active: a unit that cannot take the route,
  either because the route is off (`--no-maintain-rlog-scatter`, no
  scratch directory, or a configuration the route's first check rejects)
  or because its bucket holds a route refusal or a
  `share_route` abandon. (`ravel-cli maintain` turns the route off but
  installs no unit pacing, so its units are planned under no share and
  never widened.) No run has measured ingest
  against those units; a load gate for them stays open (rejected above
  for route units only).
- A unit held on the share whose geometry merges in one level, or that
  the route refuses, runs that merge on the share's cores. If it overruns
  its lifetime the abandon is recorded and its next attempt is widened, so
  one attempt can be lost where the CPU share amendment would have widened
  it at once (predicted; no run has measured it).

**Tests.** In `crates/ravel-maintain/src/compact.rs`:

- `a_ramp_hour_route_unit_is_held_on_the_share`: a limited plan of 3 of 8
  cores, an estimate of 2,226.0 s at 3 cores and 2,095.2 s at 4 (the 160k
  arm's first ramp-hour unit), the 2,160 s limit. With `route` true the
  decision is a forced admit at `grant_for(budget, 3, 1)` with widening
  `share_cores` 3, `cores` 3, `route` true and `fits` true, and the plan is
  reason `share_route` on 3 cores. With `route` false it is a
  `deadline_widening` admit on 4 cores, `fits` true. With ingest idle past
  the idle period the plan is `idle_widening` on 8 and no widening is
  attempted.
- `deadline_widening_plans_run_d_at_the_least_cores_that_fit` keeps run
  D's figures for `route` false and no longer asserts that the route makes
  no difference: with `route` true run D is held on the share's cores with
  reason `share_route` and `fits` true.
- `share_route_holds_a_first_attempt_on_the_share_when_no_count_fits`: its
  last unit, run D with its stream estimate known and the route available,
  is held on the share with reason `share_route`, where it was widened to
  4. (Since the route price amendment below that unit is 234,000,000 rows:
  run D's 117,000,000 fit at the route price.)
- Unchanged, since each unit they plan either is priced with `route` false
  (the route off, no scratch root, or a learned refusal or abandon) or fits
  at no count up to the whole machine, where the rule was already
  `share_route`:
  `without_the_route_a_unit_that_fits_nowhere_takes_the_whole_machine`,
  `a_route_refusal_prices_the_next_attempt_without_the_route`,
  `a_share_route_abandon_is_kept_until_the_bucket_is_forgotten` and
  `a_share_route_unit_stopped_by_the_after_plan_estimate_is_widened_next`.
  `a_deadline_widened_unit_runs_alone` and
  `a_deadline_widened_unit_logs_its_cores_and_estimates` keep passing only
  if their configuration has no scratch root, so the route is unavailable;
  the task that implements this amendment checks that and, where it has
  one, prices the unit with `route` false explicitly.

## Amendment (2026-12-19): the route price amendment, admission prices the one-unit grant of a unit that can take the scatter route with the route model (#5328)

<!-- amendment-applies: sections="Amendment (2026-12-12): the route lifetime model amendment, the scatter route's lifetime check prices the route (#3853)|Amendment (2026-12-11): the CPU share amendment, compaction yields cores to ingest in the default mode (#3853)|Amendment (2026-12-14): the default share amendment, the default CPU share is 3 of 8 cores (#3853)|Amendment (2026-12-14): the idle cores amendment, a route unit may run above its share on idle low-priority cores (#3853)|Amendment (2026-12-18): the route-first amendment, a unit that can take the scatter route is held on the share, not widened (#5325)" pointer="route price amendment" -->
<!-- amendment-supersedes: phrase="admission prices a unit with it whether or not the route will" pointer="route price amendment" -->
<!-- amendment-supersedes: phrase="A run planned with any other reason records no abandon" pointer="route price amendment" -->
<!-- amendment-supersedes: phrase="keep the two-level model, with the budget on or off" pointer="route price amendment" -->

The route-first amendment holds a unit that can take the scatter route on the
share and leaves its price alone. Admission went on pricing every grant with
the two-level model, about seven times what the route takes to build a unit,
and that amendment listed pricing with the route model as rejected there and
tracked in issue #5328. This amendment decides it.

**Why: the measurement.** The eight ramp-hour units of the route-first
amendment were each built by the route. Admission's price is each unit's
`share_estimate_secs`, the two-level model on the share's 3 cores. The route
model is `estimate_route_secs` with as many spill and range workers as the
unit had cores; it is computed here, not measured. Planned to built is the
time from the unit's plan line to the route's "built the unit" line.

| Unit | Cores | Rows | Admission's price (s) | Route model (s) | Planned to built (s) | Measured over route model | Source |
|---|---|---|---|---|---|---|---|
| 150k arm, shard 2, `share_route` | 3 | 58,171,403 | 2,583.7 | 401.38 | 367.3 | 0.915 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 150k arm, shard 3, `share_route` | 3 | 57,978,136 | 2,575.1 | 400.05 | 365.0 | 0.912 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 150k arm, shard 1, `share_route` | 3 | 58,868,434 | 2,614.7 | 406.19 | 375.4 | 0.924 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 160k arm, shard 2, `deadline_widening` | 4 | 50,118,150 | 2,226.0 | 259.36 | 315.6 | 1.217 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 160k arm, shard 0, `deadline_widening` | 4 | 48,724,719 | 2,164.1 | 252.15 | 303.6 | 1.204 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 160k arm, shard 3, `deadline_widening` | 4 | 49,949,467 | 2,218.5 | 258.49 | 319.0 | 1.234 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 160k arm, shard 1, `deadline_widening` | 4 | 50,715,606 | 2,252.6 | 262.45 | 325.5 | 1.240 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 150k arm, shard 0, `deadline_widening` | 8 | 56,558,945 | 2,512.1 | 146.35 | 308.6 | 2.109 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |

On the share's 3 cores the units took 0.912 to 0.924 of the route model. On
more cores the model is low: the units took 1.20 to 1.24 of it on 4 cores and
2.11 of it on 8.

Two full-hour units were then measured on n2d-standard-8 nodes (the def10
run), each planned `share_route` at `k = 1` on the share's 3 cores and built
by the route. Arm a ran with the unit CPU budget off, the default, and arm b
with it on. The two-level price is the model at `k = 1` on 3 cores with 3
level-1 workers and 1 level-2 worker, computed here, and so are the two route
model columns.

| Unit | Unit CPU budget | Rows | Two-level price (s) | Route model, budget off (s) | Route model, budget on (s) | Planned to built (s) | Source |
|---|---|---|---|---|---|---|---|
| def10 arm a, full hour | off | 131,860,760 | 5,856.7 | 909.84 | does not apply | 834 | measured 2026-12-19, def10 node logs; issue #5326 readout pending |
| def10 arm b, full hour | on | 137,262,256 | 6,096.6 | 947.11 | 1,519.04 | 977 | measured 2026-12-19, def10 node logs; issue #5326 readout pending |

Arm a took 0.917 of the route model, as the ramp-hour units did. Arm b
took 0.64 of the budgeted model, the one admission uses with the budget on,
and 1.03 of the model for a unit with no budget. Each took under a sixth of
its two-level price.

**Decision.**

1. Under a limited share plan (reason `share`, on fewer cores than are
   usable), the one-unit-at-a-time (`k = 1`) grant of a unit the route is
   available to is priced by the route model; other grants keep the two-level
   price. "The route is available" is the `route` the route-first amendment
   reads, with the record of point 5 added. The model is the route lifetime
   model amendment's, `rows x 13.1 / min(Ws, share) + rows x 7.6 / min(Wr,
   share)` microseconds, and under the unit CPU budget the idle cores
   amendment's budgeted one. `Ws` and `Wr` are the spill and range workers the
   route would size for that grant, the whole merge budget on the share's
   cores, from the bucket listing (`route_unit_estimate` in
   `crates/ravel-maintain/src/compact.rs`). (A unit on the low-priority pool
   of the low-priority amendment below can run more spill workers than this
   count; the price is the same, since the model divides by `min(Ws,
   share)`.) Where the route's sizing refuses
   the unit at that grant, the grant keeps the two-level price.
2. The search over `k` does not change. A grant of `k` of 2 or more is priced
   as before, so a unit that fits there still runs there, and a unit that does
   not is decided at `k = 1` on the share's cores, as before. No unit's `k`,
   resident ceiling or cores change. What changes for a unit decided at `k =
   1` is its estimate, whether it is forced, and its reason.
3. `share_route` applies when that `k = 1` route price passes the admission
   limit, 2,160 s by default. The unit is then force-admitted alone on the
   share's cores, as the route-first amendment decides. A unit whose `k = 1`
   route price fits is planned `share` on the same cores, is not forced and
   logs no forced-admit warn line.
4. Whole-machine plans (idle widening, `--mode maintain`, a share of 1.0) keep
   the two-level price at every grant. The route model is low by 2.11 on 8
   cores, more than the 1.67 that the 0.6 admission fraction absorbs.
5. A lifetime abandon of a route-priced run is recorded
   (`route_priced_abandoned`), and the next attempt is priced two-level. A
   route-priced run is one admitted on a route model estimate and not planned
   `share_route`. The record is written at whichever check stops the run, the
   same checks that write `share_route_abandoned`, and it lasts as long as the
   bucket's learned state. A bucket holding it is priced as the other two
   records price it: as a unit that cannot take the route.
6. The plan line `compaction unit planned under a CPU share` gains
   `estimate_secs` and `estimate_model` (`route` or `two_level`) for an
   admitted unit, and the forced-admit warn line gains `estimate_model`.

**What admission still does not know.** The route-first amendment said pricing
with the route model needs admission to know, before the merge, whether a
unit's geometry sends it to the two-level merge and whether the route's
merge-time checks will pass. It knows neither, and this amendment does not
wait for it. A unit that merges in one level is priced by a model for a path
it does not take, and a unit the route refuses runs the two-level merge on the
share's cores. A refusal is already recorded (`route_refused`). An overrun is
recorded by point 5. So a wrong price costs a bucket one attempt, as holding a
unit on the share already could.

**The model's band.** Measured wall time over the route model:

| Shape | Measured over model | Band | Source |
|---|---|---|---|
| 3-core share, budget off, 3 ramp-hour units of 58.0 to 58.9 million rows | 0.912 to 0.924 | 0.85 to 1.00 | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 3-core share, budget off, 1 full-hour unit of 131,860,760 rows | 0.917 | 0.85 to 1.00 | measured 2026-12-19, def10 node logs; issue #5326 readout pending |
| 3-core share, budget on, 1 full-hour unit of 137,262,256 rows, against the budgeted model | 0.64 | none set | measured 2026-12-19, def10 node logs; issue #5326 readout pending |
| 2-core share, budget off, 5 units of 61.4 to 105.5 million rows, spill and build only | 0.96 to 0.99 | none set | measured 2026-12-12, issue #3853 comment 7658540811 |
| 4 cores, budget off, 4 units | 1.20 to 1.24 | outside | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| 8 cores, budget off, 1 unit | 2.11 | outside | measured 2026-12-18, issue #5316 comment 7830812017 (issue #5328's table) |
| a share of more than 3 cores, such as 6 of 16 | not measured | none set | predicted: low by at least the 4-core figure |

The 0.85 to 1.00 band is the one the ravel-maintain test
`route_estimate_prices_the_ramp_hour_share_route_unit` holds the model to; its
lower edge is margin and is predicted. A unit priced at the limit that runs
1.67 times longer still ends inside the lifetime. A `share_route` unit's
`deadline_fits` is now computed with the route model on 4 to 8 cores, where
the model is low, so it reports and decides nothing, as before. (Every row
above is of units at the default priority. No unit on the low-priority pool
of the low-priority amendment below has been measured against the model.)

**Rejected: price every grant with the route model.** A ramp-hour unit of
58,171,403 rows is priced at 1,204.15 s on one core by the route model and
would fit at `k = 3`, three units at a time on one core each. By the model
that buys no throughput, and four shards of 87 to 104 million rows would take
more than 3,600 s that way where one at a time on 3 cores takes under 2,900 s
(predicted). It would also change which units run together, which no run has
measured.

**Rejected: search a unit that can take the route at `k = 1` only.** That
keeps large units as they are and moves small ones: a unit of 33,000,000 rows
fits the two-level price at `k = 3` on a 3-core share (2,155.05 s on one core)
and runs there today, three at a time. A search held to `k = 1` would run such
units one at a time, and no run has measured that.

**Consequences.**

- On an 8-core node at the default share, a full-hour unit of 137,262,256 rows
  does not fit at `k = 3` or `k = 2` (8,963.8 s on one core by the two-level
  model). Its `k = 1` grant is priced at 947.11 s, or 1,519.04 s under the
  unit CPU budget, where it was 6,096.6 s. It is planned `share` at `k = 1` on
  the share's 3 cores, where it was `share_route`, forced. Its grant and cores
  are the same (predicted from the models; pinned by the tests below).
- `share_route` starts at 313,043,479 rows on a 3-core share and 208,695,653
  on a 2-core share with the budget off, and at 195,180,723 rows on a 3-core
  share with it on (predicted from the model).
- A unit whose `k = 1` route price fits waits for the merge budget like any
  unit that fits a grant: while other units run it is deferred with
  `reason="no_slots"`, where it was `reason="estimate"`.
- A unit planned `share` at `k = 1` is not marked exclusive. It holds the
  whole merge budget, so no other logs or audit unit is admitted while it
  runs, as with any `k = 1` unit.
- `ravel_maintain_compaction_deadline_widened_total` also counts an attempt
  planned `deadline_widening` after a `route_priced_abandoned` record.
- The rerun that is issue #5329's acceptance will see full-hour units planned
  `share` where it saw `share_route`. Their grant and cores are the same, so
  this amendment does not change what that run measures.
- Not measured: a unit that merges in one level and is priced by the route
  model, and the route price on a share of more than 3 cores.

**Tests.** The change for issue #5328 adds these to
`crates/ravel-maintain/src/compact.rs`:

- `a_full_hour_route_unit_is_admitted_on_the_share_at_the_route_price`: the
  137,262,256-row unit on 3 of 8 cores is admitted at `k = 1`, not forced, at
  the route model's 947.11 s; with a route refusal recorded it is widened to
  all 8 cores on the two-level price.
- `route_pricing_changes_no_grant`: over unit sizes from 3,000 to 900,000,000
  rows, each unit's grant and cores equal those the two-level price gives; a
  33,000,000-row unit stays at `k = 3` on the two-level price.
- `share_route_starts_where_the_route_price_passes_the_limit`: the row counts
  of the second consequence, one below and at each.
- `route_pricing_leaves_whole_machine_plans_alone`: point 4.
- `unit_estimate_sizes_the_route_from_the_shape`: the workers follow the grant
  and the largest input, a refused sizing keeps the two-level price, and only
  a one-unit grant is route-priced.
- `a_lifetime_abandon_of_a_route_priced_share_run_is_recorded` and
  `a_route_priced_share_unit_abandoned_at_publish_is_widened_next`: point 5,
  at a deadline check, at the after-plan estimate check and at publish.
- `a_route_priced_unit_logs_its_estimate_and_model`: point 6.

The tests of the CPU share and route-first amendments keep their names. Five
of them plan a larger or smaller unit than before, because run D's 117,000,000
rows now fit at the route price:
`share_route_holds_a_first_attempt_on_the_share_when_no_count_fits`,
`a_route_refusal_prices_the_next_attempt_without_the_route`,
`a_share_route_abandon_is_kept_until_the_bucket_is_forgotten`,
`a_share_route_unit_stopped_by_the_after_plan_estimate_is_widened_next` and
`a_lifetime_abandon_of_a_share_run_records_nothing`.
`a_route_unit_held_on_the_share_logs_deadline_fits_true` runs under a lower
limit.

## Amendment (2026-12-19): the low-priority amendment, a scatter route unit held on the CPU share can run its CPU-bound steps on low-priority threads with a permit per usable core (#3853)

<!-- amendment-applies: sections="Correction (2026-12-07): the #4982 correction, the scatter route's workers fit the ceiling|Amendment (2026-12-12): the route lifetime model amendment, the scatter route's lifetime check prices the route (#3853)|Amendment (2026-12-11): the CPU share amendment, compaction yields cores to ingest in the default mode (#3853)|Amendment (2026-12-14): the unit CPU budget amendment, a route unit's CPU-bound steps can be bounded to its core share (#3853)|Amendment (2026-12-14): the idle cores amendment, a route unit may run above its share on idle low-priority cores (#3853)|Amendment (2026-12-15): the measured idle CPU amendment, the idle tier admits a step only on measured idle physical cores (#5202)|Amendment (2026-12-19): the route price amendment, admission prices the one-unit grant of a unit that can take the scatter route with the route model (#5328)" pointer="low-priority amendment" -->
<!-- amendment-supersedes: phrase="The spill runs the largest count, up to the core share" pointer="low-priority amendment" -->
<!-- amendment-supersedes: phrase="scratch reads run on the blocking pool either way" pointer="low-priority amendment" -->
<!-- amendment-supersedes: phrase="units run on the runtime threads ingest uses" pointer="low-priority amendment" -->

The unit CPU budget amendment holds a route unit's CPU-bound steps to its
core share, and keeps its own default off until a follow-up moves those
steps to low-priority threads. The idle cores amendment put only the steps
above the share on low-priority threads, and the measured idle CPU amendment
then found no idle physical core for them on the 8-vCPU, 4-core benchmark
node. This amendment is the follow-up, as a setting of its own: every step
the budget counts runs on the low-priority pool, with no cap at the share.
It is off by default and changes nothing at default configuration.
(`ravel-server` turns it on by default since the selected default amendment
below.)

**Why: the measurement.** Two n2d-standard-8 nodes, 8 vCPUs on 4 physical
cores, ran image `def10-c6d4b228e` at 150,000 log lines/s for 7 hours, each
on its own empty bucket: arm a with no flags and arm b with
`--maintain-unit-cpu-budget` (the def10 run, measured 2026-12-19, issue
#5326 comment 7875845453). The bands are the ones that run pre-registered,
as its readout states them.

| Figure | Arm a, defaults | Arm b, unit CPU budget | Pre-registered band, a then b | Source |
|---|---|---|---|---|
| Full-hour units counted, and lines dropped in them | 18 units, 0 dropped | 17 units, 0 dropped | 0 to 3 of 16 units with drops; 0 | measured 2026-12-19, issue #5326 comment 7875845453 (E3) |
| Server CPU over the 7 minutes before each unit's built line, of 8 | 7.31 to 7.58 | 6.35 to 6.82 | 7.0 to 8.0; 5.7 to 6.8 | measured 2026-12-19, issue #5326 comment 7875845453 (E2) |
| Server CPU with ingest alone, 10-minute windows, one figure for the run | 2.76 to 3.10 | 2.76 to 3.10 | 2.75 to 3.2 | measured 2026-12-19, issue #5326 comment 7875845453 (E2) |
| Time to compact one hour, its first plan line to its fourth built line | 3,518, 3,528, 3,533 and 3,536 s | 3,910 and 3,967 s, then the hours overlapped | 3,300 to 3,700 s; 4,000 to 5,200 s | measured 2026-12-19, issue #5326 comment 7875845453 (E4) |
| One unit, plan line to built line | 822 to 908 s | 924 to 1,001 s | 800 to 1,050 s; 1,000 to 1,300 s | measured 2026-12-19, issue #5326 comment 7875845453 (E4) |
| One unit's build, the spill's "wrote the unit's rows" line to the built line | 361 to 403 s | 464 to 497 s | 340 to 520 s; 530 to 680 s | measured 2026-12-19, issue #5326 comment 7875845453 (E4) |
| Ingest's async workers, wait over run, with ingest alone | 0.07 to 0.09 | 0.07 to 0.09 | none in the readout | measured 2026-12-19, issue #5326 comment 7875845453 (E5) |
| The same in the units' build tails | 1.05 to 1.09 | 0.59 to 0.63 | none in the readout | measured 2026-12-19, issue #5326 comment 7875845453 (E5) |
| CPU pressure, `some`, with ingest alone | 0.015 to 0.022 | 0.015 to 0.020 | none in the readout | measured 2026-12-19, issue #5326 comment 7875845453 (E5) |
| The same in the units' build tails | 0.44 to 0.47 | 0.175 to 0.19 | none in the readout | measured 2026-12-19, issue #5326 comment 7875845453 (E5) |
| Oldest backlog when the load ended | about 568 s | about 7,100 s | none in the readout | measured 2026-12-19, issue #5326 comment 7875845453 (E4) |

Two figures are derived here from those rows and are not in the readout:

- *Before the build.* Plan to built less the build is a unit's reads, plan
  and spill together: 461 to 505 s in arm a (822 less 361, and 908 less
  403), about 56% of its plan to built, and 460 to 504 s in arm b. The
  readout gives ranges and no per-unit pairs, so the share is approximate.
- *The build's CPU.* The tail's cores less the cores of ingest alone, times
  the build's seconds, at the midpoint of each range: (7.445 - 2.93) x 382
  is about 1,725 core-seconds in arm a, and (6.585 - 2.93) x 480.5 is about
  1,756 in arm b. The 7-minute tail is not exactly the build's interval, so
  this is approximate too.

At defaults a unit planned on 3 cores used about 4.5 cores above ingest
through its build. Ingest's async workers then waited about 13 times longer
for each second they ran than with ingest alone, and compaction kept up with
about 2% of the hour to spare. The budget's 3 permits cut that wait to about
7.5 times, and the node fell behind by about 6 minutes an hour. By the
derived figure the build took about the same CPU in both arms, so the cap
moved the work later and removed none of it.

The sampler's async class is not ingest alone, as the readout says. At
default settings compaction's steps run on the two thread classes ingest
uses, at their priority:

- The window step runs on the range worker's own task (`Unbudgeted::Inline`,
  `crates/ravel-maintain/src/rlog/scatter_build.rs:450`, from the calls at
  `:1829` and `:1850`). A range worker is a task of the runtime that started
  it (`:2328`), in `ravel-server` the main one
  (`services/ravel-server/src/main.rs:40`), whose workers the sampler counts
  as async.
- The scratch reads (`scatter_build.rs:404`, called at `:867`), the spill's
  steps (`crates/ravel-maintain/src/rlog/scatter_spill.rs:1130`) and the read
  gate's jobs, a part's encode and read-back among them
  (`crates/ravel-cpu-gate/src/lib.rs:322`), run on tokio's blocking pool,
  which also runs the write gate's ingest encodes (I3).

So the scheduler cannot tell a compaction step from ingest work, and the two
ways to keep ingest ahead that exist today both cost throughput: the share
bounds what is started, and the budget bounds what runs.

**Decision.**

L1. *The setting.* `CompactorConfig::rlog_unit_cpu_low_priority`, default
`false`, which `ravel-server` sets from `--maintain-unit-cpu-low-priority`.
`ravel-server` refuses to start with that flag and
`--maintain-unit-cpu-budget` together, with a message naming both, and so
with `--maintain-unit-cpu-idle-cores`, which needs the budget. A
configuration that sets both settings, which only a caller other than the
server can build, runs the budget as B1 says, and this setting changes
nothing there.

L2. *Which units.* A unit the scatter route takes whose CPU plan is limited,
on fewer cores than are usable, with reason `share` or `share_route`. No
other unit: not one planned on the whole machine (idle widening, `--mode
maintain`, a share of 1.0), not a deadline-widened unit on any core count,
and not a unit the two-level merge builds, the fallback after a route
refusal included. A deadline-widened attempt is what follows a unit that did
not finish on the share, so it keeps the threads and the priority it has
today.

L3. *The pool and its priority.* The steps run on the idle cores amendment's
maintenance CPU pool (I3): `ravel-maint-cpu-N` threads, as many as there are
usable cores, which the first unit of L2 starts when no unit with an idle
tier has. Each thread sets its nice value to 19, as I3 says (after the idle
policy since the idle policy amendment below), and then reads
its nice value and its scheduling policy back from the kernel. The pool
counts as low priority only when its threads read back nice 19 or the idle
policy. When none does, and on any target but Linux, where this setting
starts no pool, a unit of L2 runs exactly as with the setting off, and the
process logs one warning.

The approval of this amendment asked for the idle scheduling policy
(`SCHED_IDLE`) first, with nice 19 as the fallback. This amendment does not
set that policy (see the idle policy amendment below). The workspace
forbids `unsafe` code, and the syscall wrapper `ravel-maintain` uses, rustix
1.1.6, does not implement
`sched_setscheduler`. Setting the policy needs a new dependency, which is a
decision of its own. Until then the fallback is what runs (see the idle
policy amendment below). The read-back
still reports the idle policy when the kernel says the pool's threads have
it, as they do when the process itself was started under it.

L4. *Permits.* A unit of L2 has as many permits as the process has usable
cores, its own, whatever its share. Each step of B2 holds one while it runs
and waits when none is free. Nothing measures idle CPU for it, so M1's
source is never asked, and the process keeps no count across such units.
What bounds the steps of all of them together is the pool's thread count,
the usable cores: a step that holds a permit can wait for a thread, and that
wait is in none of the fields. At the default share on 8 cores a unit plans
3 range workers of 3 encode tasks, so its build can ask for 3 x (1 + 3) = 12
steps at once, each worker's own step and its 3 encodes, and runs 8.

L5. *Where the steps run.* Every step of B2 runs on the pool under a permit:
the spill's decodes and pushes, and the build's entry listings, scratch
reads, window steps, part encodes and part read-backs. No step of such a
unit runs on a runtime worker or on tokio's blocking pool. An encode or a
read-back asks the read gate for nothing and is counted at the `compaction`
site neither as a job nor as an inline run, and the gate's inline floor is
not consulted, as I4 says of the idle tier. What B4 lists holds no permit
and runs where it ran: object store requests, the scratch extents' open,
finish and drop, the window plan's replay and the spill's read-ahead.

L6. *Spill workers.* A unit of L2 derives its spill workers as the #4982
correction says, with `max(share, P + 1)` in place of the core share: the
largest count up to it whose workers fit `U`, by the same check. `P` is
M4's capacity, the physical cores under the CPUs of the process's affinity
mask, capped by the usable cores. On the 8-vCPU, 4-core node at a share of
3 that is 5 where it was 3. With the mask or the topology unreadable the
cap is the share, as with the setting off, and the process logs that once.
A configured count runs as given, as before. A unit admitted at `k` of 2 or
more, on a 1-core share, derives up to `P + 1` too, checked against its own
ceiling. The range workers, the encode tasks and the window budget follow
the share, as before. The reason for the spill alone: its workers wait on
object store fetches as well as on cores, a configured count may already
pass the share (the measurement knobs amendment), and about 56% of a unit's
time from plan to built is before its build. One worker for each physical
core and one more is predicted, not measured, to keep those cores busy
through the waits.

L7. *The price.* The route's lifetime check and admission's route price
keep the route lifetime model, with no second model. `min(Ws, share)`
prices the spill at the share whatever `Ws` is, and admission still sizes
`Ws` at the share (`predicted_route_workers`), so no price and no admission
decision changes. That keeps the extra workers out of the price and says
nothing more: the model's constants were measured at the default priority,
and a unit that gets little CPU on low-priority threads can take longer
than its price. The deadline checks end such a unit as they end any
overrun, the records of the CPU share and route price amendments are
written as for any unit, and the next attempt, when it is widened, is off
the pool by L2.

L8. *The same parts.* Where a step runs changes nothing it computes. The
published parts, their order and their bytes are those of the route with
the setting off, at any spill worker count.

L9. *Failures.* As I6 says of a step under an idle permit: a step that
returns an error fails the unit with it, a panic resumes in the task that
asked for the step, so an encode that panics panics its range worker, and a
panic in a spill step is the invariant error of B6. The pool's thread
outlives the step and the permit is given back.

L10. *The fields.* The `scatter route built the unit` line gains two fields
and `spill_worker_bound` gains a value:

| Field | Meaning |
|---|---|
| `cpu_low_priority` | `true` for a unit that ran its steps under this amendment. `false` with the setting off, for a unit L2 leaves out, and for a unit whose pool has no low-priority thread. |
| `cpu_sched_policy` | What the pool's threads read back when it started: `nice19`, or `sched_idle` when the kernel reports the idle policy. `none` when `cpu_low_priority` is `false`. |
| `spill_worker_bound` | Also `physical_cores`, when the spill's count is the `P + 1` of L6. |

For such a unit the idle tier's fields carry its figures: `cpu_idle_cores`
is its permits, the usable cores, `cpu_idle_peak_running` the most held at
once, and `cpu_idle_busy_ns` and `cpu_idle_busy_oncpu_ns` the wall and
on-CPU time of its steps. `cpu_wait_ns` is the wait for a permit.
`cpu_budget_cores`, `cpu_peak_running`, `cpu_busy_ns` and
`cpu_busy_oncpu_ns` are 0, since the unit has no share permits.

**SMT.** A nice value, like the idle policy, orders threads that want the
same logical CPU. It does not arbitrate the two threads of one physical
core (M4). On the 8-vCPU, 4-core node, ingest alone used 2.76 to 3.10 of the
8 vCPUs, so a low-priority step will often run on the sibling of a core
ingest is using and take execution units from it. M4 kept the idle tier off
such cores for that reason. This amendment does not, and no run has
measured what it costs ingest.

**Predicted effect.** No run has measured this amendment. The def11 run is
to measure it against a control at defaults on the same node type. Its
pre-registration comment, posted before the load, holds the binding bands;
these are the planning figures.

| Figure | Measured at defaults, def10 arm a | Band, the pool with the spill at the share | Band, the pool and 5 spill workers | Source |
|---|---|---|---|---|
| Time to compact one full hour | 3,518 to 3,536 s | 3,520 to 3,700 s | 2,750 to 3,450 s | both bands predicted, planning pass of 2026-12-19, no derivation recorded; the defaults figure measured 2026-12-19, issue #5326 comment 7875845453 |
| Ingest's async workers, wait over run, in the units' build tails | 1.05 to 1.09 | 0.10 to 0.45 | none set | the band predicted, planning pass of 2026-12-19, no derivation recorded; the defaults figure measured 2026-12-19, issue #5326 comment 7875845453 |

The middle column is the pool's effect alone, and no configuration of
`ravel-server` gives it: the setting always raises the spill's cap (L6), and
no server flag sets the spill's worker count. It is here to say how much of
the last column is predicted to come from the spill.

**Not measured.** A unit's wall time on the pool, at any spill worker count.
Whether ingest waits less beside one, drops lines beside one, or slows on
the SMT siblings. How long a step holding a permit waits for a pool thread.
The route model against a unit on the pool. Any node but 8 vCPUs on 4
cores, and any spill count above the share on a real unit.

**Defaults.** The setting is off, and with it off every step runs where the
earlier amendments say it runs. (The selected default amendment below turns
it on in `ravel-server`.) Turning it on by default is a later
decision, taken on def11's result, and is not part of this amendment. (The
foreground protection amendment below takes that decision on run R2 and
ladder R3, where the pool is one arm.)

**Unchanged.** Admission's search, grants, cores and plans. The share, idle
widening, deadline widening and the share route. The route's eligibility,
refusals, scratch need and memory checks. The range workers, encode tasks
and window budget. The unit CPU budget and its idle tier, when they are on.
The two-level merge.

**Rejected: a count of low-priority permits across units.** I2 keeps one for
the idle tier. Here the pool's threads already bound the steps running at
once, and a tighter count would be a cap on low-priority work, which is the
thing def10's arm b measured falling behind.

**Rejected: raising the range workers or encode tasks past the share.** Each
range worker's memory share bounds them (the #4982 correction), and the
build is the smaller part of a unit's time.

**Tests.** The change that implements this amendment adds these.

In `crates/ravel-maintain/src/unit_cpu.rs`:

- `a_low_priority_budget_grants_every_permit_without_asking_the_cpu_source`:
  on a process whose CPU source reports no idle CPU, every permit of the
  budget is handed out at once, each a pool permit, the next request waits,
  and the source was asked 0 times (L4).
- `a_low_priority_step_runs_at_nice_19_on_a_pool_thread`, on Linux: the nice
  value read back inside a step is 19 on a thread named `ravel-maint-cpu-N`,
  and a tokio worker and a blocking thread keep theirs (L3).
- `the_pool_reports_the_scheduling_its_threads_read_back`: `nice19`,
  `sched_idle` and no low priority, from fixture `stat` text, and on Linux a
  started pool reports `nice19` (L3, L10; `sched_idle` since the idle policy
  amendment below).
- `a_panicking_low_priority_step_gives_its_permit_back` (L9).

In `crates/ravel-maintain/src/rlog/scatter_build.rs`:

- `every_step_of_a_low_priority_build_runs_on_the_maintenance_pool`: each
  step the build runs enters on a thread named `ravel-maint-cpu-N` and none
  on the runtime's thread; with the setting off the same build runs its
  window steps on the runtime's thread and no step on the pool (L5).
- `a_low_priority_build_asks_the_read_gate_for_nothing`: the gate's
  `compaction` site counts 0 jobs and 0 inline runs and two steps per part
  ran off the gate, where the same build with no budget counts two gate
  jobs per part (L5).
- `a_low_priority_build_runs_as_many_steps_as_it_has_permits_and_builds_the_same_parts`:
  on 4 permits with five encodes wanted, exactly 4 steps run at once, and
  the parts are the row path's (L4, L8).

In `crates/ravel-maintain/src/rlog/scatter_spill.rs`,
`every_spill_step_of_a_low_priority_unit_runs_on_the_maintenance_pool` (L5).

In `crates/ravel-maintain/src/rlog/scatter.rs`:

- `the_low_priority_pool_takes_only_share_and_share_route_units_with_a_low_priority_pool`:
  L1 and L2 as a table over the plan's reason and cores, the two settings
  and the pool, and L3's unit with no low-priority pool.
- `a_low_priority_unit_derives_five_spill_workers_on_eight_vcpus_of_four_cores`:
  L6's count and its bound at a share of 3, under a ceiling that holds 4,
  with the topology unreadable and with a configured count, and L7: the
  range workers stay 3, `predicted_route_workers` still gives 3 and 3, and
  the route model's seconds at 5 spill workers equal those at 3.

In
`crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`,
`f9_scatter_on_the_low_priority_pool_publishes_the_same_bytes_and_logs_its_fields`:
held on a share of 3 of 8 cores, a unit leaves the same objects with the
setting off, with it on, and with it on and no low-priority pool, at 3, 5
and 3 spill workers, and the route's line carries L10's fields in each leg
(L3, L6, L8, L10).

In `services/ravel-server/src/config.rs`,
`maintain_unit_cpu_low_priority_is_off_by_default_and_refused_with_the_unit_cpu_budget`
pins L1 (renamed to say `on` by the selected default amendment below).

## Amendment (2026-12-21): the idle policy amendment, the maintenance CPU pool sets SCHED_IDLE itself (#5377)

<!-- amendment-applies: sections="Amendment (2026-12-19): the low-priority amendment, a scatter route unit held on the CPU share can run its CPU-bound steps on low-priority threads with a permit per usable core (#3853)|Amendment (2026-12-14): the idle cores amendment, a route unit may run above its share on idle low-priority cores (#3853)" pointer="idle policy amendment" -->
<!-- amendment-supersedes: phrase="This amendment does not set that policy" pointer="idle policy amendment" -->
<!-- amendment-supersedes: phrase="Until then the fallback is what runs" pointer="idle policy amendment" -->
<!-- amendment-supersedes: phrase="started pool reports `nice19`" pointer="idle policy amendment" -->
<!-- amendment-supersedes: phrase="Each thread sets its nice value to 19, as I3 says" pointer="idle policy amendment" -->
<!-- amendment-supersedes: phrase="thread sets its own nice value to 19 before it takes a job" pointer="idle policy amendment" -->

The low-priority amendment's L3 records that its approval asked for the idle
scheduling policy (`SCHED_IDLE`) first, with nice 19 as the fallback, and
that setting the policy needed a new dependency, a decision of its own. This
amendment takes that decision: each thread of the maintenance CPU pool sets
the idle policy on itself, and nice 19 stays as the fallback.

**Why: the measurement.** Run def13 (readout on issue #5326, comment
7895556062) switched the pool's threads to `SCHED_IDLE` from a privileged
pod on a node of 8 vCPUs ingesting 150,000 log lines/s with
`--maintain-unit-cpu-low-priority`, beside an identical node whose pool ran
at nice 19.

| Figure | Pool under `SCHED_IDLE` | Pool at nice 19 | Source |
|---|---|---|---|
| Ingest's async workers, wait over run time, in the 7 minutes before each built line | 0.42 to 0.44 | 0.71 to 0.76 | def13, issue #5326 comment 7895556062 |
| Lines dropped | 0 | 0 | def13, issue #5326 comment 7895556062 |
| Time to compact the one full hour under load | 3,342 s | 3,217 s | def13, issue #5326 comment 7895556062 |

So under the idle policy ingest's async workers waited about 40% less for
each second they ran, and the one hour measured compacted 125 s (about 4%)
slower. One hour is one sample, so that last figure says the hour still
compacted inside the hour and not more.

**Decision.**

P1. *The setter.* On Linux, `set_idle_policy` in
`crates/ravel-maintain/src/unit_cpu.rs` calls
`thread_priority::set_thread_priority_and_policy` with
`thread_priority::thread_native_id()`, `ThreadPriority::Min` and
`ThreadSchedulePolicy::Normal(NormalThreadSchedulePolicy::Idle)`, which
sets the policy of the calling thread, and returns its error as text. Off
Linux it does nothing and returns `Ok`.

P2. *The order.* Each pool thread, before it takes a job, (a) calls the
setter, (b) lowers its nice value to 19 exactly as I3 says, with the same
failure handling (a thread that cannot lower it takes no job), and (c)
reads its nice value and policy back from `/proc/self/task/<tid>/stat`, as
L3 says. The order is required. After it sets the policy the crate sets the
thread's nice value to 0, so nice 19 has to come after it. A pool thread
starts at its spawner's nice value, normally 0, and then the reset succeeds
on any thread; it is refused only on an unprivileged thread that started
above nice 0, and then the call returns an error after the policy was
applied. A refused policy returns before the
crate touches the nice value, so the fallback still ends at nice 19.

P3. *The read-back decides.* Whether the policy took is judged by the
read-back alone, the policy equal to `SCHED_IDLE` (5), never by the
setter's result, which can be an error after the policy was applied (P2).
The pool's priority (L3, L10) is computed from the readings as before:
`sched_idle` when every thread that takes jobs reads back the idle policy,
`nice19` when each reads back the idle policy or nice 19 and not every one
the idle policy.

P4. *The fallback.* A pool thread on Linux that reads back any other policy
still takes jobs at nice 19. The process then logs one warning, once per
process: "a maintenance CPU pool thread could not set the idle scheduling
policy; the pool runs at nice 19", with the setter's error, if it returned
one, as the `policy_error` field. The pool then reports `nice19`, and the
`scatter route built the unit` line's `cpu_sched_policy` says so.

P5. *The dependency.* `thread-priority` 3.1.1 (MIT), a dependency of
`ravel-maintain` on Linux only, through the workspace's
`[workspace.dependencies]`. rustix 1.1.6, the syscall wrapper
`ravel-maintain` already uses, and nix, at both versions in the lockfile
(0.26.4 and 0.31.3), do not wrap `sched_setscheduler`, and `unsafe` code is denied workspace-wide, so a
crate whose safe API wraps the call is the one route. Its `windows`
dependency enters the lockfiles, which are target-independent, and is built
for Windows targets only. The user approved this change and this dependency
on 2026-12-20.

P6. *Who it changes.* The pool is the one I3 describes, and both settings
that run steps on it share it: `--maintain-unit-cpu-low-priority` (the
low-priority amendment) and `--maintain-unit-cpu-idle-cores` (the idle
cores amendment). Both change, and only for a process that runs with one
of them. Neither default changes: both flags stay off. (The selected default
amendment below turns the low-priority setting on in `ravel-server`.)

P7. *The test seam.* `MaintainCpuPool::start` passes the real setter. The
pools `start_reporting` starts, which tests use to state a priority, pass a
setter that does nothing, so they never run under the idle policy. Tests
start a pool with any setter through `start_with_policy_setter`, which
`start` itself calls.

**Not measured.** The idle cores tier under the idle policy. Any node but
the def13 node type. An unprivileged pod under load: the tests below set the
policy from an unprivileged thread (uid 999, no capabilities, Linux 7.0.0,
2026-12-20), so the kernel grants it there, but no run has measured ingest
beside such a pod.

**Unchanged.** Everything else the low-priority and idle cores amendments
decide: which units, the permits, where the steps run, the spill workers,
the price, the parts and their bytes, the failures, and the line's fields.

**Tests.** In `crates/ravel-maintain/src/unit_cpu.rs`, on Linux:

- `a_started_pool_runs_its_threads_under_the_idle_policy`: a job on each of
  a started pool of 2's threads reads back `SCHED_IDLE` and nice 19, and the
  pool reports `sched_idle`; a pool whose setter records the thread's nice
  value finds each thread still at the test thread's nice value when it set
  the policy, so nice 19 came after it (P1, P2).
- `a_refused_idle_policy_leaves_the_pool_at_nice_19`: a pool whose setter
  applied the policy and then returned an error reports `sched_idle` and
  logs no warning; a pool of 2 whose setter is refused has both threads take
  jobs, each reading nice 19 and another policy, reports `nice19`, and logs
  the warning with the setter's error once; a second refused pool logs no
  second warning (P3, P4).
- `the_pool_reports_the_scheduling_its_threads_read_back`: a started pool
  now reports `sched_idle` (P3).
- `a_low_priority_step_runs_at_nice_19_on_a_pool_thread` and
  `an_idle_step_runs_at_nice_19_on_a_pool_thread_and_a_share_step_does_not`,
  unchanged, still read nice 19 inside a step on a pool thread (P2).

## Amendment (2026-12-23): the widened route measurement amendment, a knob, unset by default, lets a unit the single-level merge would build try the scatter route first (#5201)

<!-- amendment-applies: sections="D0. Refuse or route|Amendment (2026-12-06): the scatter route amendment, one decode and one encode per row for unkeyed buckets (#4937)" pointer="widened route measurement amendment" -->

The scatter route takes only a unit D0 would otherwise send to the two-level
merge. Issue #5201 asks whether the route should also build units the
single-level merge builds today. Answering that needs both merges run over
the same unit at the same resident ceiling, and no setting allowed it: at a
ceiling that holds the unit resident, the route was not reached. This
amendment adds the setting. It changes no default and decides nothing about
turning the wider route on.

**The rule.** `CompactorConfig::rlog_scatter_min_unit_rows` is `None` by
default. A unit D0 does not refuse tries the scatter route first when all
five of these hold (`scatter_widened` in `crates/ravel-maintain/src/rlog.rs`):

1. `rlog_scatter_route` is on;
2. the knob is `Some(n)`;
3. the unit holds at least `n` input records, by its inputs' footers;
4. its read plan is resident or fetch-per-pass, not cursor;
5. no input carries a sort descriptor, and the route's configuration check
   passes: a stored-size target at or above the memory split target, range
   cutting on, and a scratch directory (`scatter::widen_eligible`).

The rule is asked where D0 is: by compaction, and by L0 format migration,
which builds its output through the same `RlogCodec::build_parts`. What this
amendment says of a unit holds for a migration unit too, the scratch fault and
the `NotBuilt` stamp below included. The erasure rewrite and the force-2
re-encode do not ask D0, so they do not ask this either. A cursor plan D0
leaves alone stays on the single-level merge.

**The fallback.** A unit of this kind that the route refuses runs the
single-level merge, as with the knob unset, and never the two-level merge. A
unit D0 refuses still falls back to the two-level merge. The refusal line
names which in its `fallback` field (`single_level` or `two_level`), and the
read mode line says in `scatter_widened` whether the rule held. A unit past
its deadline after the spill is abandoned as `before_part_put`, not
`between_levels`, since it has no levels.

**What it publishes.** The part keys, the part bytes and, with no count index
published, the compaction record are those of the single-level merge, whether
the route builds the unit or refuses it. The tests below hold this on their
fixtures. The count index is the exception, for a unit the route builds:

- with `count_index_build` on and `count_index_scatter_build` off, the unit
  reports `NotBuilt` with reason `scatter`, as every route unit does (ADR-5255
  decision 7), where the single-level merge builds an index;
- with both on, the unit's index is not claimed to be the single-level merge's
  bytes (ADR-5255 decision 7, step 5 of its algorithm). The route's range
  workers split one builder budget, which can change what each evicts, and
  META stamps the sum of their shares. On the test's fixture nothing is
  evicted: the terms and counts are equal, and the two objects differ because
  2 workers' shares of an odd budget sum to one byte less.

Where a count index is published, the record's index reference follows it, and
the rest of the record is the single-level merge's on that fixture. A unit the
route refuses gets its index from the single-level merge.

**Off everywhere.** No binary sets the knob and no flag exists for it, so
every unit runs the merge it ran before this amendment. The sections above
describe the route with the knob unset.

**Not built yet.** Each of these waits for the measurement:

- a memo that keeps a shard whose units the route refuses after their spill
  from paying for that spill again;
- a refusal for a scratch fault. A scratch fault on such a unit fails the
  unit today, although the single-level merge that would build it needs no
  scratch;
- a rule for scratch shared with D0 units, a known interaction. A widened unit
  reserves the route's need, 300 percent of its stored bytes by default, only
  because of the knob. A D0 unit running beside it that the route refuses goes
  to the two-level merge, whose admission then finds less headroom and can
  refuse the unit with `ScratchHeadroom`, where it would have run with the knob
  unset. The planned direction is that D0 units keep priority;
- a command-line flag.

**Not measured.** The route's cost against the single-level merge's at equal
ceilings, in CPU, wall time, memory or scratch. This amendment states no
figure for it.

**Tests.** In
`crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`
unless named otherwise:

- `widened_unit_publishes_the_single_level_bytes` and
  `widened_unit_under_a_fetch_per_pass_plan_publishes_the_single_level_bytes`:
  the same store contents with the knob unset and at 1, the route having
  built every row under the configured ceiling;
- `widened_refusal_runs_the_single_level_merge`: a refusal during the spill,
  no level 1 group, the same store contents, the merge memory tracker back at
  zero;
- `widened_refusal_after_the_spill_runs_the_single_level_merge`: the same for
  refusals after a complete spill, with the spill's rows in `rows_read`;
- `a_widened_unit_takes_the_headroom_a_d0_unit_needs`: the scratch interaction
  above;
- `widened_route_takes_a_migration_unit`: L0 format migration, with the
  `NotBuilt` stamp and the scratch fault;
- `a_refused_d0_unit_falls_back_to_the_two_level_merge_with_the_knob_set`;
- `scatter_widened_needs_every_condition` and
  `scatter_widened_asks_nothing_with_the_knob_none`: the rule;
- `widened_route_leaves_a_cursor_plan_under_the_floor_alone` and
  `widened_route_is_not_reached_by_the_erasure_rewrite`;
- `widened_unit_past_its_deadline_after_the_spill_abandons_before_part_put`
  and `widened_unit_with_a_scratch_fault_fails`;
- `widened_unit_reports_its_count_index` and
  `widened_refusal_reports_one_built_index`, in `scatter_count_index.rs` beside
  it.

## Amendment (2026-12-25): the foreground protection amendment, the scratch punch is its own setting, diagnostic logs cannot block, and a stated rule picks the default (#5329)

<!-- amendment-applies: sections="Amendment (2026-12-14): the idle cores amendment, a route unit may run above its share on idle low-priority cores (#3853)|Amendment (2026-12-14): the unit CPU budget amendment, a route unit's CPU-bound steps can be bounded to its core share (#3853)|Amendment (2026-12-18): the route-first amendment, a unit that can take the scatter route is held on the share, not widened (#5325)|Amendment (2026-12-19): the low-priority amendment, a scatter route unit held on the CPU share can run its CPU-bound steps on low-priority threads with a permit per usable core (#3853)" pointer="foreground protection amendment" -->

This is the foreground protection amendment. It answers finding 2 of the
engineering review of 2026-12-25 ("maintenance competes with ingest by
default") under epic #5329. It adds one setting and six metrics, and it
fixes, before the run, the rule by which one run decides the default. It
changes no default on its own and no persistent format.

**What the review asks for, and what exists.**

| The review asks for | State at `c8ae7488a` |
|---|---|
| Reserve capacity for ingest | `--maintain-unit-cpu-budget` bounds a route unit's CPU steps to its share (the unit CPU budget amendment). Off by default |
| Let maintenance borrow idle capacity | `--maintain-unit-cpu-low-priority` (the low-priority amendment and the idle policy amendment). Off by default (on since the selected default amendment below), refused together with the budget |
| Bound the rate of scratch reclamation | partly: a unit punches one hole per released fragment run, 2.2 to 2.8 million a unit, or none under the plain budget (issue #5385, PR #5430). No other mode can turn it off |
| Cap scratch high-water use | built: a route unit reserves 300 percent of its stored bytes. The peak is computed (`peak_live_bytes`, crates/ravel-maintain/src/rlog_scratch_extent.rs) and not exported |
| Test CPU and disk changes apart | not possible: whether a unit punches is derived from its CPU mode (`punches_released_scratch`, crates/ravel-maintain/src/rlog/scatter.rs) |
| Keep diagnostic logging from blocking ingest | missing: the stdout layer writes synchronously (crates/ravel-tracing-export/src/lib.rs), issue #5383 |

**What the runs say.** All on one n2d-standard-8 per arm, buffered writers.

| Run | Rate, lines/s | Disk | Setting | Lines dropped | Full-hour span, s | Source |
|---|---|---|---|---|---|---|
| `def10a`, `def11a` | 150,000 | local SSD | defaults | 0 | 3,518 to 3,633 | issue #5326 |
| `def10b` | 150,000 | local SSD | budget, punch on | 0 | 3,910 to 3,967 | issue #5326 |
| `h4` arm `f` | 130,000 | pd-balanced | defaults | 1,079,380 | 2,916 to 3,053 | issue #5326, comment 8045254453 |
| `h4` arm `e` | 140,000 | pd-balanced | defaults | 634,272 | 3,280, 3,314 | issue #5326, comment 8045254453 |
| `h3` arm `d` | 160,000 | pd-balanced | defaults | 0 | 4,065 | issue #5326, comment 8015831319 |
| `h5` arm `p` | 140,000 | pd-balanced | budget, punch off | 0 | 2,944, 2,983 | issue #5326, comment 8054462421 |
| `h5` arm `q` | 160,000 | pd-balanced | budget, punch off | 0 | 3,553, 3,508 | issue #5326, comment 8054462421 |

Three things follow. In the rows above, default settings lost lines on
two of the three pd-balanced nodes and on neither local SSD run, and the
budget with the punch off lost none on its two pd-balanced nodes. (The
`h5` readout gives a wider count, three of five default node-runs and none
of five budgeted ones, over holds this table does not list: comment
8054462421.) Arm `e` of `h4` lost its lines in two episodes, which fall on
that node's two largest I/O stalls, and with the punch off (`h5`) the
largest stall reading
falls from 31.7 percent to 3.0 percent, so the punch is the supported cause
of those stalls. And the comparison is not clean: no rate has been run on
both disks with one image, the budget with the punch off has no local SSD
run, the low-priority pool has no pd-balanced run, and the `h4` loss at
130,000 came with CPU pressure and is unexplained.

**F1. The punch is a setting of its own** (issue #5385).
`CompactorConfig::rlog_scatter_scratch_punch` and
`ravel-server --maintain-scratch-punch auto|release|off`, default `auto`.

| Value | A route unit's released scratch |
|---|---|
| `auto` | today's rule: no punch under the budget alone, a punch per released run otherwise (the selected default amendment below adds: no punch on the low-priority pool) |
| `release` | a punch per released fragment run, in every CPU mode |
| `off` | no punch, in every CPU mode. Scratch goes when an extent file is truncated or deleted |

- `auto` keeps every default as it is, so this setting lands without a
  behaviour change.
- The `scratch_punch` field of the `scatter route built the unit` line
  reports the resolved value, `release` or `off`, in place of today's
  boolean.
- `off` is how the rate of reclamation is bounded: at zero. The fix design
  on issue #5385 (comment 7931124235) found that admission does not need
  the space back during a build. The need is reserved before the first
  GET and no release credits it, so what the punch buys is free space for
  a second unit's admission. With `off` the scratch stays at its spill
  peak until the build ends, inside the reservation: 19.5 GB of 30 GB in
  the measured unit (same comment).
- `off` has a cost at default settings. `--maintain-unit-concurrency`
  defaults to 4, and on 8 cores a process that also ingests runs up to
  three units at once on one core each, or one alone on three
  (docs/guides/operations/maintenance.md). A unit that takes the whole
  share runs alone and has no second unit to admit. Smaller units can run
  together, and with `off` one of them can be refused as
  `scratch_headroom` and take the two-level merge where the punch would
  have let it through.
- A coalesced, rate-limited punch is not a value. Every flush holds every
  range, so a released run is about one fragment, 7.5 KB (issue #5385
  body), and a contiguous released region large enough to be worth one
  punch forms only when its extent is nearly free, at which point the
  extent is deleted. A layout that keeps a range's frames together would
  change that. It is unmeasured and is not decided here.
- `release` and `off` in every CPU mode exist so a run can change the disk
  behaviour and the CPU mode one at a time.

**F2. A diagnostic log write cannot block its caller** (issue #5383). The
stdout layer hands each formatted line to a bounded in-process queue, and
one writer thread drains it. When the queue is full the line is dropped
and `ravel_log_lines_dropped_total` counts it. The process drains the queue
at shutdown, inside `--shutdown-timeout` (the log drain correction below
states the bound that holds). The writer is local code: the
workspace has no `tracing-appender`, and this adds no dependency.

The queue is something the caller of `ravel_tracing_export::init` asks
for. `ravel-server` asks for it. `ravel-operator` calls the same `init`
and does not: it keeps the synchronous subscriber, since it holds no
ingest state. ADR-0060 decision 1 says that with no OTLP endpoint the
subscriber is today's bare `fmt` one. That stays true for the operator
and stops being true for `ravel-server`, and task B2 records it there as
an amendment.

Query audit does not use this path. In `required` mode it stays a durable
write that fails closed, and the task's test asserts that a blocked
diagnostic sink leaves an audit write untouched. In `best-effort` mode a
failed audit write is reported by a diagnostic line, which this writer can
now drop; the failure is still counted.

A dropped line can be an ERROR line. That is the price of a writer that
cannot stall a thread that holds ingest state, and the counter is the
signal that it happened.

**F3. What a unit did to the node is exported.** Rendered by
`ravel-server` from a real compaction:

- `ravel_maintain_scratch_allocated_peak_bytes`, the most scratch a unit
  held on disk: bytes written less bytes punched, truncated and deleted.
  This is the figure that differs between `release` and `off`, and the one
  an operator sizes the volume by (it does not differ: see the allocated
  scratch correction below, which names the figures that do);
- `ravel_maintain_scratch_peak_bytes`, the unit's `peak_live_bytes`, beside
  the bytes it reserved. It is a logical count: a released range leaves it
  whether or not its space went back, so it reads the same under every
  punch value;
- `ravel_maintain_scratch_punch_calls_total`;
- `ravel_maintain_unit_cpu_permit_wait_seconds`, the wait of a CPU step for
  its permit;
- `ravel_maintain_hour_publish_lag_seconds`, from the moment an ingest hour
  becomes eligible for compaction to the publication of its last unit.

The last one is the clock the rule below reads. A span from first plan to
last publish, which the table above reports, leaves out the wait before
the first plan.

**F4. The rule that picks the default.** One run, R2, decides. Its arms,
its pass rule and its tie-break are fixed here, before it runs.

| Arm | CPU mode | Punch | Why it is an arm |
|---|---|---|---|
| A | none (today's default) | `release` | control: `h4` lost lines here |
| B | none | `off` | the disk change alone. Run `pp` dropped 2.18 percent of lines this way at 160,000 (issue #5385, comment 7917498497) |
| C | budget | `off` | the `h5` configuration |
| D | budget | `release` | the CPU change alone |
| E | low-priority pool | `off` | the built path for borrowing idle cores, which has no run without the punch |

A to D are the two CPU modes against the two punch values, so the CPU
change and the disk change are each seen alone and together, on both
disks. Arms A and D must show at least 2 million punch calls per full-hour
unit (`h4` measured 2.2 to 2.4 million, comment 8054462421). (That figure
holds at 256 MiB groups only: the punch minimum correction below replaces
it with a share of the unit's fragment count.)

- 140,000 lines/s, one image, one dataset. Each arm runs on pd-balanced
  and on local SSD, on two nodes per disk, for a 7 h hold with four scored
  hours. Nodes of one type differed by about 11 percent in `h3`, which is
  more than the gap between close arms, so one node per arm cannot rank
  them.
- **An arm passes** when, on both disks and both nodes, no line is dropped
  and every scored hour's publish lag (F3) is at most 3,600 s.
- **Arm A is the control and is never selected.** A hold with no dropped
  line does not clear the defaults: `h3` arm `d` went five hours without
  one, and `h4` lost lines on both of its nodes.
- **The default becomes** the passing arm among B to E with the lowest
  worst-hour lag, taken over its nodes, disks and hours. If none of them
  passes on both disks, no default changes and the result is reported on
  issue #5329.
- If arm A also passes, the result comment says that the control did not
  reproduce the loss. The selection still stands: the evidence for drops
  is then `h4` and `h5`, and R2 adds only the lag.
- The run is void, not a miss, if two arms differ in image or dataset.
- An arm is void, not a miss, if a node's disk is not the type the run
  plan names for it, if its `scratch_punch` and CPU fields in the `scatter
  route built the unit` line do not read as its row above says, or if arm
  A or D shows fewer punch calls than the minimum above. A void arm is run
  again alone, on the same image and dataset. No default is selected while
  any of the five arms is void.
- The idle tier (`--maintain-unit-cpu-idle-cores`) is not an arm. Five
  arms is what two nodes per disk allows, and the low-priority pool is the
  later design for the same purpose.

After R2 selects an arm, three steps follow in this order. The default
changes in the last one.

1. If arm C or D is selected, the budgeted route model is recalibrated.
   Its build constant is 20.1 core-microseconds per row and budgeted builds
   measured 10.1 to 11.2 (issue #5417, comment 7963640826). Plan-to-built
   over the new estimate lands between 0.85 and 1.00 on the R2 units. This
   lands with no default change.
2. A ladder, R3, runs on that image with the selected arm's flags set by
   hand, at 120,000, 140,000, 150,000 and 160,000 lines/s on both disks,
   one node per rate. The pass rule is the one above, written on issue
   #5329 before launch. The 150,000 rungs use the ramp hour of the #5316
   setup, which is the acceptance epic #5329 states. The 150,000
   pd-balanced rung holds for 26 h, so that one hold covers 24 full hours:
   no hold so far is longer than five.
3. If the 120,000, 140,000 and 150,000 rungs pass on both disks, the
   default changes to the selected arm, and its mode gets a negating flag
   so the other mode stays reachable: startup refuses the budget together
   with the low-priority pool. (The selected default amendment below
   changes the default, with the punch left at `auto`.)

The 160,000 rungs are reported and do not gate the change. `h5` arm `q`
kept up there with no slack, and by the pass rule's clock it sits on the
line: its hours started 70.2 to 71.6 minutes after the hour opened,
against 67.7 to 69.0 on arm `p`, which had idle time before each start,
and its spans were 3,508 and 3,553 s. That puts its last publish about
3,580 to 3,790 s after eligibility (computed from comment 8054462421, not
read from a lag metric). The ladder exists to say where the rule stops
holding.

This replaces the gate issue #5417 set for itself in comment 7963640826.
Its recalibration is step 1. Its unit replay on 2 and 4 vCPU nodes stays
owed there and does not block the default on 8 vCPU. Its three-arm run at
120,000 is replaced by R2, which runs the same three modes at the rate
where the default is known to lose lines, on both disks.

**Not decided here.** Nodes smaller or slower than n2d-standard-8 are not
in a run. The cause of the `h4` loss at 130,000 is not explained; arm A
on two pd-balanced nodes is the next chance to see it again with the F3
metrics in place.

**Rejected.**

- *Turn the budget on now.* `h5` supports it. It is one pair of nodes on
  one disk for five hours, the only budgeted local SSD run fell behind
  (`def10b`, with the punch on), and the budgeted model's build constant is
  about twice the measured cost. Arm C tests it with a second node and the
  other disk.
- *Go with the low-priority pool.* It is the closest match to the
  review's wording and it has no pd-balanced run. Arm E gives it one.
- *Block briefly, then drop a log line.* It keeps more lines through a
  short stall and puts a bounded pause on a thread that may hold ingest
  state.
- *Leave the log write synchronous.* Both unexplained losses stay open to
  that mechanism.

**Tasks.** Each edits `services/ravel-server`, so they land one at a time
and share that queue with ADR-5479's tasks.

| ID | Title | Crates | Acceptance test | Risk |
|---|---|---|---|---|
| B1 | F1, issue #5385, with the allocated-peak figure of F3 | ravel-maintain, ravel-server | `rlog::scatter::punch_setting_is_independent_of_cpu_mode`, over every pair of CPU mode and punch value, and `rlog_scratch_extent::allocated_peak_stays_within_reservation_with_punch_off`, which reads allocated bytes and fails when the figure is the logical peak | medium |
| B2 | F2, issue #5383, with the ADR-0060 amendment | ravel-tracing-export, ravel-server | `ravel_tracing_export::tests::a_blocked_sink_does_not_stall_the_caller`, the audit assertion above, and a case in which the operator's `init` still writes synchronously | medium |
| B3 | F3. The reachability test: rendered from a real compaction | ravel-maintain, ravel-server | `ravel_server::metrics::scratch_peak_is_rendered` | low |
| B4 | Issue #5417, in two landings: the recalibrated model after R2, then the selected default and its negating flag after R3 | ravel-maintain, ravel-server | `ravel_server::config::selected_default_holds_in_mode_all` | medium |

## Correction (2026-12-25): the punch minimum correction, arms A and D are checked against the unit's fragment count (#5329)

<!-- amendment-applies: sections="Amendment (2026-12-25): the foreground protection amendment, the scratch punch is its own setting, diagnostic logs cannot block, and a stated rule picks the default (#5329)" pointer="punch minimum correction" -->

This is the punch minimum correction. It changes one number in F4 of the
foreground protection amendment, before run R2 is pre-registered, and
nothing else.

F4 voids arm A or D when a full-hour unit shows fewer than 2 million punch
calls. That figure was measured at the scatter route's 256 MiB group
memory. A unit punches about once per fragment: the tracer of run `pp`
counted 2.54 to 2.76 million punches a unit, equal to the fragment count
(issue #5385, comment 7931124235). The fragment count follows the group
memory: on one replayed unit it fell from 2,544,564 at 256 MiB to
1,174,602 at 512 MiB (issue #5419, comment 7977059269). The default is
256 MiB at the date of this correction. Issue #5419 is to raise it to
512 MiB, and R2 is to run on an image that carries the raised default. A
full-hour unit at 140,000 lines/s would then punch about 1 million times,
and the 2 million minimum would void arms A and D with nothing wrong in
them.

**The rule now.** Arm A or D is void when a full-hour unit's
`scratch_punch_calls`, on its `scatter route built the unit` line, is
under 0.8 of the `fragments` its spill line reports. The 0.8 is
predicted: the measured ratio is about 1.

The minimum's purpose is unchanged: it shows that an arm whose row says
`release` did punch. The other void rules, the arms and the pass rule
stand as F4 states them.

## Amendment (2026-12-25): the group memory amendment, the spill's default group memory is 512 MiB (#5419)

<!-- amendment-applies: sections="Correction (2026-12-07): the #4982 correction, the scatter route's workers fit the ceiling|Amendment (2026-12-10): the measurement knobs amendment, scatter route knobs for the profile binary (#4976)|Amendment (2026-12-13): the spill read-ahead amendment, a spill worker fetches its group's next inputs while it decodes (#3853)|Amendment (2026-12-14): the spill carry amendment, a spill worker fetches its next group's first input ahead (#3853)|Amendment (2026-12-15): the real shard-hour scratch amendment, a real shard-hour spills about 2 times its stored bytes with lz4 pieces (#4976)" pointer="group memory amendment" -->
<!-- amendment-supersedes: phrase="min(256 MiB, U / W)" pointer="group memory amendment" -->

**Decision.** The scatter route's spill derives its group memory as
`min(512 MiB, U / W)`, where the #4982 correction had
`min(256 MiB, U / W)` (`DEFAULT_GROUP_MEMORY_BYTES` in
`crates/ravel-maintain/src/rlog/scatter_spill.rs`). Nothing else in the
sizing changes: a unit whose `U / W` is under 512 MiB spills at `U / W`, and
every unit is sized for the spill worker count it was sized for before
(`spill_sizing_capped` in `crates/ravel-maintain/src/rlog/scatter.rs`). The
spill runs at most one worker per group (`spill_planned` in
`crates/ravel-maintain/src/rlog/scatter_spill.rs`), and larger groups are
fewer groups, so a unit that cuts fewer groups than its sized count runs
fewer workers than it did. The live full-hour units in the table below cut
935 to 1,005 groups each at 512 MiB; the units this reaches are small ones.

`ravel-server --maintain-scatter-group-memory-bytes 268435456` restores
256 MiB for a unit whose `U / W` is at least that. A set value is not capped
at `U / W`, so on a unit with less it lowers the spill worker count, which
the earlier default did not.

**Measured.**

| What | 256 MiB | 512 MiB | 1 GiB | Source |
|---|---|---|---|---|
| Fragments in one full-hour logs unit (140,637,919 rows, 12,491 inputs) | 2,544,564 | 1,174,602 | 587,301 | measured 2026-12-23, issue #5419 comment 7977059269 |
| Worker time in the four stages that pay per fragment (partition, push, scratch read, append) | 808.6 s | 690.9 s | 654.8 s | measured 2026-12-23, issue #5419 comment 7977059269 |
| Spill plus build wall | 796.2 s | 752.3 s | 755.1 s | measured 2026-12-23, issue #5419 comment 7977059269 |
| Tracked spill memory peak, 3 workers | 178 MB | 276 MB | 513 MB | measured 2026-12-23, issue #5419 comment 7977059269 |
| Scratch written | 19.52 GB | 16.97 GB | 15.59 GB | measured 2026-12-23, issue #5419 comment 7977059269 |
| Live, 25 units at 3 workers beside 160,000 log lines/s on two nodes: fragments, tracked peak, scratch | not run | 1.14M to 1.28M, 280 to 299 MB, 16.5 to 17.8 GB | not run | measured 2026-12-23, issue #5419 comment 8069494253 |
| Live, 15 units at 8 workers after the load ended: tracked peak | not run | 659 to 721 MB | not run | measured 2026-12-23, issue #5419 comment 8069494253 |
| Second corpus, a synthetic bucket of 600 inputs and 1,250 streams, 3 spill workers: fragments | 108,750 | 53,750 | 26,250 | measured 2026-12-25, benchmarks/rlog-compaction/scatter-group-memory-2026-12-25.md |
| Second corpus: the four per-fragment stages, microseconds per record | 14.485 | 13.455 | 12.504 | measured 2026-12-25, benchmarks/rlog-compaction/scatter-group-memory-2026-12-25.md |
| Second corpus: tracked spill memory peak, 3 workers | 358,527,617 bytes | 684,630,044 bytes | 1,341,738,611 bytes | measured 2026-12-25, benchmarks/rlog-compaction/scatter-group-memory-2026-12-25.md |

On the second corpus the four-stage time at 512 MiB is 0.929 of the 256 MiB
figure (pre-registered band 0.80 to 0.95) and at 1 GiB 0.929 of the 512 MiB
figure. One of the four single-run pairings at 512 MiB gives 0.951, above
the band. These figures are from the second set of runs on that corpus. A
first set, made while another task was building on the host, gave 0.671 and
0.902, with the two runs of a size 13.75% to 30.94% apart against a limit of
5%; the same file keeps it and uses it for no band.

**Not measured.**

- A node whose `U / W` is under 512 MiB.
- A corpus with far fewer or far more streams than the two measured.
- A 256 MiB arm in a live hold beside a 512 MiB arm.
- Any store other than Google Cloud Storage.
- A unit with one hot stream on a small ceiling. Groups up to twice as large
  give fragments up to twice as large, the build carries whole fragments
  from one window into the next, and the window budget does not grow with
  the group memory. Such a unit can be refused as `carry_over_budget` after
  its spill has run, where at 256 MiB it built. This is reasoned from the
  code; no unit has been seen to do it.

**The cost.** More tracked spill memory per unit. With 3 workers it is about
100 MB more on the first corpus (276 MB against 178 MB) and 326 MB more on
the second (684,630,044 bytes against 358,527,617). When a unit widens to 8
workers it is up to about 360 MB more on the first corpus. That figure is
predicted: half of the 721 MB measured at 512 MiB, the difference if the
tracked peak halved with the group memory, and at 3 workers it fell by less
than half.

**The route model is unchanged.** `ROUTE_MODEL_SPILL_WORKER_US_PER_ROW` and
`ROUTE_MODEL_BUILD_WORKER_US_PER_ROW`
(`crates/ravel-maintain/src/compact.rs`) keep their values, and so does
`ROUTE_MODEL_BUDGETED_BUILD_CORE_US_PER_ROW`. The measured spill plus build
wall is 43.9 s shorter at 512 MiB than at 256 MiB in the table above. That
unit and the 25 live units at 3 workers ran under the unit CPU budget on a
3-core share, where the model was already above the measured walls, so
there the constants now sit further above them, which makes admission more
cautious, not less. The 15 live units at 8 workers were built after the
load ended and are not on a share. For a unit with no budget the same direction is expected and was
not measured. A unit on 4 or 8 cores ran 1.20 to
1.24 and 2.11 times the model at the earlier default
(`route_estimate_prices_the_ramp_hour_share_route_unit` in the same file has
the table); a shorter wall there is predicted to narrow that gap, and no run
has measured it.

**What would reverse it.** Either of these, seen at default settings:

- a unit refused as `worker_memory`, `scratch_need` or `carry_over_budget`
  that was not refused before;
- a unit whose tracked spill peak is above what its spill is priced at: the
  spill workers times the larger of `group_memory_bytes` and its largest
  input's estimate.

**Tests.**

- `spill_workers_hold_their_largest_input_under_the_ceiling`
  (`crates/ravel-maintain/src/rlog/scatter.rs`): the default, `U / W` under
  it with the worker counts of a 256 MiB default, and a set 256 MiB.
- `the_default_group_memory_publishes_the_same_parts_as_256_mib`
  (`crates/ravel-maintain/src/rlog/tests/read_plan/scatter_differential.rs`):
  one unit at the default and at a set 256 MiB, in 2 and 3 groups, publishes
  the same objects.
- `a_unit_spills_at_the_default_group_memory_and_at_the_flags`
  (`services/ravel-server/tests/maintain_unit_cost_e2e.rs`): a running server
  builds a unit at 512 MiB with no flag and at 256 MiB with the flag.

## Correction (2026-12-25): the log drain correction, the log queue's drain takes no time from the ingest drain (#5383)

<!-- amendment-applies: sections="Amendment (2026-12-25): the foreground protection amendment, the scratch punch is its own setting, diagnostic logs cannot block, and a stated rule picks the default (#5329)" pointer="log drain correction" -->

This is the log drain correction. It changes one sentence in F2 of the
foreground protection amendment: that the process drains the log queue
"inside `--shutdown-timeout`".

The ingest drain can need the whole timeout. It flushes acknowledged
buffered rows to object storage, and `docs/consistency-model.md` bounds it by
`--shutdown-timeout`. A share set aside for log lines would lose the rows of
a flush that needs that share.

**The rule now.** With T for `--shutdown-timeout`, the ingest drain keeps
all of T. The log queue's drain ends when the queue is empty, and at the
latest at the later of these two instants:

- the start of the shutdown plus T;
- the return of the server's shutdown work, the stop of the health listener
  included, plus the smaller of 1 second and T/25.

A shutdown that ends early leaves the rest of T to the log queue. One that
used all of T still gets the short time of the second instant for its last
lines, so the process can exit that much after T. A startup that is refused
has the short time alone. A drain that reaches its deadline gives up and
counts the lines it left, as F2 has it.

The rest of F2 stands.

## Correction (2026-12-25): the allocated scratch correction, the peak is the same under every punch value (#5385)

<!-- amendment-applies: sections="Amendment (2026-12-25): the foreground protection amendment, the scratch punch is its own setting, diagnostic logs cannot block, and a stated rule picks the default (#5329)" pointer="allocated scratch correction" -->

This is the allocated scratch correction. It corrects one claim in F3 of
the foreground protection amendment and one phrase in its task table. F1
is built as written (issue #5385).

F3 says the allocated scratch peak "is the figure that differs between
`release` and `off`". It does not. A route unit releases no scratch until
every spill writer has finished: the spill returns only after its last
write, and releases happen in the build that follows
(`spill_inputs`, crates/ravel-maintain/src/rlog/scatter_spill.rs). So the
most scratch a unit holds on disk is the bytes it spilled, under `auto`,
`release` and `off` alike, and it equals the logical peak
(`peak_live_bytes`). The built-unit line reports it as
`scratch_allocated_peak_bytes`, and an operator still sizes the volume by
it.

What differs between the punch values is how long that space stays
allocated during the build. F3's exported figures are therefore:

- `ravel_maintain_scratch_allocated_bytes`, a gauge of the scratch the
  process's route units hold on disk now: bytes written less bytes
  punched, truncated and deleted. Under `release` it falls through the
  build; under `off` it falls only when an extent file is truncated or
  deleted;
- per unit, on the `scatter route built the unit` line, the allocated
  byte-seconds of its build, `scratch_allocated_byte_seconds`.

Task B3 (issue #5488) renders the gauge and logs the byte-seconds. The
counter behind them exists since issue #5385
(`ExtentCounters::allocated_bytes`); nothing samples it during a build
yet. Run R2 reports both per arm, with no pass or fail.

In the task table, B1's test is said to fail "when the figure is the
logical peak". The peak cannot tell the two apart. The test that landed
pins allocated bytes after each release, truncation and delete, with the
punch off and on, and those steps do differ from the live bytes.

## Amendment (2026-12-30): the selected default amendment, ravel-server runs compaction on the low-priority pool by default (#5417)

<!-- amendment-applies: sections="Amendment (2026-12-19): the low-priority amendment, a scatter route unit held on the CPU share can run its CPU-bound steps on low-priority threads with a permit per usable core (#3853)|Amendment (2026-12-21): the idle policy amendment, the maintenance CPU pool sets SCHED_IDLE itself (#5377)|Amendment (2026-12-25): the foreground protection amendment, the scratch punch is its own setting, diagnostic logs cannot block, and a stated rule picks the default (#5329)" pointer="selected default amendment" -->
<!-- amendment-supersedes: phrase="It is off by default and changes nothing at default configuration" pointer="selected default amendment" -->
<!-- amendment-supersedes: phrase="The setting is off, and with it off every step runs where the" pointer="selected default amendment" -->
<!-- amendment-supersedes: phrase="Neither default changes: both flags stay off" pointer="selected default amendment" -->
<!-- amendment-supersedes: phrase="no punch under the budget alone, a punch per released run otherwise" pointer="selected default amendment" -->
<!-- amendment-supersedes: phrase="`maintain_unit_cpu_low_priority_is_off_by_default_and_refused_with_the_unit_cpu_budget`" pointer="selected default amendment" -->

This is the selected default amendment. It is the last step of F4 of the
foreground protection amendment, and the second landing of its task B4: run
R2 selected arm E, the low-priority pool with the punch off, ladder R3
passed on its gating rungs, and the owner approved the change. It changes
defaults of `ravel-server` and the rule of one setting, and no persistent
format.

**The runs.** A rung or arm passes by F4's rule: no line dropped, and every
scored hour's publish lag at most 3,600 s.

| Run | Disk | Rate, lines/s | Scored hours | Result | Source |
|---|---|---|---|---|---|
| R2 | pd-balanced and local SSD | 140,000 | four on each of two nodes per disk | selected arm E (low-priority pool, punch off), publish lag at most 2,383 s | issue #5329, comments 8134242223 and 8134274937 |
| R3 | pd-balanced | 120,000 and 140,000 | four each | PASS | issue #5329, comment 8170948116 |
| R3 | pd-balanced | 160,000, not gating | four | PASS | issue #5329, comment 8170948116 |
| R3 | local SSD | 120,000, 140,000 and 150,000 | four each | PASS | issue #5329, comment 8181546437 |
| R3 | local SSD | 160,000, not gating | four | MISS: 123,328 lines dropped, cause not known (issue #5674) | issue #5329, comment 8181546437 |
| R3 | pd-balanced | 150,000 | 24 | PASS: 14,641,437,069 lines acknowledged and stored, 0 dropped, publish lag 2,454 to 2,902 s against a limit of 3,600 s | issue #5329, comment 8201315913 |

The runs set `--maintain-unit-cpu-low-priority` and
`--maintain-scratch-punch off`, and in every run every compaction unit ran on
the low-priority pool. So the runs say nothing about a unit that is off the
pool while the setting is on.

**Limits.** One node type, n2d-standard-8. Buffered acknowledgement. The
image of commit f06826352, with every other flag at its default. In these
runs the node held the gating rates above; no run says what another node type, a
node with fewer than 8 vCPUs, or strict acknowledgement holds. What a
low-priority step costs ingest on the SMT sibling of its core is still not
measured on its own.

**Decision.**

S1. *The low-priority setting is on.* In a process that runs the maintenance
loop, `ravel-server` resolves `--maintain-unit-cpu-low-priority` to on when
the operator gave neither it nor `--maintain-unit-cpu-budget`. The library
default does not change: `CompactorConfig::default` keeps the setting off,
and the server sets it.

S2. *The budget flag alone keeps its meaning.* `--maintain-unit-cpu-budget`
without the low-priority flag gives the budget, with the low-priority
setting off and no error, so a deployment that passes it today starts and
runs as before.

S3. *The way back.* `--maintain-unit-cpu-low-priority=false`, or
`RAVEL_MAINTAIN_UNIT_CPU_LOW_PRIORITY=false`, turns the setting off. With the
punch at `auto` that is the behaviour before this amendment.

S4. *The refusals.* The setting given as true together with the budget is
refused with the message it had (L1). In a process that runs no maintenance
loop the unset setting is off and startup goes on, true is refused as
before, and false is accepted.

S5. *The rule of `auto`.* `--maintain-scratch-punch` keeps `auto` as its
default. Under `auto` a unit that runs on the low-priority pool does not
punch. Every other unit resolves as F1 says. So a unit widened for its
deadline, one planned on the whole machine, and one whose process has no
low-priority pool still punch when no budget is on.

S6. *The startup line.* A process that runs the maintenance loop logs one
`performance default resolved` line with `setting`
`rlog_unit_cpu_low_priority`, the resolved `value`, and a `source`:
`default`, `flag` for a value the operator gave, or `unit-cpu-budget` when
the budget flag turned the setting off.

**Why the rule of `auto` changed and not the default value.** Arm E is the
pool with the punch off, so a unit on the pool must not punch by default.
The evidence for that covers units on the pool only. With neither the pool
nor the budget, no punch dropped 2.18 percent of lines in one run (issue
#5385): there the punches throttle the build, and that leaves CPU to ingest.
A unit can be off the pool while the setting is on (S5), and `auto` sees
which it is, unit by unit. A process-wide `off` does not.

**Rejected: `off` as the default of `--maintain-scratch-punch`.** It is what
the runs set, and for a unit on the pool it is the same as S5. It also takes
the punch from the units of S5 that are off the pool, and from every unit
of an operator who turns the pool off with S3, which is the configuration
of the 2.18 percent run.

**Not decided here.** The cause of the drop at 160,000 on local SSD (issue
#5674). The unit replay on 2 and 4 vCPU nodes that issue #5417 owes. Whether
the idle tier or the budget is ever a default.

**Tests.** In `services/ravel-server/src/config.rs`:

- `selected_default_holds_in_mode_all`: S1 to S4 through
  `Cli::resolve_compactor_config`, which `main` calls, and the punch setting
  at `auto`. `services/ravel-server/tests/unit_cpu_low_priority_env.rs` sets
  the environment variable.
- `the_low_priority_startup_line_names_the_value_and_its_source`: S6.
- `maintain_unit_cpu_low_priority_is_on_by_default_and_refused_with_the_unit_cpu_budget`:
  the earlier test of L1, renamed.

In `crates/ravel-maintain/src/rlog/scatter.rs`,
`only_a_unit_under_the_plain_cpu_budget_or_on_the_pool_does_not_punch_released_scratch`
and `punch_setting_is_independent_of_cpu_mode`: S5 as tables, with the three
units that are off the pool while the setting is on.

In `services/ravel-server/tests/maintain_unit_cost_e2e.rs`,
`a_unit_under_the_defaults_of_mode_all_runs_on_the_low_priority_pool`: the
built line of a unit under the config `--mode all` resolves, with no unit CPU
flag and with the setting off (S1, S3, S5).
