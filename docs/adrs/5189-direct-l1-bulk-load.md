# ADR-5189: A bulk logs load can publish L1 parts directly

Status: Proposed. Issue #5189. The number is the issue number. This ADR
changes no code, no stored object and no normative document. If an owner
accepts it, the documents named under "Documents that change on acceptance"
change in the same commits as the code, not before.

Every figure below is marked measured, derived or predicted, with its
source.

## Context

### Where a bulk load's time goes

Issue #5189 measured one searchbench load of the 1B logs tenant end to end
(run `searchbench-20261214T165301Z-25049-9034`, main `4a7fb7c74`; the timed
load is ADR-4991 decision 4, docs/adrs/4991-searchbench-on-s3.md:128):

| Phase | Wall seconds | Kind and source |
|---|---|---|
| Ingest (`ravel-cli load`) | 879 | measured, issue #5189 phase table |
| Seal wait | 2,340 | measured, issue #5189 phase table |
| Compaction to settled | 2,735 | measured, issue #5189 phase table |
| Fold | 345 | measured, issue #5189 phase table |
| Whole load | 6,306 | measured, issue #5189 phase table; the four rows sum to 6,299, and the 7 s left are the load's other steps |
| Compaction CPU | 2,531 of 5,724 core-seconds (44%) | measured, issue #5189 phase table; the share is derived |

### What a row pays today

Each row is decoded from Parquet, routed to its shard, sorted into an L0
block, encoded at zstd level 3, hashed and PUT as an L0 object with a
commit record (crates/ravel-ingest/src/log_shard.rs:1127, the L0
`RlogWriter`; the level is the ingest default,
crates/ravel-ingest/src/config.rs:538, `RlogZstdLevel::DEFAULT`). After
the hour seals, compaction GETs every L0 object, decodes it, restores the merge order, encodes again
at zstd level 3, hashes and PUTs the L1 parts and the compaction record
(crates/ravel-maintain/src/rlog.rs:1369, the merge entry; the level is the
maintain default, crates/ravel-maintain/src/config.rs:1763). Every row is
encoded twice and decoded from the store once between the two encodes.

### What the contracts say

Two sentences stand in the way of skipping the first encode:

- docs/catalog-and-mvcc.md:4310-4313: a compaction run writes its L1
  segments, then publishes one `CompactionRecord` that "names its exact
  input set", the sorted `(writer_id, writer_epoch, writer_seq)` list.
- docs/guides/ingest.md:754-757: the loader is an in-process caller of the
  log ingest router and "is not a parallel write path".

### What is left after issues #5187 and #3243

The plan for issue #5189 takes those two issues as landing first. In its
derivation they remove the seal wait from the load's wall time and divide
compaction's wall time by 8 (derived, issue #5189 plan; the division by 8
does not hold, see the next section):

    879 + 2,735 / 8 + 345 = 1,566 s

This ADR removes compaction from the load. Its floor is ingest plus fold,
879 + 345 = 1,224 s, plus the spill this ADR adds (derived). So on top of
those two issues it can win at most 1,566 - 1,224 = 342 s, 22% of the
1,566 s wall, and up to the 2,531 compaction core-seconds (derived, from
the measured table above). Whether that is worth a second write path is
what decision 12 decides.

### What issue #5187 found after the plan

The result comment of 2026-12-15 on issue #5187 postdates the plan. Run
three buckets at once with the default 20 GiB cursor budget, compaction
failed closed on the five 801-input buckets of the 1B searchbench tenant,
and the three buckets that did compact took 32 to 35 percent longer each
than each took alone (measured 2026-12-15, issue #5187 result comment).
Compaction wall time therefore does not divide by the bucket count, so the
2,735 / 8 = 342 s for compaction at eight buckets at once does not hold.
The 1,566 s wall built on it is not reachable with the bucket concurrency
flag alone, and the 342 s gain ceiling and its 22% above rest on the same
division and fall with it. This ADR recomputes none of them; tenant run 3
of D12 measures the figure they stood in for.

### The building block

The ADR-3853 scatter route already decodes each L0 row once into scratch
extents, orders them and encodes once through the shared `RlogWriter`
(docs/adrs/3853-two-level-rlog-merge.md:1511-1552, S1; scratch extents
S4 at :1617; scratch factor at :3783). A loader already holds decoded rows,
so the scatter build can take its rows from the loader instead of from L0
objects, and the L0 encode, PUT, GET and decode drop out.

## Decision

```mermaid
flowchart LR
    subgraph today [Today]
        A1[Parquet file] --> A2[decode and route per shard]
        A2 --> A3[L0 objects and commit records]
        A3 --> A4[wait for the seal]
        A4 --> A5[compaction: GET, decode, order, encode]
        A5 --> A6[L1 parts and compaction record]
    end
    subgraph direct [load --direct-l1]
        B1[Parquet file] --> B2[decode and route per shard]
        B2 --> B3[scratch extents<br/>local, not durable]
        B3 --> B4[order and encode once<br/>shared RlogWriter]
        B4 --> B5[PUT L1 parts]
        B5 --> B6[conservation check]
        B6 --> B7[PUT compaction record<br/>naming elided inputs]
        B7 --> B8[acknowledge rows]
    end
    A6 --> R[reader: LIST the bucket, include the record's parts;<br/>a token for an elided input gets NotFound on its commit key<br/>and is satisfied by the record that names it]
    B7 --> R
```

### D1. Scope

An opt-in flag, `ravel-cli load --direct-l1`. Logs only. The loader refuses
it for a tenant with a clustering key, because the scatter build needs a
merge width of 1 ns, which only a bucket with no sort descriptor has
(ADR-3853 S2, docs/adrs/3853-two-level-rlog-merge.md:1553-1567). Without
the flag the load path is unchanged.

No clustering key is necessary, not sufficient
(docs/adrs/3853-two-level-rlog-merge.md:1559-1561). The scatter route has
eleven other refusals, each with a stable `fallback_reason` label
(`ScatterRefusal::label`, crates/ravel-maintain/src/rlog/scatter.rs:166-181;
the #4963 correction lists seven of them at
docs/adrs/3853-two-level-rlog-merge.md:1742-1757). For the compactor a
refusal sends the whole unit to the two-level merge over the bucket's L0
objects (docs/adrs/3853-two-level-rlog-merge.md:1727-1728). A direct load
has no L0 objects and so no fallback. The outcome is:

- The three refusals the configuration alone decides,
  `stored_target_below_memory`, `range_cut_off` and `no_scratch_dir`
  (`config_check`, crates/ravel-maintain/src/rlog/scatter.rs:644-664), are
  checked before the loader reads its first file. Any of them refuses the
  whole load, and nothing is spilled or PUT.
- Any other refusal aborts the load for that shard and hour, with the
  refusal's label. Every refusal is decided before the route's first part
  PUT (crates/ravel-maintain/src/rlog/scatter.rs:90-91), so the shard has
  no part PUT and no record, its rows are not acknowledged (D8), and the
  load report names the shard, the hour and the label (D11).

What then happens to that shard's rows is not designed. Other shards of
the same load may already have published, so rerunning the whole load
would load their rows twice. Open decision 8 holds it. How often a real
shard-hour is refused is not measured either: run T2 of D12 is the first
measurement, and its "route not scatter" miss is that case.

### D2. The record

One version 1 `CompactionRecord` per shard and ingest hour, level 1,
published with `CreateIfAbsent`. No proto change. Its inputs are elided
inputs: commit identities the loader reserves and never publishes as L0.
One identity per record: a fresh writer uuid per load, the epoch drawn as
`draw_writer_identity` draws it (crates/ravel-ingest/src/router.rs:274-277:
`rng.new_uuid()` and the clock's whole seconds), and seq 0. The record key
is the existing `l1.<input_set_hash16>.cmt` shape
(crates/ravel-commit/src/keys.rs:553), so the hash differs per load.

The parts carry a second identity, their own, in the footer's `writer_id`,
`writer_epoch` and `writer_seq` (crates/ravel-logseg/src/writer.rs:114-122,
copied into the footer at :1491-1496). The direct build stamps it as
compaction does, through `compactor_identity`
(crates/ravel-maintain/src/rlog.rs:8891-8899): the bucket's tenant hash and
shard, `writer_id` the `compactor_writer_id` of the `CompactorConfig` the
build runs under, epoch 0 and seq 0. The loader sets that
`compactor_writer_id` to a fresh uuid per load, as the maintain service does
per process (services/ravel-server/src/maintain.rs:1920). It is not the
elided input's writer uuid: the two identities stay apart, as they do in a
compacted bucket.

On acceptance the catalog document's sentence becomes: the record names its
exact input set, and an input may be elided, meaning its rows are carried by
the parts and no L0 object was ever published under it.

### D3. Equivalence

A direct-loaded bucket is in the state a compacted bucket reaches after the
superseded-input sweep (ADR-0018 decision 6,
docs/adrs/0018-l0-l1-compaction.md:195-211): a compaction record and its
parts, and no L0 commit record or data object for any input it names.
Readers and sweeps already handle that state, because every compacted bucket
whose superseded-input sweep has run is in it. Token resolution is ADR-0018 decision 5
(docs/adrs/0018-l0-l1-compaction.md:183-194): a token whose commit record
GET returns NotFound is satisfied by the compaction record whose input list
names it.

The proof is task S0-3 of the task decomposition below, acceptance test
`elided_input_bucket::bucket_whose_inputs_never_existed_reads_and_sweeps_as_swept`
(crates/ravel-maintain/tests/elided_input_bucket.rs, not yet written).
S0-3 has not run, so there is no outcome table: this decision is a claim,
not a result, until S0-3 produces one. The result that changes it is any
pass that reads, resolves or sweeps a bucket whose inputs never existed
differently from a compacted, swept bucket, for example a reader that
drops or doubles its rows, a token that does not resolve, or a sweep that
deletes its parts. Then a version 1 record with elided inputs does not
stand, and open decision 1 is reopened.

### D4. The hour

The ingest hour is pinned when a shard's first part PUT starts. The record
must be published within `max_flush_lifetime` of the pin, or the load
aborts and publishes nothing for that shard. That keeps the ADR-0010 writer
interlock (docs/adrs/0010-spec-amendments-review-1.md:83-85): a write older
than `max_flush_lifetime` is never published, so the fold seals the hour
as it does for any flush (ADR-0018 decision 1,
docs/adrs/0018-l0-l1-compaction.md:120-126).

### D5. An exclusive bucket

At the pin, and again before the record PUT, the loader lists the bucket's
commit prefix and refuses if it holds any key. A commit that lands after the
second listing is served as a late L0 is today: the resolver includes an L0
record no input list names (ADR-0018 decision 5). A second compaction record
in the bucket would be served too, but raises
`compaction_input_set_conflicts`
(crates/ravel-catalog/src/catalog.rs:4211-4224), and the compactor never
touches a bucket that holds a compaction record again
(crates/ravel-maintain/src/compact.rs:2719-2721, `AlreadyCompacted`).

### D6. Order and bytes

Rows are ordered by `(stream, ts, chunk ordinal, row ordinal)` and encoded
once by the shared `RlogWriter` through the scatter build. A chunk is one
batch of rows the loader routes to the shard, numbered in arrival order;
the row ordinal is a row's position in its chunk.

The scatter route orders a bucket at W = 1 ns by `(ts, canonical input
ordinal, source row ordinal)` (ADR-3853 S1,
docs/adrs/3853-two-level-rlog-merge.md:1525-1531). Canonical input order is
the order of the unit's `object_keys`, the k-way merge's tie-break on an
equal coarse bucket (crates/ravel-maintain/src/rlog.rs:1008-1010 and
:128-129). With the one elided identity of D2 the canonical input ordinal
is constant, so it orders nothing, and the loader's `(chunk ordinal, row
ordinal)` pair takes the source row ordinal's place.

Task S0-2 compares this against a compaction it can run. Its compaction
side is a merge of N inputs, N at least 2 so the default compactor merges
the bucket at all (`DEFAULT_MIN_COMPACTION_INPUTS`,
crates/ravel-maintain/src/config.rs:1622). Input k holds the rows of chunk k
as one L0 object, and the identities are chosen so that canonical order is
chunk order. There `(ts, canonical input ordinal, source row ordinal)` is
`(ts, chunk ordinal, row ordinal)` row for row. The direct side builds from
extents written directly from the same chunks.

A part's bytes and key take in more than its rows. Every such input on the
compaction path is below, read from the shared writer's footer (both build
paths stamp the same fields: `build_object`,
crates/ravel-logseg/src/writer.rs:1491-1516, and the columnar build,
:2965-2986), from the part settings compaction fixes for a unit
(crates/ravel-maintain/src/rlog.rs:1386-1452) and from `finalize_part`
(:8795-8812). The last column says how S0-2 gives the direct side the
compaction side's value.

| Input | Where it enters | Source on the compaction side | Direct side in S0-2 |
|---|---|---|---|
| Part identity: `tenant_hash`, `shard`, `writer_id`, `writer_epoch`, `writer_seq` | footer, crates/ravel-logseg/src/writer.rs:1492-1496 | `compactor_identity`, crates/ravel-maintain/src/rlog.rs:8891-8899: `compactor_writer_id`, epoch 0, seq 0 | the same `compactor_identity` under the same `CompactorConfig` (D2) |
| `level` | footer, writer.rs:1509 | the literal 1 at `finish_compacted_with_stats`, rlog.rs:7407 and :7433 | the same call |
| `input_set_hash` | footer, writer.rs:1510; first 8 bytes in the part key, rlog.rs:8802-8811 | `read::input_set_hash` over the sorted input identities, crates/ravel-maintain/src/read.rs:430-440, hashed at crates/ravel-commit/src/erasure.rs:320-332 | the same N identities |
| `part_index` | footer, writer.rs:1511; part key, rlog.rs:8810 | the part's ordinal in the unit's output; where a part closes follows `rlog_stored_target_bytes` and `rlog_memory_target_bytes` (crates/ravel-maintain/src/rlog/scatter.rs:652-653) | the same `CompactorConfig` and the same rows, so the same cuts |
| `sort_descriptor`, `clustering_generation` | footer, writer.rs:1512-1513 | `OutputClustering::from_inputs`, rlog.rs:1057-1078: none and 0 for a tenant with no key (D1) | none and 0 |
| Trailer version | trailer, writer.rs:1516 | `rlog_write_version`, crates/ravel-maintain/src/compat_policy.rs:821-830, set at rlog.rs:1447 | the same `CompactorConfig` |
| zstd level | every compressed section | `rlog_zstd_level`, rlog.rs:1386, default 3 (crates/ravel-maintain/src/config.rs:1763) | the same `CompactorConfig` |
| Page choice, group and block targets | page encodings and block and group cuts | `L1_PAGE_CHOICE` (rlog.rs:1085) and the `RlogConfig` defaults, set at rlog.rs:1438-1448 and :7364-7370 | the same settings |
| Bloom seed, dynamic column cap, postings cap | BLOOM, FIELD_DIR, POSTINGS | `RlogConfig::default()`, crates/ravel-logseg/src/writer.rs:101-105 (seed 0), taken through `..RlogConfig::default()` at rlog.rs:7369 | the same defaults |
| Bloom scope | BLOOM | `read_bloom_scope` over the highest-generation input's BLOOM section, rlog.rs:1168 and :1434-1437; `All` with no such input | the value the compaction side read; there is no L0 object to read it from |
| Indexed fields | POSTINGS | union of the inputs' lists, `merged_indexed_fields`, rlog.rs:9200 | the same list, handed in |
| Key-index fields | KEY_IDX | union of the inputs' lists, `merged_key_index_fields`, rlog.rs:9258 | the same list, handed in |
| Declared stat columns | per-part declared stats | the inputs' commit record stamps, `declared_columns_from_inputs`, rlog.rs:6719, built with `emit_declared_stat_aggregates` at :1425-1429 | the same list, handed in |
| Content hash | part key only, its first 8 bytes, rlog.rs:8795 and :8803 | blake3 of the part bytes | equal exactly when the bytes are |
| Tenant hash, signal, shard, ingest hour | part key only, rlog.rs:8804-8812, shape at crates/ravel-commit/src/keys.rs:520-546 | the unit's `Bucket` | the same bucket; in production the hour pinned by D4 |

The stream directory is the sorted union of the inputs' stream ids and
attribute blobs (rlog.rs:1390-1413); both come from the rows' resource
attributes, so the same chunks give the same directory. Every other footer
field (time bounds, counts, section table) is computed from the rows and
sections.

With every row of the table held equal, the parts are equal byte for byte,
keys included. S0-2 asserts that. It also builds the direct side a second
time under D2's production identities, one elided input and the loader's
own `compactor_writer_id`, and asserts what stays equal there: the decoded
rows of each part in order, and every footer field but `writer_id` and
`input_set_hash`. The part keys then differ in their input set hash and
content hash segments.

That the parts are equal is a claim until S0-2 produces its result, through
acceptance test
`ravel_maintain::rlog::tests::read_plan::direct_extent_differential::direct_extents_publish_the_bytes_compaction_publishes`.
S0-2 has not run. The result that changes this decision is any byte
difference between the parts built from directly written extents and the
parts that N-input compaction publishes, with every input in the table above
held equal, or any decoded-row or footer difference under D2's identities
outside `writer_id` and `input_set_hash`. Then the order or the encode path
above is wrong, and the hits check and query figures of today's load do not
carry over to a direct load (issue #5189, stage 0 item 3). A byte difference
whose cause is a table input that S0-2 did not hold equal is a defect in the
test, not in the decision.

In production three of the table's inputs differ from any compaction's:
the part identity's `writer_id` (D2), the `input_set_hash` and so the part
key and record key, which change per load because writer ids are random
(crates/ravel-ingest/src/router.rs:275), and the content hash, which
follows the bytes. The bloom scope, indexed fields, key-index fields and
declared stat columns have no L0 inputs to be read from; task T1 takes them
from what the ingest L0 writer would have stamped
(crates/ravel-ingest/src/log_shard.rs:1128-1132). Byte equality with a past
load or a past compaction is not promised.

### D7. Conservation

The rows routed to a shard, counted before the spill, must equal the rows
the extents hold and the sum of the parts' record counts. A mismatch is a
typed error and nothing is published for that shard. This is the ADR-0048
compaction conservation gate (docs/consistency-model.md:724-727) with the
loader's routed count in place of the inputs' `sample_count`.

### D8. Acknowledgement and crash

Rows are acknowledged, and the commit token printed, only after the record
PUT. A scatter refusal (D1) ends a shard before any part PUT, so it leaves
nothing in the store for that shard. A crash before the record PUT leaves unreferenced parts that no reader serves,
because a reader serves parts only through a record. A rerun draws a new
identity (D2). Scratch is never read on recovery: the scratch directory
follows ADR-3853 D2's lock and wipe rules
(docs/adrs/3853-two-level-rlog-merge.md:1617-1648, S4).

### D9. Stream order

Extents need every stream's ordinal before the first spill. The loader
first takes one pass over the mapped resource attribute columns to assign
them.

### D10. Memory and scratch

The spill charges the loader's byte budget of ADR-2614 decision 5
(docs/adrs/2614-loader-memory-typed-columnar-batch-and-byte-budget.md:161).
The build runs under the merge memory tracker (ADR-3853 S5,
docs/adrs/3853-two-level-rlog-merge.md:1650). Scratch is admitted at 3
times the predicted stored bytes before the first write, under the lock and
wipe rules of ADR-3853 D2. A real shard-hour spilled 1.985 to 2.015 times
its stored bytes on the scatter route (measured, the real shard-hour scratch
amendment, docs/adrs/3853-two-level-rlog-merge.md:3793-3797), and the
compactor's route admits a unit only when 3 times its stored input bytes
are free (:3808-3812). The loader takes the same factor. A shard that
does not fit is refused, not built: too little free scratch at admission is
`scratch_headroom`, and a spill that passes the 3 times need, as the
synthetic bucket's 5.213 times at 256 MiB groups would (:3804-3805), is
`scratch_need` (the extent-write check,
crates/ravel-maintain/src/rlog/scatter.rs:115-117). Either aborts that shard as D1 states.

### D11. Cost report

The load report gains: direct parts, records, scratch bytes, spill seconds,
build seconds, and the PUT requests and wire bytes of the direct path under
a phase of their own. For each shard and hour a scatter refusal aborted
(D1), it names the shard, the hour and the `fallback_reason` label.

### D12. Go or no-go

Stage 0 of the plan for issue #5189 (section 4) sets the bands below; they
are pre-registered on issue #5189 before the first run. The result column
is empty until stage 0 runs.

Executor runs use `rlog_compaction_profile`. Run E1 is the existing scatter
arm: `--scatter --scratch-dir DIR --inputs 128 --streams 16
--min-streams-per-object 16 --max-streams-per-object 16 --median-records
250000 --min-records 200000 --max-records 300000 --seed 5189`, reading
`spill_cpu_us_per_record`, `build_cpu_us_per_record` and `scratch_per_row`.
Run E2 is the same binary with the `--direct-spill` flag of task S0-1.
Tenant runs use run `searchbench-20261214T165301Z-25049-9034`: T1 reads
`decode_wait` and `write_wait` from its `load-ingest-1.out` with no new
run; T2 runs `rlog_compaction_profile --l0-dir` with `--scatter
--scratch-dir` over the L0 objects of its largest shard-hour (182 million
rows); T3 is one load with `--bucket-concurrency 8` after issues #5187 and
#3243.

The decision ratio is (direct spill + build) / (L0 encode + scatter spill
+ build), CPU per row. E2 gives the numerator, from its
`spill_cpu_us_per_record` and `build_cpu_us_per_record`. E1 gives the scatter
spill and build of the denominator from the same two figures.

No run reports the L0 encode term today. The per-row CPU figures the
binary emits for the route are process-CPU windows: the whole process,
pre-route, spill, build and after-build
(crates/ravel-bench/src/bin/rlog_compaction_profile.rs:2899-2905). None
of them isolates an L0 encode. Its other encode figures are the L1 build's (:2912, a wall timer, and :3529,
the `--page-choice-ab` re-encode of L1 parts), and the generator's L0
encode is inside `generate_wall_s` (:4336-4348), a wall time that also
counts building the records. T1's `decode_wait` and `write_wait` are
waits, not CPU per row. So task S0-1 adds the term: E1 reports
`l0_encode_cpu_us_per_record`, the thread CPU of the `RlogWriter` push and
finish that build each generated L0 object (`build_object`, :1099-1103), summed over the generator threads,
over the bucket's rows. The generator encodes with `RlogConfig::default()`
(:1099), and ingest encodes with `flush_rlog_config`
(crates/ravel-ingest/src/log_shard.rs:423). The figure stands for ingest's
L0 encode only as far as those settings agree, so S0-1 reports the
settings it encoded with beside it. Until S0-1 lands, the decision ratio
and the E2 spill band below have no denominator, and the go or no-go rule
rests on a figure that does not exist (open decision 9).

| Run | Band | Source | Result |
|---|---|---|---|
| E1 | `run.route` is scatter, else the run is void | the scatter route check, crates/ravel-bench/src/bin/rlog_compaction_profile.rs:4666 | |
| E2 | rows spilled equal the bucket's rows, exactly | the ADR-0048 conservation gate, docs/consistency-model.md:724; issue #5189 plan section 4 | |
| E2 | spill CPU per row at most 0.5 times E1's `l0_encode_cpu_us_per_record` (a figure S0-1 adds) | predicted; ADR-3853 budgets 2.0 us for ordering and scratch against 13.5 us for the final encode, docs/adrs/3853-two-level-rlog-merge.md:1508 | |
| E2 | scratch at most 3.0 times the L0 stored bytes | the 300 percent scratch need, docs/adrs/3853-two-level-rlog-merge.md:3802 | |
| E2 | peak RSS at most 12 GiB | predicted; ADR-3853 S5 RSS target, docs/adrs/3853-two-level-rlog-merge.md:1655 | |
| E1, E2 | decision ratio at most 0.6 is go; above 0.8 is do not build; between is the owner's call | predicted, issue #5189 plan section 4; no measurement stands behind the cut points | |
| T1 | miss: decode above 60% of the 879 s ingest, since the direct path keeps that part | 879 s measured 2026-12-14 (issue #5189 phase table); the 60% is predicted, issue #5189 plan section 4 | |
| T2 | miss: route not scatter | crates/ravel-bench/src/bin/rlog_compaction_profile.rs:4666 | |
| T2 | miss: scratch above 3.0 times the stored bytes | docs/adrs/3853-two-level-rlog-merge.md:3802 | |
| T2 | miss: build CPU scaled to 1 B rows above 2,531 core-seconds | compaction CPU measured 2026-12-14 (issue #5189 phase table) | |
| T3 | miss: ingest + compaction + fold at or under 1,400 s, under 13% left above the 1,224 s floor | predicted, issue #5189 plan section 4; the 1,224 s floor measured 2026-12-14; the 1,566 s it was set against is not reachable with the flag alone (Context, issue #5187 result comment of 2026-12-15) | |

Tasks S0-2 and S0-3 are the other stage 0 items: each passes or fails, and
D6 and D3 state what a failure changes.

The ADR is not accepted while the decision ratio is above 0.8, or while the
tenant run after issues #5187 and #3243 is at or under 1,400 s. Between 0.6
and 0.8 the owner decides.

### Tests that fail on a wrong implementation

The task rows are those of the task decomposition below.

| Decision | Task | What it catches |
|---|---|---|
| D1 | T2, a case its row must add | a scatter refusal that still PUTs a part or a record for its shard, or a load report that does not name the shard, hour and label |
| D2 | S0-3 | a record whose inputs a reader or token resolve cannot handle |
| D3 | S0-3 | a reader or sweep that treats an elided input differently from a swept one |
| D4 | T3, `crash_before_record_serves_and_acks_nothing` | a record PUT after pin plus `max_flush_lifetime` that is not aborted, under an injected clock |
| D5 | T2, `direct_load_serves_each_row_once_and_resolves_its_token` | a commit key seeded before the pin or between the pin and the record PUT that is not refused |
| D6 | S0-2 | parts whose bytes or keys differ from those an N-input compaction publishes, input k holding chunk k, with every non-row input of D6's table held equal; or, under D2's production identities, parts whose decoded rows or footer fields other than `writer_id` and `input_set_hash` differ |
| D7 | T1, `direct_build_conserves_and_matches_compaction_bytes` | a dropped or duplicated row that publishes, asserted with `FaultStore` counters showing zero record PUTs |
| D8 | T3, `crash_before_record_serves_and_acks_nothing` | a token printed before the record PUT, a rerun that reuses an identity, or a recovery that reads scratch |

The acceptance test names of T2 and T3 pin the served-once and the
crash-before-record cases. The refused-shard abort of D1, the late-record
abort of D4 and the non-empty bucket refusal of D5 are cases their task
rows must add; their names do not cover them, and no T row has a spec yet.

## Rejected alternatives

- **A record with empty inputs.** The input set hash would be constant, so
  every such record in a bucket has one key
  (crates/ravel-commit/src/keys.rs:553), and no commit token can resolve
  through a record that names nothing.
- **A version 3 record or a new key shape.** An older reader refuses a
  record version above its ceiling (crates/ravel-commit/src/record.rs:58)
  and an unknown key shape in the bucket listing
  (crates/ravel-commit/src/keys.rs:1500), and either fails the whole
  bucket. The supported-version sites change with it
  (crates/ravel-commit/src/record.rs:16-20,
  crates/ravel-maintain/src/compat_policy.rs:84-87,
  crates/ravel-maintain/src/compat_init.rs:753,
  crates/ravel-catalog/src/seal_divergence.rs:534). It buys an explicit
  marker and no behaviour.
- **Large sorted L0 objects and no compaction.** A bucket with two or more
  of them is compacted anyway (`min_compaction_inputs` default 2,
  crates/ravel-maintain/src/config.rs:1622), and compaction decodes and
  re-encodes every row (ADR-3853 scatter amendment,
  docs/adrs/3853-two-level-rlog-merge.md:1481-1487). A bucket left at L0
  keeps the 4-range GET cap per L0 segment
  (crates/ravel-query/src/fetcher.rs:411).
- **L0 on local scratch, then compaction in the loader.** Identical bytes
  by construction, but two encodes remain, so no CPU gain over issues
  #5187 and #3243.
- **A sort and encoder owned by the loader.** Forks the one writer, the
  objection ADR-0979 raised and ADR-3853 S3 answered
  (docs/adrs/3853-two-level-rlog-merge.md:1586-1615).
- **Loading into a past, sealed hour.** Publishes rows into an hour the
  fold already sealed.

## Consequences

- Logs gain a second write path. The documents listed below change in the
  same commits as the code.
- A reader sees a direct-loaded bucket appear whole at the record PUT, not
  object by object.
- A direct-loaded bucket is never compacted again (D5).
- A compaction record no longer proves that its inputs once existed in the
  store.
- A crashed direct load into an empty bucket leaves its parts until
  retention removes them: the unreferenced-part rule acts only in a bucket
  that holds a record or a tombstone
  (crates/ravel-maintain/src/sweep.rs:3905-3910, the `classify_part` doc
  comment).
- The loader needs local scratch of about 3 times the stored bytes of the
  shards it holds at once (D10).
- Metrics and spans are unchanged.

### Documents that change on acceptance

A grep of docs/ and README.md for "exact input set" and "parallel write
path" found these. None is edited by this ADR.

- docs/catalog-and-mvcc.md:4310-4313, the compaction protocol: an input may
  be elided (D2).
- docs/consistency-model.md:709-711, the compaction protocol summary: same.
- docs/concepts.md:317, compaction step 3: same.
- docs/guides/ingest.md:754-757, bulk import: `--direct-l1` is a second
  write path for logs.
- docs/deletion-and-gc.md:598, superseded input and unreferenced part: a
  record whose inputs never existed, and the crashed-load parts of the
  Consequences above.

Checked and not affected: docs/adrs/0064-selective-subject-erasure.md:224
(a `RewriteRecord`, not a compaction record), and the "parallel write path"
hits in docs/adrs/0042-compliance-custody.md:112,
docs/adrs/0055-storage-credential-scoping.md:30 and
docs/adrs/2637-raw-key-s3-listing.md:378 (a write path that bypasses
`ObjectStoreBackend`; the direct load does not).

## Task decomposition

From the plan's task table (issue #5189, plan section 5). The S0 rows may
start now. The T rows wait for this ADR to be accepted and have no spec
yet.

| ID | Title | Crates | Predicted files | Depends on | Acceptance test | Risk | Implementer | gate_tier | disk_floor_gb |
|---|---|---|---|---|---|---|---|---|---|
| S0-1 | `--direct-spill` bench arm and E1's `l0_encode_cpu_us_per_record` (D12) | ravel-bench | crates/ravel-bench/src/bin/rlog_compaction_profile.rs; benchmarks/rlog-compaction/README.md | none | `rlog_compaction_profile::tests::direct_spill_arm_spills_every_row_once` | low | sonnet | executor | 60 |
| S0-2 | Direct-extent byte differential (test only) | ravel-maintain | crates/ravel-maintain/src/rlog/tests/read_plan/direct_extent_differential.rs; rlog.rs (one mod line) | none | `ravel_maintain::rlog::tests::read_plan::direct_extent_differential::direct_extents_publish_the_bytes_compaction_publishes` | medium | opus | executor | 60 |
| S0-3 | Elided-input bucket probe (test only) | ravel-maintain | crates/ravel-maintain/tests/elided_input_bucket.rs | none | `elided_input_bucket::bucket_whose_inputs_never_existed_reads_and_sweeps_as_swept` | medium | opus | executor | 60 |
| S0-4 | ADR-5189 draft, Proposed | docs | docs/adrs/5189-direct-l1-bulk-load.md; docs/adrs/README.md | none | `bin/agent-cli docs-check` exits 0 | low | opus | script-only | 10 |
| T1 | Public direct build and publish | ravel-maintain | crates/ravel-maintain/src/rlog/direct.rs, rlog.rs, publish.rs; docs/catalog-and-mvcc.md | this ADR, S0-2, S0-3 | `ravel_maintain::rlog::direct::tests::direct_build_conserves_and_matches_compaction_bytes` | high | opus | executor | 60 |
| T2 | `load --direct-l1` | ravel-cli | services/ravel-cli/src/load/direct.rs, logs.rs, cli.rs; docs/guides/ingest.md | T1 | `ravel_cli::load::direct::tests::direct_load_serves_each_row_once_and_resolves_its_token` | high | opus | executor | 60 |
| T3 | Crash and fault matrix | ravel-cli | services/ravel-cli/src/load/direct_fault_tests.rs | T2 | `ravel_cli::load::direct_fault_tests::crash_before_record_serves_and_acks_nothing` | high | opus | executor | 60 |
| T4 | searchbench adapter switch | scripts | benchmarks/searchbench/ravel/load, lib.sh; searchbench.test.sh | T2 | searchbench.test.sh case `direct_l1_load_skips_compaction` | low | sonnet | script-only | 10 |

The dry-run `-p` lists are `-p ravel-bench` (S0-1), `-p ravel-maintain`
(S0-2, S0-3, T1) and `-p ravel-cli` (T2, T3). Each lists feature-lane runs,
hence the 60 GB disk floor.

## Open decisions (open until the owner accepts this ADR)

The plan's open decisions, each with its recommendation (issue #5189, plan
section 7). None is decided until the owner accepts this ADR.

1. Record shape: version 1 with elided inputs, or version 3 with a marker.
   Recommended: version 1 (D2), unless S0-3 finds a pass that misreads it.
2. Order of work. Recommended: issues #5187 and #3243 first; tenant run T3
   of D12 then decides whether to accept this ADR.
3. Bucket exclusivity. Recommended: refuse a non-empty bucket (D5).
4. Orphan parts after a crashed direct load. Recommended: leave them to
   retention and print their keys.
5. Stream order. Recommended: a pre-pass over the mapped resource attribute
   columns (D9).
6. Elided identities per record. Recommended: one (D2).
7. Scope. Recommended: logs only (D1).

Two more came from the first review of this ADR:

8. A shard the scatter route refuses (D1). The route's refusals send a
   compaction unit to the two-level merge over its L0 objects; a direct
   load has none, and other shards of the same load may already have
   published. Candidates: route the refused shard's rows through the
   ordinary L0 ingest path, so compaction later builds that bucket as it
   does today; or hold every part PUT of the load until each shard has
   passed its last refusal point, so a refusal ends the load with nothing
   published. Neither is designed. Recommended: none until task T2's spec
   names one; T2 does not start without it.
9. The L0 encode term of the decision ratio (D12). No run reports it today;
   S0-1 adds it from the generator's L0 encode, whose writer settings may
   differ from ingest's. Recommended: the S0-1 figure, with S0-1 stating
   the settings, and stage 0's result reading the ratio as provisional if
   they differ from `flush_rlog_config`.

Two more came up while writing this ADR:

- Run T3 of D12 loads with `--bucket-concurrency 8`. With the default
  20 GiB cursor budget, issue #5187 saw three buckets at once fail closed
  on the 801-input buckets of this tenant (Context). Whether T3 can
  complete at eight with that budget is not known, and the run has to
  state the cursor budget it used.
- The derivation in Context reads issues #5187 and #3243 as removing the
  seal wait and dividing compaction wall time by 8. The second half no
  longer holds; the 1,566 s, the 342 s and the 22% are recomputed from
  run T3, not from a division.
