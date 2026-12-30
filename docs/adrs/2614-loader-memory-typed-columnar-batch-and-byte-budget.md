# ADR-2614: the bulk loader's memory is bounded by bytes, not by batch rows

Status: Accepted (2026-10-06). Issue #2614 (epic), Stage 0 #2613.
No persistent format changes. Every RLOG object stays byte-identical for the
same input and settings. This decision changes the loader's in-memory
representation of a batch, how many copies of it are alive at once, and what
bounds them.

Amends: none
Amended-by: ADR-2707, ADR-5200

## Context

`ravel-cli load` holds about 32 KB of resident memory per row of
`--batch-rows`. The figure is fitted from v0.22.0 release binaries on an
r6a.4xlarge (128 GB), loading ClickBench `hits.parquet`: 100M rows, 105
columns, 14.7 GB, about 419 bytes per row uncompressed.

| `--batch-rows` | depth | cursors | peak RSS | load |
|---|---|---|---|---|
| 150,000 | 4 | 16 | 8.7 GB | 1,204 s |
| 500,000 | 4 | 16 | 20.3 GB | 1,439 s |
| 500,000 | 1 | 16 | 16.8 GB | 2,789 s |
| 1,000,000 | 4 | 16 | 35.7 GB | 1,489 s |
| 1,000,000 | 1 | 16 | 31.7 GB | 2,892 s |

What this costs:
- **ClickBench cold time.** On the upstream ClickBench entry (RustFS on gp2),
  object size is the lever for cold queries. About 25 MB objects
  (1,000,000-row batches over 4 shards) halve the cold total (1,280 → 649 s).
  On 16 GB machines they also bring hot runs inside the page cache (q2 hot
  27.8 s → 4.1 s; #2615).
- **Small machines.** Today that object size loads only on machines with more
  than about 40 GB. At stock settings the loader swaps on 8 GB and fails on
  4 GB with `flush failed: timed out waiting for shard ack` (#2592).
- **Pipeline depth.** Depth 4 → 1 saves only 11–17%.

### Stage 0: where the memory is

Stage 0 profiled the whole loader by allocation site with jemalloc, at two
batch sizes, on the real corpus (#2613, `docs/internal/loader-memory-2613.md`).
Live heap at steady state, B = 500,000, K = 16 read cursors, S = 4 shards,
depth 4:

| site | live | per batch row | grows with |
|---|---|---|---|
| Parquet decode held by the read cursors | 7,010 MB | 14.0 KB | K × B: each cursor decodes a whole B-row Arrow batch of every column and deals only B/K rows from it per round |
| `build_columnar_batch` and every finished `ColumnarLogBatch` still alive | 3,764 MB | 7.5 KB | B × copies alive |
| the per-slot `vec![None; rows]` of `Option<AttrValue>` | 1,184 MB | 2.4 KB | B |
| owned `String` per string cell | 614 MB | 1.2 KB | B |
| `partition_columnar` per-shard clones (parent kept alive until the acks) | 4,152 MB | 8.3 KB | B × in-flight writes |
| encoder working set (mostly the memory store's held objects) | 2,873 MB | — | concurrent flushes, not B |

Two findings drive this decision:

- **The `AttrValue`-per-cell batch costs about 4.5 KB per row**, against 419
  bytes of raw data: a tenfold blow-up before anything is copied. A 32-byte
  `AttrValue` per cell across the 104 mapped attributes is 3.3 KB per row, and every string
  cell adds an owned `String` copied out of the Arrow buffer (the findings
  document's "Where the memory is" and "Multiplicity" sections). Up to
  1 + Q + 2D copies of it can be alive (building, queued, the router's
  parent, the per-shard copies).
- **No queue is bounded by bytes.** The decode queue, the write window and
  the per-shard flush permits are all counts. A larger `--batch-rows` grows
  every term until the machine runs out, which is the failure mode seen on
  every small box.

### Stage 0 reduction 1 (landed with #2621)

Each cursor's reader decodes ceil(B / K) rows at a time
(`services/ravel-cli/src/load/input.rs`), and `cursor_take_spans`
(`services/ravel-cli/src/load/logs.rs`) deals rows up to the same virtual
B-row boundary.
- At B = 500,000, one 360 s run each on a 16-vCPU, 30 GB x86_64 fleet
  executor (K = 16, 4 shards, memory store, jemalloc profiling on): peak RSS
  22.68 → 15.48 GB, Parquet live 7,010 → about 410 MB.
- Load rate looked unchanged, but that was inferred from when heap dumps
  fired, not from a measured wall-clock rate.

The checkpoint review blocked the first version. With K > 1, a cursor whose
partition ends short of its share was marked exhausted one round earlier
than before. Every row still loaded exactly once, but batch composition
changed (rows 1,000, K 4: batches of 950, 750, 667, 233 became 950, 917,
733). The byte-identity test compared the new dealer with itself and could
not see it. The fix round restored the old exhaustion round and added
`batch_composition_matches_the_pre_2613_dealer`, a differential test against
a test-only copy of the pre-change dealer, and the change landed with it.

## Decision

```mermaid
flowchart LR
  P[Parquet, K cursors<br/>read-ahead: ceil B/K rows] --> D[decode + build<br/>typed columnar batch<br/>~0.5 KB/row]
  D --> Q[decode queue]
  Q --> W[write window]
  W -->|move, not clone| R[partition by shard]
  R --> A[shard actor buffer<br/>accumulates to --target-bytes]
  A --> E[RLOG encode]
  E --> S[(object store)]
  B{{one byte budget<br/>--load-memory-bytes}} -. charges .- D
  B -. charges .- Q
  B -. charges .- W
  B -. charges .- A
```

### 1. Read cursors hold at most one reader batch each (landed, #2621)

As above. The decoded Arrow rows held by the cursors drop from K × B to
about B: one batch's worth across all cursors. Each cursor still keeps its
own reader and page-decode state. Batch composition must match the
pre-change dealer exactly (see above).

### 2. One copy of a batch at a time

`write_columnar` already takes the batch by value, but it partitions by
reference and keeps the parent alive until the shard acks. What changes:
- `partition_columnar` consumes the parent and builds the per-shard batches
  by draining its columns (moving cells), not by cloning them. Since wave 2
  the typed cells are copied by row instead; see the typed column amendment
  below.
- The parent is gone before any shard message is sent, so the router no
  longer holds it until the acks.

The clone path drops the parent's column dictionaries (`dyn_col_dicts`)
today. A parent dictionary cannot be copied onto a child as it is: its `ids`
hold one id per present cell of the parent's column, and the partition drops
columns a child leaves all-absent, so the vector is the wrong length and
misaligned for any child. What a child can keep is, for each column it
retains, the parent's `distinct` table, with `ids` cut down to the child's
present cells and the vector re-indexed onto the child's `dyn_columns`. The
child must pass the same `validate()` checks a loader-built batch does. The
encoder re-interns, so RLOG bytes are the same either way. The wave 1 task
keeps the dictionaries only if it shows byte identity; otherwise it keeps
dropping them and says so. Under decision 4 the dictionary becomes the
dictionary form of the typed string column, and the same subset-and-reindex
rule applies to it. Wave 1 drops the dictionaries at the split, and decision
4 decides the typed string column's dictionary form afresh: see the wave 1
dictionary amendment below.

### 3. Dense columns from the start

`build_columnar_batch` fills a dense column plus a validity bitmap in row
order. It keeps the first-occurrence rule, and drops the per-slot
`Option<AttrValue>` vectors and the compaction pass.

### 4. A typed columnar batch (an in-memory API change in `ravel-logseg`, not a format change)

`ColumnarLogBatch` carries:
- string columns as offsets plus bytes (or dictionary ids plus one
  dictionary; wave 2 took offsets plus bytes only and the loader attaches
  no dictionary, see the typed column amendment below);
- I64, F64 and Bool columns as plain vectors;
- validity as a bitmap.

It no longer carries `Vec<AttrValue>`. Strings are borrowed from, or copied
once out of, the Arrow buffers, never per cell into owned `String`s. For this
corpus the batch drops from about 4.5 KB to about 0.5 KB per row, and every
remaining copy shrinks with it.

`RlogWriter::build_object_columnar` reads the typed columns directly. ADR-0109
decision 7 (row and columnar builders produce byte-identical objects) still
holds, and the differential tests that pin it must pass unchanged.

### 5. One byte budget for the whole load

`--load-memory-bytes` is the budget. When unset it is derived from host
memory (MemTotal, capped by a cgroup limit) less the loader's own
non-budget floor: process baseline, Parquet reader and page-decode state per
cursor, and the encoder's working set for the concurrent flushes. Those are
the terms Stage 0 measured outside the batch copies. The implementing task
pins the floor's constants and states them. Where host memory cannot be read
(no `/proc/meminfo`, as on macOS), the budget falls back to a named constant
that the implementing task states, and the loader logs that it did so.

Every built batch is charged its measured size from the moment it is built
until the flush that consumes it completes or fails. That covers the time it
is:
- being built;
- queued;
- in the write window;
- held in a shard actor's buffer;
- held by a spawned flush task, including one queued behind the
  `--max-inflight-flushes` permits (Stage 0 measured that term separately
  from the encoder's working set).

The loader takes the charge on one shared budget before it builds a batch,
so the 1 + Q batches being built or waiting in the decode queue are covered.
ADR-0069's ingest byte budget only covers the tail of that lifetime. Its
charge is taken inside `write_columnar`, after the batch was built and
queued. It is cloned into every shard message and refunded when the flush
holding the bytes completes or fails. Reusing ADR-0069's charge unchanged
would therefore leave the build side, the second-largest Stage 0 term,
unbounded. The implementing task carries the loader's charge into the router
in place of a fresh one, so each batch is charged once from build to flush.
The loader waits for room before it builds; the router never refuses one of
its writes.

The decoder waits when the budget is spent.
- `--pipeline-depth`, `--decode-queue-batches` and `--max-inflight-flushes`
  remain upper bounds on counts.
- Exceeding memory becomes waiting, not swapping and a shard-ack timeout.
- When the budget cannot hold even one batch, the loader refuses at start
  with a message naming the budget and the batch's estimated size. (Only
  an explicit budget refuses; see the one-batch amendment below.)

### 6. Object size is set by bytes, not by batch rows

Shard actors already merge several batches into one object
(`BufContent::Columnar(Vec<_>)`). With 2–5 in place, the recommended way to
get large objects is a small `--batch-rows` (for example 50,000) and a
`--target-bytes` at the object size wanted, with the shard buffers inside the
byte budget (see the target-bytes amendment below: the target counts
uncompressed content). `--batch-rows` stops being a memory setting. The ClickBench
entry's `load` sizes `--target-bytes` and `--load-memory-bytes` from the
machine. The default object size is unchanged (retired by the ADR-2707
amendment below: the default now targets about 250,000 rows per
shard-object on every signal).

### Acceptance (pre-registered; measured with the #2592 method)

The release binaries run with the bot's cloud-init, the ClickBench corpus,
and loader RSS sampled every 5 s.

| criterion | how measured | target | source |
|---|---|---|---|
| 1,000,000-row objects (≥ 25 MB) load under a fixed RSS | r6a.4xlarge, `--target-bytes` at the object size | peak loader RSS < 8 GB | 8 GB predicted; 25 MB read off the B0 run, docs/adrs/2614-loader-memory-typed-columnar-batch-and-byte-budget.md:476 |
| load time no worse | same box; the first acceptance step measures main at 524bff9d (v0.22.0 plus #2621) at 1,000,000 rows, since 1,489 s was measured on v0.22.0 and #2621's wall-clock rate was never measured | ≤ 1.05 × that baseline | 1.05 predicted; the baseline is B0, docs/adrs/2614-loader-memory-typed-columnar-batch-and-byte-budget.md:476 |
| objects byte-identical | differential tests, row vs columnar and old vs new batch type, on fixed inputs | pass | crates/ravel-logseg/tests/rlog_v5_clustering.rs:277 |
| the corpus loads on a 4 GB machine with ≥ 25 MB objects | c6a.large, full ClickBench run | load completes, no swap-induced shard-ack timeout | predicted |
| the corpus loads on 8 GB and 16 GB with ≥ 25 MB objects | c6a.xlarge, c6a.2xlarge | load completes in ≤ 1.5 × today's stock load time on that machine | 1.5 predicted; stock load times at docs/adrs/2614-loader-memory-typed-columnar-batch-and-byte-budget.md:486 and :487 |

Query completion on 4 GB and 8 GB machines is reported, not gated. It also
depends on #2615 (the read cache serves nothing on these runs, q20 reads the
corpus twice, q33 exceeds the per-query limit), and on spill needing
`--cache-dir`, which the entry sets.

The measured results and a verdict per row are in the acceptance amendment
below.

## Rejected alternatives

- **Tune the entry around today's loader** (tiered `--batch-rows` by machine
  memory, #2592). Measured and rejected as the main route:
  - at about 28–32 GB per million batch rows, a 16 GB machine affords about
    250,000 rows and 8 GB less than stock;
  - neither reaches the object size where cold improves;
  - 1,000,000 rows on 32 GB completes only by swapping.
- **Lower `--pipeline-depth` or read cursors.** It saves 11–17% and doubles
  or triples load time (#2592). Depth is mostly unused because the decoder is
  the bottleneck; Stage 0 confirms it.
- **Stream the encode column by column from Arrow straight into the RLOG
  writer, with no intermediate batch.**
  - It would remove the batch entirely.
  - But the per-shard split, the stamp and identity resolution, and the
    dictionary interning all need a batch of rows grouped by shard first.
  - The writer's columnar path (`writer.rs`, about 6,600 lines) would be
    rewritten around a different input contract, and the byte-identity
    argument would have to be rebuilt from scratch.
  - The typed batch (decision 4) gets most of the saving (4.5 → 0.5 KB per
    row) with the existing contract.
- **A memory-only fix in the RLOG format** (smaller blocks, a different
  column layout). The format is frozen (`docs/log-segment-format.md`), and
  Stage 0 shows the memory is the in-memory representation, not the encoded
  object.
- **Make `--store memory` or the loader spill batches to local disk under
  pressure.** It adds a local-disk dependency to a path that writes straight
  to object storage. A byte budget that makes the decoder wait achieves the
  same bound without it.

## Consequences

- **`--batch-rows` stops being the memory knob.**
  - On large machines the default load is unchanged; objects stay at today's
    size unless `--target-bytes` is raised (retired by the ADR-2707
    amendment below, which derives the target from the first batch).
  - On small machines the byte budget turns "swap, then a shard-ack timeout"
    into slower progress.
- **API change.** The `ColumnarLogBatch` change touches `ravel-logseg`'s
  writer, `ravel-ingest`'s router and shard actor, `ravel-cli`'s loader, and
  `ravel-bench`'s columnar load harness (`columnar_load.rs`, which builds a
  `ColumnarLogBatch` with `from_records` and drives `write_columnar`).
  - The OTLP ingest flush builds row-shaped buffers through
    `build_object`, not through the columnar path, so it is unaffected; the
    implementing task confirms that by grep.
  - Compaction, erasure rewrite and the audit writer use the row builder and
    are unaffected.
- **The `--pipeline-depth` help text.** It said the working set scales by
  roughly the depth. Stage 0 measured otherwise, and #2621 corrected it.
- **Validation.** The ClickBench entry's sizing (#2592) waits for this epic,
  then is measured on all nine machine types before any upstream PR.

## Amendment (2026-10-07): wave 1 drops dictionaries at the split (issue #2624)

<!-- amendment-applies: sections="2. One copy of a batch at a time" pointer="wave 1 dictionary amendment" -->

Decision 2 left open whether wave 1 keeps the parent's column dictionaries
(`dyn_col_dicts`) on the per-shard batches. It does not: `partition_columnar`
drops them, and every per-shard batch has an empty `dyn_col_dicts`, as the
clone path did. The move itself stands as decision 2 states it: cells,
residual attribute lists and stream blobs move into the shards, the parent
is freed column by column, and it is gone before any shard message is sent.
(Wave 2's typed cells are copied by row rather than moved; residual lists
and stream blobs still move. See the typed column amendment below.)

An earlier revision of wave 1 kept them, cut down and re-indexed per
decision 2, and was reverted:

- Keeping them costs one copy of each distinct value per shard that uses
  it. In the measured run those child dictionaries held a median 62 MB.
- That memory is invisible to the byte budget. `est_columnar_bytes`, the
  figure a shard buffer registers and the write is charged, does not read
  `dyn_col_dicts` (it does now; see the columnar charge amendment below),
  so decision 5's budget could not bound it. This epic's
  goal is memory a budget bounds.
- `validate()` checks dictionary entries against `Str` and `Bytes` cells
  only, so a `Bytes` column holding a `List` or `Map` cell needed a
  carve-out that gave that shard no dictionary.

Figures, `ravel-cli load` on ClickBench `hits.parquet` at
`--batch-rows 500000 --read-cursors 16 --shards 4`, one run per binary
(docs/internal/loader-memory-2613.md, "Wave 1 (#2624)"):

- With dictionaries dropped, peak RSS fell from 15.48 GB (stage 0) to
  11.37 GB.
- Keeping them peaked at 11.33 GB, within the 0.02 GB spread of two runs of
  that code, so no effect is resolved.
- Median total live heap was 10,267 MB dropped against 9,833 MB kept, and
  the dropped run had read an estimated 33.2 million rows by +358 s against
  32.1 million.

Stored objects are byte-identical either way, since the writer interns
dictionary entries by their bytes. Decision 4 decides the typed string
column's dictionary form afresh, inside a batch whose bytes the budget
counts; decision 2's subset-and-reindex rule for it no longer binds.

## Amendment (2026-10-07): the typed column has no dictionary form (issue #2625)

<!-- amendment-applies: sections="4. A typed columnar batch (an in-memory API change in `ravel-logseg`, not a format change)" pointer="typed column amendment" -->

Decision 4 offered string columns as offsets plus bytes "or dictionary ids
plus one dictionary". Wave 2 took only the first form. A `DynColumn`'s cells
are a `DynCells` payload: `Str` and `Bytes` cells as one byte buffer with
`u32` offsets per column per batch (a `Bytes` column also keeps the original
of each `List` or `Map` cell in a side list), `I64` and `F64` cells as plain
vectors, and `Bool` cells as a vector of flags.

- The loader attaches no dictionary: `build_columnar_batch` leaves
  `dyn_col_dicts` empty.
- The writer's dictionary path (`StrColumnDict`, ADR-0109 decision 3)
  remains for other producers that supply one. No production producer in
  this repository does after this change; the differential tests drive it
  through `ColumnarLogBatch::with_dictionaries`.
- `partition_columnar` copies typed cells by row (`DynCells::push_from`):
  string and byte cells are copied and a nested `List` or `Map` original is
  cloned. Only residual attribute lists and stream blobs still move.
  Decision 2's "moving cells" described the `AttrValue` cells this
  replaced.
- One column's bytes in one batch are bounded by its `u32` offsets:
  `u32::MAX` bytes, one byte short of 4 GiB.
  A value that would pass that is refused with `LimitExceeded`, which the
  loader reports as a load error naming the column and suggesting a smaller
  `--batch-rows`, and `validate()` refuses offsets that are not monotonic.

Measured outcome, `ravel-cli load` on ClickBench `hits.parquet` at
`--batch-rows 500000 --read-cursors 16 --shards 4`, stopped after 360 s,
one run per setting (docs/internal/loader-memory-2613.md, "Wave 2
(#2625)"):

- Peak RSS over the run was 11.02 GB, against 11.37 GB in wave 1. The
  host differed (8 cores and 16.0 GB of memory, against 16 cores and
  32.1 GB), so the comparison does not isolate the change.
- The load wrote to the in-memory object store, which holds every written
  object in the measured process: `push_section` held 9.4 GB in the last
  heap dump.
- Three of the four pre-registered targets were missed. Bytes per batch
  row: 1,334 in a one-off measurement, against 0.5 to 1 KB, so decision 4's
  "about 0.5 KB per row" did not hold on this corpus, whose 75 integer
  columns are present on every row and take 600 bytes per row by
  themselves. Under 1 GB at batch build and at shard partitioning: medians
  1,793 MB and 1,648 MB. Peak RSS 5 to 7 GB: 11.02 GB.
- One target was met: at `--batch-rows 1000000` the load ran its 360 s
  without running out of memory, at a 13.33 GB peak.

At about 667 MB a batch in that one-off measurement, the two site medians
are about 2.7 and 2.5 batches held at once. Wave 3's byte budget (decision
5) targets that remaining multiplicity, the number of batch copies alive,
rather than the size of one batch.

## Amendment (2026-10-07): --target-bytes counts uncompressed content and pipeline depth caps batches per object (issue #2626)

<!-- amendment-applies: sections="6. Object size is set by bytes, not by batch rows" pointer="target-bytes amendment" -->
<!-- amendment-supersedes: phrase="`--target-bytes` at the object size wanted" pointer="target-bytes amendment" -->
<!-- amendment-supersedes: phrase="`--batch-rows` stops being a memory setting" pointer="target-bytes amendment" -->

Decision 6 set `--target-bytes` at the object size wanted. Wave 3 measured
that setting and the stored objects came out far smaller, for two reasons:

- The target is compared with the shard buffer's estimated uncompressed
  content (`est_columnar_object_bytes` in `log_shard.rs`, checked by
  `size_trigger_fires`), and the stored object is the zstd-compressed
  RLOG. On ClickBench `hits.parquet` at `--batch-rows 50000 --target-bytes
  25000000 --shards 4 --read-cursors 16 --pipeline-depth 4`, one run of
  2,651 objects stored a median of 1.67 MB (p10 1.12 MB, p90 2.41 MB,
  largest 3.46 MB), about 15 times below the target (corrected in the
  acceptance amendment below: that run's objects closed before the target,
  under the pipeline-depth cap and the 2 s age trigger, and the
  estimate-to-stored ratio on this corpus is about 65 to 75 times).
- Each Strict write waits for the flush of its own batch, and the loader
  keeps at most `--pipeline-depth` writes in flight, so one object merges
  at most `--pipeline-depth` batches' slices however large the target. The
  measured objects held about 1.5 of the 12,500-row slices a 50,000-row
  batch puts on each of 4 shards, under that cap of 4; which trigger
  closed each object was not split out.

Figures from docs/internal/loader-memory-2613.md, "Wave 3 (#2626)".

The recipe for large stored objects from small batches, and the
ClickBench entry's sizing of `--target-bytes`, are not settled by wave 3.
The wave 4 measurement (#2627) settles them; until then the
`--target-bytes` help and docs/guides/ingest.md say the recipe is pending
(settled in the acceptance amendment below, which the help and the guide
now carry).

`--batch-rows` is not a memory setting for the batches the budget charges,
but memory outside the budget still scales with it: the read cursors'
decode holds about one batch of rows in total, and each flush's working
set scales with its per-shard slice. The floor constants were measured at
500,000-row batches.

The rest of decision 6 stands. Shard actors merge batches, the shard
buffers are inside the byte budget, and the default object size is
unchanged (that last clause is retired by the ADR-2707 amendment below).
When the decoder stays waiting on a full budget, the loader
flushes every shard buffer early, so a target the budget cannot hold
yields smaller objects rather than a stalled load.

## Amendment (2026-10-07): a derived budget below one batch admits one batch at a time (issue #2626)

<!-- amendment-applies: sections="5. One byte budget for the whole load" pointer="one-batch amendment" -->

Decision 5 has the loader refuse at start when the budget cannot hold one
batch, and charge each batch its measured size from the moment it is
built. As implemented:

- Only an explicit `--load-memory-bytes` below one batch refuses: the
  first batch at start, before anything is written, and a later one once
  the writes in flight have resolved, reported as a partial load. A
  derived budget (host memory less the floor, or the 4 GiB fallback) below
  one batch admits one batch at a time and logs a warning naming the
  batch, the budget, its source and the floor. The floor is sized with the
  resolved read-cursor count. A derived budget is the loader's own estimate
  of headroom, and refusing on it would fail a load on a small host that
  can run one batch at a time.
- The charge before the build is an estimate: the previous batch's bytes
  per row times the rows, and zero for the first batch. It is resized to
  the measured `heap_bytes` once the batch is built. The first batch and a
  batch wider than its estimate are therefore built partly uncharged, and
  the reported peak is bytes charged, not bytes held.
- The shard buffers keep registering `est_columnar_bytes` for their own
  accounting (the backstop, the queued-flush cap and the buffered-bytes
  metric), as before the budget. Only the loader's charge uses the measured
  size, so a budget that never binds lays objects out as an unbudgeted load
  does.

## Amendment (2026-10-08): acceptance measured (issue #2627)

<!-- amendment-applies: sections="Acceptance (pre-registered; measured with the #2592 method)|Amendment (2026-10-07): --target-bytes counts uncompressed content and pipeline depth caps batches per object (issue #2626)" pointer="acceptance amendment" -->
<!-- amendment-supersedes: phrase="about 15 times below the target" pointer="acceptance amendment" -->
<!-- amendment-supersedes: phrase="say the recipe is pending" pointer="acceptance amendment" -->

Wave 4 ran the pre-registered acceptance. ClickBench `hits.parquet` was
loaded into RustFS on gp2 volumes with release binaries built from main
4b1241534; loader RSS is the `ravel-cli` process, sampled every 5 s.
Queries ran on the r6a.4xlarge rows, where all 43 statements were
answered; the query column is cold total seconds, hot total seconds and the
geometric mean.

| run | box | flags | load | peak loader RSS | stored objects, median | queries |
|---|---|---|---|---|---|---|
| B0, main 524bff9d8 (before waves 1-3) | r6a.4xlarge | `--batch-rows 1000000` | 1,461 s | 26.3 GB | 24.8 MB mean (413 objects, 10,227,376,733 bytes; median not recorded) | 648.4 / 64.4 / 0.804 |
| R1 | r6a.4xlarge | `--batch-rows 100000 --pipeline-depth 16 --target-bytes 375000000 --load-memory-bytes 5000000000` | 602 s | 4.38 GB | 5.7 MB | 1,283.7 / 66.0 / 0.983 |
| R1b | r6a.4xlarge | as R1, `--target-bytes 1650000000` | 790 s | 5.44 GB | 10.2 MB (the 2 s age trigger closed 798 of 916) | 1,005.7 / 63.6 / 0.859 |
| R1c | r6a.4xlarge | as R1b, `--max-flush-delay 30s` | 1,990 s | 4.34 GB | 21.5 MB | 622.0 / 61.0 / 0.782 |
| R1d | r6a.4xlarge | as R1c, `--pipeline-depth 24 --load-memory-bytes 5500000000` | 1,139 s | 5.77 GB | 21.9 MB median, 22.4 MB mean (455 objects, 10,196,683,756 bytes) | 602.4 / 60.6 / 0.779 |
| R1e | r6a.4xlarge | as R1c, `--pipeline-depth 32 --load-memory-bytes 6500000000` | 858 s | 6.42 GB | 22.1 MB median, 22.6 MB mean (451 objects, 10,197,978,095 bytes) | 600.7 / 59.9 / 0.772 |
| R2 | c6a.2xlarge, 16 GB | R1b flags | 1,041 s (stock v0.22.0: 1,448 s) | 4.35 GB | 8.6 MB | 42 of 43 answered |
| R3 | c6a.xlarge, 8 GB | R1b flags, `--load-memory-bytes 3000000000` | 1,908 s (stock: 2,905 s) | 4.00 GB | 11.5 MB | 37 of 43 answered |
| R4 | c6a.large, 4 GB | R1b flags, `--read-cursors 2 --load-memory-bytes 1200000000` | 3,981 s (stock: load failed) | 2.02 GB | 10.4 MB | 28 of 43 answered |
| R5 | r6a.4xlarge | as R1e, `--target-bytes 1850000000` | 896 s | 7.03 GB | 24.5 MB median, 25.1 MB mean (407 objects, 10,206,007,213 bytes) | 499.4 / 60.6 / 0.769 |
| R6 | c6a.2xlarge, 16 GB | R5 flags | 1,203 s (stock: 1,448 s) | 6.04 GB | 24.5 MB median, 24.9 MB mean (410 objects, 10,205,895,571 bytes) | 42 of 43 answered |
| R7 | c6a.xlarge, 8 GB | R5 flags, `--pipeline-depth 24 --load-memory-bytes 3500000000` | 1,965 s (stock: 2,905 s) | 4.92 GB | 23.9 MB median, 23.9 MB mean (426 objects, 10,202,084,220 bytes) | 37 of 43 answered |
| R8 | c6a.large, 4 GB | R5 flags, `--pipeline-depth 16 --read-cursors 2 --load-memory-bytes 1200000000` | 3,905 s (stock: load failed) | 1.95 GB | 17.1 MB median, 18.3 MB mean (563 objects, 10,322,446,037 bytes) | 28 of 43 answered |

Verdicts against the acceptance table:

- **Large objects under a fixed RSS: met by R5 on the mean.** R5 peaked
  at 7.03 GB of loader RSS against the 8 GB limit and stored 25.1 MB mean
  objects (10,206,007,213 bytes / 407 objects), the same basis as B0's
  24.8 MB mean; its median is 24.5 MB, 2% under 25 MB. R1d and R1e, at the 1,650,000,000 target, peaked at
  5.77 and 6.42 GB but stored 21.9 and 22.1 MB median objects (90th
  percentile about 30 MB), about 12% short of the 25 MB this table names;
  their means are 22.4 MB (R1d, 10,196,683,756 bytes / 455 objects) and
  22.6 MB (R1e, 10,197,978,095 bytes / 451 objects), about 10% short on
  the same basis. B0 itself, the baseline this table's 25 MB
  figure was read off, sat at 24.8 MB mean (10,227,376,733 bytes / 413
  objects; its median was not recorded). Stored bytes per row, each total
  divided by the corpus's 99,997,497 rows: B0 102.3 (10,227,376,733), R1
  99.1 (9,912,541,268), R1d 102.0 (10,196,683,756) and R1e 102.0
  (10,197,978,095), so B0 stores about the same 100 to 102 bytes per row
  as the later runs. The wave 4
  pre-registration on #2627 set a 20 MB median as the pass band, which
  R1d and R1e meet; the follow-up pre-registration set a 24 MB median
  and a 25 MB mean for R5, and R5 meets both.
- **Load time no worse: met.** The baseline is B0 at 1,461 s, so the limit
  is 1,534 s; R1d took 1,139 s (0.78x), R1e 858 s (0.59x) and R5 896 s
  (0.61x).
- **Objects byte-identical: met** by the row-versus-columnar tests in
  `ravel-logseg` (`row_and_columnar_paths_identical_under_a_key` and its
  siblings), which pass on this tree.
- **4 GB: the load is met, the object size is not.** R8 completed in
  3,905 s at 1.95 GB peak loader RSS, so no shard-ack timeout ended it,
  where stock v0.22.0 failed. The budget bound hard (187 decoder waits,
  peak charge 1,198,284,910 bytes of 1,200,000,000), and its flush split
  is size 240, age 20, final 310 over the 570 objects it wrote (563 of
  them above 100 KB, the count the table's median and mean use; R5's 408
  written and 407 above 100 KB differ the same way). The `final` count
  includes the stall flusher's early drains, which publish through the
  same `FlushNow` path as the end-of-input drain. Its objects are 17.1 MB
  median (10th percentile 2.9 MB) and 18.3 MB mean, short of 25 MB. R4,
  at the R1b flags, also completed where stock failed, with the budget
  binding (163 decoder waits, peak charge 1,199,715,423 bytes), at
  10.4 MB median objects.
- **16 GB: the load time is met, objects are 2% short of 25 MB on the
  median and 0.4% on the mean.** R6 ran the R5 flags unchanged: 1,203 s,
  0.83x the stock 1,448 s against the 1.5x
  limit, at 6.04 GB peak loader RSS, with 24.5 MB median and 24.9 MB mean
  objects (10,205,895,571 bytes / 410 objects). R2, at the R1b flags,
  took 0.72x at 8.6 MB median objects.
- **8 GB: the load time is met, objects are about 4% short of 25 MB.**
  R7, at depth 24 and a 3,500,000,000-byte budget, took 1,965 s, 0.68x
  the stock 2,905 s, at 4.92 GB peak loader RSS, with 23.9 MB median and
  mean objects (10,202,084,220 bytes / 426 objects). The budget bound:
  the charge peaked at 3,497,782,663 bytes and the decoder waited 9
  times. R3, at the R1b flags, took 0.66x at 11.5 MB median objects.

The R2 to R4 runs used the R1b flags, at depth 16 and the 2 s age
trigger, so their objects are 8.6 to 11.5 MB. R6 to R8 ran the R5 recipe:
R6 with its depth and budget unchanged, R7 and R8 with
`--pipeline-depth` and `--load-memory-bytes` scaled down to the host.
Query completion, reported and not gated: each of R6, R7 and R8 failed
exactly the statements that R2, R3 and R4 failed on the same host (1, 6
and 15 of 43), so the larger objects did not change which statements
complete there; that remains #2615.

The recipe for large stored objects from small batches, which the
target-bytes amendment left open, is R5:

```sh
--batch-rows 100000 --target-bytes 1850000000 --max-flush-delay 30s \
  --pipeline-depth 32 --load-memory-bytes 6500000000
```

On an 8 GB host R7 used `--pipeline-depth 24 --load-memory-bytes
3500000000`, and on a 4 GB host R8 used `--pipeline-depth 16
--read-cursors 2 --load-memory-bytes 1200000000`.

The target-bytes amendment's "about 15 times below the target" is wrong as
a ratio. Stored bytes per row, from the measured totals above, run 99.1
to 102.3 across B0, R1, R1d and R1e; call it about 100 to 102. R1e stored
453 objects, 451 of them
over 100 KB (the listing its median and mean are read from), so
99,997,497 / 451 is about 221,724 rows per object, and at the
1,650,000,000 target that is about 7,440 estimated bytes per row
(1,650,000,000 / 221,724). That pair, about 7.4 KB estimated against
about 102 B stored per row, predicts 221,724 x 102 is about 22.6 MB,
R1e's own mean: there is no over-prediction, so the 1,650,000,000 target
was simply too low for 25 MB objects on this corpus. The same arithmetic
gives 1,850,000,000 / 7,440 is about 248,656 rows, times 102 B is about
25.4 MB; R5 was pre-registered on that figure and measured 25.1 MB mean.
Stored objects are about 65 to 75 times below `--target-bytes` once
nothing else closes them first: 375,000,000 stored 5.7 MB (R1, 66x),
1,650,000,000 about 22 MB (R1c to R1e, 75x), and 1,850,000,000 24.5 MB
median and 25.1 MB mean (R5, 75x on the median, 74x on the mean). The wave 3 run's objects were closed early by the
pipeline-depth cap and the age trigger, so its 15x measured those caps.
The ratio is a property of this corpus, not of the format.

All three settings are needed. Without `--max-flush-delay 30s` the age
trigger closes most objects first (R1b). With objects that large, load
time scales with `--pipeline-depth`, because each Strict write waits for
the flush of its own batch and the depth bounds how many batches fill a
shard buffer at once: 16, 24 and 32 took 1,990, 1,139 and 858 s (R1c to
R1e). The budget grows with the depth, since more batches are held at
once. R5, which differs from R1e only in the larger target, peaked at
7.03 GB of loader RSS against R1e's 6.42 GB. The `--target-bytes` help
and docs/guides/ingest.md now carry this recipe and its measured outcome
in place of "pending", and the `--pipeline-depth` help carries the depth
sweep.

## Amendment (2026-10-10): the default object size changes for every signal (ADR-2707 decision 9)

<!-- amendment-applies: sections="6. Object size is set by bytes, not by batch rows|Consequences" pointer="ADR-2707 amendment" -->
<!-- amendment-supersedes: phrase="The default object size is unchanged" pointer="ADR-2707 amendment" -->

Decision 6 and the Consequences kept the default object size as it was and
made large objects a recipe: a small `--batch-rows` with `--target-bytes` at
the size wanted. ADR-2707's Stage 0 measured what the default costs on
spans: 200 M spans at `--batch-rows 10000 --target-bytes 1` wrote 80,000
objects of about 52 KB in 597 s, a cold 1 h trace lookup then took 566 s
(160,003 resolve GETs, two per commit record above the 25,000-entry cache
cap), compaction of those objects took 92 min for one shard at default
settings, and the same data in 1 M-row batches wrote 800 objects in 110 s
with a 0.68 s lookup. The merging path with an explicit target did not
rescue it: a 75,000,000 target against a buffered estimate under about 300
B/span never fired, and every object waited out the 60 s age trigger.

ADR-2707 decision 9 therefore retires "the default object size is
unchanged" on every signal:

- a shard-object targets about 250,000 rows (`DEFAULT_OBJECT_ROWS`), and
  `--target-bytes` is derived from the first batch as `DEFAULT_OBJECT_ROWS
  x est_bytes_per_row`, with the estimate taken from the shard buffer's own
  size-trigger ruler so the trigger fires at about 250,000 rows;
- `--pipeline-depth` defaults to `ceil(DEFAULT_OBJECT_ROWS x shards /
  batch_rows)`, so the size trigger fires as the last in-flight batch lands
  (superseded: see the depth margin amendment below), bounded above by `--load-memory-bytes / (batch_rows x est_bytes_per_row)`;
  when the memory bound binds, objects close smaller and the report says so;
- the default `--max-flush-delay` is 60 s;
- the flush-trigger mix and the no-effect warning go on every signal's
  report, with an exact-object-count test per signal.

Overrides keep the old layout: `--target-bytes 1` flushes every batch, and
an explicit `--batch-rows` sets the batch. The byte budget, the typed
columnar batch, the one-copy rule and the stall flusher stand as written;
only the default target, depth and age change. The target-bytes amendment's
rule that the target counts uncompressed content stands and is what the
derived target is measured against. The ClickBench entry's recipe (the
acceptance amendment's R5) is unaffected: an explicit `--target-bytes` wins
over the derived default.

## Amendment (2026-10-20): the derived depth runs a quarter past the rows bound (issue #3119)

<!-- amendment-applies: sections="Amendment (2026-10-10): the default object size changes for every signal (ADR-2707 decision 9)" pointer="depth margin amendment" -->
<!-- amendment-supersedes: phrase="so the size trigger fires as the last in-flight batch lands" pointer="depth margin amendment" -->

The amendment above restates ADR-2707 decision 9's depth as
`ceil(DEFAULT_OBJECT_ROWS x shards / batch_rows)`. A window of exactly
that many batches holds one target per shard on average, so every shard
that drew less than its share was still short of the target when the
depth flush closed it, and the size trigger did not fire as that
sentence said on about half the shards. ADR-2707's depth margin
amendment (issue #3119) replaces it: while the depth flush runs (a
derived target), the derived depth is that rows bound plus a quarter of
it, rounded up, still lowered to the memory bound and capped at 1,024;
with an explicit `--target-bytes` the depth flush is off and the derived
depth stays the plain rows bound. ADR-2707's amendment carries the
measurements and the object sizes the margin gives.

Refs: #3119

## Amendment (2026-12-19): the columnar charge counts what a batch holds (ADR-5200 decision 1, issue #5347)

<!-- amendment-applies: sections="Amendment (2026-10-07): wave 1 drops dictionaries at the split (issue #2624)" pointer="columnar charge amendment" -->

The wave 1 amendment says `est_columnar_bytes` does not read
`dyn_col_dicts`. ADR-5200 decision 1 changed that function: it now charges
a columnar batch the lengths of the buffers it owns, any column dictionary
included, plus the `ColumnarLogBatch` struct once
(crates/ravel-ingest/src/log_shard.rs). The reason wave 1 gave for
dropping dictionaries at the split is therefore historical; the decision
stands, since `partition_columnar` still drops them and every shard batch
still carries an empty `dyn_col_dicts`. Decision 5's loader budget is
unchanged and still charges the measured `heap_bytes`.

Refs: #5347
