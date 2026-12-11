# Run-form writer input from the L0 flush, 2026-12-11

Issue #3853. Bench-only prototype: `logs_flush_runs`
(crates/ravel-bench/benches/logs_flush_runs.rs, harness and arms in
crates/ravel-bench/benches/common/flush_runs.rs, byte checks pinned by
crates/ravel-bench/tests/logs_flush_runs.rs). No production code changed.

## Pre-registration

Registered with the task, before any code was written:

- An outside review predicted a net saving of 1.0 to 2.4 µs per line.
- The task's expectation: 0.8 to 2.0 µs per line.
- KILL: net saving of RUN-B against R below 0.8 µs per line on the cluster
  shape; a regression above 0.2 µs per line on either bypass shape; any byte
  difference between the arms' objects.

Written after a two-round smoke run (2 cluster flushes, 1 flush per bypass
shape; figures below under Smoke run) and before the full pass:

- RUN-B against R on the cluster shape, net: 2.5 to 4.0 µs per line.
- R-SORTED against R: a saving of 0.5 to 1.5 µs per line on every shape.
  The smoke run showed the run arms faster than R on both bypass shapes,
  where no run forms; R-SORTED was added to measure ordering alone.
- RUN-B against R-SORTED on the cluster shape, the saving due to run form
  alone: 1.5 to 3.0 µs per line.
- Run-form share of attribute cells about 80%, about 1,200 runs and as many
  sets per flush.
- RUN-B against R-SORTED on the bypass shapes: a cost of 0 to 0.5 µs per
  line (the classification pass).

RUN-B-CAP was added after the first full pass, which showed the flush
forming about 3.4 times the sets ADR-3853 R6's starting cap allows. No
figure was registered for it.

## Verdict

**Not killed.** No byte difference in any object. RUN-B saves 3.04 µs per
ingested line net against R on the cluster shape (paired per round, median;
range 2.85 to 3.53 over 12 rounds), above both registered ranges (1.0 to 2.4
and 0.8 to 2.0). It does not regress either bypass shape against R: it is
0.78 µs per line cheaper on `bypass-sparse` and 2.01 cheaper on
`bypass-churn`.

The registered question bundles two changes, and the R-SORTED control
separates them:

- **Ordering alone** (R-SORTED against R): 1.25 µs per line on the cluster
  shape. Handing the writer rows already in its own order makes its encode
  cheaper (gather, page staging and bloom read rows in sequence). This needs
  no run batch, no classification and no ADR amendment.
- **Run form on top of ordering** (RUN-B against R-SORTED): 1.77 µs per
  line. By per-phase medians, RUN-B's classification and batch build
  together are 0.11 cheaper than R-SORTED's ordering and cell build, and its
  encode is 1.71 cheaper.
- **Under R6's set cap** (RUN-B-CAP), run form adds only 0.27 µs per line on
  top of ordering: the cap admits 354 of the flush's 1,215 runs, 23.4% of
  attribute cells instead of 80.9%.
- **On the bypass shapes against R-SORTED**, run form costs 0.07 µs per line
  on `bypass-sparse` (inside the noise) and 0.61 on `bypass-churn` (round
  range -0.56 to +2.37, so the total is noise there). The classification
  and build phases alone, where the churn shape's 41 µs encode does not add
  its noise, cost 0.04 more than R-SORTED's batch build on `bypass-sparse`
  and 0.33 more on `bypass-churn`. Against R-SORTED rather than R, that
  second figure is above the 0.2 bypass threshold. The registered criterion
  is against R, where ordering pays for it.

## Setup

- Host: x86_64, 16 vCPU, 30 GB (`uname -m`, `nproc`, `MemTotal` 32,132,612
  kB), shared fleet executor. `cargo bench` profile, jemalloc as global
  allocator, `CARGO_BUILD_JOBS=4`.
- Fixture: the cluster shape of this directory's README at the default seed,
  `--lines` sized to cut 12 flushes, replayed in request order on one thread
  (the server's 32 concurrent clients interleave requests at the shard; this
  replay does not). Records routed to shard 0 of 4 by `shard_for_log`,
  appended unsorted.
- Flushes: 12 cluster flushes, 135,693 rows, 11,307.8 rows per flush, 9.11
  rows per stream per flush, 338,418 attribute entries per flush. Each
  bypass shape: 6 flushes, 67,511 rows; `bypass-sparse` 1.90 rows per stream
  per flush, `bypass-churn` 9.07.
- Writer: `IngestConfig::default()`'s RLOG settings, no indexed field, no key
  index field, no clustering key, `finish_with_stats` inline (the gated page
  split of the server's flush writes the same bytes).
- Clock: thread CPU per arm phase, summed per round over the shape's
  flushes, divided by rows. Phases: classify (writer ordering, run
  classification, and for RUN-A moving cells out of the cell tier), build
  (the stream-attribute check, cell and run tier build, `RunLogBatch`
  validation), encode (`push_runs` and finish). The row medians below are
  taken per column, so a row's phases need not add up to its total.
- Rounds: 12, interleaved: every arm runs on every flush once per round, in
  an order that rotates by round and flush. One-minute load average before
  each round: 2.35 to 4.86.

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_flush_runs -- \
  --flushes 12 --bypass-flushes 6 --rounds 12
```

## Byte checks

Every arm's object is compared, by blake3 over the finished bytes, with the
object `push_columnar` writes from the same rows in arrival order:

- the edge fixture (`edge_rows`): a name repeated in one record whose first
  occurrence is constant and the second not, and one whose first occurrence
  varies and second is constant; one name under two types; an attribute
  absent on one row of a stream; `0.0` against `-0.0`; a constant NaN;
  nested values; a list and a bytes value under one name; two records of one
  stream with equal timestamps; a row with its attributes in another order;
  a stream of exactly 4 rows and one of 3;
- 500 random flushes (`fuzz_rows`), with values from two-way choices so runs
  form, random drops, repeats and reorderings, and timestamp ties;
- every flush of every shape, every arm, every round: 12 x 12 x 5 cluster
  encodes and 2 x 6 x 12 x 5 bypass encodes, 1,440 in all.

Differences: 0. The test target pins the edge fixture's run counts (3 runs,
53 of 113 attribute cells run-form), 400 random flushes, small cluster
flushes, both bypass shapes and the cap's fallback. Each was shown failing
against a deliberately broken classifier: float equality by value instead
of bit pattern, a dropped residual, an attribute absent on a row admitted,
RUN-A ignoring absent cells, and the cap never decremented.

## Cluster shape

Thread CPU, µs per ingested line, medians over 12 rounds:

| Arm | Classify and order | Batch build | Encode | Total | Run-form cells | Runs (= sets) per flush |
|---|---|---|---|---|---|---|
| R | 0.000 | 2.006 | 9.334 | 11.333 | 0% | 0 |
| R-SORTED | 0.052 | 1.904 | 8.159 | 10.107 | 0% | 0 |
| RUN-A | 0.646 | 1.808 | 6.451 | 8.904 | 80.9% | 1,215 |
| RUN-B | 1.029 | 0.818 | 6.446 | 8.293 | 80.9% | 1,215 |
| RUN-B-CAP | 0.883 | 1.245 | 7.698 | 9.827 | 23.4% | 354 |

Paired per round, total minus the base's total, µs per line, median [min,
max]:

| Arm | minus R | minus R-SORTED |
|---|---|---|
| R-SORTED | -1.247 [-1.674, -1.099] | |
| RUN-A | -2.440 [-3.041, -2.221] | -1.181 [-1.459, -1.102] |
| RUN-B | **-3.040 [-3.525, -2.854]** | -1.773 [-1.975, -1.659] |
| RUN-B-CAP | -1.525 [-1.924, -1.384] | -0.273 [-0.405, -0.209] |

RUN-A pays the full cell build and then 0.59 µs per line to classify on the
columns and move run-form cells out; RUN-B's classification pass (0.98
beyond ordering) also resolves every attribute to its column, so its build
copies only the cells that stay cell-form. Its classify and build together
are 0.16 µs per line below R's build. Both run arms get the same encode,
2.89 below R's.

### Encode sections

From a second run built with `--features stage-timing` (6 rounds, before
RUN-B-CAP existed; one-minute load average 4.12 to 12.86). Writer clock, wall
time on the encoding thread, µs per line, medians:

| Section | R | R-SORTED | RUN-A | RUN-B |
|---|---|---|---|---|
| `sort_group` | 0.073 | 0.033 | 0.032 | 0.033 |
| `column_build` | 2.503 | 2.020 | 0.751 | 0.752 |
| `page_encode` | 3.478 | 2.963 | 2.730 | 2.744 |
| `group_layout` | 0.292 | 0.285 | 0.285 | 0.284 |
| `section_zstd` | 0.029 | 0.029 | 0.028 | 0.028 |
| `bloom` | 3.160 | 2.847 | 2.631 | 2.625 |
| `postings` | 0.002 | 0.002 | 0.002 | 0.002 |
| `skip_key_idx` | 0.000 | 0.000 | 0.000 | 0.000 |
| `framing` | 0.066 | 0.053 | 0.049 | 0.051 |

That run's cluster totals: R 11.702, R-SORTED 10.327, RUN-A 9.053, RUN-B
8.413; RUN-B minus R -3.286 [-3.291, -2.772].

Ordering takes 0.48 µs per line off `column_build`, 0.52 off `page_encode`
and 0.31 off `bloom`. Run form takes a further 1.27 off `column_build` (the
section that materializes and stamps each block's rows), 0.22 off
`page_encode` and 0.22 off `bloom`.

## Bypass shapes

`bypass-sparse`, thread CPU, µs per line, medians over 12 rounds:

| Arm | Classify and order | Batch build | Encode | Total | minus R | minus R-SORTED |
|---|---|---|---|---|---|---|
| R | 0.000 | 2.231 | 10.014 | 12.242 | | |
| R-SORTED | 0.044 | 2.475 | 8.911 | 11.432 | -0.833 [-1.214, -0.501] | |
| RUN-A | 0.140 | 2.485 | 8.896 | 11.537 | -0.729 [-1.045, -0.414] | +0.098 [-0.253, +0.298] |
| RUN-B | 0.985 | 1.573 | 8.920 | 11.489 | -0.782 [-1.022, -0.495] | +0.067 [-0.340, +0.245] |
| RUN-B-CAP | 0.986 | 1.578 | 8.873 | 11.426 | -0.848 [-1.120, -0.549] | +0.018 [-0.216, +0.330] |

`bypass-churn`:

| Arm | Classify and order | Batch build | Encode | Total | minus R | minus R-SORTED |
|---|---|---|---|---|---|---|
| R | 0.000 | 1.946 | 44.252 | 46.190 | | |
| R-SORTED | 0.052 | 2.264 | 41.458 | 43.781 | -2.194 [-3.686, -1.812] | |
| RUN-A | 0.224 | 2.236 | 41.406 | 43.876 | -2.202 [-3.838, -0.455] | +0.105 [-0.608, +1.607] |
| RUN-B | 0.872 | 1.776 | 41.572 | 44.213 | -2.008 [-3.331, +0.207] | +0.613 [-0.555, +2.368] |
| RUN-B-CAP | 0.879 | 1.768 | 41.704 | 44.343 | -1.829 [-3.456, -0.116] | +0.843 [-1.230, +2.219] |

No run forms on either shape, as the checks require. The churn shape's
distinct values make the bloom section about 34 µs per line (stage-timing
run), so its totals carry a round-to-round spread of several µs, and its
encode differences between arms are noise. Its pre-encode phases are the
stable figure: RUN-B's classify and build cost 2.648 µs per line against
R-SORTED's 2.316 (+0.33) and R's 1.946 (+0.70); on `bypass-sparse` 2.559
against 2.519 (+0.04) and 2.231 (+0.33). Building the cell batch in writer
order reads the arrival-ordered rows out of sequence, and with the sort that
costs R-SORTED 0.29 (sparse) and 0.37 (churn) µs per line against R's batch
build; its encode gains back 1.1 and 2.8.

## Memory at the push

Heap bytes for one cluster flush of 11,391 rows (flush 0 of a one-flush
fixture, same seed, `heap_bytes` in the harness): R's cell batch 9,422,924
bytes; RUN-B's run batch 5,020,878 bytes and its classification scratch
(row order, one column id per attribute entry, row offsets, set members)
2,147,144 bytes. RUN-B's peak beside the rows, 7.17 MB, is below R's 9.42
MB.

## Smoke run

Two rounds, 2 cluster flushes and 1 flush per bypass shape, arms R, RUN-A
and RUN-B only, load average 23.07. RUN-B minus R: -3.312 (cluster), -0.946
(sparse), -2.224 (churn); RUN-A minus R: -2.633, -0.991, -2.953. The first
full pass, with R-SORTED and without RUN-B-CAP (12 rounds, load 2.19 to
5.43), gave RUN-B minus R -3.003 and RUN-B minus R-SORTED -1.797 on the
cluster shape.

## Against the expectations

| Figure | Registered | Measured |
|---|---|---|
| RUN-B net saving against R, cluster (outside review) | 1.0 to 2.4 | 3.04, above |
| RUN-B net saving against R, cluster (task) | 0.8 to 2.0 | 3.04, above |
| RUN-B net saving against R, cluster (after the smoke run) | 2.5 to 4.0 | 3.04, held |
| R-SORTED saving against R, every shape | 0.5 to 1.5 | 1.25 cluster and 0.83 sparse held; 2.19 churn above |
| RUN-B saving against R-SORTED, cluster | 1.5 to 3.0 | 1.77, held |
| Run-form share, runs and sets per flush | about 80%, about 1,200 | 80.9%, 1,215, held |
| RUN-B cost against R-SORTED, bypass | 0 to 0.5 | 0.07 sparse held; 0.61 churn above, inside its noise |

Both registered ranges missed low because neither separated ordering: the
ordering effect alone is 1.25 µs per line, and run form beyond it, 1.77, sits
inside the task's range.

## What a production change needs

From the code as read; no production change was made.

1. **Ordering first, on its own.** R-SORTED's 1.25 µs per line needs only a
   stable sort of the flush's rows by stream id and timestamp before
   `ColumnarLogBatch::try_from_rows` in `flush_rows_batch`
   (crates/ravel-ingest/src/log_shard.rs:468-473). It builds no run batch,
   so ADR-0109 decision 5 is not touched. Its cost is the sort and the
   out-of-sequence row reads, which this bench charges to R-SORTED.
2. **Where the classification would sit.** In the flush's encode job, in the
   `FlushPayload::Rows` arm of `push_result`
   (crates/ravel-ingest/src/log_shard.rs:1043-1045), in place of
   `flush_rows_batch`: order, classify and build the run batch, then
   `writer.push_runs`. It runs under the write gate's permit with the rest of
   the encode. Two things there take a cell batch today and would need a
   run-form path or an expansion: the `push` closure, and the declared-column
   statistics fold `DeclaredStatAccum::observe_batch`
   (crates/ravel-ingest/src/log_declared_stats.rs:660), which only runs for a
   tenant with a stamp-eligible declared column. `check_stream_attrs`
   (log_shard.rs:478) hashes every row's stream id; a sorted pass can check
   stream blobs by adjacency, as RUN-B does, but then reports the first
   differing record in writer order, not push order.
   `FlushPayload::commit_stats` (log_shard.rs:845) counts distinct streams
   with a hash set; the sorted pass already has that count.
3. **The buffer's memory charge.** The classification runs at flush on rows
   the buffer already holds; the shard buffer, its `est_bytes` and the
   ADR-0069 byte charges held until the flush's outcome do not change. The
   encode's transient peak beside the rows falls, from the cell batch (9.42
   MB for 11,391 rows) to the run batch plus classification scratch (7.17
   MB). The scratch, about 6.3 bytes per attribute entry on this shape
   (2,147,144 bytes over 341,459 entries), is not charged to the byte budget,
   as the cell batch is not today.
4. **ADR-0109 decision 5 needs an amendment.** The run-space input
   amendment of 2026-12-10 states that ingest, bulk load and OTLP alike, does
   not build run batches, and that the compaction route is the run batch's
   only producer. A flush that pushes run form makes ingest a second
   producer; the amendment's decision 6 table marks loader admission and the
   byte budget "not reached" for run batches, which would need restating for
   a run batch built from admitted rows at flush.
5. **ADR-3853 R6's set cap.** The flush forms one set per 9.3 rows (1,215
   per 11,308 rows); R6's starting cap allows 354 for that row count, and R6
   states that per-set costs stop paying at about one set per 33 rows. At
   one set per 9.3 rows this bench measures run form still saving 1.77 µs per
   line against R-SORTED, and 0.27 under the cap. Either R6 is amended for
   the flush (its starting values are marked predicted) or the flush's
   run-form saving is the capped figure.
6. **Parity coverage.** The writer-level parity proptest ADR-0109 decision
   7's amendment names (crates/ravel-logseg/tests/rlog_run_parity.rs)
   compares `push_runs` with `push_columnar` of the expansion. A flush producer also needs the check this bench runs: the run
   batch built in writer order against `push_columnar` of the rows in arrival
   order.
