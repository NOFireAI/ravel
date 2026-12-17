# Run-form writer input from the L0 flush, 2026-12-11

Issue #3853. Bench-only prototype: `logs_flush_runs`
(crates/ravel-bench/benches/logs_flush_runs.rs, harness and arms in
crates/ravel-bench/benches/common/flush_runs.rs, byte checks pinned by
crates/ravel-bench/tests/logs_flush_runs.rs). No production code changed.

## Correction: sets are counted by distinct content

The first version of this file measured run arms that built one constant
set and one value-table entry per run, and a RUN-B-CAP that spent one unit
of ADR-3853 R6's set cap per run it formed. Production does not do that:
R6 and `SetCap` (crates/ravel-logseg/src/run_batch_builder.rs) bound
distinct set contents, and `plan_runs` (crates/ravel-logseg/src/gather.rs)
interns a run's set by its (column, value) content, spends cap budget only
on a content it does not hold yet, gives a run whose content it already
holds that set even past the cap, and holds each column's distinct values
once. Two runs with the same constant cells cost production one unit of the
cap and the first version two, so its capped arm admitted fewer runs than
production would, and its run batches carried a table entry per run.

RUN-A, RUN-B and RUN-B-CAP now intern set contents and table values as
`plan_runs` does, and RUN-B-CAP classifies every stream so that a run whose
content is already held still joins its set. Every arm was measured again
with the same command, and every figure below that moved is corrected. The
first version's figures stay in this file under "superseded". Objects are
still byte-identical across arms on every flush.

The re-run also changed the `bypass-churn` shape: a boolean attribute used
to follow the parity of the row's arrival position in the whole flush, so a
stream's rows could all land on one parity and keep a constant boolean; it
now alternates over each stream's own rows in arrival order, so any stream
of two or more rows holds both values. Its figures are of the changed shape.

Interning is not free. Measured in the same session on the same box, the
first version's code gave RUN-B a classify phase of 0.994 µs per line and
the interning code 1.322 (+0.33); RUN-A's classify went from 0.647 to 0.889
(+0.24). Build and encode moved by 0.06 or less. RUN-B's net saving against
R in that pair of runs fell from 2.853 to 2.459 µs per line.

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

Written for the re-run with interned sets, before it started, in the run's
scratch log (an executor cannot post to the issue), with the outcome:

| Figure | Registered | Measured |
|---|---|---|
| Runs formed per flush, RUN-A and RUN-B | 1,215, unchanged | 1,215.1, held |
| Distinct sets per flush | 1,100 to 1,215 | 1,150.2, held |
| RUN-B-CAP runs formed per flush | 354 to 420 | 386.0, held |
| RUN-B-CAP run-form share | 23% to 28% | 25.5%, held |
| RUN-A total against the superseded 8.904 | within 0.15 | 9.028 (+0.12), held |
| RUN-B total against the superseded 8.293 | within 0.15 | 8.597 (+0.30), missed |
| RUN-B-CAP total against the superseded 9.827 | within 0.2 | 9.918 (+0.09), held |
| RUN-B run batch heap against 5,020,878 bytes | 0% to 10% below | 4,550,518, 9.4% below, held |

The RUN-B miss sits in one phase: its classify is 0.29 µs per line above the
superseded figure and 0.33 above the same-session control, with build and
encode inside 0.06 of both. That phase is where its sets are now interned.

## Verdict

**Not killed.** No byte difference in any object. RUN-B saves 2.46 µs per
ingested line net against R on the cluster shape (paired per round, median;
range 2.39 to 2.73 over 12 rounds), above both registered ranges (1.0 to 2.4
and 0.8 to 2.0) and just below the range written after the smoke run (2.5
to 4.0). It does not regress either bypass shape against R: it is 0.62 µs
per line cheaper on `bypass-sparse` and 1.34 cheaper on `bypass-churn`.

Superseded: 3.04 (range 2.85 to 3.53); 0.78 and 2.01 on the bypass shapes.

The registered question bundles two changes, and the R-SORTED control
separates them:

- **Ordering alone** (R-SORTED against R): 1.12 µs per line on the cluster
  shape (superseded: 1.25; R and R-SORTED build no run batch, so this moved
  with the box, not the fix). Handing the writer rows already in its own
  order makes its encode cheaper (gather, page staging and bloom read rows
  in sequence). This needs no run batch, no classification and no ADR
  amendment.
- **Run form on top of ordering** (RUN-B against R-SORTED): 1.34 µs per
  line (superseded: 1.77). By per-phase medians, RUN-B's classification and
  batch build together are 0.23 dearer than R-SORTED's ordering and cell
  build (superseded: 0.11 cheaper), and its encode is 1.56 cheaper
  (superseded: 1.71).
- **Under R6's set cap** (RUN-B-CAP), run form adds nothing on top of
  ordering: +0.001 µs per line against R-SORTED (range -0.111 to +0.073;
  the 6-round stage-timing run gave -0.124). The cap admits 354 distinct
  sets, which 386 of the flush's 1,215 runs carry, 25.5% of attribute cells
  instead of 80.9%. Superseded: 0.27 saved, 354 runs of 1,215 admitted,
  23.4% of cells.
- **On the bypass shapes against R-SORTED**, run form costs 0.02 µs per line
  on `bypass-sparse` and 0.26 on `bypass-churn` (round range -0.44 to
  +0.47). The classification and build phases alone cost 0.02 more than
  R-SORTED's batch build on `bypass-sparse` and 0.28 more on
  `bypass-churn`. Against R-SORTED rather than R, that second figure is
  above the 0.2 bypass threshold. The registered criterion is against R,
  where ordering pays for it. Superseded: 0.07 and 0.61; 0.04 and 0.33.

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
  rows per stream per flush, 338,418.5 attribute entries per flush. Each
  bypass shape: 6 flushes, 67,511 rows; `bypass-sparse` 1.90 rows per stream
  per flush, `bypass-churn` 9.07.
- Writer: `IngestConfig::default()`'s RLOG settings, no indexed field, no key
  index field, no clustering key, `finish_with_stats` inline (the gated page
  split of the server's flush writes the same bytes).
- Clock: thread CPU per arm phase, summed per round over the shape's
  flushes, divided by rows. Phases: classify (writer ordering, run
  classification with set interning, and for RUN-A table interning and
  moving cells out of the cell tier), build (the stream-attribute check,
  cell and run tier build, RUN-B's table interning, `RunLogBatch`
  validation), encode (`push_runs` and finish). The row medians below are
  taken per column, so a row's phases need not add up to its total.
- Rounds: 12, interleaved: every arm runs on every flush once per round, in
  an order that rotates by round and flush. One-minute load average before
  each round: 1.13 to 6.52 (superseded run: 2.35 to 4.86; the same-session
  control of the first version's code: 1.03 to 1.96).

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

Differences: 0. The test target pins the edge fixture's run counts (3 runs
over 3 distinct sets, 53 of 113 attribute cells run-form, 8 table values for
the sets' 10 pairs), 400 random flushes, small cluster flushes, both bypass
shapes, the cap's fallback, runs that share a set content (300 runs over 10
sets, all admitted under the cap), the cap counting distinct contents (600
runs over 300 contents: 256 sets admitted, carried by 512 runs), and a
churned flush forming no run. Each was shown failing against a deliberately
broken classifier: float equality by value instead of bit pattern, a dropped
residual, an attribute absent on a row admitted, RUN-A ignoring absent
cells, and the cap never decremented; for the interning, RUN-B's set lookup
disabled with the cap spent per formed set, RUN-A's set lookup disabled,
RUN-A's and RUN-B's table lookups disabled, and the churn shape's booleans
back on whole-flush arrival parity.

## Cluster shape

Thread CPU, µs per ingested line, medians over 12 rounds:

| Arm | Classify and order | Batch build | Encode | Total | Run-form cells | Runs per flush | Distinct sets per flush |
|---|---|---|---|---|---|---|---|
| R | 0.000 | 1.968 | 9.069 | 11.041 | 0% | 0 | 0 |
| R-SORTED | 0.052 | 1.856 | 8.022 | 9.930 | 0% | 0 | 0 |
| RUN-A | 0.889 | 1.698 | 6.434 | 9.028 | 80.9% | 1,215 | 1,150 |
| RUN-B | 1.322 | 0.816 | 6.458 | 8.597 | 80.9% | 1,215 | 1,150 |
| RUN-B-CAP | 1.123 | 1.191 | 7.618 | 9.918 | 25.5% | 386 | 354 |

Superseded (one set per run, cap spent per formed set):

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
| R-SORTED | -1.124 [-1.219, -1.030] | |
| RUN-A | -2.023 [-2.269, -1.933] | -0.916 [-1.133, -0.838] |
| RUN-B | **-2.459 [-2.725, -2.388]** | -1.335 [-1.589, -1.283] |
| RUN-B-CAP | -1.121 [-1.317, -1.023] | +0.001 [-0.111, +0.073] |

Superseded:

| Arm | minus R | minus R-SORTED |
|---|---|---|
| R-SORTED | -1.247 [-1.674, -1.099] | |
| RUN-A | -2.440 [-3.041, -2.221] | -1.181 [-1.459, -1.102] |
| RUN-B | -3.040 [-3.525, -2.854] | -1.773 [-1.975, -1.659] |
| RUN-B-CAP | -1.525 [-1.924, -1.384] | -0.273 [-0.405, -0.209] |

RUN-A pays the full cell build and then 0.84 µs per line to classify on the
columns, intern sets and table values, and move run-form cells out
(superseded: 0.59); RUN-B's classification pass (1.27 beyond ordering,
superseded 0.98) also resolves every attribute to its column and interns
each run's set, so its build copies only the cells that stay cell-form. Its
classify and build together are 0.17 µs per line above R's build
(superseded: 0.16 below). Both run arms get the same encode, 2.61 to 2.64
below R's (superseded: 2.89).

### Set contents

Counted by `set_sharing` over RUN-B's classification with no cap, per
cluster flush (mean of 12, range in brackets):

- Runs formed: 1,215.1 [1,206, 1,222]. Distinct set contents: 1,150.2
  [1,140, 1,158], one distinct set per 9.8 rows. R6's starting cap for the
  flush's rows: 353.8 [344, 359].
- Contents carried by more than one run: 63.9 [60, 67], holding 128.8 [121,
  135] runs. The other 1,086 runs, 89%, each carry a content no other run of
  the flush carries. A flush holds one run per stream, so streams rarely
  share a whole set content.
- (column, value) pairs: 29,602.8 over the runs' sets, 28,046.9 over the
  distinct sets.
- Run columns: 54.2 [52, 56], holding 285.3 [282, 290] distinct values in
  all, against the 29,603 table entries the superseded arms built. Columns
  whose table holds one value, the same value on every run that lists them:
  2.2 [1, 4]. Columns every run lists with one value: 0.

So the streams' constant columns draw on few values, about 5.3 per column,
and are shared widely value by value, but their combinations differ from
stream to stream: interning shrinks the value tables about a hundredfold and
the set count by 5%.

### Encode sections

From a second run built with `--features stage-timing` (6 rounds; one-minute
load average 2.38 to 9.49). Writer clock, wall time on the encoding thread,
µs per line, medians:

| Section | R | R-SORTED | RUN-A | RUN-B | RUN-B-CAP |
|---|---|---|---|---|---|
| `sort_group` | 0.070 | 0.031 | 0.032 | 0.032 | 0.031 |
| `column_build` | 2.309 | 1.931 | 0.720 | 0.724 | 1.551 |
| `page_encode` | 3.214 | 2.850 | 2.686 | 2.691 | 2.822 |
| `group_layout` | 0.276 | 0.275 | 0.271 | 0.271 | 0.272 |
| `section_zstd` | 0.027 | 0.027 | 0.027 | 0.027 | 0.027 |
| `bloom` | 2.887 | 2.732 | 2.563 | 2.568 | 2.688 |
| `postings` | 0.003 | 0.003 | 0.003 | 0.003 | 0.003 |
| `skip_key_idx` | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| `framing` | 0.064 | 0.053 | 0.051 | 0.052 | 0.053 |

That run's cluster totals: R 10.843, R-SORTED 9.852, RUN-A 8.897, RUN-B
8.444, RUN-B-CAP 9.751; RUN-B minus R -2.408 [-2.555, -2.351].

Ordering takes 0.38 µs per line off `column_build`, 0.36 off `page_encode`
and 0.16 off `bloom`. Run form takes a further 1.21 off `column_build` (the
section that materializes and stamps each block's rows), 0.16 off
`page_encode` and 0.16 off `bloom`.

Superseded (6 rounds, before RUN-B-CAP existed; load 4.12 to 12.86): R
11.702, R-SORTED 10.327, RUN-A 9.053, RUN-B 8.413, RUN-B minus R -3.286
[-3.291, -2.772]; ordering took 0.48 off `column_build`, 0.52 off
`page_encode` and 0.31 off `bloom`, and run form a further 1.27, 0.22 and
0.22.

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

## Bypass shapes

`bypass-sparse`, thread CPU, µs per line, medians over 12 rounds:

| Arm | Classify and order | Batch build | Encode | Total | minus R | minus R-SORTED |
|---|---|---|---|---|---|---|
| R | 0.000 | 2.189 | 9.617 | 11.799 | | |
| R-SORTED | 0.044 | 2.403 | 8.747 | 11.194 | -0.647 [-0.858, -0.570] | |
| RUN-A | 0.140 | 2.398 | 8.748 | 11.301 | -0.545 [-0.768, -0.485] | +0.096 [+0.036, +0.151] |
| RUN-B | 0.953 | 1.509 | 8.775 | 11.229 | -0.621 [-0.849, -0.279] | +0.018 [-0.008, +0.356] |
| RUN-B-CAP | 0.959 | 1.511 | 8.755 | 11.219 | -0.581 [-0.713, -0.461] | +0.055 [-0.033, +0.189] |

`bypass-churn`, the changed shape:

| Arm | Classify and order | Batch build | Encode | Total | minus R | minus R-SORTED |
|---|---|---|---|---|---|---|
| R | 0.000 | 1.885 | 40.269 | 42.152 | | |
| R-SORTED | 0.052 | 2.151 | 38.525 | 40.728 | -1.530 [-2.211, -0.932] | |
| RUN-A | 0.224 | 2.163 | 38.501 | 40.898 | -1.562 [-1.859, -0.951] | +0.121 [-0.690, +0.615] |
| RUN-B | 0.835 | 1.647 | 38.435 | 40.924 | -1.336 [-1.796, -0.890] | +0.263 [-0.439, +0.474] |
| RUN-B-CAP | 0.840 | 1.629 | 38.405 | 40.901 | -1.334 [-1.813, -0.629] | +0.298 [-0.457, +0.852] |

No run forms on either shape, as the checks require. The churn shape's
distinct values make the bloom section about 31 µs per line (stage-timing
run), so its totals carry a round-to-round spread of more than a µs, and its
encode differences between arms are noise. Its pre-encode phases are the
stable figure: RUN-B's classify and build cost 2.482 µs per line against
R-SORTED's 2.203 (+0.28) and R's 1.885 (+0.60); on `bypass-sparse` 2.462
against 2.447 (+0.02) and 2.189 (+0.27). Building the cell batch in writer
order reads the arrival-ordered rows out of sequence, and with the sort that
costs R-SORTED 0.26 (sparse) and 0.32 (churn) µs per line against R's batch
build; its encode gains back 0.87 and 1.74.

Superseded `bypass-sparse`:

| Arm | Classify and order | Batch build | Encode | Total | minus R | minus R-SORTED |
|---|---|---|---|---|---|---|
| R | 0.000 | 2.231 | 10.014 | 12.242 | | |
| R-SORTED | 0.044 | 2.475 | 8.911 | 11.432 | -0.833 [-1.214, -0.501] | |
| RUN-A | 0.140 | 2.485 | 8.896 | 11.537 | -0.729 [-1.045, -0.414] | +0.098 [-0.253, +0.298] |
| RUN-B | 0.985 | 1.573 | 8.920 | 11.489 | -0.782 [-1.022, -0.495] | +0.067 [-0.340, +0.245] |
| RUN-B-CAP | 0.986 | 1.578 | 8.873 | 11.426 | -0.848 [-1.120, -0.549] | +0.018 [-0.216, +0.330] |

Superseded `bypass-churn` (booleans on whole-flush arrival parity):

| Arm | Classify and order | Batch build | Encode | Total | minus R | minus R-SORTED |
|---|---|---|---|---|---|---|
| R | 0.000 | 1.946 | 44.252 | 46.190 | | |
| R-SORTED | 0.052 | 2.264 | 41.458 | 43.781 | -2.194 [-3.686, -1.812] | |
| RUN-A | 0.224 | 2.236 | 41.406 | 43.876 | -2.202 [-3.838, -0.455] | +0.105 [-0.608, +1.607] |
| RUN-B | 0.872 | 1.776 | 41.572 | 44.213 | -2.008 [-3.331, +0.207] | +0.613 [-0.555, +2.368] |
| RUN-B-CAP | 0.879 | 1.768 | 41.704 | 44.343 | -1.829 [-3.456, -0.116] | +0.843 [-1.230, +2.219] |

Superseded pre-encode figures: churn 2.648 against 2.316 (+0.33) and 1.946
(+0.70); sparse 2.559 against 2.519 (+0.04) and 2.231 (+0.33).

## Memory at the push

Heap bytes for one cluster flush of 11,391 rows and 341,459 attribute
entries (flush 0 of a one-flush fixture, same seed, `heap_bytes` in the
harness; flush 0 of the 12-flush run gives the same figures): R's cell
batch 9,422,924 bytes; RUN-B's run batch 4,550,518 bytes and its
classification scratch (row order, one column id per attribute entry, row
offsets, group sets, distinct set members) 1,973,512 bytes. RUN-B's peak
beside the rows, 6.52 MB, is below R's 9.42 MB. RUN-B-CAP's run batch, with
about a third of the runs in run form, is 7,984,314 bytes. The interning
maps live only inside classification and batch build and are dropped before
the push; they are not counted.

Superseded: RUN-B's run batch 5,020,878 bytes, scratch 2,147,144 bytes,
peak 7.17 MB. Interning takes 9.4% off the run batch and 8.1% off the
scratch.

## Smoke run

Two rounds, 2 cluster flushes and 1 flush per bypass shape, arms R, RUN-A
and RUN-B only, load average 23.07, first version's code. RUN-B minus R:
-3.312 (cluster), -0.946 (sparse), -2.224 (churn); RUN-A minus R: -2.633,
-0.991, -2.953. The first full pass, with R-SORTED and without RUN-B-CAP (12
rounds, load 2.19 to 5.43), gave RUN-B minus R -3.003 and RUN-B minus
R-SORTED -1.797 on the cluster shape. The same-session control of the first
version's code before the re-run (12 rounds, load 1.03 to 1.96) gave R
11.052, R-SORTED 9.950, RUN-A 8.820, RUN-B 8.190, RUN-B-CAP 9.659; RUN-B
minus R -2.853, RUN-B minus R-SORTED -1.745, RUN-B-CAP minus R-SORTED
-0.295.

## Against the expectations

| Figure | Registered | Measured | Superseded |
|---|---|---|---|
| RUN-B net saving against R, cluster (outside review) | 1.0 to 2.4 | 2.46, above | 3.04, above |
| RUN-B net saving against R, cluster (task) | 0.8 to 2.0 | 2.46, above | 3.04, above |
| RUN-B net saving against R, cluster (after the smoke run) | 2.5 to 4.0 | 2.46, below | 3.04, held |
| R-SORTED saving against R, every shape | 0.5 to 1.5 | 1.12 cluster and 0.65 sparse held; 1.53 churn above | 1.25, 0.83 held; 2.19 churn above |
| RUN-B saving against R-SORTED, cluster | 1.5 to 3.0 | 1.34, below | 1.77, held |
| Run-form share, runs and sets per flush | about 80%, about 1,200 | 80.9%, 1,215 runs, 1,150 distinct sets, held | 80.9%, 1,215, held |
| RUN-B cost against R-SORTED, bypass | 0 to 0.5 | 0.02 sparse and 0.26 churn held | 0.07 held; 0.61 churn above |

The first two registered ranges missed low because neither separated
ordering: the ordering effect alone is 1.12 µs per line. Run form beyond it,
1.34 with interned sets, sits inside the task's range and below the range
written after the smoke run, which the superseded arms met only by building
one set per run.

## What a production change needs

From the code as read; no production change was made.

1. **Ordering first, on its own.** R-SORTED's 1.12 µs per line (superseded:
   1.25) needs only a stable sort of the flush's rows by stream id and
   timestamp before `ColumnarLogBatch::try_from_rows` in `flush_rows_batch`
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
   MB for 11,391 rows) to the run batch plus classification scratch (6.52
   MB; superseded 7.17). The scratch, about 5.8 bytes per attribute entry on
   this shape (1,973,512 bytes over 341,459 entries; superseded 6.3), is not
   charged to the byte budget, as the cell batch is not today.
4. **ADR-0109 decision 5 needs an amendment.** The run-space input
   amendment of 2026-12-10 states that ingest, bulk load and OTLP alike, does
   not build run batches, and that the compaction route is the run batch's
   only producer. A flush that pushes run form makes ingest a second
   producer; the amendment's decision 6 table marks loader admission and the
   byte budget "not reached" for run batches, which would need restating for
   a run batch built from admitted rows at flush.
5. **ADR-3853 R6's set cap.** The flush forms 1,215 runs over 1,150
   distinct set contents per 11,308 rows, one distinct set per 9.8 rows
   (superseded: one set per 9.3 rows, counting a set per run). R6's
   starting cap allows 354 for that row count, and R6 states that per-set
   costs stop paying at about one set per 33 rows. Interning does not rescue
   the cap here: 89% of runs carry a content no other run of the flush
   carries, so the cap admits 386 runs where a per-run count admitted 354.
   This bench measures run form saving 1.34 µs per line against R-SORTED
   with no cap, and nothing (+0.00) under the cap (superseded: 1.77 and
   0.27). Either R6 is amended for the flush (its starting values are
   marked predicted) or the flush has no run-form saving beyond ordering.
   The production change would depend on the distinct-content figure, not
   the run count; interning as `plan_runs` does with the standard library's
   hash map costs 0.33 µs per line of RUN-B's classification on this shape.
6. **Parity coverage.** The writer-level parity proptest ADR-0109 decision
   7's amendment names (crates/ravel-logseg/tests/rlog_run_parity.rs)
   compares `push_runs` with `push_columnar` of the expansion. A flush producer also needs the check this bench runs: the run
   batch built in writer order against `push_columnar` of the rows in arrival
   order.
