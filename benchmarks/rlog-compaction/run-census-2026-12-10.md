# Run-space census of real L0 objects (issue #3853, M0)

The run-space ablation (`run-space-ablation-2026-12-09.md`) measured that
stream-constant attribute cells carry about half of the scatter route's CPU
per row, on a bucket whose constant share came from the profile binary's
generator. This file measures the premise of run-space merge and encode on
thirty L0 objects written by a logs benchmark run: how many cells repeat
one value over a run, how long those runs are, how many distinct constant
sets a window of rows holds, and what dropping the stream-constant cells
does to the scatter route's CPU per row on these objects.

## Verdict

**Go: no kill criterion fired.** At every minimum run length
`a x (1 - 1/L)` is at least 0.532 (kill below 0.42). The most distinct
constant sets in one window of 8,192 rows is 247 (kill above 256). Measured B
over A is 0.521 (kill at or above 0.70).

Two figures are less comfortable than the registration expected:

- `a` at m = 4 is 0.723, below the expected 0.75 to 0.85.
- The distinct constant sets come within 9 of the kill line: 247 per 8,192
  rows at m = 1 and 2, and 235 at m = 4. These are the most, over 41 full
  windows; the mean is 208 to 219.

| Figure | Measured | Pre-registered | Outcome |
|---|---|---|---|
| `a` at m = 4 | 0.723 | about 0.75 to 0.85 | below the band |
| `L` at m = 4 | 9.29 | about 5 to 10 | inside |
| Predicted CPU ratio at m = 4 | 0.618 | 0.55 to 0.70 | inside |
| `a x (1 - 1/L)`, every m | 0.648, 0.648, 0.645, 0.532 | kill if below 0.42 at every m | no kill |
| Distinct constant sets per 8,192 rows, most | 247, 247, 235, 163 | kill above 256 | no kill |
| B over A, scatter route, CPU per input row | 0.521 (0.511 and 0.531) | kill at or above 0.70 | no kill |

## Pre-registration

The dispatch spec is the registration. Quoted from it:

```text
Pre-registered (this spec is the registration; quote it in the report):
expected a about 0.75 to 0.85 and L about 5 to 10 at m = 4; predicted ratio
0.55 to 0.70. KILL (stop and re-plan run-space work) if a x (1 - 1/L) is
below 0.42 at every m, that is a predicted ratio above 0.75, or if distinct
sets exceed 256 per 8,192 rows. Measured B over A on real data at or above
0.70 is also a kill.
```

The kill on distinct sets names no m. It did not fire at any m, so the
choice does not change the verdict.

## Input

| What | Value |
|---|---|
| Source | ref `scratch/3853-m0-l0`, directory `bench-data/3853-m0-l0/`, read with `git archive` into `/tmp/m0`, outside the checkout; never committed here |
| Objects | 30 `.rseg` RLOG level-0 objects of shard 0, one writer, sequence 8429 to 8458, written 2026-12-08T03:05:00Z to 03:05:12Z (MANIFEST.txt; the loader skipped it by extension) |
| Stored bytes | 23,509,875 (776,461 to 793,009 per object) |
| Rows | 337,100 (11,089 to 11,408 per object), equal to the footers' record counts |
| Streams | 1,221 in the bucket, 1,220 or 1,221 per object |

**What "real" covers.** The objects were written by the ingest path during a
benchmark run, so the stream batching (how many rows of a stream land in one
object), the object layout and the row order are what ingest produced. The
records themselves come from the benchmark's load generator: the objects'
57 attribute names are exactly the profile binary's `FIELDS` list, and
`zone`, `instance_type` and `os_image` are on every row of the first object,
as the cluster rule places them. They are not production data.

## Census

`rlog_compaction_profile --l0-dir DIR --census`. The figures are counted
over every decoded row of the thirty objects. Definitions are in the module
doc of `crates/ravel-bench/src/run_census.rs`: a run is the consecutive rows
of one stream inside one object, a cell is constant over its run when every
row of the run carries its column with the same type-tagged value, and a
constant column of a run at least m rows long is admitted in run form.

| Figure | Value |
|---|---|
| Rows, streams, objects | 337,100; 1,221; 30 |
| (object, stream) pairs; runs | 36,628; 36,628 (every stream's rows sit together in every object) |
| Rows per stream per object | mean 9.20, median 9, p90 13 (nearest rank) |
| Attribute fields per row | 29.13 (9,821,340 cells) |
| Constant-cell share over the run | 0.728 (7,146,657 cells) |
| Constant-cell share over the whole stream, all 30 objects | 0.705 (6,925,504 cells) |

| m | a | L | a x (1 - 1/L) | Predicted CPU ratio | Sets per 8,192 rows, most | mean |
|---|---|---|---|---|---|---|
| 1 | 0.728 | 9.15 | 0.648 | 0.617 | 247 | 219.1 |
| 2 | 0.728 | 9.16 | 0.648 | 0.617 | 247 | 218.5 |
| 4 | 0.723 | 9.29 | 0.645 | 0.618 | 235 | 208.4 |
| 8 | 0.588 | 10.64 | 0.532 | 0.685 | 163 | 146.3 |

The admitted cells and column runs behind `a` and `L` are 7,146,657 in
780,846 (m = 1), 7,146,006 in 780,195 (m = 2), 7,104,664 in 765,158
(m = 4) and 5,770,214 in 542,488 (m = 8). `a x (1 - 1/L)` is the same at
m = 1 and 2 because a run of one row adds as many column runs as cells.

Notes on the figures:

- The whole-stream constant share, 0.705, is below the 0.819 the profile
  binary's cluster rule builds. Per row, 20.5 cells are stream-constant and
  8.6 are not; the cluster rule leaves 4 to 6 per row that vary (k enum and k
  high-cardinality fields, k = 2 or 3). The benchmark's generator puts more
  varying fields on a row than the profile binary's copy of the rule.
- The constant sets are counted in `(stream id, ts)` order, which stands in
  for the L1 output's order; a row counts its run's set when the run is
  admitted at that m. A set holds every constant cell of the run, so a field
  that varies per row but happened to hold one value over a short run makes
  that run's set differ from its neighbours'. That is why a window of
  8,192 rows, about 30 streams, holds about 200 sets rather than about 30.

## Scatter route on the same objects

Each arm compacted the thirty objects once per repetition through the
scatter route, on one core, in this order: A, B, R, A, B, R.

- **A**: the objects' own bytes.
- **B**: `--drop-constant-fields`: every cell constant over its whole
  stream removed (6,925,504 cells, 0.705), the objects re-encoded with this
  build's writer.
- **R**: `--l0-reencode`: re-encoded with nothing dropped, the control for
  the writer change B also carries.

```sh
B=.gate-logs/bin/rlog_compaction_profile-release-8068c6162f10
S=.gate-logs/scratch/<arm>-<rep>    # fresh per run, removed after it
COMMON="--l0-dir /tmp/m0/bench-data/3853-m0-l0 --scratch-dir $S \
  --merge-resident-ceiling-bytes 134217728 \
  --l1-part-memory-target-bytes 16777216 --geometry-floor-decoded-rows 0 \
  --scatter --scatter-scratch-need-percent 600 --scatter-spill-workers 1 \
  --scatter-encode-tasks 1 --level2-workers 1"
taskset -c 0 $B $COMMON                            # A
taskset -c 0 $B $COMMON --drop-constant-fields     # B
taskset -c 0 $B $COMMON --l0-reencode              # R
```

Every run exited 0. The binary checked, among others, that the scatter route
built every row (`scatter_rows` 337,100, `fallback_rows` 0), that rows out
equal rows in, and that the run figures each appear once. Each run planned a
cursor merge and reported one spill worker, one range worker and one encode
task.

| Run | CPU us per input row | Pre-route | Spill | Build | Wall s | L0 bytes | L1 bytes | L1 parts | Load before | Load after |
|---|---|---|---|---|---|---|---|---|---|---|
| A-1 | 19.788 | 0.139 | 6.651 | 12.993 | 6.67 | 23,509,875 | 21,571,913 | 70 | 2.34 | 2.28 |
| B-1 | 10.107 | 0.098 | 2.717 | 7.289 | 3.41 | 20,516,063 | 20,619,772 | 26 | 2.28 | 1.92 |
| R-1 | 19.623 | 0.136 | 6.344 | 13.139 | 6.62 | 22,660,295 | 21,550,910 | 70 | 1.92 | 1.95 |
| A-2 | 19.048 | 0.134 | 6.012 | 12.897 | 6.43 | 23,509,875 | 21,571,913 | 70 | 1.95 | 1.90 |
| B-2 | 10.116 | 0.099 | 2.749 | 7.265 | 3.42 | 20,516,063 | 20,619,772 | 26 | 1.90 | 1.70 |
| R-2 | 19.505 | 0.136 | 6.280 | 13.085 | 6.58 | 22,660,295 | 21,550,910 | 70 | 1.70 | 1.54 |

Pre-route, spill and build are process CPU in us per input row, split at
the route's events as in the ablation. Load is the 1-minute load average
from `/proc/loadavg` just before and just after the run. The census run
before them read 2.59 before and 2.34 after.

| Ratio | Repetition 1 | Repetition 2 | Mean |
|---|---|---|---|
| B / A | 0.511 | 0.531 | 0.521 |
| B / R | 0.515 | 0.519 | 0.517 |
| R / A | 0.992 | 1.024 | 1.008 |
| Spill, B / A | 0.409 | 0.457 | |
| Build, B / A | 0.561 | 0.563 | |

An earlier set of the same six runs, with a binary built from an
intermediate commit whose census and run code are the same, measured B over
A at 0.535 and 0.525 (A 19.096 and 19.226, B 10.225 and 10.085, R 19.554
and 19.616 us per row) at load averages of 1.13 to 1.31. Its census output
was identical to the one above.

The ablation's synthetic bucket took 0.515 for dropping 0.819 of its cells;
these objects took 0.521 for dropping 0.705. The linear model behind the
predicted ratio would have given `1 - 0.485 x 0.705 / 0.82` = 0.583 for this
drop, so on these objects a dropped cell cost more CPU than on the
synthetic bucket.

## Measured and modelled

Measured: every census figure, counted over all 337,100 decoded rows; the CPU
per input row of each arm, its stage split and the ratios between arms.

Modelled or chosen, not measured:

- The predicted CPU ratio. It is the ablation's saving scaled linearly by
  `a / 0.82` and by `1 - 1/L`, the share of a run's cells a run form would
  stop paying for. No run-space code exists to measure it against.
- B as a stand-in for run form. B removes the constant cells; a run-space
  path still carries one value per run. B over A is a floor for such a path,
  not its prediction, as in the ablation.
- The merge order of the set count: `(stream id, ts)`, ties by object then
  stored row.

What differs from a production compaction:

- One core (`taskset -c 0`), one spill worker, one range worker, one encode
  task.
- A 16 MiB L1 part memory target and a 128 MiB resident ceiling instead of
  the host-derived 1,160,184,320-byte target; a 30-object bucket plans a
  resident merge otherwise. B published 26 parts against A's 70, because the
  part target counts decoded bytes and B's rows are smaller; per-part costs
  are therefore not equal between the arms.
- A scratch need of 600 % (A wrote 46,500,069 scratch bytes, 1.98 times its
  stored input) and the geometry floor at 0, so the 337,100-row bucket takes
  the two-level path.
- The objects keep their bytes in A but are renumbered under the binary's
  own writer, tenant and ingest hour in its in-memory store.
- B and R are re-encoded with this build's writer; R over A (0.992 and
  1.024) bounds what that change alone does.

## Stamp

| What | Value |
|---|---|
| Host | x86_64, 16 vCPU (`nproc`), AMD EPYC 7R13, `MemTotal` 32,132,612 kB, kernel 7.0.0-1011-aws; fleet executor, shared with other sessions |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Binary | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile` at commit 8068c6162f10 (a merge rewrites commit ids), copied to `.gate-logs/bin/rlog_compaction_profile-release-8068c6162f10`. Later commits change only docs and a test |
| Store | in-memory `MemoryStore` behind the binary's timing wrapper; scratch on local disk under `.gate-logs/scratch/<arm>-<rep>`, fresh per run and removed after it |
| Route | `--scatter` on `main`'s scatter route: its memory-ceiling sizing and `estimate_over_lifetime` refusal, without the side branch's lz4 scratch frames |
| Order | census, then A, B, R for repetition 1 and again for repetition 2 |
