# The scatter route in run form end to end (issue #3853)

The spill change (RS-S2) gathers each input block in run form and writes
run-form fragments. The build change (RS-S3) reads them back in run form,
appends through `RunBatchBuilder` and hands `RunLogBatch` to
`RlogWriter::push_runs`. This file measures both together, on one core,
against `main` (the merge base of the build change with `origin/main`).

The measured tree is a throwaway integration of the two changes plus one
source change: the spill's gather and partition use a set cap of one set
per minimum run of rows (`spill_gather_config` in
`crates/ravel-maintain/src/rlog/scatter_spill.rs`: `SetCap { sets: 1,
per_rows: 4 }` with `min_run_rows` 4). A range of `n` rows holds at most
`n / 4` runs of at least 4 rows, and `SetCap::sets_for(n)` is
`max(1, ceil(n / 4))`, so the cap never refuses a set the gather finds
(`spill_set_cap_never_binds_below_the_run_bound` pins this for every
`n` up to 40,000 and at 1,048,576). The shipped spill result used
`RunGatherConfig::default()`, 256 sets per 8,192 rows, which its own
diagnostic arm showed refusing most of an input block's runs
(run-form-spill-2026-12-11.md, "Why: a diagnostic arm").

## Pre-registration

Quoted from the dispatch spec, which quotes the tracking issue:

```text
route CPU per input row, both / main, on the real objects: expected 0.82 to
0.95; at or below 0.80 run-space pays, at or above 0.93 it does not pay as
designed. Build stage CPU, both / main: expected 0.75 to 0.95. At least 60
percent of attribute cells run-form at the writer.
```

The output identity must be equal across arms on each input; for the real
objects it must be segments blake3 `5b8751c096bd9219...`.

## Real L0 objects

### Verdict

**Inside every registered band; output identical.** Route CPU per input row
(spill plus build), both over main: 0.835. Build stage CPU: 0.805. Run-form
share of attribute cells at the writer: 0.723. Every run published segments
blake3 `5b8751c096bd9219ba0e4c75d2e5fec9513b84f306ecea4aa1745cfbe63f31cc`
and compaction record blake3
`310cd39c6e9d0faeb1a6cf09486ea29d8831d0b181582a9cd41acad6d5a11174`, the
figures run-form-spill-2026-12-11.md recorded on `main`.

| Figure | Measured | Per repetition (3 to 6) | Registered | Outcome |
|---|---|---|---|---|
| Route CPU per input row, both / main | 0.835 | 0.831, 0.830, 0.840, 0.838 | 0.82 to 0.95; pays at or below 0.80, does not pay as designed at or above 0.93 | inside; between the two lines |
| Build stage CPU, both / main | 0.805 | 0.801, 0.798, 0.811, 0.807 | 0.75 to 0.95 | inside |
| Attribute cells run-form at the writer | 0.723 (7,103,521 of 9,821,340) | same in every run | at least 0.60 | inside |
| Output identity | equal in all 13 runs | | equal | inside |

"Measured" is the ratio of the per-arm medians over repetitions 3 to 6; the
median of the per-repetition ratios is the same to the third decimal for the
route (0.835) and 0.804 for the build. Over all six repetitions the ratio
of medians is 0.833 for the route and 0.802 for the build.

The route sits 0.035 above the line at which run-space pays. Where it lands,
from the timers below: the build's cut fell to 0.20 of main's and its append
to 0.71, but on main the encode timer is 96 % of the build's CPU and it fell only to
0.79; the spill, which still decodes every cell and writes every frame,
fell to 0.90.

### Why six repetitions, and which count

The plan was two repetitions per arm. Repetitions 1 and 2 ran while other
sessions' test runs held the host's 1-minute load average at 15 to 18 on 16
vCPU (8 cores with two threads each; the measured thread's sibling was not
reserved). Main's CPU per row was 28.60 in repetition 1 and 18.64 in
repetition 2, a 35 % swing on the same binary and input. Four more
repetitions were added, in the order both, main, main, both, both, main,
main, both, to separate the arm from the load drift. The load fell to 9.6
and then under 6 over them, and each arm's four quiet runs agree within
1.1 %. The table above uses repetitions 3 to 6; the choice was made after
seeing repetitions 1 and 2. Every run is in the run table.

### Stage and timer medians, repetitions 3 to 6

CPU figures are process CPU in us per input row, split at the route's
events by the profile binary (`run.scatter.stages`). Route is spill plus
build. The build timers are the build's own wall timers in us per input
row, summed over its tasks (one range worker, one encode task here).

| Figure | main | both | both / main |
|---|---|---|---|
| Process CPU | 17.816 | 14.888 | 0.836 |
| Route CPU (spill + build) | 17.664 | 14.744 | 0.835 |
| Spill CPU | 5.561 | 5.011 | 0.901 |
| Build CPU | 12.087 | 9.733 | 0.805 |
| Build read back (wall) | 1.479 | 1.222 | 0.826 |
| Build order (wall) | 0.084 | 0.073 | 0.867 |
| Build append (wall) | 1.554 | 1.108 | 0.713 |
| Build cut (wall) | 0.640 | 0.126 | 0.197 |
| Build encode (wall) | 11.656 | 9.231 | 0.792 |

### Run-form counts

Identical in every "both" run. Spill figures are the spill event's
(`RunTally`, summed over the 12,210 fragments as pushed); writer figures
are the build event's (`scatter build handed run-form batches to the
writers`), summed over the batches it handed the part cutter. Main writes
cell-form fragments and emits neither count.

| Figure | both |
|---|---|
| Attribute cells run-form at the spill | 7,103,521 |
| Dynamic column cells cell-form at the spill | 2,717,819 |
| Runs at the spill | 29,142 |
| Distinct sets at the spill, per fragment, summed | 26,583 |
| Attribute cells run-form at the writer | 7,103,521 |
| Distinct sets at the writer, per batch, summed | 8,429 |
| Batches handed to the part cutter | 1,221 |
| Cells that fell back to cell form at the builder's cap | 0 |

The fallback count is derived, not counted: `RunBatchBuilder` exposes no
fallback counter, so the profile binary prints the spill's run-form cells
minus the writer's. A run-form cell leaves run form between the two only
by a set the builder appends cell-form at its cap: the read back keeps
each fragment's run tier, and the builder's other mappings (the empty set,
an equal last set, an equal set by content) keep a run's cells in run form.
At 0 the build's `RunBatchBuilder` cap (`SetCap::DEFAULT`, 256 sets per
8,192 rows) never bound here, so the "both-uncapped" arm was not run on this
input.

### Commands

```sh
S=.gate-logs/scratch/real-<arm>-<rep>    # fresh per run, removed after it
taskset -c 0 .gate-logs/bin/profile-<arm> \
  --l0-dir /tmp/m0-3853/bench-data/3853-m0-l0 --scratch-dir $S \
  --merge-resident-ceiling-bytes 134217728 \
  --l1-part-memory-target-bytes 16777216 --geometry-floor-decoded-rows 0 \
  --scatter --scatter-scratch-need-percent 600 --scatter-spill-workers 1 \
  --scatter-encode-tasks 1 --level2-workers 1
```

These are run-form-spill-2026-12-11.md's flags. Every run exited 0 with
`scatter_rows` 337,100, `fallback_rows` 0, 10 spill groups, one spill
worker, one range worker and one encode task.

### Runs

Load is the 1-minute load average from `/proc/loadavg` just before and just
after the run. CPU in us per input row; timers in wall us per input row.

| Run | Process | Route | Spill | Build | Read | Order | Append | Cut | Encode | Scratch bytes | L1 parts | L1 bytes | Load before | Load after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| main-0 (warm-up) | 29.109 | 28.876 | 9.174 | 19.702 | 2.507 | 0.181 | 2.601 | 1.140 | 19.216 | 59,527,935 | 70 | 21,571,913 | 16.17 | 17.18 |
| main-1 | 28.598 | 28.365 | 8.646 | 19.719 | 2.554 | 0.152 | 2.585 | 1.188 | 19.273 | 59,527,935 | 70 | 21,571,913 | 17.18 | 17.90 |
| both-1 | 18.946 | 18.710 | 8.030 | 10.680 | 1.370 | 0.080 | 1.196 | 0.142 | 10.187 | 55,702,171 | 70 | 21,571,913 | 17.90 | 16.64 |
| main-2 | 18.639 | 18.490 | 5.738 | 12.751 | 1.555 | 0.093 | 1.609 | 0.628 | 12.318 | 59,527,935 | 70 | 21,571,913 | 16.64 | 14.88 |
| both-2 | 15.827 | 15.679 | 5.487 | 10.192 | 1.287 | 0.076 | 1.141 | 0.131 | 9.680 | 55,702,171 | 70 | 21,571,913 | 14.88 | 12.99 |
| both-3 | 14.864 | 14.720 | 5.011 | 9.709 | 1.220 | 0.073 | 1.109 | 0.126 | 9.217 | 55,702,171 | 70 | 21,571,913 | 9.60 | 8.14 |
| main-3 | 17.876 | 17.715 | 5.596 | 12.118 | 1.484 | 0.083 | 1.554 | 0.622 | 11.689 | 59,527,935 | 70 | 21,571,913 | 8.14 | 6.86 |
| main-4 | 17.930 | 17.790 | 5.565 | 12.225 | 1.496 | 0.086 | 1.582 | 0.652 | 11.765 | 59,527,935 | 70 | 21,571,913 | 6.86 | 5.87 |
| both-4 | 14.911 | 14.769 | 5.011 | 9.757 | 1.226 | 0.073 | 1.107 | 0.126 | 9.257 | 55,702,171 | 70 | 21,571,913 | 5.87 | 5.27 |
| both-5 | 14.945 | 14.801 | 5.024 | 9.777 | 1.223 | 0.073 | 1.123 | 0.127 | 9.246 | 55,702,171 | 70 | 21,571,913 | 5.27 | 4.71 |
| main-5 | 17.756 | 17.614 | 5.557 | 12.056 | 1.475 | 0.085 | 1.553 | 0.645 | 11.623 | 59,527,935 | 70 | 21,571,913 | 4.71 | 4.25 |
| main-6 | 17.618 | 17.474 | 5.523 | 11.951 | 1.472 | 0.083 | 1.549 | 0.636 | 11.549 | 59,527,935 | 70 | 21,571,913 | 4.25 | 3.61 |
| both-6 | 14.800 | 14.648 | 5.002 | 9.646 | 1.217 | 0.073 | 1.101 | 0.126 | 9.165 | 55,702,171 | 70 | 21,571,913 | 3.61 | 3.03 |

## Synthetic cluster fixture

Arm A of run-space-ablation-2026-12-09.md: the cluster field rule, 920
inputs of about 9,400 records over 1,250 streams, 7.75 rows per stream per
object, 256 MiB group memory. The spill groups 6.6 inputs, so a fragment
holds 50.3 rows on average (8,737,484 rows over 173,750 fragments). No band
was registered for this input; the registered figures are stated for the
real objects.

### Result

**Output identical; route CPU 0.770 of main's, build 0.766, 0.808 of
attribute cells run-form at the writer.** Every run published segments
blake3 `d4784e2767744032cc761cd2fa8733cf701983fa69b522d1bc12121f194f92aa`
and compaction record blake3
`f618717b010e766c5e6dca231911ec69253d3252de50a273c9513015e5aa9b9f`, 28 L1
parts of 849,217,141 bytes in total.

| Figure | main median | both median | both / main, ratio of medians | Per repetition | Median of per-repetition ratios |
|---|---|---|---|---|---|
| Process CPU | 20.565 | 15.901 | 0.773 | 0.773, 0.802, 0.774 | 0.774 |
| Route CPU (spill + build) | 20.342 | 15.663 | 0.770 | 0.770, 0.804, 0.767 | 0.770 |
| Spill CPU | 6.116 | 5.028 | 0.822 | 0.780, 0.808, 0.829 | 0.808 |
| Build CPU | 14.226 | 10.895 | 0.766 | 0.766, 0.802, 0.740 | 0.766 |
| Build read back (wall) | 6.012 | 5.941 | 0.988 | 0.988, 0.780, 0.793 | 0.793 |
| Build order (wall) | 0.153 | 0.064 | 0.418 | 0.376, 0.405, 1.164 | 0.405 |
| Build append (wall) | 1.074 | 0.639 | 0.595 | 0.595, 0.661, 0.566 | 0.595 |
| Build cut (wall) | 1.105 | 0.132 | 0.120 | 0.113, 0.127, 0.117 | 0.117 |
| Build encode (wall) | 13.914 | 10.410 | 0.748 | 0.752, 0.793, 0.737 | 0.752 |

The read-back wall timer swings from 3.66 to 13.83 over the runs of one
arm (scratch is 1.55 to 1.60 GB on the local disk per run, read back while
other sessions use the same volume), so its ratios say little; the build's
CPU figure does not include the time the read waits.

Run-form counts, identical in every "both" run:

| Figure | both |
|---|---|
| Attribute cells (the generator's count) | 261,173,495 |
| Stream-constant cells (the generator's count) | 214,022,993 |
| Attribute cells run-form at the spill | 211,037,236 |
| Dynamic column cells cell-form at the spill | 50,136,259 |
| Runs at the spill | 263,489 |
| Distinct sets at the spill, per fragment, summed | 182,297 |
| Attribute cells run-form at the writer | 211,037,236 (0.808 of all attribute cells) |
| Distinct sets at the writer, per batch, summed | 6,690 |
| Batches handed to the part cutter | 1,250 |
| Cells that fell back to cell form at the builder's cap (derived) | 0 |

The spill's run-form and cell-form cells sum to the generator's attribute
cell count. The fallback is 0, so the "both-uncapped" arm was not run on
this input either.

### Commands

```sh
S=.gate-logs/scratch/syn-<arm>-<rep>    # fresh per run, removed after it
taskset -c 0 .gate-logs/bin/profile-<arm> \
  --shape cluster --streams 1250 --min-streams-per-object 1200 \
  --max-streams-per-object 1250 --records-sigma 0.1 --scratch-dir $S \
  --merge-resident-ceiling-bytes 4294967296 --scatter \
  --scatter-scratch-need-percent 600 --scatter-spill-workers 1 \
  --scatter-encode-tasks 1 --level2-workers 1 \
  --scatter-group-memory-bytes 268435456 \
  --l1-part-memory-target-bytes 1160184320 \
  --inputs 920 --median-records 9400 --min-records 8000 --max-records 11000 \
  --expect-rows-per-stream-per-object 6,9
```

The part target is the host-derived value arm A ran with on the same host
class, passed explicitly. Seed 3819, the default. Every run exited 0 with
`scatter_rows` 8,737,484, `fallback_rows` 0, 139 spill groups, one spill
worker, one range worker and one encode task. Order: main-1, both-1,
main-2, both-2, both-3, main-3. The plan was two repetitions; the third pair
was added in reverse order because the load ran from 1.2 to 9.0 over the
first two pairs. Generation, outside the measured call, took 261 to 304 s of
wall per run.

### Runs

| Run | Process | Route | Spill | Build | Read | Order | Append | Cut | Encode | Scratch bytes | L1 parts | L1 bytes | Load before | Load after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| main-1 | 20.565 | 20.342 | 6.116 | 14.226 | 6.012 | 0.153 | 1.074 | 1.105 | 13.837 | 1,603,621,057 | 28 | 849,217,141 | 1.17 | 4.31 |
| both-1 | 15.901 | 15.663 | 4.768 | 10.895 | 5.941 | 0.057 | 0.639 | 0.124 | 10.410 | 1,550,623,825 | 28 | 849,217,141 | 3.96 | 3.32 |
| main-2 | 22.398 | 21.997 | 6.721 | 15.276 | 13.833 | 0.173 | 1.061 | 1.079 | 14.134 | 1,603,621,057 | 28 | 849,217,141 | 3.13 | 8.96 |
| both-2 | 17.974 | 17.688 | 5.433 | 12.255 | 10.788 | 0.070 | 0.701 | 0.137 | 11.211 | 1,550,623,825 | 28 | 849,217,141 | 8.96 | 5.62 |
| both-3 | 15.829 | 15.507 | 5.028 | 10.479 | 3.658 | 0.064 | 0.619 | 0.132 | 10.261 | 1,550,623,825 | 28 | 849,217,141 | 4.76 | 4.17 |
| main-3 | 20.455 | 20.229 | 6.064 | 14.165 | 4.610 | 0.055 | 1.094 | 1.131 | 13.914 | 1,603,621,057 | 28 | 849,217,141 | 4.17 | 2.89 |

## Flamegraph

Pending.
