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

Pending.

## Flamegraph

Pending.
