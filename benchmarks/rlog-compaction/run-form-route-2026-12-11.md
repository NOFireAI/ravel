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
(run-form-spill-2026-12-11.md, "Why: a diagnostic arm"). On the real
objects this tree's spill made 7,103,521 attribute cells run-form, the
count that diagnostic arm reached with a flat cap of 1,000,000 sets.

## Summary

| Figure | Real L0 objects | Synthetic cluster fixture | Registered (real objects) | Outcome |
|---|---|---|---|---|
| Route CPU per input row, both / main | 0.835 | 0.770 | 0.82 to 0.95; pays at or below 0.80; does not pay as designed at or above 0.93 | inside, 0.035 above the line at which it pays |
| Build stage CPU, both / main | 0.805 | 0.766 | 0.75 to 0.95 | inside |
| Spill stage CPU, both / main | 0.901 | 0.822 | none here | |
| Attribute cells run-form at the writer | 0.723 | 0.808 | at least 0.60 | inside |
| Cells that fell back to cell form at the build's set cap | 0 | 0 | the "both-uncapped" arm runs above 10 % | not run |
| Output identity, both against main | equal | equal | equal | inside |

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`, 8 cores with two threads each), AMD EPYC 7R13, `MemTotal` 32,132,612 kB, kernel 7.0.0-1011-aws; fleet executor, shared during the runs with other sessions' builds and tests |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Binaries | `CARGO_BUILD_JOBS=4 cargo build --locked --release -p ravel-bench --bin rlog_compaction_profile`, copied to `.gate-logs/bin/profile-<arm>`. main: from `git archive` of commit e192948e2 (the merge base). both: the integration tree with the cap change and the run-form printing; the profile binary's later change adds only the whole-route leaf list, which prints under the `profiling` feature |
| Real input | ref `scratch/3853-m0-l0`, `bench-data/3853-m0-l0/`, read with `git archive` into `/tmp/m0-3853`; 30 objects, 337,100 rows, 23,509,875 stored bytes; never committed here |
| Synthetic input | generated in-process by the binary, seed 3819; 920 objects, 8,737,484 rows, 961,185,534 stored bytes |
| Store | in-memory `MemoryStore` behind the binary's timing wrapper; scratch on the local disk under `.gate-logs/scratch/`, fresh per run and removed after it |
| Workers | one: `taskset -c 0`, 1 spill worker, 1 range worker (`--level2-workers 1`), 1 encode task, each read back from the route's events |
| Load average | `/proc/loadavg` 1-minute figure just before and just after each run (run tables) |

## Tests on the integrated tree

Before measuring, `cargo test -p ravel-maintain --lib scatter` on the
integrated tree with the cap change: 72 passed, 0 failed, 3 ignored (the
three release-only measurement probes). Among them every scatter
differential fixture, F1 to F9, F10 (the spill result's cluster shape in
run form) and F11 (the build result's run-shaped inputs with a part cut
inside a stream), each publishing the two-level merge's bytes or falling
back as its fixture requires, and
`spill_set_cap_never_binds_below_the_run_bound`, which fails at 1,028 rows
(cap 256 below 257 runs) when `spill_gather_config` returns
`SetCap::DEFAULT`.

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
main, both, to separate the arm from the load drift. The load fell from
9.6 to 3.0 over them, and each arm's four quiet runs agree within 2 %
(route CPU 17.474 to 17.790 for main, 14.648 to 14.801 for both). The table above uses repetitions 3 to 6; the choice was made after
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

The read-back wall timer swings from 4.61 to 13.83 over main's runs and
from 3.66 to 10.79 over both's (scratch is 1.55 to 1.60 GB on the local disk per run, read back while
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

One run of the "both" arm on the real objects, with the same flags as the
runs above, built with `cargo profile-build --locked --bin
rlog_compaction_profile` from `crates/ravel-bench` (the `profiling` feature
and `-C force-frame-pointers=yes`; the binary's frame-pointer prologue
check passed), sampled at 997 Hz with `RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`
so allocator and libc leaves are counted, not dropped. 5,481 samples, 0 %
unattributed; 5,306 of them on a scatter route stack (every stage row of
the binary's stage split but "not on a scatter stack"). The run printed the
same output identity as every other run, and route CPU 16.18 us per input
row at a load of 4.8, about 10 % above the quiet "both" runs; this run
also carried the sampler. At 5,306 samples a share of 1 % is about 53
samples, so neighbouring ranks below the top five are not ordered with
confidence.

Stage split of the profile samples (the binary's stack-marker
classification; the share is of all 5,481 samples):

| Stage | Share % |
|---|---|
| spill: partition (`partition_group`) | 15.20 |
| spill: push (`ExtentWriter`) | 5.73 |
| spill: read, decode, gather | 12.08 |
| build: part build and encode (writer, zstd) | 43.26 |
| build: read back | 8.87 |
| build: append | 3.87 |
| build: cut and other | 3.61 |
| build: part PUT | 3.65 |
| build: order | 0.29 |
| route other | 0.26 |
| not on a scatter stack | 3.19 |

Top 20 exclusive leaves of the whole route, as a share of the 5,306 route
samples (`route_leaf_exclusive_top20` in the binary's document):

| Rank | Leaf | Samples | Share % |
|---|---|---|---|
| 1 | `core::ptr::copy_nonoverlapping::<u8>` | 406 | 7.65 |
| 2 | `__libc_realloc` | 280 | 5.28 |
| 3 | `malloc` | 233 | 4.39 |
| 4 | `RlogWriter::build_object_columnar` | 199 | 3.75 |
| 5 | `ravel_object_store::memory::crc32c` | 193 | 3.64 |
| 6 | `cfree` | 189 | 3.56 |
| 7 | `ravel_codec::bloom::recent_index` | 159 | 3.00 |
| 8 | `core::hash::sip::Hasher<Sip13Rounds>::write` | 142 | 2.68 |
| 9 | `core::hash::sip::Sip13Rounds::d_rounds` | 124 | 2.34 |
| 10 | `<u8 as SlicePartialEq<u8>>::equal_same_length` | 120 | 2.26 |
| 11 | `core::str::validations::run_utf8_validation` | 117 | 2.21 |
| 12 | `hashbrown::control::bitmask::BitMask::lowest_set_bit` | 103 | 1.94 |
| 13 | `<*mut (usize, &ColumnValue)>::add` | 98 | 1.85 |
| 14 | `ravel_logseg::dict_values::Validity::get` | 97 | 1.83 |
| 15 | `<usize as Ord>::min` | 97 | 1.83 |
| 16 | `calloc` | 96 | 1.81 |
| 17 | `ZSTD_hash4` | 93 | 1.75 |
| 18 | `ravel_codec::tokenizer::ascii_tokens` (bloom `insert_text`) | 70 | 1.32 |
| 19 | `<u8>::to_ascii_lowercase` | 67 | 1.26 |
| 20 | `ZSTD_compressBlock_doubleFast_noDict_generic` | 67 | 1.26 |

The allocator leaves together (`__libc_realloc`, `malloc`, `cfree`,
`calloc`) are 798 samples, 15.0 % of the route.

What drives the five largest, read from their callers in the flamegraph
(the caller counts below are taken from the SVG and cover the whole
profile, so they can exceed the route counts by a few samples):

1. **`copy_nonoverlapping::<u8>`, 7.65 %: per byte.** 136 of its 406
   samples are under `BloomBuilder::finish_exact` in
   `RlogWriter::build_object_columnar`, and 71 more under
   `BloomBuilder::stage` from `insert_text`: the part writer's token bloom
   copying token bytes. 24 are `VarBytes::extend_from` in the cell tier's
   `copy_columns`, 10 `content_hash` in `RunBatchBuilder::map_set`. The
   bulk scales with the text bytes the writer tokenizes, not with
   attribute cells.
2. **`__libc_realloc`, 5.28 %: per fragment.** Vector growth: 51 samples
   under `VarBytes::extend_from` in `ColumnarBatchBuilder::copy_columns`,
   18 under `copy_fixed` in `append_row_runs`, 18 growing the `DynColumn`
   list, 17 reserving `RunColumn`s, and the rest in the writer's staging
   vectors. These are vectors that grow while one fragment or batch is
   built, so, reading the call sites, the count of calls follows fragments
   and batches, and the bytes each call moves follow the cell-form cells.
3. **`malloc`, 4.39 %: per fragment, with a per-set share.** The largest
   callers are `RunBatchBuilder::intern_column` from `resolve_pairs` (a new
   set's pairs, per set), the scratch read's `decode_payload`,
   `Dec::var_bytes` and `Dec::string` (per fragment and per column of a
   fragment), and `RunAppendSource::entry_slot` (per source set).
4. **`RlogWriter::build_object_columnar`, 3.75 %: per cell.** All 199
   samples are the function's own code under `build_sections` in the
   encode task. The profile has no line attribution; the function's loops
   run over every row of every dynamic column of the cell tier (`for row
   in 0..b.num_rows` inside `for c in b.dyn_columns`) and over the run
   tier's runs, so this reading assigns it to cell-tier slots, row times
   column, and to rows for the run tier (each run adds its set's estimate
   to every row it covers).
5. **`ravel_object_store::memory::crc32c`, 3.64 %: per byte.**
   `MemoryStore::verify_checksum` on every part PUT, through the binary's
   `TimingStore`: a checksum over each L1 part's bytes. It is a cost of
   the in-memory store the bench runs on, not of the route's own code.

Of the five, only the fourth is attribute-cell work. The bloom copies and
the checksum scale with bytes, and the allocator calls in number with
fragments and batches; run form reduces neither directly.
