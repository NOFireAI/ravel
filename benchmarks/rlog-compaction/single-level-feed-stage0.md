# Single-level feed, stage 0 (issue #5201, task M0)

Measures the columnar feed of issue #5201 as a bench model
(`rlog_writer_path_ab` arm `feed`) and the existing
`rlog_compaction_profile` scatter against single-level route, with the
bands registered by the plan before the runs.

## Result

- F (the feed ratio) at 8 rows per run is **1.2504**: outside the registered
  band 0.74 to 0.88 and above the 0.85 bar. At 1 row per run F is 3.0413, at
  64 rows per run 0.7982.
- R (scatter over single-level process CPU per input row, medians of three) is
  **0.6575** in step b, which meets the 0.80 bar, and 0.8301 in step c, read
  only.
- Scatter step b is inside its 24 to 37 band in all three runs. Single-level
  step b is below its 45 to 60 band in all three runs (43.70, 43.67, 37.98).
- The model appends runs from one source in order; the real merge alternates
  sources. F is therefore a lower bound on the feed's cost.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 9R14, 30.6 GiB RAM (`MemTotal` 32,132,564 kB), kernel 7.0.0-1014-aws; fleet executor |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Source | commit 999942314 on the task's result branch `refs/heads/task/3362b11c-a123-4834-978d-404650c5d990/result` (the binaries were built from it; the commit after it on that branch touches documentation only). Squashing the branch to land it changes the commit id, not the bench code |
| Builds | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile` (binary kept as `.gate-logs/bin/9999423/prof`) and `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_writer_path_ab --features stage-timing` (`.gate-logs/bin/9999423/ab`) |
| Store and scratch | profile: in-memory `MemoryStore`; scatter scratch on local disk under `.gate-logs/scratch/<run>`, a fresh directory per run, removed after it. `rlog_writer_path_ab --fixture` runs on a `MemoryStore` |
| Pinning | each run under `taskset -c <cpu>` on its own physical core (vCPU n and n+8 are SMT siblings; cores 2, 4, 5 and 7 used) |
| Concurrency | the `ab` runs and `b_sc1` ran alone, one after another on vCPU 2. The other eleven profile runs ran four at a time, one lane per core (lane 2: `b_sc2`, `c_sc1`, `c_si1`; lane 4: `b_sc3`, `c_sc2`, `c_si2`; lane 5: `b_si1`, `c_sc3`, `c_si3`; lane 7: `b_si2`, `b_si3`) |
| Load average | 1-minute load average read just before and just after each run, listed per run below. No run passed 8; the highest reading was 5.22 |

## Commands

```sh
B=.gate-logs/bin/9999423/prof
AB=.gate-logs/bin/9999423/ab
FX="--median-records 9400 --min-records 6000 --max-records 14000 \
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250"
# step a (bin: .gate-logs/bin/9999423/ab; n is 8, 1 and 64)
taskset -c <cpu> $AB --fixture --repetitions 7 --feed-run-rows 8 \
  --expect-feed-ratio 0.74,0.88
taskset -c <cpu> $AB --fixture --repetitions 7 --feed-run-rows <1|64>
# step b arm 1, scatter (add --fields 8 for step c)
taskset -c <cpu> $B $FX --inputs 600 --scratch-dir .gate-logs/scratch/<run> \
  --merge-resident-ceiling-bytes 4294967296 --level2-workers 1 \
  --scatter --scatter-scratch-need-percent 600 \
  --scatter-spill-workers 1 --scatter-encode-tasks 1 \
  --scatter-group-memory-bytes 4294967296
# step b arm 2, single level (add --fields 8 for step c)
taskset -c <cpu> $B $FX --inputs 600
```

Arm 2 printed `run.route` `single_level` without the ceiling flag, so
`--merge-resident-ceiling-bytes 34359738368` was not added.

## Pre-registered bands

Copied from the plan on issue #5201; not set after the runs.

| Figure | Registered | Source |
|---|---|---|
| F, `feed_ratio` at `--feed-run-rows 8` | expected 0.80, band 0.74 to 0.88, bar 0.85 | plan, issue #5201 |
| scatter, `run.cpu_us_per_input_row`, step b | 24 to 37 us per input row | plan, issue #5201 |
| single-level, same figure, step b | 45 to 60 us per input row | plan, issue #5201 |
| R, step b | bar 0.80 | plan, issue #5201 |
| step c (`--fields 8`) | a reading only, no band | plan, issue #5201 |

R is computed here as the median of the three scatter runs' `run.cpu_us_per_input_row`
over the median of the three single-level runs'. The task text gives the bar
and not the formula; this is the reading that makes a bar below 1 mean
scatter is cheaper.

## Step a: `rlog_writer_path_ab --fixture --repetitions 7`

Input: 8 L1 parts, 96,000 records. Every arm, the feed arm included, 96,000
records and 8/8 parts byte identical; `feed_records` 96,000; no failures
other than the band miss below.

| Run rows | Decode rebuild us | Row encode us (median, spread) | Feed decode+gather+append us (median, spread) | Feed encode us (median, spread) | F | Load before / after | Exit |
|---|---|---|---|---|---|---|---|
| 8 (with `--expect-feed-ratio 0.74,0.88`) | 0.3797 | 2.1054 (2.7 %) | 1.8397 (0.8 %) | 1.2677 (0.5 %) | 1.2504 | 1.58 / 1.49 | 1 (band missed) |
| 1 | 0.3731 | 2.1109 (1.9 %) | 6.2758 (0.8 %) | 1.2788 (1.4 %) | 3.0413 | 1.49 / 1.38 | 0 |
| 64 | 0.3786 | 2.0668 (1.1 %) | 0.6997 (0.9 %) | 1.2522 (1.1 %) | 0.7982 | 1.38 / 1.32 | 0 |

F is (feed decode+gather+append + feed encode) over (decode rebuild + row
encode), all thread CPU us per record. The run rows 8 line of the stderr
table reads `feed_ratio 1.2504`, and the run printed `FAIL feed_ratio 1.2504
outside the expected band 0.74,0.88` and exited 1.

## Step b: 57 fields (default)

Seed 3819, 600 objects, 1,250 streams, 5,979,022 records, 19 L1 parts in
every run. Figure: `run.cpu_us_per_input_row`.

| Run | Route | Core | us per input row | Load before / after | Exit |
|---|---|---|---|---|---|
| `b_sc1` | scatter | 2 | 24.246 | 1.12 / 1.47 | 0 |
| `b_sc2` | scatter | 2 | 28.726 | 1.25 / 5.22 | 0 |
| `b_sc3` | scatter | 4 | 28.714 | 1.25 / 5.12 | 0 |
| `b_si1` | single_level | 5 | 43.697 | 1.25 / 4.88 | 0 |
| `b_si2` | single_level | 7 | 43.670 | 1.25 / 4.88 | 0 |
| `b_si3` | single_level | 7 | 37.977 | 4.88 / 1.02 | 0 |

- Scatter median 28.714, spread (max - min) / median 15.6 %. Single-level
  median 43.670, spread 13.1 %.
- R = 28.714 / 43.670 = **0.6575**.
- `run.output_identity.l1_segments_blake3` is
  `bed1a5208e984d87ebf4a9c153b59703ff5e323072486f8620fafe75202a23e0` in all six
  runs, and `compaction_record_blake3` begins `695ef0f8b527a60c` in the two
  checked (`b_sc1`, `b_si3`). The identity retry with
  `--l1-part-memory-target-bytes` was not needed.
- The two runs at the extremes ran under different conditions: `b_sc1` alone
  on the host, `b_si3` last in its lane as the other lanes finished. The
  concurrent runs read higher.

## Step c: `--fields 8` added to both arms

Same bucket shape otherwise; 5,979,022 records.

| Run | Route | Core | us per input row | Load before / after | Exit |
|---|---|---|---|---|---|
| `c_sc1` | scatter | 2 | 7.525 | 5.22 / 4.89 | 0 |
| `c_sc2` | scatter | 4 | 7.521 | 5.12 / 4.82 | 0 |
| `c_sc3` | scatter | 5 | 7.573 | 4.88 / 4.29 | 0 |
| `c_si1` | single_level | 2 | 9.107 | 4.89 / 4.22 | 0 |
| `c_si2` | single_level | 4 | 9.065 | 4.82 / 4.22 | 0 |
| `c_si3` | single_level | 5 | 8.602 | 4.29 / 2.45 | 0 |

- Scatter median 7.525, spread 0.7 %. Single-level median 9.065, spread
  5.6 %.
- R = 7.525 / 9.065 = **0.8301**, a reading only.
- `l1_segments_blake3` is
  `a2f185019fcc6c13aea290ccf3081cd842b4dba2b5a807bf8fb4792c8db1b577` in all
  six runs.

## Bars and bands

- F band 0.74 to 0.88 at 8 rows per run: **missed** (1.2504).
- F bar 0.85: **missed** (1.2504). At 64 rows per run F is 0.7982, inside the
  band, but 64 was not the registered run size.
- Scatter 24 to 37 us per input row, step b: met in all three runs.
- Single-level 45 to 60 us per input row, step b: **missed** in all three runs
  (43.697, 43.670, 37.977).
- R bar 0.80, step b: met (0.6575).
- Step c: reading only, 0.8301.
- `run.route` `scatter` on every first arm and `single_level` on every second
  arm: met. Identity equal across the six runs of step b and of step c: met.

## Reading

F rises as runs shorten because the per-run gather and the append are paid per
run: the feed window is 6.276, 1.840 and 0.700 us per record at 1, 8 and 64
rows per run, while the feed encode stays within 1.252 to 1.279 us per record.
At 8 rows per run the window is 1.840 us, against the 0.380 us decode it
replaces plus the 0.837 us the columnar encode saves over the row encode
(2.105 - 1.268), 1.217 us together. Whether the real merge's run lengths resemble 8
is for task T3 and T4 to measure; this model takes its runs from one source
in order.
