# Scatter route at default knobs, task M1 (issue #5201), review round 1

Measures the scatter route against the single-level merge with the
`rlog_compaction_profile` binary already on main. No Rust source changed.
This round reruns every arm under one load rule and adds arm C-si4, because
the first round's two arms of R differed in the merge resident ceiling and
in the read mode as well as in the route.

## Result

Two ratios, both on `run.cpu_us_per_input_row`, median of three runs, bar
at most 0.80 (source of the bar: issue 5201). This report does not re-score
the pre-registered HIT; the orchestrator decides.

| Ratio | Definition | Value | Against the 0.80 bar |
|---|---|---|---|
| R_default | C-sc over C-si: 12.4006 / 25.1993 | **0.4921** | under |
| R_same | C-sc over C-si4 | **not measurable** | n/a |

- **C-si4 cannot run.** With the C-si flags plus
  `--merge-resident-ceiling-bytes 4294967296`, all three runs exited 101
  with no JSON: "compaction refused a bucket: its cursor merge would decode
  more than max_amplification rows per input record and more than
  floor_decoded_rows rows in all" (`predicted_decoded_rows` 5,196,466,356
  against `floor_decoded_rows` 10,000,000, `max_amplification` 16), then the
  binary's "compaction did not compact" panic. A 4 GiB ceiling plans a
  cursor merge for this bucket, and the single-level path refuses it. So
  "single level at the same ceiling" is not a state the code can be in on
  this fixture, and the route cannot be separated from the read mode by this
  arm. R_same is reported as unmeasured, not as a number.
- **Read modes.** C-si ran `run.merge_read_mode` `resident` in all three
  runs (`ceiling_bytes` 21,474,836,480, the default; `pass_budget_bytes`
  20,911,940,609 against `largest_stream_pass_bytes` 18,637,093,931).
  C-sc ran `cursor` in all three runs (`ceiling_bytes` 4,294,967,296). So
  R_default compares scatter on the cursor read against single level on the
  resident read.
- **Which ratio maps to the change being built.** R_default. A compaction
  unit that today stays on the single-level merge at the default ceiling
  runs `resident`; with the new knob it would run the scatter route. On the
  code measured here the scatter route cannot run at the default 20 GiB
  ceiling: it is attempted only on a cursor-mode plan (see Decision), so
  R_default is the scatter route as the harness forces it (4 GiB ceiling,
  cursor read) against what production runs today. A resident-read scatter
  run exists only with the widening of #5282, and the M2 sweep measures it.
- C-sc ratios of scratch written to stored bytes: **1.6418, 1.6418,
  1.6418** (at most 3.0). `run.route` is `scatter` with zero fallback rows in
  all three runs. `run.output_identity` (`l1_segments_blake3` and
  `compaction_record_blake3`) is equal across the six cluster runs that
  produced output (C-si and C-sc); C-si4 produced none.
- P-sc was refused in all three runs with `fallback_reason` `scratch_need`
  and exited 1, as registered.
- Bands that missed: scratch over stored, 1.6418 against an expected 2.0
  (a band of "at most 3.0" held); see "Group memory".

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), kernel 7.0.0-1014-aws, MemTotal 32,132,564 kB; fleet executor |
| Commit | e2622ad (this branch; the only change against main is this report and the README) |
| Toolchain | rustc 1.100.0, as pinned by rust-toolchain.toml |
| Build | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile`, exit 0 |
| Binary | `.gate-logs/m1r/bin/prof` (copied from the cargo target directory's `release/rlog_compaction_profile`) |
| Store and scratch | in-memory `MemoryStore`; scatter scratch under `.gate-logs/m1r/scratch/<arm>-<n>`, fresh and empty per run, removed after it |
| Pinning | `taskset -c 2,4,5,7` (four cores) on every run |
| Concurrency | none: fifteen runs one at a time |
| Fixture | seed default, 600 objects, 1,250 streams, `records_in` 5,979,022 and `records_out` 5,979,022 on every run that produced JSON |
| Output | each run's JSON on stdout kept as `.gate-logs/m1r/json/<arm>-<n>.json`; per-run line in `.gate-logs/m1r/summary.txt` |

## Load rule

One rule for every run of every arm: the 1-minute load average
(`/proc/loadavg` first field) read just before the run must be under 1.0,
and the driver waits, polling every 10 s, until it is. The after-reading is
recorded as information only: the scatter route's own worker threads raise
it (C-sc and C-si4 after-readings 1.98 to 2.45; C-si, P-si after-readings
1.03 to 1.12). Every run below met the rule on its before-reading, in the
first attempt. The first round's kept runs did not (C-si run 1 read 2.68,
P-si run 1 read 3.68, P-sc run 2 read 1.81, C-sc runs 2 and 3 read 2.23 and
2.75), so every arm was rerun here, not only C-sc. One C-sc run (the second)
was interrupted when the driver script was stopped by the tool's time limit,
its output was removed and it was rerun alone; its before-reading of 0.00 is
the idle host after that stop.

## Commands

```sh
B=.gate-logs/m1r/bin/prof
FX="--inputs 600 --median-records 9400 --min-records 6000 --max-records 14000 \
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250"
CE="--merge-resident-ceiling-bytes 4294967296"
SC="--scratch-dir .gate-logs/m1r/scratch/<arm>-<n> $CE \
    --scatter --scatter-scratch-need-percent 300"
taskset -c 2,4,5,7 $B $FX                          # P-si
taskset -c 2,4,5,7 $B $FX $SC                      # P-sc
taskset -c 2,4,5,7 $B $FX --shape cluster          # C-si
taskset -c 2,4,5,7 $B $FX --shape cluster $CE      # C-si4 (refused)
taskset -c 2,4,5,7 $B $FX --shape cluster $SC      # C-sc
```

No worker flag and no group memory flag were given. The 300 percent need is
the compactor's default since ADR-3853's scatter default amendment; the
harness binary's own default is 130, so the flag is passed explicitly.

## Pre-registered bands

Posted on issue #5201 before the first round's runs (comment 7774172408)
and copied here as given in the task.

- P-si `run.cpu_us_per_input_row`: 36 to 46. Source: stage 0 read 37.98 to
  43.70.
- P-sc: expected to exit non-zero with `fallback_reason` `scratch_need`.
  Source: 5.213 times stored bytes at 256 MiB groups, from
  `scatter-scratch-2026-12-07.md` (and `scatter-scratch-def6-2026-12-14.md`),
  against a need of 3 times, which is ADR-3853's scatter default amendment.
  If it builds instead, that is a surprise: record its figures and say so
  first in Result.
- C-si: a reading, no band.
- C-sc: `run.route` scatter with zero fallback rows in all three runs;
  scratch written over stored bytes at most 3.0, expected about 2.0
  (predicted from real hours, which read 1.985 to 2.015);
  `run.output_identity` equal to C-si's in all six cluster runs.
- R = median C-sc us per input row over median C-si us per input row: bar
  at most 0.80. Source of the bar: issue 5201.

## Arm P-si (single level, profile shape)

Band 36 to 46 (source above). Median 37.509. All three inside.

| Run | Read mode | us per input row | Wall s | Load before / after | Exit |
|---|---|---|---|---|---|
| 1 | resident | 37.757 | 225.77 | 0.93 / 1.03 | 0 |
| 2 | resident | 37.509 | 224.28 | 0.87 / 1.04 | 0 |
| 3 | resident | 37.371 | 223.46 | 0.74 / 1.03 | 0 |

These figures are inside the stage 0 band, but they do not reproduce stage 0
as a measurement. Stage 0 pinned one core per run and ran four runs at a
time; these runs pin four cores and run alone. The two setups share the
binary, fixture and shape, and the figure lands in the same band, which is
all this shows. Whether a four-core solo run and a one-core run among four
cost the same per row is not tested here.

## Arm P-sc (scatter requested, profile shape)

Registered: refused with `scratch_need`. Observed: refused in all three
runs; `run.route` is `two_level`, `scatter.scatter_rows` 0,
`scatter.fallback_rows` 5,979,022, `refused_events` 1,
`inputs_stored_bytes` 854,089,716, refusal detail "an extent write of
8425010 bytes would pass the unit's scratch need of 2562269148" (run 1). The
binary exited 1 on its own check that every record is built by the scatter
route. The CPU column is the two-level fallback's cost and is not a scatter
figure.

| Run | Route | Read mode | us per input row (fallback) | Wall s | fallback_reason | Load before / after | Exit |
|---|---|---|---|---|---|---|---|
| 1 | two_level | cursor | 76.999 | 181.96 | scratch_need | 0.87 / 1.94 | 1 |
| 2 | two_level | cursor | 77.277 | 184.39 | scratch_need | 0.99 / 1.82 | 1 |
| 3 | two_level | cursor | 78.247 | 190.63 | scratch_need | 0.93 / 1.89 | 1 |

## Arm C-si (single level, cluster shape, default ceiling)

A reading, no band. Median 25.199.

| Run | Route | Read mode | us per input row | Wall s | Load before / after | Exit |
|---|---|---|---|---|---|---|
| 1 | single_level | resident | 25.187 | 150.61 | 0.94 / 1.12 | 0 |
| 2 | single_level | resident | 25.405 | 151.91 | 0.95 / 1.10 | 0 |
| 3 | single_level | resident | 25.199 | 150.68 | 0.93 / 1.10 | 0 |

`l1_segments_blake3` begins `dbe90386070d` and `compaction_record_blake3`
begins `8f6fbc421d59f02e` in all three. The first round recorded
`1ddb6add549b...` and `a38a8b731be3ebd5` for the same flags. No commit
between the two builds (3a2a408 and e2622ad) touches ravel-logseg,
ravel-maintain, ravel-segment, ravel-commit or the bench binary; the only
source changes are in ravel-ingest's log shard and router, which the
compaction path does not use. The likely cause is the host: the bench
derives the L1 part memory target from host memory
(`detect_host_memory_total_bytes` in the bench), and the two rounds ran on
hosts whose MemTotal differs (32,132,556 kB in round one, 32,132,564 kB
here), which can move part boundaries and so the output bytes. The bench
prints `resolved.l1_part_memory_target_bytes` on every run; derived from
each host's MemTotal (a 2 GiB reserve, less the 20 GiB cursor budget,
divided by 8), the target is 1,160,177,152 bytes for round one and
1,160,178,176 bytes here, 1 KiB apart (derived, not read back from the
kept JSON). That the 1 KiB difference moved a part boundary is the
remaining step, not shown here. Within each round the hashes
are equal across C-si and C-sc, which is the check this report relies on. Peak resident bytes in run 1: 4,472,324,571.

## Arm C-si4 (single level flags plus the 4 GiB ceiling, cluster shape)

All three runs refused, no JSON, no figure.

| Run | Read mode | us per input row | Load before / after | Exit |
|---|---|---|---|---|
| 1 | cursor (planned, refused) | none | 0.93 / 2.32 | 101 |
| 2 | cursor (planned, refused) | none | 0.85 / 2.28 | 101 |
| 3 | cursor (planned, refused) | none | 0.99 / 2.45 | 101 |

The read mode is taken from the refusal text ("its cursor merge would
decode more than max_amplification rows"); no run published
`run.merge_read_mode` because none finished.

## Arm C-sc (scatter, cluster shape)

Median 12.401. `inputs_stored_bytes` 652,352,658, `spill_scratch_bytes`
1,071,032,680, `scratch_need_bytes` 1,957,057,974, `spill_groups` 98 in run
1; the ratio is `scratch_over_stored` from `run.scatter`.

| Run | Route | Read mode | us per input row | Wall s | Scratch / stored | fallback_reason | Load before / after | Exit |
|---|---|---|---|---|---|---|---|---|
| 1 | scatter | cursor | 12.401 | 33.17 | 1.6418 | none | 0.90 / 2.09 | 0 |
| 2 | scatter | cursor | 12.371 | 33.16 | 1.6418 | none | 0.00 / 1.98 | 0 |
| 3 | scatter | cursor | 12.442 | 33.36 | 1.6418 | none | 0.86 / 2.34 | 0 |

All three have `fallback_rows` 0, `scatter_rows` 5,979,022, and the same
`l1_segments_blake3` and `compaction_record_blake3` prefixes as C-si.

## Group memory

`run.scatter.group_memory_bytes` is 268,435,456 (256 MiB) in all three C-sc
runs: the route's own choice with no flag equals the 256 MiB at which the
real hours and the P-sc prediction were measured. The group memory
therefore does not explain the scratch ratio of 1.6418 against the expected
about 2.0. What differs is the data (a synthetic cluster fixture against
real hours); the cause is not isolated here, and no run varied the group
memory.

## Bars

| Figure | Bar or band | Observed | Holds |
|---|---|---|---|
| P-si us per input row | 36 to 46 | 37.371 to 37.757 | yes |
| P-sc refused, `scratch_need` | refused | 3 of 3 refused, `scratch_need` | yes |
| C-sc route, fallback rows | scatter, 0 in 3 of 3 | scatter, 0 in 3 of 3 | yes |
| C-sc scratch / stored | at most 3.0 (expected about 2.0) | 1.6418 x 3 | yes (expectation missed) |
| output identity, C-si and C-sc | equal | equal in 6 of 6 | yes |
| R_default | at most 0.80 | 0.4921 | yes |
| R_same | at most 0.80 | not measurable (C-si4 refused) | n/a |

Medians: C-sc 12.4006 and C-si 25.1993, so R_default = 12.4006 / 25.1993 =
0.4921. Single level on the profile shape (P-si, 37.509) is 1.49 times C-si.

## Decision

For the orchestrator. R_default holds under the bar by a margin of 0.31.
R_same does not exist: the route cannot be compared to a single-level merge
at the same ceiling because that merge is refused. On the code measured here
no unconfounded ratio can exist: the scatter route is attempted only inside
the D0 geometry refusal, which needs a cursor-mode plan
(`crates/ravel-maintain/src/rlog.rs`, `merge_catalogs_with_geometry` and
`geometry_refusal`), while this fixture plans `resident` at the default
ceiling. So R_default compares the route on a cursor plan with single level
on a resident plan by construction. A resident-read scatter run exists only
with the widening of #5282 (`rlog_scatter_min_unit_rows`); the M2 sweep
measures it once the bench flag lands.
