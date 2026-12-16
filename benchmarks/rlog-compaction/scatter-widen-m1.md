# Scatter route at default knobs, task M1 (issue #5201)

Measures the scatter route against the single-level merge with the
`rlog_compaction_profile` binary already on main. No Rust source changed.

## Result

**HIT.**

- R (median C-sc over median C-si `run.cpu_us_per_input_row`) is
  **0.4940** (12.358 / 25.017), under the 0.80 bar.
- C-sc ratios of scratch written to stored bytes: **1.6418, 1.6418, 1.6418**
  (at most 3.0; the expected figure was about 2.0, so the route wrote less
  than predicted). `run.route` is `scatter` with zero fallback rows in all
  three runs, and `run.output_identity` (`l1_segments_blake3`, and the first
  16 characters of `compaction_record_blake3`) is equal across all six
  cluster runs.
- P-si is inside its band (36.95 to 37.55 against 36 to 46), so the host
  reproduces stage 0.
- P-sc was refused in all three runs with `fallback_reason` `scratch_need`
  and exited 1, as registered. No P-sc run entered a scatter median.
- Bands that missed: none. One precondition was not met as written: the
  1-minute load average after each C-sc run read above 2.0 (2.23, 2.75,
  2.68); see "Load averages".

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), kernel 7.0.0-1014-aws, MemTotal 32,132,556 kB; fleet executor `ravel-fleet-amd64-4` |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Commit | 3a2a408 (main; no source change in this task) |
| Build | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile`, exit 0 |
| Binary | `.gate-logs/m1/bin/prof` (copied from the cargo target directory's `release/rlog_compaction_profile`) |
| Store and scratch | in-memory `MemoryStore`; scatter scratch under `.gate-logs/m1/scratch/<arm>-<n>`, fresh and empty per run, removed after it |
| Pinning | `taskset -c 2,4,5,7` on every run |
| Concurrency | none: twelve runs one at a time, plus one rejected C-sc run repeated (below) |
| Load averages | `/proc/loadavg` first field read just before and just after each run, listed per run |
| Fixture | seed default, 600 objects, 1,250 streams, `records_in` 5,979,022 on every run; `records_out` equals `records_in` on every run (all twelve published) |

## Commands

```sh
B=.gate-logs/m1/bin/prof
FX="--inputs 600 --median-records 9400 --min-records 6000 --max-records 14000 \
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250"
SC="--scratch-dir .gate-logs/m1/scratch/<arm>-<n> \
    --merge-resident-ceiling-bytes 4294967296 \
    --scatter --scatter-scratch-need-percent 300"
taskset -c 2,4,5,7 $B $FX                          # P-si
taskset -c 2,4,5,7 $B $FX $SC                      # P-sc
taskset -c 2,4,5,7 $B $FX --shape cluster          # C-si
taskset -c 2,4,5,7 $B $FX $SC --shape cluster      # C-sc
```

No worker flag and no group memory flag were given. Every C-sc run reported
`run.merge_read_mode` `cursor` at the 4294967296 ceiling, so the ceiling was
not halved and `--l1-part-memory-target-bytes` was not added. The identity
retry was not needed either.

## Pre-registered bands

Posted on issue #5201 before any run (comment 7774172408) and copied here
as given in the task.

- P-si `run.cpu_us_per_input_row`: 36 to 46. Source: stage 0 read 37.98 to
  43.70.
- P-sc: expected to exit non-zero with `fallback_reason` `scratch_need`.
  Source: ADR-3853, 5.213 times stored bytes at 256 MiB groups against a
  need of 3 times. If it builds instead, that is a surprise: record its
  figures and say so first in Result.
- C-si: a reading, no band.
- C-sc: `run.route` scatter with zero fallback rows in all three runs;
  scratch written over stored bytes at most 3.0, expected about 2.0
  (predicted from real hours, which read 1.985 to 2.015);
  `run.output_identity` equal to C-si's in all six cluster runs.
- R = median C-sc us per input row over median C-si us per input row: bar
  at most 0.80. Source of the bar: issue 5201.
- HIT means every C-sc band and the R bar hold. Anything else is MISS.
  P-si outside its band means the host does not reproduce stage 0: report
  that and stop before the other arms.

## Arm P-si (single level, profile shape)

Band 36 to 46 (source above: stage 0, 37.98 to 43.70). Median 37.146.

| Run | Route | us per input row | Wall s | Scratch / stored | fallback_reason | Load before / after | Exit |
|---|---|---|---|---|---|---|---|
| 1 | single_level | 37.146 | 222.11 | n/a | none | 3.68 / 1.06 | 0 |
| 2 | single_level | 36.945 | 220.92 | n/a | none | 0.97 / 1.05 | 0 |
| 3 | single_level | 37.547 | 224.52 | n/a | none | 1.05 / 1.04 | 0 |

Run 1's before-reading of 3.68 is the tail of the build, which ended a few
minutes earlier; the after-reading is under 2.0.

## Arm P-sc (scatter requested, profile shape)

Registered: refused with `scratch_need`. Observed: refused in all three runs;
`run.route` is `two_level`, `scatter.scatter_rows` 0, `scatter.fallback_rows`
5,979,022, `refused_events` 1, `inputs_stored_bytes` 854,089,716, refusal
detail "an extent write of 8389686 bytes would pass the unit's scratch need
of 2562269148" (run 1). The binary exited 1 with `check failed: route
"two_level": scatter_rows 0 fallback_rows 5979022 fallback_reason
"scratch_need" ... want every record built by the scatter route`. The CPU
column is the two-level fallback's cost and is not a scatter figure.

| Run | Route | us per input row (fallback, not scatter) | Wall s | Scratch / stored | fallback_reason | Load before / after | Exit |
|---|---|---|---|---|---|---|---|
| 1 | two_level | 77.673 | 188.01 | n/a (no scatter built) | scratch_need | 1.04 / 1.81 | 1 |
| 2 | two_level | 77.312 | 185.37 | n/a | scratch_need | 1.81 / 1.82 | 1 |
| 3 | two_level | 78.174 | 191.42 | n/a | scratch_need | 0.00 / 1.84 | 1 |

Run 3 was started twice: the first attempt was stopped by the tool's
background time limit while running, so it was discarded and repeated alone.
Its before-reading of 0.00 follows that stop.

## Arm C-si (single level, cluster shape)

A reading, no band. Median 25.017.

| Run | Route | us per input row | Wall s | Scratch / stored | fallback_reason | Load before / after | Exit |
|---|---|---|---|---|---|---|---|
| 1 | single_level | 25.017 | 149.59 | n/a | none | 2.68 / 1.16 | 0 |
| 2 | single_level | 25.184 | 150.59 | n/a | none | 1.16 / 1.11 | 0 |
| 3 | single_level | 24.896 | 148.87 | n/a | none | 1.11 / 1.12 | 0 |

`l1_segments_blake3` `1ddb6add549bc3407207f65f2072e8fbfc4a3332e9f4a8fec6196a3be30d8cf4`
and `compaction_record_blake3` beginning `a38a8b731be3ebd5` in all three.

## Arm C-sc (scatter, cluster shape)

Median 12.358. `inputs_stored_bytes` 652,352,658, `spill_scratch_bytes`
1,071,032,680, `scratch_need_bytes` 1,957,057,974 in run 1; the ratio is
`scratch_over_stored` from `run.scatter`. `run.merge_read_mode` `cursor` in
all three.

| Run | Route | us per input row | Wall s | Scratch / stored | fallback_reason | Load before / after | Exit |
|---|---|---|---|---|---|---|---|
| 1 | scatter | 12.425 | 33.38 | 1.6418 | none | 0.52 / 2.23 | 0 |
| 2 | scatter | 12.358 | 33.28 | 1.6418 | none | 2.23 / 2.75 | 0 |
| 3 | scatter | 12.323 | 33.05 | 1.6418 | none | 2.75 / 2.68 | 0 |

All three have `fallback_rows` 0 and the same `l1_segments_blake3` and
`compaction_record_blake3` prefix as C-si.

## Load averages

An earlier C-sc attempt (first run of the arm, before the table's run 1) read
load 1.70 / 2.55 and was repeated; its JSON is kept as
`C-sc-1.rejected-load.json` and is not in any median (its figure was 12.243).
The repeat, started after the host had settled to 0.52, still read 2.23
afterwards. A scatter run is multi-threaded on four pinned cores for about
33 s, so its own threads raise the 1-minute average above 2.0 with nothing
else running. The runs did not overlap with any other process this task
started (one at a time, no background command alive during a run). I did not
repeat further because repeating cannot bring the figure under 2.0. The
2.0 check was met by every P-si, P-sc and C-si run's after-reading, and R's
denominator (C-si) was measured on an idle host. R has 0.30 of headroom
under its bar, far more than any plausible effect of this.

## Bars

| Figure | Bar or band | Observed | Holds |
|---|---|---|---|
| P-si us per input row | 36 to 46 | 36.945 to 37.547 | yes |
| P-sc refused, `scratch_need` | refused | 3 of 3 refused, `scratch_need` | yes |
| C-sc route, fallback rows | scatter, 0 in 3 of 3 | scatter, 0 in 3 of 3 | yes |
| C-sc scratch / stored | at most 3.0 (expected about 2.0) | 1.6418 x 3 | yes |
| output identity, six cluster runs | equal | equal | yes |
| R | at most 0.80 | 0.4940 | yes |

Medians: C-sc 12.358, C-si 25.017; R = 12.358 / 25.017 = 0.4940. Single-level
on the profile shape (P-si, 37.146) is 1.48 times C-si, so the cluster shape
itself is cheaper before the route is chosen.

## Decision

HIT: every C-sc band and the R bar hold; T1 to T3 may be dispatched.
