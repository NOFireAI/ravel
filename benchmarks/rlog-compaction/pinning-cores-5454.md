# Compaction CPU on pinned cores and capped workers (issue #5454)

Measured on 2026-12-24. On the cluster shape, neither lever reached the 0.80
bar for CPU per input row on the widened scatter route. Pinning to 4 cores is
INCONCLUSIVE and capping the workers at 4 is a MISS. The per-run JSON
documents and the commands are in `pinning-cores-5454/`.

M1 and M2 are the two earlier scatter measurements of issue #5201. M1
(2026-12-16) ran the scatter route on a cursor plan at a 4 GiB ceiling,
pinned to 4 cores, on a 600-input fixture; arm C-sc is its scatter arm. M2
(2026-12-24) compared single-level with the widened scatter route on 16
cores, with its run notes in `crates/ravel-bench/fixtures/rlog_m2/`.

## Stamp

| Item | Value |
|---|---|
| Host | `uname -m` x86_64, `nproc` 16, AMD EPYC 9R14 under KVM, 1 thread per core |
| MemTotal | 32132556 kB |
| Kernel | 7.0.0-1014-aws |
| Commit | 0c9f6fbb92bc4af011cedd19c7079439f1d42e69 |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09), cargo 1.100.0 |
| Build command | `CARGO_BUILD_JOBS=4 cargo build --release --locked -p ravel-bench --bin rlog_compaction_profile` |
| Binary | `rlog_compaction_profile-0c9f6fb`, a copy of the release build |
| Binary blake3 (from the 18 documents) | 055e3bc6bec75628086f84b9e1c4387f24fb9dab3302e5587ca9bf0b78a92ac0 |
| Allocator | system (`jemalloc` false in the documents) |
| `taskset` cores | 2,4,5,7 (the core topology is not recorded in the run documents) |
| Store | `MemoryStore`; scratch on the root ext4 volume |
| Pre-registration | issue #5454 body, as quoted in the task spec |

Verified state, from the 18 run documents:

| Precondition | Result |
|---|---|
| Release build, one binary for all arms | met |
| Per-arm CPU spread, (max - min) / median, at most 0.10 | met: A16 0.014, A4 0.004, B16 0.027, B4 0.003, B16w4 0.003, B4m1 0.004 |
| Load under 1.0 before each run | met per the runner's log, which is not committed and which the run documents do not carry: highest starting reading 0.99 |
| `host.available_parallelism` 16 unpinned, 4 pinned | met |
| B arms: every row through scatter, `fallback_rows` 0 | met |
| `scatter_widened` true on B16, B4, B16w4; false on B4m1 | met |
| `records_in` and output identity equal across A16, A4, B16, B4, B16w4 | met: 2739830 records, one identity |
| Failed run checks | none; `checks.failures` and `run.warnings` are empty |

No arm was invalid, rerun or refused. The binary's records/s per core realism
check reads pass on the A arms. It is not applied to B16, B4 and B16w4
(widened scatter) or to B4m1 (600 inputs).

## Load rule

Before each run, the first field of `/proc/loadavg` had to be under 1.0. The
runner polled every 10 s for up to 10 minutes. The longest wait was 80 s. The
reading after a run is information only. Runs were sequential and the runner
started one run per call. The load readings in the per-run table come from
the runner's log, not from the run documents.

## Commands

`PIN` is `taskset -c 2,4,5,7`. `SC` is `--scatter --scatter-min-unit-rows 1
--scatter-scratch-need-percent 300 --scratch-dir D`, where `D` was a new empty
directory per run, removed after it. `pinning-cores-5454/commands.txt` has
each command as run.

| Arm | Command |
|---|---|
| A16 | `BIN --shape cluster` |
| A4 | `PIN BIN --shape cluster` |
| B16 | `BIN --shape cluster SC` |
| B4 | `PIN BIN --shape cluster SC` |
| B16w4 | `BIN --shape cluster SC --scatter-spill-workers 4 --level2-workers 4` |
| B4m1 | `PIN BIN --inputs 600 --median-records 9400 --min-records 6000 --max-records 14000 --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250 --shape cluster --merge-resident-ceiling-bytes 4294967296 --scatter --scatter-scratch-need-percent 300 --scratch-dir D` |

Rounds ran in the order A16, A4, B16, B4, B16w4, B4m1.

## Runs

CPU is `run.cpu_us_per_input_row`. Wall is `run.wall_s`, the compaction call
only. "Workers" is spill / range workers from the route's events.

| Arm | N | Exit | CPU us/row | Wall s | CPU s | Route | Read mode | Widened | Scatter rows | Fallback rows | Workers | records_in | Cores | Load before | Load after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A16 | 1 | 0 | 24.998 | 68.46 | 68.49 | single_level | resident | false | 0 | 0 | - | 2739830 | 16 | 0.96 | 1.36 |
| A4 | 1 | 0 | 24.901 | 68.22 | 68.22 | single_level | resident | false | 0 | 0 | - | 2739830 | 4 | 0.90 | 1.22 |
| B16 | 1 | 0 | 17.361 | 17.60 | 47.57 | scatter | resident | true | 2739830 | 0 | 16 / 6 | 2739830 | 16 | 0.95 | 2.17 |
| B4 | 1 | 0 | 16.105 | 16.85 | 44.12 | scatter | resident | true | 2739830 | 0 | 4 / 4 | 2739830 | 4 | 0.94 | 1.94 |
| B16w4 | 1 | 0 | 16.878 | 18.47 | 46.24 | scatter | resident | true | 2739830 | 0 | 4 / 4 | 2739830 | 16 | 0.99 | 1.95 |
| B4m1 | 1 | 0 | 12.027 | 31.70 | 71.91 | scatter | cursor | false | 5979022 | 0 | 4 / 1 | 5979022 | 4 | 0.85 | 2.36 |
| A16 | 2 | 0 | 24.880 | 68.13 | 68.17 | single_level | resident | false | 0 | 0 | - | 2739830 | 16 | 0.94 | 1.40 |
| A4 | 2 | 0 | 24.964 | 68.40 | 68.40 | single_level | resident | false | 0 | 0 | - | 2739830 | 4 | 0.85 | 1.21 |
| B16 | 2 | 0 | 17.838 | 16.64 | 48.87 | scatter | resident | true | 2739830 | 0 | 16 / 6 | 2739830 | 16 | 0.87 | 1.99 |
| B4 | 2 | 0 | 16.118 | 16.91 | 44.16 | scatter | resident | true | 2739830 | 0 | 4 / 4 | 2739830 | 4 | 0.86 | 1.97 |
| B16w4 | 2 | 0 | 16.890 | 18.43 | 46.27 | scatter | resident | true | 2739830 | 0 | 4 / 4 | 2739830 | 16 | 0.85 | 2.77 |
| B4m1 | 2 | 0 | 11.995 | 31.68 | 71.72 | scatter | cursor | false | 5979022 | 0 | 4 / 1 | 5979022 | 4 | 0.86 | 2.34 |
| A16 | 3 | 0 | 24.646 | 67.49 | 67.53 | single_level | resident | false | 0 | 0 | - | 2739830 | 16 | 0.93 | 1.35 |
| A4 | 3 | 0 | 24.867 | 68.13 | 68.13 | single_level | resident | false | 0 | 0 | - | 2739830 | 4 | 0.97 | 1.31 |
| B16 | 3 | 0 | 17.633 | 16.41 | 48.31 | scatter | resident | true | 2739830 | 0 | 16 / 6 | 2739830 | 16 | 0.94 | 3.44 |
| B4 | 3 | 0 | 16.158 | 16.84 | 44.27 | scatter | resident | true | 2739830 | 0 | 4 / 4 | 2739830 | 4 | 0.90 | 1.92 |
| B16w4 | 3 | 0 | 16.841 | 18.44 | 46.14 | scatter | resident | true | 2739830 | 0 | 4 / 4 | 2739830 | 16 | 0.98 | 3.06 |
| B4m1 | 3 | 0 | 12.040 | 31.83 | 71.99 | scatter | cursor | false | 5979022 | 0 | 4 / 1 | 5979022 | 4 | 0.95 | 2.28 |

Medians of the three runs:

| Arm | CPU us/row | Wall s | CPU s |
|---|---|---|---|
| A16 | 24.880 | 68.13 | 68.17 |
| A4 | 24.901 | 68.22 | 68.22 |
| B16 | 17.633 | 16.64 | 48.31 |
| B4 | 16.118 | 16.85 | 44.16 |
| B16w4 | 16.878 | 18.44 | 46.24 |
| B4m1 | 12.027 | 31.70 | 71.91 |

## Result

Ratios divide arm medians. "Saved per added" is the drop in median CPU
seconds divided by the rise in median wall seconds.

| Figure | Measured | Predicted | Band or bar | Source | Verdict |
|---|---|---|---|---|---|
| A16 CPU us/row | 24.880 | 25.29 | 22.8 to 27.8 | #5454: M2 measured, +/- 10 % | in |
| B16 CPU us/row | 17.633 | 18.85 | 17.0 to 20.7 | #5454: M2 measured, +/- 10 % | in |
| A4 / A16 CPU | 1.001 | 1.00 | 0.90 to 1.10 | #5454: assumed | in |
| B4 / B16 CPU (pinning) | 0.914 | 0.66 | HIT <= 0.80, MISS >= 0.95 | #5454: assumed | INCONCLUSIVE |
| B16w4 / B16 CPU (worker cap) | 0.957 | none | HIT <= 0.80, MISS >= 0.95 | #5454 | MISS |
| B4m1 CPU us/row | 12.027 | 12.36 | 11.1 to 13.6 | #5454: M1 arm C-sc 12.358, +/- 10 % | in |
| B4 wall / B16 wall | 1.013 | none | report only | #5454 | report only |
| B16w4 wall / B16 wall | 1.108 | none | report only | #5454 | report only |
| A4 wall / A16 wall | 1.001 | none | report only | #5454 | report only |
| Pinning: CPU s saved per wall s added | 19.8 (4.15 s over 0.21 s) | none | report only | #5454 | report only |
| Worker cap: CPU s saved per wall s added | 1.15 (2.07 s over 1.80 s) | none | report only | #5454 | report only |

The 0.21 s of added wall under pinning is smaller than the 1.19 s range of
B16's own three wall times (16.41 to 17.60 s), so the 19.8 ratio is not a
stable figure. The worker-cap MISS is close to its bar in the same way: 0.957
is 0.007 above 0.95, less than B16's own CPU spread of 0.027, and against
B16's slowest run (17.838) the ratio would be 0.946, INCONCLUSIVE. The
verdict follows the pre-registered median rule. The saving itself is not
noise: the two arms' runs do not overlap (B16w4 16.841 to 16.890, B16 17.361
to 17.838), so capping saves a small, consistent 4.3 percent that misses the
bar.

## Surprises

**Pinning saved much less than predicted.** The predicted B4 / B16 was 0.66.
Checked: the pinned runs report 4 cores, 4 spill and 4 range workers, against
16 cores, 16 and 6 on B16, so the pin took effect. On the same path and
fixture, pinning lowered the median by 1.52 us/row (17.63 to 16.12). B4 is
still 4.09 us/row above B4m1, which runs on the same cores. B4m1 differs in
fixture size, read path (cursor plan at a 4 GiB ceiling), widening (off),
range workers (1 against 4) and encode tasks (2 against 3). This run does not
separate those.

**Pinning and capping differ at equal worker counts.** B4 and B16w4 both ran
4 spill workers, 4 range workers and 3 encode tasks, and B4 used 0.955 of
B16w4's CPU. This comparison was not pre-registered. Checked, medians per
stage in us/row:

| Arm | Spill CPU | Build CPU | Build read timer (wall) | Build encode timer (wall) | Spill wall s | Build wall s |
|---|---|---|---|---|---|---|
| B16 | 7.239 | 10.224 | 2.072 | 5.139 | 1.76 | 14.45 |
| B4 | 6.690 | 9.279 | 1.696 | 5.007 | 5.01 | 11.39 |
| B16w4 | 6.700 | 10.020 | 1.895 | 5.126 | 5.00 | 13.01 |

Spill CPU is about equal on B4 and B16w4, and the gap is in the build stage.
The cause inside the build stage was not measured.

**The pinned build stage was faster in wall time than the unpinned ones.** B4
lost about 3.2 s of spill wall against B16 and gained about 3.1 s of build
wall. No experiment here explains the build gain.

**Tracked memory and resident memory move in different directions.** Two
figures, medians of three runs, in GB:

| Arm | Tracked peak (`peaks.total_bytes`) | Process resident peak (`peak_rss_bytes`, VmHWM) |
|---|---|---|
| B16 | 3.21 | 4.88 |
| B4 (pinned) | 4.37 | 2.53 |
| B16w4 (capped) | 4.37 | 4.39 |
| B4m1 | 2.34 | 3.46 |

The tracked peak is the peak total of the compactor's memory tracker, the
bytes charged to it; the resident peak is the whole process and includes the
generated inputs and the in-memory store. B4 and B16w4 charged more to the pools than B16, and the
route reports `scatter.encode_tasks` 2 on B16 and 3 on those two; whether
that accounts for the difference was not checked. Pinning nearly halved the
process's resident peak, to below its own tracked peak, so on B4 the tracker
was charged more than the process ever held resident. Why pinning lowers the resident peak was
not measured.

**B16 came in under its prediction.** It is inside the band, 6.5 % below
18.85. The M2 host and commit were not compared with this run's.

## Skipped and limits

- The issue was not re-read from this box (`gh` is not installed). Bands and
  their sources are as quoted in the task spec, and no comment link is given.
- The stderr logs are not committed. After the first run, the lines read
  between runs were the table's records, CPU, route and stage lines, not the
  whole log.
- The call for A4 run 1 piped the runner's summary through `head`. The
  binary's stdout and stderr went to files, and its exit code (0) was recorded
  by the runner.
- One host, one session, three runs per arm.
