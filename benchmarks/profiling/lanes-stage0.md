# Profiling stage 0: lane and rate sweep results

Issue #5337, task T2. Figures in the lane and sweep tables (samples, CPU
seconds, expected samples, ratio, wall seconds, unattributed count and share)
and the raw stats lines come from a `profiling-stats:` line printed on stderr
by a binary built from the commit named under "Build". Load averages, exit
codes, resident memory, the build facts and the host facts come from other
sources (`<run>.meta`, `<run>.time`, the shell and the build log).
Raw logs live under `.gate-logs/runs/` (`<run>.err` stderr, `<run>.out`
stdout, `<run>.meta` load average before and after and exit code). The
ratio is printed by the binary as `samples_ratio`: kept samples over
`hz` times process CPU seconds. The other derived columns are computed here:
busy cores is `process_cpu_s` over `wall_s`; samples per wall second is
`samples` over `wall_s`.

## Host

| Fact | Value |
|---|---|
| uname | `Linux ravel-fleet-amd64-3 7.0.0-1014-aws #14~24.04.1-Ubuntu SMP PREEMPT Fri Sep 18 21:24:59 UTC 2026 x86_64` |
| uname -m, nproc | x86_64, 16 |
| MemTotal | 32132564 kB |
| CPU model | AMD EPYC 9R14 |
| Kernel release | 7.0.0-1014-aws |
| Kernel tick | `CONFIG_HZ_1000=y`, `CONFIG_HZ=1000` (the kernel config of the running kernel) |
| rustc | 1.100.0 (0ef1bc386 2026-11-09) |
| Disk | `scripts/guards/check-disk-headroom.sh .gate-logs 40` exited 0; 431G free of 484G |

The host also runs fleet executors. The one-minute load average was below 1.0
at the start of every run listed as a result (the highest start was 0.98).

## Build

Commit `b0f5720d97b3` (T1, the `profiling-stats:` line is present:
`STATS_LINE_PREFIX` in `crates/ravel-bench/src/profiling.rs`). Built from
`crates/ravel-bench` with `RUSTFLAGS` unset and `CARGO_BUILD_JOBS=4`:

```sh
cargo profile-build --features sql-latency --bin ingest_bench \
  --bin query_latency_bench --bin sql_latency_bench \
  --bench logs_ingest_alloc --message-format json
```

Build output: `.gate-logs/build.json` (stdout) and `.gate-logs/build.err`
(stderr). The first attempt was cut off by the harness while compiling the
last crate and was repeated; the second finished in 2m29s with exit 0. The
four executables were copied to `.gate-logs/bin-5337/` as
`ingest_bench-b0f5720d97b3`, `query_latency_bench-b0f5720d97b3`,
`sql_latency_bench-b0f5720d97b3` and `logs_ingest_alloc-b0f5720d97b3`, and
only those copies were run. `RAVEL_BENCH_PROFILE_SVG` pointed under
`.gate-logs/` for every lane run. `logs_ingest_alloc` writes its SVGs to the
parent of the executable's directory, which is `.gate-logs/`.

## ProfileSession::from_env call sites

`grep -rn "ProfileSession::from_env" crates services` finds these code call
sites:

| Call site | Measured |
|---|---|
| `crates/ravel-bench/src/ingest.rs:548` (`ingest_bench`) | yes |
| `crates/ravel-bench/src/query_latency.rs:243` (`query_latency_bench`) | yes |
| `crates/ravel-bench/src/sql_latency.rs:2034` (`sql_latency_bench`) | yes |
| `services/ravel-cli/src/main.rs:5196` (`ravel-cli-load`) | no |

The ravel-cli call site uses `ravel_cli::cli_profiling::ProfileSession`, a
separate type in `services/ravel-cli/src/cli_profiling.rs`, and the task
scoped this measurement to the `ravel-bench` session type, which carries the
frame-pointer and unattributed-share checks. It is not measured here. The
remaining grep hits are doc comments in `crates/ravel-bench/PROFILING.md`,
`crates/ravel-bench/src/profiling.rs` and
`services/ravel-cli/src/cli_profiling.rs` (line 45). No other call site exists.

## Lane runs

Final runs, the ones checked against the bands. Each has exactly one stats
line. Load is the one-minute average before and after the run.

| Run | Final flags | Hz | Samples | CPU s | Expected | Ratio | Wall s | Busy cores | Samples per wall s | Unattributed | Unattributed share | Exit | Refused | Load |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| ingest_bench (`cal-ingest-2`) | `--store memory --duration-secs 100` | 997 | 2762 | 22.69 | 22620.3 | 0.1221 | 100.64 | 0.23 | 27 | 13 | 0.0047 | 0 | false | 0.71 / 0.33 |
| query_latency_bench (`query-final`) | `--store memory --duration-secs 20` | 199 | 4187 | 22.13 | 4403.8 | 0.9508 | 22.12 | 1.00 | 189 | 2 | 0.0005 | 0 | false | 0.22 / 0.53 |
| sql_latency_bench (`sql-final`) | `--generate --runs 1 --store memory --records 30000000 --records-per-object 50000 --extra-attrs 0` | 199 | 2312 | 20.01 | 3982.6 | 0.5805 | 2.66 | 7.53 | 870 | 8 | 0.0035 | 0 | false | 0.33 / 0.84 |

The sql_latency_bench run peaked at 12221944 kB resident
(`.gate-logs/runs/sql-final.time`, 1:07.58 wall for the whole process).

ingest_bench workload shape, from the code: the lane is paced. Its defaults
are `--points-per-sec 50000` and `--batch-size 200`, and batches are
dispatched with `sleep_until` (`crates/ravel-bench/src/ingest.rs`), so
`--duration-secs` lengthens the same load and does not raise it. That is why
busy cores is 0.23. The band's basis assumed about 4.1 busy cores, the shape
of `logs_ingest_alloc`. In `crates/ravel-bench/src/profiling.rs` the process
CPU reading lies inside the sampler window: the CPU start is read after the
guard is built (`process_cpu_ns()` in the `Active` constructor) and the end is
read before the snapshot (`finish_report_to`). The loss is not explained here.
The sampler blocklist is an untested candidate.

### Calibration runs

Runs made to find flags that reach 2,000 samples. They are not results and
are not checked against a band. A run with fewer than 2,000 samples is not a
lane result.

| Run | Flags | Hz | Samples | CPU s | Ratio | Wall s | Unattributed share | Exit | Load |
|---|---|---|---|---|---|---|---|---|---|
| `cal-ingest-1` | `--store memory` | 997 | 285 | 2.30 | 0.1245 | 10.11 | 0.0105 | 0 | 0.80 / 0.77 |
| `cal-query-1` | `--store memory` | 199 | 1814 | 9.71 | 0.9385 | 9.71 | 0.0022 | 0 | 0.24 / 0.34 |
| `cal-sql-1` | `--generate --runs 1 --store memory` | 199 | 7 | 0.05 | 0.7380 | 0.03 | 0.0000 | 0 | 0.38 / 0.38 |
| `cal-sql-2` | `--records 200000 --records-per-object 5000` (plus the `cal-sql-1` flags) | 199 | 26 | 0.24 | 0.5388 | 0.06 | 0.0000 | 0 | 0.27 / 0.33 |
| `cal-sql-3` | `--records 2000000 --records-per-object 50000` (plus the `cal-sql-1` flags) | 199 | 170 | 1.43 | 0.5963 | 0.22 | 0.0000 | 0 | 0.31 / 0.59 |
| `cal-sql-4` | `cal-sql-3` flags and `--extra-attrs 0` | 199 | 165 | 1.42 | 0.5846 | 0.22 | 0.0000 | 0 | 0.42 / 0.47 |

The `sql_latency_bench` profile covers the statement corpus only, so its
process CPU grew with the corpus size (0.05 s, 0.24 s, 1.43 s at 2 thousand,
200 thousand and 2 million records; `--records-per-object` also changed
across those runs (500, the default, in `cal-sql-1`, then 5000, then 50000),
so the growth is not attributed to `--records` alone) and `--extra-attrs 0` cut resident memory
from 6492764 kB to 921680 kB at the same CPU (`.gate-logs/runs/cal-sql-3.time`,
`cal-sql-4.time`). That is what allowed 30 million records.

## logs_ingest_alloc rate sweep

Default shape (`cluster`), default lines (2,000,000), default seed, each run
with `--sample-hz <hz> --samples-ratio-band <lo,hi>` of its rate. Order:
997, 199, 99, 49, 199, 99, 49 (199, 99 and 49 twice each, alternating; 997
once, first). The table lists the runs in that order. Every run has two stats lines, one per arm
(row, direct). Every run exited 1; the failing checks are
listed per run under "Exit codes of the sweep runs" below. No stats line was refused
(`refused` is false in every line; the sessions are `enforced:false`).

| Run | Arm | Hz | Samples | CPU s | Expected | Ratio | Wall s | Busy cores | Samples per wall s | Unattributed | Unattributed share | Load before / after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `sw-997-1` | row | 997 | 6757 | 37.06 | 36950.4 | 0.1829 | 9.05 | 4.09 | 747 | 174 | 0.0258 | 0.77 / 2.08 |
| `sw-997-1` | direct | 997 | 5479 | 27.09 | 27006.2 | 0.2029 | 7.49 | 3.62 | 732 | 206 | 0.0376 | 0.77 / 2.08 |
| `sw-199-1` | row | 199 | 4695 | 36.99 | 7360.3 | 0.6379 | 9.05 | 4.09 | 519 | 124 | 0.0264 | 0.98 / 2.77 |
| `sw-199-1` | direct | 199 | 3788 | 26.83 | 5339.4 | 0.7094 | 7.67 | 3.50 | 494 | 136 | 0.0359 | 0.98 / 2.77 |
| `sw-99-1` | row | 99 | 2877 | 36.66 | 3629.3 | 0.7927 | 8.87 | 4.13 | 324 | 61 | 0.0212 | 0.93 / 1.63 |
| `sw-99-1` | direct | 99 | 2213 | 26.76 | 2648.9 | 0.8354 | 7.75 | 3.45 | 285 | 69 | 0.0312 | 0.93 / 1.63 |
| `sw-49-1` | row | 49 | 1608 | 36.82 | 1804.0 | 0.8913 | 8.85 | 4.16 | 182 | 31 | 0.0193 | 0.98 / 2.57 |
| `sw-49-1` | direct | 49 | 1209 | 26.82 | 1314.3 | 0.9199 | 7.68 | 3.49 | 157 | 43 | 0.0356 | 0.98 / 2.57 |
| `sw-199-2` | row | 199 | 4685 | 36.95 | 7353.0 | 0.6372 | 8.85 | 4.18 | 529 | 118 | 0.0252 | 0.94 / 1.84 |
| `sw-199-2` | direct | 199 | 3790 | 26.85 | 5343.0 | 0.7093 | 7.49 | 3.58 | 506 | 140 | 0.0369 | 0.94 / 1.84 |
| `sw-99-2` | row | 99 | 2916 | 36.77 | 3640.6 | 0.8010 | 9.04 | 4.07 | 322 | 70 | 0.0240 | 0.62 / 1.75 |
| `sw-99-2` | direct | 99 | 2241 | 27.09 | 2681.9 | 0.8356 | 7.49 | 3.62 | 299 | 66 | 0.0295 | 0.62 / 1.75 |
| `sw-49-2` | row | 49 | 1595 | 36.99 | 1812.5 | 0.8800 | 8.84 | 4.18 | 180 | 44 | 0.0276 | 0.64 / 2.57 |
| `sw-49-2` | direct | 49 | 1192 | 26.75 | 1310.5 | 0.9096 | 7.52 | 3.56 | 159 | 39 | 0.0327 | 0.64 / 2.57 |

Four runs started at a load of 0.93 to 0.98, under the 1.0 limit but with the
previous run's own load still decaying. They are reported as valid by the
rule and flagged here.

Samples per wall second against `CONFIG_HZ=1000`, per rate (figures only; no
band and no criterion was pre-registered, so no judgement is made):

| Hz | Samples per wall second, row and direct arms |
|---|---|
| 997 | 732 to 747 |
| 199 | 494 to 529 |
| 99 | 285 to 324 |
| 49 | 157 to 182 |
| ingest_bench at 997 | 27 |
| query_latency_bench at 199 | 189 |
| sql_latency_bench at 199 | 870 |

## Pre-registered bands

Source of every band: the pre-registration table of issue #5337, as given in
the T2 task text. Each `logs_ingest_alloc` band is checked per arm and per
run. "Refuses" is the stats line's `refused` field together with the exit
code. A stats line is missing or duplicated for no session: the lane runs have
1 line each and the sweep runs 2 each, equal to their session counts.

| Band | Pre-registered | Measured | Result |
|---|---|---|---|
| ingest_bench 997 Hz, ratio | 0.15 to 0.50 | 0.1221 | missed |
| ingest_bench 997 Hz, unattributed share | 0.02 to 0.04 | 0.0047 | missed |
| ingest_bench 997 Hz, refuses | yes | no (`refused` false, exit 0) | missed |
| query_latency_bench 199 Hz, ratio | 0.70 to 1.05 | 0.9508 | held |
| query_latency_bench 199 Hz, unattributed share | 0 to 0.02 | 0.0005 | held |
| query_latency_bench 199 Hz, refuses | no | no (exit 0) | held |
| sql_latency_bench 199 Hz, ratio | 0.55 to 0.85 | 0.5805 | held |
| sql_latency_bench 199 Hz, unattributed share | 0.02 to 0.06 | 0.0035 | missed |
| sql_latency_bench 199 Hz, refuses | yes | no (`refused` false, exit 0) | missed |
| logs_ingest_alloc 997 Hz, ratio | 0.18 to 0.21 | row 0.1829, direct 0.2029 | held |
| logs_ingest_alloc 997 Hz, unattributed share | 0.025 to 0.038 | row 0.0258, direct 0.0376 | held |
| logs_ingest_alloc 199 Hz, ratio | 0.64 to 0.71 | row 0.6379 and 0.6372; direct 0.7094 and 0.7093 | missed (row arm, both runs, by 0.0021 and 0.0028); direct held |
| logs_ingest_alloc 199 Hz, unattributed share | 0.025 to 0.038 | row 0.0264 and 0.0252; direct 0.0359 and 0.0369 | held |
| logs_ingest_alloc 99 Hz, ratio | 0.80 to 1.05 | row 0.7927 and 0.8010; direct 0.8354 and 0.8356 | missed (row arm, run 1); run 2 and direct held |
| logs_ingest_alloc 99 Hz, unattributed share | 0.025 to 0.038 | row 0.0212 and 0.0240; direct 0.0312 and 0.0295 | missed (row arm, both runs); direct held |
| logs_ingest_alloc 49 Hz, ratio | 0.90 to 1.05 | row 0.8913 and 0.8800; direct 0.9199 and 0.9096 | missed (row arm, both runs); direct held |
| logs_ingest_alloc 49 Hz, unattributed share | 0.025 to 0.038 | row 0.0193 and 0.0276; direct 0.0356 and 0.0327 | missed (row arm, run 1); run 2 and direct held |

The 199 Hz control row missed in both runs. Per the task's rule this host does
not reproduce the issue's figures for the row arm at 199 Hz. The 997 Hz
control held in both arms (one run).

## What the misses mean

Source: the last column of the pre-registration table of issue #5337, as
relayed to the executor in the fix-round task text. The first-round text
omitted it. Each row below applies that column to the measured figures, and
nothing beyond it.

- ingest_bench at 997 Hz. Pre-registered meaning: a ratio of 0.80 or more
  means the loss needs the logs path's concurrency; a share of 0.02 or less
  means the unknown source is logs-path code. Measured ratio 0.1221 is below
  0.80, so the first clause does not apply, and no meaning was pre-registered
  for a ratio below the band. Measured share 0.0047 is 0.02 or less, so the
  unknown source is logs-path code, per the pre-registration. The refuses
  prediction also missed (`refused` false, exit 0), and no meaning was
  pre-registered for that.
- query_latency_bench at 199 Hz. Pre-registered meaning: a ratio below 0.70
  means loss without concurrency; a share above 0.02 means this lane refuses
  on main. Ratio 0.9508 is not below 0.70 and share 0.0005 is not above 0.02,
  and both bands held, so neither meaning applies.
- sql_latency_bench at 199 Hz. Pre-registered meaning: a ratio above the
  band, or a share of 0.02 or less, means the lane is usable as is. Ratio
  0.5805 is inside the band. Share 0.0035 is 0.02 or less, so the lane is
  usable as is, per the pre-registration. The refuses prediction missed
  (`refused` false, exit 0), and no meaning was pre-registered for that.
- logs_ingest_alloc 997 Hz control. Held in both arms (ratio and share), so
  its stop rule does not apply.
- logs_ingest_alloc 199 Hz control. Pre-registered meaning: a miss means the
  host does not reproduce the issue, and the task is to stop. The row arm
  missed the ratio band in both runs (0.6379 and 0.6372 against a low edge of
  0.64, by 0.0021 and 0.0028). Per the pre-registration the host does not
  reproduce the issue's 199 Hz row figure. The direct arm held, and the share
  band held in both arms. The meanings below are applied as pre-registered.
- logs_ingest_alloc 99 Hz. Pre-registered meaning: a ratio below 0.80 means
  read the 49 Hz row. The row arm of `sw-99-1` is 0.7927, below 0.80, so the
  49 Hz row is read. `sw-99-2` row (0.8010) and both direct figures are not
  below 0.80. The 99 Hz share misses (row arm, both runs) are below the share
  band; no meaning was pre-registered for them.
- logs_ingest_alloc 49 Hz. Pre-registered meaning: a ratio below 0.80 means
  part of the loss is not rate-bound and a lower default rate cannot fix it.
  Ratios 0.8913 and 0.8800 (row) and 0.9199 and 0.9096 (direct) are all 0.80
  or more, so that meaning does not apply. The row arm missed the 0.90 low
  edge of the band, but no meaning was pre-registered for a ratio inside
  0.80 to 0.90. The 49 Hz share miss (row arm, `sw-49-1`, 0.0193) is below the
  band; no meaning was pre-registered for it.

### Exit codes of the sweep runs

`parse_args` in `crates/ravel-bench/benches/logs_ingest_alloc.rs` scales the
default samples bands by `--lines` and `--sample-hz` when `--samples-band` and
`--direct-samples-band` are not given. `scaled_samples_band` multiplies both
edges by lines over 2,000,000 times hz over 997, and these runs used the
default 2,000,000 lines. The bands, recomputed from `ROW_SAMPLES_BAND` (25000
to 50000) and `DIRECT_SAMPLES_BAND` (15000 to 50000):

| Hz | Factor | Row band | Direct band |
|---|---|---|---|
| 997 | 1 | 25000 to 50000 | 15000 to 50000 |
| 199 | 0.1996 | 4990.0 to 9979.9 | 2994.0 to 9979.9 |
| 99 | 0.0993 | 2482.4 to 4964.9 | 1489.5 to 4964.9 |
| 49 | 0.0491 | 1228.7 to 2457.4 | 737.2 to 2457.4 |

Against those bands the samples checks failed at two rates. At 997 Hz
`sw-997-1` row (6757) and direct (5479) are below their low edges. At 199 Hz
`sw-199-1` row (4695) and `sw-199-2` row (4685) are below 4990.0, while the
direct counts 3788 and 3790 are inside 2994.0 to 9979.9. At 99 and 49 Hz every
count is inside its band, so the samples checks held there.

`arm_checks` also holds `<arm>_samples_ratio_in_band` against the
`--samples-ratio-band` passed, which was the pre-registered band of that rate
(0.18 to 0.21 at 997 Hz, 0.64 to 0.71 at 199 Hz, 0.80 to 1.05 at 99 Hz, 0.90
to 1.05 at 49 Hz), and `<arm>_unattributed_share_max` (share at most 0.02).

The bench computes the ratio check from `arm_figures`, whose expected samples
use the harness's own process CPU window (`process_cpu_ns` around the client
loop and `flush_all` in `benches/common/logs_ingest_cpu.rs`, lines 2482 to
2524). That window sits inside the probe window. The stats line's ratio uses
the sampler-window CPU. Both use the same sample count, and the harness window
holds no more CPU than the sampler window, so the checked ratio is at least the
stats-line ratio. The stats-line ratio is therefore a close proxy, and the
direction of any difference is known: a ratio above its band's upper edge stays
a failure, and a ratio above the lower edge stays above it, so `sw-99-2` row at
0.8010 cannot turn into a failure. Two kinds of verdict can change on the
checked figure, and how far the two windows differ was not measured:

- A miss at a lower edge can become a pass. These are the 199 Hz row ratios,
  0.0021 and 0.0028 under 0.64; `sw-99-1` row, 0.0073 under 0.80; and the
  49 Hz row ratios, 0.0087 and 0.0200 under 0.90.
- A pass under an upper edge can become a failure. These are the 199 Hz
  direct ratios, 0.7094 and 0.7093, which sit 0.0006 and 0.0007 under 0.71,
  and `sw-997-1` direct, 0.2029, which sits 0.0071 under 0.21. For the 199 Hz
  pair that needs a harness window only 0.08 to 0.09 percent shorter in CPU
  than the sampler window (from the unrounded ratios 0.709437 and 0.709343),
  about 21 to 25 ms of CPU, so `direct_samples_ratio_in_band` may also have
  failed in `sw-199-1` and `sw-199-2`. None of these changes an exit code: each
  of those runs already fails a check that does not depend on the ratio.

The pre-registered band judgements above are made on the stats-line figures, as
registered, and do not change. Only this exit-code account depends on the
checked figure.

Every run exited 1. Failing checks per run, recomputed from the stats-line
figures in the table above, in the bands stated here:

| Run | Failing checks recomputed from the stats lines |
|---|---|
| `sw-997-1` | row_samples_in_band (6757), direct_samples_in_band (5479), row_unattributed_share_max (0.0258), direct_unattributed_share_max (0.0376) |
| `sw-199-1` | row_samples_in_band (4695), row_samples_ratio_in_band (0.6379), row_unattributed_share_max (0.0264), direct_unattributed_share_max (0.0359) |
| `sw-99-1` | row_samples_ratio_in_band (0.7927), row_unattributed_share_max (0.0212), direct_unattributed_share_max (0.0312) |
| `sw-49-1` | row_samples_ratio_in_band (0.8913), direct_unattributed_share_max (0.0356) |
| `sw-199-2` | row_samples_in_band (4685), row_samples_ratio_in_band (0.6372), row_unattributed_share_max (0.0252), direct_unattributed_share_max (0.0369) |
| `sw-99-2` | row_unattributed_share_max (0.0240), direct_unattributed_share_max (0.0295) |
| `sw-49-2` | row_samples_ratio_in_band (0.8800), row_unattributed_share_max (0.0276), direct_unattributed_share_max (0.0327) |

On the stats-line figures, the allocator share check did not feed the exit
code in these runs. One arm is an exception if the checked ratio differs:
`sw-49-1` row fails only its ratio check (0.8913 against 0.90) among the checks
recomputed here, so if its checked ratio reaches 0.90, and if its harness
checks passed (they are unknown, below), the arm becomes readable and its
allocator share band is evaluated, with a result this document does not have.
`ArmOutput::report_checks` marks `<arm>_alloc_share_in_band` `NotEvaluated`
whenever the arm is unreadable, meaning any other check of the arm or of the
build failed (`is_validity_check` is every check except the allocator share
bands) or its samples ratio is below 0.80. Every arm of every run above has at
least one failing check in the table, so every arm is unreadable, and
`report_ok` ignores `NotEvaluated`. Only the harness checks
(`<arm>_profiled_harness_checks`, `<arm>_unprofiled_harness_checks`) and the
build checks are not in a stats line and stay unknown, because the raw run
logs are not in this checkout. Each run has at least one failing check from
the table, which is consistent with the exit code 1 of every run. The exit is
not unrelated to the pre-registered bands: the ratio band and the 0.02 share
cap are both part of it.

## Raw stats lines

Final lane runs:

```
profiling-stats: {"enforced":true,"expected_samples":22620.347789913,"hz":997,"label":"ingest_bench","process_cpu_s":22.688413029,"refused":false,"samples":2762,"samples_ratio":0.12210245508389785,"unattributed":13,"unattributed_share":0.004706734250543085,"wall_s":100.637268655}
profiling-stats: {"enforced":true,"expected_samples":4403.806866056,"hz":199,"label":"query_latency_bench","process_cpu_s":22.129682744,"refused":false,"samples":4187,"samples_ratio":0.9507683073644485,"unattributed":2,"unattributed_share":0.0004776689754000478,"wall_s":22.119034009}
profiling-stats: {"enforced":true,"expected_samples":3982.5853188479996,"hz":199,"label":"sql_latency_bench","process_cpu_s":20.012991552,"refused":false,"samples":2312,"samples_ratio":0.5805274250015987,"unattributed":8,"unattributed_share":0.0034602076124567475,"wall_s":2.65712614}
```

Sweep, in execution order (`sw-997-1`, `sw-199-1`, `sw-99-1`, `sw-49-1`,
`sw-199-2`, `sw-99-2`, `sw-49-2`), row arm then direct arm:

```
profiling-stats: {"enforced":false,"expected_samples":36950.354021089,"hz":997,"label":"logs_ingest_alloc_row","process_cpu_s":37.061538637,"refused":false,"samples":6757,"samples_ratio":0.18286698947846394,"unattributed":174,"unattributed_share":0.02575107296137339,"wall_s":9.051322142}
profiling-stats: {"enforced":false,"expected_samples":27006.157459842998,"hz":997,"label":"logs_ingest_alloc_direct","process_cpu_s":27.087419719,"refused":false,"samples":5479,"samples_ratio":0.20287965839446204,"unattributed":206,"unattributed_share":0.03759810184340208,"wall_s":7.486474361}
profiling-stats: {"enforced":false,"expected_samples":7360.278904247999,"hz":199,"label":"logs_ingest_alloc_row","process_cpu_s":36.986326152,"refused":false,"samples":4695,"samples_ratio":0.6378834363586782,"unattributed":124,"unattributed_share":0.026411075612353566,"wall_s":9.051957921}
profiling-stats: {"enforced":false,"expected_samples":5339.444135634,"hz":199,"label":"logs_ingest_alloc_direct","process_cpu_s":26.831377566,"refused":false,"samples":3788,"samples_ratio":0.709437144349899,"unattributed":136,"unattributed_share":0.03590285110876452,"wall_s":7.672929487}
profiling-stats: {"enforced":false,"expected_samples":3629.2888816470004,"hz":99,"label":"logs_ingest_alloc_row","process_cpu_s":36.659483653,"refused":false,"samples":2877,"samples_ratio":0.7927172770811218,"unattributed":61,"unattributed_share":0.021202641640597843,"wall_s":8.869488897}
profiling-stats: {"enforced":false,"expected_samples":2648.906546121,"hz":99,"label":"logs_ingest_alloc_direct","process_cpu_s":26.756631779,"refused":false,"samples":2213,"samples_ratio":0.835439061918084,"unattributed":69,"unattributed_share":0.031179394487121554,"wall_s":7.753846946}
profiling-stats: {"enforced":false,"expected_samples":1804.043557589,"hz":49,"label":"logs_ingest_alloc_row","process_cpu_s":36.817215461,"refused":false,"samples":1608,"samples_ratio":0.8913310286970005,"unattributed":31,"unattributed_share":0.01927860696517413,"wall_s":8.850222092}
profiling-stats: {"enforced":false,"expected_samples":1314.325544455,"hz":49,"label":"logs_ingest_alloc_direct","process_cpu_s":26.822970295,"refused":false,"samples":1209,"samples_ratio":0.9198634273682367,"unattributed":43,"unattributed_share":0.03556658395368073,"wall_s":7.684266218}
profiling-stats: {"enforced":false,"expected_samples":7353.040607995999,"hz":199,"label":"logs_ingest_alloc_row","process_cpu_s":36.949952804,"refused":false,"samples":4685,"samples_ratio":0.637151384000972,"unattributed":118,"unattributed_share":0.025186766275346852,"wall_s":8.849371304}
profiling-stats: {"enforced":false,"expected_samples":5342.974404788,"hz":199,"label":"logs_ingest_alloc_direct","process_cpu_s":26.849117612,"refused":false,"samples":3790,"samples_ratio":0.7093427205272903,"unattributed":140,"unattributed_share":0.036939313984168866,"wall_s":7.492888237}
profiling-stats: {"enforced":false,"expected_samples":3640.5765419759996,"hz":99,"label":"logs_ingest_alloc_row","process_cpu_s":36.773500424,"refused":false,"samples":2916,"samples_ratio":0.8009720346155061,"unattributed":70,"unattributed_share":0.02400548696844993,"wall_s":9.044669202}
profiling-stats: {"enforced":false,"expected_samples":2681.892295533,"hz":99,"label":"logs_ingest_alloc_direct","process_cpu_s":27.089821167,"refused":false,"samples":2241,"samples_ratio":0.8356040262066613,"unattributed":66,"unattributed_share":0.029451137884872823,"wall_s":7.491133652}
profiling-stats: {"enforced":false,"expected_samples":1812.485224228,"hz":49,"label":"logs_ingest_alloc_row","process_cpu_s":36.989494372,"refused":false,"samples":1595,"samples_ratio":0.8800071739505437,"unattributed":44,"unattributed_share":0.027586206896551724,"wall_s":8.838838482}
profiling-stats: {"enforced":false,"expected_samples":1310.525517574,"hz":49,"label":"logs_ingest_alloc_direct","process_cpu_s":26.745418726,"refused":false,"samples":1192,"samples_ratio":0.9095587869258658,"unattributed":39,"unattributed_share":0.03271812080536913,"wall_s":7.52036104}
```
