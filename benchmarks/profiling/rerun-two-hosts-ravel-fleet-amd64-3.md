# Profiling rerun on ravel-fleet-amd64-3 (issue 5337, task T9)

One of two hosts rerunning `logs_ingest_alloc` at 997, 199 and 49 Hz with the
leaf naming from issue 5337. This file covers host `ravel-fleet-amd64-3` only.
No source file changed.

## Host

| Fact | Value |
|---|---|
| `hostname -s` | `ravel-fleet-amd64-3` |
| `uname -m` | `x86_64` |
| CPU model (`/proc/cpuinfo`) | AMD EPYC 9R14 |
| `nproc` | 16 |
| Kernel release | 7.0.0-1014-aws |
| Kernel config of the running kernel | `CONFIG_HZ=1000` |
| Build commit | `fe7e6ec982b8c88ff66970e8009888cbb4287c5c` |
| Build | `cargo profile-build --bench logs_ingest_alloc` from `crates/ravel-bench`, `RUSTFLAGS` unset, `CARGO_BUILD_JOBS=4`, finished in 10m 17s |
| Executable | copy at `.gate-logs/bin/logs_ingest_alloc-fe7e6ec982b8`; only the copy ran |
| Disk guard | `scripts/guards/check-disk-headroom.sh .gate-logs 40` exit 0, 424 GB free |

The default shape (cluster), default seed and 2,000,000 lines applied to
every run; no `--shape`, `--seed` or `--lines` flag was passed.

## Command lines

Each run, with `N` the run number, executed from the checkout root:

```
RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV=.gate-logs/runN-unattributed.tsv \
  .gate-logs/bin/logs_ingest_alloc-fe7e6ec982b8 \
  --sample-hz HZ --samples-ratio-band LO,HI \
  > .gate-logs/runN.stdout 2> .gate-logs/runN.stderr
```

| Run | HZ | `--samples-ratio-band` |
|---|---|---|
| 1 | 997 | 0.18,0.21 |
| 2 | 199 | 0.64,0.71 |
| 3 | 49 | 0.85,0.95 |
| 4 | 199 | 0.64,0.71 |
| 5 | 49 | 0.85,0.95 |

Before each run a foreground loop polled the one-minute load average every
30 seconds and started the run once it was below 1.0.

## Load

| Run | Load (1, 5, 15 min) before | Load (1, 5, 15 min) after | Valid (before below 1.0) |
|---|---|---|---|
| 1 | 0.75 5.96 4.43 | 3.29 5.90 4.51 | yes |
| 2 | 0.67 4.29 4.06 | 2.01 4.15 4.03 | yes |
| 3 | 0.74 3.39 3.77 | 2.67 3.54 3.81 | yes |
| 4 | 0.98 2.89 3.57 | 2.47 2.98 3.56 | yes |
| 5 | 0.91 2.43 3.33 | 2.11 2.60 3.34 | yes |

Source: `.gate-logs/runN.verdict`, read from `/proc/loadavg`. The after value
includes the run itself. Runs 4 and 5 started close to the 1.0 limit; the
five-minute and fifteen-minute averages were 2.4 to 3.6 at every start, left
over from the build and the earlier runs.

## Profiling-stats lines

Each run printed exactly two `profiling-stats:` lines, row arm first, then
direct arm.

Run 1, 997 Hz:

```
profiling-stats: {"enforced":false,"expected_samples":36968.462907958,"hz":997,"label":"logs_ingest_alloc_row","leaf_named":190,"process_cpu_s":37.079702014,"refused":false,"samples":6695,"samples_ratio":0.18110030748827277,"unattributed":1,"unattributed_share":0.00014936519790888724,"wall_s":8.867311768}
profiling-stats: {"enforced":false,"expected_samples":27005.175105773,"hz":997,"label":"logs_ingest_alloc_direct","leaf_named":171,"process_cpu_s":27.086434409,"refused":false,"samples":5426,"samples_ratio":0.20092445165593698,"unattributed":0,"unattributed_share":0.0,"wall_s":7.505343535}
```

Run 2, 199 Hz:

```
profiling-stats: {"enforced":false,"expected_samples":7417.262560218,"hz":199,"label":"logs_ingest_alloc_row","leaf_named":151,"process_cpu_s":37.272676182,"refused":false,"samples":4796,"samples_ratio":0.6465997342096302,"unattributed":0,"unattributed_share":0.0,"wall_s":9.202497407}
profiling-stats: {"enforced":false,"expected_samples":5413.326441963,"hz":199,"label":"logs_ingest_alloc_direct","leaf_named":135,"process_cpu_s":27.202645437,"refused":false,"samples":3820,"samples_ratio":0.705665922968942,"unattributed":0,"unattributed_share":0.0,"wall_s":7.883426722}
```

Run 3, 49 Hz:

```
profiling-stats: {"enforced":false,"expected_samples":1823.154716488,"hz":49,"label":"logs_ingest_alloc_row","leaf_named":36,"process_cpu_s":37.207239112,"refused":false,"samples":1611,"samples_ratio":0.8836331801303839,"unattributed":0,"unattributed_share":0.0,"wall_s":9.057475578}
profiling-stats: {"enforced":false,"expected_samples":1336.435241057,"hz":49,"label":"logs_ingest_alloc_direct","leaf_named":36,"process_cpu_s":27.274188593,"refused":false,"samples":1218,"samples_ratio":0.9113797381133647,"unattributed":0,"unattributed_share":0.0,"wall_s":7.662717832}
```

Run 4, 199 Hz:

```
profiling-stats: {"enforced":false,"expected_samples":7393.847283724,"hz":199,"label":"logs_ingest_alloc_row","leaf_named":141,"process_cpu_s":37.155011476,"refused":false,"samples":4731,"samples_ratio":0.6398563316846294,"unattributed":0,"unattributed_share":0.0,"wall_s":8.852161598}
profiling-stats: {"enforced":false,"expected_samples":5416.161970675,"hz":199,"label":"logs_ingest_alloc_direct","leaf_named":125,"process_cpu_s":27.216894325,"refused":false,"samples":3799,"samples_ratio":0.7014192006385921,"unattributed":0,"unattributed_share":0.0,"wall_s":7.903573268}
```

Run 5, 49 Hz:

```
profiling-stats: {"enforced":false,"expected_samples":1838.180661548,"hz":49,"label":"logs_ingest_alloc_row","leaf_named":44,"process_cpu_s":37.513891052,"refused":false,"samples":1619,"samples_ratio":0.8807621763557126,"unattributed":0,"unattributed_share":0.0,"wall_s":8.906616114}
profiling-stats: {"enforced":false,"expected_samples":1336.6444526330001,"hz":49,"label":"logs_ingest_alloc_direct","leaf_named":34,"process_cpu_s":27.278458217,"refused":false,"samples":1187,"samples_ratio":0.888044683581919,"unattributed":0,"unattributed_share":0.0,"wall_s":7.8928643}
```

## Results per run and arm

Denominators: ratio is samples over expected, where expected is the rate times
the profiled process CPU seconds. Unattributed share is unattributed samples
over samples of that arm. Named share is `leaf_named` over samples of that
arm. Busy cores is process CPU seconds over wall seconds (both from the
profiling-stats line). Readable and the allocator share come from the bench
JSON (`readable`, `figures.alloc_share`, the `*_alloc_share_in_band` check, inline-chain rule).
Allocator band: row 0.05 to 0.30, direct 0.03 to 0.30. The exit code is the
bench process exit code for the whole run, shared by both arms of the run.

| Run | Hz | Arm | Samples | Process CPU s | Expected | Ratio | Wall s | Busy cores | Unattributed | Unattributed share | leaf_named | Named share | Readable | Allocator share, band check | Exit |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 997 | row | 6695 | 37.080 | 36968.5 | 0.1811 | 8.867 | 4.18 | 1 | 0.000149 | 190 | 0.0284 | no | 0.1171, not evaluated | 1 |
| 1 | 997 | direct | 5426 | 27.086 | 27005.2 | 0.2009 | 7.505 | 3.61 | 0 | 0.000000 | 171 | 0.0315 | no | 0.0208, not evaluated | 1 |
| 2 | 199 | row | 4796 | 37.273 | 7417.3 | 0.6466 | 9.202 | 4.05 | 0 | 0.000000 | 151 | 0.0315 | no | 0.1341, not evaluated | 1 |
| 2 | 199 | direct | 3820 | 27.203 | 5413.3 | 0.7057 | 7.883 | 3.45 | 0 | 0.000000 | 135 | 0.0353 | no | 0.0280, not evaluated | 1 |
| 3 | 49 | row | 1611 | 37.207 | 1823.2 | 0.8836 | 9.057 | 4.11 | 0 | 0.000000 | 36 | 0.0223 | yes | 0.1521, pass | 0 |
| 3 | 49 | direct | 1218 | 27.274 | 1336.4 | 0.9114 | 7.663 | 3.56 | 0 | 0.000000 | 36 | 0.0296 | yes | 0.0378, pass | 0 |
| 4 | 199 | row | 4731 | 37.155 | 7393.8 | 0.6399 | 8.852 | 4.20 | 0 | 0.000000 | 141 | 0.0298 | no | 0.1325, not evaluated | 1 |
| 4 | 199 | direct | 3799 | 27.217 | 5416.2 | 0.7014 | 7.904 | 3.44 | 0 | 0.000000 | 125 | 0.0329 | no | 0.0279, not evaluated | 1 |
| 5 | 49 | row | 1619 | 37.514 | 1838.2 | 0.8808 | 8.907 | 4.21 | 0 | 0.000000 | 44 | 0.0272 | yes | 0.1470, pass | 1 |
| 5 | 49 | direct | 1187 | 27.278 | 1336.6 | 0.8880 | 7.893 | 3.46 | 0 | 0.000000 | 34 | 0.0286 | yes | 0.0253, fail | 1 |

Exit codes. The bench exits 1 on any failed check; the checks that failed are
outside the bands this task fixed, except run 4 and run 5 as noted:

- Run 1 (997 Hz): `row_samples_in_band` (6695 against the bench's band
  25000 to 50000) and `direct_samples_in_band` (5426 against 15000 to
  50000). These are the bench's own sample-count bands, which it scales by
  the rate over 997 Hz, not this task's ratio band.
- Run 2 (199 Hz): `row_samples_in_band` (4796 against the scaled band of
  about 4990 to 9980).
- Run 4 (199 Hz): `row_samples_in_band` (4731 against about 4990 to 9980) and
  `row_samples_ratio_in_band` (0.6399 against 0.64 to 0.71, see below).
- Run 5 (49 Hz): `direct_alloc_share_in_band` (0.0253 against 0.03 to 0.30).
- Run 3 (49 Hz): no check failed, exit 0.

## Bands

Band values are the task's fixed bands. Each cell is the run's figure and
held or missed. Source of every figure: the row of the results table above
with the same run and arm.

| Band | Run 1 row | Run 1 direct | Run 2 row | Run 2 direct | Run 3 row | Run 3 direct | Run 4 row | Run 4 direct | Run 5 row | Run 5 direct |
|---|---|---|---|---|---|---|---|---|---|---|
| 997 Hz ratio 0.18 to 0.21 | 0.1811 held | 0.2009 held | | | | | | | | |
| 997 Hz unattributed share 0 to 0.005 | 0.000149 held | 0.000000 held | | | | | | | | |
| 997 Hz named share 0.020 to 0.040 | 0.0284 held | 0.0315 held | | | | | | | | |
| 199 Hz ratio 0.64 to 0.71 | | | 0.6466 held | 0.7057 held | | | 0.6399 missed | 0.7014 held | | |
| 199 Hz unattributed share 0 to 0.005 | | | 0 held | 0 held | | | 0 held | 0 held | | |
| 199 Hz named share 0.020 to 0.040 | | | 0.0315 held | 0.0353 held | | | 0.0298 held | 0.0329 held | | |
| 49 Hz ratio 0.85 to 0.95 | | | | | 0.8836 held | 0.9114 held | | | 0.8808 held | 0.8880 held |
| 49 Hz unattributed share 0 to 0.005 | | | | | 0 held | 0 held | | | 0 held | 0 held |
| 49 Hz named share 0.015 to 0.045 | | | | | 0.0223 held | 0.0296 held | | | 0.0272 held | 0.0286 held |
| 49 Hz readable (predicted yes) | | | | | yes held | yes held | | | yes held | yes held |
| Allocator share, row 0.05 to 0.30, direct 0.03 to 0.30 | not evaluated | not evaluated | not evaluated | not evaluated | 0.1521 held | 0.0378 held | not evaluated | not evaluated | 0.1470 held | 0.0253 missed |

The one ratio miss is run 4, row arm, 0.6399, which is 0.0001 below the 0.64
lower edge (4731 over 7393.8). Every other ratio was inside its band.

## Miss meanings

Applied to each miss, nothing beyond them.

- Run 4, row arm, 199 Hz ratio 0.6399, below 0.64: a 997 or 199 Hz ratio miss
  means this host does not reproduce the issue, and its 49 Hz rows are not
  read for T6. The same arm in run 2 held (0.6466), so the miss shows up in
  one of the two 199 Hz runs.
- Run 5, direct arm, allocator share 0.0253, below the 0.03 lower edge: an
  allocator share band miss is reported here and the band stays. The same arm
  in run 3 held (0.0378).
- No unattributed share exceeded 0.005 (largest 0.000149, run 1 row, 1 of
  6695 samples; the bench printed `by module class: no_leaf=1` for it), so
  the unattributed-table meaning does not apply. The table for that one sample
  is `.gate-logs/run1-unattributed.logs_ingest_alloc_row.tsv`, not committed.
- No 49 Hz ratio fell below 0.80 and none fell from 0.80 to 0.85 (lowest
  0.8808), and no 49 Hz arm was unreadable, so those three meanings do not
  apply.

## T6 decision rule, this host only

The rule holds only if all three conditions hold.

1. Both controls held. Not held. The 997 Hz control held in both arms of run
   1. The 199 Hz control missed in run 4, row arm (0.6399 against 0.64 to
   0.71); the other three 199 Hz arm-runs held.
2. Every arm of every 49 Hz run had a ratio of at least 0.80. Held. The four
   ratios were 0.8836, 0.9114, 0.8808 and 0.8880.
3. Every arm of every 49 Hz run had an unattributed share of at most 0.02.
   Held. All four were 0 (0 of 1611, 1218, 1619 and 1187 samples).

Result for `ravel-fleet-amd64-3`: not held, because condition 1 did not hold.
Conditions 2 and 3 held. Under the miss meaning above, this host's 49 Hz rows
are not read for T6.
