# Profiling rerun on one host: ravel-fleet-amd64-4

Issue 5337, task T9. This file records one executor. A second executor
writes its own file. Nothing here changes a source file.

## Host and build

| Fact | Value |
|---|---|
| hostname -s | ravel-fleet-amd64-4 |
| CPU model | AMD EPYC 9R14 (/proc/cpuinfo) |
| nproc | 16 |
| uname -m | x86_64 |
| kernel release | 7.0.0-1014-aws |
| CONFIG_HZ | 1000 (/boot/config-7.0.0-1014-aws, the running kernel) |
| MemTotal | 32132556 kB |
| build SHA | fe7e6ec982b8 (fe7e6ec982b8c88ff66970e8009888cbb4287c5c) |
| build | `cargo profile-build --bench logs_ingest_alloc` from `crates/ravel-bench`, RUSTFLAGS unset, CARGO_BUILD_JOBS=4, exit 0 |
| binary | copied to `.gate-logs/bin/fe7e6ec982b8/logs_ingest_alloc`; only that copy was run |

`leaf_named` is present in `crates/ravel-bench/src/profiling.rs` at this SHA.
The bench was run at the default shape (cluster), default seed and the default
2,000,000 lines, both arms (row, direct). The bench writes its flamegraphs
next to the copy under `.gate-logs/bin/`.

## Command lines

Runs were made in this order. Each run's stdout (JSON) and stderr went to
their own files under `.gate-logs/`.

```
RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV=.gate-logs/unattr-1.tsv .gate-logs/bin/fe7e6ec982b8/logs_ingest_alloc --sample-hz 997 --samples-ratio-band 0.18,0.21
RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV=.gate-logs/unattr-2.tsv .gate-logs/bin/fe7e6ec982b8/logs_ingest_alloc --sample-hz 199 --samples-ratio-band 0.64,0.71
RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV=.gate-logs/unattr-3.tsv .gate-logs/bin/fe7e6ec982b8/logs_ingest_alloc --sample-hz 49 --samples-ratio-band 0.85,0.95
RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV=.gate-logs/unattr-4.tsv .gate-logs/bin/fe7e6ec982b8/logs_ingest_alloc --sample-hz 199 --samples-ratio-band 0.64,0.71
RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV=.gate-logs/unattr-5.tsv .gate-logs/bin/fe7e6ec982b8/logs_ingest_alloc --sample-hz 49 --samples-ratio-band 0.85,0.95
```

Before each run the one-minute load average was polled every 30 seconds
until it was below 1.0. All five runs started below 1.0, so none is invalid.
Before the five runs, one 1000-line smoke invocation of the same binary at
997 Hz was made to confirm the flags parse; it is not one of the five runs
and no figure from it is used. Each run printed exactly two profiling-stats
lines, one per arm.

## Profiling-stats lines as printed

Run 1 (997 Hz), load before 0.79, after 1.68:

```
profiling-stats: {"enforced":false,"expected_samples":36771.921747632,"hz":997,"label":"logs_ingest_alloc_row","leaf_named":169,"process_cpu_s":36.882569456,"refused":false,"samples":6597,"samples_ratio":0.17940318826075027,"unattributed":0,"unattributed_share":0.0,"wall_s":8.842023908}
profiling-stats: {"enforced":false,"expected_samples":26680.240432006,"hz":997,"label":"logs_ingest_alloc_direct","leaf_named":170,"process_cpu_s":26.760521998,"refused":false,"samples":5299,"samples_ratio":0.19861140357802934,"unattributed":0,"unattributed_share":0.0,"wall_s":7.490370325}
```

Run 2 (199 Hz), load before 0.94, after 2.87:

```
profiling-stats: {"enforced":false,"expected_samples":7303.512569213,"hz":199,"label":"logs_ingest_alloc_row","leaf_named":125,"process_cpu_s":36.701068187,"refused":false,"samples":4705,"samples_ratio":0.6442105706551818,"unattributed":2,"unattributed_share":0.0004250797024442083,"wall_s":9.063604878}
profiling-stats: {"enforced":false,"expected_samples":5285.892584904,"hz":199,"label":"logs_ingest_alloc_direct","leaf_named":127,"process_cpu_s":26.562274296,"refused":false,"samples":3747,"samples_ratio":0.7088679801593153,"unattributed":0,"unattributed_share":0.0,"wall_s":7.536180207}
```

Run 3 (49 Hz), load before 0.64, after 1.84:

```
profiling-stats: {"enforced":false,"expected_samples":1795.199116487,"hz":49,"label":"logs_ingest_alloc_row","leaf_named":41,"process_cpu_s":36.636716663,"refused":false,"samples":1577,"samples_ratio":0.8784540865227302,"unattributed":0,"unattributed_share":0.0,"wall_s":8.863180958}
profiling-stats: {"enforced":false,"expected_samples":1301.72920094,"hz":49,"label":"logs_ingest_alloc_direct","leaf_named":37,"process_cpu_s":26.56590206,"refused":false,"samples":1178,"samples_ratio":0.9049501226133261,"unattributed":0,"unattributed_share":0.0,"wall_s":7.50283779}
```

Run 4 (199 Hz), load before 0.67, after 1.33:

```
profiling-stats: {"enforced":false,"expected_samples":7312.25389555,"hz":199,"label":"logs_ingest_alloc_row","leaf_named":120,"process_cpu_s":36.74499445,"refused":false,"samples":4713,"samples_ratio":0.6445345125212595,"unattributed":0,"unattributed_share":0.0,"wall_s":8.871917149}
profiling-stats: {"enforced":false,"expected_samples":5316.982569227,"hz":199,"label":"logs_ingest_alloc_direct","leaf_named":130,"process_cpu_s":26.718505373,"refused":false,"samples":3751,"samples_ratio":0.7054753238631235,"unattributed":0,"unattributed_share":0.0,"wall_s":7.67560405}
```

Run 5 (49 Hz), load before 0.80, after 2.19:

```
profiling-stats: {"enforced":false,"expected_samples":1796.8712494249999,"hz":49,"label":"logs_ingest_alloc_row","leaf_named":38,"process_cpu_s":36.670841825,"refused":false,"samples":1597,"samples_ratio":0.8887670724939482,"unattributed":0,"unattributed_share":0.0,"wall_s":8.638877414}
profiling-stats: {"enforced":false,"expected_samples":1304.841517525,"hz":49,"label":"logs_ingest_alloc_direct","leaf_named":30,"process_cpu_s":26.629418725,"refused":false,"samples":1196,"samples_ratio":0.9165864083391149,"unattributed":0,"unattributed_share":0.0,"wall_s":7.360744305}
```

## Results per run and arm

Denominators: samples ratio is samples over expected samples; unattributed
share is unattributed over samples; named share is leaf_named over samples;
busy cores is process CPU seconds over wall seconds. Readable is the
`readable` field of the bench JSON. The allocator share is the bench's
`alloc_share`, evaluated only for a readable arm, against its default bands
(row 0.05 to 0.30, direct 0.03 to 0.30). Exit is the bench's own exit code.

| Run | Arm | Hz | Samples | CPU s | Expected | Ratio | Wall s | Busy cores | Unattributed | Unattr. share | leaf_named | Named share | Readable | Allocator share | Exit |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | row | 997 | 6597 | 36.88 | 36771.9 | 0.1794 | 8.84 | 4.17 | 0 | 0.000000 | 169 | 0.0256 | no | not evaluated | 1 |
| 1 | direct | 997 | 5299 | 26.76 | 26680.2 | 0.1986 | 7.49 | 3.57 | 0 | 0.000000 | 170 | 0.0321 | no | not evaluated | 1 |
| 2 | row | 199 | 4705 | 36.70 | 7303.5 | 0.6442 | 9.06 | 4.05 | 2 | 0.000425 | 125 | 0.0266 | no | not evaluated | 1 |
| 2 | direct | 199 | 3747 | 26.56 | 5285.9 | 0.7089 | 7.54 | 3.52 | 0 | 0.000000 | 127 | 0.0339 | no | not evaluated | 1 |
| 3 | row | 49 | 1577 | 36.64 | 1795.2 | 0.8785 | 8.86 | 4.13 | 0 | 0.000000 | 41 | 0.0260 | yes | 0.1458, in band | 0 |
| 3 | direct | 49 | 1178 | 26.57 | 1301.7 | 0.9050 | 7.50 | 3.54 | 0 | 0.000000 | 37 | 0.0314 | yes | 0.0357, in band | 0 |
| 4 | row | 199 | 4713 | 36.74 | 7312.3 | 0.6445 | 8.87 | 4.14 | 0 | 0.000000 | 120 | 0.0255 | no | not evaluated | 1 |
| 4 | direct | 199 | 3751 | 26.72 | 5317.0 | 0.7055 | 7.68 | 3.48 | 0 | 0.000000 | 130 | 0.0347 | no | not evaluated | 1 |
| 5 | row | 49 | 1597 | 36.67 | 1796.9 | 0.8888 | 8.64 | 4.24 | 0 | 0.000000 | 38 | 0.0238 | yes | 0.1597, in band | 0 |
| 5 | direct | 49 | 1196 | 26.63 | 1304.8 | 0.9166 | 7.36 | 3.62 | 0 | 0.000000 | 30 | 0.0251 | yes | 0.0385, in band | 0 |

Load average (1 minute) before and after: run 1 0.79 and 1.68, run 2 0.94
and 2.87, run 3 0.64 and 1.84, run 4 0.67 and 1.33, run 5 0.80 and 2.19.

Exit 1 on runs 1, 2 and 4 comes mostly from bench checks outside the bands
of this task: `row_samples_in_band` and `direct_samples_in_band` (sample
counts against bands the bench scales by rate, 997 Hz run 1) and
`row_samples_in_band` (199 Hz runs 2 and 4). Run 1 also failed
`row_samples_ratio_in_band`, which is this task's 997 Hz ratio band (see
Bands below). The allocator share checks were not evaluated for those runs
because the arms were unreadable: the ratio was below 0.80, and the bench
also lists the failed sample-count checks as reasons.

## Bands

Source of each band: the task's pre-registered table for issue 5337.

| Band | Run | Row | Direct |
|---|---|---|---|
| 997 Hz ratio 0.18 to 0.21 | 1 | missed (0.1794) | held (0.1986) |
| 997 Hz unattributed share 0 to 0.005 | 1 | held (0.000000) | held (0.000000) |
| 997 Hz named share 0.020 to 0.040 | 1 | held (0.0256) | held (0.0321) |
| 199 Hz ratio 0.64 to 0.71 | 2 | held (0.6442) | held (0.7089) |
| 199 Hz ratio 0.64 to 0.71 | 4 | held (0.6445) | held (0.7055) |
| 199 Hz unattributed share 0 to 0.005 | 2 | held (0.000425) | held (0.000000) |
| 199 Hz unattributed share 0 to 0.005 | 4 | held (0.000000) | held (0.000000) |
| 199 Hz named share 0.020 to 0.040 | 2 | held (0.0266) | held (0.0339) |
| 199 Hz named share 0.020 to 0.040 | 4 | held (0.0255) | held (0.0347) |
| 49 Hz ratio 0.85 to 0.95 | 3 | held (0.8785) | held (0.9050) |
| 49 Hz ratio 0.85 to 0.95 | 5 | held (0.8888) | held (0.9166) |
| 49 Hz unattributed share 0 to 0.005 | 3 | held (0.000000) | held (0.000000) |
| 49 Hz unattributed share 0 to 0.005 | 5 | held (0.000000) | held (0.000000) |
| 49 Hz named share 0.015 to 0.045 | 3 | held (0.0260) | held (0.0314) |
| 49 Hz named share 0.015 to 0.045 | 5 | held (0.0238) | held (0.0251) |
| 49 Hz readable (predicted yes) | 3 | held | held |
| 49 Hz readable (predicted yes) | 5 | held | held |
| Allocator share, row 0.05 to 0.30 | 3, 5 | held (0.1458, 0.1597) | not applicable |
| Allocator share, direct 0.03 to 0.30 | 3, 5 | not applicable | held (0.0357, 0.0385) |

The allocator share was not evaluated at 997 Hz or 199 Hz (arm unreadable).

## Miss meanings applied

One band missed: the 997 Hz row ratio in run 1, 0.1794 against a lower edge
of 0.18, a shortfall of 0.0006.

- A 997 or 199 Hz ratio miss means this host does not reproduce the issue,
  and its 49 Hz rows are not read for T6. This applies to the run 1 row arm.
- Unattributed share above 0.005: no row exceeded it, so this meaning does
  not apply. The only unattributed samples were 2 of 4705 in run 2, row arm
  (`no_leaf=2`, per-class totals line: "wrote 2 unattributed samples ... by
  module class: no_leaf=2"), a share of 0.000425.
- 49 Hz ratio below 0.80: none (lowest 0.8785).
- 49 Hz ratio from 0.80 to 0.85: none.
- Arm unreadable at 49 Hz with ratio at least 0.80: none; all four 49 Hz
  arms were readable.
- Allocator share band miss: none.

## T6 decision rule, this host only

The rule is: held only if both controls held, every arm of every 49 Hz run
had a ratio of at least 0.80, and every arm of every 49 Hz run had an
unattributed share of at most 0.02. The controls are read here as the 997 Hz
and 199 Hz ratio bands.

| Condition | Result |
|---|---|
| Both controls held (997 Hz and 199 Hz ratio bands) | not held: 997 Hz row ratio 0.1794 is below 0.18; the 199 Hz band held in runs 2 and 4 |
| Every 49 Hz arm ratio at least 0.80 | held: 0.8785, 0.9050, 0.8888, 0.9166 |
| Every 49 Hz arm unattributed share at most 0.02 | held: all four 0.000000 |

T6 rule on this host: not held, because the first condition did not hold.
