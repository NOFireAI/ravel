# Partitioning scatter groups with less work per cell (issue #4976)

[scatter-regroup-2026-12-07.md](scatter-regroup-2026-12-07.md) found the
spill partition (`scatter_spill::partition_group`) at 5.84 us/record at
4 GiB group memory and 57 attribute fields, with byte compares, offset
reads and allocation beside the value copies. This file changes the
partition's append path one step at a time and measures each step on the
same fixture. The route's output must not change: every run below checks
the output identity against the earlier files'.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 7R13, 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet executor shared with other sessions' runs and builds |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Baseline | commit 1de2ac2f4e8a, binary `.gate-logs/bin/rlog_compaction_profile-profiling-1de2ac2f4e8a` |
| Profile build | `cd crates/ravel-bench && env -u RUSTFLAGS CARGO_BUILD_JOBS=4 cargo profile-build --bin rlog_compaction_profile`, run with `RAVEL_BENCH_PROFILE_SVG=<run>.svg RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`, 997 Hz |
| Store | in-memory `MemoryStore` behind a timing wrapper; scratch on the local disk under `.gate-logs/scratch/<run>`, a fresh directory per run, removed after it |
| Workers | one everywhere: `taskset -c 6`, 1 spill worker, 1 range worker, 1 encode task. Core 0 carried another session's profile runs during this file, so core 6 replaces the earlier files' core 0 |
| Load average | 1-minute load average read just before each run (the runner waits while it is above 8) and just after |

## Commands

```sh
B=.gate-logs/bin/rlog_compaction_profile-profiling-<commit>
FX="--median-records 9400 --min-records 6000 --max-records 14000 \
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250"
S=.gate-logs/scratch/<run>        # fresh per run, removed after it
taskset -c 6 $B $FX --inputs 600 --scratch-dir $S \
  --merge-resident-ceiling-bytes 4294967296 --level2-workers 1 \
  --scatter --scatter-scratch-need-percent 600 \
  --scatter-spill-workers 1 --scatter-encode-tasks 1 \
  [--scatter-group-memory-bytes 4294967296] [--fields 10]
```

Without `--scatter-group-memory-bytes` the route derives 256 MiB. Stage
figures are profile samples of the stage over records in, as us/record;
process CPU is user plus system CPU over records in.

## Baseline (commit 1de2ac2f4e8a)

| Run | Group memory | Fields | Load before / after | Wall s | CPU us/record | partition | push | read back | append | Groups | Fragments | Identity |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| base 4g a | 4 GiB | 57 | 1.93 / 2.53 | 202.2 | 33.80 | 6.62 | 3.06 | 2.70 | 0.73 | 6 | 7,500 | equal |
| base 256m a | 256 MiB | 57 | 2.53 / 3.59 | 433.1 | 39.83 | 6.65 | 4.58 | 1.45 | 1.17 | 87 | 108,750 | equal |

"Equal" means 19 segment keys, segments blake3 `98f7cce8e05a577c...` and
record blake3 `4aaeeca60062fbe2...`, the earlier files' identity.

base 256m a overlapped about four minutes of test builds pinned off its
core (`taskset -c 0-5,7-13,15`, two jobs).

## The four changes together (in progress)

| Run | Build | Load before / after | Route wall s | CPU us/record | partition | push | read back | append | Groups | Fragments | Fragment heap / len per row | Identity |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| base 4g pa | profiling | 1.09 / 1.48 | 187.9 | 31.38 | 5.18 | 3.02 | 2.51 | 0.73 | 6 | 7,500 | 1,786 / 1,292 | equal |
| final 4g pa | profiling | 1.18 / 1.73 | 181.2 | 30.30 | 4.02 | 2.96 | 2.51 | 0.92 | 6 | 7,500 | 1,805 / 1,292 | equal |
| base 4g pb | profiling | 1.46 / 1.61 | 185.3 | 30.98 | 4.73 | 3.01 | 2.50 | 0.83 | 6 | 7,500 | 1,786 / 1,292 | equal |
| final 4g pb | profiling | 1.61 / 1.46 | 181.3 | 30.32 | 4.07 | 2.97 | 2.50 | 0.91 | 6 | 7,500 | 1,805 / 1,292 | equal |
| base 4g ra | release | 1.31 / 1.90 | 190.4 | 31.71 | | | | | 6 | 7,500 | 1,786 / 1,292 | equal |
| final 4g ra | release | 1.90 / 1.56 | 177.1 | 29.61 | | | | | 6 | 7,500 | 1,805 / 1,292 | equal |
| base 4g rb | release | 1.44 / 1.51 | 180.0 | 30.09 | | | | | 6 | 7,500 | 1,786 / 1,292 | equal |
| final 4g rb | release | 1.39 / 1.59 | 179.4 | 29.99 | | | | | 6 | 7,500 | 1,805 / 1,292 | equal |
