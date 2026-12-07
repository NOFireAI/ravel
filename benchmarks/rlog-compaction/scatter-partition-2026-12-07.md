# Partitioning scatter groups with less work per cell (issue #4976)

[scatter-regroup-2026-12-07.md](scatter-regroup-2026-12-07.md) found the
spill partition (`scatter_spill::partition_group`) at 5.84 us/record at
4 GiB group memory and 57 attribute fields, with byte compares, offset
reads and allocation beside the value copies. This file changes the
partition's append path in four steps and measures the four together, not
one by one, against the baseline on the same fixture. The route's output
must not change: every run below checks the output identity against the
earlier files'.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 7R13, 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet executor shared with other sessions' runs and builds |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Baseline | commit 1de2ac2f4e8a, binaries `.gate-logs/bin/rlog_compaction_profile-{profiling,release}-1de2ac2f4e8a` |
| Final | commit fdbc89210ee5 (the four changes, the F2 test budget and formatting; a merge rewrites commit ids), binaries `.gate-logs/bin/rlog_compaction_profile-{profiling,release}-fdbc89210ee5` |
| Timing build | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile` |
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

## The four changes

1. Set dictionary entries. `AppendSource::new_set` prepares a group's
   sources as one set and numbers each set column's dictionary entries by
   value once. The builder maps a set entry to its own entry once per
   batch, so a value the batch already holds is no longer hashed and
   compared byte for byte each time it reappears.
2. Set columns. The set also numbers its dynamic columns by `(name, type)`,
   and the builder maps a set column to its own column once per batch
   instead of resetting a per-source column map on every source change.
3. Only dictionaries of at most half as many entries as cells take set
   entries; columns whose values barely repeat keep the per-batch intern.
4. `ColumnarBatchBuilder::reserve_rows`: `partition_group` reserves the
   stream's row count before its runs, for the per-row buffers and for each
   dynamic column a later append creates.

The appended batches are the same, field for field, as the previous append
path's (`set_sources_build_what_sources_prepared_alone_build`, against the
old path kept under `cfg(test)` as `append_oracle`). Change 4 does change
one recorded figure: the spill records each fragment's window cost from its
heap capacity (`fragment_cost`), and the reservation changes that capacity,
which moves the window plan. Test F2's carry refusal was 332 bytes past its 65,536-byte budget at the
baseline (stream 8 carried 65,868) and stopped refusing; its budget is now
32,768, which stream 8's 53,275 carried bytes pass.

## The four changes together, measured

4 GiB group memory and 57 fields, baseline and final interleaved in the
order listed, then one run of each at the derived 256 MiB. Each pair's
Load column is the 1-minute load average before and after. Stage figures
come from the profiling build only.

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
| base 256m p | profiling | 1.35 / 1.82 | 215.3 | 35.85 | 5.35 | 4.49 | 3.60 | 1.11 | 87 | 108,750 | 2,669 / 1,976 | equal |
| final 256m p | profiling | 1.67 / 1.85 | 215.8 | 36.08 | 5.11 | 4.67 | 3.77 | 1.37 | 87 | 108,750 | 2,667 / 1,976 | equal |

"Equal" in every run: 19 segment keys, segments blake3
`98f7cce8e05a577c2f09458ae712d5de01b10b6b6bc3a26df2ee1c1b1c7e8d1d`, record
blake3 `4aaeeca60062fbe20095d2bc2cfeb9717b706549aa5c652c78b0f4c0db7e52f3`.

At 4 GiB the four changes take partition from 4.73-5.18 to 4.02-4.07
us/record, 0.66 and 1.16 lower pair by pair, and process CPU 0.66 and 1.08
lower in the profiling pairs (31.38 / 30.98 to 30.30 / 30.32) and 2.10 and
0.10 lower in the release pairs (31.71 / 30.09 to 29.61 / 29.99). The two
baseline release runs differ by 1.62, more than either release pair's
change, so the release pairs bound the CPU change at 0.1 to 2.1 without
narrowing it. Push and read back do not move (within 0.06). The build's
append stage rose from 0.73 / 0.83 to 0.92 / 0.91; no counter here says
why. Fragment heap per row rose 1,786 to 1,805 bytes with fragment length
unchanged: the reservation reserves more than some fragments fill.

At 256 MiB partition fell 0.24 (5.35 to 5.11) and process CPU rose 0.23
(35.85 to 36.08), one run each; both changes are smaller than the 4 GiB
baselines' own spread. Push rose 0.18, read back 0.17 and append 0.26.
Allocation (`malloc`, `cfree`, `realloc`) is 35% of partition at the
baseline and 31% at the final build.

Partition's top leaf frames (exclusive, % of stage), runs a and 256m:

| Frame | base 4g | final 4g | base 256m | final 256m |
|---|---|---|---|---|
| `core::ptr::copy_nonoverlapping::<u8>` | 27.0 | 37.4 | 20.0 | 25.0 |
| `columnar_batch::copy_column` | 19.3 | 25.1 | | 5.1 |
| `<u8 as SlicePartialEq<u8>>::equal_same_length` | 19.2 | 1.3 | 3.4 | |
| `columnar_batch::span_bytes` | 12.1 | | 8.9 | 9.7 |
| `ColumnarBatchBuilder::resolve_columns` | | 8.0 | | |
| `columnar_batch::rank_before` | | 5.4 | | |
| `malloc` | 4.2 | 4.1 | 11.2 | 16.4 |
| `cfree` | 4.3 | 5.1 | 7.3 | 7.5 |
| `__libc_realloc` | 4.1 | 1.6 | 16.8 | 6.7 |
| `RawTable<(u64, u32)>::reserve` | | | 8.4 | |
| `RawVecInner::non_null::<u8>` | | | | 11.2 |

A blank cell is a frame outside that run's top 12. The byte compares of
dictionary interning (19% of partition at 4 GiB) and `span_bytes` leave
the 4 GiB top 12; what remains is mostly the value copies.

## Pre-registration outcome

Expectations written to `.gate-logs/expectation.txt` before the first run
of this section, with the task's from #3853 ("Pre-registration: the route's
regroup cuts"):

| Claim | Measured | Verdict |
|---|---|---|
| #3853: partition 5.84 to 3.0-4.0 at 4 GiB | 4.02-4.07, from a baseline of 4.73-5.18 | just above the band; not a miss (miss is above 4.5) |
| #3853: process CPU down 1.8-2.8 at 4 GiB | 0.66-1.08 profiled, 0.10-2.10 release | miss low |
| #3853: no change of output | equal in all ten runs | right |
| Baseline partition 5.8-6.6, CPU 33-34.5 at 4 GiB | 4.73-5.18, 30.98-31.38 | miss low: the baseline itself ran faster than the earlier files' |
| Final partition 3.3-4.3 at 4 GiB | 4.02-4.07 | right |
| Push, read back, append within 0.4 | 4 GiB: push and read back within 0.06, append +0.08 to +0.19 | right |
| Release CPU down 1.8-2.8 | 2.10 and 0.10 | one pair in, one out |
| 256 MiB partition 3.8-5.0, CPU down 1.5-2.5 | 5.11, CPU up 0.23 | miss |
| Groups and fragments unchanged | 6 / 7,500 and 87 / 108,750 | right |
| Fragment heap per row falls | rises 1,786 to 1,805 at 4 GiB, 2,669 to 2,667 at 256 MiB | wrong |
