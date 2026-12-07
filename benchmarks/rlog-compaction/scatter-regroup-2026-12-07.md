# What the scatter route's regroup cost is made of (issue #4976)

[scatter-route-2026-12-07.md](scatter-route-2026-12-07.md) measured the
scatter route (ADR-3853 S2) on one core at 39.69 us/record, of which the
regroup (spill partition and push, build read back, order and append) took
14.94 in the profiled run. This file changes one variable at a time on the
same fixture to find what that regroup cost is made of: the spill's group
memory, the bucket's attribute width, and which frames carry each stage. No
behaviour of the route changes; the knobs below only let the profile binary
set what the route derives.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 7R13, 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet executor shared with other sessions' builds |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Source | binaries built from commit fd827da148b7 (this task's knob and counter commit; a merge rewrites commit ids), copied to `.gate-logs/bin/rlog_compaction_profile-{release,profiling}-fd827da148b7` |
| Timing build | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile` |
| Profile build | `cd crates/ravel-bench && env -u RUSTFLAGS CARGO_BUILD_JOBS=4 cargo profile-build --bin rlog_compaction_profile`, run with `RAVEL_BENCH_PROFILE_SVG=<run>.svg RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`, 997 Hz |
| Store | in-memory `MemoryStore` behind a timing wrapper; scratch on the local disk under `.gate-logs/scratch/<run>`, a fresh directory per run, removed after it |
| Workers | one everywhere: `taskset -c 0`, 1 spill worker, 1 range worker, 1 encode task, each read back from the route's own events and checked by the binary |
| Load average | 1-minute load average read just before each run (the runner waits while it is above 8) and just after |

## Commands

```sh
B=.gate-logs/bin/rlog_compaction_profile-profiling-fd827da148b7   # or -release-
FX="--median-records 9400 --min-records 6000 --max-records 14000 \
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250"
S=.gate-logs/scratch/<run>        # fresh per run, removed after it
# scatter arm, one worker
taskset -c 0 $B $FX --inputs 600 --scratch-dir $S \
  --merge-resident-ceiling-bytes 4294967296 --level2-workers 1 \
  --scatter --scatter-scratch-need-percent 600 \
  --scatter-spill-workers 1 --scatter-encode-tasks 1 \
  [--scatter-group-memory-bytes N] [--fields N]
# two-level arm, one worker
taskset -c 0 $B $FX --inputs 600 --scratch-dir $S \
  --merge-resident-ceiling-bytes 4294967296 --level2-workers 1 \
  --level1-workers 1 [--fields N]
```

Seed 3819 (the default). At full width the bucket read back as 600 L0
objects, 1,250 streams and 5,979,022 records, the earlier file's bucket.

### Knobs and counters added for this file

- `CompactorConfig::rlog_scatter_group_memory_bytes`,
  `rlog_scatter_spill_workers` and `rlog_scatter_encode_tasks`
  (`crates/ravel-maintain/src/config.rs`), read in `RoutePlan::new`
  (`crates/ravel-maintain/src/rlog/scatter.rs`). Each is `None` by default,
  which derives the value as before; no `ravel-cli` flag sets them. The
  range workers already follow `level2_workers`.
- The spill event ("scatter spill wrote the unit's rows to scratch") now
  also carries the group memory, the summed input estimates and the largest
  group's estimate, the decoded, gathered and fragment heap and length
  sums, the peak bytes one group held, the pieces written, and rows and
  pieces per fragment (min, median, max)
  (`crates/ravel-maintain/src/rlog/scatter_spill.rs`). Heap figures are
  `heap_bytes()` (allocated capacity); length figures sum the same buffers'
  lengths.
- The binary's `--scatter-group-memory-bytes`, `--scatter-spill-workers`,
  `--scatter-encode-tasks` and `--fields N` (the first N of the 57
  attribute field specs; record counts and streams per object do not
  change), the spill shape per row, and the top 12 leaf frames of each
  scatter stage under `profiling`.

Stage figures are profile samples over records in, as us/record. Regroup is
partition + push + read back + order + append. "Rest" is the profiled total
less regroup and part build + encode (spill read, decode and gather; part
PUT; cut; samples not on a scatter stack).

## Pre-registration

Written to `.gate-logs/expectation.txt` before the first run:

```text
1 Baseline (256 MiB, 57 fields): regroup 14.9 +-1.5; total profiled 37 +-3;
  87 groups, 108,750 fragments, ~55 rows/fragment median; identity equal.
2 Group memory alone:
  1 GiB: ~22 groups, ~27,500 fragments, ~220 rows/fragment; regroup 10-12.
  4 GiB: ~6 groups, ~7,500 fragments, ~800 rows/fragment; regroup 7-9
     (partition stays 4-5: append_rows column work is per row; push and
     read back fall most).
  single group: only if gathered heap x rows fits; regroup 6-8.
  Part build+encode unchanged within +-1.
3 Width alone: --fields 30 at 256 MiB: regroup 8-10; --fields 10 at
  256 MiB: regroup 4-6.
4 Frames: partition is ColumnarBatchBuilder append / Vec growth / memcpy;
  push is extent encode + write syscalls + per-piece framing; read back is
  decode of pieces + memcpy.
5 Charge: the 3.9 KB per row is the ADR-0979 decode ceiling, neither heap
  in use nor reserved capacity. Gathered heap (capacity) 0.7-1.3 KB/row,
  gathered length 0.5-1.0 KB/row.
6 Two-level one worker: 70-95 us/record; ratio 0.42-0.55.
```

## 1. Baseline

Group memory derived (256 MiB), 57 attribute fields.

| Run | Build | Load before / after | Wall s | CPU us/record | Profiled total | partition | push | read back | order | append | Regroup | Part build + encode | Rest | Identity |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| base a | profiling | 1.00 / 3.03 | 238.0 | 38.26 | 38.25 | 6.18 | 4.57 | 2.51 | 0.03 | 1.37 | 14.67 | 15.64 | 7.94 | equal |
| base b | profiling | 1.74 / 2.17 | 228.4 | 36.69 | 36.70 | 5.43 | 4.40 | 2.50 | 0.01 | 1.33 | 13.68 | 15.40 | 7.62 | equal |
| base rel | release | 2.00 / 2.48 | 221.4 | 35.95 | | | | | | | | | | equal |

All three: 87 groups, 6.90 inputs per group, 108,750 fragments, rows per
fragment 7 / 55 / 95 (min / median / max), pieces per fragment 1 / 7 / 9,
scratch 3.275 x stored, peak tracked 3,480,292,674 bytes (the build's
writer; the spill's own peak 128,707,823). Identity: 19 segment keys,
segments blake3 `98f7cce8e05a577c2f09458ae712d5de01b10b6b6bc3a26df2ee1c1b1c7e8d1d`,
record blake3 `4aaeeca60062fbe20095d2bc2cfeb9717b706549aa5c652c78b0f4c0db7e52f3`,
both equal to the earlier file's. The regroup reproduces the earlier
14.94 within 1.3.

Spill shape per row (identical in all three runs): charge estimate 3,618
bytes, decoded heap 554, gathered heap 1,504, gathered length 1,090,
fragment heap 2,669, fragment length 1,976, scratch 468.

## 2. Group memory alone

57 attribute fields, profiling build. Only `--scatter-group-memory-bytes`
changes. 24 GiB (25,769,803,776) is above the bucket's summed estimate
(21,630,058,614 bytes), so the whole bucket is one group; the 256 MiB
run's peak group held (111,863,286 bytes for a 267,985,375-byte group
estimate) predicted about 9 GB held for it, which fit in the 25 GB the host
had available.

| Group memory | Load before / after | Wall s | CPU us/record | Profiled total | partition | push | read back | order | append | Regroup | Part build + encode | Rest | Identity |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 256 MiB (base a) | 1.00 / 3.03 | 238.0 | 38.26 | 38.25 | 6.18 | 4.57 | 2.51 | 0.03 | 1.37 | 14.67 | 15.64 | 7.94 | equal |
| 256 MiB (base b) | 1.74 / 2.17 | 228.4 | 36.69 | 36.70 | 5.43 | 4.40 | 2.50 | 0.01 | 1.33 | 13.68 | 15.40 | 7.62 | equal |
| 1 GiB | 1.27 / 3.16 | 202.4 | 33.79 | 33.78 | 4.76 | 3.72 | 2.76 | 0.01 | 1.10 | 12.35 | 14.47 | 6.96 | equal |
| 4 GiB | 2.99 / 3.77 | 197.8 | 33.08 | 33.08 | 5.84 | 3.00 | 2.67 | 0.01 | 0.73 | 12.25 | 14.06 | 6.76 | equal |
| 24 GiB (one group) | 3.70 / 4.40 | 207.6 | 34.72 | 34.71 | 7.57 | 2.53 | 2.39 | 0.01 | 0.51 | 13.02 | 14.74 | 6.96 | equal |

| Group memory | Groups | Inputs/group | Fragments | Rows/fragment min / median / max | Pieces/fragment min / median / max | Scratch / stored | Spill peak tracked | Build peak tracked |
|---|---|---|---|---|---|---|---|---|
| 256 MiB | 87 | 6.9 | 108,750 | 7 / 55 / 95 | 1 / 7 / 9 | 3.275 | 128,707,823 | 3,480,292,674 |
| 1 GiB | 21 | 28.6 | 26,250 | 87 / 232 / 296 | 12 / 28 / 32 | 2.704 | 462,310,241 | 3,480,292,674 |
| 4 GiB | 6 | 100 | 7,500 | 32 / 937 / 1,050 | 4 / 116 / 121 | 2.245 | 1,802,022,508 | 3,480,292,674 |
| 24 GiB | 1 | 600 | 1,250 | 4,540 / 4,782 / 5,023 | 572 / 588 / 597 | 1.508 | 9,007,858,212 | 3,480,292,674 |

Per row, by group memory (bytes): the charge estimate (3,618), decoded heap
(554), gathered heap (1,504) and gathered length (1,090) do not move with
group memory. Fragment heap falls 2,669 / 2,125 / 1,786 / 1,571 and
fragment length 1,976 / 1,564 / 1,292 / 1,088; scratch per row falls 468 /
386 / 321 / 215.

Group memory alone takes the regroup from 13.68-14.67 to 12.25 at 4 GiB,
about 1.4 to 2.4 us/record, and the whole process from 36.69-38.26 to
33.08. Push and append fall with fewer, larger fragments (push 4.5 to 3.0
at 4 GiB and 2.5 at one group; append 1.35 to 0.73 and 0.51). Partition
does not fall: it is 4.76 to 5.84 from 256 MiB to 4 GiB, inside the
baseline's own spread, and rises to 7.57 at one group, where the gathered
rows (9 GB) no longer stay in cache. Read back stays at 2.4 to 2.8. Part
build + encode moves 15.5 to 14.1, and the cut stage falls 1.8 to 0.9 with
fewer pieces. The best setting by both regroup and total is 4 GiB; 1 GiB is
within 0.1 of it on regroup.
