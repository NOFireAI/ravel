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

## 3. Width alone

`--fields` 57, 30 and 10 at 256 MiB and at 4 GiB (the best group memory
from 2), profiling build. Every width keeps 600 objects, 1,250 streams and
5,979,022 records; the read-back width equals the requested one in every
run. Stored input is 854,089,716 / 648,288,471 / 459,302,378 bytes at 57 /
30 / 10 fields. Width also lowers the decode-ceiling estimate per row, so at
a fixed group memory a narrower bucket packs more inputs into a group; the
group counts are in the second table.

| Fields | Group memory | Load before / after | Wall s | CPU us/record | Profiled total | partition | push | read back | order | append | Regroup | Part build + encode | Rest |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 57 | 256 MiB (base a) | 1.00 / 3.03 | 238.0 | 38.26 | 38.25 | 6.18 | 4.57 | 2.51 | 0.03 | 1.37 | 14.67 | 15.64 | 7.94 |
| 57 | 256 MiB (base b) | 1.74 / 2.17 | 228.4 | 36.69 | 36.70 | 5.43 | 4.40 | 2.50 | 0.01 | 1.33 | 13.68 | 15.40 | 7.62 |
| 30 | 256 MiB | 3.68 / 2.08 | 124.7 | 20.57 | 20.53 | 2.46 | 2.38 | 1.82 | 0.01 | 0.56 | 7.23 | 9.06 | 4.25 |
| 10 | 256 MiB | 1.91 / 1.30 | 59.1 | 9.89 | 9.89 | 0.81 | 1.03 | 0.76 | 0.01 | 0.21 | 2.81 | 4.82 | 2.26 |
| 57 | 4 GiB | 2.99 / 3.77 | 197.8 | 33.08 | 33.08 | 5.84 | 3.00 | 2.67 | 0.01 | 0.73 | 12.25 | 14.06 | 6.76 |
| 30 | 4 GiB | 1.27 / 1.35 | 109.6 | 18.33 | 18.33 | 2.34 | 1.68 | 1.38 | 0.03 | 0.35 | 5.78 | 8.59 | 3.95 |
| 10 | 4 GiB | 1.24 / 1.14 | 56.7 | 9.49 | 9.49 | 0.82 | 0.85 | 0.52 | 0.01 | 0.18 | 2.39 | 4.84 | 2.25 |

| Fields | Group memory | Groups | Fragments | Rows/fragment min / median / max | Pieces/fragment min / median / max | Scratch / stored | Spill peak tracked | Build peak tracked | Estimate / decoded heap / gathered heap / gathered length / fragment heap / scratch, bytes per row |
|---|---|---|---|---|---|---|---|---|---|
| 57 | 256 MiB | 87 | 108,750 | 7 / 55 / 95 | 1 / 7 / 9 | 3.275 | 128,707,823 | 3,480,292,674 | 3,618 / 554 / 1,504 / 1,090 / 2,669 / 468 |
| 30 | 256 MiB | 51 | 63,750 | 34 / 94 / 141 | 5 / 11 / 15 | 2.269 | 120,724,789 | 3,479,641,866 | 2,165 / 383 / 898 / 664 / 1,362 / 246 |
| 10 | 256 MiB | 24 | 30,000 | 40 / 204 / 259 | 6 / 25 / 28 | 1.472 | 131,500,792 | 3,477,798,280 | 1,029 / 251 / 479 / 362 / 600 / 113 |
| 57 | 4 GiB | 6 | 7,500 | 32 / 937 / 1,050 | 4 / 116 / 121 | 2.245 | 1,802,022,508 | 3,480,292,674 | 3,618 / 554 / 1,504 / 1,090 / 1,786 / 321 |
| 30 | 4 GiB | 4 | 5,000 | 13 / 1,565 / 1,741 | 2 / 192 / 203 | 1.576 | 1,794,181,608 | 3,479,641,866 | 2,165 / 383 / 898 / 664 / 1,004 / 171 |
| 10 | 4 GiB | 2 | 2,500 | 1,287 / 3,108 / 3,533 | 166 / 405 / 424 | 1.132 | 2,008,402,068 | 3,477,798,280 | 1,029 / 251 / 479 / 362 / 503 / 87 |

Identity, compared only within a width, with the one-worker two-level arm
(release build, `--level1-workers 1 --level2-workers 1`, run once per
width) as the reference for 30 and 10 fields and the earlier file for 57:

| Fields | Two-level arm load before / after | Two-level wall s | Two-level CPU us/record | Keys | Segments blake3 | Record blake3 | Scatter runs equal |
|---|---|---|---|---|---|---|---|
| 57 | (earlier file) | | | 19 | `98f7cce8e05a577c...` | `4aaeeca60062fbe2...` | base a, base b, base rel, 1 GiB, 4 GiB, 24 GiB |
| 30 | 0.96 / 1.38 | 262.3 | 43.86 | 12 | `3e85cdcf46070b6d...` | `1ffe99301dae11a8...` | 256 MiB, 4 GiB |
| 10 | 1.27 / 1.07 | 126.3 | 21.13 | 7 | `45c34f4df7e94a28...` | `b3024957174a71cc...` | 256 MiB, 4 GiB |

Width moves the regroup far more than group memory does. At 256 MiB it
goes 13.68-14.67 / 7.23 / 2.81 at 57 / 30 / 10 fields; at 4 GiB 12.25 /
5.78 / 2.39. Per field, the regroup at 256 MiB is about 0.25 us/record at
57 fields, 0.24 at 30 and 0.28 at 10: it scales with the attribute column
count, not with rows. Partition, the stage group memory left untouched,
falls 5.4-6.2 / 2.5 / 0.8. Part build + encode scales the same way (15.5 /
9.1 / 4.8), so the regroup's share of the profiled total only drifts from
0.37-0.38 at 57 fields to 0.25-0.28 at 10.

## 4. Frames of partition, push and read back

Top 12 exclusive (leaf) frames of each stage, 57 fields, as a share of the
stage's own samples, from base a (256 MiB) and the 4 GiB run. Frame names
are as the profiler resolved them; libc frames are sampled
(`RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`).

### Partition (`scatter_spill::partition_group`)

| # | 256 MiB (6.18 us/record) | % | 4 GiB (5.84 us/record) | % |
|---|---|---|---|---|
| 1 | `core::ptr::copy_nonoverlapping::<u8>` | 26.7 | `core::ptr::copy_nonoverlapping::<u8>` | 28.7 |
| 2 | `__libc_realloc` | 15.0 | `<u8 as SlicePartialEq<u8>>::equal_same_length` | 18.4 |
| 3 | `columnar_batch::copy_column` | 11.4 | `columnar_batch::span_bytes` | 15.3 |
| 4 | `malloc` | 10.9 | `ColumnarBatchBuilder::copy_columns` | 10.8 |
| 5 | `cfree` | 6.9 | `columnar_batch::copy_column` | 3.9 |
| 6 | `<u8 as SlicePartialEq<u8>>::equal_same_length` | 6.1 | `__libc_realloc` | 3.8 |
| 7 | `hashbrown RawTable<(u64, u32)>::insert_no_grow` | 5.5 | `cfree` | 3.8 |
| 8 | `columnar_batch::span_bytes` | 2.9 | `Option<Vec<u64>>::as_ref` | 3.3 |
| 9 | `ColumnarBatchBuilder::dest_stream` | 2.8 | `malloc` | 3.2 |
| 10 | `VarBytes::extend_from` | 1.2 | `DynCells::extend_from` | 1.4 |
| 11 | `DynCells::extend_from` | 1.0 | `VarBytes::extend_from` | 1.0 |
| 12 | `Option<&u8>::copied` | 0.6 | `Bitmap::append_bits` | 1.0 |

- `copy_nonoverlapping`: the value bytes each cell range moves into the
  fragment's builder (`DynCells::extend_from` in `copy_column`); a fixed
  per-byte cost, 27-29% at both sizes.
- `realloc`, `malloc`, `cfree`: growing and freeing each fragment builder's
  per-column buffers. 33% of partition at 256 MiB (108,750 fragments x up
  to 57 columns), 11% at 4 GiB (7,500 fragments). This is what group memory
  removes.
- `equal_same_length`, `RawTable<(u64, u32)>::insert_no_grow`: dictionary
  interning in `DestDict::intern` (a hash-to-id map, then a byte compare of
  the candidate against the stored distinct value); each fragment starts an
  empty dictionary per column, so at 256 MiB inserts show and at 4 GiB the
  compares on hits do. `dest_stream` compares the stream attribute blob the
  same way once per stream and source.
- `span_bytes`, `copy_column`, `copy_columns`, `Option<Vec<u64>>::as_ref`:
  per-column, per-run bookkeeping (offset lookups, dictionary hash slices).
  Together 14% at 256 MiB and 33% at 4 GiB, though the work per row is the
  same; that reads as cache misses on the larger gathered set (an
  inference from the frame shares, not a counter). Partition CPU does not
  fall overall.

### Push (`ExtentWriter::push_pieces`)

| # | 256 MiB (4.57 us/record) | % | 4 GiB (3.00 us/record) | % |
|---|---|---|---|---|
| 1 | `ZSTD_compressBlock_fast_noDict_generic` | 30.0 | `ZSTD_compressBlock_fast_noDict_generic` | 24.8 |
| 2 | `ZSTD_storeSeqOnly` | 14.5 | `MEM_read32` | 8.0 |
| 3 | `FSE_encodeSymbol` | 6.0 | `ZSTD_count` | 7.9 |
| 4 | `HUF_addBits` | 5.2 | `BIT_getLowerBits` | 7.2 |
| 5 | `HIST_count_parallel_wksp` | 4.8 | `core::str::validations::run_utf8_validation` | 5.9 |
| 6 | `core::ptr::copy_nonoverlapping::<u8>` | 4.3 | `HUF_addBits` | 5.8 |
| 7 | `core::str::converts::from_utf8` | 3.4 | `HIST_count_parallel_wksp` | 4.7 |
| 8 | `<u8 as SlicePartialEq<u8>>::equal_same_length` | 3.3 | `Range<usize>::spec_next` | 4.2 |
| 9 | `BIT_getLowerBits` | 3.2 | `core::ptr::copy_nonoverlapping::<u8>` | 4.0 |
| 10 | `ZSTD_LLcode` | 2.0 | `Bitmap::get` | 3.1 |
| 11 | `rlog_scratch_extent::put_bitmap` | 1.8 | `Vec<u8>::push_mut` | 2.6 |
| 12 | `core::str::validations::run_utf8_validation` | 1.7 | `<u8 as SlicePartialEq<u8>>::equal_same_length` | 2.4 |

- The `ZSTD_*`, `FSE_*`, `HUF_*`, `HIST_*`, `BIT_*` and `MEM_read32` frames:
  zstd compressing each extent piece, 66% of push at 256 MiB and 58% at
  4 GiB (top-12 frames only). Push falls 4.57 to 3.00 with fewer, larger
  pieces; `ZSTD_storeSeqOnly` and `FSE_encodeSymbol` (20% at 256 MiB)
  leave the top 12 at 4 GiB.
- `from_utf8` and `run_utf8_validation`: UTF-8 checks on string cells
  while serialising them, 5-6%.
- `put_bitmap`, `Bitmap::get`, `Range::spec_next`, `Vec<u8>::push_mut`:
  the extent encoder's per-cell validity and value framing.

### Read back (`load_window`, `ExtentReader`)

| # | 256 MiB (2.51 us/record) | % | 4 GiB (2.67 us/record) | % |
|---|---|---|---|---|
| 1 | `rustix syscall4_readonly` | 10.3 | `malloc` | 16.6 |
| 2 | `malloc` | 10.2 | `_mm_storeu_si128` | 13.9 |
| 3 | `ZSTD_updateFseStateWithDInfo` | 5.5 | `calloc` | 8.5 |
| 4 | `_mm_storeu_si128` | 5.5 | `rlog_scratch_extent::Dec::bitmap` | 7.9 |
| 5 | `core::str::validations::run_utf8_validation` | 5.4 | `core::str::converts::from_utf8` | 6.9 |
| 6 | `ZSTD_decodeSequence` | 5.3 | `core::ptr::copy_nonoverlapping::<u8>` | 5.6 |
| 7 | `filter_map_fold` over `rlog_scratch_extent::RangeDirectory` | 5.3 | `rlog_scratch_extent::Dec::uvar` | 5.0 |
| 8 | `pread` | 4.2 | `<u8 as SlicePartialEq<u8>>::equal_same_length` | 3.5 |
| 9 | `rlog_scratch_extent::Dec::uvar` | 3.0 | `core::ptr::read::<usize>` | 3.0 |
| 10 | `core::ptr::copy_nonoverlapping::<u8>` | 2.9 | `Range<usize>::spec_next` | 2.7 |
| 11 | `[u8]::index_mut` | 2.7 | `core::ptr::write::<u32>` | 2.1 |
| 12 | `rlog_scratch_extent::Dec::bitmap` | 2.6 | `ColumnarLogBatch::check` closure | 2.1 |

- `syscall4_readonly`, `pread`: reading pieces from the scratch file, 14.5%
  at 256 MiB with 7 pieces per fragment per window; they leave the top 12
  at 4 GiB.
- `ZSTD_updateFseStateWithDInfo`, `ZSTD_decodeSequence`: decompressing
  pieces, 11% at 256 MiB.
- `filter_map_fold` over `RangeDirectory`: scanning the extent's range
  directory for the pieces a window needs, 5.3% at 256 MiB, gone at 4 GiB.
- `malloc`, `calloc`, `_mm_storeu_si128`: allocating and zero-filling the
  decoded piece buffers, 16% at 256 MiB and 39% at 4 GiB, where pieces are
  larger.
- `Dec::bitmap`, `Dec::uvar`, `from_utf8`, `run_utf8_validation`,
  `ColumnarLogBatch::check`: decoding validity bitmaps and varints, and
  re-validating UTF-8 and the batch on the way back in: 11% at 256 MiB,
  22% at 4 GiB. Push already ran UTF-8 checks on the same cells.

Read back does not fall with group memory (2.51 to 2.67): fewer syscalls
and directory scans are paid back in larger allocations.

## 5. The charge

The 3.9 KB per row is the group share divided by the rows a group holds:
268,435,456 / (5,979,022 / 87) = 3,906 bytes. It is neither heap in use
nor reserved capacity. The spill cuts groups by a price computed before
anything is decoded, the ADR-0979 decode ceiling of every block of the
input, summed (`crates/ravel-maintain/src/rlog/scatter_spill.rs`,
`plan_input`):

```rust
estimate = estimate.saturating_add(block_decode_ceiling_bytes(&catalog.pricing, block)?);
```

and `plan_groups(&estimates, params.group_memory_bytes)` closes a group
before the input that would take the summed estimate past the share.
`block_decode_ceiling_bytes` (`crates/ravel-maintain/src/rlog.rs`) is

```rust
Ok(cells                      // 16 B x rows x total columns
    .saturating_add(string_bytes)   // the block's string pages, uncompressed
    .saturating_add(string_slots)   // 40 B x rows x string columns
    .saturating_add(slot_spines))   // 48 B x total columns x 5 x 2
```

an upper bound on what decoding the block can allocate, sized for the
cursor merge. Summed over the bucket it is 21,630,058,614 bytes, 3,618 per
row; groups fill to 93% of the share, hence 3,906 per row of share.

What the spill actually holds, per row, from the new counters (identical
at every group memory, 57 fields):

| Figure | Bytes per row | Over the estimate |
|---|---|---|
| Decode-ceiling estimate (the charge the groups are cut by) | 3,618 | 1.00 |
| Gathered blocks, allocated capacity (`GatheredBlock::heap_bytes`, what `SpillCharges::held` is charged) | 1,504 | 0.42 |
| Gathered blocks, length (the same buffers' lengths) | 1,090 | 0.30 |
| Decoded view heap estimate (`heap_estimate`, charged in place of the block's ceiling while it decodes) | 554 | 0.15 |
| Fragment batches, allocated capacity (charged around `push_pieces`) | 2,669 at 256 MiB, 1,571 at one group | |

The peak one group held matches: 111,863,286 bytes for a group estimated
at 267,985,375 (0.42) at 256 MiB, and 1,785,752,734 of 4,294,537,055
(0.42) at 4 GiB. Reserved but unused capacity is 1,504 - 1,090 = 414 bytes
per row, 11% of the charge. Nothing is counted twice in the group cut: the
estimate prices the group, and the held charge is the gathered capacity,
which replaces it once the blocks are decoded. The estimate scales with the
column count: 3,618 / 2,165 / 1,029 bytes per row at 57 / 30 / 10 fields,
about 55 bytes per attribute field per row.

So a 256 MiB group really holds about 112 MB of gathered rows. A share
priced by gathered capacity instead of the decode ceiling would give 2.4x
fewer groups at the same memory (about 36 instead of 87), which falls
between the 256 MiB and 1 GiB arms of measurement 2; the 1 GiB arm (21
groups) removed 1.3 to 2.3 us/record of regroup.

## 6. Two-level arm, one worker

57 attribute fields, release build, `--level1-workers 1 --level2-workers
1`, twice. The scatter figure it is compared with is base rel (release
build, 256 MiB, 35.95 us/record).

| Run | Load before / after | Wall s | CPU us/record | Level 1 | Level 2 | Peak tracked | Identity | Scatter / two-level |
|---|---|---|---|---|---|---|---|---|
| two a | 0.18 / 1.33 | 464.8 | 77.73 | 40.08 | 37.46 | 2,320,373,988 | equal | 0.462 |
| two b | 0.87 / 1.20 | 462.5 | 77.35 | 39.83 | 37.33 | 2,320,373,988 | equal | 0.465 |

The two runs agree within 0.4 us/record. Against the profiled scatter runs
(36.69-38.26) the ratio is 0.47-0.49; against the 4 GiB scatter run
(33.08, profiled) it is 0.43.

## Pre-registration outcome

The figures from #3853:

| Claim | Measured | Verdict |
|---|---|---|
| 4 GiB takes the regroup to 6 or less | 12.25 | wrong: 4 GiB removes 1.4-2.4, not 8 |
| Width 10 takes it to 5 or less at 256 MiB | 2.81 | right |
| The charge is mostly reserved capacity | reserved but unused capacity is 414 bytes per row, 11% of the 3,618-byte charge | wrong: the charge is the decode ceiling, an upper bound priced before decoding |
| Heap in use is under 1 KB per row | gathered length 1,090 bytes per row at 57 fields (664 at 30, 362 at 10) | wrong at the profile's width; right at 30 and 10 fields |
| Two-level arm 75-95, ratio 0.42-0.53 | 77.35-77.73, ratio 0.46 | right |

This file's own expectations: baseline regroup 14.9 +-1.5, total 37 +-3,
the group and fragment counts, the decode-ceiling charge and the two-level
band and ratio held. The 1 GiB (10-12, got 12.35), 4 GiB (7-9, got 12.25)
and single-group (6-8, got 13.02) regroup bands missed high: partition was
expected to stay at 4-5 and to be the floor, and it is 5.8 at 4 GiB and 7.6
at one group. The width bands missed low (30 fields 8-10, got 7.23; 10
fields 4-6, got 2.81). Gathered heap (0.7-1.3 KB, got 1,504 bytes) and
length (0.5-1.0 KB, got 1,090) missed high. The frame guesses missed zstd
as the bulk of push and allocation and zero-fill as the bulk of read back
at 4 GiB; write syscalls are not in push's top 12.

## What carries the regroup cost

Group size removes 1.4 to 2.4 us/record from the 13.7-14.7 this file
measured at 256 MiB (the earlier file's 14.9 is within that spread),
taking the regroup to 12.25 at 4 GiB, the best setting; 1 GiB gets 12.35
and one group 13.02. What falls is push (4.5 to 3.0) and append (1.35 to
0.73), the costs paid per fragment. Partition and read back do not fall.

Width removes far more: at 256 MiB, 30 fields remove about half (to 7.23)
and 10 fields about 80% (to 2.81); at 4 GiB, 12.25 / 5.78 / 2.39. The
regroup is about 0.25 us/record per attribute field at every width, so
it is per-cell work, and width is a property of the data, not a knob.

At 4 GiB and 57 fields, 12.25 remains:

- partition 5.84: value-byte copies 29% (about 1.7), dictionary interning
  compares 18% (about 1.1), per-column, per-run bookkeeping
  (`span_bytes`, `copy_columns`, `copy_column`, `Option::as_ref`) 33%
  (about 1.9), allocation 11% (about 0.6);
- push 3.00: zstd compressing scratch pieces 58% (about 1.7), UTF-8 checks
  6%;
- read back 2.67: allocating and zero-filling piece buffers 39% (about
  1.0), bitmap and varint decoding with UTF-8 and batch re-validation 22%
  (about 0.6), of which the re-validation (`from_utf8`,
  `ColumnarLogBatch::check`) is 9% (about 0.24);
- append 0.73, order 0.01.

What to change, in order:

1. Size the spill's groups by what they hold, not by the decode ceiling.
   Groups priced at 3,618 bytes per row hold 1,504, so a 256 MiB share
   holds 112 MB. Measured saving: 1.3-2.3 us/record of regroup at 1 GiB
   and 1.4-2.4 at 4 GiB, 3.6-5.2 us/record of process CPU at 4 GiB
   (36.69-38.26 to 33.08), for a spill peak of 462 MB (1 GiB) or 1.8 GB
   (4 GiB) instead of 129 MB. Pricing by gathered capacity at the same
   256 MiB share lands between the 256 MiB and 1 GiB arms.
2. Partition's per-cell work: stop re-interning dictionary values per
   fragment and cut the per-column, per-run bookkeeping. The frames bound
   this at about 3.0 us/record at 4 GiB (interning 1.1, bookkeeping 1.9);
   no measurement here shows how much of that bound a change recovers.
3. The scratch round trip: a cheaper zstd setting (or none) for scratch
   pieces, and reused, non-zeroed read-back buffers without the second
   UTF-8 and batch validation. The frames bound this at about 2.9
   us/record at 4 GiB (zstd 1.7, read-back allocation 1.0, re-validation
   0.24); compression level trades against scratch bytes (2.245 x stored at
   4 GiB), which this file did not measure.

Not measured: the multi-worker scatter route with these knobs (one worker
was the task), and any change to the route itself.
