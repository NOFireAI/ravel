# Which commit moved the scatter fixture's L1 bytes (issue #3853)

The synthetic scatter fixture of `scatter-scratch-2026-12-07.md` (600
inputs, 5,979,022 records, 57 attribute fields, 4 GiB group memory, one
worker) published 19 L1 parts and 813,975,271 L1 bytes on 2026-12-09 and
19 parts and 813,978,521 bytes on 2026-12-10, 3,250 bytes more. The
writer rewrite 0718925da (`RlogWriter::push_runs`) landed between the two.
This file finds what moved the bytes.

## Verdict

**No commit moved them. The host did.** Every commit measured, from the
2026-12-07 baseline commit 1de2ac2f4 through the dispatched HEAD
8b81e0573, publishes the same 813,978,521 bytes on this host without the
target flag, on every route measured at that commit (Results). The fixture takes its L1 part
memory target from the host's `MemTotal` (no flag sets it in the
Commands), and that target is 4,608 bytes smaller on this host than on
the host the 2026-12-07 and 2026-12-09 runs stamp. Forcing the older
host's target with `--l1-part-memory-target-bytes 1160184320` reproduces
the 2026-12-09 figure, 813,975,271 bytes, and the 2026-12-07 identity
(segments blake3 `98f7cce8...`, record blake3 `4aaeeca6...`) at HEAD and
at 0eee6ef66. At the smaller target most parts hold one or two records
fewer, so the cut points move; the records in and out are the same
5,979,022.

The drift is not a writer defect and not an encoding change: the writer
rewrite 0718925da, the merge heap 6e02efc78 and the constant-set staging
44c77e5c6 leave the scatter route's output byte-identical on both inputs
(0eee6ef66 against 8b81e0573, below).

## Commands

Binaries: the profile build of the Stamp section of
`scatter-scratch-2026-12-07.md`, built at each commit in place on one
shared target directory and copied to `.gate-logs/bin-<commit>`:

```sh
cd crates/ravel-bench && env -u RUSTFLAGS CARGO_BUILD_JOBS=4 \
  cargo profile-build --bin rlog_compaction_profile
```

Synthetic fixture, scatter route (the Commands of
`scatter-scratch-2026-12-07.md` at 4 GiB, the flags of its 2026-12-10
fix round); `S` is a fresh directory per run, removed after it:

```sh
FX="--median-records 9400 --min-records 6000 --max-records 14000 \
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250"
taskset -c <cpu> $B $FX --inputs 600 --scratch-dir $S \
  --merge-resident-ceiling-bytes 4294967296 --level2-workers 1 \
  --scatter --scatter-scratch-need-percent 600 \
  --scatter-spill-workers 1 --scatter-encode-tasks 1 \
  --scatter-group-memory-bytes 4294967296
```

Synthetic fixture without the route: the same with the five `--scatter*`
flags removed. Target override arms: the same with
`--l1-part-memory-target-bytes 1160184320` (the older host's derived
target) or `1160179712` (this host's, as a control) appended.

Real L0 objects: the 30 objects of ref `scratch/3853-m0-l0`, read with
`git archive` into `/tmp/m0-bisect`, outside the checkout, as
`run-census-2026-12-10.md` describes. Scatter route with the COMMON flags
of that file (arm A); the run without the route drops `--scratch-dir`,
the resident ceiling and the scatter flags, since a 128 MiB ceiling
refuses the two-level merge for these 30 inputs (`TwoLevelUnsupported`,
`GroupSize`) and the default ceiling plans a single-level merge:

```sh
L0="--l0-dir /tmp/m0-bisect/bench-data/3853-m0-l0"
taskset -c <cpu> $B $L0 --scratch-dir $S --merge-resident-ceiling-bytes 134217728 \
  --l1-part-memory-target-bytes 16777216 --geometry-floor-decoded-rows 0 \
  --level2-workers 1 --scatter --scatter-scratch-need-percent 600 \
  --scatter-spill-workers 1 --scatter-encode-tasks 1
taskset -c <cpu> $B $L0 --l1-part-memory-target-bytes 16777216
```

Up to four runs at once, each on its own vCPU (2, 4, 6, 7).

## Results

Route is the binary's `run.route`. 7756894b0's binary prints neither a
route nor an output identity; its run is the two-level merge by its
flags (no `--scatter` flag exists there). Identity is `run.output_identity`,
first 16 hex digits. Target is the RLOG L1 part memory target in bytes
(`run.config.rlog_l1_part_memory_target_bytes`); derived is this host's
1,160,179,712. Runs is the number of runs of that row; every repeat
matched in every column.

### Synthetic fixture

Every row: 600 L0 objects, 854,089,716 L0 bytes, 19 L1 parts,
5,979,022 records in and out, no check failures.

| Commit | Route | Target | Runs | L1 bytes | Segments blake3 | Record blake3 |
|---|---|---|---|---|---|---|
| 1de2ac2f4 (side branch, 2026-12-07 baseline) | scatter | derived | 2 | 813,978,521 | `86719cdc9c856114` | `78b059b73aa78b9e` |
| 1de2ac2f4 (side branch) | two_level | derived | 1 | 813,978,521 | `86719cdc9c856114` | `78b059b73aa78b9e` |
| 7756894b0 | two-level (not printed) | derived | 2 | 813,978,521 | not printed | not printed |
| 0eee6ef66 | scatter | derived | 2 | 813,978,521 | `86719cdc9c856114` | `78b059b73aa78b9e` |
| 0eee6ef66 | two_level | derived | 1 | 813,978,521 | `86719cdc9c856114` | `78b059b73aa78b9e` |
| 0eee6ef66 | scatter | 1,160,184,320 | 1 | **813,975,271** | `98f7cce8e05a577c` | `4aaeeca60062fbe2` |
| 8b81e0573 (HEAD) | scatter | derived | 2 | 813,978,521 | `86719cdc9c856114` | `78b059b73aa78b9e` |
| 8b81e0573 (HEAD) | scatter | 1,160,179,712 | 1 | 813,978,521 | `86719cdc9c856114` | `78b059b73aa78b9e` |
| 8b81e0573 (HEAD) | scatter | 1,160,184,320 | 2 | **813,975,271** | `98f7cce8e05a577c` | `4aaeeca60062fbe2` |
| 8b81e0573 (HEAD) | two_level | 1,160,184,320 | 1 | **813,975,271** | `98f7cce8e05a577c` | `4aaeeca60062fbe2` |

The full hashes: `86719cdc...` is
`86719cdc9c856114a9b495203e6fdf3585e1439609821898a80b308f0bcf1de3` with
record `78b059b73aa78b9e37a13ee47b4fbab44198c18ef860e34a54a6758004560b01`,
the identity the 2026-12-10 fix round printed; `98f7cce8...` is
`98f7cce8e05a577c2f09458ae712d5de01b10b6b6bc3a26df2ee1c1b1c7e8d1d` with
record `4aaeeca60062fbe20095d2bc2cfeb9717b706549aa5c652c78b0f4c0db7e52f3`,
the identity of the Identity section of `scatter-scratch-2026-12-07.md`.

### Real L0 objects

Every row: 30 L0 objects, 23,509,875 L0 bytes (the files' own bytes; the
binary prints no other input identity), 70 L1 parts, 21,571,913 L1 bytes,
337,100 records in and out, no check failures. The target is the explicit
16 MiB of the command.

| Commit | Route | Runs | Segments blake3 | Record blake3 |
|---|---|---|---|---|
| 0eee6ef66 | scatter | 2 | `5b8751c096bd9219` | `310cd39c6e9d0fae` |
| 0eee6ef66 | single_level | 1 | `5b8751c096bd9219` | `310cd39c6e9d0fae` |
| 8b81e0573 (HEAD) | scatter | 2 | `5b8751c096bd9219` | `310cd39c6e9d0fae` |
| 8b81e0573 (HEAD) | single_level | 1 | `5b8751c096bd9219` | `310cd39c6e9d0fae` |

These are the L1 bytes and part count arm A of `run-census-2026-12-10.md`
reported for the same objects and flags.

## Flip point

There is no flip between commits. 0eee6ef66 and 8b81e0573 publish
byte-identical objects on the scatter route on both inputs, on the
single-level merge on the real objects, and at the override target on
the synthetic fixture. The synthetic fixture's two-level merge ran at
0eee6ef66 at the derived target and at HEAD at the override target only,
so that route is not compared between the two at one target. The bisect
stopped there. The range 0eee6ef66..8b81e0573 holds 15 commits, and only
its two ends were built: the 14 between them were not, among them
58da6aa13 (a tokenizer and `has_word` change), 0718925da (the writer
rewrite, whose parent is 89531ffd2, not 0eee6ef66), 6e02efc78, 44c77e5c6,
and seven later commits to the run batch builder, the run gather and the
scatter scratch (712895a56, 3b53d1b06, afbe5950c, c14a4a0f3, a8562e58b,
ac6415658, 64361e76a). That reading assumes no commit in the range changed
the output and a later one changed it back; the HEAD runs exclude only a
net change over the whole range.
The fixture's bytes are also the same at 7756894b0 (two-level merge) and
at the side-branch commit 1de2ac2f4 that the 2026-12-07 baseline used.
The merge base of that side branch with main, 4e5a75285, was built but
not run.

The figures flip with the part memory target alone: 1,160,184,320 gives
813,975,271 and 1,160,179,712 gives 813,978,521, on the same binary
(HEAD and 0eee6ef66) and the same route.

## Cause

The profile binary sizes the target from the host when no
`--l1-part-memory-target-bytes` is given
(`crates/ravel-bench/src/bin/rlog_compaction_profile.rs:2465-2478`):
`detect_host_memory_total_bytes` reads `MemTotal` from `/proc/meminfo`
(`crates/ravel-maintain/src/config.rs:1543`), `host_memory_budget_bytes`
(`config.rs:1228`) takes off the 2 GiB overhead reserve (`config.rs:1188`),
`merge_memory_budget_bytes` (`config.rs:1257`) the 20 GiB merge cursor
budget (`config.rs:1730`), and `derive_l1_part_memory_target` divides by 8
(`config.rs:1340`). `ResolvedL1PartMemoryTarget::apply_to`
(`config.rs:1451`) sets the RLOG memory target and the RLOG stored-size
cap to it, which is what the flag sets too (`rlog_compaction_profile.rs:2479`).

| `MemTotal` (kB) | Budget after the reserve and the cursor budget | Target |
|---|---|---|
| 32,132,612 | 9,281,474,560 | 1,160,184,320 |
| 32,132,576 | 9,281,437,696 | 1,160,179,712 |

32,132,612 kB is the `MemTotal` the Stamp of `scatter-scratch-2026-12-07.md`
records, at kernel 7.0.0-1011-aws, and the 2026-12-09 fix round ran on
that Stamp's host. 32,132,576 kB is what this host reads now, at kernel
7.0.0-1014-aws, the kernel the 2026-12-10 fix round names. Every run here
recorded `mem_total_kib` 32,132,576 and, without the flag, target
1,160,179,712.

What the 4,608-byte smaller target does to the parts was measured with a
temporary line in HEAD's profile binary that printed each part's
`sample_count` and `object_size` from the compaction record (reverted,
not committed), on the scatter route:

| Part | Records at 1,160,184,320 | Records at 1,160,179,712 | Bytes at 1,160,184,320 | Bytes at 1,160,179,712 | Byte change |
|---|---|---|---|---|---|
| 0 | 334,074 | 334,073 | 45,732,988 | 45,732,960 | -28 |
| 1 | 333,948 | 333,947 | 44,900,014 | 44,900,442 | +428 |
| 2 | 333,918 | 333,917 | 45,200,499 | 45,193,944 | -6,555 |
| 3 | 334,071 | 334,070 | 45,084,257 | 45,090,408 | +6,151 |
| 4 | 333,951 | 333,950 | 45,569,930 | 45,561,339 | -8,591 |
| 5 | 334,044 | 334,043 | 45,096,271 | 45,096,787 | +516 |
| 6 | 333,942 | 333,941 | 45,474,712 | 45,485,890 | +11,178 |
| 7 | 164,374 | 164,381 | 23,183,476 | 23,181,522 | -1,954 |
| 8 | 333,958 | 333,957 | 45,284,310 | 45,284,223 | -87 |
| 9 | 334,032 | 334,030 | 45,403,458 | 45,399,409 | -4,049 |
| 10 | 333,966 | 333,965 | 45,622,388 | 45,624,994 | +2,606 |
| 11 | 333,978 | 333,976 | 45,390,473 | 45,394,903 | +4,430 |
| 12 | 334,122 | 334,120 | 45,804,256 | 45,808,560 | +4,304 |
| 13 | 334,103 | 334,101 | 45,544,222 | 45,539,589 | -4,633 |
| 14 | 334,025 | 334,024 | 45,095,837 | 45,097,796 | +1,959 |
| 15 | 163,103 | 163,114 | 22,020,027 | 22,023,695 | +3,668 |
| 16 | 333,894 | 333,893 | 45,714,760 | 45,714,659 | -101 |
| 17 | 333,984 | 333,983 | 45,783,348 | 45,774,978 | -8,370 |
| 18 | 307,535 | 307,537 | 42,070,045 | 42,072,423 | +2,378 |
| Total | 5,979,022 | 5,979,022 | 813,975,271 | 813,978,521 | +3,250 |

Parts are in compaction-record order. At the smaller target parts 0 to
6, 8 to 14, 16 and 17 each hold one or two records fewer, so their cut
points move earlier by 1 to 11 rows, every part holds a different row
set, and all 19 differ in bytes. Parts 7, 15 and 18 end at the same row at
both targets (rows 2,502,322, 5,003,609 and 5,979,022, which fits the
level-2 ranges of `rlog_range_records` 2,500,000 ending there; that
reading is inferred, the binary does not print range ends) and hold the
rows the parts before them gave up: 7, 11 and 2 more.

## Not done, and why

- **Section-level comparison of the first differing part.** The method
  asks for it when the output flips between two commits. No commit flips
  it, and the parts at the two targets hold different rows, so a section
  diff would compare different data, not two encodings of the same data.
- **Decode-equality and `has_word` / attribute probes between
  0718925da's parent and 0718925da, or around 44c77e5c6.** Those decide a
  flip at either commit; there is none. 0eee6ef66 and HEAD publish the
  same bytes on both inputs, which is a stronger result than equal
  decodes on a sample.
- **The 2026-12-09 binary itself.** It was built from a side-branch
  commit with an uncommitted environment switch and is not reproducible
  here. Its figure is reproduced at 0eee6ef66 and HEAD through the target
  flag instead.

## Measured and inferred

Measured: every figure in the tables, from 23 runs, all exiting 0 with no
check failures: the 21 the Runs columns count and the two runs of the
per-part print binary, whose L1 bytes and hashes equal their target's rows
in the fixture table. Two earlier real-L0 runs without the route, with the
128 MiB ceiling, were refused as Commands describes and are not counted; that every repeat at a commit matched in L1 bytes and
both hashes; this host's `MemTotal` and derived target; the per-part
records and bytes at both targets.

Inferred, not measured here:

- That the 2026-12-07 and 2026-12-09 runs used the target 1,160,184,320.
  Their files record `MemTotal` 32,132,612 kB (the Stamp), not the
  target, and the formula above gives that target from it. The 2026-12-09
  runs' L1 bytes and the 2026-12-07 runs' identity are what that target
  produces here, which supports it.
- That the 2026-12-10 runs used 1,160,179,712. That fix round names kernel
  7.0.0-1014-aws but records no `MemTotal`; its bytes and identity are
  what this host's target produces.
- That the kernel change is what lowered `MemTotal` by 36 kB. Only the two
  pairs of (kernel, `MemTotal`) are known: the stamps' and this host's.

Consequence for later measurements on this fixture: any run without
`--l1-part-memory-target-bytes` publishes host-dependent bytes, so an
output identity compared across hosts or kernels needs the flag (for
example `--l1-part-memory-target-bytes 1160184320`, which reproduces the
2026-12-07 identity).

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), `MemTotal` 32,132,576 kB, kernel 7.0.0-1014-aws; fleet executor |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Build parallelism | `CARGO_BUILD_JOBS=4` |
| Binaries | profile build (Commands) at 1de2ac2f4, 7756894b0, 0eee6ef66 and 8b81e0573; 4e5a75285 built, not run; one more HEAD build with the temporary per-part print, used only for the per-part table |
| Store | in-memory `MemoryStore` behind the binary's timing wrapper; scratch under `.gate-logs/scratch/<commit>-<arm>-<rep>`, fresh per run and removed after it |
| Workers | one spill worker, one range worker, one encode task, each run pinned with `taskset -c` |
