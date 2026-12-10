# A cheaper scratch round trip for the scatter route (issue #4976)

[scatter-regroup-2026-12-07.md](scatter-regroup-2026-12-07.md) split the
scatter route's regroup and found the scratch round trip, the spill's push
into scratch extents (`ExtentWriter::push_pieces`) and the build's read
back (`ExtentReader::read_entries`), at 5.67 us/record of the 4 GiB run.
This file changes the scratch extent's codec and read path one step at a
time on the same fixture. The route's output must not change by one byte.

## Result

| Figure | Baseline | After | Change | Target (#4976) | Verdict |
|---|---|---|---|---|---|
| Push + read back, 4 GiB (profile build) | 5.73 | 4.17 | -1.56 | 3.0-4.0 | above the band by 0.17, under the 4.5 miss line |
| Push + read back, 256 MiB (profile build) | 7.40 | 6.12 | -1.28 | 4.4-5.4 (pre-registered) | above the band by 0.72; no miss line was registered at this size |
| Process CPU, 4 GiB (release build) | 37.30 | 35.39 | -1.91 | -1.7 to -2.6 (pre-registered) | in the band |
| Process CPU, 256 MiB (release build) | 39.79 | 38.12 | -1.67 | not set | - |
| Scratch over stored, 4 GiB | 2.245 | 3.148 | | 2.2-5 | in the band |
| Scratch over stored, 256 MiB | 3.275 | 5.213 | | 2.2-5 | above the band, under the 6 miss line |
| Output identity | | | | equal | equal in all 28 completed runs |

Figures are us/record, each the mean of two runs (tables below). No miss
line was crossed: push + read back at 4 GiB stayed under 4.5, scratch
stayed under 6, and the output was byte-identical in every run. Push +
read back at 256 MiB missed its pre-registered band (6.12 against
4.4-5.4); the pre-registration set no miss line at that size.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 7R13, 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet executor shared with other sessions' builds and profiles |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Source | baseline binaries from commit 1de2ac2f4e8a (`.gate-logs/bin/{rel,prof}-base`); the zstd -1, lz4 and raw arms from one profile binary built on the baseline with a temporary, uncommitted environment switch that picks the scratch codec (`prof-exp`); change 2 from cde8039 (`prof-c2`); change 3 from 2d7755b (`prof-c3`, `rel-c3`) |
| Timing build | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile` |
| Profile build | `cd crates/ravel-bench && env -u RUSTFLAGS CARGO_BUILD_JOBS=4 cargo profile-build --bin rlog_compaction_profile`, run with `RAVEL_BENCH_PROFILE_SVG=<run>.svg RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`, 997 Hz |
| Store | in-memory `MemoryStore` behind a timing wrapper; scratch on the local disk under `.gate-logs/scratch/<run>`, a fresh directory per run, removed after it |
| Workers | one: 1 spill worker, 1 range worker, 1 encode task, each run pinned with `taskset -c <cpu>` |
| Concurrency | up to four runs at once, each on its own physical core. The first batches used vCPU 2, 4 and 6; once another session's profiles took vCPU 6, the rest used 2, 4, 5 and 7 (vCPU n and n+8 are SMT siblings). Builds and tests ran on vCPU 0, 1, 3, 8, 9 and 11 |
| Load average | 1-minute load average read just before each run and just after; it ran from 1.62 to 9.94 |

## Commands

```sh
B=.gate-logs/bin/<binary>
FX="--median-records 9400 --min-records 6000 --max-records 14000 \
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250"
S=.gate-logs/scratch/<run>        # fresh per run, removed after it
taskset -c <cpu> $B $FX --inputs 600 --scratch-dir $S \
  --merge-resident-ceiling-bytes 4294967296 --level2-workers 1 \
  --scatter --scatter-scratch-need-percent 600 \
  --scatter-spill-workers 1 --scatter-encode-tasks 1 \
  --scatter-group-memory-bytes <4294967296 | 268435456>
```

Seed 3819 (the default), 57 attribute fields (the default): 600 L0 objects,
1,250 streams and 5,979,022 records.

Push is the "spill: push (ExtentWriter::push_pieces)" stage and read back
the "build: read back (load_window, ExtentReader)" stage of the profile, in
samples over records in (us/record). Process CPU is the binary's
`process_cpu_s` over records in. Scratch over stored is
`scatter.scratch_over_stored`. Identity is the binary's `output_identity`:
the L1 segment keys, the blake3 of their bytes and of the compaction
record. Runs were interleaved: each batch held arms of different kinds at
both sizes, and an arm's two runs fell in different batches.

## Pre-registration

Written to `.gate-logs/expectation.txt` after the baseline reproduced and
before the first changed run:

```text
Pre-registration, written 2026-12-07 before the first changed run (baseline
reproduced on this host: 4 GiB push 3.00 read back 2.65 = 5.65; 256 MiB push
4.42 read back 2.79 = 7.21; scratch/stored 2.245 and 3.275; identity equal).

1 Compression (57 fields; us/record; push / read back / scratch over stored):
  zstd 1 (current):  4 GiB 3.0 / 2.65 / 2.245;   256 MiB 4.4 / 2.8 / 3.275
  zstd -1:           4 GiB 2.2-2.6 / 2.5-2.7 / 2.6-3.2;  256 MiB 3.5-4.0 / 2.6-2.9 / 3.6-4.4
  zstd -5:           4 GiB 1.8-2.3 / 2.4-2.7 / 3.0-3.8;  256 MiB 3.0-3.6 / 2.6-2.9 / 4.0-5.0
  lz4 (block):       4 GiB 1.5-2.0 / 2.2-2.6 / 3.0-4.0;  256 MiB 2.6-3.2 / 2.3-2.7 / 4.0-5.5
  none:              4 GiB 1.2-1.5 / 2.1-2.5 / 6-9 (over the 6x cap); 256 MiB 2.2-2.8 / 2.2-2.6 / 7-10
  Expected pick: lz4 or a negative zstd level, push -0.8 to -1.3 at 4 GiB.
2 Read-back buffers reused, region and decode buffers not zero-filled,
  decompression context kept per reader: read back -0.6 to -1.0 at 4 GiB,
  -0.4 to -0.8 at 256 MiB.
3 Content re-validation dropped on read (crc32c already checks every frame):
  read back -0.2 to -0.35 at both sizes.
After all kept changes: push + read back 4 GiB 3.2-3.9 (from 5.65),
  256 MiB 4.4-5.4 (from 7.21); process CPU -1.7 to -2.6 at 4 GiB;
  scratch over stored 2.6-4.0 at 4 GiB, 3.6-5.5 at 256 MiB;
  identity (19 keys, 98f7cce8e05a577c..., 4aaeeca60062fbe2...) equal in every run.
Miss: push + read back above 4.5 at 4 GiB, scratch over stored above 6, any identity change.
```

## Baseline

| Run | Group memory | Load before/after | Push | Read back | Push + read back | Process CPU | Scratch / stored | Identity |
|---|---|---|---|---|---|---|---|---|
| base-4g-a | 4 GiB | 1.62 / 2.62 | 3.00 | 2.65 | 5.65 | 32.57 | 2.245 | equal |
| base-4g-b | 4 GiB | 2.41 / 5.40 | 3.05 | 2.77 | 5.82 | 36.42 | 2.245 | equal |
| base-256m-a | 256 MiB | 1.62 / 4.55 | 4.42 | 2.79 | 7.21 | 38.29 | 3.275 | equal |
| base-256m-b | 256 MiB | 1.85 / 7.80 | 4.44 | 3.15 | 7.59 | 40.37 | 3.275 | equal |

The earlier file's 4 GiB run had push 3.00 and read back 2.67 (5.67).
Identity in every run of this file: 19 L1 segment keys, segments blake3
`98f7cce8e05a577c2f09458ae712d5de01b10b6b6bc3a26df2ee1c1b1c7e8d1d`, record
blake3 `4aaeeca60062fbe20095d2bc2cfeb9717b706549aa5c652c78b0f4c0db7e52f3`.

## Change 1: the frame codec

| Run | Codec | Load before/after | Push | Read back | Push + read back | Process CPU | Scratch / stored | Identity |
|---|---|---|---|---|---|---|---|---|
| zm1-4g-a | zstd -1 | 2.41 / 2.64 | 3.08 | 2.37 | 5.45 | 34.30 | 2.817 | equal |
| zm1-4g-b | zstd -1 | 7.80 / 6.46 | 2.82 | 3.33 | 6.15 | 38.49 | 2.817 | equal |
| zm1-256m-a | zstd -1 | 1.85 / 7.80 | 4.12 | 3.40 | 7.52 | 40.00 | 4.867 | equal |
| zm1-256m-b | zstd -1 | 5.91 / 4.21 | 4.06 | 2.55 | 6.61 | 38.94 | 4.867 | equal |
| lz4-4g-a | lz4 block | 2.41 / 5.61 | 2.49 | 2.30 | 4.80 | 35.58 | 3.148 | equal |
| lz4-4g-b | lz4 block | 7.80 / 5.99 | 2.58 | 2.92 | 5.50 | 38.95 | 3.148 | equal |
| lz4-256m-a | lz4 block | 1.85 / 7.80 | 3.68 | 3.03 | 6.71 | 38.88 | 5.213 | equal |
| lz4-256m-b | lz4 block | 6.46 / 6.48 | 3.68 | 2.48 | 6.16 | 38.91 | 5.213 | equal |
| none-4g-a | raw | 7.80 / 5.91 | - | - | - | - | - | fell back |

Means of two runs:

| Codec | 4 GiB push | read back | push + read back | scratch | 256 MiB push | read back | push + read back | scratch |
|---|---|---|---|---|---|---|---|---|
| zstd 1 (baseline) | 3.02 | 2.71 | 5.73 | 2.245 | 4.43 | 2.97 | 7.40 | 3.275 |
| zstd -1 | 2.95 | 2.85 | 5.80 | 2.817 | 4.09 | 2.98 | 7.06 | 4.867 |
| lz4 block | 2.54 | 2.61 | 5.15 | 3.148 | 3.68 | 2.75 | 6.44 | 5.213 |
| raw | fell back | | | over 6 | not measured | | | |

Raw frames fail the 6x condition on the route's own check: in none-4g-a
the spill's scratch writes passed the allowance of 600% of the 854,089,716
stored input bytes (5,124,538,296 bytes), the route refused with
`fallback_reason "scratch_need"`, and the two-level route built all
5,979,022 records. Its 256 MiB run was stopped after 285 s because it
shared a core with another session's profile, and was not repeated: every
measured codec wrote more scratch at 256 MiB than at 4 GiB, so raw frames
are expected to fail the same condition there too. zstd -5 was not
measured, for time; it is the comparison this file leaves open.

Pick: lz4 block, the lowest push + read back at both sizes with scratch
under 6x at both. It misses the pre-registered push band (2.54 against
1.5-2.0 at 4 GiB): lz4's hash table lookups are 42% of the push stage
after the last change (frames below). `DEFAULT_ZSTD_LEVEL` in
`crates/ravel-maintain/src/rlog_scratch_extent.rs` is `None` (lz4) with
these figures in its comment; `ExtentConfig::zstd_level` still selects
zstd for a caller that names a level.

## Change 2: read buffers kept per reader

The reader keeps up to one set of read buffers per concurrent caller (the
region read from the extent, the decompression context and output, the
frame lengths) while a set holds at most 16 MiB. The region and the lz4
output buffer grow only when a read needs more, and only the growth is
zero-filled. The fix round below caps the kept sets at two per reader.

| Run | Load before/after | Push | Read back | Push + read back | Process CPU | Scratch / stored | Identity |
|---|---|---|---|---|---|---|---|
| c2-4g-a | 3.47 / 8.72 | 2.46 | 2.46 | 4.92 | 36.83 | 3.148 | equal |
| c2-4g-b | 4.17 / 9.94 | 2.47 | 2.50 | 4.97 | 37.53 | 3.148 | equal |
| c2-256m-a | 3.47 / 6.35 | 3.67 | 2.88 | 6.55 | 39.42 | 5.213 | equal |
| c2-256m-b | 4.17 / 6.85 | 3.68 | 3.24 | 6.92 | 40.20 | 5.213 | equal |

Read back means 2.48 at 4 GiB (lz4 alone 2.61, -0.13) and 3.06 at 256 MiB
(lz4 alone 2.75, +0.31). The change is not resolvable above run-to-run
noise at either size and misses its pre-registered -0.6 to -1.0. It was
kept because it costs nothing measurable and change 3 is measured on top
of it. `malloc` is still the top read-back frame after it (25.3% in
c2-4g-a, 27.3% in c3-4g-a, 15.7% plus 7.8% `calloc` in base-4g-a), so
most of the stage's allocation is the decoded batch's own columns, which
this change does not keep.

## Change 3: structural checks only on read back

A read back no longer runs `ColumnarLogBatch::validate` over the decoded
batch. The decoder still checks what the decode itself relies on (slot and
dictionary indices in range, nested-value slots ascending, no duplicate
column) and returns a typed error when the frame breaks it; the content
checks the writer ran before it encoded the batch are not repeated, and
the frame's crc32c, checked before any decode, covers every byte.

| Run | Load before/after | Push | Read back | Push + read back | Process CPU | Scratch / stored | Identity |
|---|---|---|---|---|---|---|---|
| c3-4g-a | 3.47 / 8.40 | 2.47 | 1.56 | 4.03 | 36.15 | 3.148 | equal |
| c3-4g-b | 4.17 / 9.85 | 2.48 | 1.83 | 4.31 | 36.75 | 3.148 | equal |
| c3-256m-a | 3.47 / 6.46 | 3.69 | 2.41 | 6.10 | 39.39 | 5.213 | equal |
| c3-256m-b | 4.17 / 7.09 | 3.68 | 2.46 | 6.15 | 39.28 | 5.213 | equal |

Read back means 1.70 at 4 GiB (-0.78 from change 2) and 2.43 at 256 MiB
(-0.63). Both fall outside the pre-registered -0.2 to -0.35: re-validation
cost more than predicted. In c2-4g-a's read back, `run_utf8_validation`
(6.5%) and `from_utf8` (5.1%) were two of the top leaf frames; neither is
in c3-4g-a's top twelve. Push + read back after all three changes: 4.17 at 4 GiB and
6.12 at 256 MiB.

## Process CPU (release build)

The profile build's process CPU moves with the host's load more than with
the change: its spill partition stage, code no change touched, ran from
5.43 to 8.33 us/record across these runs. Process CPU was measured again
on release builds, base and change 3 interleaved in two batches, each arm
once per batch on swapped cores.

| Run | Group memory | Load before/after | Process CPU | Wall (s) | Scratch / stored | Identity |
|---|---|---|---|---|---|---|
| rel-base-4g-a | 4 GiB | 2.47 / 8.10 | 37.12 | 222.4 | 2.245 | equal |
| rel-base-4g-b | 4 GiB | 5.22 / 8.02 | 37.47 | 224.3 | 2.245 | equal |
| rel-c3-4g-a | 4 GiB | 2.47 / 8.47 | 35.48 | 212.7 | 3.148 | equal |
| rel-c3-4g-b | 4 GiB | 5.22 / 8.49 | 35.29 | 211.7 | 3.148 | equal |
| rel-base-256m-a | 256 MiB | 2.47 / 6.34 | 39.55 | 274.8 | 3.275 | equal |
| rel-base-256m-b | 256 MiB | 5.22 / 6.16 | 40.03 | 272.2 | 3.275 | equal |
| rel-c3-256m-a | 256 MiB | 2.47 / 6.34 | 38.22 | 270.9 | 5.213 | equal |
| rel-c3-256m-b | 256 MiB | 5.22 / 6.52 | 38.02 | 269.5 | 5.213 | equal |

Means: 4 GiB 37.30 to 35.39 (-1.91), 256 MiB 39.79 to 38.12 (-1.67). In
each batch the change 3 run was the cheaper one at both sizes. Wall is the
binary's `wall_s`, which leaves out seeding the inputs (`seed_wall_s`).

## Frames after the last change

c3-4g-a, top leaf frames by share of the stage:

| Push (`ExtentWriter::push_pieces`) | Share | Read back (`ExtentReader::read_entries`) | Share |
|---|---|---|---|
| lz4 `HashTable4K::get_at` | 42.3% | `malloc` | 27.3% |
| `usize::checked_sub` | 10.2% | `Bitmap::push` | 6.7% |
| `copy_nonoverlapping` | 8.2% | `Vec<u8>::push_mut` | 6.6% |
| `str::from_utf8` (the push side's `validate`) | 8.0% | `Dec::uvar` | 6.6% |
| `Bitmap::get` | 6.9% | `VarBytes::try_push` | 5.9% |
| `equal_same_length` | 4.0% | `index_mut` | 5.7% |
| `ptr::write::<u8>` | 3.8% | `copy_nonoverlapping` | 5.4% |
| `write` | 2.1% | `ptr::copy` | 5.2% |
| `put_bitmap` | 1.9% | `overflowing_sub` | 3.3% |
| `ColumnarLogBatch::check` closure (push side) | 1.7% | `ptr::write::<u32>` | 3.0% |

The frame reads themselves (`pread`) are 3.0% of the read back, and the
push's crc32c 1.6%.

What remains: the push stage is now mostly lz4's match search, and the
read back mostly allocation and per-cell pushes while it rebuilds the
batch. Decoding presence bitmaps in bulk instead of one `Bitmap::push` per
row, and sizing the decoded columns before filling them, are the next
candidates; neither was tried here.

## Identity

All 28 completed runs (20 profile, 8 release) produced 19 L1 segment keys, segments
blake3 `98f7cce8e05a577c2f09458ae712d5de01b10b6b6bc3a26df2ee1c1b1c7e8d1d`
and record blake3
`4aaeeca60062fbe20095d2bc2cfeb9717b706549aa5c652c78b0f4c0db7e52f3`, the
baseline's. The raw-frame run produced the two-level route's output and is
not counted.

## Fix round: at most two kept read buffer sets per reader (2026-12-09)

Change 2 kept one buffer set per read call that had been in flight at once
and never freed one under 16 MiB. The route holds one `ExtentReader` per
spill worker and every range worker reads those readers, so a reader could
keep up to one set per range worker. At 16 spill workers and 16 range
workers that is up to 16 * 16 = 256 sets of up to 16 MiB, 4 GiB, retained
between calls. A reader now keeps at most two sets
(`READ_SCRATCH_KEEP_SETS`) and frees any other set when its call returns,
so at 16 spill workers the readers retain at most 16 * 2 * 16 MiB = 512 MiB
between calls. A call in flight still holds its own set while it runs.

With one range worker a reader has at most one call in flight, so the cap
frees nothing on this fixture and read back should not move beyond
run-to-run noise. That expectation was not written down before these runs.

Source: before is 14899d0 (the measured change), after is a2f9db0 (the
cap). Main's `rlog_compaction_profile` has no scatter flags, so both
profile binaries were built with the same temporary, uncommitted
environment switch: `RAVEL_TMP_SCATTER` sets
`CompactorConfig::rlog_scatter_route`, `RAVEL_TMP_SCRATCH_NEED_PERCENT=600`
sets the scratch need, and `RAVEL_TMP_SPILL_WORKERS=1` and
`RAVEL_TMP_GROUP_MEMORY_BYTES=4294967296` set the route's spill workers and
group memory. Range workers come from `--level2-workers 1` and the encode
tasks from the one-core share `taskset` leaves. The fixture and the other
flags are those of Commands above, at 4 GiB only. Same host as Stamp,
rustc 1.100.0, profile build as Stamp. The two arms ran at once in each
batch, one on vCPU 2 and one on vCPU 4, swapping cores between batches,
beside another session's benchmark on other cores.

| Run | Load before/after | Push | Read back | Push + read back | Process CPU (profile build) |
|---|---|---|---|---|---|
| before-4g-a | 8.90 / 5.29 | 2.47 | 1.62 | 4.09 | 33.91 |
| after-4g-a | 8.90 / 5.29 | 2.48 | 1.48 | 3.95 | 34.17 |
| before-4g-b | 5.11 / 2.91 | 2.39 | 1.56 | 3.95 | 31.96 |
| after-4g-b | 5.11 / 3.08 | 2.39 | 1.50 | 3.90 | 31.53 |

Means: read back 1.59 before and 1.49 after (-0.10), push + read back 4.02
and 3.93. The difference is inside run-to-run noise (change 3's two 4 GiB
runs read back 1.56 and 1.83), as expected, so the cap keeps change 2's
and change 3's read back. The before arm reproduces change 3 (read back
1.70, push + read back 4.17 there). Stage figures are the inclusive
samples of `ExtentWriter::push_pieces` and `ExtentReader::read_entries` in
each run's flamegraph over records in. Main's bench reports neither
`scratch_over_stored` nor `output_identity`; every run published 19 L1
parts, 813,975,271 L1 bytes and 5,979,022 records out, the same in all
four. Its checks fail each run only on the two-level route figures it
expects, since the scatter route ran.

## Against the issue's figures

| Figure | Issue target | Pre-registered | Measured | Verdict |
|---|---|---|---|---|
| Push + read back, 4 GiB | from 5.67 to 3.0-4.0 | 3.2-3.9 | 4.17 (4.03, 4.31) | missed the band by 0.17; under the 4.5 miss line |
| Push + read back, 256 MiB | | 4.4-5.4 | 6.12 (6.10, 6.15) | missed the pre-registered band; push stayed at 3.68 |
| Process CPU, 4 GiB | down 1.7-2.7 | down 1.7-2.6 | down 1.91 (release) | in the band |
| Process CPU, 256 MiB | | | down 1.67 (release) | |
| Scratch over stored, 4 GiB | 2.2-5 | 2.6-4.0 | 3.148 | in the band |
| Scratch over stored, 256 MiB | 2.2-5 | 3.6-5.5 | 5.213 | above the issue's band, in the pre-registered one, under 6 |
| Output | unchanged | unchanged | unchanged | met |

The miss at 4 GiB has two parts: lz4's push cost (2.54, pre-registered
1.5-2.0) and change 2, which saved nothing measurable against a
pre-registered 0.6-1.0. Change 3 saved more than pre-registered and
covered part of both.

## Run-form scratch fix round (2026-12-10, #5032)

Scratch FORMAT 4 (#5032) carries run-form batches. Its first head read
each fragment back through `RunLogBatch::new`, which runs the cell tier's
content pass that change 3 had dropped, and expanded it with
`RunLogBatch::to_columnar(&self)`, which clones the cell tier and then
each unlisted dynamic column again. The fix decodes through
`RunLogBatch::new_trusted` (structural checks only; `RunLogBatch::validate`
runs the content pass on write, in `ExtentWriter::push_run_pieces`) and
expands with `RunLogBatch::into_columnar(self)`, which moves the cell tier
and returns it as it is when there are no run columns.

Arms: main is 0718925 (the merge base of #5032), head is f3b106d (#5032
before the fix), fix is a79cf9e (#5032 with the fix). The fix arm was built
from the fix round's first commit, which was later squashed into a79cf9e;
a79cf9e's crates/ tree differs from that commit only in comments, test code
and rustfmt layout, so building a79cf9e reproduces the fix arm. Same host as Stamp (kernel 7.0.0-1014-aws), rustc
1.100.0, profile build and Commands as above at 4 GiB only, one worker.
Main's profile binary has the scatter flags, so no environment switch was
used. The three arms ran at once in each batch, on vCPU 2, 4 and 6, and
moved cores between batches. Read back and push are the stage samples
over records in, as above.

Pre-registration, written to `.gate-logs/expectation.txt` at 20:14 UTC,
before the first run at 20:24 UTC:

```text
Stage: "build: read back (load_window, ExtentReader)", us/record, profile
build, 4 GiB group memory, one worker.
Expected read back (mean of two runs):
  main: 1.45-1.75 (the 2026-12-09 fix round measured 1.49 and 1.59 on main's code)
  head: main + 0.8 or more
  fix:  main +- 0.15
Miss: fix more than 0.15 above main's mean; head less than 0.5 above main's
mean (the finding's cost would then not reproduce); any change in the
published L1 parts, L1 bytes or records out between arms.
```

| Run | Load before/after | Push | Read back | Process CPU (profile build) |
|---|---|---|---|---|
| main-4g-a (vCPU 2) | 1.91 / 4.95 | 2.38 | 1.77 | 32.76 |
| head-4g-a (vCPU 4) | 1.91 / 4.21 | 2.38 | 3.36 | 34.22 |
| fix-4g-a (vCPU 6) | 1.91 / 4.79 | 2.39 | 1.63 | 32.85 |
| main-4g-b (vCPU 4) | 3.01 / 4.17 | 2.38 | 1.55 | 32.67 |
| head-4g-b (vCPU 6) | 3.01 / 3.68 | 2.39 | 3.86 | 34.70 |
| fix-4g-b (vCPU 2) | 3.01 / 4.36 | 2.38 | 1.58 | 32.57 |

| Arm | Read back, mean | Against main | Band | Verdict |
|---|---|---|---|---|
| main | 1.66 | | 1.45-1.75 | in the band |
| head | 3.61 | +1.95 | +0.8 or more | in the band |
| fix | 1.61 | -0.06 | -0.15 to +0.15 | in the band |

Push stayed at 2.38-2.39 in every run: the columnar push path did not
change. Head's read back spent its extra time in allocation and copying
(`malloc` 32.7%, `copy_nonoverlapping` 10.2% and `cfree` 7.5% of the stage
in head-4g-a) and in the content pass (`run_utf8_validation` 5.6%); in
fix-4g-a the top leaf frames are `malloc` (23.8%), `Dec::bitmap` (12.0%)
and `copy_nonoverlapping` (6.6%), and `run_utf8_validation` is not in the
top twelve.

All six runs published 19 L1 parts, 813,978,521 L1 bytes and 5,979,022
records out, scratch over stored 3.148 (main) and 3.149 (head, fix), L1
segments blake3 `86719cdc9c856114a9b495203e6fdf3585e1439609821898a80b308f0bcf1de3`
and record blake3
`78b059b73aa78b9e37a13ee47b4fbab44198c18ef860e34a54a6758004560b01`. That
is not the identity in Identity above, which was taken on 1de2ac2f4e8a:
the main arm, 0718925, already differs from it, and the three arms agree
with each other.
