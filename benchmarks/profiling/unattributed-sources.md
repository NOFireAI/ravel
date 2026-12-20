# Sources of the unattributed samples of `logs_ingest_alloc`

Issue #5337, task T3. Question: what are the samples of `logs_ingest_alloc`
that no application frame explains (the "unattributed" samples of
benchmarks/logs-ingest-cpu/allocator.md), by module and by symbol. No source
file was changed; this document is the whole deliverable.

Verdicts:

- Row arm: DOMINANT `blake3_compress_in_place_avx512` (384 of 385 unattributed
  samples, 0.9974; class `exe`, source file `blake3_avx512_x86-64_unix.S`,
  assembly).
- Direct arm: DOMINANT `blake3_compress_in_place_avx512` (393 of 393
  unattributed samples, 1.0000; class `exe`, same assembly file).

## Host and build

- Host: amd64 fleet executor `ravel-fleet-amd64-2`, AMD EPYC 9R14 (`avx512f`
  present), `uname -m` x86_64, nproc 16, 32 GB RAM, kernel 7.0.0-1014-aws,
  `CONFIG_HZ=1000` (from /boot/config of the running kernel).
- Commit: `b0f5720` (main after T1, the commit that adds
  `RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV`).
- Build: `cargo profile-build --bench logs_ingest_alloc` from
  crates/ravel-bench, `RUSTFLAGS` unset, `CARGO_BUILD_JOBS=4`, release profile
  with debuginfo. Executable copied to `.gate-logs/logs_ingest_alloc-b0f5720`.
  Frame-pointer check: 7,479 prologues.
- All tables below are resolved against that copied executable.
- Flags: cluster shape, seed `0x4956`, both arms, `--sample-hz 997`,
  `--samples-ratio-band 0.10,0.35`. Runs 1 and 2 add `--samples-band
  25000,50000 --direct-samples-band 15000,50000`. Run 3 passes `--lines
  200000` and leaves the samples bands at their scaled defaults. The
  `RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV` variable named one file per run.
- Every run exited 1 (sample-count, ratio and unattributed-share checks fail
  as in allocator.md); the exit code is not a result here, the tables are.

| Run | Lines | One-minute load before | One-minute load after |
|---|---|---|---|
| 1 | 2,000,000 | 0.09 | 2.15 |
| 2 | 2,000,000 | 0.72 | 2.56 |
| 3 | 200,000 | 0.86 | 0.77 |

The load before each run is below 1.0. Run 2 waited for it (1.98 at the first
poll, 0.72 at the start).

## Stats lines (every session, as printed)

Run 1, row:
`{"enforced":false,"expected_samples":36371.500447169004,"hz":997,"label":"logs_ingest_alloc_row","process_cpu_s":36.480943277,"refused":false,"samples":6956,"samples_ratio":0.19124864012975917,"unattributed":200,"unattributed_share":0.02875215641173088,"wall_s":9.087282174}`

Run 1, direct:
`{"enforced":false,"expected_samples":26837.074518991,"hz":997,"label":"logs_ingest_alloc_direct","process_cpu_s":26.917828003,"refused":false,"samples":5518,"samples_ratio":0.2056110846245644,"unattributed":196,"unattributed_share":0.03552011598405219,"wall_s":7.504769789}`

Run 2, row:
`{"enforced":false,"expected_samples":36335.150560961,"hz":997,"label":"logs_ingest_alloc_row","process_cpu_s":36.444484013,"refused":false,"samples":6933,"samples_ratio":0.1908069704670197,"unattributed":185,"unattributed_share":0.026683975191114956,"wall_s":9.045766824}`

Run 2, direct:
`{"enforced":false,"expected_samples":26890.139227845,"hz":997,"label":"logs_ingest_alloc_direct","process_cpu_s":26.971052385,"refused":false,"samples":5452,"samples_ratio":0.20275090261914305,"unattributed":197,"unattributed_share":0.03613352898019075,"wall_s":7.491905709}`

Run 3 (200,000 lines), row:
`{"enforced":false,"expected_samples":3783.173270177,"hz":997,"label":"logs_ingest_alloc_row","process_cpu_s":3.794556941,"refused":false,"samples":758,"samples_ratio":0.20036089966467122,"unattributed":19,"unattributed_share":0.025065963060686015,"wall_s":2.763799619}`

Run 3, direct:
`{"enforced":false,"expected_samples":2748.567116113,"hz":997,"label":"logs_ingest_alloc_direct","process_cpu_s":2.756837629,"refused":false,"samples":609,"samples_ratio":0.22156999420892534,"unattributed":18,"unattributed_share":0.029556650246305417,"wall_s":2.622146936}`

## Bands and footer check

Band: 100 to 400 unattributed samples per arm per large run, from
allocator.md (7,145 x 0.0263 and 5,562 x 0.0338). Source of each figure: the
`unattributed` key of the stats line above and the `total` footer of that
session's table.

| Session | Stats `unattributed` | Table footer `total` | Band 100 to 400 |
|---|---|---|---|
| Run 1 row | 200 | 200 | held |
| Run 1 direct | 196 | 196 | held |
| Run 2 row | 185 | 185 | held |
| Run 2 direct | 197 | 197 | held |
| Run 3 row | 19 | 19 | not applicable (200,000 lines) |
| Run 3 direct | 18 | 18 | not applicable (200,000 lines) |

All six footers equal their stats lines; no T1 defect found. Over the two
large runs the row arm has 385 and the direct arm 393 unattributed samples,
both at least 200, so no third large run was needed.

## Offset to address conversion, proved first

The `offset` column is a file offset. The executable is position independent
and its program headers (`readelf -lW`) are:

| Segment | Offset | VirtAddr | FileSiz |
|---|---|---|---|
| LOAD R | 0x000000 | 0x000000 | 0x12c928 |
| LOAD R E | 0x12c940 | 0x12d940 | 0x65cdb0 |
| LOAD RW | 0x7896f0 | 0x78b6f0 | 0x0247d8 |
| LOAD RW | 0x7adec8 | 0x7b0ec8 | 0x002258 |

Every unattributed offset lies in the R E segment, where `vaddr = offset -
0x12c940 + 0x12d940 = offset + 0x1000`.

Check on a known address: `nm` gives `_rjem_je_arena_ralloc` at
`0x61e900`. Converted to a file offset: `0x61e900 - 0x12d940 + 0x12c940 =
0x61d900`. Converted back: `0x61d900 - 0x12c940 + 0x12d940 = 0x61e900`.
`addr2line -f -C -e` on `0x61e900` printed `_rjem_je_arena_ralloc` at
`tikv-jemalloc-sys/.../out/build/src/arena.c:1611`. The conversion round
trips and names the function nm named.

## Unattributed samples by module class

Denominator: unattributed samples of the arm, summed over runs 1 and 2 (row
385, direct 393). Limit: a row's `leaf_addr` is the leaf of one sample of the
stacks the row joins, so the class of a row is exact only where the row's
frames all have an unwind entry; for rows whose frames have none (every row
here, see below) the class is that of one sample, weighted by the row's count.

| Arm | Class | Samples | Share of unattributed |
|---|---|---|---|
| row | exe | 384 | 0.9974 |
| row | no_leaf | 1 | 0.0026 |
| direct | exe | 393 | 1.0000 |

No row of either arm is class `libc`, `libgcc`, `pthread`, `vdso`,
`other_library`, `anonymous` or `unmapped`.

## Unattributed samples by function and by source file (exe class)

Denominator: unattributed samples of the arm over runs 1 and 2. Limit: one
resolved leaf per stored stack, weighted by the row's count (a row's
`leaf_addr` is the leaf of one sample of the stacks it joins, not of every
sample in `count`). Resolved with `addr2line -f -C -e` after the conversion
above; 24 distinct row-arm offsets and 19 distinct direct-arm offsets.

| Arm | Function | Source file | Language | Samples | Share |
|---|---|---|---|---|---|
| row | `blake3_compress_in_place_avx512` | `blake3-1.8.5/c/blake3_avx512_x86-64_unix.S` | assembly | 384 | 0.9974 |
| direct | `blake3_compress_in_place_avx512` | `blake3-1.8.5/c/blake3_avx512_x86-64_unix.S` | assembly | 393 | 1.0000 |

The one remaining row-arm sample has no leaf address (below). No sample
resolves to jemalloc C, zstd C or Rust code. Run 3 (200,000 lines) shows the
same: its 8 row-arm and 7 direct-arm distinct offsets all lie in file offsets
0x77e501 to 0x77e5de, inside the function's range (vaddr 0x77f480 up to
0x77f600, where `blake3_compress_xof_avx512` starts per `nm -n`); I did not
resolve run 3 line by line.

Top five resolved leaf addresses per arm (runs 1 and 2, same limit):

| Arm | File offset | Vaddr | Line in the .S file | Samples |
|---|---|---|---|---|
| row | 0x77e54b | 0x77f54b | 2433 | 45 |
| row | 0x77e507 | 0x77f507 | 2420 | 44 |
| row | 0x77e59e | 0x77f59e | 2448 | 28 |
| row | 0x77e480 | 0x77f480 | 2391 | 28 |
| row | 0x77e51c | 0x77f51c | 2424 | 26 |
| direct | 0x77e55c | 0x77f55c | 2436 | 76 |
| direct | 0x77e562 | 0x77f562 | 2437 | 49 |
| direct | 0x77e527 | 0x77f527 | 2426 | 35 |
| direct | 0x77e5eb | 0x77f5eb | 2466 | 29 |
| direct | 0x77e577 | 0x77f577 | 2441 | 26 |

## Unattributed samples by depth and by thread

Denominator: unattributed samples of the arm, runs 1 and 2. Depth is
`frames_unwound` and `frames_kept` of the row (after sampler-frame removal).

| Arm | frames_unwound | frames_kept | Samples | Share |
|---|---|---|---|---|
| row | 3 | 1 | 384 | 0.9974 |
| row | 3 | 0 | 1 | 0.0026 |
| direct | 3 | 1 | 393 | 1.0000 |

Three unwound frames are pprof's handler, the signal trampoline and the leaf:
the unwinder found no caller of the leaf.

| Arm | Thread | Samples | Share |
|---|---|---|---|
| row | `tokio-rt-worker` | 385 | 1.0000 |
| direct | `tokio-rt-worker` | 393 | 1.0000 |

## Why no unwind entry

The R E segment holds FDEs (8,353 in the executable) but none starts between
`0x77e000` and `0x782c20` (`readelf --debug-dump=frames`), a range that
includes `0x77f480` to `0x77f600`. `nm -n` lists the neighbours:
`blake3_hash_many_avx512` at `0x77bd00`, `blake3_compress_in_place_avx512` at
`0x77f480`, `blake3_compress_xof_avx512` at `0x77f600`. So the code in this
function has no unwind entry, and the symbol carries no size (`nm -S`), as
for hand-written assembly.

## Leaf address presence

Large runs, rows with an address: row arm 30 of 31 rows (run 1 13 of 14, run
2 17 of 17), direct arm 21 of 21. The one row without one is `leaf_addr`
`none`, class `no_leaf`, `frames_kept` 0, one sample. Samples with an address:
384 of 385 (row), 393 of 393 (direct). Run 3: every row has one (8 of 8 and
7 of 7).

## Verdict

- Row arm: DOMINANT `blake3_compress_in_place_avx512`, 384 of 385
  unattributed samples (0.9974, denominator unattributed samples over runs 1
  and 2; the threshold is 0.50 of at least 200).
- Direct arm: DOMINANT `blake3_compress_in_place_avx512`, 393 of 393
  unattributed samples (1.0000, same denominator).

## What this allows

The dominant source is code in the executable with no unwind information
(assembly): the leaf lies in the exe mapping (384 of 385 and 393 of 393
samples are class `exe`), resolves to the `.S` file of blake3 1.8.5's AVX-512
compression function, and the executable's `.eh_frame` has no FDE covering
it. The other four candidates are excluded by count: no sample is C code from
jemalloc or zstd (0 samples resolve there), none is in a blocklisted library
(0 samples are class `libc`, `libgcc`, `pthread` or `vdso`), none is outside
every mapping (0 `unmapped`), and 1 sample of 778 has no address at all (the
row-arm `no_leaf` row). I did not check whether the assembly maintains the
frame pointer; the unwinder stopped after the leaf on all 777 resolved
samples.

What follows: the unattributed share of 0.025 to 0.038 that allocator.md
reports is, within these two runs, the time the bench spends hashing with
blake3 AVX-512 assembly, not a sampler fault or a missing frame-pointer
build (the check found 7,479 prologues). A stack that ends at that leaf
cannot be attributed to its caller by the pprof unwinder. This document does
not say what to change; that decision belongs to the issue.

## Reproduction

The commands are in "Host and build". The analysis ran `readelf -lW`, `nm`,
`readelf --debug-dump=frames` and `addr2line -f -C -e` on
`.gate-logs/logs_ingest_alloc-b0f5720` and the six TSV files
`.gate-logs/run<N>.logs_ingest_alloc_<arm>.tsv`, which are not committed.
