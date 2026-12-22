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
  `CONFIG_HZ=1000` (from the kernel config of the running kernel).
- Commit: `b0f5720` (main after T1, the commit that adds
  `RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV`).
- Build: `cargo profile-build --bench logs_ingest_alloc` from
  crates/ravel-bench, `RUSTFLAGS` unset, `CARGO_BUILD_JOBS=4`, release profile
  with debuginfo. Executable copied to `.gate-logs/logs_ingest_alloc-b0f5720`.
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

The one remaining row-arm sample has no leaf address (below). No row's leaf
resolves to jemalloc C, zstd C or Rust code. Each row records the leaf of one
sample only, so this says nothing direct about the other samples a row
counts. Derived: pprof merges a sample into a stored stack only when each
frame's enclosing-function address matches, and the leaf frame's address of
these rows is null because it has no unwind entry, so every merged sample also
had its leaf in code without an unwind entry. Compiled C and Rust carry
unwind entries: in the built executable an FDE covers `_rjem_je_arena_ralloc`
(0x61e900 to 0x6206f2, jemalloc) and `ZSTD_decompress` (0x7435d0 to 0x7439b8,
zstd), from `readelf --debug-dump=frames`. Run 3 (200,000 lines) shows the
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
`0x77f480`, `blake3_compress_xof_avx512` at `0x77f600`. The last FDE that
starts before `0x77e000` is `0x773510` to `0x77358b`: it ends before
`blake3_hash_many_avx512` (`0x77bd00`) and before the function, and the next
FDE starts at `0x782c20`, so no FDE covers `0x77358b` to `0x782c20`. The
source agrees: `blake3_avx512_x86-64_unix.S` in blake3 1.8.5 has no `.cfi`
directive (`grep -c "\.cfi"` prints 0). So the code in this function has no
unwind entry, and the symbol carries no size (`nm -S`), as for hand-written
assembly. These facts were rechecked on an executable rebuilt from commit
`17e9a28` (same symbol addresses, 8,353 FDEs).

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
it. The other four candidates are excluded per row, not per sample: no row's
leaf is C code from jemalloc or zstd, none is Rust, none is in a blocklisted
library (no row is class `libc`, `libgcc`, `pthread` or `vdso`), none is
outside every mapping (no row is `unmapped`), and 1 sample of 778 has no
address at all (the row-arm `no_leaf` row). The derived step under "Unattributed
samples by function" extends the jemalloc, zstd and Rust exclusion to the
merged samples.

The mechanism is the missing unwind entry. ravel-bench uses pprof 0.15
without its frame-pointer feature, so pprof unwinds from `.eh_frame`, and
frame pointers neither cause nor rule out these samples: with no FDE for the
leaf the unwinder stops after it (3 unwound frames, 1 kept, on all 777
resolved samples). Whether a frame-pointer unwinder would attribute them
depends on whether the assembly leaves `rbp` alone. In
`blake3_avx512_x86-64_unix.S`, lines 2390 to 2471 hold
`blake3_compress_in_place_avx512`, and `grep -n rbp` finds no line in that
range: the function neither reads nor writes `rbp`. `blake3_hash_many_avx512`
runs from line 32 to 2388 (line 2389 is the `_blake3_compress_in_place_avx512`
label), and the nearest earlier `rbp` use is the read at line 2305
(`movzx eax, byte ptr [rbp+0x40]`); the next use after the range is in a later
function (line 2649). These line numbers hold in blake3 1.8.5, the version the
build's `Cargo.lock` names, and in the 1.8.7 copy. So `rbp` still
holds the caller's frame pointer inside the function, if the caller set one; I
did not run a frame-pointer unwinder on it, so I do not say what it would
report.

What follows: in these runs the unattributed share (0.0267 to 0.0361 over the
four large-run stats lines above) is samples whose leaf is
`blake3_compress_in_place_avx512`, which has no unwind entry; it is not a
sampler fault. `blake3_hash_many_avx512`, in the same file and also without
unwind entries (no FDE covers `0x77bd00`), took 0 samples. The pprof
unwinder cannot attribute a stack that ends at that leaf to its caller. This
document does not say what to change; that decision belongs to the issue.

## Which blake3 caller

Hashing a large input in BLAKE3 runs mostly in `hash_many`; `compress_in_place`
carries single-chunk inputs (up to 1 KiB) and the final compression. Zero
samples in `hash_many` therefore points at many small inputs, not at the
content hash of whole data objects. A measurement tests that.

Content hash share (3a). Bench `logs_ingest_cpu` prints the stage figure
`content_hash` (`StageFigure` in `benches/common/logs_ingest_cpu.rs`, "blake3
over each stored data object", thread CPU, `Source::Replay`: the bench
re-hashes each stored object, the same `blake3::hash` over the same bytes as
`log_shard.rs` line 1546). Built with `cargo profile-build --bench
logs_ingest_cpu` from commit `17e9a28`, run once at its default shape (cluster,
2,000,000 lines, 3 repetitions), exit 0:

| Figure | Value | Source |
|---|---|---|
| `content_hash`, each repetition | 0.015 µs/line over 198 objects | stage table, repetitions 1 to 3 |
| `content_hash` total CPU, per repetition | 0.030 s (0.015 x 2,000,000 lines; the figure has 3 decimals, so 0.029 to 0.031 s) | derived from the line above |
| process CPU, repetition 1, 2, 3 | 18.12, 18.11, 18.09 µs/line (36.2 s) | `process CPU` line of each repetition |
| content hash over process CPU, row path | 0.00083 (0.015 over 18.12) | derived |
| process CPU, direct arm of `logs_ingest_alloc` | 26.92 s over 2,000,000 lines, 13.46 µs/line | process CPU of that arm in the run |
| content hash over process CPU, direct arm | 0.0011 (0.015 over 13.46) | derived |
| unattributed share, large runs | 0.0267 to 0.0361 | stats lines above |

Load average at the start of repetition 1 was 1.05 (0.97 at the last poll
before the run, 1.39 at the end), slightly above the 1.0 the task set. The
figure is thread CPU and was identical in all three repetitions. The content
hash share is about 0.03 of the low end of the unattributed range (0.00083
over 0.0267) and 0.02 of its high end, far below half of it on the row-path basis. On the direct-arm basis the share
is about 0.0011, 0.04 of the low end. The unattributed share is a share of
samples taken at a samples ratio of 0.19 to 0.21 (row arms 0.191, direct arms
0.203 and 0.206), not a CPU share, so these ratios compare a CPU share with a
sample share and show order of magnitude only. Either way the gap is at least
about 23 times. The smallest pairing, the direct-arm basis against the low end
of the unattributed range, is 0.0267 over 0.00111 (0.015 over 13.46,
unrounded), or 24.0, and 23 to 25 over the 0.0145 to 0.0155 spread of the
`content_hash` figure. On the row-path basis the gap is 32 to 44 (0.0267 and
0.0361 over 0.00083).

Every non-test blake3 call reachable on the logs ingest path (3b), from
`grep -rn blake3` over ravel-ingest, ravel-codec, ravel-logseg, ravel-commit,
ravel-object-store, ravel-otlp and ravel-types (all under `src`), tests
excluded:

| Call | What is hashed | Typical input | Frequency |
|---|---|---|---|
| `ravel-ingest/src/log_shard.rs` 1546, 1551 | the whole encoded RLOG data object | the object (198 objects of about 10,101 rows in the run above) | per object |
| `ravel-codec/src/bloom.rs` `key_hash` (line 205), reached from the bloom build in `ravel-logseg/src/writer.rs` | seed (8 bytes), column id (4 bytes) and one token | 12 bytes plus the token, a short word or value | reached: `WriterLayout::unkeyed` uses `RlogBloomScope::All` (`ravel-ingest/src/storage_layout.rs` lines 96 to 101) and token blooms are on by default (`writer.rs` line 616). Every distinct key is hashed once per block when the filter is built (`bloom.rs` lines 860 to 870): a key is staged either in the arena or, past the arena limit, in the overflow `HashSet` (line 436, `insert_overflow` at lines 540 to 545), and either way duplicates are dropped before `key_hash` runs |
| `ravel-types/src/logstream.rs` `log_stream_id_from_preimage` (line 172), called at `ravel-otlp/src/logs_normalize.rs` line 487 (row arm) and `ravel-otlp/src/logs_direct.rs` line 1268 (direct arm) | the domain string `ravel-logstream-v1` (18 bytes) plus the stream preimage (resource attributes, scope name and version, scope attributes) | 18 bytes plus a short preimage | once per `ScopeLogs` in both arms |
| `ravel-types/src/lib.rs` `TenantHashScheme::hash` (lines 175 and 181), through `TenantId::hash` | the tenant id (v1 adds a 15-byte domain; v2 is keyed) | the tenant id string, a few bytes | per request: `ravel-ingest/src/log_router.rs` runs it three times on each routed write (lines 691, 695 and 696); I did not count the requests the bench issues |
| `ravel-ingest/src/idempotency.rs` `keyhash32` (line 237) | domain, tenant id and client key | under 128 bytes of client key plus the tenant id | not reached: it runs only for a request carrying an idempotency key, and the bench's request builder (`benches/common/logs_ingest_cpu.rs` lines 2495 to 2502) sets none |

`ravel-codec/src/key_idx.rs` `key8_bytes` (line 115, called through
`key8_of` in `ravel-logseg/src/key_index.rs` line 75, which
`ravel-logseg/src/writer.rs` calls at line 4219) is not reached at the default
shape.
`writer.rs` computes `key8` only when `index.key(slot)` is `Some`, which needs a
declared key field. Both benches leave `declare_typed_columns` false
(`logs_ingest_cpu.rs` line 1649; `logs_ingest_alloc.rs` line 977 builds its
config from `RunConfig::default()`), so no key field is declared.

The other matches are not on the logs ingest path: `span_shard.rs`,
`span_router.rs` (traces), `metrics_meta_sink.rs` (metrics), `didx.rs` (count
index objects, 506, 556, 1164), `erasure.rs` (compaction input set hashes),
`SeriesId::compute` in `ravel-types/src/lib.rs` line 454 (metrics series
identity), `logstream.rs` `log_stream_id` (called outside the ingest path,
from tests and oracle code), the `blake3::derive_key` calls in
`ravel-types/src/lib.rs` (lines 155 and 167, run once when the tenant key
fingerprint or the v2 tenant hash scheme is built, not per request), and
`tokenizer.rs` `tables_digest`, whose only non-test caller is the query side
`count_index_read.rs`. The matches in `page.rs`, `record.rs`,
`compat_signal_tests.rs`, `logstream.rs` line 384 (inside its test module),
`writer.rs` line 6213, `logs_normalize.rs` line 1649 and the `bloom.rs` tests
are test code.
`ravel-object-store/src` has one doc-comment match (`lib.rs` line 126) and no
call.

Verdict (3c): the content hash share, 0.00083 on the row-path basis and about
0.0011 on the direct-arm basis, is below half of the unattributed share
(0.0267 to 0.0361), so the content hash of whole data objects is not the
source. The candidates are the small-input calls the table marks reached: the
bloom `key_hash`, the stream-id hash and the per-request tenant hash. No
measurement here singles one out, so none is named as the source.

## Reproduction

Commands run, from the repository root unless a directory is named, with
`RUSTFLAGS` unset and `CARGO_BUILD_JOBS=4`:

```sh
mkdir -p .gate-logs
(cd crates/ravel-bench && cargo profile-build --bench logs_ingest_alloc)
cp <cargo target dir>/release/build/ravel-bench/<hash>/out/logs_ingest_alloc-<hash> \
  .gate-logs/logs_ingest_alloc-17e9a28
RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV=.gate-logs/run3.tsv \
  .gate-logs/logs_ingest_alloc-17e9a28 --shape cluster --seed 18774 \
  --arms row,direct --sample-hz 997 --samples-ratio-band 0.10,0.35 \
  --lines 200000
(cd crates/ravel-bench && cargo profile-build --bench logs_ingest_cpu)
cp <cargo target dir>/release/build/ravel-bench/<hash>/out/logs_ingest_cpu-<hash> \
  .gate-logs/logs_ingest_cpu-17e9a28
.gate-logs/logs_ingest_cpu-17e9a28 --shape cluster --lines 2000000
```

The `--seed` option takes decimal only (`0x4956` is 18774 and is rejected as
`cannot parse "0x4956"`). Runs 1 and 2 add `--samples-band 25000,50000
--direct-samples-band 15000,50000` and `--lines 2000000`, with the TSV
variable `RAVEL_BENCH_PROFILE_UNATTRIBUTED_TSV=.gate-logs/run<N>.tsv`. The
tables above were produced from `.gate-logs/logs_ingest_alloc-b0f5720`; the
rebuilt `.gate-logs/logs_ingest_alloc-17e9a28` has the same symbol and program
header addresses and the same 8,353 FDEs. Its run 3 command printed 19 and 23
unattributed samples (row, direct), against 19 and 18 in the table above. Of
those 42, 39 resolved to `blake3_compress_in_place_avx512` and 3 were in the
row-arm `no_leaf` row, where the original run 3 had none and the two large
runs had 1 in 385. Whether 3 in 19 is noise at 200,000 lines or a difference
of the rebuilt executable is not established. The analysis ran `readelf -lW`, `nm -n`, `nm -S`,
`readelf --debug-dump=frames` and `addr2line -f -C -e` on those executables
and the TSV files `.gate-logs/run<N>.logs_ingest_alloc_<arm>.tsv`, none
committed.
