# A cheaper scratch round trip for the scatter route (issue #4976)

[scatter-regroup-2026-12-07.md](scatter-regroup-2026-12-07.md) split the
scatter route's regroup and found the scratch round trip, the spill's push
into scratch extents (`ExtentWriter::push_pieces`) and the build's read
back (`ExtentReader::read_entries`), at 5.67 us/record of the 4 GiB run.
This file changes the scratch extent's codec and read path one step at a
time on the same fixture. The route's output must not change by one byte.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 7R13, 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet executor shared with other sessions' builds |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Source | baseline binaries built from commit 1de2ac2f4e8a, copied to `.gate-logs/bin/{rel,prof}-base` |
| Timing build | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile` |
| Profile build | `cd crates/ravel-bench && env -u RUSTFLAGS CARGO_BUILD_JOBS=4 cargo profile-build --bin rlog_compaction_profile`, run with `RAVEL_BENCH_PROFILE_SVG=<run>.svg RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`, 997 Hz |
| Store | in-memory `MemoryStore` behind a timing wrapper; scratch on the local disk under `.gate-logs/scratch/<run>`, a fresh directory per run, removed after it |
| Workers | one: 1 spill worker, 1 range worker, 1 encode task, each pinned with `taskset -c <cpu>` |
| Concurrency | up to three runs at once, each on its own physical core (vCPU 2, 4 or 6; vCPU n and n+8 are SMT siblings, so 10, 12 and 14 stay idle for them) |
| Load average | 1-minute load average read just before each run and just after |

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
record.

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

The earlier file's 4 GiB run had push 3.00 and read back 2.67 (5.67).
Identity in every baseline run: 19 L1 segment keys, segments blake3
`98f7cce8e05a577c2f09458ae712d5de01b10b6b6bc3a26df2ee1c1b1c7e8d1d`, record
blake3 `4aaeeca60062fbe20095d2bc2cfeb9717b706549aa5c652c78b0f4c0db7e52f3`.
