# Allocator share of logs ingest CPU (`logs_ingest_alloc`)

`logs_ingest_alloc` (crates/ravel-bench/benches/logs_ingest_alloc.rs, issue
#5195, task T4) runs one `logs_ingest_cpu` repetition per decode arm under
the pprof lane of `ravel_bench::profiling` and reports the share of CPU
samples whose leaf frame is an allocator symbol. It changes no production
behaviour. The harness is the one `logs_ingest_cpu` uses
(benches/common/logs_ingest_cpu.rs); the test target
crates/ravel-bench/tests/logs_ingest_alloc.rs pins the argument parsing, the
band scaling and the checks.

## Running it

The bench needs the `profiling` feature and a frame-pointer build. Build it
with the `profile-build` alias (release, `--features profiling`,
`-C force-frame-pointers=yes` through `build.rustflags`) from
`crates/ravel-bench`, with `RUSTFLAGS` unset, and run the executable cargo
reports:

```sh
cd crates/ravel-bench
CARGO_BUILD_JOBS=4 cargo profile-build --bench logs_ingest_alloc \
  --message-format json > /path/to/build.json
BIN=$(jq -r 'select(.executable != null and .target.name == "logs_ingest_alloc") | .executable' /path/to/build.json)
"$BIN"                                  # both arms, default bands
"$BIN" --arms direct --lines 500000     # one arm, samples band scaled
```

A build without the feature exits 2 and names the feature and the alias. A
binary with fewer frame-pointer prologues than `MIN_FP_PROLOGUES` is refused
(exit 1) before any run, by the same check `ProfileSession::from_env` runs
(`frame_pointer_build_check`).

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `--shape cluster\|grouped` | `cluster` | Request shape, as in `logs_ingest_cpu`. The default bands are stated for `cluster`. |
| `--lines N` | 2,000,000 | Lines per repetition. Scales the default samples bands linearly. |
| `--seed N` | `0x4956` | Fixture seed. |
| `--arms row,direct` | both | Arms to run; the row arm runs first whatever the order given. |
| `--samples-band LO,HI` | 25,000 to 50,000 | Row arm samples band, used as given (not scaled). |
| `--alloc-share-band LO,HI` | 0.05 to 0.30 | Row arm allocator share band. |
| `--direct-samples-band LO,HI` | 15,000 to 50,000 | Direct arm samples band, used as given. |
| `--direct-alloc-share-band LO,HI` | 0.03 to 0.30 | Direct arm allocator share band. |

Each arm builds its fixture, runs one unprofiled repetition, then one
profiled repetition. In the profiled one a `WindowProbe` opens a
`ProfileSession` (`to_path`, 997 Hz) just before the timed window's first
process CPU read and finishes it with `finish_with_leaf_share` just after the
last, so the profile covers the same span as the process CPU figure. The
flamegraph of each arm is written next to the `out` directory that holds the
bench executable, as `logs_ingest_alloc-row.svg` and
`logs_ingest_alloc-direct.svg`.

Output is a text table on stderr and one JSON object on stdout, both
carrying, per arm: samples, expected samples (997 times the profiled
repetition's process CPU seconds) and their ratio, the unattributed share,
the allocator share, process CPU per line of each repetition, and allocator
µs per line (the share times the unprofiled CPU per line); the four bands;
the flags; and every check with pass or fail. Exit 1 when any check fails.

Checks: `profiling_feature`, `frame_pointers`, and per arm
`<arm>_samples_in_band`, `<arm>_unattributed_share_max` (at most
`MAX_UNATTRIBUTED_SHARE`, 0.02), `<arm>_alloc_share_in_band`,
`<arm>_profiled_harness_checks` and `<arm>_unprofiled_harness_checks` (every
`logs_ingest_cpu` check the repetition evaluated passed). Whether the direct
arm's share is below the row arm's is printed and put in the JSON as
`direct_share_below_row`, and is not a check.

## What the share means

- A sample is classified by its innermost attributed frame: the first name,
  innermost first, that is not an unresolved placeholder. pprof lists a
  sample's frames innermost first and each frame's inlined functions
  innermost first; `finish_with_leaf_share` flattens them in that order.
  pprof 0.15 leaves the frames of its own unwind call (`trace`,
  `trace_unsynchronized`, `Trace::trace`) at the head of each stack when they
  are not inlined into its signal handler; `without_sampler_frames` removes
  them before both the attribution check and the classification.
- A leaf is an allocator symbol when `frame_is_allocator` accepts it: the
  name after the last `::` contains `_rjem_`, starts with `je_`, `arena_`,
  `tcache_`, `extent_` or `large_`, or is (or ends in `_` followed by) one of
  `malloc`, `calloc`, `realloc`, `free`, `sdallocx`, `mallocx`, `rallocx`,
  `__rust_alloc`, `__rust_dealloc`, `__rust_realloc`, `__rust_alloc_zeroed`.
- Leaf frames only. A `memcpy` that moves bytes into a fresh allocation, drop
  glue that walks a structure before freeing it, and the callers that decide
  to allocate are not counted. The share is the time inside allocator code,
  not the cost of allocating.
- Unattributed samples stay in the denominator.
- pprof's blocklist (`libc`, `libgcc`, `pthread`, `vdso`) drops a sample
  whose interrupted address is in one of those libraries, so time in libc's
  `memcpy` or in a syscall wrapper is missing from the profile. The samples
  ratio exposes every such loss, whatever its cause.
- The profiler runs on the threads it profiles, so the share is applied to the
  unprofiled repetition's CPU per line to give allocator µs per line.

## Pre-registered bands

| Figure | Arm | Band | Source |
|---|---|---|---|
| Samples, 2,000,000 cluster lines | row | 25,000 to 50,000 | issue #5195, comments 7728413577 and 7856754426 |
| Allocator share | row | 0.05 to 0.30 | issue #5195, comments 7728413577 and 7856754426 |
| Samples, 2,000,000 cluster lines | direct | 15,000 to 50,000 | issue #5195, comments 7728413577 and 7856754426 |
| Allocator share | direct | 0.03 to 0.30 | issue #5195, comments 7728413577 and 7856754426 |
| Unattributed share | both | at most 0.02 | `MAX_UNATTRIBUTED_SHARE`, crates/ravel-bench/src/profiling.rs |
| Direction: direct share below row share | both | reported, not checked | issue #5195, comments 7728413577 and 7856754426 |

## Measured run, 2026-12-19

Host: amd64 fleet executor, AMD EPYC 9R14, nproc 16, x86_64. Binary built
with `cargo profile-build --bench logs_ingest_alloc` from commit `b4d0fc6`
(the bench, the profiling changes and the tests; the commit that adds this
document changes no code the run executes). Frame-pointer check: 7,407
prologues (floor 4,800). Default flags: cluster shape, 2,000,000 lines, seed
`0x4956`, both arms. Load average before `0.37 5.74 5.13`, after
`2.28 5.44 5.06` (the 5- and 15-minute figures carry the release build that
finished a few minutes before the run). Exit 1.

| Figure | Row | Band | Result | Direct | Band | Result |
|---|---|---|---|---|---|---|
| Samples | 6,969 | 25,000 to 50,000 | miss | 5,488 | 15,000 to 50,000 | miss |
| Expected samples (997 x profiled CPU s) | 36,715 | | | 26,901 | | |
| Samples / expected | 0.190 | | | 0.204 | | |
| Unattributed share | 0.0283 | at most 0.02 | miss | 0.0370 | at most 0.02 | miss |
| Allocator share | 0.0245 | 0.05 to 0.30 | miss | 0.0069 | 0.03 to 0.30 | miss |
| Unprofiled CPU µs/line | 18.357 | | | 13.458 | | |
| Profiled CPU µs/line | 18.413 | | | 13.491 | | |
| Allocator µs/line | 0.450 | | | 0.093 | | |
| Harness checks, both repetitions | pass | | held | pass | | held |

Direction: the direct arm's share (0.0069) is below the row arm's (0.0245):
held.

Every band missed, and the bands stay where they were registered. Two
findings bear on reading the shares, and neither is resolved here:

- Samples ratio of 0.19 to 0.20. Four in five expected samples are missing.
  The profiler's own cost does not explain it: profiled and unprofiled CPU
  per line differ by 0.3% in each arm. The blocklist explains little of it in
  the test target's small run (0.48 with it, 0.53 without, one client,
  unoptimised build), and in that run the ratio fell as clients were added
  (0.47 to 0.48 at one client, 0.29 at four; this run uses 32). The
  mechanism is not established. A share is a ratio of surviving samples, so
  it is unbiased only if the loss does not depend on what code was running.
- The classifier misses part of jemalloc. pprof resolves jemalloc's inlined
  internals as names of their own, innermost first, and many match no rule
  above: the row arm's flamegraph has frames named `isdalloct`, `isfree`,
  `imalloc_body` and `cache_bin_alloc`. A sample whose leaf is one of those
  is not counted. As a
  diagnostic only, the samples under the Rust allocator shims
  (`__rust_alloc`, `__rust_dealloc`, `__rust_realloc`, `__rust_alloc_zeroed`,
  inclusive, summed from each arm's flamegraph) are 580 of 6,969 (0.083) in
  the row arm and 142 of 5,488 (0.026) in the direct arm. That figure is not
  the leaf share either (it counts nothing the shims do not reach and
  includes shim code), and the bench does not report it.
