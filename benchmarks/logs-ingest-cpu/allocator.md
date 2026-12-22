# Allocator share of logs ingest CPU (`logs_ingest_alloc`)

The 2026-12-21 confirmation run at the 49 Hz default is readable in both arms
(see "Confirmation run, 2026-12-21" at the end). The two 2026-12-19 runs are
not readable. Two reasons hold in every one of those runs: samples were lost
at both rates (samples over expected 0.186 to 0.204 at 997 Hz and 0.643 to
0.706 at 199 Hz, against the 0.80 the pre-registration requires before a
share is read), and the unattributed share was above its 0.02 maximum in
every arm (0.025 to 0.038). The figures are in "First run, 2026-12-19: not a
measurement" and "Rerun, 2026-12-19: 997 Hz and 199 Hz on one host" below.

`logs_ingest_alloc` (crates/ravel-bench/benches/logs_ingest_alloc.rs, issue
#5195, task T4) runs one `logs_ingest_cpu` repetition per decode arm under
the pprof lane of `ravel_bench::profiling` and reports the share of CPU
samples classified as allocator code, by two rules from the same samples
(below). It changes no production behaviour. The harness is the one
`logs_ingest_cpu` uses (benches/common/logs_ingest_cpu.rs); the test target
crates/ravel-bench/tests/logs_ingest_alloc.rs pins the argument parsing, the
band scaling, the checks, the direction rule and the report keys.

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
"$BIN"                                  # both arms, 49 Hz, default bands
"$BIN" --sample-hz 997                  # both arms, 997 Hz, bands for 997 Hz
"$BIN" --sample-hz 199                  # 199 Hz; ratio band 0.55 to 0.80, a measured loss band: arms under 0.80 are unreadable
"$BIN" --arms direct --lines 500000     # one arm, samples band scaled
```

A build without the feature exits 2 and names the feature and the alias, as
does a bad argument. A binary with fewer frame-pointer prologues than
`MIN_FP_PROLOGUES` is refused (exit 1) before any run, by the same check
`ProfileSession::from_env` runs (`frame_pointer_build_check`). A harness
error (the fixture or a repetition returning an error) prints it and exits 1.

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `--shape cluster\|grouped` | `cluster` | Request shape, as in `logs_ingest_cpu`. The default bands are stated for `cluster`. |
| `--lines N` | 2,000,000 | Lines per repetition. Scales the default samples bands linearly. |
| `--seed N` | `0x4956` | Fixture seed. |
| `--arms row,direct` | both | Arms to run; the row arm runs first whatever the order given. |
| `--sample-hz N` | 49 | Sampling rate of the profiled repetition (`ProfileSession::to_path_with_hz`). Scales the default samples bands linearly. |
| `--samples-band LO,HI` | 25,000 to 50,000 | Row arm samples band, used as given (not scaled). |
| `--alloc-share-band LO,HI` | 0.05 to 0.30 | Row arm allocator share band (inline-chain rule). |
| `--direct-samples-band LO,HI` | 15,000 to 50,000 | Direct arm samples band, used as given. |
| `--direct-alloc-share-band LO,HI` | 0.015 to 0.30 | Direct arm allocator share band (inline-chain rule). |
| `--samples-ratio-band LO,HI` | 0.80 to 1.05 at 49 Hz, 0.10 to 0.35 at 997 Hz, 0.55 to 0.80 at 199 Hz | Samples over expected samples, both arms. The 199 Hz band is a measured loss band (sources under "Pre-registered bands"): an arm under 0.80 is unreadable. At any other rate it has no default and must be given. |
| `--allow-unverified-frame-pointers` | off | Lets an arm be read on a build whose `frame_pointers` check was not evaluated. Takes no value. A refused build stays unreadable. |

Each arm builds its fixture, runs one unprofiled repetition, then one
profiled repetition. In the profiled one a `WindowProbe` opens a
`ProfileSession` (`to_path_with_hz`) just before the timed window's first
process CPU read and finishes it with `finish_with_leaf_share` just after the
last, so the profile covers the same span as the process CPU figure. The
probe also records the wall seconds from just after the sampler starts to
just before it stops. The flamegraph of each arm is written to the parent of
the directory that holds the bench executable, as `logs_ingest_alloc-row.svg`
and `logs_ingest_alloc-direct.svg`; the table prints the path.

Output is a text table on stderr and one JSON object on stdout. Both carry
the rate and, per arm: samples; expected samples (the rate times the
profiled repetition's process CPU seconds); their ratio; the profiled wall
seconds and samples per wall second; the unattributed share; the allocator
share by the inline-chain rule and by the leaf rule; process CPU per line of
each repetition; and allocator µs per line (the inline-chain share times the
unprofiled CPU per line), which is printed, and is non-null in the JSON, only
when the arm is readable. They also carry the bands, the flags and every
check with one of three results: pass, fail, or not evaluated (`pass`,
`fail` and `not_evaluated` in the JSON). A check that was not evaluated counts
neither as a pass nor as a failure. The bench exits 1 when any evaluated
check fails, and `ok` in the JSON is false then. Exit 0 means every evaluated
check passed. At 997 Hz with its ratio band (0.10 to 0.35) that
never includes the allocator share bands: an arm whose ratio check passes is
below the 0.80 readable floor described below, and an arm whose ratio check
fails makes the run exit 1. At 199 Hz with its default ratio band (0.55 to
0.80) the same holds for every ratio in the band below 0.80.

The `frame_pointers` check is not evaluated, not passed, when
`frame_pointer_build_check` cannot verify the executable (a host that is not
x86_64, or an executable that is not ELF). Without
`--allow-unverified-frame-pointers` every arm is then unreadable, with the
reason `frame_pointers not evaluated`; the arms still run, and the bench prints
one stderr line before the first arm saying so. The `frame_pointers` check
does not fail the run itself: a check that is not evaluated is neither a pass
nor a failure. Without the flag, it also blocks the allocator share bands, so
with the flag off the share bands are not evaluated either and cannot fail the
run. With the flag, the `frame_pointers` check no longer blocks reading; a
refused build is unreadable either way. The text table prints `build not
verified` whenever the check was not evaluated, and the JSON carries
`frame_pointers_verified` (true only when the check verified the executable)
and the flag under `flags`. On a host that is not x86_64 no arm is readable
without the flag. On an x86_64 ELF build nothing changes in the checks,
readability or exit code; the two new JSON fields, `frame_pointers_verified`
and `flags.allow_unverified_frame_pointers`, are present there too.

Checks: `profiling_feature`, `frame_pointers`, and per arm
`<arm>_samples_in_band`, `<arm>_samples_ratio_in_band`,
`<arm>_unattributed_share_max` (at most `MAX_UNATTRIBUTED_SHARE`, 0.02),
`<arm>_alloc_share_in_band`, `<arm>_profiled_harness_checks` and
`<arm>_unprofiled_harness_checks` (every `logs_ingest_cpu` check the
repetition evaluated passed). Every check except the two allocator share
bands is a validity check. An arm is readable (`readable` in the JSON) when
every validity check of the build and the arm passed, except that with
`--allow-unverified-frame-pointers` a `frame_pointers` check that was not
evaluated does not block reading, and its samples over expected is at least
`MIN_READABLE_SAMPLES_RATIO`, 0.80 (issue #5195, comment 7858149854),
whatever ratio band was passed: at 997 Hz the ratio band is 0.10 to 0.35, so
an arm can pass every validity check there and still not be readable, as it
can at 199 Hz with the default 0.55 to 0.80 band at every ratio in the band
below 0.80. An arm's `<arm>_alloc_share_in_band` check is evaluated only when the arm is
readable; otherwise it is not evaluated and its detail names the same
reasons the direction gives below. The JSON field
`alloc_share_evaluated_arms` lists the arms whose share band was evaluated,
so a run that evaluated none shows an empty list. Whether the direct arm's
inline-chain share is below the row
arm's is reported, not checked, and only when both arms are readable: then
the JSON has `direct_share_below_row`. Otherwise the table prints `not
evaluated` with the reasons, the checks that block reading and, when the
ratio is below the floor, `<arm>_samples_ratio <ratio> below
MIN_READABLE_SAMPLES_RATIO 0.80`, and the JSON has `direction_not_evaluated`
listing the same reasons.
An arm that is not readable prints the same reasons in place of its
allocator µs per line.

## What the shares mean

- pprof lists a sample's physical frames innermost first and each physical
  frame's symbols innermost inlined function first. Before classifying, the
  leading run of the sampler's own frames is removed
  (`without_sampler_frames`): a physical frame is the sampler's when its
  physical function, the last symbol of its inline chain, holds a path under
  `pprof::profiler::perf_signal_handler` or `pprof::backtrace::`, or starts
  with `backtrace::backtrace::`. Removal stops at the first frame that is not
  the sampler's.
- A sample with no attributed symbol (only `Unknown`, `[unknown]`, `??` or
  empty names) is unattributed and stays in the denominator of every share.
- Leaf rule: the sample matches when its innermost attributed symbol is an
  allocator symbol.
- Inline-chain rule, the primary share: the sample matches when any
  attributed symbol of its innermost attributed physical frame is an
  allocator symbol. A jemalloc internal such as `isdalloct` inlined into an
  `_rjem_` entry point counts; an allocator frame further out than the
  innermost attributed physical frame does not. Every sample the leaf rule
  counts, this rule counts.
- `frame_is_allocator`: a name with no `::` is treated as a C symbol (an
  unoptimised build resolves some inlined Rust functions under bare names;
  the release diagnostic below resolved Rust frames as paths) and matches when it
  contains `_rjem_`, starts with `je_`, `arena_`, `tcache_`, `extent_` or
  `large_`, or is (or ends in `_` followed by) one of `malloc`, `calloc`,
  `realloc`, `free`, `sdallocx`, `mallocx`, `rallocx`, `__rust_alloc`,
  `__rust_dealloc`, `__rust_realloc`, `__rust_alloc_zeroed`. A name with
  `::` matches only as `alloc::alloc::` followed by one of the four
  `__rust_*` shims, so `ravel_codec::bloom::arena_entry` does not match.
  rustc 1.100 names the shims `__rustc::__rust_alloc` and so on, which this
  rule does not match: a sample whose innermost attributed physical frame is
  the inlined shim chain above `_rjem_malloc` is not counted (2 of 1,412
  samples in the diagnostic run below).
- Not counted under either rule: a `memcpy` that moves bytes into a fresh
  allocation, drop glue that walks a structure before freeing it, and the
  callers that decide to allocate. The share counts samples whose innermost
  attributed frame is allocator code; it is not the cost of allocating.
- pprof's blocklist (`libc`, `libgcc`, `pthread`, `vdso`) drops a sample
  whose interrupted address is in one of those libraries, so time in libc's
  `memcpy` or in a syscall wrapper is missing from the profile. pprof's
  signal handler also drops a tick when its profiler lock is held. The
  samples ratio shows the total loss, not which code paths lost samples.
- The profiler runs on the threads it profiles, so the share is applied to the
  unprofiled repetition's CPU per line to give allocator µs per line.

## Pre-registered bands

| Figure | Arm | Band | Source |
|---|---|---|---|
| Samples, 2,000,000 cluster lines, 997 Hz | row | 25,000 to 50,000 | issue #5195, comments 7728413577 and 7856754426 |
| Samples, 2,000,000 cluster lines, 997 Hz | direct | 15,000 to 50,000 | issue #5195, comments 7728413577 and 7856754426 |
| Samples, 2,000,000 cluster lines, 199 Hz | row | 4,990 to 9,980 (the 997 Hz band times 199/997) | issue #5195, comment 7858149854 |
| Samples, 2,000,000 cluster lines, 199 Hz | direct | 2,990 to 9,980 (the 997 Hz band times 199/997; the code default is 2,994 to 9,980, see below) | issue #5195, comment 7858149854 |
| Samples, 2,000,000 cluster lines, 49 Hz (the default) | row | 1,229 to 2,457 (the 997 Hz band times 49/997) | issue #5337, comment 7909631427, scaled from issue #5195 comments 7728413577 and 7856754426 |
| Samples, 2,000,000 cluster lines, 49 Hz (the default) | direct | 737 to 2,457 (the 997 Hz band times 49/997) | issue #5337, comment 7909631427, scaled from issue #5195 comments 7728413577 and 7856754426 |
| Samples over expected, 49 Hz (the default) | both | 0.80 to 1.05; measured 0.8785 to 0.9166 in eight arm runs on two hosts | issue #5337, comments 7909631427 (band), 7905858966 (T9) and 7885251208 (T2) |
| Samples over expected, 997 Hz | both | 0.10 to 0.35 | issue #5195, comment 7858149854 |
| Samples over expected, 199 Hz | both | 0.55 to 0.80, a measured loss band: an arm under 0.80 is unreadable; measured 0.6372 to 0.7094 | issue #5337, comment 7966960584 (band); benchmarks/profiling/lanes-stage0.md, runs sw-199-1 and sw-199-2 (row 0.6379 and 0.6372, direct 0.7094 and 0.7093); "Rerun, 2026-12-19" below (0.643 to 0.706); benchmarks/profiling/rerun-two-hosts-ravel-fleet-amd64-3.md, runs 2 and 4 (row 0.6466 and 0.6399, direct 0.7057 and 0.7014) |
| Samples per wall second, 997 Hz, row against direct | both | within 15% of each other (reported, not a bench check) | issue #5195, comment 7858149854 |
| Unattributed share | both | at most 0.02 | `MAX_UNATTRIBUTED_SHARE`, crates/ravel-bench/src/profiling.rs |
| Allocator share, inline-chain rule | row | 0.05 to 0.30, read only when the arm is readable (at 199 Hz with the default ratio band, an arm under 0.80 is not) | issue #5195, comments 7728413577, 7856754426 and 7858149854 |
| Allocator share, inline-chain rule | direct | 0.015 to 0.30 (floor lowered from 0.03: seven T9 direct readings were 0.0208 to 0.0385, and at 49 Hz an arm keeps about 1,200 samples, where a share of 0.025 has a binomial standard deviation of about 0.0045), read only when the arm is readable (at 199 Hz with the default ratio band, an arm under 0.80 is not) | issue #5195, comments 7728413577, 7856754426 and 7858149854; floor from issue #5337, comment 7909631427 |
| Direction: direct share below row share | both | reported, not checked, only when both arms are readable (see "readable" above) | issue #5195, comments 7728413577, 7856754426 and 7858149854 |

The registered 199 Hz direct band starts at 2,990, the product 15,000 x
199/997 = 2,993.98 rounded to the nearest ten. With no `--direct-samples-band`
flag the bench scales the 997 Hz band by the rate itself and uses the
unrounded product, which its table prints as 2,994; the test
`default_samples_bands_scale_with_lines_and_rate_and_given_ones_do_not` pins
that. The row band's products, 4,989.97 and 9,979.94, round to the registered
4,990 and 9,980 either way. The reruns below passed the registered 2,990 as a
flag.

## First run, 2026-12-19: not a measurement

Host: amd64 fleet executor, AMD EPYC 9R14, nproc 16, x86_64. Binary built
with `cargo profile-build --bench logs_ingest_alloc` from commit `b4d0fc6`,
before the fixes above: it classified by the leaf rule only, its
`frame_is_allocator` applied the prefix and suffix rules to Rust paths, and
it had no samples ratio check. Frame-pointer check: 7,407 prologues (floor
4,800). Default flags: cluster shape, 2,000,000 lines, seed `0x4956`, both
arms, 997 Hz. Load average before `0.37 5.74 5.13`, after `2.28 5.44 5.06`.
Exit 1.

This run is not a measurement, for two reasons: about one in five expected
samples arrived (samples over expected 0.190 row and 0.204 direct), and the
unattributed share was above its 0.02 maximum in both arms (0.0283 and
0.0370). Its figures are kept as recorded:

| Figure | Row | Direct |
|---|---|---|
| Samples | 6,969 | 5,488 |
| Expected samples (997 x profiled CPU s) | 36,715 | 26,901 |
| Samples / expected | 0.190 | 0.204 |
| Unattributed share | 0.0283 | 0.0370 |
| Allocator share, leaf rule, old classifier | 0.0245 | 0.0069 |
| Unprofiled CPU µs/line | 18.357 | 13.458 |
| Profiled CPU µs/line | 18.413 | 13.491 |
| Harness checks, both repetitions | pass | pass |

The direction was not evaluated: validity checks failed in both arms.

## Diagnostic run: jemalloc internals and the inline chain

Before relying on the inline-chain rule, a build of the bench with a
temporary frame dump (not committed) ran both arms at 200,000 lines and 997
Hz and wrote every sample's first six physical frames with their symbols.
Every innermost physical frame that held one of `isdalloct`, `isfree`,
`ifree`, `imalloc`, `imalloc_body`, `isalloc`, `sdallocx_default` or a
`cache_bin_alloc` form also held an `_rjem_` symbol as its physical function,
for example `cache_bin_alloc_impl ; cache_bin_alloc ; tcache_alloc_small ;
arena_malloc ; arena_ralloc_move_helper ; _rjem_je_arena_ralloc` and
`sz_size2index_lookup_impl ; sz_size2index_lookup ; sz_size2index ;
arena_sdalloc ; isdalloct ; _rjem_je_arena_ralloc`: 8 samples matched those
names, all 8 in a frame with an `_rjem_` symbol, none without. The same dump
held 8 samples whose innermost frame began with
`ravel_codec::bloom::arena_entry`, which the old classifier counted as
allocator code. No stack in that release build held a pprof or
`backtrace::backtrace::` frame; the 44 unattributed samples were all
one-frame stacks named `Unknown`.

## Rerun, 2026-12-19: 997 Hz and 199 Hz on one host

Host: amd64 fleet executor, AMD EPYC 9R14, nproc 16, x86_64. Binary
built once with `cargo profile-build --bench logs_ingest_alloc` from wip
commit `7d126ae`, copied to a path naming that commit, and run four times.
Commit `11bac0e` differs from `7d126ae` only in this file,
crates/ravel-bench/PROFILING.md, and doc comments and one unit test in
crates/ravel-bench/src/profiling.rs, none of which the bench executes. The
commit after `11bac0e` adds `MIN_READABLE_SAMPLES_RATIO`, which changes which
figures the report prints (the direction and allocator µs per line), not
what the bench measures. Frame-pointer check: 7,414 prologues (floor 4,800).
Flags: cluster shape, 2,000,000 lines, seed `0x4956`, both arms (32
clients), the share bands 0.05 to 0.30 (row) and 0.03 to 0.30 (direct), and
per rate:

- 997 Hz: `--samples-band 25000,50000 --direct-samples-band 15000,50000
  --samples-ratio-band 0.10,0.35`
- 199 Hz: `--samples-band 4990,9980 --direct-samples-band 2990,9980
  --samples-ratio-band 0.80,1.05`

Each run started once the one-minute load average was below 1.0; before
run 1 no other process on the host was using CPU. Every run exited 1.

| Run | Rate | Load average before | Load average after |
|---|---|---|---|
| 1 | 997 | `0.80 6.45 6.60` | `1.76 5.85 6.39` |
| 2 | 199 | `0.90 5.12 6.11` | `2.85 5.07 6.05` |
| 3 | 997 | `0.96 4.07 5.63` | `1.82 3.84 5.47` |
| 4 | 199 | `0.86 3.30 5.21` | `1.38 3.08 5.03` |

The 5- and 15-minute figures carry the release build that finished before
run 1.

| Run | Arm | Rate | Samples | Expected | Ratio | Wall s | Samples / wall s | Unattributed | Inline-chain share | Leaf share |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | row | 997 | 7,145 | 38,050 | 0.188 | 9.260 | 771.6 | 0.0263 | 0.1254 | 0.0297 |
| 1 | direct | 997 | 5,562 | 27,440 | 0.203 | 7.543 | 737.4 | 0.0338 | 0.0237 | 0.0067 |
| 2 | row | 199 | 4,883 | 7,599 | 0.643 | 8.866 | 550.7 | 0.0281 | 0.1237 | 0.0270 |
| 2 | direct | 199 | 3,820 | 5,459 | 0.700 | 7.513 | 508.5 | 0.0338 | 0.0291 | 0.0086 |
| 3 | row | 997 | 6,792 | 36,523 | 0.186 | 9.046 | 750.8 | 0.0252 | 0.1169 | 0.0241 |
| 3 | direct | 997 | 5,381 | 26,479 | 0.203 | 7.494 | 718.0 | 0.0383 | 0.0206 | 0.0067 |
| 4 | row | 199 | 4,693 | 7,261 | 0.646 | 9.051 | 518.5 | 0.0290 | 0.1283 | 0.0228 |
| 4 | direct | 199 | 3,751 | 5,310 | 0.706 | 7.309 | 513.2 | 0.0360 | 0.0208 | 0.0045 |

Unprofiled and profiled process CPU per line, row then direct: run 1 18.918
and 19.082, 13.594 and 13.761; run 2 19.071 and 19.093, 13.612 and 13.716;
run 3 18.162 and 18.316, 13.249 and 13.279; run 4 18.191 and 18.243, 13.250
and 13.341. Every harness check of every repetition passed. Allocator µs per
line was not printed in any run, and the direction was not evaluated in any
run, because validity checks failed in every arm. The bench now also needs
samples over expected of at least 0.80 before it prints either; no run
reached it.

Bands:

| Band | Run 1 | Run 2 | Run 3 | Run 4 |
|---|---|---|---|---|
| Ratio 0.10 to 0.35 at 997 Hz, row / direct | held / held | | held / held | |
| Ratio 0.80 to 1.05 at 199 Hz, row / direct | | missed / missed | | missed / missed |
| Samples per wall second at 997 Hz within 15% (row against direct) | held (4.4% apart) | | held (4.4% apart) | |
| Samples, row (25,000 to 50,000 at 997 Hz; 4,990 to 9,980 at 199 Hz) | missed | missed | missed | missed |
| Samples, direct (15,000 to 50,000 at 997 Hz; 2,990 to 9,980 at 199 Hz) | missed | held | missed | held |
| Unattributed at most 0.02, row / direct | missed / missed | missed / missed | missed / missed | missed / missed |
| Allocator share, inline-chain rule | not read (997 Hz) | not a measurement (ratio band missed) | not read (997 Hz) | not a measurement (ratio band missed) |

## Reading

The 997 Hz runs replicate the first run: samples over expected 0.186 to
0.188 in the row arm and 0.203 in the direct arm, against 0.190 and 0.204.

The loss is partly rate-bound and not only rate-bound. Cutting the rate five
times raised samples over expected about 3.5 times (mean of runs 1 and 3
against mean of runs 2 and 4: 0.187 to 0.645 in the row arm, 3.45 times,
and 0.203 to 0.703 in the direct arm, 3.46 times), so most of the 997 Hz loss
goes away at the lower rate. The prediction that it would go away entirely,
0.80 to 1.05 at 199 Hz, missed in both arms and both replicates: 29.4% to
35.7% of the expected samples are still missing at 199 Hz (one minus the
ratios 0.706 and 0.643). Delivered samples per wall
second were not a fixed cap either: 718 to 772 at 997 Hz and 509 to 551 at
199 Hz, although at 199 Hz the expected rate (727 to 857 per wall second) was
about the rate delivered at 997 Hz. The mechanism of the remaining loss is
not established here.

The samples per wall second comparison held (row and direct 4.4% apart in
both 997 Hz runs) but does not separate a wall cap from proportional loss on
this workload: the two arms' expected rates per wall second were only 11.5%
and 12.5% apart, inside the same 15%.

The unattributed share was above 0.02 in every arm of every run (0.025 to
0.038), so no run is a valid profile under the bench's own checks. That
failure is not produced by the sampler-frame removal: no release-build stack
in the diagnostic run held a sampler frame.

The allocator share at 199 Hz is therefore not a measurement. As recorded,
the inline-chain share was 0.1237 and 0.1283 in the row arm and 0.0291 and
0.0208 in the direct arm, and the leaf share 0.0228 to 0.0270 (row) and
0.0045 to 0.0086 (direct), all from runs 2 and 4. In the row arm at 199 Hz
the inline-chain share is 4.6 to 5.6 times the leaf share (run 2:
0.1237 / 0.0270 = 4.58; run 4: 0.1283 / 0.0228 = 5.63). The difference is
samples the inline-chain rule counts and the leaf rule does not. The
200,000-line diagnostic run checked 8 such samples against a fixed list of
jemalloc names, so it does not establish what the rest of the difference
is.

## Confirmation run, 2026-12-21: default 49 Hz

Pre-registered on issue #5337, comment 7909631427. One run of the built
`logs_ingest_alloc` bench with no `--sample-hz` and no band flags: cluster
shape, 2,000,000 lines, seed `0x4956`, both arms, built with `cargo
profile-build --bench logs_ingest_alloc` from the commit that sets the 49 Hz
default, and run as the built binary. Host `ravel-fleet-amd64-3`, AMD EPYC 9R14, 16 CPUs,
`CONFIG_HZ=1000`. One-minute load average `0.89` before and `2.55` after
(the run began once it was below 1.0). The bands were not moved.

profiling-stats lines, verbatim:

```
profiling-stats: {"enforced":false,"expected_samples":1824.494397117,"hz":49,"label":"logs_ingest_alloc_row","leaf_named":25,"process_cpu_s":37.234579533,"refused":false,"samples":1603,"samples_ratio":0.8785995739603271,"unattributed":0,"unattributed_share":0.0,"wall_s":9.247168912}
profiling-stats: {"enforced":false,"expected_samples":1330.066001586,"hz":49,"label":"logs_ingest_alloc_direct","leaf_named":38,"process_cpu_s":27.144204114,"refused":false,"samples":1212,"samples_ratio":0.9112329753221151,"unattributed":0,"unattributed_share":0.0,"wall_s":7.531785475}
```

| Figure | Row | Row band | Row result | Direct | Direct band | Direct result |
|---|---|---|---|---|---|---|
| Sample rate used | 49 | 49 | held | 49 | 49 | held |
| Samples | 1,603 | 1,229 to 2,457 | held | 1,212 | 737 to 2,457 | held |
| Samples over expected | 0.8786 | 0.85 to 0.95 | held | 0.9112 | 0.85 to 0.95 | held |
| Unattributed share | 0 | 0 to 0.005 | held | 0 | 0 to 0.005 | held |
| Readable | yes | yes | held | yes | yes | held |
| Allocator share (inline-chain rule) | 0.1447 | 0.05 to 0.30 | held | 0.0198 | 0.015 to 0.30 | held |
| Bench exit code | 0 | 0 | held | | | |

The bench's own bands (ratio 0.80 to 1.05, unattributed at most 0.02, samples
and allocator share as above) held in both arms and `ok` is true. Other
figures: expected samples 1,824.5 (row) and 1,330.1 (direct); wall seconds
9.247 and 7.532; leaf allocator share 0.0412 and 0.0025; allocator µs per
line 2.676 and 0.267; profiled CPU µs per line 18.617 and 13.572; unprofiled
CPU µs per line 18.492 and 13.469. The direction (direct share below row
share, reported, not checked) holds: 0.0198 against 0.1447. The sample
counts are 1,603 and 1,212, under 2,000; the line count was not raised, by
the run's pre-registration.

Two figures missed the pre-registration's predictions while holding their
bands. The row ratio, 0.8786, is just under the predicted 0.88 to 0.92. The
direct allocator share, 0.0198, is under the predicted 0.025 to 0.04 and
under every direct reading of the two-host rerun before it, 0.0208 to 0.0385
(issue #5337, comment 7905858966). It has a binomial standard deviation near
0.004 at 1,212 samples, so it sits about 1.2 deviations above the 0.015
floor, not the two the floor was placed for.
