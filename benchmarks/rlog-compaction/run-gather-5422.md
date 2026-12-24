# The run gather walks only the entries a run can use (issue #5422)

Measured on 2026-12-24. The run gather of a decoded block used to visit every
FIELD_DIR entry on every row. It now builds, once per stream run, the list of
entries that can give the run a cell, and the run's rows walk that list. On the
cluster fixture the gather's CPU fell from 1.463 to 1.184 us per input row
(medians), a fall of 0.278, with identical output. All four bands are HIT.

The run documents and the commands are in `run-gather-5422/`.

## Bands and verdicts

The bands were fixed in the task text before any run. The basis on which a
profile share becomes us per row was fixed after one trial run of the old
binary and before the first run of the new one (see "Basis").

| Band | Bar | Measured | Verdict |
|---|---|---|---|
| a. gather part | falls by at least 0.17 us per row | falls by 0.278 (1.463 to 1.184, medians) | HIT |
| b. page decode | moves by less than 0.05 us per row | moves by 0.016 (0.629 to 0.613, medians) | HIT |
| c. output identity | equal in every run | `run.output_identity` equal in all 6 documents | HIT |
| d. fast path | taken on every block of the fixture | 1,011 of 1,011 blocks | HIT |

Band a does not rest on the medians alone: the lowest before (1.448, before-1)
is 0.175 above the highest after (1.273, after-3). On the other basis, samples
divided by the nominal 997 Hz, the fall is 0.095, which would be a MISS; the
next section says why that basis is not used.

## Basis

A spill part's us per row is its share of the spill stage's samples times the
spill stage's CPU per input row
(`run.scatter.stages.spill_cpu_us_per_record`). That CPU is the process CPU
clock split at the route's events, not a sample count.

`run-form-spill-diagnosis-2026-12-11.md` used samples / 997 / rows, and its
sampled totals sat within 3 % of the timed CPU. Here they do not: before-1 has
38,648 samples over 74.65 s of process CPU, 518 per second and not 997. The
kernel is built with `CONFIG_HZ=1000`, and a timer of 1.003 ms rounded up to
two ticks would fire 500 times a second; that this is the cause is inferred,
not tested. Both bases are in the table below.

A check that uses no samples: the spill stage's CPU fell from 4.351 to 4.108
us per row (medians), by 0.243.

## Stamp

| Item | Value |
|---|---|
| Host | `uname -m` x86_64, `nproc` 16, AMD EPYC 7R13, 2 threads per core |
| MemTotal | 32132612 kB |
| Kernel | 7.0.0-1011-aws |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09), cargo 1.100.0 |
| Before | commit 8635a3b, `crates/ravel-logseg/src` tree 7976f94d, binary blake3 dd155761 |
| After | `crates/ravel-logseg/src` tree d1160df0, binary blake3 75c6c939 |
| Build, from `crates/ravel-bench` | `env -u RUSTFLAGS CARGO_BUILD_JOBS=4 cargo profile-build --locked --features compaction-jemalloc --bin rlog_compaction_profile` |
| Features | `profiling` (with frame pointers) and `compaction-jemalloc` |
| Cores | `taskset -c 2,4,5,7`, four different physical cores (`lscpu -e`) |
| Store | `MemoryStore`; scratch on the root volume |

State checked in the 6 documents:

| Precondition | Result |
|---|---|
| Same fixture | 5,979,022 input records in every run |
| Every row through the scatter route | `fallback_rows` 0 in every run |
| Spill workers | 3 in every run |
| Same work gathered | 143,207,054 run-form and 35,512,525 cell-form cells in every run |
| Unattributed samples | 0 % in every run |
| Exit code and warnings | 0 and none in every run |

## Commands

`run-gather-5422/commands.txt` has each command. It is the arm B4m1 command of
`pinning-cores-5454/commands.txt` with `--scatter-spill-workers 3` added, run
with `RAVEL_BENCH_PROFILE_SVG` set and
`RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`. The order was before-1, after-1,
after-2, before-2, before-3, after-3, one at a time with nothing else of this
task running. Each run waited for a 1-minute load average under 1.0.

## Spill parts

Shares are inclusive, not leaf shares: a sample counts for the first part of
the binary's `SPILL_PARTS` rules that matches any frame of its stack. Each row
is one run, from the document of that name; loads come from the runner's log,
which is not committed.

| Run | Load before / after | Spill samples | Spill CPU us/row | Gather share % | Gather us/row | Page decode share % | Page decode us/row |
|---|---|---|---|---|---|---|---|
| before-1 | 0.99 / 2.02 | 8,969 | 4.351 | 33.28 | 1.448 | 14.46 | 0.629 |
| before-2 | 0.97 / 2.11 | 8,896 | 4.313 | 36.92 | 1.592 | 15.18 | 0.655 |
| before-3 | 0.91 / 2.21 | 8,985 | 4.351 | 33.61 | 1.463 | 14.41 | 0.627 |
| **before, median** | | | **4.351** | | **1.463** | | **0.629** |
| after-1 | 0.95 / 2.02 | 8,517 | 4.108 | 28.82 | 1.184 | 14.92 | 0.613 |
| after-2 | 0.95 / 2.07 | 8,484 | 4.089 | 27.19 | 1.112 | 14.90 | 0.609 |
| after-3 | 0.96 / 2.25 | 8,563 | 4.128 | 30.84 | 1.273 | 15.82 | 0.653 |
| **after, median** | | | **4.108** | | **1.184** | | **0.613** |

The same runs as samples / 997 / rows, and the whole compaction call:

| Run | Gather us/row | Page decode us/row | Process CPU us/row | Wall s | Spill wall s |
|---|---|---|---|---|---|
| before-1 | 0.501 | 0.218 | 12.485 | 35.65 | 9.02 |
| before-2 | 0.551 | 0.226 | 12.473 | 54.32 | 8.97 |
| before-3 | 0.507 | 0.217 | 12.659 | 35.81 | 9.02 |
| after-1 | 0.412 | 0.213 | 12.209 | 34.65 | 8.54 |
| after-2 | 0.387 | 0.212 | 12.156 | 34.52 | 8.51 |
| after-3 | 0.443 | 0.227 | 12.290 | 35.04 | 8.61 |

## How band d was read

The profile binary does not print which row loop a block took. A copy of the
tree, not committed, printed one line per run gather. Its binary ran the same
command once, without the profiler and while the gate was running, so its
times mean nothing and are not reported. It printed 1,011 lines for the listed
loop and none for the general one, and the fixture has 1,011 blocks
(`blocks/object` sum). Its output identity equals that of the 6 runs.

## Surprises

**before-2 took 54.32 s of wall time, the other five 34.5 to 35.8 s.** The extra
time is in the build stage (44.79 s against 25.4 to 26.2 s), after the gather.
Its build CPU (8.063 us per row) and its read, encode and part PUT timers are
in line with the other runs, so the time passed off the CPU and outside those
timers. The cause was not found. No band uses wall time.

**The gather's share varies more between runs than the change in page decode.**
The three before runs span 0.144 us per row and the three after runs 0.161,
while the spill CPU spans 0.038 and 0.040. The split between parts is the noisy
half of the figure, the stage's CPU the steady one.

## Limits

- One host, one session, three runs per side, one synthetic fixture. Its
  records all fit their FIELD_DIR columns, so no block has an `attrs_raw` page.
  A block that has one takes the general row loop and gains nothing.
- The profiler was on in all six runs and its cost is in every CPU figure.
- `f64` and `bool` columns hold one `Option` per row and no presence words, so
  their presence test scans the run's rows up to the first present one. String
  and integer columns use a popcount per presence word or byte.
- The saving on a production unit was not measured. The issue's prediction, 35
  to 125 worker-seconds less decode per full-hour unit, is still a prediction.
