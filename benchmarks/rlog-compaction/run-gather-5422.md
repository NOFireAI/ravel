# The run gather walks only the entries a run can use (issue #5422)

Measured on 2026-12-24. The run gather of a decoded block used to visit every
FIELD_DIR entry on every row. It now builds, once per stream run, the list of
entries that can give the run a cell, and the run's rows walk that list.

On the cluster fixture total spill CPU fell 0.243 us per input row, and the
gather part fell 0.278 on the basis fixed before the after runs, a HIT against
the 0.17 bar, and 0.095 on samples divided by 997, a MISS against the 0.10
floor. In full, medians of three runs a side:

- **Total spill CPU: 4.351 to 4.108 us per input row, a fall of 0.243** (0.2425
  before the medians are rounded). It is timed and needs no sampling. This is
  the figure to carry forward.
- **Gather part, share of spill samples times timed spill CPU: 1.462 to 1.184,
  a fall of 0.278. HIT** against the 0.17 bar. This basis was fixed before the
  after runs, but after a trial run of the old binary.
- **Gather part, samples / 997: 0.507 to 0.412, a fall of 0.095. MISS** against
  the 0.10 floor.

The change touches only the gather, so the gather cannot have saved more than
the whole stage did. A fall of 0.278 attributed to it, against 0.243 for the
stage, shows that the share basis overstates the gather's saving.

Page decode stayed within its band, the output was identical in every run, and
every block took the fast path; that last count came from an uncommitted build
(see "How band d was read").

The run documents and the commands are in `run-gather-5422/`. A before or after
figure in this report is computed from `before-1.json` to `before-3.json` or
`after-1.json` to `after-3.json` there, and a median is over those three.

## Bands and verdicts

The 0.17 bar and bands b to d were fixed in the task text before any run. The
basis on which a profile share becomes us per row was fixed after one trial run
of the old binary and before the first run of the new one (see "Basis").

| Band | Bar | Measured | Verdict |
|---|---|---|---|
| a. gather part, share of spill samples times timed spill CPU | falls by at least 0.17 us per row | falls by 0.278 (1.462 to 1.184, medians) | HIT |
| a. gather part, samples / 997 | falls by at least 0.10 us per row | falls by 0.095 (0.507 to 0.412, medians) | MISS |
| b. page decode, share basis | moves by less than 0.05 us per row | moves by 0.016 (0.629 to 0.613, medians) | HIT |
| c. output identity | equal in every run | `run.output_identity` equal in all 6 documents | HIT |
| d. fast path | taken on every block of the fixture | 1,011 of 1,011 blocks, from an uncommitted build | HIT |

Total spill CPU had no band. Its fall does not rest on the medians alone: the
lowest before (4.313, before-2) is 0.185 above the highest after (4.128,
after-3). On the share basis the lowest gather before (1.448, before-1) is
0.175 above the highest after (1.273, after-3).

## Basis

On the share basis a spill part's us per row is its share of the spill stage's
samples times the spill stage's CPU per input row
(`run.scatter.stages.spill_cpu_us_per_record`). That CPU is the process CPU
clock split at the route's events, not a sample count.

`run-form-spill-diagnosis-2026-12-11.md` used samples / 997 / rows, and its
sampled totals sat within 3 % of the timed CPU. Here they do not, and the
sampler's rate was not even across stages. Samples in a stage over that stage's
CPU seconds, from the six run documents:

| Run | Spill samples | Spill CPU s | Spill samples/s | Build samples | Build CPU s | Build samples/s | Process samples | Process CPU s | Process samples/s |
|---|---|---|---|---|---|---|---|---|---|
| before-1 | 8,969 | 26.01 | 345 | 26,407 | 48.05 | 550 | 38,648 | 74.65 | 518 |
| before-2 | 8,896 | 25.79 | 345 | 25,843 | 48.21 | 536 | 38,133 | 74.58 | 511 |
| before-3 | 8,985 | 26.02 | 345 | 27,092 | 49.09 | 552 | 39,360 | 75.69 | 520 |
| after-1 | 8,517 | 24.56 | 347 | 26,176 | 47.84 | 547 | 37,965 | 73.00 | 520 |
| after-2 | 8,484 | 24.45 | 347 | 25,920 | 47.65 | 544 | 37,666 | 72.68 | 518 |
| after-3 | 8,563 | 24.68 | 347 | 26,485 | 48.20 | 549 | 38,394 | 73.48 | 522 |

A stage's samples are its rows of `run.profile.scatter_stages`; its CPU seconds
are `run.scatter.stages.spill_cpu_us_per_record` or `build_cpu_us_per_record`
times `run.records_in`. Samples are assigned by stack and CPU by time window,
so the 3,262 to 3,394 samples a run has on neither stage's stack are in neither
rate. Counting all of them as spill would give the spill 471 to 482 per second,
still below the build in every run.

So the spill was sampled at 345 to 347 per second, the build at 536 to 552 and
the process at 511 to 522, against a nominal 997. No single rate describes the
run, and the cause was not established. Neither basis is free of this: samples
/ 997 assumes a rate no stage had, and the share basis assumes that every part
of the spill was sampled at the spill's average rate, which the documents
cannot show. Total spill CPU uses no samples.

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
| before-3 | 0.91 / 2.21 | 8,985 | 4.351 | 33.61 | 1.462 | 14.41 | 0.627 |
| **before, median** | | | **4.351** | | **1.462** | | **0.629** |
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
