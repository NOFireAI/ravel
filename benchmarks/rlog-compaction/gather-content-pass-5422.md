# The run gather stops running a second content pass (issue #5422)

PARTIAL. Measured on 2026-12-25. `BlockPlan::gather_runs` used to end with the
full content check of the batch it had just built. It now runs the structural
checks only. On the cluster fixture total spill CPU fell from 3.541 to 3.496 us
per input row, a fall of 0.045 (medians of three runs a side). The bar was 0.06
and the floor 0.03, so the change is kept. The output was identical in every
run.

The run documents and the commands are in `gather-content-pass-5422/`. Unless a
table says otherwise, a before or after figure is computed from `before-1.json`
to `before-3.json` or `after-1.json` to `after-3.json` there, and a median is
over those three.

## Bands and verdicts

Both bands were fixed in the task text before any run.

| Band | Bar | Measured | Verdict |
|---|---|---|---|
| a. total spill CPU per input row, from the stage timers | falls by at least 0.06 us; 0.03 to 0.06 is PARTIAL, under 0.03 a MISS | falls by 0.045 (3.541 to 3.496, medians) | PARTIAL |
| b. output identity | equal in every run | `run.output_identity` equal in all 6 documents | HIT |

The fall does not rest on the medians alone, but the margin is small: the
lowest before (3.523, before-2) is 0.020 above the highest after (3.503,
after-3), while the three before runs span 0.026 and the three after runs
0.016.

## Stamp

| Item | Value |
|---|---|
| Host | `uname -m` x86_64, `nproc` 16, AMD EPYC 9R14, 1 thread per core |
| MemTotal | 32132556 kB |
| Kernel | 7.0.0-1014-aws |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09), cargo 1.100.0 |
| Before | commit af6fb3b, `crates/ravel-logseg/src` tree d1160df0, binary sha256 a2a0159c |
| After | `crates/ravel-logseg/src` tree ac222623, binary sha256 cc2922cc |
| Build, from `crates/ravel-bench` | `env -u RUSTFLAGS CARGO_BUILD_JOBS=4 cargo profile-build --locked --features compaction-jemalloc --bin rlog_compaction_profile` |
| Features | `profiling` (with frame pointers) and `compaction-jemalloc` |
| Cores | `taskset -c 2,4,5,7`, four different physical cores (`lscpu -e`) |
| Store | `MemoryStore`; scratch on the root volume |

This is not the host of `run-gather-5422.md`, which ran on an EPYC 7R13. The
before source here is the after source of that report, and it read 4.108 us per
row there and 3.541 here. Figures of the two reports are not comparable across
hosts; both sides of this one ran on one host.

State checked in the 6 documents:

| Precondition | Result |
|---|---|
| Same fixture | 5,979,022 input records in every run |
| Every row through the scatter route | `fallback_rows` 0 in every run |
| Spill workers | 3 in every run |
| Same work gathered | 143,207,054 run-form and 35,512,525 cell-form cells in every run |
| Unattributed samples | at most 0.04 % in every run |
| Exit code and warnings | 0 and none in every run |

## Commands

`gather-content-pass-5422/commands.txt` has each command. It is the command of
`run-gather-5422/commands.txt`, the arm that report used. The order was
before-1, after-1, after-2, before-2, before-3, after-3, one at a time with
nothing else of this task running. Each run waited for a 1-minute load average
under 1.0. There was no trial run and no run was left out.

## Spill CPU, timed

`run.scatter.stages` of each document; loads are the 1-minute averages from the
runner's log, which is not committed.

| Run | Load before / after | Spill CPU us/row | Build CPU us/row | Process CPU us/row | Spill wall s | Wall s |
|---|---|---|---|---|---|---|
| before-1 | 0.92 / 2.18 | 3.548 | 6.896 | 10.533 | 7.40 | 30.11 |
| before-2 | 0.93 / 2.05 | 3.523 | 6.915 | 10.525 | 7.34 | 29.92 |
| before-3 | 0.96 / 2.01 | 3.541 | 6.920 | 10.550 | 7.39 | 30.01 |
| **before, median** | | **3.541** | **6.915** | **10.533** | **7.39** | **30.01** |
| after-1 | 0.95 / 2.08 | 3.496 | 6.927 | 10.511 | 7.29 | 29.92 |
| after-2 | 0.98 / 1.97 | 3.487 | 6.926 | 10.502 | 7.26 | 29.87 |
| after-3 | 0.92 / 1.91 | 3.503 | 6.977 | 10.567 | 7.32 | 30.09 |
| **after, median** | | **3.496** | **6.927** | **10.511** | **7.29** | **29.92** |

The build stage, which this change does not touch, moved by 0.012 the other
way. Whole-process CPU fell 0.022 between the medians, and its before and after
runs overlap, so the saving is not resolved at that level.

## Gather part, sampled

These figures are sampled and carry no band. The sampler's rate differs by
stage, as `run-gather-5422.md` found: 348 to 351 samples per spill CPU second
here, 524 to 535 per build CPU second, against a nominal 997. The share basis
is the part's share of spill samples times the timed spill CPU.

| Run | Spill samples | Gather samples | Gather share % | Gather us/row, share basis | Gather us/row, samples / 997 | Page decode us/row, share basis |
|---|---|---|---|---|---|---|
| before-1 | 7,425 | 2,019 | 27.19 | 0.965 | 0.339 | 0.423 |
| before-2 | 7,333 | 1,998 | 27.25 | 0.960 | 0.335 | 0.423 |
| before-3 | 7,376 | 2,001 | 27.13 | 0.961 | 0.336 | 0.468 |
| **before, median** | | | | **0.961** | **0.336** | **0.423** |
| after-1 | 7,278 | 2,046 | 28.11 | 0.983 | 0.343 | 0.435 |
| after-2 | 7,260 | 1,834 | 25.26 | 0.881 | 0.308 | 0.453 |
| after-3 | 7,353 | 1,902 | 25.87 | 0.906 | 0.319 | 0.446 |
| **after, median** | | | | **0.906** | **0.319** | **0.446** |

The gather part fell 0.055 on the share basis and 0.017 as samples / 997.
after-1 reads above every before run, so the sampled part does not separate the
two sides by itself.

The batch checks alone do. In each run's flamegraph (`RAVEL_BENCH_PROFILE_SVG`,
not committed), the frames `ColumnarLogBatch::check` and `check_run_column`
under `gather_runs` held 151, 173 and 164 samples before and 49, 53 and 36
after. UTF-8 validation inside them held 16, 46 and 27 samples before and none
after. What remains is the structural checks.

## Surprise: the saving is under the prediction

The task predicted 12 to 50 worker-seconds less decode on a production unit of
140,637,919 rows. At this fixture's 0.045 us per row such a unit would save
about 6.3 CPU seconds, about half the low end. That is arithmetic, not a
measurement: a production unit's string cells may be longer or more numerous,
and nested cells, whose canonical bytes the dropped pass encoded again, do not
occur here.

## What still checks the content

Every spilled batch still passes two full content checks after the gather:
`RunBatchBuilder::take` builds each fragment through `RunLogBatch::new`, and
`ExtentWriter::push_checked` calls `RunLogBatch::validate` on it before a byte
reaches scratch. Neither changed.

## Limits

- One host, one session, three runs per side, one synthetic fixture.
- The profiler was on in all six runs and its cost is in every CPU figure.
- As `run-gather-5422.md` says of this fixture, its records all fit their
  FIELD_DIR columns, so no block has an `attrs_raw` page.
- The saving on a production unit was not measured.
