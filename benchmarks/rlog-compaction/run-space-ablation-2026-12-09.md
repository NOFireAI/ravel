# Stream-constant cells on the scatter route (issue #3853)

A read-only review proposed run-space merge and encode for the compaction
route. Its central claim is that cells whose value is constant per stream
carry most of the route's CPU per row. This file tests that claim with
an ablation. It builds one bucket with the cluster field rule, then the same
records with every stream-constant field left out. It runs the scatter route
over both on one core. No library behaviour, format or default changes; only
the profile binary gained a shape, a drop flag and a few figures.

**Where this ran.** Every figure below was measured on the side branch
`task/bb11f92b-4244-4449-8b1a-f082fa1e2341/result`, not on `main`; the commit
ids in the stamp are on that branch. Its scatter route differs from `main`'s
in one way that bears on the figures: it carried the scratch round-trip
change of its commit 6c33882af (lz4 block scratch frames and kept read
buffers), which `main` does not have, so the spill's write and the build's
read back cost differently on `main`. The profile binary and its flags were
later ported to `main` unchanged in behaviour, with `main`'s memory-ceiling
sizing and `estimate_over_lifetime` refusal; no figure here was re-measured
there. `scatter-regroup-2026-12-07.md`, named under "Commands", is on that
branch only.

## Verdict

**Go.** With the constant fields dropped, the median CPU per input row was
0.515 of the full bucket's (10.50 against 20.39 us). The go line was 0.55
and the kill line 0.70. Each repetition's own pair was below the kill line:
0.515, 0.565 and 0.505. The 0.565 pair (repetition 2) is above the go line
and ran while another session loaded the host (load average 2.7 to 9.1, see
the run table).

B is the bucket with the constant cells removed entirely. A run-space path
that still carries them would not make them free, so 0.515 is a floor for
such a path, not its prediction.

| Figure | Measured | Per repetition | Pre-registered | Outcome |
|---|---|---|---|---|
| A, us per row | 20.39, the median of the 3 runs | 20.39, 22.11, 20.27 | 18 to 35 | inside |
| B / A | 0.515, both as the ratio of the per-arm medians and as the median of the per-repetition ratios | 0.515, 0.565, 0.505 | 0.40 to 0.55; go at or below 0.55, kill at or above 0.70 | inside, go |
| C / A | 0.902 as the ratio of the per-arm medians (18.40 over 20.39); 0.908 as the median of the per-repetition ratios | 0.935, 0.778, 0.908 | 0.85 to 1.00 | inside on both |
| D / C | not measured | - | 0.35 to 0.50 | precondition failed, see "Arm D" |

Every ratio here and under "Results" is computed from the two-decimal
figures of the run table at the end of this file. The per-repetition ratio
divides one repetition's arm by the same repetition's A.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 7R13, `MemTotal` 32,132,612 kB, kernel 7.0.0-1011-aws; fleet executor, shared during the runs with other sessions' builds and tests and with another executor's scratch read-back measurement |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Binary | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile` at commit 140858674bf1 (a merge rewrites commit ids), copied to `.gate-logs/bin/rlog_compaction_profile-release-140858674bf1`. Later commits change only tests, comments and docs |
| Store | in-memory `MemoryStore` behind the binary's timing wrapper; scratch on the local disk under `.gate-logs/scratch/<arm>-<rep>`, fresh per run and removed after it |
| Workers | one: `taskset -c 0`, 1 spill worker, 1 range worker (`--level2-workers 1`), 1 encode task, each read back from the route's events and checked by the binary |
| Order | interleaved: A, B, C, D for repetition 1, then A, B, C for repetitions 2 and 3 |
| Load average | `/proc/loadavg` 1-minute figure just before and just after each run (run table) |
| Seed | 3819 (the default) for every run |

The binary's generation of the profile shape did not change. At
`--inputs 12`, the dispatch commit's binary (3b4040ce0573) and this one
(5df0412d8acd) built 20,433,784 L0 bytes and 142,397 records each, and
published identical L1 output: the same segment keys and blake3 hashes of the
segments and of the compaction record.

## Commands

```sh
B=.gate-logs/bin/rlog_compaction_profile-release-140858674bf1
S=.gate-logs/scratch/<arm>-<rep>    # fresh per run, removed after it
COMMON="--shape cluster --streams 1250 --min-streams-per-object 1200 \
  --max-streams-per-object 1250 --records-sigma 0.1 --scratch-dir $S \
  --merge-resident-ceiling-bytes 4294967296 --scatter \
  --scatter-scratch-need-percent 600 --scatter-spill-workers 1 \
  --scatter-encode-tasks 1 --level2-workers 1"
AB="--inputs 920 --median-records 9400 --min-records 8000 --max-records 11000 \
  --expect-rows-per-stream-per-object 6,9"
CD="--inputs 144 --median-records 60000 --min-records 50000 --max-records 70000 \
  --expect-rows-per-stream-per-object 40,56"
taskset -c 0 $B $COMMON $AB                           # A
taskset -c 0 $B $COMMON $AB --drop-constant-fields    # B
taskset -c 0 $B $COMMON $CD                           # C
taskset -c 0 $B $COMMON $CD --drop-constant-fields    # D
```

Two flags are added to the planned arm commands. `--level2-workers 1` pins
the range workers to one, as scatter-regroup-2026-12-07.md does.
`--expect-rows-per-stream-per-object` makes the binary assert the
rows-per-stream band.

## What the binary asserts

Each run exits non-zero, after printing its document, unless all of these
hold. The run figures (`RUN_FIGURES`, among them rows in and out and CPU per
input row) and the workload figures (`WORKLOAD_FIGURES`) must each be present
exactly once.

- `scatter_rows` equals `records_in` and `fallback_rows` is 0
  (`check_route`). A fallback prints `fallback_reason`.
- `records_out` equals `records_in` (`check_figures`).
- Cluster shape: fields per record 25 to 35 and constant-cell share 0.78 to
  0.86. With `--drop-constant-fields` the bands apply to the figures before
  the drop, no constant cell may be written and some must be omitted
  (`check_workload`).
- Rows per stream per object inside the band given: 6 to 9 for A and B, 40
  to 56 for C and D.

## Pre-registration

The pre-registration is on issue #3853, in the comment titled
"Pre-registration: run-space ablation". This clone has no `gh`, so the quote
below is the dispatch spec's quotation of that comment, not a fresh fetch:

```text
- A: 18 to 35 us per row with one worker (20.5 was measured on a real hour
  with 8 workers; the 57-field profile fixture measured 37 to 40 with one
  worker).
- B / A: expected 0.40 to 0.55. Go at or below 0.55. Kill at or above 0.70.
- D / C: expected 0.35 to 0.50.
- C / A: 0.85 to 1.00.
```

The executor wrote its own expectation to `.gate-logs/expectation.txt` before
the first run. It expected A at 24 to 32 us per row, and A measured 20.39,
below that band. It expected B / A at 0.50 to 0.65, D / C at 0.45 to 0.60
and C / A at 0.85 to 1.00. It also gave the per-stream constant share as
0.786 to 0.846; the rule's true per-stream maximum is 23/27 = 0.852 (n = 24).

## Workload

Counted by the generator over every record it wrote (`workload` in the
document). The bands below are the ones the binary asserted.

| Arm | Records | Fields per record | Constant-cell share | Rows per stream per object |
|---|---|---|---|---|
| A | 8,737,484 | 29.89 (band 25 to 35) | 0.819 (band 0.78 to 0.86) | 7.75 (band 6 to 9) |
| B | 8,737,484 | 5.40; 29.89 before the drop | 0; 0.819 before the drop | 7.75 (band 6 to 9) |
| C | 8,696,208 | 29.89 (band 25 to 35) | 0.819 (band 0.78 to 0.86) | 49.31 (band 40 to 56) |
| D | 8,696,208 | 5.40; 29.89 before the drop | 0; 0.819 before the drop | 49.31 (band 40 to 56) |

The workload's constant-cell share is **modelled, not read**. No real L0
object is available in the clone. 0.819 is the share that the cluster rule
of `benches/common/logs_ingest_cpu.rs` produces, as this binary reproduces
it. The rule draws n from 22 to 32 per stream, so the share averaged over
equally likely n is 0.8187 and ranges from 0.786 to 0.852 per stream. It is
not a measurement of the logs benchmark's own data or of production data.

## Results

### Per-arm median

Each column is the median of its own three values, so a row need not come
from one run. CPU figures are process CPU over input rows, in us, split at
the route's events (`run.scatter.stages`). Spill runs from the read-mode
event to the spill event: read, decode, partition and push to scratch. Build
runs from the spill event to the built event: read back, order, append, cut
and encode the parts. The route covered 0.984 to 0.997 of the call's process
CPU in every A, B and C run.

| Arm | CPU us/row | Pre-route | Spill | Build | L1 parts | Spill groups | Fragments | Scratch bytes |
|---|---|---|---|---|---|---|---|---|
| A | 20.39 | 0.24 | 6.18 | 13.96 | 28 | 139 | 173,750 | 1,601,088,831 |
| B | 10.50 | 0.16 | 1.91 | 8.42 | 11 | 39 | 48,750 | 1,331,457,090 |
| C | 18.40 | 0.05 | 4.23 | 14.12 | 28 | 144 | 176,366 | 1,590,767,153 |

Each ratio is given on two bases: the ratio of the per-arm medians above,
and the median of the three per-repetition ratios.

| Stage | B / A, ratio of medians | B / A, median of ratios | C / A, ratio of medians | C / A, median of ratios |
|---|---|---|---|---|
| Spill | 0.309 | 0.311 | 0.684 | 0.689 |
| Build | 0.603 | 0.603 | 1.011 | 1.016 |
| Whole call | 0.515 | 0.515 | 0.902 | 0.908 |

The build's own wall timers, in us per input row (median), are below. They
are wall, not CPU, and the read-back timer varied from 2.23 to 8.37 across
A's three runs:

| Arm | Read back | Order | Append | Cut | Encode | Part PUT |
|---|---|---|---|---|---|---|
| A | 5.98 | 0.15 | 1.08 | 1.16 | 13.82 | 1.75 |
| B | 0.36 | 0.02 | 0.17 | 0.13 | 8.05 | 1.68 |
| C | 1.98 | 0.12 | 1.15 | 1.14 | 13.98 | 1.73 |

Where the drop's saving lands:

- Spill CPU fell to 0.31 of A's on either basis. The spill decodes, gathers and pushes
  every cell, so this stage scales most directly with the cell count.
- Build CPU fell to 0.60 of A's on either basis and is about four fifths
  of B's remaining CPU. Its wall time is mostly encode, which still pays for the body, the
  timestamps, the severity and the per-record fields.
- The L0 bytes hardly moved: 961,185,534 for A against 884,559,530 for B.
  Constant columns compress to almost nothing at rest, so their cost is CPU
  spent on decoded cells, not stored bytes.

Longer runs per stream (C against A, at about the same rows) cut spill CPU to
0.68 of A's as the ratio of medians (0.69 as the median of the
per-repetition ratios) and left build CPU unchanged (1.01; 1.02).

### Arm D

D did not take the scatter route. With the dropped fields, the planner's
decoded estimate for the 144-input bucket was 1,905,702,661 bytes
(`compared_bytes`), under the 4 GiB ceiling. It planned the resident
single-level merge (`mode resident`, `pass_budget_bytes` 3,549,448,955), and
the binary refused the run: `route "single_level": scatter_rows 0
fallback_rows 0`. No fallback fired, because the route was never tried.
A's estimate was 22,668,497,374, B's 11,294,018,933 and C's 7,639,649,449,
and all three planned cursor mode and took the route.

A lower ceiling is unlikely to rescue D. The planner keeps a single-level
mode whenever that mode's compared bytes fit the ceiling (the mode choice in
`crates/ravel-maintain/src/rlog.rs`). At 4 GiB, D's compared bytes were 1.91
GB. The route's build sizing needs one range worker's share to hold two L1
part targets in three quarters of it (`sizing_at`,
`crates/ravel-maintain/src/rlog/scatter.rs`). At the host-derived part target
of 1,160,184,320 bytes, that needs a ceiling of at least 3,093,824,854 bytes.
A ceiling of 1 GiB on a 40-input A bucket was refused for exactly that
reason (`PredictedLevelTwoFit`, part target 1,160,184,320 over ceiling
1,073,741,824). The compared figure moves with the ceiling through the
hot-stream split. Ceilings between 1.91 and 4 GiB were not tried, so this
file does not rule them out.

The same seed builds the same bytes and the same plan, so repetitions 2 and
3 of D were not run. Getting D onto the route needs either a smaller part
target or a larger D bucket, and either one changes something other than the
dropped fields relative to C. That is a follow-up decision, not something to
substitute here.

D-1's single-level run took 13.57 us per row. It ran on a different route
from C, so it is not a D / C figure.

## Runs

Columns: `Exit` is the binary's exit status. `Constant share` is the share
before the drop. `CPU us/row` is `run.cpu_us_per_input_row`. `Pre-route`,
`Spill`, `Build` and `After build` are CPU us per input row from
`run.scatter.stages`. `Load` is the 1-minute load average.

| Run | Exit | Rows in | Rows out | scatter_rows | fallback_rows | Fields/record | Constant share | Rows/stream/object | CPU us/row | Pre-route | Spill | Build | After build | Wall s | L0 bytes | L1 bytes | Load before | Load after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A-1 | 0 | 8737484 | 8737484 | 8737484 | 0 | 29.89 | 0.819 | 7.75 | 20.39 | 0.25 | 6.18 | 13.96 | 0 | 178.2 | 961185534 | 849217141 | 0.86 | 3.96 |
| B-1 | 0 | 8737484 | 8737484 | 8737484 | 0 | 5.4 | 0.819 | 7.75 | 10.5 | 0.16 | 1.91 | 8.42 | 0 | 91.7 | 884559530 | 847128766 | 3.16 | 2.69 |
| C-1 | 0 | 8696208 | 8696208 | 8696208 | 0 | 29.89 | 0.819 | 49.31 | 19.07 | 0.05 | 4.47 | 14.55 | 0 | 166 | 872374011 | 840386757 | 2.80 | 5.46 |
| D-1 | 1 | 8696208 | 8696208 | 0 | 0 | 5.4 | 0.819 | 49.31 | 13.57 | 0.03 | - | - | - | 118.4 | 844361095 | 837959988 | 5.26 | 5.70 |
| A-2 | 0 | 8737484 | 8737484 | 8737484 | 0 | 29.89 | 0.819 | 7.75 | 22.11 | 0.24 | 6.26 | 15.61 | 0 | 196.2 | 961185534 | 849217141 | 2.72 | 5.57 |
| B-2 | 0 | 8737484 | 8737484 | 8737484 | 0 | 5.4 | 0.819 | 7.75 | 12.49 | 0.16 | 2.03 | 10.29 | 0.01 | 109.9 | 884559530 | 847128766 | 5.21 | 9.13 |
| C-2 | 0 | 8696208 | 8696208 | 8696208 | 0 | 29.89 | 0.819 | 49.31 | 17.2 | 0.05 | 4.18 | 12.97 | 0 | 149.6 | 872374011 | 840386757 | 8.03 | 2.13 |
| A-3 | 0 | 8737484 | 8737484 | 8737484 | 0 | 29.89 | 0.819 | 7.75 | 20.27 | 0.23 | 6.14 | 13.9 | 0 | 188.7 | 961185534 | 849217141 | 1.95 | 2.27 |
| B-3 | 0 | 8737484 | 8737484 | 8737484 | 0 | 5.4 | 0.819 | 7.75 | 10.23 | 0.16 | 1.91 | 8.16 | 0 | 89.4 | 884559530 | 847128766 | 2.09 | 1.68 |
| C-3 | 0 | 8696208 | 8696208 | 8696208 | 0 | 29.89 | 0.819 | 49.31 | 18.4 | 0.05 | 4.23 | 14.12 | 0 | 160 | 872374011 | 840386757 | 1.55 | 4.10 |

Generating each bucket under `taskset -c 0` took 112 to 295 s of wall
time. That time is outside the measured call.
