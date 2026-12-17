# Log flush rows in the writer's order, 2026-12-11

Note, 2026-12-16: every band this report names is the band of 2026-12-11. The bands were moved on 2026-12-16; see [band-2026-12-16.md](band-2026-12-16.md).

Issue #3853. `logs_ingest_cpu` (see README.md in this directory) on the
cluster shape, main against the change that builds a row flush's columnar
batch over its records in the order the RLOG writer sorts an object without
a clustering key into: by stream id, then timestamp, ties in arrival order.
The writer's sort is stable on the same key, so it moves no row and the
object is unchanged. Under a clustering key the flush keeps arrival order.

The bench prototype that motivated it (pull request #5047,
run-form-flush-2026-12-11.md on that branch) measured 1.25 µs per line of
thread CPU saved on the flush's build and encode alone.

## Pre-registration

Registered with the task, before any code was written: the paired median of
process CPU per line falls by 0.8 to 1.5 µs, and the `encode` stage row by
0.6 to 1.3. KILL: a saving below 0.5 µs per line, or any byte difference.

Written before either bench binary was built: process CPU -0.9 to -1.4 µs
per line, `encode` -0.8 to -1.4, `encode_bloom` -0.2 to -0.4. Basis: the
prototype's flushes held 9.1 rows per stream; this bench's objects hold about
10,100 rows over about 1,250 streams, about 8 per stream.

## Verdict

**Not killed; both registered figures held.** Over 13 paired rounds:

| Figure, µs per line | main median | change median | Paired median [min, max] | Registered | Held |
|---|---|---|---|---|---|
| process CPU | 26.63 | 25.43 | **-1.27** [-2.59, -0.01] | -0.8 to -1.5 | yes |
| `encode` (wall) | 13.54 | 12.32 | **-1.24** [-2.41, -0.34] | -0.6 to -1.3 | yes |
| `encode_bloom` (wall) | 3.42 | 3.00 | -0.41 [-0.64, -0.24] | -0.2 to -0.4 (executor) | no, 0.01 past it |

The change was the cheaper arm on both rows in all 13 rounds. Round 1 is the
outlier at -0.01 on process CPU; its `encode` row still fell by 0.34.

Byte identity is a test, not a bench output: which rows share an object
depends on request timing, so objects from two bench runs are not
comparable. The
proptest `a_writer_ordered_row_flush_publishes_the_arrival_ordered_bytes`
(crates/ravel-ingest/src/log_shard.rs) drives the real flush both ways on
random flushes and compares the object and commit record bytes.

## Setup

- Host: x86_64, 16 vCPU, MemTotal 32,132,612 kB, Linux 7.0.0-1011-aws, a
  shared fleet executor. `CARGO_BUILD_JOBS=4`.
- Arms: main is the dispatch ref, `685f39be3`. The change arm's compiled
  code differs from it only in crates/ravel-ingest/src/log_shard.rs. Each was built with
  `cargo bench -p ravel-bench --features stage-timing --bench
  logs_ingest_cpu --no-run` into one target directory, main from the
  change tree with that one file put back to the dispatch ref's, and each
  executable was copied out. SHA-256 prefixes: main `0774698dfb2a`, change
  `205f4417bb04`.
- Each run: `<arm binary> --reps 1`, the bench's defaults: cluster shape,
  2,000,000 lines, 32 clients, strict mode, seed 0x4956, no typed attribute
  column, no clustering key.
- Rounds: 13. Odd rounds ran main first, even rounds the change first.
- State verified in every run: every check passed (12 of 12), 2,000,000
  lines stored, 197 or 198 objects.
- One-minute load average before each run: 4.70 to 7.49.

## Rounds

Process CPU and the stage rows in µs per line; load is the one-minute
average before the main run, then before the change run.

| Round | First | CPU main | CPU change | Δ | `encode` main | `encode` change | Δ | bloom main | bloom change | Load |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | main | 26.59 | 26.59 | -0.01 | 13.54 | 13.20 | -0.34 | 3.42 | 3.18 | 7.49, 6.11 |
| 2 | change | 28.06 | 25.48 | -2.59 | 14.83 | 12.42 | -2.41 | 3.67 | 3.06 | 5.89, 5.18 |
| 3 | main | 28.35 | 26.16 | -2.19 | 14.95 | 12.85 | -2.10 | 3.70 | 3.10 | 7.17, 7.02 |
| 4 | change | 26.38 | 25.42 | -0.96 | 13.31 | 12.26 | -1.05 | 3.37 | 2.97 | 5.63, 6.11 |
| 5 | main | 26.58 | 25.31 | -1.27 | 13.45 | 12.21 | -1.24 | 3.39 | 2.98 | 5.12, 4.70 |
| 6 | change | 27.99 | 25.59 | -2.39 | 14.65 | 12.34 | -2.30 | 3.64 | 3.00 | 5.30, 5.53 |
| 7 | main | 27.53 | 26.30 | -1.22 | 14.21 | 13.01 | -1.20 | 3.51 | 3.15 | 7.14, 6.72 |
| 8 | change | 26.28 | 25.34 | -0.94 | 13.33 | 12.20 | -1.12 | 3.38 | 2.98 | 4.84, 5.56 |
| 9 | main | 26.63 | 25.29 | -1.35 | 13.46 | 12.19 | -1.27 | 3.42 | 2.99 | 6.23, 5.58 |
| 10 | change | 27.02 | 25.21 | -1.81 | 13.76 | 12.21 | -1.55 | 3.46 | 2.97 | 5.38, 6.08 |
| 11 | main | 28.30 | 26.51 | -1.79 | 14.93 | 13.13 | -1.80 | 3.68 | 3.14 | 6.46, 7.41 |
| 12 | change | 26.42 | 25.43 | -0.99 | 13.35 | 12.32 | -1.03 | 3.38 | 2.99 | 6.87, 7.02 |
| 13 | main | 26.36 | 25.32 | -1.04 | 13.37 | 12.23 | -1.14 | 3.37 | 2.97 | 6.18, 6.52 |

Each Δ is computed on the unrounded figures, so it can differ by 0.01 from
the difference of the rounded figures beside it. The paired medians above
are taken over these 13 Δ values.

Main's process CPU ranges over 2.07 µs per line (26.28 to 28.35) and the
change's over 1.38 (25.21 to 26.59); main's four runs at 27.99 or above
(rounds 2, 3, 6 and 11) give four of the five widest Δ values. Every run of
both arms sits below the cluster band's 27 µs floor except six main runs
(27.02 to 28.35), so the summary line reports OUTSIDE for the other 20.
That is the band issue #4988 tracks, not a failed check:
`--enforce-cpu-band` was off.
