# Fixed-size compare of a staged key, 2026-12-24

Issue #5421. **MISS: the change was not landed.** This measures the block bloom
builder (crates/ravel-codec/src/bloom.rs) as it was at dispatch (`8635a3b`),
which confirms a hit in its staged-key table with a slice compare, against
forms that compare a token of at most 16 bytes with one or two overlapping
fixed-size loads. The best form took 0.58% to 0.92% off the L1 feed, and the
band asks for at least 2.5%. The slice compare stays.

It is one host and a single-threaded replay of two synthetic blocks. It does
not run the writer, a compaction or a query.

The figures that motivated it were measured on issue #5421 on the same day, on
one full-hour compaction unit of 140,637,919 rows: 4,736,357,159 keys offered
to the block blooms, 4,104,543,770 of them answered by the key cache, and 283.4
worker-seconds of feeding. The prediction was 2 to 5 ns on each cached key, 8
to 20 worker-seconds per such unit. Here the best form saved 43.6 µs per L1
build, the mean of its two runs against the mean of the two before runs beside
it, which is 0.27 ns for each of the build's 162,735 cached keys. At that rate
the unit would save about 1.1 worker-seconds. That last figure is reasoned from
this bench, not measured on a unit.

## Bands

The bands were set in the task before the change was written. Each range covers
the four pairings of an after run with a before run of the same set.

| Band | Required | First form (after 1, 2 against before 1, 2) | Inlined form (inline 1, 2 against before 3, 4) | Verdict |
|---|---|---|---|---|
| a: L1 feed per build | at least 2.5% lower | 0.11% to 0.34% lower | 0.58% to 0.92% lower | MISS |
| b: L0 feed per build | not more than 1% higher | 0.09% to 0.40% lower | 0.68% to 0.85% lower | HIT |
| c: keys, cached, probes, novel, filter length and digest | equal | equal | equal | HIT |

The first form is the one the task describes. The inlined form was written
after the first had missed, so it is a second attempt at the same bands.

Run-to-run spread of the L1 feed: 0.23% between after 1 and 2, 0.19% between
inline 1 and 2, and 0.27% across all six before runs (5,819.8 to 5,835.8 µs).

## Host

- `uname -m` x86_64, `nproc` 16, AMD EPYC 9R14, MemTotal 32,132,556 kB, Linux
  7.0.0-1014-aws, rustc 1.100.0. A shared fleet executor; nothing else of this
  task ran during a bench.
- `CARGO_BUILD_JOBS=4`: min(4, max(2, 16 / 4)).

## Commands

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging_cpu
```

The binary of each form was built from the same bench source and run directly,
one at a time, in the order of the start times below. Every figure is thread
CPU per build, the median of 12 rounds of 20 builds, under jemalloc.

## Before

| Run | Start (UTC) | Load average (1, 5, 15 min) | L0 feed, µs | L0 finish, µs | L1 feed, µs | L1 finish, µs |
|---|---|---|---|---|---|---|
| before 1 | 20:53:25 | 1.34, 1.04, 0.47 | 4,299.9 | 1,952.4 | 5,828.7 | 2,868.2 |
| before 2 | 20:55:06 | 1.06, 1.03, 0.53 | 4,286.6 | 1,947.8 | 5,828.8 | 2,863.9 |
| before 3 | 20:56:07 | 0.90, 0.98, 0.55 | 4,299.5 | 1,951.7 | 5,831.9 | 2,869.1 |
| before 4 | 20:57:08 | 0.96, 0.98, 0.58 | 4,297.5 | 1,951.2 | 5,822.7 | 2,867.2 |
| before 5 | 20:59:10 | 1.60, 1.20, 0.71 | 4,291.3 | 1,950.8 | 5,819.8 | 2,869.0 |
| before 6 | 21:00:44 | 1.04, 1.11, 0.73 | 4,292.1 | 1,950.9 | 5,835.8 | 2,865.5 |

## After

| Run | Start (UTC) | Load average (1, 5, 15 min) | L0 feed, µs | L0 finish, µs | L1 feed, µs | L1 finish, µs |
|---|---|---|---|---|---|---|
| after 1 | 20:53:45 | 1.24, 1.04, 0.48 | 4,282.6 | 1,946.5 | 5,809.1 | 2,858.3 |
| after 2 | 20:54:46 | 1.08, 1.03, 0.52 | 4,282.7 | 1,949.0 | 5,822.2 | 2,861.0 |
| recent 1 | 20:54:05 | 1.16, 1.04, 0.50 | 4,289.9 | 1,948.2 | 5,829.4 | 2,862.3 |
| recent 2 | 20:54:26 | 1.11, 1.03, 0.51 | 4,320.2 | 1,950.8 | 5,855.4 | 2,871.6 |
| inline 1 | 20:56:27 | 0.93, 0.98, 0.56 | 4,268.1 | 1,950.4 | 5,778.3 | 2,869.6 |
| inline 2 | 20:56:47 | 0.95, 0.98, 0.57 | 4,263.0 | 1,949.7 | 5,789.1 | 2,867.8 |

All sixteen runs in this report exited 0.

- after: the fixed-size compare in `key_eq`, used by `StagedKeys::holds` and
  the equal-tag branch of `StagedKeys::insert`. The compiler left `key_eq` as a
  function of its own, so a call to it replaced the call to `bcmp`.
- recent: the same, and `RecentSlot::holds` of the value cache compares its
  value the same way. It read no better than `after` in any pairing, on either
  shape.
- inline: `after` with `key_eq` inlined into its callers and the slice compare
  of a longer token in a function of its own.

## Counts and filter bytes

The same in all sixteen runs:

| Shape | Keys | Cached | Probes | Novel keys | Filter bytes | BLAKE3 of the filter, first 16 hex digits |
|---|---|---|---|---|---|---|
| L0 | 140,280 | 112,059 | 28,221 | 19,172 | 22,988 | 37f0a9c04ec1e4e5 |
| L1 | 203,975 | 162,735 | 41,240 | 27,768 | 33,292 | 40f1585413722f0f |

The miss is not for want of short keys. Counted once per shape with a temporary
histogram in the builder (not committed), 107,617 of the L0 block's cached keys
(96.0%) and 154,373 of the L1 block's (94.9%) are at most 16 bytes long; the
rest are 32 bytes. Why the slice compare costs so little here was not measured:
the host refused `perf`.

## What landed

Tests, and `key_eq` holding the slice compare, so that both callers share one
tested function. As a plain function it was not inlined and cost feed time, so
it is marked `#[inline(always)]`:

| Run | Start (UTC) | Load average (1, 5, 15 min) | L0 feed, µs | L1 feed, µs |
|---|---|---|---|---|
| plain 1 | 20:58:50 | 1.84, 1.21, 0.70 | 4,334.1 | 5,922.1 |
| plain 2 | 20:59:30 | 1.39, 1.18, 0.72 | 4,339.5 | 5,906.5 |
| landed 1 | 21:00:24 | 1.06, 1.12, 0.72 | 4,291.2 | 5,850.0 |
| landed 2 | 21:01:04 | 1.03, 1.10, 0.74 | 4,309.9 | 5,845.2 |

The plain runs are 1.49% to 1.76% above before 5 on the L1 feed. The landed
runs are 0.16% to 0.24% above before 6, and that is not the code: disassembled,
the `ravel_codec::bloom` functions of the two binaries have the same
instructions, differing only in addresses and symbol hashes.
