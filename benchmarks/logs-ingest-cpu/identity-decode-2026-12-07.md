# Identity-body decode from the contiguous slice, 2026-12-07

Note, 2026-12-16: every band this report names is the band of 2026-12-07. The bands were moved on 2026-12-16; see [band-2026-12-16.md](band-2026-12-16.md).

Issue #4958, part of #3853. This measures the logs ingest path's process CPU
per line with `logs_ingest_cpu` (see README.md in this directory) on the
cluster request shape, with and without the change that decodes an
uncompressed (identity) OTLP/HTTP request body from its contiguous slice
instead of through the one-chunk `ChunkedBody` reader the gzip path uses.

This is one machine and an in-process bench with a `MemoryStore`. It cannot
see the network, a long-running allocator (each run starts from a fresh
process), or real object-store PUTs.

## Summary

Over 10 interleaved rounds, all 20 runs clean (12 of 12 checks passed in
each):

| Row | Parent median (min to max) | Change median (min to max) | Of medians | Paired min / median / max | Change lower in |
|---|---|---|---|---|---|
| process CPU, µs/line | 27.15 (26.96 to 27.27) | 25.85 (25.68 to 25.93) | -1.31 | -1.48 / -1.36 / -1.09 | 10 of 10 rounds |
| `request_decode`, µs/line | 3.59 (3.53 to 3.67) | 3.57 (3.54 to 3.62) | -0.01 | -0.07 / -0.01 / +0.04 | 5 of 10 rounds |

The change lowered process CPU by 1.36 µs per line (paired median, 5.0% of
the parent's median), in every round. The smallest paired drop (1.09) is
more than three times either arm's run-to-run spread (0.31 parent, 0.25
change). The `request_decode` row did not move, as pre-registered: it is a
bench replay that decodes from a contiguous slice on both arms (see Why
`request_decode` cannot move).

Spreads and paired differences are computed on the unrounded per-run figures
and shown rounded to two places.

## Host

- `uname -m` x86_64, `nproc` 16, AMD EPYC 7R13, MemTotal 32,132,576 kB
  (30.6 GiB), Linux 7.0.0-1014-aws.
- Build parallelism `CARGO_BUILD_JOBS=4`: min(4, max(2, 16 / 4)) is 4 by both
  the cap and the nproc / 4 bound; memory above 11 GB adds no lower cap.
- The 1-minute load average before every run was between 1.97 and 5.08,
  below the threshold of 8 at which the round script waits; no run waited.

## Commits and arms

| Arm | Tree |
|---|---|
| parent | `01318eced` perf(logseg): stage bloom values once per run of equal cells (main at dispatch) |
| change | `01318eced` with this change: `OtlpBody::Contiguous` in `services/ravel-server/src/ingest_decode.rs` and the three handlers in `services/ravel-server/src/otlp_http.rs` |

The parent arm was built from the change's tree with those two files checked
out from `01318eced`; nothing else differs between the arms (the test module
and the dev-dependency are not compiled into the bench). The working tree was
restored and clean afterwards.

Build, one arm after the other into the same target directory:

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --features stage-timing \
  --bench logs_ingest_cpu --no-run
```

Cargo reported the bench executable under
`$CARGO_TARGET_DIR/release/build/ravel-bench/10065e95b9177b38/out/`; it was
copied out after each build. SHA-256 prefixes: parent `fb957759be7e`, change
`16782db1be09`. A 20,000-line run of each copy passed all 12 checks before
the measured runs.

Each run, from `/tmp`:

```sh
<arm binary> --reps 1
```

That is the bench's defaults: cluster shape, 2,000,000 lines in 1,000
requests of 2,000, 32 clients, seed 0x4956, strict mode, no gzip (identity
encoding), no typed attribute column, default flush settings. Ten rounds
ran; odd rounds ran parent then change, even rounds change then parent.

## Pre-registration

Written to the run directory before either binary was built:

```text
Process CPU per line (main measured 28.5 to 29.9 us/line in results-2026-12-07.md):
  parent: 28.0 to 30.5 us/line
  change: parent minus 0.5 to 1.5 us/line (paired median), i.e. 27.0 to 29.8
  miss: paired median change under 0.3 us/line in magnitude, or a rise.
request_decode row (thread CPU, bench replay):
  unchanged: |paired median| under 0.15 us/line, both arms about 3.6.
  Reason: the replay at crates/ravel-bench/benches/common/logs_ingest_cpu.rs:2047 calls
  ExportLogsServiceRequest::decode(&raw[..]) itself, already a contiguous slice, and never calls
  ravel-server's decode, so this change cannot reach it.
Dispatcher's figures (issue #3853, "Pre-registration: identity-body decode from the contiguous slice"):
  request_decode from about 3.7 to between 2.6 and 3.1; process CPU per line down by 0.6 to 1.2; a miss is a change under 0.4.
```

| Figure | Measured | Executor's band | Held | Dispatcher's band | Held |
|---|---|---|---|---|---|
| parent process CPU | 27.15 (26.96 to 27.27) | 28.0 to 30.5 | no: 0.85 below the floor | none stated | |
| process CPU change, paired median | -1.36 (-1.48 to -1.09) | -0.5 to -1.5 | yes | -0.6 to -1.2 | no: 0.16 past the larger end, 8 of 10 rounds past it |
| `request_decode` change, paired median | -0.01 (-0.07 to +0.04) | under 0.15 in magnitude | yes | from about 3.7 to 2.6 to 3.1, a drop of 0.6 to 1.1 | no: the row measures code this change does not touch |

The parent's band was based on main's figures in results-2026-12-07.md
(`8ae6b038f`); the dispatched main, `01318eced`, holds later commits,
including the logseg change it is named for, and measured 1.84 below that
file's main median. Neither the band nor this gap was investigated further.

## Per round

| Round | Arm | Start (UTC) | 1-min load before | Process CPU µs/line | `request_decode` µs/line | Wall s | Lines stored | Checks |
|---|---|---|---|---|---|---|---|---|
| 1 | parent | 12:19:55 | 1.97 | 27.08 | 3.580 | 11.6 | 2,000,000 | 12/12 |
| 1 | change | 12:20:12 | 3.05 | 25.73 | 3.587 | 11.8 | 2,000,000 | 12/12 |
| 2 | change | 12:20:33 | 2.58 | 25.74 | 3.575 | 11.4 | 2,000,000 | 12/12 |
| 2 | parent | 12:20:50 | 2.58 | 27.22 | 3.595 | 11.4 | 2,000,000 | 12/12 |
| 3 | parent | 12:21:07 | 3.77 | 27.14 | 3.552 | 11.6 | 2,000,000 | 12/12 |
| 3 | change | 12:21:23 | 3.45 | 25.68 | 3.585 | 11.6 | 2,000,000 | 12/12 |
| 4 | change | 12:21:40 | 3.07 | 25.80 | 3.539 | 11.4 | 2,000,000 | 12/12 |
| 4 | parent | 12:21:57 | 3.04 | 27.16 | 3.596 | 11.8 | 2,000,000 | 12/12 |
| 5 | parent | 12:22:14 | 3.47 | 27.15 | 3.583 | 11.8 | 2,000,000 | 12/12 |
| 5 | change | 12:22:32 | 5.02 | 25.93 | 3.566 | 11.4 | 2,000,000 | 12/12 |
| 6 | change | 12:22:48 | 5.08 | 25.86 | 3.617 | 11.8 | 2,000,000 | 12/12 |
| 6 | parent | 12:23:06 | 4.05 | 27.22 | 3.607 | 11.6 | 2,000,000 | 12/12 |
| 7 | parent | 12:23:23 | 3.73 | 27.27 | 3.665 | 11.4 | 2,000,000 | 12/12 |
| 7 | change | 12:23:39 | 3.32 | 25.85 | 3.594 | 11.2 | 2,000,000 | 12/12 |
| 8 | change | 12:23:56 | 3.73 | 25.87 | 3.553 | 11.4 | 2,000,000 | 12/12 |
| 8 | parent | 12:24:13 | 3.55 | 27.06 | 3.592 | 11.6 | 2,000,000 | 12/12 |
| 9 | parent | 12:24:30 | 3.39 | 27.19 | 3.530 | 11.4 | 2,000,000 | 12/12 |
| 9 | change | 12:24:47 | 4.96 | 25.84 | 3.572 | 11.4 | 2,000,000 | 12/12 |
| 10 | change | 12:25:03 | 4.74 | 25.87 | 3.566 | 11.8 | 2,000,000 | 12/12 |
| 10 | parent | 12:25:21 | 3.99 | 26.96 | 3.559 | 11.6 | 2,000,000 | 12/12 |

Paired differences, change minus parent, rounds 1 to 10:

| Row | Per round | Min / median / max | Spread |
|---|---|---|---|
| process CPU | -1.34 -1.48 -1.46 -1.36 -1.22 -1.37 -1.42 -1.19 -1.35 -1.09 | -1.48 / -1.36 / -1.09 | 0.39 |
| `request_decode` | +0.01 -0.02 +0.03 -0.06 -0.02 +0.01 -0.07 -0.04 +0.04 +0.01 | -0.07 / -0.01 / +0.04 | 0.11 |

## Why `request_decode` cannot move

The `request_decode` row is a single-thread replay after the timed window
(README.md, What a run reports). Its body,
`crates/ravel-bench/benches/common/logs_ingest_cpu.rs` line 2047, calls
`ExportLogsServiceRequest::decode(&raw[..])` on the request bytes directly:
it already decodes from a contiguous slice and never calls ravel-server's
decode. Both arms therefore time the same code. The server's own decode runs
in the handler inside the timed window, where it has no stage clock, so the
change shows only in process CPU per line. The replay's 3.6 µs per line is
the cost of the new path on one thread; the 1.36 drop is what the old
one-chunk reader cost on top of it, spread over the handler's threads.

## The bench's cluster CPU band

The bench's expected band for the cluster shape is 27 to 40 µs per line.
Every change run (25.68 to 25.93) is below its floor, and so is one parent
run (26.96); the summary printed OUTSIDE for those 11 runs. Without
`--enforce-cpu-band`, as here, that is not a check and every run passed.
With the flag, each of the 10 change runs here would have failed. Moving the
band is a ravel-bench change outside this issue; issue #4988 tracks it.
