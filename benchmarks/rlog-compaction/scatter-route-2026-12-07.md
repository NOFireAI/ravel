# Scatter route against the two-level merge (issue #4976)

Issue #3853 phase 4 asks what the one-pass scatter route (ADR-3853 S2) costs
per record against the two-level merge it replaces, on one bucket that takes
the two-level route. This file measures both routes on one synthetic bucket
with `rlog_compaction_profile` ([README.md](README.md) describes the
harness). The route is read from the request ledger the compactor fills, not
from the flags.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 7R13, 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet executor shared with other sessions' builds |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Source | timing binary built from commit eaa4e22aec10 (this task's first commit; a merge rewrites commit ids) |
| Timing build | `CARGO_BUILD_JOBS=4 cargo build --release -p ravel-bench --bin rlog_compaction_profile` |
| Store | in-memory `MemoryStore` behind a timing wrapper; scratch on the local disk under `.gate-logs/scratch/<run>`, a fresh directory per run, removed after it |
| Load average | 1-minute load average read just before each run (the runner waits while it is above 8, up to 10 minutes) and just after |

## Bucket and commands

```sh
B=$CARGO_TARGET_DIR/release/rlog_compaction_profile
FX="--median-records 9400 --min-records 6000 --max-records 14000 \
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250"
S=.gate-logs/scratch/<run>        # fresh per run, removed after it
# two-level arm
$B $FX --inputs 600 --scratch-dir $S --merge-resident-ceiling-bytes 4294967296
# scatter arm
$B $FX --inputs 600 --scratch-dir $S --merge-resident-ceiling-bytes 4294967296 \
   --scatter --scatter-scratch-need-percent 600
# one worker: the same scatter command under `taskset -c 0`
# the default need: the scatter command without --scatter-scratch-need-percent
```

Seed 3819 (the default). The bucket read back as 600 L0 objects, 1,250
streams, 5,979,022 records and 854,089,716 L0 bytes; 1,200 to 1,250 streams
per object (median 1,223), 6,000 to 14,000 records per object, one or two
blocks per object. Both arms wrote 19 L1 parts, 813,975,271 bytes, with
5,979,022 records out.

Neither arm pins a worker count, run block or range quantum, so both run
the compactor's derived defaults (one unit on 16 cores, the 2,500,000-record
range quantum). The two-level merge derived W1 = 7, group size 6, 100 runs,
W2 = 1 over 3 ranges (2 predicted). The scatter route derived 16 spill
workers, 16 range workers and one encode task per range worker.

## Preconditions, from the run output

Every measured run reported:

- the scratch directory set (`config.scratch_dir`);
- a cursor plan for the bucket (`merge_read_mode` cursor, predicted decoded
  rows 5,196,466,356 against 5,979,022 records), so the unit plans
  two-level; every two-level run reported route `two_level`, one two-level
  event and 100 level-1 groups;
- range cutting on: compaction always cuts ranges, and the two-level event
  reports 3 level-2 ranges;
- stored target 1,160,184,320 bytes, equal to the memory target
  1,160,184,320 (`config.rlog_stored_target_bytes`,
  `config.rlog_memory_target_bytes`);
- in every scatter arm run: route `scatter`, one spill and one built event,
  no refused event, `scatter_rows` 5,979,022 and `fallback_rows` 0.

## CPU per record, per arm

Process CPU over records in (5,979,022). Runs are interleaved, two-level
first in each round.

| Run | Load before (1, 5, 15 min) | Waited | Load after | Wall s | CPU s | us/record |
|---|---|---|---|---|---|---|
| two-level 1 | 6.51 13.52 10.41 | 0 s | 12.25 | 219.6 | 564.7 | 94.45 |
| scatter 1 | 6.44 12.00 11.17 | 300 s | 7.78 | 90.1 | 331.3 | 55.40 |
| two-level 2 | 7.32 11.18 11.05 | 0 s | 15.39 | 338.1 | 768.1 | 128.47 |
| scatter 2 | 6.54 13.61 12.92 | 60 s | 6.02 | 84.0 | 315.8 | 52.82 |
| two-level 3 | 5.09 11.21 12.19 | 0 s | 4.57 | 199.7 | 539.3 | 90.20 |
| scatter 3 | 4.53 8.49 10.98 | 0 s | 6.16 | 87.7 | 310.8 | 51.98 |
| two-level 4 | 5.67 8.46 10.68 | 0 s | 5.55 | 190.3 | 529.3 | 88.53 |
| scatter 4 | 5.18 7.61 9.94 | 0 s | 6.22 | 88.7 | 309.0 | 51.68 |
| two-level 5 | 6.22 7.87 9.77 | 0 s | 6.25 | 193.3 | 529.5 | 88.57 |
| scatter 5 | 5.83 7.06 9.05 | 0 s | 6.37 | 80.6 | 312.9 | 52.33 |

| Arm | min | median | max | median wall s |
|---|---|---|---|---|
| two-level | 88.53 | 90.20 | 128.47 | 199.7 |
| scatter (16 workers) | 51.68 | 52.33 | 55.40 | 87.7 |

Ratio of medians, scatter over two-level: **0.580**. Per round: 0.587, 0.411,
0.576, 0.584, 0.591. Round 2's 0.411 is the two-level run whose load rose
to 15.39 while it ran; the other four rounds agree within 0.015.

The two-level arm split its CPU at the compactor's events into level 1
(42.65 to 43.88 us/record, 63.70 in round 2) and level 2 (45.60 to 50.36,
64.53 in round 2), with 0.998 of the process CPU inside the two levels in
every run.

## Scatter stages

The binary splits a scatter unit's process CPU at the route's own tracing
events (the spill event, then the built event): pre-route (merge start to
the route), spill (to the spill event: read, decode, gather, partition and
push), build (to the built event: read back, order, append, part build,
encode and PUT) and after build. Those are **CPU** figures. Inside the build
it reports the route's existing wall timers (`ScatterBuildStats` read_ns,
order_ns, append_ns, cut_ns, encode_ns, summed over every range worker and
encode task, so they overlap one another and count time a task waits for a
core) and the part PUT wall from the timing store. Those are **wall**
figures. No timer was added to the route.

One-worker run (`taskset -c 0`: 1 spill worker, 1 range worker, 1 encode
task, from the event fields), load before 5.86 7.39 8.96, after 5.76: 239.8 s
wall, 237.3 s CPU, **39.69 us/record**.

| Stage | Kind | One worker us/record | 16 workers (scatter 3) us/record | User's budget |
|---|---|---|---|---|
| process total | CPU | 39.69 | 51.98 | 14-19 (miss above 21) |
| pre-route (catalogs, plan) | CPU | 0.23 | 0.20 | everything else <= 0.8 |
| spill: read + decode + gather + partition + push | CPU | 14.12 | 23.36 | decode+gather <= 4.5, plus the spill half of regroup |
| build: read back + order + append + part build + encode + PUT | CPU | 25.34 | 28.41 | regroup's build half + part build+encode <= 13.5 |
| after build (publish) | CPU | 0.004 | 0.006 | everything else <= 0.8 |
| build: read back | wall | 10.43 | 21.48 | |
| build: order | wall | 0.11 | 0.17 | |
| build: append | wall | 3.92 | 3.22 | |
| build: cut | wall | 1.64 | 0.84 | |
| build: encode (encode task) | wall | 24.32 | 14.74 | |
| part PUT | wall | 2.52 | 1.24 | |

On one core the build's wall timers sum to 40.4 us/record against 25.3 of
build CPU: the range worker and its encode task share the core, so each
timer also counts the other's slices. The CPU split inside spill and build
is in the next section.

### CPU split inside spill and build (profiled one-worker run)

The route has no CPU timer inside the spill, so the split comes from the
sampling profiler instead of a new timer: the frame-pointer build
(`cd crates/ravel-bench && env -u RUSTFLAGS CARGO_BUILD_JOBS=4 cargo
profile-build --bin rlog_compaction_profile`), the one-worker scatter
command under `taskset -c 0` with
`RAVEL_BENCH_PROFILE_SVG=.gate-logs/sc1w-prof.svg
RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`, at 997 Hz. The binary sorts each
sample by the first matching stack marker (`SCATTER_STAGES` in the `prof`
module): `push_pieces` or `ExtentWriter` under `scatter_spill` is push,
`partition_group` is partition, the rest of `scatter_spill` (fetch,
`decode_input`, the gatherer) is read + decode + gather; anywhere, the RLOG
writer or a zstd compress frame is part build + encode, the PUT frames are
part PUT; under `scatter_build`, `load_window` or `ExtentReader` is read
back, `order_window` is order, `append_row_runs` or the batch builder is
append, the rest is cut and other. Load before 2.06, after 2.69; 224.5 s
wall, 222.1 s process CPU (37.14 us/record), 221,112 samples (221.8 s
estimated), 0 % unattributed. Sampling libc puts allocator and memcpy
samples under the stage that called them.

| Stage | CPU s (samples / 997) | us/record | Budget row |
|---|---|---|---|
| spill: read + decode + gather | 19.48 | 3.26 | decode+gather <= 4.5 |
| spill: partition (`partition_group`) | 35.42 | 5.92 | regroup |
| spill: push (`ExtentWriter::push_pieces`) | 26.91 | 4.50 | regroup |
| build: read back | 19.05 | 3.19 | regroup |
| build: order | 0.15 | 0.02 | regroup |
| build: append | 7.76 | 1.30 | regroup |
| build: part build + encode | 86.53 | 14.47 | part build+encode <= 13.5 |
| build: part PUT | 7.62 | 1.27 | everything else |
| build: cut and other | 10.54 | 1.76 | everything else |
| route other (`rlog::scatter`) | 0.22 | 0.04 | everything else |
| not on a scatter stack (runtime, catalogs, plan) | 8.12 | 1.36 | everything else |
| total | 221.78 | 37.09 | 14-19 |

Against the budgets: decode + gather 3.26 (budget 4.5, inside); regroup
(spill partition and push, build read back, order and append) 14.94
(budget 2.0, 7.5x over); part build + encode 14.47 (budget 13.5, 7 % over);
everything else 4.43 (budget 0.8, 5.5x over). The part PUT row is the
in-memory store copying and checksumming the part (`crc32c` is 3.4 % of
the samples), which a real store would not charge to this process.

## Scratch, groups and memory

| Figure | two-level | scatter (16 workers) | scatter (one worker) |
|---|---|---|---|
| scratch written, bytes | 1,268,048,784 | 2,796,946,223 | 2,796,946,223 |
| over the inputs' stored bytes (854,089,716) | 1.485 | **3.275** | 3.275 |
| spill groups | | 87 | 87 |
| inputs per group | | 6.90 | 6.90 |
| group memory, bytes | | 268,435,456 | 268,435,456 |
| spill workers | | 16 | 1 |
| range workers / encode tasks | W2 = 1 | 16 / 1 | 1 / 1 |
| window budget, bytes | | 1 | 3,134,782,976 |
| windows | | 108,750 (one per fragment) | 1,250 (one per stream) |
| peak tracked memory, bytes | 2,320,373,988 | **10,427,406,505** | 3,480,292,674 |
| spill peak tracked, bytes | | 1,688,088,350 | 128,707,823 |

The figures are the same in every run of an arm.

## Default need (130 %)

`--scatter` without `--scatter-scratch-need-percent` (load before 5.30 5.74
7.37, after 2.35): exit 1. The route refused the unit with label
`scratch_need`, detail "an extent write of 8414113 bytes would pass the
unit's scratch need of 1110316631", and no `rows_read` (the event omits it
when the spill stopped partway). The two-level merge then built the bucket:
route `two_level`, `fallback_rows` 5,979,022, 191.0 s wall, 96.64
us/record, the same output identity. The ledger's scratch writes,
2,377,271,497 bytes, are the two-level run's 1,268,048,784 plus
1,109,222,713 the spill wrote before the refusal.

## Output identity

Every run reports the sorted L1 segment keys and a blake3 hash over (key,
bytes) of every L1 segment and of the compaction record. All twelve runs
(five per arm, the one-worker run and the 130 % run) printed the same 19
keys, segments hash `98f7cce8e05a577c2f09458ae712d5de01b10b6b6bc3a26df2ee1c1b1c7e8d1d`
and record hash `4aaeeca60062fbe20095d2bc2cfeb9717b706549aa5c652c78b0f4c0db7e52f3`;
the `identity:` lines of the twelve tables are byte-identical.

## Expectations against the measurement

Written to `.gate-logs/expectation.txt` before the first measured run, from
two smoke runs at 200 inputs.

| Figure | User's figure | Mine | Measured |
|---|---|---|---|
| two-level us/record | 45-65 | 80-140 | median 90.20 (88.53-128.47): outside the user's band |
| scatter us/record | 14-19, miss above 21 | 40-60 | median 52.33 (51.68-55.40); one worker 39.69: a miss |
| ratio | <= 0.40 | 0.35-0.60 | 0.580: a miss of the user's figure |
| decode + gather | <= 4.5 | | 3.26 (profiled one-worker run): inside |
| regroup | <= 2.0 | | 14.94: a miss |
| part build + encode | <= 13.5 | | 14.47: a miss |
| everything else | <= 0.8 | | 4.43: a miss |
| scratch / stored | 1.5-3.0 | 3.2-3.4 | 3.275: above the user's band |
| identical outputs | yes | yes | yes, all twelve runs |
| 130 % | | refuses with scratch_need, falls back | as expected |
| peak tracked memory, scatter | | 3.3-4.3 GB | 10.4 GB with 16 workers: a miss |
| one-worker us/record | | 35-55 | 39.69: inside |
| one-worker spill CPU | | 18-25 | 14.12: a miss (cheaper) |
| one-worker build CPU | | 20-30 | 25.34: inside |
| spill groups | | 85-90 | 87: inside |

## Route findings

- With the derived defaults on 16 cores, the route plans 16 range workers
  under `U / 16` = 268,435,456 bytes each, below the 1,160,184,320-byte part
  target one encode task reserves, so the window budget saturates to 1
  byte. Every fragment then becomes its own window (108,750 windows against
  1,250 with one worker), and peak tracked memory reached 10,427,406,505
  bytes against the 4,294,967,296-byte ceiling, 2.4 times over. The route
  still built every record with the same output.
- On this bucket the route writes 3.275 times the inputs' stored bytes to
  scratch, so at the default need of 130 % it refuses every unit of this
  shape partway through the spill and the two-level merge builds it after
  the route has already spent about 1.1 GB of scratch writes.
- One worker spends 39.69 us/record against 52.33 with 16: 24 % less CPU
  for the same output. The spill alone drops from 23.4 to 14.1 us/record.

## Limits

- The store is an in-memory `MemoryStore`: no network, no request latency,
  no throttling. A real object store adds GET and PUT latency this
  measurement does not see.
- The bucket is synthetic: one seed, one stream and record shape.
- One machine, shared with other sessions' builds; load averages are in the
  run table.
- CPU per record is process CPU, which includes the runtime and allocator.
