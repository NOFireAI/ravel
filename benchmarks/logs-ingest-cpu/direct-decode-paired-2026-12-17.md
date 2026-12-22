# Direct OTLP logs decode, paired against the row path, 2026-12-17

Epic #5213, task T6 (issue #5224). `logs_ingest_cpu --paired` runs the
shipped `--logs-direct-decode` path (ADR-5213, wired by T5) against today's
row path in the same process, round by round, from one fixture, through
`ravel_server::otlp_http::router`. See the README's "Paired direct-decode
comparison" for what the mode does.

The pre-registration is issue #5224 comment 7792506811
(https://github.com/NOFireAI/ravel/issues/5224#issuecomment-7792506811).
The executor that ran the bench could not read it (no `gh`, and github.com
was not reachable), so it ran without the bands; they were applied after
the run, from that comment, in "Figures against the pre-registration"
below. The `--expect FIGURE=LO,HI` flag takes the bands, so the run can be
repeated with the bench checking them.

**Two of the registered figures miss, both on the high side.** The cluster
savings are 4.503 µs/line identity (band 1.8 to 3.6) and 5.107 gzip (band
2.6 to 4.6). Every other registered figure hits: off-arm CPU, the grouped
saving, zero fallbacks, every request on the direct path, lines stored and
byte-equal objects. "Reading the misses" below says why the bands were set
too low.

Result, process CPU per line, µs, 7 rounds per encoding, paired median of
off minus on with its spread (min to max):

| Encoding | Off median | On median | Off - on, median | Spread | Share of off, median | Objects byte-equal |
|---|---|---|---|---|---|---|
| cluster, identity | 17.667 | 13.184 | 4.503 | 4.429 to 4.525 | 25.43% | yes, 198 of 198 |
| cluster, gzip | 19.931 | 14.834 | 5.107 | 5.063 to 5.122 | 25.59% | yes, 198 of 198 |
| grouped, identity | 7.599 | 6.583 | 1.024 | 0.976 to 1.142 | 13.49% | yes, 343 of 343 |

Every check passed in every arm of every round and in both arms of each
byte comparison, and each of the three runs exited 0. Every direct arm
counted 1,000 direct-path requests of 1,000 sent and 0 fallbacks under every
reason; every off arm counted 0 and 0.

## Host and build

| | |
|---|---|
| `uname -m` | x86_64 |
| CPU | AMD EPYC 9R14 |
| `nproc` | 16 |
| Memory | MemTotal 32,132,556 kB (30.6 GiB) |
| Kernel | Linux 7.0.0-1014-aws |
| Build | `bench` profile, jemalloc as the global allocator, `CARGO_BUILD_JOBS=4` |

The host is a shared fleet executor. Each round read the one-minute load
average before it and would have waited while it was above 8, half of
`nproc`; no round waited. The one-minute load before a round was 1.61 to
4.82 over all 21 rounds.

## Commits and commands

The dispatch ref is main `8eaa7ca`. The bench binary was built from this
task's commit `871985094` (a `wip:` commit the merge folds; the bench code
under crates/ravel-bench is the same in the final commit) and copied to
`.gate-logs/logs_ingest_cpu-871985094`, SHA-256 prefix `099e45913332`.

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu --no-run
cp <target>/release/build/ravel-bench/d44126170499f14d/out/logs_ingest_cpu-d44126170499f14d \
  .gate-logs/logs_ingest_cpu-871985094
.gate-logs/logs_ingest_cpu-871985094 --paired --rounds 7 --shape cluster \
  > .gate-logs/paired-cluster-identity.json 2> .gate-logs/paired-cluster-identity.log
.gate-logs/logs_ingest_cpu-871985094 --paired --rounds 7 --shape cluster --gzip \
  > .gate-logs/paired-cluster-gzip.json 2> .gate-logs/paired-cluster-gzip.log
.gate-logs/logs_ingest_cpu-871985094 --paired --rounds 7 --shape grouped \
  > .gate-logs/paired-grouped-identity.json 2> .gate-logs/paired-grouped-identity.log
```

Runs, UTC: cluster identity 03:07:20 to 03:10:34, cluster gzip 03:10:40 to
03:14:18, grouped identity 03:14:22 to 03:15:49.

Every flag not shown is the default: 2,000,000 lines in 1,000 requests of
2,000, 32 clients, strict mode, seed `0x4956`, server default flush
settings, unlimited byte budget. The fixtures measured as the README's
table states: cluster 1,602 / 1,648 / 1,698 streams per request, 1.213
records per `ResourceLogs`, 1,052 wire bytes per line (202 gzip); grouped
50 streams per request, 40 records per `ResourceLogs`, 545 wire bytes per
line. Both carry 5,000 streams.

## Per round

Process CPU per line, µs. Order is the order the two arms ran in the round.
The load column is the 1, 5 and 15 minute load average before the round.

### Cluster, identity

| Round | Load | Order | Off | On | Off - on |
|---|---|---|---|---|---|
| 0 | 3.98 6.82 4.80 | off, on | 17.631 | 13.118 | 4.513 |
| 1 | 4.18 6.62 4.79 | on, off | 17.647 | 13.122 | 4.525 |
| 2 | 3.60 6.34 4.73 | off, on | 17.677 | 13.171 | 4.507 |
| 3 | 4.08 6.23 4.74 | on, off | 17.614 | 13.184 | 4.429 |
| 4 | 4.08 6.10 4.73 | off, on | 17.707 | 13.204 | 4.503 |
| 5 | 4.82 6.16 4.79 | on, off | 17.673 | 13.191 | 4.482 |
| 6 | 4.13 5.89 4.73 | off, on | 17.667 | 13.226 | 4.441 |

### Cluster, gzip

| Round | Load | Order | Off | On | Off - on |
|---|---|---|---|---|---|
| 0 | 2.42 5.11 4.54 | off, on | 19.908 | 14.796 | 5.112 |
| 1 | 3.32 5.10 4.55 | on, off | 19.920 | 14.800 | 5.120 |
| 2 | 3.76 5.05 4.55 | off, on | 19.955 | 14.848 | 5.107 |
| 3 | 4.23 5.04 4.56 | on, off | 19.888 | 14.825 | 5.063 |
| 4 | 4.70 5.08 4.58 | off, on | 19.931 | 14.842 | 5.089 |
| 5 | 3.76 4.83 4.51 | on, off | 19.981 | 14.859 | 5.122 |
| 6 | 3.34 4.65 4.46 | off, on | 19.933 | 14.834 | 5.099 |

### Grouped, identity

| Round | Load | Order | Off | On | Off - on |
|---|---|---|---|---|---|
| 0 | 2.16 4.03 4.25 | off, on | 7.725 | 6.583 | 1.142 |
| 1 | 2.97 4.12 4.28 | on, off | 7.599 | 6.597 | 1.002 |
| 2 | 2.67 4.02 4.25 | off, on | 7.624 | 6.583 | 1.041 |
| 3 | 2.25 3.89 4.20 | on, off | 7.590 | 6.566 | 1.024 |
| 4 | 1.91 3.76 4.16 | off, on | 7.607 | 6.576 | 1.031 |
| 5 | 1.61 3.63 4.11 | on, off | 7.584 | 6.584 | 1.000 |
| 6 | 2.36 3.73 4.14 | off, on | 7.547 | 6.571 | 0.976 |

Every arm stored 2,000,000 lines over 5,000 streams. Cluster arms wrote 197
or 198 objects (10,152 or 10,101 rows per object), grouped arms 343 to 345
(5,797 to 5,831).

## Byte comparison

One client per arm, buffered, age flush at 600 s, the log router on a
pinned clock with writer ids seeded `0x5224`, each record's observed time
set to its event time; then the blake3 hash of every data object, per shard.

| Encoding | Objects, off | Objects, on | Hashes in one arm only | Direct-path requests, on | Fallbacks, on |
|---|---|---|---|---|---|
| cluster, identity | 198 | 198 | 0 | 1,000 of 1,000 | 0 |
| cluster, gzip | 198 | 198 | 0 | 1,000 of 1,000 | 0 |
| grouped, identity | 343 | 343 | 0 | 1,000 of 1,000 | 0 |

## Figures against the pre-registration

The bench's `figure` lines, as printed. The bands are those of the
pre-registration (comment 7792506811), applied after the run; the two
built-in bands are the bench's own, checked on every run. A figure the
pre-registration named no band for says so.

| Encoding | Figure | Measured | Band | Hit or miss |
|---|---|---|---|---|
| cluster, identity | `off_cpu_us_per_line` | 17.667 | 15.5 to 20.5 | hit |
| cluster, identity | `on_cpu_us_per_line` | 13.184 | none registered | - |
| cluster, identity | `saving_us_per_line` | 4.503 | 1.8 to 3.6 | **miss, above** |
| cluster, identity | `saving_min_us_per_line` | 4.429 | none registered | - |
| cluster, identity | `saving_max_us_per_line` | 4.525 | none registered | - |
| cluster, identity | `saving_pct` | 25.433 | none registered | - |
| cluster, identity | `object_hash_mismatches` | 0 | 0 (registered and built in) | hit |
| cluster, identity | `objects_compared` | 198 | built in: at least 1 | hit |
| cluster, gzip | `off_cpu_us_per_line` | 19.931 | none registered | - |
| cluster, gzip | `on_cpu_us_per_line` | 14.834 | none registered | - |
| cluster, gzip | `saving_us_per_line` | 5.107 | 2.6 to 4.6 | **miss, above** |
| cluster, gzip | `saving_min_us_per_line` | 5.063 | none registered | - |
| cluster, gzip | `saving_max_us_per_line` | 5.122 | none registered | - |
| cluster, gzip | `saving_pct` | 25.593 | none registered | - |
| cluster, gzip | `object_hash_mismatches` | 0 | 0 (registered and built in) | hit |
| cluster, gzip | `objects_compared` | 198 | built in: at least 1 | hit |
| grouped, identity | `off_cpu_us_per_line` | 7.599 | none registered | - |
| grouped, identity | `on_cpu_us_per_line` | 6.583 | none registered | - |
| grouped, identity | `saving_us_per_line` | 1.024 | 0.3 to 2.5 | hit |
| grouped, identity | `saving_min_us_per_line` | 0.976 | none registered | - |
| grouped, identity | `saving_max_us_per_line` | 1.142 | none registered | - |
| grouped, identity | `saving_pct` | 13.491 | none registered | - |
| grouped, identity | `object_hash_mismatches` | 0 | 0 (registered and built in) | hit |
| grouped, identity | `objects_compared` | 343 | built in: at least 1 | hit |

The pre-registration's other figures, from the checks and the byte
comparison: fallbacks with the flag on, 0 in every direct arm (band exactly
0, hit); direct-path requests, 1,000 of 1,000 in every direct arm (band
equal to requests sent, hit); lines stored, 2,000,000 in every arm (band
equal to lines sent, hit).

### Reading the misses

Both misses are savings larger than the band. The checks rule out the
reading that the direct arm saves by doing less stored work: every arm
stored all 2,000,000 lines, the byte comparison found the same objects, and
no request fell back. The bands were set from Stage 0's 2.667 and 3.631
µs/line, which are thread CPU of the decode-to-object arms of a separate
bench on a 400,000-line fixture (see "What this measures" below). This run
is process CPU of the whole server path through the router, which also
covers the per-row work the direct path does not do (the row buffer, the
row-to-columnar conversion at flush, and the allocator work behind them).
The pre-registration did not adjust for that basis change, so its bands
were too low. That is an error in the registration, not in the path. This
run does not split the extra saving by stage: the stage table's replay rows
replay the row path in both arms. Splitting it needs the stage-timing
build with a direct arm.

The off arms' figures sit inside the README's per-shape CPU bands for the
default flags (15.5 to 20.5 µs cluster, 6.5 to 9 µs grouped): cluster
identity 17.614 to 17.707, grouped 7.547 to 7.725. The runs did not pass
`--enforce-cpu-band`, and the bands are not stated for `--gzip`.

## What this measures and what it does not

- Each figure is process CPU (user plus system, all threads) over the timed
  window, divided by lines sent: decode, admission, routing, the buffers,
  the flush, the PUT and commit to a `MemoryStore`, the HTTP handler, the
  runtime and the allocator. ADR-5213's figures from Stage 0 (2.67 µs/line
  identity, 3.63 gzip) are thread CPU of the decode-to-object arms of a
  separate bench, on a 400,000-line fixture, so they are not on this run's
  basis and are not compared with it here.
- The replay rows of each repetition's stage table replay the row path in
  both arms; they do not describe the direct arm's decode.
- The cluster runs' process CPU leaves out the costs the README's "What the
  bench cannot see" lists: the network, a long-running allocator, real
  object-store PUTs, the cluster's thread counts and background work.
- The byte comparison runs its own fixture, the same seed with observed
  time set, in buffered mode with one client; the CPU rounds run strict mode
  with 32 clients, where the cut of objects depends on timing and is not
  compared.
