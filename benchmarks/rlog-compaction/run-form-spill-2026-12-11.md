# Run-form spill on real L0 objects (issue #3853, RS-S2)

RS-S2 makes the scatter route's spill gather in run form
(`gather_runs`), build each stream fragment with `RunBatchBuilder` and
write it with `push_run_pieces`. The build still reads fragments through
the expanding reads, so it pays for every cell as before. This file
measures the spill stage and the whole route on the thirty L0 objects of
`run-census-2026-12-10.md`, main against this change.

## Verdict

**Miss on both CPU bands; output identical.** The spill stage on this
change took 1.107 of main's CPU per input row (band 0.45 to 0.75), and the
whole process 1.029 of main's (band 0.80 to 0.95). Every run published the
same L1 segments and compaction record.

| Figure | Repetition 1 | Repetition 2 | Mean | Registered band | Outcome |
|---|---|---|---|---|---|
| Spill CPU, this change / main | 1.106 | 1.108 | 1.107 | 0.45 to 0.75 | miss, above |
| Process CPU, this change / main | 1.032 | 1.026 | 1.029 | 0.80 to 0.95 | miss, above |
| Build CPU, this change / main | 1.001 | 0.992 | 0.997 | none | |
| Output bytes | identical | identical | | identical | inside |

## Pre-registration

The dispatch spec is the registration. Quoted from it:

```text
Registered here: spill stage on your branch 0.45 to 0.75 of main's; total
route 0.80 to 0.95 of main's (the build still expands); output bytes
identical. Outside either band, report it as a miss with your reading of
why.
```

## Runs

Each arm compacted the thirty objects through the scatter route on one
core, in the order main, this change, main, this change. A first main run
before them (32.429 us per row, spill 9.423) warmed the page cache and is
not in the table.

```sh
S=.gate-logs/scratch/<arm>-<rep>    # fresh per run, removed after it
taskset -c 0 .gate-logs/bin/profile-<arm> \
  --l0-dir /tmp/m0/bench-data/3853-m0-l0 --scratch-dir $S \
  --merge-resident-ceiling-bytes 134217728 \
  --l1-part-memory-target-bytes 16777216 --geometry-floor-decoded-rows 0 \
  --scatter --scatter-scratch-need-percent 600 --scatter-spill-workers 1 \
  --scatter-encode-tasks 1 --level2-workers 1
```

Every run exited 0 with `scatter_rows` 337,100, `fallback_rows` 0, 10
spill groups, one spill worker, one range worker and one encode task.

| Run | CPU us per input row | Spill | Build | Scratch bytes | L1 bytes | L1 parts | Load before | Load after |
|---|---|---|---|---|---|---|---|---|
| main-1 | 32.061 | 9.515 | 22.276 | 59,527,935 | 21,571,913 | 70 | 1.97 | 2.35 |
| this change-1 | 33.100 | 10.520 | 22.301 | 57,983,032 | 21,571,913 | 70 | 2.35 | 2.09 |
| main-2 | 32.133 | 9.510 | 22.352 | 59,527,935 | 21,571,913 | 70 | 2.09 | 1.86 |
| this change-2 | 32.977 | 10.533 | 22.171 | 57,983,032 | 21,571,913 | 70 | 1.86 | 2.35 |

Spill and build are process CPU in us per input row, split at the route's
events by the profile binary. Load is the 1-minute load average from
`/proc/loadavg` just before and just after the run. Every run printed
segments blake3 `5b8751c096bd9219ba0e4c75d2e5fec9513b84f306ecea4aa1745cfbe63f31cc`
and compaction record blake3
`310cd39c6e9d0faeb1a6cf09486ea29d8831d0b181582a9cd41acad6d5a11174`.

## Why: a diagnostic arm

The profile binary does not print the spill line's run-form figures, so
one more binary was built from this change with two temporary lines, not
committed: the spill tally printed to stderr, and the gather's set cap
read from an environment variable. Run once at the shipped
`RunGatherConfig::default()` (a minimum run of 4 rows, 256 sets per 8,192
rows) and once with a flat cap of 1,000,000 sets:

| Diagnostic run | Run-form cells | Cell-form cells | Run-form share | Runs | Sets | Spill | Process | Spill / main mean | Process / main mean | Load before | Load after |
|---|---|---|---|---|---|---|---|---|---|---|---|
| default cap | 3,102,054 | 6,719,286 | 0.316 | 20,010 | 11,730 | 10.543 | 33.175 | 1.108 | 1.034 | 2.52 | 2.36 |
| cap lifted | 7,103,521 | 2,717,819 | 0.723 | 29,142 | 26,583 | 8.805 | 31.169 | 0.926 | 0.971 | 2.36 | 2.18 |

The cells sum to 9,821,340 in both, the census's attribute cell count. Runs
and sets are summed over the 12,210 fragments as pushed. Both runs printed
the same output blake3 as the table above.

Two readings, each from these figures:

1. **The set cap binds at the gather.** An object here holds 1,221 streams
   in 2 blocks, so a block holds about 610 stream runs in about 5,618 rows
   (derived from the census shape). `SetCap::sets_for(5,618)` is 256, and a
   stream's set differs from its neighbours' (the census notes that a
   window's sets come mostly from distinct streams). So the gather admits
   about 256 of 610 runs: 0.723 x 256 / 610 = 0.303 of cells predicted,
   0.316 measured. R6's cap is stated per 8,192 output rows, where a window
   holds about 30 streams; in an input block the same row count holds about
   890 stream runs. Lifted, the run-form share is 0.723, the census's `a`
   at m = 4.
2. **The spill's CPU is mostly not per-cell copying.** At the full 0.723
   share the spill took 0.926 of main's CPU, not 0.45 to 0.75. Run form
   keeps decode as it is (R3: decode keeps today's arrays and detects runs
   on them) and still compresses and writes the scratch frames, whose bytes
   fell by 6.4 % (55,702,171 against 59,527,935). It removes the gather copy
   and the partition append of each admitted cell and adds one compare per
   cell and a set lookup per run. The census's arm B cut the spill to 0.41
   to 0.46 of arm A by removing the cells from the objects, which also
   removes their decode and their scratch bytes; that is why the registered
   band, scaled from it, sits below what a spill that still decodes every
   cell reaches. At the default cap the added per-run work outweighs the
   0.316 share it admits, hence 1.107.

The build reads the fragments back through the expanding reads in both
arms and its CPU is unchanged within 1 %.

## Stamp

| What | Value |
|---|---|
| Host | aarch64, 4 cores (`nproc`), `MemTotal` 8,256,512 kB, kernel 6.12.93+rpt-rpi-2712; fleet executor, shared with other sessions |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Binaries | `CARGO_BUILD_JOBS=2 cargo build --locked --release -p ravel-bench --bin rlog_compaction_profile`, copied to `.gate-logs/bin/profile-<arm>`: main at commit 8b81e05 (the spill module checked out from it over this change, which touches no other non-test code), and this change |
| Input | ref `scratch/3853-m0-l0`, `bench-data/3853-m0-l0/`, read with `git archive` into `/tmp/m0`; 30 objects, 337,100 rows, 23,509,875 stored bytes; never committed here |
| Store | in-memory `MemoryStore` behind the binary's timing wrapper; scratch under `.gate-logs/scratch/<arm>-<rep>`, fresh per run and removed after it |
| Order | main (warm-up, excluded), main-1, this change-1, main-2, this change-2, diagnostic default cap, diagnostic cap lifted |
