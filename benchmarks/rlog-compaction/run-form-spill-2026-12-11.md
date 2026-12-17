# Run-form spill on real L0 objects (issue #3853, RS-S2)

RS-S2 makes the scatter route's spill gather in run form
(`gather_runs`), build each stream fragment with `RunBatchBuilder` and
write it with `push_run_pieces`. This file measures the spill stage and the
whole route on the thirty L0 objects of `run-census-2026-12-10.md`, main
against this change.

Every section from the Verdict to the Stamp was taken before the port: the
build still read fragments through the expanding reads, so it paid for
every cell as before, and the gather admitted columns run by run (the old
per-run rule). The change was then ported onto a main where the build reads
fragments in run form and the gather's default is the consistent columns
rule (ADR-3853's consistent columns amendment). The section "After the
port" at the end measures that, on an x86_64 host; its figures replace
these as the measure of the change, and these stay for the record.

## Verdict (before the port)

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

Before the port the build read the fragments back through the expanding
reads in both arms, and its CPU was unchanged within 1 %.

## Stamp

| What | Value |
|---|---|
| Host | aarch64, 4 cores (`nproc`), `MemTotal` 8,256,512 kB, kernel 6.12.93+rpt-rpi-2712; fleet executor, shared with other sessions |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Binaries | `CARGO_BUILD_JOBS=2 cargo build --locked --release -p ravel-bench --bin rlog_compaction_profile`, copied to `.gate-logs/bin/profile-<arm>`: main at commit 8b81e05 (the spill module checked out from it over this change, which touches no other non-test code), and this change |
| Input | ref `scratch/3853-m0-l0`, `bench-data/3853-m0-l0/`, read with `git archive` into `/tmp/m0`; 30 objects, 337,100 rows, 23,509,875 stored bytes; never committed here |
| Store | in-memory `MemoryStore` behind the binary's timing wrapper; scratch under `.gate-logs/scratch/<arm>-<rep>`, fresh per run and removed after it |
| Order | main (warm-up, excluded), main-1, this change-1, main-2, this change-2, diagnostic default cap, diagnostic cap lifted |

## After the port: spill and build both in run form (x86_64)

What is measured: this change ported onto main at dispatch, where the
build reads scratch fragments in run form (`read_entries_runs`) and the
gather admits columns under the consistent columns rule, against that main,
whose spill still writes cell-form fragments. The window charge fix of the
same pull request is in the branch arm; it changes which bytes a window
counts, and on both fixtures here every stream fit one window in both arms
(1,221 windows for 1,221 streams on the real objects, 1,250 for 1,250 on
the synthetic fixture), with no fragment charged past its recorded cost.

### Pre-registration

Registered on issue #3853 before this run, in the comment titled
"Pre-registration: the scatter route with spill and build both in run
form", and repeated in the dispatch spec: route process CPU per input row,
branch over main, 0.78 to 0.90 on the real objects and 0.72 to 0.84 on the
synthetic fixture; the output segments' hash identical between the arms on
each fixture, any difference a kill.

### Verdict

**Synthetic fixture inside its band; real objects just below theirs; output
identical on both.** The ratio is the median over five paired rounds of
each round's branch over main.

| Figure | Median | Mean | Rounds | Registered band | Outcome |
|---|---|---|---|---|---|
| Route CPU per input row, real objects | 0.777 | 0.781 | 0.770 to 0.798 | 0.78 to 0.90 | miss, below: the median and 3 of 5 rounds sit under 0.78 |
| Route CPU per input row, synthetic | 0.728 | 0.737 | 0.722 to 0.761 | 0.72 to 0.84 | inside, every round |
| Segments blake3, real objects | `5b8751c096bd9219` in all ten runs | | | identical | inside |
| Segments blake3, synthetic | `1eb26c448acce7d0` in all ten runs | | | identical | inside |
| Spill CPU, real objects | 0.885 | 0.887 | 0.875 to 0.908 | none | |
| Build CPU, real objects | 0.727 | 0.727 | 0.713 to 0.740 | none | |
| Spill CPU, synthetic | 0.768 | 0.779 | 0.757 to 0.811 | none | |
| Build CPU, synthetic | 0.704 | 0.710 | 0.699 to 0.727 | none | |

The compaction record hashed the same in both arms too: `310cd39c6e9d0fae`
on the real objects and `f10c1f702cbbc380` on the synthetic fixture.

The real objects' miss is on the cheap side, and the build is the stage
that explains it. The band was set from the pre-port route figure of 0.835,
whose build was 0.805 (#3853 comment 7609274662); after the port the build
runs at 0.727. Reading, not measured separately: under the consistent
columns rule a fragment's runs share one set (12,209 sets over 12,210
fragments, against 26,583 sets for 29,142 runs under the per-run rule), so
the build maps about one set per fragment and the writer sees stream-long
runs where it saw runs of about ten rows. The spill, at 0.885, sits where
the pre-port diagnosis put it at this fragment size (0.910 on the same
objects at 27.6 rows per fragment, under the old rule).

### Runs

Real objects, one core (vCPU 2), main warm-up run first and excluded; us
per input row is process CPU, spill and build split at the route's events
by the profile binary:

| Round | Order | main us/row (spill, build) | branch us/row (spill, build) | Route ratio | Spill ratio | Build ratio | Load, main before/after | Load, branch before/after |
|---|---|---|---|---|---|---|---|---|
| 1 | main, branch | 16.880 (5.459, 11.274) | 13.473 (4.959, 8.342) | 0.798 | 0.908 | 0.740 | 1.18 / 1.14 | 1.14 / 1.12 |
| 2 | branch, main | 16.815 (5.437, 11.236) | 13.215 (4.822, 8.243) | 0.786 | 0.887 | 0.734 | 1.25 / 1.21 | 1.12 / 1.25 |
| 3 | main, branch | 16.919 (5.465, 11.309) | 13.148 (4.781, 8.225) | 0.777 | 0.875 | 0.727 | 1.21 / 1.24 | 1.24 / 1.27 |
| 4 | branch, main | 16.966 (5.448, 11.373) | 13.132 (4.784, 8.202) | 0.774 | 0.878 | 0.721 | 1.29 / 1.25 | 1.27 / 1.29 |
| 5 | main, branch | 17.144 (5.447, 11.552) | 13.204 (4.820, 8.240) | 0.770 | 0.885 | 0.713 | 1.25 / 1.19 | 1.19 / 1.31 |

Synthetic fixture, one core (vCPU 2), one warm-up run per arm first and
excluded:

| Round | Order | main us/row (spill, build) | branch us/row (spill, build) | Route ratio | Spill ratio | Build ratio | Load, main before/after | Load, branch before/after |
|---|---|---|---|---|---|---|---|---|
| 1 | main, branch | 16.304 (5.370, 10.733) | 11.789 (4.064, 7.523) | 0.723 | 0.757 | 0.701 | 1.29 / 1.57 | 1.57 / 1.19 |
| 2 | branch, main | 16.260 (5.324, 10.733) | 11.740 (4.037, 7.503) | 0.722 | 0.758 | 0.699 | 1.41 / 1.44 | 1.10 / 1.41 |
| 3 | main, branch | 16.216 (5.282, 10.730) | 11.808 (4.054, 7.550) | 0.728 | 0.768 | 0.704 | 1.33 / 1.47 | 1.47 / 1.40 |
| 4 | branch, main | 17.553 (6.527, 10.812) | 13.362 (5.296, 7.860) | 0.761 | 0.811 | 0.727 | 3.44 / 2.27 | 1.40 / 3.44 |
| 5 | main, branch | 16.373 (5.369, 10.798) | 12.259 (4.308, 7.742) | 0.749 | 0.802 | 0.717 | 2.27 / 1.50 | 1.50 / 3.26 |

The 1-minute load rose to 3.44 during round 4's branch run and to 3.26
during round 5's, and both arms of rounds 4 and 5 read higher than rounds 1
to 3; the median is the figure less moved by them.

### What the spill wrote and what the windows held

The same in every round of an arm, from the branch binary's spill and build
log lines (main's spill writes no run tier and its binary does not report
window charges):

| Figure | Real objects | Synthetic |
|---|---|---|
| Fragments | 12,210 | 7,500 |
| Rows per fragment, mean | 27.6 | 797.2 |
| Run-form cells | 6,887,157 | 143,207,054 |
| Cell-form cells | 2,934,183 | 35,512,525 |
| Run-form share of attribute cells | 0.701 | 0.801 |
| Runs per fragment | 1.07 (13,118) | 13.6 (102,266) |
| Distinct sets per fragment | 1.00 (12,209) | 1.00 (7,500) |
| Window budget | 100,663,296 | 1,974,607,872 |
| Most bytes a window charged the tracker | 308,134 | 3,006,358 |
| Largest fragment's charge | 45,171 | 648,796 |
| Fragments read back past their recorded cost | 0 | 0 |
| Route's tracked peak, both arms | 34,574,553 | 2,337,172,438 |

The run-form share on the real objects, 0.701 under the consistent columns
rule, is the figure ADR-3853's consistent columns amendment left to
measure; it sits just under the whole-stream share of 0.705 that amendment
expected it near. The route's tracked peak is the same in both arms and is
far above what any window charged.

### The part target on the real objects

The dispatch asked for `--l1-part-memory-target-bytes 1160179712` in both
arms on both fixtures. On the real objects that target cannot run the
route: under the 128 MiB resident ceiling the two-level merge refuses on
group size (`TwoLevelUnsupported`, `GroupSize`: per input 42,082,995 bytes
against a run target of 268,435,456 and a ceiling of 134,217,728), and
under a 4 GiB ceiling the bucket merges single-level. Both arms there ran
at the earlier sections' explicit target of 16,777,216, which also keeps
the output bytes independent of the host's memory. The synthetic fixture
ran at 1,160,179,712.

### The spill probe's bands

`probe_spill_phases` (`crates/ravel-maintain/src/rlog/scatter_spill.rs`)
now runs its hand-rolled phases under the route's own gather configuration,
`spill_gather_config` for the gather and the partition's builder, instead of
R6's default cap, so its per-phase split describes the same spill as the
whole `spill_inputs` figure beside it. Its bands were re-set from what it
measured on this host in release, five repetitions, 1-minute load 1.48 to
1.56: medians of 541 ns/row for read, decode and gather, 692 for partition
plus push (rounds 679 to 719), 1,326 for `spill_inputs` and 13.1 scratch
bytes per row. The bands are those medians about 30 % either side (scratch
bytes 12.0 to 14.5, being deterministic).

### Commands

Binaries, both from this checkout, `CARGO_BUILD_JOBS=4 cargo build --locked
--release -p ravel-bench --bin rlog_compaction_profile`: the branch as
committed, and main by checking out from main at dispatch the five
non-test files this change touches (the profile binary, `run_census.rs`,
`scatter.rs`, `scatter_build.rs`, `scatter_spill.rs`), building, and
checking them back out.

```sh
S=.gate-logs/scratch/<fixture>-<arm>-<round>   # fresh per run, removed after
# real objects
taskset -c 2 $B --l0-dir /tmp/m0/bench-data/3853-m0-l0 --scratch-dir $S \
  --merge-resident-ceiling-bytes 134217728 --l1-part-memory-target-bytes 16777216 \
  --geometry-floor-decoded-rows 0 --level2-workers 1 --scatter \
  --scatter-scratch-need-percent 600 --scatter-spill-workers 1 --scatter-encode-tasks 1
# synthetic fixture
taskset -c 2 $B --shape cluster --median-records 9400 --min-records 6000 --max-records 14000 \
  --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250 \
  --inputs 600 --scratch-dir $S --merge-resident-ceiling-bytes 4294967296 \
  --l1-part-memory-target-bytes 1160179712 --level2-workers 1 --scatter \
  --scatter-scratch-need-percent 600 --scatter-spill-workers 1 --scatter-encode-tasks 1 \
  --scatter-group-memory-bytes 4294967296
```

### Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), `MemTotal` 32,132,612 kB, kernel 7.0.0-1011-aws; fleet executor, shared with other sessions |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Main | main at dispatch, the commit "test(maintain): cover dual-kind and nested values in the run-form build" |
| Cargo jobs | `CARGO_BUILD_JOBS=4` |
| Input, real | ref `scratch/3853-m0-l0`, `bench-data/3853-m0-l0/`, read with `git archive` into `/tmp/m0`; 30 objects, 337,100 rows, 23,509,875 stored bytes; never committed here |
| Input, synthetic | `--shape cluster`, seed 3819 (the default): 600 objects, 1,250 streams, 5,979,022 rows, 652,352,658 L0 bytes, 20 L1 parts |
| Store | in-memory `MemoryStore` behind the binary's timing wrapper; scratch on the local disk |
| Order | synthetic branch warm-up (excluded); real: main warm-up (excluded), then rounds 1 to 5 in the order the table gives; synthetic: main warm-up (excluded), then rounds 1 to 5 likewise |
