# Where the run-form spill's CPU goes (issue #3853, RS-S2 diagnosis)

`run-form-spill-2026-12-11.md` measured the run-form spill (RS-S2) on the
thirty real L0 objects of `run-census-2026-12-10.md` and missed its band:
the spill stage took 1.107 of main's CPU per input row (band 0.45 to 0.75),
0.926 with the gather's set cap lifted, and scratch bytes fell 6.4 %. This
file measures why. It changes the design nothing: the one code change is
the spill gather's set cap (Change 1 below), and the rest is census
figures, a spill tally on the profile binary's output and a finer profile
split of the spill stage.

## Answers against the registered expectations

| Question | Registered expectation | Measured | Outcome |
|---|---|---|---|
| A: which columns break the sets | at most 3 columns carry 90 % or more of the value changes, and with them left out a stream has at most 1.5 distinct sets over the 30 objects | 2 columns carry 100 % of the value changes, but there are only 3 value changes in 34,729 boundaries; with those 2 left out a stream keeps 5.953 distinct sets. Sets break by flips (a column constant over one run and not the next), 36,624 of them, spread over 10 columns | **miss** on the sets figure (5.953 against at most 1.5) |
| B: spill CPU per row, this change over main, at the large fragment size | 0.70 to 0.88 | 0.726 on the synthetic cluster fixture at 4 GiB group memory (797.2 rows per fragment). The real objects cannot be spilled in one group (see Question B); at their largest reachable size, 2 groups and 138.0 rows per fragment, 0.816 | **inside** the band. Reading: at or below 0.80, so the loss at the small size is cost per fragment and column |
| C: leaf profile | none registered | see Question C | |

Output identity held in every run: each input set published the same L1
segments and compaction record in every arm (blake3 under Runs).

## Change 1: the spill gather's set cap

The spill's gather ran under `RunGatherConfig::default()`: a minimum run of
4 rows and `SetCap::DEFAULT`, 256 sets per 8,192 rows. An input block of
these objects holds about 611 stream runs and 591 distinct sets in 5,618
rows (measured, Question C), so the cap admitted about 256 of them. The
spill now gathers with `spill_gather_config()` in
`crates/ravel-maintain/src/rlog/scatter_spill.rs`: the default minimum run
with `SetCap { sets: 1, per_rows: min_run_rows }`, whose `sets_for(n)` is
at least `n / min_run_rows`, the most runs of `min_run_rows` rows a block of
`n` rows can hold, so the cap never refuses a set. `RunGatherConfig`'s
default is unchanged for every other caller, and the partition's
`RunBatchBuilder` takes the same cap, which cannot bind for the same
reason, since the partition appends whole gathered runs. The test
`spill_gather_cap_admits_every_run_a_block_can_hold` pins the bound; with
`SetCap::DEFAULT` in its place it fails at 1,067 rows (cap 256, runs 266).

Re-measured as the "change" arm of Question B at the results file's own
command: run-form cells 7,103,521, cell-form cells 2,717,819, runs 29,142
and sets 26,583, the cap-lifted diagnostic arm of
`run-form-spill-2026-12-11.md` to the cell, and a spill ratio of 0.910 on
this host (the cap-lifted arm was 0.926 on the earlier aarch64 host).

## Question B: fragment size

### Finding one group

One spill group needs a group memory `G` of at least the summed input
estimates, and one configured spill worker needs `max(G, largest input)`
within the resident ceiling `U`, or the route refuses with `WorkerMemory`.
On these objects that cannot be met: a larger `U` lets the unit's plain
merge fit, so it never reaches the route. With `G = U` and every other flag
as in the results file's command:

| `U` = `G` (bytes) | Merge plan mode | Spill groups | Rows per fragment |
|---|---|---|---|
| 134,217,728 (default `G`) | cursor | 10 | 27.6 |
| 268,435,456 | cursor | 5 | 55.2 |
| 536,870,912 | cursor | 3 | 92.0 |
| 750,000,000, 850,000,000, 920,000,000 | cursor | 2 | 138.0 |
| 945,000,000, 960,000,000, 965,000,000, 1,100,000,000, 1,300,000,000, 1,600,000,000, 2,147,483,648, 4,294,967,296 | resident | none, the unit took the plain merge | |

With 2 groups at 920,000,000 bytes the summed estimate is above 920 MB,
and every ceiling from 945,000,000 bytes up plans the unit resident, so no
flag combination gives one group on these objects. As the task specified for
that case, the large size is the synthetic fixture with `--shape cluster`
at 4 GiB group memory and the small size the same fixture at 256 MiB.
The real objects at 10 groups (the results file's command) and at 2 groups
(their largest reachable size) were measured too.

### Runs

Spill and process are CPU in us per input row, split at the route's events
by the profile binary. Load is the 1-minute load average before / after,
prefixed by the vCPU the run was pinned to. Every run exited 0 with every
row through the scatter route (`fallback_rows` 0).

| Input, size | Rep | Spill main | Spill change | Spill ratio | Process main | Process change | Process ratio | Build main | Build change | Load main | Load change | Scratch bytes main | Scratch bytes change |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| real, 10 groups, 27.6 rows/fragment | 1 | 5.483 | 5.003 | 0.912 | 17.582 | 17.037 | 0.969 | 11.960 | 11.891 | 2: 0.94 / 1.04 | 2: 1.04 / 1.19 | 59,527,935 | 55,702,171 |
| real, 10 groups | 2 | 5.505 | 4.998 | 0.908 | 17.536 | 17.008 | 0.970 | 11.888 | 11.864 | 2: 1.40 / 1.34 | 2: 1.34 / 1.42 | 59,527,935 | 55,702,171 |
| real, 2 groups, 138.0 rows/fragment | 1 | 5.058 | 4.125 | 0.816 | 15.853 | 14.532 | 0.917 | 10.643 | 10.264 | 2: 1.19 / 1.31 | 2: 1.31 / 1.40 | 40,236,029 | 39,903,313 |
| real, 2 groups | 2 | 5.056 | 4.133 | 0.817 | 15.849 | 14.540 | 0.917 | 10.645 | 10.265 | 2: 1.42 / 1.33 | 2: 1.33 / 1.25 | 40,236,029 | 39,903,313 |
| cluster, 256 MiB, 96 groups, 49.8 rows/fragment | 1 | 5.989 | 4.786 | 0.799 | 20.606 | 19.491 | 0.946 | 14.387 | 14.472 | 2: 1.25 / 4.02 | 4: 1.25 / 4.24 | 1,098,708,128 | 1,068,237,599 |
| cluster, 256 MiB | 2 | 6.022 | 4.759 | 0.790 | 20.664 | 19.290 | 0.934 | 14.432 | 14.325 | 4: 2.63 / 3.43 | 2: 2.63 / 3.66 | 1,098,708,128 | 1,068,237,599 |
| cluster, 4 GiB, 6 groups, 797.2 rows/fragment | 1 | 5.796 | 4.248 | 0.733 | 18.894 | 17.325 | 0.917 | 12.878 | 12.871 | 2: 4.24 / 2.63 | 4: 4.02 / 2.63 | 889,556,989 | 883,126,915 |
| cluster, 4 GiB | 2 | 5.809 | 4.181 | 0.720 | 18.863 | 17.168 | 0.910 | 12.835 | 12.767 | 4: 0.88 / 2.40 | 2: 0.88 / 2.65 | 889,556,989 | 883,126,915 |

| Input, size | Spill ratio, mean | Process ratio, mean |
|---|---|---|
| real, 27.6 rows/fragment | 0.910 | 0.969 |
| real, 138.0 rows/fragment | 0.816 | 0.917 |
| cluster, 49.8 rows/fragment | 0.795 | 0.940 |
| cluster, 797.2 rows/fragment | **0.726** | 0.914 |

The fixture's 4 GiB arm gives 6 groups, not one: 600 inputs at about
100 inputs per group. Its fragments hold 797.2 rows, 29 times the real
objects' 27.6, which is what the question asks the large arm to reach. The
change arm's spill tally (run-form cells, cell-form cells, runs, sets) is
143,234,977 / 35,484,602 / 209,090 / 126,001 at 256 MiB and 143,234,977 /
35,484,602 / 113,367 / 13,102 at 4 GiB; on the real objects 7,103,521 /
2,717,819 / 29,142 / 26,583 at 10 groups and 7,103,521 / 2,717,819 /
26,073 / 12,062 at 2 groups.

### Cost per fragment (inferred)

Taking the spill CPU as a fixed cost per row plus a cost per fragment, the
two sizes of each input set give the cost per fragment as the slope. The
group count differs with the fragment count, so a cost per group is
folded into it.

| Input | Change, us per fragment | Main, us per fragment | Change, us per row at no fragment cost | Main, us per row at no fragment cost | Ratio there |
|---|---|---|---|---|---|
| real objects (12,210 against 2,442 fragments) | 30.1 | 15.1 | 3.911 | 4.948 | 0.790 |
| cluster fixture (120,000 against 7,500 fragments) | 29.7 | 10.8 | 4.177 | 5.789 | 0.722 |

A fragment costs the run-form spill about 30 us and main's spill 11 to 15
us. At the real objects' 27.6 rows per fragment the change's fragment cost
is 1.09 us of its 5.0 us per row; that alone moves the ratio from about
0.79 to 0.91.

## Question A: which columns break the sets

`--census` now also reports `run_census::set_breaks` at a minimum run of 4
rows, the gather's admission. A stream's admitted runs are taken in object
sequence order, then stored row order; a boundary is a pair of consecutive
ones. At a boundary a column is a *value change* when it is constant over
both runs with different values, and a *flip* when it is constant over
exactly one of them (it varies over the other run, or is absent from a row
of it). The sets per stream are the distinct constant sets of a stream's
admitted runs, with the top `k` columns of a ranking left out of every
set, averaged over the streams that have an admitted run. The test
`set_breaks_match_the_hand_worked_buckets` pins every figure on the
module's hand-worked bucket and on two more buckets worked by hand.

```sh
.gate-logs/bin/profile-census --l0-dir /tmp/m0/bench-data/3853-m0-l0 --census
```

```text
census: 30 objects, 337100 rows, 1221 streams, 36628 (object, stream) pairs, 36628 runs
  set breaks at m 4: 1221 streams, 35950 admitted runs, 34729 boundaries, 23595 with a changed set; 3 value changes in 2 columns, 36624 flips; 10 columns change or flip
```

Top columns by value changes, the ranking the question names:

| Column (type tag) | Value changes | Of boundaries | Of value changes | Cumulative | Flips |
|---|---|---|---|---|---|
| protocol (1, string) | 2 | 0.00006 | 0.667 | 0.667 | 764 |
| cache_status (1, string) | 1 | 0.00003 | 0.333 | 1.000 | 2,264 |

Only 2 columns ever change value between two runs where they are constant
on both sides. Top columns by value changes plus flips:

| Column (type tag) | Value changes | Flips | Of changes plus flips | Cumulative |
|---|---|---|---|---|
| sampled (1, string) | 0 | 9,106 | 0.249 | 0.249 |
| retries (2, int) | 0 | 7,381 | 0.202 | 0.450 |
| status (2, int) | 0 | 6,627 | 0.181 | 0.631 |
| tls_version (1, string) | 0 | 5,792 | 0.158 | 0.789 |
| cache_status (1, string) | 1 | 2,264 | 0.062 | 0.851 |
| method (1, string) | 0 | 2,167 | 0.059 | 0.910 |
| content_type (1, string) | 0 | 1,535 | 0.042 | 0.952 |
| protocol (1, string) | 2 | 764 | 0.021 | 0.973 |
| compression (1, string) | 0 | 756 | 0.021 | 0.994 |
| user_id (1, string) | 0 | 232 | 0.006 | 1.000 |

Mean distinct sets per stream over the 30 objects, the top `k` columns of
each ranking left out:

| k | 0 | 1 | 2 | 3 | 5 | 10 |
|---|---|---|---|---|---|---|
| by value changes | 6.933 | 6.676 | 5.953 | 5.953 | 5.953 | 5.953 |
| by value changes plus flips | 6.933 | 5.464 | 4.542 | 3.620 | 2.429 | 1.000 |

Reading: a stream's sets are not broken by attributes that move from one
value to another; they are broken by low-cardinality per-row attributes
(`sampled`, `retries`, `status`, `tls_version`, ...) that happen to hold one
value over a short run in one object and not in the next. With runs of
about 9 rows (the census's `L` is 9.285 at m = 4), such a column is constant
by chance often enough to join a run's set, and each such join makes the
set new. 23,595 of the 34,729 boundaries (0.679) change the set. With the 10
flipping columns left out every stream keeps exactly one set. Six columns
carry 91.0 % of the breaks, more than the 3 registered.

## Question C: leaf profile

`--features profiling` builds (frame pointers, the README's flamegraph
section), `RAVEL_BENCH_PROFILE_SVG` set and
`RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`, 997 Hz. The profile binary now
splits the spill stage's samples (the first three `SCATTER_STAGES` rows) by
the stack rules of `SPILL_PARTS`, first match wins: compression, then the
file write, the run tier's and the cell tier's payload encode, the rest of
the push, then the partition (cell tier when a `ColumnarBatchBuilder` frame
is on the stack, else run tier when a `RunBatchBuilder` or
`RunAppendSource` frame is), then the gather, then page decode; allocation
and memcpy count apart only when no such frame is on the stack. Figures are
us per input row estimated from samples (samples / 997 / rows), with the
share of the spill's samples. The sampled totals (last row) sit within 3 %
of the timed spill CPU of Question B.

| Part | main real10 | change real10 | main real2 | change real2 | main cl256m | change cl256m | main cl4g | change cl4g |
|---|---|---|---|---|---|---|---|---|
| compression (zstd, lz4) | 0.613 (11.0 %) | 0.530 (10.4 %) | 0.461 (9.1 %) | 0.405 (9.7 %) | 0.639 (10.6 %) | 0.567 (11.7 %) | 0.500 (8.5 %) | 0.467 (11.0 %) |
| file write (ExtentWriter::flush, std::fs) | 0.021 (0.4 %) | 0.021 (0.4 %) | 0.015 (0.3 %) | 0.018 (0.4 %) | 0.023 (0.4 %) | 0.022 (0.4 %) | 0.018 (0.3 %) | 0.018 (0.4 %) |
| payload encode: run tier (encode_run_tier) | 0.000 (0.0 %) | 0.024 (0.5 %) | 0.000 (0.0 %) | 0.000 (0.0 %) | 0.001 (0.0 %) | 0.017 (0.4 %) | 0.001 (0.0 %) | 0.001 (0.0 %) |
| payload encode: cell tier (encode_payload) | 0.202 (3.6 %) | 0.057 (1.1 %) | 0.179 (3.5 %) | 0.074 (1.8 %) | 0.172 (2.8 %) | 0.084 (1.7 %) | 0.164 (2.8 %) | 0.080 (1.9 %) |
| push: validate, key checks, crc, other | 0.675 (12.2 %) | 0.259 (5.1 %) | 0.539 (10.6 %) | 0.176 (4.2 %) | 0.584 (9.7 %) | 0.178 (3.7 %) | 0.460 (7.8 %) | 0.139 (3.3 %) |
| partition: cell tier (ColumnarBatchBuilder) | 1.904 (34.3 %) | 1.291 (25.5 %) | 1.512 (29.7 %) | 0.934 (22.5 %) | 2.194 (36.3 %) | 1.104 (22.7 %) | 2.201 (37.5 %) | 0.978 (23.0 %) |
| partition: run tier (set mapping, interning) | 0.000 (0.0 %) | 1.065 (21.0 %) | 0.000 (0.0 %) | 0.595 (14.3 %) | 0.000 (0.0 %) | 0.885 (18.2 %) | 0.000 (0.0 %) | 0.514 (12.1 %) |
| partition: other (run index, sort) | 0.033 (0.6 %) | 0.009 (0.2 %) | 0.018 (0.4 %) | 0.030 (0.7 %) | 0.024 (0.4 %) | 0.026 (0.5 %) | 0.020 (0.3 %) | 0.027 (0.6 %) |
| run detection and gather | 1.538 (27.7 %) | 1.238 (24.4 %) | 1.663 (32.7 %) | 1.288 (31.0 %) | 1.757 (29.1 %) | 1.324 (27.2 %) | 1.823 (31.0 %) | 1.353 (31.7 %) |
| page decode (decompression, column decode) | 0.559 (10.1 %) | 0.556 (11.0 %) | 0.690 (13.6 %) | 0.619 (14.9 %) | 0.637 (10.5 %) | 0.637 (13.1 %) | 0.672 (11.4 %) | 0.665 (15.6 %) |
| allocation and memcpy, not attributable | 0.000 (0.0 %) | 0.006 (0.1 %) | 0.003 (0.1 %) | 0.000 (0.0 %) | 0.004 (0.1 %) | 0.004 (0.1 %) | 0.003 (0.1 %) | 0.004 (0.1 %) |
| spill other (fetch, plan, runtime) | 0.009 (0.2 %) | 0.018 (0.4 %) | 0.003 (0.1 %) | 0.012 (0.3 %) | 0.012 (0.2 %) | 0.017 (0.3 %) | 0.015 (0.3 %) | 0.015 (0.4 %) |
| spill samples = us per row | 1867 = 5.555 | 1705 = 5.073 | 1708 = 5.082 | 1395 = 4.151 | 36048 = 6.047 | 28998 = 4.865 | 35029 = 5.876 | 25404 = 4.262 |

real10 and real2 are the real objects at 10 and 2 groups; cl256m and cl4g
the cluster fixture at 256 MiB and 4 GiB. The scratch codec is lz4 in every
arm.

What the parts say, each from the table:

1. **The run tier's partition is the new cost, and half of it is per
   fragment.** It is 1.065 us per row at 27.6 rows per fragment and 0.595 at
   138.0 on the real objects; 0.885 at 49.8 and 0.514 at 797.2 on the
   fixture. As a slope that is 16.2 us per fragment on the real objects
   ((1.065 - 0.595) x 337,100 / 9,768) and 19.7 us on the fixture
   ((0.885 - 0.514) x 5,979,022 / 112,500). Its heaviest innermost frames
   in the change's real10 profile (a second profiled run, `prof-change-real10-2`)
   are `run_batch::check_run_column` (52 samples), `RunBatchBuilder::intern_entry`
   (40), `content_hash` (37), `value_hash` (37), `RunBatchBuilder::lookup_column`
   (31) and `intern_column` (27) of its 353; at 138.0 rows per fragment
   `lookup_column` (37) and `RunColumn::name` (35) lead, a lookup of each
   run column by name per fragment.
2. **What run form saves, it saves where the design said.** The cell tier's
   partition fell from 1.904 to 1.291 (real10) and from 2.201 to 0.978
   (cl4g); the push's checks from 0.675 to 0.259 and from 0.460 to 0.139;
   the cell tier's encode from 0.202 to 0.057; and the gather got cheaper
   too, 1.538 to 1.238 and 1.823 to 1.353. Page decode is unchanged within
   0.08 us per row, as R3 keeps decode as it is.
3. **The remaining large parts are the gather (1.24 to 1.35 us per row, 24
   to 32 % of the change's spill), the cell tier's partition (0.93 to 1.29)
   and compression (0.41 to 0.57).** Compression fell only 7 to 14 %
   although the payload it compresses fell 43 to 53 % (counts below): lz4
   costs about 1.3 ns per payload byte in main's real10 arm (0.613 us per
   row over 156,113,785 payload bytes for 337,100 rows) and about 2.0 ns in
   the change's (0.530 over 89,101,925), so the bytes run form removes were
   cheap for lz4 and the compressed body barely moves (-6.4 % at real10,
   -0.7 % at cl4g).

### Counts per fragment

From a temporary tally, not committed: atomic counters in
`ExtentWriter::push_checked`, `encode_payload` and `encode_run_tier`
printed by `ExtentWriter::finish`, built once over main and once over the
change. Every figure is per fragment as handed to the extent writer.

| Per fragment | real10 main | real10 change | real2 main | real2 change | cl256m main | cl256m change | cl4g main | cl4g change |
|---|---|---|---|---|---|---|---|---|
| fragments | 12,210 | 12,210 | 2,442 | 2,442 | 120,000 | 120,000 | 7,500 | 7,500 |
| rows | 27.6 | 27.6 | 138.0 | 138.0 | 49.8 | 49.8 | 797.2 | 797.2 |
| cell-tier columns | 29.13 | 9.67 | 29.13 | 13.50 | 29.89 | 14.01 | 29.89 | 29.75 |
| of which all-absent | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| run columns | 0.00 | 22.17 | 0.00 | 23.62 | 0.00 | 24.55 | 0.00 | 25.16 |
| runs, as pushed | 1.00 | 2.39 | 1.00 | 10.68 | 1.00 | 1.74 | 1.00 | 15.12 |
| non-empty sets | 0.00 | 2.18 | 0.00 | 4.94 | 0.00 | 1.05 | 0.00 | 1.75 |
| bytes: piece table, keys, fixed columns, stream | 2,664 | 2,664 | 13,007 | 13,007 | 8,486 | 8,486 | 134,575 | 134,575 |
| bytes: cell-tier column names and types | 335 | 101 | 335 | 147 | 353 | 165 | 353 | 351 |
| bytes: cell-tier validity bitmaps | 113 | 37 | 516 | 253 | 199 | 91 | 2,992 | 2,982 |
| bytes: cell-tier cells | 8,667 | 3,692 | 43,336 | 18,461 | 16,185 | 3,443 | 258,953 | 55,095 |
| bytes: cell-tier dictionaries and residual attributes | 993 | 223 | 3,745 | 763 | 1,759 | 385 | 22,517 | 3,744 |
| bytes: run columns (names, types, tables) | 0 | 473 | 0 | 499 | 0 | 578 | 0 | 591 |
| bytes: set directory | 0 | 98 | 0 | 223 | 0 | 55 | 0 | 91 |
| bytes: run list | 9 | 9 | 45 | 45 | 18 | 18 | 294 | 294 |
| bytes: payload, uncompressed | 12,786 | 7,297 | 60,988 | 33,397 | 27,004 | 13,223 | 419,688 | 197,724 |
| bytes: frame body, compressed | 4,863 | 4,550 | 16,465 | 16,328 | 9,144 | 8,890 | 118,596 | 117,738 |

A pushed fragment carries no all-absent cell column (measured: 0 in every
arm). The gathered blocks the partition reads do carry
them (`gather.rs`, the `retain` on `run_form`), and a second temporary
tally over the gather (real objects, change, 10 groups) counted them: 60
blocks, 57.0 cell columns per block of which 0.88 all-absent (53 in all),
48.5 run columns, 610.9 runs and 591.3 non-empty sets per block, 5,618.3
rows per block. So all-absent columns are not what the per-fragment cost
is made of on these objects; a set per run is. At 4 GiB on the fixture the
change's fragments carry 29.75 cell-tier columns beside 25.16 run columns,
against 29.89 cell-tier columns in main: with 15.12 runs per fragment,
most run-form columns presumably also have a run that holds them cell-form
(inferred, not counted), so a fragment pays per column in both tiers.

### Top 15 exclusive leaves of the spill stage

Leaf frames as the sampler names them, inlined frames included; the share
is of the spill stage's samples, then the sample count.

cluster fixture, 256 MiB (49.8 rows per fragment) and 4 GiB (797.2), main
and change:

```text
main, 256 MiB
   9.268%   3341  __libc_realloc
   8.958%   3229  core::ptr::copy_nonoverlapping::<u8>
   6.325%   2280  core::ptr::write::<u32>
   6.111%   2203  <core::ptr::non_null::NonNull<alloc::sync::ArcInner<[i32]>>>::as_ref
   5.867%   2115  <core::ptr::non_null::NonNull<ravel_logseg::gather::EntryPlan> as core::cmp::PartialEq>::eq
   4.339%   1564  <lz4_flex::block::hashtable::HashTable4KU16 as lz4_flex::block::hashtable::HashTable>::put_at
   3.809%   1373  <ravel_logseg::columnar_batch::ColumnarBatchBuilder>::resolve_columns
   3.615%   1303  <u8 as core::slice::cmp::SlicePartialEq<u8>>::equal_same_length
   3.038%   1095  <usize>::trailing_zeros
   2.985%   1076  lz4_flex::block::compress::compress_internal::<HashTable4KU16, false, SliceSink>
   2.838%   1023  malloc
   2.766%    997  core::str::converts::from_utf8
   2.505%    903  <usize as SliceIndex<[Option<Vec<u64>>]>>::index
   2.008%    724  cfree
   1.764%    636  <ravel_logseg::columnar_batch::ColumnarBatchBuilder>::append_row_runs

change, 256 MiB
   8.032%   2329  lz4_flex::block::compress::compress_internal::<HashTable4KU16, false, SliceSink>
   5.676%   1646  malloc
   5.256%   1524  __libc_realloc
   5.121%   1485  core::ptr::copy_nonoverlapping::<u8>
   4.521%   1311  cfree
   3.373%    978  lz4_flex::block::compress::get_batch
   3.321%    963  <ravel_logseg::dict_values::Validity>::get
   2.886%    837  <ravel_logseg::gather::ColBuild>::take_run
   2.862%    830  <ravel_logseg::gather::CallColumns>::taken
   2.831%    821  core::str::validations::run_utf8_validation
   2.776%    805  <core::hash::sip::Hasher<Sip13Rounds> as core::hash::Hasher>::write
   2.748%    797  <u8 as core::slice::cmp::SlicePartialEq<u8>>::equal_same_length
   2.245%    651  BIT_reloadDStream_internal
   1.945%    564  core::core_arch::x86::sse2::_mm_movemask_epi8
   1.907%    553  <Iter<u32> as Iterator>::any::<ravel_logseg::gather::run_constant<u32>::{closure#0}>

main, 4 GiB
  12.455%   4363  core::ptr::copy_nonoverlapping::<u8>
   7.440%   2606  <u8 as core::slice::cmp::SlicePartialEq<u8>>::equal_same_length
   7.000%   2452  <alloc::raw_vec::RawVecInner>::non_null::<u8>
   6.243%   2187  <core::ptr::non_null::NonNull<alloc::sync::ArcInner<[i64]>>>::as_ref
   6.026%   2111  lz4_flex::block::compress::compress_internal::<HashTable4K, false, SliceSink>
   5.986%   2097  <ravel_logseg::gather::BlockPlan>::gather_dynamic::<u32>
   5.632%   1973  <core::num::nonzero::NonZero<u16>>::trailing_zeros
   5.478%   1919  ravel_logseg::columnar_batch::copy_column
   5.036%   1764  __libc_realloc
   2.424%    849  <lz4_flex::block::hashtable::HashTable4K as lz4_flex::block::hashtable::HashTable>::put_at
   2.287%    801  ravel_logseg::columnar_batch::span_bytes
   2.104%    737  <core::option::Option<alloc::vec::Vec<u64>>>::as_ref
   1.998%    700  BIT_reloadDStream_internal
   1.670%    585  core::str::converts::from_utf8
   1.445%    506  <core::ptr::non_null::NonNull<u32> as core::cmp::PartialEq>::eq

change, 4 GiB
   8.861%   2251  <u8 as core::slice::cmp::SlicePartialEq<u8>>::equal_same_length
   7.609%   1933  lz4_flex::block::compress::compress_internal::<HashTable4K, false, SliceSink>
   6.826%   1734  <ravel_logseg::gather::CallColumns>::taken
   6.601%   1677  core::ptr::copy_nonoverlapping::<u8>
   3.846%    977  <ravel_logseg::dict_values::Validity>::get
   3.523%    895  __libc_realloc
   3.287%    835  lz4_flex::block::compress::backtrack_match
   3.283%    834  core::str::validations::run_utf8_validation
   3.070%    780  malloc
   2.712%    689  ravel_logseg::columnar_batch::copy_column
   2.673%    679  BIT_getMiddleBits
   2.511%    638  <core::hash::sip::Hasher<Sip13Rounds> as core::hash::Hasher>::write
   2.283%    580  cfree
   2.271%    577  <ravel_logseg::gather::BlockPlan>::gather_fixed::<u32>
   2.232%    567  <hashbrown::raw::RawTableInner>::record_item_insert_at
```

real objects, 10 groups (27.6 rows per fragment) and 2 groups (138.0),
main and change:

```text
main, 10 groups
  11.355%    212  __libc_realloc
   7.927%    148  lz4_flex::block::compress::compress_internal::<HashTable4KU16, false, SliceSink>
   5.892%    110  core::ptr::copy_nonoverlapping::<u8>
   5.624%    105  <ravel_logseg::dict_values::Validity>::get
   5.356%    100  <core::result::Result<(), ravel_logseg::error::LogSegError> as Try>::branch
   5.356%    100  ravel_logseg::columnar_batch::copy_column
   5.142%     96  <core::option::Option<&i32>>::copied
   4.767%     89  core::str::validations::run_utf8_validation
   3.696%     69  malloc
   3.160%     59  cfree
   2.732%     51  <core::result::Result<&[u8; 8], TryFromSliceError>>::copied
   2.464%     46  core::ptr::write::<u32>
   2.196%     41  <u8 as core::slice::cmp::SlicePartialEq<u8>>::equal_same_length
   1.768%     33  <Range<usize> as Iterator>::try_fold::<..., <ravel_logseg::columnar_batch::ColumnarLogBatch>::check::{closure#2}...>
   1.393%     26  <*mut (u64, u32)>::sub

change, 10 groups
  10.029%    171  <lz4_flex::block::hashtable::HashTable4KU16 as lz4_flex::block::hashtable::HashTable>::put_at
   7.331%    125  <ravel_logseg::gather::CallColumns>::taken
   6.276%    107  __libc_realloc
   5.865%    100  cfree
   5.630%     96  malloc
   5.220%     89  core::str::validations::run_utf8_validation
   3.930%     67  core::ptr::copy_nonoverlapping::<u8>
   2.639%     45  <Iter<u32> as Iterator>::any::<ravel_logseg::gather::run_constant<u32>::{closure#0}>
   2.639%     45  <ravel_logseg::run_batch_builder::RunBatchBuilder>::append_row_runs
   2.463%     42  <core::hash::sip::Hasher<Sip13Rounds> as core::hash::Hasher>::write
   2.170%     37  _mm_storeu_si128
   2.111%     36  <ravel_logseg::columnar_batch::VarBytes>::get
   1.877%     32  calloc
   1.818%     31  core::hash::sip::u8to64_le
   1.642%     28  core::core_arch::x86::sse2::_mm_movemask_epi8

main, 2 groups
  17.389%    297  <core::option::Option<ravel_logseg::gather::DictBuild>>::as_ref
  14.696%    251  core::ptr::copy_nonoverlapping::<u8>
   9.778%    167  __libc_realloc
   6.382%    109  lz4_flex::block::compress::backtrack_match
   5.094%     87  ravel_logseg::columnar_batch::span_bytes
   4.684%     80  core::str::validations::run_utf8_validation
   2.635%     45  <u8 as core::slice::cmp::SlicePartialEq<u8>>::equal_same_length
   2.518%     43  <lz4_flex::block::hashtable::HashTable4KU16 as lz4_flex::block::hashtable::HashTable>::put_at
   1.639%     28  <ravel_logseg::columnar_batch::ColumnarLogBatch>::check
   1.581%     27  malloc
   1.347%     23  <ravel_logseg::columnar_batch::VarBytes>::extend_from
   1.347%     23  cfree
   1.288%     22  <Range<usize> as Iterator>::try_fold::<..., <ravel_logseg::columnar_batch::ColumnarLogBatch>::check::{closure#2}...>
   1.171%     20  <ravel_logseg::columnar_batch::VarBytes>::try_push
   1.112%     19  <ravel_logseg::columnar_batch::Bitmap>::get

change, 2 groups
   8.746%    122  <RangeFrom<usize> as SliceIndex<[u8]>>::index
   8.029%    112  core::ptr::copy_nonoverlapping::<u8>
   5.520%     77  __libc_realloc
   3.441%     48  <ravel_logseg::gather::BlockPlan>::gather_dynamic::<u32>
   3.082%     43  <ravel_logseg::gather::ColBuild>::take_run
   3.011%     42  <ravel_logseg::columnar_batch::ColumnarBatchBuilder>::dest_stream
   3.011%     42  core::str::validations::run_utf8_validation
   2.867%     40  core::str::converts::from_utf8
   2.724%     38  cfree
   2.724%     38  malloc
   2.724%     38  ravel_logseg::run_batch_builder::content_hash
   2.652%     37  <ravel_logseg::gather::CallColumns>::taken
   2.366%     33  <u8 as core::slice::cmp::SlicePartialEq<u8>>::equal_same_length
   2.007%     28  <core::option::Option<ravel_logseg::columnar_batch::StrColumnDict>>::as_ref
   2.007%     28  <ravel_logseg::block::I64Column>::is_valid
```

Generic parameters are shortened in a few long names (`...`, and
`HashTable4KU16, false, SliceSink` for the lz4 sink types). A real-object
profile holds 1,395 to 1,867 spill samples, so a leaf under about 30
samples there is noise.

## Changes the profile points to

Not implemented here. Each recoverable figure is against main's spill CPU
per row on the same input; the first is measured as a slope, the others
are inferred from the parts above and are bounds, not predictions.

1. **Take the run tier's per-fragment cost out of the partition.** 16.2 us
   per fragment on the real objects, 19.7 on the fixture (part 1 above).
   At the real objects' 27.6 rows per fragment that is 0.59 us per row,
   0.108 of main's spill (5.494); it would move the real10 ratio from 0.910
   toward 0.80. Evidence: the run tier's partition falls from 1.065 to 0.595
   us per row when fragments grow fivefold, and its leading frames are a
   lookup of each run column by name (`lookup_column`, `RunColumn::name`),
   per-column interning (`intern_column`) and the run-column check at
   `take` (`check_run_column`), all done once per fragment per column.
2. **Map a source run's set without hashing its content when sets are not
   shared.** What remains of the run tier at large fragments, 0.514 to
   0.595 us per row (0.09 to 0.12 of main's spill), is per run: about 7.7
   us per run on the real objects at 2 groups (0.595 x 337,100 / 26,073).
   There a set is shared by almost no other run: 591.3 sets per 610.9 runs
   in a gathered block, 12,062 sets for 26,073 runs as pushed. The
   builder's `content_hash`, `value_hash` and `intern_entry` spend that on
   deduplication that finds nothing (the SipHash leaves, `Sip13Rounds`, are
   2.5 to 2.8 % of the change's spill, shared with the gather's own set
   lookup). Inferred recovery: up to about half
   of it, 0.25 to 0.30 us per row (0.05 of main).
3. **Stop admitting chance-constant columns into sets.** Question A: the
   sets break on flips of 10 low-cardinality per-row columns, not on value
   changes; with them out every stream keeps one set. Admitting a column
   only when it is constant over the stream's whole fragment, or never for
   such columns, would turn the per-run set mapping of item 2 into the
   builder's equal-to-last-set path. Not quantified: it moves those
   columns' cells back to the cell tier, and their cell count was not
   measured here.
4. **Validate a builder-made fragment once.** The change checks each
   fragment in the partition (`check_run_column` and
   `ColumnarLogBatch::check` as innermost frames under `partition_group`:
   135 of the 1,720 spill samples of `prof-change-real10-2`) and again in
   `push_run_pieces` (`RunLogBatch::validate`). The push's whole "validate, key checks, crc,
   other" part is 0.139 to 0.259 us per row; dropping the second validation
   recovers at most that, 0.02 to 0.05 of main's spill.
5. **Leave compression as it is for now.** lz4 costs 0.41 to 0.57 us per
   row in the change and fell only 7 to 14 % against main while its input
   halved (part 3 above). The compressed scratch bytes fell 0.7 to 6.4 %.
   No change is indicated with evidence; a scratch codec change was already
   measured in `scatter-scratch-2026-12-07.md`.

The gather (1.24 to 1.35 us per row) and the cell tier's partition (0.93
to 1.29) are the largest remaining parts, but both already got cheaper
under run form and no single frame in them points at a change.

## What is measured and what is inferred

Measured: every CPU figure in the Question B tables (the profile binary's
stage split of process CPU), the spill tally, the census figures, the
profile part splits and leaves (sampled, so an estimate of CPU, matching
the timed spill within 3 %), and the per-fragment counts and bytes
(temporary tally). Inferred: the per-fragment costs and the "no fragment
cost" ratios (a two-point linear fit per input set, which also folds in
any cost per group), the reading that run form saves where the design
said, and every recoverable figure in the list above except item 1's
slope.

## Commands

Binaries:

```sh
# Timing, this change (Change 1 and the spill tally print):
CARGO_BUILD_JOBS=4 cargo build --locked --release -p ravel-bench --bin rlog_compaction_profile
cp $CARGO_TARGET_DIR/release/rlog_compaction_profile .gate-logs/bin/profile-change
# Timing, main: the same tree with scatter_spill.rs checked out from main
# (the change's parent), which is the only non-test file RS-S2 touched:
git show <main>:crates/ravel-maintain/src/rlog/scatter_spill.rs > crates/ravel-maintain/src/rlog/scatter_spill.rs
CARGO_BUILD_JOBS=4 cargo build --locked --release -p ravel-bench --bin rlog_compaction_profile
cp $CARGO_TARGET_DIR/release/rlog_compaction_profile .gate-logs/bin/profile-main
# Profiling, both arms the same way, into their own target directory:
cd crates/ravel-bench && env -u RUSTFLAGS CARGO_BUILD_JOBS=4 \
  CARGO_TARGET_DIR=<separate dir> cargo profile-build --locked --bin rlog_compaction_profile
```

Runs (`<arm>` is main or change; scratch fresh per run and removed after):

```sh
S=.gate-logs/scratch/<arm>-<size>-<rep>
# real objects, 10 groups (the results file's command):
taskset -c 2 .gate-logs/bin/profile-<arm> --l0-dir /tmp/m0/bench-data/3853-m0-l0 \
  --scratch-dir $S --merge-resident-ceiling-bytes 134217728 \
  --l1-part-memory-target-bytes 16777216 --geometry-floor-decoded-rows 0 \
  --scatter --scatter-scratch-need-percent 600 --scatter-spill-workers 1 \
  --scatter-encode-tasks 1 --level2-workers 1
# real objects, 2 groups: the same with
#   --merge-resident-ceiling-bytes 920000000 --scatter-group-memory-bytes 920000000
# cluster fixture, <G> = 268435456 or 4294967296:
taskset -c <2|4> .gate-logs/bin/profile-<arm> --shape cluster \
  --median-records 9400 --min-records 6000 --max-records 14000 \
  --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250 \
  --inputs 600 --scratch-dir $S --merge-resident-ceiling-bytes 4294967296 \
  --level2-workers 1 --scatter --scatter-scratch-need-percent 600 \
  --scatter-spill-workers 1 --scatter-encode-tasks 1 --scatter-group-memory-bytes <G>
# profiled: the profiling binary, with
#   RAVEL_BENCH_PROFILE_SVG=<run>.svg RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1
```

The real-object arms ran one at a time on vCPU 2, in the order main,
change at 10 groups, main, change at 2 groups, then the same again for the
second repetition, after one main warm-up run not in the tables. The
fixture's arms ran two at a time, main and change of one size together on
vCPU 2 and vCPU 4 (separate physical cores), the vCPUs swapped between
repetitions.

## Runs

The real objects printed segments blake3
`5b8751c096bd9219ba0e4c75d2e5fec9513b84f306ecea4aa1745cfbe63f31cc` and
compaction record blake3
`310cd39c6e9d0faeb1a6cf09486ea29d8831d0b181582a9cd41acad6d5a11174` in
every arm, profiled and tallied runs included, the same as
`run-form-spill-2026-12-11.md`. The cluster fixture printed segments blake3
`1eb26c448acce7d0fa52b16136a33714383ec3a31ac3ec24a3af1390bdbb9e9b` and
record blake3
`f10c1f702cbbc3809bd81835925109f32f307dd44a38f9b1c14ab0baa697f36a` in
every arm at both group memories.

## Stamp

| What | Value |
|---|---|
| Host | x86_64 (`uname -m`), 16 vCPU (`nproc`), AMD EPYC 7R13, `MemTotal` 32,132,576 kB, kernel 7.0.0-1014-aws; fleet executor, possibly shared with other sessions (the 1-minute load ran from 0.88 to 4.24 around the runs) |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Main | the RS-S2 change's parent on `origin/main`, the commit `run-form-spill-2026-12-11.md` names (8b81e05); this checkout is shallow, so `git merge-base` with `origin/main` reports the checkout's own commit and was not used |
| This change | RS-S2 with Change 1 |
| Cargo jobs | `CARGO_BUILD_JOBS=4` |
| Input, real | ref `scratch/3853-m0-l0`, `bench-data/3853-m0-l0/`, read with `git archive` into `/tmp/m0`; 30 objects, 337,100 rows; never committed here |
| Input, fixture | `--shape cluster`, seed 3819 (the default): 600 objects, 1,250 streams, 5,979,022 rows |
| Store | in-memory `MemoryStore` behind the binary's timing wrapper; scratch on the local disk under `.gate-logs/scratch/<run>` |
| Comparison | within this host only; the earlier file's figures were taken on an aarch64 host and are quoted, not compared |
