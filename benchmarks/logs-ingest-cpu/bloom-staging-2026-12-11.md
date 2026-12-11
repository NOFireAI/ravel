# Bloom builder staging per novel key, 2026-12-11

Issue #3853. This measures `BloomBuilder` (crates/ravel-codec/src/bloom.rs)
as it was at dispatch (`99ae87d`) against the change that stages a novel key
with one SipHash lookup into an arena and counts distinct hash triples
without a second hash set. The old builder is a private copy inside the
bench, so both run in one process, interleaved.

It is one machine and a single-threaded replay of synthetic block token
streams. It does not run the writer, the ingest path, or a server.

## Registered figures and kill bands

From the issue, before measuring:

- Predicted (outside review): 55 to 135 ns saved per novel key, at about 4.8
  novel keys per line: 0.26 to 0.65 µs per L0 line, and 0.25 to 0.65 µs per
  L1 row if its key density holds.
- KILL: saving below 0.5 µs combined (L0 line plus L1 row); peak builder
  memory up more than 5%; any difference in filter bytes.

## Result

Not killed. Per novel key, the change saved 92 to 171 ns (the range across
three runs on two block shapes). The combined saving was 0.678 to 1.107 µs
per L0 line plus L1 row. Peak builder memory was 45% lower on the L0 block
and 17.5% lower on the L1 block, and the filter bytes were identical in
every build. The blocks hold 3.4 novel keys per row, not 4.8, so the per-row
saving is the per-key saving times 3.4.

| Figure | L0 block | L1 block | Band | Verdict |
|---|---|---|---|---|
| saved, ns per novel key (run B, quietest) | 107.6 | 91.5 | predicted 55 to 135 | inside |
| saved, µs per row (run B) | 0.368 | 0.310 | predicted 0.26 to 0.65 / 0.25 to 0.65 | inside |
| saved, µs per L0 line plus L1 row (run B) | 0.678 | | kill below 0.5 | pass |
| peak bytes held, new vs old | -45.4% | -17.5% | kill above +5% | pass |
| filter bytes, new vs old | equal in every build | equal in every build | kill on any difference | pass |

## Host

- `uname -m` x86_64, `nproc` 16, AMD EPYC 7R13, MemTotal 32,132,612 kB,
  Linux 7.0.0-1011-aws. The host is a shared fleet executor; right after
  run C the load average read 4.89 (1 minute) and 6.73 (5 minutes).
- `CARGO_BUILD_JOBS=4`: min(4, max(2, 16 / 4)) is 4 by both the cap and the
  nproc / 4 bound; memory above 11 GB adds no lower cap.

## Benches

Two bench targets share one harness, fixture and old-builder copy
(crates/ravel-codec/benches/common/bloom_staging.rs):

```sh
# CPU, under jemalloc (the server binaries' allocator), nothing counting
CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging_cpu
# Allocations, bytes allocated and peak bytes, under a counting allocator
CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging
```

Each runs 10 rounds. In each round, each shape is built 20 times by each
builder, and the round alternates which builder goes first. Thread CPU
(`CLOCK_THREAD_CPUTIME_ID`) is taken over each 20-build span. Every build's
filter bytes are compared with the old builder's, and the two builders'
staging counts with each other. Each target exits 1 on a byte or count
difference, or on a novel-keys-per-row figure outside 1 to 12. The CPU
target also exits 1 when the combined saving is below 0.5 µs. The counted
target also exits 1 when a peak is missing or the new peak is more than 5%
above the old one.

### Blocks

Both are drawn from the cluster shape of the logs ingest CPU bench
(README.md in this directory), as crates/ravel-logseg/tests/support/
cluster_fixture.rs generates it: 125 hosts, 40 apps, a 3,000-word body
vocabulary, 100 to 200 byte bodies.

- L0: 5,600 rows drawn uniformly over one shard's 1,250 streams, sorted by
  stream.
- L1: 8,192 rows of two streams.

Both are staged as the columnar writer stages a block: every row's body
(over 64 bytes, so tokens only) and severity text, then each string column's
cells in block row order, a repeat of the previous cell skipped, and a
stream's constant fields once per block.

| Shape | Keys inserted | Front-cache hits | Probes | Novel keys | Novel per row |
|---|---|---|---|---|---|
| L0 | 140,280 | 29,655 | 110,625 | 19,172 | 3.424 |
| L1 | 203,975 | 44,213 | 159,762 | 27,768 | 3.390 |

For comparison, crates/ravel-logseg/tests/bloom_staging_cluster.rs pins the
columnar writer at 25.0 keys, 19.8 probes and 3.2 novel keys per record over
two 8,192-row blocks of the same fixture. The bench's fixture is a port of
that one, not a capture from the writer.

## CPU, jemalloc, uncounted

Medians over the 10 rounds, thread CPU per build; the range is the rounds'
minimum to maximum.

| Run | Shape | Old, µs per build | New, µs per build | Saved, ns per novel key | Saved, µs per row |
|---|---|---|---|---|---|
| A | L0 | 14,104.2 | 11,696.3 | 125.3 (123.5 to 134.7) | 0.429 |
| A | L1 | 19,721.3 | 16,679.7 | 109.8 (103.5 to 115.5) | 0.372 |
| B | L0 | 14,291.6 | 12,227.9 | 107.6 (103.9 to 111.5) | 0.368 |
| B | L1 | 19,972.4 | 17,449.4 | 91.5 (88.5 to 93.0) | 0.310 |
| C | L0 | 16,596.2 | 13,280.6 | 170.3 (147.2 to 207.7) | 0.583 |
| C | L1 | 22,198.7 | 17,946.5 | 154.5 (133.7 to 167.0) | 0.524 |

Combined (L0 line plus L1 row): A 0.801, B 0.678, C 1.107 µs. Run A was
taken on the same builder code before the final doc and test edits, which
added an explicit drop of the front caches at the start of `finish`. Run C
ran while other work loaded the host, and the old builder slowed more than
the new one (16.6 against 14.1 to 14.3 ms on L0). Run B is the quietest of
the three and is the figure the summary table uses.

In run B, new costs 637.8 (L0) and 628.4 (L1) ns per novel key, all staging
and finishing work divided by the novel keys, against 745.4 and 719.3 for
old.

## Allocations and peak bytes, counted

Under stats_alloc wrapping the system allocator. Allocations count
allocations plus reallocations per build. Peak bytes is the most net bytes
held from a build's first staging call to its returned filter. It is sampled
after every staging call and, during `finish`, by a second thread polling
the counters. It counts requested bytes, not the allocator's chunk sizes, so
it leaves out the per-allocation overhead of the old builder's one box per
key.

| Shape | Old allocations | New allocations | Old bytes allocated | New bytes allocated | Old peak | New peak | Peak change |
|---|---|---|---|---|---|---|---|
| L0 | 19,197 | 37 | 2,389,548 | 1,612,595 | 1,731,260 | 944,776 | -45.4% |
| L1 | 27,793 | 39 | 2,593,520 | 2,607,492 | 1,914,624 | 1,580,377 | -17.5% |

The counted target's CPU figures include the counter's two atomic updates
per allocation and per free, which the old builder pays about 19,000 to
28,000 times per build. In that target the saving reads 301 to 414 ns per
novel key, three to four times the uncounted figure. That is why the CPU verdict
uses the jemalloc target. Before the split, the counted figures read as the
saving.

## What changed, and what each part was worth

1. Staging: one SipHash per probe (`contains` then `insert` hashed twice for
   a novel key, and std's table rehashed every key on each resize), no box
   per novel key, keys appended to one arena with 8-byte slots over it.
2. `finish`: hash triples computed straight from the arena into a flat
   `Vec`, with no second `HashSet`. Distinct triples were first counted with
   a full sort and dedup, which cost about 18 ns per novel key: leaving the
   sort out entirely (an experiment that only works because no BLAKE3
   collision occurs) moved the saving from 86.2 / 71.1 to 104.4 / 89.4 ns
   (L0 / L1, one run each). The kept version sorts only the triples whose
   top `block` bits share a bucket with another triple, at most about one
   in eight for BLAKE3 output.

The first arena layout (16-byte slots, a separate end-offset `Vec`, arena
doubling) measured +24% peak on L0 and +95% on L1, and the second (8-byte
slots, arena grown by half) -14% and +21%. Both figures carried a bench bug
that counted realloc growth twice, which inflates the arena's growth and so
the new builder far more than the old one. The figures above are the second
layout with the bug fixed; the first layout was not measured again.
