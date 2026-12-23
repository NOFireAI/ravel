# Bloom builder key hash and key front cache, 2026-12-23

Issue #5421. This measures `BloomBuilder` (crates/ravel-codec/src/bloom.rs)
as it was at dispatch (`a0ce462`) against two changes that leave every stored
bit as it was:

1. A token of at most 64 bytes is hashed with one BLAKE3 call over a stack
   buffer, not three updates of a hasher.
2. The key front cache has 16,384 slots of 8 bytes, not 512 of 72. A slot
   holds the position of a staged key and a 24-bit tag. A hit is confirmed on
   the column id and the token bytes of the staged key itself.

It is one host and a single-threaded replay of synthetic blocks, plus the
logs ingest CPU bench on the same host. The live figure is not measured here:
the prediction for a compaction unit on the benchmark node
(`encode_sections_bloom_ns` at least 15 percent lower) is for a later replay
to check.

## Bands

The bands were set in the task before the change was written.

| Figure | Run 1 | Run 2 | Band | Verdict |
|---|---|---|---|---|
| L1 block, thread CPU per build, new against base | -27.91% | -28.27% | at most -15% | held |
| L0 block, thread CPU per build, new against base | -28.41% | -28.61% | at most +2% | held |
| `enc_bloom_cpu`, median repetition, against the before runs | 1.636 µs/line | 1.634 µs/line | at most +2% over 2.219 and 2.221 | held (-26%) |
| L0 block, peak bytes held, new against base | +0.0% | +0.0% | at most +10% | held |
| L1 block, peak bytes held, new against base | +6.0% | +6.0% | at most +10% | held |
| filter bytes, all three builders | equal | equal | any difference fails | held |
| keys and novel keys, all three builders | equal | equal | any difference fails | held |
| saving against `old`, L0 line plus L1 row | 2.035 µs | 2.047 µs | kill below 0.5 µs | held |

The 2 percent band applied to `enc_bloom_cpu`, not the noise floor, which is
smaller (below).

## Host

- `uname -m` x86_64, `nproc` 16, AMD EPYC 9R14, MemTotal 32,132,556 kB, Linux
  7.0.0-1014-aws. A shared fleet executor.
- `CARGO_BUILD_JOBS=4`: min(4, max(2, 16 / 4)).

## Commands

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging_cpu
CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --features stage-timing --bench logs_ingest_cpu
```

The two codec benches share one harness and fixture
(crates/ravel-codec/benches/common/bloom_staging.rs), described in
bloom-staging-2026-12-11.md. They now run three builders: `old` (before issue
#3853), `base` (a private copy of the builder at `a0ce462`) and `new` (the
crate's). Each of 12 rounds builds each shape 20 times with each builder and
rotates which builder goes first. The change of new against base is the median
of the 12 per-round differences.

## Before, at `a0ce462`

The codec bench had two builders then, and its `new` line is the crate's
builder before this change.

| Run | Load average (1, 5, 15 min) | L0, µs per build | L0, µs per row | L1, µs per build | L1, µs per row |
|---|---|---|---|---|---|
| 1 | 2.28, 2.03, 1.09 | 10,928.2 | 1.951 | 15,594.6 | 1.904 |
| 2 | 2.46, 2.40, 1.37 | 10,960.5 | 1.957 | 15,654.0 | 1.911 |

| Run | Load average (1, 5, 15 min) | `enc_bloom_cpu` of the median repetition, µs/line | Process CPU of the median repetition, µs/line |
|---|---|---|---|
| 1 | 12.83, 10.60, 5.65 | 2.219 | 18.20 |
| 2 | 7.21, 9.44, 5.47 | 2.221 | 18.14 |

The load before the first ingest run is mostly this task's own build of the
bench. The noise floor, as the spread between the two identical runs: 0.3
percent on the L0 block, 0.4 percent on the L1 block, 0.1 percent on
`enc_bloom_cpu` and 0.3 percent on process CPU.

## After

| Run | Load average (1, 5, 15 min) | Shape | base, µs per build | new, µs per build | new against base (round range) |
|---|---|---|---|---|---|
| 1 | 1.00, 0.81, 1.43 | L0 | 10,626.1 | 7,614.8 | -28.41% (-28.61% to -28.07%) |
| 1 | | L1 | 15,171.7 | 10,945.7 | -27.91% (-28.33% to -27.51%) |
| 2 | 1.00, 0.83, 1.41 | L0 | 10,633.9 | 7,584.5 | -28.61% (-28.86% to -28.47%) |
| 2 | | L1 | 15,185.8 | 10,899.3 | -28.27% (-28.80% to -27.76%) |

| Shape | Builder | Keys per row | Front-cache hits per row | Probes per row | Novel keys per row |
|---|---|---|---|---|---|
| L0 | base | 25.05 | 5.30 | 19.75 | 3.424 |
| L0 | new | 25.05 | 20.01 | 5.04 | 3.424 |
| L1 | base | 24.90 | 5.40 | 19.50 | 3.390 |
| L1 | new | 24.90 | 19.87 | 5.03 | 3.390 |

| Run | Load average (1, 5, 15 min) | `enc_bloom_cpu` of the median repetition, µs/line | Process CPU of the median repetition, µs/line |
|---|---|---|---|
| 1 | 7.51, 9.36, 5.42 | 1.636 | 17.69 |
| 2 | 5.16, 8.53, 5.31 | 1.634 | 17.60 |

Peak bytes held per build, counted, the same in both runs:

| Shape | old | base | new | new against base | new against old |
|---|---|---|---|---|---|
| L0 | 1,731,260 | 944,776 | 944,776 | +0.0% | -45.4% |
| L1 | 1,914,624 | 1,580,377 | 1,674,585 | +6.0% | -12.5% |

The key cache is 131,072 bytes, 94,208 more than the 36,864 it was, and is
freed when `finish` starts. The L1 peak rises by exactly those 94,208 bytes.
The L0 peak does not move.

### Bias of the comparison

With the crate's builder still the code `base` copies, the bench read new
2.56 percent (L0) and 2.46 percent (L1) above base. The copies are compiled
into the bench and `new` into the crate. The bias is against the change, and
the figures above are not corrected for it.

## Variants tried

One run each, all with the one-call hash, thread CPU per build of new against
base. B to E16 are prototypes; every prototype from D on loads a token's first
word with fixed-size reads.

| Variant | Cache bytes | L0 | L1 | L0 probes per row | L1 probes per row |
|---|---|---|---|---|---|
| none (bias, above) | 36,864 | +2.56% | +2.46% | 19.75 | 19.50 |
| A: one-call hash only | 36,864 | +0.92% | +1.19% | 19.75 | 19.50 |
| B: 2,048 slots of 72 bytes | 147,456 | -7.08% | -6.69% | 12.74 | 12.52 |
| C: as B, two slots per index, older replaced | 147,456 | +0.81% | +1.62% | 11.25 | 11.30 |
| D: 4,096 slots of 24 bytes for tokens up to 16 bytes, 512 of 72 for longer | 135,168 | -20.05% | -20.64% | 9.22 | 8.97 |
| D2: as D, two short slots per index | 135,168 | -17.20% | -17.69% | 6.76 | 6.80 |
| E4: 4,096 slots of 8 bytes, a staged position | 32,768 | -20.16% | -20.62% | 9.23 | 8.97 |
| E8: 8,192 of the same | 65,536 | -25.67% | -26.01% | 6.49 | 6.50 |
| E16: 16,384 of the same | 131,072 | -28.00% | -28.26% | 5.04 | 5.03 |

A second slot per index cut probes and still cost CPU: a hit in the second
slot moves both. E16 was chosen: the lowest CPU on both shapes, inside the
147,456-byte limit and the peak band.

Two forms of E16 were then measured in the final code. Copying a token of
fewer than 8 bytes into a zeroed word with a run-time length read -23.89
percent (L0) and -24.38 percent (L1). Reading it as overlapping fixed-size
pieces read -28.69 and -28.36 percent, for the same hash value. The second is
in the tree. With the first, 8,192 slots read -21.36 and -21.48 percent.

## Small blocks

The larger cache is zeroed once per builder, so a block with few keys pays for
it with little to gain. One run with the row counts edited (not committed),
new against base: 1 row of 66 distinct keys +0.71 percent, 4 rows -3.11
percent, 10 rows -4.88 percent, 200 rows -11.11 percent.

## The writer's counts

Over the two 8,192-row blocks of the cluster fixture, the columnar writer
makes 4.87 probes per record, down from 19.78, for the same 25.03 keys and
3.22 novel keys (crates/ravel-logseg/tests/bloom_staging_cluster.rs).
