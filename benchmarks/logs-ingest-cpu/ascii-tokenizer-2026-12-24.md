# ASCII path of the word tokenizer, 2026-12-24

Issue #5421. This measures the ASCII path of the word tokenizer
(`ascii_tokens`, crates/ravel-codec/src/tokenizer.rs) as it was at dispatch
(`5b7e11f`), a loop over single bytes, against one that classifies eight bytes
per step, gathers 64 bytes into bit masks and finds the words from the masks.
A word with no uppercase letter is passed on as a slice of the input. The
tokens are the same.

It is one host and a single-threaded replay of two synthetic blocks. It does
not run the writer, a compaction or a query. The figures that motivated it
were measured on issue #5421 on the same day, on one full-hour compaction unit
of 140,637,919 rows: 283.4 of the bloom section's 368.7 worker-seconds fed
texts to the block blooms. That the tokenizer is 55 to 85 of those seconds is
reasoned, not measured, and that this change takes 10 to 35 worker-seconds off
the feed of such a unit is a prediction for a later production run to check.

## Bands

Bands a, b and c were set in the task before the change was written. For band
b the table gives the least favourable of the four pairings of a before run
with an after run.

| Band | Shape | Required | Measured | Verdict |
|---|---|---|---|---|
| a: tokenize-only thread CPU per build, crate tokenizer against the reference copy | L0 | at least 25% lower | 50.98% lower (after 1), 50.92% (after 2) | HIT |
| a | L1 | at least 25% lower | 53.98% lower (after 1), 53.89% (after 2) | HIT |
| b: thread CPU per build, after against before | L1 | at least 3% lower | 20.28% lower (after 1 against before 2) | HIT |
| c: keys, cached, probes, novel, filter bytes | L0, L1 | equal | equal in all four runs | HIT |

## Host

- `uname -m` x86_64, `nproc` 16, AMD EPYC 7R13, MemTotal 32,132,612 kB, Linux
  7.0.0-1011-aws, rustc 1.100.0. A shared fleet executor; nothing else of this
  task ran during a bench.
- `CARGO_BUILD_JOBS=4`: min(4, max(2, 16 / 4)).

## Commands

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging_cpu
CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging
```

Both share one harness and the blocks described in bloom-staging-2026-12-11.md.
The before and after binaries were built from the same bench source, the
first with the old loop in the crate, and run directly, one at a time, in the
order before 1, after 1, after 2, before 2. Every CPU figure below is the
median of 12 rounds of 20 builds, under jemalloc with nothing counting
allocations, except in the section on peak bytes.

| Run | Start (UTC) | Load average (1, 5, 15 min) | Exit |
|---|---|---|---|
| before 1 | 19:16:54 | 1.72, 1.20, 1.14 | 1 |
| after 1 | 19:17:19 | 1.55, 1.20, 1.14 | 0 |
| after 2 | 19:17:41 | 1.39, 1.18, 1.13 | 0 |
| before 2 | 19:18:03 | 1.28, 1.17, 1.13 | 1 |

The before runs exit 1 because the bench holds band a, and with the old loop
in the crate both of its tokenizers are the same code. That was their only
miss.

## The new bench rows

Per shape the bench now prints four rows for the crate's builder: tokenizing
alone, with a private copy of the old loop and with the crate's tokenizer,
over the values one build tokenizes and with a closure that only takes the
token; the staging calls (feed); and `finish_exact` (finish). It exits 1 when
a row is missing, printed twice or outside its band, when feed plus finish is
more than 3% from the build span, and when the two tokenizers yield different
tokens for any value it times.

| Row | Band | Range over the four runs |
|---|---|---|
| tokenize-only, reference copy, of finish | 50% to 200% | 118.63% to 122.26% |
| tokenize-only, crate tokenizer, of the reference copy | at most 75% | 46.02% to 49.08% after, 100.62% to 100.85% before |
| feed, of the build span | 50% to 90% | 69.35% to 77.27% |
| finish, of the build span | 10% to 50% | 22.71% to 30.62% |
| feed plus finish, of the build span | 97% to 103% | 99.98% |

Two things about these rows changed after trial runs, both before the runs in
this report. Feed and finish were first timed in builds of their own, and in
one of four runs their sum read 104% of the span; they are now read inside the
builds the span covers. The reference copy's band was first stated as a share
of feed, which the change itself shrinks; it is now a share of finish.

## Before

| Run | Shape | Build, µs | Feed, µs | Finish, µs | Tokenize-only, reference copy, µs | Tokenize-only, crate, µs |
|---|---|---|---|---|---|---|
| before 1 | L0 | 8,837.6 | 6,829.5 | 2,007.8 | 2,383.0 | 2,402.0 |
| before 2 | L0 | 8,522.0 | 6,527.4 | 1,991.9 | 2,389.9 | 2,411.4 |
| before 1 | L1 | 12,630.5 | 9,672.3 | 2,954.9 | 3,568.4 | 3,590.3 |
| before 2 | L1 | 12,178.8 | 9,257.9 | 2,921.4 | 3,570.5 | 3,599.2 |

## After

| Run | Shape | Build, µs | Feed, µs | Finish, µs | Tokenize-only, reference copy, µs | Tokenize-only, crate, µs |
|---|---|---|---|---|---|---|
| after 1 | L0 | 6,996.2 | 4,974.3 | 2,019.4 | 2,395.5 | 1,174.0 |
| after 2 | L0 | 7,006.3 | 4,994.3 | 2,011.9 | 2,391.7 | 1,173.8 |
| after 1 | L1 | 9,708.9 | 6,735.0 | 2,973.0 | 3,582.7 | 1,649.0 |
| after 2 | L1 | 9,689.6 | 6,730.8 | 2,955.6 | 3,574.6 | 1,648.5 |

The least favourable pairing of L0 is after 2 against before 2, 17.79% lower.

The same binary moves between processes: before 1 and before 2 differ by 3.7%
on both shapes, more than band b asks for, with rounds inside one process much
closer than that. The measured change is over five times that spread.

Feed fell by more than tokenize-only did, by 2,522.9 µs or more on L1 against
1,941.3 µs or more; the cause of the rest was not looked into.

## Counts and filter bytes

The same in all four runs:

| Shape | Keys | Cached | Probes | Novel keys | Filter bytes | BLAKE3 of the filter, first 16 hex digits |
|---|---|---|---|---|---|---|
| L0 | 140,280 | 112,059 | 28,221 | 19,172 | 22,988 | 37f0a9c04ec1e4e5 |
| L1 | 203,975 | 162,735 | 41,240 | 27,768 | 33,292 | 40f1585413722f0f |

All three builders in the bench call the crate's tokenizer, so their agreement
with each other does not show that the tokens are unchanged. The digests, the
bench's comparison with its private copy and the unit tests in
crates/ravel-codec/src/tokenizer/ascii_tests.rs do.

## Peak bytes, counted

One run of each binary of `bloom_staging`, before at 19:14:08 UTC (load average
0.75, 1.13, 1.13) and after at 19:18:29 UTC (1.18, 1.16, 1.12). Allocations
per build and peak bytes held are the same in both: 37 and 944,776 on L0, 39
and 1,674,585 on L1.

## Other text shapes

The bench's bodies hold no uppercase letter, which is the easy case for a
tokenizer that borrows lowercase words. One run of a scratch program (not
committed) over the L0 bodies and rewrites of them, timing the tokenizer alone
with the landed functions copied out of the crate; wall clock, median of nine,
load average 2.13, 1.24, 1.15:

| Text | Old loop, µs per pass | New, µs per pass | Change |
|---|---|---|---|
| bodies as they are | 1,602.7 | 841.7 | -47.5% |
| first letter of each word uppercase | 1,550.0 | 838.9 | -45.9% |
| all uppercase | 1,519.8 | 812.6 | -46.5% |
| cut into 11-byte values | 1,829.9 | 1,462.3 | -20.1% |
| cut into 3-byte values | 2,330.5 | 3,447.5 | +47.9% |
| every second byte a space | 1,313.2 | 1,640.1 | +24.9% |

So a value of a few bytes, or text of one-letter words, tokenizes slower than
before. The builder's value cache answers a repeat of a value of at most 64
bytes without tokenizing it while it still holds the value, so such values cost
this only when the cache misses.

## Forms tried

One run of the same kind of scratch program each, tokenizer alone, over the
values of the two blocks with most repeats of short values left out, against the
old loop:

| Form | L0 | L1 |
|---|---|---|
| word edges found in each 8-byte word | -43.2% | -44.1% |
| 256-entry class table and a position scan | -37.1% | -39.3% |
| 64-bit masks from 8-byte steps, each word with an uppercase letter copied and folded | -49.5% | -50.8% |

The third form was the fastest on the blocks but read 28.5% slower than the old
loop with the first letter of each word uppercase and 139.9% slower on 3-byte
values. The landed form keeps its masks, sets bit 5 of the whole 64 bytes once
instead of folding word by word, and loads the last bytes of a value with
overlapping fixed-size reads instead of a copy of run-time length.
