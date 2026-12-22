# Direct OTLP logs decode to columnar: prototype measurement, 2026-12-07

Issue #4978 (part of #3853). Question: how much thread CPU per log line
would the logs ingest path save if an OTLP/HTTP logs request body were walked
straight into one columnar batch per shard, skipping prost structs and
normalized row records?

Verdict: **KILLED** by the pre-registered criterion "saving < R - 24 when
R > 27". The saving is 5.86 µs/line (D-N, median of five paired rounds) on
an arm R of 31.96 µs/line, so the criterion needed at least 7.96. Every
check passed.

## Host

Raspberry Pi 5 Model B Rev 1.1, aarch64, 4 cores, 8 GB (MemTotal 8,257,232
kB), Linux 6.12.25+rpt-rpi-2712, jemalloc as the global allocator, `bench`
profile (release with thin LTO, one codegen unit). Cargo built with
`CARGO_BUILD_JOBS=2`. No other measurement ran on the host during the run.

## Commit and commands

Measured tree: commit `a623169` (the bench's wip commit on top of
`6a2f89b`). Later commits change the bench source only by formatting, one
clippy fix (`*cfg` for `cfg.clone()` on a `Copy` config) and the bail reason
for a shard index past the shard count, which the run never reaches.

```sh
CARGO_BUILD_JOBS=2 cargo bench -p ravel-bench --bench logs_direct_decode -- \
  --lines 400000 --rounds 5
CARGO_BUILD_JOBS=2 cargo test --release -p ravel-bench --test logs_direct_decode
```

Run from 08:27:22 to 08:31:04 UTC. Fixture: the cluster shape, seed
`0x4956`, 200 requests of 2,000 lines (400,000 lines, 1,052 wire bytes per
line, uncompressed protobuf), 5,000 streams over 4 shards, built once before
any timer. Requests are windowed 20 per object, so each arm writes 40 RLOG
objects (10 windows x 4 shards) of about 10,000 lines each, with the logs
flush's `RlogConfig` from `IngestConfig::default()` and the same object
identity in every arm. One ingest time is fixed for every arm and round.

## Arms

- **R**, today's path: `ExportLogsServiceRequest::decode`,
  `project_log_resolved_label_bytes`, `normalize_logs_projected`, records
  moved into a per-shard vector by `shard_for_log`, then per shard and
  object the flush's stream-preimage check, `ColumnarLogBatch::try_from_rows`
  (timed on its own), the drop of the records (timed on its own), and
  `RlogWriter::push_columnar` plus `finish_with_stats`.
- **D-N**: the walker per request, producing one piece per shard, then per
  shard and object every piece pushed as its own batch (20 pushes), then
  finish.
- **D-1**: the same pieces merged with `ColumnarBatchBuilder` into one batch
  per object, the pieces dropped, then one push and finish.

Each figure is thread CPU (`CLOCK_THREAD_CPUTIME_ID`) for the whole arm,
from before the first request to after the last object, drops included,
divided by lines sent.

## Whole-arm thread CPU per line, µs

| Arm | min | median | max |
|---|---|---|---|
| R | 31.877 | 31.960 | 31.989 |
| D-N | 25.931 | 26.101 | 26.140 |
| D-1 | 26.131 | 26.238 | 26.272 |

Every run, with the 1-minute load average read before its round (the
threshold was 8; no round waited):

| Round | Load before (1, 5, 15 min) | Order | R | D-N | D-1 |
|---|---|---|---|---|---|
| 0 | 1.71 1.62 1.83 | R D-N D-1 | 31.960 | 25.931 | 26.238 |
| 1 | 1.43 1.56 1.80 | D-N D-1 R | 31.989 | 26.017 | 26.169 |
| 2 | 1.24 1.49 1.77 | D-1 R D-N | 31.884 | 26.119 | 26.131 |
| 3 | 1.13 1.44 1.74 | R D-N D-1 | 31.877 | 26.140 | 26.272 |
| 4 | 1.07 1.39 1.71 | D-N D-1 R | 31.964 | 26.101 | 26.249 |

## Stage table, median run of each arm, µs/line

| Stage | R | D-N | D-1 |
|---|---|---|---|
| decode (R) or walk (D) | 6.521 | 7.860 | 7.851 |
| projection | 0.481 | in walk | in walk |
| normalize | 3.667 | in walk | in walk |
| grouping by shard | 0.118 | in walk | in walk |
| stream-preimage check | 0.113 | none | none |
| batch build (R: `try_from_rows`, D-1: merge) | 2.127 | none | 0.946 |
| encode (push, validate, finish) | 17.217 | 18.239 | 17.395 |
| drop | 1.714 | none | 0.044 |
| outside every stage | 0.001 | 0.002 | 0.002 |
| whole | 31.960 | 26.101 | 26.238 |

The walk does what R spreads over decode, projection, normalize, grouping and
`try_from_rows`: 7.86 against 12.91 µs/line (6.52 + 0.48 + 3.67 + 0.12 +
2.13), plus R's 1.71 of record drop that the walk never pays.

A probe outside the measured tree split the walk: with the column cell
writes disabled (objects then differ, so not a valid run), the walk took
4.76 µs/line at 40,000 lines. The cell writes are therefore about 3.1
µs/line, against 2.1 for the same algorithm inside `try_from_rows`. The walk
builds a piece per request, 500 rows per shard, where `try_from_rows` sees a
whole object of about 10,000; in the cluster shape most streams are new
within one request, so the per-stream column hints are cold and almost
every attribute goes through the name lookup.

## Saving, µs/line, paired within each round

| | min | median | max |
|---|---|---|---|
| R - D-N | 5.736 | 5.862 | 6.029 |
| R - D-1 | 5.605 | 5.722 | 5.819 |

## Checks

Each check runs in every round and fails the run with a non-zero exit.

| Check | Outcome |
|---|---|
| object bytes equal across arms, every shard and object | pass in all 5 rounds: 40 objects, byte-equal across R, D-N and D-1 |
| the walker bails on zero requests | pass: 0 bails in every round |
| lines encoded (sum of the objects' L0 `record_count`) equal lines sent, every arm | pass: 400,000 / 400,000 in every arm and round |
| projection total equals the row path's | pass: 1,088,387,753 in every arm and round |
| no fixture build inside an arm's timer | pass: 0 builds |

The differential test (`tests/logs_direct_decode.rs`, 9 tests) passed:

- Every request of a 6,000-line fixture, and seven generated requests,
  walks to pieces equal to `try_from_rows(normalize(prost))` for their shard,
  as a batch and as the encoded object. The generated requests cover
  duplicate keys in one record, an attribute absent from some records, empty
  strings, every value type (string, int including `i64::MIN`, double
  including a NaN payload and -0.0, bool), several scopes per resource, and
  one record per stream and many.
- Each truncation, and each of three bit flips at every offset, of one
  162-byte request either bails or equals the row path. Of 648 mutations,
  147 walked equal and 501 bailed.
- The walker bails with `InvalidUtf8` on every string field prost validates.
- The harness's checks fire on a swapped object, a miscounted line total, a
  miscounted projection and a fixture build inside a timer.

Each distinguishing test was shown failing against a mutant walker:

- (a) no UTF-8 check on `LogRecord.severity_text`: the invalid-UTF-8 test and
  the mutation test fail (`byte 52 xor 0x80`).
- (b) a later duplicate key overwrites the first cell instead of going to the
  residuals: the generated-request differential and the residual test fail.
- (c) a fixture build inside an arm's timer: the harness test and both check
  tests fail.
- (d) the walker charges 0 projected bytes per record: the fixture, generated
  and mutation differentials fail on `projection`, and the harness test fails
  its projection check.

## Kill criteria

Pre-registered from the dispatch, evaluated on the medians above:

| Criterion | Outcome |
|---|---|
| saving < 3 µs/line | does not hold: D-N 5.862, D-1 5.722 |
| saving < R - 24 when R > 27 | **holds**: R 31.960, so R - 24 = 7.960, and the saving is D-N 5.862, D-1 5.722 |
| object bytes differ | does not hold: byte-equal in all 5 rounds |
| D-N encode > R encode + 1 µs/line, and D-1 does not recover it | does not hold: encode stage median over the five runs R 17.217, D-N 18.239 (+1.022, over the bound), D-1 17.374 (+0.157, recovers it); the stage table's D-1 17.395 is the median whole-arm run's encode |

On this host the encode stage alone is 17.2 µs/line and the walker does not
change it, so passing the second criterion here (an arm at or under 24
µs/line) would need a walk of at most about 5.6 µs/line for D-1 (24 - 17.40
encode - 0.95 merge - 0.04 drop) or 5.8 for D-N (24 - 18.24 encode), against
the measured 7.86.

## Figures against expectations

Expectations were written to `.gate-logs/expectation.txt` before the first
run. The user's figures:

> R whole-arm 25 to 30 us/line; walk 1.5 to 2.5 us/line against about 6
> today; saving 5 to 8 us/line.

Mine:

> R whole-arm: 22 to 32 us/line. Miss outside 18..36.
> decode 5 to 8, projection 0.5 to 1.5, normalize 6 to 10, grouping < 0.3,
> stream check < 0.5, try_from_rows 2 to 4, encode 6 to 10, drop 1 to 3.
> D walk: 2 to 4 us/line. Miss outside 1..6.
> D-N encode: within 1 us/line of R's encode. D-1 merge: 0.5 to 1.5 us/line,
> and D-1 encode equal to R's within 0.5.
> Saving R - D-N: 8 to 16 us/line median. Miss below 5 or above 20.
> Object bytes: equal across arms for every object. Zero bails.

| Figure | User | Mine | Measured | Result |
|---|---|---|---|---|
| R whole | 25 to 30 | 22 to 32 | 31.96 | above the user's band, inside mine |
| R decode ("about 6 today") | about 6 | 5 to 8 | 6.52 | matches |
| projection | | 0.5 to 1.5 | 0.48 | just below |
| normalize | | 6 to 10 | 3.67 | below |
| `try_from_rows` | | 2 to 4 | 2.13 | inside |
| R encode | | 6 to 10 | 17.22 | far above: the largest stage |
| R drop | | 1 to 3 | 1.71 | inside |
| walk | 1.5 to 2.5 | 2 to 4 (miss outside 1 to 6) | 7.86 | miss, three times the user's top |
| D-N encode over R's | | within 1 | +1.02 | just over |
| D-1 merge | | 0.5 to 1.5 | 0.95 | inside |
| D-1 encode over R's | | within 0.5 | +0.16 | inside |
| saving R - D-N | 5 to 8 | 8 to 16 (miss below 5) | 5.86 | inside the user's band, below mine |
| object bytes | | equal | equal | matches |
| bails | | 0 | 0 | matches |

The saving lands in the user's band although the walk costs three times the
user's estimate, because R's normalize is half of what I expected and the
record drop the walk avoids (1.71) is real.

## What this cannot show

- Admission: the request admission estimate and its byte budget are outside
  every arm.
- The router's permit and charge.
- The shard buffer's merge of requests into a flush; here the arms window
  requests into objects directly.
- gzip: bodies are uncompressed protobuf.
- The HTTP layer: no server, no body collection, no response.
- Other request shapes: only the cluster shape ran. A grouped shape (many
  records per stream per request) would warm the walker's column hints.
- Other hosts: the absolute figures, and so the R - 24 criterion, are this
  aarch64 host's; encode is a larger share here than the user's R band
  implies.
- Stream-preimage collisions across requests: the walker checks preimages
  within one piece, the flush's check covers the whole object.
