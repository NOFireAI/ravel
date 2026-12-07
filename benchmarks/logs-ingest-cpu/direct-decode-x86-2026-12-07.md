# Direct OTLP logs decode to columnar: x86_64 rerun with gzip bodies, 2026-12-07

Issue #4978 (part of #3853). The prototype of
[direct-decode-2026-12-07.md](direct-decode-2026-12-07.md) ran on an aarch64
host, but its go or no-go thresholds are absolute figures from the x86 bench
host. This is the same measurement on x86_64, with three more arms that
receive the same requests as gzip bodies.

Verdict, per encoding, on the pre-registered kill criteria:

- **Uncompressed: not killed on the registered run, and marginal.** With the
  prototype's code unchanged (step 1), the saving is 3.121 µs/line for D-N
  and 3.240 for D-1 (medians of seven paired rounds) on an arm R of 19.265,
  so no criterion holds. The margin over the "saving < 3" line is inside the
  run-to-run spread: in the six-arm run (step 3) arm R measured 18.997, D-N's
  saving 2.873 and D-1's 3.016, and "saving < 3" holds for D-N there. D-1
  stays above 3 in both runs.
- **Gzip: not killed.** The saving is 3.658 µs/line for DG-c and 3.641 for
  DG-x on an arm RG of 21.384, 0.68 to 0.81 above the uncompressed saving of
  the same rounds, because prost decodes the server's chunked inflate output
  0.84 µs/line slower than one contiguous buffer, and the walker does not pay
  that. This reads the gzip rule as adding RG's inflate (1.596) to the
  absolute thresholds, 27 and 24. Read literally, the rule also raises the
  saving threshold to 3 + 1.596 = 4.596, and both gzip arms' savings fall
  below it, which kills gzip too.

Every check passed in every round of both runs.

## Host

| | |
|---|---|
| `uname -m` | x86_64 |
| `nproc` | 16 |
| CPU | AMD EPYC 7R13 Processor |
| Memory | MemTotal 32,132,576 kB (30.6 GiB) |
| Kernel | Linux 7.0.0-1014-aws |
| Build | `bench` profile, jemalloc as the global allocator, `CARGO_BUILD_JOBS=4` |

The host is a shared fleet executor; the 1-minute load average before every
round is given below. The bench waits up to 10 minutes while it is above 8;
no round of either run waited.

## Commits and commands

- Step 1, the three uncompressed arms with the prototype's code unchanged:
  commit `59e19bb` (the prototype's result), run from 10:51:09 to 10:53:34
  UTC.
- Step 3, all six arms: commit `bf99853`, run from 11:06:16 to 11:11:49 UTC.
  Later commits change the test target and this file only, not the bench or
  its harness.

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_direct_decode -- \
  --lines 400000 --rounds 7
CARGO_BUILD_JOBS=4 cargo test --release -p ravel-bench --test logs_direct_decode
```

Fixture: the cluster shape, seed `0x4956`, 200 requests of 2,000 lines
(400,000 lines), 1,052 wire bytes per line uncompressed and 202 gzip, 5,000
streams over 4 shards, built once before any timer. Requests are windowed 20
per object, so each arm writes 40 RLOG objects, with the logs flush's
`RlogConfig` from `IngestConfig::default()` and one ingest time for every arm
and round.

## Arms

R, D-N and D-1 are the prototype's arms, unchanged (see the first report):
R is prost decode, projection, normalize, grouping by shard, the
stream-preimage check, `try_from_rows`, record drop and encode; D-N walks
each request into one piece per shard and pushes every piece; D-1 merges the
pieces into one batch per object first.

The gzip arms get every body compressed as the ingest bench's `--gzip` flag
compresses it (`GzEncoder`, `Compression::default()`), built before any
timer:

- **RG**, today's gzip path: the server's chunked inflate, copied from
  `decompress_gzip_capped_charged` in services/ravel-server/src/ingest_decode.rs
  (a `MultiGzDecoder` read through `take(cap + 1)` into a 64 KiB staging
  buffer, the 64 MiB cap checked on every read, each read charged to an
  unlimited `IngestByteBudget` and kept as its own exactly-sized `Bytes`),
  then prost decode over the chunks through a copy of the server's
  `ChunkedBody` `Buf`, then arm R's path.
- **DG-c**, direct over one contiguous buffer: read the inflated size from
  the gzip trailer, refuse a size over the 64 MiB cap before allocating,
  charge the size once, inflate into one buffer of that capacity through
  `take(size)`, refuse when the stream ends short of the size, refuse when
  one more read yields a byte, then the walker and D-N's encode.
- **DG-x**, direct over the chunks: the same chunked inflate as RG, then a
  walker that reads the request, `ResourceLogs` and `ScopeLogs` levels across
  chunk boundaries and walks each resource, scope, record and schema URL
  from its chunk, or from a scratch copy when it straddles a boundary; no
  contiguous copy of the body. Then D-N's encode.

Each figure is thread CPU (`CLOCK_THREAD_CPUTIME_ID`) for the whole arm,
from before the first request to after the last object, drops included,
divided by lines sent. In the gzip arms the inflate is its own stage, which
also counts freeing the inflated body and its budget charges after the
decode or walk. The gzip arms compare every inflated body with the
fixture's uncompressed body for a check; that comparison's CPU is measured
and taken out of the whole-arm figure.

## Step 1: uncompressed arms, unchanged code

Whole-arm thread CPU per line, µs:

| Arm | min | median | max |
|---|---|---|---|
| R | 19.127 | 19.265 | 19.321 |
| D-N | 15.951 | 16.122 | 16.259 |
| D-1 | 15.899 | 16.002 | 16.116 |

| Round | Load before (1, 5, 15 min) | Order | R | D-N | D-1 |
|---|---|---|---|---|---|
| 0 | 4.09 9.30 5.88 | R D-N D-1 | 19.321 | 15.951 | 16.081 |
| 1 | 3.21 8.76 5.77 | D-N D-1 R | 19.265 | 16.192 | 16.116 |
| 2 | 2.65 8.28 5.67 | D-1 R D-N | 19.306 | 16.069 | 16.045 |
| 3 | 2.18 7.80 5.57 | R D-N D-1 | 19.242 | 16.122 | 15.968 |
| 4 | 1.85 7.36 5.47 | D-N D-1 R | 19.280 | 15.999 | 15.899 |
| 5 | 1.61 6.95 5.38 | D-1 R D-N | 19.141 | 16.259 | 16.002 |
| 6 | 1.43 6.56 5.28 | R D-N D-1 | 19.127 | 16.138 | 15.952 |

Stage table, each arm's median run, µs/line, beside the first run's
(aarch64, Raspberry Pi 5, five rounds):

| Stage | R | D-N | D-1 | R aarch64 | D-N aarch64 | D-1 aarch64 |
|---|---|---|---|---|---|---|
| decode (R) or walk (D) | 3.835 | 5.527 | 5.505 | 6.521 | 7.860 | 7.851 |
| projection | 0.216 | in walk | in walk | 0.481 | in walk | in walk |
| normalize | 2.385 | in walk | in walk | 3.667 | in walk | in walk |
| grouping by shard | 0.060 | in walk | in walk | 0.118 | in walk | in walk |
| stream-preimage check | 0.088 | none | none | 0.113 | none | none |
| batch build (R: `try_from_rows`, D-1: merge) | 1.612 | none | 0.434 | 2.127 | none | 0.946 |
| encode | 10.151 | 10.594 | 10.019 | 17.217 | 18.239 | 17.395 |
| drop | 0.919 | none | 0.042 | 1.714 | none | 0.044 |
| outside every stage | 0.001 | 0.001 | 0.001 | 0.001 | 0.002 | 0.002 |
| whole | 19.265 | 16.122 | 16.002 | 31.960 | 26.101 | 26.238 |

Saving, paired within each round, µs/line:

| | min | median | max | aarch64 median |
|---|---|---|---|---|
| R - D-N | 2.881 | 3.121 | 3.370 | 5.862 |
| R - D-1 | 3.139 | 3.240 | 3.380 | 5.722 |

x86 against aarch64: R is 0.60 of the aarch64 figure, encode 0.59, prost
decode 0.59, normalize 0.65, but the walk 0.70. The walk does what R spreads
over decode, projection, normalize, grouping and `try_from_rows`: 5.53
against 8.11 µs/line here (3.835 + 0.216 + 2.385 + 0.060 + 1.612), against
7.86 and 12.91 on aarch64. So the work the walker replaces shrinks more on
x86 than the walker does, and the saving falls to 0.53 of the aarch64 one
(3.12 against 5.86).

## Step 3: all six arms

Whole-arm thread CPU per line, µs:

| Arm | min | median | max |
|---|---|---|---|
| R | 18.952 | 18.997 | 19.151 |
| D-N | 15.999 | 16.097 | 16.286 |
| D-1 | 15.924 | 15.981 | 16.241 |
| RG | 21.324 | 21.384 | 21.596 |
| DG-c | 17.596 | 17.750 | 17.816 |
| DG-x | 17.613 | 17.683 | 17.855 |

| Round | Load before (1, 5, 15 min) | Order | R | D-N | D-1 | RG | DG-c | DG-x |
|---|---|---|---|---|---|---|---|---|
| 0 | 2.96 2.00 2.86 | R D-N D-1 RG DG-c DG-x | 19.151 | 15.999 | 16.042 | 21.596 | 17.596 | 17.613 |
| 1 | 2.00 1.87 2.78 | D-N D-1 RG DG-c DG-x R | 19.013 | 16.175 | 16.030 | 21.455 | 17.621 | 17.646 |
| 2 | 1.47 1.74 2.69 | D-1 RG DG-c DG-x R D-N | 18.988 | 16.140 | 16.241 | 21.408 | 17.750 | 17.855 |
| 3 | 1.22 1.64 2.61 | RG DG-c DG-x R D-N D-1 | 18.997 | 16.286 | 15.934 | 21.384 | 17.637 | 17.664 |
| 4 | 1.11 1.56 2.54 | DG-c DG-x R D-N D-1 RG | 18.997 | 16.001 | 15.981 | 21.337 | 17.798 | 17.819 |
| 5 | 1.05 1.48 2.46 | DG-x R D-N D-1 RG DG-c | 18.970 | 16.097 | 15.924 | 21.324 | 17.816 | 17.683 |
| 6 | 1.02 1.41 2.39 | R D-N D-1 RG DG-c DG-x | 18.952 | 16.002 | 15.970 | 21.353 | 17.795 | 17.819 |

Stage table, each arm's median run, µs/line:

| Stage | R | D-N | D-1 | RG | DG-c | DG-x |
|---|---|---|---|---|---|---|
| inflate | none | none | none | 1.596 | 1.572 | 1.573 |
| decode (R, RG) or walk (D, DG) | 3.565 | 5.482 | 5.475 | 4.407 | 5.516 | 5.504 |
| projection | 0.245 | in walk | in walk | 0.246 | in walk | in walk |
| normalize | 2.323 | in walk | in walk | 2.297 | in walk | in walk |
| grouping by shard | 0.082 | in walk | in walk | 0.085 | in walk | in walk |
| stream-preimage check | 0.089 | none | none | 0.089 | none | none |
| batch build (R, RG: `try_from_rows`, D-1: merge) | 1.600 | none | 0.442 | 1.594 | none | none |
| encode | 10.151 | 10.614 | 10.023 | 10.138 | 10.660 | 10.604 |
| drop | 0.940 | none | 0.041 | 0.935 | none | none |
| outside every stage | 0.001 | 0.001 | 0.001 | 0.000 | 0.002 | 0.002 |
| whole | 18.997 | 16.097 | 15.981 | 21.384 | 17.750 | 17.683 |

Median inflate stage over all seven rounds: RG 1.596, DG-c 1.572, DG-x 1.571.

Saving and gzip cost, paired within each round, µs/line:

| | min | median | max |
|---|---|---|---|
| R - D-N | 2.711 | 2.873 | 3.152 |
| R - D-1 | 2.747 | 3.016 | 3.109 |
| RG - DG-c | 3.508 | 3.658 | 4.000 |
| RG - DG-x | 3.518 | 3.641 | 3.983 |
| (RG - DG-c) - (R - D-N) | 0.543 | 0.810 | 1.036 |
| (RG - DG-x) - (R - D-N) | 0.522 | 0.768 | 1.009 |
| RG - R | 2.340 | 2.401 | 2.445 |
| DG-c - D-N | 1.351 | 1.610 | 1.797 |
| DG-x - D-N | 1.378 | 1.614 | 1.818 |
| DG-x - DG-c | -0.133 | 0.024 | 0.105 |

What gzip changes:

- The inflate itself costs about 1.57 to 1.60 µs/line in every gzip arm. The
  chunked inflate's copy out of the staging buffer does not show: RG and
  DG-x are within 0.025 of DG-c.
- Prost decodes the chunked body 0.84 µs/line slower than a contiguous one
  (RG 4.407 against R 3.565), so the row path pays 2.40 for gzip in all,
  against 1.61 for the direct arms.
- The walker over chunks costs the same as over one buffer: DG-x's walk is
  5.504 against DG-c's 5.516 and D-N's 5.482.
- Arm R's median moved from 19.265 in step 1 to 18.997 here (decode 3.835 to
  3.565) while D-N and D-1 moved by less than 0.03. Step 3's R runs through
  the same calls inside the loop that RG also uses, and has different arms
  before it in each round; this run cannot say which of the two, or noise,
  moved it.

## Checks

Each check runs in every round and fails the bench with a non-zero exit.

| Check | Step 1 (7 rounds) | Step 3 (7 rounds) |
|---|---|---|
| object bytes equal to arm R's, every shard and object | pass: 40 objects, byte-equal across R, D-N, D-1 | pass: 40 objects, byte-equal across all six arms |
| no walker bail and no inflate refusal | pass: 0 bails | pass: 0 bails, 0 refusals |
| lines encoded (L0 `record_count` sum) equal lines sent | pass: 400,000 / 400,000 every arm | pass: 400,000 / 400,000 every arm |
| projection total equals the row path's | pass: 1,088,387,753 every arm | pass: 1,088,387,753 every arm |
| inflated bytes equal the uncompressed bodies (gzip arms) | no gzip arm | pass: 420,844,785 / 420,844,785 bytes, 0 bodies differ, in RG, DG-c and DG-x |
| no fixture build inside an arm's timer | pass: 0 builds | pass: 0 builds |

The test target (`tests/logs_direct_decode.rs`, 16 tests) passed. The seven
added for gzip:

- Every request of a 6,000-line fixture and every generated request,
  gzip-compressed, walks through both gzip entries to exactly the
  uncompressed walk's pieces, projection and line count; the existing tests
  hold that walk equal to the row path.
- The chunked walker equals the contiguous one on every generated request
  in chunks of 1 to 24, 31, 64, 127 and 500 bytes (over 1,000 boundaries),
  and on a fixture request in chunks of 7, 1,000, 4,096 and 65,536 bytes.
- Every truncation and three bit flips at every offset of the mutation
  request, in chunks of 1, 3 and 5 bytes, gives the contiguous walker's
  answer: the same pieces or the same bail.
- Both gzip entries refuse, at the inflate and so before any batch exists:
  every truncation of a gzip body; a trailer size of size - 1, size + 1,
  size / 2 and size x 2; a cap one byte below the inflated size. The
  contiguous entry refuses a trailer that says less by its own length check
  (`LengthMismatch`), and a trailer size over the cap before inflating
  (`OverLimit`). A trailer that says more is refused by flate2's own trailer
  check in both entries.
- A two-member gzip body: the chunked entry walks it to the uncompressed
  walk; the contiguous entry refuses it, since the trailer holds only the
  last member's size.
- The harness's inflated-bytes check fires on a body marked as differing
  and on a byte total one short; the bail check fires on an inflate
  refusal.

Each distinguishing test was shown failing against a mutant:

- (a) a contiguous inflate that trusts the trailer size:
  `inflate_contiguous` with `if out.len() != size` and `if more != 0` both
  made false, so it returns the first `size` bytes without checking the
  stream's length. `gzip_entries_refuse_bad_streams_before_walking` fails:
  "contiguous trailer says 161: inflated and walked to a bail Truncated".
- (b) a chunk-crossing reader that drops the bytes of a field straddling a
  boundary: `Chunked::slice` copying only the first chunk's part
  (`scratch.extend_from_slice` run only when `c == first`). Seven tests
  fail, among them `chunked_walk_equals_the_contiguous_walk_at_every_boundary`
  ("duplicate keys in one record in chunks of 1: chunked walk
  Err(Truncated), contiguous walk Ok(3)"),
  `mutated_requests_walk_the_same_in_chunks`,
  `gzip_fixture_requests_walk_to_the_uncompressed_walk` ("DG-x request 0:
  chunked walk Err(Truncated), contiguous walk Ok(2000)") and the harness
  test, whose object and bail checks fail.

## Kill criteria

Unchanged from the first registration and applied to each encoding on its
own. The bench evaluates "saving < 3" for each direct arm and counts the
encoding killed when it holds for either; "R above 27 and the better direct
arm above 24" compares medians of whole-arm figures. For gzip, R is RG and
the absolute thresholds 27 and 24 carry RG's median inflate, 1.596, so they
are 28.596 and 25.596; the saving threshold 3 and the encode bound 1 stay,
since RG pays the inflate as the direct arms do and a difference cancels it.

### Uncompressed, step 1 (the registered run)

| Criterion | Outcome |
|---|---|
| saving < 3 | does not hold: D-N 3.121, D-1 3.240 |
| R > 27 and the better direct arm > 24 | does not hold: R 19.265 |
| object bytes differ | does not hold: byte-equal in all 7 rounds |
| D-N encode > R encode + 1, and D-1 does not recover it | does not hold: median encode R 10.151, D-N 10.594 (+0.443) |

Not killed.

### Uncompressed, step 3

| Criterion | Outcome |
|---|---|
| saving < 3 | **holds for D-N**: 2.873; does not hold for D-1: 3.016 |
| R > 27 and the better direct arm > 24 | does not hold: R 18.997 |
| object bytes differ | does not hold: byte-equal in all 7 rounds |
| D-N encode > R encode + 1, and D-1 does not recover it | does not hold: median encode R 10.143, D-N 10.614 (+0.471), D-1 10.023 |

Killed by D-N's saving, by 0.127 µs/line.

### Gzip, step 3

| Criterion | Outcome |
|---|---|
| saving < 3 | does not hold: DG-c 3.658, DG-x 3.641 |
| RG > 28.596 and the better direct arm > 25.596 | does not hold: RG 21.384, DG-x 17.683 |
| object bytes differ | does not hold: byte-equal to arm R in all 7 rounds |
| DG encode > RG encode + 1, and merging does not recover it | does not hold: median encode RG 10.138, DG-c 10.660 (+0.522), DG-x 10.604 (+0.466); no gzip arm merges, D-1 is the merge figure (10.023 against R's 10.143) |
| literal reading: saving < 3 + 1.596 = 4.596 | holds for both: 3.658, 3.641 |

Not killed under the reading above; killed under the literal one.

On this host the encode stage is 10.0 to 10.7 µs/line in every arm, and the
walker changes it by at most 0.52. The saving comes from the walk replacing 8.11
µs/line of decode, projection, normalize, grouping and `try_from_rows` with
5.53, and from the record drop (0.92) the walk never pays; D-N gives back
0.44 of it in extra encode for its 20 pushes per object.

## Figures against expectations

Both pre-registrations were written before the first run on this host. The
user's, from the comment on #3853:

> on x86 arm R 28 to 32, the direct arms 22.5 to 26, saving 5 to 6.5; gzip
> costs each path 1.2 to 2.0 more per line for the inflate; the gzip saving
> is within 0.5 of the uncompressed saving.

Mine (`.gate-logs/expectation.txt`):

> R whole: 20 to 27. Miss outside 17..31. encode stage R: 11 to 15, still the
> largest stage. walk: 4.5 to 6.5 (aarch64 7.86). D-N whole: 16 to 22; D-1
> within 0.3 of D-N. saving R - D-N: 3.5 to 5.5 median. Miss below 2.5 or
> above 7. The saving keeps about the same share of R as on aarch64 (18%), 15
> to 21%. Gzip: inflate stage 1.3 to 2.5 per line in every gzip arm; the
> chunked inflate (RG, DG-x) at most 0.2 above the contiguous one (DG-c). RG
> whole = R whole + inflate within 0.4. saving RG - DG-c within 0.4 of R -
> D-N. DG-x within 0.3 of DG-c. Verdict: not killed, saving above 3.

Uncompressed figures from step 1, gzip figures from step 3:

| Figure | User | Mine | Measured | aarch64 first run | Result |
|---|---|---|---|---|---|
| R whole | 28 to 32 | 20 to 27 | 19.265 | 31.960 | below both bands; inside my miss bounds |
| direct arms whole | 22.5 to 26 | D-N 16 to 22 | D-N 16.122, D-1 16.002 | 26.101, 26.238 | below the user's band; inside mine |
| D-1 against D-N | | within 0.3 | -0.120 | +0.137 | inside |
| R encode | | 11 to 15 | 10.151 | 17.217 | just below mine; still the largest stage |
| walk | | 4.5 to 6.5 | 5.527 | 7.860 | inside |
| saving R - D-N | 5 to 6.5 | 3.5 to 5.5 | 3.121 | 5.862 | below both bands; above my miss line of 2.5 |
| saving share of R | | 15 to 21% | 16.2% | 18.3% | inside |
| inflate stage | 1.2 to 2.0 | 1.3 to 2.5 | 1.571 to 1.596 | | inside both |
| gzip cost of each path, whole arm | 1.2 to 2.0 | RG = R + inflate within 0.4 | RG - R 2.401; DG-c - D-N 1.610; DG-x - D-N 1.614 | | direct arms inside the user's band; RG 0.40 above it and 0.80 above R + inflate, a miss of mine |
| chunked inflate over contiguous | | at most 0.2 | RG +0.024, DG-x -0.001 | | inside |
| gzip saving against uncompressed | within 0.5 | within 0.4 | +0.810 (DG-c), +0.768 (DG-x), paired against D-N in step 3 | | miss for both: the chunked prost decode adds 0.84 to RG alone |
| DG-x against DG-c | | within 0.3 | -0.067 | | inside |
| verdict | | not killed, saving above 3 | uncompressed marginal, gzip not killed | killed (criterion 2) | |

## What this cannot show

- Everything the first report lists outside the arms: admission and its byte
  budget, the router, the shard buffer's merge of requests, the HTTP layer,
  other request shapes (only the cluster shape ran), and stream-preimage
  collisions across requests.
- The arms are not the server's per-line CPU: the in-process ingest bench
  measured about 33.6 µs/line of process CPU for the cluster shape on an x86
  host of the same class, which also counts the HTTP handler, admission,
  routing, the buffer merge, the content hash, PUTs and commits.
- Gzip bodies from other compressors or levels: every body here is flate2 at
  the default level, about 5.2 to 1.
- The contiguous inflate refuses a multi-member body (the test above), which
  the server accepts; a direct path built on it would fall back to the row
  path or to the chunked walker for those.
- The 64 MiB cap with real sizes: the cap tests use a small body and a cap
  set just below its size, and a forged trailer just over 64 MiB.
