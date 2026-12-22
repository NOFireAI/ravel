# Direct OTLP logs decode on main, with ordered direct arms, 2026-12-15

Epic #5213, stage 0 (issue #4978). The direct-decode prototype of
[direct-decode-x86-2026-12-07.md](direct-decode-x86-2026-12-07.md), ported
onto main, with arm R doing exactly what main's row flush does now (the
writer-order sort of
[writer-order-flush-2026-12-11.md](writer-order-flush-2026-12-11.md)), two
ordered direct arms, and the UTF-8 validation cost split by caller.

Verdict, per encoding, on the kill criteria of the task (evaluated under
"Kill criteria" below):

- **Uncompressed: a split result.** Under the task spec's wording below,
  it is killed by the encode criterion alone. The pre-registration on
  #5213 (comment 7732742407) words that criterion with a clause the spec
  lost, "with no ordered arm recovering it". D-1-wo's encode (6.445) is
  below R's (6.507), so under the registered wording the criterion does
  not fire. ADR-5213 records both readings and commits only to
  D-N-sorted's whole saving, encode penalty included. The best direct
  arm, D-N-sorted (best in all 9 rounds), saves 2.667 µs/line on arm R's
  15.024 (17.7%, paired median, spread 2.565 to 2.784), and its objects are
  byte-equal to R's, but its encode stage costs 0.817 µs/line more than
  R's (medians 7.324 and 6.507), over the threshold of 5% of R, 0.751. The
  paired per-round difference is 0.800 (0.724 to 0.862) and is over 5% of
  that round's R in 7 of the 9 rounds.
- **Gzip: not killed.** DG-x-sorted saves 3.631 µs/line on RG's 17.334
  (20.9%, spread 3.459 to 3.821); its encode is 0.789 above RG's against a
  threshold of 0.867 (paired 0.760, over 5% of that round's RG in 2 of 9
  rounds); objects byte-equal.

Every check passed in all 9 rounds. UTF-8 validation costs 0.978 µs/line
on every arm's path (counted method): 6.5% of arm R and 7.9% of D-N-sorted.
Prost's string decode, or the walker's own check, is 0.713 of it, and the
second check when a batch is pushed into the writer 0.244.

## Host and build

| | |
|---|---|
| `uname -m` | x86_64 |
| CPU | AMD EPYC 9R14 (the 2026-12-07 x86 run was on an EPYC 7R13) |
| `nproc` | 16 |
| Memory | MemTotal 32,132,564 kB (30.6 GiB) |
| Kernel | Linux 7.0.0-1014-aws |
| Build | `bench` profile, jemalloc as the global allocator, `CARGO_BUILD_JOBS=4` |

The host is a shared fleet executor. The 1-minute load average was read
before every round; a round waits up to 10 minutes while it is above half
of `nproc`, 8. No round waited: the load was 0.93 to 1.47.

## Commits and commands

The dispatch ref is main `c672f75c2`; `54381f8a6` ports the prototype onto
it. The registered run used the bench binary built from `f7cec1405`, copied
to `.gate-logs/logs_direct_decode-f7cec1405` (SHA-256 prefix
`064239702bc4`). Later commits change the UTF-8 census mode, doc comments,
formatting and this file; `git diff f7cec1405 HEAD --
crates/ravel-bench/benches/common/logs_direct_proto.rs` holds only comments
and one reformatted statement.

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_direct_decode --no-run
# rounds 0 to 8, each its own process, after the load check:
logs_direct_decode-f7cec1405 --lines 400000 --round K --raw .gate-logs/raw.jsonl
logs_direct_decode-f7cec1405 --summarize .gate-logs/raw.jsonl
# UTF-8 census, three runs (binary built from c086823):
logs_direct_decode --utf8-census --lines 400000
CARGO_BUILD_JOBS=4 cargo test --release -p ravel-bench --test logs_direct_decode
```

One process per round keeps every tool call under its time limit; the
summary mode reads all rounds back, refuses fewer than 5 rounds, rounds of
different fixtures, a repeated round number, or a round missing an arm.

Fixture: the cluster shape, seed `0x4956`, 200 requests of 2,000 lines
(400,000 lines), 1,052 wire bytes per line uncompressed and 202 gzip, 4
shards, built once per process before any timer. Requests are windowed 20
per object, so each arm writes 40 RLOG objects.

## Adaptations

By the port commit `54381f8a6` (its message; the prototype's own commits
`6a2f89b1e..3714daa3f` are not in this shallow clone and could not be
fetched, so its diff against them cannot be listed here):

1. The prototype's ten commits applied onto main `c672f75c2` as one commit.
2. Arm R builds its batch over its records in the flush's writer order:
   `in_writer_order` and the borrowing `RecordRef` copied from
   crates/ravel-ingest/src/log_shard.rs (`in_writer_order` at line 550,
   `RecordRef` at 509), after the copied `check_stream_attrs` (line 563),
   as `flush_rows_batch` (line 469) does with `FlushRowOrder::Writer`.

By this task:

3. Step 1b. The ingest functions are private, so arm R replicates them
   line for line, and a new test pins its object bytes to main's real
   flush: `arm_r_writes_the_objects_the_logs_flush_writes` writes the
   requests' normalized records through a `LogIngestRouter` over a
   `MemoryStore` (buffered, one flush per shard), reads the four objects
   back, takes each one's identity from its data key, and asserts arm R's
   object for the same rows under that identity is byte-equal; it asserts
   the same for every identity direct arm. Shown failing against a mutant
   (zstd level + 1 in the bench's `RlogConfig`): "R: shard 0 object differs
   from the flush's (225184 and 224312 bytes)". Identity bodies: arm R
   decodes `ExportLogsServiceRequest::decode(&body[..])`, the contiguous
   slice decode main's server does for `OtlpBody::Contiguous`
   (services/ravel-server/src/ingest_decode.rs:192-195, commit
   `cdbd207f5`); no change was needed.
4. Step 1c. The walker splits each `ScopeLogs` into a head (checks, scope
   charge, stream resolution) and its records; `WalkOrder::StreamId`
   defers the records, stably sorts the request's scopes by stream id, then
   walks them (`walk_request_ordered`, and `walk_chunks_ordered` across
   chunk boundaries). `merge_writer_order` builds D-1-wo's batch.
5. Arms D-N-sorted, D-1-wo, and a chunk-crossing gzip arm for each identity
   direct ordering: DG-x (D-N's), DG-x-sorted, DG-x-1 (D-1's) and
   DG-x-1-wo. The gzip verdict uses the twin of the best identity arm,
   picked by median whole figure. DG-c is no longer an arm; its entry
   `walk_gzip_contiguous` and its refusal tests stay.
6. `merge_writer_order` first appended from the pieces directly; that
   switches source at nearly every row and cost 3.70 µs/line of batch build
   in a 40,000-line smoke run. It now merges in request order and appends
   that one batch in writer order (2.02 in the registered run).
7. `ArmInput::identity` names the identity each object is written under,
   so the pin test can use the flush's.
8. The bench driver: `--round K --raw FILE` and `--summarize FILE`; the
   load ceiling is half of `nproc`; the task's kill criteria;
   `--utf8-census`.
9. Tests: the existing tests index runs by arm (`at(Arm::RowGz)`) instead
   of by position, and the harness input names the bench identity. No
   assertion of an existing test changed. New: the pin test above;
   `sorted_walks_equal_the_row_path_over_stream_sorted_records`,
   `sorted_walk_reorders_scopes_and_keeps_wire_order_within_a_stream`,
   `mutated_requests_walk_sorted_as_they_walk_in_wire_order` and
   `writer_order_merge_equals_the_rows_in_writer_order`. Against a walker
   that skips the stream-id sort, the second fails ("left: [\"hi\", \"lo
   first\", \"mid\", \"lo second\"]") and the first fails ("fixture request
   0: shard 0 sorted batch"); against a writer-order merge that skips its
   sort, the last fails ("shard 0"). The test target passes, 21 tests.

## Arms

R, D-N and D-1 are the prototype's arms, with R now doing the writer-order
sort before `try_from_rows`. D-N pushes each request's piece per shard as
walked; D-1 merges a window's pieces in request order; RG is R over the
server's chunked gzip inflate (see the 2026-12-07 report). New:

- **D-N-sorted**: each request's scopes walked in stream-id order, records
  of one scope in wire order, so each piece's rows are grouped by stream in
  the writer's stream order. A window's 20 pieces are still pushed one by
  one, so the writer sees 20 such runs per object.
- **D-1-wo**: D-N's pieces merged into one batch in the writer's order (by
  stream id, then timestamp, ties in arrival order), so the writer's sort
  moves no row.
- **DG-x, DG-x-sorted, DG-x-1, DG-x-1-wo**: the server's chunked inflate,
  then the chunk-crossing walker in D-N's, D-N-sorted's, D-1's and D-1-wo's
  ordering.

Each figure is thread CPU for the whole arm divided by lines sent, as in
the earlier reports.

## Whole-arm figures

Thread CPU per line, µs, 9 rounds:

| Arm | min | median | max |
|---|---|---|---|
| R | 14.918 | 15.024 | 15.177 |
| D-N | 12.725 | 12.826 | 13.057 |
| D-N-sorted | 12.219 | 12.352 | 12.444 |
| D-1 | 12.737 | 12.889 | 13.041 |
| D-1-wo | 13.368 | 13.490 | 13.662 |
| RG | 17.277 | 17.334 | 17.469 |
| DG-x | 14.151 | 14.270 | 14.402 |
| DG-x-sorted | 13.618 | 13.697 | 13.837 |
| DG-x-1 | 14.218 | 14.404 | 14.586 |
| DG-x-1-wo | 14.973 | 15.047 | 15.166 |

Each round, with the 1, 5 and 15 minute load average before it (no round
waited); the arm order rotates by one each round:

| Round | Load | R | D-N | D-N-sorted | D-1 | D-1-wo | RG | DG-x | DG-x-sorted | DG-x-1 | DG-x-1-wo |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 1.47 1.43 2.52 | 15.090 | 12.858 | 12.444 | 12.832 | 13.582 | 17.295 | 14.219 | 13.618 | 14.516 | 15.048 |
| 1 | 1.16 1.34 2.41 | 15.024 | 12.933 | 12.340 | 12.968 | 13.490 | 17.463 | 14.300 | 13.642 | 14.404 | 15.047 |
| 2 | 1.13 1.30 2.33 | 14.918 | 12.863 | 12.352 | 12.793 | 13.484 | 17.277 | 14.214 | 13.818 | 14.218 | 14.980 |
| 3 | 0.97 1.22 2.22 | 14.978 | 12.738 | 12.219 | 12.889 | 13.368 | 17.350 | 14.151 | 13.721 | 14.338 | 15.071 |
| 4 | 0.99 1.18 2.14 | 15.050 | 13.057 | 12.430 | 12.855 | 13.419 | 17.334 | 14.185 | 13.816 | 14.364 | 15.049 |
| 5 | 1.00 1.14 2.06 | 14.990 | 12.740 | 12.381 | 12.737 | 13.490 | 17.329 | 14.270 | 13.650 | 14.413 | 15.014 |
| 6 | 0.93 1.09 1.98 | 15.019 | 12.725 | 12.352 | 12.923 | 13.551 | 17.290 | 14.343 | 13.680 | 14.424 | 14.982 |
| 7 | 0.98 1.07 1.91 | 15.177 | 12.826 | 12.393 | 13.041 | 13.662 | 17.469 | 14.402 | 13.837 | 14.586 | 15.166 |
| 8 | 0.99 1.06 1.85 | 15.060 | 12.749 | 12.326 | 12.896 | 13.508 | 17.385 | 14.328 | 13.697 | 14.385 | 14.973 |

Rounds ran from 11:36:04 to 11:45:45 UTC.

## Stage table, each arm's median run, µs/line

| Stage | R | D-N | D-N-sorted | D-1 | D-1-wo | RG | DG-x | DG-x-sorted | DG-x-1 | DG-x-1-wo |
|---|---|---|---|---|---|---|---|---|---|---|
| inflate | none | none | none | none | none | 1.549 | 1.513 | 1.512 | 1.510 | 1.509 |
| decode (R, RG) or walk | 3.394 | 5.057 | 5.068 | 5.040 | 4.977 | 4.211 | 5.056 | 4.867 | 4.977 | 4.980 |
| projection | 0.193 | in walk | in walk | in walk | in walk | 0.194 | in walk | in walk | in walk | in walk |
| normalize | 2.157 | in walk | in walk | in walk | in walk | 2.153 | in walk | in walk | in walk | in walk |
| grouping by shard | 0.069 | in walk | in walk | in walk | in walk | 0.056 | in walk | in walk | in walk | in walk |
| stream-preimage check | 0.079 | none | none | none | none | 0.079 | none | none | none | none |
| batch build (R, RG: sort and `try_from_rows`; merges) | 1.676 | none | none | 0.467 | 2.018 | 1.657 | none | none | 0.466 | 2.049 |
| encode | 6.507 | 7.768 | 7.283 | 7.337 | 6.447 | 6.496 | 7.699 | 7.315 | 7.407 | 6.461 |
| drop | 0.948 | none | none | 0.043 | 0.046 | 0.937 | none | none | 0.042 | 0.047 |
| outside every stage | 0.001 | 0.002 | 0.002 | 0.002 | 0.002 | 0.002 | 0.002 | 0.003 | 0.002 | 0.002 |
| whole | 15.024 | 12.826 | 12.352 | 12.889 | 13.490 | 17.334 | 14.270 | 13.697 | 14.404 | 15.047 |
| round of that run | 1 | 7 | 2 | 3 | 1 | 4 | 5 | 8 | 1 | 1 |

Median encode stage over all 9 rounds: R 6.507, D-N 7.768, D-N-sorted
7.324, D-1 7.339, D-1-wo 6.445, RG 6.526, DG-x 7.705, DG-x-sorted 7.315,
DG-x-1 7.374, DG-x-1-wo 6.438. Per round:

| Round | R | D-N | D-N-sorted | D-1 | D-1-wo | RG | DG-x | DG-x-sorted | DG-x-1 | DG-x-1-wo |
|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 6.503 | 7.805 | 7.364 | 7.279 | 6.429 | 6.526 | 7.665 | 7.204 | 7.440 | 6.420 |
| 1 | 6.507 | 7.883 | 7.291 | 7.469 | 6.447 | 6.570 | 7.788 | 7.265 | 7.407 | 6.461 |
| 2 | 6.476 | 7.844 | 7.283 | 7.310 | 6.445 | 6.538 | 7.685 | 7.435 | 7.235 | 6.416 |
| 3 | 6.475 | 7.706 | 7.199 | 7.337 | 6.400 | 6.520 | 7.630 | 7.329 | 7.349 | 6.437 |
| 4 | 6.539 | 8.060 | 7.380 | 7.339 | 6.371 | 6.496 | 7.705 | 7.464 | 7.374 | 6.458 |
| 5 | 6.527 | 7.673 | 7.327 | 7.221 | 6.391 | 6.484 | 7.699 | 7.221 | 7.367 | 6.412 |
| 6 | 6.528 | 7.717 | 7.316 | 7.416 | 6.454 | 6.501 | 7.807 | 7.301 | 7.411 | 6.438 |
| 7 | 6.583 | 7.768 | 7.324 | 7.470 | 6.526 | 6.603 | 7.824 | 7.351 | 7.530 | 6.540 |
| 8 | 6.498 | 7.743 | 7.342 | 7.435 | 6.448 | 6.556 | 7.814 | 7.315 | 7.357 | 6.467 |

## Saving per encoding

Paired within each round, µs/line. The first nine rows are the bench's
summary; the rest are computed from the raw rounds
(`.gate-logs/paired.py` over `.gate-logs/raw.jsonl`):

| | min | median | max |
|---|---|---|---|
| R - D-N | 1.993 | 2.240 | 2.351 |
| **R - D-N-sorted** | 2.565 | **2.667** | 2.784 |
| R - D-1 | 2.056 | 2.136 | 2.258 |
| R - D-1-wo | 1.434 | 1.515 | 1.631 |
| RG - DG-x | 2.947 | 3.067 | 3.200 |
| **RG - DG-x-sorted** | 3.459 | **3.631** | 3.821 |
| RG - DG-x-1 | 2.780 | 2.970 | 3.059 |
| RG - DG-x-1-wo | 2.247 | 2.303 | 2.416 |
| RG - R | 2.205 | 2.325 | 2.439 |
| D-N - D-N-sorted | 0.359 | 0.433 | 0.627 |
| DG-x-sorted - D-N-sorted | 1.174 | 1.371 | 1.502 |
| (RG - DG-x-sorted) - (R - D-N-sorted) | 0.847 | 0.943 | 1.137 |
| encode D-N-sorted - R | 0.724 | 0.800 | 0.862 |
| encode DG-x-sorted - RG | 0.678 | 0.760 | 0.968 |
| encode D-N - R | 1.146 | 1.245 | 1.522 |
| encode D-1-wo - R | -0.168 | -0.074 | -0.031 |

What the ordering does:

- D-N-sorted is the cheapest identity arm in every round. Walking scopes in
  stream-id order costs nothing visible in the walk (5.068 against D-N's
  5.057) and takes 0.44 off the encode (7.324 against 7.768, medians), so
  the pieces' order is worth 0.433 µs/line paired. The writer still pays
  0.82 more than for R's one sorted batch, because it sorts 20 runs per
  object and builds its columns over 20 batches.
- D-1-wo's batch moves no row in the writer, and its encode is the
  cheapest of all (0.074 below R's), but its merge costs 2.018, 1.55 more
  than D-1's request-order merge, more than the encode saves.
- R's own writer-order sort sits inside its batch build (1.676 here
  against 1.614 for sort-free `try_from_rows` on 2026-12-07's host), and
  R's encode is now 1.26 below D-N's (paired 1.245), where on 2026-12-07,
  before main sorted, it was 0.49 below.
- Gzip adds 2.325 to R and 1.371 to D-N-sorted: prost over the chunked
  body (RG 4.211 against R 3.394) costs 0.82 more, while the walk over
  chunks costs no more than over one buffer (DG-x-sorted 4.867, D-N-sorted
  5.068), so the gzip saving is 0.943 above the identity one.

## Checks

Each check runs in every round and fails the bench with a non-zero exit.

| Check | Outcome, all 9 rounds |
|---|---|
| object bytes equal to arm R's, every shard and object | pass: 40 objects, byte-equal across all ten arms |
| no walker bail and no inflate refusal | pass: 0 bails, 0 refusals |
| lines encoded (L0 `record_count` sum) equal lines sent | pass: 400,000 / 400,000 every arm |
| projection total equals the row path's | pass: 1,088,387,753 every arm |
| inflated bytes equal the uncompressed bodies (gzip arms) | pass: 420,844,785 / 420,844,785 bytes, 0 bodies differ, every gzip arm |
| no fixture build inside an arm's timer | pass: 0 builds |

Source: each round's log (`.gate-logs/round-K.log`) and the summary line
"checks: all pass over 9 rounds". Separately, the pin test above holds arm
R's objects, and every identity direct arm's, byte-equal to main's flush.

## Kill criteria

Per encoding, on the best direct arm: the identity direct arm with the
lowest median whole figure (D-N-sorted), and for gzip its chunk-crossing
twin (DG-x-sorted). Medians over the 9 rounds.

### Uncompressed

| Criterion | Outcome |
|---|---|
| saving (R - D-N-sorted) below 10% of R | does not hold: 2.667 (17.7%) against 1.502 |
| object bytes differ | does not hold: byte-equal in all 9 rounds |
| D-N-sorted encode over R encode by more than 5% of R | **holds**: 7.324 - 6.507 = 0.817 against 0.751; paired 0.800 [0.724, 0.862], over 5% of the round's R in 7 of 9 rounds |

**Killed under the task spec's wording**, by the encode criterion, 0.066
µs/line over its threshold. D-1-wo trips none of the three (its encode is
below R's, its objects are byte-equal, and its saving, 1.515, is above the
10% line of 1.502), but it is not the best arm, so the criteria are not
evaluated on it, and its saving clears the line by only 0.013. **Not killed
under the registered wording** (comment 7732742407 on #5213), which fires
only when no ordered arm recovers the encode difference. D-1-wo recovers
it. See ADR-5213, Context, "Stage 0 on main".

### Gzip

| Criterion | Outcome |
|---|---|
| saving (RG - DG-x-sorted) below 10% of RG | does not hold: 3.631 (20.9%) against 1.733 |
| object bytes differ | does not hold: byte-equal in all 9 rounds |
| DG-x-sorted encode over RG encode by more than 5% of RG | does not hold: 7.315 - 6.526 = 0.789 against 0.867; paired 0.760 [0.678, 0.968], over 5% of the round's RG in 2 of 9 rounds |

**Not killed.** The encode difference is about the same as uncompressed;
the threshold is larger because it is 5% of RG, which carries the inflate
and the chunked prost decode.

## Figures against expectations

The user's, from #5213 comment 7732742407 (amending 7732045184), as the
task states them; mine from `.gate-logs/expectation.txt`, written before
the first run on this host:

> R whole: 14.5 to 17.5. Miss outside 13 to 19. R encode: 8 to 10, still
> the largest stage. D-N: R minus 1.2 to 2.2. D-N-sorted: R minus 1.6 to
> 2.8. D-1: R minus 1.3 to 2.3. D-1-wo: R minus 2.0 to 3.2. The best
> identity direct arm is D-1-wo. Encode: D-N encode R + 0.8 to 1.6; D-1-wo
> encode within 0.3 of R's. D-1-wo merge (batch build) 0.5 to 1.0, above
> D-1's merge. Gzip: RG - R 1.8 to 2.6. The DG-x twin of the best arm minus
> that arm 1.2 to 1.8. Gzip saving (RG minus best DG-x twin) = identity
> saving + 0.5 to 1.0. Saving as share of R: uncompressed 13 to 20%; gzip
> 15 to 22%. Kill: not killed for either encoding. UTF-8 validation: 0.15
> to 0.4 us/line in arm R in all (1 to 2.5% of R); prost's string decode
> and the push-time check the two largest callers, each 0.05 to 0.15.

| Figure | User | Mine | Measured | 2026-12-07 x86 | Result |
|---|---|---|---|---|---|
| R whole | 16 to 20 | 14.5 to 17.5 | 15.024 | 19.265 (step 1), 19.090 (step 3) | below the user's; inside mine |
| R - D-N | 1.5 to 2.5 | 1.2 to 2.2 | 2.240 | 3.121, 2.876 | inside the user's; 0.04 above mine |
| R - ordered direct arms | 2.5 to 3.5 | D-N-sorted 1.6 to 2.8, D-1-wo 2.0 to 3.2 | D-N-sorted 2.667, D-1-wo 1.515 | no ordered arm | D-N-sorted inside both; D-1-wo below both |
| best identity saving | 2.0 to 3.5 | (D-1-wo 2.0 to 3.2) | 2.667, D-N-sorted | 3.240 (D-1, step 1) | inside the user's; I named the wrong arm |
| R - D-1 | | 1.3 to 2.3 | 2.136 | 3.240, 3.005 | inside |
| gzip saving | 2.5 to 4.2 | identity + 0.5 to 1.0 | 3.631; identity + 0.943 | 3.741 (DG-x), 3.800 (DG-c) | inside both |
| RG - R | | 1.8 to 2.6 | 2.325 | 2.465 | inside |
| best DG-x twin - its identity arm | | 1.2 to 1.8 | 1.371 | 1.639 (DG-x - D-N) | inside |
| R encode | | 8 to 10 | 6.507 | 10.151, 10.231 | below mine (Zen 4 and the writer-order flush) |
| D-N encode - R encode | | 0.8 to 1.6 | 1.245 | 0.443, 0.489 | inside |
| D-1-wo encode - R encode | | within 0.3 | -0.074 | | inside |
| D-1-wo merge | | 0.5 to 1.0 | 2.018 | D-1 merge 0.434, 0.444 | above mine |
| saving share, uncompressed | | 13 to 20% | 17.7% | 16.2% | inside |
| saving share, gzip | | 15 to 22% | 20.9% | 17.4% (DG-x) | inside |
| object bytes | equal | equal | equal | equal | inside |
| bails | zero | zero | zero | zero | inside |
| verdict | | not killed, both | uncompressed killed (encode), gzip not killed | uncompressed on the kill line, gzip not killed (other criteria) | miss of mine for uncompressed |
| UTF-8 in R | | 0.15 to 0.4 (1 to 2.5%) | 0.978 (6.5%) | | above mine |
| UTF-8, prost and push check | | 0.05 to 0.15 each | 0.713 and 0.244 | | above mine; both the largest, as expected |

The 2026-12-07 x86 figures come from a different CPU (EPYC 7R13) and from
code before main's writer-order flush; this host's R is 0.78 of that run's
step 1 figure, its encode 0.64.

## UTF-8 validation by caller

Method: counted, because `perf record` is not permitted on this host
(`/proc/sys/kernel/perf_event_paranoid` is 4 and the user has no sudo), and
no valgrind is installed. `--utf8-census` builds the same fixture, decodes
and normalizes it as arm R does, builds R's 40 batches and objects, and
collects the exact values each caller validates. It then times
`std::str::from_utf8`, one call per value as the caller makes it, over
those values on this host (median of 9 passes, thread CPU), and subtracts
an otherwise identical loop that does not validate. Production code is not
changed. Three census runs gave the same counts; the costs are the median
of the three.

Line numbers in this table and the notes after it are at the dispatch ref,
main `c672f75c2`; `crates/ravel-logseg/src/writer.rs` has moved since.

| Caller | Site | Per line: calls | bytes | ns/call | µs/line | share of R | share of D-N-sorted |
|---|---|---|---|---|---|---|---|
| (a) prost's string decode (R, RG); the walker's `utf8` (D arms) | prost-0.14.4 src/encoding.rs:596; crates/ravel-bench/benches/common/logs_direct_proto.rs:255 | 63.909 | 769.1 | 10.9 to 11.3 | 0.713 | 4.74% | 5.77% |
| (b) the content check when a batch is pushed: `push_columnar`, then `RunLogBatch::from_cells`, then `ColumnarLogBatch::check(true)` over every `Str` cell | crates/ravel-logseg/src/run_batch.rs:252, columnar_batch.rs:911 | 28.618 | 287.0 | 8.3 to 8.6 | 0.244 | 1.62% | 1.97% |
| (c) the bloom builder's `insert_text`, for values of at most 64 bytes its value cache does not answer | crates/ravel-codec/src/bloom.rs:573, from crates/ravel-logseg/src/writer.rs:4325 | 1.888 | 44.7 | 6.6 to 6.7 | 0.013 | 0.08% | 0.10% |
| (d) the writer's stream blob decode, `stream_pairs` then `decode_stream_attrs`, twice per stream per object | crates/ravel-logseg/src/record.rs:231, 253, 293, from writer.rs:1668 and 1742 | 1.500 | 8.9 | 5.9 to 6.0 | 0.009 | 0.06% | 0.07% |
| total UTF-8 validation | | 95.915 | 1,109.7 | | 0.978 | 6.51% | 7.92% |
| (e) not UTF-8 validation: the tokenizer's `is_ascii` scan of the values over 64 bytes the bloom tokenizes | crates/ravel-codec/src/tokenizer.rs:83, from writer.rs:4327 | 1.000 | 151.9 | 23.8 to 25.4 | 0.025 | 0.17% | 0.20% |

How each count was taken:

- (a) Every string field prost decodes: resource, scope and record
  attribute keys and string values, scope name and version, severity text,
  the string body, event name and both schema URLs, non-empty ones only,
  except oneof strings, which prost decodes even when empty. Each is
  validated once in R. The walker validates exactly the same fields once
  each (the `utf8` calls at logs_direct_proto.rs lines 353, 392, 486, 491,
  579, 631, 791 and 833, and 1440 and 1500 over chunks), so every D arm
  pays the same (a).
- (b) Every cell of every `Str` dynamic column of the pushed batches: the
  record attribute string values. Body and severity text get only an
  offsets check there. D-N-sorted pushes 20 pieces per object instead of
  one batch, holding the same cells, so its count is the same.
  `AppendSource::new` (the merges) runs `check(false)`, which skips UTF-8,
  and `try_from_rows` validates nothing.
- (c) Replayed with the real `BloomBuilder` over each object's blocks, with
  their row counts read from the object's skip index: body and severity
  text per row, then each `Str` column's cells in block row order, skipping
  a cell equal to the previous one, as writer.rs:2656-2697 feeds them. A
  call validates unless the builder's value cache answers it: 2,805,231
  calls, 2,050,079 answered, 755,152 validated. Two approximations: the
  replay numbers the dynamic columns in `(name, type)` order, where the
  writer may reorder them (`chunk_order`), which only moves values between
  cache slots; and it feeds every `Str` column through the per-cell path,
  where the writer feeds a column it dictionary-encodes once per distinct
  value per block, which validates no more often. String stream attributes
  are not bloomed: `stream_level_column_eligible` (writer.rs:3297) grants
  stream-level columns only to numeric or indexed names, and this tenant
  indexes none.
- (d) 49,985 stream blobs over the 40 objects, 299,910 strings (keys,
  string values, scope name and version), each decoded twice: once for the
  column grant (writer.rs:1668) and once for the stamp seeds
  (writer.rs:1742), which run because the objects have numeric columns.
- (e) Values over 64 bytes skip `insert_text` and are tokenized from their
  bytes behind an `is_ascii` scan (tokenizer.rs:83); every one here is
  ASCII, so none reaches `from_utf8` at tokenizer.rs:85. Counted per row
  for the body, and per cell change within a block for the columns.
- Nothing else on these paths validates UTF-8. `check_attrs_raw_decodable`
  (writer.rs:1984) runs only for a row with overflow attributes: the census
  counted no row with a residual attribute, and the cluster shape draws its
  attribute names from fixed arrays in
  crates/ravel-bench/benches/common/logs_ingest_cpu.rs (`HIGH_FIELDS` and
  the host and constant field lists), far under the 1,000 dynamic columns
  an object may hold (`max_dynamic_columns`, writer.rs:101), so no column
  overflows. `ColumnarLogBatch::append`, which validates, is on no arm's
  path. Each stream blob holds the resource's two attributes (`host.name`,
  `service.name`) and an empty scope name and version, the 6 strings per
  blob the census counted.

What this says for the direct path: it removes none of the 0.978 µs/line,
since the walker repeats prost's check on the same bytes and every later
check runs on the same objects. The push-time check (b), 0.244 µs/line, is
the one a direct path could skip by handing the writer a batch whose
strings it already checked (`RunLogBatch::new_trusted`, run_batch.rs:211,
exists for that). This measurement does not try it.

## What this cannot show

- Everything the earlier reports list outside the arms: admission, the
  router and shard buffer, the HTTP layer, request shapes other than the
  cluster shape.
- Whether D-N-sorted's pieces are in the writer's full order within a
  stream: the walker orders scopes by stream id and keeps each scope's
  records in wire order; it does not sort by timestamp. The writer's sort
  covers the rest either way, and the objects are byte-equal.
- The UTF-8 costs are a microbenchmark of `from_utf8` over the real values
  in a tight loop, not samples of the arms; in the arms each call runs
  between other work, with the value usually just copied into cache. The
  bloom count (c) is a replay with the two approximations stated above.
