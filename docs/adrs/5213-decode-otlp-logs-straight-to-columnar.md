# ADR-5213: Decode OTLP logs straight to columnar pieces

Status: Accepted (2026-12-15). Epic #5213, under #3853. The number is the
epic issue number. This ADR changes no persistent format and no object byte.
It changes how the server turns an OTLP/HTTP log request into shard buffer
content. It amends ADR-3492, ADR-2708 decision 2, ADR-0069, ADR-0109
decisions 5 and 7, and ADR-2467. Code references are to main at `455bf2a76`,
except the services/ravel-server ones in "Today's path" and decisions 2 and
5, which the server wiring amendment re-points to the code after #5223.

Amends: ADR-0069, ADR-0109 (decisions 5 and 7), ADR-2467, ADR-2708 (decision 2), ADR-3492, ADR-3853 (the idle tier's admission)
Amended-by: ADR-5200

Stage 0 was pre-registered on #5213 (comments 7732045184 and 7732742407)
and reported in comment 7734732453.

## Context

### The gap

Epic #3853 asks one n2d-standard-8 node to hold log ingest at default
configuration, with compaction keeping up and no lines shed. The def7 run
tested 140,000 lines/s:

| Fact | Value | Source |
|---|---|---|
| Node | 8 vCPU: 4 cores, 2 threads each | #3853 comment 7730464584 |
| Ingest CPU at 140k, defaults arm, no compaction unit running | 3.4 to 3.6 vCPU, about 25 µs/line (3.5 vCPU / 140,000 lines/s) | #3853 comment 7725256520, the run's first interim |
| Lines shed per hour with compaction running, defaults arm | 7.5 to 10% | #3853 comment 7730464584 |
| Compacting one 140k hour (504M rows) on an idle node | about 1,700 s | same comment |
| Compacting an hour under ingest load | 3,848 s for the 504M-row hour, 3,572 s for the next (465.7M rows): about twice | same comment |

So the node stores 126,000 to 129,500 lines/s (140,000 less the shed).

### Today's path

Prost decodes an OTLP/HTTP log request into a message tree
(services/ravel-server/src/otlp_http.rs:434, in `decode_logs_request`). The
handler walks the tree for the label projection and normalizes it into one
row per record (services/ravel-server/src/logs_ingest.rs:575-578, in
`write_rows`). Both server citations are re-pointed by the server wiring
amendment. The router groups the rows by shard. The flush rebuilds them into a columnar batch
(`flush_rows_batch`, crates/ravel-ingest/src/log_shard.rs:469-479). Each
string is copied at decode and again in the rebuild.

### The prototype

A bench-only walker over the protobuf bytes (#4978) was measured on x86 on
2026-12-07 (#3853 comment 7481183633). Thread CPU per line, medians:

| Body | Today's path | Direct, two arms | Saving |
|---|---|---|---|
| identity | 19.27 | 16.12 and 16.00 | 3.1 to 3.2 µs/line (2.9 to 3.0 in the repeat runs) |
| gzip | 21.56 | 17.76 and 17.87 | 3.7 to 3.8 µs/line |

Object bytes were equal across arms and no request bailed.

The prototype's row arm predates `fff3c0bc4`, which hands a row flush's rows
to the writer in the writer's order and measured -1.27 µs/line of process
CPU (benchmarks/logs-ingest-cpu/writer-order-flush-2026-12-11.md). The def7
image `f5b129f22` contains it, so the 25 µs/line above includes that gain.
The prototype's pieces keep request order and do not get it, so the saving
is overstated against main.

### Stage 0 on main

Stage 0 re-measures the prototype on main against R, the row arm with the
writer-ordered flush. Its direct arms take pieces in request order, in
stream-id order, or merged in writer order.

| Figure | Pre-registered | Measured |
|---|---|---|
| R, identity, µs/line | 16 to 20 (comment 7732742407) | 15.02 (EPYC 9R14 host; comment 7734732453) |
| Identity saving, best direct arm, µs/line | 2.0 to 3.5 (comment 7732742407) | 2.67, 17.7% of R, D-N-sorted (comment 7734732453) |
| Gzip saving, µs/line | 2.5 to 4.2 (comment 7732742407) | 3.63, 20.9% of RG, DG-x-sorted (comment 7734732453) |
| `from_utf8` on R, by caller | prost 55 to 75%, `push_columnar` 20 to 35% (comment 7732045184) | total 0.98 µs/line: prost 0.71 (73%), `push_columnar` 0.24 (25%), bloom and stream blob about 0.02 (comment 7734732453) |

Kill criteria, per encoding: a saving below 10% of that encoding's R; object
bytes that differ; or a direct-arm encode more than 5% of R above R's that
no ordered arm recovers.

**Gzip passes all three.** **Identity is a split result.**
- The task spec dropped the recovery clause. Under the spec's wording the
  encode criterion fires for identity: D-N-sorted's encode is 0.817 µs/line
  above R's, against a threshold of 0.751.
- Under the registered wording it does not fire. D-1-wo, the pieces merged in
  writer order, encodes at 6.445 against R's 6.507. But D-1-wo's whole saving
  is only 1.53 µs/line, against a kill threshold of 1.50.

This ADR commits to D-N-sorted's measured whole saving of 2.67 µs/line, with
its encode penalty included. Building a shard's batch in writer order
without a second copy might recover about 0.8 µs/line more. That is
predicted, not measured; no arm measured it, and pieces arrive per request,
so it may not be possible before flush. It is not part of this epic's claim.

**String validation is not the main cost.** UTF-8 validation is 0.98
µs/line, 6.5% of R, and the walker keeps most of it (0.71). The saving comes
from the allocations and copies of the message tree, normalization and the
row-to-column rebuild.

### The mixed-shape refusal

ADR-0109 decision 5 lets a tenant's shard buffer hold rows or columnar
batches, not both, and refuses a write of the other shape
(`MixedBufferRepresentation`, log_shard.rs:735-740, 772-777). The handlers
answer only a waiter (log_shard.rs:1989-2001, 2373-2384). A buffered write
has none, and the router has already returned success
(crates/ravel-ingest/src/log_router.rs:746-751), so its lines would be lost
with no error.

The server does not reach this today, because its router receives rows only.
A direct path puts pieces and rows (gRPC logs, bailed requests) into one
tenant buffer.

## Decision

The bottleneck is ingest CPU per line: decode, normalize and the
row-to-column rebuild. The lever takes the message tree and the rows out of
the OTLP/HTTP logs path.

```mermaid
flowchart TB
  body["HTTP body"] --> enc{"Content-Encoding"}
  enc -- "identity, one slice, no charge" --> flag{"direct decode on?"}
  enc -- "gzip" --> inflate["inflate into chunks<br/>TAKE inflate charge, per chunk"]
  inflate --> flag
  flag -- "off" --> prost
  flag -- "on" --> walk

  subgraph today["Today's path"]
    prost["prost decode into a message tree"]
    prost --> relI1["RELEASE inflate charge"]
    relI1 --> proj["projection walk<br/>TAKE projection charge"]
    proj --> norm["normalize into rows"]
    norm --> adm1["stream admission"]
    adm1 --> relP1["RELEASE projection charge"]
    relP1 --> rtr1["router: charge, group rows by shard"]
  end

  subgraph direct["Direct path"]
    walk["walk the bytes once: check UTF-8,<br/>sum the projection,<br/>append cells to one piece per shard"]
    walk --> have["pieces exist<br/>RELEASE inflate charge<br/>then TAKE projection charge"]
    have --> adm2["stream admission"]
    adm2 --> relP2["RELEASE projection charge"]
    relP2 --> rtr2["router entry: charge,<br/>check the shard count"]
  end

  walk -. "bail: the walk charged, admitted and wrote nothing,<br/>the inflate charge is still held" .-> prost
  rtr1 -- "rows" --> buf["shard buffer<br/>a write of the other shape converts"]
  rtr2 -- "pieces" --> buf
```

1. **A walker builds columnar pieces.** With the flag on, the handler walks
   the protobuf bytes once, where prost decodes today. It checks UTF-8 once
   per string field, sums the label projection, and appends each cell to one
   `ColumnarLogBatch` piece per shard. The walker visits scopes in stream-id
   order, as Stage 0's best arm (D-N-sorted) did. The shard buffers the
   pieces on its columnar path, and the flush pushes them. gRPC logs stay
   on prost.
2. **Clean requests only.** The walker accepts a request only when today's
   path would store every record as sent. Otherwise it bails before any side
   effect (no charge, no admission, no write), and the handler runs today's
   prost path on the same bytes. That path stays the oracle for every
   malformed-payload 400 and every partial success from normalization. Later
   400s and 429s come from code both paths share. The walker bails on:
   - malformed or truncated wire, a wire-type mismatch, a repeated singular
     field, invalid UTF-8 in a `string` field (so prost's 400 text stays the
     answer, otlp_http.rs:433-443, `decode_logs_request`, re-pointed by the
     server wiring amendment);
   - anything normalization rejects or converts: a limit (the projected
     label total included), future skew, a missing value, a structured body;
   - array or kvlist values, a non-string body;
   - a tenant with IPCrypt rules;
   - a piece over its distinct-column cap.

   A fallback counter records each bail with its reason.
3. **Identity and gzip.** An identity body is walked as one slice. A gzip
   body is walked across its inflate chunks. Inflate, its per-chunk charge,
   the order of 413, 429 and 400, and multi-member handling do not change.
4. **Stream identity and routing use today's functions.** Stream ids come
   from `stream_attrs_bytes` and `log_stream_id_from_preimage`
   (crates/ravel-otlp/src/logs_normalize.rs:485-487), not from re-encoded
   wire bytes. The shard count comes from a read-only peek of the cached
   route view. A new router entry takes pieces already split by shard and
   the request's pending-ack permit. It checks the shard count at submit. On
   a mismatch it returns the pieces and the permit and refunds its charge,
   and the handler falls back to the row path with the same admission
   result.
5. **Charges.** `charge_projected_labels` still takes the projection charge,
   with the same total and limit, and a shed is still 429. On the direct
   path it is taken once the pieces exist. The gzip inflate charge is held
   through the walk, as through prost decode today, and released before the
   projection charge is taken, in today's order. So the budget a request
   holds is the same with the flag on and off (up to the router's charge,
   which differs since the columnar charge amendment below). A fallback after a
   shard-count mismatch, which is rare, inflates the body again.

   Stream admission runs once per request, after the walk. Rows of a stream
   the active-stream cap rejects are filtered out of the pieces and counted
   as partial success, as rows are today (logs_ingest.rs:549-553, the cap in
   `admit_streams`, and 606-608, the filter in `write_rows`; re-pointed by
   the server wiring amendment). Admission produces that partial success on
   both paths.
6. **Mixed shapes convert.** A buffer that holds one shape and receives the
   other converts the row side into a columnar batch, in both directions,
   as `merge_hand_back` (log_shard.rs:792-812) does today:
   - **Rows into a columnar buffer.** The incoming records are converted and
     appended as a batch.
   - **Pieces into a row buffer.** The buffered rows are converted to a
     batch, and the pieces follow it.

   A buffered write of the other shape is stored, not dropped.

   **Stream-attribute conflicts.** `check_stream_attrs`
   (log_shard.rs:563-577) compares only the incoming records, so it cannot
   see a conflict against the side already buffered. (See the row-side
   check clarification below.) The conversion adds a
   check of the incoming side's stream blobs against the buffered side's,
   for the same stream ids, before the merge. A conflict refuses that write
   with `StreamIdCollision`.

   A buffered write has no waiter to answer, so T3 also counts the refused
   lines by reason and logs the refusal. The loss is visible, not silent.
   The writer's directory merge at flush (crates/ravel-logseg/src/writer.rs,
   `finish`) stays as the backstop.

   A stream id is a hash of its blob, so a conflict needs a hash collision.
   The check exists so that one is refused and counted, not merged. T3 lands
   this before T5 wires the path.
7. **No persistent format changes.** The same records cut into the same
   flushes produce the same object bytes. The RSEG and RLOG layouts, the
   proto schemas, series identity, commit tokens and the object key layout
   are untouched. The differential tests of T4 and T5 pin this.
8. **The flag.** A server flag, named in T5 (working name
   `--logs-direct-decode`), selects the direct path. It is off
   by default when T5 lands. T8 turns it on by default once T6's paired
   bench meets the registered saving and the T7 cluster run has measured
   the path, flag off against flag on, on one image. T8 has done so: see
   the default-on amendment below.
9. **Expected effect.** On the bench host the saving is 2.67 µs/line for
   identity bodies, which the cluster benchmark sends, and 3.63 for gzip:
   17.7% and 20.9% of the decode-to-object stage (comment 7734732453).
   - **On the node.** If that stage is 60 to 75% of def7's 25 µs/line of
     ingest (predicted, not measured), s is about 2.7 to 3.3 µs/line.
   - **Gain.** The sustainable rate scales by (25 + K) / (25 - s + K). K is
     compaction CPU per ingested line, 10 to 27 µs: 10 to 17 inferred from
     1,700 s at 3 to 5 busy vCPU over 504M rows, and 22 to 27 from def7's
     pre-registration (comment 7722718068). That gives about 5.5 to 10.4%.
   - **Saturation.** The 126,000 to 129,500 lines/s def7a stored at 140k
     offered is its throughput while shedding, not a drop-free rate. Scaled,
     it gives about 133,000 to 143,000 lines/s.
   - **Drop-free.** The only proven drop-free point with compaction at
     defaults is 120,000 lines/s (#5126). Scaled, it gives at least about
     127,000 to 132,000. The true drop-free ceiling lies between 120k and the
     saturation figure and is not measured.

   **Zero drops at 140,000 lines/s is not expected from this lever alone.**
   T7 measures the highest drop-free rate with the flag off and on. The
   carry-over from bench thread CPU to the node's SMT vCPUs is an estimate,
   and the cluster run measures it.
10. **#5202 is in scope; an ingest-pressure throttle is not.** #5202 makes
    the idle tier of `--maintain-unit-cpu-idle-cores` admit a step only
    while the process or node shows measured idle CPU, and report on-CPU
    time beside wall time. It is task T9, in ravel-maintain only, and lands
    before the cluster run. Its flags stay off by default, so it changes
    nothing at default configuration until a later decision turns them on.
    The cluster run (T7) therefore has three arms on one image:
    - flag off, defaults;
    - direct decode on, defaults;
    - direct decode on, with `--maintain-unit-cpu-budget` and
      `--maintain-unit-cpu-idle-cores`.

    The third arm shows whether the fixed idle tier adds compaction capacity
    without drops. Before the load starts, each node's memory bandwidth is
    benchmarked, and arms are not split across unequal nodes (def7's arm b
    ran on a node about 20% slower on memory, #3853 comment 7730464584).

## Rejected alternatives

- **Keep prost and skip only the second UTF-8 check.** That check covers
  `Str` attribute cells only
  (crates/ravel-logseg/src/columnar_batch.rs:909-917). The rest stays: the
  prototype measured decode, projection, normalize, grouping and
  `try_from_rows` at 8.11 µs/line against the walker's 5.53, and the row
  drop at 0.92 (benchmarks/logs-ingest-cpu/direct-decode-x86-2026-12-07.md
  on the #4978 result branch).
- **Vendored protos with borrowed strings (ADR-3492 D3b).** It removes the
  string copies at decode only. The message tree, the rows and
  `try_from_rows` stay. It moves gRPC onto vendored types and needs a drift
  test.
- **Contiguous gzip inflate, sized from the gzip trailer.** It needs one
  charge of a declared size before one allocation. ADR-0069 charges per
  chunk, sheds mid-inflate (lines 165-169) and keeps the body as a list of
  chunks (lines 180-187). The trailer covers only the last member, and
  ADR-0084 requires multi-member bodies (lines 96-102). The prototype
  measured the chunk-crossing walker 0.02 to 0.13 µs/line slower (same
  result file), which is noise.
- **Prost over one contiguous gzip buffer.** It recovers 0.90 µs/line for
  gzip and nothing for identity (#3853 comment 7481183633). It needs the
  same ADR-0069 change.
- **An ingest-pressure throttle on compaction.** A throttle moves load and
  adds no capacity: at 140k, compaction already takes 3,572 to 3,848 s of
  each hour, so shed lines would become a growing backlog. The ingest buffer
  is also a late signal: it fills after flush encode is already starved.
- **Stop here and lower the target to 120k.** The lever is measured and
  independent of compaction scheduling. It moves the drop-free point up by
  about 6 to 10% with no change to stored bytes, and the later levers (#5202,
  the encode penalty above) stack on it.

## Consequences

- **Bails and mixed tenants cost CPU.** A tenant whose requests all bail
  (IPCrypt rules, array or kvlist values, non-string bodies) pays the walk
  and then prost. The fallback counter shows it by reason. A tenant that
  mixes rows with pieces pays a row-to-batch conversion on the shard actor
  thread.
- **Memory before the projection charge.** ADR-2708 decision 2 projects
  before normalization allocates. The direct path builds pieces during the
  walk, before that charge. The replacing bound: a request's pieces hold at
  most its wire bytes, plus 4 bytes per cell, plus the per-column overhead
  the distinct-column cap bounds. An over-limit request bails, and the prost
  path refuses it as today. That bound leaves terms out; the server wiring
  amendment below states it in full.
- **Uncharged piece overhead.** A piece's column headers and validity
  bitmaps are not in the buffered charge, which equals the row path's
  estimate by contract (ADR-0109 decision 6). The distinct-column cap bounds
  them. The columnar charge amendment below puts them in the charge. ADR-2467's sparse-shape gate applies to pieces, measured against
  today's row flush (see the sparse-shape baseline amendment below).
- **UTF-8.** The walker's check is the one check of body and severity text,
  as prost's is today. The writer's content check of `Str` cells stays.
  Stage 0 measured it at 0.24 µs/line, below the pre-registered threshold of
  1.5 (comment 7734732453). Dropping it would widen the contract of
  `RunLogBatch::new_trusted` (crates/ravel-logseg/src/run_batch.rs:208-210)
  for 1.6% of the stage.

Settled in review:

- **Charge order for gzip.** Today's order is kept: the inflate charge is
  released before the projection charge is taken. A fallback after a
  shard-count mismatch inflates the body again. This keeps the budget a
  request holds the same with the flag on and off, which T5's test asserts.
- **Identity bodies** have no inflate charge. The projection charge is taken
  once the pieces exist, as ADR-2708's amendment says.
- **K** is carried as the range 10 to 27 µs in Decision 9, not settled.
- **Typed attribute column statistics over pieces.** T3's acceptance
  includes a test that folding N pieces gives the same statistics as
  folding the one row-built batch for the same rows
  (log_shard.rs:1138-1143). T5's end-to-end comparison covers it again.
- **Owners.**
  - T3 owns ADR-2467's sparse-shape gate for pieces.
  - T5 owns the test of the bound that replaces ADR-2708 decision 2's, a
    server test: `label_charge_allocations` pins today's order.
  - T7 is the cluster run.

## Other ADRs this changes

| ADR | Decision or lines on main | What changes |
|---|---|---|
| ADR-3492 | The 2026-10-31 baseline amendment: cut (a2), lines 623-627, and cut (d), line 632. D3b, lines 189-201. D3a's projection fold, lines 177-184. | Cut (a2) is adopted for clean OTLP/HTTP requests, built by a walker over the wire bytes, and D3b's vendored protos are not built. The projection fold is taken on the direct path only; rows keep the separate projection walk. |
| ADR-2708 | Decision 2, lines 91-97 and 130-134. | On the direct logs path the projection is summed during the walk, with the same total and limit. `charge_projected_labels` takes the charge once the pieces exist and releases it before the router's charge, and the pieces built before it are bounded as Consequences states. |
| ADR-0069 | The 2026-09-07 amendment's Decision, lines 173-176. | The inflate charge is held through protobuf decode or the direct walk, whichever consumes the chunks, and released before the projection and router charges. A direct-path fallback after a shard-count mismatch inflates again. Lines 165-169 and 180-187 stand. |
| ADR-0109 | Decision 5, lines 169-187, restated at lines 448-449 and 468-470. | A buffer that holds one shape and receives the other converts its row side instead of refusing the write, and OTLP/HTTP logs can arrive as columnar pieces. All three places get the pointer. |
| ADR-0109 | Decision 7, lines 213-251. | A fourth differential leg: walker pieces against `try_from_rows` of the normalized prost request, per shard, over contiguous and chunked input. |
| ADR-2467 | The 2026-10-05 amendment: "Decisions 1 to 4 are parked" and "What would reopen decision 1", lines 333-349. | Decisions 1 to 4 stay parked for row input. The sparse-shape gate also applies to direct pieces: at the sparse shapes in that ADR's table, their peak is no higher than the row builder's. The baseline is now the row flush (sparse-shape baseline amendment below). |
| docs/ingest.md | Lines 1273-1274, 1800-1802 and 1821-1825. | Each gains the direct path: pieces reach the writer with no row buffer, the walker reads the chunk list, and the inflate charge is held through the walk. T5 lands this with the code. |

T1 lands each ADR change as a dated section in its own file, with a marker
and an inline pointer at every place named above. ADR-0069 has three
headings named "Decision", so its marker uses `amendment-supersedes` with
the retired phrase.

## Task decomposition

Stage 0 (#4978) ran first (comment 7734732453). The encode penalty of many
pieces per object (about 0.8 µs/line) is outside this epic. It gets its own
ticket once T6 measures it on the wired path.

| ID | Wave | Title | Crates | Deps | Acceptance test | Risk |
|---|---|---|---|---|---|---|
| T1 | W1 | ADR amendments | docs | this ADR accepted | `scripts/guards/check-amendment-integrity.sh` | low |
| T2 | W1 | Cell appender and `validate_structure` | ravel-logseg | Stage 0 go | `ravel_logseg::columnar_append::tests::appended_cells_equal_try_from_rows` | medium |
| T9 | W1 | #5202: idle-tier admission on measured idle CPU, on-CPU time beside wall time | ravel-maintain | this ADR accepted | `ravel_maintain::unit_cpu::tests::no_idle_permit_while_the_cpu_source_reports_the_cores_busy` | medium |
| T3 | W2 | Ingest accepts direct pieces: convert on mix with the collision check, a router entry with a held permit and a shard-count check, the view peek, the router switch | ravel-ingest | T2 | `ravel_ingest::log_shard::tests::a_mixed_buffered_write_is_converted_and_stored` | high |
| T4 | W3 | Walker, contiguous and chunked, bailing to prost | ravel-otlp | T2 | `ravel_otlp::logs_direct::tests::walked_pieces_equal_try_from_rows_of_normalized_prost` | high |
| T5 | W4 | Server wiring, flag off by default, fallback counter | ravel-server | T1, T3, T4 | `ravel_server::otlp_http::tests::logs_direct_decode_on_and_off_agree_end_to_end` | high |
| T6 | W5 | `logs_ingest_cpu --direct-decode`, paired run | ravel-bench | T5 | `logs_ingest_cpu::direct_decode_run_passes_every_check` | low |
| T7 | W6 | Cluster run, three arms on one image (Decision 10; orchestrator, not a fleet task) | none | T6, T9 | pre-registered on #5213: drops and unit walls per hour, ingest vCPU per line | n/a |
| T8 | W7 | Turn the flag on by default | ravel-server | T7 shows lower ingest vCPU per line, equal objects, and drops no higher than flag off at each tested rate | `ravel_server::config::tests::logs_direct_decode_is_on_by_default` | high |

High-risk tasks ride alone in their wave. T5's test is the reachability
test: it drives the HTTP router with identity, gzip and bailing requests,
buffered and strict, flag off and on, and compares status, body, object
keys, object bytes and budget counters.

## Amendment (2026-12-15): the row-side check clarification (#5219)

<!-- amendment-applies: sections="Decision" pointer="row-side check clarification" -->

Decision 6 says what the conversion adds, but not that it keeps today's
row-side check. On main, `check_stream_attrs` runs only when a row buffer
is flushed (log_shard.rs:473). The conversions `merge_hand_back` uses do
not call it, and `try_from_rows` keeps the first blob per stream id. So a
conversion that skipped it would merge a conflict within the rows without
an error.

The conversion therefore runs `check_stream_attrs` over the row side
before converting it, as the row flush does today. It then runs the
cross-side check decision 6 names. Either conflict refuses the write with
`StreamIdCollision`, and a buffered write's refused lines are counted and
logged. ADR-0109's direct OTLP log decode amendment says the same. T3
(#5221) implements both checks.

## Amendment (2026-12-15): the sparse-shape baseline amendment (#5221)

<!-- amendment-applies: sections="Consequences|Other ADRs this changes" pointer="sparse-shape baseline amendment" -->

ADR-2467's sparse-shape gate for pieces is measured against today's row
flush, not the row builder: production rows reach the writer as one
`try_from_rows` batch pushed with `push_columnar`, and that is the path
pieces replace. ADR-2467's row flush baseline amendment of the same date
records the change and the figures. Both arms go through a one-shard
`LogIngestRouter`: the rows buffered with `write` and flushed, against
1,024-row pieces with no distinct-column cap, each handed to
`submit_pieces`, then flushed (ravel-ingest `tests/mixed_shape_memory.rs`).

Measured 2026-12-16, after `ColumnarCellAppender::finish` began shrinking
each piece to its length (#5246), the gate holds at 20,000 rows with
K = 100 (20.1 MB against 26.5 MB) and K = 10,000 (47.6 MB against
73.2 MB), and at 200,000 rows with K = 1,000 (176.8 MB against 270.9 MB).
It misses at 20,000 rows with K = 1,000 (30.6 MB against 29.4 MB, 4.1%
above), which the test pins as a band. Before the shrink the pieces read
21.0, 33.1, 51.0 and 201.0 MB.

That run is T4's (#5222) re-run, at 1,024-row pieces and no column cap.
The walker hands one piece per shard per request, and the distinct-column
cap is T5's to pick. T5 re-runs the pieces arm at the cap it picks, and
brings the K = 1,000 shape under the row flush or records why it cannot.
The coalesced pieces amendment below records that re-run, at the walker's
500-row pieces and 1,000-column cap, and the shard buffer merge that
brings every shape that builds pieces under the row flush (at K = 10,000
the cap sends every request to the row path).

## Amendment (2026-12-16): the server wiring amendment (#5223)

<!-- amendment-applies: sections="Today's path|Decision|Consequences" pointer="server wiring amendment" -->

T5 wires the walker into `POST /v1/logs` behind `--logs-direct-decode`, off
by default (the default-on amendment below turns it on). docs/ingest.md, "Direct decode of OTLP/HTTP logs", gives the
steps and the fallbacks. This amendment records what the wiring settled.
The change moved the server code that "Today's path" and decisions 2 and 5
cite, so those citations now give its lines after this change. Every other
code reference here is still to `455bf2a76`.

**Order of effects.** Decision 5's order holds. A gzip body's inflate charge
is held through the walk and released before the projection charge is taken
(`export_logs` in services/ravel-server/src/otlp_http.rs). Then come the
projection charge on the walker's total, stream admission once over
`Walked::candidate_streams()`, the release of the projection charge, and
`submit_pieces` with the request's pending-ack permit
(`handle_export_logs_walked` in logs_ingest.rs). The prelude the row path
runs before its projection charge comes first on the direct path too, before
the projection charge: the clock floor, the idempotency key, the recovery
manifest, the provisioning record and the marker lookup. On a shard-count
mismatch the row path reuses that admission result rather than admitting the
streams again. A gzip body is inflated again for it. Test
`a_shard_count_moved_before_submit_falls_back_to_the_same_objects` pins both
points. It fails when the inflate charge is held past the projection charge
(`peak_bytes`) and when the fallback admits again (the admission usage
counts each stream twice).

**The wire body.** A walked request keeps its wire body (an identity body,
or a gzip body's compressed bytes) only while a fallback may decode it
again. `handle_export_logs_walked` drops it once `submit_pieces` takes the
pieces, before the request releases its in-flight permit and waits for its
strict ack. A request written as pieces therefore holds no body while it
waits on its ack, so term 2 of docs/ingest.md's memory bound (in-flight
decode overhead, bounded by `--max-inflight-ingest-requests` times the
per-request body) still ends at enqueue with the flag on. Test
`a_request_body_is_freed_before_the_strict_ack_wait` pins this for an
identity and a gzip body. It fails when the body is held into the ack wait.
A fallback gets the body back with the permit and the admission result, and
decodes it before its row write, as the row path does.

**The column cap.** The walker builds each piece under `max_columns` =
1000, the writer's `max_dynamic_columns` (`RlogConfig::default()`, which
`flush_rlog_config` in crates/ravel-ingest/src/log_shard.rs keeps; pinned by
test `counters_count_per_reason` in services/ravel-server/src/logs_direct.rs).
The walk bails only on a piece of more than `max_columns` distinct columns
(crates/ravel-otlp/src/logs_direct.rs, `BailReason::ColumnCap`). At
K = 1,000 the cap does not engage, so the pieces arm at this cap is the arm
the sparse-shape baseline amendment above measured, and its 4.1% miss at
20,000 rows stands. This change makes no change to the piece layout that
could close it. At K = 10,000 the walk bails and the request takes the row
path. (The coalesced pieces amendment below re-measures at the walker's
500-row pieces, where the miss was larger, and closes it in the shard
buffer.)

**The memory bound, in full.** The bound under "Memory before the
projection charge" leaves out terms. Measured by logical size (the lengths
of their buffers), a request's pieces hold:

- at most the request's wire bytes, for the strings and ids they copy from
  the wire;
- fixed cells per record: `ROW_BYTES` per record (the two timestamps, the
  severity number, flags, the `severity_text` and `body` offsets, the stream
  reference, the record's residual list header, and its two id validity
  bits rounded up to two bytes);
- 4 bytes per dynamic-column cell, and `RESIDUAL_CELL_BYTES` per residual
  cell, a `(name, type)` repeated within one record;
- per piece 8 bytes, and per column `size_of::<DynColumn>()` plus 4 bytes
  plus one validity byte per 8 rows of its piece, the overhead the column
  cap bounds;
- per stream 40 bytes plus its preimage. Every preimage is charged to the
  projection, so the projection limit bounds the preimages, and a request
  past that limit bails.

Test `pieces_hold_at_most_the_documented_bound` in ravel-otlp pins this from
one record to thousands. During the walk the walker also holds one preimage
per `ScopeLogs`, each charged to the projection, and a scratch buffer as long
as the longest message that straddles a chunk boundary. Until
`ColumnarCellAppender::finish`, the piece buffers carry `Vec` growth slack
past their lengths, so their capacity is not bounded by the list above; a
small piece's capacity can be several times its length. `finish` shrinks
each piece's buffers to their lengths
(crates/ravel-logseg/src/columnar_append.rs, `batch.shrink_to_fit()`,
#5246), so the pieces that reach the projection charge carry no growth
slack.

The bound replaces ADR-2708 decision 2 for the direct path.
`label_charge_allocations` (services/ravel-server/tests) covers the direct
path with a request of 2,000 records that share one stream blob. It pins
two things below a sixteenth of the 6,328,000-byte projection: what the walk
leaves held, and what a shed on the projection charge allocates. That shed
also admits no stream. One run measured 181,680 bytes held and a 100-byte
shed. The same walk allocated and freed 7,178,821 bytes along the way,
rebuilding the stream preimage per resource.

**Counters.** Each fallback counts on
`ravel_ingest_logs_direct_decode_fallbacks_total{reason}`. The `reason`
labels are the walker's `BailReason` labels plus `shard_count_mismatch` and
`piece_filter`. `piece_filter` counts a piece that cannot be rebuilt after
the active-stream cap removes rows from it. The rows kept are a subset of a
piece the walker built, so no request is known to reach this reason. A
request written as pieces counts on
`ravel_ingest_logs_direct_decode_requests_total`. Decision 6's refused lines
render as `ravel_ingest_lines_refused_without_waiter_total{signal,reason}`.

## Amendment (2026-12-17): the coalesced pieces amendment (#5285)

<!-- amendment-applies: sections="Amendment (2026-12-15): the sparse-shape baseline amendment (#5221)|Amendment (2026-12-16): the server wiring amendment (#5223)" pointer="coalesced pieces amendment" -->

Issue #5285 re-ran ADR-2467's sparse-shape gate at the pieces the walker
hands the router: 500-row pieces, one per shard of a 2,000-line request on
4 shards, under the 1,000-column cap. A request whose piece would pass the
cap takes the row path, as the `column_cap` bail sends it. At that size
the K = 1,000 shape peaked at 35.2 MB against the row flush's 29.4 MB, a
larger miss than at 1,024-row pieces: twice as many pieces each carry
most of the 1,000 column directories and validity bitmaps. The shard
buffer now merges small pieces, and every shape that builds pieces holds;
at K = 10,000 the cap sends every request to the row path. ADR-2467's
coalesced pieces amendment has the figures and the two baselines, the row
flush in two writes and the row flush of the same requests.

**The merge.** A columnar shard buffer tracks the run of small batches at
its end, a small batch being one under 4,096 rows and under 4 MiB of
buffered estimate (`COALESCE_MARK_ROWS` and `COALESCE_MARK_BYTES` in
crates/ravel-ingest/src/log_coalesce.rs). When a pushed batch takes a run
of two or more batches to either mark, `merge_batches` replaces the run
with one batch: its rows in buffer order, streams and dynamic columns in
order of first appearance, and a column absent from an input null over that
input's rows, which is the batch `ColumnarLogBatch::append` builds. Every
buffer of the merged batch is sized from its inputs first and allocated
once at that size, and the inputs are dropped when it replaces them, so
the merge holds both copies of one run only, and a run is under twice
either mark. A row write to a columnar buffer, a conversion and a flush
start a new run. The merge is not made, and the run is left as it is,
when the merged batch would hold more column directory and validity
bitmap bytes than its inputs (pieces with disjoint columns), or would copy
more than 64 rows and cells per column instance it removes
(`COALESCE_COPY_PER_COLUMN`; pieces of few dense columns, where the copy
costs more CPU than the encode saves). It is not made either when an input
carries column dictionaries or the run names one stream with two blobs.

**What does not change.** The buffered estimate and the charges a buffer
holds are those of the writes it took, so the charge stays the row path's
estimate for the same rows (ADR-0109 decision 6; since the columnar charge
amendment below, each piece's own charge, the bytes it holds). Every write's waiter is
answered once, from the flush that stores its rows. The stored object is
byte-equal to the uncoalesced buffer's. Tests in
crates/ravel-ingest/src/log_shard.rs pin each over 12 pieces of 400 rows
that the buffer merges into one batch of 4,400 rows and one of 400:
`coalesced_pieces_store_the_uncoalesced_bytes` (the objects),
`a_coalesced_buffer_answers_every_writes_waiter` (12 waiters and a refused
row write), and `coalesced_pieces_hold_and_refund_the_row_paths_charge`
(renamed `coalesced_pieces_hold_and_refund_their_charge` by the columnar
charge amendment below; the byte budget's `in_flight_bytes` and `peak_bytes`, and the
`buffered_bytes_total` metric). `merged_batches_equal_the_appended_batches`
(proptest, crates/ravel-ingest/src/log_coalesce.rs) checks the merged batch
against `ColumnarLogBatch::append` for runs of 2 to 5 generated batches,
and `a_run_a_skip_rule_refuses_is_not_merged` checks that a run a skip rule
applies to (a dictionary, one stream with two blobs, or either size rule)
is left unmerged.

**CPU.** The ignored probe `coalesced_pieces_encode_cpu_probe` in
crates/ravel-ingest/src/log_shard.rs times a buffer's pushes plus the
writer's encode of what it holds, with and without the merge, over
20,000 rows in 500-row pieces (thread CPU, 7 interleaved reps, medians).
Measured 2026-12-17 on x86_64, AMD EPYC 7R13, release build:

| Shape | Uncoalesced | Coalesced | Batches pushed | Source |
|---|---|---|---|---|
| sparse, K = 1,000 | 14.499 µs/line | 12.949 µs/line | 40, 8 | `coalesced_pieces_encode_cpu_probe`, measured 2026-12-17, x86_64, AMD EPYC 7R13 |
| sparse, K = 100 | 6.849 µs/line | 6.600 µs/line | 40, 8 | `coalesced_pieces_encode_cpu_probe`, measured 2026-12-17, x86_64, AMD EPYC 7R13 |
| bench_corpus ingest shape | 9.749 µs/line | 9.600 µs/line | 40, 40 | `coalesced_pieces_encode_cpu_probe`, measured 2026-12-17, x86_64, AMD EPYC 7R13 |

The probe asserts the coalesced figure at or under the uncoalesced one
plus 2%, and the objects equal. The ingest shape's pieces are not merged
under the 64-cell rule, so its two arms do the same work and their
difference is noise.

## Amendment (2026-12-17): the default-on amendment (#5226)

<!-- amendment-applies: sections="Decision" pointer="default-on amendment" -->

T8 turns `--logs-direct-decode` on by default. A server started without
the flag now writes `POST /v1/logs` on the direct path, and so does every
`ravel_server::start` variant that takes no switch.
`--logs-direct-decode=false` is the way back to the row path, and the bare
flag still means on. Decision 8 set the gate: T6's paired bench meeting the
registered saving and T7 measuring the path, flag off against flag on, on
one image. Both are done. T8's task row asks for lower ingest vCPU per
line, equal objects, and drops no higher than flag off. T7 measured the
first and the third. Equal objects comes from T6's paired bench (PR 5301),
not from the cluster run, which checked stored rows against accepted lines
instead.

**Evidence.** T7 ran at 140k lines/s on one n2d-standard-8 with compaction
running:

| Figure | Flag off | Flag on | Source |
|---|---|---|---|
| Lines dropped per hour | 8.8% to 10.6% in every compaction hour | 0 in every hour | T7 readout, issue 5225 |
| Wall time of the four compaction units of a full ingest hour | 4,095 s, at 8.13 µs/row | 3,179 s and 3,197 s, at 6.31 and 6.34 µs/row | T7 readout, issue 5225 |
| Server CPU before compaction | 3.91 vCPU | 2.76 vCPU (29.4% less) | T7 readout, issue 5225 |
| Process CPU saving per line, cluster identity shape | n/a | 25.4% | T6, PR 5301 |

Stored rows equalled accepted lines exactly on every arm, with 0
direct-path fallbacks over 1,287,309 requests and 0 record-cache declines
(T7 readout, issue 5225). Objects were byte-equal with the flag on and off
(T6, PR 5301). The sparse-shape memory gate holds since the coalesced
pieces amendment above (#5285).

Two T7 figures missed their pre-registered bands (T7 readout, issue
5225). Server CPU before compaction fell by 1.15 vCPU against a band of
0.35 to 0.90. That band was set in absolute µs/line from the bench host;
as a share of the flag-off arm the saving matches T6. Peak server RSS was
6.42 GiB with the flag on and 5.99 GiB with it off, against a 6 GiB band.
The band's 4.8 GiB baseline had no source, and the previous cluster run
peaked at 5.44 to 6.52 GiB on the same series. The flag-on arm's RSS was
still rising when its five-hour hold ended, so the run does not show
where it levels off.

**Tests.** `ravel_server::config::tests::logs_direct_decode_is_on_by_default`
is T8's acceptance test. `bare_logs_direct_decode_flag_is_on` and
`logs_direct_decode_false_turns_it_off` pin the two explicit forms.
`http_export_round_trips_to_a_durable_rlog_object`
(services/ravel-server/tests/log_ingest_e2e.rs) starts a server with no
switch and counts its request on
`ravel_ingest_logs_direct_decode_requests_total`, with every fallback
reason at 0. `logs_direct_decode_on_and_off_agree_end_to_end` still runs
both arms.

## Amendment (2026-12-19): the columnar charge amendment (ADR-5200, #5347)

<!-- amendment-applies: sections="Decision|Consequences|Amendment (2026-12-17): the coalesced pieces amendment (#5285)" pointer="columnar charge amendment" -->

ADR-5200 decision 1 charges a columnar piece the bytes its buffers hold,
`est_columnar_bytes` (crates/ravel-ingest/src/log_shard.rs, which states
every term), in place of the row path's `est_record_bytes` for the same
records that ADR-0109 decision 6 required. This amends three places here:

- **Decision 5.** The projection and inflate charges are still the same
  with the flag on and off. The router's charge is not: a direct write is
  charged the bytes its pieces hold, a row write `est_record_bytes`.
- **Consequences, uncharged piece overhead.** A piece's column headers and
  validity bitmaps are now in its charge.
- **The coalesced pieces amendment.** A buffer's estimate and charges are
  still those of the writes it took, each piece's own charge. A merged
  batch holds no more than its pieces did, by exactly the per-batch terms
  the merge keeps once (`per_batch_bytes` in
  crates/ravel-ingest/src/log_coalesce.rs's tests). The test
  `coalesced_pieces_hold_and_refund_the_row_paths_charge` is renamed
  `coalesced_pieces_hold_and_refund_their_charge` and pins the pieces'
  charges.

The router charges a pieces write the sum of `est_columnar_bytes` over its
pieces and a columnar write it partitions itself the same sum over the
shard parts, each the figure the shard buffer adds to its `est_bytes`
(test `a_columnar_write_charges_what_its_shard_buffers_register` in
crates/ravel-ingest/src/log_router.rs). The stored objects do not change:
the size trigger reads the object estimate, which still equals the row
path's.
