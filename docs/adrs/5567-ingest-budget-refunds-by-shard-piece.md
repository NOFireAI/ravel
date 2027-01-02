# ADR-5567: The ingest byte budget refunds by shard piece, a logs shard gets 16 flush permits, and a store stall has stated bounds

Status: Proposed (2026-12-30). Issue #5567, part of epic #5329. The number is
the issue number. It changes no persistent format, no object key, no commit
protocol and no rule of the PUT retry loops. When its defaults move it adds
amendments to ADR-0069, ADR-2614, ADR-2708, ADR-3718, ADR-4314 and ADR-5361,
listed under "Changes to other ADRs" with the one to ADR-1692 that has landed.
Amends: ADR-1692 (decisions 3, 5 and 6, and Consequences)

The measurements and most line citations are from before PR #5678 (issue
#5664). Until that change a flush gave up after five store calls. It now
retries a retryable store error of its two PUT calls until its deadline: one
hour after its permit was granted, cut at one hour after the end of its
ingest hour. Every statement here about a flush that meets a failing store is
for the code after that change. Lines are cited at `7a5f7367a`, before it, and
can have moved since in any file. Most have in the server's `config.rs`,
`metrics.rs` and `lib.rs`, in the operator's `crd.rs`, in the shard files and
in `docs/ingest.md`. Read a citation at that commit.

**Owner decisions.** The text below cites them by number. Rulings are in the
comments of 2026-12-30 on issue #5567 (8205447380, corrected by 8234207934).

| # | Question | State |
|---|---|---|
| 1 | Count only rows that are not stored, although a crash in a partial fault can then lose up to the whole ceiling | ruled: yes, for logs, behind a hidden flag |
| 2 | 16 or 8 flush permits as the logs default | open; needs cells FF, M and K |
| 3 | Keep the ceiling at 512 MiB | ruled: yes |
| 4 | When issue #5567 closes | ruled: when the new counting is the default for logs and the measured sentence is in the documents |
| 5 | Keep the name `ravel_ingest_buffer_bytes` | ruled: yes |
| 6 | Whether metrics and spans move too | ruled: not in this ADR |
| 7 | What a deployment with fewer than 16 logs permits gets: the refund by request until cell SS has run (option A, recommended), the refund by piece without waiting for the cell on servers that do not serve OTAP (B) or on every server (C), or the refund by request for good (D) | open; needs cell SS |

Marks in every table. **measured 2026-12-27** is a figure from run R2,
sub-batch ssd 1 (issue #5329, comment 8118715794), recomputed from the five
servers' logs and raw metric samples. **predicted** names a model or
arithmetic; of these, only fixture figures have been checked against a
build. The last entry of "Not established" names the settings of the
fixtures that have not been.
**predicted: chosen** is a threshold that was picked, with no measurement and
no model behind it. **rebuilt** is a figure computed from the logs for a
moment between two scrapes, which no sample shows. Where a model gives a
figure for a set of runs, the figure is the median and the brackets are the
lowest and the highest, unless the cell says otherwise. For cells N1 to N4
the figures are from 400 seeds, or from 100 for the 180 s steps, and the
middle figure is the 201st of 400 sorted values, or the 51st of 100. A path
with a line is code or a document at commit `7a5f7367a`.

Which figures can be computed again. The five servers' logs are kept, and
so are the query results of the event under `out/ssd1/event-1055/`,
`readout.md` and `metrics.txt` of the run. The raw metric export of the run
and the first pass's parse of C's log are lost. The scripts named in this ADR
are in the evidence notes, two comments on issue #5567. Every figure is in
one of three groups, and a Source cell that says "measured 2026-12-27" and
nothing more is in the group this list gives its figure:

- **With a script and a command.** Every figure marked predicted that names
  a model. From the logs, by a second parse (`parse.py`, `an1.py`, `an2.py`
  in the notes): the retries inside the store client (216, 52, 204, 50) and
  the highest retry number, 12.46 flushes a second and the 0.321 s window,
  the object sizes (0.78 MB, the 11 objects over 1.2 MB, 2.85 MB), the
  shares measured on C, the 6 and 2 flushes of D and E with two failed
  requests, the flushes open at once in quiet running, a second rebuild
  of the gauge's peaks and quiet level, and the commit times of arm A's
  stall at 12:16Z (`armA.py`).
- **First pass, inputs lost.** Computed once, by a script or from samples
  that no longer exist. No posted script gives them, and those that came
  from the metric export cannot be computed again at all:
  649.8 charged bytes a line and 90.97 MB/s; the mean gauge of 44.5 MB and
  the quiet level by shard of 36.5 MB; 12 s at the ceiling, 5.3 s and
  34,000 lines; 566,288; 3.50 GB, 2.11 GB, 2.66 GB and 951.9 wire bytes a
  line; the backlog of 1,020,000 lines; the gauge against the rebuild at
  the scrapes; the peaks of the rebuilt gauge and the 2.4 to 2.7; the mean
  time a line stayed charged; the 204 to 241 MB; arm A's 400 and 133 MB and
  its 124 deferred triggers; the 47 requests and the 35.4 percent; the
  compaction and slow-PUT counts of "Rejected alternatives" and of the
  prober; and both replays of C's own fault. A row that rests on one of
  them says so in its Source cell where the figure carries a decision.
  Every figure derived from 90.97 MB/s or from 36.5 MB (the seconds of
  input, the 7.30 MB window, 5.4 to 5.5 s, 22.0 s, cell S's 218 MB)
  inherits this. The second rebuild reads a quiet level of 43 to 45 MB by
  request and 33 to 34 MB by shard, so 36.5 MB may be 3 MB high; cell A's
  band of 28 to 42 MB covers both.
- **Taken from the event's query results.** 729 refused requests, 578,288
  dropped lines, the largest scrapes (227, 313 and 348 MB), the deferred
  triggers from 10:52Z to 10:59Z (0, 48, 503, 0, 56) and the cores the
  server pods used. They were read in the kept files and not queried again.

The premise of decision 1 does not rest on the second group. It rests on
the code (`crates/ravel-ingest/src/budget.rs:17-30`,
`crates/ravel-ingest/src/log_router.rs:1292-1296`, `:1352`), which test A2t
checks on the code as it is before task 3 starts.

## Context

### What the client and the operator saw

On 2026-12-27 from 10:55:19Z to 10:55:37Z object storage (GCS) answered 500,
503 and 504 to five servers. Each ingested 140,000 log lines/s into its own
bucket with default settings. A failed request was open for about 5 s before
its answer came, and the store client then sent it again. Four servers refused
nothing. Server C refused 729 requests, and its client dropped 578,288 lines,
4.1 s of input.

| What was seen on C | Value | Source |
|---|---|---|
| Requests refused, all by the byte budget | 729, answered 429 with `Retry-After: 1` (the issue text says 503) | measured 2026-12-27; `services/ravel-server/src/ingest_admission.rs:978` |
| Time at the ceiling, and time with almost no admission | 12 s, of which 5.3 s admitted 34,000 lines | measured 2026-12-27; first pass, inputs lost |
| Lines dropped by the client | 578,288; 566,288 of them before the server had room again | measured 2026-12-27; the 566,288 is first pass, inputs lost |
| Bodies read in full and then refused | 729, about 1.39 GB of wire bytes in the 20 s from 10:55:20Z. 3.50 GB arrived in that time and 2.11 GB of it was the 1,111 admitted requests. A normal 20 s carries 2.66 GB, so the server read 0.84 GB more than normal while it admitted 289 fewer requests | measured 2026-12-27; first pass, inputs lost |
| Store errors that ingest's own retry loop saw | 0 on every server: in the logs of the whole run no store call went past its third retry of ten inside the store client, and no PUT ended in an error line | measured 2026-12-27 |
| Retries inside the store client | 216 on the five servers in the minute 10:55Z, 52 of them on C; 204 and 50 inside the 18 s of the fault | measured 2026-12-27 |
| Largest buffer a scrape showed (one sample every 20 s) | 227 MB, while the 537 MB ceiling was reached between scrapes | measured 2026-12-27 |
| Series that showed one request open inside a store call | none: `ravel_store_latency_seconds` times a whole call, retries included | `services/ravel-server/src/metrics.rs:1294` |

The operator had one signal, the refusals, and nothing that said why.

### Why C refused: a request's charge is held until its last shard has flushed

The byte budget (`--max-ingest-buffer-bytes`, 512 MiB) takes one charge for a
request. The request's rows go to all four shards. The router clones the one
guard into every shard message, each shard buffer keeps its clone until its
flush ends, and the refund fires when the last clone drops
(`crates/ravel-ingest/src/budget.rs:17-30`,
`crates/ravel-ingest/src/log_router.rs:1292-1296` and `:1352`,
`crates/ravel-ingest/src/log_shard.rs:1642`). A flush that hangs on one shard
therefore keeps charged the rows of the same requests that the other three
shards have already stored.

| Figure | Value | Source |
|---|---|---|
| Charged bytes a line, and a second | 649.8 B, 90.97 MB/s | measured 2026-12-27; first pass, inputs lost |
| Input the 512 MiB budget holds | 5.90 s, 826,000 lines | predicted: arithmetic, 536.9 MB / 90.97 MB/s |
| Gauge against a rebuild from the logs, refund by request: C, D, E at one scrape each | 227.4 / 230.7, 313.2 / 317.0, 348.3 / 367.2 MB | measured 2026-12-27; first pass, inputs lost |
| The same rebuild with a refund by shard | 114.4, 127.5, 119.0 MB | measured 2026-12-27; first pass, inputs lost |
| Peak of the rebuilt gauge by request, then by shard: A, B, D, E | 325 / 138, 393 / 148, 437 / 179, 475 / 181 MB. A second rebuild from the logs, with its own parse, gives 346 / 144, 397 / 147, 448 / 177, 496 / 186 MB | measured 2026-12-27; first pass, inputs lost. The second rebuild has a script (`rebuild.py` in the evidence notes); it assumes a steady input and a seal 0.21 s before the commit |
| Mean time a line admitted in the fault stayed charged on C, over a 72 s window | 8.03 s by request, 3.60 s by shard | measured 2026-12-27; first pass, inputs lost |
| The same on D and E | 3.45 and 3.69 s by request, 1.33 and 1.43 s by shard | measured 2026-12-27; first pass, inputs lost |
| Rows not yet stored on their own shard while C admitted almost nothing at 537 MB | 204 to 241 MB | measured 2026-12-27; first pass, inputs lost |
| One shard that completed no upload for 5.5 s, no store error (arm A, 12:16Z) | 400 MB charged at 12:16:35.7Z, 0.75 of the ceiling; 133 MB by shard. No scrape fell in the stall: the next one read 114.4 MB. Input stopped reaching all four shards about 4 s into the stall, with no refusal (the paragraph below) | rebuilt from the logs of the run of 2026-12-27 (measured 2026-12-27 for the 114.4 MB); first pass, inputs lost. The second rebuild does not check it: it assumes a steady input, and admission stopped for 1.5 s in this stall |

The rebuild uses the flush times in the logs, 649.8 bytes a line and the
code's rule. It fits no constant to the gauge. The rule was read at
`7a5f7367a` and at `f06826352`, the image that ran. More than half of what
the budget held on C while it refused was already stored.

Arm A's stall is the only measurement of one stalled shard, and it did not
run as the arithmetic for that shape says. From the logs, with a script
(`armA.py` in the evidence notes): shard 2 published no commit from
12:16:30.359Z to 12:16:35.836Z, 5.48 s. Shards 0, 1 and 3 published their
last commits before the gap at 12:16:34.534Z, 34.571Z and 34.002Z and their
next at 36.248Z, 36.499Z and 35.808Z, gaps of 1.7 to 1.9 s where a shard
commits about three times a second. By 12:16:36.7Z those three shards had
committed 0.6 to 1.3 s of their own input for 2.1 to 2.7 s of wall time,
and by 12:16:38.0Z they had caught up (`armA2.py`; the review that found
this counted 0.3 to 1.0 s). So for 1.2 to 1.5 s little or no input reached
any of the four shards, from about 4 s into the stall, while only shard 2
was stalled. The log has no line for an admitted request, so the stop is
read from the commits. The server refused nothing (taken: first pass). When the stall ended shard 2 published the 7
flushes of the tenant's share and then two grown objects of 2.84 and
2.02 MB, about 4.2 s of its input for 5.5 s of stall. With admission
continuing, the request rule would have charged about 530 MB by
12:16:35.7Z (44.5 MB and 5.34 s at 90.97 MB/s); 400 MB was charged.

What stopped the input is likely a stalled shard actor and not a held PUT.
Read in the code: the wait for a
flush permit is in the spawned flush task and not on the shard actor
(`crates/ravel-ingest/src/log_shard.rs:3955-3968`, `:4036`), and on the
write path the actor awaits no store call (`:2858-2892` reads the store
only in a drain), so a shard at its share keeps reading its mailbox. The
router awaits a send into each shard's mailbox of 256 messages
(`crates/ravel-ingest/src/log_router.rs:319`, `:1355`,
`crates/ravel-ingest/src/config.rs:933`), one message for each shard piece
of a request, and such a send waits only while a mailbox is full. The
writer sent 70 requests a second (140,000 lines/s at 2,000 lines a request)
from 32 workers. A mailbox that is not read fills in 256 / 70 = 3.7 s, and
all 32 workers are blocked in a send at 288 / 70 = 4.1 s. The stop's time
(3.6 to 4.2 s), the gauge (44.5 MB and 256 to 288 requests of 1.30 MB are
377 to 419 MB, against 400) and shard 2's input after the stall (4.2 s,
where 288 messages are 4.1 s) all match a mailbox of 256 that was not
read. What blocked the actor has not been found, and nothing that was read
makes an actor stop. How long an actor takes to merge a request into a
deferred buffer that keeps growing was not measured. So every figure of this ADR for what one shard with
held PUTs does to the buffer (5.4 s and 22.0 s to the first refusal, cell
S, leg M3) is arithmetic that assumes admission continues, and each says so. Two measurements come before
any of them is used: the "today" run of fixture T1 in task 2, which drives
the real router and records the longest time a submit took, and cell S.

### The flush slots: a contributor

A tenant may hold `max(1, 8 - 1)` of a shard's flush permits, and the share
is tested before the queue cap, so a lone tenant has 28 store calls open in
the process and not 32 (`crates/ravel-ingest/src/log_shard.rs:3368-3389`). A
shard at its share defers its triggers. The buffer keeps merging rows, its
object grows toward four times the target, and the encode takes longer
(#3645). A buffer past its memory or object backstop is spawned past the
share and then waits on the tenant's own permit
(`crates/ravel-ingest/src/flush_share.rs:106-116`), so more than 28 flushes
can be spawned while 28 calls are open.

| Figure | Value | Source |
|---|---|---|
| Charge of one standard flush window | 7.30 MB, 0.321 s of one shard's input | measured 2026-12-27: 12.46 flushes a second from the logs, with a script; the 7.30 MB is 90.97 MB/s over that rate |
| Share of the ceiling that 7 windows a shard can use, counted by shard | 204 MB, 38 percent | predicted: arithmetic, 7 x 4 x 7.30 MB |
| Share that 15 windows a shard can use | 438 MB, 82 percent | predicted: arithmetic, 15 x 4 x 7.30 MB |
| Windows a shard at which the ceiling binds, open buffers left out | 18.4 | predicted: arithmetic, 536.9 MB / (4 x 7.30 MB) |
| Deferred triggers on A, B, C, D, E from 10:52Z to 10:59Z | 0, 48, 503, 0, 56. A deferred 124 more in its stall at 12:16Z | measured 2026-12-27 |
| Objects over 1.2 MB on C | 11, the largest 2.85 MB | measured 2026-12-27 |

### What a crash loses today

A buffered write is acknowledged before it is stored (ADR-5361, ADR-5479).
The rows at risk are the rows whose commit record is not published. In a
stall only the byte ceiling bounds them: the 2 s flush delay bounds when a
flush is triggered, the pending-ack budget is for strict writes, and the
deferral cap is 3,559.8 s (`crates/ravel-ingest/src/config.rs:1162-1168`).
The row of `spec.gateway.maxIngestBufferBytes` in `docs/guides/kubernetes.md`
states the ceiling as that bound; `docs/ingest.md` and
`docs/consistency-model.md` do not. Because of the refund rule the gauge
reads more than the rows at risk.

### What is not known

- Why C's requests hung about three times as often as the other servers'.
  Its scrubber was reading at that moment and no other server's was.
- Whether a second request for the same key, sent while the first is open,
  escapes what holds the first. No two requests for one key were open at
  once in the run.
- Resident bytes for a charged byte on logs. For metrics the documented
  figure is 69.3 MB resident for 38.4 MB charged (`docs/ingest.md:2095`).
- What a new upload on C would have met in its worst seconds. From
  10:55:28Z to 10:55:35Z the logs show 47 requests with a known start, 0 to
  14 a second, most of them retries of flushes that were already stuck.

## Decision

The ingest buffer is one reserve with two faces. It is how long a store
stall is ridden without a refusal, and it is what a crash during that stall
loses. This ADR builds a refund by shard piece for all three signals and
turns it on for logs, so that the gauge counts log rows that are not stored.
It lets a logs shard keep more uploads open, states the bounds, and makes
the state visible. It leaves the ceiling and the PUT path as they are, it
leaves the refund rule of metrics and spans as it is, and it names what is
measured before each default moves. The "After" column below is for a server
that ingests logs with both logs defaults moved.

| Bound, at 140,000 lines/s | Today | After | Source |
|---|---|---|---|
| Most that a crash loses, in charged bytes | 512 MiB, part of it rows already stored | 512 MiB of rows not stored | `crates/ravel-ingest/src/budget.rs:137` |
| Most that a crash loses, in input time, full outage | 5.9 s | 5.9 s | predicted: arithmetic, 536.9 MB / 90.97 MB/s |
| The same when C refused | 2.2 to 2.6 s | up to 5.9 s | predicted: arithmetic on 204 to 241 MB, measured 2026-12-27; first pass, inputs lost |
| Full outage (every upload hangs) ridden with no refusal by the byte budget | 5.4 s. At 8 permits the flush-backlog hold can act before the budget: it makes a request wait up to 1 s and then refuses it. Measured 2026-12-30: first refusal by the hold 6 s into the cut, with the buffer at 93 and 83 percent, in one run of each of two faults. In an earlier cut with no answer writes hung at 35 percent with no refusal (issue #5817) | 5.4 to 5.5 s | predicted: arithmetic, (536.9 MB less the quiet level) / 90.97 MB/s. The 6 s: measured 2026-12-30 at about 150,000 lines/s, comment 8236099751 on issue #5567. The earlier estimate for the hold was 4.8 s, no model run: 2.25 s to fill the share and two backstop rounds of 1.28 s, after which the fixture model has 28 flushes holding a permit and 8 backstop flushes, 36 against the hold's limit of 32 |
| One shard that completes nothing: time to the first refusal, if admission continues while the shard is stalled | 5.4 s | 22.0 s | predicted: arithmetic, a quarter of the input rate. Not measured: in the one stall of this shape (arm A) admission stopped about 4 s in with no refusal, at 0.75 of the ceiling. Fixture T1's "today" run and cell S measure which of the two happens |
| A request that arrives at a full buffer | refused after its body is read: 429 on HTTP, `RESOURCE_EXHAUSTED` on OTLP gRPC and OTAP. A gzip body can be refused part way through its inflate | the same | `services/ravel-server/src/ingest_admission.rs:978`, `services/ravel-server/src/otap_grpc.rs:353-361`, `services/ravel-server/src/ingest_decode.rs:320-342` |

The byte bound is enforced. The time figures follow from it and from the
rate, and are exported (decision 4). No refusal by age is added.

```mermaid
flowchart TD
    A["request decoded"] --> D{"one try_charge<br/>for the whole request"}
    D -- "does not fit" --> R["refused: 429 with Retry-After 1,<br/>RESOURCE_EXHAUSTED on gRPC and OTAP;<br/>nothing buffered"]
    D -- fits --> S["split the charge:<br/>one guard for each shard piece,<br/>that shard's own bytes"]
    S --> P0["shard 0 buffer"] --> F0["flush: encode, data PUT, commit PUT"] --> X0["refund shard 0's part"]
    S --> P1["shard 1 buffer"] --> F1["flush whose PUT hangs"] -.-> H1["shard 1's part stays charged,<br/>and only that part"]
    S --> P2["shards 2 and 3"] --> F2["their flushes"] --> X2["refund each part when its<br/>own commit record is published"]
```

### 1. The charge is refunded for each shard piece when that piece's flush ends

Admission stays one atomic check for the whole request. After it, the charge
is split into one guard for each shard message, and each guard is refunded
where the shared guard is dropped today: when that shard's flush has
published its commit record, or has failed, been refused or been abandoned,
or its task is dropped.

- **`crates/ravel-ingest/src/budget.rs`.** New
  `IngestByteCharge::split(self, weights: &[u64]) -> Vec<IngestByteCharge>`.
  It returns one guard for each weight and does not touch the gauge. With
  `n` weights and `total` their sum in 128-bit arithmetic: part `i` for
  `i < n - 1` is `bytes * weights[i] / total` rounded down, or 0 when
  `total` is 0; the last part is `bytes` less the sum of the others. So the
  parts add up to `bytes` exactly in every build, weights that sum to zero
  put all bytes on the last part, and weights that add up to `bytes` give
  each part its weight. With no weights the guard is dropped and refunds.
  The consumed guard sets its own amount to 0 before it drops, so its `Drop`
  refunds nothing. The module header "Charge / refund ownership" is
  rewritten.
- **The five charge sites** keep their one `try_charge` and then, when
  their router's rule is `ShardPiece`, call `split` with one weight for each
  shard. The three logs sites already have an estimate for each shard piece.
  The metrics and span routers compute one total before they route
  (`crates/ravel-ingest/src/router.rs:999-1008`,
  `crates/ravel-ingest/src/span_router.rs:625-628`), so the sum for each
  shard is new code there. The sites and their weights:
  `LogIngestRouter::submit` (`log_router.rs:677-681`, `:739`; the sum of
  `est_record_bytes` of the records routed to the shard),
  `submit_columnar_partitioned` (`:1142-1153`, `:1178`; `est_columnar_bytes`
  of the piece), `submit_pieces` (`:1292-1296`, `:1352`; the same),
  `IngestRouter::submit_points` (`crates/ravel-ingest/src/router.rs:1009-1013`,
  `:1128`; `est_charge_bytes` of the shard's points plus `est_bytes` of its
  exemplars) and the span router
  (`crates/ravel-ingest/src/span_router.rs:629-633`, `:714`;
  `est_span_bytes`). A weight sum saturates, as the charge sum does.
- **A charge the caller brought** (`held` in `submit_columnar_partitioned`,
  the bulk loader's path) is split in the same place by `est_columnar_bytes`
  of each piece. `charge_waiting` and `resize_waiting` do not change.
- **Message types, shard actors and flush tasks do not change.** A message
  keeps `charge: Option<Arc<IngestByteCharge>>`; it now carries
  `Arc::new(part)`. A buffer keeps the guards it was given and the flush
  drops them at its terminal outcome (`log_shard.rs:1642`).
- **A return between the charge and the last send** drops the parts not yet
  handed to a shard, as it drops the clones today. A part already sent stays
  with its shard.
- **Hand-back does not change.** When the shard count changes, a buffer's
  rows move to other shards with a clone of every guard
  (`log_shard.rs:2803`). After the split those are clones of parts. Their
  bytes stay charged until the last target has flushed, which is more than
  the rows at risk and not less.
- **A switch, resolved for each router.** `IngestConfig::budget_refund` has
  the values `Request` and `ShardPiece`. `Request` clones as today. A hidden
  flag `--ingest-budget-refund request|piece` (`RAVEL_INGEST_BUDGET_REFUND`)
  sets all three routers when it is given, and an optional operator field
  `spec.gateway.ingestBudgetRefund` renders the flag when set. With the flag
  unset the rule is resolved for each router. Until task 10 that is `Request`
  on all three. From task 10 the logs router resolves `ShardPiece` when two
  things hold, and `Request` when either does not. Its permits resolve to
  16 or more. And `--ingest-hold-queued-flushes` does not lower the hold's
  bound for logs: the flag is unset, or its value is at least the bound the
  logs router has without it, `--shards` x the router's queue cap, which
  at 16 permits is max(`--max-queued-flushes`, 16) (64 at four shards with
  that flag at its default of 8), or the hold is off
  (`--ingest-hold-max-wait 0`). That flag replaces every router's bound
  (`services/ravel-server/src/ingest_hold.rs:277-288`,
  `services/ravel-server/src/config.rs:4716-4731`), so a deployment that
  set it to 32 would otherwise run the refund by piece at 16 permits
  against a bound of 32, which "Rejected alternatives" rejects. The metrics
  and span routers resolve `Request` (decision 3 gives both reasons). 16 is
  the count that was replayed and that the gates measure; 9 to 15 were not
  modelled. Task 10x lowers the permit threshold, and only after cell SS
  and the owner's ruling 7 (decision 3, "The exception"). It keeps the
  second condition as it is written: at 8 permits and four shards an
  override of 32 or more resolves `ShardPiece`, which is the bound cell SS
  measures, and an override under 32 keeps `Request`. A start writes
  one WARN in two cases. The flag forces `piece` on a router with fewer
  than 16 permits or with a hold override under `--shards` x its queue
  cap: the line names the flush-backlog hold. Or the logs permits were set
  to 16 or more by flag and the hold override is under `--shards` x the
  queue cap: the line names both numbers and says that the logs router keeps the refund by request
  until the override is raised or dropped. A default of 16 beside such an
  override cannot occur: decision 2 resolves 8 permits under the same
  threshold. The twin tests, the drill's
  comparison on one image and a rollback without another image need the
  switch.
- **The switch is not removed by this ADR.** `Request` stays the resolved
  rule of the metrics and span routers, and of a logs router under 16
  permits unless task 10x lands, so the config value, its code path and the twin tests stay. The
  hidden flag stays with them: it is the rollback for logs. The first change
  that can remove it is the follow-up that moves metrics and spans, and it
  has to do it in two steps. `spec.image` is the user's to set apart from
  the operator's version (`services/ravel-operator/src/crd.rs:38`),
  `docs/guides/kubernetes.md` states no supported skew between the two (it
  says only that the operator does not check the image's version, `:58-61`),
  and a server exits on a flag it does not know
  (`services/ravel-server/src/main.rs:53`). An operator that still renders
  the flag would put the gateway pods of a server without it into a restart
  loop, and the clusters hit would be the ones that used the rollback. So
  step one, no sooner than one full release after the one that shipped task
  10: the server keeps the flag parsed and hidden, ignores its value, and
  writes one WARN at startup when `request` was asked; the operator stops
  rendering the flag and keeps the field in the schema as accepted and
  ignored; a test starts that server with the flag present. Step two, a
  server that no longer parses the flag, names the first operator release
  that does not render it, which is the oldest one that can run that server.
  Task 8 writes this rule in `docs/guides/kubernetes.md`.
- Under `--max-ingest-buffer-bytes 0` nothing is refused and the gauge still
  tracks, part by part.

For a router on `ShardPiece`, `ravel_ingest_buffer_bytes` then reads the
charge of rows that are in a shard buffer or in a flush that has not ended.
The gauge is one sum over the three routers and the request-side charges it
carries today (`docs/ingest.md:1936-1991`), so on a server that also ingests
metrics or spans their part still counts by request. Decision 4 lists what
is inside the gauge that is not a row at risk.

```mermaid
sequenceDiagram
    participant R as Router
    participant B as Byte budget
    participant S0 as Shard 0, upload hangs
    participant S13 as Shards 1 to 3
    R->>B: try_charge(1.30 MB), one check
    R->>S0: piece and its guard, 0.32 MB
    R->>S13: three pieces and their guards, 0.97 MB
    S13->>B: commits published at about 0.5 s, refund 0.97 MB (today: nothing)
    Note over S0: data PUT open 5 s, then sent again by the store client
    S0->>B: commit published at about 5.3 s, refund 0.32 MB (today: 1.30 MB)
```

### 2. A logs shard has 16 flush permits by default

With decision 1 a shard's unfinished windows hold only their own rows, and
the 7 slots a tenant has on a shard become the next limit: they can use 38
percent of the ceiling before triggers are deferred, and 15 can use 82
percent. Past about 18 a shard the byte ceiling binds first.

- `--max-inflight-flushes` becomes optional
  (`services/ravel-server/src/config.rs:3901`). Unset, the metrics and span
  routers get 8 permits a shard, as today. Set, the value applies to all
  three routers, as today.
- A new optional flag `--max-inflight-flushes-logs`
  (`RAVEL_MAX_INFLIGHT_FLUSHES_LOGS`) sets the logs router alone. The logs
  permits are, in this order: that flag; else `--max-inflight-flushes` when
  set; else the default. The default is 16. It is 8 when
  `--store-scheduling` is on, and 8 when the hold is on and
  `--ingest-hold-queued-flushes` is set below `--shards` x
  max(`--max-queued-flushes`, 16), the bound logs would have at 16 permits
  (64 at four shards unless `--max-queued-flushes` is above 16). That is
  the one threshold, and the same as decision 1's.
  The `--store-scheduling` case keeps ingest's open store calls at today's
  count against the 64 foreground permits that queries share
  (`services/ravel-server/src/config.rs:5296`). The override case keeps a
  deployment that chose its own hold bound on the permits that bound was
  chosen for. With fewer than 16 logs permits the logs router's refund rule
  resolves `Request` (decision 1). So three kinds of deployment keep
  today's behaviour in both respects, and with it the cause this issue was
  opened for: one with `--store-scheduling` on, one that pins
  `--max-inflight-flushes` or `spec.gateway.maxInflightFlushes` under 16,
  and one that set `--ingest-hold-queued-flushes` below that threshold.
  The last is a hand-started server only: the Ravel operator renders no
  such flag. `docs/ingest.md` tells it to raise or drop the override. Cell
  SS and the owner's ruling 7 decide whether task 10x changes the first
  two.
- The queue cap of a router is `--max-queued-flushes` or that router's
  permits, whichever is larger. The existing warning is written only when a
  flag the operator set caused the raise, not for the derived logs default.
- The figures of this decision are for `--shards 4`. A window is cut by
  size, so with another shard count the open calls, the hold's limit, the
  encode-side memory and the share of the ceiling that the windows can use
  all scale with it: at two shards 15 windows a shard use 219 MB, 41 percent
  of the ceiling. The default applies on every backend, which is the
  owner's to accept (owner decision 2). Run R2 and the
  drill are on GCS, so what S3 and Azure answer to 60 open PUTs of this
  size is read by no cell here.
- `--max-inflight-flushes-per-tenant` unset resolves to `max(1, N - 1)` for
  each router: 15 for logs, 7 for metrics and spans. Set, it applies to all
  three routers, and `Cli::validate` rejects a share above the smallest
  permit count of the three, naming the router. It is rejected and not
  clamped, as `IngestConfig` rejects a share above its permits today
  (`crates/ravel-ingest/src/config.rs:1062-1069`). So a share of 9 to 15
  needs `--max-inflight-flushes` set to at least that value.
- `Cli::resolve_flush_concurrency`
  (`services/ravel-server/src/config.rs:9999`) returns one `FlushConcurrency`
  for logs and one for the other two signals, with the source of the logs
  value (`flag-logs`, `flag`, `default`, `default-store-scheduling`,
  `default-hold-override`).
  `log_ingest_config` takes the logs pair
  (`services/ravel-server/src/lib.rs:2300`), and
  `ingest_hold_sample_source` takes each router's own queue cap in place of
  one value for all (`services/ravel-server/src/lib.rs:1563-1572`). With
  `--ingest-hold-queued-flushes` unset, the flush-backlog hold's bound for
  logs is then 4 shards x 16 = 64 at the default shard count, where
  ADR-3718 states 32, and 32 on the two-shard node ADR-3718 traced, where
  it states 16. With the flag set, the bound of every router is the flag's
  value and does not move (`docs/ingest.md:103-104`); the resolution rules
  above then keep logs at 8 permits and the refund by request unless the
  value is at least the threshold above. ADR-3718 set that bound from
  traces taken at a queue cap of 8 a shard: healthy nodes held 6 to 14
  queued flushes, 15 to 16 at a fixed 160,000 lines/s, and collapsed nodes
  40 to 51 (`docs/adrs/3718-cpu-aware-ingest-admission.md:341-347`,
  `:496-503`). Whether a bound twice as high still separates the two states
  was not measured, so this is a change to ADR-3718 with a gate of its own
  (decision 3, gate K). The alternative, a logs bound left at shards x 8,
  is not taken. The hold engages when a router is over its bound and a
  trigger was deferred in the last second
  (`services/ravel-server/src/ingest_hold.rs:277-289`). With 16 permits the
  replay at the heavier shares (cell R2) has 50 (44 to 59) flushes open and 52 (0 to 270) deferred triggers, so a bound of 32 would have the hold
  engage in a store fault. At the shares measured on C (cell R1) it has 34 (32 to 40) open and none deferred in 20 runs. In 200 runs it has at
  most 49 open and a deferred trigger in 6 runs. Against a bound of 32 the queue is then over the bound with a deferral in 4 to 6 runs of 200, and for the 1 s a refusal needs in 2 to 3; at cell R2's shares, which are fitted, in 166 of 200.
- The startup line that lists resolved settings gains the permits and queue
  cap of logs and of the other signals, the source of each, the refund rule
  of each router, the buffer ceiling, the value of
  `--ingest-hold-queued-flushes` or `unset`, and the hold's resolved bound
  for each router.
- `IngestConfig::default()` keeps 8 and `ravel-cli load` keeps its own
  value.
- The operator's `spec.gateway.maxInflightFlushes` renders
  `--max-inflight-flushes` when set
  (`services/ravel-operator/src/reconcile.rs:1919`), so a cluster that sets
  it to 8 has today's permits on all three routers. The CRD rule that
  compares the share with 8 when the field is omitted stays as it is
  (`services/ravel-operator/src/crd.rs:2112-2114`); it is right for a server
  image of either version.

Logs only, because the measurement is a logs measurement. For metrics
ADR-2708 limits one deferred native-histogram object at about four times
the object target, 32 MiB at the defaults
(`docs/adrs/2708-due-diligence-p1-fixes.md:187-200`). By this ADR's own
arithmetic, permits x shards such objects are 1,024 MiB at 8 permits and
2,048 MiB at 16, outside any budget.

### 3. The two logs defaults move together, after the measurements below

The mechanisms of decisions 1 and 2 merge with today's behaviour as the
default: every router resolves `Request` and the logs default is 8 permits.
Task 10 then makes the logs router's rule follow its permits (`ShardPiece`
at 16 or more), and task 11 moves the logs default to 16, in the same
release. Until task 11 lands, task 10 changes behaviour only where an
operator already set 16 permits or more.

**Why together, and why the rule enforces it.** With a refund by piece at 8
permits the replay shows this:

| Replay at 512 MiB, refund by piece, 8 permits, 20 runs | First request held with 0.16, a retry with 0.23 (cell R1, the shares measured on C) | First 0.25, retry 0.35 (cell R2) | Source |
|---|---|---|---|
| Runs that refuse a request | 0 | 9 | predicted: generative replay with a synthetic fault |
| Deferred triggers | 878 (357 to 1,485) | 2,180 (1,494 to 2,677) | predicted: the same replay |
| Most flushes open at once, against the hold's limit of 32 | 29 (27 to 32); above 32 in 0 of 20 runs. In 200 runs: 32 or more in 7, above 32 in 3, at most 33 | 32 (30 to 34); above 32 in 7 runs | predicted: the same replay; the 200 runs are the same model with seeds 0 to 199 |

At the measured shares the replay has hundreds of deferred triggers and
reaches the hold's limit in 7 of 200 runs and passes it in 3, for at most
0.3 s. Those are the two conditions under which the flush-backlog hold
makes requests wait (`services/ravel-server/src/ingest_hold.rs:277-288`).
A refusal needs them for the whole `--ingest-hold-max-wait` of 1 s
(`:160-176`), and no run of the 200 has a stretch of 1 s; at cell R2's
heavier, fitted shares 8 of 200 have one. The replay has no feedback from
the hold. What a hold refusal is depends on the transport:

- On HTTP and on OTLP gRPC it is a 429 with `Retry-After: 1` or a
  `RESOURCE_EXHAUSTED`, after a wait of up to `--ingest-hold-max-wait`
  (1 s). A byte-budget refusal gets the same answer with no wait
  (`services/ravel-server/src/ingest_admission.rs:978-992`, `:1053-1065`,
  `services/ravel-server/src/otlp_grpc_logs.rs:105-109`).
- On OTAP it ends the stream, where a byte-budget refusal nacks one batch
  and keeps the stream (`services/ravel-server/src/otap_grpc.rs:205-216`,
  `:308-313`, `:355-362`). OTAP carries metrics only. It is compiled behind
  the `otap` cargo feature and served only when `--otap` is given
  (`services/ravel-server/src/lib.rs:139-140`, `:4884`,
  `services/ravel-server/src/config.rs:4327-4336`). The hold is node-wide:
  one router over its bound holds every ingest request. So a logs backlog
  ends OTAP streams only on a server that serves OTAP metrics beside logs.

Server C was logs only, and so is every drill cell. On such a server the
harm is not a closed stream. It is that a hold refusal would still be a
refused request, which the issue asks to remove. The replay has none at
the measured shares, and it was not run with the hold. On a server that serves OTAP the closed streams come on top. So the
refund by piece under 16 permits ships nowhere by default until cell SS has
measured it. The resolution rule of decision 1 enforces that for every way
of having fewer than 16 logs permits: the owner's choice,
`--store-scheduling`, a pinned flag or operator field, and a hold override
under decision 2's threshold. It enforces the same for 16 permits set by flag
beside such an override.

**Why after.** With 16 permits a store that fails every PUT gets about twice
the requests for as long as it fails (see "What a crash or a failing store
can lose"). More permits also raise ADR-2708's modelled limit on encode-side
memory, and they double the hold's limit for logs. Each of the three is a
model or an unmeasured limit until its cell has run.

**Metrics and spans do not move here.** The mechanism is built for all
three routers and the flag can turn it on for them, but their default stays
`Request`. The fixtures and the drill write logs. By the documented ratio a
full ceiling of metric points is 154 MiB over the reserve on a 4 GiB host
and 410 MiB over on a 2 GiB host (`docs/ingest.md:2095-2098`), and with a
refund by piece a partial fault reaches that state where today only a full
outage does. Their hand-back paths share no allocation across targets ("Why
it is safe"). A follow-up ADR moves them, and its gate is a fault cell and a
memory cell on a metrics generator at a stated rate. Whether they move at all
is the owner's (owner decision 6).

Gates. Each has its expected result posted on issue #5567 before the run.

| Gate | Blocks | Passes when | If it does not | Source |
|---|---|---|---|---|
| Test A2t, written in task 2 against `IngestConfig` as it is today | task 3 | the gauge reads the whole of 20 requests while the commit PUT of one of four shards is held | decision 1 is withdrawn before any of it is built: the premise is wrong on current code. Tasks 3, 4, 5, 6, 8, 10, 10x and 11 are then not built and this ADR returns for rework. Tasks 1a, 1b, 7a, 7b, 7c, 8b, 9a, 9b, 9d and 13 do not depend on this gate. The drill then runs the "today" arm of cells A, B, S, O, N1 and N4 only, and task 12 writes the sentence in its "today" form | `crates/ravel-ingest/src/log_router.rs:1352` |
| Fixtures T1, T1b, C2, C2a, C3 with their twins | tasks 10 and 11 | each passes with the lever on and fails with it switched back | the fixture is derived again before the change is judged | predicted: fixture models, table under "Task decomposition" |
| Fixtures FF1 and FF2, drill cell FF | tasks 10 and 11 | all have run; no flush is abandoned and no acknowledged row is lost in any step at either permit count; the owner has ruled on the logs default with the measured refusals and request rates | an abandoned flush or a lost row in any step stops both logs defaults, and it is a finding against the retry rule of issue #5664. If the owner keeps 8, the exception below applies | `crates/ravel-ingest/src/config.rs`, `put_retry_max_attempts` and `max_flush_lifetime`; table in "Measured first" |
| Drill cells A, S, N on one image, both refund rules | tasks 10 and 11 | the figures of "Measured first" are inside their ranges. Cell S's "today" arm has two outcomes that both count as inside (a refusal at 4.5 to 6.5 s, or admission stopped with no refusal) | the state stamp is checked, then the phase split; a miss on the "today" rows sends the model back before the change is judged | predicted: models named in "Measured first" |
| Drill cell M, logs, a `--mode all` pod with a 4 GiB memory limit | tasks 10 and 11 | with the ceiling shown full, the figure that cell M defines (the server container's working set less the bytes the ADR-1170 budget counts, each term named by series in the cell) is at or under the 1,024 MiB reserve in every leg that was not void, and no process is killed for memory. Leg M3 may be void twice; the gate is then judged on M0, M1 and M2 | a miss in the leg on today's settings (M1) is a finding against today's code and gets an issue for the reserve on small hosts. A miss in any leg, M1 included, stops both logs defaults, and the owner rules again with the figures of all four legs (owner decision 2). The model's range for M1 reaches 1,158 MiB, above the pass line, so this gate can stop the fix on a result about today's code | predicted: ADR-2708's limit and the code reading bracket the figure, cost table in "Why it is safe" |
| Gate K: ADR-3718's acceptance at 8 logs permits with `request` and at 16 with `piece`, healthy store, at two shards and at four | task 11 | the 8-permit arm shows ADR-3718's loaded state (cell K says how), and at that rate the 16-permit arm meets ADR-3718's own bar and the hold refuses no more requests than in the 8-permit arm on the same node; at 140,000 lines/s both arms are clean. `--ingest-hold-queued-flushes` is unset in both arms | a cell whose 8-permit arm is not loaded is void, not passed, and is run again at a higher rate or a lower CPU limit. The search is bounded: cell K says after how many attempts it stops, and the owner then rules on gate K with the traces (owner decision 2). On a miss the logs default stays 8 and the exception below applies; a follow-up decides whether logs gets a hold limit of its own | `docs/adrs/3718-cpu-aware-ingest-admission.md:466` |
| Cell SS: the refund by piece at 8 logs permits | task 10x, and any later default that resolves `ShardPiece` under 16 permits | no refusal by the flush-backlog hold on 3 of 3 servers, once without and once with `--store-scheduling` | the rule keeps resolving `Request` under 16 permits on a server that serves OTAP; for a server that does not, the owner rules with the cell's figures (owner decision 7) | predicted: generative replay, table above |

**The exception: task 10x.** A deployment with fewer than 16 logs permits
gets the refund by piece only through task 10x. Task 10 does nothing for
it: its rule needs 16 permits, and with task 11 stopped no default start
has them (`services/ravel-server/src/config.rs:3901`). Task 10x lowers the
threshold of the resolution rule so that the logs router resolves
`ShardPiece` under 16 permits. It is released only when cell SS has run and
the owner has ruled (owner decision 7), because it ships the configuration
that "Rejected alternatives" lists as the refund by piece released alone at
8 permits. The ruling also sets its scope:

- every server, when cell SS shows no hold refusal in its R1 arms;
- only a server that does not serve OTAP (a build without the `otap`
  feature, or a start without `--otap`), when cell SS shows hold refusals
  but fewer refused requests and dropped lines than cell R1's "today" arm.
  A hold refusal cannot close a stream there;
- no server, when cell SS refuses as much as today.

Cell SS passes on the fault at the shares measured on C (R1). At the
heavier shares (R2) the replay refuses in 9 of 20 runs and passes the
hold's limit in 7, and the cell reports that arm; the ruling is made with
both. Task 10x applies in both worlds. When task 11 has landed it reaches
`--store-scheduling` deployments and pinned permits. When the owner keeps 8
permits after cell FF, or gate K stops 16, it is the only task that turns
the fix on, and the issue then closes on tasks 10, 10x and 12.

What that route shows for the issue's first "done when" line. Test C2a8
runs the issue's shape with the refund by piece at 8 permits and is an
acceptance test of task 10x: no request is refused by the byte budget and
the peak is 357 MiB in the model and 342 MiB in the test. In the same model
run 28 flushes hold a permit and 8 backstop flushes are spawned, 36 against
the hold's limit of 32, with 888 deferred triggers. In the test 28 flushes
hold a permit too, but at most 30 are spawned, under that limit, with 923
deferred triggers (measured 2027-01-02, #6026). The fixture is in
`ravel-ingest`, which has no hold, so neither figure shows what the hold
does. Under this route the first line is shown for the byte budget
only, and cell SS is the one measurement of the hold. The drill has a
third arm for this route (`piece` at 8 permits in cells O, N1 and N4), so
that the measured sentence has a stamp that matches what ships.

The owner can rule for the limited scope, or for every server, before cell
SS has run (owner decision 7, options B and C). That removes the wait for
cell SS's result and no other wait: task 10x still follows task 10, whose
gates are the fixtures, cell FF and cells A, S, N and M, and it still needs
the third arm of the drill, which runs in the same drill as cell SS. This
ADR sequences task 10x after the cell and recommends that order. Until task
11 or task 10x has landed, the cause this issue was opened for stays and
the issue stays open on its first line.

### 4. The bounds are stated, and the state is visible

**Documents.** They land in three steps, so that the issue's third "done
when" line and the statement of the crash bound wait on no gate, and the
second line waits only on the drill.

Task 7c lands after the series of tasks 1a, 7a and 7b and depends on no
default and on no gate: tasks 7a and 7b need tasks 1b and 2 and not task 3,
because their tests run inside the request-rule run of fixture T1 that task
2 records. So a failed test A2t does not stop them. The measured sentence
(the issue's second line) is task 12, the last task: it waits for the
drill, and it has a form for each outcome of the gates. In
`docs/consistency-model.md`, `docs/ingest.md`,
`README.md:112-117`, `docs/architecture.md:424` and `docs/guides` it states
what is true of the code as it is:

- A crash loses the rows in `ravel_ingest_acknowledged_rows_unwritten`.
  Their charge is at most `--max-ingest-buffer-bytes`. In input time that is
  the ceiling divided by the charged rate:
  `ravel_ingest_buffer_bytes_limit / sum without (signal) (rate(ravel_ingest_buffered_bytes_total[1m]))`.
  The limit carries the label `mode` and the counter carries `mode` and
  `signal` (`services/ravel-server/src/metrics.rs:4593-4604`, `:2228-2240`),
  and one budget serves the three routers
  (`services/ravel-server/src/lib.rs:2997`, `:3075`, `:3104`), so the rate
  is summed over signals before the division. Test E8 evaluates the
  expression as documented against a rendered `/metrics` page.
- How close the expression is, by signal. For logs the counter is the
  charge on the columnar path (`crates/ravel-ingest/src/log_shard.rs:7317`
  asserts it). For spans both sides add `est_span_bytes` on the submit path
  (`crates/ravel-ingest/src/span_router.rs:627`,
  `crates/ravel-ingest/src/span_shard.rs:290`, `:1149`); the hand-back path
  was not read. For metrics the counter is under the charge: it adds what
  the buffer's merge added, and a repeated series adds only its sample,
  while the charge counts the label bytes on every point
  (`crates/ravel-ingest/src/shard.rs:1975-1985`, `:3763-3766`). On a server
  that ingests metrics the expression therefore reads a longer time than
  the ceiling holds.
- With the request rule the gauge reads more than the rows at risk, because
  it keeps rows charged that are stored. So the ceiling is an upper limit
  on what a crash loses, and in a partial fault the loss is well under it
  (2.2 to 2.6 s of input when C refused).
- The exceptions. The limit is in charged bytes, which are an estimate. It
  does not hold with `--max-ingest-buffer-bytes 0`. The bulk loader's
  waiting charge can pass it once (`budget.rs:171-193`). Each replica has
  its own. And the gauge also holds request-side charges, strict writes,
  and hand-back clones.
- Who can set it. An operator who starts the server sets the ceiling from
  the expression above to get a limit in seconds.
  `--max-ingest-buffer-bytes` has no environment variable
  (`services/ravel-server/src/config.rs:3853`). On a cluster managed by the
  Ravel operator, `spec.gateway.maxIngestBufferBytes` sets it (task 8b,
  landed); unset, the server's 512 MiB applies. Ingest there runs in
  `--mode gateway`,
  which derives no memory budget and reserves nothing for the ceiling
  (`services/ravel-server/src/config.rs:7571-7578`); the pod's memory limit
  has to cover it.
- What is lost without a crash when a store fault outlasts the flush
  deadline: the flushes that reach their deadline drop their rows, and their
  bytes make room for new rows that can expire in turn. So the ceiling limits
  what is held at one moment and not what a fault of several hours loses.
- A new section in `docs/ingest.md` on recognising a store fault from the
  ingest side names, in this order: the oldest unwritten age, open flushes
  by shard, `ravel_ingest_flush_trigger_deferred_total` read together with
  store latency (the issue's third "done when" line; both exist today),
  `ravel_store_attempt_seconds{op="put"}` and the peak gauge against
  `ravel_ingest_buffer_bytes_limit`. The `put` label and the
  `flush upload slow` line cover the two PUT calls of a flush. A flush makes
  two more kinds of store call, and the section says where each shows:
  - The indexed-field refresh GET, on a cache miss
    (`crates/ravel-ingest/src/log_shard.rs:1429-1441`). It is inside the
    `resolve` phase of `ravel_ingest_flush_phase_seconds`, which closes
    before the encode starts (`:1464-1466`). That histogram exists for logs
    only (`services/ravel-server/src/metrics.rs:2919-2921`).
  - The fence call, which raises the bucket's provisioning record unless
    the cached record already carries the epoch
    (`crates/ravel-ingest/src/compat.rs:720`). It runs after the encode and
    before the data PUT timer starts (`log_shard.rs:1717-1731`), so on logs
    it is inside the `total` phase and inside no other phase. A fence call
    that stalls shows as a long `total` with every named phase normal. The
    metrics and span flushes make the same call
    (`crates/ravel-ingest/src/shard.rs:843`,
    `crates/ravel-ingest/src/span_shard.rs:481`) and have no phase
    histogram.
  - For both calls on all three signals the section points at
    `ravel_store_attempt_seconds` by `op`, which times every request of
    every store call. No fence phase is added here.
- `docs/guides` says how much a sender has to queue: C's backlog peaked at
  1,020,000 lines, 7.3 s of input, against the load generator's queue of
  400,000.

Task 10 changes the sentences that decision 1 changes, in the same files:

- For logs the gauge then counts rows that are not stored, so a full gauge
  is a full crash window.
- One shard whose uploads fail can hold the whole ceiling where it held
  about a quarter. A crash can lose that much. So can a fault that
  outlasts the flush deadlines of all that shard's flushes.
- The time figures are for the whole server's input. With one shard
  stalled the oldest row that is not stored is older than the ceiling's
  5.9 s when the ceiling is reached, and
  `ravel_ingest_unwritten_oldest_seconds` reports it. By arithmetic it can
  be 22 s old, if admission continues for that long. The document gives the
  age that leg M3 measured, and gives no figure when that leg was void.

Task 12 writes the measured sentence for the settings that ship, from the
drill arm whose stamp matches them: `request` and 8 permits, `piece` and
16, or `piece` and 8 ("Measured first" has the three forms).

**Metrics.** `ravel_ingest_buffer_bytes` keeps its name and changes what it
counts (decision 1). It reads about 18 percent lower in quiet running (first pass, inputs lost; the second
rebuild reads 21 to 26 percent lower over its three seal offsets), and
2.4 to 2.7 times lower at the peak on the four servers that lost nothing. Two consumers in the repository
are updated in the same change: ADR-4314 names it as a signal for a user's
own scaler (`docs/adrs/4314-operator-autoscaling.md:69-73`), and the Grafana
dashboard plots it against the limit
(`deploy/grafana/dashboards-standalone/ravel.json:372`). The changelog says
that a threshold on it fires later. The series below are new with this ADR,
and all have landed (tasks 1a, 1b, 7a and 7b).

| Series | Type | Meaning | Where |
|---|---|---|---|
| `ravel_store_attempt_seconds{op,sent}` | histogram | One observation for each HTTP request. `sent` is `first`, `retry` or `unknown`. The buckets of `ravel_store_latency_seconds`. `execute` returns when the response head arrives, so a PUT is timed in full and a GET to its headers. A request dropped while it is open is observed by a drop guard, with the time it was open | `S3HttpService::call`, timed around the one `execute`, after the authority filter (`crates/ravel-object-store/src/s3/connector.rs:347-377`) |
| `ravel_ingest_flush_store_requests_total{signal,put}` | counter | Every HTTP request sent inside a flush's store calls; `put` is `data` or `commit`. It is a count of requests and nothing is derived from it by subtraction. For `commit` the scope is the call ingest awaits, `publish_deferring_evidence`, so it includes the read-back GET that follows an `AlreadyExists` (`crates/ravel-commit/src/publish.rs:133-135`, `:231-239`), which is the path a 5xx whose write was applied takes. On S3 and Azure a create that settles a conflict with a HEAD counts 2 (`crates/ravel-object-store/src/s3/connector.rs:54-65`) | a `RequestTally` scope at the six call sites, awaited in place in the flush task (`crates/ravel-object-store/src/request_tally.rs:96-125`) |
| `ravel_ingest_shard_open_flushes{signal,shard}`, `ravel_ingest_flush_permits{signal}` | gauges | Flushes spawned and not ended on a shard, and the permits a shard of that router has. Both also carry `mode`, as every per-shard series does | the count is the one the shard actors already kept for `--max-queued-flushes`, and the permits come from the router's resolved configuration; one series for each shard index in use, which is `--shards` and any higher index of a tenant resharded above it (`docs/guides/observability.md:438-460`) |
| `ravel_ingest_unwritten_oldest_seconds{signal}` | gauge | Age of the oldest row, of a buffered or a strict write, in an open buffer or in a flush that has not ended; 0 when there is none | each shard actor publishes the least arrival time over its open buffers and its flushes that have not ended, and keeps one arrival for each flush until the task is reaped (`crates/ravel-ingest/src/unwritten_age.rs`). The router takes the age when it is asked. It can be too old by one flush tick, and a row still in a shard's channel is not in it |
| `ravel_ingest_buffer_bytes_peak_1m` | gauge | Highest reading of `ravel_ingest_buffer_bytes` in the last 60 s | the budget keeps a second high-water mark that every charge raises (`IngestByteBudget::take_recent_peak`). A 1 s ticker in the server takes it, which starts it again from the current gauge (`services/ravel-server/src/ingest_buffer_watch.rs`). The series is the largest of the last 60 marks taken and of the one not taken yet, so in the first 60 s it is the peak since start. It carries `mode`, as the gauge does |

Retries inside the store client are read from the connector's own mark: the
count of `ravel_store_attempt_seconds{sent="retry"}`, and
`ravel_store_retries_total`, the family of ADR-5559 decision 2 by task and
operation. Attempts less calls is not a retry count. The histogram's
`sent="retry"` count for an operation is the same event as that family
summed over tasks. Both have landed, and
`attempt_histogram_retry_count_equals_the_retries_family`
(`crates/ravel-object-store/src/gcs/tests.rs`) checks that they agree on
GCS. The histogram takes no `task` label. `ravel_ingest_flush_store_requests_total` is ingest's own
count by signal and PUT; ADR-5559 decision 3 counts ingest's data PUTs by
signal and flush trigger, and this counter does not replace that. There is
no count of store calls by signal and PUT today:
`ravel_ingest_put_retries_total` counts ingest's own retries and is not
split by PUT.

**Logs.** The `requests` field of the two flush lines below is the same
tally as the counter, with the same contents.

- `WARN ingest buffer refusing requests`, at the first tick of that 1 s ticker
  that sees a refusal after 10 s with none: how many were refused since the
  tick before, the gauge, the mark the tick took, the ceiling, and for each
  signal the unwritten rows, the open flushes by shard and the oldest unwritten
  age. `INFO ingest buffer refusals ended`, at the first tick 10 s after the
  last that saw one: how many were refused and for how long. The ticker reads
  the budget's count of refusals, and the call that refuses writes neither, so
  both times are right to within one tick.
- `INFO flush upload slow`, when a flush store call returns after 1 s or
  more: signal, shard, tenant hash, `writer_seq`, `put`, `open_ms`,
  `requests`, outcome. At most 20 a second for a signal; the rest are
  counted in the next line that is written. On a healthy server in the run
  this would have fired about 20 times an hour.
- `DEBUG flush committed`, written by the flush task when its commit record
  is published: signal, shard, `writer_seq`, rows, `input_bytes`, trigger,
  time deferred, `seal_to_commit_ms`, and the requests of each PUT.
  `input_bytes` is the buffer's estimated size and not its charged bytes,
  because under the refund by request one charge is shared by the shards of a
  request. The
  existing `commit record published` line is written by the commit crate
  (`crates/ravel-commit/src/publish.rs:126`), which does not know when the
  buffer was sealed.
- `DEBUG store request slow`, for each PUT request open 1 s or more: key,
  `sent`, status or error kind, time open, and the remote address when the
  transport exposes it.

No new span. The existing `put_data_object` and `put_commit_record` spans
cover the same calls.

The per-request histogram and the two DEBUG lines land first, before any
default moves, so the drill and every later event have them.

### 5. The default ceiling stays 512 MiB

The ceiling is the trade between riding a stall out and losing less in a
crash. Where the server's flags can be set it is the operator's to move. On
a cluster managed by the Ravel operator, `spec.gateway.maxIngestBufferBytes`
(task 8b, landed) renders the flag on the
gateway Deployment when set and admits a positive byte count; `0`, which
removes the ceiling, is not offered through the operator. The flag exists
in every server image, so the field has no image-version condition.

The reserve column is the rule
`max(min(2 GiB, memory / 4), 256 MiB + ceiling)`
(`crates/ravel-maintain/src/config.rs:1232-1240`,
`services/ravel-server/src/config.rs:7011-7021`), compared with its value
at the default ceiling. It applies in `--mode all`. A gateway reserves
nothing at any ceiling.

| `--max-ingest-buffer-bytes` | Input held at 140,000 lines/s | Lines | Reserve of ADR-1170 in `--mode all`, against the default | Source |
|---|---|---|---|---|
| 256 MiB | 2.95 s | 413,000 | 256 MiB less at 2 GiB of memory (512 against 768 MiB); unchanged from 3 GiB | predicted: arithmetic at 90.97 MB/s; `crates/ravel-maintain/src/config.rs:1232` |
| 512 MiB (default) | 5.90 s | 826,000 | 768 MiB at 2 and 3 GiB, 1,024 MiB at 4 GiB, a quarter of memory up to 2 GiB from there | predicted: arithmetic at 90.97 MB/s; `crates/ravel-maintain/src/config.rs:1232` |
| 768 MiB | 8.85 s | 1,239,000 | 256 MiB more at 2 GiB of memory; unchanged from 4 GiB, where nothing is left after the 256 MiB baseline and the ceiling | `crates/ravel-maintain/src/config.rs:1232` |
| 1 GiB | 11.80 s | 1,652,000 | 512 MiB more at 2 GiB, 256 MiB more at 4 GiB, unchanged from 5 GiB | `crates/ravel-maintain/src/config.rs:1232` |

A larger default is not decided here. It raises what a crash can lose in
proportion, and after decision 1 a ceiling filled by a partial fault is
rows that are not stored: resident rows, and for a flush in its PUT the
encoded object, 0.78 MB against 7.3 MB of charge. A follow-up may propose one when three things are measured:
resident bytes for a charged byte on logs, the working set at a full ceiling
on a pod with a 4 GiB limit (cell M), and a refusal in cell T, R1 or R2
with decisions 1 and 2 on. It has to read the cgroup-aware memory figure, say
what a gateway does (a gateway derives no budget and checks nothing against
the ceiling, `services/ravel-server/src/config.rs:7571-7578`), and state
both estimates for C's fault from "What the benefit rests on".

### 6. The PUT path is not changed, and a second request is measured first

The six retry loops (`put_data_object_with_retry` and `publish_with_retry`
in `log_shard.rs`, `shard.rs` and `span_shard.rs`) keep one store call open
for a PUT. This ADR adds no second request, no drop of an open request and
no timeout. The flush deadline drops an open call today
(`crates/ravel-ingest/src/log_shard.rs:2003-2016`) and keeps doing so. The
one change at the six call sites is the
`RequestTally` scope of decision 4. It is installed around the call each
site awaits: `put_data_object` for the data PUT and
`publish_deferring_evidence` for the commit record
(`crates/ravel-ingest/src/log_shard.rs:2042`, `:2088-2090`). The second
runs the read-back GET inside itself, so the scope counts that GET. The
evidence read that follows the race is a separate call and is outside the
scope.

A second request for a PUT that has been open about 1 s is the one lever in
the replay that brings C's fault under 512 MiB without raising what a crash
can lose. Its benefit rests on a figure nobody has: how a second create of
the same name fares while the first is open. The two measured proxies on C
are not encouraging: requests on other keys beside a hang were slow in 35.4
percent of cases, and the store client's own retries of the same key in
37.5 percent (18 of 48). It also adds dropped requests to flushes that
commit. So it is not built here. A prober measures the figure ("Measured
first"), and a follow-up ADR may add a second request only in this form:

- in the store connector, below the store client's retry loop
  (`S3HttpService::call`), opted in by a caller scope and marked by the
  adapter for create-if-absent only, after the authority filter;
- only a 2xx or a 412 ends a pair early; a pair does not return a 409; a
  failure of the first request that the store client retries returns at
  once;
- after the GCS adapter confirms a 409 on a create before it reports
  `AlreadyExists` (today it does not, `crates/ravel-object-store/src/gcs.rs:570-575`);
- under `--store-scheduling`, a second request takes a free foreground
  permit without waiting and is not sent when none is free
  (`crates/ravel-object-store/src/scheduling.rs:54-70`);
- with a budget that one tenant cannot empty;
- with a fixture in which a hang follows the key for a time window, so that
  one test fails when the second request shares the first's fate, and with
  a statement of what a reader does with a commit record that lands after
  the sweep deleted it.

## Measured first

The tables go on issue #5567 before the first cell runs. A figure that is
missing, appears twice or is outside its band fails the run. A script
checks that, not a reader: task 9d delivers the cell schedule and runner,
the table of this section as a file the checker reads, a checker that
exits non-zero on a missing, duplicated or out-of-band figure and applies
the void rule to the proxy log, the scrape of `/metrics` every second, and
the pod manifest. The checker has a test that fails on a report with one
figure removed, one repeated and one out of band.

"Clean" is a statement about what the client saw and about every way the
server refuses or loses. A server is clean in a cell when all of these
hold, and each is a figure that must be present once for each server:

- `ravel_ingest_buffer_shed_total`, `ravel_ingest_concurrency_shed_total`,
  `ravel_ingest_deferral_cap_refused_total`,
  `ravel_ingest_pending_ack_shed_total` and both outcomes of
  `ravel_ingest_head_hold_total` do not rise;
- `ravel_ingest_acknowledged_rows_lost_total` does not rise under any
  cause. The `ravel_ingest_abandoned_*_total` counters are not enough: a
  compat refusal and a write-gate fault lose acknowledged rows and are in
  none of them (`crates/ravel-ingest/src/log_shard.rs:1955-1966`,
  `docs/consistency-model.md:193-198`);
- the load generator reports 0 answers other than 2xx and 0 dropped lines.

A rise of `ravel_ingest_acknowledged_rows_lost_total` in any cell stops the
run. Cell FF is not an exception: its faults are far shorter than the flush
deadline.

State stamped before the first cell and after each: the image and commit,
the resolved flags, the refund rule and the permits of each router with
their sources, the value of `--ingest-hold-queued-flushes` (unset in every
cell) and the hold's resolved bound for each router, the six resolved
performance settings with their sources (the startup line), the buffer in
its quiet band, the compaction and scrubber state. `/metrics` is read every second from inside the pod, and
the store-call targets log at DEBUG.

The drill needs an HTTP reverse proxy in the server pod behind the hidden
`--gcs-endpoint`. The proxy runs in a container of its own in that pod, so
that the server container's memory figure does not include it (cell M).
The load is the writer image of run R2 (`logs-bench`, kept outside the
repository; one tenant for each writer, a target rate for each writer, a
send queue of 400,000 lines that drops when full). Cell H needs two writers
with two tenant tokens. Whether that writer can send as a second tenant,
holds the rates of cell K above 140,000 lines/s and can start with a full
queue is not established; task
9d checks it on the drill cluster before the first cell, and cell K says
what is done when it cannot. A loopback endpoint is not the configuration of a real GCS
deployment: the derived fetcher cache share is 24 percent of the memory
budget in place of 25, the logs fetch policy defaults to `latency-first` in
place of `cost-based`, and the derived store GET concurrency and SQL
partition count are capped
(`services/ravel-server/src/config.rs:7652-7663`, `:10132-10150`,
`:7450-7474`). So every cell sets those four flags to the values the same
host resolves with no `--gcs-endpoint`, read from a start without the
proxy, and the stamp shows `flag` as their source. Every other flag is at
its default. Three servers a cell, 140,000 lines/s, n2d-standard-8, one
image built with both mechanisms. "Today" is that image with
`--ingest-budget-refund request` and 8 logs permits. "After" is `piece` and
16 logs permits. Both are set by flag, because the image is built before
tasks 10 and 11: with no flag it resolves `Request` and 8 on every router.
A third arm, "piece at 8", is `piece` and 8 logs permits. It is the setting
of cell SS, and cells O, N1 and N4 run it too, because it is what a default
start resolves when task 10x lands and task 11 does not. The stamp carries
the resolved rule, permits, queue cap, hold bound and ceiling of each arm,
and task 12 compares them with a start of the image that ships.

How the proxy holds a share. For a cell with a share, the proxy counts the
PUT requests of each class (a PUT's first request, a retry) in blocks of
`b` and holds `h` in every block, at positions drawn from a seed that the
report states. The held count of a class is then fixed by the class's
size, up to the last block, which is partial. The ladder model draws each
request alone, so it has the same share and more spread. A fast-failure
503 is sent after a delay of 20 ms in the proxy, because the figures of
cell FF depend on the round trip.

When a cell is void. The count of held requests depends on the arm: the
permits limit how many PUTs start in a window, and a refusal cuts the
flushes that follow. So the rule is on what the proxy did, and the "Held
requests planned" column gives the count for an arm that refuses nothing. A
cell is void when its proxy log shows one of these:

- a class whose held count is outside what the block schedule gives for
  the class's realised size `N`. With `k` full blocks and `r` requests in
  the last one, that is from `k x h + max(0, h - (b - r))` to
  `k x h + min(h, r)`. A proxy that kept its schedule is never void by
  this line, whatever the size of the class;
- for a cell that holds or fails every PUT, a PUT request that started in
  the window and was answered 2xx before the window ended;
- a window more than 0.5 s off its length. The 0.5 s is chosen.

The rule is on the count and not on the share, because a class of retries
is small. In cell R1 a retry class of about 93 requests with 3 held in
every 13 has 21 to 23 held, and its realised share can be 0.03 from 0.23.
In cell T (7 in every 20 of about 100) it can be 0.05 off, and in cell R2
(7 in every 20 of about 172) 0.03. A rule of "more than 0.01 from the
cell's share" would void R1 on one server with probability 0.16 and on at
least one of three with 0.40, and T with 0.27 and 0.62. The report states
the realised share of each class beside the planned one; it is a figure
and not a band. For the first-request classes and for cells N1 to N4 the
realised share is within 0.01 of the plan by the schedule alone. A rule
with requests drawn one by one is not used either: at "more than 20
percent off the plan" cell N1, with 24 held of 472, would be void on one
server with probability 0.29 and on at least one of three with 0.64.

| Cell | Fault | Held requests planned | Expected, today | Expected, after | Band; outside it is a miss | Source |
|---|---|---|---|---|---|---|
| A | none, 15 min | 0 | clean; mean gauge 44.5 MB | clean; mean gauge 36.5 MB; 0 deferred triggers | clean on 3 of 3; today 40 to 50 MB; after 28 to 42 MB and exactly 0 deferred. A server on which one shard completes no upload for 4.8 s or longer with no fault injected, as arm A's did for 5.5 s, makes the cell void for that server and it is run again: 4.8 s is 15 windows, the tenant's share | measured 2026-12-27 for today; predicted: rebuild by shard of 37 quiet scrapes; both first pass, inputs lost, and the second rebuild reads 43 to 45 MB and 33 to 34 MB; 4.8 s is predicted: arithmetic, 15 x 0.321 s |
| B | none | 0 | 649.8 charged bytes a line | the same | 600 to 700 | measured 2026-12-27; first pass, inputs lost |
| S | every PUT under one shard's data prefix that starts in an 8 s window is held to its end, then forwarded | 7 or 8 today, 15 or 16 after: the tenant's share on that shard, and one more when a flush left the shard as the window opened | one of two outcomes, and which is not predicted. Either admission continues and the server refuses from about 5.4 s. Or admission stops with no refusal, as on arm A about 4 s into its stall, and the gauge stays under the ceiling. This outcome is recognised by `ravel_ingest_shard_queue_depth` at 256 on the stalled shard and a first zero second at 3.7 to 4.1 s | one of two outcomes as well, because arm A's stop was not a refusal by the budget and the refund rule may not change it. Either admission continues: no refusal, peak about 218 MB. Or admission stops with no refusal | today, on each of the 3 servers, one of: a first refusal at 4.5 to 6.5 s; or no refusal, with the lines admitted a second (the rate of `ravel_ingest_buffered_items_total{signal="logs"}`, here and in leg M3) at zero for 1 s or more inside the window and the peak gauge reported. A server that shows neither is a miss. After, on each of the 3 servers, one of: clean, with a peak of 160 to 300 MB and no second with zero lines admitted; or no refusal, a second with zero lines admitted, and the peak gauge reported. In every case the gauge of the "after" arm is at most 0.5 of the gauge of the "today" arm on the same server, both read at the last second before the first refusal or the first zero second of either arm. Reported for both arms, by second: the lines admitted, both outcomes of `ravel_ingest_head_hold_total`, `ravel_ingest_shard_queue_depth` by shard and the rates of `ravel_ingest_shard_messages_enqueued_total` and `ravel_ingest_shard_messages_processed_total`. The hold counters and the mailbox depth separate a wait at the head from a full mailbox | predicted: arithmetic, 8 s x 22.7 MB/s + 36.5 MB, for the outcome in which admission continues. The second outcome is arm A's, rebuilt from the logs of 2026-12-27 with a script (`armA.py`): the other three shards published their last commits 3.6 to 4.2 s after shard 2's and then none for 1.7 to 1.9 s. The 0.5 is predicted: chosen; by arithmetic the ratio is 0.31 at 4 s (36.5 + 4 x 22.7 against 44.5 + 4 x 91.0 MB) and arm A's rebuild has 133 against 400 MB, 0.33. 4.5 to 6.5 s, 160 to 300 MB and the 1 s are predicted: chosen; 256 and 3.7 to 4.1 s are predicted: arithmetic, 256 / 70 and 288 / 70 requests a second. If admission continues with the mailbox short, arm A's stop was another fault than a held PUT and the 5.4 s and 22.0 s rows stand for a held PUT. If the "today" arm stops admitting, the 5.4 s and 22.0 s rows of this ADR do not describe today's code and are corrected from this cell before task 10's documents are written |
| O | every PUT that starts in a window of 3, 4, 5, 6 or 8 s is held to the window's end, then forwarded | today 28 to 31 at every step (the share fills in 2.3 s). After: 36 to 40 at 3 s, 48 to 52 at 4 s, 60 to 63 from 5 s (it fills in 4.8 s) | clean at 3 and 4 s; 5 s is at the edge (5.41 s by arithmetic); refuses at 6 and 8 s | the same, with the edge at 5.50 s | the largest clean step is 4 or 5 s under each rule, and the two differ by at most one step. The third arm, piece at 8, has the same band: by arithmetic it fills like "after" and it can meet the hold like "today". Both outcomes of `ravel_ingest_head_hold_total` are reported at every step | predicted: arithmetic, (536.9 MB less the quiet level) / 90.97 MB/s. The two rules may differ by a step for a reason outside the refund: at 8 permits the backstop flushes of a full outage take the queue to about 36 against the hold's limit of 32 near 4.8 s (an estimate, 2.25 s to fill the share and two backstop rounds of 1.28 s; not a model run; the outage test of 2026-12-30 had the hold congested at 5 s and refusing at 6 s), so the existing hold can act in the 5 s step today, while at 16 permits the ceiling comes first |
| N1 | each PUT request held 5 s and failed, share 0.05 (1 in every 20), 18 s | 24 of 472 | clean, peak 287 MB (168 to 438), 400 seeds | clean, peak 117 MB (85 to 168), 400 seeds. Piece at 8: clean, the same peak, a deferred trigger in 9 of 400 runs | clean on 3 of 3 in all three arms; today 150 to 470 MB; after under 200 MB; piece at 8 under 200 MB (in the model at most 7 flushes are spawned on a shard in this arm, 28 against the hold's limit of 32) | predicted: flush-rule model, 400 seeds (`tails.py`, `tails8.py`). The edges 150, 470 and 200 are predicted: chosen, and no run of the 400 is outside them. The band this cell had before, 230 to 450 MB, was read off 20 seeds: 49 of the 400 runs are under 230 MB, so one of three servers would have missed it by chance in 32 cells of 100 |
| N2 | the same at 0.20 (4 in every 20) | 112 of 561 | refuses in 400 of 400 model runs | clean, peak 303 MB (228 to 386), 400 seeds; a deferred trigger in 25 of 400 runs | today refuses on 3 of 3; after clean on 3 of 3, peak under 470 MB, `ravel_ingest_queued_flushes{signal="logs"}` at most 64 | predicted: flush-rule model, 400 seeds (`tails.py`). The 470 is predicted: chosen; no run of the 400 is above 386 MB |
| N3 | the same at 0.30 (6 in every 20) | 192 of 641 | refuses | 22 of 400 model runs refuse; peak 461 MB at the median | none for after; reported | predicted: flush-rule model, 400 seeds (`tails.py`) |
| N4 | 0.05, 0.10 and 0.20 for 180 s (1, 2 and 4 in every 20) | 236 of 4,722; 498 of 4,984; 1,121 of 5,607 | at 0.05: 3 of 100 model runs refuse, peak 377 MB (317 to 536). At 0.10: 90 of 100 refuse. At 0.20: 100 of 100 | clean at all three in 100 runs each; peaks 145 MB (130 to 183), 213 MB (183 to 265) and 363 MB (335 to 423); at 0.20 a deferred trigger in 78 of 100 runs, and in none at 0.05 and 0.10. Piece at 8: clean at 0.05, 145 MB (130 to 220), a deferred trigger in 36 of 100 runs; clean at 0.10, 243 MB (206 to 358), deferred triggers in every run (1,124 at the median); at 0.20, 22 of 100 runs refuse | after: clean on 3 of 3 at all three, peak under 480 MB. Piece at 8, at 0.05: `ravel_ingest_buffer_shed_total` does not rise on 3 of 3 and the peak is under 280 MB. That band is on the byte budget only: the model has no hold, and it has up to 9 flushes spawned on one shard at this step. At 0.10 and 0.20 the arm is reported with no band. Both outcomes of `ravel_ingest_head_hold_total` and the highest `ravel_ingest_queued_flushes{signal="logs"}` are reported at all three steps. Today at 0.05: reported with no band, because the model sits at the edge there | predicted: flush-rule model, 100 seeds for each step and arm (`tails.py`, `tails8.py`). The 480 and the 280 are predicted: chosen; the highest peaks of the 100 runs are 423 and 220 MB |
| R1 | a PUT's first request is held with share 0.16 (4 in every 25) and a retry with 0.23 (3 in every 13); 5 s, then 503; 18 s. These are the shares measured on C | 72 of 449 first requests and 21 to 23 of 93 retries | refuses in 20 of 20 model runs, and in 198 of 200. Lines are dropped in 88 of the 200: 0 at the median, 68,250 at the mean, 224,000 at the 90th percentile, 660,000 at most. C's 578,288 or more in 1 run of 200, and half of it or more in 14. So the expected reading is a fault lighter than the event: all three servers drop under half of C's loss in about 80 cells of 100. 53 (47 to 61) flushes, 30 data PUT calls and 27 commit calls over 5 s | no refusal in 20 runs and in 200; peak 265 (246 to 302) MB in 20 runs and at most 376 MB in 200; 0 deferred in 20 runs, and a deferred trigger in 6 of 200 runs (24 at most); 34 (32 to 40) flushes open in 20 runs and at most 49 in 200. With retries held only inside the 18 s window, which is what the proxy does: deferred in 4 of 200 runs (102 at most), peak at most 381 MB. At 8 permits by piece: no refusal in 200 runs, peak 315 (265 to 493) MB, 878 deferred, at most 32 open in 20 runs and 33 in 200 | today refuses on at least 2 of 3, and the lines each server's client dropped are a figure of the "today" arm, reported beside C's 578,288 with no band. After clean on 3 of 3, peak under 445 MB, 0 deferred triggers on at least 2 of 3 servers and at most 102 on the third. When all three "today" servers dropped under 289,144 lines, half of C's, the "after" result is reported as "a fault at the shares measured on C" and not as the event | measured 2026-12-27 for the shares: on C 18 of 116 first commit requests in the fault were open 4 s or more (0.155), 29 of 164 of all requests with a known start (0.177), and 11 of 48 retries (0.229); 16 of 48 retries failed again (0.33). predicted: generative replay with a synthetic fault, 20 seeds, for the figures. The cell still makes more long phases than C had (37 flushes, 17 data and 17 commit calls over 5 s in that minute), because it applies the share to data PUTs and to every second of the window. With more long phases it still has far less loss than C on today's settings: the mean of 200 runs is 12 percent of 578,288 (`r1drop.py`). A share spread evenly over 18 s does not carry the clustering of C's worst seconds, in which C published 27 commits from 10:55:28Z to 10:55:36Z and the other four servers 97 to 108. So this cell does not check that 16 permits and the refund by piece ride the event, and no figure of it is presented that way. Arm R1c has the clustering. The bands are set from 200 seeds, because 20 do not show the tail: the model puts a deferred trigger on about 3 servers in 100, so "exactly 0 on 3 of 3" would miss by chance in about 9 cells of 100. The 445 MB is the highest peak of the 200 runs, 381 MB, plus a sixth, chosen; the 102 is the most deferred triggers in a run |
| R1c | cell R1's held count placed in 8 s: a PUT's first request is held with share 0.36 (9 in every 25) and a retry with 0.23, in an 8 s window; 5 s, then 503. Both arms | 72 of about 200 first requests; the retries are not planned | not modelled | not modelled | none; for both arms the refused requests, the lines dropped beside 578,288, the peak and the deferred triggers are reported | measured 2026-12-27 for the 8 s: C published 27 commits from 10:55:28Z to 10:55:36Z and the other four servers 97 to 108, from the logs with a script (`an1.py`). 0.36 is predicted: arithmetic, 72 over 8 s x 24.9 first requests a second. predicted: no model; the generative replay was not run with this arm |
| R2 | first request 0.25 (5 in every 20), retry 0.35 (7 in every 20); 5 s, then 503; 18 s | 112 of 449 first requests and 60 of 172 retries | refuses; 560,000 lines dropped at the median (148,000 to 910,000); 54 (45 to 65) flushes, 32 data and 27 commit calls over 5 s | no refusal; peak 393 (326 to 502) MB; 52 (0 to 270) deferred; 50 (44 to 59) flushes open. At 8 permits by piece: 9 of 20 model runs refuse, 2,180 deferred, 32 (30 to 34) open | today refuses on 3 of 3; after: reported, with the hold counters at 8 and at 16 permits | predicted: generative replay with a synthetic fault, 20 seeds. The first-request share was scanned over 0.20, 0.25 and 0.30, which give 320,000, 560,000 and 707,000 lines at the median on today's code, and 0.25 is the value at which the model's loss is 97 percent of C's 578,288. The "today" figure of this row is therefore fitted and is no check of the model. The share is 1.6 times the one measured on C, and 0.44 of its flushes have a store call over 5 s. The cell is named by its parameters and stands for no measured fault |
| T | first request 0.20 (4 in every 20) and retry 0.35 for 13 s, then every PUT held 5 s | 65 of 324 first requests and 35 of 100 retries, then every PUT request of 5 s | refuses | refuses in the 5 s stall once the buffer at its start is above 82 MB | none; the refused input and the lines the client dropped are reported for both | predicted: arithmetic, 536.9 MB less 5 s x 90.97 MB/s |
| FF | fast steps: every PUT request is answered 503 after 20 ms, for 8, 20, 40 and 120 s. No-answer step: every PUT request that starts in a window of 90 s is held 25 s and closed with no answer. The store client gives a request up after 20 s by default, so each hold is expected to end near 20 s by the client, and the proxy's log cannot confirm the 25 s. Refund by piece at 8 and at 16 permits, both set by flag | every PUT request in the window: in the 120 s step about 69 a second at 8 permits and 148 at 16 once the flushes are in their backoff | this cell has no "today" arm: this column is the refund by piece at 8 permits, and the next one is 16 permits. 0 flushes abandoned and 0 acknowledged rows lost in every step. Requests are refused from about 4.8 to 5.4 s, by the hold or by the byte budget, until enough flushes have finished | the same, with about twice the requests to the store | flushes abandoned and acknowledged rows lost: exactly 0 on 3 of 3 servers in every step. Requests a second sent to the store after the first 60 s of the 120 s step: 50 to 90 at 8 permits, 110 to 190 at 16. Reported, no band: refused requests, which limit refused first (byte budget or hold), the time from the store's recovery to the last commit of a flush that was open in the fault, and the highest `ravel_ingest_queued_flushes` | predicted: `models/ff_time.py`, the two backoff rules with no call limit, 20 ms round trip; the bands are chosen, about 30 percent each side. The loss figure is the code's rule: every step is far shorter than the 3,600 s deadline |
| M | logs at 140,000 lines/s into one `--mode all` pod with a 4 GiB memory limit. M0: no fault, 10 min, today's settings. M1: every PUT that starts in a 7 s window is held to its end, today's settings. M2: the same with `piece` and 16 permits. M1, M2 and M3 run with `--ingest-hold-max-wait 0`, stamped as the one flag off its default. The cell measures memory at a full ceiling, and at 8 permits the flush-backlog hold would pause admission from about 5 s of a full outage (measured 2026-12-30, with the buffer at 83 and 93 percent), before the ceiling is reached, and could leave M1 void on every run. M3: every PUT of one shard that starts in a 25 s window is held to its end, `piece` and 16, the state that only decision 1 reaches (by arithmetic one shard fills the ceiling at 22 s, if admission continues; a call that starts in the first 4.8 s passes the 20 s request timeout once, ingest sends it again within 0.1 s, and the resent call starts inside the window and is held too) | M1 28 to 31; M2 60 to 63; M3 30 to 32: the 15 or 16 PUT requests that start in the first 4.8 s, and one more for each of them, sent after its `Timeout` between 20 s and 24.9 s. The count of `Timeout` answers is reported beside it and is 15 or 16 | M1: working set less the budget's bytes between 789 and 1,158 MiB | M2 and M3: between 813 and 1,603 MiB | in M1, M2 and M3 the ceiling is shown full, or the leg is void: `ravel_ingest_buffer_bytes_peak_1m` is at or above the limit less one request (1.30 MB), or `ravel_ingest_buffer_shed_total` rose. A leg in which either outcome of `ravel_ingest_head_hold_total` rose was run with the hold on: it is void and is reported with that counter. A void leg is run once more. If M3 is void twice because the ceiling was not shown full, it is not run a third time: its peak gauge and the lines admitted by second are reported, the gate is judged on M0, M1 and M2, and the owner is told that the state only decision 1 reaches was not measured (owner decision 2). The figure that is judged, read every second: W less B. W is the working set of the server container from its cgroup, `memory.current` less `inactive_file` of `memory.stat`, which the kubelet reports as `container_memory_working_set_bytes`; the proxy is in another container. B is `ravel_memory_reserved_bytes{component="sql"}` plus `ravel_memory_reserved_bytes{component="fetch"}`, plus `ravel_cache_resident_bytes` for each cache the budget carves (the sample with no `tier` label, or the one with `tier="ram"`; never `tier="disk"`), plus `ravel_decoded_cache_resident_bytes`, less `ravel_memory_handoff_overlap_bytes`, which is inside the fetch component and can be inside the read cache's bytes as well, so it is taken off B once. That gauge overstates the overlap, so the figure errs high, toward a miss. The figure of a leg is its highest value over the seconds in which `ravel_ingest_buffer_bytes` is at or above the limit less one request, and for M0 its highest value in the 10 min. It is at or under 1,024 MiB in every leg that is not void; 0 kills, reported beside it. `ravel_process_allocator_bytes{stat="resident"}` is reported beside W and is not judged. Leg M3 reports, in every run, the lines admitted by second and the three mailbox series of cell S. Taking a cache off W that the budget does not carve would err toward a pass, so task 9d lists the `cache` labels that ADR-1170's carve covers, from the code, in the band file, and only those are in B. The legs run no query, so every term of B is expected near zero; each is reported. Leg M3 also reports both outcomes of `ravel_ingest_head_hold_total` by second | predicted: the low figure is the 256 MiB baseline, the ceiling at one resident byte for a charged byte (not measured for logs) and the encoded objects of the open flushes; the high figure adds ADR-2708's modelled limit on encode-side memory (`docs/adrs/2708-due-diligence-p1-fixes.md:182-187`). The reserve is `crates/ravel-maintain/src/config.rs:1232`. The series of B are at `services/ravel-server/src/metrics.rs:4698-4731`, `:5078` and `:9431`; the server exports no working set, and its one process figure is the allocator's (`:9649-9663`), which leaves out what the allocator does not count. The 1.30 MB and "run once more" are predicted: chosen. M3's count is predicted: arithmetic, 15 windows at 12.46 flushes a second over four shards fill in 4.82 s, and 20 s more is 24.8 s, inside the 25 s window (`crates/ravel-object-store/src/s3.rs:279`, `docs/object-store-contract.md:299-303`, `crates/ravel-ingest/src/log_shard.rs:2045-2059`) |
| H | two tenants, only one tenant's keys hang with share 0.50 (10 in every 20), 60 s | half of the stalled tenant's PUT requests; no count is planned, because the cell is not modelled | not modelled | not modelled | none; the healthy tenant's refusals and the stalled tenant's unwritten rows are reported | predicted: no model |
| SS | cell R1's fault with the refund by piece set by flag at 8 logs permits, once without and once with `--store-scheduling`. Cell R2's fault is run the same way and reported | as R1 and R2 | not run here: cell R1's "today" arm is the comparison | no refusal by the byte budget in 200 model runs; 878 deferred; 29 (27 to 32) flushes open against the hold's limit of 32, and above it in 3 of 200 model runs (0 of the first 20) for at most 0.3 s, with no stretch of the 1 s a refusal needs. So the refused outcome of the hold is expected at 0 on every server, and the admitted outcome rises in about 1.5 percent of server-runs. In the R2 arm 8 of 200 runs have a stretch of 1 s or more | the refused outcome of `ravel_ingest_head_hold_total` does not rise on 3 of 3 servers in both R1 arms; the admitted outcome, the held seconds and the highest `ravel_ingest_queued_flushes{signal="logs"}` are reported. The drill has no OTAP sender. The hold's refused count is the refusal itself on HTTP and OTLP gRPC, and it stands in for a closed OTAP stream, which the cell does not observe. The refused requests and the client's dropped lines are reported beside those of cell R1's "today" arm | predicted: generative replay with a synthetic fault, 20 and 200 seeds. The replay does not model the hold, and the arm with `--store-scheduling` is not modelled |
| K | healthy store, no fault in the proxy, the hold on. Two configurations: `--shards 2`, which ADR-3718 traced (hold limit 16 at 8 permits, 32 at 16), and the default `--shards 4` (32 and 64). Two arms in each, set by flag and stamped: 8 logs permits with `--ingest-budget-refund request`, and 16 with `piece`, which is what ships (test B2). The cell is defined by a state and not by a rate. The 8-permit arm at a rate is in one of three states over its 10 min, and the three leave no gap. It is not loaded when fewer than half of the seconds have at least 10 deferred triggers, or when `ravel_ingest_queued_flushes{signal="logs"}` is at or above shards x 7 in fewer than half of the seconds. Otherwise it is collapsed when the queue is above shards x 8 in at least half of the seconds, and loaded when it is not. The loaded rate `L` of a configuration is the lowest fixed rate, from 160,000 lines/s upward in steps of 20,000 after a start burst of the generator's full queue, at which the 8-permit arm is loaded. If the arm goes from not loaded to collapsed between two adjacent rates, the step between them is halved, at most 3 times (to 2,500 lines/s). If no rate the generator reaches loads the node, the pod's CPU limit is lowered a core at a time, at most 3 times, and the ladder is run again. When both searches end with no loaded rate in a configuration, the cell stops for that configuration and the owner rules on gate K with the traces of the nearest rate on each side (owner decision 2). Then: both arms for 10 min at `L`, both at 140,000 lines/s, and one run at `L` less 10,000 with the 8-permit arm's settings and `--ingest-hold-max-wait 0` as the node's reference | 0 | at 8 permits on two shards ADR-3718 traced the loaded state at 160,000: the queue at its cap (15 to 16 of 16) and 15 to 27 deferred triggers a second, against 0 to 0.1 a second at 140,000; healthy nodes had 6.4 cores busy and collapsed ones 8.0. On four shards the state was not traced. In run R2 at 140,000 on four shards the flushes open at once were 2.7 at the mean and 8 or 9 at most against a limit of 32, A and D deferred no trigger from 10:52Z to 10:59Z, and the server pods used 2.55 to 2.63 cores. So a four-shard node is not expected to be loaded at 160,000, and `L` there is not predicted | not modelled: ADR-3718's plant has no permits in it | the 8-permit arm at `L` is loaded as the Fault cell defines it, or the cell is void for that configuration and proves nothing. Reported beside it: the highest queue value of the 10 min (ADR-3718 saw 15 to 16 of 16), the share of seconds with at least 10 deferred triggers (ADR-3718 saw 60 to 63 percent), and the cores busy beside 6.4 and 8.0. Then, in each configuration: the stored rate of the 16-permit arm at `L` is at least 0.95 of the node's stored rate at `L` less 10,000 with the hold off, and at least 0.95 of its own 8-permit arm; at 140,000 the server is clean in both arms; the hold's refused count in the 16-permit arm is no higher than in the 8-permit arm. The queue depth and the deferred triggers a second of the 8-permit arm are pre-registered and reported beside the stored rates | `docs/adrs/3718-cpu-aware-ingest-admission.md:341-347` for the two-shard node and its cores, `:466` for the 0.95 bar and `:496-503` for the loaded state; measured 2026-12-27 for the open flushes of run R2, computed again from the logs with a script, and for the cores and deferred triggers, taken from the run's query results (a different image and basis than ADR-3718's cores); the 10 deferred triggers in a second are chosen for this cell: they were the rule of ADR-3718's first image (`:496-498`), and the shipped hold needs 1 (`services/ravel-server/src/ingest_hold.rs:39`), so a node with 1 to 9 a second can be held while this cell calls it not loaded; shards x 7 is read in the code: a lone tenant at its share is deferred before the queue cap is tested, so it has 7 spawned flushes a shard, 14 of 16 on two shards and 28 of 32 on four, and only backstop flushes take the queue higher (`crates/ravel-ingest/src/log_shard.rs:3368-3389`, `:3396`); the drill has one tenant. predicted: chosen for the 10 min, the half of the seconds in each of the three tests, "above shards x 8" as the mark of the collapsed state (ADR-3718 saw 40 to 51 against a cap of 16), the steps, the 3 halvings and the 3 CPU steps, `L` less 10,000 in place of ADR-3718's 150,000 against 160,000, the second 0.95 and the comparison of refused counts |

Cell M has no metrics leg: the metrics default does not move in this ADR
(decision 3). The follow-up that proposes the move names a generator and a
rate for its own memory cell. Cell M runs in `--mode all` because only that
mode has a reserve to compare with. A gateway pod holds the same bytes with
nothing reserved for them, so the working set this cell reports is also the
figure that `docs/guides/kubernetes.md` gives for a gateway pod's memory
limit at a full ceiling.

Which result changes the design:

| Result | What it means | What changes | Source |
|---|---|---|---|
| S after's gauge is more than 0.5 of S today's at the second cell S names | the charge rule is not what this ADR says | decision 1 is withdrawn | `crates/ravel-ingest/src/budget.rs:17-30` |
| S stops admitting with no refusal in both arms | the refund rule does not decide what one stalled shard does to the client: something ahead of the budget stops admission in both. Decision 1 still lowers the gauge for this shape, and the gate is judged on that ratio | cell S passes on the gauge ratio. The benefit for one stalled shard is then stated as a lower gauge and not as a ridden stall, the 22.0 s rows are removed, and the issue for the stop carries the client's wait | rebuilt from the logs of 2026-12-27 with a script (`armA.py`, `armA2.py`) |
| N2 today is clean on 3 of 3 | a real server does not fill by the request rule at this share | the defaults do not move; the charged rate (cell B) and the flush phases are checked first | predicted: flush-rule model, in which every run refuses |
| N2 or N4 after refuses on 2 or 3 of 3 | the model's capacity is too high | the state stamp is checked, then the phase split; if it stands, the next lever is chosen by the prober's result | predicted: flush-rule model. Two of three is chosen: one server's miss is run again and two stop |
| N4 after is clean and shows deferred triggers in more than one 20 s scrape interval, or objects over 1.2 MB | the tenant's share of 15 flushes a shard is reached before the ceiling is. At 0.20 the model expects deferred triggers (78 of 100 runs), so this row is the expected outcome of that step; at 0.05 and 0.10 the model has none | a follow-up ADR proposes a higher logs count, and the owner rules on it as on owner decision 2. Nothing moves here. The ceiling is reached at 18.4 windows a shard, so no count above 20 can matter at 512 MiB | 1.2 MB is the size over which C's 11 grown objects were counted, measured 2026-12-27; 18.4 is predicted: arithmetic; "more than one interval" is predicted: chosen |
| FF inside its bands | a store fault of up to 120 s costs refusals and no acknowledged row, at either permit count. What 16 permits cost in a full failure is about twice the requests to a store that is already failing | the owner rules on 16 against 8 with the measured request rates and refusals | predicted: `models/ff_time.py` |
| FF's request rate is outside its band | the backoff model is wrong for this client or this proxy | the proxy's delay and the two backoff rules are read again and the step is run once more. If the figure stands, the cost tables of this ADR are corrected from it before the owner rules | predicted: `models/ff_time.py` |
| FF abandons a flush or loses an acknowledged row in any step | the retry rule does not hold on a cluster | stop; both logs defaults stay, and the finding goes to issue #5664 | the rule of PR #5678 |
| FF at 16 permits drains later than at 8 by more than 5 s, by the median of the three servers, in any fast step. The time runs from the end of the step's window to the first successful data PUT of the last flush that was open in the window | the extra flushes slow the drain after a fault | reported to the owner beside the request rates; no gate rests on it | predicted: chosen. The model has the last of 60 flushes start its successful request 2.4 to 2.6 s after the recovery at the median and that of 28 at 1.8 to 1.9 s, for faults of 10 s and more |
| R1 today drops under 289,144 lines on all three servers | the injected fault is lighter than the event, which is what the model expects: at these shares it drops 0 lines at the median on today's settings and reaches C's 578,288 in 1 run of 200 | the "after" arm is reported as "a fault at the shares measured on C", in the report and in every document that cites it. Arms R1c and R2 are the ones read for a fault with the event's loss, and neither has a band | predicted: generative replay with a synthetic fault, 200 seeds (`r1drop.py`); 289,144 is half of 578,288, predicted: chosen |
| S today stops admitting with no refusal | one stalled shard stops admission for all four before the ceiling is reached, as on arm A. The 5.4 s to a refusal is then not today's behaviour, and what the refund by piece changes for this shape is what cell S's "after" arm shows and not the arithmetic | the cause is read from the mailbox figures of the cell before task 10's documents are written; the 5.4 s and 22.0 s rows, the sentence of task 10 and owner decision 1 are corrected from the cell; an issue is opened for the stop itself, which is today's code | rebuilt from the logs of 2026-12-27 with a script (`armA.py`); `crates/ravel-ingest/src/log_router.rs:1355` |
| R1 after is clean and shows deferred triggers on 2 or 3 servers, or more than 102 on one, or a peak of 445 MB or more | the tenant's share of 15 flushes a shard is reached at the shares measured on C more often than the model has it (a deferred trigger in 6 of 200 runs) | reported; no default changes for that reason. The state stamp and the realised shares are checked first. It counts with cell N4's row below toward a follow-up on a higher logs count | predicted: generative replay with a synthetic fault, 200 seeds; 1 - 0.97 cubed is 0.087 for a cell of three servers under the old band of exactly 0 |
| R1 after refuses, or drops lines | a fault at the shares measured on C is not ridden at 512 MiB, where the model rides it in 20 of 20 runs and in 200 of 200. The model's fault is lighter than the event on today's settings, so a refusal here is a stronger finding than the model allows for | the state stamp and the phase split are checked; no default changes for that reason; the prober's result decides between a second request and a larger ceiling, each in its own ADR | predicted: generative replay with a synthetic fault |
| R2 or T after refuses, or drops lines | a fault heavier than the shares measured on C is not ridden at 512 MiB | reported; no default changes for that reason; the same two levers | predicted: generative replay; R2's share is fitted to C's loss |
| M is over 1,024 MiB or kills the pod, in any leg | the reserve does not cover the ceiling and the encode side at that size | neither logs default moves, an issue is opened for the reserve on small hosts, and the owner rules again with the figures of all four legs (owner decision 2). In M1 it is a finding against today's code, and the model's range for M1 (789 to 1,158 MiB) allows it | `crates/ravel-maintain/src/config.rs:1232` |
| H refuses the healthy tenant while the stalled tenant's unwritten rows are above half the ceiling | one tenant's fault takes the buffer from another | a per-tenant share is opened as its own ADR | predicted: chosen; half the ceiling has no measurement behind it |
| SS shows a hold refusal in an R1 arm | the refund by piece at 8 permits reaches the flush-backlog hold. On HTTP and OTLP gRPC that is a refused request after a wait of up to 1 s. On a server built with the `otap` feature and started with `--otap` it also ends OTAP metrics streams, which the cell does not observe | the rule keeps resolving `Request` under 16 permits on a server that serves OTAP. For a server that does not, the owner rules on task 10x with the cell's refused requests and dropped lines beside those of cell R1's "today" arm (owner decision 7). `docs/ingest.md` tells a `--store-scheduling` deployment that it keeps today's behaviour, and that `--max-inflight-flushes-logs 16` there means up to 60 open flush store calls for logs, 32 more than today, against 64 foreground permits. A follow-up decides whether `--store-fg-permits` rises by those 32 | `services/ravel-server/src/otap_grpc.rs:205-216`, `services/ravel-server/src/ingest_admission.rs:1053-1065`; 60 and 32 are predicted: arithmetic, 15 x 4 and 60 less 28 |
| K's 8-permit arm is not loaded at any rate the generator reaches, at the pod's full CPU limit | the node cannot be brought to the state the hold exists for by rate alone | the cell is void, not passed. The CPU limit is lowered a core at a time, at most 3 times, and the ladder run again; task 11 waits for it | `docs/adrs/3718-cpu-aware-ingest-admission.md:496-503`; the 3 is predicted: chosen |
| K's 8-permit arm is never loaded: every rate is not loaded or collapsed after 3 halvings of the step and 3 CPU steps | the loaded state is narrower on this node than the search can hit, or it does not exist at four shards | the cell stops for that configuration. The owner rules on gate K with the traces of the nearest rate on each side: accept 16 permits on the 140,000 lines/s arms and the other configuration, or keep 8 (owner decision 2). Task 11 waits for the ruling and for nothing else from this cell | predicted: chosen |
| K misses at 16 permits, in either shard configuration | twice the hold's limit does not keep a loaded node out of the collapse, or 16 permits lower the stored rate under CPU load | the logs default stays 8 and the exception of decision 3 (task 10x) applies; a follow-up decides whether logs gets a hold limit of its own | `docs/adrs/3718-cpu-aware-ingest-admission.md:496-503` |

The prober, for the second request. The command `ravel-cli store
probe-create`, on the store crate's own client, in the servers' zone,
against its own bucket, run for each backend before anything is built for
that backend. It writes 0.78 MB objects with create-if-absent under four
prefixes at 25 PUTs a second or more. Three arms:

1. **Natural pairs.** When a PUT has been open 1 s it sends the same bytes
   to the same name and leaves the first open, and it sends one PUT to a
   fresh name at the same moment as the control. About 700,000 PUTs give
   100 pairs.
2. **Forced overlap.** The first create is stalled before its last bytes
   are sent, and the second create is sent meanwhile.
3. **Late landing.** A hung create is dropped and its name is read every
   10 s for 70 minutes.

After every 412 and every 409 the prober reads the name.

The 1 s, and the 5 s after which the third arm drops a create, run from the
moment the request is handed to the HTTP client, so a wait for an access
token is not counted. Three creates are a pair only when the second request
and the control were both sent while the first was open, and the first got a
connection. The time the first spends connecting counts as open: one that
connects after the second request was answered still makes a pair, and one
that never connects does not. Creates that are no pair are in no count. The
pairs of the second arm decide nothing, because its first create gets its
last bytes only when the second has ended.

The verdict is read from counts in the first 100 pairs. In ordinary hours
the control is over 1 s in 0.7 to 2 percent of cases, so 100 pairs give 1
or 2 slow controls. Five pairs separate the first reading from the second
(5 against 10). At a true rate of 2 percent, 100 pairs show 6 or more slow
second requests with probability 0.016, and at a true rate of 15 percent
they show 5 or fewer with probability 0.002.

A second request that the first holds ends with it, and can do so within 1 s.
So the prober also counts the pairs in which the second request ends within
0.3 s of the first. That count has a chance level. The second request and the
control are both sent when the first create has been open 1 s, and a first
create that ends soon after that ends within 0.3 s of any fast request sent
then, on any name. The control measures how often. The excess is the number
of pairs in which the second request ends within 0.3 s of the first, less the
number in which the control does. It can be negative, and then it counts as
at most 5 percent.

A high excess is read over 300 pairs only. Take a second request and a
control that end with the first at the same rate, independently. An excess of
10 percent or more then comes by chance with probability 0.089 in 100 pairs
and 0.008 in 300, at a rate of one half, which is the worst case. When the
first holds the second in one pair of five, 300 pairs show an excess of 10
percent or more with probability 0.86 at a chance rate of 0.3 and 0.996 at
0.1. The four are exact: with chance rate q and held share h the second
request ends with the first at rate s = h + (1 - h)q and the control at rate
q, a pair adds 1 to the excess with probability s(1 - q) and takes 1 off with
probability q(1 - s), and the trinomial is summed over every excess of 10
percent or more.

| Result in the first 100 pairs | Reading | What changes | Source |
|---|---|---|---|
| The same-name second request is over 1 s in at most 5 pairs, it is answered (2xx, 409 or 412) and ends before the first in 90 pairs or more, and the excess is at most 5 | it behaves like a request on another key | a follow-up ADR may add a second request in the form of decision 6 | measured 2026-12-27 for the control's rate; predicted: chosen for the 5, the 90 and the excess of 5 |
| It is over 1 s in 10 pairs or more, or the excess is 10 percent or more over 300 pairs. 100 pairs never select this row on the excess alone | the name, or the first request in progress, holds the second | decision 6 stands; the next lever is the ceiling | predicted: chosen for the 10, the 0.3 s and the excess of 10 percent; predicted: arithmetic for the 300 pairs. On C the two proxies were 35.4 and 37.5 percent, measured 2026-12-27 |
| It is over 1 s in fewer than 10 pairs, and it is over 1 s in 6 or more or the excess is 6 or more | not decided | the prober runs on to 300 pairs, and the same shares decide: at most 5 percent, or 10 percent or more. From 300 pairs a share or an excess over 5 and under 10 percent has no row, and when no other share has one the run is undecided | predicted: chosen |
| The second request and the control are both over 1 s in the same pair, in 10 pairs or more | the hang is tied neither to a name nor to a connection | decision 6 stands | predicted: chosen |
| Any 409 on GCS | an `AlreadyExists` with no stored object is possible on GCS | no second request before the adapter change; the adapter finding is fixed first. The row does not decide a run whose shares decide nothing | `crates/ravel-object-store/src/gcs.rs:570-575` |
| A 412 and no object under the name | a 412 is not proof of a stored object on that backend | stop; that goes to the qualification suite | `docs/object-store-contract.md:1144-1145` |
| Two creates of one name both answer 2xx | the store breaks create-if-absent | stop; that goes to the qualification suite | `docs/object-store-contract.md:1517-1519` |
| A dropped create lands more than 60 s after it was dropped | reported; one that lands after 65 minutes is evidence of the late-create exposure | the reader's behaviour on a re-created commit record is settled before any second request | 65 minutes is the 3,600 s flush lifetime and the 5 minute clock-skew allowance (`crates/ravel-ingest/src/config.rs:943`, `crates/ravel-maintain/src/config.rs:1093`); the 60 s is predicted: chosen |

The prober sees ordinary hours. The slow requests of ordinary hours are a
different population from a fault's: 93 of the 108 long hangs with no error
in the run followed a compaction start. A pass says that the store does not
make a second create wait for the first. It does not measure shared fate in
a fault with 5xx answers; the first real fault after a second request ships
would be that measurement.

The sentence for `docs/ingest.md` (task 12), with the figures of cells O
and N4 for the settings that ship: "At 140,000 log lines/s on an 8-core
host, with the settings a default start resolves (R, P flush permits for
logs, a ceiling of 512 MiB), the client got no answer other than 2xx and
dropped no line, and the server counted no refusal and no lost acknowledged
row, during a full store outage of up to T seconds, and while up to a share
p of upload requests hung for 5 s and failed, for D seconds. A crash at
that moment loses at most the ceiling, S s of input at this rate.
Measured on GCS through a fault proxy in the pod, with those settings set
by flag, three servers, YYYY-MM-DD." R is the refund rule in words and P
the logs permits. S is the ceiling over cell B's measured charged bytes a
line at this rate (5.9 by the first pass's 649.8 B, computed once). T is the largest step of cell O and p the largest share
of cell N4 at which all three servers were clean as defined above, and D is
180.

The drill is not run again on the image that ships. Its figures stand for
that image when a start of it with no refund flag and no permit flag prints
the same refund rule, permits, queue cap and hold bound for the logs
router, and the same ceiling, as the stamp of the drill arm the figures
come from. The metrics and span routers carried no load in the drill, and
their rule differs by construction where the drill set `piece` by flag.
Task 12 records both startup lines. If they differ, the sentence is not written from those figures. The
sentence does not say "default settings" alone, because the drill sets the
rule and the permits by flag and pins the four flags that the proxy's
loopback endpoint would change.

The sentence is written from the arm whose stamp matches what a default
start of the shipped image resolves, and task 12 says which of the three it
is:

- **`piece` and 16**, the "after" arm, when tasks 10 and 11 have landed.
- **`piece` and 8**, the third arm, when task 11 was stopped (by the
  owner's ruling 2 or by gate K) and task 10x has landed for the server the
  sentence describes. Its p is the largest share of cell N4 at which all
  three servers of that arm were clean; the model has that at 0.10 for the
  byte budget and has no hold in it.
- **`request` and 8**, the "today" arm, when neither task 10x nor task 11
  has landed: a gate stopped task 10, or test A2t failed, or the owner
  ruled against task 10x. R is then "refund by request" and P is 8. If
  test A2t failed, the drill image has no flag of task 3 and no startup
  fields of task 4; the stamp is then the image's commit and its command
  line, and task 12 compares those with the image that ships. Its p
  is 0.05 when all three servers were clean in cell N4's "today" arm at
  0.05, with D as 180. When they were not, it is the 0.05 of cell N1 with D
  as 18, and when N1's "today" arm was not clean on three servers either,
  the clause on hung requests is left out and the sentence says that a
  share of 0.05 for 18 s was refused.

Task 10x owns the sentence when it lands after task 12 and changes what a
default start resolves: its pull request rewrites the sentence from the
third arm and records the two startup lines, as task 12 does. When task 11
has landed, task 10x changes no default start and leaves the sentence as it
is.

## Why it is safe

**Decision 1.**

- Admission is the same single compare-and-swap. A request is admitted or
  refused whole, before any shard is sent anything.
- The parts add up to the charge and each part is refunded once, by the
  same `Drop`. The gauge returns to its baseline when every flush has
  ended, as today.
- A part is refunded at the point where the whole charge is refunded today
  for a request with one shard: when `run_flush` returns. A row's charge is
  therefore held for as long as the row is in
  `ravel_ingest_acknowledged_rows_unwritten`. A refund at the data PUT, at
  the seal or after the encode would break this. Test A2 fails for such an
  implementation, and so does T1b, which runs with permits that do not
  bind and asserts at an instant inside the hold that the gauge equals the
  charge of the unwritten rows.
- A refunded byte is a freed byte, for the types read. A columnar log piece
  owns its buffers (`crates/ravel-logseg/src/columnar_batch.rs:155`). A log
  row's `stream_attrs` is shared by the records of one stream, and a stream
  routes to one shard (`crates/ravel-otlp/src/logs_normalize.rs:76-88`). A
  metric point's label set is shared within one series run, and a series
  routes to one shard (`crates/ravel-ingest/src/value.rs:70-76`). An
  exemplar owns its labels and routes by its series
  (`crates/ravel-types/src/exemplar.rs:32-40`,
  `crates/ravel-ingest/src/router.rs:1049`). A span owns its strings and
  routes by its trace id
  (`crates/ravel-otlp/src/traces_normalize.rs:115-130`,
  `crates/ravel-ingest/src/span_router.rs:650`). On the hand-back paths of
  metrics and spans every charge is cloned to each target
  (`crates/ravel-ingest/src/shard.rs:2256`,
  `crates/ravel-ingest/src/span_shard.rs:1293`), as on logs. No allocation
  is shared across targets there. In `hand_back` of `shard.rs` the points of
  one series share one label set, and a series has one target. In `hand_back`
  of `span_shard.rs` the spans are moved, and a `NormalizedSpan` owns its
  fields.
- The worst case does not move. A full outage fills the ceiling with rows
  that are not stored today. After the change a partial fault can do the
  same, where today part of a full gauge is charge for rows already freed.
  Not every charged byte is a resident row: a flush in its PUT has dropped
  its rows and holds the encoded object, so "all resident" overstates the
  memory and errs on the safe side. The
  reserve of ADR-1170 is sized for the ceiling in `--mode all`; a gateway
  has no reserve. Cell M measures it on a small pod, in a full outage on
  today's settings and in the partial fault that only decision 1 lets fill
  the ceiling, because the drill host has 32 GB and no cgroup limit.
- Metrics and spans keep the request rule by default, so nothing above
  changes for them until a follow-up moves them.

**Decision 2.** A flush window is charged from the moment it leaves the
actor, queued or running, so permits add no buffered memory (ADR-2708 D3).
What they add:

| Cost of 16 permits on logs | Value | Source |
|---|---|---|
| Open flush store calls, logs, lone tenant | 60, from 28 | predicted: arithmetic, 15 x 4 shards |
| Open flush store calls, logs, several tenants | 64, from 32 | predicted: arithmetic, 16 x 4 shards |
| Encoded log objects held through their PUTs | 47 MB, from 22 MB, at 0.78 MB an object | predicted: arithmetic. The rows and the writer's copy move into the encode job and only the object and the charges leave it (`crates/ravel-ingest/src/log_shard.rs:1497-1590`, `:1697`) |
| Encode-side memory by ADR-2708's modelled limit, twice the charged bytes of the flushes executing at once | 876 MB (835 MiB), from 409 MB (390 MiB) | predicted: arithmetic, 2 x 60 and 2 x 28 windows of 7.30 MB; `docs/adrs/2708-due-diligence-p1-fixes.md:182-187` |
| Memory at which the reserve covers the baseline, the ceiling and that limit in `--mode all` | 6.3 GiB, from 4.5 GiB. On a 4 GiB pod the sum is 579 MiB over the 1,024 MiB reserve, from 134 MiB over | predicted: arithmetic, 256 + 512 + 835 MiB and 256 + 512 + 390 MiB against a quarter of memory; `crates/ravel-maintain/src/config.rs:1232` |
| Limit of the flush-backlog hold for logs, with `--ingest-hold-queued-flushes` unset | 64 queued flushes at 4 shards, from 32; set by ADR-3718 from traces at 8 a shard and not measured at 16. With the flag set the limit is the flag's value and logs keeps 8 permits unless that value is at least shards x max(`--max-queued-flushes`, 16) | `services/ravel-server/src/ingest_hold.rs:249` |
| Requests added while the store answers | none: one store call for a PUT | `crates/ravel-ingest/src/log_shard.rs:2042` |
| Requests a second to a store that fails every PUT at once, logs, lone tenant, for as long as the fault lasts | 148, from 69, at a 20 ms round trip (155 and 72 at 2 ms); the quiet rate is 25 | predicted: `models/ff_time.py`, mean after the first 60 s of a 600 s fault. In the first seconds, before ingest's own backoff has grown, the rate is higher: the earlier model gave 190 and 89 |
| Requests a second to a store that gives no answer, logs, lone tenant | about 2.9, from 1.3 | predicted: arithmetic, one 20 s request and a mean backoff of 1 s for each of 60 and 28 flushes |
| Acknowledged rows held by flushes with a permit while every PUT fails | 438 MB, from 204 MB | predicted: arithmetic, 60 and 28 windows of 7.30 MB. They are stored when the store answers before the flush deadline. A crash loses them, inside the ceiling |
| From the store's recovery to the successful request of the last such flush, after a fault of 10 s or more | 2.4 to 2.6 s at the median, 4.6 to 6.5 s at the 95th percentile, from 1.8 to 1.9 s and 4.1 to 5.3 s | predicted: `models/ff_time.py`; the store client sleeps up to 15 s between two requests, and one flush in 20,000 draws waited 14.6 s |

The two memory rows disagree, and neither is measured. ADR-2708 writes its
limit as a model, "held while the rows' charge is still outstanding". The
code read here frees the rows and the writer's copy when the encode job
returns, so a flush that waits on a PUT holds its object and its charge,
and the twice-the-charge figure applies to the flushes that are in their
encode at that moment. Cell M runs at 16 permits and reports the working
set against the 1,024 MiB reserve, which settles it for a 4 GiB pod.

**A failing store and the flush deadline.** A create PUT that gets no answer
is not retried inside the store client: it returns `Timeout` after one 20 s
request. A PUT that is answered with a retryable status is retried inside
the client up to ten times. In both cases ingest then calls again, with a
backoff of at most 2 s, until the flush deadline. A flush that holds a
permit keeps it, and its charge, for that whole time. A buffer that is
deferred and a backstop flush parked on the tenant semaphore make no call.
So the two PUT calls of a flush ride out a retryable fault that is shorter
than the deadline, at 8 permits and at 16. The buffer fills, and the server
refuses new writes until flushes finish.

One step of a flush does not ride out a fault. A flush that must first raise
the compat fence on its bucket's provisioning record is refused on one
retryable error of that step, and its acknowledged rows are lost
(`crates/ravel-ingest/src/compat.rs`, `ensure_fenced`; issue #5677). It
applies only when the object is written above the format baseline and the
cached record does not carry the epoch yet. During a store fault acknowledged
rows are also lost by a fault that outlasts the deadline, by an error that is
not retryable, by a count limit set with `--flush-put-retry-max-attempts`,
by a graceful shutdown cut at `--shutdown-timeout`, and by a fault that also
fails the store's reads for long enough. `docs/consistency-model.md` numbers
every case, those that need no store fault included.

**What a fault past the deadline costs, by permit count.** The deadline is
each flush's own and starts when its permit is granted. When the first
flushes expire, about an hour in, only the flushes that hold permits are
dropped: 204 MB at 8 permits and 438 MB at 16. A parked flush gets its
deadline when it is granted, and a deferred buffer has none yet. So a fault
that ends soon after the first expiry loses about twice as much at 16
permits. Each expiry refunds its charge, new rows are admitted and
acknowledged, and they can expire in turn, so a fault of several hours can
lose more than the ceiling at either count.

Tenant isolation is the same in kind: a stalled tenant leaves one permit of
sixteen where it left one of eight. What the retry rule changed is for how
long: one flush can now hold a permit for up to an hour, and a tenant whose uploads
all fail holds its share of a shard for as long as the fault lasts. After
3,559.8 s at its share the shard refuses new writes for every tenant on it
(`docs/ingest.md`, the flush deferral cap).

**All decisions.** No request is added for a flush: a flush sends the
requests it sends today, in the same order. With 16 permits more flushes
are open at once, so more requests are open at once and more are sent each
second to a store that fails every PUT (the cost table above). No request
is dropped that is not dropped today, and the commit PUT still starts only
after the data PUT has succeeded. Every outcome of a store call is handled
by today's code. The TLA commit model has nothing to add for this ADR. Task
13 added one action, a create that lands late, to check today's exposure. It
found an invariant violation in today's design, which is not caused by this
ADR ("Reported, not changed").

## What the benefit rests on, and what it does not show

| Claim | Rests on | Source |
|---|---|---|
| The gauge holds whole requests | code at both commits; the rebuild of the gauge at seven scrapes with no fitted constant; arm A's stall | measured 2026-12-27; `crates/ravel-ingest/src/budget.rs:24-30`; first pass, inputs lost |
| The rebuild does not depend on its two constants | by request it stays within 14 percent of the gauge on C and D and 23 percent on E over three seal offsets and three calibration windows; by shard it stays at 94 to 157 MB | measured 2026-12-27; first pass, inputs lost |
| On the four servers that lost nothing, a ledger by shard holds 2.4 to 2.7 times fewer bytes at the peak | the logs' own commit times, counted both ways | measured 2026-12-27; first pass, inputs lost |
| The ratio shrinks when all four shards have stuck flushes at once | 1.4 in the log-driven replay of C with admission not cut short, 1.5 to 1.9 in the generative one; 1 when the same flushes hang on every shard (fixture C4) | predicted: replays of C; first pass, inputs lost |
| Seven slots a shard reach 38 percent of the ceiling | arithmetic on the measured window charge | predicted: arithmetic |

No model here shows that a repeat of C's fault is ridden with no refused
request. Two replays bracket it. The generative replay draws each request
from the requests C's log shows starting in the same second; on today's
code it gives half to two thirds of C's measured loss, so it understates.
The log-driven replay commits each row's flush when C's log says it did; it
assumes that nothing new would have been stored in the last five seconds,
so it overstates, and it cannot model a change of permits. Both draw C's
worst seconds from the 47 requests named in the Context. Both have an
encode time in proportion to a flush's input, and neither models
contention on the write gate.

| Setting, replay of C's fault at 512 MiB | Generative replay | Log-driven replay | Source |
|---|---|---|---|
| Today | 20 of 20 and 40 of 40 runs refuse; 386,000 and 334,000 lines dropped at the median | 493 to 667 requests refused; 582,000 to 610,000 lines dropped (measured: 729 and 578,288) | predicted: replays; measured 2026-12-27; first pass, inputs lost |
| Decision 1 at 8 permits | 17 of 20 and 35 of 40 runs refuse; one run of the 40 drops lines; 1,925 deferred triggers | 204 to 231 refused; 84,000 to 132,000 lines dropped | predicted: replays; first pass, inputs lost |
| Decisions 1 and 2 | 12 of 20 and 25 of 40 runs refuse, a median of 8 requests on seeds 0 to 19 and of 28 on seeds 100 to 139; none drops lines; peak 536 (475 to 537) MB | not modelled | predicted: replays; first pass, inputs lost |
| The same with no ceiling: the peak | 546 to 552 (475 to 653) MB | 841 to 858 MB | predicted: replays; first pass, inputs lost |
| Decisions 1 and 2 at 768 MiB (not decided) | 0 of 20 and 0 of 40 refuse | 46 to 91 refused, none dropped; 1 GiB refuses none | predicted: replays; first pass, inputs lost |
| Decisions 1 and 2 with a second request whose shared fate is C's own (not built) | 0 of 40 refuse; peak 315 (248 to 381) MB | not modelled | predicted: replay; first pass, inputs lost |

So after decisions 1 and 2 a fault as heavy as C's can still refuse
requests at 512 MiB, and by the log-driven estimate its client can still
drop lines. The levers that close it are a second request or a larger
ceiling. Each has a cost this ADR does not accept on today's evidence, and
"Measured first" says which result opens which.

The same replays on the other four servers, with decisions 1 and 2: no run
refuses, and the peaks are 158 to 256 MB at the median. From the logs with
no store model, a refund by shard takes those servers from 325 to 475 MB to
138 to 181 MB (first pass, inputs lost; the second rebuild gives 346 to 496
and 144 to 186 MB). The replays of this section read the first pass's parse
of C's log and cannot be run again.

## What a crash or a failing store can lose

At 140,000 lines/s and the default ceiling.

| State | Before | After | Source |
|---|---|---|---|
| Steady, gauge | 44.5 MB | about 36.5 MB | measured 2026-12-27; predicted: rebuild by shard; first pass, inputs lost; the second rebuild reads 43 to 45 MB and 33 to 34 MB |
| Steady, rows not stored | about 56,000 lines, 0.4 s of input | the same | predicted: arithmetic, 36.5 MB / 649.8 B |
| Crash at the ceiling in a partial fault like C's | 314,000 to 371,000 lines, 2.2 to 2.6 s | up to 826,000 lines, 5.9 s | predicted: arithmetic on 204 to 241 MB, measured 2026-12-27; first pass, inputs lost |
| Crash at the ceiling in a full outage | 826,000 lines, 5.9 s | the same | predicted: arithmetic |
| One shard whose uploads all stall, if admission continues: when the ceiling is reached, and whose rows fill it | 5.4 s; about a quarter of the 512 MiB is that shard's rows | 22.0 s; the whole 512 MiB can be that shard's rows, the oldest 22 s old | predicted: arithmetic. Not measured: on arm A admission stopped about 4 s into such a stall, at 0.75 of the ceiling, with no refusal. Cell S and leg M3 measure it |
| No crash: every PUT fails retryably, or gets no answer, for less than the flush deadline | none from the two PUT calls; new writes are refused once the buffer is full. A flush that has to raise its bucket's compat fence during the fault loses its rows (issue #5677) | the same | the retry rule of PR #5678; `crates/ravel-ingest/tests/store_fault_ride_through.rs` rides out a 30 s fault |
| No crash: the fault outlasts the flush deadline (3,600 s after the permit's grant, cut at one hour after the end of the ingest hour), at the first expiry | 204 MB, 315,000 lines: the 28 windows that hold permits | 438 MB, 674,000 lines: 60 windows | predicted: arithmetic, windows of 7.30 MB; `docs/ingest.md`, `max_flush_lifetime` |
| The same, when the fault goes on | the rows of each further flush that reaches its deadline; not limited by the ceiling over several hours | the same | the refund at the flush's end (`crates/ravel-ingest/src/budget.rs`) |
| Bound by time | none before the ceiling | none before the ceiling; the age is exported | `crates/ravel-ingest/src/config.rs:1162-1168` |

Four statements follow, and each is the owner's to accept.

- At the same flag, a crash during a partial fault can lose more than it
  could: up to what a crash during a full outage loses today. The ceiling
  is reached later and by fewer faults.
- A retryable store fault shorter than the flush deadline loses no
  acknowledged row to the two PUT calls while the server keeps running,
  whatever the permit count. The compat fence step is the exception (issue
  #5677).
- A fault that outlasts the deadline drops the rows of the flushes that hold
  permits: about twice as many at 16 permits as at 8 when the first ones
  expire, 438 MB against 204 MB. After decision 1 a fault on one shard or one
  prefix can hold up to the whole ceiling, where it held about a quarter. A
  429 leaves the rows with the sender; an abandoned flush does not.
- With 16 permits a store that fails every PUT gets about twice the requests
  it gets with 8, for as long as it fails: 148 against 69 a second in the
  model.

A deployment that may lose no acknowledged write runs
`--required-ingest-mode strict` (ADR-5479).

## Rejected alternatives

- **A second store call raced in ingest.** It sits above the store client's
  retry loop, so its timer cannot tell a hang from a backoff, and at that
  level a 412 and a 409 are the same `AlreadyExists`. On S3 and Azure a
  create conflict whose HEAD fails terminally is an `AlreadyExists` with no
  stored object (`crates/ravel-object-store/src/s3.rs:2309-2317`), and
  "first success wins" would drop the real upload.
- **A second request in the connector, now.** The form of decision 6. Not
  built because its benefit in a fault rests on an unmeasured figure, the
  two proxies put C above the level at which the replay stops riding the
  fault, and on GCS a 409 that a dropped request causes would be read as a
  stored object.
- **Cut a slow request off and send it again.** Outside the fault 485 of
  1.58 million data PUTs took over 1 s, and 23 requests hung about 10 s and
  failed; for 21 of them the retry found the object already stored. A
  cut-off sends again what would have
  succeeded, each one is a dropped request the store can still apply, and a
  large object on a slow link has to be able to finish.
- **A shorter request timeout for ingest.** One client, one timeout and one
  retry configuration serve ingest, queries and maintenance
  (`services/ravel-server/src/store.rs:609`).
- **Hold a request at the head when the buffer is nearly full.** The
  flush-backlog hold of ADR-3718 could take a second cause at 15/16 of the
  ceiling. In the log-driven replay it reads fewer bodies that are then
  refused (13 to 176 in place of 212 to 231, depending on the client's
  request time) and changes nothing in the lines dropped (88,000 to 106,000
  against 84,000 to 132,000). The threshold has no measured basis. On a
  server that serves OTAP metrics (the `otap` feature and `--otap`) a hold
  refusal ends the stream, where a byte-budget refusal nacks one batch and
  keeps it (`services/ravel-server/src/otap_grpc.rs:205-216`); on HTTP and
  OTLP gRPC it is a 429 or `RESOURCE_EXHAUSTED` after a wait.
  And a held request that is then admitted would count as "not refused"
  while the sender waits. If it is proposed again it must not apply to OTAP
  batches, must have its own off value, must try the charge when the wait
  ends, and needs a drill cell that switches it on one image with at least
  500 senders.
- **A larger ceiling now** (768 MiB from 4 GiB of memory, or 1 GiB). It
  raises what a crash, or a fault that outlasts the flush deadline, loses
  from 5.9 s to 8.85 s or
  11.8 s. At 4 GiB the reserve has nothing left after the baseline and
  768 MiB. The two estimates for C disagree on whether 768 MiB is enough.
  Decision 5 says what reopens it.
- **A larger ceiling alone, or more slots alone.** With today's refund rule
  the added room is spent on rows that are stored: 16 slots refuse in 20 of
  20 replay runs, and 1 GiB charges about 1,000 MB for 620 MB of rows at
  risk.
- **The refund by piece released alone at 8 permits.** Decision 3 gives the
  reason: it was not modelled with the hold. The replay passes the hold's
  limit in 3 of 200 runs for at most 0.3 s, a wait and no refusal; a
  stretch of 1 s comes only at R2's fitted shares (8 of 200). The resolution rule keeps it from shipping
  by any route. It can come back only through task 10x: cell SS run, and
  the owner's ruling, which may limit it to servers that do not serve OTAP.
- **A logs limit of the flush-backlog hold left at shards x 8 while logs
  has 16 permits.** In the replay a limit of 32 has the hold act in a
  store fault: the queue is over it for 1 s or more in 2 to 3 of 200 runs
  at the measured shares, and in 166 of 200 at cell R2's fitted shares
  (44 to 59 open). Gate K measures the doubled limit
  against the state the hold exists for. A deployment could still have
  this pair through `--ingest-hold-queued-flushes`, which replaces every
  router's bound; the resolution rules of decisions 1 and 2 keep such a
  deployment on 8 permits and the refund by request unless the value is at
  least decision 2's threshold.
- **Move the refund rule of metrics and spans with logs.** Decision 3 gives
  the reasons: no fixture or cell writes them, and by the documented ratio
  a full ceiling of metric points is over the reserve on small hosts.
- **Sixteen permits on all three signals.** The native-histogram bound of
  decision 2, and with `--store-scheduling` 180 flush store calls on 64
  foreground permits.
- **Thirty-two permits.** At 512 MiB the ceiling binds near 18 windows a
  shard; in the replay 32 does what 16 does.
- **Refuse by the age of the oldest unstored row.** D and E had 6 and 2
  flushes with two or more failed requests, so rows over 10 s old, and lost
  nothing; a limit of 10 s would have refused on both. The age is exported.
- **A ceiling in seconds of input.** It needs a rate estimate, refuses a
  burst after an idle period, and shortens the ride for a slow tenant.
- **A per-tenant share of the buffer.** No measurement with two tenants
  exists. Cell H decides whether to open it.
- **Lower a flush's charge to its encoded length after the encode.** A
  flush on a hung PUT holds 0.78 MB and is charged 7.3 MB. But the gauge
  would stop bounding the rows that are not stored.
- **Slots counted in bytes.** A second ledger over bytes the budget already
  counts; at 0.78 MB an object it is a higher count.
- **A retry budget counted in calls.** The first draft was written against
  one: five calls, after which the rows were dropped. Issue #5664 replaced it
  with the flush deadline, and PR #5678 has landed.

## Consequences

- A fault on one shard, one prefix or a share of uploads holds its own rows
  and no others. On the four servers that lost nothing the peak falls from
  61 to 88 percent of the ceiling to 26 to 34 percent (first pass, inputs
  lost; the second rebuild from the logs gives 64 to 92 and 27 to 35).
- A fault as heavy as C's can still refuse requests at 512 MiB, and a hang
  still lasts as long as the store lets it.
- In a full outage nothing changes: the buffer fills in the ceiling divided
  by the rate, and the server then refuses until the store answers. If
  the store answers before the flush deadline, the two PUT calls drop no
  acknowledged row. If it does not, 16 permits lose about twice what 8 lose
  at the first expiry.
- While every PUT fails, 16 permits send about twice the requests of 8 to
  the failing store.
- Resident memory at the ceiling in a partial fault is higher than today,
  inside the same bound.
- `ravel_ingest_buffer_bytes` reads lower on a server that ingests logs. An
  alert or a scaler on a share of the limit fires later than it did. During
  a rolling upgrade a fleet reports the gauge under two meanings.
- The logs router can have 64 flush store calls open. How GCS answers 60
  small PUTs under four prefixes at once was not measured; cells N, R1 and
  R2 read it. No cell reads S3 or Azure.
- With `--ingest-hold-queued-flushes` unset, the flush-backlog hold's
  limit for logs is 64 at four shards, where it was 32. Gate K measures
  whether it still separates a loaded node from a collapsed one. A
  deployment that set the flag keeps its own limit. If the value is under
  `--shards` x max(`--max-queued-flushes`, 16) it also keeps 8 logs permits and the refund by request,
  and the startup line says so; `docs/ingest.md` tells it to raise or drop
  the override to get the new defaults.
- Metrics and spans keep today's refund rule. On a server that ingests
  them, their part of the gauge still counts by request.
- A deployment with fewer than 16 logs permits keeps today's refund rule
  and today's permits, and with them the cause this issue was opened for:
  one with `--store-scheduling` on, one that pins
  `--max-inflight-flushes` or `spec.gateway.maxInflightFlushes` under 16,
  and one that set `--ingest-hold-queued-flushes` under that threshold.
  The startup line says which rule each router resolved and why. Cell SS
  and the owner's ruling 7 decide whether task 10x changes that.
- On an operator-managed cluster the permits go back to 8 with
  `spec.gateway.maxInflightFlushes: 8`. Until task 10x lands that also
  returns the logs router to the request rule.
  `spec.gateway.ingestBudgetRefund: request` returns the rule, before and
  after task 10x. That field needs a server image that knows the flag.
- On an operator-managed cluster `spec.gateway.maxIngestBufferBytes` sets the
  ceiling. Ingest there runs in `--mode gateway`, which reserves no memory
  for it.
- The rule and the logs permits are resolved in the server, and
  `IngestConfig::default()` keeps `Request` and 8 permits. So the tests of
  `ravel-ingest` that assert the gauge while one of several shards is held
  keep their figures, and each fixture of this ADR sets its rule and its
  permits itself. The server's default tests are re-pinned with the reason
  in each commit.

## Changes to other ADRs

No Accepted text is edited in place. Each change is an amendment section
at the end of the other ADR, with its marker, and the earlier text it
changes gets an inline pointer to that section (`docs/adrs/README.md`,
"Amending an ADR"). Each lands in the pull request that moves the default
it describes, except the one to ADR-1692, which moves no default and landed
with task 7b.

| ADR | Task | What the amendment says | Marker |
|---|---|---|---|
| ADR-0069, decision 1 | 10x, if it lands | A second amendment section, added and not edited into the first: the threshold of 16 permits no longer applies, in the scope the owner's ruling 7 set | `amendment-supersedes` for the sentence of task 10's amendment that names 16 permits, with a pointer from it |
| ADR-0069, decision 1 | 10 | Its text says the charge "refunds on flush completion or error", which stays true. The amendment adds that for a logs router with 16 permits or more the refund is by shard piece | `amendment-applies: none`, with the reason that it adds a decision and retires no wording |
| ADR-2614 | 10 | Its text says the charge "is cloned into every shard message and refunded when the flush holding the bytes completes or fails" (`docs/adrs/2614-loader-memory-typed-columnar-batch-and-byte-budget.md:186-188`). Under `ShardPiece` a caller's charge is split and not cloned | `amendment-applies` naming that section, with a pointer |
| ADR-5361, Consequences | 10 | The loss window has a limit in bytes, the ceiling, and this ADR states it | `amendment-applies` naming Consequences, with a pointer |
| ADR-1692, decisions 3, 5 and 6, and Consequences | 7b, landed | The per-shard family has a seventh series, `ravel_ingest_shard_open_flushes` of task 7a, so 84 series at the defaults where the text says 72. Two shard generations at one index are not summed for it: the last writer wins (issue #6013) | `amendment-applies` naming the sections, and `amendment-supersedes` for the two size figures, with pointers |
| ADR-4314 | 10 | What `ravel_ingest_buffer_bytes` counts as a scaler signal on a server that ingests logs | `amendment-applies` naming the section that lists the signal, with a pointer |
| ADR-2708, the flush slots section | 11 | The logs default is 16, and 8 under `--store-scheduling`; metrics and spans keep 8 | `amendment-applies` naming the sections that state 8 for all signals, with a pointer |
| ADR-3718, "D3 replaced: the flags" | 11 | A router's limit is still its shard count times its queue cap, but the logs router's queue cap is now 16 by default, so the sentence "At the default `--shards 4` the bound is 32" holds for metrics and spans and is 64 for logs, when `--ingest-hold-queued-flushes` is unset. The amendment says that the flag still replaces every router's bound, and that logs then keeps 8 permits unless the value is at least shards x max(`--max-queued-flushes`, 16). It carries gate K's figures | `amendment-supersedes` for that sentence and `amendment-applies` naming the section, with a pointer |

Task 11 also corrects the three other texts that state 32 for every
router: `docs/ingest.md:103`, the help text of
`--ingest-hold-queued-flushes`
(`services/ravel-server/src/config.rs:4723-4725`) and its row in
`docs/reference/ravel-server-flags.md`. And it corrects the texts that
tell an operator the permit default is 8 and the share default is 7 for
every signal, which after task 11 are 16 and 15 on logs:
`docs/guides/kubernetes.md:420-421` (the rows of
`spec.gateway.maxInflightFlushes` and `maxInflightFlushesPerTenant`), the
field docs in `services/ravel-operator/src/crd.rs:519` and `:525-532` with
the regenerated `deploy/k8s/operator/crd.yaml`,
`docs/guides/ingest-affinity.md` (the share, and both defaults again under
the operator fields), `docs/guides/ingest.md`, `docs/consistency-model.md`
(the paragraph on a stalled prefix), `docs/ingest.md:974`, `:2421` and
`:2422`, and the row of `--max-inflight-flushes` in
`docs/reference/ravel-server-flags.md`. Each
then says 8 for metrics and spans, and for logs 16, or 8 under
`--store-scheduling` or under a hold override below decision 2's
threshold. The list is checked and not remembered. Most of these texts carry
a pin marker between the figure and the words around it, so a search for the
prose finds nothing even today. Task 11's acceptance searches the documents
outside `docs/adrs` and `docs/internal` for the markers
`derived: max(1, --max-inflight-flushes - 1)` and
`pin: server:--max-inflight-flushes`, and for the plain text
`max(1, N - 1)`, and every hit has to state the logs figure as well.
`docs/ingest.md:103-104` also gains the sentence on what a deployment with
`--ingest-hold-queued-flushes` set gets.

## Task decomposition

One behaviour change a pull request. Documents land with the behaviour they
describe. Each task's issue, opened when the task starts, has its crates,
files, dependencies and risks, and the full text of an acceptance test that
the table only names.
Tasks 1a, 2, 8b, 9a and 13 have landed (#5692, #5967, #5693, #5694, #5695).
Test A2t of task 2 passed. Task 3 has landed (#5977 and #5982), and no default
has moved: the new rule applies only when the hidden flag
`--ingest-budget-refund piece` is given. Task 4 has landed (#6022), with 8
permits still the default for logs. Task 8 has landed (#6033). Task 1b has landed: the counter
`ravel_ingest_flush_store_requests_total` (#5998) and the two log lines,
`flush upload slow` and `flush committed` (#6005). Tasks 5 and 6 have landed
(#6026), with every figure inside its band. Task 7a has landed (#6009).
Task 7b has landed (#6014). Task 7c has landed (#6034): the crash bound is in
`docs/consistency-model.md`, and the signs of a store fault are in
`docs/ingest.md`. The prober of task 9b has landed (#6010), and its
rule on the excess with #6021. Of task 9d the band file and the checker
(#6006), the converter of the raw record (#6029), and the runner with the
scrape by second and the pod manifest (#6032) have landed, for cells A, B, S,
O, N1 and N4. Nothing has run on a cluster yet. The check of the load
generator, and the figures of the other cells, M and K among them, are open.

| # | Task | Acceptance tests |
|---|---|---|
| 0 | This ADR and its index row are committed, and the evidence notes are posted on issue #5567 | the two ADR guards pass |
| 1a | A histogram for each store request, and the `store request slow` line | E1 |
| 1b | The flush request counter, `flush upload slow` and `flush committed` | E2, E2b, E3 |
| 2 | Test double and driver on a paused runtime, and the baselines that need the code as it is today | T0; A2t; the "today" rows of T1, T1b, C2, C2a, C3 and the PUT call counts of C5 at 8 and at 16 permits, recorded in the pull request |
| 3 | `split`, the five charge sites, `budget_refund` (`Request` on every router), the hidden flag. Starts only when A2t has passed. Lands in two pull requests: the rule, then the flag | A1, A2, A3, A4, T3, T1, T1b, T4 |
| 4 | Permits resolved for logs and for the other signals, `--max-inflight-flushes-logs` (logs default still 8), the startup line with the hold override and bounds, the two WARN cases of decision 1 | B1 |
| 5 | Fixtures for the pair of decisions and for what is not claimed | C2, C2a, C2a8, C3, C4, C5 |
| 6 | Fast-failure and no-answer fixtures: no flush is abandoned at either permit count, and the PUT calls are counted. The ride-out itself is already pinned by the tests of PR #5678 | FF0, FF1, FF2 |
| 7a | Open flushes by shard, permits by signal, the oldest unwritten age. Needs tasks 1b and 2, not task 3 | E4, E4r, E5, inside the request-rule run of T1. E4 reads 9 open flushes on the stalled shard: seven fill the tenant's share, and two more start at the object backstop |
| 7b | The 60 s peak and the refusal lines. Needs tasks 2 and 7a | E6, E6r, E7 |
| 7c | The documents that depend on no default and on no gate: the crash bound, the expression, who can set the ceiling, the section on recognising a store fault, the sender queue | E8 |
| 8 | Operator field for the refund rule, and the rule for removing the flag in `docs/guides/kubernetes.md` | O1 |
| 8b | Operator field `spec.gateway.maxIngestBufferBytes` | O2 |
| 9a, 9b | The fault proxy, the prober | P1, P2 |
| 9d | The drill's runner, the pre-registered table as a file, the checker with the void rule, the scrape by second, the pod manifest with the proxy in its own container | P3: the checker fails on a missing, a repeated and an out-of-band figure |
| 9c | The drill, three arms | the checker of 9d exits 0 on the report, or each miss is followed up as the result table says |
| 10 | The logs router's refund rule follows its permits (`ShardPiece` at 16 or more), with the sentences decision 1 changes, the amendments to ADR-0069, ADR-2614, ADR-5361 and ADR-4314, the dashboard and the changelog | D1 |
| 10x | The logs router resolves `ShardPiece` under 16 permits too, in the scope the owner's ruling 7 sets (every server, or a server that does not serve OTAP). Only after cell SS, the third arm of the drill and that ruling. It rewrites the measured sentence when it changes what a default start resolves | D1x, C2a8 |
| 11 | Logs default 16, with the documents, the three texts that state 32, the texts that state a permit default of 8 and a share default of 7 for every signal, and the amendments to ADR-2708 and ADR-3718 | B2 |
| 12 | The measured sentence in `docs/ingest.md`, for the settings that ship, from one of three stamps | the figures of cells O and N4 from the drill arm named, and the two startup lines that show the shipped image resolves the settings of that arm |
| 13 | One TLA action: a create of a published flush's key that lands at a later step | TLC passes the existing invariants; a violation is a finding against today's code. Result: `PlanLeavesLateRecordsOut` is violated, issue #5747 |

There is no task that removes the switch (decision 1).

Predicted figures behind the fixture bands, at 128 MiB/s of charged input
(one 1.6 MiB request every 12.5 ms over four shards) with the budget pinned
at 512 MiB. The harness runs the encode inline on a paused clock, so the
encode takes no time there; the figures are for the fixture models with the
encode time set to zero, a data PUT of 60 ms and a commit PUT of 50 ms.
Every fixture sets its refund rule and its permits itself. Each is pinned to the exact value after the first run, and the
run on the code before the change, which task 2 records, goes into the
pull request.

| Fixture | Today | Slots alone | Refund by piece alone | Both | Band; outside it is a miss | Source |
|---|---|---|---|---|---|---|
| T0 control, no fault | 0 refused, peak 45 MiB | the same | the same | the same | 0 refused; peak 30 to 100 MiB; gauge 0 at the end | predicted: fixture model. With 0.1 s of encode for 8 MiB it reads 58 MiB, and with no PUT delay either 32 MiB, so the store double adds the two PUT delays on the injected clock and the control's lower edge holds |
| T1, every PUT of shard 2 that starts in an 8 s window held to its end, then stored | 345 refused, first at 3.74 s | 345 refused | 0 refused, peak 294 MiB, 7 calls held | 0 refused, peak 294 MiB | today 250 or more refused, first at 3 to 4.5 s; by piece 0 refused, peak 260 to 350 MiB | predicted: fixture model |
| T1b, only the commit PUTs of shard 2 held, 32 permits so that the slots do not bind | 345 refused | 345 refused | 0 refused, peak 294 MiB | 0 refused, peak 294 MiB | by piece 0 refused, peak 260 to 350 MiB, and 4 s into the hold the gauge equals the charge of the rows that are not stored. A refund when the data PUT returns reads 46 MiB and one after the encode 40 MiB. At 8 permits the two wrong builds read 238 and 232 MiB, 22 and 28 MiB under the band, which is too close for a band that is pinned from a first run, so the fixture does not run there | predicted: fixture model with the refund point moved |
| C2, one flush in eight on each shard, staggered by two, both PUTs held 5 s then stored, 18 s | 252 refused, first at 7.5 s | 252 refused | 0 refused, peak 206 MiB, 62 holds | 0 refused, peak 206 MiB | by piece 0 refused, peak 170 to 280 MiB (a refund at the data PUT reads 120 MiB); the shadow ledger by request passes 512 MiB | predicted: fixture model |
| C2a, the issue's shape: on each shard one flush in four has the first call of its data PUT held 5 s and then failed with a retryable error, and one in eight also the second call; the shards hold different flushes; 18 s | 642 refused, first at 3.99 s | 642 refused | 0 refused, peak 357 MiB, 888 deferred, 80 holds | 0 refused, peak 301 MiB, 0 deferred, 96 holds, 9 open on a shard | both: 0 refused, peak 250 to 370 MiB, 0 flushes abandoned, `put_retries` equal to the holds. Twin under `Request` at 16 permits: 500 or more refused, first at 3 to 5 s. Refund by piece alone (test C2a8): 0 refused, peak 300 to 420 MiB, more than 0 deferred triggers, 0 flushes abandoned; 28 flushes holding a permit and 8 backstop flushes are reported, 36 against a hold limit of 32 that the fixture does not have | predicted: fixture model, shape STAG at 1 in 4 and 1 in 8, with no encode time. A held call ends in an error, so the hold of a flush lasts 5 s, or 10 s when its second call is held too |
| C3, one flush in four, staggered by one | 841 refused, first at 3.7 s | 841 refused | 138 refused, first at 8.9 s | 0 refused, peak 366 MiB, 124 holds, 11 open on a shard | both: 0 refused, peak 300 to 450 MiB, 0 deferred, at most 15 open on a shard | predicted: fixture model |
| C4, every second flush, the same flushes on all four shards | 468 refused | 244 refused | 468 refused | 244 refused | requests are refused; 0 flushes abandoned; peak at most 512 MiB; quiet band within 10 s | predicted: fixture model |
| C5, every PUT held, 18 s, run at 8 and at 16 permits | first refusal at 3.7 s | 3.7 s | 3.7 s | 3.7 s | first refusal 3.0 to 4.5 s; 0 abandoned; at each permit count the PUT calls started in the window equal the count task 2 recorded on the code before the change at the same permit count; calls open on a shard at most the permit count | predicted: fixture model |
| T4, every PUT that starts in a window of 3, 5, 8 s held to its end | 0, 105, 345 refused, first at 3.74 s | the same | the same in the model | the same in the model | under `ShardPiece` the first refusal is no earlier than under `Request` and at most 0.5 s later; at the first refusal the gauge equals the charge of the rows that are not stored; peak at most the ceiling | predicted: fixture model. Its four shards flush in step, so its quiet level is the same under both rules and it shows no difference. On a build the refund by piece starts from a lower quiet level and refuses later by the difference of the two levels over the rate; 0.5 s is more than the model's whole quiet level of 45 MiB at 128 MiB/s (0.35 s), predicted: chosen as the limit |
| FF1, a PUT call that starts in a window of 10 s, 20 s or 120 s returns a retryable error 3.5 s later; refund by piece set in the test | 8 permits: 0 flushes abandoned in each window | 16 permits: 0 in each window | | | exactly 0 abandoned and 0 rows lost at both permit counts; after the window every admitted row is committed once; at most `permits` calls open on a shard. A twin with `put_retry_max_attempts` = 4 abandons flushes in the 20 s and in the 120 s window, which shows that the fixture can fail | the retry rule of PR #5678. The twin: predicted: arithmetic, five calls of 3.5 s with at most 1.5 s of backoff between them end 17.5 to 19 s after the first starts |
| FF2, a PUT call that starts in a window of 90 s returns `Timeout` 20 s later; refund by piece set in the test | 8 permits: 0 abandoned | 16 permits: 0 abandoned | | | exactly 0 abandoned and 0 rows lost at both; every admitted row is committed once after the window. The twin with `put_retry_max_attempts` = 4 abandons flushes | the retry rule of PR #5678. The twin: predicted: arithmetic, the fifth call starts 80 to 81.5 s after the first |

C4 shows the limit of decision 1: when the same admission intervals hang on
all four shards, the two refund rules hold the same bytes. T1 holds one
shard's PUTs. Arm A's logs show that shape on the store side, but its
figures fit a shard actor that stopped reading (Context), which a held PUT
does not cause by the code that was read, so T1 may not reproduce arm A. T1's "today" run in task 2 drives the real router and records the
longest time a submit took, so it shows whether the fixture stops too; if
it does, T1's "today" band (250 or more refused, first at 3 to 4.5 s) is a
miss and the model goes back before task 3 starts. C2a is the test that
carries the issue's first "done when" line as it is written: a PUT is held
5 s and then fails. It holds a share of the PUTs and not all of them: with
every PUT held for 18 s every setting here refuses from about 3.7 s (C5).
The other fixtures store the object after the hold.

## Not established

- Why C's requests hung more often than the other servers', and whether
  its scrubber had a part.
- Whether a second request for the same key avoids what hung the first,
  and what GCS, S3 and Azure answer to two creates of one name.
- Resident bytes for a charged byte on logs, and the working set at a full
  ceiling on a small host.
- What 60 open PUT calls under four prefixes do on a real store. The drill
  reads GCS; nothing here reads S3 or Azure.
- Whether the flush-backlog hold acts at 16 permits in a store fault. The
  replay counts open flushes and deferred triggers and does not model the
  hold: at the shares measured on C it has at most 49 open in 200 runs
  against a limit of 64, and a deferred trigger in 6 of them.
- Whether the flush-backlog hold or the byte budget refuses first in a full
  outage at 16 permits, and how often neither does. At 8 permits it was the
  hold in the two cuts of the outage test that reached a refusal (issue #5691,
  2026-12-30: one server on default flags, one log tenant, about 150,000
  lines/s, one run of each of two faults). The first refusal came 6 s into the
  cut in both, with 36 and 35 flushes queued against the hold's limit of 32,
  and the byte budget refused nothing during either cut (comment 8236099751 on
  issue #5567). In an earlier cut with no answer neither limit refused: writes
  hung with the buffer at 35 percent (issue #5817).
- The rate at which a four-shard node reaches the loaded state of ADR-3718.
  Cell K finds it.
- Whether a hold limit of 64 for logs still separates a loaded node from a
  collapsed one, and whether 16 permits enter the #3645 overload state more
  or less often under CPU load with a healthy store. ADR-3718's traces were
  taken at a queue cap of 8 a shard. Gate K is the measurement.
- The request rates and the recovery times under a failing store. They are a
  model of two backoff rules read in code, and no build has been measured
  against them. Cell FF reads both.
- What one tenant that holds its share of a shard for a long fault does to
  the other tenants of that shard before the deferral cap acts. Cell H has
  two tenants and a short fault.
- How a store answers a sustained 148 requests a second of retries, and
  whether that prolongs a real fault. The proxy answers at a fixed delay and
  cannot show it.
- What blocked shard 2's actor on arm A, whose stop of admission from
  12:16:34.4Z to 12:16:35.9Z, with no refusal and a writer queue of
  133,034 lines, fits a mailbox of 256 that was not read (Context). The code that was read keeps an actor reading while its
  flushes wait. Whether arm A's stall was a held PUT is not known either: a PUT's first
  request has no logged start. Cell S's "today" row has both outcomes, and
  the 5.4 s, the 22.0 s and leg M3's full ceiling hold only if admission
  continues.
- Whether cell R1's fault costs what C's did. The model says it does not
  (0 lines dropped at the median on today's settings).
- Whether the writer image of run R2 reaches the rates of cell K, and
  whether two instances of it can send as two tenants (cell H). Task 9d
  checks both on the drill cluster before the first cell.
- What a query that carries the commit's own token does with a commit record
  whose data object is absent. A code read on issue #5747 covers the other
  readers, with no test behind it.
- Whether the server writes a log line for a refusal on every transport
  today. No log call was found at the refusal sites that were searched. The
  pair of lines of task 7b does not depend on it: it reads the one count that
  every refusal for the ceiling adds to.

- Some fixture figures. In the four settings of the fixture table (today,
  slots alone, refund by piece alone, both), not checked against a build are
  those of T1, T4 and C2 at 16 permits, those of T0 other than today's, and
  those of C4 other than both. The pull requests of issues #5967, #5977 and
  #6026 have the checked figures beside the predicted ones.

## Reported, not changed

- The GCS adapter maps a 409 on a create to `AlreadyExists` with no probe
  (`crates/ravel-object-store/src/gcs.rs:570-575`), and `put_data_object`
  reads `AlreadyExists` as stored
  (`crates/ravel-commit/src/publish.rs:302-305`).
  `docs/object-store-contract.md:329-337` requires a raced create to land
  on `AlreadyExists` only after a retry. Whether GCS sends such a 409 is
  not established. The S3 adapter probes with a HEAD. This is issue #5645.
  It is not a precondition of task 11: 16 permits add no request to
  a flush, so the exposure of one flush is today's, and more flushes are
  open at once in a fault. It is a precondition of any second request
  (decision 6).
- A flush can wait up to an hour for a permit before its own deadline
  starts, so a row dropped at the deadline can be about two hours old. The
  oldest unwritten age of decision 4 shows it.
- A refusal by the flush-backlog hold ends an OTAP stream
  (`services/ravel-server/src/otap_grpc.rs:205-216`), on a server built
  with the `otap` feature and started with `--otap`. The hold is node-wide,
  so a backlog on the logs router ends metrics streams there. That is
  today's behaviour and is not changed here.
- `ravel_ingest_flush_phase_seconds` times the fence call in no phase but
  `total`, and metrics and spans have no phase histogram
  (`crates/ravel-ingest/src/log_shard.rs:1717-1731`,
  `services/ravel-server/src/metrics.rs:2919-2921`). Not changed here; the
  new per-request histogram covers the call.
- The issue text says 503, 15 s scrapes and 32 slots. The code and the
  samples give 429, 20 s and 28.
- A create of a commit record that the store applies after compaction and the
  sweep have deleted that record brings it back. Task 13's model run finds
  `PlanLeavesLateRecordsOut` violated at depth 7, and the other fourteen
  invariants hold
  (`formal/tla/catalog/counterexamples/late-recreate-plan-leaves-late-records-out.md`).
  By the constants read in the code the create has to land about 25 hours
  after it was sent. It is issue #5747, and decision 6 needs it settled
  before any second request.
- ADR-2708 writes its limit on encode-side memory as held "while the rows'
  charge is still outstanding"
  (`docs/adrs/2708-due-diligence-p1-fixes.md:182-187`). The code read here
  frees the rows and the writer's copy when the encode job returns. Cell M
  measures which holds; ADR-2708 is corrected from that result and not
  before.
- The help text of `--max-ingest-buffer-bytes` describes the reserve's
  floor wrongly for a ceiling above 1.75 GiB
  (`services/ravel-server/src/config.rs:3846-3848`).
