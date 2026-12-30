# ADR-4802: faster metrics queries, measured first, with exact per-series work at the owning worker

Status: Accepted (2026-12-02). Epic #4802. The number is the epic issue
number. This ADR changes no code and no format.

Amends: ADR-0071 (a metrics SQL slice's pruning and a pushed slice's budgets), ADR-0103 (when task Q6 lands)

Builds on ADR-0071 (distributed read fan-out), ADR-0103 and its
`_over_time` narrowing (worker-side `count_over_time`), ADR-0044 (per-query
cost accounting and its tracing spans), ADR-0060 (trace export), ADR-0927
(the MetricsBench contract), ADR-0094 and ADR-0954 (parallel and spilling
SQL aggregation) and ADR-1689 (the slice capability). It shares one
measurement with the draft ADR-0118 (pull request #4791, not merged) and
leaves selective search to ADR-4146. It closes #4803, #4804 and the budget
part of #4805 as defect fixes, on their own evidence. (ADR-0118 has since
been accepted: see the ADR-0118 and wall-row amendment below.)

Migration classes touched (ADR-0066 decision 4): none. No stored byte
changes. The schemas touched are a wire protocol between query processes
and a signed ticket that lives for one query ("Format rule answers").

## Context

Line areas are approximate, at `a7148dd6a`, the commit the research read.
This draft's base is `68e822822`, two commits later; they touch no
query-path file cited here except 8 lines of
`services/ravel-server/src/config.rs`. "Derived" marks a conclusion that no
test or run confirmed. MB and GB are decimal (10^6 and 10^9 bytes); MiB
and GiB are binary.

### The two priced queries

Both are in the Stage 0 section of #4802.

1. **One-day windows on the 30-day history tenant.** 90 instant
   `count_over_time` calls, each over one day, each matching 1 to 2 series:
   wall 9,634 to 23,684 ms, median 11,274 ms; 29 to 60 segments opened,
   median 31; GET wire bytes median 37 B; bytes served from the server's
   cache median 58,779,657 B, of which the probe phase is 56,575,461 B, 96 %
   (recomputed from `readback-l1.json` of run
   mb-3941r-20261201T092735Z-c3ef576ff; #3941 comments 7312711199 and
   7313468170). The server peaked at 5.82 GiB of its 8 GiB cap, and #3818
   (L1 queries refused or killed under 8 GiB) is open. One call per window,
   so no variance figure exists. (The segment counts were taken with commit
   tokens: see the Run B additions amendment below.)
2. **`mb_fanout_total_rate`**, `sum(rate(metricsbench_requests_total[5m]))`
   over 300,000 series and 121 steps: `timeout` at the 120 s client
   deadline in every pass of the M1 run (#4615). On the R6 run it answered
   13 of 15 repetitions in 115,254 to 119,218 ms, each graded `incorrect`
   at up to 1,072,151,096 ULP against a tolerance of 2^20 (#3788; R6
   release `diagnostics.json`). Each answered repetition carries requests
   and GET wire bytes per phase; in pass 1, probe 1,838 GETs and
   967,291,823 B, scan 2,908 GETs and 1,028,799,656 B.

**What no run has measured: time.** No PromQL response, log line or metric
carries wall time or CPU per phase (`crates/ravel-query/src/http/json.rs`
near 95 to 170 and 431 to 543; `phase_accounting.rs` near 82 to 104). So
"probe is 96 %" is a statement about bytes. A repetition that times out
records its status and latency and nothing else (`RavelCost::of`,
`crates/ravel-bench/src/metrics_query.rs` near 775 and 1405).

### What exists in the tree

- **PromQL fan-out.** The coordinator pins one snapshot, packs whole ingest
  shards into at most 8 slices by default, and evaluates the returned
  series itself
  (`crates/ravel-query/src/engine.rs` near 2115 to 2518 and 3170 to 3305;
  `distrib/partition.rs` near 102 to 140). A series has no durable owner:
  its worker for a query is the one rendezvous hashing picks for the slice
  holding its shard (`services/ravel-server/src/distrib.rs` near 1926 to
  1960).
- **The existing pushdown.** A single instant `count_over_time` over a
  literal selector runs on workers when ADR-0103's gate holds (`engine.rs`
  near 4098 to 4135; `distrib/pushdown.rs` near 61 to 131). The worker
  returns one count per series and no raw runs (`distrib/service.rs` near
  1228 to 1307).
- **Its two defects.** A call nested under a subquery is tagged as a
  candidate, because the planner checks that the call occurs once, not
  that it is evaluated once (`crates/ravel-promql/src/plan.rs` near 146 to
  169 and 235 to 251). The evaluator then finds neither a matching count
  nor raw data and returns an empty result (#4803; traced, not run). And
  the path enforces no series cap and no sample cap on either side
  (`distrib/mod.rs` near 407 to 414 and 522; the worker merge runs with
  `usize::MAX`, `service.rs` near 1805) (#4804).
- **The worker's three costs.** The count reducer builds a filtered value
  vector per series and computes both extrema, then discards them
  (`service.rs` near 1779 to 1842). The segment loop is serial and keeps
  every segment's decoded runs until the slice ends, outside the memory
  budget (near 1161 to 1198; the budget part is an inference from
  `fetcher.rs` near 4010 to 4030). The handler awaits the whole frame
  vector before it yields the first frame (`service.rs` near 1641 to 1648;
  `services/ravel-server/src/distrib.rs` near 1336 to 1457).
- **The protocol.** One RPC, no operation field, no negotiation: exact
  equality on `PROTOCOL_VERSION = 5` (`distrib/codec.rs` near 38 to 77 and
  427 to 436). An older worker at the same version silently skips an
  unknown request field. There is no cancel message; the coordinator drops
  the stream (`distrib/mod.rs` near 309 to 317).
- **Distributed SQL.** Only Flight SQL `DoGet` distributes; `POST
  /api/v1/sql` passes `distributed: None` (`crates/ravel-sql/src/executor.rs`
  near 2815 and 5903). A metrics slice applies no matcher and no time
  pruning, so every sample of every series in it crosses the wire
  (`provider.rs` near 244 to 250). Slices carry `budgets: None`
  (`distributed.rs` near 1152), a worker's refusal arrives untyped and is
  re-dispatched like a transient fault (near 632 to 648 and 830 to 937),
  and no process dials another worker (#4805).
- **The label function** resolves once per dictionary entry, then copies
  the value into a plain string per row
  (`crates/ravel-sql/src/labels.rs` near 197 to 227).
- **SQL has wall time per stage**, `stats.timings`
  (`crates/ravel-sql/src/stats_json.rs` near 85 to 125), and the catalog
  resolve fills a `ResolveTimings` that PromQL drops
  (`crates/ravel-catalog/src/catalog.rs` near 2886 to 2915).

### What the tracing spans show

Read for this ADR, because it decides what can be measured before any new
code.

- **Covered.** One debug span per unit of work: `catalog_resolve`
  (`catalog.rs` near 2896), `segment_open` for the plan phase
  (`crates/ravel-query/src/fetcher.rs` near 2252), `catalog_decode` for the
  probe phase (near 2465), `page_fetch` for the scan phase (near 2953),
  `decode` (near 3369 and 3536) and `evaluate` (`engine.rs` near 977 and
  1201). The probe phase is separable from plan and scan, per segment.
- **No parent on a PromQL request.** The info-level `query` span
  (`services/ravel-server/src/service/mod.rs` near 1043) wraps only the
  analytics, SQL, ES|QL and describe paths (its callers, near 521, 746 and
  842, and `service/describe.rs` near 301). On `/api/v1/query` and
  `/api/v1/query_range` the spans above are roots, with nothing that ties
  them to one request.
- **Not covered.** Permit and gate waits have no span: the GET limiter
  (`fetcher.rs` near 1811) and the read gate's `gate.run` (near 2539, 2617,
  2861 and 2917) sit inside the spans above, and the gate's wait and run
  times exist only as process-wide sums. The wait for a fetch slot, the
  fold, series materialisation and response encoding sit between spans.
  Nothing measures CPU. The fragment path opens no span of its own, and
  every request sends an empty `trace_context` that nothing reads
  (`distrib/mod.rs` near 283, 598 and 783). A worker's fetcher spans do
  open, as roots, but are not tied to their query.
- **Export.** Only with `--otlp-trace-endpoint`, through a batch processor
  with default limits (`crates/ravel-tracing-export/src/lib.rs` near 100 to
  180). One filter gates log lines and export alike
  (`services/ravel-server/src/main.rs` near 56 to 60), so exporting debug
  spans also prints those targets' debug lines.
- **After a deadline.** A span is exported when it closes, and it closes
  when its future is dropped, so a query cut at its deadline should export
  what it opened. That is derived from how the tracing libraries work; no
  test in this tree asserts it (`ravel-tracing-export/src/tests.rs`). It
  is unverified.

The answer is "partly". On the current binary, with a collector attached,
the spans can split a local query that completes, if statements run one
at a time so that a time window can stand in for the missing parent. They
cannot show waits or the stages between spans, tie a worker's spans to
their query, or give a harness a per-query record. Decision 2 orders the
work on that basis.

### Where the research overrides the intent

The intent brief is the scope and the proposed order. Where it and the
research disagree, the research wins.

| Intent | Research | What this ADR does |
|---|---|---|
| Extend the worker path to exact windows | The existing path has a suspected wrong answer and no caps (#4803, #4804) | Both are fixed and pinned first, as defects, not behind the measurement |
| One record with a phase split exists for the rate query | 13 answered R6 records carry requests and bytes per phase; none carries time | Stage 0 text corrected; the instrument adds time |
| A diagnostic in the timeout response | The client timer fires first at equal deadlines; a late 504 never reaches the harness | The record is kept server side under an id the client chose |
| SQL: local dedup, then one exchange among workers | Workers filter nothing; no worker-to-worker channel exists | Budgets and typed refusals, then worker-side filtering, then local dedup with the coordinator as reducer; an exchange is measured, not built |
| Local dedup only after proving exclusive series ownership | The distinct query's keys depend on series and timestamp only, so local dedup of its key tuples is exact without that proof (derived) | Admitted by plan shape; ownership stays required for anything that reads a value |
| The label function expands a string per row | True of its output only | The change is the output type, internal only |
| Count and presence ship on their own evidence | Neither has a measured number; the history windows match 1 to 2 series | Both are conditional on figures the first measurement produces |
| Publish matched cold and warm runs | ADR-0927 has not defined cold and warm (#3794) | Ravel-only regimes under their own names until it does |
| A worker ORs presence bits per group | ADR-0103's narrowing deferred cross-series operators | Per-series values first; group-level combining is not decided here |

## Decision

The only bottleneck with a number today is a byte count: 56.6 MB of probe
data read from cache per one-day window. So Decision 1 builds the missing
time split, Decision 2 runs it, and every later track names the measured
figure that starts it and the figure it must move. Nothing is promised for
a track whose figure does not exist yet.

### 1. The instrument

**Where time is recorded.** In the engine, beside the per-phase request
and byte counters, and returned as `data.stats.timings` on every PromQL
response, mirroring SQL's `stats.timings`. Two kinds of figure, never
mixed:

- **Stage wall time.** Stages run one after another and tile the request:
  admission wait, resolve (with the split `ResolveTimings` already holds),
  fetch, fold, evaluate, encode, audit. Their sum plus `otherMs` equals
  `wallMs`. (Admission is a check, not a wait: see the as-landed amendment
  below.)
- **Per-phase sums over concurrent work**, for every phase of
  `QueryPhase::ALL` (resolve, plan, probe, scan, keyIndex, fetch), so a new
  phase cannot be dropped:
  `busyMs` (summed duration), `unionMs` (the wall the phase's intervals
  cover), `waitMs` (GET limiter and gate waits) and `computeMs` (sections
  that run without awaiting: catalog decode, page decode, fold,
  evaluation). `computeMs` is busy time of synchronous sections, not
  operating-system CPU time; the harness keeps the container's CPU sample
  beside it.

The block also carries `queryId`, `route` (`local`, `fanout`, `pushdown`,
or `fallback` with its reason), the snapshot's level and part count,
predicted and actual segments, `seriesFolded` and `samplesFolded` (the
counts the caps are checked against) and peak reserved memory. A
distributed query adds `fanout.wireUnionMs`, the wall covered, over all
slices, by the interval from a slice's first frame to its folded summary,
and one entry per slice: worker, status, `wallMs`, `firstFrameMs`, the
worker's own per-phase costs and times, its `reduceMs`, its
`workerPeakReservedBytes` (the worker's reserved-memory high-water mark
while the slice ran) and its record GETs, which today reach only a process
counter (`service.rs` near 1089 to 1103). The spans are not extended: they
keep the per-segment detail, and the block keeps sums. (The block, the record
and its store landed with differences: see the instrument amendment below.)

**What a deadline or a cancellation leaves behind.** One diagnostic record
per query, written by the guard that already folds usage on every exit:
`finish`, `finish_failed` and `Drop`
(`crates/ravel-query/src/http/service.rs` near 151 to 210). It holds the
same block with what was spent so far, plus the stage in flight and its
elapsed time, read from the live per-phase handles without pooling them
(`LiveQueryAccounting`, `engine.rs` near 430 to 465).

**Where it is kept.** Two places, for two readers:

1. A bounded in-memory ring per process, read through `GET
   /api/v1/query_diagnostics/{queryId}`. Default 512 records of at most
   16 KiB each, 8 MiB in all; 0 turns it off. The endpoint authenticates
   like a query and returns a record only to the tenant that ran it; any
   other id is a 404. The benchmark harness reads this.
2. One log line for every query that ends `timeout`, `canceled` or
   `error`, and for an `ok` query slower than a threshold (default 10 s):
   the id, the tenant hash, the status and the block, with no query text
   and no label value. An operator has this after the ring has turned over
   or the process has restarted.

The ring is not durable and nothing recovers from it. The audit record, a
metric label and the spans alone were not chosen (Rejected alternatives,
item 8). One histogram family per stage and outcome, both closed sets, is
added for fleet-level reading.

**The id.** 16 bytes. The client may send it in `X-Ravel-Query-Id`;
otherwise the server mints one and returns it as a response header and as
`data.stats.queryId`. A client that gave up has no response to read, so
the harness always sends its own. It is not the fragment protocol's
`query_id`, which is computed from tenant, signal, deadline and snapshot
(`distrib/mod.rs` near 1419).

**What the harness captures.** `metricsbench_query` and the read-back send
an id per repetition. On an answer they store `data.stats.timings` in the
diagnostics sidecar. On a `timeout` they fetch the record by id, up to 10
tries one second apart, outside the timed region, and store it with its
source: `response`, `server-record` or `missing`. A `missing` fails the
measurement. Harness and server deadline both stay at 120 s, frozen by
ADR-0927 for the harness and by the MetricsBench README's flag table for
the server. The record does not depend on which fires first: if a client
disconnect does not drop the handler (not established; Run A's second
probe settles it), the server's own deadline still ends the query and
writes the record. A separate pass, labelled `diagnostic-deadline`, sets
both to 600 s; its figures go to the sidecar only. (Run B adds another
labelled list, `diagnostic-gate`: see the Run B additions amendment below.)

**Read-only read-back.** The kept bucket's HEAD is now the L1 catalog, and
`--resume-l1-from` refuses a source run already past its L1 fold (`run.sh`
near 509 to 530). `run.sh` gains a mode that starts only the
query role against a kept bucket and runs a statement list. Read-only
means no data object, commit record, compaction record or catalog object
is written or deleted; the mode lists the tenant's data and catalog
prefixes and reads HEAD's version before and after, and fails on any
difference. Two writes can remain, and the pre-registration names them:
worker heartbeats under `sys/query/workers/` on a fan-out arm, and query
audit records if the image cannot turn them off (not established here).

**The SQL side.** Read for this ADR. `POST /api/v1/sql` returns wall time
per stage and no figure per operator (`stats_json.rs` near 96 to 125).
`ravel-cli sql explain --analyze` prints the executed plan with each
operator's metrics, in process and never distributed
(`services/ravel-cli/src/sql_explain.rs` near 1 to 12 and 125;
`executor.rs` near 6739). On the Flight path a worker's stream carries
rows and no cost (`distributed.rs` near 975 to 977), `DistributedScanExec`
and `RsegDedupExec` implement no `metrics`, and the stream's end guard
folds only pooled store totals into `/metrics` (`flight/stream.rs` near
358 to 385). So nothing today counts rows per slice. Task SQ0 adds the
smallest instrument that does:

- rows, decoded bytes, attempts and status per slice on
  `DistributedScanExec`, and rows in, rows out and compute time on
  `RsegDedupExec`; DataFusion's own operators already report output rows
  and compute time;
- when a Flight request carries the metadata key `x-ravel-query-id`, beside
  the existing `x-ravel-start` (`flight/request.rs` near 59 to 63), one log
  line at the end of the stream, on every exit: the id, the statement's
  wall, each slice's figures, and each operator's name, output rows and
  compute time. No statement text and no label value.

The harness reads that line from the captured server log by its id.

**Cost of the instrument.** Timers sit at stage, segment, gate job and
slice granularity, never per sample, series or page row, and the record
carries its own `timerReads`. At the rate query's 2,899 segments and about
12 reads each that is about 35,000 clock reads, a few milliseconds on a
116 s query (derived; the cost of one read is assumed). A unit test pins
the read count as linear in segments, gate jobs and slices. The measured
check is a row of Decision 2.

### 2. The measurement that completes Stage 0

Two runs, in this order, because of what the spans can and cannot show.

**Run A: the span pass, on a binary with no instrument code.** It needs
only the read-only mode and a collector in the harness's compose file
(task D1). One leg, the history bucket.

1. Settle two open questions first, with two probes on one one-day window.
   In the first the server deadline is lowered to 2 s. In the second the
   client disconnects after 2 s with the server deadline unchanged, the
   path the benchmark's 120 s timeouts take. Spans survive a cut only if
   the collector holds a fetcher span (`segment_open`, `catalog_decode` or
   `page_fetch`) that was in flight at the cut, with its end time at the
   cut. A span that had already closed proves nothing. The second probe
   also settles whether a disconnect drops the handler future: it did if
   those spans end at the disconnect, and it did not if they end when the
   query completes. The process's `canceled` outcome split is no second
   signal here: it is kept in process and not rendered on `/metrics`
   (`services/ravel-server/src/metrics.rs` near 9227), so Run B checks the
   answer against the `canceled` log line of Decision 1. If the first probe
   fails, the pass covers completed statements only. Both answers are
   recorded on #4802.
2. An A/A pair, spans off and on, interleaved over the same 10 windows,
   with the filter scoped to two crates
   (`RUST_LOG=info,ravel_query=debug,ravel_catalog=debug`). The ratio is
   the cost of the pass and is stated beside every figure.
3. The 90 windows, fresh process and primed. Summed duration and interval
   union are reported separately per span name, because concurrent
   segments overlap. Gate wait and run come from two `/metrics` scrapes
   around one statement, labelled a process delta, as the read-back
   already does for the series listing.

**How Run A ties spans to a statement with no parent span.** By time
window, which needs no new code and holds under three conditions:

- One statement in flight. The read-back sends its statements one after
  another, and the mode starts no other query source: no second client
  and no rule evaluation.
- One clock. Span times are stamped by the server, and the harness stamps
  each send and receive; both run on the one box. The collector's clock
  plays no part.
- A margin rule. The harness waits one second after each response. A span
  belongs to the statement whose send-to-receive interval holds its start
  time. A span that starts inside a wait voids the statements on both
  sides of it.

The count rule stays: a statement whose `segment_open` spans do not number
its `segmentsOpened` is void, which also catches a batch the processor
dropped. The counter is incremented once inside the function that span
wraps (`fetcher.rs` near 2379), so the two agree when no open fails. If
more than one statement in ten is void, Run A reports that as its result
and the first time split waits for Run B.

Run A gives the first time split of the history windows and sizes the
instrument: what the spans already show well stays in spans.

**Run B: the instrument run.** One pre-registration on #4802, two legs,
one kept bucket each.

- **Leg H, history bucket `mbr-3941d-7a92b7-ravel`, L1.** The 90 windows
  after a fresh process start, and again primed by one series listing, as
  the baseline ran. A multi-step variant: each probe's
  `count_over_time(...[1d])` as one range query of 30 daily steps, to see
  whether cost repeats per step. As a pre-registered superset that
  costs a few minutes, the statements of the draft ADR-0118's task M1
  (pull request #4791): aligned and unaligned one-day and 30-day windows
  at L1. The unaligned one-day windows are the 90 above; the others are
  added. If #4791 is still open, nothing here waits for it: this
  run cites the draft by pull request number, and the draft's task finds
  its figures in this run's output. (ADR-0118 has since been accepted: see
  the ADR-0118 and wall-row amendment below.)
- **Leg C, cardinality bucket `mbr-4146-876e36-ravel`.** The rate query
  local at the frozen limits; the same under the existing fetch-only
  fan-out with two workers; one local pass at the 600 s deadline. Then the
  statements that give the conditional tracks their first numbers:
  `count_over_time(metricsbench_requests_total{job="metricsbench-api"}[5m])`
  as a range query at 15 s and at 60 s steps, and as an instant query
  under the fixed pushdown; `count(group by (method, status)
  (present_over_time(metricsbench_requests_total{job="metricsbench-api"}[1m])))`
  at a 60 s step; and the distinct-pair SQL statement of Decision 4, over
  HTTP, and over Flight SQL with and without fan-out, each Flight run
  leaving the log line of Decision 1. The tenant has no `model` or `agent`
  label (`benchmarks/metrics/workload.json`), so that statement is restated
  on `method` and `status`.

The fan-out arm gives each process the frozen 2 CPUs and 8 GiB, three
times the local arm's total. It shows where time goes under fan-out. It is
not a speed comparison and is never reported as one. On that arm the
harness's `docker stats` sampler (`run.sh` near 74 and 1013) also samples
every worker container.

**The overhead step, on leg C.** The instrument has no off switch, so its
cost is measured against a binary without it. Two servers run side by
side on the box, each at the frozen limits and on the same bucket: the
Run A image and the Run B image. On this statement's path they differ by
the instrument alone (tasks Q2 and V1); the pre-registration names the two
commits. The harness sends `mb_single_gauge_instant` to them in
turn, one statement in flight, five passes each, and sends the same
passes to two servers of the Run B image for the A/A band.

**Regimes.** `fresh-process` and `primed` are Ravel-only names. They are
not ADR-0927's cold and warm, which #3794 has yet to define.

**Passes per statement.** A statement a track reads runs five passes, the
minimum of ADR-0927's band 3, and its track figure is the median of the
five per-pass values. Every other statement runs once.

- Leg H runs in this order. First the statements that carry a
  pre-registered row: the 90 unaligned one-day windows, primed, five
  passes (T1, and the wall and probe-bytes rows), then the three
  unaligned 30-day windows, one pass each (the three 30-day rows). Then,
  one pass each and read by no track and no row: the 90 windows
  fresh-process, the 90 aligned one-day windows, the three aligned 30-day
  windows and the three multi-step range queries (one per probe). Only
  these last four may be dropped, when the leg would otherwise pass its
  time limit, from the end of that list backwards. Each dropped statement
  is recorded in the readout as "not run, time limit", so every
  pre-registered figure is still present exactly once. (Run B's labelled
  lists on this leg are droppable too, and are dropped before these: see
  the Run B additions amendment below.)
- Leg C: each of the nine statements above (the rate query local and
  under fan-out; the range count at 15 s and at 60 s; the instant count;
  the presence count; the distinct-pair statement over HTTP and over
  Flight with and without fan-out), five passes. The overhead step keeps
  its own five. (Run B adds labelled lists to both legs that no track
  reads: see the Run B additions amendment below.)

Both legs fit the limits of owner question 6 (derived, each call at its
bound, and three probes for each window kind, as the 90 unaligned windows
have). Leg H: at 13.5 s a window, the top of its pre-registered band, a
pass of 90 windows is about 20 min. The part with pre-registered rows is
about 137 min: five primed passes 101 min, the three unaligned 30-day
windows at 120 s each 6 min, and a 600 s pass for each if all three time
out 30 min. The part that may be dropped is about 113 min: the
fresh-process and aligned one-day passes 20 min each, the six aligned
30-day and multi-step calls at 120 s each 12 min, and their 600 s passes
60 min. In all 250 min, about 4.2 h of 6 h. At the slowest call the
baseline saw, 23.7 s, every window included, the part with pre-registered
rows needs 214 min and the whole leg 357 min, which is why only the
second part may be dropped. Leg C: 9 statements times 5 passes at 120 s
is 90 min, a 600 s pass for each that times out at most 90 min (the rate
query's local 600 s pass is one of them), and the overhead step's 20 calls
at most 40 min and in practice seconds: at most 220 min, about 3.7 h of
5 h.

Judged on a single value: T6, whose figure comes from the one 600 s pass
owner question 2 allows, and any statement rule 2 judges on its 600 s
pass. Such a figure is judged with a margin m, one fifth of the gap
between the condition's start figure S and close figure C. It gives a
start verdict only at or beyond S by m on the far side from C, and a close
verdict only at or beyond C by m on the far side from S. Where a fifth of
the gap would reach or pass the bound of the quantity (0 or 100 % for a
share; 1 for the two row ratios, since a filter or a dedup only removes
rows), m on that side is a fifth of the distance from the figure to the
bound instead. A condition with a start figure and no close figure (T4's
first-frame share) takes a fifth of the distance from S to the bound as
its m. A single-pass figure inside either margin gets the one more
measurement of rule 6, and is then judged on the median of the two with
no margin. A figure from a five-pass statement is judged on its median
with no margin. This qualifies rule 3 and adds no verdict. The
single-pass values (derived):

| Track | Condition | S | C | m | Single-pass start | Single-pass close |
|---|---|---|---|---|---|---|
| T1 | probe `unionMs` share of wall | 50 % | 25 % | 5 points | 55 % or more | 20 % or less |
| T2 | reduce share of slice wall | 10 % | 5 % | 1 point | 11 % or more | 4 % or less |
| T3 | resident growth beyond peak reserved | 1 GiB | 256 MiB | 153.6 MiB | 1,177.6 MiB or more | 102.4 MiB or less |
| T4 | first-frame share of slice wall | 90 % | none | 2 points, a fifth of the 10 points to 100 % | 92 % or more | none |
| T4 | frame bytes in a slice | 256 MiB | 64 MiB | 38.4 MiB | 294.4 MiB or more | 25.6 MiB or less |
| T5, T6 | the condition's share of wall | 30 % | 15 % | 3 points | 33 % or more | 12 % or less |
| T7 | rows shipped per row that passes the filter | 4 | 1.5 | 0.5 to start; 0.1 to close, a fifth of the 0.5 to 1 | 4.5 or more | 1.4 or less |
| T8 | projection and aggregate share of compute | 20 % | 10 % | 2 points | 22 % or more | 8 % or less |
| T9 | rows that pass the filter per distinct tuple | 100 | 10 | 18 to start; 1.8 to close, a fifth of the 9 to 1 | 118 or more | 8.2 or less |

The other conditions are judged with no margin, single pass or not:
points against samples (T5, T6) is a count fixed by the plan and the
stamped catalog state, not a timing, so it does not vary between passes;
#3788 resolved (T6), whether the Flight arm answers where HTTP answers
(T7), and T7's verdict (T9) are facts, not figures with a spread.

**State preconditions**, verified before the first statement and after any
restart, and stamped into the report: image digest and a release binary at
a path naming its commit; HEAD level, fold state, part count and object
bytes equal to the source run's (120 parts, 11,986,560,171 B for leg H);
format versions; index switches; CPU and memory caps; the cache state each
regime claims; the read-only check; load average.

**Pre-registered figures.** Posted on #4802 before either run, with the
file and field that holds each and the script that asserts it
(`stage1-check.sh`: present exactly once, inside its range).

| Figure | Leg | Expected | Miss if | Source |
|---|---|---|---|---|
| Wall per one-day window, primed, median | H | 9,019 to 13,529 ms | outside it | comment 7313468170 (11,274 ms), 0.8 to 1.2 times, predicted |
| Probe bytes from cache per call | H | 49,512,664 to 120,826,434 B, the baseline's 52,118,593 to 115,072,795 B widened by 5 % | outside it | s3://ravel-clickbench-e28771/metricsbench/mb-3941r-20261201T092735Z-c3ef576ff/out-run/readback-l1.json |
| Stage coverage: `otherMs` over `wallMs` | H, C | at most 0.10 | above 0.10 on any statement | predicted |
| Timed-out repetitions with a record | H, C | all | any `missing` | predicted |
| Instrument overhead on `mb_single_gauge_instant`: Run B image against Run A image | C | inside that statement's own A/A band (ADR-0927, band 3) | outside it | predicted |
| 30-day unaligned window, segments opened | H | 120 | below 100 or above 120 | predicted; pull request #4791, decision (g) |
| 30-day unaligned window, probe bytes from cache | H | 190 to 260 MB | outside 150 to 300 MB | predicted; pull request #4791, decision (g) |
| 30-day unaligned window, wall | H | 36 to 56 s, or a refusal or kill recorded as the outcome (#3818) | an answer outside 25 to 70 s | predicted; 301 to 468 ms per opened segment in readback-l1.json, times 120, assuming linear scaling (with the four commit-token objects counted as segments: see the ADR-0118 and wall-row amendment below) |
| Rate query, local, frozen limits | C | `timeout` in every pass | any answer | predicted; #4615, where it timed out before and after the fold; the fold state is stamped |
| Distinct pairs per populated minute | C | 16 | any other value | predicted; 4 `method` by 4 `status` values in workload.json |

**The decision rule.** It is total: every outcome of the readout has a
verdict, so the orchestrator applies it with no further owner question.

1. A statement's split counts only if its stage coverage row holds and its
   state stamps match. Otherwise it is an instrument or state miss: fixed
   and measured again, with no track verdict from that statement.
2. Any Run B statement that times out at 120 s gets one 600 s pass in the
   same run and is judged on it. If it also fails there (timeout, refusal
   or kill), its record picks the next single-variable experiment, and
   every track that needs it stays closed.
3. A track starts only at or above its start figure. At or below its close
   figure it is closed. Between the two it is parked: not built in this
   epic, recorded with its numbers, reopened only by a new measurement.
4. A phase or stage that holds 30 % or more of a priced statement's wall
   and belongs to no track gets its own issue and one single-variable
   experiment. No track is built for that statement until it reads out,
   and this ADR gains an amendment that records it, with its marker
   (`docs/adrs/README.md`, "Amending an ADR").
5. A closed or parked track is closed on #4802 with its numbers by the
   orchestrator. Approval of this ADR approves that rule.
6. If a track's start figure is still absent after one instrument fix and
   one more measurement of its statement, the track is parked with that
   record. There is no third run for it in this epic.

Every threshold below is proposed here and pre-registered on #4802 before
Run B. Shares are of the statement's median wall unless stated. The second
table names the field that holds each start figure and the task that
produces it before Run B. (What the pre-registration must state about the
fields as landed: see the instrument amendment below.)

| Track | Statement | Starts when | Closed when | Figure it must move | Source |
|---|---|---|---|---|---|
| T1 history probe | one-day windows, primed | probe `unionMs` is 50 % or more of wall | below 25 % | median wall, 11,274 ms today | predicted |
| T2 single-pass count | instant count under pushdown | worker reduce time is 10 % or more of slice wall | below 5 % | reduce time and allocated bytes per slice | predicted |
| T3 budgeted worker merge | rate query, fan-out arm | a worker's resident memory grows during the statement by 1 GiB or more beyond its peak reserved memory | by less than 256 MiB | worker peak resident memory, slice wall | predicted |
| T4 streaming frames | rate query, fan-out arm | first frame at 90 % or more of slice wall, and 256 MiB or more of frames in a slice | under 64 MiB of frames | first-frame time, worker peak resident memory | predicted |
| T5 grid operation | range count and presence statements, fan-out arm | the wire union, fold and evaluate are 30 % or more of wall, and steps times series folded is less than samples folded | below 15 %, or points at or above samples | wall against the best eligible route at equal total resources | predicted |
| T6 rate at the owner | rate query, 600 s pass | #3788 resolved, fold and evaluate 30 % or more of wall, steps times series folded less than samples folded | below 15 %, or points at or above samples | acceptance test 4 of Decision 6 | predicted |
| T7 SQL worker-side filter | distinct-pair statement over Flight, fan-out | workers ship 4 or more rows per row that passes the coordinator's filter, or the Flight arm fails where HTTP answers | under 1.5 rows, and the Flight arm answers wherever HTTP answers | rows and bytes shipped per slice | predicted |
| T8 dictionary projection | distinct-pair statement over Flight, no fan-out | the projection that evaluates `label()` and the aggregates over its keys are 20 % or more of the plan's summed compute time | below 10 % | that compute time; the drain stage wall over HTTP | predicted |
| T9 worker-side tuple dedup | distinct-pair statement over Flight, fan-out | T7 has started, and 100 or more rows pass the coordinator's filter per distinct tuple | T7 closed, or under 10 rows | rows shipped; merge, dedup and aggregate compute time | predicted |

| Track | Field that holds the start figure | Produced before Run B by |
|---|---|---|
| T1 | `timings.phases.probe.unionMs` over `timings.wallMs`; the branch from that phase's `computeMs` and `waitMs` over its `busyMs` | Q2 |
| T2 | `slices[].reduceMs` over `slices[].wallMs` | Q2 (the worker split), rendered by V1 |
| T3 | per worker container, resident memory at its peak during the statement less the sample before it, from the harness sampler, less that worker's largest `slices[].workerPeakReservedBytes` | D1 (sampler on worker containers); Q2 and V1 |
| T4 | `slices[].firstFrameMs` over `slices[].wallMs`; frame bytes per slice from the existing `wire_bytes_consumed` of the fragment entry, the response frame bytes the coordinator accepted for that slice (`FragmentStatEntry`, `services/ravel-server/src/distrib.rs` near 1464 to 1480); worker resident memory from the sampler of the T3 row | Q2 and V1; D1 for the sampler |
| T5 | `timings.fanout.wireUnionMs` plus `stages.foldMs` plus `stages.evaluateMs`, over `wallMs`; the grid's steps times `seriesFolded`, against `samplesFolded` | Q2 (the wire union time comes with V1: see the as-landed amendment below) |
| T6 | `stages.foldMs` plus `stages.evaluateMs`, over `wallMs`, on the 600 s pass; 121 times `seriesFolded`, against `samplesFolded` | Q2 |
| T7 | in the Flight log line: summed slice rows of `DistributedScanExec` over the output rows of the filter the coordinator applies above the dedup; and the status of each arm | SQ0; read by B1 |
| T8 | in the log line of the Flight run without fan-out: compute time of the projection that evaluates `label()` and of the aggregates, over the compute time summed over all operators | SQ0; read by B1 |
| T9 | in the fan-out log line: the filter's output rows over the output rows of the DISTINCT aggregate | SQ0; read by B1 |

T9's start figure is read before T7 exists because the filter's output is
what a worker would ship once T7 lands. On the measurement tenant it is
expected near 18,750 rows per tuple (derived: 75,000 matching series, four
samples a minute, 16 pairs).

T1 then branches on the probe phase's own split. Catalog decode and
matching at 50 % or more of probe `busyMs`: benchmark a bounded in-memory
cache of matching series ordinals per immutable RSEG, keyed by tenant,
segment content hash, reader version and canonical selector, used only
after the live snapshot is resolved and erasure reapplied, charged to the
memory budget, compared on repeated and new selectors. Waits at 50 % or
more: measure queue and compute time per admitted probe before any
concurrency change. Neither is built before its benchmark. (T1's branch
gains a condition: see the Run B additions amendment below.)

The grid operation is not aimed at the history windows. They match 1 to 2
series, at most about 11,520 samples a call (derived: 5,760 samples a day
at 15 s), so moving the count to a worker removes almost nothing there.

### 3. PromQL worker track

**First the two defects (task Q1, first wave, not conditional).**

- **#4803.** The first deliverable is the reproduction test, shown failing
  on current `main`: `max_over_time(count_over_time(m[5m])[1h:1m])` through
  the engine with pushdown forced on, compared with forced-local. Then the
  fix, in two parts. A call under any subquery is not a candidate. And a
  matcher set fetched as a pushed operation has no raw source, so an
  evaluator read that the pushed result cannot answer is a typed internal
  error, never an empty series. If the test passes on `main`, the issue is
  closed and the test stays as a pin.
- **#4804.** Test first: local and pushed execution refuse at the same
  series and sample thresholds. The worker passes `min(wire, own)` caps to
  its merge in place of `usize::MAX`. The coordinator counts partials
  against `max_series` as slices land and the summed `samples_returned`
  against `max_samples`, with the typed errors the local path gives.
  `samples_returned` becomes the figure the local fold charges for the same
  matcher set. Every slice still carries the whole budget, so a slice that
  alone exceeds it means the query does. (Equal thresholds hold because the
  pushdown's eligibility was narrowed: see the as-landed amendment below.)

**The three worker costs**, each its own change, each reporting allocated
bytes, peak resident memory and first-frame time before and after:

- T2: one pass that counts eligible samples and computes only the folds
  the request asked for.
- T3: the local path's budgeted fold on the worker (`RunFold`,
  `engine/sample_fold.rs` near 222 to 225, 382 to 427 and 923 to 940):
  folded per segment as it lands, charged to the memory budget, caps
  enforced as series are added, segments fetched concurrently.
- T4: frames sent through a bounded channel as series complete. A slice
  still counts only after its terminal summary, and a failed attempt's
  frames are discarded whole.

**The grid operation (T5).** A new field on the request, exclusive with the
existing `partial_aggregate`:

    WindowOp { op: COUNT_OVER_TIME | PRESENT_OVER_TIME,
               range_ns, first_sel_ts_ns, step_ns, steps }

and a new response frame, one per series: the series id, its labels, the
ascending indexes of the steps whose window is not empty, and for a count
the count at each. A series with no such step sends no frame.

```mermaid
sequenceDiagram
    participant Cl as Client
    participant Co as Coordinator
    participant W as Owning worker, one per slice
    participant S as Object store
    Cl->>Co: query_range with count_over_time(sel[5m])
    Co->>S: resolve one pinned snapshot
    Co->>Co: gates: call shape, one consumer, no remote, one stable generation, cost, points fewer than samples
    Co->>W: request v6 with pinned segments, matchers, whole budget, deadline, WindowOp
    W->>S: plan, probe and scan the slice
    W->>W: merge runs by provenance, drop stale markers, one forward pass per series over the grid
    W-->>Co: one frame per series, only steps with a non-empty window
    W-->>Co: summary with status, series and samples charged, costs and times per phase
    Co->>Co: a slice counts only after its summary, caps over the sum, a repeated series is a hard error
    Co->>Co: evaluator reads the grid at each step and runs the rest of the expression
    Co-->>Cl: result with stats.timings and route pushdown
```

Exact semantics, each equal to the evaluator's:

1. The grid is in selector time. The coordinator computes it: step time
   minus `offset`, or the `@` value, which is constant, so an anchored
   selector sends one step and the coordinator repeats its value
   (`crates/ravel-promql/src/plan.rs` near 285 to 293; `eval.rs` near 1576
   to 1583).
2. Each window is `(sel_ts - range, sel_ts]` in nanoseconds (near 1616 to
   1621).
3. A series' samples are its runs merged under the dedup order the local
   path uses. Stale markers are dropped after the merge has picked the
   winner at each timestamp, never before (ADR-0103's narrowing; `eval.rs`
   near 520 and 1605 to 1610).
4. A count is the number of samples left in the window. Presence is a count
   of at least one.
5. An empty window gives no point, and a series with no point is absent
   (near 1623 to 1625 and 1637).
6. A slice that holds a matching native-histogram series answers
   `UNSUPPORTED` with its spend, and the whole query takes today's route
   (`service.rs` near 1240 to 1249).

One implementation of the window bounds: the per-series cursor loop, inline
today in `eval_range_matrix_reduction` (`eval.rs` near 1555 to 1695), is
extracted into a public function of `ravel-promql` that the evaluator and
the worker both call (task P1). A slice mapped to the coordinator runs the
same code with no RPC, as it does today
(`services/ravel-server/src/distrib.rs` near 1318).

**Ownership.** ADR-0103 decision 1, unchanged and evaluated on the resolved
segments: no remote this tenant reaches, and every resolved segment's
ingest hour inside one stable shard generation, slack excluded
(`distrib/pushdown.rs` near 61 to 131). It proves no series is on two
slices. Late data is covered because the check reads ingest hours.
Duplicates inside one slice are resolved by the worker's merge.

**Eligible:** `count_over_time` or `present_over_time` over a literal
matrix selector, in an instant or a range query, not under a subquery; the
only pushed call in the query; the only consumer of its matcher set; the
ownership gate; the cost gate; and predicted output points fewer than the
samples the route would fetch, from the catalog's sample counts. On the
measurement tenant a 15 s step gives about 0.86 points per sample and a
60 s step about 0.22 (derived: 121 or 31 steps against 140 samples a
series).

**Stays on today's route:** native histograms and mixed windows; a
selector shared with a raw consumer or a second window; federated tenants;
a tenant inside a reshard's slack or across generations; `min_over_time`
and `max_over_time` (#591); every other function; a worker on another
protocol version.

**Version.** The request field changes what a worker returns, so
`PROTOCOL_VERSION` moves from 5 to 6, staged as ADR-0103 staged its bump:
fields and worker code first, unreachable, then the caller and the flip in
one change. Equality stays the rule. A version 6 coordinator ranks only
version 6 workers and runs the other slices itself; the answer is the same
in every mix. The SQL roster filters on the same constant
(`services/ravel-server/src/sql_distrib.rs` near 91), so during the roll
SQL slices also stay off older workers. The roll costs parallelism, not
answers.

**Budgets.** As #4804's fix: the worker enforces `min(wire, own)` for
series, samples and bytes, the coordinator enforces the totals, and the
spend is the samples read, even when the answer is a few bytes. A refusal
is the typed error the local path gives and is not re-dispatched.

**Cancellation.** No cancel message is added. With T4 a dropped stream
fails the worker's next send and stops the scan at a segment boundary.
Whether the fragment server drops a handler future before its response
starts is not established, as for the HTTP server in Run A; the test
`coordinator_drop_releases_the_worker_slice` settles it for this path, and
the worker's own deadline remains the bound.

**Rate at the owner (T6) is a separate, gated decision.** Per-series
`rate` over each complete series at its owner, with reset handling and
edge extrapolation from the function the evaluator calls
(`functions/rate.rs` near 243 to 317, made callable by task P1); points
returned per series with labels in a dictionary per batch; the coordinator
merges in the evaluator's canonical label-set order and applies its
existing compensated sum (`aggregate.rs` near 99 to 224 and 395 to 402).
No per-shard float sum, ever. It is not built until T6's figures hold and
issue #3788 is resolved for this workload, because an answer graded
`incorrect` is never timed (ADR-0927 decision 4). On the benchmark grid
the stream is 36,300,000 points, about 290 MB (277 MiB) of values before
labels (derived), against 675,452,432 B of decompressed samples in R6.
Fixing
that issue is its own work, outside this epic.

### 4. SQL track

The statement, on the measurement tenant's labels:

    SELECT minute, COUNT(*) FROM (
      SELECT DISTINCT date_bin(INTERVAL '60 seconds', ts, TIMESTAMP '1970-01-01 00:00:00') AS minute,
             label(labels, 'method') AS a, label(labels, 'status') AS b
      FROM samples
      WHERE label(labels, '__name__') = 'metricsbench_requests_total'
        AND label(labels, 'job') = 'metricsbench-api'
        AND ts >= TIMESTAMP '<start>' AND ts < TIMESTAMP '<end>'
    ) AS seen GROUP BY minute ORDER BY minute

```mermaid
flowchart TB
    C[Flight SQL client] --> CO["Coordinator: one snapshot, cost gate, signed slice tickets carrying budgets"]
    CO --> W["Worker, one per slice: scan pinned segments, erasure, then matchers and time range"]
    W -->|"plan reads a value: raw rows"| M["Coordinator: ordered merge and authoritative dedup, today's lane"]
    W --> P["Project label values, dictionary kept"]
    P --> D["Local dedup of the key tuple"]
    D -->|"one row per local tuple"| R["Coordinator, the one reducer: tuple equality by value, count per minute"]
    M --> A[Existing aggregation]
    R --> C
    A --> C
```

In order:

1. **Budgets and typed refusals (task S1, not conditional; the budget part
   of #4805).** Test first. The slice ticket carries the request's lowered
   budgets in the block it has had since version 8 and leaves empty for
   slices. That block holds three limits: bytes scanned, store requests
   and segments (`flight_ticket.rs` near 126 to 131), and
   `check_slice_claims` does not refuse it (`flight/slice.rs` near 168 to
   180). The worker clamps each to its own limit. A refusal comes back
   typed, and a deterministic refusal is neither re-dispatched nor read
   again locally. S1 adds no series or sample cap to the ticket, and no
   ticket version. On this lane a worker ships unfiltered rows from before
   the dedup, so the query's caps cannot be judged on a slice: the worker
   keeps its own per-scan series cap and the coordinator's dedup counter
   keeps the sample cap, as today.
   Slice admission gets its own class, as PromQL fragments have (task
   S1b).
2. **Worker-side matchers and time range (T7).** A metrics block in the
   slice ticket, under its MAC, as logs and spans already have
   (`flight_ticket.rs` near 1417 to 1440). It is prune-only: the
   coordinator still applies every filter above the merge, and a worker
   that ignores the block returns the same rows. Only predicates on series
   labels and `ts` go to a worker, never one on `value`. The block also
   carries the query's series cap, which now counts matched series; a
   slice that alone exceeds it means the query does.
3. **Dictionary-preserving label projection (T8).** `label()` keeps its
   string type for clients. An internal form, chosen by a physical rule
   when the value feeds a grouping, returns a dictionary that reuses the
   batch's keys. An absent label is a null key, not a valid key over a
   null entry (issue #3521). Equality across batches and workers is by
   value. NULL stays distinct from the empty string.
4. **Local dedup of the key tuple, coordinator as the reducer (T9).**
   Admitted only when every key and every predicate is a function of
   series labels and `ts`, checked on the plan. It is exact without the
   ownership proof (derived): the dedup keeps one candidate per
   `(series_id, ts)` and never removes the key, and every candidate of a
   key has the same labels and timestamp. COUNT, SUM, AVG or a MIN or MAX
   of values is not such a plan and stays on the merge. Rows no longer
   pass the coordinator's sample counter (`dedup.rs` near 272), so the
   fragment carries the query's sample cap, the worker dedups its slice's
   samples before it projects and counts what is left, and the stream
   ends with that count. A slice over the cap refuses typed, which is
   exact. The coordinator sums the counts. The sum is exact under
   ADR-0103's ownership gate. Without the gate it is an upper bound, so a
   sum over the cap sends the statement to the raw lane, which counts
   exactly, and never refuses on the bound.

**The final distinct and count.** Three options:

- **A. The coordinator is the single reducer.** No new transport. It
  receives one row per worker-local tuple and runs DataFusion's existing
  aggregation, which can spill (ADR-0954). Its limit is one process's CPU
  and memory.
- **B. A worker-to-worker exchange on the signed-slice machinery.** It
  needs a ticket that carries routing, a receive buffer with flow control
  and a budget, an admission class that cannot deadlock, a failure rule
  for a slice with a downstream consumer, and cancellation fan-out. None
  exists.
- **C. The `datafusion-distributed` crate.** Its 4.0.0 and 5.0.0 releases
  target DataFusion 55; 6.0.0 needs 56 (the crate's published
  documentation, read on 2026-12-01). It brings network shuffle, coalesce
  and broadcast operators and a worker server. It would add
  `datafusion-proto` and five other crates to the lock (a name check
  only), and its default features turn on DataFusion's `parquet` feature,
  which every `datafusion` dependency in this workspace disables
  (`default-features = false`). The pages read name no authentication, tenant
  scope, signed work scope, query budget, admission or cancellation, and
  say a failed query restarts from the beginning. Ravel would supply all
  of those, a codec for its plan nodes and a worker session. Not built.

The first release is A. B and C are not built in this epic. The run that
accepts T9 reports the reducer's share of wall, its peak reserved memory
and its spill bytes; B gets its own ADR only if that share is 50 % or more
or the reducer reaches its memory cap on the pre-registered wide fixture.

**Skew rules, for any later exchange.** With many bins, hash by the bin
alone, so one exchange also satisfies the outer grouping. With few bins,
or one bin holding more than twice its even share, hash by the full key
and add the per-owner integer counts per bin, which is exact. Report the
largest partition and the slowest worker. Ingest-hour boundaries do not
prove event-time ownership.

**Entry points.** Distribution stays Flight-only. T8 is local and helps
`POST /api/v1/sql` too; if it earns the gain alone, it ships alone. With
spill on by default, the Flight path most likely runs this aggregate in
one partition (derived by reading); task SQ0 captures the real plan before
anything is tuned. It also pins the in-process plan with DataFusion's
`subset_repartition_threshold` at its default of 4, at 2 and at 8
partitions. The setting shapes in-process exchanges only, and no task
changes it.

### 5. Selective search and long history

Owned elsewhere: selective series selection, the intent's selective label
search, by ADR-4146 and #4146, with its objects-mode run under #4749; long
history by the draft ADR-0118 (pull
request #4791). This ADR gives them two things. The timing block is built
off the phase list, so a new phase such as a rollup read gets time with no
further change. And Run B carries the draft's statements. It does not
decide any rollup, the series index's form, a build-side filter for joins,
or which of a rollup and the grid operation answers a statement both
could; the later of the two to ship states that. (ADR-0118 has since been
accepted: see the ADR-0118 and wall-row amendment below.)

### 6. Benchmark and release rules

ADR-0927 binds. Only `ok` is timed. Every status stays in the corpus
denominator. Per-query cost comes from the statement's own stats. A
difference counts only when it exceeds the statement's own band: the
relative median absolute deviation of its per-pass medians over at least
five passes (ADR-0927, band 3). Published figures come from the real-S3
lane.

**Arms**, on the same accepted input and catalog state: current local,
optimised local, current distributed, proposed operator. First with total
vCPU and memory fixed across coordinator and workers; then with resources
per worker fixed and 1, 2, 4 and 8 workers, to find the crossover. The
release decision uses separate processes over a real network and real S3.
Reported per arm: requests and bytes per phase, network bytes,
compute-seconds, and cost per correct completed workload, with refusals,
incorrect answers and timeouts shown, not dropped.

**Acceptance tests**, each pre-registered before its run:

1. **Exact window acceleration.** Bit-identical to forced-local Ravel for
   labels, timestamps, values, missing points, warnings and coverage, and
   `ok` under the corpus's rules, over duplicate L0 and L1 timestamps,
   stale markers, offsets and anchors, native and mixed histograms,
   erasure, late data, a reshard, mixed worker versions and an exhausted
   budget.
2. **SQL grouping.** On the pre-registered wide fixture, p95 at most half
   of the best eligible route's under equal total resources, with compute
   and S3 cost recorded. The intent's other threshold, half the
   inter-worker bytes of a two-exchange prototype, applies only if option
   B is built.
3. **A route on by default.** Short dashboard and series-discovery p95
   within 5 % of paired controls, bounded peak memory, no more failed or
   incorrect queries under concurrency. The workload is ordinary
   dashboards with a burst from one investigating client beside them.
4. **Retiring the rate timeout.** The full-cardinality query answers `ok`
   on every repetition inside the frozen 120 s.

**Rollout.** Each operator has its own switch, `off`, `shadow` or `on`,
and is `off` until its test passes. `shadow` answers from today's route,
then runs the new one against the same snapshot for a bounded number of
queries and compares bit patterns; a mismatch raises a counter and logs
the query id. Shadow spend is charged to its own class, and shadow never
runs in a benchmark.

**Retries and exactly-once.** A contribution is identified by query,
attempt, stage and slice. It counts once, when its terminal summary
arrives. A failed attempt's frames are discarded and its spend still
charged. A snapshot retry rebuilds from nothing.

**Failures.** A client gets a complete result under its coverage rules, or
the existing typed failure.

- **A worker dies after its first batch.** PromQL: the slice is discarded,
  re-dispatched once, then run on the coordinator, then failed typed, as
  today. SQL raw lane: the attempt is aborted with a typed error, as today
  (`distributed.rs` near 830 to 937). SQL tuple lane: the slice may be
  restarted, because adding the same tuples to a set twice changes nothing
  (derived) and nothing reaches the client before the aggregate ends.
- **Coordinator timeout.** The typed deadline error; the diagnostic record
  is written; workers stop on the dropped stream or their own deadline.
- **A reducer at its memory cap.** A spill-eligible plan spills (ADR-0954:
  planned so on Flight, on the retry after a memory refusal over HTTP).
  Any other plan refuses typed. Never a partial answer.

### 7. What becomes of each item of the intent

One row per item the intent asked for. "If Tn starts" means built only
when that track's start figure holds (Decision 2).

| Item of the intent | Outcome | Where |
|---|---|---|
| A diagnostic kept on timeout or cancellation | built unconditionally | Decision 1; Q2, V1 |
| MetricsBench extended to capture it | built unconditionally | D1, B1 |
| The capture list (route, segments, series and samples, bytes and requests by phase, waits, merge time, peak memory, first frame, identity GETs) | built unconditionally, with two changes: compute time in place of OS CPU, and no worker-to-worker bytes, since no such channel exists | Decision 1 |
| One-day probes after a fresh start and after warming | measured only | Run A, Run B leg H |
| Rate query local against fetch-only fan-out, one longer-deadline pass | measured only | Run B leg C |
| Bounded cache of matching series ordinals | benchmarked if T1 starts and decode dominates; built only on that benchmark | Decision 2 |
| Read-gate wait measurement | measured if T1 starts and waits dominate | Decision 2 |
| Single-pass count on the worker | built if T2 starts | Q3 |
| Budgeted merge on the worker | built if T3 starts | Q3 |
| Streamed frames | built if T4 starts | Q4 |
| Grid operation for count and presence | built if T5 starts | P1, Q5, Q6, V2 |
| The local executor runs the same operation | built with T5 for slices the coordinator runs; a query below the cost gate keeps the evaluator, which calls the same loop | Decision 3 |
| Rate at the owner | built if T6 starts and #3788 is resolved, prototype first | Decision 3 |
| The SQL rewrite exercised locally first | the plan is pinned unconditionally; the rewrite is built if T8 starts | SQ0, S3 |
| The `subset_repartition_threshold` setting | measured only: the plan is pinned at its default at two partition counts; not changed | SQ0 |
| Worker-side filtering by matchers and time | built if T7 starts | S4 |
| Worker-side dedup of the grouping tuples | built if T9 starts, with the coordinator as the reducer | S5, V3 |
| One exchange between workers, the intent's headline SQL experiment | not built in this epic. It gets its own ADR if, after T9, the reducer holds 50 % or more of wall or reaches its memory cap on the wide fixture | Decision 4; owner question 3 |
| The comparison with the `datafusion-distributed` crate | not done: no exchange is built to compare, and the dependency is not added | owner question 4 |
| Skew variants: few bins, a hot minute | the rules are stated for a later exchange; the hot-minute fixture is built and run against the coordinator reducer, measured only | Decision 4; B2 |
| The tile-ownership variant | deferred with the exchange, to its ADR | Decision 4 |
| The PromQL counterpart, `count(group by ...)(present_over_time(...))` | per-series presence at the worker if T5 starts; grouping and count stay at the coordinator; presence ORed per group on the worker is deferred | Decision 3; rejected item 12 |
| A persistent presence bitmap | not done | rejected item 4 |
| Published cold and warm runs | deferred behind #3794; `fresh-process` and `primed` are measured under their own names | Decision 2 |
| A burst from one investigating agent beside dashboards | measured only, in the default-on acceptance run | Decision 6, test 3 |
| The hot-minute corpus | built if a SQL track starts | B2 |
| Scaling over 1, 2, 4 and 8 workers, after equal total resources | measured only, in the default-on acceptance run | Decision 6 |
| The inter-worker-bytes clause of the second acceptance test | not applied; it needs an exchange | Decision 6, test 2 |
| Shadow comparisons | built if T5 starts; for SQL with V3 | Q7, V2 |
| Retries and exactly-once contribution | the existing slice rule is kept and stated; the tuple lane's restart is built if T9 starts | Decision 6 |
| Tests for a dying worker, a coordinator timeout, a reducer at its cap | built with the task each belongs to | Test plan |
| A route chosen per query from segments, bytes, grid, skew and workers | the existing cost gate plus the points-against-samples gate; calibration is measured in the scaling run; a new cost model is not built (#72) | Decision 3 |
| Selective label search | owned elsewhere | ADR-4146, #4146 |
| Long history | owned elsewhere; its statements are measured in Run B | pull request #4791 |
| A build-side filter for joins | not done: no statement here measures a join | Decision 5 |
| A different float tolerance | owned elsewhere | #65 |

## Rejected alternatives

1. **Translate PromQL into another plan representation** so one
   distributed planner serves both languages. It is a second
   implementation of window bounds, staleness, `offset`, `@` and float
   order. ADR-0007 chose one evaluator held to a differential test; the
   grid operation calls that evaluator's own loop.
2. **Per-shard partial sums for `rate`.** The aggregate sorts its operands
   by label set so the compensated sum lands on one bit pattern
   (`aggregate.rs` near 26 to 29 and 119). Partial sums in another order
   do not reproduce it.
3. **A lossy tolerance, so the rate query passes.** Exact is the default.
   The measured gap is about 2^30 ULP against a tolerance of 2^20, with
   the cause not found (#3788). A tolerance policy is #65's decision.
4. **A persistent presence bitmap.** A dense 30-day minute bitmap for one
   million groups is 5.4 GB, 5.0 GiB (derived: 43,200 bits a group). It is
   a new
   stored object with erasure and retention duties, and no measured query
   asks for it.
5. **A distributed planning library before worker-side filtering.** The
   cost found on the SQL side is workers shipping every row. A shuffle
   operator moves what the scan emits. Option C of Decision 4 lists what
   the library lacks.
6. **Raise the deadline instead of diagnosing.** It changes which
   statements time out, which is why ADR-0927 would not lower it either,
   and it hides drift: the rate query sat at about 118 s before it crossed
   120 s (#4615). The 600 s pass is diagnostic only.
7. **Put the diagnostic in the 504 body and set the server deadline below
   the client's.** It changes a frozen limit, and a client that
   disconnected still gets nothing.
8. **The audit record, a metric label, or the spans alone as the carrier
   of the timeout record.** The audit record is the tenant's evidential
   log on object storage, and a failed audit write fails the query closed;
   operational detail does not belong in it. A per-query label is
   unbounded, and label keys are a closed enum
   (`docs/guides/observability.md` near 64 to 72). Spans need a collector,
   do not tile, and are unverified past a deadline.
9. **Build the instrument before any measurement.** The spans already
   split a completed local query. Run A costs one script task.
10. **A capability bitmap in the fragment protocol, or an explicit cancel
    message.** Equality is the shipped rule in both lanes' rosters, and a
    second mechanism for one operation is more to keep correct. Nothing
    measured needs a cancel message; its test comes first.
11. **Worker-side COUNT or SUM of values in SQL.** It double counts a
    series written under two shard generations unless the ownership gate
    holds, and the distinct statement does not need it.
12. **Change `label()`'s type for clients, or combine presence per group
    on the worker in the first release.** The first is visible on Flight.
    The second is another implementation of grouping that ADR-0103's
    narrowing deferred, and no figure asks for it yet.

## Consequences

- A PromQL response gains a timing block, and a query that times out or is
  cancelled leaves a record a client can fetch by an id it chose.
- The process holds up to 8 MiB of diagnostic records and writes one log
  line per failed or slow query. A Flight SQL statement that carries a
  query id logs one line of per-slice and per-operator figures.
- Every task in `ravel-query` or `ravel-server` needs an amd64 executor
  with at least 14 GB of memory, so the serial chain also waits on that
  capacity.
- The existing pushdown refuses queries it answered before: those over the
  tenant's series or sample cap. That is the fix, and the release note
  says so.
- A protocol bump to 6 lowers parallelism in both lanes for one rolling
  upgrade.
- Three box runs complete Stage 0. Until they read out, no optimisation
  is built, and some tracks may never be.
- If every track starts, the work is 11 waves. The seven `ravel-query`
  tasks end at wave 8, and the SQL chain S1b, S4, S5, V3 sets the last
  three.

## Open owner questions

Approval of this ADR approves the recommendations below unless the owner
says otherwise. The owner approved the ADR on 2026-12-02 with the
recommended answer to each question (#4802).

1. **Where the timeout diagnostic lives.** Recommended: the in-memory ring
   behind an authenticated endpoint, plus one log line. Under the other
   answer, the audit record, every tenant's audit store grows with
   operational detail and the record's documented attributes change.
2. **The benchmark deadline rule.** Recommended: harness and server both
   stay at 120 s; the harness fetches the record by id after a timeout; one
   labelled 600 s pass is allowed, sidecar only. The other answer, a server
   deadline below the client's, changes the server's frozen limit. (Run B
   adds labelled lists: see the Run B additions amendment below.)
3. **Is the exchange between workers in this epic?** The intent asked to
   prove one distributed SQL aggregate end to end with one exchange among
   workers. Two complete answers:
   - **Recommended: no exchange in this epic.** The distinct count is
     proved end to end with worker-side filtering and tuple dedup and the
     coordinator as the single reducer, and the acceptance run measures
     whether an exchange would pay: the reducer's share of wall, its peak
     memory and its spill bytes on the wide and hot-minute fixtures. This
     gives up the intent's headline. No exchange is demonstrated, the
     inter-worker-bytes threshold is not tested, the skew and tile variants
     and the library comparison are not run. The exchange gets its own ADR
     if the reducer holds 50 % or more of wall or reaches its memory cap.
   - **The other answer: build it here.** It adds a second ADR with its own
     approval, for the transport: a routed ticket, a receive buffer with
     flow control and a budget, an admission class, and failure,
     cancellation and mixed-version rules. It adds at least five tasks
     after S5: the exchange wire and ticket, the reducer fragment and
     buffer (both `ravel-sql`, high risk, alone), the listener and
     admission wiring and a reachability test with faults
     (`ravel-server`), and the two-exchange prototype the threshold
     compares against. That is at least four more waves and one more
     acceptance run (derived from the wave rule, not planned in detail).
4. **A new external dependency: may `datafusion-distributed` be added, even
   for a prototype?** Recommended: no, not on `main` in this epic, and no
   prototype unless question 3's trigger fires. Reasons in Decision 4,
   option C. This epic adds no other crate. Run A adds one collector
   container to the benchmark's compose file, pinned by digest; that is a
   harness image, not a workspace dependency.
5. **Does the rate experiment wait for #3788 or include fixing it?**
   Recommended: it waits, and #3788 is scheduled as its own work. Until it
   is fixed, acceptance test 4 cannot pass and no speed-up of that query
   can be shown, whatever is built.
6. **The measurement machines.** Asked for now: Run A, one fresh
   `c6a.4xlarge` (the class the baseline ran on), up to 4 h; Run B leg H,
   the same class, up to 6 h; Run B leg C, one `m6a.4xlarge` (the class of
   R6 and M1), up to 5 h. Each is dedicated, self-terminating, and reads
   its kept bucket read-only as Decision 1 defines it, with the two named
   exceptions. Durations are derived from the baseline's wall figures.
   Later: one acceptance run per track that starts, at most three, each
   pre-registered; the scaling run needs up to nine machines. Recommended:
   approve the three now and the later ones with this ADR.
7. **The decision rule.** Approval lets the orchestrator close or park a
   track on its numbers with no further question (Decision 2).

## Changes to ADR-0071 and ADR-0103

Not applied here. Each lands as its own section in the changed ADR, one at
a time, with its marker (`docs/adrs/README.md` near 238 to 300).

- **ADR-0103, with task Q6.** The narrowing section's "single evaluation
  step" becomes a grid; `present_over_time` joins; "evaluates exactly once"
  is restated as "at the query's own evaluation timestamps, never under a
  subquery".
- **ADR-0071, with task Q1.** The budget rule that leaves series and sample
  counts of a pinned slice to the coordinator gains its exception: a
  pushed slice enforces them on the worker too, because no sample crosses
  the wire to be counted.
- **ADR-0071, with task S1.** The Decision text is stated as the code is:
  a metrics SQL slice is not pruned by matchers. Task S4 changes that when
  it lands. The same text's N endpoints need no change here: ADR-1689
  already keeps one client-visible endpoint.

## Contradictions found, and where each is reported

1. ADR-0071's Operational model promises per-slice tracing spans; the
   fragment path opens none and `trace_context` is sent empty. Reported on
   #4805, comment 7328073452.
2. ADR-0071's Decision says workers prune by matchers; for metrics SQL
   they prune nothing. This is #4805; task S1 states the text as the code
   is. Its N-endpoint wording is not a contradiction: ADR-1689 superseded
   it and keeps one client-visible endpoint (near 211).
3. `docs/query-engine.md` near 3257 to 3260 and `distrib/service.rs` near
   1295 to 1298 describe a coordinator sample re-check that does not
   exist. This is #4804; task Q1 makes the sentence true.
4. The worker keeps a slice's decoded runs outside the memory budget (an
   inference from return types). Reported on #4804, comment 7328072848. T3
   fixes it only if T3 starts.
5. `proto/ravel/queryfrag.proto` near 1 to 8 calls itself a transient wire
   contract; the repository's frozen-format list names every schema under
   `proto/` with no exception. Reported nowhere else; "Format rule
   answers" says how this ADR reads the two.
6. `deploy/metricsbench/README.md` near 291 says a deadline hit is
   `refused(budget)`; every recorded hit on the rate query is `timeout`.
   Reported in #4806; task D1 edits that file.
7. The profile-hotspot skill says the ADR-0044 spans are not implemented;
   they landed on 2026-08-05. Reported in #4806, and in no task here.
8. ADR-0044 near 273 says "There are no spans on the query path today". It
   is stale in the same way as the skill, and belongs with it in #4806.
9. Stale text at the eight sites that #4804 and #4805 list; each is fixed
   by the task that touches the file.

Two earlier findings are closed. #4803 now names
`crates/ravel-promql/src/plan.rs`. And the Stage 0 section of #4802 now
carries its stamp, its sources, the rate query's per-phase table, the two
search states and the spans paragraph.

## Format rule answers

No RSEG, catalog, commit record, identity or key-layout byte changes. No
`sys/compat` family is touched and nothing is activated. (Summary field 3
changed meaning in task Q1: see the as-landed amendment below.)

**`proto/ravel/queryfrag.proto`, request field 16 and response frame 7
(task Q5, flipped by Q6).**

- Rule: schemas under `proto/` are frozen, so this ADR is required and
  numbers are only added. The file is a wire protocol that stores nothing
  (`docs/compatibility.md` near 99), so it has no migration class and no
  dual-reader window. The proto-record rule is applied as ADR-0096 and
  ADR-0103 applied it.
- Older peer: a version 5 worker would skip field 16 and return raw
  frames to a coordinator that expects grid frames. The answer would
  change, so the version moves to 6. With equality at routing and at
  request time, no version 5 worker receives the field and no version 5
  coordinator sees frame 7. One that did would decode it as an empty frame
  and fail the slice typed (`distrib/client.rs` near 507), never misread
  it.
- `docs/compatibility.md` row 99 changes to protocol 6 in task Q6.

**The same file, one new `Summary` field, number 7 (task Q2).** A nested
message that holds the per-phase costs and times, the reduce time, the
worker's peak reserved bytes and the record GETs. It is a message, not
bare scalars, so that absence is visible on the wire: an older worker's
omission decodes as absent and is reported as not reported, never as
zero. An older coordinator skips the field and reads the pooled snapshot
in field 1 as today. The coordinator shows these figures only in the
timing block and charges none of them to a budget; record GETs stay off
the slice's budget, as they are today (`distrib/service.rs` near 1073 to
1085), so an older worker's omission changes no refusal. Answers, budgets
and fencing do not change, so the repository's proto-record rule asks for
no bump. ADR-0096 and ADR-0103 both bumped and are no precedent for this
case. (Field 7's bytes count toward the slice byte cap: see the
instrument amendment below.)

**The Flight slice ticket (`RFT1`).** Not a frozen persistent contract: a
MAC'd blob bounded by its deadline (`flight_ticket.rs` near 300 to 320).

- Budgets (task S1): the block exists since version 8 and carries bytes
  scanned, store requests and segments (`flight_ticket.rs` near 126 to
  131). It carries no series cap and no sample cap. S1 fills the three it
  has and changes no version; an older worker that ignores the block
  scans under its own limits, as today. The two missing caps ride the
  versions below, each with the lane that can judge it.
- Metrics pushdown block (task S4): a new slice-surface version, 13, with
  the matchers, the time bounds and the series cap. An older worker
  refuses it on the version byte and the slice takes the existing
  re-dispatch and local path. The block only prunes.
- Key-tuple fragment (task S5): a further version, 14, with the key
  expressions and the sample cap, refused the same way, so an older worker
  never returns raw rows where tuples are expected. The coordinator also
  checks every worker batch's schema (`distributed.rs` near 669), so a
  wrong shape fails typed. How the stream carries its closing row count
  is settled by S5; it was not read.

**Response shapes** (`data.stats.timings`, `queryId`, the diagnostics
endpoint, the request header, the Flight metadata key and its log line)
are not persistent formats. They are additive.

## Test plan

Written by the implementing tasks, over `MemoryStore` objects from the
real writers, with `FaultStore` and its counters where a failure is named.
Each is shown failing on the wrong implementation named before it lands.
Bit patterns are compared with `f64::to_bits`.

| Test | Task | What it pins | Wrong implementation it must fail on |
|---|---|---|---|
| `count_over_time_under_a_subquery_pushdown_on_and_off_agree` | Q1 | `max_over_time(count_over_time(m[5m])[1h:1m])`: forced-pushdown equals forced-local, bit for bit, with at least one point; a read the pushed result cannot serve is the typed error | today's planner, which tags the nested call; a fallback to the empty raw source |
| `pushed_and_local_refuse_at_the_same_series_and_sample_caps` | Q1 | with n series and m samples: caps n - 1 and m - 1 refuse on both routes with the same typed error; caps n and m answer on both | a coordinator that only removes repeated partials |
| `plan_shape_is_pinned` | SQ0 | the executed physical plan of the distinct-pair statement through Flight SQL, and in process at `subset_repartition_threshold` 4 with 2 and with 8 partitions: operator order and partitioning | a pin on the logical plan, which shows no exchange |
| `a_distributed_statement_logs_rows_per_slice_and_per_operator` | SQ0 | the two-shard fixture with one cross-shard duplicate (that of `distributed_aggregate_equals_local`): slice rows sum to exactly 5, the dedup reports 5 in and 4 out; one line for the id, none without the key, one on a dropped stream | rows counted after the dedup; a line written only on a clean end |
| `timings_tile_the_request` | Q2 | stages plus `otherMs` equal `wallMs`, exact per stage under an injected clock; the timer read count is linear in segments, gate jobs and slices | a per-phase sum reported as stage wall; a timer per sample |
| `a_timed_out_and_a_cancelled_query_each_leave_one_record` | Q2 | deadline: status `timeout`; dropped future: `canceled`; each exactly one record, its per-phase counts equal to the fault store's counters | a record written only by `finish` |
| `a_record_is_served_only_to_its_tenant` | V1 | another tenant's id gives 404; the ring holds 512 and drops the oldest | an endpoint keyed by id alone |
| `pushdown_http_equals_local_http_and_reports_its_route` | V1 | `/api/v1/query` on two real processes: equal bytes and `route` = `pushdown` with at least one remote slice | an equality check alone, which a silent fallback passes |
| `a_slice_refusal_is_typed_and_not_redispatched` | S1 | a worker over the ticket's byte budget: the client sees the budget error, and the dispatch counter reads exactly 1 | today's untyped error, re-dispatched then read locally |
| `grid_window_reduce_equals_the_evaluator` (proptest, seed checked in) | P1 | the extracted loop equals `Evaluator::range` for count and presence over random grids, offsets and anchors | a right-open window; a marker kept as a sample |
| `window_op_equals_local_bitwise` (proptest, seed checked in) | Q6 | distributed equals forced-local over duplicate L0 and L1 timestamps, a marker winning and losing a timestamp, a sample on each window bound, empty windows, erasure | markers dropped before the merge; a zero count sent as a point |
| `window_op_gates` | Q6 | a subquery, a shared selector, a second call, a remote, a reshard slack hour, more points than samples: each takes the raw route and says why; a version 5 worker receives no `WindowOp` | a gate on the event-time window; a field sent at version 5 |
| `a_worker_dying_after_its_first_frame_contributes_once` | Q6 | the slice is re-dispatched once, the answer equals forced-local, the failed attempt's spend is charged, the dispatch counter reads exactly 2 | frames of the failed attempt kept |
| `coordinator_drop_releases_the_worker_slice` | Q4 | after the coordinator drops, the worker's permit and reserved fetch memory read 0 within the bound | a handler that builds every frame first |
| `window_op_http_equals_local_on_both_endpoints` | V2 | `/api/v1/query` and `/api/v1/query_range`, two processes, a real hop, switch `on`: equal bytes, `route` = `pushdown`; switch `off`: it is not | a flag nothing reads |
| `a_worker_ships_only_rows_its_block_admits` | S4 | fixture of k series, j matching: exactly j series' rows cross the wire, and the result equals local with a cross-shard duplicate | a filter on `value` pushed below the dedup |
| `absent_label_groups_as_null_not_empty` | S3 | a series without the label, one with it empty, one with a value: three groups, on both forms of `label()` | a valid key over a null dictionary entry |
| `local_tuple_dedup_equals_sql_distinct` (proptest, seed checked in) | S5 | four workers, nulls, empty strings, skew, a series on two shards: equals DISTINCT and COUNT on one process | summing per-worker distinct counts; admitting a plan that reads `value` |
| `a_reducer_at_its_memory_cap_spills_or_refuses_typed` | S5 | with the query memory cap below the tuple set: the spill-eligible plan equals local with spill bytes above 0; the other plan refuses with the typed memory error | a partial answer |
| `distinct_pairs_over_flight_sql_equals_single_process` | V3 | two real processes, the coordinator's store refusing data GETs, rows shipped per slice equal to the local tuple count | a fragment no production path builds |
| `readback_kept_changes_no_object` | D1 | the kept-bucket mode against a stub store: no PUT and no DELETE under the tenant's data, commit and catalog prefixes, equal listings and HEAD version before and after; a writer flag is refused | a mode that also starts a maintenance role |
| `a_timeout_records_the_server_diagnostic` | B1 | against a stub server that never answers but serves a record by id: the sidecar entry has status `timeout`, source `server-record` and the record's per-phase figures; with no record, source `missing` and a non-zero exit | a harness that reads stats only from a 2xx body |
| `single_pass_count_equals_the_reducer` | Q3 (T2) | the one-pass count equals today's reducer with a marker inside the window, a sample on each bound, duplicate timestamps and an erased series; no extremum is computed when none is asked | a pass that drops the staleness filter |
| `worker_fold_charges_the_memory_budget` | Q3 (T3) | a slice whose decoded runs exceed the fetch memory budget refuses with the typed memory error; under the budget the answer equals today's and the reserved gauge reads above 0 during the slice and 0 after it | a fold that holds runs outside the ledger |
| `wide_fixture_counts_are_exact` | B2 | the wide and hot-minute fixtures: series, samples and distinct pairs per minute equal the declared figures exactly, and two runs with one seed are byte-identical | a fixture whose counts depend on wall time |
| `window_op_worker_equals_the_evaluator` | Q5 | the worker's `WindowOp` answer over a slice equals the evaluator over the same merged series, for count and presence; a request with both field 15 and field 16 is refused; no coordinator code sends field 16 | a worker that counts markers; a caller reachable at version 5 |
| `shadow_reports_a_mismatch_and_answers_from_the_old_route` | Q7 | with a fault that alters one pushed count: the client's answer equals forced-local, the mismatch counter reads exactly 1 and the query id is logged; with no fault it reads 0; shadow stops at its configured number | a shadow that answers from the new route |
| `a_full_client_pool_does_not_refuse_a_slice` | S1b | with every client query permit held, a slice `DoGet` is admitted from its own class; with the slice class full it is refused typed and a client query is still admitted | one shared pool |

## Task decomposition

In the deliver-epic Stage 2 form. No two tasks of a wave share a crate or
a predicted file, documents included; `docs/query-engine.md` (q-e below)
is in nine tasks and alone orders them. A task that edits `proto/`, or
that lets a worker answer in place of the coordinator's dedup, is high
risk and rides alone. Stacked pull requests keep one behaviour change per
pull request inside one fleet task. Gate tiers and disk floors are set
when each spec is written: the draft ADR-0118's dry runs give 40 GB for
`ravel-promql` and `ravel-query` and 60 GB for `ravel-server`; `ravel-sql`
and `ravel-bench` were not read. (ADR-0118 has since been accepted: see
the ADR-0118 and wall-row amendment below.) Capacity: Q1 and every task that names
`ravel-query` or `ravel-server` needs an amd64 executor with at least
14 GB of memory. Machine tasks need a measurement box. (Task Q2 is cut into
five tasks: see the as-landed amendment below.)

| ID | Title | Crates | Predicted files | Deps | Acceptance test | Risk | Wave |
|---|---|---|---|---|---|---|---|
| D1 | Read-only kept-bucket mode, collector and fan-out compose files, the paired-server overhead step, server log capture, the memory sampler on worker containers, statement lists, range files | script only | `deploy/metricsbench/`: `run.sh`, new compose and range files, `tests/run.test.sh`, `README.md` | none | `run.test.sh`: `readback_kept_changes_no_object` | low | 1 |
| Q1 | Fix #4803, then #4804, test first each (2 stacked) | ravel-promql, ravel-query | `plan.rs`; `engine.rs`, `distrib/mod.rs`, `distrib/service.rs`; q-e, ADR-0071 | none | `count_over_time_under_a_subquery_pushdown_on_and_off_agree` | medium | 1 |
| SQ0 | Pin today's plan for the distinct-pair statement; then rows per slice and per operator on the Flight path, with its log line (2 stacked) | ravel-sql | new `tests/distinct_pairs_plan.rs`; `distributed.rs`, `dedup.rs`, `flight/stream.rs`, `flight/request.rs`, `tests/flight_distributed.rs`; observability guide | none | `a_distributed_statement_logs_rows_per_slice_and_per_operator` | low | 1 |
| MA | Run A, the span pass (machine) | none | #4802 ledger | D1 | the span question answered on #4802 | low | after 1 |
| Q2 | The instrument: timings and route, the record on every exit, the worker split (3 stacked) | ravel-query, ravel-cpu-gate | `phase_accounting.rs`, new `timings.rs` and `diagnostic.rs`, `engine.rs`, `fetcher.rs`, `http/`, `distrib/`; the gate's `lib.rs`; `queryfrag.proto`; q-e | Q1 | `a_timed_out_and_a_cancelled_query_each_leave_one_record` | high | 2 |
| V1 | Ring, endpoint, log line, flags, fragment timings; pushdown reachability | ravel-server | `service/mod.rs`, `distrib.rs`, `config.rs`, `metrics.rs`, new `query_diagnostics.rs`, `tests/distributed_query_e2e.rs`; observability guide, flags reference | Q2 | `pushdown_http_equals_local_http_and_reports_its_route` | medium | 3 |
| S1 | Slice budgets and typed refusals, test first (#4805) | ravel-sql | `distributed.rs`, `executor.rs`, `flight/`, `tests/flight_distributed.rs`; q-e, ADR-0071 | Q1 (shared documents) | `a_slice_refusal_is_typed_and_not_redispatched` | medium | 3 |
| B1 | Harness: query id, timings, record fetch on timeout, a Flight SQL step that reads SQ0's log line | ravel-bench, ravel-promql-difftest | `metrics_query.rs`, `metrics_ingest.rs`, `bin/`, `prometheus_client.rs` | Q2, SQ0 | `a_timeout_records_the_server_diagnostic` | low | 3 |
| MB | Run B, both legs, and the readout (machine) | none | #4802 ledger | V1, S1, B1 | every pre-registered figure present once and inside its range | low | after 3 |
| Q3 | T2 single-pass count, then T3 budgeted merge (2 stacked) | ravel-query | `distrib/service.rs`, `engine/sample_fold.rs`, `fetcher.rs`; q-e | MB | `worker_fold_charges_the_memory_budget` | medium | 4 |
| P1 | Extract the grid window loop; make count, presence and rate callable | ravel-promql | `eval.rs`, `functions/`, `lib.rs` | MB | `grid_window_reduce_equals_the_evaluator` | medium | 4 |
| S3 | T8 dictionary-preserving label projection | ravel-sql | `udf.rs`, `labels.rs`, `group_keys.rs`, `session.rs`, a new rule | MB | `absent_label_groups_as_null_not_empty` | medium | 4 |
| Q4 | T4 streaming frames and the cancellation test | ravel-query, ravel-server | `distrib/service.rs`, `distrib/mod.rs`; server `distrib.rs`, a new e2e test; q-e | Q3 | `coordinator_drop_releases_the_worker_slice` | medium | 5 |
| B2 | Wide and hot-minute fixtures; acceptance statement lists | ravel-bench, script | `benchmarks/metrics/`, `crates/ravel-bench/src/`, `deploy/metricsbench/` | MB | `wide_fixture_counts_are_exact` | low | 5 |
| Q5 | T5 wire and worker code, no caller, version stays 5 | ravel-query | `queryfrag.proto`, `distrib/codec.rs`, `distrib/service.rs`, `distrib/client.rs` | P1, Q4 | `window_op_worker_equals_the_evaluator` | high | 6 |
| Q6 | T5 coordinator, gates, version 6, the ADR-0103 change | ravel-query, ravel-promql, ravel-server | `engine.rs`, `distrib/mod.rs`, `distrib/codec.rs`; `plan.rs`, `functions/mod.rs`; `sql_distrib.rs`; q-e, `docs/compatibility.md`, ADR-0103 | Q5 | `window_op_equals_local_bitwise` | high | 7 |
| Q7 | Shadow comparison | ravel-query | `engine.rs`, `http/service.rs`; q-e | Q6 | `shadow_reports_a_mismatch_and_answers_from_the_old_route` | medium | 8 |
| S1b | A slice admission class of its own | ravel-sql, ravel-server | `flight/service.rs`; server `flight.rs`, `config.rs`; distributed-query guide | S1 | `a_full_client_pool_does_not_refuse_a_slice` | medium | 8 |
| V2 | Grid switch, shadow counter, reachability on both endpoints | ravel-server | `config.rs`, `lib.rs`, `metrics.rs`, `tests/distributed_query_e2e.rs`; flags reference | Q7 | `window_op_http_equals_local_on_both_endpoints` | medium | 9 |
| S4 | T7 worker-side matchers and time range; ADR-0071 change | ravel-sql | `flight_ticket.rs`, `provider.rs`, `distributed.rs`, `executor.rs`, `pushdown.rs`; q-e, ADR-0071 | MB, S1b | `a_worker_ships_only_rows_its_block_admits` | medium | 9 |
| MP | Acceptance run for T5 (machine) | none | #4802 ledger | V2 | acceptance test 1, and T5's figure moved | low | after 9 |
| S5 | T9 local tuple dedup, coordinator reducer | ravel-sql | `flight_ticket.rs`, `executor.rs`, `distributed.rs`, a new rule; q-e | S4, S3 | `local_tuple_dedup_equals_sql_distinct` | high | 10 |
| V3 | SQL switches and reachability through Flight SQL | ravel-server | `config.rs`, `sql_distrib.rs`, `tests/sql_slice_listener_e2e.rs` | S5 | `distinct_pairs_over_flight_sql_equals_single_process` | medium | 11 |
| MS, MR | Acceptance runs for SQL and for a default-on route (machine) | none | #4802 ledger | V3 | acceptance tests 2 and 3 | low | after 11 |

Waves 1 to 3 and Runs A and B depend on no track. S1 is a defect fix and
waits for no measurement; it is in wave 3 only because it shares two
documents with Q1, and Q2 rides alone. Every row from Q3 down, except S1b,
runs only if its track started; the orchestrator strikes a task whose
track is closed. T1's two benchmarks and T6's prototype enter the table
only when they start. Reachability: V1 for the instrument and the fixed
pushdown, V2 for the grid operation, V3 for the SQL lane; the patterns are
`distributed_query_http_equals_local_http` and
`sql_slice_fetch_rides_the_dedicated_tls_listener`.

**The `ravel-query` chain** is Q1, Q2, Q3, Q4, Q5, Q6, Q7: seven fleet
tasks holding eleven pull requests. It ends at wave 8; V2 and the SQL
chain S1b, S4, S5, V3 set waves 9 to 11. Uncombined it would be eleven
waves in that crate alone. Q7 could stack onto Q6 to make six. D1 owns the
`deploy/metricsbench` files that the draft ADR-0118's task M1 also
predicts; whichever is dispatched second builds on the first. (ADR-0118
has since been accepted: see the ADR-0118 and wall-row amendment below.)

**Measurement runs:** three box runs complete Stage 0 (Run A; Run B legs H
and C). Up to three more accept the tracks that start.

## Derived and unverified

Stated above where used; gathered here for the approval decision.

- That an open span is exported when its query is cut at the deadline,
  and that a client disconnect drops the handler future; Run A's two
  probes settle both.
- That a time window can stand in for the missing parent span; Run A's
  void rate shows it.
- How the tuple lane's stream carries its closing row count.
- That #4803 reproduces; it was traced, not run.
- That local dedup of key tuples is exact without the ownership proof, and
  that restarting a tuple slice is safe.
- That the Flight path runs the distinct statement in one partition.
- Every threshold in the track table, the instrument's overhead figure,
  the 30-day wall prediction, the box durations, and the series and pair
  counts expected on the cardinality tenant.
- Which flags turn off the two remaining writes of the read-only mode.
- That DataFusion's own operators report output rows and compute time on
  the executed Flight plan as the explain lane prints them in process;
  SQ0's test settles it.
- Whether the harness sampler's interval catches a worker's memory peak.
- What the library of option C does beyond its published pages.

Refs: #4802, #4803, #4804, #4805, #3788, #4615, #3941, #4146, #3818,
#3794, #591, #65

## Amendment (2026-12-02, #4802): what landed differently from the text above

<!-- amendment-applies: sections="1. The instrument|2. The measurement that completes Stage 0|3. PromQL worker track|Format rule answers|Task decomposition" pointer="as-landed amendment" -->

This section records four facts: the first two read in the code on `main`
at 4a3a5779b, the last two from the cut of task Q2 recorded on issue #4818. It
changes no decision and no persistent format.

**`Summary.samples_returned` on a pushed count slice (task Q1, pull request
#4829, which fixed #4804).** For a slice that answers the `count_over_time`
pushdown (a partial-aggregate request), field 3 of `Summary` in
`proto/ravel/queryfrag.proto` now holds the number of deduplicated samples
the worker merged for the matcher set, staleness markers and samples outside
the reduction window included: the figure the local fold charges for the
same segments. Before, it held the count of samples inside the window that
are not staleness markers. A raw slice's figure is unchanged. No field
number, name or type changed, and `PROTOCOL_VERSION` stays 5. The
coordinator reads the field only for the sample cap: it sums it over the
pushed slices against `max_samples` as each slice lands, then adds the sum
to the query's own fold total and checks again (ADR-0071, pushed-slice caps
amendment).

- An older worker sends the in-window figure, which is lower or equal, and
  refuses on no series or sample cap itself; the protocol version does not
  tell it apart. While it serves a pushed slice, the sample threshold of the
  pushed route sits at or above the local one: a weaker limit, never a
  wrong answer. Before #4829 the pushed route checked no sample cap at all. The
  series threshold does not move, since the coordinator counts the partials
  themselves.
- An older coordinator read the field in no production code, so the new
  meaning reaches nothing there. A new worker's refusal on a series or
  sample cap reaches it as `BudgetExceeded` with the cap's text, which it
  already rendered as the typed refusal (`parse_worker_cap_refusal` in
  `crates/ravel-query/src/distrib/mod.rs`, unchanged by #4829).

The repository's proto-record rule is written for an added field; read for
this changed meaning, the answers returned do not change in either mixed
pair. What moves is where the pushed route refuses, and only toward the
release before #4829, which applied no sample cap there, unless a
worker's own cap is below the query's. So no version changes.

**The count pushdown's eligibility (task Q1, #4829).** The #4804 bullet of
"3. PromQL worker track" asks that local and pushed execution refuse at the
same series and sample thresholds. That holds because the pushdown is now
taken in fewer queries: when the query has another selector, the candidate
must name its metric by an equality `__name__` matcher, and every other
selector must name a different metric the same way. A series has one metric
name, so no other selector then reads a series of the pushed matcher set,
whose series and samples the pushed totals would otherwise count a second
time. A query whose only selector is the candidate stays eligible;
`count_over_time(a[5m]) + on() group_left() count(a{id="s1"})` is not
pushed. A worker whose own cap is below the query's still refuses first,
naming its own cap.

**Task Q2 is cut into five tasks (issue #4818).** The Task decomposition
row holds Q2 as one task with three stacked pull requests. It is cut into
five tasks, run one after another, one pull request each: stage timing and
route; per-phase time; the query id and the record on every exit; the
fragment summary (`Summary` field 7); per-slice entries. Three fan-out
figures, each slice's time to first frame and worker name and the query's
wire union time, stay "not reported" until task V1 (#4819), because only
the transport in `ravel-server` sees them. Run B runs after V1, so the
track rules that read them (T4 and T5) are not affected. The T5 row of the
start-figure table in "2. The measurement that completes Stage 0" names Q2
alone as the producer; its wire union time comes with V1. The design of
Decision 1 is unchanged.

**Admission is a check, not a wait (issue #4818).** Decision 1 lists
"admission wait" as the first stage. The admission call takes a permit when
one is free and otherwise refuses the query at once; it never queues
(`QueryControls::admit` in `crates/ravel-query/src/http/service.rs`,
`QueryAdmissionController::try_admit` in
`crates/ravel-query/src/query_admission.rs`). So the admission figure that
task Q2 adds to the timing block is the duration of that check.

Refs: #4802, #4804, #4818, #4819

## Amendment (2026-12-03, #4802): the instrument as landed

<!-- amendment-applies: sections="1. The instrument|2. The measurement that completes Stage 0|Format rule answers" pointer="instrument amendment" -->

This section records where the instrument of Decision 1 landed differently
from the text above, in task Q2's five pull requests (#4833, #4837, #4841,
#4844, #4848) and the first of task V1 (#4845). Each entry quotes the earlier
text or names the row it reads, says what landed and names the pull request;
what landed is read on `main` at ef14ad504, and the ADR-4802 sections of
`docs/query-engine.md` and `docs/reference/http-api.md` describe it in full,
with the ring and the log line in "PromQL query diagnostics" of
`docs/guides/observability.md`. An issue named in an entry is open and tracks
a gap that is true on `main`. The section records nothing that has not
landed. It changes no decision, no rule threshold and no format. Where an
entry touches what a track rule reads, it names the rule and what Run B's
pre-registration must state.

### The timing block

- **Stages.** "fetch, fold, evaluate, encode, audit": audit runs before
  encode, so the order is admission, resolve, fetch, fold, evaluate, audit,
  encode. "In the engine" holds for resolve, fetch, fold and evaluate only:
  admission and audit are entered in `ravel_query::http::service`, encode
  and the seal in the HTTP handlers. `wallMs` ends at the seal, after the
  result is converted and before the response body is serialized, so the
  serialization is outside it. #4833.
- **Route.** "(`local`, `fanout`, `pushdown`, or `fallback` with its
  reason)": a fifth value, `none`, for a request in which no metrics matcher
  set reached its fetch (a literal such as `1 + 1`, a query over log metrics
  only, or one that failed before its metrics fetch). `fanout` and
  `pushdown` are noted when the slices are asked, so a query the deadline
  cuts during its slice fetch still names its route. #4841.
- **Per-phase figures.** "`busyMs`", "`unionMs`", "`waitMs`" and
  "`computeMs`" for every phase: `waitMs` is `null` for resolve and fetch,
  and `computeMs` is timed for probe and scan only and is `null` for the
  other four. A figure nothing times is `null`, not 0. The fetch phase's
  `busyMs` and `unionMs` read 0, since no PromQL path opens a fetch
  interval. #4837 and #4841.
- **The id.** "as a response header and as `data.stats.queryId`": the
  header is `X-Ravel-Query-Id`, and the body field is
  `data.stats.timings.queryId`, the first key of the timing block. Every
  response of the two handlers names the id in the header, a 400, 401, 503
  or 504 included. An id that does not parse is replaced by a minted one and
  never refused, so a harness checks the returned id against the one it
  sent. #4841.
- **The resolve split.** "(with the split `ResolveTimings` already holds)":
  the four split figures sum only the resolves that returned. A resolve
  that errors or is cut returns no split, and its time sits unsplit in the
  rest of `resolveMs`, so a split figure of 0 there means not split (issue
  #4838). No track rule reads the split. #4833 and #4841.
- **Cost.** "the record carries its own `timerReads`" and "linear in
  segments, gate jobs and slices": the count is also linear in page batches,
  decode groups and GETs (two readings per GET issued in a phase). A slice
  costs one reading when it starts, two when the coordinator takes its
  result and one when it is abandoned. The transport's first-frame reading
  is not counted, and the worker's readings are reported per slice as
  `workerTimerReads`. Run B's overhead row still measures the cost. #4837
  and #4848.

### The record and its store

- **Which guard, which requests.** "written by the guard that already folds
  usage on every exit": that guard is consumed before audit and encode,
  inside a future the handler outlives, so the record is written by a
  sibling `QueryDiagnosticGuard` that the PromQL handler owns and arms right
  after admission. "One diagnostic record per query" therefore holds for
  `/api/v1/query` and `/api/v1/query_range` after admission only. A request
  refused before admission (a 401, a parameter 400, the concurrency 503)
  leaves none, though its response names its id, and so does a client that
  disconnects before admission. The metadata routes leave none, and neither
  does PromQL run through `ravel-server`'s `QueryService` or the MCP backend
  (the MCP case is issue #4842). Run B sends its PromQL statements through
  the two HTTP routes, so no track rule is affected. #4841.
- **What the record holds.** "the same block with what was spent so far":
  the record also carries `tenant` (the tenant hash in hex), `endpoint`,
  `status` and `errorType`, and is served only to that tenant. Its slice
  list is fitted to the 16 KiB bound: it lists a prefix of the response's
  entries, in the same order, while the serialized record stays within
  16 KiB, and counts the rest in `fanout.slicesOmitted`. It lists at least
  5 entries when it has that many, and cuts a worker name to 128 bytes. A
  record can therefore list fewer entries than its response; listed entries
  plus `slicesOmitted` are the same in both. #4841, #4845 and #4848.
- **The ring.** "Default 512 records of at most 16 KiB each, 8 MiB in all;
  0 turns it off": as stated, one slot per 16 KiB of
  `--query-diagnostics-max-bytes`. Memory is taken as records arrive, plus
  the maps that index them, and none of it is charged to a memory budget.
  A full ring evicts the oldest record of the tenant holding the most
  records. #4845.
- **The endpoint and the log line.** The route answers HEAD as GET without
  a body, and is mounted in the `all` and `query` modes, on the primary
  and the mTLS listener. Beside "the id, the tenant hash, the status and the
  block", the log line carries the endpoint, `errorType`, the stage in
  flight and its time, the wall time, a `suppressed` count and the whole
  record. It is limited to 10 lines a second; a record kept out of the log
  is still kept in the ring. #4845.

### The worker's report

- **What it holds.** "the worker's own per-phase costs and times, its
  `reduceMs`, its `workerPeakReservedBytes` ... and its record GETs": also
  the worker's own wall (`workerWallMs`, from after the request's version
  check and decode to the report) and its timer reads (`workerTimerReads`),
  and a `reported` flag, false when the worker sent no report, with every
  worker figure then `null`. Phases are reported for resolve, plan, probe
  and scan only, the four a worker runs. The entries render under
  `timings.fanout.slices[]`, which the track tables write as `slices[]`.
  #4844 and #4848.
- **Which slices, and how they are told apart.** "one entry per slice": one
  entry for each slice the coordinator started, that is, whose future was
  first polled. A slice still running when the fetch stopped waiting (an
  early return on a refused or failed slice, the wall deadline, a client
  disconnect) is listed with status `abandoned`, `reported` false and every
  worker figure, `firstFrameMs` and `worker` `null`. A slice never polled
  has no entry. A status is the lower snake case of the fragment status
  code, `error` for a transport or decode error, or `abandoned`. The
  response lists at most 64 entries, completed ones in completion order and
  then abandoned ones by index, and counts the rest in `slicesOmitted`.
  `index` counts slices within one fetch call, so a query with several
  distributed matcher sets, or a resolve retried after a snapshot
  invalidation, repeats indexes; entries are told apart by position. #4848.
- **The wire union.** "by the interval from a slice's first frame to its
  folded summary": from the first frame that passed the decoder's frame and
  byte caps to the end of the coordinator's fold of that slice, merged over
  every slice with a first-frame stamp, listed or not. An abandoned slice
  has no stamp and adds nothing. #4848.
- **`Summary` field 7 and the slice byte cap.** "so an older worker's
  omission changes no refusal": that holds, and nothing in the report is
  charged to a series, sample or memory budget. But the report rides in the
  summary frame, and the coordinator counts each frame's encoded length
  toward the slice byte cap (`MAX_SLICE_RESPONSE_BYTES`, 230,331,648 bytes).
  A worker of this build adds at most 370 bytes per slice. An older worker
  sends no report, and a coordinator built before the field decodes the
  summary without it, so the message it measures re-encodes without the
  report. Only a pair of two builds that carry the field counts the report,
  and it can move a slice-bytes refusal only for a slice that ends within
  370 bytes of the cap. Answers, durability, retention and fencing do not
  change, and `PROTOCOL_VERSION` stays 5. #4844.

### What a run rule may read

- **Counts on a query that did not finish.** "`seriesFolded` and
  `samplesFolded` (the counts the caps are checked against)": these two are
  written once, after the fold and its cap checks, and `l0Segments`,
  `l1Parts`, `segmentsPredicted` and `segmentsOpened` only when a fetch
  attempt succeeds. A query cut by a deadline, a cancellation, an error or a
  cap refusal before then shows them as 0, which means not written (#4833,
  #4841; issue #4843 tracks this; that fix has landed, see the
  unfinished-query counts amendment below). Until that fix lands, the
  pre-registration reads these six fields from an answered statement only,
  never from a record whose status is not `ok`: T5's and T6's steps times
  `seriesFolded` against `samplesFolded`, and the "30-day unaligned window,
  segments opened" row.
- **Peak reserved memory.** "the worker's reserved-memory high-water mark
  while the slice ran": `workerPeakReservedBytes`, like the block's
  `peakReservedBytes`, is the highest `reserved()` of the memory budget seen
  at the slice's own timer readings. In `ravel-server` that budget is one per
  process, so the figure includes every reservation in the process, other
  queries' and other slices' of the same query, and it can miss a peak
  between two readings. T3 subtracts a worker's largest figure from its
  resident growth, so the pre-registration states that T3's statement runs
  with no other statement in flight, and that the figure is a lower bound on
  the reserved peak. #4844.
- **Per-slice figures on a cut query.** The T2, T3 and T4 rows read
  `slices[]`. An abandoned entry carries no worker figure and no first-frame
  time, and a record can list fewer entries than its response. T2, T3 and
  T4 read completed entries only, and from a record its `slicesOmitted` too;
  the pre-registration states that a figure read from a record with omitted
  or abandoned slices covers the listed completed slices only. #4848.
- **T2's figures.** "Q2 (the worker split), rendered by V1": task Q2's last
  part renders `slices[].reduceMs` (#4848), and of an entry's fields only
  `firstFrameMs` and `worker` are the transport's to fill. T2 divides
  `reduceMs`, read on the worker's clock, by `wallMs`, read on the
  coordinator's from the slice's start to its result, so the denominator
  includes dispatch and transfer. The rule is unchanged; the
  pre-registration keeps that denominator and records `workerWallMs` beside
  it.
- **First-frame time and the wire union.** "`slices[].firstFrameMs` over
  `slices[].wallMs`" (T4) and "`timings.fanout.wireUnionMs`" (T5): both
  pair the transport's stamp with a coordinator reading (`firstFrameMs`
  runs from the slice's start to the stamp, the wire union from the stamp
  to the fold), so the stamp must be read on the clock the request's
  timings read, the coordinator engine's monotonic clock; a stamp read on
  another clock is off by the gap between the two. T4 and T5 read these
  figures, so the pre-registration states which clock the run's image reads
  the stamp on. #4848.

Refs: #4802, #4818, #4838, #4842, #4843

## Amendment (2026-12-03, #4802): counts on a query that did not finish

<!-- amendment-applies: sections="Amendment (2026-12-03, #4802): the instrument as landed" pointer="unfinished-query counts amendment" -->
<!-- amendment-supersedes: phrase="Until that fix lands" pointer="unfinished-query counts amendment" -->

The entry "Counts on a query that did not finish" in the instrument
amendment above describes the six counts before the fix for issue #4843,
which has now landed, so that issue is no longer open. Each count is now
written when the query reaches it, and a count the query did not reach
renders `null`, never 0:

- `l0Segments`, `l1Parts` and `segmentsPredicted` are the last resolved
  attempt's, written once its resolve and the request-budget check that
  follows it pass, before its fetch starts.
- `segmentsOpened` is the segments that attempt opened before it ended,
  written when the attempt returns or when the deadline or a client
  disconnect drops it.
- `seriesFolded` and `samplesFolded` are written only when the fold
  completes and passes its series and sample cap checks.
- A query that resolves nothing, such as `1 + 1`, reports all six as
  `null`, on a successful response too.

So a 0 in any of the six is a real zero. "Stage timings (ADR-4802)" in
`docs/query-engine.md` describes the counts in full. This section changes
no decision, no rule threshold and no format.

Refs: #4802, #4843

## Amendment (2026-12-04, #4802): what Run B adds after Run A

<!-- amendment-applies: sections="The two priced queries|1. The instrument|2. The measurement that completes Stage 0|Open owner questions" pointer="Run B additions amendment" -->

This section records what Run A (#4817) changes in the plan for Run B. Run
A's readout is #4802 comment 7392623597, the analysis of its six figures
outside their bands is comment 7393205953, and the read-gate finding is
issue #4861. The section adds one condition to T1's branch, a labelled
diagnostic list on leg H that varies only the read gate's permits, and
labelled lists and readout rows that no track reads. It moves no existing
threshold and changes no format. Run B's pre-registration on #4802 states
each addition before the run. Code is read on `main` at f74a0f38f.

### T1's branch

T1's branch compares shares of probe `busyMs`. In the probe phase
`computeMs` is a read-gate job's own run and `waitMs` is the rest of the
call, the permit wait included (`run_gate_job` in
`crates/ravel-query/src/fetcher.rs`), plus any wait for a GET permit on a
probe GET (`store_get`, same file). On a 2-CPU server the read gate has
one permit (its default is `max(1, cores - 1)`), so a window's N catalog
decodes queue behind each other, and the wait share is high by arithmetic
while decoding fills the wall: Run A predicts `waitMs` over `busyMs` near
(N - 1)/(N + 1) (comment 7393205953), 0.93 for 29 segments. Run A's
counts carry no commit tokens, and its primed window w-samples-0-00
opened 29: the gate's counters there give 185,756 ms of wait in 198,653
ms, 0.935 (the same comment). As written,
the branch would then name only the wait measurement and never the cache
benchmark, although decode time is what the window is made of.

So the pre-registration also registers probe `computeMs` over `wallMs`
for T1's statement on the frozen server, expected near 1.0 (Run A: about
0.41 to 0.45 s of decode per segment, and a wall of about 413 ms per
segment opened). When that figure and the wait share are both 0.5 or
more, both of T1's candidate benchmarks are named as next steps: the read
gate's permits, which the pair below measures, and the cache of matching
series ordinals. No existing threshold moves, and neither is built before
its benchmark. The cache benchmark is not designed here.

### The read-gate pair on leg H

Decision 1 names one labelled pass, `diagnostic-deadline` at 600 s, and
owner question 2 allows that one. Run B adds another labelled list, on
leg H, that varies only the read gate's permits.

- **Shape.** The harness's pair shape. Server a runs as in every other
  list: 2 CPUs and the default read-gate permits, which is 1. Server b is
  the same image at the same limits with `--cpu-gate-read-permits 2`.
  Statements go to the two in turn, one in flight.
- **Statements.** The ten one-day windows of Run A's A/A pair, five
  passes. Then the three unaligned 30-day windows, one pass on each
  server.
- **Place.** Its own statement file, after every list of
  `deploy/metricsbench/statements/run-b-leg-h.json`, and droppable: it is
  dropped before any of the four lists Decision 2 lets leg H drop. The
  order Decision 2 fixes is unchanged, and the lists that carry rows run
  first. About 20 min (derived from Run A's 11.1 s median window and 41 to
  56 s for a 30-day window, the range comment 7393205953 gives for Run B:
  Decision 2's 30-day wall row, 36 to 56 s, counts the four token objects
  as opened segments), against the 250 of 360 min Decision 2 plans
  for leg H. That is a median-basis figure. On Decision 2's basis, 13.5 s
  a window and 120 s a 30-day call, it is about 35 min, and 60 min more if
  every 30-day call times out and takes a 600 s pass. The drop rule above
  bounds it.
- **Label.** `diagnostic-gate`. Its figures go to the diagnostics sidecar
  and to a diagnostic section of the readout. They judge no track and are
  never reported as benchmark figures: server b is outside the frozen flag
  table.
- **Band, derived.** The ratio of server b's wall to server a's on the
  same window is inside 0.45 to 0.80, with 0.50 to 0.65 expected if the
  decode is bound by CPU and two cores are free. Outside the band is a
  miss in either direction. Below 0.45 is faster than a second core can
  explain and points at a state difference between the two servers. Above
  0.80 means the decode does not scale with a second permit, and that is
  then the next thing to explain. A miss is a diagnostic finding, not a
  track verdict.
- **A refusal or a kill on server b is an outcome, not a void list.** Two
  decodes at once hold more memory, and Run A's container already peaked
  at 6,704,443,949 B of its 8 GiB limit with one permit (comment
  7392623597). The pre-registration says so, as Decision 2's 30-day wall
  row does ("a refusal or kill recorded as the outcome"). Run B's kit must
  count a restart or an out-of-memory kill of server b apart from server
  a's, so that it cannot fail a state row of the lists a track reads. Run
  A's kit recorded each container apart, but `run.sh`'s memory step fails
  the run on an out-of-memory kill of any container, and the kit's restart
  and kill rows took the query servers together.
- **Not added: a pass that changes the CPU count.** The compose file pins
  `cpus: "2.0"`. Another CPU count changes the default permits with it, so
  two variables would move. Scaling over resources belongs to the scaling
  run of Decision 6 and owner question 6.
- **What it needs.** At f74a0f38f, the read-only mode lets a query process,
  server a and server b alike, take only two extra flags,
  `--otlp-trace-endpoint` and `--gc-max-query-duration`
  (`rk_allow_extra_flags` in `deploy/metricsbench/run.sh`), so that no flag
  can make a query process write or point it at another bucket. A permit
  count can do neither. Task 4802-B1d adds `--cpu-gate-read-permits` to
  that list for the pair's server b, with its test case, and carries the
  statement files. It also makes `run.sh` record an out-of-memory kill of
  the pair's server b without failing the run: today its memory step
  fails the run on a kill of any container, and that would void the lists
  a track reads. If 4802-B1d has not merged when Run B's pin is taken,
  Run B does not wait: the pair and the token read below are left out, the
  pre-registration says so, and the pair becomes a follow-up that needs its
  own machine.

### What the pre-registration also takes in

Each item is labelled, and no track reads any of them.

- **Issue #3788's three statements, on leg C.** The query of
  `mb_fanout_total_rate`, `sum(rate(metricsbench_requests_total[5m]))`, is
  already leg C's rate statement. The corpus entries
  `mb_single_counter_rate` and `mb_selective_job_rate_sum`
  (`benchmarks/metrics/metrics.corpus.json`) run as one list of two
  statements, one pass each, last on leg C, so that no track statement
  runs on a cache they warmed. With their 600 s passes they cost at most
  24 min, against the 220 of 300 min Decision 2 plans for leg C. They do
  not wait for 4802-B1d: the kit can carry them in a statement file of its
  own. Each answer is compared with the recorded oracle points and, at the
  other points, with the port of Prometheus 3.13.1's `extrapolatedRate`;
  no Prometheus runs in Run B. The reading's own pre-registration goes on
  #3788.
- **ADR-0118's task M1** (pull request #4791). Its statements
  are already in leg H by Decision 2, so nothing is added to the run. M1's
  predictions go on #118 before the run, and Run B's pre-registration
  cites them. ADR-0118 was accepted on 2026-12-04, so the text above
  that calls it a draft, or #4791 not merged, describes the state when
  this ADR was written.
- **Peak live memory in a window.** No new statement. The readout reports
  each primed window's `peakReservedBytes` beside the sampler's container
  peak and the allocator's figures from the `/metrics` scrapes, and says
  that the reserved figure is a lower bound, read at timer readings (the
  instrument amendment above, "Peak reserved memory").
- **The four decodes at process start.** No new statement. Run A found
  that each new process decodes four segments before its first statement,
  from a source not yet identified (comment 7393205953), so its first
  fresh window found 4 of its 29 segments already in the cache (Run A's
  window bodies). A reading
  of the code, with no machine, names what in a query-mode server resolves
  the catalog and opens those segments, and the answer goes into the
  pre-registration's definition of `fresh-process`. The readout adds one
  row: gate jobs by site and store GETs between readiness and the first
  statement, from the first `/metrics` scrape.
- **The commit-token read.** One read answers two open questions: the
  commit tokens below and the baseline's four extra LISTs on its newest
  window. It is taken in only if task 4802-B1d can add a statement field
  for the tokens that reuses the harness's existing token code. It is then
  one droppable list of two statements, windows 00 and 01 of the first
  probe, sent with the source run's tokens, expected to equal the
  baseline's per-call `segmentsOpened` and LIST counts exactly. If the
  field needs more than the existing code, the read is left out and the
  pre-registration says so. The cause is already on #4802 with its count
  check (comment 7393205953: four token objects of 26,556 B, and 348
  inline decodes, which is 4 times 87), and Run B's bands come from Run
  A's per-window values, not from the baseline.

### The segment counts in Context

Context's "29 to 60 segments opened, median 31" for the one-day windows
was counted by a read-back that sent one `min_commit_token` per shard,
four in all, on every call. The resolve adds a token's segment even when
its event range does not overlap the window, and leaves it out once the
resolved set holds a part of the token's replacement
(`crates/ravel-catalog/src/catalog.rs`). On the compacted catalog that
adds each token's L0 object to every window but the newest of each probe.
Without tokens, as Run A's read-only mode sends its statements, the same
windows open 25 to 56 segments: 4 fewer in 87 of the 90 windows and the
same number in the other 3 (comment 7393205953), median 27 (Run A's
window bodies). Run B's segment figures are banded from Run A's
per-window values.

Refs: #4802, #3788, #4817, #4821, #4861

## Amendment (2026-12-04, #4802): ADR-0118 accepted, and the 30-day wall row's segment basis

<!-- amendment-applies: sections="2. The measurement that completes Stage 0|5. Selective search and long history|Task decomposition" pointer="ADR-0118 and wall-row amendment" -->

This section points the text above at two facts that the Run B additions
amendment states without a pointer at the places they change. It moves no
threshold, changes no band and changes no format. Documents are read on
`main` at e64513925.

ADR-0118 is accepted: its status line reads "Accepted (2026-12-04)", and
pull request #4791 merged it. Five places above call it a draft, or #4791
not merged: the "Builds on" paragraph, the leg H bullet of Decision 2,
Decision 5, and two paragraphs of the task decomposition. They describe the
state when this ADR was written, as the Run B additions amendment says.
What they say of task M1 stands: its statements are in leg H, and its
predictions are posted on #118 as comment 7396828893.

Decision 2's pre-registered row "30-day unaligned window, wall" expects 36
to 56 s, from "301 to 468 ms per opened segment in readback-l1.json, times
120". Those per-segment figures divide each baseline call's wall by a
segment count that includes the four commit-token objects, one for each
token the baseline's read-back sent (the Run B additions amendment, "The
segment counts in Context"). With the four objects left out of every count
but that of the newest window of each probe, the same calls give 344 to
468 ms per segment, and 120 segments give 41 to 56 s (#4802 comment
7393205953, "The 30-day wall row: 41 to 56 s"; the per-segment range is
derived from the baseline's per-call figures in #118 comment 7396828893).
This section moves neither the row's expected range nor its miss band, an
answer outside 25 to 70 s. Both ranges lie inside 25 to 70 s, so neither is
a miss.

Refs: #4802, #118, #4791
