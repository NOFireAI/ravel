# ADR-5559: S3 request and storage cost is counted by issuing task and reconciled per bucket

Status: Accepted (2026-12-27); implemented (2026-12-29), as the correction
sections below amend it, with two things open. The weekly S3 bench does not
assert that `unattributed` is zero, which decision 1 asks of every bench and
gate run, and its runs are not zero (#5689); the cost ledger run and the
`MemoryStore` tests do assert it. One ledger run has been joined with its bill
(2026-12-30, both tiers inside their bands). What is left of the residuals, 3
and 19 requests, is accepted as explained (2027-01-01), so the guide ranks
savings.
Epic #5559. The number is the
epic issue number. It changes no stored object and no wire schema: decision 4
needs no LIST or HEAD count in `PhaseReport` (see the worker-reads correction
below). It adds a label to the
`ravel_store_*` metric families, amends ADR-0070 decision 3 and takes over
workstream A of epic #996.

Amends: ADR-0070 (decision 3)

## Context

The engineering review of 2026-12-25 asks for S3 spend by workload before any
cost change is ranked. It found no bucket-level billing export, and it could
not reproduce the request share at the top of `docs/guides/cost-model.md`,
which the guide itself calls an illustration.

### Stage 0: the run nobody can explain

`bench-s3.yml`, run 50727568604 (2026-12-21), `bench_report --store s3
--shards 4 --target-series 1000 --points-per-sec 50000 --duration-secs 10`:

- LIST: 50,160 calls, 50,161 attempts.
- GET: 95,472 calls. PUT: 150.
- `scripts/bench-s3-compare.py` found 4 of 17 figures outside their bands
  (put, get and their attempts). The workflow prints the compare as
  "advisory" with its exit code and goes on, so the job passed.

Issue #2686 has asked since 2026-10-09 why about 50,000 LISTs sit beside
about 128 PUTs and why GETs rose from about 47,000 to 78,000. It has no
comments.

A reading of the harness gives a prediction for the LISTs, not yet measured:
500,000 points at 200 a batch is 2,500 batches; each receipt carries 4
tokens; `bench_report` resolves once per token
(`crates/ravel-bench/src/report.rs:621-644`); one resolve at 4 shards lists 5
prefixes. That is 50,000. The other 160 would be 32 resolves by queries and
the poller. Nothing explains the GETs.

### What the tree counts today

- **At the store.** `ravel_store_{calls,attempts,ok,bytes}_total` by `mode`
  and `op`, for every operation. Calls and attempts are separate, but
  attempts include range fan-out, so attempts minus calls is not a retry
  count (`docs/object-store-contract.md`). Multipart create, part and
  complete all count as `put`. Nothing says which subsystem issued a call.
  `RequestClass` (foreground, background) is set per store handle and is not
  exported.
- **In a query.** A per-query handle counts GET, LIST and HEAD by
  `QueryPhase`. It has no PUT or DELETE, and no call site in ingest or
  maintenance. Callers disagree on when a call counts: fetchers at issue, the
  catalog after return (#3976).
- **In compaction.** `RequestLedger` counts by `RequestPhase`. It is
  installed in `ravel-cli` and `ravel-bench`, not in the server.
- **Workers.** A worker returns one pooled snapshot. On the PromQL path all
  of it lands in the coordinator's scan phase. Pinned-resolve record GETs, a
  slice that fails before its summary decodes, and cancelled slices are in no
  query total.
- **Prices.** `StoreCostProfile` has request, transfer and retrieval prices
  and no storage price. `bench_report`'s modeled cost leaves out HEAD and
  DELETE.
- **Bytes at rest.** No tool inventories a bucket by class. Nothing reaps or
  counts incomplete multipart uploads beyond one process counter.

Epic #996 (open) wanted most of this in its workstream A, shaped around the
ClickBench load. Every box of its Instrumentation section is unticked.

## Decision

```mermaid
flowchart TB
  subgraph proc["ravel-server, ravel-cli, ravel-bench"]
    I[ingest] --> H
    C[compaction] --> H
    M[maintenance and fold] --> H
    R[query: resolve, plan, probe, scan] --> H
    X[harness checks] --> H
    H["store handle, tagged with its task"] --> K["StoreMetrics: calls, attempts, retries, bytes by task and op"]
  end
  K --> S3[(bucket)]
  K --> MET["/metrics: ravel_store_* with a task label"]
  INV["ravel-cli store inventory (read only)"] --> S3
  MET --> L[cost ledger]
  INV --> L
  PR[price profile, with storage prices] --> L
  BILL[billing export for the bucket] -.-> L
  L --> OUT["per task and op: counts, bytes, dollars; residual against the bill; three unit costs"]
```

### 1. The task is a property of the store handle

A new `StoreTask` names who issued a call: `ingest`, `compaction`,
`maintenance`, `fold`, `resolve`, `plan`, `probe`, `scan`, `harness`,
`control`, and `unattributed`. `control` is the process's own housekeeping
that serves no tenant request: startup checks, the store probe, the lifecycle
refresh and the `sys/` records. (Exceptions: see the task-boundary correction
below.) A subsystem gets its handle already tagged
(`store.for_task(..)`), the way `RequestClass` is set per handle today. The
query path keeps its task-local `GetPhase` and maps it onto the four query
tasks.

The tag is on the handle and not in a task-local for the write and
maintenance paths because a task-local does not cross a spawn, and a count
that silently falls into `unattributed` is the failure this epic exists for.
(The fold is an exception: see the task-boundary correction below.)

`unattributed` is a real value with a rule: every bench and gate run asserts
it is present exactly once and zero.

### 2. Counted once, in the store's own metrics, as billed

`StoreMetrics` (`crates/ravel-object-store/src/instrument.rs`) is the block
every backend records calls into, and the S3 connector records each attempt
into it before dispatch. It becomes the one place that counts for cost, by
`task` and `op`.

The families that exist keep their meaning and gain the `task` label:

- `calls`: completed calls. A call cancelled by drop records nothing, as
  today.
- `ok`, and `errors` by class: as today. They count failed calls, not
  refused attempts. A lost conditional write is `AlreadyExists` for a
  create-if-absent put and `PreconditionFailed` for a compare-and-swap, and
  the ledger reports both in a line named "failed calls by class". An
  attempt the store refuses and the client then retries is not a failed
  call: it appears under `retries`.
- `attempts`: HTTP requests sent, counted before dispatch. This is what the
  provider bills and what the ledger prices.
- `bytes`: payload bytes, as today: the data a `get` returned and the payload
  a `put` offered.

For these, sums over `task` equal today's series. A dashboard that matches a
series exactly needs `sum by`, and the changelog says so. `op` keeps its six
values (`put`, `get`, `head`, `list`, `list_delimited`, `delete`) and their
meaning, so a reader that selects `op="get"` still sees ranged reads. Two
such readers exist: the fold check in `deploy/metricsbench/run.sh` and
`get_counters` in `crates/ravel-bench/src/metrics_ingest.rs`. Both sum over
the labels they do not name. A third reader does not:
`crates/ravel-bench/src/pending_ack_shed.rs` matches
`ravel_store_calls_total` on an exact label set and would stop with an error
once `task` is rendered. It is changed to sum the same way, before the label
is rendered.

What is new is counted beside them, in the same block. No count moves out of
an existing series:

- `attempts` gains a `kind` label: `whole`, `range`, `multipart_create`,
  `multipart_part`, `multipart_complete`, `multipart_abort`. Sums over
  `kind` equal the `attempts` of that `op`. An abort is recorded under
  `op="put"` today and is priced as the DELETE it is.
- `cancelled`: calls dropped before they completed, counted by a drop guard
  in the decorator, a family of its own. `calls` plus `cancelled` is the
  number of calls issued.
- `retries`: attempts caused by a retry, a family of its own. Today
  `attempts - calls` is read as the retry count, and range fan-out and
  multipart make that wrong.
- Wire bytes sent and received, a family of its own, LIST responses
  included. `bytes` is not redefined.

The first task lists, per backend (S3, GCS, Azure), which of these it
records, and a backend that cannot supply one reports it as "not counted",
not as zero.

A LIST counts once per page, as now. The idempotency-probe counter stays, and
the ledger reads it as its own line under task `ingest`. The bucket-protection
control plane keeps its own block, and the ledger reads that as its own line
too.

**When a request counts.** `attempts` count at issue. The per-query handle
(`record_s3_request`) is brought to the same rule: fetchers count at issue
today and the catalog after return (#3976). The ledger and decision 4's
fixture reconcile on requests issued, and the fixture states which side sees
a retry. `calls` stays a count of completions. A call cancelled by drop may
have issued attempts and is no `call`; the ledger reports `cancelled` as its
own line. It does not derive that figure from `attempts` minus `calls`, which
also holds retries, range fan-out and multipart requests.

### 3. Ingest PUTs carry their flush trigger

Flushes are counted today by what opened them, one family per
`FlushTrigger` value, by signal: `ravel_ingest_flushes_by_*_total` for size,
age, adaptive age, age floor and arrival, and
`ravel_ingest_flushes_manual_total`. That is a count of flushes opened,
including ones later abandoned. It is not a count of PUTs or of bytes.

Data PUTs under task `ingest` are also counted, with their wire bytes, by
`signal` and by the `FlushTrigger` of the flush that issued them. The three
age triggers are the timer-driven PUTs of the review, `arrival` is a strict
write, and `manual` covers an explicit flush and the shutdown drain, as the
enum has it. Two parked review rows (timer-driven and size-driven PUTs)
cannot be ranked without this. There is no tenant label on `/metrics`; the
per-tenant split is in the ledger report of a run.

(The bytes are body bytes, not wire bytes, and the trigger is in the family
name: see the data-PUT correction below.)

### 4. Worker reads keep their phase

A worker's snapshot carries its counts per phase, and the coordinator merges
them per phase instead of into scan. The three known gaps (pinned-resolve
record GETs, a slice lost before its summary, a cancelled slice) stay outside
the per-query total by design, and each gets a line in the ledger so that the
store-level total and the query totals reconcile exactly in a fixture. (Two of
the lines count slices and not reads: see the worker-reads correction below.)

Every slice type ends with the same `Summary` frame, and that frame already
has a per-phase report: `slice_report` (field 7), a `PhaseReport` per phase
with GET requests and GET wire bytes. The coordinator shows it under
`timings.fanout.slices` and does not merge it. Merging it changes no wire
message, and a worker path that leaves the report empty today fills the
field that exists.

`PhaseReport` has no LIST or HEAD count. (It needs none: see the worker-reads
correction below.) If the per-phase split needs them
from a worker, they are added to `PhaseReport` in `ravel.queryfrag.v1`. That
schema is frozen, so the change follows the format-change procedure, and
this is the case it falls under:

- a new field number, nothing renumbered or reused, no protocol version
  bump;
- the message is sent between processes and never stored, so no writer
  rewrites it;
- an older coordinator ignores the field and an older worker omits it. In
  both cases the samples and rows returned are the same; only the cost
  split differs, and the counts of that slice land under `unattributed`,
  visibly;
- it is not a `sys/compat` family, and no data object, catalog object or
  identity encoding changes.

The codec's property tests are extended for the fields present, absent and
malformed. If the worker's LIST and HEAD calls all fall in one phase, the
pooled snapshot already gives their split, this decision needs no schema
change, and the task that finds that corrects the status line.

### 5. The harness is a task, and verification is measured apart

`bench_report`, the ingest bench and the end-to-end bench tag their own
checks `harness`. The report gives the time to the last acknowledgement
separately from the verification that follows it.

Per-token and per-receipt checks are both kept and compared. A missing
visibility fails the run in both. A fall in LISTs from checking per receipt
is a harness saving and is reported under `harness`, never as a customer
saving.

`bench-s3-compare.py` has 17 figures: 3 exact, 7 request or byte counts and
7 latency percentiles. (Corrected to 2 exact and 8 counts: see the 2026-12-27
correction below.) The exact, count and byte figures become blocking: one
outside its band, missing, or present twice fails the weekly job. A count
band gets a lower bound as well as an upper one; today it is an upper limit
only, so a LIST count that fell to zero would pass.

The latency figures stay advisory. They are measured on a shared hosted
runner, and ADR-0070 rejected a hard timing gate there. This amends ADR-0070
decision 3, which the workflow cites for treating the whole comparison as
advisory; the amendment is in that file.

### 6. A read-only inventory of the bucket

`ravel-cli store inventory` lists a bucket, with versions and multipart
uploads where the store has them, and reports bytes and object counts by:

- state: current, noncurrent, held (a legal hold or a version hold), delayed
  (named for deletion and inside the protection horizon), incomplete upload
  (held and delayed are reported under a flag alone, and delayed is wider than
  this: see the 2026-12-28 correction and the held-and-delayed correction
  below);
- key class: data by level, commit records, catalog, index, count index;
- age band.

It deletes nothing and writes nothing. On a store without versions it says
"not available" for those rows, not zero. `StoreCostProfile` gains optional
storage prices per GiB-month by storage class. (Corrected to a type that wraps
it: see the 2026-12-28 correction below.)

### 7. One ledger, three unit costs, and a residual

A ledger command takes two `/metrics` scrapes (or a run's JSON), an
inventory, and a price profile, and writes JSON and a Markdown summary:

- per task and op: calls, cancelled calls, attempts by kind, retries, failed
  calls by class, bytes, dollars;
- dollars per billion committed rows, per 1,000 queries by workload class,
  and per retained GiB-month;
- the profile it priced with, stamped in full.

(A run's JSON is not an input, and two of the unit costs are not what the list
says: see the ledger correction below.)

Given a billing export for the bucket, it adds the residual per usage type:
billed minus counted. AWS bills PUT, COPY, POST and LIST as one tier and GET
and HEAD as another, so the join is per tier, and the report says so. The
residual has a band stated before the run; outside it the command exits
non-zero until each contributor is named. (Joined per operation too, and only for
the two request tiers: see the bill-join correction below.)

The export is an account setting. Until the owner enables it on the bench
account, the ledger runs without the residual and says "no bill joined".

### 8. The guide is rewritten from a ledger

`docs/guides/cost-model.md` drops the illustrative share and carries figures
from one pre-registered run on real S3, with the command that reproduces
them. Savings are ranked only after that run's residual is explained. (The
residual-accepted correction at the end says when that was.)

## Rejected alternatives

- **Tasks under #996.** Its goals and acceptance are written around the
  ClickBench load and object geometry. The scope here is logs ingest,
  maintenance and the harness. Workstream A moves here; #996 keeps B to F.
- **A task-local for every path.** It is what `GetPhase` does, and the result
  is an `Unattributed` variant that takes every GET issued outside a wrapped
  future. A task-local does not cross a spawn.
- **New `ravel_store_task_*` families beside the old ones.** Two sources that
  must agree.
- **Derive the task from the key prefix.** A data GET is issued by scans,
  compaction and retention alike; the prefix cannot tell them apart.
- **Count from S3 server access logs.** They show what arrived, hours later,
  and not which subsystem sent it. Useful as a cross-check for the residual,
  not as the source.
- **A tenant label on the store metrics.** Cardinality on the hottest
  counters in the process. The per-tenant split belongs in a run's report.
- **Fix only the harness.** If the prediction above holds, checking per
  receipt removes 37,500 of the bench's LISTs. Ingest, compaction and
  maintenance stay uncounted.

## Consequences

- Every request the process sends to S3 is attributable to a task on
  `/metrics`. GCS and Azure get the task label on calls at once, and on
  attempts and retries where the backend records them.
- `ravel_store_*` gains the `task` label, a `kind` label on attempts, and
  families for retries, cancelled calls and wire bytes. No existing series changes meaning.
  Operators with exact-match selectors adjust them once.
- The weekly S3 bench can fail where it passed with count figures out of
  band. Its latency figures stay advisory.
  The first run after the change is expected to: its bands are re-derived
  from the per-task split and pre-registered on the epic.
- The inventory lists a whole bucket; on a large bucket that is itself LIST
  spend, reported under `harness`.
- Three review rows (timer-driven PUTs, bucket lifecycle, L1 layout) and the
  cost row of the release gate read this ledger.
- Not covered: KMS, CPU and RAM cost, network path charges. The ledger has a
  line for each as "not measured".

## Changes to other issues

- #996: workstream A and the Instrumentation boxes are delivered here.
- #2686: closed by decisions 1, 2 and 5 once the LIST prediction is tested
  and the GET rise is attributed.
- #3976: closed by decision 2.
- #1216 stays with #1199; it reads the same counts.

## Task decomposition

Predicted crates in brackets. Tasks in one crate are separate waves.

- **L1, the task tag and the billed counts** (medium). `StoreTask`,
  `for_task`, retries, cancelled calls, the `kind` of an attempt, wire
  bytes. [`ravel-object-store`,
  `ravel-types`]
- **L2, wire the tags and export them** (medium, after L1; it lands after
  L4, which changes the reader that would stop on the new label). Ingest,
  compaction, maintenance, fold, query and control handles, the store probe
  and the lifecycle refresh among the last; `/metrics`; the
  reachability test: one write, one compaction, one retention pass and one
  query through the server, with `unattributed` at zero. [`ravel-server`;
  queues behind #5479, #5480 and #5329]
- **L3, PUTs by flush trigger** (low, after L2: the counter is rendered in
  `ravel-server`). [`ravel-ingest`, `ravel-server`]
- **L4, harness tag, per-receipt comparison, blocking bands** (low, after
  L1). Also makes `pending_ack_shed` sum over labels it does not name, which
  is correct before and after L2 renders `task`. [`ravel-bench`, `scripts/bench-s3-compare.py`, `bench-s3.yml`]
- **L5, worker phases and the reconciliation fixture** (medium, after L2;
  high and alone in its wave if it adds the `PhaseReport` fields).
  [`ravel-query`, `proto/ravel/queryfrag.proto` if needed; behind #5480]
- **L6, bucket inventory and storage prices** (medium). [`ravel-cli`,
  `ravel-object-store`, `ravel-types`; after L1 in those crates]
- **L7, the ledger command** (medium, after L4 and L6). [`ravel-bench` or
  `ravel-cli`, decided in Stage 2]
- **L8, the bill join** (low, after L7). Waits for the export.
- **L9, the S3 run and the guide** (low, after L7). Pre-registered.

## Correction (2026-12-27): PUT is a count figure, so the comparison has 2 exact figures

<!-- amendment-applies: sections="5. The harness is a task, and verification is measured apart" pointer="2026-12-27 correction" -->

Decision 5 counts 3 exact figures, and PUT was one of them. PUT is not
constant at one load point. Five runs of the `bench-s3` lane on 2026-12-27
(52134813132, 52137062592, 52138843618, 52140127708 and 52142122005) had 150,
144, 152, 152 and 144 PUTs. An exact band cannot hold a figure that differs
between runs, so PUT is a count figure, with the lower and the upper bound
decision 5 gives every count.

`bench-s3-compare.py` has 17 figures: 2 exact (accepted points and matched
series), 8 request or byte counts and 7 latency percentiles. The rest of
decision 5 stands: the exact, count and byte figures are blocking and the
latency figures are advisory. Why PUT differs between runs is not explained,
and #2686 tracks it.

## Correction (2026-12-27): where the server's task boundaries differ from decision 1

<!-- amendment-applies: sections="1. The task is a property of the store handle" pointer="task-boundary correction" -->

#5594 tagged the server's handles. Five boundaries are not what decision 1
says, or are not said by it:

- **`control` also holds calls that a tenant's request or rule can cause.** The
  Ravel Agents store, the query audit pipeline and the alert evaluator's
  records are there. No task of decision 1 fits them, and they are not on the
  ingest, query or maintenance path that the ledger ranks.
- **Some calls on `sys/` records are under `maintenance`.** The late-write pass
  and the certification of a compatibility tick take one store for `sys/compat`,
  for `sys/gc`, for the certify cursor and for the tenants' objects. Splitting them needs a
  second store parameter on `late_write_pass` and `certify` in `ravel-maintain`.
  The first read of `sys/compat` in the same tick is under `control`. The
  maintenance loop's reap of dead query workers under `sys/query/workers/` is
  under `maintenance` as well.
- **`resolve` also holds writes of the SQL Parquet path.** That path has one
  handle with the fixed tag `resolve` for manifests and grants. The manifest PUT
  of a DDL statement, and the PUT and the DELETE of the probe that refuses
  Ravel's own bucket, go through it.
- **The scrubber's reads are under `maintenance`,** those of a snapshot's HEAD,
  parts and postings included. `verify_seal_divergence` and
  `load_covering_postings` read through the store they are passed; the catalog
  only decodes. The scrub loop's read of the maintain workers' live set, once a
  cycle, is under `control`.
- **The fold handle is chosen by a task-local.** Decision 1 rules a task-local
  out for the maintenance paths because it does not cross a spawn. One catalog
  serves queries and folds, and both use its guarded reads, so
  `Catalog::with_fold_store` picks the handle by a task-local that is set while
  the fold is polled. That holds only while the fold path spawns nothing (one
  exception: the owned-handle correction below). The
  test `the_catalog_spawns_no_task` in
  `services/ravel-server/tests/metrics_endpoint.rs` fails if a spawn appears in
  the non-test code of `ravel-catalog`, the only crate that can call
  `Catalog::store`.

The rest of decision 1 stands.

## Correction (2026-12-28): the ingest data-PUT counters hold body bytes, and name the trigger in the family

<!-- amendment-applies: sections="3. Ingest PUTs carry their flush trigger" pointer="data-PUT correction" -->

#5576 counts the data PUTs at the ingest layer. Three points of decision 3 are
not as it says:

- **The bytes are not wire bytes.** The flush knows the object it offered. It
  does not see the HTTP requests the store connector makes for it, so it cannot
  count what each one sent. The counter holds the body of the data object, once
  per object the store accepted. Retries and request headers are not in it.
  Where the store counts wire bytes, those of all PUTs under task `ingest`,
  commit records included, are in `ravel_store_wire_bytes_sent_total`, without
  the trigger.
  The PUT count is per object as well: the store's `attempts` has the requests.
- **The trigger is in the family name, not a label.** The label allowlist of
  `/metrics` has no key for it, so there are two families for each trigger,
  `ravel_ingest_data_puts_*_total` and `ravel_ingest_data_put_bytes_*_total`,
  by `mode` and `signal`, named as the flush families are.
- **The age triggers are not only timer-driven.** A size trigger refused before the flush
  opens leaves its buffer in place, and the age tick can open that flush later,
  under an age trigger. The usual refusal is the queued-flush cap or the
  tenant's flush share, counted on `ravel_ingest_flush_trigger_deferred_total`.
  A ranking of timer-driven against size-driven PUTs has to read that counter
  beside these families.

The rest of decision 3 stands.

## Correction (2026-12-28): what the inventory reports, and where the storage prices are

<!-- amendment-applies: sections="6. A read-only inventory of the bucket" pointer="2026-12-28 correction" -->
<!-- amendment-supersedes: phrase="`StoreCostProfile` gains optional storage prices" pointer="2026-12-28 correction" -->

Four points of decision 6 differ from what task L6 (#5579) built.

- **Held and delayed are not reported.** Deciding them needs object bodies: hold
  records, tombstones, compaction records and rewrite records. The command makes
  its report from listing calls only. Both rows print "not available" on every
  backend, and those objects are counted in the other states. Issue #5633 adds
  the two rows behind a flag (see the held-and-delayed correction below).
- **Storage prices are not a field of `StoreCostProfile`.** They are in a new
  type, `StorePrices`, which wraps the profile and is read from the same file. A
  field would have changed the struct literals in crates outside the task:
  `ravel-bench`, `ravel-query` and `ravel-sql` hold 23, of which 6 name every
  field and would not compile. Bench reports embed `StoreCostProfile`, so they
  carry no storage price.
- **Noncurrent versions and incomplete uploads have a figure on S3 only.** They
  are listed through three new methods of the store trait, `list_versions`,
  `list_uploads` and `list_upload_parts`. The default of each answers
  `Unsupported`, and only `S3Store` implements them.
- **The total is the sum of the state rows that have a figure.** It says so: in
  JSON, `total.complete` is `false` and `total.left_out` names the rows when
  `noncurrent` or `incomplete_upload` has none, on a refused listing and on a
  backend without the listing alike. The ledger of decision 7 reads `total`, and
  must not take a total that is not complete for the whole bucket.

The rest of decision 6 stands: the command deletes and writes nothing, and a row
without a figure is "not available", not zero.

## Correction (2026-12-28): a worker's reads need no LIST or HEAD field, and four ledger lines count slices

<!-- amendment-applies: sections="4. Worker reads keep their phase" pointer="worker-reads correction" -->

#5578 merged the workers' reports. What decision 4 left open, and where it does
not hold as written:

- **`PhaseReport` gets no LIST or HEAD count.** A slice with a pinned scope
  issues neither: its resolve GETs the records its pins name, and the metric,
  log and span fetchers only GET. The only LISTs a slice request can cause are on
  a federated remote, which resolves its own catalog before it runs the slice
  (`resolve_scope` in `services/ravel-server/src/distrib.rs`). They are all in
  the resolve phase, and they are in the remote's bucket and in no total of the
  query. So the status line no longer names a schema change.
- **A lost slice and a cancelled slice are counted, their reads are not.** The
  coordinator learns what a slice read from its summary, and these two have
  none. The query's ledger (`stats.timings.fanout.ledger`) gives the number of
  slices lost and cancelled. The reads behind them are the difference between
  the store's count and the query's, and the fixture measures them at the store.
  The pinned-resolve record GETs are a figure, reported by the worker.
- **Two more lines count slices.** The record GETs of a slice that answered
  without a report, and those of an attempt abandoned before the slice was
  answered by another, are unknown as well. The other GETs of both are in the
  query's total, under `unattributed`.
- **Two cases have no line.** A slice the worker stops at its deadline sends
  an empty report, because the stop drops the run that holds it: its data GETs
  are `unattributed`, its record GETs are unknown, and it counts as unreported.
  An attempt abandoned with no reported spend and answered by another worker
  (lost in the transport, or a pinned resolve that read some records and then
  failed as unavailable) raises no count at all, so its record GETs are in no
  figure of the query. The reconciliation is exact only without such an
  attempt.
- **The audit receipt and the MCP budget read the same split.** Their plan,
  probe and scan figures move as the HTTP response's do. They carry no
  `unattributed` entry: GETs that no known phase claims stay in their `scan`.

The rest of decision 4 stands.

## Correction (2026-12-29): what the ledger takes, and what its unit costs are over

<!-- amendment-applies: sections="7. One ledger, three unit costs, and a residual" pointer="ledger correction" -->

Task L7 (#5580) built the ledger as `ravel-cli cost ledger`. Six points of
decision 7 are not as it says, or are not said by it:

- **A run's JSON is not an input.** The command takes two scrapes and nothing in
  their place. A bench run is priced from two scrapes saved around it.
- **The rows are admitted rows, not committed rows.** `/metrics` has no count of
  committed rows, nor of acknowledged ones: `ravel_ingest_acknowledgements_total`
  counts writes, and `ravel_ingest_acks_ok_total` counts strict waiters. The
  ledger divides by `ravel_ingest_buffered_items_total`, the rows that the shard
  buffers took. A row whose flush then failed is in it, and so is a row still
  buffered at the second scrape, whose PUTs are not yet issued. Both make the
  figure lower than one over committed rows would be. A row buffered before the
  first scrape and flushed after it makes the figure higher.
- **The cost per 1,000 queries is one figure over all workload classes.** The
  store families have no label for the class. `ravel_query_s3_requests_total` has
  it, but adds up GET, LIST and HEAD, which have different prices. The report
  gives the queries of each class beside the one figure.
- **The queries are those that completed and reported accounting.** The ledger
  divides by `ravel_query_queries_total`. The store requests of queries that
  failed, timed out or were cancelled are in the cost, and so are those of alert
  rules, whose queries report no accounting. The figure can read high. A Flight
  SQL statement counts once when it is planned and once for each result stream,
  also one that failed, so with Flight SQL the figure can read low.
- **Request cost is an upper bound.** `attempts` is counted before a request is
  sent, so one that got a 5xx or no answer is priced. AWS does not bill a request
  that it answers with a 5xx, 503 Slow Down included, and bills most 4xx, so the
  bound is loosest under throttling. Where a store counts calls and no attempts,
  the request cost is not known, and the ledger gives no dollar figure.
- **Dollars for bytes are for the payload of a `get` alone,** at the transfer and
  retrieval prices of the profile. The profile has no price for a byte sent to
  the store. The wire bytes are printed and not priced, because a store may not
  count them.

The rest of decision 7 stands. The residual against a bill is #5581; until then
every report ends in the line "no bill joined".

## Correction (2026-12-29): held and delayed have figures behind a flag

<!-- amendment-applies: sections="6. A read-only inventory of the bucket" pointer="held-and-delayed correction" -->

Task L6b (#5633) added `store inventory --with-deletion-state`. Without the flag
the command sends listing calls only and both rows are "not available", as the
2026-12-28 correction says. With it:

- **The command also reads.** It GETs the records that hold an object or name it
  for deletion, under the task `harness`, and the report counts the GETs and
  their bytes. It still writes and deletes nothing.
- **Delayed is wider than decision 6 says.** It is every object that a tombstone,
  a compaction record or a rewrite record names for deletion and that the bucket
  still holds, in two figures: inside the protection horizon and past it. An
  object past it is one that the sweep has not reached or may not delete. The
  command does not say which.
- **Held wins over delayed.** An object that a hold keeps and a record names is in
  the held row, and in a figure of its own beside it. A hold on one object keeps
  every object that the sweep would delete with it.
- **Current leaves both out.** The three rows and the objects that are not known
  add up to the current objects of the listing. This changes the meaning of the
  row, so a report with the flag has `report_version` 2. The total does not
  change, and the ledger of decision 7 takes both versions.
- **An unread record is not guessed around.** The objects it decides are in a
  figure "not known" with the key of the record, and the command exits non-zero
  after printing the report.
- **Orphans, quarantined copies and what a time window alone retires stay in
  current.** No record names them for deletion, and the windows are settings of
  the maintain process that the bucket does not hold.

The plain object listing now carries the storage class, through a new method of
the store trait, `list_objects`. Its default answers from `list` with no class.
A role that may not list versions gets a priced report on S3.

`deploy/iam/inventory.json` is the role for the command, and grants listings
only. `deploy/iam/inventory-deletion-state.json` adds the reads that the flag
needs. It is a file of its own because it covers the data objects of every
tenant, which an operator who wants the plain report must not be given.

The rest of decision 6 stands.

## Correction (2026-12-29): how the bill is joined

<!-- amendment-applies: sections="7. One ledger, three unit costs, and a residual" pointer="bill-join correction" -->

Task L8 (#5581) added `--bill` to `ravel-cli cost ledger`. Five points of
decision 7 are not as it says, or are not said by it:

- **The join is per tier and also per operation inside it.** The export names the
  operation of each row, so the report sets the billed requests of `PutObject`,
  `ListBucket`, `GetObject` and the others beside the attempts that map to them.
  The residual and its band are per tier.
- **The residual is in requests.** Dollars are beside it: what the tier was
  billed, the counted attempts at the prices of the profile, and the difference.
- **Only the two request tiers are joined.** Decision 7 asks for a residual per
  usage type. Storage, transfer and any other request tier of the bucket are
  listed with their amount and dollars and have no residual, because the ledger
  has no count in their unit, or of that tier, for the window. Tier 1 and 2
  requests on objects of another storage class than STANDARD have usage types of
  their own (`Requests-SIA-Tier1`) and are listed too, for another reason: the
  server does not know the class of an object, so it counts those attempts in tier
  1 or 2, which pulls the residual of that tier below zero.
- **A contributor is named by the bill or by an argument.** An operation in the
  bill that no attempt maps to is listed under its own name and is not in the
  unexplained residual. The caller names any other with `--bill-contributor`. The
  band is for what is left. Outside it the command writes the report and then
  exits non-zero.
- **The caller gives the window, in whole hours.** The bill has no finer time, and
  a scrape of `ravel-server` carries none. The requests of the first and the last
  hour that lie outside the two scrapes are in the residual. The command refuses a
  window that starts before the earliest or ends after the latest Amazon S3
  request row of tier 1 or 2 in the files, of any bucket, because the files may
  not hold it. A row of another product counts toward neither end and is not
  joined, also when its resource id is the bucket.

The rest of decision 7 stands. Without `--bill` the report still ends in the line
"no bill joined".

## Correction (2026-12-31, #5790): one spawn takes the fold's handle along

<!-- amendment-applies: sections="Correction (2026-12-27): where the server's task boundaries differ from decision 1" pointer="owned-handle correction" -->

The metrics rollup builder of `ravel-catalog` runs as a fold and builds a day on
a blocking thread, where the task-local is not set. It takes the handle with
`Catalog::store_handle` before the spawn and moves it in, so the build's
requests count under the fold
(`every_request_of_a_pass_goes_through_the_fold_handle`). The test
`the_catalog_spawns_no_task` allows that one spawn and fails on any other.

## Correction (2027-01-01): the residual of the first joined run is accepted as explained

<!-- amendment-applies: sections="8. The guide is rewritten from a ledger" pointer="residual-accepted correction" -->

The join of run 52660548772 left 3 requests of tier 1 and 19 of tier 2. The
measured-run guide fits them to requests the server sent after the second
scrape and to the script's own listings. The bill has totals per operation, so
this is a fit and not a trace. The owner accepted it as the explanation that
decision 8 asks for (#5663).

The guide now ranks savings. The rank is by modeled cost for the worked example
and not by the run: the run's maintenance and fold loops ran every 10 seconds,
so its shares are not those of a deployment.
