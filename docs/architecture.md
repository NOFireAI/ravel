# Architecture

One rule shapes Ravel: the object store is the only durable component. There
is no write-ahead log, no replicated block device, and no local disk whose
loss loses data. Any process can die at any instant, and every strictly
acknowledged write survives.

## In brief

- **One bucket holds everything.** Telemetry lives in immutable data objects
  called segments. A small commit record publishes each one. The catalog
  folds commit records into snapshots that queries read.
- **Writes go to the bucket first.** An ingest shard buffers points for a
  short flush delay, writes the segment, then writes the commit record. A
  strict write is acknowledged only after both, with a commit token that lets
  a later query read that exact write. A buffered write, the OTLP and OTAP
  default, is acknowledged once admitted to memory, with no token.
- **Reads resolve a snapshot.** A query takes a catalog snapshot, prunes the
  segments it cannot need, and fetches the rest through a read cache. PromQL
  and SQL run on the same snapshot model.
- **Maintenance never edits a data object.** Compaction merges small L0 segments
  into L1 segments, retention drops old data, and the sweep deletes objects
  nothing references. Each step publishes a new record instead of changing an
  old object.
- **Every process is disposable.** One `ravel-server` binary runs as `all`,
  `gateway`, `query`, or `maintain`. Any process can be killed and replaced
  with no handoff, because no process holds state another one needs.

The sections below give each part in more detail, and each links to the page
that owns the full contract. [Concepts](concepts.md) defines every term, and
the [consistency model](consistency-model.md) states the guarantees.

## Which components exist

Ravel has four binaries:

- `ravel-server` is one binary that runs four modes: `all`, `gateway`,
  `query`, and `maintain`, selected with `--mode`. A deployment is some
  number of processes of that binary over one bucket.
- `ravel-cli` is the operator and inspection tool.
- `ravel-operator` reconciles the `RavelCluster` custom resource on
  Kubernetes ([guides/kubernetes.md](guides/kubernetes.md)).
- `ravel-ingest-router` is an optional front door that pins each tenant to a
  stable subset of gateway replicas.

Inside a server process, five subsystems do the work:

- Ingest: gateway admission, the router, and the shard actors.
- The catalog: commit records, folds, snapshots.
- The read path: snapshot resolution, pruning, segment fetch, caching.
- The two query engines: a PromQL evaluator and a DataFusion-based SQL
  engine.
- Maintenance: compaction, retention, the garbage-collection sweep, the
  integrity scrubber.

Each mode enables a subset:

| Mode | Runs |
|---|---|
| `gateway` | Ingest. |
| `query` | The read path, both engines, and alert-rule evaluation. |
| `maintain` | Maintenance and the scheduled catalog fold, partitioned across its replicas by the same ownership rule maintenance units use (ADR-1693). |
| `all` | `gateway` plus `query` in one process, plus the fold and maintenance. Started with `--disable-maintenance`, it runs no maintenance. |

A deployment with neither a `maintain` process nor an `all` process that runs
maintenance never compacts or deletes anything.

An `all` process that runs maintenance takes part in the maintain worker
registry like a `maintain` process. With `--maintain-key-file` it divides the
units with every process holding the same file. Without it, it signs its
registry record with a random key generated at startup and kept in memory, so
no other process admits it and it admits no other: it owns every unit. Two
such processes on one bucket both own every unit. What keeps that correct is
the create-if-absent on the compaction record, which lets exactly one of them
publish whoever built. Claims decide only who builds: with
`--maintain-claims on`, the default, the process holding a bucket's claim
builds it and the other skips it, and with claims off both build. The cost is
duplicated listings, sweeps, scrub reads and folds, and with claims off
duplicated merges;
the [maintenance guide](guides/operations/maintenance.md#two-maintaining-processes-without-a-shared-key)
states what is duplicated and what to configure instead.
A deployment with neither a `maintain` nor an `all` process never folds on a
timer. `query` and `all` keep the on-demand fold route.

The ingest surfaces are OTLP over HTTP and gRPC, Prometheus Remote Write, and
OTAP behind a cargo feature. The ingest protocols share one pipeline. Remote
Write payloads normalise to the shape that OTLP produces and enter the same
router call, so there is no second flush or commit path.

The query surfaces are the Prometheus-compatible `/api/v1/*` routes,
`POST /api/v1/sql`, the `GET /api/traces/<trace_id>` lookup and the
Tempo-compatible routes for a trace (`GET /tempo/api/v2/traces/<trace_id>` and
`GET /tempo/api/traces/<trace_id>`), for search (`GET /tempo/api/search`) and
for tag values (`GET /tempo/api/v2/search/tag/<tag>/values`), all behind the
`sql` cargo feature,
Flight SQL (`flight-sql`), `POST /api/v1/esql` (`esql`),
`POST /api/v1/analytics`, and the MCP server at `POST /mcp` (`mcp`, with
`--mcp`). The Prometheus-compatible routes also serve the
logs signal. A selector with exact `__name__` equality on the reserved
`ravel_log_lines` or `ravel_log_bytes` metric name is answered from log data.
The query coordinator evaluates it locally and does not federate it
(ADR-1103, see [docs/guides/query.md](guides/query.md#promql-over-logs)).

Two capabilities that the decision records discuss do not exist in the
shipped system: RavelQL, and Sigma or OCSF rule ingestion. Logs, spans,
compaction, and catalog snapshots all ship.

## Which state is durable

Only the objects in the bucket are durable. There are five kinds:

- Data objects: immutable columnar segments, one per flush at L0 and one per
  compaction output at L1. Their layouts are frozen contracts, one per
  signal: [RSEG](segment-format.md), [RLOG](log-segment-format.md), and
  [RSPAN](span-segment-format.md).
- Commit records: immutable objects that publish a data object. Also the
  compaction records, rewrite records, retention tombstones, and idempotency
  markers that publish the other durable transactions.
- Catalog objects: immutable snapshot parts and column-statistics objects,
  plus the HEAD pointer. HEAD is the catalog's one mutable object, written
  only under compare-and-swap.
- Per-tenant records: the shard-count provisioning record, the append-only
  encryption key-epoch record, the tenant configuration, admission usage
  snapshots, alert state, and metric family metadata. These records change
  after they are written, each under its own rule, and a snapshot names none
  of them.
- Deployment records under the bucket root: the store qualification record,
  the tenancy scheme marker, the authentication map, per-process liveness
  heartbeats, and advisory work claims.

The key layout and the mutability rule for every one of them are in
[docs/catalog-and-mvcc.md](catalog-and-mvcc.md).

## Which processes are disposable

All of them. Disposable is a stronger claim than stateless. A process holds
buffered records, a resolved snapshot, a read cache, and a membership view,
and a query process also holds the diagnostic records of its recent PromQL
queries, which a restart discards.
It never holds state that another process needs to recover. No restart path
reads a file that another process wrote locally, and no correctness argument
depends on a particular process returning.

That means five things:

- A fresh process can replace a process with no handoff. So rolling restarts,
  autoscaling, and spot interruption are ordinary events.
- Local disk is a cache only. The read cache's disk tier and any scratch
  directory can be deleted between runs with no effect except a colder first
  pass ([guides/caching.md](guides/caching.md)).
- There is no leader to elect, no quorum to lose, and no membership state to
  repair. The conditional writes of the store are the only arbiter.
- Alert-rule state lives in durable records and not in process memory, so a
  restarted evaluator resumes from them.
- A process's identity is short-lived. A restarted writer takes a new epoch
  and does not reuse a sequence number. So nothing depends on a process
  remembering what it did before it died.

The cost of disposability is that every durable step is a network round trip.
The floor on visibility latency is object-store latency, and request count is
a bill ([guides/cost-model.md](guides/cost-model.md)).

### Startup store reads

Before any listener binds, a server reads the store to check that it may
start: `sys/qualification`, the retired-reader gate's reads, `sys/tenancy`,
the key-epoch records of the tenants in `--tenant-kms-config`, the
`shard_count` provisioning records of the statically known tenants, and
`sys/gc`. `start` then reads the `sys/ipcrypt/policy` marker in the `all` and
`gateway` modes. Each of these reads refuses to start when its answer is
wrong.

The retired-reader gate (ADR-4233 decision 7) runs in every mode, after the
bucket-protection read and before `sys/tenancy` is pinned, because pinning
writes `sys/tenancy` on a fresh store and the gate tells a fresh store from
an unadopted one by that marker's absence. It HEADs `sys/compat` and, when
that is absent, HEADs `sys/tenancy` and, when that is absent too, LISTs the
first page of `t/`. When `sys/compat` is present and the process has a
deployment key, it GETs `sys/compat`, and when `sys/compat` was deleted
between that HEAD and the GET, it sends the `sys/tenancy` HEAD and the `t/`
LIST too; without a deployment key it refuses before the GET. A build that retires no reader, which is every build
today, sends no request here.

A transient store error does not count as a wrong answer. A transient store
error is a store error that `StoreError::is_retryable` accepts: `Transient`,
`Timeout` or `Throttled`. The S3 adapter maps a refused or dropped connection
to `Transient`, a request timeout to `Timeout`, and a 429 or 503 answer to
`Throttled`. A read that fails with one is retried. The wait between attempts
doubles from 100 ms to a 2 s cap, and jitter draws each wait between half and
all of that step. Each retry logs one warning that names the read, the
attempt number and the error.

`--startup-store-deadline` (default `15s`) is measured from process start and
shared by every read. It bounds the retries and each retry, not a read's
first attempt. A first attempt runs until it answers or the store's own
request timeout and retries give up, so a slow but healthy store still
starts. Each retry runs for at most the time left before the deadline or 5 s
(`MIN_STARTUP_ATTEMPT`), whichever is longer, so a healthy retry that starts
just before the deadline is not cut off. A retry still running at the end of
its bound is cut off, counts as one attempt, and refuses to start with an
error that names the read and the bound. No retry starts once its wait would
reach the deadline; the transient failure then refuses to start, and the
error names the read and the number of attempts. A first attempt that fails
transiently after the deadline has passed therefore refuses at once. A read
whose first attempt fails transiently before the deadline refuses by the
deadline plus 5 s, 20 s with the default; a first attempt that hangs ends
only when the store gives up on it. The other work before a listener binds
(the bucket-protection read, the format-window check, the read-cache
warm-up) has its own bounds, and the sum can outlast the operator's liveness
probe;
[the deployment guide](guides/operations/deployment.md#startup-time-before-the-listener-binds)
gives the budget and the probe settings it needs. `0s` turns retry and the
retry bound off.

Any other error refuses at once, with the same message as before retry
existed. Examples are an absent or stale qualification record, a corrupt
marker, a scheme, key or policy mismatch, pre-ADR data that the configured
`--shards` would hide, a refused credential, and every retired-reader gate
refusal: a family with no certificate or one below the oldest version the
build reads, a contradicted certificate, a late-write watermark not past the
census, `sys/compat` present with no deployment key to authenticate it,
`sys/tenancy` present without `sys/compat`, data under `t/` with neither
`sys/tenancy` nor `sys/compat` (`TenantDataWithoutMarkers`), and a
`sys/compat` that the gate cannot read for any other reason than a
transient store error: one whose MAC does not verify under the deployment
key, one that does not decode, or a GET that fails with a non-retryable
store error. A transient store error inside the gate, on its HEADs, its
`t/` LIST or the `sys/compat` read, retries like any other; a `t/` LIST
that fails with a non-retryable store error refuses at once. A marker or record that the server creates during
these reads is written create-if-absent or under compare-and-swap, and every
retry starts again from the read. So a write
that landed before an ambiguous failure reads back as present on the next
attempt. That read does not repeat the log line or counter of an adoption,
because it cannot tell its own write from a concurrent process's.

Other store requests made before a listener binds do not retry. The Azure
store construction request refuses on its first error, as before. The
`--require-bucket-protection` read never refuses on a read error: a failed or
timed-out read leaves its conditions unknown, which warns and starts. A
failed `--format-window-check` read refuses under `--format-window-check
refuse` and warns and starts under `warn`. The last two have bounds of their
own.

`/readyz` is never ready during a retry. The main listener binds only after
every read has passed. The `--listen-health` listener, when it is set, binds
after `sys/gc` and answers 503 until `start` returns.

### Health and readiness routes

Two HTTP routes exist on every mode so that an orchestrator can act on this
model.

`/healthz` answers 200 whenever the HTTP loop is serving. It never depends on
store reachability, so a store outage cannot get healthy processes killed.

`/readyz` has four inputs:

- Startup. `/readyz` gates on completed startup.
- Drain. On SIGTERM, `/readyz` turns 503 before the process drains (see
  [Shutdown](#shutdown)).
- A background store probe with asymmetric hysteresis. Four consecutive probe
  failures flip `/readyz` to 503, and one success recovers it. The kubelet
  path reads an in-memory atomic and does not touch the store.
- Ingest health. Once any ingest shard actor is condemned, this process's
  `/readyz` is 503 for good.

When a shard actor is condemned depends on the signal, because only the
metrics pipeline respawns:

- The metrics router condemns a shard on the death that exhausts its respawn
  budget within one decay window.
- The log and span routers never respawn, so they condemn on the first
  shard-actor death.

[ingest.md](ingest.md) records the per-signal rule.

Readiness only sheds traffic: a 503 removes the pod from its Service
endpoints. It never restarts or reschedules the pod. That is why liveness is
a separate route, and why a condemned shard needs an operator to roll the
process
([guides/operations/troubleshooting.md](guides/operations/troubleshooting.md)).

`/metrics` is the third unconditional route. It renders a fixed and small
label set so that Ravel's own telemetry cannot explode
([guides/observability.md](guides/observability.md)).

### Shutdown

The server installs its SIGTERM and SIGINT handlers before `/readyz` reports
200, so a signal delivered the instant the pod becomes ready drains rather than
taking the signal's default disposition and killing the process. It installs
them after the startup store checks, so a signal during those checks is not
handled yet. A signal while the server starts is held until startup returns,
then drained, or the process exits non-zero if startup fails. Only the ipcrypt
startup marker read during startup is under `--startup-store-deadline`; the
other store reads there are bounded only by the object store client's own
retry and request timeouts, so against a stalling store the hold can outlast a
short termination grace period and the orchestrator's SIGKILL ends the
process.

On SIGTERM, `/readyz` is the drain signal. The process does these steps in
order:

1. It flips `/readyz` to 503 and overwrites its distributed query heartbeat
   record with a drained stamp that no reader accepts as live. It then waits
   a short settle interval. The listeners are still open during that
   interval, so a probe observes the 503 and a sibling coordinator drops this
   worker from its live set.
2. It signals the listeners closed.
3. It attempts to flush every ingest shard actor (metrics, logs, and spans)
   before it waits on those sockets.
4. It stops the background tasks: scheduled fold, maintenance, scrub, alert
   evaluation, JWKS refresh, store probe, both admission reconciles and
   lifecycle refresh. It signals them together. Each sees the stop between two
   cycles, so a cycle that runs too long is abandoned with a warning. Once the
   fold, maintenance and scrub tasks have stopped or are abandoned, a process
   that runs the maintenance loop stops its heartbeats and overwrites its
   `sys/maintain/workers/` record with a drained stamp, so the other maintaining
   processes drop it on their next registry read. That write does not wait for
   the other tasks. A process that serves ingest and runs no maintenance loop does
   the same with its `sys/gateway/workers/` record, once step 3 and the wait for
   the listeners are over. The query-audit drain follows the background tasks.
   The final metadata flush starts when the tasks are signalled and runs beside
   them and the audit drain, so a slow flush takes no time from the audit drain.
   Neither waits for the write of a drained stamp.
5. With `--listen-health` set, it stops that listener.
6. After the drain returns, `main` flushes the OTLP trace exporter and writes
   out the [diagnostic log queue](guides/observability.md#diagnostic-log-ravel_log_lines_dropped_total),
   both at once.

Each step has a bound:

| Step | Bound |
|---|---|
| Heartbeat drain write, which runs ahead of the drain | A tenth of `--shutdown-timeout` (2.5s at the default) |
| Drain, from the close signal onwards | `--shutdown-timeout` (default 25s) |
| Joins of the background tasks of step 4, inside the drain | Nine tenths of `--shutdown-timeout` after the drain started (22.5s at the default) |
| Maintain drained stamp, inside the drain and after the fold, maintenance and scrub joins | A tenth of `--shutdown-timeout` (2.5s at the default), and not past the end of the drain |
| Gateway drained stamp, inside the drain and after the ingest shard actors | The same |
| Final metadata flush, inside the drain and beside the joins and the query-audit drain | No bound of its own. A flush that still runs when `--shutdown-timeout` ends is an overrun |
| Query-audit drain, inside the drain and after the joins | `--audit-max-age` plus 5s (5.025s at the default age), and not past the end of the drain |
| Stop of the `--listen-health` listener, when that flag is set | Up to 6s (a 5s shutdown deadline plus a 1s join margin) |
| Trace exporter flush | Provider shutdown is hard-capped at 5s |
| Write-out of the diagnostic log queue | Ends when the queue is empty, and at the latest at the later of two instants: `--shutdown-timeout` after the shutdown started, or the smaller of 1s and a twenty-fifth of `--shutdown-timeout` (1s at the default) after steps 1 to 5 ended |

So neither a wedged flush nor an unreachable object store can hold the
*drain* past 27.5s at the defaults. That is not the whole SIGTERM-to-exit
budget. With a trace endpoint set and its collector unreachable, the trace
flush runs the full 5s.

| Server configuration | Worst case from SIGTERM to exit | Pod grace period that the operator sets |
|---|---|---|
| `--listen-health` unset (the server's own default) | 27.5s + 5s = 32.5s (25s drain + 2.5s heartbeat stop + 5s trace flush) | 45s on the pods of a cluster with `spec.probes.dedicatedHealthPort: false` |
| `--listen-health` set | 27.5s + 6s + 5s = 38.5s | 51s on the pods of a cluster with `spec.probes.dedicatedHealthPort: true`, the CRD's default for a new cluster |

The log queue adds nothing to these totals: its 1s runs at the same time as
the 5s trace flush. Without a trace endpoint, a shutdown that used all of its
time still waits up to that 1s for a slow stdout, so the worst case is 28.5s,
or 34.5s with `--listen-health` set.

An operator must size `terminationGracePeriodSeconds` against the worst case.
The default worst case, 32.5s, is above the 30s Kubernetes default. So an
unreachable trace collector can push the process past the grace period and
cost it a SIGKILL. That overrun costs traces and a clean exit. It does not
cost buffered records, which the drain has already attempted to flush. A pod
that enables the dedicated health port needs a grace period above 38.5s.

### Dedicated health listener

`/healthz` and `/readyz` share the application runtime, so a node whose
workers are all busy cannot answer them. `--listen-health <addr>`, off by
default on the server and rendered by the operator under
`spec.probes.dedicatedHealthPort: true`, adds a listener served by its own
single-threaded runtime on a dedicated OS thread (ADR-1702 decisions 8 and
9). It serves only `/healthz`,
`/readyz`, `/-/healthy` and `/-/ready`, with no tenant identity. It reads a
heartbeat that a task on the main runtime refreshes once per second:

- Its `/healthz` returns 503 once that heartbeat is older than 60 s.
- Its `/readyz` returns 503 when readiness above says not ready or the
  heartbeat is older than 30 s.

The copies on the main HTTP listener keep the behavior described above.

### Thread placement

ADR-1702 decides where work runs. Decision 1 covers the runtime workers and
the blocking pool, and decision 8 covers the probes:

- A kernel wait (a local disk read or write) runs on tokio's blocking pool
  through `spawn_blocking`, not on a runtime worker. The disk cache's age
  sweep and the tiered cache's async get and insert paths in `ravel-cache`
  are examples.
- Codec work (decompress, decode, encode) at a gated call site runs through
  `CpuGate::run` in `ravel-cpu-gate`. The job takes a permit from the read
  or the write gate, then runs on the blocking pool. A job below its floor
  runs inline on the worker: 1 MiB of input bytes for a write gate codec job
  (`DEFAULT_WRITE_INLINE_FLOOR_BYTES`, moved by
  `--cpu-gate-write-inline-floor-bytes`), 256 KiB of uncompressed bytes for
  a read gate codec job (`DEFAULT_INLINE_FLOOR_BYTES`), and 100,000 samples
  for a PromQL evaluation, which otherwise runs on the read gate's
  `promql_eval` site (`DEFAULT_EVAL_FLOOR_SAMPLES`). The call sites are the `ReadSite` and
  `WriteSite` variants in `crates/ravel-cpu-gate/src/site.rs`; the
  observability guide lists the metric families every site renders.
- The probes get their own listener and thread. With `--listen-health`
  set, `HealthListener::bind` in `ravel-server` builds a single-threaded
  runtime on its own OS thread, so a node whose workers are all busy still
  answers `/healthz` and `/readyz`.

Not every codec runs on a gate. Decision 12 leaves DataFusion's operators
(sort, aggregate, join) and tonic's gzip codec on the workers. Two of its
amendments keep more decodes inline on the awaiting task whatever their
size:

- The inline open-decode amendment: the RLOG plan-phase directory decode,
  RSPAN open, exemplar reads, RSEG page decodes, and the alert evaluator's
  alert-state fold.
- The amendment that puts the write path and maintenance on the gates:
  `Catalog::fold`'s own decodes and encodes, RLOG compaction's block
  decode, RLOG and RSPAN compaction's input directory decodes, RSEG footer
  probes, scrub's footer reads, postings decode and segment-name fetch,
  and the on-demand fold route's HEAD decodes.

`--sql-scan-decode-inline` (the scan-decode opt-out amendment) also runs
the SQL `logs` and `spans` scans' block decode inline instead of on the
read gate. ADR-1702 gives the reason for each exception.

## How ingest, query, and maintenance interact

![Write path: clients through gateway, router, and shard actors to object storage, then acknowledgement](diagrams/architecture-write-path.svg)

Ingest writes two objects per flush:

1. A batch enters through the gateway, which resolves the tenant and applies
   that tenant's admission limits.
2. The router hashes each record's identity to a shard. Each shard is one
   single-threaded actor with a bounded queue.
3. The actor buffers records and builds one immutable columnar segment in
   memory.
4. The actor writes the segment with two PUTs: the data object first, then
   the commit record that publishes it.

Strict acknowledgement answers the client only after both PUTs are durable.
It returns one commit token per shard that the request's points flushed
through. Buffered acknowledgement answers after admission and enqueue. It
returns no token, and an abrupt crash loses the rows that are not stored yet, at
the default flush settings about 2 s plus the flush for a buffer with at least
256 KiB of estimated object bytes, and about 40 s plus the flush for a smaller
one. With `--idle-flush-byte-floor` set, a buffer below that floor can wait up to 1 h before its flush opens.
While flushes stall the loss grows up to the ingest buffer ceiling, which is in
estimated bytes, holds for one process and can be turned off
([what a crash loses](consistency-model.md#what-a-crash-loses-in-buffered-mode)).
Acknowledged rows can also be lost without a crash, when a flush cannot complete within
its time budget. An OTLP or OTAP request that names no mode gets `--default-ingest-mode`, buffered
unless the operator sets it; `--default-ingest-mode strict`, or the header
`x-ravel-ingest-mode: strict`, is the setting for no acknowledged loss in a
crash or a storage outage. Remote Write is always strict.
[docs/consistency-model.md](consistency-model.md) is normative for both, and
[docs/ingest.md](ingest.md) holds the pipeline's internals.

![Read path: commit records fold into a snapshot; queries pin the snapshot, prune, fetch, and evaluate](diagrams/architecture-read-path.svg)

Query reads from a pinned snapshot:

1. A query begins with one GET of HEAD, which pins one immutable snapshot for
   the whole execution. So results are stable under concurrent folds and
   compactions.
2. Planning prunes with the snapshot's time and shard bounds, then with skip
   indexes, bloom filters, and exact per-column statistics. One invariant
   holds: pruning can widen the read set, and never narrows it below what
   correctness requires.
3. The fetch layer probes an object's footer. It then issues ranged GETs for
   the blocks that the plan kept, or a whole-object GET where that is
   cheaper.

A read cache holds hot chunks. A cold pass and a warm pass over the same data
differ only in requests issued, never in rows returned.
[docs/query-engine.md](query-engine.md) holds the engine contract, and
[guides/query.md](guides/query.md) the endpoints.

Maintenance reshapes the bucket without changing any answer. It has four
loops:

- Compaction merges many L0 segments into fewer L1 segments per (tenant,
  signal, shard, ingest hour) bucket. It checks that input and output record
  counts are equal, and then publishes the L1 segments with one compaction
  record.
- Retention expires data by age behind a durable tombstone.
- The sweep physically removes what nothing references, behind grace periods
  and a mass-orphan circuit breaker. So a listing anomaly withholds deletions
  and does not amplify them.
- The catalog fold turns sealed commit records into snapshot parts and
  publishes a new HEAD by compare-and-swap.

The three paths meet at the commit record and at HEAD, and nowhere else.
Ingest only creates commit records. The fold only reads them and writes
snapshot parts. Query only reads HEAD and the objects it names.

Maintenance supervisors derive their tenant set by listing tenant prefixes,
and not from a flag. So no configuration can silently exclude a tenant from
retention. A discovery failure skips and retries the cycle, and does not fall
back to an empty set.

<a id="on-demand-catalog-fold"></a>
One maintenance operation is also an API. `POST /api/v1/admin/fold` runs the
same fold that the background loop runs, for one tenant and one signal, under
the credential that the query surfaces take. Concurrent calls for one pair
coalesce into a single fold. A rate gate declines when HEAD is younger than
the fold interval. The response distinguishes four outcomes: `published`,
`nothing_eligible`, `lost_cas`, and `throttled`. Right after a load the
answer is `nothing_eligible`, because an ingest hour is not foldable until
its sealing window has elapsed.

## Object store requirements

Production startup fails if the configured backend under-reports any of these
requirements:

- Read-after-write consistency on create, so a commit record is readable the
  instant it exists.
- List-after-write consistency, so a commit record is discoverable by
  listing the instant it exists.
- Conditional create-if-absent put, which makes commit records and data
  objects safe to write from many uncoordinated processes.
- Compare-and-swap on a version, which makes the HEAD pointer safe to
  publish.
- Ranged reads including suffix ranges, which make footer-first segment reads
  possible.
- Paginated prefix listing, used by discovery and by garbage collection.

A process that runs maintenance (`--mode maintain`, and `--mode all` without
`--disable-maintenance`) additionally requires multipart upload. Batch delete,
lifecycle expiration, and server-side encryption headers are optional, and no
mode requires them.

Startup on any non-memory store is also gated on a durable qualification
record. A deployment runs `ravel-cli store qualify` once before its first
server starts. That run proves that the backend honours the semantics that
the commit protocol depends on, before any data depends on them.

A release that retires the reader for an older on-object format version is
also gated on `sys/compat`: it starts only when each retired family carries
an uncontradicted certificate at or above the oldest version it reads, with
the late-write watermark past the certified time (ADR-4233 decision 7;
[retired-reader startup gate](guides/operations/maintenance.md#retired-reader-startup-gate)).
No current release retires a reader, so the gate makes no request today.

The durable backends are an S3-compatible bucket (`--store s3`), a Google
Cloud Storage bucket (`--store gcs`, ADR-3456) and an Azure Blob Storage
container (`--store azure`, ADR-4158). All three are gated the same way: the
record names the backend as `s3://<bucket>`, `gs://<bucket>` or
`az://<account>/<container>`, and the server compares it with its own
configuration at startup. A GCS server authenticates with Application Default
Credentials (GKE Workload Identity in a cluster), and an Azure server with the
standard `AZURE_*` environment (AKS workload identity, a managed identity, or
an account key). Both refuse the S3-only control-plane flags (`--s3-*`,
`--s3-kms-key`, `--tenant-kms-config`, `--require-bucket-protection`) rather
than ignoring them, and an Azure server also refuses the `--gcs-*` flags and
an account with hierarchical namespace enabled.

On Kubernetes the operator makes that run itself. The operator renders
`--store s3` for a `RavelCluster` that sets `storage.s3` and `--store azure`
for one that sets `storage.azure` (ADR-4158 decision D11). It does not
support GCS; a GCS deployment runs the qualification and the servers itself
(ADR-3456 decision D8):

- Before it creates any serving Deployment for a `RavelCluster`, it applies a
  one-shot `<cluster>-qualify` Job that runs `ravel-cli store qualify`
  against that cluster's bucket.
- It gates the gateway, query, and maintain Deployments on the Job
  completing. So a cluster never comes up as three Deployments that
  crash-loop on a backend that fails the contract.
- It records the qualified inputs in a `StoreQualified` status condition and
  a durable `status.storeQualifiedHash`. The inputs are the bucket, region,
  endpoint, image, the credentials Secret name, and that Secret's
  `resourceVersion`.
- It re-runs qualification only when those inputs change, and never on a
  schedule. A rotation of the credentials Secret in place (same name, new
  content, bumped `resourceVersion`) is a changed input, so it re-runs
  qualification.
- It leaves a running cluster's Deployments up while it re-qualifies
  (ADR-0034).

The capability table, the qualification suite, and the retry and timeout
contract are in [docs/object-store-contract.md](object-store-contract.md).

### Store GET concurrency

The server's fetchers draw their object store GETs from one process-wide
permit pool (ADR-1195). Its size is `--store-get-concurrency`,
else the legacy `--fetch-concurrency`, else a value derived from host cores,
`max(8, 2 x cores)`. When neither flag is set and the store is a loopback
endpoint (`--store s3`, `gcs` or `azure` against a loopback endpoint), the
derived value is capped at 64 (ADR-4203 decision 3). The startup line
`performance default resolved setting="store_get_concurrency"` then carries
`source="derived-loopback-cap"` when the cap lowered the value, and
`source="derived"` when the derived value was already 64 or less. On the same
loopback store, with neither `--sql-partition-count` nor `--fetch-concurrency`
set, the derived SQL partition count is capped at 32 instead (ADR-4203,
amendment 2026-11-16), with the same two sources on its
`setting="sql_partition_count"` line. The cap of 32 also holds the derived
aggregate partition count there (ADR-1195, aggregate partition amendment).
`--promql-fetch-fanout` keeps the
uncapped derivation, and a flag value is used as given.

## Where the trust and failure boundaries are

The tenant is the isolation boundary. A tenant never appears in an object
key, only a hash of it does, and no query resolves across two tenants. Every
per-tenant limit, retention policy, encryption key epoch, and shard count
hangs off that boundary.

The listener is the authentication boundary:

- `--listen-http` carries OTLP HTTP, Remote Write, the query and analytics
  routes, and SQL. It also serves the health routes and `/metrics`.
- `--listen-grpc` carries OTLP gRPC, Flight SQL, and, under
  `--distributed-query`, the fragment service for federation: a remote
  coordinator's request under a tenant credential. It refuses the
  intra-cluster fragment requests.
- `--mtls-listener` is a separate listener for mTLS-terminated traffic.
- `--fragment-listener` carries the intra-cluster fragment and SQL slice
  requests under `--distributed-query`, over TLS with a required client
  certificate.
- `--listen-health` serves the health routes only.
- `--admin-listener` serves the cluster status route only.

The resolver that trusts a forwarded client-certificate header exists only in
the router chain of the mTLS listener. So the public listeners are safe
against header forgery by construction. Startup validation refuses any
configuration that breaks the isolation.

Some routes take no credential. The health routes, on `--listen-http` and on
`--listen-health`, and `/metrics` on `--listen-http` are among them, and so is
the cluster status route on `--admin-listener`, which is unset by default
(ADR-5647). The cluster status route says more than the health and metrics
routes. Those name no process id and no fragment endpoint, and `/metrics` names
a tenant hash only under `--metrics-tenant-labels`. The cluster status answer
names all three: process ids, the fragment endpoints of query workers, and
tenant hashes. It also shows the release each process reports and the address
set with `--advertise-address` (ADR-5812). Its boundary is network placement: whoever can reach the
address can read it. The route is mounted on no other listener, and its handler
holds no object-store handle, so it can neither read nor change stored data.
The [deployment guide](guides/operations/deployment.md#the-admin-listener)
says where to bind it.

A remote cluster is a separate trust domain. Federation sends matchers and a
time window to the remote's public API under an ordinary per-remote
credential. The remote resolves its own snapshot under its own state. No
segment reference, storage credential, or client credential crosses the
boundary. A slow or unreachable remote degrades to partial coverage, and that
state is always visible in the query's stats and warnings
([guides/distributed-query.md](guides/distributed-query.md)).

### Query service layer

One query service layer sits between every query transport and the engine. It
is the single place where the per-query controls live:

- Admission against the fleet-global concurrency ceiling.
- The deadline and request-budget clamps, which can only lower a server
  ceiling.
- The usage record, folded on every exit path including a client disconnect.
- The evidential audit event, whose durability is awaited before an answer is
  released, when `--audit-mode` enables the audit (it is off by default, and
  the layer then holds a no-op sink).
- The partial-coverage consent gate.
- The redaction that a failure passes through on the way out.

A transport parses its request, authenticates it, calls one operation, and
encodes the outcome. It holds none of those controls. So a new transport
cannot add a surface that queries outside the ceiling, spends without
recording, or, with the audit enabled, answers without an audit trail.

Authentication stays on the transport side and runs before admission, so an
unauthenticated request cannot consume a permit. Authentication is also the
one thing that the service layer does not share across listeners. A process
that serves both the public listener and the mTLS listener runs an instance
of the layer per listener. The instances are identical in every control and
differ only in the tenant resolver, because the two listeners derive tenant
identity from different credentials.

The layer has two boundaries:

- The admission permit is released when the operation returns, before the
  transport encodes the response. So a slow client does not hold a fleet-wide
  slot for the length of its download. Encoding is CPU-bound work over a
  result that the query budgets already capped.
- A request that the transport rejects before it calls an operation produces
  no audit event. A metadata selector that does not parse is one example. The
  audit trail records queries that reached execution for a resolved tenant,
  and this request never did.

The usage record that a disconnect folds carries the spend that the query had
reached, and not a zero. Every operation hands the engine a live view of the
counters that the read spends through, and hands the same view to its usage
guard. So a future dropped in the middle of a resolve is billed for the store
requests that it had already issued.

That view is additive, because one request can spend through several counter
blocks. The record sums all of them:

- The metrics lane and the log lane of a query naming both signals.
- One block per `match[]` selector of a metadata request.
- One block per attempt when a snapshot is invalidated and the read
  re-resolves, on the PromQL, metadata, analytics, exemplars, and SQL
  operations alike.

### Failure boundaries

The failure boundaries are the two PUTs of a write and the compare-and-swap
of a fold. A failure on either side of them has a defined outcome. The
outcome is never ambiguous for Ravel, and is sometimes ambiguous for the
client.

Storage credentials are scoped so that the grant set of a storage credential
role matches the objects that its mode writes. The store itself is the last
boundary, and its durability is the floor under every guarantee on this page.

## What happens when processes run concurrently

![Cluster topology: symmetric query nodes over one shared bucket, with remote clusters reached only through their API](diagrams/architecture-cluster-topology.svg)

Processes are symmetric and uncoordinated. Any number of them can serve any
mode over one bucket, and they exchange state only through objects. A
conditional write resolves every race, and no lock does:

- Create-if-absent separates two writers on one commit key.
- The HEAD compare-and-swap separates two folders.
- The create-if-absent on the compaction record separates two compactors on
  one bucket.

The loser of any of these re-reads, and its already-written objects become
unreferenced and age out.

Work is divided without a coordinator. Maintain workers and query workers
each write a liveness heartbeat under their own key and list their siblings
to compute a live set. They partition the work unit space over that set by
rendezvous hashing. So N replicas divide the work, and no replica pays for
all of it. Membership needs no new durable state and no lease, and a stale
heartbeat is self-correcting on the next interval.

A single read can also span processes. This is off by default and cost-gated.
The receiving node coordinates the request and resolves one pinned snapshot.
It fans out only when a pre-execution estimate clears the gate, so cheap
queries run the untouched local path.

The fragment service admits inbound slices from a pool that is separate from
client-query admission. So a coordinator that holds a client permit cannot
deadlock on fragments that need the same pool. A slice that the coordinator
owns runs through the same service in process, so local and remote slices
cannot diverge in behaviour.

Concurrency never changes an answer. A query pins its snapshot at the first
GET, and commits, folds, compactions, and deletions that land mid-query are
outside it.

## Interruption and retry

Nothing is repaired on startup. A restarted process reads the store and
continues. There is no recovery log to replay and no local state to
reconcile.

- An interruption between the two PUTs of a write leaves a data object that
  no commit record names. It is invisible to every query, and the sweep
  deletes it after the grace period.
- An interruption after the commit PUT but before the response leaves data
  that is durable and visible. The client believes that the write failed.
  That is the one ambiguous case, and it is ambiguous for the client.
  An unkeyed retry stores a duplicate. A keyed retry replays its idempotency
  marker and stores nothing new, because the marker PUT precedes the
  acknowledgement.

Retries are safe everywhere because no persisted step is a read-modify-write.
Data objects are content-addressed, commit records and markers are created
with create-if-absent, and HEAD moves only under compare-and-swap.

Delivery is at-least-once. For metrics a duplicate collapses at query time by
series and timestamp. For logs and spans the opt-in idempotency key makes a
retry a no-op.

Where an API cannot tell which side of a boundary a failure fell on, it says
so:

- Authentication and validation errors precede any store work, so a 401, 400,
  or 403 guarantees that nothing was written.
- A 503 from the on-demand fold means that the outcome is unknown. Retry the
  call.

The full crash table is
[docs/consistency-model.md](consistency-model.md#crash-matrix-strict-mode).
[guides/disaster-recovery.md](guides/disaster-recovery.md) covers the
recovery of a whole deployment from the bucket alone.

## Crate map

The workspace has 36 members: 32 crates under `crates/` and four binaries
under `services/`. The groups are dependency layers: a crate depends only on
crates in its own group or above.

```text
foundations       ravel-types, ravel-proto, ravel-codec, ravel-object-store,
                  ravel-cache, ravel-affinity, ravel-analytics,
                  ravel-tracing-export, ravel-memory, ravel-cpu-gate
formats, identity ravel-segment, ravel-logseg, ravel-rspan,
                  ravel-tenant-resolve, ravel-promql
commit, members   ravel-commit, ravel-fleet
catalog           ravel-catalog
wire decode       ravel-otlp, ravel-remote-write, ravel-otap, ravel-alerting
paths             ravel-ingest, ravel-maintain, ravel-query, ravel-sql,
                  ravel-mcp
binaries          ravel-server, ravel-cli, ravel-ingest-router,
                  ravel-operator
test and bench    ravel-bench, ravel-failure-tests, ravel-promql-difftest,
                  ravel-sim, ravel-test-support
```

The last group is development-only: no shipping crate's non-test build
depends on it. Arrow and DataFusion are isolated behind the `sql`,
`flight-sql`, and `otap` cargo features, so a default build links neither.

The documentation index in [docs/README.md](README.md) lists the normative
document for each crate, and [docs/concepts.md](concepts.md) carries the
[glossary](concepts.md#glossary) for every term on this page.
