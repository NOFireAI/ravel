# ADR-5479: The acknowledgement mode is reported, can be required, and its losses are counted

Status: Accepted (2026-12-25); implemented (2026-12-26; the drill of
decision 6 as its correction states). Epic #5479. The number is the epic
issue number. It changes no persistent format and no flush rule. It amends
ADR-5361 decisions 1 and 3 and one of its Consequences.

Amends: ADR-5361 (decisions 1 and 3, one Consequence)

## Context

ADR-5361 made buffered the acknowledgement for an OTLP or OTAP request that
names no mode, from 0.39.0. The engineering review of 2026-12-25 calls this
the worst design decision in the tree: a client that sends no header got a
durable acknowledgement on 0.38.1 and gets a memory acknowledgement after
the upgrade, with no change on its side. The review asks for five things.
The tree at `c8ae7488a` has one of them.

| The review asks for | State | Where |
|---|---|---|
| Strict as an available default | built | `--default-ingest-mode`, `RAVEL_DEFAULT_INGEST_MODE`, operator `spec.gateway.defaultIngestMode` |
| The effective mode in the response and in metrics | missing | no response header or metadata names it; the `mode` label on the flush families is the process setting |
| A strict policy an operator can enforce | missing | a `buffered` header wins over a strict default (ADR-5361 decision 1, services/ravel-server/src/ingest_mode.rs:32-56) |
| The earlier contract kept on upgrade | no signal exists | nothing in a store records which release wrote it (ADR-4233), and the operator status does not record it either |
| Lost acknowledged rows counted | partial | five `ravel_ingest_abandoned_*_total` counters count flushes, strict flushes included; four more documented cases move none of them (docs/guides/operations/troubleshooting.md, "Acknowledged rows dropped without a crash") |

Two facts limit what "keep the earlier contract" can mean. No store or
status field says a deployment predates 0.39.0, so a server cannot treat
old deployments differently without a new durable marker. And 0.39.0 and
0.39.1 have shipped the buffered default, so a return to strict now is a
second behaviour change for every install made or upgraded since.

The project owner ruled on 2026-12-20 that the default favours throughput,
and confirmed on 2026-12-25 that the ruling stands. This ADR builds what is
missing around that default.

## Decision

```mermaid
flowchart TD
    Q[OTLP or OTAP request] --> H{x-ravel-ingest-mode?}
    H -->|buffered| R{--required-ingest-mode}
    H -->|strict, strict-arrival, strict-aged, or any unknown value| S[strict: 2xx once in object storage]
    H -->|absent| K{x-ravel-idempotency-key?}
    K -->|present| S
    K -->|absent| F{--default-ingest-mode}
    F -->|buffered, the default| R
    F -->|strict| S
    R -->|strict: upgraded, source=required| S
    R -->|none, the default| B[buffered: 2xx once admitted to memory]
    B --> A[response: x-ravel-effective-ingest-mode: buffered]
    S --> A2[response: x-ravel-effective-ingest-mode: strict]
    B --> L{flush dropped unwritten?}
    L -->|yes| C[ravel_ingest_acknowledged_rows_lost_total, in rows, by cause]
```

### 1. Buffered stays the default

`--default-ingest-mode` keeps the default `buffered`. ADR-5361 decisions
2, 4 and 5 stand as written: an unknown value is strict, Remote Write is
strict, and buffered is never called durable. Its decision 3 stands while
no mode is required: a keyed request with no mode is strict, and a keyed
request that names `buffered` gets buffered and no marker. Decision 3
below changes the second half under a requirement.

### 2. Every acknowledgement names the mode the write got

Each acknowledged OTLP/HTTP and OTLP/gRPC write (a 2xx or an OK) carries
`x-ravel-effective-ingest-mode`, with the value `buffered` or `strict`.
The value is the mode the write was acknowledged under, after every rule
of `resolve_write_mode` and decision 3 below. The strict flush policy is
not part of it. A refused or failed write carries no such header: it was
not acknowledged under any mode.

| Surface | Where the value goes |
|---|---|
| OTLP/HTTP | a response header on the success response, set where `x-ravel-commit-token` is set today |
| OTLP/gRPC, metrics, logs and traces | response metadata on the OK response, set where `x-ravel-commit-token` is set today |
| OTAP | the response metadata of the stream, set once when the stream opens, before any batch is acknowledged. An OTAP stream resolves its mode once from the stream-open metadata (services/ravel-server/src/otap_grpc.rs), so one value covers every batch it later acknowledges. `BatchStatus` is unchanged: its `status_message` keeps carrying the commit tokens |

The mode is not added to a response body. The OTLP and OTAP bodies are
upstream schemas, and a field under `proto/` is a frozen-format change.

One counter records the same fact for an operator:
`ravel_ingest_acknowledgements_total`, by `signal`, `ack_mode`
(`buffered`, `strict`) and `source`. The key is `ack_mode` because every
sample already carries `mode` for the process mode. `ack_mode` joins the
label allowlist in docs/guides/observability.md. `source` is a key that
list already has, and it gains a second family with its own closed value
set.
`source` says which rule chose the mode: `header`, `default`,
`idempotency_key`, `unknown_value` or `required`. `required` marks a
request that would have been buffered and was made strict by decision 3. A
request that was strict by its own header or key keeps that source under a
requirement, so `source="required"` counts the overrides and nothing else.
(A replay is counted under the retry's own source: see the series count
correction below.)
The label values are a closed set. Remote Write is always strict and takes
no header, so it gets neither the header nor a `source`.

### 3. A process can require strict

`ravel-server --required-ingest-mode none|strict`, environment
`RAVEL_REQUIRED_INGEST_MODE`, default `none`. The operator passes it from
`spec.gateway.requiredIngestMode`.

With `strict`, every OTLP and OTAP request is strict, whatever its header
says. A request that would have been buffered, by its header or by the
default, is accepted and acknowledged as strict. It is not refused: a
sender that drops its batch on a 4xx would lose the data the setting
exists to protect. The response header says `strict`, and the
acknowledgement counter records `source="required"`.

- The upgraded request is a strict request in every respect. It waits under
  `--strict-flush-policy` and it returns a commit token. A logs or traces
  request with an idempotency key writes the marker, also when it named
  `buffered`. Metrics have no marker, as today.
- `--required-ingest-mode strict` with `--default-ingest-mode buffered` is
  valid. The requirement wins and the start line says so.
- A value that is not `none` or `strict`, an empty one included, refuses
  startup. It is never read as `none`.
- The requirement is process-wide. A per-tenant requirement belongs in the
  tenant config record, which is a versioned record: an older writer that
  rewrites it without the field would drop the requirement silently. Issue
  #2813 already plans a format change to that record for the per-tenant
  strict flush policy, and the per-tenant requirement goes with it, with a
  stamped record version and a reader that fails to strict when the record
  cannot be read.

### 4. The operator says when nobody chose

When `spec.gateway.defaultIngestMode` and `spec.gateway.requiredIngestMode`
are both unset, the operator sets a status condition
`IngestModeChosen=False` with reason `BufferedByDefault` and a message that
names both fields. Setting either field makes it `True`. The condition does
not change `Available` or `Degraded`.

This is what replaces "keep the earlier contract on upgrade". The operator
cannot know which release wrote a store. It can know that no person has
chosen the mode for this cluster, and say so where a person looks.

### 5. Acknowledged rows that are lost are counted, in rows

`ravel_ingest_acknowledged_rows_lost_total`, by `signal` and `cause`,
counts rows that were acknowledged in buffered mode and then dropped
without reaching object storage, while the process is alive to count them.
`cause` has ten values (eleven as it is built, and some cases overcount:
see the lost-row correction below). Nine are the cases the troubleshooting guide
lists: `retry_exhausted`, `queue_deadline`, `hour_bound`,
`stale_provisioning`, `input_rejected`, `gate_fault`, `shutdown_residue`,
`format_floor` and `compat_refused`. The tenth is `shutdown_overrun`: a
graceful drain that `--shutdown-timeout` ends with flushes still waiting
(docs/consistency-model.md, buffered mode). The process is alive when the
timeout expires, so it counts those rows before it exits. Today that case
shows only in `ravel_shutdown_drain_overrun_total`.

- Rows of a strict waiter that received an error are not counted. The
  client was told.
- Each loss also writes one ERROR log line with tenant, signal, cause and
  the row count. The two shutdown causes rely on that line, because the
  process exits before a scrape.
- The five `ravel_ingest_abandoned_*_total` counters stay. They count
  flushes of either mode and remain the signal for a stuck backend.
- The `RavelIngestAcknowledgedRowsDropped` alert moves to the row counter,
  so it also fires for `gate_fault`, `format_floor` and `compat_refused`,
  which it misses today. The two shutdown causes are found through their
  ERROR line: a scrape that connects after the drain starts does not see
  those counters move.
- A crash cannot be counted by the process that crashed. The window stays
  as ADR-5361 states it, and decision 6 checks it from outside.

### 6. The upgrade is drilled

One drill, built on `scripts/compat/released-binary-drill.sh`, runs the
path the review describes: start the 0.38.1 release with its shipped
configuration and role templates, write, upgrade to the build under test,
write under kill at acknowledgement, restart on a fresh container, and
reconcile acknowledgements against durable rows. It has two legs. (The
role templates and three bucket settings are not in it: see the drill
correction below.)

| Leg | Settings after the upgrade | Passes when |
|---|---|---|
| default | none changed | every headerless response says `buffered`; every strict token's rows are present; the buffered rows missing after the kill are reported and are all from writes acknowledged inside the flush window before the kill |
| required | `--required-ingest-mode strict` | every response says `strict`; every acknowledged write is present |

The drill exits non-zero on any strict token without its rows. It runs in a
workflow, and that workflow's run is the task's evidence.

### 7. An audit record states what the caller received

A PromQL request refused for partial coverage is audited today with status
`ok` (issue #5471). The audit record takes the status the caller received.
This is the same rule as decision 2 applied to the read path: what Ravel
reports about a request matches what the request got. (Built: see the
audit status correction below. "Today" in this section is the state before
it.)

Four gates have the audit-before-gate order today, and all four change:

| Gate | Where |
|---|---|
| instant query | crates/ravel-query/src/http/service.rs, the `gate_partial` call after the instant handler's audit |
| range query | same file, the range handler |
| metadata reads (labels, label values, series) | same file, the shared metadata read |
| analytics, which evaluates a PromQL range | services/ravel-server/src/service/mod.rs |

This changes the step order the module doc of
crates/ravel-query/src/http/service.rs fixes, where the audit is step 5
and the partial-coverage gate is step 6. The gate's outcome is known
before the audit record is written, and the doc is updated with it.

## Rejected alternatives

- **Restore strict as the default.** This is the review's own choice. It
  halves default-settings throughput at the measured load (86,000 against
  172,000 lines per second, ADR-5361 Context), and it changes behaviour a
  second time for every install on 0.39.0 or 0.39.1. The owner ruled for
  buffered on 2026-12-20 and again on 2026-12-25.
- **Strict only for stores that predate 0.39.0.** It needs a durable
  deployment marker, which is persistent-format work. It still cannot tell
  apart a store that has already run 0.39.0.
- **Refuse a `buffered` request under the requirement.** Loud, and it loses
  data at any sender that does not retry a 4xx.
- **Let the operator choose between upgrade and refusal.** One more setting
  to document and test, for a case nobody has asked for.
- **A per-tenant requirement through the limits file.** No frozen format,
  but a change needs a restart, and ADR-0088 records that the file's
  per-tenant overrides are not enforced per tenant today.
- **A per-tenant requirement in the tenant config record now.** A format
  change on its own. It rides with #2813 so the record is bumped once.
- **The mode in the response body.** A `proto/` change for a fact a header
  carries.
- **A strict throughput sweep in this epic.** The owner's standing guidance
  is to optimise buffered and let strict take stated, bounded penalties.
  The figures of run `up1` stay the reference. The guides keep saying that
  strict is the setting for no acknowledged loss, with those figures.

## Consequences

- A caller can tell, per write, whether a 2xx means memory or object
  storage. A client library can assert on it.
- An operator who needs no acknowledged loss sets one field. A sender that
  hard-codes `buffered` keeps working and gets slower acknowledgements.
  The override counter shows how many such requests arrive.
- A default install still acknowledges from memory. The upgrade still
  weakens a headerless client, and the release note still has to lead with
  it. What changes is that the client, the operator status and the metrics
  each show it.
- The loss counter makes a buffered loss a number of rows. It does not
  cover a crash.
- `services/ravel-server` gains one flag. Flag parsing sits within 8 KiB of
  its 512 KiB stack limit (issue #5444), so that issue lands first.
- One more label set on the ingest path. `source` and `ack_mode` are closed
  sets, and seven pairs of them can occur, so the family has at most seven
  series per signal. (As built before decision 3, eight render: see the
  series count correction below.)

## Changes to other ADRs

- **ADR-5361 decision 1.** "The header still decides per request, in both
  directions" holds only while no mode is required. Amended in place by the
  strict floor amendment.
- **ADR-5361 decision 3.** A keyed request that names `buffered` "gets
  buffered and no marker" only while no mode is required. Under a
  requirement a keyed logs or traces request is strict and writes the
  marker. Same amendment.
- **ADR-5361 Consequences.** "Nothing in the API reports it at run time" is
  retired by decision 2. Same amendment.

## Task decomposition

Final ids and sub-issues are set after approval. Every task that edits
`services/ravel-server` lands alone, in the order shown, because those
tasks share `config.rs` and `metrics.rs` with the tasks of epic #5329.
A3 is built as four tasks: see the lost-row correction below.
A5's tests have other names: see the audit status correction below.

| ID | Title | Crates | Acceptance test | Risk |
|---|---|---|---|---|
| P0 | #5444: flag parsing gets stack room | ravel-server | a parser test reports headroom above a stated floor | low |
| A1 | Decision 2: the response header and the acknowledgement counter. The epic's reachability test: it drives the real handlers | ravel-server | `default_ingest_mode_e2e::every_surface_reports_effective_mode` | low |
| A3 | Decision 5: the lost-row counter over ten causes, the log line and the alert | ravel-ingest, ravel-server | `log_shard::tests::abandoned_buffered_flush_counts_acked_rows`, one case per cause, each under a `FaultStore` fault whose counter is asserted | medium |
| A2 | Decisions 3 and 4: the required mode, the operator field and the status condition | ravel-server, ravel-operator | `ingest_mode::tests::required_strict_overrides_explicit_buffered` | high: changes the acknowledgement a request gets at admission |
| A4 | Decision 6: the upgrade drill and its workflow | scripts, workflows | the drill exits non-zero on a strict token without its rows; a green Actions run | low |
| A5 | Decision 7: #5471, at all four gates | ravel-query, ravel-server | `http::service::tests::partial_refusal_is_not_audited_ok`, one case per gate in ravel-query, and the same assertion for the analytics operation in ravel-server | medium |

A2's test must fail against a resolver that lets a `buffered` header win
under the requirement, against one that refuses the request, against one
that writes no idempotency marker for the upgraded request, against one
that counts a request that named `strict` as `source="required"`, and
against a flag parser that reads an empty value as `none`.

## Correction (2026-12-25): the series count correction, what decision 2 renders as built (#5484)

<!-- amendment-applies: sections="Consequences|2. Every acknowledgement names the mode the write got" pointer="series count correction" -->

This is the series count correction. Decision 2 is built (issue #5484),
and two things differ from what Consequences and decision 2 say.

- **Eight series render per signal, not at most seven.** Before decision 3
  is built, `source` has four values and `ack_mode` two, and the family
  renders every pair from zero, as its neighbours do. Two of the eight
  never move: `buffered` with `idempotency_key` and `buffered` with
  `unknown_value`. Decision 3 adds `required`, which occurs only with
  `strict`.
- **A replay is counted under the retry's own source.** An idempotency
  replay returns a strict receipt, so its response says `strict`. Decision
  2 says `source` is the rule that chose the mode. For a retry that names
  `buffered` under a key whose marker exists, the sample is `strict` with
  `source="header"`: the header is what the retry sent, and the stored
  receipt is why the mode is strict.

Repeated mode headers that differ are counted as `unknown_value`, and are
strict, as before.

## Correction (2026-12-25): the lost-row correction, how decision 5 counts (#5486)

<!-- amendment-applies: sections="5. Acknowledged rows that are lost are counted, in rows|Task decomposition" pointer="lost-row correction" -->

This is the lost-row correction. A code read at `49b7cec93` before
decision 5 was specified found five things the decision does not say. All
five are built.

### What a counted row is

A row is counted when it entered a shard through a write with no strict
waiter and is then dropped by one of the causes below. The shard knows this
at admission: a buffered write reaches it with no reply channel.

One tenant buffer can hold rows of buffered and of strict writes at once,
and a strict waiter can be answered while its rows stay buffered. So the
number of waiters at a loss says nothing about the rows. The count is kept
with the rows:

| Signal | Where the count is kept | Why it stays exact |
|---|---|---|
| metrics | one count per series in the buffer | a flush takes the whole buffer, and a hand-back moves a series whole |
| logs, traces | runs in arrival order, each a number of rows and whether they were buffered | a flush takes the whole buffer, and a hand-back keeps arrival order when it splits by stream or trace id |

A flush carries one total. A hand-back carries the counts with the rows it
sends, and takes them back with the rows a failed send returns.

No second count is needed for strict rows. A strict waiter is told of
success only after its commit is published, and every earlier answer is an
error. So a strict row is never counted, whether its waiter is still
attached at the loss or was answered before it.

### An eleventh cause

`cause` gains `merge_refused`: a buffered row that a buffer or a flush
refused after the 2xx, with no waiter to tell.

| Loss | Counted in rows today |
|---|---|
| a metrics batch refused for a series-id or value-kind collision | no, `ravel_ingest_collisions_total` counts the event |
| a log flush dropped for a stream-id collision | no, same counter |
| a metrics hand-back whose merge at the target collides | no, same counter |
| a buffered log write the buffer refuses to merge, at admission or at a hand-back's target | in lines, by `ravel_ingest_lines_refused_without_waiter_total`, which stays |
| a columnar log hand-back whose split by stream fails, a path the code marks unreachable | no, it writes a log line only |

### Where the count is an upper bound

At each cause the number added is the buffered rows of the unit that was
dropped, which the tests under Tasks pin. Five cases add rows that were
not lost or that no client saw acknowledged, and the family's HELP text
and the troubleshooting guide say so:

- `retry_exhausted`: a commit PUT whose reply was lost may have landed.
  Its rows are counted and are in the store.
- `compat_refused`: the same, when the refusal comes between two attempts of
  the commit PUT and an earlier attempt landed with its reply lost.
- A buffered request that spans several shards and fails partway returns
  an error to the client. The shards that already took their part hold
  those rows as buffered. If one of them later drops them, they are counted
  under that drop's cause although the client was told.
- A client that goes away after the enqueue completed and before the
  response is written never sees the 2xx. The shard holds its rows as
  buffered and counts them if it later drops them.
- `shutdown_overrun`: a flush that was in flight when the timeout expired
  can still commit before the process exits. If it is dropped instead, its
  rows are counted a second time, under that drop's cause. A request that
  still waits on a full mailbox is counted too, because the gauge rises
  before the enqueue, although it was never acknowledged.

### Rows acknowledged and not yet written

`shutdown_overrun` has no rows in hand: the drain that owns the buffers is
dropped when the timeout expires. A gauge supplies the number, and it is
also the size of the crash window in rows:
`ravel_ingest_acknowledged_rows_unwritten`, by `signal`, the rows
acknowledged in buffered mode that are neither in object storage nor
counted as lost. It rises before the enqueue that acknowledges the write.
It falls in three places: when the commit that holds the rows is
published, when a loss is counted, and when that enqueue does not
complete. The enqueue waits on a bounded mailbox inside the request, so it
can end two ways without the shard taking the rows: it returns an error,
or the request is dropped while it waits, as when the client disconnects.
A guard taken with the rise lowers the gauge when it is dropped and is
disarmed only by a completed enqueue, so both ways lower it. Tasks A3a to
A3c each assert that the gauge returns to its earlier value for a failed
enqueue and for a request dropped while the mailbox is full. At an overrun
the server counts its value under `shutdown_overrun` and writes it in the
ERROR line.

### Not counted

- A crash, as decision 5 says.
- A shard actor that dies with its buffers and its mailbox, at the time it
  dies. `ravel_ingest_shard_deaths_total` shows the event. The rows it
  held stay in the gauge above until the process exits, so a later overrun
  counts them under `shutdown_overrun`, and a clean drain counts them
  nowhere. Issue #5525.
- A drain that ends within `--shutdown-timeout` after it gave up on joining
  the listeners. A write acknowledged after the last flush is lost with the
  process. Issue #5555.
- A write acknowledged after `shutdown_overrun` was counted and before the
  process exits. The gauge is read once, and a listener that was still open
  can acknowledge a write after that. Issue #5555.
- The tenant of a `shutdown_overrun`. Decision 5 asks each loss line for one,
  but the owner of the buffers is gone, so that line names the signal, the
  cause and the rows.
- An ERROR line can be lost when stdout stalls (ADR-3853, F2).
  `ravel_log_lines_dropped_total` shows that it happened. The counters do
  not depend on the line.

### Tasks

A3 becomes four tasks, each landing alone and in this order. The first
three change `crates/ravel-ingest` only and render nothing, so the family
appears on `/metrics` once, complete, with the fourth.

| ID | Scope | Acceptance test |
|---|---|---|
| A3a | the cause set, the counter and gauge types, the runs, and traces | `span_shard::tests::abandoned_buffered_flush_counts_acked_rows` |
| A3b | logs, rows and columnar | `log_shard::tests::abandoned_buffered_flush_counts_acked_rows` |
| A3c | metrics | `shard::tests::abandoned_buffered_flush_counts_acked_rows` |
| A3d | `ravel-server`: both families rendered, the overrun count, the alert, the dashboard and the guides | `acknowledged_rows_lost_is_rendered`, through the real handlers and `/metrics` |

Each of the first three tests admits a known number of buffered rows and a
known number of strict rows to one buffer and asserts the buffered number
exactly, once for each cause that signal's shard decides. That is every
cause but `shutdown_overrun`, which A3d counts, and `merge_refused` for
traces, which have no such refusal. A cause that a store failure produces
is driven by a `FaultStore` fault whose counter is asserted. The others
are driven by what produces them: the injected clock, the input, the
provisioning view, the format floor, the compat record, the write gate's
injected encode failure for `gate_fault`, and a teardown for
`shutdown_residue`. Each test must
fail against a counter that counts every row of a lost
flush, one that counts flushes, one that treats a flush with no waiter as
all buffered, and one that counts the rows of a strict waiter that received
an error.

## Correction (2026-12-26): the drill correction, what decision 6 leaves out (#5487)

<!-- amendment-applies: sections="6. The upgrade is drilled" pointer="drill correction" -->

This is the drill correction. Decision 6 asks for the 0.38.1 release "with
its shipped configuration and role templates" and for a restart "on a fresh
container". `scripts/compat/ack-upgrade-drill.sh` runs the release's compose
service with these differences:

- **No role templates.** `deploy/iam` holds AWS policies. The drill runs on
  RustFS with one credential for every role. A green run says nothing about
  an upgrade under the templates.
- **A bucket without Object Lock, versioning and the lifecycle rule** that
  the compose file sets.
- **No container.** Each server starts in a new, empty working directory,
  HOME, cache and temporary directory, and those of the killed server are
  deleted before the restart.
- **Addresses and keys** of the run: loopback ports, the run's store and a
  random audit key.

The two legs and what they must show are as decision 6 states them.

## Correction (2027-01-01): the audit status correction, decision 7 is built (#5471)

<!-- amendment-applies: sections="7. An audit record states what the caller received|Task decomposition" pointer="audit status correction" -->

This is the audit status correction. Decision 7 is built at its four gates
(commits `310abe296` for analytics and `01894589f` for the other three). The
partial-coverage gate is decided before the record is written, and a refused
request is recorded with `query.status` `error`.

Task A5's table row names a test that was not written. These two cover it:

| Gate | Test |
|---|---|
| instant query, range query, labels, label values and series | `an_unconsented_partial_answer_is_recorded_refused` in `crates/ravel-query/tests/query_audit_receipts.rs` |
| analytics | `a_partial_answer_is_recorded_as_refused_or_served` in `services/ravel-server/tests/analytics_endpoint.rs` |
