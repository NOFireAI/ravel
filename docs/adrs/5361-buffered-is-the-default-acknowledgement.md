# ADR-5361: Buffered is the default acknowledgement on OTLP and OTAP

Status: Accepted (2026-12-20). Issue #5361. The number is the issue number.
The project owner decided the new default; this ADR records it, its price
and its edges. It changes no persistent format and no flush rule. It amends
ADR-2793 decision 1, which gave a request without a mode header the strict
mode.

Amends: ADR-2793 (decision 1)
Amended-by: ADR-5479

## Context

An OTLP or OTAP request picks its acknowledgement with the header
`x-ravel-ingest-mode`. Without the header it is strict: Ravel answers after
the data object and the commit record are in object storage. One function
decides this for every such surface (`resolve_write_mode`,
services/ravel-server/src/ingest_mode.rs).

Strict makes a client wait for a flush, so its throughput is bounded by the
client's requests in flight, not by the server. On the 2026-12-19 cluster run
at default flags (8 vCPU, object storage, 32 writer requests in flight) the
strict logs ceiling was 86,000 lines per second at 1.4 to 1.7 cores. The same
build took 172,000 in buffered mode, which the writer had to ask for
(run `up1`, registered in #3853 comment 7865481497). A default install shows
a user the first number.

Most telemetry pipelines accept losing the last moments of data in a crash.
Some do not: audit trails, billing events, anything a person must be able to
prove was kept. Ravel serves both. This ADR is about which one a user gets
without asking.

## Decision

```mermaid
flowchart TD
    Q[OTLP or OTAP request] --> H{x-ravel-ingest-mode?}
    H -->|buffered| B[buffered: 2xx once admitted to memory]
    H -->|strict, strict-arrival, strict-aged| S[strict: 2xx once in object storage]
    H -->|any other value, empty or unreadable included| S
    H -->|absent| K{x-ravel-idempotency-key?}
    K -->|present| S
    K -->|absent| F{--default-ingest-mode}
    F -->|buffered, the default| B
    F -->|strict| S
    RW[Prometheus Remote Write] --> S
    IN[bulk loader, agents projection] --> S
```

### 1. A server flag names the default, and it is buffered

`ravel-server --default-ingest-mode buffered|strict`, environment
`RAVEL_DEFAULT_INGEST_MODE`, default `buffered`. It decides a request that
names no mode. `strict` restores the behaviour before this ADR for every
request without a header, and is the one setting an operator needs when no
acknowledged write may be lost in a crash.

The header still decides per request, in both directions. (Not when a
process requires strict: see the strict floor amendment below.)
`--strict-flush-policy` still says when a strict flush opens and has no
effect on which mode a request gets.

### 2. An unknown mode value stays strict

A client that sends a value Ravel does not know asked for something. Reading
a misspelt `strict` as buffered would lose the guarantee the client meant to
request. It stays strict, as before.

"Unknown" covers every mode header that is present and is not one of the
four names, including an empty value and one that is not valid text. Only a
request with no such header at all is "absent". The resolver of today reads
an unreadable value and a missing header as the same case, which was
harmless while both meant strict and is not any more.

### 3. A request with an idempotency key and no mode is strict

The key deduplicates a retry through a marker written after the data commits
and before the response (docs/consistency-model.md, "Opt-in client
idempotency key"). A buffered request writes no marker. If a keyed request
became buffered by default, the client's duplicate protection would stop
without an error. So a key without a mode header selects strict. A request
that sends the key and asks for `buffered` by name gets buffered and no
marker, as today. (Not when a process requires strict: see the strict
floor amendment below.) The rule is the same on every surface, metrics included,
where the key has no other effect, so one function still decides.

### 4. Remote Write stays strict

A Remote Write sender drops its WAL entry on any 2xx and has no header to
choose with, so a buffered answer there turns a crash into silent loss of
data the sender no longer holds (ADR-0015, #3808). The flag does not apply
to it.

### 5. What buffered must not be called

ADR-0001 stands: buffered is never described as durable. Every document that
states the default also says, in the same place, that a crash can lose
acknowledged rows and that strict is the setting that prevents it.

## Rejected alternatives

- **Keep strict and recommend buffered.** The default is what most users
  run and judge. The owner chose the faster one.
- **Buffered with no server flag.** Operators who need strict would have to
  change every client, and one missed client loses data silently.
- **Make Remote Write buffered too.** Rejected in decision 4.
- **Shorten the idle flush delay at the same time.** It would cut the
  40-second window below, and it multiplies PUTs for every small tenant,
  which the idle clock exists to avoid (ADR-0051 section 7, ADR-0076
  decision 4). It is a second behaviour change with its own cost, so it
  needs its own measurement. An operator can set `--max-flush-delay-idle`
  today.
- **A per-tenant default.** `TenantConfig` is a versioned record, so this is
  a format change. ADR-2793 left it to a follow-up for the same reason.

## Consequences

- **A crash can lose acknowledged data on a default install.** A buffer with
  at least 256 KiB of estimated object bytes flushes 2 s after its oldest
  row (`max_flush_delay`); a smaller one waits 40 s (`max_flush_delay_idle`).
  The window is that delay, plus the wait for a flush permit, plus the
  flush. A clean shutdown drains buffers within `--shutdown-timeout`.
- **Acknowledged rows can be lost without a crash** when a flush cannot
  complete in its time budget. docs/consistency-model.md lists the cases.
- **A small tenant sees its data later.** Rows are queryable after the
  flush, so a first test that sends one record and queries it can wait up to
  about 40 s. Strict requests use the 2 s clock. Guides that send a record
  and read it back ask for strict.
- **No commit token by default.** Reading your own write with a token needs
  strict.
- **An upgrade weakens the guarantee of clients that send no header.** The
  release note leads with this and names the flag. Nothing in the API
  reports it at run time, so the server logs the default mode at startup.
  (ADR-5479 decides a response header that reports it: see the strict
  floor amendment below.)
- **A default is now chosen for speed.** A benchmark of a default install
  measures buffered. A report of such a figure states the crash window next
  to it.

## Task decomposition

| ID | title | crates | acceptance test | risk |
|---|---|---|---|---|
| T1 | the flag, the resolver and every document that states the default | ravel-server, the docs and scripts that rely on strict without asking, ravel-operator only if it passes server flags by name | on each OTLP/HTTP, OTLP/gRPC and OTAP surface with default flags: no header answers without a commit token, and a write whose process is dropped before its flush is absent; `strict` by header or by flag returns a token and the write survives; an unknown, empty or unreadable mode value and a keyed request without a mode are strict; Remote Write is strict under both flag values | high: changes the durability a client gets by default |

T1's acceptance test must fail against a resolver that still answers strict
for an absent header, against one that treats an unknown value as the
default, against one that reads an empty or unreadable value as absent,
against one that ignores the key, and against one that applies the
flag to Remote Write.

## Amendment (2026-12-25): the strict floor amendment, a process can require strict and a response names its mode (ADR-5479)

<!-- amendment-applies: sections="1. A server flag names the default, and it is buffered|3. A request with an idempotency key and no mode is strict|Consequences" pointer="strict floor amendment" -->

This is the strict floor amendment. ADR-5479 decides it; this section
records what it changes here. The default stays buffered, and decisions 2,
4 and 5 stand as written.

- **Decision 1.** The header decides per request only while no mode is
  required. `--required-ingest-mode strict` makes every OTLP and OTAP
  request strict, whatever its header says. A request that names `buffered`
  is accepted and acknowledged as strict (ADR-5479 decision 3). The default
  of the new flag is `none`, under which decision 1 reads as written.
- **Decision 3.** A keyed request that names `buffered` gets buffered and
  no marker only while no mode is required. Under the requirement it is
  strict, and on logs and traces it writes the marker. Metrics have no
  marker either way.
- **Consequences.** The API now reports the mode: every acknowledged OTLP
  write carries `x-ravel-effective-ingest-mode`, and an OTAP stream carries
  it from its opening (ADR-5479 decision 2).
  The server still logs the default mode at startup.

Neither is built at the date of this amendment. ADR-5479's tasks A1 and A2
build them.
