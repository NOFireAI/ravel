# ADR-1702: CPU-bound codec work runs behind a capped gate, and liveness gets its own listener

Status: Accepted (2026-09-26). Issue #1702, with #1891 split from it. No
frozen format changes; no migration class applies. Adds three server flags
(`--listen-health`, `--cpu-gate-read-permits`, `--cpu-gate-write-permits`)
and one operator CRD field.

Amends: none
Amended-by: ADR-1170, ADR-3326, ADR-3492, ADR-3853


## Context

`ravel-server` starts on a bare `#[tokio::main]`
(`services/ravel-server/src/main.rs:37`). There is no `worker_threads`, no
`max_blocking_threads` and no thread naming anywhere, so the runtime has one
worker per core and a blocking pool of up to 512 threads.

### Disk I/O is already off the workers

Commits d5d2dd1f8, 7e43fd384 and f430e891d (#1702) and 94753015f (#1891)
moved every tiered-cache disk call under `spawn_blocking`:
`crates/ravel-cache/src/tiered.rs:227,250,346,464,513` and the age sweep at
`crates/ravel-cache/src/disk.rs:630`. The tests pin placement by ordering,
not by elapsed time. A parked disk operation on a `current_thread` runtime
must not stop a concurrent task, and a watchdog turns a regression into a
deterministic panic. 106afd60e moved that scaffolding into one
`#[cfg(test)]` module, `crates/ravel-cache/src/test_support.rs`. Those
commits leave two questions to this ADR: where CPU-bound decode runs, and
whether health gets its own listener.

### Decode still runs on the workers

No production decode is wrapped in `spawn_blocking`, `block_in_place`, rayon
or a thread. The only production `spawn_blocking` calls outside the cache
are the S3 and IMDS store build (`crates/ravel-object-store/src/s3.rs:2572`,
`:2614`, `s3/instance_role.rs:700`, `services/ravel-server/src/store.rs:1422`,
`services/ravel-cli/src/store.rs:653`), the trace flush at shutdown
(`services/ravel-server/src/main.rs:599`,
`services/ravel-operator/src/main.rs:120`) and the CLI load tool
(`services/ravel-cli/src/load.rs:1756`).

The zstd calls on read paths, and the unit each one decodes:

| Decode site | Unit and cap | Nearest async caller |
|---|---|---|
| `ravel-segment/src/reader.rs:531` `decode_section_bytes` | one RSEG section, cap `max_section_uncompressed_bytes = 1 << 30` (`format.rs:363`) | `ravel-query/src/fetcher.rs:1451,1463,1501` in `decode_selected` (`:1384`); SQL via `ravel-sql/src/scan.rs:540` |
| `ravel-segment/src/sparse.rs:966` `decode_catalog_v5_chunked` | every meta-chunk frame of an object, in one loop | `ravel-query/src/fetcher.rs:1611` |
| `ravel-logseg/src/page.rs:95` `read_page` | one page, 64 MiB cap (`page.rs:17`), up to 4096 pages per block | inside DataFusion `poll_next`: `ravel-sql/src/logs_scan.rs:4054,4214,4251,4269`; LogQL via `ravel-query/src/log_fetcher.rs:1170,1236` |
| `ravel-logseg/src/postings.rs:595` `probe_accounted` | one postings block, 64 MiB cap | `log_fetcher.rs:1307,1362,1578,1963` |
| `ravel-logseg/src/reader.rs:1393` `decode_section` | one footer section, 1 GiB cap | `log_fetcher.rs:4498,4948,5572,5728` |
| `ravel-rspan/src/block.rs:1072`, `footer.rs:458` | one page (64 MiB) or one section (1 GiB) | `ravel-sql/src/spans_scan.rs:683`, polled from `poll_next` (`:793`) |
| `ravel-catalog/src/snapshot_format/part.rs:171`, `postings.rs:201`, `column_stats.rs:408` | a whole snapshot part, postings or stats object, 256 MiB caps (`snapshot_format/mod.rs:45,77,135`) | `ravel-catalog/src/snapshot_resolve.rs:809` under `.buffered(resolve_get_concurrency)` (`:752`, default 128), `:549`, `column_stats_resolve.rs:389` |
| `ravel-catalog/src/metrics_meta.rs:608` | a whole metrics-meta body, 32 MiB cap | `metrics_meta.rs:706,757` |

`ravel-segment/src/sparse.rs:430` has no production caller. About 46
production call sites reach these decoders: 16 in ravel-query, 6 in
ravel-sql, 12 in ravel-catalog, 3 in ravel-server, 8 in ravel-maintain and 1
in ravel-ingest. About 37 of them are on query or catalog paths.

The write side has the same shape. The metrics flush calls
`SegmentWriter::write_histograms_with_exemplars` inline
(`crates/ravel-ingest/src/shard.rs:539`). That call does zstd
(`ravel-segment/src/writer.rs:1709`) and blake3 (`writer.rs:783`). The log
and span flushes do the same (`log_shard.rs:643-658`,
`span_shard.rs:287-291`). OTAP decode (`ravel-otap/src/stream.rs:226`,
reached from `services/ravel-server/src/otap_grpc.rs:219`), OTLP-HTTP gzip
(`otlp_http.rs:280`) and remote-write snappy (`remote_write.rs:117`) run in
their async handlers. Compaction decodes, merges and re-encodes inline
(`ravel-maintain/src/build.rs:326`, `:1094`).

The existing concurrency limits bound I/O, not CPU.
`buffer_unordered(promql_fetch_fanout)` (default 8,
`ravel-query/src/config.rs:17`) polls every future in one task, so a
query's decodes run one after another on one worker. `GetLimiter`
(`ravel-query/src/limiter.rs:29`) covers the GET only. Four wide scans on a
4-worker node can hold every worker in zstd for hundreds of milliseconds.

### Memory accounting around decode

`SegmentFetcher::reserve_fetch` reserves fetched bytes against
`ravel_memory::MemoryBudget` before the GET (`ravel-query/src/fetcher.rs:840`,
`:1175-1190`), with the same pattern in `log_fetcher.rs:777` and
`span_fetcher.rs:248`. A `Reservation` travels with its buffer across
threads (`crates/ravel-memory/src/lib.rs:8-11`). Decoded bytes are charged
after decode through DataFusion `try_grow` (`ravel-sql/src/scan.rs:627`,
`spans_scan.rs:782`, `logs_scan.rs:3712`). The PromQL path and the catalog
decoders charge no budget for decoded bytes. They are bounded by the static
caps above.

### Health shares the application runtime

`/healthz`, `/readyz`, `/-/healthy` and `/-/ready` are routes on one
`Router` (`services/ravel-server/src/health.rs:215-224`). That router is the
first merge into the main HTTP router (`services/ravel-server/src/lib.rs:2048`),
which also carries OTLP, SQL, PromQL and `/metrics`. `/healthz` returns
`"ok"` with no check (`health.rs:229`). `/readyz` does no I/O: it ANDs four
atomics (`health.rs:13-24`, `:194-200`). The mTLS listener serves no health
routes by design (`lib.rs:2049-2054`).

The operator renders both probes as HTTP GET on port 4318
(`services/ravel-operator/src/reconcile.rs:142`, `:701-731`). Liveness is
`/healthz` with period 10 s, timeout 2 s and failure threshold 3. Readiness
is `/readyz` with the same numbers. No startup probe is rendered. So a node
whose workers stay busy for more than 2 s on three probes in a row is
killed, its load moves to peers, and the pattern can repeat. The
ingest-router pod runs a separate binary (`services/ravel-ingest-router`,
`reconcile.rs:1505-1513`) that does no decode.

### What can be observed today

No tokio runtime metric is exported. There is no decode-time metric. The
closest figures are `ravel_query_decompressed_bytes_total` (bytes, not time)
and encode timing behind the `stage-timing` feature
(`crates/ravel-ingest/src/stage_timing.rs`). `docs/architecture.md` has no
rule on thread placement.

## Decision

1. **The placement rule.** A kernel wait (a file operation) goes to the
   tokio blocking pool, as the cache does today. Codec work (decompress,
   decode, encode, hash) on a unit at or above the gate's inline floor
   goes through a CPU gate. Neither runs on a runtime worker. The floor
   defaults to 256 KiB of uncompressed bytes (decision 4; the write gate's
   default is 1 MiB since the write inline floor amendment). The rule also
   covers PromQL evaluation, which is synchronous and never yields: an
   evaluation whose sample count, which the engine knows before it
   evaluates (`crates/ravel-query/src/engine.rs:781-788`), is at or above an
   evaluation floor goes through the read gate, and a smaller one runs
   inline. The evaluation floor defaults to 100,000 samples, is a gate
   setting like the byte floor, and is measured in task 11 rather than
   trusted. Decision 12 lists the CPU work the rule leaves on the
   workers. The rule goes into `docs/architecture.md`. (Narrowed by the
   inline open-decode amendment below: it names the codec decodes on the
   read path that still run on a worker whatever their size.)

2. **The CPU gate is a capped `spawn_blocking`.** A new workspace crate,
   `ravel-cpu-gate`, holds `CpuGate`: a `tokio::sync::Semaphore` with a fixed
   permit count, plus counters. `CpuGate::run(site, f).await` acquires an
   owned permit, then runs `f` under `spawn_blocking`. The permit moves into
   the closure and drops when `f` returns. So a dropped waiter can never free
   a permit while its thread still burns CPU. A `JoinError` maps to the
   caller's decode error, never a panic.

3. **Two gate instances.** The server builds a read gate for query, catalog
   and maintenance decode. It builds a separate write gate for flush encode
   and for ingest payload decode. A burst of wide scans then cannot delay
   the flushes that acknowledgements wait on. Default permits: read gate
   `max(1, cores - 1)`, write gate `max(1, cores / 2)`. (See the two-core
   read permits amendment below: the read gate's is 2 on a server with 2
   usable cores, otherwise `max(1, cores - 1)`.) Both are set with
   `--cpu-gate-read-permits` and `--cpu-gate-write-permits`.

4. **Offload the unit the caller awaits.** The gate wraps a whole section,
   a whole block with all its pages, or a whole part. It never wraps a
   single page, since 4096 dispatches per block cost more than they save.
   A unit whose uncompressed length is below the floor runs inline. The
   floor is a gate setting, 256 KiB by default (1 MiB on the write gate
   since the write inline floor amendment below), and tests set it to 0. An
   inline run still counts in `ravel_cpu_gate_inline_total{gate,site}`, not
   in `ravel_cpu_gate_jobs_total`, so a test can tell the two apart. The codec
   crates (`ravel-segment`, `ravel-logseg`, `ravel-rspan`,
   `ravel-catalog::snapshot_format`) stay synchronous and runtime-free. The
   gate is applied at the async caller. (Qualified by the #2669 amendment
   below: an ingest decompression whose format declares no uncompressed
   length it can trust is sized by an upper bound on that length. The
   non-framed OTAP payload amendment below records where an OTAP payload's
   size undercounts its decode. The parallel page encode amendment below
   lets a logs ingest flush at or above the floor run its column pages as
   separate gated jobs.)

5. **Cancellation.** A waiter dropped before it holds a permit never runs.
   A decode that has started runs to completion, because a `zstd::bulk`
   call cannot be interrupted. Its result is discarded and counted as
   abandoned. The wasted work is bounded by the permit count times the
   largest unit.

6. **Memory accounting does not move.** Permits count jobs, not bytes. The
   fetch `Reservation` moves into the closure with its buffer, so queued
   input stays charged. Decoded bytes are still charged after decode by
   `try_grow`. The catalog path holds as many fetched parts in flight as
   `.buffered(128)` holds today.

   Decoded output is a different matter. Today the decodes of one catalog
   stream or one PromQL query run one after another on one worker, and
   that serialization limits how many decoded outputs exist at once.
   Offloading removes that limit, and neither path charges its decoded
   bytes to any budget. So before the catalog and PromQL paths move (tasks
   6 and 7), their decoded output is charged to `MemoryBudget`: the
   uncompressed length is known from the descriptor before decode, so the
   caller reserves it and moves the `Reservation` into the gate closure.
   That is task 5 in the list below. (What is reserved, and when it
   shrinks, is refined by the decoded-output charge amendment below; what a
   declared length over the decoder's own ceiling costs, and what a refused
   reservation does, by the decode-refusal amendment; for a
   column-statistics load, by the column-statistics budget-skip amendment.)

7. **The logs and spans scans get a decode state.** Their decode runs
   inside `poll_next`, so a wrap in place is not possible. Each scan's state
   machine gains a state that holds the pending gate future for one block.
   `poll_next` returns `Pending` while the block decodes. (Given an opt-out
   flag by the scan-decode opt-out amendment below; the default is
   unchanged.)

8. **Liveness and readiness get their own listener on their own thread.**
   A new flag `--listen-health <addr>` binds a listener served by a
   `current_thread` runtime on a dedicated OS thread. It serves `/healthz`,
   `/readyz`, `/-/healthy` and `/-/ready`, and nothing else. The flag is
   unset by default, so no listener binds. That keeps every launcher that
   runs several servers in one network namespace working: the compose
   file, `scripts/demo.sh`, `scripts/dr/*.sh`, `scripts/chaos/*.sh` and the
   server integration tests. The operator passes
   `--listen-health 0.0.0.0:4316` when it renders probes on that port
   (decision 10). The same routes stay on the main HTTP router, so compose
   files, Grafana and existing docs keep working. The listener carries no
   tenant identity and serves no tenant route, so it takes no part in the
   loopback rule for `--dev-insecure-tenant-header`
   (`services/ravel-server/src/config.rs:403-406`).

9. **A runtime heartbeat keeps liveness honest.** A task on the main
   runtime stores the injected clock's time into an atomic once per second.
   The atomic is stamped with the current time at startup, before the health
   listener binds, so a fresh process reads an age near zero rather than the
   whole epoch.
   The dedicated listener reads its age. `/healthz` there returns 503 when
   the age exceeds 60 s, so a deadlocked main runtime is still restarted.
   `/readyz` there returns 503 when one of today's four flags says not
   ready, or when the heartbeat age exceeds 30 s. That threshold sits far
   above the longest unit of work left on the workers (decision 12), so a
   busy node stays in the Service and overload is handled by admission
   control, not by the probe, while a deadlocked runtime still leaves the
   Service. The cost is stated in Consequences: a deadlocked pod keeps
   receiving traffic for about 60 s instead of today's 30 s. Liveness uses
   the same heartbeat at 60 s, because only a stall far past any single unit
   of on-worker work means the runtime is stuck. PromQL evaluation, which is
   synchronous and never yields, runs on the read gate (task 7) so it
   cannot hold a worker for that long. Whether 30 s and 60 s are safe
   against what remains on the workers is measured, not assumed: the
   saturation bench (task 11) must show the heartbeat age under load staying
   below 10 s, a third of the readiness threshold, before the operator
   default flips (task 12). The
   main-router copies of `/healthz` and `/readyz` keep today's behavior.

10. **The operator probes the health port behind a CRD field.** A new
    field `spec.probes.dedicatedHealthPort` (bool) makes the operator pass
    `--listen-health 0.0.0.0:4316` and render both probes and a container
    port on 4316. It defaults to `false` in the release that adds the
    listener, and to `true` one release later. The release notes for the
    flip require a server image from the earlier release or newer. An older
    image rejects the unknown flag, so an early flip would restart-loop the
    pod. The ingest-router Deployment keeps its probes on 8080.

11. **Metrics show queueing.** Per gate (`gate="read"|"write"`):
    `ravel_cpu_gate_permits`, `ravel_cpu_gate_running`,
    `ravel_cpu_gate_queued`, the sum and count pairs
    `ravel_cpu_gate_wait_seconds_sum` / `ravel_cpu_gate_wait_seconds_count`
    and `ravel_cpu_gate_run_seconds_sum` / `ravel_cpu_gate_run_seconds_count`
    (the `_seconds_sum` / `_seconds_count` shape the server already uses), and
    `ravel_cpu_gate_abandoned_total`. Per call site:
    `ravel_cpu_gate_jobs_total{gate,site}` and
    `ravel_cpu_gate_inline_total{gate,site}` (decision 4), where `site` is a
    static string set at the call. The gate measures with an injected
    monotonic clock. (Extended by the handoff and post-return amendment
    below, which adds two per-site summaries.)
    From the stable tokio `RuntimeMetrics` set: `ravel_runtime_workers`,
    `ravel_runtime_alive_tasks`, `ravel_runtime_global_queue_depth` and, on
    64-bit targets, `ravel_runtime_worker_busy_seconds_total{worker}`.
    `ravel_health_heartbeat_age_seconds` comes from the health listener.
    (Corrected by the heartbeat age source amendment below: the value
    comes from the decision 9 runtime heartbeat, in every mode.)
    No metric needs `tokio_unstable`.

12. **What the gate does not cover.** DataFusion operator CPU (sort,
    aggregate, join) and tonic's own gzip codec still run on workers.
    PromQL evaluation over the evaluation floor does not: its evaluator
    functions are synchronous with no yield points
    (`crates/ravel-promql/src/aggregate.rs`, `binop.rs`), so one evaluation
    over up to 10,000,000 samples could hold a worker, and it runs on the
    read gate instead (decision 1). A small evaluation stays inline, so the
    cheapest queries never queue behind a large part decode. The isolated health listener is the
    backstop for what remains.
    A later ADR can move them if the busy metrics show they matter.
    (Extended by the inline open-decode amendment below, which lists the
    read-path codec decodes that also stay on the workers, and by the #2669
    amendment below, which lists the maintenance ones.)

```mermaid
flowchart LR
    subgraph health [health thread: current_thread runtime]
        H["/healthz on :4316"]
        RZ["/readyz on :4316: flags, heartbeat age over 30 s"]
        HB{heartbeat age}
        H -- "over 60 s" --> HB
        RZ --> HB
    end
    subgraph workers [main runtime workers]
        R[HTTP and gRPC handlers]
        F[fetch awaits, GET limiter]
        Q[DataFusion operators]
        T[heartbeat task, ticks every 1 s]
        FL[shard flush tasks]
    end
    subgraph gates [CPU gates: semaphore then spawn_blocking]
        GR["read gate: max 1, cores - 1, and 2 on 2 cores (two-core read permits amendment)"]
        GW[write gate: max 1, cores / 2]
    end
    subgraph blocking [tokio blocking pool threads]
        D[section, block and part decode, PromQL eval]
        E[flush encode, blake3, OTAP and OTLP decode]
        IO[disk cache get, insert, age sweep]
    end
    K[kubelet probes] --> H
    K --> RZ
    T -. stores clock time .-> HB
    R --> F --> GR --> D
    FL --> GW
    R --> GW --> E
    F --> IO
    D --> Q
```

## Rejected alternatives

- **Keep decode inline (status quo).** This is the restart cascade in the
  issue. Four 256 MiB part decodes on four workers stop every other task,
  including `/healthz`. Raising probe timeouts does not fix it, because a
  decode has no upper bound on the time it holds a worker.

- **Plain `spawn_blocking` with no cap.** It frees the workers but not the
  cores. The catalog resolve runs 128 fetches through `.buffered`, so up to
  128 CPU-bound threads could land on 4 cores. There is no queue to measure
  and no bound on wasted work after a cancel. The semaphore is what turns
  it into a decision.

- **`block_in_place`.** It panics on a `current_thread` runtime, which the
  cache placement tests and the default `#[tokio::test]` use. It also
  starts a replacement worker per call, so it has no cap either, and it
  gives no queue metric.

- **A dedicated fixed thread pool with a bounded channel.** It would add
  thread names and a hard queue length. The capped blocking pool already
  gives the same bound, and the semaphore wait is the queue. The pool would
  add thread lifecycle, shutdown and panic propagation code for Ravel to
  own. It stays the fallback if metrics show decode contending with disk
  I/O for blocking-pool threads.

- **A rayon pool.** rayon is only a dev dependency today, through criterion,
  so this adds a production dependency. Its global pool is shared with any
  library that uses it. `rayon::spawn` has no bound and no queue metric.
  Each decode is one bulk call, so work stealing buys nothing.

- **A second multi-thread tokio runtime for decode.** Decode has no await
  points, so a runtime adds a scheduler and nothing else. It still needs a
  cap on concurrent jobs, which is the semaphore again. Its own workers
  would starve its own tasks in the same way.

- **Byte-weighted permits.** A 1 GiB section needs more permits than a
  smaller cap holds, so it would wait forever. Byte accounting already
  belongs to `MemoryBudget` and `try_grow`. Mixing it into the gate gives
  two budgets that can disagree.

- **Readiness on the main runtime only.** A saturated node would drop out
  of the Service. When every replica saturates at once, the Service has no
  endpoints and clients get refused connections instead of slow answers.
  The dedicated listener keeps readiness answering while the workers are
  busy, and its heartbeat thresholds (30 s for readiness, 60 s for
  liveness) sit far above the longest on-worker unit, so a busy fleet stays
  in the Service while a stuck runtime still leaves it and is restarted.

- **A TCP socket probe.** The kernel completes the handshake from the
  listen backlog, so the probe passes even with a deadlocked runtime. It
  proves nothing about the process.

- **An exec probe or a sidecar.** An exec probe forks a process every
  period and needs a client binary in the image. A sidecar cannot see the
  runtime heartbeat. Both add moving parts for less information.

## Consequences

- A node under decode load keeps answering liveness and readiness. It is
  no longer restarted for being busy. A deadlocked main runtime leaves the
  Service about 30 s plus three probe periods after its last heartbeat,
  roughly 60 s, where today's main-router `/readyz` stops answering after
  about 30 s. It is restarted about 60 s plus three probe periods after its
  last heartbeat, roughly 90 s. That extra 30 s of traffic to a stuck pod
  is the price of keeping a merely busy node in the Service.
- A single query can now decode on more than one core, because its decodes
  no longer share one worker. The read gate caps the total across queries.
  Per-query latency on an idle node should drop, and CPU per node under
  load stays capped at the permit count plus the workers.
- Each offloaded unit pays one `spawn_blocking` dispatch and one semaphore
  acquire. The 256 KiB inline floor keeps that cost off small units (on
  the write gate the floor is 1 MiB; see the write inline floor amendment
  below).
- Runnable threads can reach the worker count plus both gates' permits,
  about 2.5 times the core count with the defaults. The OS time-slices
  them. Workers mostly wait on I/O once decode leaves them, so the health
  thread and the heartbeat still get scheduled.
- Peak decoded memory on the catalog and PromQL paths would rise without
  task 5, because offloading lets a query's decodes overlap. Task 5 lands
  first for that reason.
- A cancelled query can leave up to one running decode per permit it held.
  `ravel_cpu_gate_abandoned_total` shows how often that happens.
- For an operator:
  - With the CRD field on, the server listens on a new port, 4316, for
    health only. A network policy that restricts pod ports must allow the
    kubelet to reach it. Outside the operator nothing changes unless
    `--listen-health` is set.
  - `spec.probes.dedicatedHealthPort` controls where the operator probes.
    Leave it `false` until every server image in the cluster is from the
    release that adds the listener.
  - Two new flags size the gates. The defaults suit a node that only runs
    Ravel. Lower the read gate on a node shared with other CPU-heavy work.
  - New metrics: `ravel_cpu_gate_*`, `ravel_runtime_*` and
    `ravel_health_heartbeat_age_seconds`. A rising mean wait,
    `rate(ravel_cpu_gate_wait_seconds_sum[5m]) /
    rate(ravel_cpu_gate_wait_seconds_count[5m])`, with a full
    `ravel_cpu_gate_running`
    means the node is CPU-bound on decode and needs more replicas or
    permits.
- The placement tests in ravel-cache need their parking clock and watchdog
  from outside that crate. They move to a shared test-support crate, so the
  new tests do not become a third copy.

### Follow-up tasks, in order

Each is one change. Each acceptance test fails on the tree before the
change, shown by reverting the change under test.

1. **Shared test support.** Move `ParkOnFirstArmedCall` and
   `run_with_watchdog` from `crates/ravel-cache/src/test_support.rs` into a
   new dev-only crate, `ravel-test-support`. Acceptance: the ravel-cache
   placement tests pass unchanged through the new crate, and a grep finds
   one definition of each.
2. **Isolated health listener and heartbeat** (`ravel-server`). Adds
   `--listen-health` and the heartbeat task. Acceptance test
   `healthz_answers_while_every_worker_is_parked`: a 2-worker main runtime
   has both workers parked on a channel, `GET /healthz` on the health
   listener returns 200, and only then are the workers released. The
   discriminating mutation serves the health listener from a task on the
   main runtime instead of its own thread. Under it the request never
   completes and the watchdog panics. Second test
   `liveness_fails_after_heartbeat_stall`: with an injected clock and a
   parked main runtime, `/healthz` is 200 at 59 s of heartbeat age and 503
   at 61 s, and `/readyz` is 200 at 29 s and 503 at 31 s with all four flags
   saying ready. The mutation that drops the heartbeat check keeps both at
   200 and fails the test.
3. **Operator probe field** (`ravel-operator`). Adds
   `spec.probes.dedicatedHealthPort`. Acceptance test
   `probes_render_on_health_port_when_enabled`: with the field `true`, the
   rendered pod has the `--listen-health 0.0.0.0:4316` argument, both
   probes and a container port on 4316. With it `false`, the render equals
   today's, with 4318 probes and no new argument. The ingest-router render
   is unchanged.
4. **The gate crate, its metrics and runtime metrics**
   (`ravel-cpu-gate`, `ravel-server`). Acceptance tests:
   - `gate_job_does_not_block_a_concurrent_task`, on a `current_thread`
     runtime in the cache test shape.
   - `gate_caps_running_jobs`: `permits + 1` parked jobs give
     `running == permits` and `queued == 1`.
   - `dropped_waiter_keeps_its_permit_until_the_job_returns`: a dropped
     waiter leaves `running` unchanged, and a new job stays queued until
     release.
   - A render test pins every new metric name exactly once.
5. **Charge decoded output on the catalog and PromQL paths**
   (`ravel-catalog`, `ravel-query`). Before each decode the caller reserves
   the descriptor's uncompressed length against `MemoryBudget` (see the
   decoded-output charge amendment below for the chunked and shrink cases), and the
   `Reservation` travels with the decoded buffer. No placement changes yet.
   Acceptance test `catalog_part_decode_reserves_its_output`: with a budget
   smaller than one fixture part's uncompressed length, resolve fails with
   the typed budget error. With the reservation removed it succeeds and the
   test fails.
6. **Catalog resolve on the read gate** (`ravel-catalog`): `decode_part`,
   `decode_postings`, `decode_column_stats` and `metrics_meta` at the sites
   in the Context table. Acceptance test
   `catalog_resolve_decodes_through_the_read_gate`: with the inline floor
   set to 0, resolving a fixture snapshot moves
   `ravel_cpu_gate_jobs_total` for each catalog site by the exact expected
   count, and `ravel_cpu_gate_inline_total` stays at 0. With any one wrap
   removed, that site's count reads 0.
7. **Query fetchers and PromQL evaluation on the read gate**
   (`ravel-query`, `ravel-promql`): `decode_selected` and
   `decode_sparse_catalog` in `fetcher.rs`, the LogQL and span fetcher
   paths, and PromQL evaluation at or above the evaluation floor. Two
   open-time fetcher decodes, the exemplars read and RSEG page decodes
   stay inline (see the inline open-decode amendment below).
   Acceptance tests: the same floor-0 per-site counter test over a fixture
   RSEG, RLOG and RSPAN object, and
   `promql_evaluation_over_the_floor_runs_through_the_read_gate`, which
   evaluates one query just over the evaluation floor and one just under
   it and asserts exactly one gate job and one inline count.
8. **Logs and spans scan decode state** (`ravel-sql`). Adds the decode
   state to `LogScan` and the spans scan. Acceptance test
   `log_scan_yields_while_a_block_decodes`: with the gate job parked, a
   concurrent task on a `current_thread` runtime completes, and the scan's
   output is unchanged against the inline baseline on the same fixture.
9. **Write path on the write gate** (`ravel-ingest`, `ravel-server`):
   metrics, log and span flush encode, OTAP `decompress_capped`, OTLP-HTTP
   gzip and remote-write snappy. `decompress_gzip_capped_charged`
   (`services/ravel-server/src/otlp_http.rs:280`) is synchronous and takes
   an `Arc` budget, so it moves into a closure unchanged. Acceptance test
   `flush_encode_runs_through_the_write_gate`: with the floor at 0, a
   flush moves the write gate's per-site counter by exactly one, and an
   ingest acknowledgement still waits for the flush it depends on. Done in
   issue #2669; see the #2669 amendment below.
10. **Maintenance on the read gate** (`ravel-maintain`,
    `services/ravel-server/src/fold_on_demand.rs`): compaction decode and
    re-encode, fold, scrub and reachability reads. Acceptance test: the
    floor-0 per-site counter test over one compaction of a fixture tenant,
    with output bytes identical to the inline baseline. Done in issue #2669,
    except the scheduled catalog fold's own decodes; see the #2669
    amendment below.
11. **Documentation and a saturation bench.** Adds the placement rule to
    `docs/architecture.md`, the flags and metrics to the operations guide,
    and a `ravel-bench` scenario. The scenario runs one 256 MiB part decode
    per core while probing the health listener every 100 ms. It asserts
    that every probe answered and that the probe count is exactly the
    expected count. It also asserts that the maximum probe latency sits
    inside a band written on #1702 before the first run. A second scenario
    runs concurrent PromQL and SQL queries, one per core, and asserts that
    `ravel_health_heartbeat_age_seconds` stays below 10 s, a third of the
    30 s readiness threshold, as decision 9 requires.
    Both are advisory, like the other bench lanes.
12. **Flip the operator default** to `dedicatedHealthPort: true` one
    release after task 3 ships, and only once task 11's second scenario has
    run inside its 10 s bound; if it has not, the 30 s readiness threshold
    is revisited first, since it binds before the 60 s liveness one. Acceptance test: the default-render test
    from task 3 expects 4316 and the `--listen-health` argument, and the
    release notes carry the image requirement. (Shipped; see the
    operator-default-flip amendment below.)

## Amendment (2026-09-28): what the decoded-output charge reserves

<!-- amendment-applies: sections="Decision|Follow-up tasks, in order" pointer="decoded-output charge amendment" -->

Task 5 landed with three refinements to decision 6's "the caller reserves the
descriptor's uncompressed length". None changes where decode runs.

- **A chunked PromQL catalog is charged its inflated size.** A
  `SERIES_META_CHUNKS` section's footer length is its stored, compressed size,
  about a tenth of what its decode allocates on a sparse catalog. The charge
  sums each chunk frame's uncompressed length from the already-fetched and
  crc-verified `SERIES_IDX` directory, clamped per frame to the reader
  ceiling (retired by the decode-refusal amendment, which charges 0 for a
  frame over that ceiling), and falls back to the footer figure when that
  directory is absent, not among the fetched regions, compressed, fails its
  crc or does not parse.
- **The PromQL reservation shrinks after the matcher filter.** Once the filter
  has kept the entries a query needs, the reservation is replaced by one sized
  to those entries, reserving the smaller amount before releasing the larger
  and keeping the larger when the smaller is refused. The shrink never fails
  a read that has already decoded.
- **Header checks run before any reservation.** A snapshot part has its
  tenant and envelope version checked on the peeked header (its binding is
  the blake3 check over its bytes, which runs before either), and a
  column-statistics object its tenant, format version and part binding,
  before the body is reserved, so memory
  pressure never turns a tenant breach or a stale binding into a retryable
  refusal.

## Amendment (2026-09-28): the decode-refusal amendment

<!-- amendment-applies: sections="Decision" pointer="decode-refusal amendment" -->
<!-- amendment-supersedes: phrase="clamped per frame to the reader ceiling" pointer="decode-refusal amendment" -->

A review of task 5 (issue #2081) found the same fact read two ways at two
reservation sites. Both readings are settled here.

- **A declared length over the decoder's own ceiling is charged 0, not the
  ceiling.** A decoder refuses an oversized unit before it allocates anything,
  so the ceiling is a charge for memory nobody asks for. Charging it turns
  that refusal into a budget refusal on every budget with less than the
  ceiling free, which reports memory pressure where an oversized object was
  and takes the caller down a different path than the decoder's own refusal
  would: a snapshot part that should fall back to listing fails the query
  instead. Charging 0 leaves the outcome to the decoder. This covers the
  snapshot part, postings and column statistics reservations, the per-frame
  `SERIES_META_CHUNKS` charge, and the per-section catalog charge. One budget
  state still refuses a 0-byte charge: one a `reserve_unchecked` caller has
  pushed over its limit. At the catalog's snapshot part, postings and column
  statistics reservations, `Catalog::reserve_decoded` then evicts
  decoded-cache entries until the budget admits the charge, so the decoder
  still decides; only when the bytes over the limit are held outside those
  caches does the budget refusal stand (and then no pass runs: see the
  eviction-skip amendment below). In the query fetcher, the per-frame
  charges sum into one per-section reservation, which goes to the budget
  directly with no eviction pass, so there a 0-byte charge on an over-limit
  budget is refused outright.
- **A refused reservation fails the operation, on the resolve path and on the
  fold path alike.** (A column-statistics load is the exception: see the
  column-statistics budget-skip amendment below.) Both paths could instead
  degrade: the resolve by
  disabling pruning, the fold by rebuilding its postings from scratch. Both
  fallbacks cost MORE memory than the decode that was just refused -- an
  unpruned scan holds more than the postings that would have pruned it, and a
  rebuild fetches and decodes every segment's names instead of one postings
  object. Answering memory pressure by taking the more expensive path is the
  wrong direction, and a failed fold is retried by the next one. The
  exception is a previous postings object larger than the budget's whole
  limit (widened by the eviction-skip amendment below):
  `Catalog::reserve_decoded` skips the eviction pass for it, so it is
  refused on every tick and that tenant's fold stays failed where the old code
  rebuilt, and an operator sees the fold's typed budget error logged every
  tick. The shipped server cannot reach it today, since ravel-server never
  calls `Catalog::with_memory_budget` (retired: catalog decode charge amendment
  below; the server now calls it).

## Amendment (2026-09-28): where the heartbeat age comes from

<!-- amendment-supersedes: phrase="`ravel_health_heartbeat_age_seconds` comes from the health listener" pointer="heartbeat age source amendment" -->

Decision 11 said `ravel_health_heartbeat_age_seconds` is read from the health
listener. The listener exists only when `--listen-health` is set, and the
metric renders in every mode without it. The value comes from the decision 9
runtime heartbeat, which the server builds and beats on the main runtime in
every mode. `/metrics` reads its age at scrape time, and the health listener,
when configured, reads the same heartbeat for its `/healthz` and `/readyz`
verdicts, so the gauge and the probes never disagree about the age.

## Amendment (2026-09-30): the eviction pass is skipped whenever it cannot help

<!-- amendment-supersedes: phrase="caches does the budget refusal stand" pointer="eviction-skip amendment" -->
<!-- amendment-supersedes: phrase="exception is a previous postings object larger than the budget's whole" pointer="eviction-skip amendment" -->

The decode-refusal amendment has `Catalog::reserve_decoded` skip its eviction
pass only for an object larger than the budget's whole limit, and otherwise
evict decoded-cache entries until the charge fits. On a budget shared with
SQL, the fetchers and the live readers, a decode larger than everything the
decoded caches hold still ran the pass, evicted every tenant's cached parts
and postings, and was refused anyway.

`reserve_decoded` now skips the pass, and keeps its first refusal, for any
object no eviction could admit: one larger than the whole limit, or one that
would not fit even if the decoded caches gave back every byte they hold
(the budget's reserved bytes less the bytes the caches' entries carry, plus
the charge, exceed the limit). The caches track the bytes their entries'
reservations carry, so the test reads one figure per cache. An entry a live
resolve still holds counts in that figure, so it overstates what eviction
frees and the test errs toward running the pass. Otherwise the pass evicts
only until the charge fits, as before. For a previous postings object on the
fold path this is the same outcome the decode-refusal amendment describes for
an oversized object: refused on every tick while it holds, with the fold's
typed budget error logged. The shipped server still never calls
`Catalog::with_memory_budget`, so no deployment reaches this path yet.
(Retired by the catalog decode charge amendment below.)

## Amendment (2026-10-10): the inline open-decode amendment

<!-- amendment-applies: sections="Decision|Follow-up tasks, in order" pointer="inline open-decode amendment" -->

Issue #2695 put the server's query engine, its SQL `samples` fetcher, the
distributed fragment worker's fetcher and the cache warmup's fetchers on the
read gate. Decision 1 says codec work at or above the floor never runs on a
runtime worker, and decision 12 lists only DataFusion operators and tonic's
gzip as what the gate leaves there. The read-path decodes below are further
exceptions: they run inline on the awaiting task whatever their size and
whatever gate the fetcher carries.

- **RLOG plan-phase directories.**
  `BlockRangeFetcher::fetch_plan_directories` decodes STREAM_DIR, FIELD_DIR,
  SKIP_IDX and PAGE_DIR in one `RlogReader::decode_directories` call. The
  block-range fetcher's other directory section decodes run as `log_section`
  jobs; this one does not.
- **RSPAN open.** `SpanSegmentFetcher::plan_candidates` opens each object
  with `RspanReader::new`, which decodes the footer, SKIP_IDX and BLOOM in
  one call. No caller submits `span_section` jobs.
- **Exemplars.** `read_segment_exemplars` in
  `services/ravel-server/src/exemplars.rs` fetches a whole RSEG object and
  decodes it on the request task with no gate: `open_from_full` (line 673),
  `decode_catalog_v5` (line 706) and `decode_exemplars_section` (line 730).
  Gating it is tracked separately, as issue #2768.

Decision 4 does not stand in the way of either of the first two: a gate job
may wrap a whole section or a whole part, and decision 11 leaves the site
label to the call. Each decodes several sections in one codec call, so
running it as per-section `log_section` or `span_section` jobs needs a codec
API in `ravel-logseg` or `ravel-rspan` that decodes one section at a time,
and running it as one job needs a gate wrap and site label that issue #2695
did not take on. Both are left to a follow-up.

RSEG page decodes stay inline as before, as `QueryEngine::with_read_gate`
documents. The alert evaluator's alert-state fold, which decodes each alert
commit's RLOG object with `RlogReader::new` and `scan` in
`services/ravel-server/src/alerting.rs`, runs inline too; it reads through
the store directly, not through a fetcher.

## Amendment (2026-10-10): the write path and maintenance on the gates (issue #2669)

<!-- amendment-applies: sections="Decision|Follow-up tasks, in order" pointer="#2669 amendment" -->

Issue #2669 landed follow-up tasks 9 and 10.

### Task 9: the write path on the write gate

Six units run on the write gate, each
under its own site label, and `ravel-server` attaches its write gate to every
production instance of each:

- `metrics_flush`, `log_flush`, `span_flush`: one shard flush's encode, sized
  by the flushed buffer's estimated bytes. The job builds the object and, for
  RLOG and RSPAN, its blake3 content hash; RSEG's writer computes that hash
  itself. The data object PUT and the commit publish stay on the flush task.
  The three routers take the gate through `with_write_gate`.
- `otap_decode`: one OTAP payload's zstd decompression, in
  `StreamState::decode_gated`. The IPC decode after it stays on the stream's
  task, which feeds the stateful decoders in payload order.
- `otlp_http_gzip`: one OTLP-HTTP gzip body's inflate.
- `remote_write_snappy`: one Remote Write body's snappy inflate and protobuf
  decode, as one job, since `ravel-remote-write` does both in one call.

Decision 4 sizes a unit by its uncompressed length. Each decompression is
sized by that length where its format lets the server know it before
inflating, and by an upper bound on it where the format does not, never above
its path's decompression cap. A unit under the floor by that measure inflates
to no more than the floor.

- `remote_write_snappy`: the inflated length the snappy header declares,
  capped at 64 MiB. The decoder writes into a buffer of exactly that length
  and rejects a body that does not fill it, so the figure is exact for any
  body that decodes, and a header over the cap is rejected before anything is
  inflated. The format bounds the declared length too: its densest element, a
  3-byte copy, emits 64 bytes, so a valid body inflates to at most about 21.3
  times its compressed length.
- `otlp_http_gzip`: the compressed length times 1032, deflate's maximum
  expansion as zlib's technical notes give it, capped at 64 MiB. Gzip records
  a member's inflated length, modulo 2^32, only in the trailer after that
  member's deflate data, so there is nothing to trust beforehand. This is a
  write gate site, so at its default 1 MiB floor a body of 1016 compressed
  bytes or fewer runs inline (see the write inline floor amendment below).
  Before that amendment the floor was 256 KiB and the boundary 254 bytes.
- `otap_decode`: the sum of the content sizes the payload's zstd frames
  declare, when every frame declares one; the decompression stops one byte
  past that total, so a frame that understates its size cannot inflate past
  it. Otherwise the compressed length times 32768, zstd's maximum expansion
  (a 4-byte RLE block decodes to a whole 128 KiB block). The cap is 16 MiB by
  default. A payload with no zstd frame is sized differently; see the
  non-framed OTAP payload amendment below.

Decision 6 holds at each site. A job owns the byte charge its output needs and
returns it with that output, so a charge is held while the job waits for a
permit and, if the waiter is dropped, until the job returns, or at once if it
never started:

- A flush's ADR-0069 buffer charges move into the encode job with the buffer
  and come back with the object. The flush task holds them until its terminal
  outcome, after the commit publish, as before.
- The gzip job takes each inflated chunk's charge as it produces the chunk,
  and returns the charges with the chunks. The handler holds them through
  protobuf decode, as before. Nothing is charged while the job waits.
- The snappy inflate's charge, the declared inflated length, is taken before
  submission and moves into the job, which returns it with the decoded
  request. The handler holds it through normalization, as before.
- The OTAP path charges no bytes for a payload's decompression, before this
  change or after it. The batch's in-flight ingest permit is held across the
  decode.

A gate result error fails the unit as a server fault, not as bad input:

- A flush answers its strict waiters with the retryable `ShardUnavailable`
  (503), the answer an encode panic gave before the encode moved onto the
  gate, when the panic took the shard actor down. The actor now survives. The
  flush makes no store call, is logged at ERROR, and counts in no
  `ravel_ingest_abandoned_*` counter. Buffered rows it held are lost, as they
  were when the actor died.
- An HTTP request answers 500 for a panicked job and 503 for a cancelled one.
- An OTAP batch is nacked INTERNAL for a panicked job and UNAVAILABLE for a
  cancelled one, and the stream ends, as it does for a corrupted decoder. The
  batch's earlier payloads have already fed their decoders and any schema or
  dictionary messages in the failed payload never reach its decoder, so the
  stream's decode state no longer matches what the client sent; a resend has
  to start a fresh stream.

A flush's wait for its encode on the write gate is bounded by the flush's
lifetime, re-derived when the shard permit is granted, as its store calls are.
A flush whose lifetime elapses before the encode returns is abandoned with the
retryable `Abandoned` and counted in
`ravel_ingest_abandoned_queue_deadline_total`; an encode that had not started
never runs.

No write-gate job submits another one. A flush encode, a decompression and a
Remote Write decode are each a synchronous codec call with no gate in reach.

### Task 10: maintenance on the read gate

`ravel-maintain` takes the read gate through `CompactorConfig::read_gate`,
`SnapshotReachability::with_read_gate` and `scrub_one_object_on_gate`;
`ravel-server` installs its read gate on the maintenance supervisor's
compactor config (every compactor config it derives is a clone of it), on
the scrub loop, and on both on-demand fold route states. These units run on
it:

- `compaction`, RSEG: each input's catalog decode, with its range planning
  and its exemplar decode, as one job sized by the section bytes it decodes;
  each output series' decode, merge and re-encode, sized by the series' input
  page bytes; and each output part's encode, sized by the part's stored-size
  estimate.
- `compaction`, RLOG: each part's encode, both the stored-target probe's and
  the closing one, sized by the part's stored-size estimate, and the part's
  footer read-back with its content hash, sized by the object. (An encode
  or read-back that a scatter route unit runs on its idle cores is not a
  gate job: see the idle-tier amendment below. Nor is any encode or
  read-back of a scatter route unit on ADR-3853's low-priority pool: see
  the low-priority pool amendment below.)
- `compaction`, RSPAN: each block's decode, sized by its raw bytes, and each
  part's encode with its footer read-back and content hash, sized by the
  part's record estimate.
- `reachability`: the snapshot HEAD's decode, and each snapshot part's hash
  check and decode, for retention, the sweep and the maintenance scan.
- `scrub`: the content tier's full-object blake3.
- `fold`: the on-demand fold route's snapshot part decodes, which classify
  the outcome by comparing the old and new snapshots' entries.

The erasure rewrite and the format migration share the compaction code, so
their units run on the gate under `compaction` too.

These maintenance decodes still run on the awaiting task:

- The scheduled and on-demand catalog fold's own decodes and encodes, which
  `Catalog::fold` performs inside `ravel-catalog` without consulting the
  catalog's read gate. Gating them is a change to that crate.
- RLOG compaction's block decode. Its decoded view borrows the input's range
  reader, and `ravel-logseg` exposes no decode that returns an owned block.
- RLOG and RSPAN compaction's input directory decodes, and the RSEG footer
  probes.
- Scrub's footer reads, its postings decode, and its segment-name fetch.
- The on-demand fold route's HEAD decodes.

No gated maintenance unit carries a byte charge, before this change or after
it: `MemoryBudget` is not used in `ravel-maintain`, the merge memory tracker
counts without refusing, and RLOG's merge cursor budget charges the block
decode, which stays inline. Each job owns the fetched bytes it reads and
returns its output, so its input stays resident until it returns, as it did
inline. A read-gate job here is a synchronous codec call with no gate in
reach, so none waits on another job.

## Amendment (2026-10-11): the handoff and post-return amendment (issue #2880)

<!-- amendment-applies: sections="Decision" pointer="handoff and post-return amendment" -->

Decision 11 gives each gate a permit wait and a run time, per gate only. A
gated job also spends time in two windows that neither counts: the handoff,
between the end of the permit wait and the start of the run, which is the trip
from `spawn_blocking` onto a blocking thread; and the post-return, after the
end of the run, which is the trip from the job's return back to the task
awaiting it. Two regressions, #2795 (logs block decode on the read gate) and
#2818 (ingest decode on the write gate), raised the question of how large
these windows are. The fresh-box microbench posted on #2795 and #2818 on
2026-10-11 (comment 6111242515 on #2795) put each at about 8 to 11 us at p50
on an idle runtime, and #2818's microbench put the whole per-job dispatch
round trip at about 20 us: the ingest cost lies in the work done on the gate
thread, not in the handoff. These counters let production confirm that under
load, where the windows have not been measured.

Two summaries with no quantiles, rendered as `_sum` / `_count` pairs like the
wait and run families, carrying `{mode, gate, site}`, one sample for every
site in the gate's closed set:

- `ravel_cpu_gate_handoff_seconds{gate,site}`: from the clock reading taken
  after the permit is acquired and immediately before the job is handed to
  `spawn_blocking`, to the job closure's first clock reading on the blocking
  thread, before the job's own code runs. That second reading is also the
  start of the run time, so the two do not overlap. Permit wait is excluded.
- `ravel_cpu_gate_return_seconds{gate,site}`: from the clock reading taken on
  the blocking thread right after the job's code returns, which is also the
  end of the run time, to the clock reading the awaiting task takes right
  after `handle.await` resumes. It includes dropping the job's guard on the
  blocking thread, which releases the permit and wakes the next waiter. A
  caller's work after `run` returns, such as freeing or using the returned
  value, is not in it.

Both read the gate's injected monotonic clock. What each excludes:

- A job below the inline floor records neither; it has no handoff.
- A job that started records its handoff whatever happens next, including a
  panic and a waiter dropped while it ran.
- A job that panicked, or whose waiter was gone when it returned, records no
  post-return: no caller resumed with its output. A job cancelled before it
  started records neither.

The counters are per-site atomics in the gate, beside the job and inline
counts: no lock and no extra allocation per job.

## Amendment (2026-10-12): the scan-decode opt-out amendment (issue #2795)

<!-- amendment-applies: sections="Decision" pointer="scan-decode opt-out amendment" -->

Decision 7 puts the SQL `logs` and `spans` scans' block decode on the read
gate, which follow-up task 8 implemented. Issue #2795 is a +14% hot regression
on ClickBench logs aggregates that the task 8 change introduced, and it holds
the v0.24 release. To let one binary serve both arms of a paired-box A/B,
`ravel-server` gains `--sql-scan-decode-inline` (env
`RAVEL_SQL_SCAN_DECODE_INLINE`). When set, the server attaches no read gate to
the SQL logs and spans fetchers, so those two scans decode each block on the
tokio worker polling them, as before task 8. Every read gate site those two
fetchers use, `log_block`, `log_postings`, `log_section` and `span_block`,
then counts nothing for SQL statements: the postings and section reads of
the logs scan leave the gate with its block decode. The catalog, PromQL,
maintenance and SQL `samples` gate sites keep the gate.

The default is unchanged: with the flag unset, decision 7 stands as written.
The flag exists to measure the gate's cost against its liveness benefit.
Setting it gives up the isolation decision 7 gives scans: a scan over a large
part holds a worker for the length of each block's decompress.

## Amendment (2026-10-18): the operator-default-flip amendment (issue #2671)

<!-- amendment-applies: sections="Follow-up tasks, in order" pointer="operator-default-flip amendment" -->

Task 12's two preconditions are met, and the CRD now defaults
`spec.probes.dedicatedHealthPort` to `true`:

- One release after task 3: task 3 shipped in v0.19.0, together with the
  `--listen-health` flag the field renders.
- Task 11's second scenario ran on Linux inside its 10 s bound, with a
  maximum heartbeat age of 1.0 s across three runs (issue #2671, comment
  6252379466).

Supporting evidence, not a precondition: a paired ClickBench run (issue
#2980, comment 6253040379) compared `--sql-scan-decode-inline` (the
scan-decode opt-out amendment above) on and off, with the health listener on
in both arms. It shows the listener's isolation: with inline decode on, the
listener's `/healthz` p99 moved by under 4 ms while the main router's p99
rose, by about 3.4x in the benchmark phase and about 9x to 11x in the
concurrent phases.

The same run is the evidence that inline decode gains nothing on the current
build: the hot-run sum differed between the two arms by a factor of 1.009 and
the read-gate statement set by 1.083. That flag stays opt-in; this amendment
changes only the operator's probe default, not decision 7.

The default is a CRD schema default, which the API server stores on every
create and update. The v0.19.0 CRD defaulted the field to `false`, so a
RavelCluster written since then keeps `false` until its owner sets `true` or
removes the field; only a new cluster, or one never written since the v0.19.0
CRD (rare, since the operator's own status updates are writes), takes the new
default.

## Amendment (2026-10-19): the write inline floor amendment (issue #2818)

<!-- amendment-applies: sections="Decision|Consequences" pointer="write inline floor amendment" -->

Decision 4's byte floor now differs per gate. The write gate's default is
1 MiB of input bytes (`DEFAULT_WRITE_INLINE_FLOOR_BYTES` in
`ravel-cpu-gate`), so a flush encode or an ingest payload decode under 1 MiB
runs inline on the async worker that reaches it. The read gate keeps 256 KiB
(`DEFAULT_INLINE_FLOOR_BYTES`, which `CpuGateConfig::with_permits` still
sets), and the 100,000-sample evaluation floor is unchanged.
`--cpu-gate-write-inline-floor-bytes` moves the write floor; the read floor
has no flag.

The evidence is a pre-registered trial on a fresh c6a.4xlarge (issue #2818,
comment 6261117172), in two parts.

- The `ingest_write_gate_overhead` table pass, with no query load: 64 KiB
  snappy Remote Write at 16 clients reached 0.879 of ungated throughput at
  the 256 KiB floor and 1.001 at 1 MiB, and the median metrics flush input
  was 382,987 B, above 256 KiB and under 1 MiB, so every flush and decode of
  that body now runs inline.
- The `ingest_query_latency_trial` runs, with queries under a fixed ingest
  load: at 16 clients, query p99 at the 1 MiB floor stayed within 10% of the
  256 KiB floor in both runs, PromQL at x1.007 and x1.006 and SQL at x1.050
  and x1.044; at one client every arm was within 4%. The 1 MiB floor lands
  where the ungated arm does, so it gives back the roughly 5% of SQL p99 and
  p50 that the 256 KiB gate bought at 16 clients.

The table pass also ran an arm that computed the metrics flush's CRC32C
upload checksum inside the encode job at the 256 KiB floor. It reached 0.873
of ungated throughput against that floor's 0.879, no gain, and the S3 store
recomputes CRC32C inside its put anyway. The setting and its code were
removed rather than kept as a flag.

Liveness is not this floor's job. Decision 8's health listener is the
isolated probe target, and #2980 measured it unmoved under load on the main
runtime. The main router's `/healthz` shares the workers with ingest and
query, more so now that decodes and flushes under 1 MiB run there; a
cluster whose probes still point at it (`dedicatedHealthPort: false`, the
value every RavelCluster written since v0.19.0 holds unless changed) should
move them to the health listener. The trial measured neither probe.

## Amendment (2026-10-21): the non-framed OTAP payload amendment (issue #1905)

<!-- amendment-applies: sections="Decision" pointer="non-framed OTAP payload amendment" -->

The `otap_decode` sizing in the #2669 amendment's task 9 assumed every OTAP payload is a zstd frame.
The collector's `otelarrow` exporter sends Arrow IPC with no outer frame, and
`ravel-otap` now accepts it: a payload is a zstd frame only when its first four
bytes are the zstd magic, and any other payload is Arrow IPC as-is.

- `otap_decode` for a zstd frame is sized exactly as task 9 states.
- `otap_decode` for a payload with no zstd frame is sized by the payload's
  length, capped at the same 16 MiB default. The job copies the payload into
  the aligned buffer the IPC decoder reads and refuses one longer than the
  cap, so that length is exact for the job's output.

Decision 4 sizes a unit by its uncompressed length, and for an IPC
body-compressed payload (the exporter's default `payload_compression: zstd`)
the gate's size undercounts the decode's CPU work. The job's output is the
compressed IPC bytes; arrow's reader decompresses the buffers inside them
during the IPC decode, which runs on the stream's task, not on the gate, as
task 9 already places it. That decompression is bounded in bytes, not moved
onto the gate: before the IPC decoder runs, the stream refuses a payload
whose IPC body compression uses any codec other than ZSTD, reads each ZSTD
buffer's declared uncompressed length from the IPC body, and refuses a payload
whose decoded buffers total more than the same per-payload cap. For ZSTD,
arrow's reader rejects a buffer that does not decompress to exactly its
declared length; its LZ4_FRAME reader does not, which is why that codec is
refused rather than sized. So at most the cap, 16 MiB by default, of IPC body
decompression per payload runs on the stream's task outside the gate.

## Amendment (2026-10-26): the column-statistics budget-skip amendment (issue #3244)

<!-- amendment-applies: sections="Decision|Amendment (2026-09-28): the decode-refusal amendment" pointer="column-statistics budget-skip amendment" -->

The decode-refusal amendment's "a refused reservation fails the operation"
no longer covers a column-statistics load. When the budget refuses a
column-statistics reservation, the load releases every reservation it took
for that part, leaves the part uncovered, and the query scans it. The skip is
counted in `Catalog::column_stats_budget_skips`
(`ravel_catalog_column_stats_budget_skips_total`) and logged at debug level;
it is not a refused decode, so it moves neither
`column_stats_decode_refusals` nor that object's warn-once latch.

The decode-refusal amendment's reason does not hold here. The statistics are
an optional artifact: a part with none is answered by scanning its data,
which is exact, so the skip changes cost and never a result. The fallback is
also not the more expensive path in the sense that amendment rejects: the
scan reads the data through the query fetcher, whose own decode reservations
are charged to the process budget and refuse on their own terms, while the
statistics charge the scan replaces is gone. A part or postings refusal, and
a fold's, still fails the operation as that amendment states.

Decision 6's rule is unchanged: the statistics decode still reserves before
it decodes, its header checks still run before any reservation, and a body
declared over the decoder's ceiling is still charged 0 and refused by the
decoder.

## Amendment (2026-10-26): the catalog decode charge amendment (issue #3244)

<!-- amendment-supersedes: phrase="The shipped server cannot reach it today" pointer="catalog decode charge amendment" -->
<!-- amendment-supersedes: phrase="no deployment reaches this path yet" pointer="catalog decode charge amendment" -->

The decode-refusal and eviction-skip amendments each closed by saying the
shipped server could not reach the path they describe, because ravel-server
never called `Catalog::with_memory_budget`. It now does: `crate::start`
builds the catalog with `.with_memory_budget(process_memory_budget.clone())`
beside `.with_read_gate`, on the same budget the query engine and the SQL
executor hold (ADR-1170, catalog decodes are charged to the shared budget).
Where that budget is finite, a part or postings decode it refuses fails the
resolve with the typed error after the eviction pass those amendments
describe, and a fold tick whose previous-postings decode it refuses fails
with the typed error logged and is retried by the next tick. Decision 6 and
both amendments' rules are unchanged; only the two sentences saying no
deployment reaches them are retired.

## Amendment (2026-10-27): the decoded-cache byte bound amendment (issue #3244)

<!-- amendment-applies: none reason="adds a byte bound on the decoded-output caches beside decision 6's eviction pass; decision 6 and the earlier amendments stand as written and no earlier wording is retired" -->

Without a byte bound, the decoded snapshot-part cache and the decoded
name-postings cache are bounded per tenant by entry count only, and the
number of tenants they hold entries for is not bounded. Once the catalog
shares the process budget with SQL, cached decodes from many tenants can
hold a large share of it: SQL's reservations cannot
make these caches give memory back (see the pressure-evictor amendment
below), and decision 6's eviction pass runs only
for a refused catalog decode, and is skipped when the bytes are held outside
the caches.

The catalog therefore takes an optional byte bound,
`CatalogConfig::decoded_cache_max_bytes` (also settable with
`Catalog::with_decoded_cache_max_bytes`). It is unset by default, and with it
unset the caches behave as before. When set, it is one figure for the two
caches combined, across every tenant:

- It counts the reservation bytes the cached entries hold, not the size of
  the raw objects they were decoded from. After each insert into either
  cache, entries of either cache are evicted least-recently-used across
  every tenant until the two caches together hold at most the bound.
- It caps what the caches hold, not what is charged to the budget. An
  evicted value that a live resolve still holds stays charged until that
  resolve drops it.
- The two caches' held bytes are read under separate locks, so concurrent
  inserts can leave the caches briefly above the bound. They hold at most
  the bound once an insert's eviction completes, absent concurrent inserts.
- An entry whose own reservation is larger than the bound is not cached and
  evicts nothing; the resolve that decoded it still uses it, and it is
  decoded again on every resolve that needs it. With a bound below the
  decoders' 256 MiB part ceiling (`DEFAULT_MAX_SNAPSHOT_PART_BYTES`), the
  largest parts can fall in that case.
- Evictions made by the bound are counted in
  `Catalog::decoded_cache_byte_bound_evictions`, apart from decision 6's
  memory-pressure pass (`Catalog::decoded_cache_memory_evictions`, which
  also counts the process pressure evictor's drops; see the
  pressure-evictor amendment below). An
  entry refused for being larger than the bound is counted in neither, but
  in `Catalog::decoded_cache_byte_bound_refusals`, so a cache that refuses
  every insert can be told apart from one that is cold.

## Amendment (2026-10-30): the parallel page encode amendment (ADR-3492)

<!-- amendment-applies: sections="Decision" pointer="parallel page encode amendment" -->

Decision 4 has the gate wrap a whole block with all its pages, never a single
page, and applies the inline floor to each unit. ADR-3492 decision 7 narrows
both rules for one caller, the logs ingest flush:

- The floor applies to the flush as a whole. A flush below the write gate's
  floor stays one inline job, as before.
- A flush at or above the floor splits a block's column pages into page
  jobs. The flush's thread seals page jobs under the permit its own job
  already holds, and page tasks on the blocking pool seal the rest, each
  under one write-gate permit of its own, whatever the job's size. A page
  task takes a job only once its permit is held (`CpuGate::run_claimed`) and
  releases the permit unused if the flush's thread has sealed every job
  first. Every page job is sealed under a held permit, so the gate still
  bounds total encode concurrency.
- The object's bytes equal a serial encode because each column's pages keep
  their order within the column and the row-group dictionary decision is
  made once per column, after the pages are sealed. Which thread sealed a
  page job, and in what order the jobs finished, does not reach the object.

The dispatch-cost argument behind "never a single page" is about 4096 pages
per block on the read path. A logs flush block has one page per column, tens
rather than thousands, and the measured reason to split it is the ack
latency of a flush holding 7.5k lines (ADR-3492, "What strict acks can
reach"). Every other caller keeps decision 4 as written.

## Amendment (2026-11-10, issue #4066): the pressure-evictor amendment

<!-- amendment-applies: sections="Amendment (2026-10-27): the decoded-cache byte bound amendment (issue #3244)" pointer="pressure-evictor amendment" -->
<!-- amendment-supersedes: phrase="SQL's reservations cannot" pointer="pressure-evictor amendment" -->

The decoded-cache byte bound amendment says SQL's reservations cannot make
the catalog's decoded caches give memory back, and that decision 6's
eviction pass runs only for a refused catalog decode. It names
`Catalog::decoded_cache_memory_evictions` as that pass's counter. Since
issue #4015 neither holds wherever the process budget has a pressure
evictor registered: whenever the budget is bounded, and under an unlimited
budget whenever the decoded column-block cache is on (ADR-3326, the
pressure-evictor amendment of 2026-11-09).

There, a reservation the budget refuses, from any consumer (a SQL scan, a
fetcher, a live reader or a catalog decode) and for either exhaustion
cause, first asks the decoded column-block cache and then the catalog's
decoded part and postings caches (`Catalog::evict_decoded_for_pressure`)
to give memory back, and the budget then retries it.
`Catalog::decoded_cache_memory_evictions` counts the entries that evictor
drops as well as those decision 6's own pass drops. The evictor takes only
entries no reader holds.

Decision 6 itself is unchanged: a refused catalog decode still runs the
catalog's own eviction pass and retry under the rules the earlier
amendments give. The byte bound and its two counters are unchanged.
ADR-1170's pressure-evictor counter amendment (2026-11-10, issue #4015)
gives the counter rules in full and names the tests that pin them.

## Amendment (2026-12-14): the idle-tier amendment, compaction encodes on idle low-priority cores leave the read gate (issue #3853)

<!-- amendment-applies: sections="Amendment (2026-10-10): the write path and maintenance on the gates (issue #2669)" pointer="idle-tier amendment" -->

Task 10 of the #2669 amendment runs each RLOG part's encode, and its footer
read-back with its content hash, on the read gate at the `compaction` site.
ADR-3853's idle cores amendment gives a unit the scatter route builds a
second tier of CPU permits (`CompactorConfig::rlog_unit_cpu_idle_cores`,
`--maintain-unit-cpu-idle-cores`, off by default). A step that holds one of
those idle permits runs on the maintenance CPU pool, whose threads set
themselves to nice 19 on Linux.

**Decision.** A part encode or read-back that holds an idle permit is not a
read gate job. It runs on the maintenance CPU pool, asks the gate for no
permit, and is counted at the `compaction` site neither as a job nor as an
inline run. The gate's inline floor is not consulted for it. An encode or
read-back that holds one of the unit's share permits is a gate job exactly
as Task 10 says, and so is every one with the setting off, of a unit with
no CPU budget, and of the two-level merge. (Except a unit on ADR-3853's
low-priority pool, which has no CPU budget and no gate job: see the
low-priority pool amendment below.)

**Why.** Queries and maintenance share the read gate's permits. A gate job
runs on tokio's blocking pool at the priority of every other blocking
thread. A thread at nice 19 is meant to get little of a core that threads
at the default priority also want (the scheduler's behaviour, which no
test here measures), so a job there can take far longer than its work
while ingest and queries keep the machine busy. Holding a gate permit
through that time would keep the permit from a query for as long. Off the
gate, the job holds only its idle permit, which no query takes.

**What still bounds these jobs.** The process's bound on idle permits: one
is handed out only while the permits held under every budgeted unit, of
either tier, are fewer than the usable cores (ADR-3853, idle cores
amendment, I2). The pool's
threads are its own, neither tokio workers nor blocking threads, so a job
there takes no thread the gates' jobs or the runtime use. No gated
maintenance unit carries a byte charge (Task 10), so leaving the gate drops
no memory accounting.

**Tests.** In `crates/ravel-maintain/src/rlog/scatter_build.rs`,
`an_encode_under_an_idle_permit_is_no_read_gate_job` builds a unit with five
range workers under a share of 2 on 5 usable cores and holds five encodes
inside their bodies. The gate's running count, read as each step enters,
peaks at exactly 2 while 5 steps run, and the `compaction` site's jobs plus
the encodes and read-backs that ran under idle permits are two per part,
with no inline run. With no idle tier every encode and read-back is a gate
job, which `the_read_gate_runs_no_more_of_a_units_encodes_than_its_budget`
pins as before.

## Amendment (2026-12-19): the low-priority pool amendment, a compaction unit on the low-priority pool asks the read gate for nothing (issue #3853)

<!-- amendment-applies: sections="Amendment (2026-10-10): the write path and maintenance on the gates (issue #2669)|Amendment (2026-12-14): the idle-tier amendment, compaction encodes on idle low-priority cores leave the read gate (issue #3853)" pointer="low-priority pool amendment" -->

The idle-tier amendment takes a part encode or read-back off the read gate
when it holds an idle permit, and leaves every other one a gate job.
ADR-3853's low-priority amendment adds a setting
(`CompactorConfig::rlog_unit_cpu_low_priority`,
`--maintain-unit-cpu-low-priority`, off by default; on by default in
`ravel-server` since ADR-3853's selected default amendment) under which a scatter
route unit held on the CPU share runs every CPU-bound step on the
maintenance CPU pool, with no unit CPU budget.

**Decision.** No part encode or read-back of such a unit is a read gate
job. Each runs on the maintenance CPU pool under one of the unit's permits,
asks the gate for no permit, and is counted at the `compaction` site neither
as a job nor as an inline run. The gate's inline floor is not consulted.
With the setting off, for a unit that amendment leaves out, and for a unit
whose pool has no low-priority thread, every encode and read-back is a gate
job as Task 10 and the idle-tier amendment say.

**Why.** The idle-tier amendment's reason, for every step and not only the
ones above the share: a job on a nice 19 thread can take far longer than its
work while ingest and queries keep the machine busy, and a gate permit held
through that time is kept from a query.

**What still bounds these jobs.** The unit's permits, as many as there are
usable cores, and the pool's threads, the same number for the whole process
(ADR-3853, low-priority amendment, L4). No gated maintenance unit carries a
byte charge (Task 10), so leaving the gate drops no memory accounting.

**Tests.** In `crates/ravel-maintain/src/rlog/scatter_build.rs`,
`a_low_priority_build_asks_the_read_gate_for_nothing`: the `compaction`
site counts 0 jobs and 0 inline runs for a low-priority build and two jobs
per part for the same build with no budget.

## Amendment (2027-01-01): the two-core read permits amendment, a 2-core server defaults to two read permits

<!-- amendment-applies: sections="Decision" pointer="two-core read permits amendment" -->
<!-- amendment-supersedes: phrase="read gate `max(1, cores - 1)`" pointer="two-core read permits amendment" -->
<!-- amendment-supersedes: phrase="read gate: max 1, cores - 1" pointer="two-core read permits amendment" -->

**Decision.** The read gate's default is 2 on a server with 2 usable cores,
otherwise `max(1, cores - 1)` (issue #5985). One usable core still gives one
permit, and 3 and 4 still give 2 and 3. The write gate's default does not
change, so a 2-core server has one write permit. An explicit
`--cpu-gate-read-permits` is used as given, 1 included.

**Measured.** Issue #5966, comment 8289968645, compared one read permit with
two on a server limited to 2 cores of an AMD EPYC 9R14, with memory limits
derived for an 8 GiB host, over 8 compacted metrics segments of 14,398,560
samples, 3 repetitions of 40 s. Every figure in this table is from that
comment; an empty cell is a figure or limit this amendment does not give.

| Figure | One permit | Two permits | Ratio | Limit set before the run |
|---|---|---|---|---|
| Query p50, 1 client, no writes | 256.5 ms | 144.8 ms | 0.565 | |
| Query p99, 16 clients, no writes | | | 0.576 | |
| Query p99, 16 clients, strict writes | | | 0.869 | |
| Query p99, 16 clients, buffered writes | | | 0.925 | |
| Buffered write acknowledgement p99, 1 client | 6.2 ms | 9.0 ms | 1.436 | 1.25, failed |
| Buffered write acknowledgement p99, 4 clients | 6.4 ms | 9.6 ms | 1.493 | 1.25, failed |
| Buffered write acknowledgement p99, 16 clients | 6.4 ms | 9.8 ms | 1.527 | 1.25, failed |
| Strict write acknowledgement p99 | | | 1.009 to 1.020 | |
| Slowest `/healthz` or `/readyz` answer on the health listener | | 8.5 ms | | 250 ms, met |
| Peak resident memory | 1,280 MiB | 1,835 MiB | | 6 GiB, met |

Every health probe was answered, no query failed, and no write was refused or
failed. The strict ratio says little, because a strict acknowledgement mostly
waits for the 2 s flush timer.

**Authority.** The limit of 1.25 on the buffered acknowledgement p99 was set
before the run. It failed, and the trial's verdict was to keep one permit.
The maintainer read these figures on 2027-01-01 and chose two permits,
accepting about 3 ms on the buffered p99. The maintainer's choice is the
authority for this change, not the trial.

**Measured for logs.** A second trial read and wrote logs before the change
landed, with a rule fixed before its run (issue #5985, comment 8292091326).
Same cores, memory limits and repetitions, over 8 compacted log segments of
1,048,576 lines in 128 blocks, all decoded by each query. Every figure in this
table is from issue #5985, comment 8295390124.

| Figure | One permit | Two permits | Ratio | Limit set before the run |
|---|---|---|---|---|
| Query p50, 1 client, no writes | 168.5 ms | 101.8 ms | 0.604 | 1.05, met |
| Query p99, 16 clients, no writes | 2,792.8 ms | 1,627.9 ms | 0.583 | 1.10, met |
| Query p99, 16 clients, strict writes | 3,045.8 ms | 1,952.2 ms | 0.641 | 1.10, met |
| Query p99, 16 clients, buffered writes | 3,052.7 ms | 1,962.7 ms | 0.643 | 1.10, met |
| Buffered write acknowledgement p99, 1 client | 4.19 ms | 5.25 ms | 1.255 | 2.195, met |
| Buffered write acknowledgement p99, 4 clients | 4.20 ms | 5.38 ms | 1.281 | 2.191, met |
| Buffered write acknowledgement p99, 16 clients | 4.28 ms | 5.46 ms | 1.276 | 2.168, met |
| Slowest `/healthz` or `/readyz` answer on the health listener | 8.4 ms | 11.4 ms | | 250 ms, met |
| Peak resident memory | 1,019 MiB | 1,042 MiB | | 6 GiB, met |

The buffered limit is the larger of 1.25 times one permit and one permit plus
5 ms. The ratio of 1.25 alone would have failed at all three client counts.
No query failed, and no write was refused or failed.

**What the trials did not cover.** The store was in memory, so no read waited
on a network. Each ran one query shape and one write rate. Neither read
traces or ran maintenance decodes beside queries, although the gate serves
both. Neither measured a core count but 2.

**How to go back.** `--cpu-gate-read-permits 1` restores the earlier
behaviour. `ravel-operator` has no field that sets the flag, so a pod it
renders runs the default.

**Rejected alternatives.**

- *Keep one permit and document the flag.* A 2-core server would keep the
  slower query figures above unless its operator found the flag.
- *Raise the default to `cores` at every size.* Nothing measured it: the
  trials ran on 2 cores only.

**Tests.** `two_cores_default_to_two_read_permits` in
`crates/ravel-cpu-gate/src/tests.rs` pins the default for 0, 1, 2, 3, 4, 8 and
16 cores.
`a_two_core_server_resolves_two_read_permits_and_an_explicit_one_wins` in
`services/ravel-server/tests/cpu_gate_two_core_default.rs` pins the resolved
read and write permits on 2 cores, without the flag and with it at 1.
