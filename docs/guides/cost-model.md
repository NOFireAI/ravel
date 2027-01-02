# Predicting the S3 request bill

This guide predicts what a deployment pays the object store for requests,
before the first invoice:

- a formula for the write path, which sets the floor of the bill and comes
  first ([The formula](#the-formula));
- a [worked example](#worked-example) that adds reads and background work, to
  scale to your own deployment.

Two more guides have the rest. [What a read costs](cost-read-path.md) covers
how the engine chooses a request count for reads, and the flag that moves it.
[Measured request cost on real S3](cost-measured-run.md) prices one run
request by request and compares it with its bill.

To price a deployment that is already running, use its own counters:
[`ravel-cli cost ledger`](inspecting-data.md#cost-ledger) prices the requests
between two scrapes by the task that sent them, and
[`--bill`](inspecting-data.md#joining-a-bill) compares them with a billing
export.

## The formula

```
PUTs/day = 2 x tenants x signals x shards x replicas x (86400 / age_threshold_s)
```

`age_threshold_s` is decided per `(tenant, signal, shard)` buffer, per flush.
A buffer has priority in two cases, and either one is enough:

- A strict-mode export is waiting on its flush.
- Its estimated flush size has reached `min_flush_bytes` (256KiB default).

The two cases share one threshold. The bands are:

- **Idle clock**: `max_flush_delay_idle` (40s default). Applies to a buffer
  with no priority: no waiter, and not yet at `min_flush_bytes`. A low-volume
  tenant whose clients send no `x-ravel-ingest-mode` header lands here, since
  such a request is buffered under the default `--default-ingest-mode`, and
  pays the idle clock's PUT rate at the price of a crash window of about 40 s
  plus the flush for its acknowledged rows. Under
  `--default-ingest-mode strict`, or with `x-ravel-ingest-mode: strict` on
  each request, the same tenant pays the priority rate and loses no acknowledged
  row in a crash or a storage outage.
- **Priority**: `max_flush_delay` (2s default). Applies to a buffer with a
  waiter, with enough bytes, or both.
- **Adaptive priority** (off by default, metrics only): with adaptive flush
  delay on, the metrics actor widens the priority threshold inside a corridor
  from `max_flush_delay` up to a ceiling.
  - The ceiling comes from the observed PUT round-trip time of the shard and
    the strict-visibility budget.
  - Where the threshold lands inside the corridor is per tenant, from the
    observed arrival gap of the tenant.
  - Log and span shards have no corridor and always use the fixed pair above.
- **Sub-floor hold** (off by default, all three signals): set
  `--idle-flush-byte-floor` to a non-zero byte count. A buffer whose estimated
  flush size has not reached that floor then waits for the sub-floor hold
  instead of the idle clock.
  - The hold is the flush lifetime of the pipeline (1 h) less one flush tick
    (200 ms at the default 2 s <!-- pin: server:--max-flush-delay --> flush delay; a quarter of a shorter delay,
    down to 25 ms). `age_threshold_s` for such a buffer is
    therefore 3,599.8 at the defaults instead of 40 s<!-- pin: server:--max-flush-delay-idle -->, which is 24 flushes a
    day instead of 2,160.
  - The floor must be below `min_flush_bytes`. A server given a floor at or
    above it refuses to start.
  - This band is a durability trade, not only a cost trade. An acknowledged
    buffered-mode row in a buffer under the floor can sit in process memory
    for up to an hour before its flush opens. A crash in that window loses it.
  - For the same reason, the graceful-drain residue that a shutdown timeout
    cuts short can hold up to an hour of the rows of such a tenant.
  - Strict mode is unaffected, because a strict waiter keeps the priority
    threshold.
  - The flush deferral cap is derived from the slowest flush trigger. At the
    defaults that trigger is the 40 s <!-- pin: server:--max-flush-delay-idle --> idle clock, not this band.
  - `ravel_ingest_flushes_by_age_floor_total` counts the flushes that this
    band opened.

### Floor worked example

The estimated flush size of a buffer is measured in object bytes, not in the
memory that the buffer occupies. It is the sum of two terms:

- 32 bytes plus the name and value text of each series, counted once per
  series per object
- 16 bytes per scalar sample

Both terms matter here. The series term is charged again on every flush, and
it can dominate a wide, slow tenant. Take two tenants, each on one shard of
one replica, with about 60 bytes of label text per series, and a floor of
64 KiB:

| | series | one sample per series every | at the 40 s idle clock | floor off | floor at 64 KiB |
|---|---|---|---|---|---|
| Near-empty tenant | 2 | 10 s | 312 bytes per object | 2,160 flushes/day, 4,320 PUTs | 24 flushes/day, 48 PUTs |
| Small-but-steady tenant | 20 | 10 s | 3,120 bytes per object | 2,160 flushes/day, 4,320 PUTs | about 43 flushes/day, about 87 PUTs |

The first row is the case that the floor is for. Two series at one sample each
per 10 seconds accrue `2 x (32 + 60) = 184` bytes of series terms plus 3.2
bytes a second. After the full 3,599.8 s hold the object is about 11.7 KB,
still far under the 64 KiB floor. That buffer takes the hold every time, and
its flushes land in `ravel_ingest_flushes_by_age_floor_total`.

The second row shows that the floor is not a blanket 90x. The same arithmetic
with 20 series gives `20 x 92 = 1,840` bytes of series terms plus 32 bytes a
second, which reaches 64 KiB after about 1,990 seconds. At that point the
buffer leaves the sub-floor band. Its age is already well past 40 seconds, so
it flushes on the next tick. Its saving is real but smaller, and its flushes
count as ordinary idle-clock flushes, not floor ones.

A buffer crosses bands upward as rows arrive, so the floor never holds a
tenant that grew past it. The floor sets its boundary in bytes, and the rate
of each tenant decides which side the tenant is on.

### The size trigger

Age is not the only trigger. A buffer also flushes as soon as its estimated
object size reaches `target_bytes` (8MiB default), without waiting for any
clock. For a busy buffer that is the trigger that fires, so its PUT rate is
its byte rate divided by `target_bytes`, not `86400 / age_threshold_s`.

- Use the age formula for buffers that flush on a clock: the low-volume and
  strict-mode cases.
- Use the byte rate for buffers that reach the target size within their flush
  window.

### The levers

Every flush is a data-object PUT and a commit-record PUT (the two-object
commit protocol, unchanged by anything in this guide). Buffers are scoped
per `(tenant, signal, shard)` per ingest replica, so the PUT rate scales
linearly in all five terms. Two of them are workload facts that an operator
does not choose (tenant count, signal mix). Three are configuration that this
guide covers, in the order that costs the least to use:

1. **Replica fan-out** ([ingest-affinity.md](ingest-affinity.md)): route each
   `(tenant, signal)` to a stable subset of ingest replicas. This divides the
   term by (total replicas / subset size), at no cost in acknowledgement
   latency.
2. **Shard count** ([shard-overrides.md](shard-overrides.md)): the cost is
   linear in shards. This is the primary per-tenant, operator-facing cost
   control. A cut from 4 shards to 1 is a 4x reduction in the ingest PUTs and
   the read-side LIST cost of that tenant. After a tenant has a provisioning
   record, its shard count does not have to equal the deployment-wide default.
   A lower global default is a new-tenant-only change and does not require a
   change to any already-onboarded tenant.
3. **Flush cadence** (`--max-flush-delay`, `--max-flush-delay-idle`,
   `--min-flush-bytes` on `ravel-server`): the shipped default is
   2s <!-- pin: server:--max-flush-delay --> / 40s <!-- pin: server:--max-flush-delay-idle --> / 256KiB<!-- pin: server:--min-flush-bytes -->. This is the lever of last resort. Unlike the first two,
   it costs strict-mode acknowledgement latency directly: a strict export
   under the default (aged) policy waits for the configured `max_flush_delay`
   plus two PUT round trips before its ack returns. A write under the
   arrival policy (`x-ravel-ingest-mode: strict-arrival`, or
   `--strict-flush-policy arrival`) skips that wait, so this knob governs
   only its fallback (a coalesced write the age tick reaches first); it pays
   for the latency in PUTs instead, up to 20x the aged rate at ten strict
   requests per second per shard and 32x at saturation. The three knobs
   must move together, because raising one alone does little. Startup
   validates them against a derived ceiling and refuses a value that
   violates either rule:
   - `max_flush_delay` plus the flush lifetime of the ingest pipeline must
     stay under the read-side scan slack budget.
   - The derived strict-visibility budget must stay under a
     client-timeout-derived ceiling (3s, from the smallest documented OTLP
     export timeout of 5s minus an assumed 2s PUT tail).
4. **The sub-floor hold** (`--idle-flush-byte-floor`, default 0 bytes <!-- pin: server:--idle-flush-byte-floor --> = off): the
   fourth band above. It moves separately from the three cadence knobs. It
   targets the near-empty tenant, the one shape that the first three levers
   cannot reach cheaply. It does not change what a tenant at moderate volume
   pays or what a strict-mode export waits for. It is listed last because it
   is the only lever here that widens a published durability window. See the
   fourth band for what an operator accepts when setting it.

## What the cadence costs

If you lengthen `max_flush_delay` by a factor, the fast-tier PUT rate of
aged strict and buffered writes divides by about that factor; for
arrival-policy writes it governs only the fallback age tick. Every flush is
two PUTs, and a buffer that reaches neither `min_flush_bytes` nor a strict
waiter flushes on age alone.

- Strict-mode acknowledgement latency rises by up to the added delay, because
  a strict export waits for the flush trigger plus two PUT round trips.
- Fewer, larger objects also lower write amplification.
- Durability is unchanged at any setting. A strict-mode ack still returns only
  after the commit PUT that makes the write durable has landed.

The request-count reduction is a property of the ingest pipeline alone and
holds on any backend. A dollar figure needs the price sheet of the backend,
which the [worked example](#worked-example) and
[What a read costs](cost-read-path.md) apply.

## Predicting your bill

1. Estimate PUTs/day from the formula with your `shards`, `replicas`, and
   `max_flush_delay`. For a low per-tenant volume, use `max_flush_delay_idle`
   instead. The idle ceiling, not the strict floor, bounds a buffer that never
   crosses `min_flush_bytes` before its strict waiter, if any, resolves.
2. Multiply by the per-1k-request price of your object-storage provider.
3. Add reads and background work from the [worked example](#worked-example).
   For a small tenant they can cost more than its writes.

Keyed log and span requests add a per-request idempotency-marker PUT and a
lookup of earlier markers beyond this formula (see the
[consistency model](../consistency-model.md)). For a key not seen before, that
lookup is 26 GETs at the default 24-hour <!-- pin: const:idempotency.dedup_window --> window. No lever in this guide
changes that cost, because it is per-request, not per-flush.

The levers in this guide do not remove two ceilings:

- **Per-tenant caps** (200k active series/signal by default). A workload
  beyond that scales as more tenants, not one larger tenant. The `tenants`
  term of the formula grows, not the shard/PUT count of any single tenant.
- **The read-side request budget** is derived from shard count and flush
  cadence together. A lower shard count or a higher flush delay therefore also
  lowers the per-query request budget on the read side. Cheaper writes and
  cheaper reads move together, not independently.

## Worked example

One small tenant sends logs and metrics all day to one `ravel-server` that
runs every role, and asks 1,000 queries a day. Each amount is a formula over
the inputs below, so you can put in your own. The amounts are modeled at the
reference prices and are not billed amounts. Storage and compute are not in
them; storage is your compressed GiB x $0.023 a month at the same profile.

| Input | Symbol | Value here |
|---|---|---:|
| Tenants that send data and are maintained | M | 1 |
| Tenant prefixes in the bucket, served or not | T | 1 |
| Signals each tenant sends | G | 2 |
| LISTs for one recent hour of one shard: 3 for metrics, 3 for spans, 4 for logs, added up over the signals sent | L | 7 |
| Shards per tenant and signal | S | 4 |
| Server processes | P | 1 |
| Flush interval, seconds: the idle clock | F | 40 |
| Queries per day | Q | 1,000 |
| Price of a PUT or LIST | p | $0.000005 |
| Price of a GET | g | $0.0000004 |

The loops run at their shipped intervals: maintenance and fold every 300
seconds, which is 288 times a day, admission reconcile every 10 seconds, and
the worker record every 60 seconds.

| Work | Per day | 30 days | What the count rests on |
|---|---|---:|---|
| Ingest | `2 x M x G x S x P x 86,400 / F x p` | $5.18 | two PUTs per object measured; objects per day modeled |
| Admission reconcile | `8,640 x M x G x P x (2p + (P - 1) x g)` | $5.18 | one cycle measured at P = 1 |
| Worker record | `1,440 x P x (2p + (P - 1) x g)` | $0.43 | one cycle measured at P = 1 |
| Maintenance, fixed part | `288 x ((1 + M x (3S + 2 x (3 - G))) x p + (T + M x (3S + 10)) x g)` | $0.73 | one pass measured at M = 1, S = 4 |
| Maintenance, the shard of the query audit | `288 x M x (p + g)` | $0.05 | one pass measured at M = 1 |
| Maintenance, listings of recent hours | `288 x (2 + M x (26 + 37/12 x S x L + G x S)) x p` | $5.28 | counted on an in-memory store |
| Fold with nothing to fold | `288 x (3 x (p + (T + 4M) x g) + M x p)` | $0.22 | one tick measured at M = 1 |
| Store probe and compatibility refresh | `4,320 x P x g` | $0.05 | read from the code |
| Queries, before they read data | `Q x ((S + 1) x p + 2.375 x g)` | $0.78 | measured at S = 4 |
| **Sum** | | **$17.91** | |

How to read it:

- **It is an upper estimate of these rows.** Each loop waits a little longer
  than its interval, so it runs up to about 5 percent less often. The
  measured runs held one recent hour, not sealed. For that state the formula
  of the listings row gives 3 to 10 percent more LISTs than they counted.
- **The 37/12 is the recent hours, on average.** A pass lists an hour until
  125 minutes after it ends. That is three hours, and four in the first 5
  minutes of each hour. The oldest of them is sealed, and adds `G x S`.
- **On S3, only M = 1, G = 2, S = 4 and P = 1 were measured.** A test counts
  the maintenance and fold rows on an in-memory store at four shapes: one and
  two tenants, two and three signals, two to four shards, and a bucket with
  two prefixes that the server does not serve. It counts admission reconcile
  and the worker record at one and three processes. A tenant that sends one
  signal was not counted. The maintenance and fold rows are for one process,
  and what more processes add to them is not in the table.
- **An idle tenant adds nothing to the admission reconcile row.** A process
  stops sending those requests after the tenant was idle on it for an hour, as
  [Admission limits](admission-limits.md) says.
- **It is not a total.** Work that grows with the data is left out because no
  run on real S3 has measured it: compaction, folds of sealed hours, deletes,
  scrubbing and the bytes that queries read. It is not always small: with a
  retention window, the repeated look at expired hours is up to $40 per 30
  days for this tenant, modeled from the code.
- **A start of the server comes on top**, and it grows with the prefixes in
  the bucket: see
  [What a start of the server costs](cost-measured-run.md#what-a-start-of-the-server-costs).

To scale it, change one input at a time:

- **One shard instead of four** takes ingest from $5.18 to $1.30 and the query
  row from $0.78 to $0.33. It lowers the fixed
  part of maintenance and the listings of recent hours too.
- **A strict client**, or a buffer that reaches `min_flush_bytes` within 2
  seconds, flushes on the 2 s <!-- pin: server:--max-flush-delay --> clock: F = 2 makes ingest 20 times as much. A
  buffer that reaches `target_bytes` sooner follows its byte rate instead
  ([The size trigger](#the-size-trigger)).
- **One more signal**, spans, makes G = 3 and L = 10. Ingest and admission
  reconcile go from $5.18 to $7.78 each, and the listings of recent hours from
  $5.28 to $7.06. The fixed part of maintenance goes
  down a little, because a pass lists twice for each signal a tenant does not
  send.
- **More tenants** multiply the rows that have M. T counts each prefix in the
  bucket, so a deleted tenant whose prefix remains still costs GETs.

### Rows per object

A busy tenant is easier to price per row. An object costs two PUTs whatever
it holds, so the cost per row follows from the rows in an object, and those
from the row rate per shard and replica and the flush interval:

```
dollars per billion rows = 2 x p x 1,000,000,000 / rows per object
```

| Rows per object | Dollars per billion rows | Where the rows per object are from |
|---:|---:|---|
| 4,750 | $2.11 | [the measured run](cost-measured-run.md#a-measured-run-on-real-s3), a small load; the run's own $2.44 includes requests that a tenant's first write sends once |
| 11,237 | $0.89 | a run at 120,000 log lines per second ([ingest](../ingest.md)); objects measured, dollars modeled |

Both are ingest PUTs only. Compaction, reads and storage come on top.

## Limits of a modeled cost

No dollar amount in this guide is read off an invoice. Each is a count of
requests or bytes multiplied by a unit price. The unit prices are published
list prices, except where [the measured run](cost-measured-run.md) has a
column for eu-central-1, which uses the rates of a bill.
[The bill](cost-measured-run.md#the-bill) has the two comparisons of counts
with a bill so far, and the billed amounts.
Two assumptions sit under any such figure, and either can move it:

- The **price sheet**. The figures use us-east-1 list prices for PUT, GET, and
  transfer, except that eu-central-1 column. A different region, a negotiated
  rate, the per-request price of a different provider, or an egress charge
  that the list model omits all change the total. The change is sometimes
  enough to flip which lever is cheapest, as the
  [same-region-versus-egress reversal](cost-read-path.md#modeled-cost-of-the-trade)
  shows.
- The **workload**. Tenant count, signal mix, and query shape are inputs to
  the formula and the per-query accounting, not constants. A projection tuned
  for one corpus predicts a different bill on another.

The requests and bytes of a measured run are real. They come from the
object-store call counters and the per-query fold, not from a guess. The
dollars are a model laid over those counts.

Use a projection to compare levers and to size a deployment before the first
invoice. Then reconcile it against a real bill once traffic is flowing. Treat
a persistent gap between the two as a signal that one of the two assumptions
no longer holds.

## Read-side request cost

Moved to [What a read costs](cost-read-path.md#read-side-request-cost).

## Per-query cost accounting

Moved to [What a read costs](cost-read-path.md#per-query-cost-accounting).

## A measured run on real S3

Moved to
[Measured request cost on real S3](cost-measured-run.md#a-measured-run-on-real-s3).

## Measured envelope

Moved to
[Measured request cost on real S3](cost-measured-run.md#measured-envelope).

## Background

The two-object commit protocol and request-cost reduction through flush
cadence and ingest affinity: ADR-0076. The idle flush byte floor, the
sub-floor hold, and the buffered-mode durability window it widens: ADR-1737.
The read-side request budget derived from shard count and cadence: ADR-0075.
The current whole-versus-ranged ratio of a read: ADR-1196. The cost ledger and
the task that each store request is counted under: ADR-5559. The marker lookup
of a keyed request: ADR-0051. Tickets that would lower a row of the worked
example: the listings of a maintenance pass, issues #5892 and #5893. Tickets on the work it leaves out: the check of sealed
hours, issue #5889; the look at expired hours, issue #5891.
