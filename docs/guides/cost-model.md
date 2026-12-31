# Predicting the S3 request bill

This guide predicts what a deployment pays the object store for requests,
before the first invoice. It has three parts:

- a formula for the write path, which sets the floor of the bill and comes
  first ([The formula](#the-formula));
- the read path, where the engine chooses a request count and one flag moves
  it ([Read-side request cost](#read-side-request-cost));
- one run on real S3, priced request by request from the server's own
  counters ([A measured run on real S3](#a-measured-run-on-real-s3)).

The measured run gives figures that one command reproduces. It is one short
run at one load point: it says what
each kind of work costs per unit, and it does not say what share of your bill
requests will be. For that, put your own tenant count, shard count, cadence,
retention and prices into the formula and the ledger.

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
which the read-side section below applies.

## Predicting your bill

1. Estimate PUTs/day from the formula with your `shards`, `replicas`, and
   `max_flush_delay`. For a low per-tenant volume, use `max_flush_delay_idle`
   instead. The idle ceiling, not the strict floor, bounds a buffer that never
   crosses `min_flush_bytes` before its strict waiter, if any, resolves.
2. Multiply by the per-1k-request price of your object-storage provider.

Keyed log and span requests add a per-request idempotency-marker PUT and a
dedup-window LIST beyond this formula (see the
[consistency model](../consistency-model.md)). No lever in this guide changes
that cost, because it is per-request, not per-flush.

The levers in this guide do not remove two ceilings:

- **Per-tenant caps** (200k active series/signal by default). A workload
  beyond that scales as more tenants, not one larger tenant. The `tenants`
  term of the formula grows, not the shard/PUT count of any single tenant.
- **The read-side request budget** is derived from shard count and flush
  cadence together. A lower shard count or a higher flush delay therefore also
  lowers the per-query request budget on the read side. Cheaper writes and
  cheaper reads move together, not independently.

## Read-side request cost

The formula counts writes, where the request rate follows from configuration
that an operator sets once. For reads, the engine decides per segment how to
fetch an object: in one whole-object GET, or as a probe plus a small number of
ranged GETs that move fewer bytes. That decision sets a request count that
nobody configured directly, and on a request-billed backend it is money.

One number decides it:

```text
avoiding k requests to move b extra bytes is a win exactly when
b < k * request_cost
```

`--logs-request-cost-bytes <BYTES>` on `ravel-server` is that `request_cost`:
one saved object-store round trip is worth this many saved transfer bytes.

Three separate values get called "the default" for this flag. Only one of them
is what a deployment that sets no flag runs with. If you confuse them, you can
make the read path more expensive.

### The fallback constant

**The built-in fallback constant** is 1,887,437 bytes (about 1.8 MiB). It is a
latency-bandwidth product: the transfer volume whose time equals the
round-trip latency of one request, at the single-stream bandwidth of one
in-region S3 configuration. It was measured on one instance type at one
fetch-permit count, and tuned for that one configuration. Treat it as a value
to measure against, not as a value known to be correct for your deployment.

The engine configuration carries the constant when nothing resolves over it.
`--logs-fetch-policy byte-minimal` and `latency-first` resolve to it while
this flag is unset. On the shipped flag set against a remote store it is not
the value in force. Against a loopback `--s3-endpoint` the unset
`--logs-fetch-policy` is `latency-first`, so the
constant is the value in force there.

### The derived value

**The value the shipped flag set resolves to** against a remote store is
derived, not that constant. `--logs-fetch-policy` defaults to `cost-based`
there. `cost-based` computes the rate from the active store
cost profile and does not fall back to the constant. The profile is
`--store-cost-profile`, which defaults to the reference `s3-intra-region-2026`
profile. The derivation takes the larger of a price term and a time term:

```text
price term = get_class_nanodollars x bytes_per_gib
             / (transfer_nanodollars_per_gib
                + retrieval_nanodollars_per_gib)
time term  = request_latency_micros x per_connection_throughput_bytes_per_s
             / 1,000,000
request_cost_bytes = the larger of the two
```

The result is floored at one byte. The time term needs the two optional
timings of the profile and is absent without them. A price term with free
bytes saturates and yields to the time term. Three cases matter:

- **The reference profile.** Transfer and retrieval are both free, so the
  price term saturates. The timings of the profile are 70,000 microseconds per
  request at 90,000,000 bytes per second per connection. They give a time term
  of 6,300,000 bytes per request: the bytes that one connection moves while it
  waits for one request.
  - The routing threshold keeps its configured value, 524,288 bytes by
    default. An explicit `--logs-block-range-threshold` is not overridden.
  - The projection break-even is the bytes that a projection must skip before
    an object is read ranged and not whole. It is the larger of that threshold
    and three request costs: 18,900,000 bytes. Three, because a ranged read of
    a narrow projection issues about four GETs per object against one for a
    whole read, so it pays only when the bytes it skips exceed the cost of the
    three extra requests.
  - A one-column statement over 35 MB objects therefore reads only its column
    ranges.
  - The skipped bytes are estimated from column counts. A full scan on the
    whole-segment fast path checks that estimate against its first ranged
    opens, as many as it has partitions. If more than half of them turn out to
    cover their object, as when a statement reads `body`, it reads every
    segment it takes after that decision whole, with no probe.
  - The blocks of every object of 18,900,000 bytes or less are still read in
    one whole-object GET, with no tail probe. This applies on the
    whole-segment fast path, on the planned route (any statement that the
    whole-segment fast path refuses) and on the stream-directory read of the
    log-series route alike.
  - Above the break-even, a statement on the planned route probes the tail and
    directories of an object first. A wide projection whose surviving ranges
    cover at least 75% of the object then reads it whole anyway, because that
    route does not weigh the projected fraction.
- **A profile with free bytes and no timings.** The rate saturates. Every
  object is read whole, with no tail probe and no ranged read. The routing
  threshold saturates with it, which overrides `--logs-block-range-threshold`.
  When that flag was set explicitly, startup logs a WARN that names the value
  it overrode.
- **Egress prices.** The derived rate is small. For a profile priced at $0.40
  per million GET-class requests, $0.09/GiB transfer and $0.01/GiB retrieval,
  the derivation gives 4,294 bytes per saved request. That is the worked value
  that the request-cost decision record cited under Background uses. It is the
  same order of magnitude as the dollar break-even computed further down this
  page, and three orders of magnitude below the 1.8 MiB constant.

### An explicit flag

**An explicit flag overrides that derivation.** When set, it wins over the
rate of the policy under every policy, `cost-based` included. It is an expert
escape hatch, not a tie-breaker. A flag pinned to 1,887,437 is therefore not a
no-op:

- On an egress-billed deployment, it replaces a derived rate at the dollar
  break-even of that deployment with one three orders of magnitude above it.
  The deployment then buys requests with bytes that it is billed for.
- On a transfer-free deployment under `cost-based`, it replaces the 6,300,000
  bytes of the time term and drops the projection break-even that comes with a
  derived rate. The routing threshold is the break-even again. A narrow
  projection that skips more than 524,288 bytes reads ranged, including
  objects up to 18,900,000 bytes that the time term reads whole.

Leave the flag unset unless a measurement on your own deployment says that the
derived value is wrong for it.

Startup logs which way the value resolved. The `logs fetch policy resolved`
line carries the effective request cost and its source, either the explicit
flag or the derivation of the policy. The policy and profile flags are
documented in
[Operations: configuration](operations/configuration.md#logs-fetch-policy-and-store-cost-profile).

### What a change does

A higher value makes the engine value a request more: fewer segment fetches
take the ranged route, more read whole objects, request count falls and bytes
rise. A lower value does the reverse. On `ravel-server`, two of the three
decisions below also need `--logs-block-range-threshold` raised with it before
the routing moves (see
[Three decisions from one value](#three-decisions-from-one-value)).

The decision is per segment, so one statement that spans many segments can
take both routes within a single query. For that reason the counters report
opens by shape, not statements by shape.

The setting never changes the answer of a query. It selects which read path
fetches the bytes. The rows returned are identical at every value, and only
request counts, byte counts, and timing differ.

### Three decisions from one value

The value drives three decisions in the logs fetch layer:

1. **The coalescing gap**: two wanted extents separated by less than one
   request cost fuse into a single GET.
2. **The pre-probe whole-object crossover**: an object at or below five
   request costs is read whole, because the ranged protocol adds roughly that
   many round trips and cannot save enough bytes below that size to pay for
   them.
3. **Projection routing on the whole-segment fast path**: a predicate-free
   scan opens by column chunk only when the bytes that its projection skips
   clear that same crossover.

One field drives all three, so a recalibration for the store moves the three
thresholds together. Two floors bound the low end: a 64 KiB coalescing gap and
a 512 KiB whole-object crossover. A very small value therefore clamps and does
not produce a one-block GET storm. The 4,294-byte egress derivation above is
below both, so that deployment gets the floors, not the raw rate.

One qualification on the second and third decisions changes what a higher
value does. `ravel-server` always hands the fetcher its resolved
`--logs-block-range-threshold`. The fetcher uses that threshold verbatim as
the pre-probe crossover and does not derive three request costs from this
value, except where the resolution also hands it a projection break-even:

| Case | The second and third decisions follow |
|---|---|
| `cost-based` derives a finite rate from the profile (the shipped flag set against a remote store) | The projection break-even, which replaces the threshold in both decisions. It is the larger of the routing threshold and three request costs, so the decisions follow the derived rate (18,900,000 bytes at the reference profile). |
| `byte-minimal` or `latency-first` (the shipped flag set against a loopback `--s3-endpoint`), or this flag set explicitly | The routing threshold. A higher value here without a higher `--logs-block-range-threshold` moves the coalescing gap and leaves the other two where the threshold puts them. |
| A saturated rate | Whole-object reads. A saturated rate saturates the routing threshold too. |

Two properties follow from what the number is:

- It is a property of the **store and the instance**, that is round-trip
  latency and single-stream bandwidth at the fetch concurrency in use, not of
  the RLOG format. A different store, a cross-region bucket, or a different
  `--fetch-concurrency` has a different right value. A change to fetch
  concurrency changes this break-even along with it.
- The `logs-` prefix is literal. Metric (RSEG) reads use fixed gap and
  crossover constants that are not request-cost-derived, and do not respond to
  this flag.

### Modeled cost of the trade

Every dollar figure in this section is list-price modeling, not a measured
bill. The amounts are computed from counted requests and counted bytes against
published us-east-1 list prices, never read off an invoice. The absolute
amounts for a single benchmark pass are small, so they matter as a rate at
production query volume, not as cents.

The measured example is one experiment on the ClickBench corpus (42
statements, cold, reference box, with the pass procedure in
[clickbench-aws-runbook.md](../internal/clickbench-aws-runbook.md)). It
compares reading every segment whole against routing narrow projections to
ranged reads:

```text
cold requests   203,243 whole    751,409 ranged    (+270%)
cold bytes       403.97 GB whole  194.19 GB ranged  (-52%)
```

The ranged pass moved half the bytes with 3.7x the requests. It finished
faster despite the extra requests, at 222.19 s cold. Modeled at us-east-1 list
prices, it costs about 2.2x more in request charges than the whole-object
pass.

Those two fenced lines and that 222.19 s time are one pass. Its fetch
concurrency is not recorded, and the whole-versus-ranged comparison is
sensitive to it. Read the three figures as a single experiment at an
unrecorded concurrency, and reproduce the procedure through the runbook linked
above.

The ranged pass can be both faster and more expensive because of an asymmetry
in the price sheet:

- Same-region S3-to-EC2 transfer is not billed. On that deployment shape,
  trading bytes for requests spends a billed resource to save a free one.
- Where transfer is billed (cross-region, internet-facing, or an object store
  that charges egress) the sign flips. At list egress near $0.09/GB against
  GETs near $0.0004/1000, the dollar break-even is around 4.4 KB per request,
  three orders of magnitude below the 1.8 MiB latency break-even.

Give those prices to `--store-cost-profile`, and the cost-based resolution
lands in that same range. An unset flag is therefore the cost-preferring
choice there. A flag pinned to the 1.8 MiB constant does the opposite. That
constant is three orders of magnitude above the dollar break-even, so it
spends billed egress to save requests that are nearly free. The right value
depends on the billing shape of the deployment, which is why this is a flag
and not a constant.

### Choosing a value

The options are in order, cheapest lever first:

1. **Leave it unset.** This costs nothing. Against a remote store, at the
   shipped reference profile, it
   lets the fetch-policy resolver take the time term, 6,300,000 bytes, with
   its 18,900,000-byte projection break-even. Narrow projections of objects
   large enough to skip more than that read ranged, and everything else reads
   whole.
   - Setting the flag at all replaces that rate, and the break-even with it.
   - An operator who wants ranged reads wherever they save any bytes has to
     ask for them explicitly through the fetch-policy flag (see
     [caching.md](caching.md)). The fetch-policy record listed under
     Background carries the current whole-versus-ranged ratio.
   - A different store, region, or fetch concurrency shifts the break-even for
     this knob independently of that choice. The two timings of the profile
     are for that case.
2. **Leave it unset on an egress-billed backend** too, and give the prices of
   that backend to `--store-cost-profile` instead. Unset with those prices
   loaded, the cost-based resolution derives a rate at the dollar break-even
   of that deployment. The two floors clamp it from there, so there is no
   lower value worth inventing. Do not pin the flag to the 1.8 MiB fallback
   constant to match what you believe the default is. On this backend that
   raises the rate three orders of magnitude above the break-even. The
   coalescing gap follows it all the way up, fuses extents up to 1.8 MiB
   apart, and moves bytes that this deployment is billed for.
3. **Raise it on a request-billed, transfer-free backend** (same-region S3)
   when you want every object read whole.
   - On the shipped `cost-based` policy at the reference profile, option 1
     already reads whole every object that the 18,900,000-byte break-even
     covers. Setting the flag replaces the derived rate and drops that
     break-even, so the routing threshold decides again.
   - Set it at or above the largest segment object that *any* tenant this
     process serves writes. The flag is process-wide, so the largest object of
     a single tenant is the wrong unit, and any tenant that holds bigger
     objects keeps routing ranged.
   - No format-level object-size cap exists to read this from. Object size
     comes from `--batch-rows` and `--target-bytes` at write time and is
     observable per tenant, so measure it and round up.
   - Raise `--logs-block-range-threshold` with it. With the flag set, that
     threshold, not the three-request-costs derivation, is the pre-probe
     crossover on the server. A raise here alone moves the coalescing gap and
     leaves the routing where the threshold puts it.
   - With both raised, every candidate segment at or under
     `--logs-max-fetch-run-bytes` becomes one GET, and a larger one becomes a
     few sequential covering GETs.
   - The cost is the other column of the comparison above: roughly twice the
     bytes, and the cold-latency win given back.

The flag is read at startup only, like the other read-path knobs in
[query.md](query.md#operator-configurable-budgets-server-flags). It sits
inside `--logs-block-range-threshold`, which selects which fetcher entry point
an object takes before this value governs how that fetch behaves. That
threshold is itself a resolved value, not whatever was passed: a saturated
request cost overrides it. On the shipped flag set the rate is finite, so the
threshold keeps its 512 KiB default. Above it, against a remote store, the
projection break-even decides whether the read is ranged or whole.

To see which way your queries route, read the `fast_path_whole_object_segments`
and `fast_path_ranged_segments` plan metrics of the logs scan from
`ravel-cli sql explain --analyze`
([inspecting data](inspecting-data.md#sql-explain)). That command prints no
request or byte counts. A large
ranged-open share on statements that move few bytes, on a backend that bills
requests, is the signal that this value is set for the wrong objective.

No ClickBench pass under the cost-preferring setting is published. The figures
above compare the two read shapes, not this flag. A high value also collapses
the ranged reads on the predicate path that were active on both sides of that
comparison. Such a pass lands at or below 203,243 requests and at or above
403.97 GB. Only a measurement says where.

## Per-query cost accounting

Every accounted read reports what it spent on object storage, and Ravel
exports the running totals in the `ravel_query_*` metric family. The
[observability guide](observability.md#per-query-cost) catalogs that family
and shows the PromQL that reads it. This section is the accounting behind the
numbers.

Each accounted query folds one snapshot at completion:

- the object-store requests that it issued
- the bytes that it transferred
- the in-process cache hits and misses attributed to it
- the decompressed sample bytes that it decoded

Beside each actual is a pre-execution estimate of the same quantity. The
estimate is an upper envelope, never a prediction. The planner takes the worst
case wherever it cannot bound a quantity, so a correct estimate lands at or
above the actual, never below it.

An actual divided by its matching estimate gives a ratio at or below 1 in the
healthy case. A ratio above 1 means that the actual exceeded the envelope
meant to bound it. That rules in one of two causes:

- a cost-model gap: the estimate omits a real source of spend
- a runaway query pattern that the model did not anticipate

Nothing rejects a query on that envelope. It is measurement only.

Three gaps limit what the per-query cost family can show:

- A query that fails still folds the cost that it incurred before it failed,
  including a deadline breach. An accounting snapshot cannot yet show which of
  success, error, timeout, or cancellation the query ended in. The exported
  family therefore does not distinguish the spend of a failed query from the
  spend of a successful one today. Until that split is exported, read a sudden
  drop in the completed-query count against steady request logs as failures,
  not as idle capacity.
- A Flight SQL statement records two folds, one per RPC. The plan request
  records the first fold and the fetch request records the second. The
  completed-query counter therefore counts 2 for one logical query, and the
  two folds sum to one whole-query estimate beside the summed whole-query
  actual.
- A Flight fetch that a client abandons after one batch still records its
  partial cost. The stream ends when the client disconnects, so the bytes
  already spent are recorded and count as one query. An unusually low
  cost-per-query ratio on the Flight path can therefore mean early client
  disconnects, not cheap queries.

### Cost per table of one statement

A `POST /api/v1/sql` statement that joins signal tables reports each
table's share of its cost in `stats.signals`: one entry per signal table,
in the order `samples`, `logs`, `spans`, `alerts`, `audit`, `exemplars`, each
with the table's segment count and the same per-phase figures as
`stats.phases`.
For every phase and every figure the entries sum to `stats.phases`, plus
whatever the statement spent on Parquet tables, which have no entry. Use the
entries to find which table of a join drove its request count. Budgets and
the exported family still count the whole statement. The
[query engine reference](../query-engine.md#json-response-shape) lists the
fields and the rules.

## A measured run on real S3

`scripts/bench/cost-ledger-run.sh` starts one `ravel-server` against a
bucket, saves a scrape of `/metrics`, sends a fixed workload, waits for the
background work that follows it, saves a second scrape, and prices the
difference with [`ravel-cli cost ledger`](inspecting-data.md#cost-ledger). The
figures below are from GitHub Actions run 52660548772 of
`.github/workflows/cost-ledger-run.yml`, dispatched with `store` set to `s3`
on 2026-12-30, against S3 in eu-central-1. It is the second run on that
bucket; the first, run 52573695004 of 2026-12-29, is named where the two
differ.
[Repeating the measurement](#repeating-the-measurement) has the steps of a new
run, and says which of the tables below it produces.

The workload: 100 log requests of 640 records and 100 metric requests of 500
series, sent in 9.9 seconds to a server with `--shards 4` and the shipped
flush cadence, then 40 queries over HTTP. That is 114,000 rows and 24 data
objects. The script checks 22 figures of the workload against bands written
down before the run and fails outside them; all 22 passed, and so did the 8
figures of the run's `economics.md`.

The run is priced twice. The reference prices are the profile
`s3-intra-region-2026` of
[the store cost profile](operations/configuration.md): 5,000 nanodollars for a
PUT, COPY, POST or LIST, 400 for a GET or HEAD, nothing for a DELETE and
nothing for transfer. The region's prices are those of
`scripts/bench/cost-profiles/s3-eu-central-1.toml`, the rates of a bill of
eu-central-1: 5,400 and 430. The region's total is 8.0 percent above the
reference total. Use the reference column to compare runs and tasks with each
other, and price a bill with a profile of your region's rates.

| Task | PUT | LIST | GET | Reference | eu-central-1 |
|---|---:|---:|---:|---:|---:|
| ingest | 51 | 4 | 9 | $0.000278600 | $0.000300870 |
| resolve and plan (40 queries) | 0 | 200 | 95 | $0.001038000 | $0.001120850 |
| maintenance | 0 | 328 | 196 | $0.001718400 | $0.001855480 |
| fold | 9 | 35 | 539 | $0.000435600 | $0.000469370 |
| control | 16 | 16 | 2 | $0.000160800 | $0.000173660 |
| compaction | 0 | 4 | 4 | $0.000021600 | $0.000023320 |
| all | 76 | 587 | 845 | $0.003653000 | $0.003943550 |

The counts are attempts, the requests the server sent, retries included; the
run had none. LIST adds up the plain and the delimited listings.

### Unit costs

| Unit | Reference | eu-central-1 | Over |
|---|---:|---:|---|
| per billion rows | $2.443860 | $2.639211 | the `ingest` task; 114,000 rows admitted to shard buffers |
| per 1,000 queries | $0.025950 | $0.028021 | `resolve`, `plan`, `probe`, `scan`; 40 completed HTTP queries |
| per retained GiB-month | $0.023000 | $0.024500 | the profile's STANDARD price; the tenant held 62 objects and 2,788,810 bytes |

Both request unit costs are the same to the nanodollar in three runs: this
one, the first run on the bucket, and one on a local S3-compatible store (run
52453132457). Ingest and the queries sent the same requests in each.

Read each with its bias, which the ledger prints beside it:

- The request count is an upper bound on what is billed. An attempt is
  counted before it is sent, and AWS does not bill a request that it answers
  with a 5xx. The dollars are that count at the profile's prices, so they
  bound a bill only where the profile holds the bill's rates.
- The rows are those the shard buffers took, not committed rows.
- The queries are completed HTTP queries. Requests of failed queries and of
  alert rules are in the cost and not in the divisor.
- The cost per billion rows depends on rows per data object. This run put
  about 4,750 rows in an object, because it sent a small load for 10 seconds
  and every flush was by age. A load that fills objects pays less per row;
  [The formula](#the-formula) gives the floor.

### What a query pays before it reads data

Each query's resolve issued 5 LISTs: one per shard over the hours that are
not yet folded into the catalog, and one of the tenant's pending erasures.
That is 200 of the run's 587 LISTs and 96 percent of the cost per 1,000
queries. The count follows `--shards`, not the query's time range. On a
window that is wholly folded only the erasure listing is left. Whether that
one can go is an open question, named under [Background](#background).

A client that checks whether its write is visible pays a resolve for each
check. The weekly bench harness does so for every commit token, which is why
its bucket's bill is mostly LIST; see [Measured envelope](#measured-envelope).

### The idle floor of background work

Maintenance, fold, control and compaction were $0.002336400 of the run's
$0.003653000 at the reference prices, 64 percent. Do not carry that share to
a deployment: the server was up for under two minutes and ran its loops every
10 seconds, where the shipped intervals are 300 seconds. The first run on the
bucket had 60 percent, with one maintenance pass fewer between its scrapes.

The run also measured only part of the background work. Its rows were in an
hour that was not sealed yet, so no fold read their commit records and no
compaction merged them. Both of those grow with the objects written, and this
run has no figure for either.

What it does give is the floor: what one cycle costs when it finds nothing to
fold or merge. For one maintained tenant at 4 shards, read from the code and
fitted on the first run on the bucket and the local one:

| Cycle | Delimited LIST | GET |
|---|---:|---:|
| one maintenance pass | 15 | T + 22 |
| one fold tick of one signal (three signals tick) | 1 | T + 4 |

T is the number of tenant prefixes in the bucket, whether the server serves
them or not. The bucket held 27 in this run, of which the server maintained
one: every fold tick and every maintenance pass read the config record of all
27, and 501 of the 539 `fold` GETs were answered not found. On the local
store, with one tenant, `fold` sent 70 GETs for the same work. The plain LISTs
of a pass are not in the table; they grow with the hours that hold data, and
neither run gives a formula for them.

The maintenance row holds on this run too: its 60 delimited LISTs and 196 GETs
are four passes at T = 27. The fold row fits the two earlier runs exactly and
is consistent with this one. `ravel_catalog_fold_cycles_total` counts the
tenants folded, which is the ticks when one tenant is maintained. The first
run counted 15 and sent 450 `fold` GETs, 15 times 30. The local run counted 14
and sent 70, 14 times 5. This run counted 16, which is 496 GETs at T = 27, and
sent 539: the logs and the metrics fold were under way at the second scrape
and ended after it, and the 43 other GETs are theirs. The table's one
delimited LIST for a tick leaves 12 delimited LISTs of `fold` unexplained in
each of the three runs.

So a server pays this floor at any traffic, and pays for every tenant prefix
in its bucket on every cycle. Until
that changes, do not share a bucket between a deployment and tenants it does
not serve.

### What a start of the server costs

The ledger prices the difference of two scrapes, and the first scrape is taken
when the server is ready. What the server sent before that is in no table
above. The counters start at zero with the process, so the first scrape holds
it: 1,014 requests of the PUT and LIST class and 1,052 of the GET class,
$0.005490800 at the reference prices. That is more than everything the run
sent between its scrapes. The first run on the bucket had 845 and 756.

Of those requests, 1,006 LISTs and 998 GETs carry the task `resolve`, and no
query had been sent yet: they are the cache warmup, which goes
through the tenant prefixes of the bucket, those that this server did not
serve included. The warmup stops at a deadline of 10 seconds, and in both runs
it reached it. So the figure is what the warmup sent in 10 seconds on this
bucket, not what a warmup of all its prefixes sends, and it follows the speed
of the store. A deployment that restarts its processes often pays it each
time.

### The bill

`cost ledger --bill` joins a billing export of the bucket and reports, per
request tier, what the provider billed minus what the server counted
([Joining a bill](inspecting-data.md#joining-a-bill)). The export delivers a
usage hour six hours or more after it ends.

A bill of the run's hours holds more than the ledger: the start of the server
above, `ravel-cli store qualify` on a bucket that was never qualified, the
script's own listings through `ravel-cli`, and what the server sent between
the second scrape and its exit. The join names the first of these from the
first scrape and puts a band on the rest.

The second run is joined with its bill, by the `bill` job of the workflow,
over the hour from 02:00 UTC of 2026-12-30:

| Tier | Billed | Counted between the scrapes | Named by the bill | Counted at the first scrape | Left over | Band |
|---|---|---|---|---|---|---|
| 1, the PUT and LIST class | 1,684 | 663 | 4 | 1,014 | 3 | -5 to 80 |
| 2, the GET class | 1,924 | 845 | 8 | 1,052 | 19 | -5 to 350 |

The requests named by the bill are operations that no counted attempt maps
to. The 2 `ListBucketVersions` and 2 `ListMultipartUploads` match the script's
two calls of `ravel-cli store inventory`, which sends one of each. The 8
`ReadLocation` are not Ravel's. So the bill and the counters differ by 3
requests of 1,684 and by 19 of 1,924, and both are inside the bands the script
sets for a bucket that is already qualified. What sent those 3 and 19 was not
looked for. The hour's requests were billed $0.009920920. The ledger's own
interval accounts for $0.003943550 of that at the same rates, and the rest is
almost all the start of the server. AWS can add rows to an hour until the
billing month closes, so these figures are not final.

The same hour has a charge the ledger does not join: $0.000594789 of data
transfer out, for 0.0066 GB. The run was on a hosted CI runner, and the bill
charges its transfer at the internet rate. The region's profile prices
transfer at zero, which is right for a server in the bucket's region. For this
hour it leaves out a charge equal to 6 percent of the billed request cost.

The first run is not joined: its artifact does not record its hours, and the
workflow refuses it. The script can join it when the hours are given by hand.

An earlier run was compared with a bill by hand: weekly bench run 52142122005
of 2026-12-27. Its report counted 144 PUTs, 62,755 LISTs and 102,948 GETs,
and the bill rows of the bucket for that hour hold 144 `PutObject`, 62,755
`ListBucket` and 102,948 `GetObject`. The hour's only other request rows were
8 `ReadLocation`, which Ravel does not send.

### Savings, not ranked

The ledger points at these. None is ranked: a ranking waits until a run's
bill residual is explained. The join above leaves 3 and 19 requests, inside
its bands but with no sender named:

- the config read of every tenant prefix on every cycle;
- the cache warmup of every tenant prefix at each start;
- requests repeated inside one fold tick or maintenance pass;
- the erasure listing on every resolve.

The server has no counter of maintenance passes yet, and its fold counter
counts tenants folded and not ticks, so a ledger cannot give the cost per
cycle directly once more than one tenant is maintained. Each of these has an open
issue, named under [Background](#background).

### Repeating the measurement

A run leaves the table of requests by task, the unit costs, the background
share and the requests before the first scrape in its files, so a new run
replaces those without arithmetic by hand. Three things above are not in
`economics.md`. The per-cycle floor was read from the code and fitted on two
runs. The count of `fold` GETs that were answered not found is in the rows of
`ledger.json`, and the split of a start's requests by task is in
`before.prom`; read both by hand.

1. Dispatch `.github/workflows/cost-ledger-run.yml` with `store` set to `s3`,
   or run `scripts/bench/cost-ledger-run.sh` with the `RAVEL_S3_*` variables of
   a bucket of yours. The script's header says what it leaves in the bucket:
   it deletes nothing, so each run adds a tenant prefix, and the idle floor and
   the cost of a start grow with them.
2. Read `judged.md` of the run's artifact. It has the 22 figures of the
   workload with their bands. A run that fails one is not a measurement.
3. Read `economics.md`. Its first table judges figures that follow from
   the ledger and do not depend on how long the run lasted: the listings of one
   query's resolve (`--shards` + 1), the request cost of 1,000 queries, the
   share of it that is listings, and the attempts of ingest for each data
   object. It also checks that the ledger has no row twice. The run fails
   when one is outside its band. The first band is exact, so a change that
   adds a listing to every query's resolve fails here before a bill shows it.
   The other bands are wider: one more GET for each query, or one more request
   for each data object, stays inside them. The other tables are requests by
   task, the unit costs, the background share, and the requests before the
   first scrape.
4. Price with the region's rates. The script prices a second time when
   `COST_LEDGER_REGION_PROFILE` names a
   [store cost profile](operations/configuration.md); the workflow passes
   `scripts/bench/cost-profiles/s3-<region>.toml` when that file exists, and
   says so when it does not. `economics.md` then has a column for each profile.
5. Join the bill, six hours or more after the run: dispatch the same workflow
   with `bill_of_run` set to the run's id. It downloads the run's artifact and
   the billing export and runs `scripts/bench/cost-ledger-run.sh bill`, which
   calls `cost ledger --bill` over the hours in `run.txt`. The job fails when
   what is left of a residual is outside its band. The bands are in the
   script's header; they were predicted before the first join, which was inside
   both. The export has
   to be one that overwrites its files with each delivery: the job refuses a
   month that holds files in more than one directory. Join only hours
   in which nothing else used the bucket: the weekly bench does, on its
   schedule.

To compare two runs, compare the judged figures and the unit costs. Compare
the background tasks only between runs on a bucket with the same number of
tenant prefixes, and only as the per-cycle floor above: their totals follow
the length of the run. `cost-ledger-run.sh economics DIR` writes the tables of
a downloaded run again, and needs no store.

## Limits of a modeled cost

Except for the billed amounts under [The bill](#the-bill), every dollar figure
in this guide is computed from counted requests and counted bytes multiplied
by a published list price or, in the eu-central-1 column, by the rates of a
bill. That section has the two comparisons of counts with
a bill so far.
Two assumptions sit under any such figure, and either can move it:

- The **price sheet**. The figures here use us-east-1 list prices for PUT,
  GET, and transfer, except the eu-central-1 column of
  [the measured run](#a-measured-run-on-real-s3). A different region, a negotiated rate, the per-request
  price of a different provider, or an egress charge that the list model omits
  all change the total. The change is sometimes enough to flip which lever is
  cheapest, as the same-region-versus-egress reversal above shows.
- The **workload**. Tenant count, signal mix, and query shape are inputs to
  the formula and the per-query accounting, not constants. A projection tuned
  for one corpus predicts a different bill on another.

The counted requests and bytes are real. They come from the object-store call
counters and the per-query fold, not from a guess. The dollars are a model
laid over those counts.

Use a projection to compare levers and to size a deployment before the first
invoice. Then reconcile it against a real bill once traffic is flowing. Treat
a persistent gap between the two as a signal that one of the two assumptions
no longer holds.

## Measured envelope

The weekly `bench-s3` workflow runs one load point against real S3 in
eu-central-1: `bench_report --store s3 --shards 4 --target-series 1000
--points-per-sec 50000 --duration-secs 10`, with a 500 ms flush delay, on a
shared `ubuntu-latest` hosted runner. The table gives the minimum and maximum
over five runs of it, all dispatched on 2026-12-27: runs 52134813132,
52137062592, 52138843618, 52140127708 and 52142122005. Latencies are in
milliseconds, rounded to the whole millisecond.

| figure | min | max |
|---|---:|---:|
| `ingest.strict_ack_latency_ms.p50` | 773 | 1,035 |
| `ingest.strict_ack_latency_ms.p95` | 1,043 | 1,585 |
| `ingest.strict_ack_latency_ms.p99` | 1,367 | 1,986 |
| `query.warm_latency_ms.p50` | 1,235 | 1,844 |
| `query.warm_latency_ms.p95` | 1,321 | 2,146 |
| `query.warm_latency_ms.p99` | 1,330 | 2,226 |
| `query.cold_latency_ms.p50` | 1,601 | 2,460 |
| `s3_requests.put` | 144 | 152 |
| `s3_requests.get` | 101,659 | 112,825 |
| `s3_requests.list` | 62,755 | 62,755 |

This is a range at one load point on a shared hosted runner, comparable only
to runs of the same lane. It is a range rather than one run because the five
runs disagree by up to 34 percent on strict-ack p50 at the same load point.

Do not read these request counts as what the product issues for this load.
Most of them are the bench harness's own: it checks that every acknowledged
write is visible, once per commit token and once per receipt, and it polls a
listing. Each run's report splits its requests by the task that issued them.
On every one of the five runs, 62,650 of the 62,755 LISTs are the harness's:
50,000 from the per-token check, 12,500 from the per-receipt check and 150
from the listing poll. The other 105 are not attributed to a task yet; they
are 5 LISTs for each of the run's 21 queries. Of the GETs,
99,911 to 111,017 are the harness's and 1,734 to 1,808 are not. Every PUT is
ingest's. The earlier envelope, of 2026-09-07 to 2026-10-05, left open why
about 50,135 LISTs sat beside 128 PUTs. Its reports carry no split, but the
per-token check alone issues 50,000 LISTs on each of these runs.

Three things in it are unexplained and tracked as an open issue, named under
[Background](#background); do not read them as expected behaviour:

- PUT differs from run to run at one load point: 144 to 152 on these five
  runs, and 128 on each of the five scheduled runs of 2026-09-07 to
  2026-10-05.
- The harness's per-token check issues about 9.0 to 9.9 GETs per resolve on
  these runs, and more on the runs with more PUTs. The first three runs of
  September 2026 issued 47,205 to 50,285 GETs in all, which is at most about
  4.7 to 5.0 per resolve if they made the same 10,000 resolves.
- 506 matched series against `--target-series 1000` on every run.

The runs, the computed envelope and its provenance are in
[bench/baselines/s3-envelope.json](../../bench/baselines/s3-envelope.json).
Each weekly run is compared against it by `scripts/bench-s3-compare.py`. The
job fails when an exact, count or byte figure is outside its band, missing or
present twice; the latency figures warn and never fail it.

## Background

The two-object commit protocol and request-cost reduction through flush
cadence and ingest affinity: ADR-0076. The idle flush byte floor, the
sub-floor hold, and the buffered-mode durability window it widens: ADR-1737.
Per-query cost accounting and the `/metrics` cost family: ADR-0044. The read-side request-cost knob and its
whole-versus-ranged routing: ADR-0904. The read-side request budget derived
from shard count and cadence: ADR-0075. Fetch concurrency: ADR-0088. The
cost-based-versus-latency-first fetch policy and its measured trade: ADR-1196.
The store cost profile, and the resolution that turns a fetch policy into the
byte quantities the fetch layer runs on, including the precedence an explicit
`--logs-request-cost-bytes` takes over a derived rate: ADR-0996. The three
unexplained items in the measured envelope: issue #2686. The cost ledger, the
task that each store request is counted under, the run on real S3, and the
rule that savings are ranked only after a run's bill residual is explained:
ADR-5559. The config read of every tenant prefix on every cycle, and the cache
warmup of every tenant prefix at a start: issue #5683.
Requests repeated inside one fold tick or maintenance pass: issue #5684. The
erasure listing on every resolve: issue #5685. Counters of maintenance passes
and fold ticks: issue #5686.
