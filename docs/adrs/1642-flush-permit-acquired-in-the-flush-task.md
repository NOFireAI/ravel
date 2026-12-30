# ADR-1642: acquire the flush permit inside the flush task

Status: Accepted (2026-09-12). Amended 2026-09-20 (issue #1740, see
"Amendment: the queued-flush cap" below), 2026-10-03 (issue #1916, see
"Amendment (2026-10-03): the deferral cap" below) and 2026-10-03 (issue
#2410, see "Amendment (2026-10-03): the scan-set check at flush open" below),
2026-10-03 (issue #2438, see "Amendment (2026-10-03): the zero deferral cap
refusal binds the library entry" below), 2026-10-04 (issue #2429, see
"Amendment (2026-10-04): the hand-back also fires on a generation mismatch"
below), 2026-10-04 (issue #2465, see "Amendment (2026-10-04): every
startup cadence check binds the library entry" below), 2026-10-05 (issue
#2600, see "Amendment (2026-10-05): the hand-back counts are exported"
below), and 2026-10-10 (issue #1921, ADR-2708 D3, see "Amendment
(2026-10-10): a per-tenant flush share and an hour-bounded grant deadline"
below), and 2026-11-17 (issue #4363, see "Amendment (2026-11-17): the
stale-view hold is bounded by the flush lifetime" below). Supersedes ADR-0067
decision 2. Issues #1292, #1641, #1740, #1916, #2410, #2438, #2429, #2465,
#2600, #1921, and #4363.

Amends: ADR-0052 (section 4, the writer's scan-set check), ADR-1737 (the slack test)
Supersedes: ADR-0067 (decision 2)
Amended-by: ADR-2708

## Context

ADR-0067 decision 2 bounds in-flight flushes per shard with a
`max_inflight_flushes` semaphore and states where the wait for it happens:
"When the bound is reached the actor's flush trigger blocks, and backpressure
propagates through the bounded channel exactly as today."

Blocking the flush trigger blocks the actor, and the actor is the shard's only
task. Its loop has three arms: receive from the shard channel, the age-flush
tick, and reaping finished flush tasks. A wait taken inside the flush trigger
suspends all three at once. So at the bound a shard stopped draining its
channel, stopped firing age triggers, and stopped reaping, for as long as the
oldest in-flight flush took.

That couples tenants that share a shard. Object keys are tenant-prefixed and
S3 throttles per key prefix, so a `503 SlowDown` is normally confined to the
one tenant whose prefix is hot. Under decision 2 as written it was not: the
throttled tenant's flush held the permit, the next flush trigger parked the
actor, and every co-resident tenant's buffered data stopped moving, including
tenants whose own prefixes were healthy and whose age triggers were due. The
effect is not bounded by `max_flush_delay`: the age tick that would enforce it
is one of the arms that stopped.

All three ingest pipelines (metrics, logs, spans) are built on the same actor
shape and all three had the same wait in the same place.

## Decision

1. **The `max_inflight_flushes` permit is acquired inside the spawned flush
   task, not on the actor.** At a flush trigger the actor still does what
   ADR-0067 decision 1 says it does: it pins the flush identity, moves the
   tenant buffer and its waiters into a flush task, and spawns it. It does not
   wait for a permit. The spawned task's first action is to acquire, so at the
   bound the task parks and the actor returns to its loop. `seq` allocation
   order is unaffected: identity and `seq` are pinned on the actor, in
   submission order, before the spawn, so the `seq` a flush carries still
   reflects arrival order. Publication order is not preserved. The permit is
   now acquired inside the spawned tasks, which race to reach the acquire, so
   even at `max_inflight_flushes = 1` two flushes of one shard can publish
   their commit records in an order other than `seq` order, where the on-actor
   acquire published them strictly in `seq` order (at one permit it granted the
   permit to the next flush only after the previous one had committed). This is
   an accuracy correction, not a durability or read defect: `seq` is monotonic
   per `(writer_id, epoch, shard)` with gaps permitted, and completeness is
   never inferred from `seq` continuity (docs/catalog-and-mvcc.md), so an
   out-of-`seq` publication is a reordering of independently visible commits,
   not a gap. This applies to all three pipelines.

2. **Backpressure at the bound propagates through the ADR-0069 ingest byte
   budget, not through the bounded channel.** A flush holds its byte charge
   from the moment its buffer leaves the actor until the flush completes,
   waiting for a permit included. A shard wedged on a throttled prefix
   therefore accumulates charges, and `try_charge` sheds new writes with
   `BufferBudgetExceeded` once they reach the ceiling. When the budget is
   configured (`--max-ingest-buffer-bytes`, default `Bounded(512 MiB)`) that
   shed is the memory bound at the bound. It is not unconditional: the flag's
   `0` value maps to `Unlimited`, under which `try_charge` never sheds
   (`crates/ravel-ingest/src/budget.rs`), so an operator who disables the
   budget also disables this bound and nothing but host memory limits the
   spawned-but-waiting flush queue under a sustained stall. The consequence
   below states what holds in each configuration. The bounded channel remains
   backpressure for its own
   case, an actor busy in on-actor work, which after this change is merge,
   pin, and the drains that await in-flight flushes.

3. **The in-flight gauge counts a flush from the moment its buffer leaves the
   actor.** The increment happens on the actor, paired with its decrement in
   one RAII value, so a flush still waiting for a permit is counted. It holds
   a whole flush window of memory and an ADR-0069 charge exactly as an
   executing flush does, and that memory is what this ADR's consequence below
   is about. The consequence is that the gauge can exceed
   `max_inflight_flushes` for a shard, which under ADR-0067 it could not.

```mermaid
flowchart LR
    subgraph actor [shard actor: never waits for a permit]
        A[drain channel] --> B[merge into TenantBuf]
        B -->|size or age trigger| C[pin identity, move buffer, spawn]
        C --> A
    end
    C --> T1[flush task 1]
    C --> T2[flush task 2]
    C --> T3[flush task 3]
    T1 --> S{{acquire\nmax_inflight_flushes}}
    T2 --> S
    T3 --> S
    S --> F[encode, data PUT, commit PUT, ack]
    F --> OS[(object store)]
    T2 -. charge held while waiting .-> BB[[ADR-0069 byte budget]]
    T3 -. charge held while waiting .-> BB
    BB -. sheds new writes at the ceiling .-> A
```

## Consequences

- ADR-0067's consequence "Memory per (shard, tenant) rises by up to
  (`max_inflight_flushes` - 1) flush windows" no longer holds and is replaced
  by: memory per shard rises by one flush window per spawned flush, and the
  number of spawned flushes is not bounded by `max_inflight_flushes`, because
  a flush is spawned whenever a trigger fires rather than whenever a permit is
  free. What bounds that count depends on the byte-budget configuration, and
  the change removed the one bound that held regardless of it:
  - Under the default `Bounded(512 MiB)` budget the bound is the ADR-0069
    process-wide byte budget, which holds every in-flight flush's charge and
    sheds new writes at the ceiling, so a sustained stall stops admitting new
    bytes before the queue can grow without limit.
  - Under `Unlimited` (`--max-ingest-buffer-bytes 0`) `try_charge` never sheds,
    so nothing bounds the spawned-but-waiting flush queue except host memory. A
    sustained stall on a throttled prefix can queue flush tasks until the
    process runs out of memory. Before this change the on-actor acquire plus
    the 256-deep bounded channel bounded that memory whatever the budget was
    set to, at the cost of the cross-tenant coupling this ADR removes; the two
    cannot both hold, because a bound that fired without parking the actor or
    shedding would have to be one of those two, and shedding under `Unlimited`
    contradicts what `0` means everywhere else in this crate. Disabling the
    budget is therefore an explicit opt-out of this memory bound, consistent
    with every other `0`-means-no-limit ceiling in ingest; operators who set it
    accept unbounded buffered flush memory under a long stall.

    Amended by issue #1740: ORDINARY triggers (neither `Manual` nor fired on
    a buffer over its memory backstop) are now bounded by
    `max_queued_flushes` under every budget setting. The queue as a whole is
    NOT bounded by any count. Every trigger on a buffer over its backstop is
    exempt from the cap, each exempt spawn consumes that buffer so the tenant
    can cross again and spawn again, and nothing caps how many buffers are
    over the backstop at once or how many times each crosses. Under a
    `Bounded` byte budget an exempt window stays charged until its PUTs
    complete, so the accumulation drives the gauge to the ceiling and
    admission sheds: the byte ceiling, not a count, is what bounds it. Under
    `Unlimited` (`--max-ingest-buffer-bytes 0`) nothing sheds behind the
    backstop, so with the store stalled the exempt path is bounded only by
    how long the stall lasts, and "nothing bounds the spawned-but-waiting
    flush queue except host memory" still holds for it. What `Unlimited`
    opts out of is the process-wide bound on the sum of buffered rows
    waiting in the tenant maps; each individual buffer is still bounded by
    that backstop, which is why the exemption exists. See the queued-flush
    cap amendment below.

  `max_inflight_flushes` keeps its other meaning unchanged: it is the
  concurrency of flushes actually executing against the object store, and so
  the bound on concurrent PUTs and on encode memory in flight.
- The in-flight gauge can read above `max_inflight_flushes` for a shard. An
  alert or dashboard that treated the bound as the gauge's ceiling reads the
  queue depth of waiting flushes as if it were oversubscription. The gauge
  minus `max_inflight_flushes`, floored at zero, is that queue depth.
- A stalled flush no longer fills the shard channel, so a full channel is no
  longer a symptom of a stalled object store. It stays a symptom of an actor
  busy merging, or of one awaiting in-flight flushes in a drain.
- The actor does still park awaiting in-flight flushes, in the drains that
  must complete before they answer: an explicit flush-all, shutdown, and
  channel close. Those are bounded by `max_flush_lifetime` and are requested
  work, not a side effect of the bound being reached.
- The per-shard skew accounting changes meaning for one of its three spans.
  The permit wait is no longer time the actor spent, so it is no longer
  subtracted from the on-actor span, and it is now a sum over concurrently
  waiting tasks: at one permit with three flushes queued it accrues the whole
  queue, not one refusal, and it can exceed wall time. The on-actor span
  becomes pure merge-and-pin work.
- ADR-0067 decisions 1, 3, and 4 are unaffected. Decision 3's specific delay
  figures were already superseded by ADR-0076 and are not revisited here.

## Rejected alternatives

- **Keep the acquire on the actor and use `try_acquire`, skipping the flush
  when no permit is free.** The trigger that fired is a size or age trigger,
  so skipping it either loses the trigger (the buffer keeps growing past
  `target_bytes`, and an age-triggered tenant misses its visibility deadline
  with nothing to retry it until the next tick) or needs a re-trigger
  mechanism that is the queue this ADR already has, written less explicitly.
- **Drop the semaphore and let every trigger flush immediately.** The bound
  is what keeps concurrent PUTs and encode memory explicit per shard. Moving
  the wait off the actor keeps it; removing it makes object-store concurrency
  a function of arrival rate.
- **A permit per tenant instead of per shard.** It removes the cross-tenant
  coupling by making the bound unenforceable in aggregate: the shard's
  concurrent PUT count would then scale with its tenant count, which is the
  thing `max_inflight_flushes` exists to bound.
- **Bound the spawned-but-waiting queue with its own limit.** A second bound
  would need its own policy for what happens when it is reached, which is
  either the on-actor wait this ADR removes or a shed. Shedding is already
  what the ADR-0069 byte budget does, against the quantity that actually
  matters (bytes held), rather than against a count of flushes whose sizes
  differ. This is why the `Unlimited` exposure in the consequences is
  documented rather than fixed with a count bound: a count bound that also
  sheds under `Unlimited` would make `0` shed, which contradicts its meaning,
  and one disabled under `Unlimited` alongside the byte budget would leave the
  same exposure. The only bound that fires without the on-actor wait is a shed,
  and shedding is what an operator turns off by setting `0`.

  Amended by issue #1740. That last sentence is wrong: it enumerates two
  policies for a reached bound and there is a third, refusing the trigger
  and leaving the rows buffered. See the queued-flush cap amendment below,
  which adopts the count bound this bullet rejected.

## Amendment: the queued-flush cap (issue #1740)

<!-- amendment-applies: sections="Consequences|Rejected alternatives" pointer="queued-flush cap amendment" -->

The `Unlimited` exposure in the consequences above is now bounded by a count,
`IngestConfig::max_queued_flushes` (default 8, per shard). Before spawning a
flush the actor compares its spawned-but-unreaped flush count against the cap,
and at the cap it refuses the trigger instead of spawning. The refused buffer
goes back into the tenant map exactly as it arrived: rows, waiters, byte
charges, and the trigger bookkeeping including `oldest_arrival_ns`, so the age
clock is not reset and the next tick re-fires the same trigger once a flush has
been reaped. Nothing is acked and nothing is dropped.

This is the policy the "bound the spawned-but-waiting queue with its own limit"
bullet above ruled out, and that bullet's reasoning was incomplete. It held that
a second bound must resolve to either the on-actor wait this ADR removes or a
shed. Refusing a trigger is neither. The actor does not wait: the comparison is
a `JoinSet::len()` read and the refusal returns to the select loop immediately,
so the channel arm, the age-tick arm, and the reap arm all keep running, which
is the whole property this ADR bought. The write is not shed either: the rows
are still buffered, still charged, and their waiters are still pending, so a
write that would have been acked is still acked, one tick later. So `0` does not
come to mean "shed", and the exposure is bounded regardless of the byte budget's
setting.

What the cap does change is the deadline. A deferred age trigger misses
`max_flush_delay` by however long the shard stays at the cap, which is the cost
the first rejected alternative names for a `try_acquire` skip. The difference is
that this skip has the re-trigger mechanism that alternative said it would need:
the age tick fires every `flush_tick` against an unreset `oldest_arrival_ns`, so
a refused trigger is retried on the next tick with no new write required. The
trade is a bounded visibility delay under a sustained stall against an unbounded
queue under the same stall, and a stall long enough to fill the queue has
already missed the deadline on the flushes ahead of it.

`FlushTrigger::Manual` is exempt. Manual is what every drain path uses
(`flush_all` for an explicit flush, shutdown, and channel close), and those
loop until the tenant map empties. A refused Manual trigger would therefore
either spin or leave residue, and residue on the shutdown path is acknowledged
data that never reaches the object store. Drains are also the one place the
actor is permitted to park on in-flight flushes, so the queue they add is
bounded by the drain itself.

A trigger on a buffer that has crossed its per-(shard, tenant) memory backstop
(`buffer_memory_backstop_bytes`: `max(target_bytes, min(64 MiB, ceiling / 8))`)
is exempt too, whatever the trigger kind. The first cut of this cap refused
every non-Manual trigger, including the backstop crossing, which was wrong in
the direction that matters. That backstop is the only bound on ONE buffer's
resident memory: `target_bytes` is an object-size estimate, not a memory one,
and on a label-heavy series the two differ by more than an order of magnitude,
which is why the backstop exists. Under `Unlimited` nothing sheds behind it.
So with the store stalled and a shard at its cap, refusing the crossing left
one tenant's buffer growing past 64 MiB with nothing to stop it: the cap
turned a bounded queue of flush tasks into an unbounded buffer, which is a
worse failure than the one it was added to fix. A flush window is bounded and
drains itself; a buffer under a sustained stall is neither.

The exemption is therefore deliberate, and it means the queue CAN exceed
`max_queued_flushes`. Each exempt spawn consumes the whole buffer it fires on,
and the only re-insert path is the ordinary one, so a tenant crosses its
backstop again only after buffering another backstop's worth: the exempt
windows ACCUMULATE, one per crossing, rather than standing at one per buffer
currently over its backstop. The queue therefore grows as fast as memory
fills rather than with the flush cadence, which is slower, not bounded. What
bounds the accumulation depends on the byte budget. Under a `Bounded`
`--max-ingest-buffer-bytes` a queued flush stays charged until its PUTs
complete, so the exempt windows drive the gauge to the ceiling, admission
sheds, and the refill that would spawn the next one stops: the ceiling is the
bound. Under `Unlimited` (`--max-ingest-buffer-bytes 0`) nothing sheds behind
the backstop, and with the store parked the exempt windows are bounded only by
how long the stall lasts. One buffer's own resident memory stays bounded by
the backstop on either arm, and the ordinary queue stays bounded by
`max_queued_flushes` on either arm.

Operators size the steady state from `max_queued_flushes`. Under a `Bounded`
budget the headroom for the overshoot comes from the byte ceiling; under
`Unlimited` there is no figure to size it from, which is the reason to run a
ceiling on any host where the store can stall. Read the two metrics together
to tell the cases apart: a `flushes_queued` above the cap with
`flush_trigger_deferred` flat is the exemption (memory pressure), while
`flush_trigger_deferred` rising is the cap (a stalled store).

Two per-shard metrics make the cap observable: `flushes_queued`, a gauge of the
spawned-but-unreaped count the cap tests, and `flush_trigger_deferred`, a
counter of refused triggers. Both are on `ShardSkewStats`, for all three
pipelines, and both are EXPORTED on `ravel-server`'s `/metrics` as
`ravel_ingest_queued_flushes` and `ravel_ingest_flush_trigger_deferred_total`,
labelled by `{mode, signal}`, so the alarm below is a scrape rule and not a
library reading. A nonzero `flush_trigger_deferred` rate means a shard is at
its cap and its tenants' visibility deadlines are slipping; it is the signal
that the object store, not ingest, is the thing to look at.
Since ADR-2708 D3 a tenant at its per-tenant flush share is refused through
the same path and counted on the same counter, a tenant with no flush in
flight is never refused by the cap, and an object-size backstop is exempt like
the memory backstop (see the flush share amendment below).

The consequence bullets above are unchanged except in their bound. Memory per
shard still rises by one flush window per spawned flush, and the in-flight gauge
can still read above `max_inflight_flushes`; what is new is that the ORDINARY
triggers are bounded, under any byte-budget setting, by `max_queued_flushes`.
The gauge as a whole is `max_queued_flushes` plus the accumulated exempt
windows, which a `Bounded` byte budget bounds through its shed and which
`Unlimited` does not bound at all while the store is stalled. Buffered memory
is not bounded by this cap either: a shard at its cap keeps merging new writes
into tenant buffers. Per buffer that is what the memory backstop bounds, which
is why the backstop is exempt from the cap; in sum across tenants it is what
the byte budget bounds and what `Unlimited` still opts out of.

The cap is `--max-queued-flushes` (`RAVEL_MAX_QUEUED_FLUSHES`) on
`ravel-server`. `Cli::validate` rejects `0`. A `--max-inflight-flushes` above
the cap is NOT rejected: `Cli::resolve_flush_concurrency` raises the effective
cap to the permit count and logs a warning naming both numbers. Effective
per-shard flush concurrency is the lower of the two, because a refused trigger
never spawns a task to take a permit, so the raise is what keeps the permits
the operator configured reachable. A refusal was the first cut and was wrong
for a deployed cluster: `spec.gateway.maxInflightFlushes` is settable on the
`RavelCluster` CRD and renders onto the gateway Deployment verbatim, while the
CRD has no field for the queue cap, so any cluster running more than eight
permits would have crash-looped every gateway pod on upgrade with no
custom-resource edit able to recover it. Lowering the permit count instead
would have discarded configured concurrency silently.

### The deferral moves the ingest hour, and stays that way (issue #1916)

This subsection is amended: the deferral is now bounded, and the gap it
records as open is closed for every acknowledged strict-mode write. See the
deferral cap amendment below.

The cap has a consequence beyond the deadline slip above. The ingest-hour
bucket a flush pins is read when the flush OPENS, so a deferred flush pins the
hour it finally opened in rather than the hour its refused trigger fired in.
The deferral's own length therefore lands in the span between a record's
routing and its bucket, which is what `ravel_catalog::FLUSH_BOUND_SLACK_HOURS`
(2h) bounds for the read side. A deferral is unbounded in both directions: one
round waits for a queued flush to leave the `JoinSet`, up to
`max_flush_lifetime` under a stalled store, and `flush_aged` retries in
`HashMap` order with no fairness, so the number of rounds is not bounded
either. At the shipped defaults one round alone is `40s + 3600s + 3600s =
7240s` against 7200s. A straggler deferred at the cap during a shard-count
decrease can land in an ingest hour the retiring generation's scan set no
longer covers.

This amendment does NOT close that, and the reason is the decision worth
recording, because the closing move is not the one it looks like.

Pinning the bucket before the cap check and carrying it across the deferral
returns the routing-to-pin span to `max_flush_delay_idle` and needs no change
to the frozen constant, which is why it is the obvious fix. It is the wrong
one: it moves the same unbounded overrun to the other side of the flush, onto
the catalog's sealed-hour watermark. The catalog seals an ingest hour `H` once
`max_flush_lifetime + clock_skew_allowance + fold_safety_margin` have passed
since `H` ended, 4800s at the shipped catalog defaults. That margin is the
budget for the span between a flush pinning `H` and its commit record landing,
and it is sized for one flush lifetime BECAUSE the pin is taken at flush open.
A carried pin spends the deferral out of it instead. A trigger firing at the
end of `H` leaves the whole 4800s and no more, while one deferral round costs
up to `max_flush_lifetime` (3600s) and the flush it then opens gets its own
3600s before abandonment: 7200s against 4800s, with a single round.

The two failures are not comparable in severity, which is what decides it. A
record past the scan slack is invisible to the retiring generation of a
shard-count decrease, for the width of that window, and a commit token minted
for it still resolves. A record in a sealed hour is never read again at all:
resolution starts its listing at `watermark_hour + 1`, so the folded snapshot
is all that represents `H` from then on and it was written without that record,
and the fold watermark only moves forward, so nothing re-folds `H`. The
seal-divergence check classifies it `missing`, and that check detects and
reports; it never repairs.

Raising `FLUSH_BOUND_SLACK_HOURS` is not available either. It is a frozen
read-side contract (ADR-0052 section 3), and no fixed value bounds an unbounded
number of deferral rounds in any case.

So the gap stays open and documented rather than half-closed (closed since by
the deferral cap amendment below), and what closes
it is bounding the deferral itself: a cap on rounds, a ceiling on total
deferral age, or a policy that converts a long deferral into something other
than a retry. That is a decision about the cap's own policy, not about either
constant, and it is issue #1916.

Three tests in `ravel_ingest::shard::tests` hold this in place rather than
leaving it to the prose. `a_deferred_flush_takes_the_ingest_hour_it_opened_in`
pins where the bucket comes from, driving a real refusal across an ingest-hour
boundary. `a_deferred_flush_can_overrun_the_flush_bound_slack` (renamed and
inverted by the deferral cap amendment below) defers three
ingest hours against the two-hour constant on a live shard actor and asserts
the overrun, naming this issue and the documents to update in its failure
message. `carrying_a_pre_deferral_pin_would_write_into_a_sealed_hour` holds the
4800s arithmetic against `ravel-catalog`'s own margin constants, so raising one
of them re-opens the question here rather than silently making the rejected fix
look safe. The first two are behavioural on purpose: the arithmetic-only guard
they replaced restated the terms someone believed the code produced and passed
whether or not a deferral reached the pin, which is how this shipped green.

## Amendment (2026-10-03): the deferral cap (issue #1916)

<!-- amendment-applies: sections="Amendment: the queued-flush cap (issue #1740)" pointer="deferral cap amendment" -->
<!-- amendment-supersedes: phrase="`a_deferred_flush_can_overrun_the_flush_bound_slack`" pointer="deferral cap amendment" -->

The queued-flush cap's deferral now has a refusal point. A refused trigger
that stays deferred for the deferral cap makes its shard refuse new writes;
the trigger itself stays deferred until a slot frees, so rows already in the
buffer are not bounded (see the list of what this does not bound below). No
strict-mode write is acknowledged
from a flush that opens past it, and a shard whose oldest deferral reaches it
refuses every new write, in both write modes, until that flush opens, instead
of deferring another round with new work piling in behind it.

**The cap.** `IngestConfig::flush_deferral_cap_ns()` is what the read-side
slack leaves a row once the rest of that row's span is paid for:

```
cap = FLUSH_BOUND_SLACK_HOURS * 1h - max_flush_lifetime - flush_trigger_age_bound
flush_trigger_age_bound = max(max_flush_delay, max_flush_delay_idle,
                              widest adaptive ceiling) + flush_tick
widest adaptive ceiling = strict_visibility_budget_ns - put_retry_base_delay
                          (only with adaptive_flush_delay on)
```

The derivation follows the rows the cap protects. The strict ack deadline
the server applies is a fixed 10 s, so in production the rows a long deferral
puts at risk are buffered rows, not strict ones. `flush_trigger_age_bound`
(`IngestConfig::flush_trigger_age_bound_ns()`) is the largest age any buffer
reaches before its flush trigger fires, leaving out the sub-floor hold: the
fast clock `max_flush_delay` (a buffer with a strict waiter, or one already
worth a PUT), the idle clock `max_flush_delay_idle` (a buffered-mode buffer
under `min_flush_bytes`), or, on the metrics actor with adaptive delay on, the
corridor ceiling, whose widest value is the visibility budget less the retry
headroom at a zero PUT round trip. The age check runs on a tick, so add one
`flush_tick`. A row outside the sub-floor hold has waited at most that long
when its buffer's deferral starts, or none at all if it arrived after the
deferral started. A strict waiter is acknowledged only from a flush that opens
less than the cap after the deferral's start, and the flush then has its
`max_flush_lifetime`, so an acknowledged strict row's routing-to-pin span plus
the flush lifetime is below `flush_trigger_age_bound + cap + max_flush_lifetime
= FLUSH_BOUND_SLACK_HOURS`, the span ADR-0052 section 3 sized the slack for.
For a buffered row the same sum bounds when the backpressure starts: the shard
refuses every new write from the instant its oldest deferral reaches the cap,
while a flush opening at that instant would still fit every row of a deferred
buffer outside the sub-floor hold inside the slack. At the shipped defaults the
cap is `7200s - 3600s - (40s + 0.2s) = 3559.8s`. A non-zero `idle_flush_byte_floor`
leaves it at 3559.8s: the sub-floor hold of ADR-1737 is not a term, since it
already spends `max_flush_lifetime` and counting it would make the cap 0
whenever the floor is set, refusing every write on the first full queue. With
adaptive delay on at the defaults the corridor ceiling (2.4s) is below the
idle clock, so the bound stays 40.2s and the cap 3559.8s; the adaptive term
lowers the cap only once its ceiling passes `max_flush_delay_idle`. The log
and span actors use the same cap. It saturates at 0 for a configuration whose
own bounds already spend the slack. The constant is unchanged.

**What is tracked.** Each tenant buffer carries the time of its first refusal
across every later one, and each shard keeps the oldest of those and publishes
it to the router through a per-shard at-cap flag, which the actor sets on a
refusal and clears once every deferred buffer has opened. Nothing new is
persisted.

**The backpressure.** When the oldest deferral on a shard reaches the cap:

- The router refuses every new write routed to that shard before enqueue,
  from any tenant and in both write modes, with a dedicated retryable error,
  `DeferralCapReached` (`WriteError`, `LogWriteError`, `SpanWriteError`), whose
  message names the deferral cap. Nothing is buffered and its ADR-0069 byte
  charge is refunded. This is the only place a buffered-mode write can be
  refused, since the router acknowledges it at enqueue, before the shard actor
  sees it. The flag carries the deferral start rather than a bare bit, so the
  router compares it with its own clock reading and sees the cap the instant it
  is reached, not at the actor's next tick. The shard actor refuses a
  strict-mode append that was enqueued just before the cap the same way.
  Every gateway that maps ingest errors maps it like `BufferBudgetExceeded`:
  HTTP 429 with `Retry-After`, gRPC `RESOURCE_EXHAUSTED`. `BufferBudgetExceeded`
  is not reused, because its contract is a shed by the byte budget with no
  shard touched.
- The strict-mode waiters already riding a buffer whose deferral has reached the
  cap are answered at the refusal or flush open that finds it there, with the
  existing outcome-unknown `Abandoned` (503), not with a refusal. Their rows
  are still written, unacknowledged, by the flush that opens past the cap, so
  a client retry writes them twice. For metrics
  the query-time dedup by `(series_id, ts)` collapses the copy; logs and spans
  have no query-time dedup, so there the retry is the same at-least-once
  duplication a lost acknowledgement already produces
  (docs/consistency-model.md "Duplicates and idempotency").
- A multi-shard strict write whose capped shard fails after a sibling shard
  committed answers `PartialWrite` carrying the siblings' tokens, which the
  gateways map to 503 like every partial multi-shard commit. The router's
  pre-enqueue check refuses the whole write before any shard is sent anything,
  so this arises only from the shard-side refusal or a stripped waiter.
- `ravel_ingest_deferral_cap_refused_total`, by `{mode, signal}`, counts the
  refused writes, fed from each pipeline's ingest metrics the way the other
  ingest counters are. The first refusal of each cap episode logs once at WARN
  with the signal, shard and cap.
- A dead shard is not held at the cap. The router checks whether the shard's
  actor is dead or its mailbox closed before the cap check, so a shard whose
  actor panicked while a flush was deferred gives the dead-shard answer
  (`ShardUnavailable`), and the metrics router respawns it, rather than
  `DeferralCapReached` for as long as the process runs. Each actor also clears
  its deferral start from the flag when it exits, by return or by panic.
- The shard accepts again once every buffer that reached the cap has opened.
  That needs a queue slot, so in practice it is when the queue drains below
  `max_queued_flushes`. The oldest deferral is recomputed on every age tick and
  drain, and lowered on every refusal, so between ticks it can only read older
  than the truth, which errs toward refusing.

**Oldest first.** `flush_aged` used to retry due buffers in `HashMap` order, so
a freed slot went to an arbitrary tenant and a deferred buffer could lose every
round. Deferred buffers now go first, ordered by deferral start rather than by
oldest row, then the rest by oldest row. A deferred buffer is also always due,
whatever its own age threshold: a size trigger can be refused on a buffer still
far below its age threshold, and answering its waiters can raise its threshold
from `max_flush_delay` to the idle tier, and it must not wait either out while
holding the shard at the cap.

**What this does not bound.** Four things, stated so the guarantee is not
read wider than it is. The first three no longer cost visibility: the
scan-set amendment below keeps their rows inside the read-side scan set
however late their flush opens. The fourth stands.

- Buffered-mode rows held under a non-zero `idle_flush_byte_floor`. The
  sub-floor hold is left out of `flush_trigger_age_bound`, so a sub-floor
  buffer has spent the whole slack on its hold before any deferral starts, and
  a deferral then pins it late enough to be invisible to the retiring
  generation of a shard-count decrease.
- Strict-mode writes that already timed out (`AckTimeout`). The caller already
  has its outcome-unknown answer, so withholding the acknowledgement protects
  nothing, and the rows are written by whichever flush opens, inside the cap or
  past it.
- Rows acknowledged in buffered mode before the shard reached the cap. The
  refusal stops new writes joining a stalled shard, but those rows still wait
  for a queue slot, so their flush can open past the cap and pin late. Under a
  `Bounded` byte budget the ceiling still bounds how much of it accumulates.
- The wall-clock length of a deferral. A buffer at the cap still waits for a
  queue slot. What the cap bounds is what gets acknowledged, and how much new
  work joins the queue behind a stall.

**Rejected: forcing the flush past the queue cap.** Spawning the capped buffer
regardless of `max_queued_flushes` would pin its bucket in time, but it is the
unbounded queue the queued-flush cap amendment above closed: every forced spawn
holds a flush window of memory and a byte charge, and under `Unlimited` nothing
else bounds them while the store is stalled. It would also not get the flush to
the store sooner, since it parks on the same `max_inflight_flushes` permits as
the queue ahead of it, and a forced flush that waits out its flush-open
deadline is abandoned and drops already-acknowledged buffered-mode rows. A
late pin is a visibility window on one resharding path; an abandonment is
loss.

**Rejected: widening the slack.** `FLUSH_BOUND_SLACK_HOURS` is a frozen
read-side contract (ADR-0052 section 3), and changing it needs its own ADR and
a version bump. It would not help in any case: without a cap no fixed value
bounds an unbounded number of rounds.

**Tests.** In `ravel_ingest::shard::tests`, the overrun test is renamed
`a_deferred_flush_is_never_acked_past_the_flush_bound_slack` and inverted: on a
live shard actor with a 90 minute lifetime, whose cap is a nonzero 1759.99s,
a one-hour deferral is answered `Abandoned` rather than acknowledged, and a
deferral just inside the cap is acknowledged with its routing-to-pin span plus
the lifetime inside the slack. `config::tests` pins the cap at the defaults,
with a non-zero idle floor, and with adaptive delay on.
`a_shard_at_the_deferral_cap_refuses_appends_until_it_drains` covers the
router-side refusal in both modes and the acceptance after drain;
`a_write_one_tick_before_the_deferral_cap_is_accepted_and_one_at_it_refused`
the boundary; `a_deferred_buffer_below_its_age_threshold_is_still_due` and
`deferred_flushes_retry_by_deferral_age_not_row_age` the retry order, beside
`deferred_flushes_retry_oldest_first`. `crates/ravel-ingest/tests/flush_deferral_cap.rs`
repeats the refusal and the ordering for the log and span routers.
`a_deferred_flush_takes_the_ingest_hour_it_opened_in` and
`carrying_a_pre_deferral_pin_would_write_into_a_sealed_hour` stand as before:
the pin is still taken at flush open.

## Amendment (2026-10-03): the scan-set check at flush open (issue #2410)

<!-- amendment-applies: sections="Amendment (2026-10-03): the deferral cap (issue #1916)" pointer="scan-set amendment" -->

The deferral cap bounds what a strict write is acknowledged from. It does not
bound when a deferred flush opens, and the ingest-hour bucket is pinned at
flush open, so a flush from a retiring, larger shard-actor set that opens late
enough (a long deferral behind a stalled store, a sub-floor hold, a writer
clock far ahead) wrote objects under a shard index the readers no longer scan
for the hour it pinned: stored, acknowledged in buffered mode, and invisible to
every query. The writer now closes that itself.

**The invariant.** No flush writes under a shard index outside the scan set
of the ingest hour it pins. A flush on shard `i` that is about to pin hour `h`
writes only when `i < ravel_catalog::scan_count(generations, h,
DEFAULT_SCAN_SLACK_HOURS)`, the rule the read side resolves hour `h` with
(ADR-0052 section 4). `FLUSH_BOUND_SLACK_HOURS`, `TOLERATED_CLOCK_SKEW_HOURS`
and `scan_count` are unchanged.

**Where the check runs.** On the shard actor, at flush open, in all three
pipelines: after the queued-flush refusal and the clock checks that produce the
flush-open stamp, and before a `seq` is allocated or a task spawned. The hour
it checks is the bucket the flush is about to pin, from that same stamp, so the
pin stays at flush open (the subsection on the deferral moving the ingest hour
above still holds) and forcing a flush past the queue cap stays rejected. A
shard index the check passes writes in place exactly as before, however long
its flush was deferred.

**The generation view, and how stale it may be.** The check reads the
tenant's generation history from the router's own cache, the one its
`GenerationSwitch` routes on. It trusts that view for hour `h` only while
`h < hour(refreshed_at) + ceil(C) + 1`, the horizon of the router's grace
window (ADR-0052, bounded degraded-grace routing amendment); a view younger
than `C` is always inside it. Inside the horizon the view's scan set is never
wider than the true one: a generation appended after `refreshed_at` activates
no earlier than the horizon less the tolerated append-clock skew, and a new
generation removes its predecessor from the scan set only `S` hours after its
own activation, so it cannot remove one from any hour before the horizon. The
same argument keeps a passed check true after the pin: a later append cannot
shrink the scan set of an hour already pinned.

The check fails closed as routing does. A tenant with no cached view (never
resolved by this router, or evicted as idle) or a view past its horizon does
not open the flush: the buffer stays exactly as it was, rows, waiters, charges
and trigger bookkeeping, the episode counts once per buffer on the pipeline's
`stale_provisioning_flushes` however many triggers retry it, and the actor
starts one background re-read of the tenant's provisioning record, at most one
in flight per tenant per router. A successful re-read is stamped with the time
it was issued, and the next trigger retries against it. A drain (`flush_all`,
`FlushNow`, shutdown, channel close) waits for the re-read instead of leaving
it to the next trigger: once per tenant per drain it joins the read in flight
or starts one, waits at most `max_flush_lifetime`, and applies the check again
on what it installed, so one drain flushes every buffer the re-read confirms.
Only a re-read that fails or times out keeps the buffer. Nothing is written on
an unknown view, except at teardown (below). The hold is bounded by
`max_flush_lifetime` with no provisioning read succeeding, and the buffer is
then dropped only once a read issued after the hold was spent failed, or
`max_flush_lifetime` more passed with no read confirming the view, or a
teardown drain did not confirm it (see the stale-view hold amendment below).

**What happens to the rows.** When the check fails, nothing is written under
that shard index. The actor routes the buffer's rows under the tenant's
current generation, the count `active_shard_count` gives for the flush-open
reading from the same trusted view, with the pipeline's own routing function
(`shard_for` with exemplars following their series, `shard_for_log` with
columnar batches re-partitioned, `shard_for_span`), and sends each target
shard of that generation's set one hand-back message. The target merges the
rows into its tenant buffer, keeping their original arrival bounds so its age
trigger sees how long they have waited, and flushes them on its own triggers.
A hand-back skips what a new write passes on the router, admission with its
ADR-0069 charge and the deferral-cap refusal, because these rows were admitted
and charged once already. It does not skip the dead-shard check: a target whose
actor is gone or whose mailbox is closed is sent nothing, and the whole buffer
stays where it is for the next trigger to retry. A target whose mailbox closes
after that check fails its send, which returns the message: its rows and a
clone of each charge go back into the source buffer, once however many sends
failed, and the next flush attempt hands them back again. Their strict
waiters were already answered, so nothing is acknowledged twice. A dead
metrics shard is respawned by the next write that observes it; a dead log or
span shard is condemned, and its rows wait for the teardown below.

**Strict waiters.** A strict waiter still on a handed-back buffer is answered
with the existing outcome-unknown `Abandoned` (503), since its rows are written
by another shard's flush whose token it never sees. A client retry stores a
second copy: query-time dedup by `(series_id, ts)` collapses it for metrics,
and for logs and spans it is the at-least-once duplicate a lost
acknowledgement already produces (docs/consistency-model.md "Duplicates and
idempotency").

**Byte budget.** The buffer's ADR-0069 charges move with its rows. Every
target's message carries a clone of each charge `Arc` and the source buffer
drops its own, so each charge is refunded once, when the last target flush
holding a clone completes or fails. No new charge is taken, so nothing is
charged twice, and every clone sits in exactly one target buffer, so nothing
leaks. A charge covering rows split across several targets stays held until
the slowest of their flushes ends, as a charge the router clones across shards
already does.

**No loop.** The target generation is the latest one activated by the
flush-open reading, which stays in the scan set of every later hour until `S`
hours past its successor's activation, so its shards are inside the scan set of
the hour they pin. Rows are handed back a second time only if another
shard-count decrease activates and their new flush opens past that one's
window, which is progress, not a loop. Since the failed index `i` is at least
`scan_count(h)`, which is at least the target count, a hand-back always goes
from a set to a strictly smaller one; that is why the actor can await the
target's mailbox without a wait cycle (narrowed by the generation-mismatch amendment
below: that holds for a retired index only, and a hand-back to a set that is
not smaller does not wait).

**Drains.** The router's `flush_all` repeats its fan-out while a pass handed
rows back, and `shutdown` drains the sets in descending shard count, waiting
for each set before signalling the next and listing the sets again after each
one, since a hand-back can construct the current generation's set mid-drain,
so rows handed back during a drain land in a set that has not drained yet
(for a retired index; see the generation-mismatch amendment below for a
hand-back to a larger set). A
teardown (shutdown or channel close) first makes the drain's re-read above.
One that still cannot confirm the view writes the buffer in place on its
bypass passes and logs a WARN: the choice the ADR-1685 teardown bypass makes
for the clock-lag check, since a row written where the read side may not scan
it can still be found, and a row dropped at shutdown cannot. One whose view
puts the rows outside the scan set but finds no live target writes rows known
to be invisible: that write logs an ERROR with the tenant, shard and hour and
counts on `teardown_unscanned_writes`. A teardown on a buffer already held on
an unknown view for `max_flush_lifetime` drops it instead (see the stale-view
hold amendment below).

**Observability.** Each pipeline's metrics (`IngestMetrics`,
`LogIngestMetrics`, `SpanIngestMetrics`) count handed-back flushes as
`rerouted_flushes`, hand-backs that found a target not live or whose send
failed as `hand_back_failures` (once per buffer until a hand-back from it
delivers), and teardown writes outside the scan set as
`teardown_unscanned_writes`. `ravel-server` exports them on `/metrics` by
signal as `ravel_ingest_rerouted_flushes_total`,
`ravel_ingest_hand_back_failures_total` and
`ravel_ingest_teardown_unscanned_writes_total` (the first family also by
`reason` since the metrics export amendment below). The first hand-back of an
episode on a shard logs once at WARN with the signal, shard, pinned hour and
scan count; the episode ends when that shard next opens a flush in place. The
first failed hand-back of a buffer logs once, at WARN for metrics and at ERROR
for logs and spans, whose dead target stays condemned.

**What this supersedes.** The deferral cap amendment's "What this does not
bound" entries for buffered rows held under a non-zero `idle_flush_byte_floor`,
for strict writes that already timed out, and for buffered rows acknowledged
before the shard reached the cap. Those rows can still open late, but a late
flush on a retired index now hands its rows back instead of writing them where
no reader looks. Neither of that amendment's rejected alternatives is revived.

**What remains unbounded.**

- The wall-clock length of a deferral, as before. Rows not yet flushed are
  invisible to every reader until their flush lands; that is buffered latency,
  not this defect.
- Teardown residue written in place, above, when the drain's re-read cannot
  confirm the view or no target is live during a shutdown or channel-close
  drain; the second case is counted.
- A writer or reshard-append clock skewed beyond `TOLERATED_CLOCK_SKEW_HOURS`,
  the assumption ADR-0052's degraded-grace amendment already records.
- Rows a condemned log or span target leaves in a source buffer wait there
  until the process shuts down, then take the teardown write above.
- A drain's synchronous re-read waits up to `max_flush_lifetime` per tenant
  per shard against a stalled store.

**Rejected: deciding at route time.** The router cannot know when a buffer's
flush will open, which is the whole problem; only the actor at flush open
knows the hour it is about to pin.

**Rejected: writing in place and counting it.** A counter makes the loss
visible and leaves it a loss for every query; the rows can be put where the
read side looks for the price of one message per target shard.

**A zero deferral cap is refused at startup.** `Cli::validate` in
`ravel-server` builds the ingest configuration the flags describe and refuses
one whose `flush_deferral_cap_ns()` is 0, naming the flags and the terms of
the arithmetic. The `FLUSH_BOUND_SLACK_HOURS` check beside it admits an idle
delay plus the flush lifetime equal to the slack, such as
`--max-flush-delay-idle 3600s`, and the trigger bound's extra flush tick then
takes the cap to 0, which would refuse every write to a shard from the first
trigger its full queue deferred. The refusal now binds the library entry
point too (see the library-entry amendment below).

**Tests.** `crates/ravel-ingest/tests/scan_set_handback.rs` runs each case on
the metrics, log and span routers over a `FaultStore`, with the provisioning
record written by `ravel-catalog`'s own functions, a hold gate parking one
flush so the next on its shard is deferred, and an injected clock: a buffer on
the retired index deferred to `S` hours past the activation writes nothing
under that index and the scan rule finds every row once; one opening inside
the window, and one on an index the successor still covers however late,
write in place; a held re-read keeps the flush closed with nothing written or
lost until it completes, counting the episode once; the deferred rows' exact
byte charge is held while one successor's flush has landed and another's is
still held, and returns to zero after; a strict waiter on a handed-back buffer
gets `Abandoned`; one drain re-reads a stale view, hands back, and flushes the
rows on its second pass; and shutdown drains the larger set first and also
drains a set a hand-back constructed during it. Unit tests on each actor
(`shard`, `log_shard`, `span_shard`) drive a scripted scope: a target closed
after the liveness check returns every row and one charge to the source
buffer, a dead target keeps the whole buffer, and a teardown with a dead
target writes in place and counts it. `generation::tests` pins the check's
verdicts at the window and horizon edges. `ravel-server`'s
`a_flush_cadence_leaving_no_deferral_cap_is_rejected_at_startup` pins the
startup refusal.

## Amendment (2026-10-03): the zero deferral cap refusal binds the library entry (issue #2438)

<!-- amendment-applies: sections="Amendment (2026-10-03): the scan-set check at flush open (issue #2410)" pointer="library-entry amendment" -->

The scan-set amendment placed the zero deferral cap refusal in `Cli::validate`
alone. `ravel_server::start` validated its ingest configuration through
`IngestConfig::validate`, which carries only the idle-floor rule, so a caller
that built a `ServerConfig` in code with a cadence leaving the cap at 0 still
started, and its shards then refused every write from the first trigger a full
queue deferred.

**Decision.** The refusal is one function, `validate_flush_deferral_cap` in
`ravel-server`'s `lib.rs`, called by both `Cli::validate` and
`start_with_heartbeat` (which `start` calls), beside the idle-floor rule, in
every mode. It computes the cap from the same terms as before: the configured
`max_flush_delay`, `max_flush_delay_idle` and `adaptive_flush_delay`, the
strict visibility budget derived from `max_flush_delay`, and every other term
at its `IngestConfig` default. Its error is the typed
`FlushCadenceError::ZeroFlushDeferralCap`, with the same text naming the flags
and the terms. The arithmetic and the cap's value are unchanged. The
`FLUSH_BOUND_SLACK_HOURS` check beside it was CLI-only for the same reason and
moves the same way, as `validate_flush_bound_slack` returning
`FlushCadenceError::FlushBoundExceedsSlack`. Through the library entry it now
refuses cadences that entry did not refuse before: the cap check does not cover
every configuration the slack check refuses, because
`IngestConfig::flush_trigger_age_bound_ns` truncates the delays with an `as
i64` cast, so an idle delay past `i64::MAX` nanoseconds (a 1000-year one, say)
wraps negative and leaves a positive cap, and only the slack check refuses it
(the cast saturates since the startup cadence amendment below).
Refusing more configurations at startup is the safer direction.

**Tests.** `services/ravel-server/tests/flush_deferral_cap_startup.rs` builds
a `ServerConfig` in code: a 3600 s idle delay is refused by `start` with the
typed variant in `Mode::All` and `Mode::Query`, 3599 s starts, and 3601 s is
refused with the slack variant. With `max_flush_delay` and
`max_flush_delay_idle` both 3599.5 s, `adaptive_flush_delay` on is refused with
the cap variant and off starts, which pins the adaptive flag and the strict
visibility reserve in the cap computation; the CLI refuses that cadence earlier,
by `MAX_STRICT_VISIBILITY_BUDGET_NS`, and so does `start` since the startup
cadence amendment below.

## Amendment (2026-10-04): the hand-back also fires on a generation mismatch (issue #2429)

<!-- amendment-applies: sections="Amendment (2026-10-03): the scan-set check at flush open (issue #2410)" pointer="generation-mismatch amendment" -->

The scan-set check let a late flush on an index the successor also covers
write in place however late it opened. Such a flush, from a set routed by an
earlier generation, can pin an hour a later generation owns alone: after a
reshard from 4 shards to 3, a generation-0 buffer on index 1 deferred to
`activation_hour + 8` writes its rows at the indices 4 shards route them to,
in an hour where the 3-shard generation routes the same series elsewhere. The
read side still finds them, since it scans every index below `scan_count(h)`.
The distributed query planner does not: `is_pushdown_eligible`
(`crates/ravel-query/src/distrib/pushdown.rs`) passes an hour
`ravel_catalog::stable_generation_for_hour` attributes to one generation, and
`partition_snapshot` (`crates/ravel-query/src/distrib/partition.rs`) splits
its work by shard index on the premise that each series sits at one index.
A series at two indices is then counted by two slice workers, each assuming
it holds all of it, and a distributed count can differ from the single-node
answer.

**Decision.** A flush never writes rows routed under one generation into an
hour another generation owns exclusively. The scan-set check at flush open
gains a second condition, evaluated on the same trusted view: when the index
is inside the scan set, `stable_generation_for_hour(generations, h,
DEFAULT_SCAN_SLACK_HOURS)` names an owner, the read-side and planner rule,
and the owner's shard count differs from the count of the set holding the
buffer, the flush writes nothing under its index and hands the rows back,
reason `generation_mismatch`, to the owner's set. The routing generation is
identified by its count because the shard-actor sets are keyed by count and
two generations with one count route every row alike, which is the property
the planner needs. The owner is always the generation active at the
flush-open reading: the pinned hour comes from the flush-open stamp, which the
ADR-1307 floor holds at most `MAX_FLUSH_CLOCK_HOLD_NS` (300 s) ahead of the
reading, so it is the reading's hour or the next one, while an owned hour is
at least `DEFAULT_SCAN_SLACK_HOURS` (3) hours past its owner's activation and
before its successor's. The target is therefore the tenant's current
generation, as for a retired index, and `generation::tests` pins that this
follows from those two constants. The owner's set is the target in every
case, so the receiving flush's own check passes the rows when it pins the
same hour. Everything else is the scan-set amendment's
mechanism unchanged: liveness first, the outcome-unknown `Abandoned` for a
strict waiter (with its own message), a clone of every charge to each target,
the fail-closed unknown view, and the episode WARN, which now names the
reason.

**The activation overlap is unchanged.** For the `S` hours after an
activation both generations' shards can hold the hour and
`stable_generation_for_hour` names no owner, so such an hour is never
pushdown-eligible and a flush in it writes in place as the scan set allows.
The same holds for an hour before the first reshard, which generation 0 owns
at its own count.

**Wait cycles and drains.** A mismatch hand-back after an increase goes to a
larger set, which breaks the scan-set amendment's argument that every
hand-back goes to a strictly smaller set. Sets are shared across tenants, so a
3-shard actor handing one tenant's rows up and a 4-shard actor handing
another's down could each wait on the other's full mailbox. A hand-back
therefore awaits a target's mailbox only when the target set is strictly
smaller than its own; any other send succeeds only into a mailbox with room,
and a full one returns the rows to the source buffer exactly as a closed one
does, counted on `hand_back_failures` once per buffer.

The strict waiter is answered before the rows are sent, and the source counts
the hand-back, so a message a target accepts must be processed. `shutdown`
still drains the largest set first, and a 3-shard set handing rows up can
reach a 4-shard actor that is inside its teardown flush. Each shard actor
therefore closes its mailbox when it takes `Shutdown`, before its teardown
flush, and absorbs every hand-back still queued into its own buffers, which
that flush then writes in the owner's set. An accepted hand-back is lost only
if the target's actor panics before writing it, as any shard death loses a
buffer, or if its rows cannot merge into the target's buffer (a metrics
series id already buffered under another label set, or log records in the
other buffer layout), which drops them with an ERROR. A send after the close
fails as closed, and the source writes the rows in place at once, as for any
target that is not live (below). Any other message found queued is dropped
after the drain, as the receiver dropped it before; through the router none
can be, since `shutdown` consumes the router.

What happens to rows a mismatch hand-back could not deliver depends on why.
A target that is not live, meaning dead, condemned, or with its mailbox
closed, whether found at the liveness check or by the send, cannot take them
on a later flush: a closed mailbox does not reopen, a condemned shard stays
down, and a dead metrics shard is respawned only by a write routed to it that
observes the death, which no flush or hand-back makes and nothing bounds. The
flush that finds such a target writes the rows in place at once. Holding
them would buy nothing and would hold acknowledged buffered-mode rows in
memory for up to the deferral cap, against the two seconds or so they waited
before this amendment.

A full mailbox, on a send that may not wait, is transient: the rows go back
to the source buffer and later triggers retry them, but not without bound: a
full mailbox can stay full while writers are queued on the target, and a
buffer carrying a queued-flush deferral would keep the shard's at-cap flag
raised. The retry stops once the buffer has waited the flush deferral cap
(`IngestConfig::flush_deferral_cap_ns`, the bound that makes a shard refuse
writes, 3559.8 s at the defaults), counted from the earlier of its first
failed hand-back and its queued-flush deferral; the next flush then writes
the rows in place, and answers a strict waiter still on the buffer
`Abandoned`, as the deferral path does, instead of acknowledging it from a
flush at the cap.

A drain does not wait for that bound, and its own work is bounded: at most
`MAX_FLUSH_ALL_PASSES` (4) passes with the lag check enforced, yielding
between them so a full target can take the rows; then, on a `FlushNow` drain,
one last pass, still enforced, over the buffers holding rows a full mailbox
returned, or, on a teardown, at most 4 bypass passes. A hand-back that fails
there writes the rows in place. A drain can still answer with such rows
buffered. On a `FlushNow` drain's last pass, an ADR-1685 lag refusal or an
ADR-1307 regression refusal, a view still `Unknown` after the drain's re-read,
or a verdict that flipped to a retired index whose hand-back fails keeps
them in the buffer for a later trigger, which the running actor makes. On a
teardown, rows a regression refusal keeps through every bypass pass are the
residue counted on `flush_all_residue_tenants`. Across shards,
`IngestRouter::flush_all` repeats its fan-out at most `HAND_BACK_DRAIN_PASSES`
(3) times while a pass hands rows over, so rows handed over on its last pass
stay buffered at their target. Rows a retired-index hand-back could not
deliver are never written in place outside a teardown, since there they would
sit where readers do not scan.

**Residual: mismatched rows written in place.** Rows routed by one
generation are written into an hour another generation owns in exactly these
cases: any flush whose hand-back finds a target that is not live (a larger set
already draining or drained, a condemned log or span target, a dead metrics
shard); for a full mailbox, a teardown bypass pass whose hand-back fails, a
`FlushNow` drain's last pass whose hand-back fails again, and a buffer whose
retries reached the deferral cap, which with a configuration whose cap is
zero is its second attempt. A teardown that cannot trust the
tenant's view also writes in place unchecked, as the scan-set amendment
describes, so it can write such rows without detecting the mismatch; that is
counted only on `stale_provisioning_flushes`. Objects are immutable, so an hour
written this way stays pushdown-eligible with a series at two shard indices for
good, and a distributed aggregate over it can differ from the single-node
answer. The trace is a WARN line naming the tenant, shard, hour and target
count, and the in-process counter `generation_mismatch_written_in_place` on
each pipeline's snapshot, one per buffer written in place while a mismatch was
detected. Rows written in place by a binary without this fix stay split the
same way, and a rolling deploy keeps producing them until the last process
running such a binary exits.

**Observability.** `rerouted_flushes` keeps counting every hand-back, once
per flush attempt that delivered rows to at least one target, so a buffer
whose hand-back delivered part of its rows and is retried for the rest counts
once per attempt. Each pipeline's snapshot adds
`rerouted_flushes_generation_mismatch`, the part handed back for this reason,
and `generation_mismatch_written_in_place`. These are in-process snapshot
fields: `ravel-server` exports `ravel_ingest_rerouted_flushes_total` by signal
only, with no reason label, and renders neither new field. Exporting them is a
change to that crate (made since: see the metrics export amendment below).

**Tests.** `crates/ravel-ingest/tests/scan_set_handback.rs` runs on the
metrics, log and span routers: a generation-0 buffer on index 1 deferred to
`S + 5` hours past a 4 to 3 activation writes nothing under index 1 in that
hour, is handed back once under the generation-mismatch reason, lands at the
index the 3-shard generation routes each key to, and the scan rule finds every
row once; the same buffer opening one hour after the activation writes in
place. On a 3 to 4 increase the same buffer is handed up to the 4-shard set
and lands at the 4-shard indices. A strict waiter on a mismatched buffer whose
target is live at the liveness check is answered the retryable `Abandoned`,
never `Ok`; when a target is not live at the check the waiter stays on the
buffer and the in-place write answers it `Ok`, which the shard-actor unit
tests pin. With the 4-shard set held inside its teardown flush by a held data
PUT, a 3-shard buffer handing rows up to it during shutdown loses none: the
target's mailbox is closed, so the source writes the rows in place on that
flush, counted once, with no hand-back kept for a retry. A teardown whose
target set is already drained writes in place with a WARN and counts once.
The shard-actor unit tests, on all three pipelines, hold a full target
mailbox: the rows come back with their charge, a later trigger with room
hands them over, a buffer kept from a full mailbox is written in place once
the deferral cap is reached and not before, a strict waiter still attached at
the cap is answered `Abandoned`, and a `FlushNow` drain whose target stays
full answers with nothing buffered. They write a mismatch whose target is not
live at the check, or closes at the send, in place on the first flush that
sees it, with no retry, and they queue a hand-back behind `Shutdown` and find
its rows written exactly once by the teardown, which pins the absorb in
`close_mailbox`.
`generation::tests` pins the verdicts: the overlap hours, the owned hour for
a 4-shard and a 3-shard flush, 4 to 3 to 4 where equal counts write in place,
a 3 to 4 increase handing back up, the owner being the generation active at
the reading, and the rule that only a strictly smaller set is awaited.

## Amendment (2026-10-04): every startup cadence check binds the library entry (issue #2465)

<!-- amendment-applies: sections="Amendment (2026-10-03): the zero deferral cap refusal binds the library entry (issue #2438)" pointer="startup cadence amendment" -->

The library-entry amendment moved two cadence checks out of `Cli::validate`
and left three there: an idle delay below the fast one, a fast delay whose
derived strict visibility budget reaches `MAX_STRICT_VISIBILITY_BUDGET_NS`,
and a `min_flush_bytes` at or above the ingest default `target_bytes`. A
`ServerConfig` built in code that broke any of them still started.

**Decision.** Each is one function in `ravel-server`'s `lib.rs`, called by
both `Cli::validate` and `start_with_heartbeat`, in every mode, returning its
own `FlushCadenceError` variant (`IdleFlushDelayBelowFast`,
`StrictVisibilityBudgetTooHigh`, `MinFlushBytesNotBelowTargetBytes`) with the
text `Cli::validate` already printed. The arithmetic and the limits are
unchanged. Both entries run the five cadence checks in one order: the
inversion, the flush slack, the strict visibility budget, the deferral cap,
`min_flush_bytes`. The inversion goes first because the slack check reads
the idle delay as the worst-case age, which holds only once it is the larger
delay.

`IngestConfig::flush_trigger_age_bound_ns` and `flush_deferral_cap_ns` now
convert every duration with a saturating conversion, as does the idle age
threshold. A delay past `i64::MAX` nanoseconds gives a trigger bound of
`i64::MAX` and a cap of 0, so the cap check refuses it too. Through `start`
no such delay reaches the cap check: the inversion, slack and budget checks
each refuse first. A 1000-year fast delay with a 40 s idle one is refused as
an inversion.

The adaptive-corridor case the library-entry amendment's tests named, both
delays at 3599.5 s, is now refused by `start` with
`StrictVisibilityBudgetTooHigh` whether adaptive delay is on or off, as the
CLI refused it. The cap's adaptive term is pinned on the `IngestConfig`
`start` builds instead. With the budget limit binding `start`, the adaptive
corridor's widest ceiling stays under 2.9 s, so it cannot drive the cap to 0
for any cadence `start` accepts.

**Tests.** `services/ravel-server/tests/flush_deferral_cap_startup.rs` refuses
each of the three through `start` in `Mode::All` and `Mode::Query` with its
variant and starts each at its limit: an idle delay equal to the fast one, a
fast delay one nanosecond under 2.5 s, and a `min_flush_bytes` one byte under
`target_bytes`. `ravel-ingest`'s
`a_delay_past_i64_nanos_saturates_the_bound_and_the_cap` pins the saturation
at the overflow boundary.

## Amendment (2026-10-05): the hand-back counts are exported (issue #2600)

<!-- amendment-applies: sections="Amendment (2026-10-03): the scan-set check at flush open (issue #2410)|Amendment (2026-10-04): the hand-back also fires on a generation mismatch (issue #2429)" pointer="metrics export amendment" -->

The generation-mismatch amendment left its two counts as in-process snapshot
fields. `ravel-server` now renders both, in the modes that build ingest
routers.

`ravel_ingest_rerouted_flushes_total` carries a `reason` label with the two
values `HandBackReason::label()` gives. Each reason series is its own
counter: each pipeline's snapshot gains `rerouted_flushes_retired_index`
beside `rerouted_flushes_generation_mismatch`, a hand-back increments
`rerouted_flushes` and exactly one of the two, and each series renders from
its own field. A series derived as the total less the other reason could
read lower than the scrape before, when a hand-back landed between the loads
of the two counters, and Prometheus reads a decrease as a counter reset.
Every hand-back is counted under exactly one reason, so a sum over the family
equals the series before the label, except in a scrape that lands between
the increment of the total and that of the reason.

`ravel_ingest_generation_mismatch_in_place_writes_total` reads
`generation_mismatch_written_in_place`. It counts the residual that amendment
states: a buffer written under its own shard index in an hour another
generation owns alone, which leaves that hour eligible for distributed
pushdown with a series at two shard indices. It is a process counter and
resets when the process restarts; the WARN line naming the tenant, shard,
hour and target count is the durable trace. An alert should fire on any
increase.

Nothing about when a hand-back fires, what it waits on, or when it writes in
place changes here.

## Amendment (2026-10-10): a per-tenant flush share and an hour-bounded grant deadline (issue #1921)

<!-- amendment-applies: sections="Amendment: the queued-flush cap (issue #1740)" pointer="flush share amendment" -->

ADR-2708 D3 is the decision; this section records what it changes here.

Moving the permit wait off the actor stopped a stalled flush from parking the
actor, but it left the permits themselves shared. At the old default of one
permit per shard, a tenant whose prefix is throttled or hung held that permit
for its whole stall (about 101 s for a hung create-if-absent PUT, about 200 s
per attempt for a retried `503 SlowDown`), and a co-resident tenant's strict
write queued behind it and timed out its 10 s ack deadline. The aggregate
bound this ADR defends was intact; the isolation it was meant to buy was not.

`--max-inflight-flushes` now defaults to 4, and the new
`--max-inflight-flushes-per-tenant` (`IngestConfig::max_inflight_flushes_per_tenant`)
caps how many flushes one tenant may have spawned and not yet finished on one
shard,
defaulting to `max(1, N - 1)`. The actor counts flushes per (shard, tenant)
beside its `JoinSet`, incremented at spawn and decremented when the flush task
finishes, after it has released its permits, and the
semaphore stays one FIFO per shard. The refusal check reads, in order: a
Manual trigger is never refused; a buffer past its memory backstop or its
object backstop is never refused; a tenant at its share is refused; a tenant
with no flush in flight is never refused; otherwise the queued-flush cap
applies. A refusal takes the path the queued-flush cap amendment describes
(buffer reinserted, age clock unreset, `flush_trigger_deferred` incremented),
so `flush_trigger_deferred` rising now means a shard at its cap or a tenant at
its share, and the deferral cap counts both. That cap refuses writes for the
whole shard, so one tenant held at its share for the cap's length (3559.8 s at
the defaults) refuses new writes for every tenant on that shard, as a shard at
its queued-flush cap already could. One hung tenant holds at most
N - 1 permits, and a co-resident tenant's flush takes the last one. Two hung
tenants on one shard can still take all four.

The object backstop is new: a buffer whose `flush_est_bytes` has reached 4x
`target_bytes` fires as a backstop crossing, exempt from both the share and
the cap, so a deferred buffer's object stops growing there. The memory
backstop alone did not bound a native-histogram object, which charges 16 bytes
a point and can encode several times that. The charge is unchanged (#2737).

The deadline a flush takes at grant is now `min(now, end(pinned hour)) +
max_flush_lifetime` rather than `now + max_flush_lifetime`. A flush granted
past that bound is abandoned in the queue without a PUT and counted on
`abandoned_hour_bound` (`ravel_ingest_abandoned_hour_bound_total`), and it is
not re-pinned to a later hour. The bound sits inside the maintain seal
(`end(H) + max_flush_lifetime + clock_skew_allowance`, 65 minutes at defaults)
and the fold seal (80 minutes), so a buffered flush queued behind a long stall
can no longer publish into an hour the catalog has sealed. A flush granted
inside its hour still gets the full lifetime from grant, which is what #1739
asked for. The pin is still taken at flush open, so the deferral cap
amendment's reasoning stands.

Decision 1's ordering note is unchanged: with more permits, publication order
already diverged from `seq` order, and nothing consumes grant order.

Tests: `crates/ravel-ingest/tests/tenant_flush_isolation.rs` runs the share,
the exemption for a tenant with no flush in flight, and the grant deadline on
all three pipelines; the object backstop is tested on the metrics actor only; `ravel_ingest::shard::tests`
holds the abandoned-without-a-put, clamped-to-the-hour-end, parked-charge,
and native-histogram cases; and
`services/ravel-server/tests/tenant_flush_isolation_e2e.rs` shows a strict
write from a second tenant acknowledged while three flushes of the first are
held at the store.

## Amendment (2026-11-17): the stale-view hold is bounded by the flush lifetime (issue #4363)

<!-- amendment-applies: sections="Amendment (2026-10-03): the scan-set check at flush open (issue #2410)" pointer="stale-view hold amendment" -->

A fail-closed hold is now bounded by `max_flush_lifetime` with no successful
provisioning read, and then, once a read issued after the hold was spent
failed, or `max_flush_lifetime` more passed with no read confirming the view,
dropped and counted, by owner decision on #4363. The
shard actor still never waits on the store outside a drain (Consequences).

The scan-set amendment kept a buffer whose flush found no trusted generation
view exactly as it was, for as long as the provisioning record stayed
unreadable. Nothing bounded that: a store outage longer than the grace-window
horizon held every affected buffer's rows, strict waiters and ADR-0069 byte
charges for the whole outage, so a lasting outage became an unbounded memory
and budget hold on every router, and a strict writer waited on an answer that
never came.

**The bound.** Each buffer's `StaleViewHold` records the flush-open clock
reading of the first enforced attempt whose scan-set check returned no
trusted view, the hold's start. A flush attempt that gets a scan-set or hand-back verdict
clears it (in place, handed back, or a hand-back that keeps its rows because a
target is not live or its mailbox is full), so a later outage starts a new
hold. So does a provisioning read
that succeeded after the hold began: an attempt that finds the tenant's view
refreshed at or after the hold's start (the view is stamped with the time
its read was issued, and a read issued earlier that installs later never
moves the stamp back) restarts the hold at its own reading, even when no
attempt was made in between, as when the buffer's flushes were deferred. The
bound therefore counts time with no successful read, not time since the first
hold. A teardown bypass pass never starts the clock: only an enforced pass,
whose clock reading the lag check accepted, does. The first flush attempt at
which `max_flush_lifetime` has passed since the hold's start spends the hold
at its own clock reading.

**The read after the spend.** A deferred trigger returns before the scan-set
check, so nothing reads the record while a flush is deferred, and a hold can
run out on a store that has since recovered. So a spent hold is not dropped
at once. The attempt that spends it, and each later attempt until one is
issued, asks the router for a background read of the tenant's record
(starting one, or joining one in flight) and records the time that read was
issued. The shard actor does not wait for it: the attempt keeps the buffer,
as inside the bound, and the actor goes on serving writes and triggers for
every tenant. A read joined that was issued before the spend does not count,
and the next attempt asks again. A read the backoff window refuses (inside
the read backoff after a failed read, at most 30 s) is not issued and counts
as not yet issued: it drops nothing, and a later attempt asks again. When a
read issued after the spend installs a trusted view, the next attempt's
check opens the flush like any other verdict, and the refreshed stamp clears
the hold. Nothing extra is counted; the read's GET is an ordinary
provisioning read.

**The drop.** The buffer is dropped at the first attempt that finds that the
read it recorded after the spend, or a later one, has failed, or that
`max_flush_lifetime` has passed since the spend with no read confirming the
view. No `seq` is pinned and no
data or commit store call is made. Every strict
waiter on the buffer is answered the retryable `Abandoned` (503) with a
message saying the rows were not written, so a retry stores one copy. Dropping
the buffer drops its charges, which refunds the byte budget. The drop logs at
ERROR with the signal, shard, tenant hash, rows and bytes, and counts once per
buffer on the pipeline's `abandoned_stale_provisioning`, exported by
`ravel-server` as `ravel_ingest_abandoned_stale_provisioning_total` by signal.
A buffered-mode row in the buffer was already acknowledged, so this is a
counted drop of acknowledged rows (docs/consistency-model.md, acknowledgement
case nine), on the same terms as the retry-exhausted abandon: a store that
cannot be read for `max_flush_lifetime`.

**Drains.** A drain (`flush_all`, `FlushNow`, shutdown, channel close) keeps
the scan-set amendment's bounded re-read: once per tenant per drain it joins
or starts a read and waits at most `max_flush_lifetime` for it, and the same
drop rule then applies to what it saw. A drain that finds the hold already
past its drop waits on no read and drops at once. A drain is the only place the
actor waits on a provisioning read.

**Teardown.** A shutdown or channel-close drain that still cannot confirm the
view keeps the scan-set amendment's choice inside the bound and writes the
buffer in place. Past the bound it drops and counts it, on the bypass pass
even when no read issued after the spend has failed yet: the actor is
ending, so no later attempt can see that read's answer, and the drain's own
bounded re-read has already not confirmed the view. The drain's enforced pass reads its clock before the drain's
re-read, which waits up to `max_flush_lifetime` for each read, so a bound that passes
during that wait is first seen by a bypass pass, which reads the clock again
and drops the buffer.

**Rejected: hold without bound.** That is the defect. **Rejected: write in
place at the bound.** The rows are past the horizon the view is trusted for,
so a write may land under an index no reader scans, stored and invisible;
the owner chose a counted drop over an invisible write. **Rejected: drop
without asking the store.** A hold that ran out while its flush was deferred
was then dropped on a store that may already answer; one background read per
spent hold, and keeping the buffer until it answers or a further bound
passes, is the price of not doing that. **Rejected: wait on the read at the
attempt.** A shard actor awaiting a provisioning read outside a drain stops
serving every other tenant on the shard, and fills its mailbox, for as long
as the store takes to answer, which on a stalled store is the whole wait.

Tests: `crates/ravel-ingest/tests/scan_set_handback.rs` runs, on all three
pipelines, `an_untrusted_view_hold_is_dropped_at_the_flush_lifetime` (held
one tick short of the bound and at the spend with nothing written and
nothing counted, dropped and counted once only after a provisioning read
failed past the spend, within one read backoff of it, with the budget
refunded, never counted again),
`an_untrusted_view_that_recovers_inside_the_bound_publishes`,
`a_teardown_inside_the_bound_writes_the_held_flush`,
`a_teardown_past_the_bound_drops_the_held_flush`,
`a_store_that_recovers_with_no_attempt_publishes_past_the_bound` (the read
requested at the spend publishes a hold that ran out with no attempt and no
read) and `a_read_that_succeeds_mid_hold_restarts_it` (the restart through
the real router's view stamp: no drop at the first attempt past the first
hold's bound, a drop once a read issued after the restarted hold's spend
fails). `ravel_ingest::generation`'s
`a_spent_hold_drops_only_once_a_read_issued_since_fails`,
`a_spent_hold_with_no_answer_drops_at_its_deadline`,
`a_backed_off_read_is_requested_again_before_any_drop`,
`a_refreshed_view_restarts_the_hold_and_teardown_starts_none` and
`a_spent_hold_waits_out_the_read_backoff_on_the_switch` pin the drop rule,
and `an_older_read_does_not_replace_a_newer_view` pins that a slow
write-path read does not set the view's stamp back. The metrics shard
module's `a_hanging_read_on_a_spent_hold_does_not_delay_another_tenant` and
`a_hanging_read_on_a_spent_hold_does_not_fill_the_mailbox`, and the log and
span shard modules' `a_hanging_read_on_a_spent_hold_does_not_stop_the_actor`,
pin that the actor does not wait on the read;
`a_read_after_the_spend_that_confirms_the_view_publishes`,
`a_spent_hold_drops_once_a_read_after_the_spend_fails`,
`a_backed_off_read_drops_nothing_until_a_later_read_fails`,
`a_spent_hold_with_a_hanging_read_drops_at_its_deadline`,
`a_drain_waits_its_bound_on_a_spent_hold_with_a_hanging_read` and
`a_drain_past_a_spent_holds_deadline_drops_without_waiting` pin each
outcome of that read. Each shard module's
`a_strict_waiter_on_a_spent_stale_view_hold_is_abandoned` pins the strict
waiter's answer. Each shard module's
`a_successful_read_during_a_stale_view_hold_restarts_it` and
`a_read_from_before_a_stale_view_hold_does_not_restart_it` pin the restart on
a successful read, and `a_scan_set_verdict_restarts_the_stale_view_hold`,
`a_spent_mismatch_retry_restarts_the_stale_view_hold`,
`a_hand_back_to_a_dead_target_restarts_the_stale_view_hold` and
`a_hand_back_to_a_full_mailbox_restarts_the_stale_view_hold` pin each verdict
that clears the hold.
