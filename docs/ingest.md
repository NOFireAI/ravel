# Ingest Pipeline Design

Implementer contract for `ravel-ingest` and the ingest side of
`ravel-server`. See ADR-0001/0002 and docs/consistency-model.md for the
semantics this design must deliver.

## Structure

```
gateway handler (axum / tonic)
  -> auth + tenant resolve + admission limits (ravel-otlp::limits)
  -> normalize (ravel-otlp) -> Vec<NormalizedPoint> + rejects
  -> IngestRouter::write(tenant, points, mode) -> WriteReceipt
```

`write` is `submit(..).await?.acks().await` (ADR-2793 decision 4): `submit`
enqueues to every involved shard and returns once that is done, without
waiting on any ack; the returned `Submitted` value's `acks()` then awaits
strict-mode acks under the `ack_deadline` duration passed to `submit`, its
clock starting at the first poll of `acks()` (buffered mode's `acks()`
returns immediately). A strict write holds a pending-ack permit from the
router's `PendingAckBudget` before `submit` charges the byte budget or touches
a shard, released as "Pending strict-ack budget" below states. A
pre-admitted write carries one in: ravel-server's admission layer takes it at
the request head and hands it to `submit_admitted`, which takes no second
one. A strict `submit` from any other caller (`ravel-cli load`, OTAP, tests)
takes its own.

Remote Write (`POST /api/v1/write`, ADR-0015) is a second gateway handler
in front of the same router, decode/normalize swapped for the RW-specific
crate:

```
POST /api/v1/write (axum)
  -> auth + tenant resolve (shared TenantResolver)
  -> negotiate RW1 vs RW2 (Content-Type, then X-Prometheus-Remote-Write-Version; else 415)
  -> snappy-decompress (capped) + protobuf decode (ravel-remote-write) -> ResolvedRequest
  -> normalize_resolved (ravel-remote-write) -> Vec<NormalizedPoint> + rejects
  -> IngestRouter::write(tenant, points, mode=<strict flush policy>) -> WriteReceipt
```

This surface always writes in strict mode, with the flush policy
`--strict-flush-policy` selects (`aged` by default, see Modes): it never
reads `x-ravel-ingest-mode`, since a Remote Write sender treats any 2xx as
durable and drops its WAL entry on that basis. A commit token still comes
back in `x-ravel-commit-token`; RW2 responses additionally carry
`X-Prometheus-Remote-Write-Samples-Written` (and the histogram- and
exemplar-written counterparts, currently always 0). Malformed input is
400, and so is a request that gives one series two value kinds in one shard
buffer ("Shard actor" below); shard backpressure and retryable store failures
are mapped to a retryable 5xx with `Retry-After`.

IngestRouter owns `shard_count` shard handles. It groups points by
`shard_for(series_id, shard_count)` and sends one message per shard:

```
ShardMsg::Write { tenant, points: Vec<NormalizedPoint>, ack: Option<oneshot::Sender<Result<CommitToken, WriteError>>> }
```

Channel: `tokio::sync::mpsc` bounded (default 256 <!-- pin: const:ingest.channel_depth --> messages per shard).
`send` awaiting on a full channel IS a backpressure mechanism; the gateway
holds the request open while it awaits. A stalled flush no longer fills this
channel, though: in all three pipelines the actor never parks on the flush
permit (ADR-1642, see "Shard actor"), so the channel fills only when the actor
is busy in work it does itself. That is merge and pin, plus the drains that
have to await in-flight flushes before they can answer: an explicit flush-all,
shutdown, and channel close. Backpressure from a shard wedged on a throttled
key prefix instead propagates through the ADR-0069 byte budget, which sheds at
its ceiling.

What actually bounds gateway memory is a process-wide in-flight
ingest-request ceiling, `--max-inflight-ingest-requests`
(default 1024<!-- pin: server:--max-inflight-ingest-requests -->, 0 disables it). One `tokio::sync::Semaphore`, shared across
every OTLP metrics/logs/traces and Remote Write handler, on both the public
and mTLS listeners and both the HTTP and gRPC transports. A request that does
not get a permit is shed immediately, never queued: HTTP 429 with
`Retry-After`, gRPC `RESOURCE_EXHAUSTED`. Query, health, and `/metrics` are
not covered.

For OTLP metrics, logs and traces on both transports and for Remote Write,
the permit is taken from the request head, before the request body is read or
decoded, and the tenant credential is checked right after it, in the same
place: on the HTTP surfaces by a middleware layer that runs ahead of the body
extractor, and on the gRPC OTLP services by a tower layer on the listener that
runs before tonic reads a body frame. So a shed request is never decoded or
charged, an unauthenticated caller cannot make this process read, buffer or
inflate a body, and the ceiling bounds concurrent decode rather than following
it. A refusal keeps its status and message: `RESOURCE_EXHAUSTED` for a shed,
and `UNAUTHENTICATED` with "invalid or missing tenant credentials" for bad
credentials on gRPC.

A head hold runs right between the in-flight permit and the credential check
(ADR-3718, flush-backlog hold amendment). A background detector samples each
ingest router's queued flush count and the routers' deferred flush triggers
every 100 ms, and marks the node congested while any one router's queued count
is above that router's bound and at least 1 trigger was deferred across all
routers over the last full second (10 samples; a shorter window is never
congested). Neither signal decides alone. A healthy node at a fixed 160k on
ADR-3718's benchmark defers triggers with its queue at its cap, and a deferral
can also be a per-tenant share refusal (ADR-2708 D3). A router's queued count
can exceed its cap with no backlog, since a tenant with no flush in flight on
a shard, and a buffer past its memory or object backstop, spawn past the cap.
A router's bound is its own queued-flush cap: its shard count times
`--max-queued-flushes` or its flush permits per shard, whichever is larger (32 at the defaults of 4 <!-- pin: server:--shards --> shards, 8 <!-- pin: server:--max-queued-flushes --> queued flushes and 8 <!-- pin: server:--max-inflight-flushes --> permits).
With `--max-inflight-flushes-logs 16` and four shards the bound of the logs
router is 64 and the others keep 32. `--ingest-hold-queued-flushes`, when set,
replaces every router's bound. Routers are not summed against one bound: the
`ravel_ingest_queued_flushes` gauge is that sum, and a node ingesting several
signals can carry more queued flushes than any one router's bound with no
router over its own. A request that
arrives while the node is not congested goes on at once. One that arrives
while it is congested waits, keeping its in-flight permit, re-reading the flag
every 10 ms for up to `--ingest-hold-max-wait` (default 1s<!-- pin: server:--ingest-hold-max-wait -->, at most 20s, the
listener-join share of the default `--shutdown-timeout`): it goes on if the
congestion clears in time, and is refused otherwise. A refusal goes through
the same `refuse_from_head` path and the same drain caps as the in-flight shed
above (`ravel_ingest_head_refusal_undrained_total` counts it the same way),
with the in-flight permit released first, and is answered 429 with
`Retry-After: 1` (gRPC `RESOURCE_EXHAUSTED`) and the message "node flush
backlog stayed over its bound for the ingest hold's max wait". The hold runs
before tenant resolution, so an unauthenticated request held to the max wait
also gets 429, not 401. Because a held request keeps its permit,
`--max-inflight-ingest-requests` bounds how many are held at once.
Held requests count on `ravel_ingest_head_hold_total{mode,outcome}`
(`outcome` is `admitted` or `refused`) and their time held on the histogram
`ravel_ingest_head_hold_seconds{mode}`; a request that is not held counts
nothing. The gauge `ravel_ingest_head_congested{mode}` reads 1 while requests
would be held. `--ingest-hold-max-wait 0` turns the hold off entirely, with no
background task spawned.

OTAP batches are held too, but not at this gRPC-layer point:
`GrpcIngestAdmissionService` takes no permit for the OTAP arm (see the OTAP
paragraph below), so its own hold is skipped for every OTAP request. The hold
instead runs once per `BatchArrowRecords`, right after that batch's own
in-flight permit (`process_batch` in `otap_grpc.rs`), the only place left
where ADR-3718 can reach an OTAP batch. A batch held to the max wait is
answered `RESOURCE_EXHAUSTED` with the same message, counts on the same
`ravel_ingest_head_hold_total`, and ends the stream, like an in-flight-ceiling
shed.

An HTTP/1 server that answers and closes a connection with request bytes still
unread can reach the client as a reset or a broken pipe instead of the
response, and a pooled HTTP/1.1 client that is still uploading sees exactly
that. So when the HTTP layer sheds a request, it reads the request body and
discards it before sending the 429, if the caller is authenticated: the
credential is checked on the head without calling the surface's unauthorized
hook or moving its rejected-request count (a durable bearer token that misses
still triggers its usual rate-limited `sys/auth` re-read), and an
unauthenticated caller's body is never read. A drained
body is never inflated, decoded or charged to the byte budget, and the drain
holds no admission permit. Three fixed bounds apply, constants in
`ingest_admission.rs` rather than flags: the drain stops once it has read
1 MiB of body as sent (before any inflate; the frame that crosses the cap is
the last one read), at most 1 second, and at most 64 drains at once in the process,
a slot taken without waiting. A drained 429 is answered as before; a shed it
does not drain keeps its status, `Retry-After` and body and adds
`Connection: close`. The first reason that applies is counted in
`ravel_ingest_head_refusal_undrained_total{reason}`, checked in this order:
`unauthenticated` (the credential did not resolve), `over_cap` (the
`Content-Length` is above 1 MiB, nothing read), `busy` (no drain slot free),
then, during the drain, `over_cap` (a chunked body passed 1 MiB) or `timeout`
(the body did not finish within 1 second). `Connection: close` does not
prevent the reset: a client still uploading when the connection closes can
see a transport error regardless. An HTTP/2 shed refuses one stream and keeps
the connection, so it is answered with no drain, no `Connection` header, and
no count. An authenticated request waiting on `Expect: 100-continue` has sent
no body yet, so it is answered without a drain, with `Connection: close`, and
is not counted; an unauthenticated one is counted as `unauthenticated` like any
other. A drain the client abandons midway also ends with `Connection: close`
and is not counted. The 401, the 413
for a body above the request size limit, the 503 for a body that does not
arrive in time, gRPC, OTAP, and the 429s a handler returns after decode are
unchanged. The pending strict-ack refusal described below is also decided
on the head of an authenticated request, and is drained the same way.

The permit covers decode through enqueue. It is returned as soon as the
request's points are enqueued on their shards, before a strict write's
durability acknowledgement, so a request does not hold its slot while it waits
for a flush. Because the permit is taken before the body arrives, the ceiling
counts concurrent uploads plus concurrent decodes and enqueues: a request holds
its slot while its body is still being received. That wait is bounded by
`INGEST_BODY_READ_TIMEOUT`, 30 seconds from admission (a fixed constant in
`ingest_admission.rs`, not a flag). A body that has not fully arrived by then
is refused with HTTP 503 and `Retry-After` (a status Prometheus remote write
and the OTLP/HTTP exporter both retry), or gRPC `DEADLINE_EXCEEDED` for a
unary OTLP export,
the handler never runs, and the slot returns to the ceiling, so a client that
sends request heads and trickles the bodies can hold a slot for at most 30
seconds each. That caps one hold, not occupancy: a credentialed client that
reopens each slot as it is refused can keep the ceiling full at a trickle. 30 seconds is Prometheus' default `remote_timeout`, the most
generous default deadline among the senders Ravel ingests from, so a sender
inside its own deadline is not cut off; a 16 MiB body fits in it at about
4.5 Mbit/s. The OTAP stream is not bounded this way: it holds no permit while
it waits for a frame.

The strict acknowledgement wait has its own process-wide bound,
`--max-pending-strict-acks` (default 8,192<!-- pin: server:--max-pending-strict-acks -->, 0 disables it): one budget shared
by the metrics, logs and traces routers counts the strict and strict-arrival
requests from admission to their ack. On OTLP HTTP, Remote Write and the unary
OTLP gRPC services, the same admission layer takes a strict request's slot on
its head, right after the in-flight permit and the credential check and before
the body is read (ADR-2793, head pending-ack amendment). Strictness is the
surface's: OTLP resolves `x-ravel-ingest-mode` exactly as the handler does,
gRPC over the metadata the handler sees, and every Remote Write is strict
whatever it carries. The slot is held through the body read and the decode,
handed to the router's submit, and returned when the ack resolves, the request
deadline elapses, or the request ends without a write; a buffered write never
takes one. Over the bound the request is refused at the head, with its
in-flight slot returned first and an HTTP/1 body drained as for the shed
above, with HTTP 429 and `Retry-After: 1` (body "process pending
strict-acknowledgement limit reached") or gRPC `RESOURCE_EXHAUSTED`. A gRPC
service method called directly, with no layer in front of it, takes the slot
itself before normalizing. OTAP batches take theirs after decode, when they
are submitted (see the OTAP paragraph below). The slot holds no ingest byte
charge of its own: the points a pending write enqueued are already charged to
the ADR-0069 byte budget. Because a slot is held while a body is still being
read or decoded, a bound below the in-flight ceiling, or a finite bound while
that ceiling is 0, also bounds strict requests in that phase, and strict
writes can be shed while fewer acks than the bound are pending.

The OTAP `ArrowMetricsService` stream differs. The same tower layer checks its
tenant credential on the stream's request head, before any frame is read, but
takes no permit there: OTAP takes one permit per `BatchArrowRecords`, after
tonic has read and decoded that batch's protobuf frame (up to the 16 MiB
message cap) and before its Arrow payloads are decompressed or decoded. An
authenticated OTAP client over the ceiling therefore still costs one decoded
frame per shed batch, which is answered with a `RESOURCE_EXHAUSTED` batch
status and ends the stream. The batch's permit is returned once its points are
enqueued, after the decoded batch has been dropped, so a batch waiting for its
strict ack holds neither.

No HTTP/2 stream cap is derived from this ceiling:
`SETTINGS_MAX_CONCURRENT_STREAMS` applies to a whole connection, and the gRPC
listener also serves Flight SQL and fragment fetches, which keep their
previous stream limits.

Worst-case memory bound at the default: each in-flight request holds at most
one decoded request body, and only between admission and enqueue; once its
points are enqueued the body is gone, the permit is back, and what the points
occupy is counted by the ADR-0069 byte budget instead. The largest such body
on any covered route is not
Remote Write's 64 MiB post-decompression cap (`MAX_DECOMPRESSED_PAYLOAD_BYTES`)
but the resolved label bytes the RW2 decoder retains after expanding symbol
references, bounded at `RESOLVED_LABEL_BUDGET_MULTIPLIER` (16) times that cap,
so as much as 1 GiB per request (see "Worst-case resident memory" below for the
resolve expansion); OTLP's per-request body is smaller
(`MAX_DECODED_MESSAGE_BYTES`/`MAX_REQUEST_BODY_BYTES`, 16 MiB). So the
process-wide worst case is on the order of 1024 * 1 GiB = 1 TiB if every
in-flight slot happens to be a max-size Remote Write RW2 request, or
1024 * 16 MiB = 16 GiB if all are OTLP. This is a coarse ceiling, not a
target: it bounds the worst case the operator is exposed to, not typical
usage, which is why the default is sized for concurrency headroom rather than
to fit a specific memory
budget. Operators tune `--max-inflight-ingest-requests` down to bring the
worst case in line with available memory.

### Generation live switch (ADR-0052)

`shard_count` is no longer fixed for a router's whole life: it is
generation-versioned per (tenant, signal) in the provisioning record
(`crates/ravel-catalog/src/provisioning.rs`). Each router holds a
`GenerationSwitch` that keeps one shard-actor set per distinct active
`shard_count` and routes a write with the count of the latest generation whose
`activation_hour` is at or before the write's wall-clock hour
(`ravel_catalog::active_shard_count`). A reshard's activation spawns the new
generation's set and routes subsequent writes to it while the old set keeps
draining and flushing under its original shard indices; no data is moved or
re-keyed. A router routes on its cached generation view while it is younger than
the refresh interval `C` (default 60s<!-- pin: const:ingest.provisioning_refresh_interval -->); once older, a write has the
provisioning record re-read, and is refused (typed error, the
`ravel_ingest_stale_provisioning_flushes_total` counter) if that gives it no
view the next section lets it route on. Operators append a generation with
`ravel-cli provision reshard`; the record enforces the append-only,
future-activation mutation model. See ADR-0052 for the full design.

#### Bounded grace window on a stuck re-read

Fail-closed staleness has an availability failure mode: if the store is slow
or unreachable for longer than `C`, no re-read succeeds and the router
would refuse or hold every write for as long as that lasts -- under
sustained store latency, a total ingest outage rather than a degraded one.
`GenerationSwitch::try_grace_extend` bounds that cost: it says whether
continuing to route on the last-known-good cached view is still provably
correct. `GenerationSwitch::route_write` asks it, for all three signals, in
this order:

1. A write that finds a view younger than `C` routes on it and waits for no
   read.
2. A write that finds no view, or an older one, joins the provisioning read in
   flight for its tenant and signal, or starts one. There is one such read at a
   time, shared with the flush-open check below. It runs in its own task, so a
   client that disconnects does not cancel it for the others.
3. The write waits for that read until 250 ms after the read started
   (`STALE_VIEW_READ_WAIT`), and routes on the view the read installs. The
   bound counts from the start of the read, not from the arrival of the write:
   a write that arrives when the read is already older than that goes straight
   to step 4.
4. If the read failed, is backed off (next section), or is still running at the
   bound, the write asks for the grace window, and routes on the cached view if
   it is granted.
5. If it is not granted, because no view is cached or the cached one is past the
   horizon, a write whose read is still running waits for the read to end. The
   router puts no bound of its own on that wait, and a write sent to
   ravel-server holds its byte charge meanwhile. The write then routes on the
   view the read installed, by the same two rules (younger than `C`, or inside
   its grace window), or is refused with `StaleProvisioningView`. It does not
   start another read. The read it joined can be older than the write: after a
   store recovers, such a write still waits for that read's store request to
   be answered or time out.

Writes that wait for one read are woken in the order they arrived. On
ravel-server's multi-thread runtime they can still reach the shards in another
order, as any concurrent writes can.

The horizon does not depend on why the read is missing: a read that failed and
one that has not answered leave the router with the same cached view and the
same bound on what it may have missed. Continue-on-stale is safe only when the
cached generation's validity horizon has not been crossed AND no pending generation change is
knowable: concretely, `hour_of(now_ns) < hour_of(view.refreshed_at_ns) +
min_lead_hours(C)`, where `min_lead_hours(C) = ceil(C) + 1` reuses the ADR's
own reshard lead-time floor in reverse -- a generation appended after the
router's last successful refresh cannot activate before that horizon, so a
cached view is provably still exactly what a fresh read would return for any
hour strictly before it. Once the horizon is crossed, an unseen append becomes
possible and the switch grants no set, which is step 5 above. The
horizon is tested where the routed rows' flush can open, not at routing time:
the switch routes only when `hour_of(now_ns + flush_trigger_age_bound) <
hour_of(view.refreshed_at_ns) + min_lead_hours(C)`, where
`flush_trigger_age_bound` is the largest age a buffer reaches before its flush
trigger fires when the flush is not deferred and the buffer is not held below
the idle byte floor (the largest of the flush delays, plus one flush tick;
about 40 s at the defaults). A row routed later would be acknowledged in
buffered mode although its undeferred flush trigger would open past the
horizon, where the scan-set check below holds the flush, and drops it if no
provisioning read succeeds within the bound of that hold and a read issued
after the hold was spent failed, or `max_flush_lifetime` more passed with no
read confirming the view, or a teardown drain did not confirm it, so in the
last `flush_trigger_age_bound` before the horizon the window is not
granted, and a write that no re-read helps is refused with the retryable
`StaleProvisioningView` (503) and nothing of it is buffered. That
refusal covers only the undeferred trigger. A buffer held below
`--idle-flush-byte-floor` (the ADR-1737 sub-floor hold, about
`max_flush_lifetime`, 1 h by default) or whose flush is deferred (by the
tenant flush share or the queued-flush cap, for the flush deferral cap,
3,559.8 s at the defaults, or longer) can still open past the horizon after its rows
were acknowledged; it is then held under the bounded stale-view hold, and
dropped if no provisioning read succeeds within the bound and a read issued
after the hold was spent failed, or `max_flush_lifetime` more passed with no
read confirming the view, or a teardown drain did not confirm it
(docs/consistency-model.md, acknowledgement case nine). The grace
window degrades cost under
store latency, it never converts a genuine shard-count change into silent
wrong-routing. A router routing through this window increments
`ravel_ingest_grace_extended_stale_flushes_total`, distinct from
`ravel_ingest_stale_provisioning_flushes_total` (which counts a flush that
still failed closed), so sustained store degradation is visible as "degraded
but available" rather than indistinguishable from an outage.

#### Read backoff on a failed re-read

A record that keeps failing to read (a store that serves it with a failing
checksum, say) would otherwise be read again on every write for that tenant.
After a failed re-read the switch records a retry time for the tenant: 1
second after the failure, doubling on each consecutive failure up to 30
seconds. A failure counts as consecutive only when its read was issued at or
after the current retry time. A burst of concurrent writes shares one read, so
one failure backs off for 1 second, not 30. Until then a write that finds a
stale view issues no GET and waits for none; it still
tries the grace window above and otherwise fails closed with
`StaleProvisioningView`. The flush-open background re-read obeys
the same window. A successful read removes the entry, and idle-tenant
eviction removes one whose last failure is older than the idle threshold, so
the switch holds an entry only for a tenant whose last read failed.
Each failed read logs one ERROR line (tenant hash, signal, cause, delay to
the next read) and counts once under
`ravel_ingest_provisioning_read_failures_total{mode,signal,cause}`, `cause`
being `store` for a failed GET and `decode` for a record that did not decode
or failed its checked read. The server's first-write provisioning check
(`ProvisioningRecordWriter::ensure`) stays fail-open on a store error and
backs off per (tenant, signal) on the same schedule, so it issues no store
read inside the window either. A hard failure there (a record that does not
decode, declares an unsupported version, is misfiled, has a corrupt
generation history, or whose configured `shard_count` would hide data) backs
off the same way: every request inside the window fails with the same typed
error without a store read, and
`ravel_provisioning_shard_count_mismatch_total` counts the read, not each
refused request.

#### Decrease and the straggler slack window `S`

On a decrease (say 8 shards down to 4), a write routed under the retiring,
larger generation lands in a shard index the successor's range does not cover
(e.g. shard 6). Such a straggler stays findable: a flush pins its ingest-hour
bucket at flush-open, but its records were routed up to `max_flush_delay`
earlier and the flush lives at most `max_flush_lifetime`, plus inter-writer
clock skew, so a write routed just before the activation can land in an
ingest-hour bucket just after it. The read side keeps the retiring generation's
count in the scan set for `S = ceil(max_flush_delay + max_flush_lifetime + max
clock skew)` hours past the successor's activation
(`ravel_catalog::DEFAULT_SCAN_SLACK_HOURS`, `S = 3` with today's defaults:
`ravel_catalog::FLUSH_BOUND_SLACK_HOURS` = 2 <!-- pin: const:catalog.flush_bound_slack_hours --> from flush timing plus
`ravel_catalog::TOLERATED_CLOCK_SKEW_HOURS` = 1 of tolerated inter-writer clock
skew), so a straggler that lands within `S` hours of the activation is
still scanned and returned, for any writer whose clock skew stays within
`TOLERATED_CLOCK_SKEW_HOURS`. A writer skewed beyond that bound has no
read-side fix -- no finite slack covers unbounded skew -- and is a distinct,
open hazard: routing itself has no local signal to detect its own clock's
disagreement with the fleet's shared notion of "now", so it cannot clamp or
reject on skew it cannot observe. On an increase no slack is needed: the old,
smaller range is a subset of the new one.

The queued-flush cap adds a term `S` does not include. A shard at
`max_queued_flushes` refuses its size and age triggers and leaves the rows
buffered, while the ingest-hour bucket is pinned from the clock reading taken
when the flush finally opens, so a deferred flush's records land in a later
ingest hour than their routing by the length of the deferral as well. One
deferral round waits for a queued flush to leave the shard's `JoinSet`, which
under a stalled store takes up to `max_flush_lifetime`, and a deferral can take
any number of rounds. Left unbounded, a straggler deferred at the cap during a
shard-count decrease could land in an ingest hour the retiring generation's
scan set no longer covers.

The flush deferral cap bounds it for every acknowledged strict-mode write
(ADR-1642 deferral cap amendment). `IngestConfig::flush_deferral_cap_ns` is
`S`'s flush term less `max_flush_lifetime` less
`IngestConfig::flush_trigger_age_bound_ns`, the largest age any buffer reaches
before its flush trigger fires leaving out the sub-floor hold: the largest of
`max_flush_delay`, `max_flush_delay_idle` and (when adaptive delay is on) the
adaptive corridor's widest ceiling, `strict_visibility_budget_ns` less one
`put_retry_base_delay`, plus one flush tick
(`IngestConfig::effective_flush_tick`, described with the age trigger below):
`7200s - 3600s - (40s + 0.2s) = 3559.8s` at the defaults, whatever
`idle_flush_byte_floor` holds, since the sub-floor hold is not a term. For a
buffered row outside that hold the cap bounds when the refusal starts: before
the row could open its flush too late for `S`. Buffered rows held under a
non-zero `idle_flush_byte_floor`, and rows of a strict write that already
timed out (`AckTimeout`), are not bounded by the cap. Each tenant buffer
records when its trigger was first refused, and each shard publishes its oldest such deferral to the router. A strict
waiter on a buffer whose deferral has reached the cap is answered with the
outcome-unknown `Abandoned` (503) instead of an ack, and its rows are still
written by the flush that opens past the cap. While the shard's oldest
deferral is at the cap the router refuses every write routed to it before enqueue, in both write modes, with the
retryable `DeferralCapReached` (429 / `RESOURCE_EXHAUSTED`, counted on
`ravel_ingest_deferral_cap_refused_total`), and the shard refuses a strict
append that was enqueued just before. It accepts again once its deferred
flushes have opened. A shard whose actor has died is checked before the cap,
so it answers `ShardUnavailable` (and a metrics shard is respawned) rather
than refusing at the cap, and each actor clears its deferral start when it
exits. Deferred buffers are always due and retry oldest deferral first.
`ravel_ingest::shard::tests::a_deferred_flush_is_never_acked_past_the_flush_bound_slack`
holds the bound on a live shard actor. What the cap does not bound is a
buffered-mode row acknowledged before its shard reached the cap: that buffer
still waits for a queue slot for as long as the stall lasts.

Those rows, the sub-floor-held ones and the rows of a timed-out strict write
stay visible anyway, because the writer keeps every flush inside the scan set
of the hour it pins (ADR-1642 scan-set amendment). At flush open, after the
queued-flush refusal and the flush-clock checks and before a `seq` is taken,
each shard actor (metrics, logs, spans) asks its router's `GenerationSwitch`
whether its index is below `ravel_catalog::scan_count(generations, h,
DEFAULT_SCAN_SLACK_HOURS)` for the hour `h` it is about to pin, on the
tenant's cached generation history. That view is trusted for `h` only before
`hour(refreshed_at) + ceil(C) + 1`, the grace-window horizon routing uses.

- Inside the scan set, the flush writes in place, however long it was
  deferred.
- Outside it, nothing is written under that index. The actor routes the
  buffer's rows with the pipeline's own routing function under the count of
  the tenant's current generation and sends each target shard one hand-back
  message, after checking that every target's actor is live (a dead or closed
  target keeps the whole buffer where it is). A target whose mailbox closes
  between that check and the send returns its message, and its rows and
  charges go back into the source buffer for the next flush attempt to retry;
  the strict waiters were already answered, so nothing is acknowledged twice.
  The target merges the rows
  without admission or the deferral-cap refusal, keeping their original
  arrival times, and flushes them on its own triggers. Each target carries a
  clone of every ADR-0069 charge the buffer held, so the bytes stay charged
  once until the last of those flushes ends. A strict waiter on the buffer is
  answered with the outcome-unknown `Abandoned` (503). The current generation
  is in the scan set of every hour its shards pin, so rows are handed back
  again only if another reshard activates first.
- With no view, or one past its horizon, the flush does not open and the
  buffer stays as it was. The episode counts once per buffer on
  `ravel_ingest_stale_provisioning_flushes_total`, however many triggers
  retry it, and the switch starts one background re-read of the tenant's
  provisioning record; the next trigger retries on the refreshed view. A
  drain (`flush_all`, `FlushNow`, shutdown, channel close) does not leave it
  to the next trigger: it waits for that re-read, joining one already in
  flight, for at most `max_flush_lifetime`, and then applies the check, so one
  drain flushes every buffer the re-read confirms. Only a re-read that fails
  keeps the buffer.
  The hold is bounded (ADR-1642 stale-view hold amendment). The
  buffer records the clock reading of the first enforced attempt that found
  no trusted view. A flush attempt that gets a scan-set or hand-back verdict
  clears it, including a hand-back that keeps the rows because a target is
  not live or its mailbox is full. A provisioning read issued at or after
  that reading that succeeds restarts the hold at the next attempt that still
  finds no trusted view, whether or not attempts were made in between (a
  deferred flush makes none). Once `max_flush_lifetime` has passed with no
  provisioning read succeeding since the hold began, the next flush attempt
  spends the hold. It does not drop the buffer yet: it starts a background
  re-read of the record, or joins one in flight, records when that read was
  issued, and keeps the buffer. The shard actor does not wait on the store
  for that read; only a drain does, with the bounded wait above. A read
  joined that was issued before the spend does not count, and a read the
  read backoff refuses (below) counts as not yet issued; a later attempt
  asks again. A read issued after the spend that installs a trusted view
  opens the flush at the next attempt. The buffer is dropped once a read
  issued at or after the spend has failed, or `max_flush_lifetime` has
  passed since the spend with no read confirming the view. That attempt drops
  the buffer unwritten instead of holding it again: strict
  waiters are answered the retryable `Abandoned` (503), dropping the buffer
  refunds its ADR-0069 byte charges, the drop is logged at ERROR, and
  `ravel_ingest_abandoned_stale_provisioning_total` counts it once per
  buffer. A teardown drain (shutdown, channel close) that still finds no
  trusted view writes the buffer in place inside that bound, as the
  first exception in docs/consistency-model.md's "Online resharding" states,
  and drops and counts it past the bound, since the actor is ending and no
  later attempt can wait for a read's answer.

A late flush also never writes under an hour its routing generation does not
own (ADR-1642 generation-mismatch amendment). Inside the scan set, the same check asks
`ravel_catalog::stable_generation_for_hour` whether one generation owns `h`
alone, the rule the distributed query planner's pushdown gate uses. When it
does and that generation routes at a shard count other than the count of the
set holding the buffer, the flush writes nothing under its own index and hands
the rows to the owner's set, by the same mechanism and with the same charges,
waiter answer and fail-closed view as above, so every row of an owned hour
sits at the index the owner routes it to. Without that, a series could sit at
two indices in an hour the planner splits by shard index, and slice workers
would each count part of it. Generations that share a count route every row
alike, so the comparison is by count. Inside the activation overlap, the `S`
hours after an activation, no generation owns the hour and the flush writes in
place as the scan set allows. A hand-back to a larger set (after a reshard to
more shards) does not wait for room in a target's mailbox, so waits between
sets form no cycle: a full mailbox returns the rows to the source buffer and a
later trigger retries. That retry is bounded by the flush deferral cap
(`IngestConfig::flush_deferral_cap_ns`, 3559.8 s at the defaults), counted
from the buffer's first failed mismatch hand-back or its queued-flush
deferral, whichever is earlier: once a buffer has waited that long, its next
flush writes the rows in place, and a strict waiter still on the buffer is
answered `Abandoned` rather than acknowledged from that flush. A target that
is not live (dead, condemned, or its mailbox closed, at the liveness check or
at the send) is not retried, since it cannot come back to take the rows: the
flush that found it writes them in place at once. A strict waiter on that
buffer is acknowledged from that write when the target was not live at the
check; when it closed only at the send the waiter was already answered
`Abandoned`. A dead metrics shard is respawned only by a write routed to it
that observes the death, which nothing bounds, so it counts as not live. A
drain does not wait for the cap. It makes at most `MAX_FLUSH_ALL_PASSES` (4)
enforced passes, yielding between them so a full target can take the rows;
then `flush_all` makes one last pass, with the lag check still enforced, over
buffers still holding rows a full mailbox returned, and a teardown makes at
most 4 bypass passes; a hand-back that fails there writes the rows in place.
An explicit drain can still answer with such rows buffered: when that last
pass is refused by the ADR-1685 lag check or an ADR-1307 regression, finds no
view it can trust after its re-read, or finds the hour turned into a
retired-index hand-back that fails, the rows stay for a later trigger. On a
teardown, rows a regression refusal keeps through every bypass pass are
counted on `flush_all_residue_tenants` like any other residue. Rows written
in place this way are found by
readers, since they are inside the scan set, but the hour stays
pushdown-eligible with their series at two shard indices, so a distributed
pushdown over it can split those series across two slices. Only the first
such write per tenant, cause (a target not live or, on a drain's last pass,
still full; or the retry spent) and pinned ingest hour on a shard logs a WARN,
with the tenant, shard, hour and target count; a flush of that tenant that
opens inside the scan set, or hands all its rows over, re-arms it. A shard
remembers at most 4096 tenant and cause pairs: past that it forgets older
hours first and then everything, so a pair can warn again in the same hour.
The `generation_mismatch_written_in_place` counter below, exported as
`ravel_ingest_generation_mismatch_in_place_writes_total`, moves on every such
write, so it, not the WARN, is the signal to alert on.

A hand-back a target accepted is written unless the target's actor panics
before writing it, which loses its buffer as any shard death does, or the rows
cannot merge into the target's buffer, which drops them with an ERROR. For
metrics that is a series id already buffered under another label set. Log
records in the other buffer layout (row-major against columnar) are converted
and merged (ADR-5213 decision 6), and are refused only on a stream conflict
(two `stream_attrs` blobs for one stream id within the row side or across the
two layouts) or when the row side cannot be converted (a record past one
batch's `u32` value offsets, or any `try_from_rows` failure; `rows_to_batches`
in crates/ravel-ingest/src/log_shard.rs). The refused lines are counted by
reason in the log metrics snapshot's `lines_refused_without_waiter`
(`stream_collision_within_rows`, `stream_collision_across_shapes`,
`conversion_limit`; test `a_refused_hand_back_is_counted`) and logged at
ERROR (`absorb_records` in the same file). `/metrics` renders that field as
`ravel_ingest_lines_refused_without_waiter_total{signal="logs",reason}`
(test `lines_refused_without_waiter_render_on_metrics`). Each shard actor closes its
mailbox when it takes `Shutdown`, before its teardown flush, and absorbs every
hand-back still queued, so its teardown flush writes those rows; a send after
the close fails as closed, which for a generation-mismatch hand-back makes the
source write the rows in place on that flush and for a retired-index one keeps
them with the source.

Each pipeline counts hand-backs as `rerouted_flushes`, once per flush attempt
that delivered rows to at least one target, and each one also on exactly one
per-reason counter: `rerouted_flushes_retired_index`, or
`rerouted_flushes_generation_mismatch` for an hour another generation owns.
The two per-reason counters are exported as
`ravel_ingest_rerouted_flushes_total` by signal and `reason`, each series
read from its own counter. Each pipeline's snapshot also carries
`generation_mismatch_written_in_place`, one per buffer written in place while
a mismatch was detected, exported as
`ravel_ingest_generation_mismatch_in_place_writes_total` by signal. The first
hand-back of an episode on a shard logs once at WARN with its reason
(`retired_index` or `generation_mismatch`). A hand-back that keeps its rows,
a retired-index one that finds a target not live or its mailbox closed, or a
generation-mismatch one that finds a target's mailbox full on a send that may
not wait, counts once per buffer on `ravel_ingest_hand_back_failures_total`
and logs once (WARN for metrics, whose dead shard the next write routed to it
respawns; ERROR for logs and spans, whose dead shard is condemned, so
retired-index rows wait for the teardown drain). A generation-mismatch
hand-back whose target is not live keeps nothing, so it is not counted there;
its in-place write counts on `generation_mismatch_written_in_place`.
`flush_all` repeats while a pass handed rows back, and `shutdown` drains
shard sets largest first, listing them again after each one because a
hand-back can construct the current generation's set during the drain, so
rows handed back to a smaller set reach a set that has not drained yet. A
shutdown or channel-close drain whose own re-read failed writes the rows in
place on its teardown bypass passes rather than drop them, with a WARN. One
whose target is not live for rows outside the scan set writes rows known to be
invisible: that write logs at ERROR with the tenant, shard and hour and counts
on `ravel_ingest_teardown_unscanned_writes_total`.
`crates/ravel-ingest/tests/scan_set_handback.rs` holds this for all three
pipelines.

Neither obvious fix is available.
Raising `FLUSH_BOUND_SLACK_HOURS` does not work: it is a frozen
read-side contract, and no fixed value bounds an unbounded number of rounds.
Pinning the ingest-hour bucket *before* the cap check and carrying it across
the deferral does not work either, and is the worse of the two, because it
moves the same overrun onto the other side of the flush. The catalog seals an
ingest hour `H` once `max_flush_lifetime + clock_skew_allowance +
fold_safety_margin` have passed since `H` ended (4800s at the shipped catalog
defaults). That margin is the budget for the span between a flush pinning `H`
and its commit record landing, and it is sized for one flush lifetime precisely
because the pin is taken when the flush opens. A carried pin spends the
deferral out of it instead: a trigger firing at the end of `H` leaves the whole
4800s and no more, while one deferral round costs up to `max_flush_lifetime`
(3600s) and the flush it then opens gets its own 3600s before abandonment, so
7200s against 4800s with a single round. The two outcomes are not comparable in
severity. A record past `S` is invisible to the retiring generation of a
shard-count decrease, for the width of that window; a record in a sealed hour
is never read again at all, because resolution starts its listing at
`watermark_hour + 1` and the folded snapshot that represents `H` from then on
was written without it, and the fold watermark only moves forward. The
seal-divergence check classifies it `missing`, and that check detects and
reports, never repairs.
`ravel_ingest::shard::tests::carrying_a_pre_deferral_pin_would_write_into_a_sealed_hour`
holds that arithmetic against the catalog's own margin constants, which is why
the deferral is bounded instead.

Operationally: do **not** decrease `shard_count` and immediately assume every
prior write is now under the new, narrower range. For `S` hours past the
activation, queries still fan out over the wider retiring range for the affected
hours (a bounded number of extra, mostly-empty LISTs). A commit token minted
before the decrease resolves regardless of `S` -- it names its exact object -- so
read-your-write never depends on the window. Reshard with:

```
ravel-cli provision reshard --tenant <t> --signal <s> --shard-count <n> [--lead-hours <L>]
```

`--lead-hours L` places the activation `L` hours out and must satisfy `L >=
ceil(C) + 1` (the CLI refuses less), so every live writer refreshes its record
view within `C` and observes the new generation before it activates -- or
fail-stops. `C` bounds when writers pick up the change; `S` bounds how long
readers keep scanning the old range after it. See docs/consistency-model.md,
"Online resharding", for the reader/writer transition contract.

## Shard actor

Single task per shard. No locks on the hot path; all state actor-local:

- `buf: HashMap<SeriesId, SeriesBuf { labels: LabelSet, samples: Vec<Sample> }>`
- `exemplars: Vec<IngestExemplar>` in arrival order, one per exemplar the wire
  admitted for a series routed to this shard (ADR-0047)
- `est_bytes`: running estimate of what the BUFFER holds (samples * 16 + label
  bytes on first sight, plus the `IngestExemplar` struct width and its
  attribute bytes per buffered exemplar). "Label bytes" means what the buffer
  holds, not what the object will hold: each label costs `size_of::<Label>()`
  (two `String` headers, 48 bytes) plus its name and value bytes. Leaving the
  header term out understates a ten-label series by roughly 480 bytes against
  the 200 it counts, so the process-wide memory budget below would fire late
  on exactly the label-heavy workloads it exists to bound. A log buffer holds
  rows or columnar batches, and each is charged what it holds (ADR-5200
  decision 1). A row write is charged `est_record_bytes`: the body, severity
  text and stream attribute blob, a `(String, AttrValue)` pair header plus key
  and value bytes per attribute, and 32 fixed bytes. A columnar batch, the
  shape the default OTLP/HTTP path buffers, is charged `est_columnar_bytes`:
  the length of every buffer the batch owns times its element width, plus
  the `ColumnarLogBatch` struct itself once per batch (472 bytes on a 64-bit
  target), since a buffer holds one struct per batch and small pieces stay
  separate batches until their run reaches a coalesce mark. That is
  21 bytes per row for the fixed columns (two timestamps, severity number,
  flags) and 4 for the stream reference; the value bytes of body, severity
  text and every dynamic column, with 4 bytes per `u32` offset; the packed
  trace and span ids and their presence bitmaps; one stream id, one blob
  header and the blob's bytes per distinct stream; per dynamic column its
  struct, its name once and its presence bitmap, 8 bytes per `I64` or `F64`
  cell and 1 per `Bool` cell, and for a `List` or `Map` cell the original
  value it keeps beside its canonical bytes; any column dictionary's
  entries, distinct values and ids; and, per row, the header of its
  residual attribute list, with each residual attribute at its pair header
  plus key and value bytes. No pair header or column name is charged per
  cell, because a batch holds neither per cell. Rows written into a columnar
  buffer are converted to batches and keep the `est_record_bytes` charge
  they were admitted with.
- `flush_est_bytes`: running estimate of what the OBJECT will hold, the figure
  the size trigger reads. Same points, different model: label and attribute
  text once per series, no struct headers, 16 bytes per scalar sample, and a
  per-series and per-record fixed term for the columns a writer always
  emits. The two estimates are not interchangeable. On a ten-label series the
  buffered figure is roughly 750 bytes per sample against the object figure's
  16 to 210, so a size trigger reading `est_bytes` fires at a few percent of
  `target_bytes` and writes objects that multiply the request cost of every
  stored terabyte. The same split applies on all three signals
  (`est_record_bytes`/`est_record_object_bytes` for logs,
  `est_span_bytes`/`est_span_object_bytes` for spans), but counting text
  once per series is the metrics model only. The log object estimate counts,
  for every record, the body, the severity text, the stream attribute blob
  and every attribute's key name and value bytes, plus 48 fixed bytes. The
  span object estimate counts, for every span, the name, the status message
  and every attribute's key and value bytes, plus 64 fixed bytes. Both are
  upper bounds on the stored object, because the writers dictionary-encode or
  intern repeated keys and compress their blocks. Measured on 2026-12-08 for
  logs: one server in the default mode and configuration (4 <!-- pin-allow: historical: the configuration of a measured run --> shards, 8 MiB
  `target_bytes`, 2 s flush delay) on an 8-vCPU host writing to GCS, under
  120,000 lines per second of OTLP/HTTP logs with 1,221 streams and 29.13
  attributes per record. Thirty consecutive L0 objects of one shard held
  337,100 records in 23,509,875 bytes: 783,662 bytes and 11,237 records per
  object, 69.7 stored bytes per record. They were written about 0.4 s apart,
  inside the flush delay, so the size trigger cut them: the estimate reached
  8,388,608 bytes at 11,237 records, about 746 estimated bytes per record,
  10.7 times the stored bytes. That ratio belongs to this record shape; a
  shape with fewer or shorter attributes sits closer to 1. The span estimate
  has not been measured against stored bytes.
- `oldest_ns`: ingest-arrival time of the oldest buffered point
- `waiters: Vec<oneshot::Sender<...>>` for strict-mode acks in this flush window
- writer identity: (writer_id uuid, epoch, next_seq) owned by the process

Loop over `select!`:
- message received: merge points, push `ack` to waiters (strict) or reply
  immediately (buffered), flush if `flush_est_bytes >= target_bytes` (default
  8 MiB<!-- pin: const:ingest.target_bytes -->), which is an estimate of the object this flush would write, not of
  the memory the buffer holds. A memory backstop fires the same flush when
  `est_bytes` reaches `max(target_bytes, min(64 MiB, ceiling / 8))`, where
  `ceiling` is the configured `--max-ingest-buffer-bytes`, so a tenant whose
  struct headers dwarf its payload still flushes before one buffer can hold an
  unbounded amount of resident memory; the process-wide ceiling below is the
  admission-side bound and sheds rather than flushes, so it cannot stand in
  for this one. The backstop is a share of the ceiling rather than a constant
  because a constant calibrated against the default ceiling inverts on a
  replica sized below it: one buffer would fill past the whole budget and shed
  every other tenant's write, and shedding is what the backstop exists to
  avoid. `--max-ingest-buffer-bytes 0` (unlimited) has no ceiling to take a
  share of, so the 64 MiB cap applies alone. A ceiling under `8 *
  target_bytes` leaves `target_bytes` as the backstop, because a backstop
  under the target would become the effective size trigger. A flush the
  backstop fires is the one trigger the queued-flush cap never refuses
  ("Pipelined flushes (ADR-0067)" below): the backstop is the
  only bound on one buffer's resident memory, so it spawns even at the cap.
  Before merging, each point's series_id is checked against the
  canonical label set that id already claims in the buffer; a mismatch
  (hash collision) rejects the point with a typed error and increments
  the series_id_collisions counter instead of silently merging
  (ADR-0005 fail-loud rule).
  The same pass checks each point's value kind (scalar or native histogram,
  each cumulative or delta: four kinds, "Delta-temporality points" below)
  against the kind its series_id already has in the buffer or earlier in the
  message (ADR-0716 decision 5). The check covers one shard buffer lifetime,
  which is one flush and one segment, because a segment stores one kind per
  series. A mismatch refuses the whole message on that shard with
  `WriteError::SeriesValueKindMismatch`, leaves the buffer as it was, and
  increments the same series_id_collisions counter. The ingest endpoints
  answer it with HTTP 400 (OTLP/HTTP, Remote Write) or `INVALID_ARGUMENT`
  (OTLP/gRPC, an OTAP batch status), also when a sibling shard of the same
  write committed; the message then ends by saying that part of the request
  was committed. When several shards fail, the answer is the first retryable
  shard error in shard order, or the first shard error when none is retryable
  (`Submitted::acks`). A sender that drops the batch on a mismatch loses the
  refused shard's whole message, including the points of unrelated series that
  route to that shard. A buffered write is acknowledged before the merge, so
  its sender does not see the refusal: its rows are dropped and counted under
  `ravel_ingest_acknowledged_rows_lost_total{cause="merge_refused"}`. Ingest
  keeps no record of a series' kind across flushes: a series that changes kind
  between two flushes is accepted, and both writes are durable, each in its
  own segment (test `ingest_accepts_kind_change_across_flushes`). So a refused
  batch that holds one kind and met the other in the buffer would be accepted
  after that buffer's next flush, unless the other kind arrived there again
  first, and is lost when its sender drops it on the 400, a loss ADR-0716
  decision 5 accepts; a batch that holds both kinds itself is refused on every
  resend.
  A `WriteMode::StrictArrival` write (ADR-2793 decision 2) has the same ack
  contract as a strict one, and its flush opens on arrival rather than on the
  age tick. When the size trigger did not fire and the tenant has no flush in
  flight on this shard, the handler opens the tenant's flush at once,
  recorded as `FlushTrigger::Arrival`. When the tenant does have one in
  flight, the write marks the buffer arrival-pending and counts one
  `arrival_coalesced`; the reap below opens it, so every arrival write that
  lands behind an in-flight flush shares the next one. An arrival-pending
  buffer keeps its age threshold, measured from its own oldest row and not
  from when the in-flight flush started: once that row is older than the
  threshold while the flush is still in flight, the tick flushes the buffer by
  age as it would a strict buffer. A buffer leaves the map without its
  arrival-pending mark whenever a trigger takes it for a flush, so one the
  flush puts back (deferred at the queued-flush cap, refused on the clock, or
  kept by the scan-set check) waits for its next trigger like any other
  rather than being reopened by the reap.
- flush reaped (a spawned flush task finished): prune the tenant shares, then
  open the flush of every arrival-pending buffer that still holds a strict
  waiter and whose tenant now has no flush in flight, in the age tick's
  order (deferred buffers first, oldest deferral first, then oldest row).
  The scan covers the buffers the actor already holds, so it costs the
  tenant count per reap and nothing per write.
- flush tick (interval `min(flush_tick, max_flush_delay / 4)`, where the
  quarter delay is raised to a 25 ms floor, ADR-3492 decision 6; `flush_tick`
  defaults to 200 ms<!-- pin: const:ingest.flush_tick -->, so the interval is 200 ms at the default 2 s <!-- pin: server:--max-flush-delay -->
  `max_flush_delay`, 100 ms at 400 ms and 25 ms at 100 ms or less, while a
  `flush_tick` configured below 25 ms is used as is): flush if `oldest_ns`
  older than an age threshold, and buffer non-empty. The threshold is `max_flush_delay`
  (default 2 s<!-- pin: server:--max-flush-delay -->) when the buffer has a strict-mode waiter or already holds
  at least `min_flush_bytes` (default 256 KiB<!-- pin: server:--min-flush-bytes -->) of object bytes, on the same
  `flush_est_bytes` estimate the size trigger reads; otherwise the buffer is idle
  and the threshold is `max_flush_delay_idle` (default 40 s<!-- pin: server:--max-flush-delay-idle -->) instead
  (ADR-0051 section 7). Strict-mode ack latency is unaffected, since a
  strict write always leaves a waiter in the buffer for its whole flush
  window; only a low-volume buffered-mode tenant's PUT cadence changes.
  ADR-0076 decision 4 sized this tier against a buffer fill rate stated in
  buffered-memory units, so its worked example reaches `min_flush_bytes`
  sooner than a buffer does today: the knob is unchanged, the unit it counts
  is not. Reasoning about how long a tenant takes to reach either threshold
  starts from the object-bytes model above.
  A third tier sits under the idle one and is off unless an operator asks for
  it (ADR-1737). With `--idle-flush-byte-floor` set to a non-zero byte count,
  an idle buffer holding fewer than that many object bytes waits for the
  sub-floor hold, `max_flush_lifetime` less one flush tick, instead of
  `max_flush_delay_idle`, and the flush that opens is recorded as
  `FlushTrigger::AgeFloor` and counted in `flushes_by_age_floor` rather than
  in `flushes_by_age`. The tick is held back so that the age check's own tick
  of lateness fits inside the hour: the worst buffer age when the flush opens
  is then exactly `max_flush_lifetime`, which is the figure
  `ravel_catalog::FLUSH_BOUND_SLACK_HOURS` is derived from. Since the tick
  follows `max_flush_delay`, a shorter delay lengthens the hold: at a 25 ms
  tick it is 175 ms longer than at the default delay's 200 ms<!-- pin-allow: derived: the flush tick at the default flush delay -->. The floor is read
  against `flush_est_bytes`, the same object-bytes estimate `min_flush_bytes`
  uses, and a buffer crosses tiers upward as rows arrive, so a trickle that
  reaches the floor flushes on the idle clock measured from its oldest row
  rather than on the hold. A buffer that crosses the floor later than
  `max_flush_delay_idle` after its oldest row is already past that clock, so
  it flushes on the next tick once it crosses. The default is 0 bytes<!-- pin: server:--idle-flush-byte-floor -->, which
  disables the tier and leaves every buffer on the two clocks above. A non-zero floor widens the buffered-mode loss
  window for a buffer below it from `max_flush_delay_idle` to
  `max_flush_lifetime` (docs/consistency-model.md), and the floor must be
  below `min_flush_bytes`: `IngestConfig::validate` refuses anything else and
  `ravel-server` refuses to start on it.
- channel closed (router dropped): flush the remaining buffer before
  exiting rather than discarding it; points that still fail to flush are
  counted, never silently lost. The drain (`flush_all`, shared with
  `FlushNow` and `Shutdown`) retries over fresh tenant snapshots until the
  map empties, bounded by a small pass cap: a clock-refused flush re-buffers
  its tenant (ADR-1307), so a single snapshot would strand it on this
  graceful path. How residue left after the cap is reported depends on the
  caller: on `Shutdown` and channel close the actor stops next, so nothing can
  retry it and it is logged at ERROR and counted
  (`flush_all_residue_tenants`, a durability defect). On `FlushNow` the actor
  keeps running and the residue stays buffered with its arrival timestamp, so
  the age tick retries it; that case is logged at WARN and not counted.
  A drain flushes every buffer regardless of size or age, so the sub-floor
  hold does not change how many PUTs a drain writes: each buffer with data is
  one flush whether it is 40 seconds or an hour old. What it changes is what
  the residue holds when the drain runs out of its bound. With
  `--idle-flush-byte-floor` set, a near-empty tenant's residual buffer can
  carry up to an hour of its rows instead of 40 seconds' worth, and on
  `Shutdown` those rows were already acknowledged, so
  `flush_all_residue_tenants` is counting a proportionally larger loss.

Shard-actor death is observable and recoverable. A shard
actor dies when its flush task panics (a split-brain commit is one such
case): the task ends, its channel closes, and the next write to that
shard sees the closed channel or a failed ack receiver. The router
counts that death a single time, using the incarnation the write
captured, so concurrent writers racing on the same dead channel do not
double-count it, and:

1. It increments `shard_deaths` and respawns the actor with a fresh
   `writer_id`, up to `MAX_SHARD_RESPAWNS` (3) respawns per shard. The
   respawn restores write capacity for the shard; it does NOT restore the
   dead actor's buffered points, which are lost (documented at-least-once:
   nothing buffered was acknowledged). The write that observed the death
   still returns the typed shard-unavailable error; the client retries and
   the retry lands on the fresh actor. The replacement continues the same
   monotonic flush-open floor (ADR-1307): the floor belongs to the shard, not
   to one actor, so a respawn cannot stamp a `created_unix_ns` behind what
   the dead incarnation already committed for that shard.
2. The budget is spent within a window, not over the process lifetime. A
   shard that runs a whole `max_flush_lifetime` (1 hour by default) without
   dying has its spent respawns decay to zero, so three unrelated transients
   hours apart never accumulate into a condemnation while a crash loop still
   exhausts the budget in seconds. The decay does not un-condemn a shard.
3. Once a shard has spent its respawn budget, the next death condemns it:
   the router stops respawning, increments `shards_condemned` once for that
   shard, and `IngestRouter::ready()` turns false. `services/ravel-server`
   ANDs that into `/readyz`, so a condemned shard makes the process report
   not-ready. That sheds traffic (Kubernetes removes the pod from its Service
   endpoints) but does not restart or reschedule it: `/healthz` is
   deliberately independent of ingest health, so an operator has to roll the
   pod. A condemned shard cannot recover in-process.

Surviving shards keep working throughout.

Operationally (see docs/guides/operations/troubleshooting.md,
"Readiness, storage and authentication"): on this pipeline `shard_deaths`
counts every death including respawned incarnations, so it can exceed
`shard_count` (the log and span pipelines never respawn and count once
per shard of each live shard-actor set, see their sections below); a low
steady rate is transient recovery, a sustained climb on one shard is a poison-pill
input. `shards_condemned` counts each condemned shard at most once per live
shard-actor set (one set per distinct active `shard_count`), so under
resharding it is bounded by the sum of those sets' shard counts rather than
`shard_count`; any nonzero value means the process is
not-ready and will stay that way until someone rolls it, so alert on
`shards_condemned > 0`.

Flush (still inside the actor; ingest-ordering per shard is the point):
1. Build RSEG via `ravel-segment::SegmentWriter` (one segment per tenant in
   the buffer; actors buffer per tenant already, key the buf map by
   (tenant, series_id)).
2. blake3 -> data key -> data PUT (Overwrite), retried on retryable errors
   until the flush's deadline.
3. Build CommitRecord, `ravel-commit::publish` (CreateIfAbsent + idempotency
   check) -> CommitToken, retried the same way under the same deadline.
4. Send token to all waiters; clear buffer; seq += 1.
5. On permanent failure: error to all waiters, drop the buffer, count the
   flush. A strict write waits for its flush, so it was not acknowledged and its
   client can retry. A buffered write was acknowledged at enqueue; its rows are
   dropped, and `ravel_ingest_acknowledged_rows_lost_total` counts them by cause.

Step 1 also decides which buffered exemplars the object carries (ADR-0047
decisions 1 and 2). An exemplar whose parent sample is not in this flush is
dropped first, before the cap, since the object carries no measurement for it
and the writer treats such a record as an error rather than a silent drop.
What survives is offered to an `ExemplarCap` built for this flush and dropped
with it (a shard-lived cap would hold an unbounded per-series map), newest
-first with a stable sort, because `ExemplarCap::admit` is first-wins and
never retracts. A flush with nothing admitted emits no EXEMPLARS section at
all. Both outcomes are counted (`exemplars_written_total`,
`exemplars_dropped_total`) so the drop stays visible.

The commit record's `ingest_hour_bucket` is derived from the flush-open
clock reading at step 1, before the segment is built. A non-positive or
non-representable reading fails the flush the same way a segment-build
error does (typed `SegmentBuild` error, every waiter acked with it, no
object written) rather than defaulting to bucket 0 (ADR-0051 section 7):
a fallback bucket would make the data undiscoverable by hour
with no trace of the failure.

After that plausibility check, and before the ADR-1307 monotonic floor is
consulted, the actor compares the raw reading with the object store's
observed clock, the latest response `Date` the store adapter saw
(ADR-1685). If the reading lags that observation by more than
`DEFAULT_CLOCK_SKEW_ALLOWANCE_NS` (five minutes), the flush is refused the
same way an over-bound clock regression is: every strict waiter gets the
retryable `Abandoned` (503), the buffer goes back into the tenant map for
the next trigger, nothing is written, and `clock_lag_refused` counts it. A
writer that far behind would otherwise stamp an ingest hour the fold,
running on its own clock, may already have sealed. The check is one-sided:
the observation is a lower bound on the store's clock, so a reading ahead of
it is normal and is not checked here. It compares the raw reading, never the
floor-raised stamp, since the floor can only hide lag. When the store has
not been observed yet (no response so far, or `MemoryStore`), the flush
proceeds unchecked and `clock_lag_unchecked` counts it; refusing there
would deadlock, because the flush is itself a source of responses.

A graceful shutdown is the one place the check is bypassed. Unlike an
over-bound clock regression, a lag refusal re-anchors nothing, so every pass
of a drain reads the same lag and refuses again (the ADR-1685 teardown
amendment carries that argument). On the `Shutdown` and channel-close drains
there is no later tick, so enforcing it to the pass cap would report the
buffered rows as residue and lose them, and in buffered mode those rows were
already acknowledged. Durability wins there: once the bounded enforced passes
leave a tenant refused, a teardown drain keeps making passes with the lag
check bypassed while tenants remain, under the same pass cap, publishing with
the stamp the floor rules give (the raw reading, or the floor itself when it
absorbs a backwards step within the hold bound) and counting each bypassed
flush-open attempt as `clock_lag_bypassed_at_shutdown`, logged at WARN with
the measured lag. Those rows can land in an ingest hour the fold has already
sealed, so a token-less read sees them only after a HEAD rebuild: a
recoverable outcome, rather than a drop. `FlushNow` and every size or age
trigger keep refusing, since their
actor keeps running to retry. All three counters here (`clock_lag_refused`,
`clock_lag_unchecked`, and `clock_lag_bypassed_at_shutdown`) live on the
`ravel-ingest` metrics snapshots, and `/metrics` renders them as
`ravel_ingest_clock_lag_refused_total`,
`ravel_ingest_clock_lag_unchecked_total`, and
`ravel_ingest_clock_lag_bypassed_at_shutdown_total` for every signal.

The bypass passes are a bounded loop rather than one pass because the ADR-1307
floor still applies on them, which is also what decides how many over-bound
backwards steps teardown residue now takes; the ADR-1685 teardown amendment
carries that argument. Either way: fix
the host clock before restarting a writer that is refusing flushes.

### Pipelined flushes (ADR-0067)

The PUTs no longer run inline in the actor. At flush-open the actor pins
the flush's identity synchronously (seq, waiters, ingest-hour bucket) in
its own message-processing order, then moves the buffer out and hands
steps 1-5 above to a spawned task by ownership transfer -- no shared
mutable state, per ADR-0067 decision 1. The actor returns immediately to
`select!` and keeps draining its mailbox, merging new points and opening
further flushes, while any number of earlier flushes are still stuck in
their PUTs.

Because identity is pinned before the spawned task ever issues a PUT,
submission order still determines `seq` order even when two flushes'
PUTs resolve out of order (the slower one first): ack isolation keys off
pinned identity, not completion order, so a caller's `write()` always
resolves to its own token regardless of which flush's PUT the store lets
through first.

`max_inflight_flushes` (`IngestConfig::max_inflight_flushes`) bounds how
many spawned flush tasks may hold a permit at once on one shard, via a
per-shard `tokio::sync::Semaphore`. The permit is acquired INSIDE the
spawned flush task, not on the actor: a flush that stalls in its PUT retry
loop -- a tenant whose S3 key prefix is being throttled with `503 SlowDown`,
which S3 applies per prefix -- parks only its own task on the permit. The
actor never parks on it. It keeps draining its mailbox and firing its age
tick for every co-resident tenant on the shard for the whole duration of the
stall.

That makes `max_inflight_flushes` the per-shard flush **isolation** control,
not only a memory/latency knob. The default on `ravel-server` is **8** <!-- pin: server:--max-inflight-flushes -->
for every router (ADR-2708 D3 and its flush slots amendment; "Permits for each
signal" below has the flags), and `max_inflight_flushes_per_tenant`
(`IngestConfig::max_inflight_flushes_per_tenant`,
`--max-inflight-flushes-per-tenant`, default `max(1, N - 1)`<!-- pin-allow: derived: max(1, --max-inflight-flushes - 1) --> of the router's own N, so 7) caps how
many flushes one tenant may have spawned and not yet finished on one shard. A size or age
trigger for a tenant already at its share is refused through the same
deferral path as the queued-flush cap below, and a tenant with no flush in
flight is never refused by that cap. A share refusal counts toward the flush
deferral cap like any other deferral, and that cap refuses writes for the whole
shard: a tenant held at its share for 3559.8 s at the defaults refuses new
writes for every tenant on its shard. So one tenant whose prefix is stalled
holds at most N - 1 permits, and a co-resident tenant's flush takes the last
one and acknowledges in one healthy round trip. Two stalled tenants on one
shard can still take every permit. A flush stalled on retryable failures holds its
permit until its PUTs land or its deadline passes: at the defaults it starts
another attempt after every such failure, whether that attempt was a hung
create-if-absent PUT (not retried inside object_store, about 20 s) or a
retryable status such as `503 SlowDown` (retried inside object_store for up to
about 200 s). At one permit (`--max-inflight-flushes 1`, which logs
a warning at startup) the share is 1 and gives no isolation: one tenant's
stalled flush holds the shard's only permit, so every co-resident tenant's
flush queues behind it until the stall clears or its `max_flush_lifetime`
abandons it. What queues is a spawned task, not the actor: the co-resident
tenants' writes are still accepted, their age triggers still fire, and each
trigger hands its buffer off and spawns another waiting flush. So the queue
grows with the stall, and every flush in it holds a whole flush window and its
ADR-0069 byte charge from the moment it left the actor, which is what the
budget sheds against. Two things bound that queue. The byte budget bounds it
only when it is configured: under the default `Bounded(512 MiB)` <!-- pin: server:--max-ingest-buffer-bytes --> a sustained
stall stops admitting new bytes before the queue grows without limit, while
under `--max-ingest-buffer-bytes 0` (`Unlimited`) `try_charge` never sheds
(ADR-1642). `max_queued_flushes` (`IngestConfig::max_queued_flushes`,
`--max-queued-flushes`, default 8 <!-- pin: server:--max-queued-flushes --> per shard) bounds the ordinary triggers
under either setting, though not to the cap alone: once a shard holds that
many spawned-but-unreaped flushes it refuses the size and age triggers of
every tenant that already has a flush in flight there, rather than spawning
another, and the refused tenant's rows stay buffered with their
`oldest_arrival_ns` unreset, so the next tick re-fires the same trigger as
soon as a flush has been reaped. A tenant with nothing in flight is never
refused, so the ordinary queue reaches at most `max_queued_flushes` plus one
window per such tenant on the shard; the backstop crossings below spawn past
both.
Nothing is acked and nothing is dropped by a refusal, which is why it is
available under `Unlimited` where a shed is not (see the ADR-1642 amendment).
The cost is deadline, not durability: a deferred age trigger misses
`max_flush_delay` by however long the shard stays at its cap or the tenant at
its share, and `flush_trigger_deferred` counts every refusal, of either cause,
so that slippage is visible.
Strict-mode writers behind those
queued flushes stay unacked for the duration; buffered-mode writers were acked
at enqueue and their data stays invisible to queries until the flush commits.
The duration is bounded by the flush deferral cap (see "Generation live
switch" above): once a shard's oldest deferral reaches it, its waiting strict
writers are answered `Abandoned` with their rows still buffered, and new
writes to the shard are refused with `DeferralCapReached` until the deferred
flushes open, counted on `ravel_ingest_deferral_cap_refused_total` by
`{mode, signal}`.

One trigger is exempt, and the queue can exceed `max_queued_flushes` because
of it: a tenant buffer that has crossed its per-(shard, tenant) memory
backstop (`buffer_memory_backstop_bytes`, described under "Shard actor"
above) spawns whatever the trigger and whatever the queue depth. That backstop
is the only bound on one buffer's resident memory, and under `Unlimited`
nothing sheds behind it, so refusing a crossing would hold the queue at its
cap and let the buffer grow for as long as the stall lasts: a bounded queue of
flush tasks traded for an unbounded buffer, which is the worse of the two
failures. The trade is a bounded buffer for an overshoot on the queue that no
count bounds: an exempt spawn drains the buffer it fires on, so the tenant
crosses again only after buffering another backstop's worth, and each adds a
window rather than replacing one. Under `Bounded` the byte budget still bounds
the total, because a queued flush stays charged until its PUTs complete and
admission sheds once the charges reach the ceiling, which stops the refill;
under `Unlimited` only the length of the stall does. Size the steady state
from `max_queued_flushes`, and size the overshoot from the byte ceiling rather
than from a count of buffers.
A second exempt crossing is the object backstop (ADR-2708 D3): a buffer whose
object estimate (`flush_est_bytes`) has reached `flush_object_backstop_multiple`
times `target_bytes` (default 4<!-- pin: server:--flush-object-backstop-multiple -->, so 32 MiB; configurable via
`--flush-object-backstop-multiple`, refused at 0) spawns past both the
share and the cap. A deferred trigger keeps merging into the same buffer, and
the memory backstop alone does not bound the object a native histogram
encodes (16 bytes charged a point against up to
`32 + 8 * (buckets + spans + custom_values)` object bytes), so this caps a
deferred object at about `flush_object_backstop_multiple * target_bytes` plus
one batch.
`flushes_queued` reading above the cap while `flush_trigger_deferred` stays
flat is this exemption, not a queue that lost its bound. Both are exported:
`/metrics` renders them as `ravel_ingest_queued_flushes` (gauge) and
`ravel_ingest_flush_trigger_deferred_total` (counter), by `{mode, signal}`.
The queue of each shard is `ravel_ingest_shard_open_flushes` by
`{mode, signal, shard}`, and the permits a shard has are
`ravel_ingest_flush_permits` by `{mode, signal}` (both gauges).

**Permits for each signal** (ADR-5567 decision 2). Two flags set the permits:

- `--max-inflight-flushes` sets all three routers.
- `--max-inflight-flushes-logs` (`RAVEL_MAX_INFLIGHT_FLUSHES_LOGS`) sets the
  logs router alone, and wins over the first flag there. Unset, logs follow
  `--max-inflight-flushes`.

With neither, each router has the default of 8<!-- pin: server:--max-inflight-flushes -->. The other limits follow each
router's own permits. Its queue cap is `--max-queued-flushes` or its permits,
whichever is larger. Its per-tenant share is `max(1, N - 1)` unless
`--max-inflight-flushes-per-tenant` is set, which applies to all three. The
bound of the flush-backlog hold is the shard count times the queue cap, unless
`--ingest-hold-queued-flushes` is set. At four shards, with the other flags
unset:

| Flags | Router | Permits | Queue cap | Share | Hold bound |
|---|---|---|---|---|---|
| none | all three | 8 | 8 | 7 | 32 |
| `--max-inflight-flushes 12` | all three | 12 | 12 | 11 | 48 |
| `--max-inflight-flushes-logs 16` | logs | 16 | 16 | 15 | 64 |
| | metrics, spans | 8 | 8 | 7 | 32 |
| `--max-inflight-flushes-logs 4` | logs | 4 | 8 | 3 | 32 |
| | metrics, spans | 8 | 8 | 7 | 32 |

A process that buffers ingest writes `ingest flush permits and head hold
(ADR-3718) resolved` at INFO once at startup. For logs (`logs_...`) and for the
other two signals (`metrics_spans_...`) it has these fields:

- `permits`, and `permits_source`: `flag-logs`, `flag` (`--max-inflight-flushes`)
  or `default`.
- `queue_cap`, and `queue_cap_source`: `max-queued-flushes` when that flag's
  value, set or default, is used, or `permits` when they raised it.
- `refund_rule`: when a request's bytes leave the byte budget.
- `hold_bound`: left out when the hold is off.

The line also has `buffer_ceiling_bytes` (`--max-ingest-buffer-bytes`, or
`unlimited`), `hold` (`on` or `off`), `max_wait_ms`, and
`queued_flushes_override` (`--ingest-hold-queued-flushes`, or `unset`).

Startup writes a WARN for each flag that raised a queue cap, with the flag and
the routers. It also warns when the logs permits are set to 16 or more and
`--ingest-hold-queued-flushes` is under the shard count times the logs queue
cap, which the line gives as `logs_shards_times_queue_cap`. With such an
override the hold can make writes wait, and refuse them, before the logs shards
fill their queues. The hold counts running flushes too, so under the shard count
times the logs permits it can do so before the shards use their permits. Raise
or drop the override to use all of both. With the hold off
(`--ingest-hold-max-wait 0`) that warning is not written.

An arrival flush (`FlushTrigger::Arrival`, "Shard actor" above) takes the
same shard permit inside its spawned task as every other flush. It is exempt
from the queued-flush cap and from the per-tenant share by construction, not
by a special case: it opens only when its tenant has no flush in flight on
the shard, and a tenant with nothing in flight is never refused by either.
So it has no queued-flush-cap or share deferral path, and
`flush_trigger_deferred` never counts one. A strict-arrival waiter in a
buffer that was already deferred for another trigger is still answered
`Abandoned` at the flush deferral cap, as a strict waiter is.

Raising the bound gives healthy tenants a permit to flush on while one prefix
is throttled, at the cost of more concurrent PUTs and more encode memory in
flight. This is the lever for cross-tenant flush isolation on a shard;
raising `--shards` is not (a strict write fans out to every shard its series
hash to, so a wider shard set only raises the chance a write touches the
throttled shard), and per-replica ingest affinity is not
(docs/guides/ingest-affinity.md: within a replica every tenant still hashes
across all that replica's shards). The two callers have different defaults, for
different reasons: on `ravel-server` (`--max-inflight-flushes`, ADR-1642 as
amended by ADR-2708 D3) the default is 8 <!-- pin: server:--max-inflight-flushes --> and it is what leaves a permit free for a co-resident tenant, and
raising it does not raise resident buffered memory, since a window is held and
charged from pin time whether it is queued or executing; on `ravel-cli load`
(`--max-inflight-flushes`, ADR-0807 as amended) the default is 4<!-- pin: cli:load:--max-inflight-flushes -->:
`--pipeline-depth` already caps the outstanding batches, so the flush window costs no further memory and
only decides whether that bounded set of objects is written concurrently. The
loader drives one tenant, so it sets the share to the permit count. `0` is
rejected at the CLI edge (`Cli::validate` on the server, a typed
`LoadError::Setup` on the loader): it would deadlock every
flush, since a shard could never acquire a permit to run one. On the server
`--max-inflight-flushes-logs 0` is rejected too. `--max-inflight-flushes-per-tenant
0` is rejected because every trigger would be deferred. A share above the
smallest permit count of the three routers is rejected, because on that router
it could never bind: the message names the router, its permits and the share.
So a share of 9 needs `--max-inflight-flushes 9` or more, and raising the logs
permits alone does not allow it.

A permit grant also bounds the flush's deadline by its pinned ingest hour `H`:
the deadline is `min(now, end(H)) + max_flush_lifetime`. A flush granted past
that bound, a buffered flush queued behind a stall that outlasted its hour's
lifetime, is abandoned in the queue without a PUT and counted on
`abandoned_hour_bound` (`ravel_ingest_abandoned_hour_bound_total`). It is not
re-pinned to a later hour. The bound sits inside the maintain seal (`end(H) +
max_flush_lifetime + clock_skew_allowance`, 65 minutes at defaults) and the
fold seal (80 minutes<!-- pin-allow: derived: max_flush_lifetime + clock_skew_allowance + fold_safety_margin -->), so a late flush does not issue its commit PUT into
an hour the catalog has already sealed, where token-less queries would not
see it and retention could delete it with no trace. A PUT issued before the
bound can still be applied by the store after the seal; maintenance leaves
such a late commit record out of its plans and keeps it (ADR-4561). A flush
granted inside its hour gets
the full lifetime from grant. Strict writes are unaffected: their
10 s ack deadline expires first.

The same deadline ends the retries of a flush during a store fault.
`put_retry_max_attempts` defaults to no count limit, so on defaults a buffered
flush rides out a retryable fault for up to `max_flush_lifetime` (3600 s) after
its grant, cut at the bound of `H`. On `ravel-server`,
`--flush-put-retry-max-attempts` sets a count limit, and a flush whose retries
run out before the fault ends drops its acknowledged rows. The flushes in flight
keep their permits and byte charges meanwhile, so the buffer fills and the
server refuses new writes with a retryable error. On defaults, rows already
acknowledged are kept up to the deadline; a client that does not retry loses
what it sends once the buffer is full. A PUT fault that outlasts the deadline
drops the flush's acknowledged rows, counted under `retry_exhausted`. A graceful shutdown during a fault is cut at
`--shutdown-timeout`, and the rows in flight are counted under
`shutdown_overrun` (docs/consistency-model.md, buffered mode).

Backpressure at the bound now propagates through the ADR-0069 global byte
budget rather than by parking the actor and filling the bounded channel: each
in-flight flush holds its byte charge until it completes, so a shard wedged on
a throttled prefix drains the budget and admission sheds at the ceiling. That
path exists only when the budget is configured; with `--max-ingest-buffer-bytes
0` the ceiling is off, admission never sheds, and a stall is bounded only by
host memory (ADR-1642).
Whether the permit is the constraint is observable rather than inferred:
`flush_permit_wait_ns` in the per-shard skew stats below accrues, in the flush
task, whenever a task waits for a permit, so a rising value while the actor
keeps draining means flushes are backed up on the bound.

Out-of-seq publication does not change what the catalog already tolerates: a
flush's seq is allocated at pin time, not at commit time, so two
flushes for the same shard can publish their commit records out of seq order.
Two causes exist. Under `max_inflight_flushes > 1` overlapped flushes
publish out of order when the store resolves their PUTs out of order. It also
happens at `max_inflight_flushes = 1` (ADR-1642): the permit is acquired
inside the spawned tasks, which race to reach the acquire, so the task that
acquires first publishes first even though its seq may be the later one.
Either way this is the same seq-gap tolerance the
per-(writer,shard) commit protocol already provides (docs/catalog-and-mvcc.md)
for a writer restart or a retried, abandoned flush: seq is monotonic with gaps
permitted and completeness is never inferred from it, so a reordered
publication is a reordering of independently visible commits, not a gap.
Nothing about resolution or read-your-write changes: a commit token still
names its exact object directly.

This applies to all three ingest pipelines. The log and span shard
actors (below) pipeline their flushes on the same terms (ADR-0076
decision 3): the same `max_inflight_flushes` bound, the same spawned
flush task, and the same shutdown join. Only the adaptive flush delay
(decision 3 of ADR-0067, next section) stayed metrics-only.

### Adaptive flush delay (ADR-0067 decision 3)

`adaptive_flush_delay` (`IngestConfig::adaptive_flush_delay`, CLI
`--adaptive-flush-delay`, default **false**) replaces the fixed
`max_flush_delay` age threshold, for a buffer with a strict-mode waiter
or already past `min_flush_bytes`, with a per-(shard, tenant) threshold
clamped into a corridor `[max_flush_delay, ceiling]`:

- **Floor**: `max_flush_delay` (2 s default).
- **Ceiling**: the strict-mode visibility budget (`IngestConfig::strict_visibility_budget_ns`,
  2.5 s default -- `max_flush_delay` plus `STRICT_VISIBILITY_RESERVE_NS` (500 ms<!-- pin: const:ingest.strict_visibility_reserve -->),
  following `max_flush_delay` -- ADR-0076 decision 4; the same budget
  docs/consistency-model.md's strict-mode ack contract names) minus two
  PUT round trips at their observed p99 (data object, then commit
  record) minus one retry's base backoff as headroom, floored at
  `max_flush_delay` so the corridor never inverts. The reserve keeps the
  corridor's width non-zero: a budget set exactly equal to `max_flush_delay`
  would leave the subtraction nothing to work with, collapsing the ceiling to
  the floor unconditionally. With no PUT RTT observed yet, the ceiling still
  collapses to the floor: adapting upward would be a guess the budget cannot
  back, so a tenant sees the fixed `max_flush_delay` from its very first
  flush, not just after warm-up. RTT is sampled from both PUTs of every flush
  (from spawned tasks, concurrently with the actor and with each other), kept
  as a bounded p99 estimate (last 64 samples) per shard.
- **Threshold**: the tenant's own observed inter-arrival gap, clamped
  into `[floor, ceiling]`. A bursty tenant (small gap) clamps up to the
  floor, the fixed-delay behavior. A trickle tenant (large gap)
  clamps down to the ceiling instead of a fixed-delay actor waiting on it
  indefinitely for a full `target_bytes` batch.

Off by default, so a buffer keeps the fixed delay unless an operator
opts in. A flush the corridor actually stretched past the floor is counted
separately from one that used the fixed value or the idle threshold
(`flushes_by_age_adaptive` vs `flushes_by_age`, "Metrics" below). Strict
write ack latency for a buffer that already has a waiter is bounded by
whichever threshold applies the same way it always was; adaptive delay
changes only where in `[floor, ceiling]` that threshold sits, never
whether a strict waiter's flush eventually fires. Applies to the metrics
ingest pipeline only. Unlike `max_inflight_flushes` above, which bounds
in-flight flushes on all three pipelines, the adaptive delay was
deliberately not extended to logs and spans: those actors keep the fixed
`max_flush_delay` / `max_flush_delay_idle` age trigger.

### Format activation policy (ADR-4233)

A router given an `IngestCompatPolicy` (`with_compat_policy`) writes the
version `sys/compat` names for its family (RSEG for metrics, RLOG for logs,
RSPAN for spans) and refuses to publish what this build may not. All three
pipelines apply it the same way (crates/ravel-ingest/src/compat.rs):

- Admission refuses a write the cached view already rejects (active version
  not in this build's writable set, or `CompatRecordMissing`) before any
  shard buffers it. Its byte-budget charge, taken earlier in admission, is
  refunded when the refused write returns. A stale view (`view_stale`, under
  the same staleness rule as below) is refused at admission too, so no row
  is acknowledged that the view cannot vouch for. So is a write whose
  router's `max_flush_lifetime` is above the record's
  `max_publish_lifetime_ns` (`publish_lifetime_above_compat`, ADR-4233
  decision 7). The decision only ever raises that bound, and construction
  refuses a router above it, so admission refuses only after
  `compat init` records one below the lifetime of a router that is already
  running.
- The flush picks its version at permit grant, not at flush open, from the
  view as it stands then. An active version this build cannot write or a
  missing record refuses the flush with no PUT: its rows are dropped, its
  byte charges released, and its strict waiters get a retryable
  `CompatRefused` error. The publish bound is not checked again at grant:
  rows admitted before `compat init` recorded it publish inside the
  router's own `max_flush_lifetime`. A stale view is waited out instead:
  the grant asks again every second, and once more at the flush's deadline,
  and refuses `view_stale` only once `max_flush_lifetime` has passed since
  the flush's first grant. The teardown flush (`shutdown()`, or a router
  dropped without it, the drain's bypass passes included) is granted and
  checked under the same rules, because its shards hold the per-tenant
  provisioning cache by `Arc`; `no_bucket_view` is reserved and no ingest
  path raises it.
- Every `view_stale` answer, at admission, at grant or before an attempt,
  notifies the policy's refresh wake (`IngestCompatPolicy::with_refresh_wake`).
  ravel-server's `sys/compat` refresh loop re-reads the record on that
  wake, at most once a second beyond its 60 second tick, so ingest recovers
  within about a second of `sys/compat` becoming readable. A first touch
  refused for a stale view wakes it the same way, and a first touch refuses
  to create a provisioning record while `sys/compat` bounds publishes below
  the routers' lifetime, so the write admission would refuse leaves no
  record behind.
- The format-floor checks at admission and at flush open compare the
  tenant's floor with the version the policy names for the family
  (`FormatFamily::writable_version_under`), not the writer's `CURRENT`; a
  flush granted a different version is checked against the floor again at
  grant.
- Before the first PUT of an object above the family's baseline, the
  tenant's provisioning record is fenced to the view's `compat_epoch`
  (`raise_compat_fence`), unless the router's cached provisioning view
  already carries that epoch. A lost compare-and-swap is retried after a
  jittered wait of up to 50 ms, at most three attempts in all, inside the
  flush's `max_flush_lifetime`. A fence that cannot be raised refuses the
  flush (`fence_failed`).
- Every data-object and commit-record PUT attempt, retries included, and
  every fence attempt asks the view again, through the same
  `CompatView::write_policy` call as the grant, with the bucket's cached
  provisioning record. The attempt is refused when that call refuses, or
  when it answers a version other than the granted one
  (`active_version_moved`, which a flush holding delta points can also get at
  its grant, "Delta-temporality points" below). For staleness the call refuses once
  `COMPAT_VIEW_HORIZON_NS` has passed since the view's last successful
  read, or when no read has succeeded, unless the view is blind: no read
  has succeeded or found an object, the latest failed read, if any, was an
  `AccessDenied`, and the bucket carries no `compat_epoch`. A blind view keeps publishing at the
  baseline, past the horizon too, until one read fails with another error.
  A stale view before an attempt is waited out within the
  flush's `max_flush_lifetime`, as at grant. A data object already stored
  when its commit-record attempt is refused is never committed.
- Construction refuses a `max_flush_lifetime` above the record's
  `max_publish_lifetime_ns` (`PublishLifetimeAboveCompat`).

Every refusal counts once under its reason (`view_stale`,
`active_version_not_writable`, `compat_record_missing`, `fence_failed`,
`publish_lifetime_above_compat`, `active_version_moved`, `no_bucket_view`)
in the signal's metrics snapshot, `compat_publish_refused`, which
ravel-server renders on `/metrics` as
`ravel_compat_publish_refused_total{family,reason}`. ravel-server installs
the policy on every router of a keyed bucket. With no policy installed
each pipeline writes its writer's `CURRENT` version with none of these
checks, byte for byte as before.

### Delta-temporality points (ADR-5698)

`IngestValue` has four variants: `Scalar`, `Histogram`, `DeltaScalar` and
`DeltaHistogram`. A delta point holds the change over its own interval, and is
stored with the value and timestamp it carries. A normalized point carries its
temporality, and its conversion into an `IngestPoint` picks the variant. The
OTLP and OTAP normalizers produce a delta point only while the `delta` gate of
`IngestLimits` is open. Remote Write carries no temporality, and `ravel-cli load`
builds cumulative points.

- **The gate of a request.** The default of `IngestLimits` is a closed gate.
  `ravel-server` decides it for each request (`IngestState::request_limits`): a
  request that holds a delta metric asks `IngestRouter::check_delta`, which
  answers from the policy view that the write itself asks. `Ok` opens the gate,
  `DeltaRefused` closes it with the cause, and any other error ends the request
  with that error, before it is normalized. The label-byte projection and the
  normalizer of the request get the same limits. An OTLP metric with no data
  points does not ask, and an OTAP one does.
- **A view that never read.** `check_delta`, and the router's check of a write
  with delta points, treat it as stale. A write of cumulative points keeps the
  blind-view exemption above, because every version stores them. For delta points
  the baseline would be a permanent refusal on a store where 8 may be active.
- **Buffer and flush.** The shard buffer keeps the four kinds apart, and the
  flush writes each series under its own RSEG `value_kind`, 2 for a delta
  scalar and 3 for a delta histogram. A delta histogram is written with
  `reset_hint` GAUGE, whatever hint the point carried. The byte estimates are
  those of the cumulative kind of the same shape. A cumulative and a delta
  point of one series in one buffer are two kinds, so they are refused as
  `WriteError::SeriesValueKindMismatch` like a scalar and a histogram, and the
  message names both kinds. Across two flushes they are both accepted, each in
  its own segment.
- **The gate.** Only `rseg` 8 and later store the delta kinds. A write holding
  any delta point is refused whole, before any shard buffers it, with
  `WriteError::DeltaRefused`, unless the activation policy names such a version.
  The error is not retryable and has two causes:
  `DeltaRefusal::RsegNotActive` when the policy names a lower version, and
  `DeltaRefusal::NoActivationPolicy` when the router has no policy and writes
  its built-in version 7. The activation-policy checks above come first, so a
  stale view still answers with the retryable `CompatRefused`. The transports
  map `DeltaRefused` to HTTP 400 or `INVALID_ARGUMENT`. Only a direct caller of
  the router that skips the gate above gets it. After an operator activates
  `rseg` 8, a process keeps refusing until its next refresh of `sys/compat`, and a
  sender drops what is refused in that window.
- **A flush granted a lower version.** The flush takes its version at permit
  grant, so rows admitted under 8 can meet a grant of 7. One `CompatView` does
  not go back to a lower version; a second policy installed on the router, whose
  view has not read the activation, can. Such a flush is refused at the
  grant, before any store call, the same way as a view that moved during a
  publish: it counts once in
  `ravel_compat_publish_refused_total{family="rseg",reason="active_version_moved"}`,
  and strict waiters get the retryable `CompatRefused`. While that view still
  lags, admission answers the resend with the non-retryable `DeltaRefused`, so
  the sender drops the batch. Rows acknowledged in buffered mode are dropped
  and counted, the cumulative rows of the same buffer included, in
  `ravel_ingest_acknowledged_rows_lost_total{signal="metrics",cause="compat_refused"}`.
- **Two values at one timestamp.** Two different delta values for one series
  and timestamp usually come from two writers that share one identity. Both are
  written, and the query-time order decides which is served.
  `delta_timestamp_collisions` ("Metrics (self-observability)" below) counts
  them.

## Log pipeline

Logs run a parallel pipeline, not a mode of the metrics one (ADR-0029):

```
POST /v1/logs (axum) | logs.v1.LogsService/Export (tonic)
  -> auth + tenant resolve (the same TenantResolver both metrics surfaces use)
  -> normalize_logs (ravel-otlp::logs_normalize) -> Vec<NormalizedLogRecord> + rejects
  -> LogIngestRouter::write(tenant, records, mode) -> LogWriteReceipt
```

`LogIngestRouter` and `LogShardActor` mirror `IngestRouter`/`ShardActor`
structurally (one bounded mpsc channel and one actor task per shard, the
same `IngestConfig` knobs, the same flush triggers, the same pinned
writer identity, the same commit sequence, and the same pipelined flush:
ADR-0067 decisions 1 and 2 apply here too, so a flush runs in a spawned
task bounded by `max_inflight_flushes` and shutdown joins every in-flight
flush before the actor completes; the permit is acquired inside that task
under ADR-1642, so this actor does not park on it either) and diverge in
exactly five places:

- Objects are RLOG, built with `ravel_logseg::RlogWriter`, not RSEG built
  with `SegmentWriter`. The flush takes the writer's page choice from the
  ingest setting `rlog_page_choice` (ADR-3492 decision 1): `Estimated` for the
  server's logs ingest, the default. `ravel-cli load` sets it from
  `--page-choice exhaustive|estimated`, default `exhaustive` (ADR-4203,
  page choice reversal amendment of 2026-11-17), for every flush of the load, on the columnar and the row path
  alike; the load summary's `page choice` line and the report JSON's
  `page_choice` field name the value used. `exhaustive` seals every
  candidate encoding of each page and keeps the one with the fewest stored
  bytes; `estimated` seals one candidate picked from the page's statistics,
  trading a few percent of stored bytes for write CPU. On the ClickBench
  entry load (c6a.4xlarge, ADR-4203's Stage 0 amendment), `estimated` wrote
  2.43% more l0 bytes, and cold Q21, Q28 and Q29 on that tenant were 0.1 to
  2.6% slower than on the exhaustive one, but hot Q24 and Q28, which decode
  the long `URL` column, took about twice as long (ADR-4203, page choice
  reversal amendment: Q24 0.955 s against 0.476 s on the same binary loaded
  exhaustive). That hot-read cost is why
  the load default is `exhaustive`. Both choices write encodings the
  format defines, and readers decode either the same way. The flush hands a
  row-major buffer to the writer as one `ColumnarLogBatch` through
  `push_columnar` (ADR-3492 decision 2), which
  writes the object byte for byte as pushing the rows one at a time would.
  The encode runs on the ADR-1702 write gate, sized by the flush's input
  bytes. Below the gate's inline floor (1 MiB by default on the server) it is one inline
  job, sealing every column page serially. The input bytes are the buffer's
  `est_bytes`, the byte-budget charge above, on all three signals. Since a
  columnar log batch is charged what it holds (ADR-5200 decision 1), a
  columnar log flush under the default floor holds about 1,435 <!-- pin-allow: derived: --min-flush-bytes over the measured bytes per row --> rows of
  records modeled on the logs_ingest_cpu bench's cluster shape against about
  409 before, and its
  inline encode took 14.85 ms against 5.31 ms (median of 7, one thread,
  release build, test `columnar_flush_under_the_inline_floor_encode_probe`
  on an x86_64 16-vCPU fleet executor). At or above the floor it is one
  permitted job that splits each block's column pages into page jobs
  (ADR-3492 decision 7). The page jobs go into a shared queue, and the
  flush's job takes them from it and seals them under its own permit until
  the queue is empty. Alongside it, page tasks on the blocking pool, one per
  further page job and at most the gate's free permits, each ask for a
  write-gate permit through `WriteGate::run_claimed`; one that gets a permit
  takes the next page job and seals it, and one that finds the queue empty
  releases the permit without work. So
  `ravel_cpu_gate_jobs_total{gate="write",site="log_flush"}` counts the
  flush's job plus one per page job a page task sealed; a page task that
  found the queue empty counts no job, wait or run. If the gate has no free
  permit when a block's page jobs are ready, or the block has a single job (a
  block under 8 pages is one), no page task starts and the flush seals them
  serially on its own thread. The stored bytes are identical either way. A
  page job that panics or is cancelled fails the flush as the flush's own
  gated job does (`flush_gate_faults` below), and a strict write is still
  acknowledged only after the data object and its commit record are stored.
  Objects land under the `l` keyspace
  (`t/<tenant>/l/l0/...`); commit records under `t/<tenant>/l/c/...`.
  `keys::data_key` and the commit protocol are already
  `Signal`-parameterized, so nothing in `ravel-commit` changed for logs.
- Routing is by log stream, `shard_for_log(stream_id, shard_count)`, with
  the identical leading-8-bytes-mod-shard_count math `shard_for` uses on a
  `SeriesId`. Unlike a `SeriesId`, a `LogStreamId` does not itself carry
  the tenant: routing is tenant-scoped because each shard's buffer is keyed
  by tenant, not because the id is.
- There is no series-value-kind concept, so no per-series kind check on
  merge. A log record's unit of identity is its `stream_id` plus the
  canonical `stream_attrs` bytes that id was hashed from.
- The fail-loud identity check does not live in the shard buffer. Where
  `TenantBuf::merge` checks an incoming point's `series_id` against the
  label set that id already claims (ADR-0005), `LogTenantBuf::merge` checks
  nothing: the flush compares every buffered record's `stream_attrs` for a
  shared `stream_id` before it builds the batch, as `RlogWriter::finish()`
  does for rows pushed one at a time, and rejects the whole object with
  `LogSegError::InconsistentStreamAttrs` and the message `finish()` gives. The flush step maps
  that one variant to `LogWriteError::StreamIdCollision` and counts it in
  `stream_id_collisions`; every other `LogSegError` becomes
  `LogWriteError::SegmentBuild`. Duplicating the check in the buffer would
  be dead code with a second chance to drift.
- A dead shard actor is never respawned, so it is condemned on its first
  death. Where the metrics router respawns up to `MAX_SHARD_RESPAWNS` and
  condemns only on the death that exhausts that budget (the fourth death),
  `LogIngestRouter` has no respawn path at all: the first shard-actor death
  increments both `shard_deaths` and `shards_condemned` and turns
  `LogIngestRouter::ready()` false. `services/ravel-server` ANDs that into
  `/readyz` exactly as it does for metrics, so the pod is shed from its
  Service. Surviving shards keep serving; the condemned shard cannot recover
  in-process, so an operator has to roll the pod.

Commit-record fields the log flush fills differently: `sample_count` is the
log record count (a record is the RLOG analogue of a sample), `series_count`
is the number of distinct `stream_id`s in the batch (tracked in the actor,
since `finish()` does not report it back), and `segment_format_version` is
the RLOG trailer version the flush wrote, not an RSEG version:
`LOG_SEGMENT_FORMAT_VERSION` with no activation policy, else the version
chosen at permit grant ("Format activation policy" above).

The log flush also stamps each declared `I64` and `BOOL` typed column on the
commit record (ADR-0873; docs/catalog-and-mvcc.md has the wire form). The
stamp holds the column's min, max and null count over the rows the record
covers, read through the merged view (the record's own attribute, else the
stream's resource or scope value), and, from ADR-4628, for an `I64` column
only, the exact sum of its non-null values (field 6 when it fits i64, else
the 16-byte `sum_wide`) and its zero count, the non-null rows equal to 0.
An `I64` column with no non-null row stamps a sum of 0 and a zero count of
0. A `BOOL` column carries neither a sum nor a zero count from the flush or
from `ravel-cli load` (ADR-4628, BOOL zero count amendment). A record
written by 0.37.0 keeps the `BOOL` zero count it was written with, and the
reader still accepts it.
The row and columnar write paths fold the same figures, and `ravel-cli load`
writes through the same flush. The figures are folded once per flush, over
the columnar batches the flush hands its writer, so they cover exactly that
object's rows. A write that merges into the shard buffer folds
nothing. The fold runs only when the declared set the flush resolves holds
an `I64` or `BOOL` column, and reads only those columns' cells; a tenant that
declares none (or only `STR`, `BYTES` or `F64` columns) pays no fold at all.
That declared set is the one the flush reads, not the one in force when the
rows were written: a column declared after a write and before its flush is
stamped over every row of the object, and a column removed in that window is
not stamped (ADR-0873, "a column declared after flush open is missing from
that object's stamps"). The fold's cost falls in the flush's encode job, so
in `FlushPhase::Encode`; building the stamp falls in `commit_build`. The
`stage-timing` feature times the fold as its own stage,
`declared_stat_fold` (`LogStage::DeclaredStatFold`), one sample per batch
folded, as a slice cut out of the `encode` window (`LogStage::Encode`), not
nested in it like `bloom` (ADR-0104, declared-statistics fold amendment), so
`encode` stays the RLOG serialization figure whether or not the tenant
declares a typed attribute column, and the two stages sum without double
counting. Both record only for a flush whose
encode completed. `LogIngestMetrics::declared_stat_fold_cells` counts the
attribute cells the fold has read across every flush whose encode
completed; a flush refused at encode (a stream-id collision, a rejected
batch) adds nothing. Setting
`IngestConfig::emit_declared_stat_aggregates` to false (default true)
withholds the sum and zero count and leaves the min, max and null count as
before, so a reader treats those segments as written before ADR-4628. It
is a process setting, not persisted; `ravel-server --no-declared-stat-aggregates`
sets it on the logs pipeline of the ingest role (`--mode all` and
`gateway`), and `ravel-cli load --no-declared-stat-aggregates` sets it on
the loader. The compactor's `CompactorConfig::emit_declared_stat_aggregates`
is set by the same flag on the maintain role (`ravel-server --mode
maintain`, and the maintenance loop of `--mode all` without
`--disable-maintenance`) and on `ravel-cli maintain compact-bucket`, `compact-tenant`
and `migrate`. `--mode query` runs no producer and refuses the flag. These
figures are subject values
for erasure (docs/deletion-and-gc.md, "Three index object kinds hold no
string value").

The log flush writes each object with the tenant's clustering key and bloom
scope (ADR-2135 decisions 1 and 5). Both come from config record fields 13
and 14, read by the same single GET that supplies the tenant's indexed fields
and declared typed columns, and are cached beside them: they refresh when that
entry passes its 60 s horizon, a failed re-read keeps serving the last values
read, and idle eviction drops them with the entry. The flush resolves them at
its pinned `flush_open_ns`, before the `Encode` timing window opens. A tenant
with no record, or a record without either field, gets no sort descriptor,
clustering generation 0 and full bloom coverage. A set key writes a sort
descriptor with
the key's bucket width, key column types taken from the declared typed columns
the flush stamps statistics from, and the key's generation; a cleared key
writes no descriptor and the generation it was cleared at. The `undeclared`
scope leaves exactly those declared typed columns out of bloom coverage.

Those declared typed columns are the config record's own `typed_attr_columns`
list, not the server-resolved effective list: ingest carries no deployment
default for typed columns, so a column declared only through the server's
`--typed-attr-column` flags is invisible to the flush, for the key and for
the `undeclared` scope alike (the same limit the declared statistics stamps
already have). The key setter therefore accepts only columns present in the
record's own list, which keeps a stored key resolvable here by construction;
a column declared only by server flag stays covered by bloom under
`undeclared`, which costs pruning precision, never rows.

#### Declared body paths (ADR-5699)

A tenant can declare fields inside its JSON log bodies, each a path of object
keys with a type (`str`, `i64` or `bool`). The log flush copies their values
into typed columns of the object it writes when two switches are both on: the
tenant's config record declares at least one path, and `rlog` is active at
version 6 in `sys/compat`, as resolved for that flush. With either one off no
body is parsed and the object is the one the flush writes without this feature
(`no_extraction_below_version_6_or_without_a_declaration`,
`crates/ravel-ingest/tests/body_path_flush.rs`).

- **What a column holds.** The value of the path in the stored body text, by the
  rules of [log-segment-format.md](log-segment-format.md): null when the body is
  not one JSON object, when it lacks the path, or when the value has another
  type. A map body and a string body that hold the same text give the same
  values. The object lists the paths it extracted in BODY_PATHS, also when
  every value is null. The body column is not changed.
- **When a declaration applies.** The paths come from the one config GET that
  supplies the indexed fields, and are cached with them: a flush uses a changed
  declaration once the entry is past its 60 s horizon, whatever was in force
  when its rows were written. A failed re-read keeps the last paths, and is
  tried again after 1 s. A process with no cached config for the tenant, because
  it never read one or dropped it for an idle tenant, extracts nothing while the
  read fails.
- **What a declaration cannot do.** No stored declaration fails a flush. A list
  that `TenantConfig::body_paths` refuses is logged and extracts nothing, and
  the rest of the record applies as usual. A stored list of more than 64 paths,
  which `body-path declare` refuses to write, is cut to its first 64 in
  declaration order. Both are logged once per config read.
- **Indexes.** An `i64` or `bool` column has SKIP_IDX statistics. A `str` column
  gets POSTINGS only when the tenant's resolved indexed-field list, durable or
  from the server flags, contains the path's reserved name, for example
  `__ravel_body:4:user4:name` for `["user","name"]`
  ([catalog-and-mvcc.md](catalog-and-mvcc.md)). A log attribute stored under
  that same name is another column and gets posting lists of its own from the
  same entry. Under the default bloom scope a `str` column's tokens are in BLOOM
  too. A body-path column gets no KEY_IDX field and no declared-column
  stamp.
- **What a rewrite does.** Compaction, format migration and the erasure rewrite,
  when they write version 6, list every path one of their input objects lists, and
  fill its column for every row from the body text
  ([log-segment-format.md](log-segment-format.md#rewrites)). They do not read the
  declaration, so objects stored before it keep no column until a rewrite merges
  them with one that has it, or the operator runs `ravel-cli maintain migrate
  --body-paths`, which does read it
  ([maintenance guide](guides/operations/maintenance.md#adding-declared-body-paths-to-stored-logs)).
- **Who reads the columns.** A `logs` statement that names the declared SQL
  name ([query-engine.md](query-engine.md#declared-body-columns-adr-5699)). It
  reads the body text of an object without the column, so the answer does not
  depend on what the flush extracted. A predicate on the column prunes the blocks
  of an object that has it, by the skip index and by POSTINGS.
- **Personal data.** Declaring a body path that holds personal data makes a
  second copy of it. No attribute rule covers the copy: pseudonymization of
  attributes does not change it and an erasure predicate does not match on it.
  Erasing the record removes the body and the copy together.

A body whose first non-space byte is `{` and that is not one valid JSON object,
or nests more than 128 deep, adds one to `LogIngestMetrics::body_json_parse_failures_total`, exported as
`ravel_ingest_body_json_parse_failures_total`. It is counted once per flush, at
encode: a retried PUT sends the same object and adds nothing, and a flush
abandoned after its encode stays counted.

**Memory.** The cells live while the flush encodes. A null cell holds one
validity bit and 4 bytes per 64 rows, 0.19 bytes. An `i64` cell with a value
adds 8 bytes, a `bool` one 1 byte, and a `str` one 4 bytes and the string; the
strings of all paths together are at most the bytes of the bodies. The flush
charges them on the ADR-0069 gauge until the encode ends, next to the charge
that holds the payload's attribute cells, and counts them as if no cell were
null: with 64 `i64` paths 520 bytes per row, 64 x 8.125. The charge counts lengths. A
column grows by doubling, so its allocation can be up to twice its values' bytes,
and that spare capacity is not charged. The charge does not
refuse or delay the flush, so the gauge can pass its ceiling by that much, and
new writes are shed until it is refunded.

As for attribute columns, the encode also holds a working set for the one block
it is writing, which no charge counts: about 118 bytes per `i64` value of the
block, so up to 62 MB with 64 `i64` paths that every one of its at most 8,192
records has. 64 `i64` attribute columns take the same
(`crates/ravel-ingest/tests/body_path_cells_memory.rs`).

The layout is unresolved when the key names a column that is not a declared
typed column, when the key is one the RLOG writer refuses to record (an empty
or repeated column name, a column count outside 1 to 4, or generation 0), or
when the stored scope is a value this build does not know. Scope resolution
never depends on the declared typed columns; it fails only on an unknown
value. Either failure leaves the whole layout unresolved: the flush still
writes, with no descriptor, generation 0 and full bloom coverage; the overlay
logs one warning each time it refreshes that tenant's entry, and each flush
that resolves the layout to that unkeyed default adds one to the tenant's
`ingest_clustering_key_unresolved_total` count (counted at resolution, before
the object is encoded, so a flush that later fails still counts),
read through `LogIngestMetrics::clustering_key_unresolved_by_tenant`. That
count is bounded the same way as the per-tenant PUT attribution (ADR-0076
decision 2): at most `MAX_TRACKED_TENANTS` (1024) tenants carry a count, a
new tenant past that replaces the one with the smallest count and inherits
it, and each `TenantCount` carries that inherited part as its `error` bound,
so the counts still sum to the total. `ravel-server` does not export that
counter at `/metrics` yet.

`LogIngestMetrics` mirrors `IngestMetrics` counter for counter under two
renames that follow the unit change: `buffered_records_total` for
`buffered_points_total`, `stream_id_collisions` for `series_id_collisions`.

Snapshot resolution for logs is wired: `services/ravel-server/src/fold.rs`
folds `Signal::Logs` alongside metrics, so `catalog/l/HEAD` and its snapshot
parts are produced the same way they are for metrics, and a catalog-based
read over log objects works from them. Ingest durability never depended on
it either way (a commit token resolves to its commit record directly).

### Direct decode of OTLP/HTTP logs (`--logs-direct-decode`, ADR-5213)

`--logs-direct-decode` (on by default since ADR-5213's default-on
amendment; `--logs-direct-decode=false` turns it off) makes
`POST /v1/logs` skip the protobuf message tree and the normalized rows. Its handler walks the request
bytes once with `ravel_otlp::logs_direct::walk_logs` into one
`ColumnarLogBatch` piece per shard, and the router takes the pieces through
`LogIngestRouter::submit_pieces`. gRPC logs and every other signal keep the
row path. The code is `services/ravel-server/src/logs_direct.rs`,
`export_logs` in `otlp_http.rs` and `handle_export_logs_walked` in
`logs_ingest.rs`. With the flag on, a request goes through these steps in
order:

1. Layer 2 admits and decodes the body as on the row path
   (`admit_and_decode_body`): an identity body stays one slice, and a gzip
   body is inflated into chunks under the per-chunk inflate charge. One
   `now_ns()` reading (otlp_http.rs:368) serves the walk, the write and both
   fallbacks.
2. The tenant's IPCrypt rule set is looked up first. A set that is not
   empty, or that cannot be resolved, bails before any byte is walked
   (`walk_request`). Otherwise the walk runs over the slice or over the
   inflate chunks (otlp_http.rs:371). The pieces are split for the shard
   count the router's cached route view gives (`peek_shard_count`), or for
   its configured `--shards` when no fresh view is cached. Each piece is
   built under a cap of 1000 distinct dynamic columns, the writer's
   `max_dynamic_columns` (`RlogConfig::default()`, which `flush_rlog_config`
   keeps; pinned by `counters_count_per_reason`).
3. The inflate chunks and their charge are released (otlp_http.rs:378-379)
   before the projection charge is taken.
4. The prelude the row path runs: the clock floor, the idempotency key, the
   recovery manifest, the provisioning record and the marker lookup
   (logs_ingest.rs:844).
5. `charge_projected_labels` on the walker's projected total, with the row
   path's total and limit (logs_ingest.rs:854). A shed answers 429, as on
   the row path.
6. Stream admission, once, over `Walked::candidate_streams()`
   (logs_ingest.rs:858). The rows of every stream the active-stream cap
   turned away are removed from the pieces (`retain_admitted`,
   logs_ingest.rs:884) and counted as partial success.
7. The projection charge is released (logs_ingest.rs:896).
8. `submit_pieces` with the request's pending-ack permit
   (logs_ingest.rs:899). The router validates every piece in full and
   charges `est_columnar_bytes` summed over the pieces, the bytes they hold
   (ADR-5200 decision 1), which is what each shard buffer adds to its
   `est_bytes` for its piece.

A request the walk does not take runs the row path on the same bytes, the
inflate chunks still held. The walk does not take a malformed body (the
400 is still prost's text), any record normalization would reject or
convert, an array or key-value attribute value, a non-string body, a tenant
with IPCrypt rules, or a piece over the column cap. `BailReason` in
crates/ravel-otlp/src/logs_direct.rs lists every case. Two more cases hand
a walked request to the row path:

- `submit_pieces` returns the pieces and the permit because the tenant's
  route view gives another shard count than the one they were split for
  (`shard_count_mismatch`). The gzip body is inflated again, under a fresh
  charge released after decode, and the rows are written with the
  admission result step 6 already decided, so no stream is admitted twice.
- Removing a cap-rejected stream's rows from a piece fails
  (`piece_filter`). The kept rows are a subset of a piece the walker built,
  so no request is known to reach this case.

Each fallback counts once on
`ravel_ingest_logs_direct_decode_fallbacks_total{reason}`, whose labels are
the walker's `BailReason::as_str` values plus `shard_count_mismatch` and
`piece_filter`. A request whose pieces `submit_pieces` took counts on
`ravel_ingest_logs_direct_decode_requests_total`. The `/metrics` handler
renders both families whether the flag is on or off
(`render_logs_direct_decode_families` in metrics.rs), every reason
included; test `direct_decode_fallbacks_render_per_reason_on_metrics` pins
the per-reason values.

With the flag on and off, the same requests get the same status, commit
token and response body, store the same object keys and bytes, and leave
the byte budget's `in_flight_bytes`, `peak_bytes` and `shed_total` and the
tenant's admission usage the same. This is pinned for these requests: clean
identity and gzip requests, a request the walk bails on, malformed identity
and gzip bodies, and a request the stream cap admits in part, each in
buffered and strict-arrival mode
(`logs_direct_decode_on_and_off_agree_end_to_end`), and a gzip request
whose shard count moved before submit
(`a_shard_count_moved_before_submit_falls_back_to_the_same_objects`).

A buffer that holds rows and receives pieces, or the reverse, converts its
row side (ADR-5213 decision 6; see the hand-back paragraph above). Lines such a merge
refuses with no waiting request to answer render on `/metrics` as
`ravel_ingest_lines_refused_without_waiter_total{signal="logs",reason}`
with the reasons `stream_collision_within_rows`,
`stream_collision_across_shapes` and `conversion_limit` (test
`lines_refused_without_waiter_render_on_metrics`).

A columnar shard buffer merges the small pieces at its end (ADR-5213's
coalesced pieces amendment; the code is ravel-ingest's `log_coalesce.rs`
and `log_shard.rs`). A small batch is one under 4,096 rows and under 4 MiB
of buffered estimate, the bytes its buffers hold (`COALESCE_MARK_ROWS` and `COALESCE_MARK_BYTES`,
log_coalesce.rs:35 and :40). The buffer tracks the run of small batches at its end (`PieceTail`),
and when a pushed batch takes a run of two or more batches to either mark,
`merge_batches` replaces the run with one batch holding the same rows in
the same order (log_coalesce.rs:84-113). The merge is skipped, and the run
left as it is, when an input carries column dictionaries
(log_coalesce.rs:194), when the run names one stream with two blobs
(log_coalesce.rs:211), when the merged batch would hold more column
directory and validity bitmap bytes than its inputs (log_coalesce.rs:272),
or when it would copy more than 64 rows and cells per column instance it
removes (`COALESCE_COPY_PER_COLUMN`, log_coalesce.rs:47 and :276). A row
write to a columnar buffer starts a new run after the batches it converts
to (log_shard.rs:955), as does a conversion of
buffered rows (log_shard.rs:997 and :1017); a flush moves the buffer out,
and the next write starts a new one. The merge sees only the buffer's
batches (`PieceTail::pushed` takes the batch list, log_shard.rs:1003), so
no merge touches the buffer's other fields (log_shard.rs:844-856): its
waiters and byte charges stay one entry per write, and its oldest-arrival
clock stays the reading of the earliest write it holds. Every waiter is
answered by the flush that stores its rows, and every charge is refunded
when that flush completes or fails.

## Span pipeline

Spans run a third parallel pipeline on the same terms (ADR-0041):

```
POST /v1/traces (axum) | trace.v1.TraceService/Export (tonic)
  -> auth + tenant resolve (the same TenantResolver every ingest surface uses)
  -> normalize_traces (ravel-otlp::traces_normalize) -> Vec<NormalizedSpan> + rejects
  -> SpanIngestRouter::write(tenant, spans, mode) -> SpanWriteReceipt
```

`SpanIngestRouter` and `SpanShardActor` mirror `LogIngestRouter`/
`LogShardActor` structurally (one bounded mpsc channel and one actor task
per shard, the same `IngestConfig` knobs, the same flush triggers, the same
pinned writer identity, the same commit sequence, and the same pipelined
flush under `max_inflight_flushes` with a shutdown join, with the permit
acquired inside the flush task under ADR-1642) and diverge in these places:

- Objects are RSPAN, built with `ravel_rspan::RspanWriter`. They land under
  the `s` keyspace (`t/<tenant>/s/l0/...`); commit records under
  `t/<tenant>/s/c/...`.
- Routing is by trace, `shard_for_span(trace_id, shard_count)`, with the
  identical leading-8-bytes-mod-shard_count math `shard_for` uses on a
  `SeriesId`. Keying on `trace_id` rather than on a resource-derived
  identity is ADR-0041 decision 2: it keeps one trace's spans confined to
  one shard, so trace-by-id assembly is a bounded scan instead of a
  fan-out across every shard. The tradeoff ADR-0041 accepts is that
  service-scoped span search is cross-shard.
  `shard_for_span` lives in `crates/ravel-ingest/src/span_router.rs` rather
  than beside `shard_for`/`shard_for_log` in `ravel-types`. The placement is
  provisional; the routing rule itself is frozen, since it
  determines which shard's object keys a trace's spans land under.
- There is no derived identity, so no identity-collision check anywhere in
  the path: `trace_id` and `span_id` come from the sender verbatim, unlike
  a metric's `series_id` or a log's `stream_id`. `SpanWriteError`
  accordingly has no collision variant and `SpanIngestMetrics` no
  collision counter.
- Resource and scope attributes are merged into each span's single `attrs`
  map at normalization time (`ravel_rspan::merge_attrs`, resource beats
  scope beats span), not carried as a separate identity blob. Because they
  feed no identity, a resource attribute that cannot be converted is
  dropped and reported on its own rather than rejecting every span under
  the resource the way the log path must. Span kind, trace state, flags,
  events, and links have no RSPAN column and are stored under reserved
  underscore-prefixed `attrs` keys (`_kind`, `_trace_state`, `_flags`,
  `_events_raw`, `_links_raw`); events and links are opaque hex blobs in
  v1 (ADR-0041 decision 4).
- A dead shard actor is never respawned, exactly as in the log pipeline:
  the first shard-actor death increments both `shard_deaths` and
  `shards_condemned` and turns `SpanIngestRouter::ready()` false, which
  `services/ravel-server` ANDs into `/readyz`. The metrics router's
  respawn-then-condemn budget has no span analogue.

Commit-record fields the span flush fills differently: `sample_count` is the
span count, `series_count` is the number of distinct `trace_id`s in the batch
(tracked in the actor), `segment_format_version` is the RSPAN version the
flush wrote (`SPAN_SEGMENT_FORMAT_VERSION` with no activation policy, else
the version chosen at permit grant), and the event-time bounds are the batch's
interval (the minimum `start_ts_ns` and the maximum `end_ts_ns`), so a
commit record advertises the same interval RSPAN's skip index prunes with.

`SpanIngestMetrics` mirrors `LogIngestMetrics` counter for counter, minus
`stream_id_collisions` and with `buffered_spans_total` in place of
`buffered_records_total`.

Spans fold and are queryable the same way logs are:
`services/ravel-server/src/fold.rs` folds metrics, logs, and spans, and the
`spans` SQL table on `POST /api/v1/sql` reads them back. Ingest durability
never depended on this fold either way.

### Idempotency keys (logs and spans)

A log or span request carrying `x-ravel-idempotency-key` is looked up before
its own data is written: `read_marker` (`crates/ravel-ingest/src/idempotency.rs`)
GETs the exact marker key `t/<tenant_hash>/<signal>/idem/<keyhash32>.<ingest_hour>.idm`
for each ingest hour of the dedup window, from one hour ahead of the request's
hour back 24 hours. It first GETs the hour ahead, the request's hour and the
hour before it together and stops there if any holds a marker (3 GETs, one
round trip); otherwise it GETs the other 23 hours, at most 8 at a time
(`IDEM_MARKER_PROBE_CONCURRENCY`). Each batch is decided the way a sequential
scan from the newest hour down would decide it: the first marker or store
error in that order wins, so a marker found at a newer hour than a failed GET
is replayed, and a failed GET at a newer hour than every marker found fails
the lookup. A miss costs 26 GETs; every GET, hit or miss, is counted on
`ravel_ingest_idempotency_probe_gets_total`. A keyed request has one
`ack_deadline` budget, started before the lookup: the lookup may use half of
it (`marker_lookup_share`), and the write's acknowledgement deadline is
whatever remains of the whole budget when the write starts, so at least half
of it less the in-memory normalization and admission between the two. The
lookup cannot leave the write a zero budget: the router write enqueues the
records into the shard channels before it waits for the acknowledgement, so
a write that timed out at once could still flush durably with no marker
written, and the retry would ingest the batch again. A request without a key
does no lookup and its write gets the whole `ack_deadline`. It does not list the key's `<keyhash32>.` prefix, because
the S3 adapter appends `/` to every list prefix and that listing would find
nothing. A hit replays the stored receipt; a miss, or a corrupt marker,
proceeds to the normal write, and the marker is written after the commit and
before the ack. If a probe fails with a store error (`AccessDenied` or any
other failure, as opposed to `NotFound`), or the lookup is still running at
half of `ack_deadline`, the request is not acknowledged:
`handle_export_logs` and `handle_export_traces` fail it with the retryable
`Abandoned` write error (HTTP 503 / gRPC `UNAVAILABLE`) before the request's
own data is written, so the client's retry is safe. Writing anyway would store
a duplicate whenever the marker exists but could not be read. The response
says that the idempotency marker lookup failed and the write is safe to
retry, and nothing about the store; the GET, the key and the
store error (or, past its half, the lookup's deadline) go to a WARN log line and the
`ravel_ingest_idempotency_lookup_failures_total` counter. Metrics take no key.
The full contract is
[consistency-model.md](consistency-model.md#opt-in-client-idempotency-key-logs-and-spans).

## Pseudonymization (IPCrypt)

ADR-2993 keeps client IP addresses out of storage: an attribute value under a
configured key is replaced by its IPCrypt ciphertext inside normalization,
before series identity, size limits and encoding, so no data object, index or
commit record written from what `ravel-server` ingests carries the address as
sent. `ravel-cli load --ipcrypt-config <file>` applies the same policy to the
rows it loads, and every load runs the startup marker check below before its
first write, with or without the flag
([bulk import under IPCrypt](guides/ingest.md#ipcrypt-on-load)).

### Policy

`ravel-server --ipcrypt-config <file>` names a TOML policy in the
`--limits-file` shape. `[defaults]` applies to every tenant; a
`[tenants.<id>]` table replaces the default rule for each key it names and
inherits the rest:

```toml
[defaults]
rules = [
    { key = "client.address", variant = "deterministic" },
]

[tenants.acme]
rules = [
    { key = "client.address", variant = "prefix", epoch = 2 },
]
```

- `key` is the attribute key (see matching below).
- `variant` is `deterministic` (every address becomes an IPv6 ciphertext) or
  `prefix` (ipcrypt-pfx: an address keeps its family).
- `epoch` defaults to 1<!-- pin: const:ipcrypt.policy_epoch -->. `retired_epochs` lists earlier epochs still in
  retention.

A policy with any rule needs the deployment key (`--tenant-hash-key-file`):
every rule's key is derived from it, the tenant hash, the variant and the
epoch, and is never stored. The process refuses to start with rules and no
deployment key, and refuses a file it cannot parse, a duplicate key, an empty
key, or an epoch of zero. Without the flag the policy is empty and every value
is stored as sent. Changing the policy takes a restart.

### Which values a rule matches

- On logs and traces a rule matches the attribute key as sent: resource,
  scope, record and span attributes, and the attributes of span events and
  links before their blobs are encoded.
- On the metric surfaces (OTLP metrics, OTAP and Remote Write) a rule matches
  the sanitized label name its key is stored under, so a rule on
  `client.address` matches the `client_address` label. Remote Write keeps
  label names as sent and sanitizes them only for the lookup, so a label sent
  as `client.address` and one sent as `client_address` both match that rule,
  and each is stored under the name it arrived with. Exemplar labels are
  matched the same way.
- OTLP metrics store the `service.instance.id` resource attribute as the
  `instance` label, and a metric rule matches the stored label name. A rule on
  `service.instance.id` covers that attribute on logs and traces but not the
  metric `instance` label; a rule on `instance` covers the metric label but
  not logs and traces. To pseudonymize both, write both rules.

### What is stored

- A value that parses as an IPv4 or IPv6 address is replaced by the
  ciphertext in canonical text (RFC 5952 for IPv6).
- `ip:port` and `[ipv6]:port` keep the port; only the address is replaced, and
  the brackets follow the ciphertext's family, so under `deterministic`
  `192.0.2.1:8080` is stored as `[<ipv6>]:8080`.
- Anything else under a rule (a hostname, an address with a zone id, a
  non-string value) is stored as sent and counted as `unparsed` on
  `ravel_ingest_ipcrypt_values_total`, described in the
  [observability guide](guides/observability.md#ipcrypt-values-ravel_ingest_ipcrypt_values_total).
- One address under one tenant, variant and epoch always yields the same
  ciphertext, so equality and grouping on the stored values behave as on the
  raw values. Range predicates and CIDR containment over raw addresses do not
  work on an encrypted key.
- The policy is not retroactive. Data written before a rule was added keeps
  the raw address; use erasure or retention for it.

### Startup marker

In the `all` and `gateway` modes the server compares the policy's fingerprint
with the bucket's `sys/ipcrypt/policy` marker before it serves, whether or not
`--ipcrypt-config` is set:

- no marker and an empty policy: nothing is written;
- no marker and a non-empty policy: the server creates the marker;
- a marker with a different fingerprint, or a marker that cannot be read or
  decoded: the server refuses to start. A read failure is never taken for an
  absent marker.

So every `ravel-server` process ingesting into a bucket runs the same policy,
and `ravel-cli load` checks the same marker before it writes, creating it the
way the server does. `ravel-cli erase submit` checks the marker but never
creates it (see `docs/deletion-and-gc.md`). `query` and `maintain` do not read
the marker. A changed policy is
installed with `ravel-cli ipcrypt set-policy --ipcrypt-config FILE`, which
replaces the marker under a compare-and-swap; until then a bucket keeps the
policy its marker was created with. The IAM templates grant the gateway role a
create-only write on the marker and the admin role the replacing write
(`deploy/iam/README.md`).

## Admission control (ADR-0051)

`ravel-server` builds one `AdmissionController` (`crates/ravel-ingest/src/
admission.rs`) at startup from `--limits-file` (validated at parse time
regardless of mode; an unparseable file or unknown key fails startup) and
threads the same `Arc` into every ingest path: OTLP HTTP and gRPC
(metrics/logs/traces), OTAP, and Remote Write.

Four layers, each enforced before the allocation it bounds, in this order:

1. **Body size.** `DefaultBodyLimit` 16 MiB on `/v1/metrics`, `/v1/logs`,
   `/v1/traces`, and `/api/v1/write`; `max_decoding_message_size` 16 MiB on
   every tonic *ingest* service, OTAP's `ArrowMetricsServiceServer` included.
   The Flight SQL query service (`services/ravel-server/src/flight.rs`) is
   not an ingest path and is out of scope here; it still runs on tonic's
   4 MiB default. Remote
   Write additionally caps the *compressed* body at 16 MiB ahead of its
   existing 64 MiB decompressed cap (`MAX_DECOMPRESSED_PAYLOAD_BYTES`).
   OTAP's Arrow-stream decompression cap
   (`StreamConfig::default().max_decompressed_payload_bytes == 16 MiB`) does
   *not* bound the whole wire message: it is checked per
   `ArrowPayload.record`, and a `BatchArrowRecords` message carries a vector
   of payloads, so the decompressed bound it provides is 16 MiB times the
   payload count, not a flat 16 MiB. The `max_decoding_message_size` cap on
   the tonic service is therefore the explicit per-message bound for OTAP
   too; tonic's own 4 MiB default is stricter than our 16 MiB <!-- pin-allow: no manifest key: the max_decoding_message_size cap of the OTAP service --> cap today, but
   the cap is set explicitly rather than left to that upstream default.
   The decoded Arrow IPC body bytes of one batch, summed across its
   payloads, are bounded separately by
   `StreamConfig::max_decoded_batch_bytes`, set from
   `--otap-max-decoded-batch-bytes` (64 MiB by default): a batch that would
   cross it is refused before the crossing payload is decoded.
2. **Byte rate.** `check_byte_rate`, on wire body bytes, after tenant
   resolution and before decode. HTTP and gRPC each decode independently
   before calling into the shared normalize/write path, so this check has
   no single shared insertion point: it runs once per transport handler
   (all three OTLP HTTP handlers, all three OTLP gRPC services, OTAP's
   per-batch handler, and Remote Write), eight call sites in total. A gRPC
   handler reads wire bytes from a `WireByteCountLayer`
   (`services/ravel-server/src/wire_byte_count.rs`), a `tower::Layer`
   installed on the gRPC listener that parses gRPC's length-delimited
   message framing off the transport bytes as tonic's decoder reads them,
   rather than measuring `request.get_ref().encoded_len()` (a walk of the
   already-decoded protobuf tree) after the fact.
3. **Event-time skew.** Out of scope for this change; unchanged.
4. **Series/stream admission**, metrics and logs only (spans excluded).
   `check_series_creation_rate`/`check_stream_creation_rate` first (a
   breach rejects the whole request); then `admit_series`/`admit_streams`,
   which partially admits: rejected series/streams are dropped from the
   write and folded into the signal's existing partial-success reporting
   (`ExportMetricsPartialSuccess`/`ExportLogsPartialSuccess`).
   `admit_streams` decides each distinct stream of a request once and gives
   every record of that stream the stream's outcome, which is the outcome
   deciding record by record would give; `series_admitted_total` and
   `series_rejected_cap_total` still count records (ADR-3492 decision 5).

Rejection is per signal and per layer:

| layer | HTTP | gRPC | Remote Write |
|---|---|---|---|
| body size | 413 | RESOURCE_EXHAUSTED | 413 |
| byte rate | 429 + `Retry-After` | RESOURCE_EXHAUSTED | 429 + `Retry-After` |
| series/stream creation rate | 429 + `Retry-After` | RESOURCE_EXHAUSTED | 429 + `Retry-After` |
| active series/stream cap | 200 + partial success | OK + partial success | 200, no partial-success message, reduced `X-Prometheus-Remote-Write-Samples-Written` |

Remote Write's partial-admission semantics are pinned and do not follow
the other two signals' shape: it never emits a partial-success message,
always answers 2xx with the true written count once body-size and rate
checks pass, and reserves 429 for the rate-limit rows only, never for an
active-series-cap breach.

## Process-wide ingest buffer byte budget (ADR-0069)

The per-(tenant, shard, signal) memory backstop described under "Shard actor"
(`max(target_bytes, min(64 MiB, ceiling / 8))`) bounds each buffer, but not
their *sum*: a burst of active tenants can grow resident memory without any
per-tenant limit tripping (ADR-0069). One process-wide atomic gauge
(`ravel_ingest::IngestByteBudget`) bounds that sum. It is shared by `Arc`
across the metrics, log, and span routers, so a single ceiling covers every
signal.

The two are coupled in one direction: the backstop is derived from this
ceiling, so lowering `--max-ingest-buffer-bytes` lowers the per-buffer bound
with it and no single buffer can hold a large share of the budget. Sizing a
replica therefore starts from the ceiling; the per-buffer bound follows. Note
the worst case is stated over the backstop, not over `target_bytes`: the two
differ by up to eightfold at the default sizing, so a formula using
`target_bytes` under-provisions.

Each ingest write charges its estimated buffered bytes into the gauge in the
router's write path, after decode/normalize/admission and before any shard
buffer is touched (`IngestPoint::est_charge_bytes`: 16 bytes per sample plus,
per label, the `Label` struct header and the name/value bytes, plus each
exemplar's buffered width). This ceiling is charged separately from the size
trigger, which reads the object-bytes estimate described under "Shard actor";
the two figures answer different questions (how much memory is held, versus
how large an object a flush would write) and neither substitutes for the
other. The charge here stays deliberately conservative: undercharging a
memory ceiling is the unsafe direction. The log and span routers charge the same gauge with
`est_record_bytes`/`est_span_bytes` for row writes, and those apply the identical per-attribute
rule: each attribute costs its pair struct header (`(String, AttrValue)` for a
log attribute, `(String, String)` for a span attribute, the latter byte-for-byte
the same as a `Label`) plus its key/value bytes. Counting only the string bytes
on any one signal would undercharge this shared ceiling on that signal while the
others charge honestly. If the charge would push the gauge past the ceiling
(`--max-ingest-buffer-bytes`, default 512 MiB<!-- pin: server:--max-ingest-buffer-bytes -->, `0` = unlimited) the request
is shed *before* buffering: no shard is touched, no commit token is minted,
the shed counter increments, and the caller gets HTTP 429 with `Retry-After`
(gRPC `RESOURCE_EXHAUSTED`), exactly like the layer-2 byte-rate rejection and
the in-flight shed. The flush deferral cap's refusal (`DeferralCapReached`,
see "Generation live switch" above) gets the same 429 but is a
different error with its own counter, `ravel_ingest_deferral_cap_refused_total`;
this shed is the byte budget alone. The charge is an RAII guard cloned into every shard
message the request fans out to; each shard buffer holds its clones and moves
them into the flush, and the guard refunds the exact charged amount when the
last buffer holding any of the request's bytes flushes (or its flush fails or
is abandoned). In-flight pipelined flushes (ADR-0067) therefore stay charged
until their PUTs complete, so pipelining depth is automatically accounted
for. The gauge, its configured ceiling, and the shed counter render on
`/metrics` as `ravel_ingest_buffer_bytes`, `ravel_ingest_buffer_bytes_limit`,
and `ravel_ingest_buffer_shed_total`.

A scrape sees the gauge only at that moment, so the budget also keeps a
high-water mark that every charge raises
(`IngestByteBudget::take_recent_peak`). Once a second a task of the server
(`services/ravel-server/src/ingest_buffer_watch.rs`) takes the mark, which
starts again from what is held then, and
`ravel_ingest_buffer_bytes_peak_1m` is the largest of the last 60 marks and of
the one not taken yet. The same task reads the shed counter and writes one WARN
line when refusals start and one INFO line when 10 s have passed with none. Both
times are right to within one tick. The
[observability guide](guides/observability.md#refused-writes-in-the-log) has
their fields.

One charge is taken by a flush rather than a request. A log flush that extracts
declared body paths charges the cells it builds while it encodes, on top of the
ceiling if they do not fit ("Declared body paths" above).

The router charge above happens after decode/normalize, so on its own it left
the transient decompression buffers outside the ceiling: the OTLP HTTP gzip
buffer, which inflates ahead of decode and can reach
`MAX_DECOMPRESSED_OTLP_BODY_BYTES` (64 MiB), and the Remote Write snappy buffer,
which inflates ahead of decode and can reach `MAX_DECOMPRESSED_PAYLOAD_BYTES`
(also 64 MiB). The gateway now charges both against that gauge before the bytes
are retained (the ADR-0069 amendments). On
the gzip path `services/ravel-server/src/ingest_decode.rs` charges the decompressed
bytes into the same `IngestByteBudget` *as they are produced*, chunk by chunk, so
a decompression whose running total would cross the ceiling is shed mid-inflate
(HTTP 429, the same `ravel_ingest_buffer_shed_total`) instead of allocating the
full expansion first. Charging the produced bytes, not the 64 MiB cap and not a
compressed-size estimate, keeps the charge equal to the actual inflated length
(no over-charge of a well-compressing request).

Per read the order is cap, then budget, then retain: the projected size (bytes
produced so far plus the bytes just read) is checked against
`MAX_DECOMPRESSED_OTLP_BODY_BYTES` before that chunk is charged or kept, so a
body inflating past the cap is answered with 413 at the first byte past it and
is never charged for that byte. A tight budget therefore cannot turn an over-cap
body into a 429: the charge for such a body peaks at the cap exactly, and the
413 is what the client sees regardless of how much headroom the gauge has.

The decompressed body is kept as the list of exactly-sized chunks it was charged
for, never appended into one growing `Vec<u8>`, and prost decodes it through
that chunk list as a non-contiguous `Buf`. That is what makes the charge equal
the retained bytes at every instant: an amortized-growth buffer keeps spare
capacity past its length, and while reallocating it holds the old and the new
allocation at once, so a charge taken on the appended length would undercount
the buffer the ceiling claims to bound (and `reserve_exact` does not fix it,
since an allocator may return more than was asked for). What stays outside the
charge is a fixed staging-and-decoder cost plus per-chunk bookkeeping that
scales with chunk count: one 64 KiB staging buffer that the decoder reads into,
which between the read and the retained copy transiently holds one chunk of
decompressed bytes; a `Bytes` handle and a charge guard per chunk (about 48
bytes per 64 KiB chunk, held in two vectors that grow by doubling); plus
flate2's own decoder state (tens of KiB). The compressed request body itself
also stays resident for the whole inflate, but it is bounded by the request
cap (`MAX_REQUEST_BODY_BYTES`, 16 MiB) and already counted against
`--max-inflight-ingest-requests`, not left uncharged here. No uncharged
allocation on this path holds a copy of the full decompressed body; the staging
buffer holds only one chunk at a time, and it and the decoder state are a flat
cost that alone can exceed the charge itself on a small decompressed body.

The gateway holds that charge through protobuf decode and releases it once decode
has consumed and freed the chunks -- prost copies them into owned structs -- before
the router takes its own buffered charge, so a single request's inflate charge and
buffered charge never coexist (the gauge counts concurrent inflate buffers, not one
request's bytes twice). With `--logs-direct-decode` on, a logs request's
charge is held through the direct walk instead, which reads the same chunks,
and released once the pieces exist, before the projection charge ("Direct
decode of OTLP/HTTP logs" above); a request the walk bails on keeps it
through protobuf decode as before. The identity (uncompressed) path allocates
no transient inflate buffer
and takes no gateway charge; its decoded body is bounded by the 16 MiB body
limit and `--max-inflight-ingest-requests` (term 2 below).

Remote Write (decoded in `services/ravel-server/src/ingest_decode.rs`) charges
its snappy expansion in one step rather than chunk by chunk, and takes that charge before
anything is allocated. The snappy block format declares its decompressed length
in a varint header, so `snap::raw::decompress_len` reads the exact inflated size
off the header without allocating, and `ravel-remote-write` then allocates
exactly that many bytes. The handler checks the 64 MiB post-decompression cap
first, charges the declared length second, and only then decodes: a body whose
declared inflate exceeds the cap takes no charge and is rejected by the decoder
with 400 as before, so a tight budget cannot turn an over-cap body into a 429,
and a body the budget cannot admit is shed with HTTP 429 and `Retry-After`
before its output buffer exists. The charge equals the actual inflated length,
not the cap and not the compressed length. It is held through protobuf decode
and normalization and released just before the router takes its own buffered
charge, so a request's inflate charge and buffered charge never coexist. Holding
it past decode over-holds deliberately: the inflate buffer itself is freed when
decode returns, and the charge stays as the admission cost of the decoded
request until its points reach the router.

The OTLP gRPC decode path is deliberately not charged and remains term 2, by
the decision recorded in ADR-0069's 2026-09-12 amendment: tonic inflates inside
its own codec before any Ravel handler runs, so no charge of the true inflated
size can be held across the allocation, and the path is instead bounded per
request to 16 MiB by tonic's `max_decoding_message_size` (verified against tonic
0.14.6 and pinned by an end-to-end test). The OTAP decode path is likewise
uncharged and remains term 2, but its per-request bound is larger than one
16 MiB message, because a `BatchArrowRecords` carries an uncapped vector of
payloads, each capped at 16 MiB. The decoded IPC bodies of one batch are
bounded by `--otap-max-decoded-batch-bytes` (default 64 MiB<!-- pin: const:otap.max_decoded_batch_bytes -->), plus one
16 MiB zstd payload buffer per in-flight batch; "Worst-case resident memory"
below gives the full term.

### The crash window in seconds

This expression gives the ceiling in seconds of input:

```promql
ravel_ingest_buffer_bytes_limit / sum without (signal) (rate(ravel_ingest_buffered_bytes_total[1m]))
```

It gives one figure for each process: how many seconds of input, at the present
rate, fit under the ceiling. A crash loses at most that much, except where the
limit does not hold: the charge is an estimate, `0` turns the ceiling off, and
each replica has its own.
[What a crash loses in buffered mode](consistency-model.md#what-a-crash-loses-in-buffered-mode)
has the whole rule.

- **Keep the sum.** One budget serves metrics, logs and spans, so the limit has
  the label `mode` and no `signal`. The counter has both. Without the sum no
  label sets match and the division gives no sample.
- **Read it at normal input.** A refused write is not in the counter, so the
  figure is too high while the server refuses writes.
- **Ignore it when the ceiling is off.** With `--max-ingest-buffer-bytes 0` the
  limit reads 0, and so does the expression.
- **It is not an age.** `ravel_ingest_unwritten_oldest_seconds` gives the age of
  the oldest row that is not stored.

How close the counter is to the charge depends on the signal:

| Signal | The counter against the charge |
|---|---|
| Logs | Equal. Both add the same estimate for each record or columnar piece. |
| Spans | Equal. Both add the same estimate for each span. |
| Metrics | Lower when a series repeats in a shard buffer, else equal. The charge counts the label bytes on every point. The counter counts them once for each series in the buffer. |

So on a server that ingests metrics the expression can read a longer time than
the ceiling holds. On every signal the ceiling also holds two short-lived
charges that the counter leaves out: HTTP request bodies while they are
decompressed, and the projected label bytes of the next section while a request
is normalized.

### Projected resolved-label bytes (ADR-2708 D2)

Normalization copies labels: every classic histogram bucket, every summary
quantile, every log record and every span gets its own copy of the attributes
it inherits. The 16 MiB body cap does not bound that output: a request of a
few megabytes can name labels that normalization would expand to hundreds of
megabytes. Before any OTLP normalizer allocates, a read-only pass in
`ravel-otlp` (`project_resolved_label_bytes`,
`project_log_resolved_label_bytes`, `project_span_resolved_label_bytes`)
computes the bytes it would build, charging each label its name and value
bytes plus 64 bytes of struct overhead (`RESOLVED_LABEL_OVERHEAD_BYTES`).
Lengths are enough because every name and value a normalizer keeps is held
at exact capacity (`exact_capacity`), so its heap allocation is its length.
On the gauge, sum and exponential-histogram paths an empty-valued attribute
is dropped but still occupies a label slot, and is charged the 64 bytes;
each exploded histogram or summary point is charged two more slots, since
its `_count` and `_sum` series each reserve an `le` or `quantile` slot and
never fill it:

| Signal | Projection unit |
|---|---|
| metrics | per point, `multiplicity x` (resource labels + metric name + point attributes); multiplicity is 1 for gauges and sums, `bounds + 3` for a classic histogram (plus each bucket's `le` label) and `quantiles + 2` for a summary (plus each `quantile` label); a run of consecutive points with identical raw attributes counts its attributes once, the label memo's own hit rule |
| logs | per record, the encoded length of the stream preimage it copies (resource attributes, scope name, version and attributes) plus each record attribute with the overhead |
| traces | per span, the resource and scope attributes merged into it, its own attributes, and the reserved attributes for kind, trace state, flags, events and links |

A request whose projection exceeds `max_resolved_label_bytes_per_request`
(default 256 MiB<!-- pin: const:otlp.max_resolved_label_bytes_per_request -->, 268,435,456 bytes, the same in `IngestLimits`,
`LogIngestLimits` and `SpanIngestLimits`) is rejected whole before
normalization allocates. The sender gets HTTP 200 (gRPC OK) with every unit
counted in `rejected_data_points`, `rejected_log_records` or `rejected_spans`,
and the rejection is counted as `ravel_admission_rejected_total{reason="resolved_label_bytes"}`.
`max_summary_quantiles` (64, metrics only) bounds the quantiles of one summary
point the way `max_histogram_buckets` (160) bounds the bounds of one histogram
point, and rejects only that point.

A projection within the bound is charged to this ingest byte budget in the
signal's handler (`handle_export`, `handle_export_logs`,
`handle_export_traces`, which HTTP and gRPC share), held across normalization,
and released just before the router takes its own buffered charge, so the two
never coexist. A budget that cannot admit it sheds the request with HTTP 429
and `Retry-After` (gRPC `RESOURCE_EXHAUSTED`) before normalization runs. A
projection over the bound takes no charge, so an over-bound request is always
the whole-request rejection above, never a 429. That leaves no 429 a retry
cannot clear only while `--max-ingest-buffer-bytes` is at least
`max_resolved_label_bytes_per_request` (256 MiB), as its 512 MiB default is: with a smaller budget, a projection between
the budget and the bound is shed with 429 on every retry.
OTAP metrics take the same bound and charge. `ravel-otap`'s `prepare_batch`
resolves a decoded batch once and applies the metrics rule above to it from
value lengths, with the same per-label helpers, so no label exists until the
batch is inside the bound. On top of the output labels, each run of points
with identical raw attributes is charged again for the label set and the key
the batch-wide group cache keeps for it, and each resource once for its
prefix, since normalization holds all three while it runs. The gateway's
OTAP write path charges the projection before normalizing and releases it
just before the router takes its charge, and a shed is `RESOURCE_EXHAUSTED`
on that batch's `BatchStatus` (see
[otap-ingest.md](otap-ingest.md#resource-labels)).
Remote Write does not take this charge.

### Worst-case resident memory

Worst-case ingest resident memory is the sum of three named, config-bounded
terms:

1. **Buffered ingest state**: `--max-ingest-buffer-bytes` (default 512 MiB<!-- pin: server:--max-ingest-buffer-bytes -->).
   This ceiling covers the estimated bytes of every shard buffer *and* every
   in-flight pipelined flush across all tenants and signals at once, since a
   flush's buffer stays charged until its PUTs complete. The charge is an
   estimate. For metrics (`est_charge_bytes`) it counts a series' label bytes
   on every point rather than only on first sight, which over-counts, and it
   counts neither `HashMap` overhead nor allocator slack, which under-counts
   by more. The second effect dominates: measured on a 50k-series, 11-label
   buffered workload, the charged figure was 38.4 MB against a 69.3 MB
   resident delta. Size a metrics host for roughly twice this ceiling, not
   for the ceiling itself.

   A log flush that extracts declared body paths can take the gauge past the
   ceiling: up to 520 bytes per row for 64 `i64` paths, or 4.125 bytes per row
   and path plus the bytes of the bodies once for `str` paths, for each flush
   that is encoding ("Declared body paths" above).

   That two-times figure is a metrics measurement and does not transfer to
   logs. `attr_value_len` charges the per-element struct header at every
   nesting level (a `(String, AttrValue)` per `Map` entry and a
   `size_of::<AttrValue>()` per `List` item), not only for a record's own
   top-level attributes, so a record whose attributes nest is charged for the
   structs the buffer actually holds rather than for leaf bytes alone. The
   ratio itself is unestablished: no one has measured the charged-to-resident
   ratio on a log workload the way the 38.4 MB / 69.3 MB metrics figure above
   was measured, and the metrics "roughly twice" ratio need not hold for logs.
   Until a log workload is measured, size a log-heavy host from measurement
   rather than from this multiplier.

   The in-flight flush half of this term has a second, count-based bound on the
   flushes its ordinary triggers open, and that one holds even when the byte
   ceiling is disabled. Under ADR-1642 a flush task is spawned at every trigger
   and acquires its `max_inflight_flushes` permit itself, so a stalled object
   store queues spawned flushes that each hold a whole flush window; the
   ADR-1642 amendment caps that queue per shard at `max_queued_flushes`
   (default 8<!-- pin: server:--max-queued-flushes -->). At the cap a shard refuses its size and age triggers, leaving
   the rows buffered for the next tick, except for a tenant with no flush in
   flight on the shard, which the cap never refuses (ADR-2708 D3). So the
   windows those two triggers produce per shard are bounded by
   `max_queued_flushes` plus one window per tenant on the shard with nothing
   in flight, each at most the largest flush window; the count grows with the
   number of active tenants, not with the stall.

   The exempt path has no such product, and writing one would read as an upper
   bound that does not hold. A tenant buffer past its memory backstop spawns
   whatever the queue depth, because the backstop is the only bound on that
   buffer's own resident memory and refusing there would make the buffer
   unbounded instead. An exempt spawn consumes the whole buffer it fires on,
   and the only path that re-inserts a buffer is the ordinary one, so the same
   tenant crosses its backstop again only after buffering another backstop's
   worth, and the windows it produces accumulate. Counting the buffers
   currently sitting over their backstop therefore describes one instant, not
   the queue that instant is a sample of. What bounds the exempt windows is the
   byte budget rather than any count: a queued flush stays charged against
   `--max-ingest-buffer-bytes` until its PUTs complete, so under the default
   `Bounded` budget those charges reach the ceiling and admission sheds, which
   is what stops the refill that would spawn the next exempt window, and the
   byte ceiling is what an operator sizes to. Under `0` (`Unlimited`) nothing
   sheds behind the backstop, so nothing bounds how many exempt windows a stall
   accumulates except how long it lasts. One buffer's own resident memory is
   still bounded by its backstop, and buffered rows are then bounded per tenant
   by the per-tenant buffer caps but not in sum, which is the exposure `0`
   accepts.
2. **In-flight decode overhead**: each admitted in-flight request transiently
   holds one decoded/normalized request body during normalization, before its
   points reach a buffer. The term counts the window from admission to
   enqueue and nothing after it: the permit is returned once the points are
   enqueued, by which time the body has been consumed, so a strict write
   waiting for its ack is outside this term. Its enqueued points are term 1,
   and the `--max-pending-strict-acks` slot it holds carries no byte charge,
   so that bound adds no memory term of its own. This is bounded by
   `--max-inflight-ingest-requests` (default 1024<!-- pin: server:--max-inflight-ingest-requests -->) times the largest
   per-request decoded body, which on the Remote Write RW2 path is the resolved
   label bytes the decoder owns after it expands symbol references (up to 16
   times the 64 MiB decompression cap, detailed below), not the 64 MiB cap
   itself, and on the OTLP paths is the 16 MiB per-request cap. That is a larger
   worst case than the coarse decode-cap ceiling the concurrency limit documents
   above, which counts the 64 MiB decompressed input, not the resolved body.
   Two slices of this overhead sit under term 1 instead (the two ADR-0069
   amendments): the OTLP HTTP gzip decompression buffer and the Remote Write
   snappy decompression buffer, each up to 64 MiB per request, are charged
   against `--max-ingest-buffer-bytes` (the gzip one as it inflates, the
   snappy one from its declared length before it is allocated), so
   `--max-inflight-ingest-requests` copies of either cannot sum past that
   ceiling. Only the decompressed output sits under term
   1; the compressed request body that produces it stays in term 2, on both
   paths. What remains in term 2 is the *uncharged* transient decode memory:
   the identity-path OTLP HTTP body (bounded by the 16 MiB body limit), the
   compressed OTLP HTTP gzip and Remote Write request bodies themselves
   (resident for the whole inflate, bounded by the 16 MiB
   `MAX_REQUEST_BODY_BYTES` cap), the decoded and normalized structs every
   path holds after decompression, the OTLP gRPC gzip decode buffer (bounded
   per request by tonic's `max_decoding_message_size`, 16 MiB here), and the
   OTAP payload buffers (each bounded by `StreamConfig`'s
   `max_decompressed_payload_bytes`, 16 MiB; the record batches decoded from
   a payload can be views into its buffer rather than copies, so each
   accepted payload's buffer may stay alive as long as the batch's decoded
   records; `max_decoded_batch_bytes` bounds the decoded IPC body bytes of
   the batch, and for a buffer held that way what it does not count is the
   rest of the buffer: IPC message metadata such as schema messages and
   message headers, plus any spare capacity left in the allocation), none of
   which the buffer budget charges. So the worst-case transient decode memory bounded only by
   `--max-inflight-ingest-requests` is still that ceiling times the largest
   *uncharged* decoded body. On the Remote Write RW2 path that body is not the
   64 MiB post-decompression cap but the resolved label bytes the decoder owns
   once it expands `labels_refs` symbol references into per-series `Label` bytes:
   `ravel-remote-write` bounds cumulative resolved label bytes at
   `RESOLVED_LABEL_BUDGET_MULTIPLIER` (16) times `max_decompressed_bytes`, so a
   single request can retain up to 16 times 64 MiB, about 1 GiB, of owned label
   bytes in its `ResolvedRequest`. That resolve step is a decode expansion, not
   a decompression surface, and this ceiling does not charge it: term 1 charges
   only the snappy inflate that produces the 64 MiB decompressed input. The wire
   body that produces all of it is separately capped at 16 MiB
   (`MAX_REQUEST_BODY_BYTES`), so the RW2 amplification to size for is 16 MiB on
   the wire to as much as 1 GiB retained. The OTLP gRPC and identity HTTP
   decoded bodies stay at their 16 MiB caps. OTAP's is the decoded IPC body
   bytes of one in-flight batch, bounded by `--otap-max-decoded-batch-bytes`
   (64 MiB by default), so the OTAP term of that product is the ceiling times
   that flag's value, not 16 MiB, plus per batch the IPC message metadata and
   spare allocation capacity of its accepted payloads' buffers, which stay
   alive with any buffer the decoded records are views into and which that
   flag does not count. Neither inflate buffer is part of that product, since
   both are bounded by `--max-ingest-buffer-bytes` instead.
3. **Fixed overhead**: shard-actor and router state, the admission
   controller's per-tenant maps, and the read caches (`--cache-max-bytes`),
   all bounded independently of ingest volume. Independent of ingest volume is
   not the same as bounded by a knob: the admission controller's maps are
   excluded from idle-tenant eviction and grow with the number of tenants that
   have ever written (see below), so this term is sized from measurement on the
   deployment's tenant count, not from configuration.

So an operator sizes ingest RSS as
`max_ingest_buffer_bytes + (max_inflight_ingest_requests x largest_uncharged_decoded_body)
+ fixed_overhead`, the first two terms knobs and the third measured, where
`largest_uncharged_decoded_body` is
now the largest body term 2 still owns: the Remote Write RW2 resolved-label
bound (up to 16 times the 64 MiB decompression cap, so as much as 1 GiB per
request, bounded by `RESOLVED_LABEL_BUDGET_MULTIPLIER` times
`max_decompressed_bytes` and not charged by this ceiling), OTAP's decoded batch
bound (`--otap-max-decoded-batch-bytes`, 64 MiB by default), or OTLP gRPC /
identity OTLP HTTP's 16 MiB, rather than either inflate buffer or the 64 MiB
decompression cap. Lowering
`--max-ingest-buffer-bytes` tightens term 1 directly, trading a lower memory
ceiling for earlier shedding under a many-tenant burst.

Boundedness of the OTLP HTTP gzip and Remote Write snappy inflates (the two
ADR-0069 amendments): both transients are charged against
`--max-ingest-buffer-bytes` (gzip as it inflates, snappy from
its declared length before it is allocated), so the sum of all concurrent OTLP
HTTP gzip and Remote Write snappy inflate buffers is bounded by that one
ceiling, the same gauge that bounds buffered state. Two ingest paths are still
outside it: the OTLP gRPC gzip inflate, which tonic performs inside its codec
where no charge of the true inflated size can be held across the allocation
(the only quantity a layer in front of tonic can read pre-inflate is the
compressed frame length, which gzip does not tie to the output size), and the
OTAP zstd payload inflate. The gRPC path is bounded per request to 16 MiB by
tonic 0.14.6's `max_decoding_message_size`, which caps both the compressed frame
length and the decompression output at that value (ADR-0084; the 2026-09-12
amendment to ADR-0069 records why bounding-and-documenting this path is the
complete fix rather than a charge, and an end-to-end test pins the 16 MiB
ceiling). OTAP's decoded IPC bodies are bounded per batch by
`--otap-max-decoded-batch-bytes` (default 64 MiB<!-- pin: const:otap.max_decoded_batch_bytes -->), plus one 16 MiB zstd
payload buffer per in-flight batch. Both remain term
2: the gRPC path bounded by `--max-inflight-ingest-requests` times its 16 MiB
per-message cap, and the OTAP path by the same ceiling times the batch bound
plus 16 MiB. That bound is about these transients only,
not about total process RSS: the admission controller's per-tenant maps are
deliberately excluded from idle-tenant eviction and still grow with tenant count
(see below), so the inflate buffers' contribution to peak RSS is a
config-bounded term while process RSS as a whole is not a sum of named knobs.

### Idle-tenant state eviction (ADR-0069 decision 2)

The buffer budget above bounds *buffered* bytes, but several per-tenant maps
grew monotonically over process lifetime regardless of buffering: the
generation-switch views (one per tenant that ever wrote), the catalog's
per-tenant decoded caches, and the SQL per-tenant memory accountants. A single
background sweep bounds all three. Every `--idle-tenant-state-ttl` (default
`1h`<!-- pin: server:--idle-tenant-state-ttl -->; `0` disables the sweep) it evicts per-tenant state last touched more than
that long ago, on a jittered cadence, from the same worker-loop shape every
other background task uses:

- **Generation views**: re-read from the provisioning record on the tenant's
  next write (the evicted view reports stale exactly as a first-touch tenant
  does), so the cost is one provisioning-record GET on the next write.
- **Catalog per-tenant caches**: the decoded commit-record, compaction-record,
  HEAD, part, and postings caches; all immutable, content-addressed, or
  TTL-revalidated, so an evicted entry is re-read on the next resolve.
- **SQL memory accountants**: only those with zero outstanding reservations
  (an accountant backing a live query is never evicted); a re-created one is a
  byte-for-byte-equivalent counter.

"Last touched" is stamped from an injected clock at each tenant's write
(generation views), resolve (catalog caches), or query resolve (SQL
accountants), so eviction is deterministic and reads no clock in the library
layers: only the sweep loop reads the wall clock.

**Admission-controller state is explicitly excluded.** Its active-series and
active-stream counts are correctness-bearing caps; silently resetting a
tenant's cap consumption on a memory-pressure sweep is never a valid trade-off
(ADR-0069 decision 2). That map therefore still grows with tenant count, a
documented gap with a named follow-up, not an unsafe eviction.

## Modes

`mode=strict`: ack after step 3 for every flush the request's
points landed in (a request spanning shards awaits all of them; the receipt
carries max token per shard).
`mode=buffered`: ack at enqueue, no commit token. A crash can lose the
acknowledged rows until their flush, at the default flush settings (`--max-flush-delay` 2 s<!-- pin: server:--max-flush-delay -->,
`--max-flush-delay-idle` 40 s<!-- pin: server:--max-flush-delay-idle -->,
`--min-flush-bytes` 256 KiB<!-- pin: server:--min-flush-bytes -->)
about 2 s plus the flush for a buffer with at least 256 KiB of estimated object bytes,
and about 40 s plus the flush for a smaller one. With
`--idle-flush-byte-floor` set, a buffer below that floor can wait up to 1 h
before its flush opens. Acknowledged rows can also be lost without a crash,
when a flush cannot complete within its time budget (the abandonment cases in
docs/consistency-model.md, buffered mode). While flushes stall, a crash can lose
more: [What a crash loses in buffered mode](consistency-model.md#what-a-crash-loses-in-buffered-mode).

`resolve_write_mode` (services/ravel-server/src/ingest_mode.rs) is the one
place an OTLP or OTAP request's mode is decided (ADR-5361). The handlers and
both admission layers call it, so the pending strict-ack permit taken at the
request head and the handler's write agree. Honored for any tenant; Remote
Write ignores the header and `--default-ingest-mode` and stays strict.
`--required-ingest-mode strict` (`RAVEL_REQUIRED_INGEST_MODE`, default `none`;
ADR-5479 decision 3<!-- pin-allow: not a default of this system: the number is a decision of an ADR -->) makes every OTLP and OTAP request strict. The
requirement reaches `resolve_write_mode` inside the process default, as
`DefaultIngestMode::RequiredStrictOverBuffered` or `RequiredStrictOverStrict`,
so a caller that passes the default passes the requirement too.

Strict mode has two flush policies (ADR-2793). Both ack on the same
contract; they differ only in when the flush a strict write waits on opens.

- `aged` (`WriteMode::Strict`): the flush opens on the `max_flush_delay` age
  tick or the size trigger.
- `arrival` (`WriteMode::StrictArrival`): each shard the write lands on
  opens the tenant's flush inside the write handler when the tenant has no
  flush in flight on that shard. Otherwise it marks the buffer pending,
  counts `ravel_ingest_arrival_coalesced_total`, and opens the flush when
  the in-flight one is reaped, so later strict-arrival writes coalesce into
  it. The age tick stays as the fallback. Flushes it opens count on
  `ravel_ingest_flushes_by_arrival_total`.

`--strict-flush-policy aged|arrival` (default `aged`) sets the process
default policy, and `--default-ingest-mode buffered|strict` (default
`buffered`, `RAVEL_DEFAULT_INGEST_MODE`) the mode of a request that names
none. On OTLP HTTP and OTLP gRPC the `x-ravel-ingest-mode` header (HTTP
header or gRPC metadata) selects per request; on OTAP it and the
idempotency key are read once from the stream-open metadata and apply to
every batch on that stream. While no mode is required:

| header value | mode |
|---|---|
| `buffered` | buffered |
| `strict-arrival` | strict, `arrival` policy |
| `strict-aged` | strict, `aged` policy |
| `strict`, or any other value, including one that is not valid text | strict, process default policy |
| absent, with a non-empty `x-ravel-idempotency-key` | strict, process default policy |
| absent, no key, `--default-ingest-mode buffered` (the default) | buffered |
| absent, no key, `--default-ingest-mode strict` | strict, process default policy |

Under `--required-ingest-mode strict` the two rows that say buffered, the
`buffered` header and the buffered default, become strict under the process
default policy, and those requests count on
`ravel_ingest_acknowledgements_total` with `source="required"`. The other rows
are unchanged, the strict default's included: its requests keep
`source="default"`.

Prometheus Remote Write reads no header and always uses the process
default.

An acknowledged OTLP write names the mode it got in the
`x-ravel-effective-ingest-mode` response header or gRPC metadata,
`buffered` or `strict`, and an OTAP stream names it once in its response
metadata when the stream opens (docs/consistency-model.md).

The arrival policy issues at most one flush per flush duration per (shard,
tenant), about 60-70 ms on S3, so at most about 16 flushes per second
against one per 2 s under `aged`: up to 20x the PUTs for a tenant sending
ten strict requests per second on one shard, 32x at saturation.

## Pending strict-ack budget (ADR-2793 decision 4)

`PendingAckBudget` bounds how many strict-mode writes may hold a pending-ack
permit at once (0 = unlimited). Each router takes an
`Arc<PendingAckBudget>` at construction; the bound is process-wide across
all three pipelines only when every router is built from one shared `Arc`.
ravel-server builds exactly one, sized by `--max-pending-strict-acks`
(`RAVEL_MAX_PENDING_STRICT_ACKS`, default 8,192<!-- pin: server:--max-pending-strict-acks -->), and hands it to the
metrics, logs and traces routers; a value above the tokio semaphore maximum
is refused at startup rather than clamped.

On OTLP/HTTP, Remote Write and the unary OTLP gRPC services, ravel-server's
admission layer takes the permit from that same budget at the request head,
after the in-flight permit and the credential check, before the body is read,
and only for a request the surface writes strictly (every Remote Write is).
The refusal there is a head shed like the in-flight request ceiling above,
answered after the in-flight permit is returned. The permit travels to the
handler in a clonable `PendingAckHandle`, of which the layer keeps a clone
until the request ends, so a permit no handler took goes back then. The
handler takes it out and passes it to the router's `submit_admitted` (one per
router), which uses it and takes no second one. A gRPC service method called
with no layer in front of it decides the same way before it normalizes
anything.

A strict `submit` from any other caller (`ravel-cli load`, OTAP batches,
tests), or `submit_admitted` given no permit, takes the permit before it
charges the byte budget and before it sends to any shard, so a refusal there
holds no byte charge and touches no shard; for OTAP it is a refusal after
decode. ravel-server answers either refusal with HTTP 429, `Retry-After: 1`
and the body "process pending strict-acknowledgement limit reached" on
OTLP/HTTP and Remote Write, and `RESOURCE_EXHAUSTED` on OTLP gRPC and as an
OTAP batch status, counted by `ravel_ingest_pending_ack_shed_total`. Once
submitted, the permit is released when the returned `Submitted`'s `acks()`
resolves, when its deadline elapses after `acks()` is first polled, or when
the `Submitted` is dropped. A `Submitted` that is never polled holds its
permit until it is dropped. ravel-server returns the request's in-flight
ingest permit between `submit` and `acks()`, so this budget, not
`--max-inflight-ingest-requests`, is what bounds the number of strict requests
waiting for their ack.

## Sizing defaults (config, all overridable)

| knob | default |
|---|---|
| shard_count | 4 <!-- pin: server:--shards --> (dev), scale with cores |
| channel depth | 256 msgs <!-- pin: const:ingest.channel_depth --> |
| target_bytes (object bytes, not buffered memory) | 8 MiB <!-- pin: const:ingest.target_bytes --> |
| per-buffer memory backstop (buffered memory, not object bytes) | `max(target_bytes, min(64 MiB, max ingest buffer bytes / 8))`, so 64 MiB at these defaults <!-- pin-allow: derived: max(target_bytes, min(64 MiB, max ingest buffer bytes / 8)) --> |
| max_flush_delay | 2 s <!-- pin: server:--max-flush-delay --> (`--max-flush-delay`) |
| max_flush_delay_idle | 40 s <!-- pin: server:--max-flush-delay-idle --> (`--max-flush-delay-idle`) |
| strict flush policy (process default, all strict surfaces) | `aged` <!-- pin: server:--strict-flush-policy --> (`--strict-flush-policy`, `RAVEL_STRICT_FLUSH_POLICY`; `arrival` opens a strict write's flush on arrival) |
| default ingest mode (OTLP and OTAP request with no mode header and no idempotency key) | `buffered` <!-- pin: server:--default-ingest-mode --> (`--default-ingest-mode`, `RAVEL_DEFAULT_INGEST_MODE`; `strict` for no acknowledged loss in a crash or a storage outage; Remote Write ignores it) |
| required ingest mode (every OTLP and OTAP request) | `none` <!-- pin: server:--required-ingest-mode --> (`--required-ingest-mode`, `RAVEL_REQUIRED_INGEST_MODE`; `strict` overrides the default ingest mode and a `buffered` header; Remote Write ignores it) |
| min_flush_bytes (object bytes, not buffered memory) | 256 KiB <!-- pin: server:--min-flush-bytes --> (`--min-flush-bytes`) |
| idle_flush_byte_floor (object bytes, all three pipelines) | 0 bytes <!-- pin: server:--idle-flush-byte-floor --> = disabled (`--idle-flush-byte-floor`, must be below `min_flush_bytes`; a non-zero floor makes a buffer under it wait `max_flush_lifetime` less one effective flush tick and widens the buffered-mode loss window to match) |
| put retries (each of the data and commit PUT) | no count limit (`put_retry_max_attempts` = 4,294,967,295<!-- pin: const:ingest.put_retry_max_attempts -->, `u32::MAX`; `--flush-put-retry-max-attempts`, `RAVEL_FLUSH_PUT_RETRY_MAX_ATTEMPTS`, sets one on `ravel-server`; `ravel-cli load` always sets 4), until the flush's deadline; jittered backoff whose ceiling grows from 100 ms to 2 s |
| max in-flight ingest requests (process-wide) | 1024 <!-- pin: server:--max-inflight-ingest-requests --> (`--max-inflight-ingest-requests`, 0 = unlimited) |
| max pending strict acks (process-wide, one budget shared by the three routers) | 8,192 <!-- pin: server:--max-pending-strict-acks --> (`--max-pending-strict-acks`, `RAVEL_MAX_PENDING_STRICT_ACKS`: the in-flight ingest ceiling times eight, 0 = unlimited, refused above the tokio semaphore maximum) |
| max ingest buffer bytes (process-wide, all signals) | 512 MiB <!-- pin: server:--max-ingest-buffer-bytes --> (`--max-ingest-buffer-bytes`, 0 = unlimited) |
| max_inflight_flushes (per shard, all three pipelines) | 8 <!-- pin: server:--max-inflight-flushes --> on `ravel-server`, 4 <!-- pin: cli:load:--max-inflight-flushes --> on `ravel-cli load` (`--max-inflight-flushes`, rejects 0; on `ravel-server`, `--max-inflight-flushes-logs`, `RAVEL_MAX_INFLIGHT_FLUSHES_LOGS`, sets the logs pipeline alone) |
| max_inflight_flushes_per_tenant (per shard and tenant, all three pipelines) | `max(1, N - 1)` of each pipeline's N on `ravel-server`, so 7 (`--max-inflight-flushes-per-tenant`, rejects 0 and values above the smallest permit count of the three pipelines); N on `ravel-cli load` <!-- pin-allow: derived: max(1, --max-inflight-flushes - 1) --> |
| max_queued_flushes (per shard, all three pipelines) | 8 <!-- pin: server:--max-queued-flushes --> (`--max-queued-flushes`, `RAVEL_MAX_QUEUED_FLUSHES`, rejects 0; a `max_inflight_flushes` above it raises that pipeline's effective cap to match, with a warning; floored at 1 in `IngestConfig`; a buffer over its memory backstop spawns past the cap) |
| adaptive_flush_delay (metrics pipeline only) | off (`--adaptive-flush-delay`) <!-- pin-allow: no manifest key: server:--adaptive-flush-delay is a switch, which has no manifest row --> |
| idle-tenant state TTL (process-wide) | 1 h <!-- pin: server:--idle-tenant-state-ttl --> (`--idle-tenant-state-ttl`, 0 = disabled) |

## CPU cost of the write path (measured)

A CPU flamegraph of the write path, from `ravel-bench`'s `ingest_bench` bin
built `--release --features profiling`. A `pprof` sampler at 997 Hz brackets
only the measured region (fixture generation and report assembly excluded).
While a profile is active the harness disables its own visibility poller,
per-batch catalog resolves, and depth sampler, so samples attribute to the
ingest path and not the benchmark measuring itself; such a run reports no
visibility-lag figures and in-flight depth `n=0`.

- Host: aarch64, 4 cores, ~8 GiB RAM, single-board class. Build profile:
  `release`. The ranking below is bounded to this host: its memory bandwidth
  is far below a server-class machine's, and the dominant cost here is memory
  movement, so the shares are the ones most likely to shift on other
  hardware. Re-measure before sizing or optimising against a different host.
- Workload: `--store memory --shards 4 --target-series 2000
  --points-per-sec 4000000 --duration-secs 1 --batch-size 5000
  --ack-timeout-secs 120`; 4,000,000 points, all accepted, no errors.
- Sampler collected 648 on-CPU samples.

What this profile supports and what it does not:

- It is a composition of on-CPU time, not of wall time. `pprof` uses
  `ITIMER_PROF`, which samples only running threads, so parked tokio workers
  never appear. 0% of the profile is idle/park frames by construction, and
  the write path spends most of its wall time off-CPU awaiting flushes,
  where this profile is blind.
- At 648 samples the 95% binomial interval on a 50%-of-samples group is
  about +/-4%, so only the broad grouping below is supportable, not
  per-function figures to better than a few percent. Across three
  independent runs (251, 648, 932 on-CPU samples) the two dominant costs,
  memory movement and the series-id hash map, are stable in rank; the finer
  splits below them shift with sample count and label cardinality.

Essentially all on-CPU time is the ingest write path: 99.4% of samples fall
in `ravel_ingest`/`ravel_segment`/`ravel_codec`/`ravel_commit` frames, the
remaining 0.6% in tokio worker scheduling. Grouped by self time:

| group | share of on-CPU samples |
|---|---|
| point/buffer memory traffic (moves, copies, `Vec<u8>`/`Vec<i64>` growth including segment byte-buffer construction, `String` drops) | ~56% |
| router per-point conversion loop (`IngestRouter::write_points`) | ~16% |
| series-id hash map (`hashbrown` probe + SipHash) | ~15% |
| CRC32C checksum on the object-store PUT | ~6% |
| segment codec encode (`encode_i64`, varint) | ~5% |
| sample sort + tokio scheduling | ~2% |

The dominant cost is memory movement, not compression, hashing, or I/O:
building `IngestPoint`s, growing the per-shard byte buffers, and dropping
label `String`s. Byte-slice label comparison during series accumulation is
also visible and grows with shared-label cardinality. The only object-store
work is the CRC32C over the in-memory PUT; a real S3 backend adds network
I/O this in-memory profile omits.

## CPU cost of the columnar load path vs the row path (measured)

ADR-0109 replaced the bulk loader's per-row write path
(`LogIngestRouter::write`, which pivots each row into columns inside the RLOG
writer) with a columnar fast path (`LogIngestRouter::write_columnar`, which
stages contiguous per-column arrays and skips the `write_block` gather and the
per-attribute `column_of` probe). Decision 8 of that ADR *argued from a
microbench ratio* that removing the pivot addresses roughly 78 points of load
CPU; no end-to-end number had ever been measured. This is the first one
(`ravel-bench`'s `columnar_load_compare` bin).

- Host: x86_64, AMD EPYC-Rome, 8 logical cores, ~15 GiB RAM. Build profile:
  `release`.
- Workload: a synthetic ClickBench-shaped Parquet sample (integer-heavy with a
  string minority, values derived from row/column indices) decoded once and
  loaded through both paths on a fresh in-process router and `MemoryStore`
  each. `--shards 1` (whole corpus on one shard, so the differential is the
  write-path pivot alone and not shard fan-out), `--batch-rows 10000`
  (one RLOG object per batch, Strict acks).
- CPU is process user+system time from `/proc/self/stat` across the write loop
  only; the Parquet decode and the columnar-batch build both happen before the
  timed region, exactly as the shipping loader builds its columnar batch in the
  decode task off the flush critical path.

Measured, at two column widths (three runs each at 100 columns, two at 300):

| corpus | rows | row-path write CPU | columnar-path write CPU | pivot share of row write CPU |
|---|---|---|---|---|
| 100 attribute columns (ClickBench width) | 50,000 | ~7.0-7.5 s | ~7.3-7.5 s | **-4% to +1% (no measurable reduction)** |
| 300 attribute columns (exaggerated width) | 20,000 | ~13.7-14.0 s | ~11.8-12.1 s | ~14-16% |

At the ClickBench-representative ~100-column shape the columnar path is within
run-to-run noise of the row path (if anything marginally slower); a reduction
only becomes visible (~15%) at 300 columns, three times wider than ClickBench's
~105. The saving scales super-linearly with column count, consistent with the
removed cost being the quadratic gather, but that quadratic term is not yet a
large share of the full object build at ClickBench width: the columnar path
still pays the per-row merged-view/`attrs_raw` derivation `build_object_columnar`
retains, plus block framing, compression, indexing, and the object PUT, none of
which the pivot removal touches.

What this measurement supports and what it does not:

- **It is a local differential on a bounded synthetic sample, not the
  ClickBench reference figure.** The reference-box run (c6a.4xlarge, full
  `hits.parquet`, S3) is deliberately out of scope. Nothing here should be read
  as the reference result.
- **It measures the columnar path WITHOUT ADR-0109 decision 3
  contributing.** The
  columnar batch is built through `ColumnarLogBatch::from_records`, which
  attaches no dictionaries, so the dictionary-preserving column and
  dictionary-aware bloom path never engages -- exactly as it fails to engage on
  ClickBench-shaped plain-`BYTE_ARRAY` Parquet (arrow-rs fuses the
  column's dictionary away on decode). Decision 8's arithmetic counted those
  savings; this number does not include them.
- **The store is in-memory.** S3 latency, multi-shard fan-out scaling, and real
  PUT round trips are invisible to this harness; the CRC32C over the in-memory
  PUT is the only object-store work timed. The differential also excludes the
  Parquet decode (shared by both paths), so it reports the pivot's share of the
  *write* CPU, not of end-to-end load CPU, which is lower again.
- The isolated microbench decision 8 rests on is
  `crates/ravel-logseg/benches/wide_gather.rs`: on this host (`--quick`) the
  gather is ~23% of `write_block` at 10 columns and ~99% of it at 105
  (gather 413 ms vs `write_block` 419 ms). The gather dominating the isolated
  block encode does **not** translate into a proportional end-to-end write-path
  saving at that width, which is the gap this measurement exposes.

### Bulk-load write concurrency (ADR-0807)

The CPU numbers above measure one write path against another; they do not
measure how much of the object-storage round trip is hidden behind other work.
Two nested concurrency windows bound the bulk write path:
`--pipeline-depth` (batches the loader keeps outstanding) and
`max_inflight_flushes` (flushes per shard, the per-shard semaphore above). The
concurrent-write ceiling is
`shards * min(pipeline_depth, max_inflight_flushes, max_queued_flushes)`,
reached only when a batch
routes rows to every configured shard; with narrower fan-out the active shard
count replaces `shards` and the real ceiling is lower. The third term is the
queued-flush cap (the ADR-1642 amendment): a shard stops spawning flush tasks
at that count, so permits above it are unreachable. The loader takes the
`IngestConfig` default of 8<!-- pin: const:load.max_queued_flushes -->, above `--max-inflight-flushes`'s default of 4<!-- pin: cli:load:--max-inflight-flushes -->,
so it does not bind there (`--pipeline-depth` is derived from the object
geometry when unset, so the per-shard window is the one that
binds at the defaults); `ravel-server` raises a router's effective queue cap
to match a larger permit count (`--max-inflight-flushes`,
`--max-inflight-flushes-logs`), with a warning naming both numbers, rather than
let the difference read as backpressure.

Because that term is a `min`, neither window alone changes anything, which is
measured rather than argued: on a 16-batch single-shard fixture with a 40ms
injected data-object PUT, depth 1 / flushes 1 took 673.9 ms, depth 4
/ flushes 1 took 671.9 ms, depth 1 / flushes 4 took 673.3 ms, and depth 4 /
flushes 4 took 169.3 ms. At depth 1 the loader never asks a shard for a second
concurrent flush, so `flush_permit_wait_ns` is exactly 0 and the per-shard window
is not the thing the load is waiting on.

ADR-0807 audits every write-path bound and exposes `--max-inflight-flushes` on
the loader; its amendment moves both loader defaults to 4<!-- pin: cli:load:--max-inflight-flushes -->, having
first closed the durable-token report gap that made the speed-up opt-in (the
loader now resolves every outstanding write on a failure instead of abandoning
it, so the report equals what landed at any depth). `ravel-server`'s own default
moved from 1 <!-- pin-allow: historical: an earlier ravel-server default --> to 4 later, for tenant isolation rather than throughput (ADR-2708
D3), and the flush slots amendment of that ADR makes it 8<!-- pin: server:--max-inflight-flushes -->. Every published ClickBench load figure predates both changes and
needs re-measuring.

### Bulk-load decode workers

A logs load's decode stage has two parts: collecting each batch's rows from
the `--read-cursors` cursors, and building those rows into a columnar batch
(`build_columnar_batch`). Collection stays on one thread, which reads the
cursors and deals every batch's rows in the same order as before. The builds
run on `--decode-workers` threads (W), and the built batches are handed to the
shard writers strictly in the order they were dealt, so the batch sequence the
writers see is the same at any W. A rejected row ends the sequence at the same
point too: every batch dealt before it is handed on, and nothing after it.

The objects written are the same at any W only when no flush depends on
timing: with a per-batch `--target-bytes`, or with an explicit
`--pipeline-depth`, a `--load-memory-bytes` the load never fills, and no shard
buffer older than `--max-flush-delay`. Otherwise object boundaries depend on
timing, independent of W. The stall flusher, on whenever the target is above
per-batch, flushes the shard buffers when two wall-clock samples find the
decoder waiting on a full budget, so where it fires can differ between two
runs at the same W. And a derived budget is host memory less the floor, which
grows with W (below), so a larger W can also lower the memory-derived pipeline
depth.

`1` builds on the decode thread itself, the pipeline before this flag. Unset,
W is one worker per four available cores, at least 1
(`available_parallelism / 4`), so a four-core host keeps one worker. The ratio
is derived from the measured CPU share of a load, `build_columnar_batch` at
17.7% against 70.5% for flush encode, about one core of build per four of
encode, and is a starting point rather than a tuned value. When the budget is
derived from host memory, the unset default is then capped: it is lowered to
the largest W whose floor leaves the budget room for one batch, estimated
before any batch is built as the Parquet footer's uncompressed bytes per row
times `--batch-rows` (or the file's row count, when smaller), and to 1 when no
W does. An explicit W is not lowered.
`0` is rejected on every signal. Metrics and spans loads have no build stage
to spread; they ignore any other value and warn when it is set.

Every batch being built, or built and not yet handed on, carries a charge on
`--load-memory-bytes`, on every path. Rows collected for a batch whose build
has not started (waiting for room, or queued to be rebuilt) are not charged:
they are views into the cursors' decoded Arrow, which the per-cursor floor
bounds (below). A rejected row or a failed build leaves no batch, so its
charge is refunded as soon as its outcome arrives. A batch's estimated size is
charged before its build starts, at the bytes per row of the last batch handed
on; the first batch builds alone, since nothing has measured a batch yet. At
most W batches are dealt and not yet
handed on at once, and fewer when the budget holds fewer estimated batches.
The batch next in line waits for its charge; a later batch is built only if
its charge fits now. When a batch is handed on, its charge is resized to its
built size, and no charge is refunded while its batch exists. If the oldest
batch outgrew its estimate and its built size cannot fit beside the later
batches' estimates, the later batches' built outputs are dropped, their
charges refunded, and they are rebuilt from their rows after it, so the
oldest batch waits only on batches already handed on and is admitted alone
when it is larger than the budget.

A batch's rows are views into its cursors' decoded Arrow, so a batch keeps up
to K cursor buffers alive until it is handed on (past its build, so that it
can be rebuilt). The memory floor counts them per worker:
`128 MiB + W * K * 32 MiB + F * 72 MiB`, where K is the cursor count and F
the concurrent flushes. Built batches are charged to the budget, so the
load's high-water mark is the floor plus the budget, plus however far
batches not yet handed on exceed their estimates; a batch larger than the
budget is admitted alone.

The load summary prints `decode_wait` and `write_wait` once each, in seconds,
and the report JSON carries them as `decode_wait_ms` and `write_wait_ms`
(logs loads only). `decode_wait` is the time the submit loop waited for the
decode stage's next batch; `write_wait` is the time it spent blocked resolving
an in-flight write. No wall-time effect is claimed here: the build runs on W
workers, and the ClickBench load benchmark measures what that buys on a real
corpus.

## Recognising a storage fault from ingest

A buffered write is acknowledged before it is stored, so its sender sees a
storage fault only when the server starts to refuse writes. Read these five on
the server, in this order:

| Look at | Healthy | In a storage fault |
|---|---|---|
| 1. `ravel_ingest_unwritten_oldest_seconds`, by `signal` | At most the delay that opens the flush, plus one flush: about 2 s for a busy tenant, about 40 s for a small buffer, and up to about an hour with `--idle-flush-byte-floor` set | Rises by 1 s each second, past that delay |
| 2. `ravel_ingest_shard_open_flushes`, by `signal` and `shard`, beside `ravel_ingest_flush_permits` | Goes up and down as flushes end. A busy shard can reach the permits | Stays near the permits or above them: on every shard when the whole store is slow, on one shard when only its flushes hang |
| 3. `rate(ravel_ingest_flush_trigger_deferred_total[1m])`, together with the store's latency, `ravel_store_latency_seconds{op="put"}` | The latency is as usual. The rate is 0 or steady: a busy server defers some triggers | Both rise. When only the rate rises and flushes still end, the PUTs are not the cause: compare the input with the permits |
| 4. `ravel_store_attempt_seconds{op="put"}`, by `sent` | Nearly all of it under `sent="first"`, in the buckets that are usual for this store | `first` moves to the high buckets, and the count under `retry` rises |
| 5. `ravel_ingest_buffer_bytes_peak_1m` against `ravel_ingest_buffer_bytes_limit` | Well below the limit | Climbs to the limit. Then the server refuses writes, and `ravel_ingest_buffer_shed_total` rises |

Four limits of these readings:

- The server can refuse writes before the buffer is full. The hold at the
  request head refuses a request when the backlog of flushes outlasts
  `--ingest-hold-max-wait`, and counts it on
  `ravel_ingest_head_hold_total{outcome="refused"}`.
- A request or a call is in a store histogram only after it ends. While every
  PUT hangs, the first two rows show it, and the histograms of the third and
  the fourth do not yet.
- Both store histograms cover every PUT of the process and not only ingest. In
  `--mode all` those of compaction are in them too.
- The peak includes rows that are stored already
  ([What a crash loses in buffered mode](consistency-model.md#what-a-crash-loses-in-buffered-mode)).

To find the one shard of the second row, see
[Find a stalled shard](guides/observability.md#find-a-stalled-shard).

### The store calls of a flush

The two PUTs of a flush, the data object and the commit record, have the most
detail. `ravel_ingest_flush_store_requests_total` counts their requests by `put`,
`data` or `commit`. The log line `flush upload slow` names the flush and the PUT
of each call that was open for 1 s or more
([fields](guides/observability.md#flush-log-lines)). A flush can make two more
kinds of store call, and neither of those two shows them:

- **The read of the tenant's config, on logs only.** When the cached indexed
  fields are missing or too old, the flush reads the tenant's config with one GET
  before the encode. The time is in the `resolve` phase of
  `ravel_ingest_flush_phase_seconds`.
- **The bucket fence, on every signal.** It runs only when the flush writes a
  format version above the baseline of its family, and the cached provisioning
  record does not carry the compat epoch yet. The flush then reads that record,
  and replaces it when the stored one does not carry the epoch either. This comes
  after the encode and before the data PUT. On logs the time is in the `total`
  phase and in no other.

So a long `total` with every named phase as usual points at the fence. One more
wait reads the same and is not a store call: a flush that gets its permit while
the view of `sys/compat` is stale waits until a read of that record succeeds or
its deadline is near.

`ravel_ingest_flush_phase_seconds` exists for logs only. For both calls on all
three signals, read `ravel_store_attempt_seconds` by `op`. It times every
request: the two reads are under `get`, and the replacement of the provisioning
record is under `put`. It does not say which call sent a request.

## Metrics (self-observability)

`IngestMetrics` (crates/ravel-ingest/src/metrics.rs) exposes process-global
`u64` counters through `IngestMetricsSnapshot`. They carry no per-shard and no
per-tenant dimension: one `IngestMetrics` is built by the router and shared by
every shard actor via `Arc`, so each value is the sum across all shards and all
tenants of the process.

Counters recorded today:

- `flushes_by_size`, `flushes_by_age`, `flushes_by_age_adaptive`,
  `flushes_by_age_floor`, `flushes_by_arrival`, `flushes_manual`: flush count
  by trigger.
  `flushes_by_age_adaptive` is the
  subset of age-triggered flushes where `adaptive_flush_delay` actually
  stretched the threshold past `max_flush_delay`; it is zero unless that knob
  is enabled, and is disjoint from `flushes_by_age` (a flush counts in exactly
  one of the two). `flushes_by_age_floor` is the age-triggered subset that
  waited for the sub-floor hold instead of `max_flush_delay_idle`, disjoint
  from the other two the same way, and zero unless `idle_flush_byte_floor` is
  set. `flushes_by_arrival` counts flushes a strict-arrival write opened, in
  its handler or on the reap after an in-flight flush ("Shard actor" above);
  it is never folded into `flushes_by_age`, and an arrival-pending buffer the
  age tick reaches first counts as an age flush. The log pipeline's per-shard
  trigger mix carries it as its own `arrival` entry. `flushes_manual` covers
  explicit `FlushNow`, the `Shutdown`
  drain, and the channel-close drop-path drain. These are **attempt-time**:
  incremented when a flush is opened, before the segment build or any PUT, so
  a later-abandoned flush is counted here as well as in an `abandoned_*`
  counter. Successful flushes = the six trigger counters minus the five
  `abandoned_*` counters, minus `flush_gate_faults`.
- `data_puts`: data objects put and their body bytes, a pair for each of the
  same six triggers (ADR-5559 decision 3). The trigger travels in the pinned
  flush from its open to its data PUT, and the pair moves once per object, when
  the PUT returns success after any retries. A retry that finds the object
  already stored by an earlier attempt is a success too. A flush abandoned
  before its data PUT, or whose data PUT failed, is in the `flushes_*` counters
  and not here; one abandoned at its commit record is in both. The bytes are
  the object's size once, not wire bytes, and leave out the commit record. The
  adaptive pair stays zero on the log and span pipelines, which do not raise
  that trigger. Exported as `ravel_ingest_data_puts_by_size_total` and
  `ravel_ingest_data_put_bytes_by_size_total`, and the same two names for each
  other trigger, by `{mode, signal}`.
- `flush_store_requests`: HTTP requests sent inside a flush's two store calls,
  one count for the PUT of the data object and one for the publish of the commit
  record (ADR-5567, task 1b). Each attempt of ingest's own retry loop runs its
  store call under a request tally of its own, and the tally is added when the
  race of that call against the flush deadline ends, so a call that failed or
  was cut off is counted too. The store client's retries inside a call are in
  it, and so is the read of the stored record after an `AlreadyExists` on the
  commit PUT. On S3 and Azure a create that settles a conflict with a HEAD
  counts that HEAD too, under either put, so a second request is not always a
  retry. The activation check before an attempt and the backoff after it
  are outside the tally. A store that sends no HTTP request leaves both counts
  at 0. Exported as `ravel_ingest_flush_store_requests_total` by
  `{mode, signal, put}`, with `put` `data` or `commit`. The flush writes the
  same tallies to two log lines: INFO `flush upload slow`, for one call that
  was open 1 s or more, and DEBUG `flush committed`, for a flush whose commit
  record is published
  ([fields](guides/observability.md#flush-log-lines)).
- `flush_gate_faults`: flush whose encode the ADR-1702 write gate returned no
  result for: the job, or one of a log flush's page jobs, panicked, or the
  runtime cancelled it while shutting down. Nothing is stored and the buffered rows are dropped. Such a flush is
  a server fault rather than bad input, so it counts here and in no
  `abandoned_*` counter; it is logged at ERROR and its strict waiters get the
  retryable `ShardUnavailable` (503), the answer an encode panic gave when it
  took the shard actor down. The actor survives, so `shard_deaths` does not
  move either. Exported as `ravel_ingest_flush_gate_faults_total` by
  `{mode, signal}`; an increase on a process that is not shutting down is a
  server defect to investigate.
- `body_json_parse_failures_total` (log pipeline only): records whose body
  starts like a JSON object and is not one, in flushes that extract declared
  body paths ("Declared body paths" above). Exported as
  `ravel_ingest_body_json_parse_failures_total` by `{mode, signal}`.
- `acked_rows`: rows acknowledged in buffered mode, on the metrics, log and
  span snapshots alike. `lost_by_cause` counts those dropped before their
  commit was confirmed, by one of eleven causes, and `unwritten` is the number
  neither stored nor counted as lost. Both count rows, where the `abandoned_*`
  counters count flushes of either mode. Exported as
  `ravel_ingest_acknowledged_rows_lost_total` by `{mode, signal, cause}` and
  `ravel_ingest_acknowledged_rows_unwritten` by `{mode, signal}` (ADR-5479
  decision 5). The age of the oldest row a shard holds, of a buffered or a
  strict write, is not in the snapshot: each router computes it on request
  (`unwritten_oldest_age_ns()`) from its clock and the arrival each shard actor
  publishes. Exported as `ravel_ingest_unwritten_oldest_seconds` by
  `{mode, signal}` (ADR-5567).
- `arrival_coalesced`: strict-arrival writes that merged while their tenant
  already had a flush in flight on the shard, so they marked the buffer
  arrival-pending instead of opening a flush. Reported on the metrics, log,
  and span snapshots alike.
- `abandoned_retry_exhausted`: flush abandoned because its deadline passed while
  its own store calls were running or being retried, the store refused a PUT
  with a non-retryable error, or a configured `put_retry_max_attempts` count
  (`--flush-put-retry-max-attempts`) ran out (`WriteError::Abandoned`).
  Object-store durability signal; retryable.
- `abandoned_queue_deadline`: flush abandoned because its flush-open deadline
  elapsed while it was queued for a `max_inflight_flushes` permit, before any
  store call (`WriteError::Abandoned`). Contention signal, not an
  object-store one; retryable. The abandonment deadline is re-derived from
  permit grant, so for the permit queue this fires only when a flush task is
  scheduled after its flush-open deadline already passed, never for a mere
  queue wait. It also counts a flush whose re-derived lifetime elapses before
  its encode on the ADR-1702 write gate returns, which a gate queue longer
  than `max_flush_lifetime` produces; that flush makes no store call. The
  flush deadline is what bounds a flush's wait on the write gate. The three
  request-path sites on the same gate (the OTLP-HTTP gzip inflate, the
  remote-write snappy decode, and the OTAP decode) have no such deadline:
  their wait is bounded only by the ingest concurrency limiter
  (`--max-inflight-ingest-requests`) and, for remote-write, also by the
  ingest byte budget.
- `abandoned_hour_bound`: flush abandoned at permit grant, before any store
  call, because the grant came past `end(pinned hour) + max_flush_lifetime`
  (ADR-2708 D3). It is not re-pinned. A buffered flush queued behind a stall
  longer than its hour's bound lands here instead of publishing into an hour
  the catalog has sealed, and drops rows that were already acknowledged.
  Exported as `ravel_ingest_abandoned_hour_bound_total` by `{mode, signal}`.
- `abandoned_input_rejected`: flush abandoned because the input could not be
  built into a durable object (`WriteError::SegmentBuild`). Client signal; not
  retryable. The split keeps a store problem, permit contention, an
  hour-bound abandon, and a bad-input problem distinguishable by counter
  alone.
- `put_retries`: retried PUT attempts across the data-object and commit-record
  paths (first attempt of each excluded).
- `buffered_bytes_total`, `buffered_points_total`: cumulative volume admitted
  into shard buffers at enqueue time.
- `acks_ok`, `acks_err`: strict-mode waiters acked (**success-time**, at the
  flush's terminal outcome). Zero for buffered-mode and for flushes with no
  strict waiter, so this is an ack-outcome counter, not a flush-outcome one.
- `series_id_collisions`: batches rejected fail-loud on an ADR-0005 series-id
  collision or on a value-kind mismatch (ADR-0716 decision 5).
- `delta_timestamp_collisions`: delta points whose (series, timestamp) already
  held a different value in the same shard buffer or earlier in the same batch
  (ADR-5698 decision 5). For each timestamp of a delta series it adds the number
  of distinct values less one, comparing floats by bit pattern and histograms by
  their whole content, so an identical retry adds nothing. The flush task counts
  it, for delta series only, and adds it once the flush commits: a flush that is
  abandoned adds nothing. A collision across two flushes is not seen. Exported
  as `ravel_ingest_delta_timestamp_collisions_total` by `{mode, signal}`, for
  metrics only.
- `shard_deaths`: shard-actor deaths observed by the router. What a death means
  differs by signal. The metrics router respawns, so `IngestMetrics` counts
  every death including each respawned incarnation and the figure can exceed
  `shard_count`; a low steady rate there is transient recovery. The log and
  span routers never respawn, so on `LogIngestMetrics` and `SpanIngestMetrics`
  a death is already a condemnation: it is counted once per shard of each live
  shard-actor set, never more, and `shards_condemned` below moves on the same
  death (see the Log and Span pipeline sections).
- `shards_condemned`: shards condemned and no longer accepting writes, counted
  at most once per shard of each live shard-actor set (one set per distinct
  active `shard_count`) and bounded by the sum of those sets' shard counts, not
  `shard_count`: under resharding each set's handle for a shard index can
  condemn independently. On the
  metrics pipeline a shard is condemned only after it exhausts its respawn
  budget within one decay window; `LogIngestMetrics` and `SpanIngestMetrics`
  carry the same counter but their routers never respawn, so the first
  shard-actor death condemns (see the Log and Span pipeline sections).
  Nonzero turns the router's `ready()` false and, through
  `services/ravel-server`, `/readyz` to 503, and nothing recovers it in
  process.
- `in_flight_flushes_total`: gauge, sum across shards of flush tasks spawned
  but not yet acked (ADR-0067 decision 2 consequence of pipelining). It counts
  a flush from the moment its buffer leaves the actor, so a task still waiting
  for its `max_inflight_flushes` permit is included: it holds a flush window
  and an ADR-0069 byte charge exactly as an executing flush does. A shard's
  reading can therefore exceed `max_inflight_flushes` (ADR-1642), and the
  excess over it, floored at zero, is the shard's queue of flushes waiting on
  the bound. At `max_queued_flushes` the shard refuses further size and age
  triggers (the ADR-1642 amendment), but never for a tenant with no flush in
  flight on the shard (ADR-2708 D3), so a shard's ordinary reading is bounded
  by `max_queued_flushes` plus one per tenant on the shard with nothing in
  flight. A shard's reading can sit above that while one of its tenant
  buffers is past its memory backstop or its object backstop: such a buffer
  spawns whatever the queue depth, since the backstop is the only bound on its
  resident memory (or, for the object backstop, its object size). The overshoot is one window per backstop CROSSING,
  not one per buffer currently over its backstop: an exempt spawn drains the
  buffer it fires on, so the windows accumulate as the tenant crosses again.
  Each costs a backstop's worth of buffered memory, so the overshoot tracks
  memory pressure rather than the flush cadence, and under `Bounded` the byte
  ceiling bounds it; under `Unlimited` only the length of the stall does.
  Unlike every other counter here it is per-shard underneath
  (`IngestMetrics::in_flight_flushes_by_shard`) before being summed into this
  flat total; a shard with no flush in flight contributes 0.
- `pending_strict_acks`: gauge, `PendingAckBudget::held()` -- strict-mode
  writes currently holding a pending-ack permit, from the request head where
  ravel-server's admission layer took it (from `submit` otherwise) to the
  ack.
- `pending_ack_shed`: counter, `PendingAckBudget::shed_total()` -- strict
  writes refused because the pending-ack budget was already at its ceiling,
  at the request head or in `submit`. Cumulative since the budget was
  constructed.

  Both are read from the router's own budget, so only the router-level
  `IngestRouter::metrics_snapshot()` (and its `LogIngestRouter` and
  `SpanIngestRouter` counterparts) reports them; a bare
  `IngestMetrics::snapshot()` reports 0 for both. They are process-wide,
  the same figure from all three routers, only when every router is built
  from one shared `Arc<PendingAckBudget>`, which ravel-server does. Its
  `/metrics` endpoint therefore reads them once, from one router, rather than
  summing three copies of the same budget: the gauge
  `ravel_ingest_pending_strict_acks` and the counter
  `ravel_ingest_pending_ack_shed_total`, both carrying no `signal` label.

### Logs latency histograms

`LogIngestMetrics` also carries fixed-bucket latency histograms for the logs
pipeline only, read from `LogIngestMetricsSnapshot::latency`. They exist to
attribute the strict-ack latency of a logs write by phase. Each observation is
the difference of two readings of the injected `Clock`, so a test that
advances its clock pins every figure exactly. The buckets are the object
store's fixed latency bounds (`LATENCY_BUCKET_BOUNDS_MICROS`, 100 us to 5 s
plus an overflow bucket), selected by the same `latency_bucket`, so the `le`
values match `ravel_store_latency_seconds`. `services/ravel-server` renders
two histogram families labelled `{mode, signal="logs", phase}`. Every phase
series renders from zero, and no `signal="metrics"` or `signal="spans"` series
exists for either family.

`ravel_ingest_flush_phase_seconds` takes one observation per logs flush for
each phase the flush reached. In flush order:

- `permit_wait`: the flush task's wait for its tenant's flush share and the
  shard's `max_inflight_flushes` permit, the same span `flush_permit_wait_ns`
  sums.
- `resolve`: the tenant's indexed-field and storage-layout resolve, a config
  GET on a cache miss.
- `encode`: the ADR-1702 write-gate encode. The CPU-gate wait and the RLOG
  encode are one future, so they are one phase. The declared-column statistics
  fold, when the tenant declares an `I64` or `BOOL` column, runs inside it.
  `ravel_cpu_gate_wait_seconds`
  does not split it: that family pools the wait of every write-gate site (the
  metrics and span flushes, OTAP decode, request decompression), not this
  flush's alone.
- `data_put`: the data object PUT, retries included.
- `commit_build`: the commit record build and its declared-column stamps.
- `commit_publish`: the commit record publish, retries included.
- `total`: from the flush task's spawn on the actor to the task's end, after
  its ack fan-out, on every exit the task takes, an abandonment in the permit
  queue or at the hour bound included.

A step that fails still records its phase, and the phases after it record
nothing, so a phase can count fewer flushes than `total`. `total` also holds
what no phase covers: task scheduling and the bookkeeping between steps.

`ravel_ingest_strict_ack_seconds` has three phases:

- `queued`: per strict waiter, from the shard actor's arrival reading for the
  write that registered it (taken when the actor starts handling that write,
  so it includes merging the write's records) to the spawn of the flush that
  carries it. A waiter answered without a flush, such as one abandoned at the
  deferral cap or on a hand-back, records nothing.
- `request`: per strict request, from the start of the router's submit to the
  last shard ack received, or to the expiry of the ack deadline. A shard whose
  ack channel closes without an answer (as when its actor panics mid-flush) counts as answered at
  that moment, here and in `shard_skew`. It records on
  success and on error, but not when the caller drops the ack future, and not
  for a submit that itself returns an error, since that write never reaches
  the ack wait.
- `shard_skew`: per strict request that reached more than one shard and
  received every ack, from the first shard ack received to the last.
  Single-shard requests record nothing.

Read them together: `request` is roughly `queued` plus the slowest shard's
flush `total`, plus routing (the submit up to enqueue, the wait in the shard's
channel before the actor takes the write, and the ack's way back).
`shard_skew` is the cost of waiting for every shard: the time the request
spent after its first shard had already acknowledged.

### Per-shard skew

To make per-shard ingest skew measurable -- so an argument about shard-actor
throughput rests on data, not assertion -- `IngestMetrics` also carries a
per-shard dimension, read via `IngestMetrics::shard_skew_by_shard()` (and
reachable from a benchmark through `IngestRouter::metrics()`, the same handle
`in_flight_flushes_by_shard` is read through).

`LogIngestMetrics` carries the same dimension, with the same
`shard_skew_by_shard()` reader and the same three spans. The two
share one accumulator (`metrics::ShardSkew`), so a figure means the same thing on
either pipeline, which matters because `ravel-cli load` drives the logs
pipeline and not the metrics one. The span path (`span_router.rs`,
`span_shard.rs`) records all three spans too, at the same actor and off-actor
acquire sites as the metrics and log
pipelines. The span router also counts `messages_enqueued` after each
successful send into a shard channel, as the other two routers do, so
`queue_depth` is live on all three signals. It also records `flushes_queued` and `flush_trigger_deferred`, which
the queued-flush cap wires up identically on all three pipelines.

The per-shard dimension is not part of the flat `IngestMetricsSnapshot` or its
log and span counterparts, whose `Copy` shape holds no per-shard field. The
flat totals `in_flight_flushes_total`, `flush_permit_wait_ns_total`,
`flushes_queued_total`, and `flush_trigger_deferred_total` are on every
snapshot, and the process `/metrics` surface renders
`ravel_ingest_in_flight_flushes`,
`ravel_ingest_flush_permit_wait_seconds_total`,
`ravel_ingest_queued_flushes`, and
`ravel_ingest_flush_trigger_deferred_total` for every signal
(`services/ravel-server/src/metrics.rs`). Since ADR-1692 the per-shard
breakdown is also rendered directly, as the `ravel_ingest_shard_*` family
labelled `shard` (see the observability guide); `shard_skew_by_shard()` remains
the read path that family and any in-process caller both use. The renderer
zero-fills shards 0 to `shard_count - 1` of the configured default
(`IngestConfig::shard_count`, each router's `shard_count()`), not any tenant's
live shard count: a tenant resharded above the default renders its extra
shards only once they have recorded something, and the family is exactly
`7 * signals * shards` series only when no tenant's shard count differs from
the configured one. The accumulator is keyed by shard index alone, so during a
reshard, or when tenants run different shard counts, one index sums every
generation's actor at that index (`flushes_queued` below is the exception). Per
shard (`ShardSkewStats`):

- `messages_enqueued`: write messages (`Write` on every signal, plus
  `WriteColumnar` on logs) the router sent into the shard's channel, counted
  after the router's `send` succeeds.
- `messages_processed`: those write messages the shard actor pulled and
  handled.
  `FlushNow`/`Shutdown` are excluded from both counts: they are control
  messages, not ingest load.
- `queue_depth`: `messages_enqueued - messages_processed` at read time
  (saturating), the messages still in the channel.
- `on_actor_ns`, `flush_permit_wait_ns`, `off_actor_ns`: injected-`Clock`
  nanoseconds, split three ways. See "The three time spans" below; reading any
  two of them as if they were the whole split misattributes backpressure.
- `flushes_queued`: gauge, the shard's spawned-but-unreaped flush tasks as of
  the last time that set changed length, exported as
  `ravel_ingest_shard_open_flushes`. An actor overwrites it, so where several
  generations share an index it is the count of the one that wrote last. This
  is the quantity `max_queued_flushes` caps (the ADR-1642 amendment), and it is
  the per-shard version of what `in_flight_flushes_total` sums: waiting and
  executing flushes both count, since both hold a flush window. It can read
  above the cap: a tenant buffer past its memory backstop spawns whatever the
  queue depth, and no count bounds how many such windows a stall accumulates.
  See "One trigger is exempt" under "Pipelined flushes (ADR-0067)" above for
  what does bound them; a reading above the cap while `flush_trigger_deferred`
  stays flat is that exemption rather than a lost bound.
- `flush_trigger_deferred`: counter, size or age triggers the shard refused
  because it was already at `max_queued_flushes`, or because the tenant
  already held its `max_inflight_flushes_per_tenant` share of the shard's
  flushes (ADR-2708 D3), and the tenant's buffer was still under its memory
  and object backstops. A refused trigger leaves its
  rows buffered with their age clock unreset, so the next tick retries it; the
  counter rising means flush windows, not buffer space, are the binding
  constraint on this shard, and its tenants' `max_flush_delay` deadlines are
  slipping by however long the shard stays at the cap. `FlushTrigger::Manual`
  is exempt from the cap and never counted here, and so is any trigger on a
  buffer past its memory or object backstop: that one spawns instead of deferring, so
  `flushes_queued` can rise while this counter does not.

#### Which shards are covered

Every shard index the write path can route to, not only the `shard_count` the
process was configured with. The shard set is not fixed for the lifetime of the
process: `GenerationSwitch` (ADR-0052 section 2) keeps one shard-actor set per
distinct `shard_count` seen and takes the live count from the tenant's
generation history via `active_shard_count`, so a tenant that activates a larger
generation routes to indices above the configured count. The accumulators are
therefore preallocated to `MAX_SHARD_COUNT` (10 000, the ceiling
`provisioning.rs` validates every generation's `shard_count` against), so no
generation the catalog accepts can route to an index the metric drops. Sizing to
the configured count instead would omit exactly the shards a reshard adds, and
omitting shards biases this measurement toward reporting *less* skew than there
is -- the direction that would manufacture agreement with the claim the metric
exists to test.

#### What a single read does and does not guarantee

`shard_skew_by_shard()` reads seven independent atomics per shard, so under
concurrent recording it is not an instantaneous snapshot of all seven. One
direction is guaranteed and one is not:

- `messages_processed` never runs ahead of the `on_actor_ns` it belongs to: the
  actor adds the time with `Relaxed` and then bumps the count with `Release`,
  and the reader loads the count with `Acquire` before the time. A counted
  message therefore always has its time addend included, so the derived mean
  `on_actor_ns / messages_processed` can never read low because of a torn pair.
- The reverse tear is observable: a time addend whose message has not yet been
  counted, so the mean can read high by at most one in-flight message per
  concurrent actor. Both counters are cumulative, so a later read self-heals.

`queue_depth` is derived at read time from two counters updated on different
tasks and is saturating for the same reason; it can read 0 when a processed
increment is visible before its enqueue.

#### The three time spans

The split is the point of the whole measurement: without it, a figure cannot
tell an actor-thread bottleneck from a flush bottleneck, and a two-way split
cannot tell either of those from flush backpressure. Each span is bracketed on
the injected `Clock` at a distinct boundary in the metrics shard actor, and
within one flush's life the three boundaries are consecutive, so no nanosecond
of any sampled interval is charged to more than one counter.

| Counter | Starts | Stops | What it means |
|---|---|---|---|
| `on_actor_ns` | the actor pulls a `Write` off its channel | `handle_write` returns | merge-and-pin work the single-threaded actor genuinely serialises |
| `flush_permit_wait_ns` | the spawned flush task reaches the `max_inflight_flushes` acquire | that acquire grants a permit | this shard's flush backpressure: flushes are queued behind earlier flushes of the same shard |
| `off_actor_ns` | the spawned flush task enters `run_flush`, permit already held | `run_flush` returns (success or abandonment) | encode and both PUTs on every signal, plus exemplar admission on the metrics pipeline only |

Read them as: a rising `on_actor_ns` means the actor is the bottleneck; a rising
`flush_permit_wait_ns` means flushing is, and flushes are queueing behind the
bound; a rising `off_actor_ns` with a flat permit wait means flushes are slow
but not yet backed up.

Only `on_actor_ns` accrues on the actor task. The permit is acquired inside
the spawned flush task (ADR-1642), so `flush_permit_wait_ns` measures no time
the actor spent and is not subtracted from `on_actor_ns`:
`on_actor_ns` is merge-and-pin work, whole. That also makes permit wait a sum
over concurrently waiting tasks rather than a series of intervals on one task.
At one permit with three flushes queued it accrues all three waits, so like
`off_actor_ns` it can exceed wall time and it overlaps the other two spans in
wall time. That overlap is not double-counting: no sampled interval lands in two
counters, because the three brackets are still consecutive within one flush's
life (the actor's handling of the write, then that flush task's wait, then that
flush task's execution).

Folding the permit wait into `on_actor_ns` instead would invert the reading:
the actor would report busy precisely when the truth is that flushes are backed
up and the actor is free. It would also be false outright, since the wait is
not on the actor at all. The skew tests in
`ravel-ingest` pin both the split and the overlap on fixed input.

Still tracked future work (not yet implemented): a per-tenant dimensioned
model and per-shard latency histograms -- per-shard buffered bytes/points,
flush build/put/commit and ack latency distributions; per-tenant
accepted/rejected points and bytes. Those require a metrics backend that these
flat atomics and the per-shard maps above do not provide. The logs latency
histograms above are process-wide, not per shard, and the metrics and span
pipelines have none.
