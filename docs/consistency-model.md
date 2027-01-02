# Consistency, Durability, and Failure Semantics

Normative. Every claim here is asserted somewhere in the workspace, split by
subject rather than gathered in one crate: `crates/ravel-failure-tests`
covers acknowledgement semantics, the crash matrix, and duplicate handling;
`crates/ravel-catalog` and `crates/ravel-maintain` cover snapshot isolation
and staleness, compaction, online resharding, deletion and GC, and selective
subject erasure. If code and this document disagree, one of them is a bug
and the fix updates both.

Guarantees come first in this file, mechanism second. Four distinctions run
through it, and keeping them apart is how to read it:

- **Durability against visibility.** Whether a write survives a crash and
  whether a query can see it are separate properties with separate rules.
  Acknowledgement semantics governs the first, Visibility semantics the
  second, and conflating them is the most common misreading.
- **Safety against liveness.** No deletion ever removes an object a
  referenced snapshot still names (safety), and retention still eventually
  completes and reclaims storage (liveness). The Deletion and GC guarantee
  below holds both at once.
- **Atomicity against convergence.** A commit is atomic (a query sees all of
  a segment's rows or none). Compaction is not atomic; it converges, because
  query-time dedup collapses an input seen together with its replacement to
  one answer.
- **Logical correctness against duplicated work.** At-least-once delivery can
  store a batch twice. For metrics that is duplicated work a query dedups
  away; for logs and spans it is user-visible duplication unless an
  idempotency key is supplied.

## Acknowledgement semantics

An OTLP or OTAP request chooses its mode with the `x-ravel-ingest-mode`
header (ADR-2793, amended by ADR-5361): `buffered`, `strict`,
`strict-arrival` or `strict-aged`. Any other header value, including an
empty one and one that is not valid text, is strict, and so is the header
sent more than once with values that are not all the same; repeats of one
value read as that value. A request with no mode header and a non-empty
`x-ravel-idempotency-key`, text or not, is strict. Any other request
without the header gets the server's `--default-ingest-mode`
(`RAVEL_DEFAULT_INGEST_MODE`), which is `buffered` unless an operator sets
it. Under that default a crash can lose acknowledged rows, at the default flush
settings (`--max-flush-delay` 2 s<!-- pin: server:--max-flush-delay -->,
`--max-flush-delay-idle` 40 s<!-- pin: server:--max-flush-delay-idle -->,
`--min-flush-bytes` 256 KiB<!-- pin: server:--min-flush-bytes -->)
about 2 s plus the flush for a buffer with at least 256 KiB of
estimated object bytes, and about 40 s plus the flush for a smaller one. With
`--idle-flush-byte-floor` set, a buffer below that floor can wait up to 1 h
before its flush opens (buffered mode below has the exact window). While flushes
stall, a crash can lose more
([What a crash loses in buffered mode](#what-a-crash-loses-in-buffered-mode)).
Acknowledged rows can also be lost without a crash, when a flush cannot
complete within its time budget (buffered mode below lists the cases).
`--default-ingest-mode strict`, or the header `x-ravel-ingest-mode: strict`
on each request, is the setting for no acknowledged loss in a crash or a storage
outage, with the guarantee strict mode states below. With
`--required-ingest-mode strict` (`RAVEL_REQUIRED_INGEST_MODE`, default `none`;
ADR-5479 decision 3<!-- pin-allow: not a default of this system: the number is a decision of an ADR -->) every OTLP and OTAP request is strict: one that the rules
above would leave buffered is accepted and acknowledged as strict, under the
process `--strict-flush-policy`. Prometheus Remote Write reads no mode header,
ignores both flags, and is always strict. OTAP reads the header and the key
once, at stream open, for the whole stream.

The response names the mode the write was acknowledged under (ADR-5479
decision 2). `x-ravel-effective-ingest-mode`, with the value `buffered` or
`strict`, is a response header on an OTLP/HTTP success and response metadata
on an OTLP/gRPC OK. The strict flush policy is not part of the value. A
request that is refused or fails carries none. An OTAP stream carries it once,
in the response metadata it opens with, and the value covers every batch the
stream acknowledges; a batch answered with another status was not
acknowledged. An idempotency replay says `strict`, since it answers from the
marker of a strict write, even when the retry itself names `buffered`. Remote
Write responses do not carry it.

Strict mode (`--default-ingest-mode strict`, or per request with the
`strict`, `strict-arrival` or `strict-aged` header; for every request under
`--required-ingest-mode strict`; always on Remote Write):
- An OTLP export is acknowledged only after every batch it contributed to has
  (a) its L0 data object durably stored and (b) its commit record created.
- The response carries a commit token set (header `x-ravel-commit-token`,
  comma-separated): one token per shard the request's points flushed
  through. Tokens are v2 and self-locating (they embed the ingest-hour
  bucket; ADR-0010 §2).
- After a strict ack, no crash of any Ravel process may lose that data.
  Object-store durability is the floor: data survives anything the object
  store survives. An outage of the store loses no strict-acked data either: a
  strict write whose flush cannot be stored is answered with an error, not an
  acknowledgement.
- A strict write is never acknowledged from a flush the queued-flush cap
  deferred for at least the flush deferral cap (ADR-1642 deferral cap
  amendment): `FLUSH_BOUND_SLACK_HOURS` (2 h) less `max_flush_lifetime`, less
  the largest of `max_flush_delay`, `max_flush_delay_idle` and (with adaptive
  flush delay on) the corridor's widest ceiling, and one effective flush tick
  (`min(flush_tick, max(max_flush_delay / 4, 25 ms))`, ADR-3492 decision 6),
  3559.8 s at the defaults. This keeps every acknowledged strict row inside the
  read-side scan slack. A strict waiter on a buffer whose deferral reached the
  cap is answered with the retryable `Abandoned` (503), which here means
  outcome unknown: its rows are still written, by the flush that opens past
  the cap. While a shard's oldest deferral is at the cap, every new write
  routed to it, strict or buffered, is refused before buffering with the
  retryable `DeferralCapReached` (HTTP 429 with `Retry-After`, gRPC
  `RESOURCE_EXHAUSTED`), until its deferred flushes open. A multi-shard write
  whose capped shard fails after a sibling committed answers the partial
  multi-shard commit error instead, which takes 503.

Buffered mode (the default `--default-ingest-mode` for an OTLP or OTAP
request without a mode header or an idempotency key, and per request with the
`buffered` header; no request gets it from a process that runs with
`--required-ingest-mode strict`):
- Acknowledged after admission and enqueue to a shard actor. A crash between
  ack and flush loses the buffered window. The response carries no commit
  token. Max flush delay bounds when the
  flush is triggered, not when it completes: the flush task then waits for a
  `max_inflight_flushes` permit on its shard (ADR-1642) and runs its PUTs, so
  a shard whose permits are held by a stalled flush widens the window until
  the stall clears, or until the ingest buffer is full
  ([What a crash loses in buffered mode](#what-a-crash-loses-in-buffered-mode)).
- Which delay triggers the flush depends on the buffer, and one of the three
  tiers is opt-in. A buffer with a strict-mode waiter or at least
  `min_flush_bytes` of estimated object bytes triggers on `max_flush_delay`
  (2 s by default; with `--adaptive-flush-delay` on, the metrics pipeline's
  adaptive corridor can widen it); any other buffer triggers on `max_flush_delay_idle` (40 s). With
  `--idle-flush-byte-floor` set to a non-zero byte count (ADR-1737), a buffer
  holding fewer estimated object bytes than that floor instead waits for the
  sub-floor hold, one effective flush tick short of `max_flush_lifetime`, so an
  acknowledged buffered row in such a buffer may sit in process memory for up
  to `max_flush_lifetime` (1 h) before its flush even opens, plus the flush's
  own time. The flag defaults to 0 bytes<!-- pin: server:--idle-flush-byte-floor -->, which disables the tier: unless an
  operator sets it, no buffer takes the hold and the buffered window stays
  bounded by the 40 s idle delay as above. Setting it is a choice to accept
  the one-hour window for tenants below the floor in exchange for their PUT
  cost. Strict mode is unaffected at any setting, since a strict waiter keeps
  the fast clock.
- A buffer whose flush the queued-flush cap keeps deferring holds its rows
  past these delays. The flush deferral cap above is sized from the slowest
  of them, so a shard starts refusing new writes before a deferred buffered
  row could open its flush too late for the read-side scan slack. The cap
  stops new writes; it does not force the deferred flush open. Three kinds of
  row can therefore still open their flush past the slack: buffered rows
  already acknowledged in a buffer whose flush stays deferred, which wait for
  a queue slot for as long as the stall lasts; buffered rows held under a
  non-zero `--idle-flush-byte-floor`, whose hold already spends that slack;
  and rows of a strict write that already timed out (`AckTimeout`). Their
  visibility does not depend on the cap: a flush that opens past the slack on
  a retiring shard index hands its rows to the tenant's current shard
  generation instead of writing them where no query scans (see Online
  resharding below). What stays unbounded is how long such a row waits before
  it is stored.
- The `max_flush_lifetime` abandonment budget is measured from the moment the
  flush's permit is granted, not from flush-open, so time spent queued behind
  a stalled prefix does not count against it: a flush that waited behind a
  throttled tenant still gets its full lifetime for its own store calls once it
  holds a permit. A flush whose flush-open deadline already elapsed when its
  task is scheduled is abandoned without taking a permit rather than wasting
  one. The lifetime is also bounded by the flush's pinned ingest hour `H`: the
  deadline at grant is `min(now, end(H)) + max_flush_lifetime` (ADR-2708 D3),
  so a flush granted past `end(H) + max_flush_lifetime` is abandoned without a
  PUT, is not moved to a later hour, and is counted on `abandoned_hour_bound`.
  That keeps every commit PUT the writer issues inside the catalog's seal of
  `H`. It does not bound when the store applies a PUT already issued: one
  can land after the seal (a late L0). A late L0 is served as an extra
  segment wherever the bucket is resolved from its commit records, and
  maintenance, with the late-commit fence on, leaves it out of every plan
  and never deletes it (ADR-4561).
  The same deadline also bounds the flush's wait for a write gate permit
  for its encode (case six below).
- On the default settings a buffered flush rides out a retryable store fault,
  such as reset connections, timeouts or throttling, for as long as its
  deadline above allows. Once it holds its permit it retries its data PUT, and
  then its commit PUT, with the same key and bytes, up to
  `max_flush_lifetime` (3600 s) after the grant, cut at its ingest hour's
  bound. This keeps rows that were already acknowledged. It does not mean that
  writes continue for an hour: while the fault lasts, the flushes in flight
  keep their permits and their byte charge, the buffer fills, and once it is at
  `--max-ingest-buffer-bytes` (512 MiB by default) the server refuses new
  writes with a retryable error (HTTP 429, gRPC `RESOURCE_EXHAUSTED`). A client
  that does not retry a refused write loses what it sent. A fault that outlasts
  the deadline drops the acknowledged rows of that flush and counts them under
  `retry_exhausted` (case one below). The bytes of the dropped rows then make
  room for new rows, which can reach their own deadline in turn. So the ceiling
  limits what is held at one moment, and not what a fault of several hours
  loses. A fault that also fails reads of the
  store can end a flush as case eight or nine instead. A flush that must first
  raise the compat fence on its bucket's provisioning record does not ride out
  a fault on that step: one retryable error of the record's read or its
  conditional write refuses the flush, and its acknowledged rows are counted
  under `compat_refused` (case eight). A graceful shutdown
  during a fault does not wait for the deadline: it is cut at
  `--shutdown-timeout` (25 s by default), and the acknowledged rows not yet
  written then, those of the flushes in flight included, are counted under
  `shutdown_overrun`. It sends the flushes of metrics, logs and spans at the same
  time, so one that retries on its signal's prefix does not hold back the
  others. Rows that arrive while the listeners close wait for a second flush of
  each signal, which starts only when all three have ended.
- A stalled prefix holds at most `max_inflight_flushes_per_tenant` of its
  shard's permits (default `max(1, N - 1)` <!-- pin-allow: derived: max(1, --max-inflight-flushes - 1) --> of 8), so a co-resident tenant's
  flush normally takes a free permit and does not queue behind the stall at
  all. Only stalls on several tenants of one shard at once, or a deployment
  run at `--max-inflight-flushes 1`, queue it. Loss from a stalled co-resident
  prefix is therefore not a buffered-mode outcome while the wait stays inside
  the flush's hour bound: a flush queued behind the stall reaches the store
  once the stall clears, and one still queued past the bound is the hour-bound
  abandon above, which drops already-acked rows. Buffered rows are dropped with no crash in the cases below, and in
  every one of them those rows were already acked, because a buffered ack fires
  at enqueue and no drop happens before that. One: the flush's own store calls,
  after it holds the permit, do not land. That is a genuinely stuck backend
  rather than a queue wait, and it covers three endings of the same loop --
  an attempt is still running at the flush's deadline, the deadline passes
  between two attempts while the store keeps answering with a retryable error,
  or the store answers with a non-retryable error. `abandoned_retry_exhausted`
  counts each, and any strict waiter is acked with the retryable `Abandoned`
  (503). `max_flush_lifetime` defaults to 3600 s <!-- pin: const:max_flush_lifetime --> and is not operator-tunable from the
  server. `put_retry_max_attempts` can add a limit on the number of retries
  after the first attempt of each PUT; its default, `u32::MAX`, means no count
  limit. `ravel-server` sets it from `--flush-put-retry-max-attempts` and keeps
  the default when that flag is unset. With a limit, a flush whose retries run
  out is a fourth ending of the same loop, counted the same way.
  Two: a graceful drain (`Shutdown`, channel close) whose flushes are still
  refused after every pass it makes -- every enforced pass refused by the
  ADR-1685 lag check or the ADR-1307 monotonic floor, and every bypass pass
  refused by that floor, which needs `MAX_FLUSH_ALL_PASSES` consecutive
  backwards steps beyond the hold bound on the bypass passes' own readings; the
  residue is logged at ERROR and counted (`flush_all_residue_tenants`). Three:
  the flush-open clock reading is not a usable wall-clock value at all, being
  non-positive, below the 2020 plausibility floor, or yielding no representable
  ingest-hour bucket. That is a grossly broken host clock rather than a
  transient step, so it is fail-loud and non-retryable: the buffer is dropped,
  any strict waiter is acked with `SegmentBuild` (400), and
  `abandoned_input_rejected` counts it. Four: the flush cannot be built at all
  -- the segment writer rejects the batch, the data object key cannot be
  derived, or the commit record fails to build. Those are fail-loud and
  non-retryable on the same terms as case three, counted the same way. Five:
  the ADR-1702 write gate returns no result for the flush's encode, because
  the job panicked or the runtime cancelled it while shutting down. That is a
  server fault, not bad input: no store call is made, any strict waiter is
  acked with the retryable `ShardUnavailable` (503), the shard actor keeps
  running, and the flush is logged at ERROR and counted in no `abandoned_*`
  counter (`flush_gate_faults` counts it). In a build with the Antithesis fault switches compiled in (the
  `antithesis` or `ravel-invariant/capture` feature, never a published
  build), the `ingest/encode-cancelled` switch (ADR-4326) produces this same
  case: the encode call returns the gate's `Cancelled` error without running
  the encode job, with or without a gate attached.
  Six: the flush's lifetime, re-derived when its permit is granted,
  elapses before its encode on the write gate returns, most likely because
  the encode is still queued for a gate permit. The flush is abandoned with
  no store call, any strict waiter is acked with the retryable `Abandoned`
  (503), and `abandoned_queue_deadline` counts it. Seven: the bucket's
  recorded format floor (ADR-1746) rose above the version this writer encodes
  after the rows were admitted, so the admission check, which reads the
  cached provisioning view, let them in and the flush-open check, which reads
  the view again once it is refreshed, refuses them. The flush is dropped
  before its sequence is pinned and before any PUT, any strict waiter is
  acked with the retryable `BelowFormatFloor` (503), and
  `ravel_format_floor_refused_total{family}` counts it. Writes that arrive
  after the router has seen the raised floor are refused at admission with
  the same error and are never acknowledged. `--write-below-format-floor`
  turns both refusals into a counted write. Eight: the `sys/compat`
  activation policy (ADR-4233 decision 3) refuses the flush at permit grant,
  or before a PUT attempt of its retry loop. A stale view (the last
  successful read of `sys/compat` is 10 minutes old, or there has been none
  and the view is not blind) is waited out, not refused: the flush asks again
  every second, and a last time one second before its deadline, so a view
  that answers then still leaves the attempt that second to publish, and is
  refused `view_stale` once that last ask, inside its `max_flush_lifetime`
  counted from the first grant, has passed. Every other refusal is immediate: `active_version_not_writable`
  (the active write version for the family is one this build does not
  write), `compat_record_missing` (the record is absent under a bucket or a
  view that has seen an activation), `fence_failed` (the bucket fence a
  write above the baseline needs was not established), and
  `active_version_moved` (before a PUT attempt, the active version moved off
  the one granted; or, at permit grant, a metrics flush that holds
  delta-temporality points was granted an `rseg` version below 8, which cannot
  store them, ADR-5698 decision 3). The second form needs a policy whose view
  lags the one that admitted the rows, because one view does not go back to a
  lower version, and it drops the whole flush, cumulative rows included.
  `publish_lifetime_above_compat` is not among them: the
  record's `max_publish_lifetime_ns` (ADR-4233 decision 7) is never lowered,
  so the only way it falls below a router's `max_flush_lifetime` is
  `compat init` recording a bound below the lifetime of a fleet that is
  already running. Admission refuses every write after that, and rows
  acknowledged before it publish inside the router's own
  `max_flush_lifetime`. The teardown flush of `shutdown()` and of a dropped
  router, the drain's bypass passes included, takes the same grant and the
  same checks before every attempt, so after an activation a teardown under
  a stale view writes nothing. The flush is dropped, any strict
  waiter is acked with the retryable `CompatRefused` (503), and
  `ravel_compat_publish_refused_total{family,reason}` counts it; no commit
  record is published by the refused attempt, and a data object already
  stored before a later-attempt refusal is left for orphan GC. Like case
  seven this drops acknowledged buffered rows, and for the same reason it is
  deliberate: a build that cannot write the family's active format version
  must not publish rows a reader at that activation would reject (ADR-4233
  decision 1). Admission applies the same view first, stale included, so
  rows that arrive once the view is stale or the record refuses are never
  acknowledged. On a store that never ran compat init (no `sys/compat`
  and no `compat_epoch` on any bucket) none of the immediate refusals can
  fire: there is no activation, no lifetime bound and no fence, and every
  family writes its baseline. Only `view_stale` can, and only for rows
  acknowledged before the view went stale, in two ways. A view that has read
  `sys/compat` goes stale once reads keep failing past the 10 minute
  horizon. A blind view (no read has succeeded, and the latest failed read,
  if any, was an `AccessDenied`) goes stale at once on one failed read of
  another kind, such as a 5xx, so rows acknowledged while it was blind enter
  the wait with no 10 minute delay. Either way they are dropped only if no
  read succeeds before the flush's `max_flush_lifetime` runs out. In
  `ravel-server` every `view_stale` answer, to an admission or to a waiting
  flush, wakes the `sys/compat` refresh, at most one extra read a second per
  process, so the view recovers within about a second of `sys/compat`
  becoming readable. A graceful shutdown ends sooner than that lifetime:
  `--shutdown-timeout` (25 s by default) bounds the whole drain, and a flush
  still waiting when it expires is lost with the process, as buffered rows
  are in a crash. A
  router dropped without `shutdown()` adds no case: its teardown flush reads
  the per-tenant compat-epoch cache its shards hold by `Arc` even after the
  router's switch is gone, so it is granted, fenced and refused exactly as
  above, and the `no_bucket_view` reason is never raised. Nine: the
  flush is held closed on a provisioning view its router cannot trust for
  `max_flush_lifetime` with no provisioning read succeeding (ADR-1642
  scan-set amendment, bounded by its
  stale-view hold amendment). A flush whose ingest hour is at or past
  `hour(refreshed_at) + ceil(C) + 1` cannot confirm its shard index is in the
  read side's scan set, so it does not open and its buffer is kept while the
  provisioning record is re-read. The hold starts at the first enforced flush
  attempt that finds no trusted view and ends when a flush attempt opens on a
  trusted view (a scan-set or hand-back verdict, including a hand-back that
  keeps its rows because a target is not live or its mailbox is full). A
  provisioning read issued at or after the hold's start that succeeds
  restarts it at the next flush attempt
  that still finds no trusted view, whether or not flush attempts were made
  in between (a deferred flush makes none). Once it has lasted
  `max_flush_lifetime` (3600 s by default) with no such read, the next flush
  attempt spends the hold: it starts a background re-read of the record, or
  joins one in flight, records when that read was issued, and keeps the
  buffer. The shard actor does not wait on the store for that read outside a
  drain. A read joined that was issued before the spend does not count, and
  a read the read backoff after a failed read (at most 30 s) refuses counts as
  not yet issued; a later attempt asks again. If a read issued after the
  spend installs a trusted view, the next attempt opens the flush on it like
  any other. The buffer is dropped once a read issued at or after the spend
  has failed, or `max_flush_lifetime` has passed since the spend with no read
  confirming the view; a teardown pass past the bound drops it too, since no
  later attempt can wait for the read. The drop answers any strict waiter
  with the retryable `Abandoned` (503), the buffer's ADR-0069 byte
  charges are refunded, the drop is logged at ERROR, and
  `ravel_ingest_abandoned_stale_provisioning_total`, labelled by signal,
  counts it once per buffer. A teardown drain inside that bound still writes
  the buffer in place (the first exception under "Online resharding" below). Like case one this
  is a store that cannot be read for an hour: no provisioning read succeeded
  for `max_flush_lifetime`, deferred flushes included, and a read issued
  after the hold was spent failed, or `max_flush_lifetime` more passed with no
  read confirming the view, or a teardown drain did not confirm it; the alternative, holding the
  rows and their budget charge without limit, turns a lasting outage into an
  unbounded memory and budget hold on every router. The
  ADR-1685 store-clock lag check is not a case of its own: a teardown drain's
  bypass passes disable that check precisely so it cannot drop acknowledged
  rows, and what it costs instead is visibility until a HEAD rebuild (see
  "Catalog snapshot staleness" below). What it does change is when the floor
  gets its say, since a lag refusal returns before the floor is read, which is
  why case two states the enforced and the bypass passes separately.
- `ravel_ingest_acknowledged_rows_lost_total{signal,cause}` counts, in rows,
  the acknowledged buffered rows each of these cases drops (ADR-5479 decision
  5). Rows of a strict write are not in it. The cases above map to its causes
  as follows:

  | Case | `cause` |
  |---|---|
  | One, the store calls do not land | `retry_exhausted` |
  | Two, a drain leaves residue | `shutdown_residue` |
  | Three, an unusable flush-open clock reading | `input_rejected` |
  | Four, the flush cannot be built | `input_rejected` |
  | Five, the write gate returns no result | `gate_fault` |
  | Six, the lifetime elapses before the encode returns | `queue_deadline` |
  | Seven, the format floor rose | `format_floor` |
  | Eight, `sys/compat` refuses the flush | `compat_refused` |
  | Nine, the provisioning view stays untrusted | `stale_provisioning` |
  | No number: the flush-open deadline passed before a permit was taken | `queue_deadline` |
  | No number: the permit came past the hour bound | `hour_bound` |
  | No number: `--shutdown-timeout` expired with rows not yet written | `shutdown_overrun` |
  | No number: a merge refused after the acknowledgement, the next bullet and "Online resharding" | `merge_refused` |

  The counter is an upper bound: ADR-5479's lost-row correction lists the
  cases that add a row that was stored or that no client saw acknowledged. A
  crash is not in it. The rows of a shard actor that died are in it only if a
  later shutdown overrun counts them.
  `ravel_ingest_acknowledged_rows_unwritten{signal}` is the number of buffered
  rows in neither a published commit nor that counter.
- A buffered log write can also be refused after the router returned
  success, at merge into its shard buffer, when that buffer holds the other
  layout (row-major against columnar) and the row side has to be converted
  (ADR-5213 decision 6). The conversion refuses the write only on a stream
  conflict, `StreamIdCollision` (two `stream_attrs` blobs for one stream id
  within the row side, or across the two layouts), or when the row side
  cannot be converted, `SegmentBuild` (a record past one batch's `u32` value
  offsets, or any `try_from_rows` failure; `convert_row_side` in
  crates/ravel-ingest/src/log_shard.rs). The buffer keeps what it held and
  the write's lines are not stored. The loss is visible, never silent: the
  lines are counted by reason in the log metrics snapshot's
  `lines_refused_without_waiter` (`stream_collision_within_rows`,
  `stream_collision_across_shapes`, `conversion_limit`; tests
  `a_buffered_cross_shape_stream_conflict_is_refused_and_counted` and
  `a_buffered_within_rows_stream_conflict_is_refused_and_counted`) and the
  refusal is logged at WARN (`refuse_merge` in the same file). A strict
  write refused the same way is answered with the error and not counted
  there (`a_strict_write_refused_at_conversion_is_answered_and_not_counted`).
  `/metrics` renders the field as
  `ravel_ingest_lines_refused_without_waiter_total{signal="logs",reason}`
  (test `lines_refused_without_waiter_render_on_metrics`).
- Strict mode does not share the buffered loss exposure, because a strict
  write is acked only after its flush commits and an abandoned flush returns a
  retryable error instead. A strict write co-resident with stalled prefixes
  that hold every permit of its shard (see the share above) instead takes
  `WriteError::AckTimeout` once the request's ack deadline elapses while its
  flush is still queued for the permit, even though its own prefix stayed
  healthy. A strict write whose own flush is still retrying a store fault when
  the ack deadline (10 s on `ravel-server`) elapses is answered with the same
  retryable `AckTimeout` (503), and that flush is not stopped: it can still
  commit after the answer.
- Never described as durable. No commit token is returned.

Rejection: admission failures (limits, auth, quota, the ingest byte budget)
and a shard at the flush deferral cap reject before buffering in both modes,
so nothing of a rejected request is stored, with one exception. A
multi-shard strict write enqueued just before a shard reached the cap can be
refused with `DeferralCapReached` by that shard while a sibling shard answers
`Abandoned`; the request can return either answer (the first error in shard
order), yet the sibling's rows were
buffered and are still stored. A strict waiter answered `Abandoned` at the
deferral cap is not a rejection: its rows were buffered before the answer and
the flush that opens past the cap stores them. Partial success uses the OTLP
partial-success message with rejected point counts and reasons.

A metrics write that holds a delta-temporality point is refused whole, before
buffering and in both modes, while the `rseg` version this process writes is
below 8 (ADR-5698 decision 3). The answer is HTTP 400 or `INVALID_ARGUMENT`
and is not retryable. `ravel-server` asks the router for that answer once for
each OTLP request or OTAP batch that holds delta metrics, before it normalizes
it, so that a request does not lose its cumulative points to this refusal:

- **The active version is 8 or more.** The request is stored whole. A retry of
  it can store its points again and changes no query answer, since a read keeps
  one point for each series, temporality and timestamp.
- **It is below 8, or the process is unkeyed.** The delta points are rejected
  and the rest of the request is written. OTLP reports them as a partial
  success; OTAP acknowledges the batch and counts them in
  `ravel_admission_rejected_total`.
- **The process does not know.** Its view of `sys/compat` is past the 10 minute
  horizon, or has never read the record. The request is refused whole with a
  retryable 503 or `UNAVAILABLE`, before any of it is buffered. That holds also
  for a view that never read because its role has no grant, which lets a write
  of cumulative points alone through at the baseline version.

The router checks again when it takes the write, so a view can change in
between. One view does not go back to a lower version, so a request admitted at 8
is not rejected for good there. A view that is stale by then, or any other
refusal of the write policy, refuses it whole and retryably. An
activation that arrives in between does not reopen a rejection: the partial
success stands, and its cumulative points are stored. A view that goes stale
after a rejection was decided refuses the cumulative points, and the whole
request is then answered with that retryable refusal and no partial success. A
request with nothing left to write asks no second time and keeps its partial
success.

A value-kind mismatch rejects one shard's whole part of a strict metrics
write (ADR-0716 decision 5 calls it a whole-request rejection; on a write
split across shards it covers the refusing shard's part, and what a sibling
shard committed stays, as this section says below): the request gives one
series points of two value kinds (scalar or native histogram, each cumulative
or delta), or gives it one kind while the shard buffer it lands in already
holds another. It is answered with HTTP 400 (OTLP/HTTP, Remote Write) or
`INVALID_ARGUMENT` (OTLP/gRPC, an OTAP batch status), and the message starts
with `series value-kind mismatch`. When several shards fail parts of one metrics request, the answer is the first retryable shard error in
shard order, or the first shard error when none is retryable, so the mismatch
does not hide a failure that a resend can repair. An ack deadline that passes
answers for all shards with a retryable timeout. The shard that holds the
series stores none of the request's points and keeps what its buffer held; a
sibling shard that committed its part keeps it, as under "Partial multi-shard
commits" below, and the message then ends by saying that part of the request
was committed.

A sender that drops the batch on this answer loses the refused shard's whole
part of it: the points of the series with two kinds, and the points of every
unrelated series in the request that routes to the same shard. A request that
carries both kinds itself is refused each time it is sent. A request that
holds one kind and met the other kind in the buffer would have been accepted
after that buffer's next flush, unless the other kind arrived there again
first, and is lost all the same when the sender drops it. ADR-0716 decision 5
accepts this loss. A buffered write is acknowledged before this check, so its
refused rows are lost after the acknowledgement and counted under the
`merge_refused` cause above.

### What a crash loses in buffered mode

A crash loses the acknowledged rows that are in no published commit record.
`ravel_ingest_acknowledged_rows_unwritten{signal}` is their number. It can read
higher than the loss: it rises just before the enqueue that acknowledges the
rows, and it keeps the rows of a shard actor that died, which are lost already.

**The limit.** The charged bytes of those rows are at most
`--max-ingest-buffer-bytes`, by default 512 MiB<!-- pin: server:--max-ingest-buffer-bytes -->.
The server charges a write to the ingest buffer before it acknowledges it, and
refuses a write that does not fit. The charge stays until every flush that holds
a part of the write has ended. The limit has these exceptions:

- **It is an estimate.** The charge estimates what the rows take in the buffer.
  It is not their size on the wire, in the store or in resident memory.
- **It can be off.** With `--max-ingest-buffer-bytes 0` nothing limits the loss
  but the length of the stall and the memory of the host.
- **It is for one process.** Each replica has a ceiling of its own, so a crash of
  N replicas can lose N times as much.

A logs load with `ravel-cli load` charges a budget of its own,
`--load-memory-bytes`. It writes in strict mode, so its crash loses no
acknowledged row.

The ceiling is a number of bytes and not a time.
[The crash window in seconds](ingest.md#the-crash-window-in-seconds) turns it
into seconds of input.

**The loss is less than the buffer gauge.** `ravel_ingest_buffer_bytes` also
holds bytes that a crash does not lose:

- rows that are stored, while another shard still flushes a part of the same
  write;
- rows of strict writes, which are not acknowledged yet;
- HTTP request bodies while they are decompressed, and the declared body-path
  columns that a log flush builds. Those columns can take the gauge past the
  ceiling;
- the [projected label bytes](ingest.md#projected-resolved-label-bytes-adr-2708-d2)
  of an OTLP or OTAP request while it is normalized;
- rows that were handed to another shard set and are stored there, while another
  shard of that set still holds a part of the same buffer.

In a partial store fault the difference can be large. On 2026-12-27 one
server that took 140,000 log lines/s reached its ceiling of 512 MiB (537 MB)
while 204 to 241 MB of that was not stored, 2.2 to 2.6 s of its input. The
figures come from one fault and were rebuilt from the server's log.

## Visibility semantics

- A batch becomes visible to queries when its commit record exists; commit
  record creation is atomic (create-if-absent), so visibility is atomic per
  L0 object.
- Visibility latency = flush delay + flush-permit wait + data PUT + commit
  PUT. The flush delay is a configurable operator budget
  (`--max-flush-delay`), default 2 s <!-- pin: server:--max-flush-delay --> in strict mode (ADR-0076 decision 4);
  a buffered write with no strict waiter in its buffer waits for
  `--max-flush-delay-idle` (40 s by default) while the buffer holds less
  than `--min-flush-bytes` (256 KiB) of estimated object bytes, so a small
  write under the default `buffered` mode can take about 40 s <!-- pin: server:--max-flush-delay-idle --> to become
  visible;
  the p99 visibility target under target load tracks that budget, not a fixed
  sub-second constant. Under the `arrival` strict flush policy
  (`--strict-flush-policy arrival`, or `x-ravel-ingest-mode: strict-arrival`
  on one request; `strict-aged` on one request opts back out) the flush delay
  is zero when the tenant has no flush in
  flight on the shard, and otherwise the time until that flush is reaped,
  with the `--max-flush-delay` tick as the fallback; durability is
  unchanged, since the ack still follows the commit PUT. The permit wait
  is zero unless the shard already has `max_inflight_flushes` flushes
  running (ADR-1642), which is where stalled tenants' throttled prefixes
  show up in a co-resident tenant's visibility once they hold every permit. A tenant at its own per-tenant share defers its
  trigger instead, which adds to its own flush delay rather than to anyone
  else's permit wait.
- A series' samples may carry different value kinds (scalar and native
  histogram) in different commits, and each commit is visible under the same
  per-commit atomicity (ADR-0716 decision 5).
- There is no cross-shard ordering guarantee. A query snapshot may include
  commit N+1 of shard A and not commit M of shard B, regardless of wall-clock
  order. Per (writer, shard), commits are sequenced by `seq`.

## Read-your-write

- Commit tokens come only from a strict write. A buffered write, the
  default for an OTLP or OTAP request without a mode header, returns none.
- A caller holding commit tokens sees the referenced commits by passing
  `min_commit_token` (repeatable) to query APIs. Each token fully
  determines its commit-record key; the catalog GETs those keys directly
  and includes the segments, or fails with `unsatisfiable token` rather
  than silently serving stale data.
- A SQL statement over several signal tables takes each token qualified
  with the table it bounds (`logs:<token>`, ADR-2904 decision 3), and each
  signal's snapshot waits only for its own tokens. An unqualified token on
  such a statement is refused before any catalog request rather than
  applied to a signal the caller did not choose.
- Without a token, queries see some recent consistent snapshot; freshness is
  bounded by listing behavior, not guaranteed.

## Snapshot isolation

- A query resolves one snapshot (a logical set of immutable segments) per
  signal the query reads and uses each for its entire execution. Commits,
  compactions, and deletions that land mid-query do not affect them.
- A SQL statement over several signal tables (ADR-2904) gets no atomicity
  and no ordering across their snapshots: it may see a span whose log lines
  are not yet visible, or the reverse. A retry on `POST /api/v1/sql`
  resolves every signal again. A Flight SQL `DoGet` retry redeems the same
  ticket and replans against the snapshots it pinned, with no second catalog
  resolve. Neither pairs one attempt's snapshot of a signal with another
  attempt's snapshot of a different signal.
- Compaction publishes its outputs beside its inputs. A snapshot resolved
  before the record is listed holds the inputs alone or, transiently, both
  sets, which query-time dedup collapses for metrics; a snapshot resolved
  after the record is listed excludes the inputs it names. Both sets remain
  physically present until GC clears the inputs after the protection
  horizon.

## Crash matrix (strict mode)

| Crash point | Data object | Commit record | Ack | Outcome |
|---|---|---|---|---|
| Before data PUT | absent | absent | no | client retries; nothing stored |
| After data PUT, before commit PUT | present (orphan) | absent | no | invisible; GC after grace; client retries |
| After commit PUT, before marker PUT | present | present | no | visible; any client retry stores a duplicate (see above), keyed or not, because no marker exists yet |
| After marker PUT, before ack (keyed logs and spans only) | present | present | no | visible; a keyed retry replays the marker and stores nothing new, since the marker PUT precedes the ack; an unkeyed retry stores a duplicate |
| After ack | present | present | yes | durable and visible |
| Ack round times out (flush still running) | present if the flush later succeeds | present if the flush later succeeds | no (retryable timeout) | client gets a retryable timeout with no token; each shard's flush keeps running and may commit *after* the client gave up, or may still fail or be abandoned. If it commits, the data is durable and query-visible but its token is unobservable to that client. The retry relies on dedup, not on the ack: metrics collapse the re-ingest by `(series_id, ts, temporality)` (a retry repeats each sample's temporality; see "Duplicates and idempotency"); logs and spans have no query-time dedup, so a retry duplicates the rows/spans. An idempotency key does not cover this commit either: the marker is written only after a write the router acknowledged in full, so a keyed retry of a timed-out write re-ingests exactly like an unkeyed one, and the key starts deduplicating only from the first retry that fully succeeds (metrics have no key). |

## Partial multi-shard commits

A single Strict write fans out across every shard its rows hash to, and each
shard commits independently. When at least one shard commits durably and at
least one sibling then fails in the same write, the router reports a partial
multi-shard commit: an error that also carries the commit tokens of every
shard that did commit, in shard order. This holds for all three signals
-- metrics, logs, and spans alike; the durable siblings are real, query-visible
data, not rolled back.

The error is exactly as retryable as its underlying cause: a client may retry
the whole write only when that cause is retryable, and when it is not, the
durable siblings still stand. When more than one shard failed, the cause on
metrics is the first retryable shard error in shard order, or the first shard
error when none is retryable; on logs and spans it is the first shard error in
shard order. On metrics the error message ends by saying that part of the
request was committed. A retry re-ingests the shards that already
committed, and dedup is what keeps that honest: metrics collapse the re-ingest
by `(series_id, ts, temporality)`, and a retry repeats each sample's
temporality, so it is harmless; logs and spans have no query-time
dedup, so the retry duplicates the durable siblings' rows/spans, with or
without an idempotency key: a partial multi-shard commit writes no idempotency
marker even on logs and spans, for the reason given under "Opt-in client
idempotency key" below, so the key begins deduplicating only from the first
retry that commits in full (metrics have no key). The durable tokens reach a
client only where the transport can carry them: the OTLP, remote-write, and
OTAP gateways have no error-response channel for them, so each logs the
durable-sibling count at `warn` with the tenant hash instead, and the bulk
`load` path reports them in its residual token list.

## Duplicates and idempotency

- Delivery model is at-least-once. A client retry after a lost ack re-ingests
  the batch; both copies are stored.
- For **metrics**, this is harmless: PromQL and SQL dedup by `(series_id, ts,
  temporality)`. A retry repeats each sample's temporality, so a
  retried sample collapses exactly as Prometheus would if scraped twice
  (PromQL takes the last value at a timestamp; identical duplicates are
  harmless, differing values at the same timestamp are last-write-wins per
  evaluation order and documented as such).
- For **logs and spans**, there is no query-time dedup: a retry after a lost
  ack is *user-visible* duplication (extra rows / spans). The
  "identical duplicates are harmless" framing above is true for metrics only
  and must not be over-read to cover logs and spans (ADR-0051 §5).
- A strict write answered `Abandoned` because its buffer's deferral reached
  the flush deferral cap (see Strict mode above), or because its buffer was
  handed to the current shard generation at flush open (see Online
  resharding), has its rows stored anyway, by a later flush, so a client
  retry stores them twice. Metrics collapse the
  copy at query time by `(series_id, ts, temporality)`; for logs and spans it is
  user-visible duplication, and an idempotency key does not prevent it, since
  no marker is written for a write that was never acknowledged.
- Writer-side retries of the same flush are idempotent by construction:
  same commit key, content-hash-verified (ADR-0002).
- The `ravel-cli load` bulk path is an instance of this at-least-once logs
  duplication, not an exception to it. At `--pipeline-depth` > 1 a batch after a
  failing one may commit in the background after the loader has already returned
  an error, becoming query-visible without appearing in the loader's reported
  durable-token list; a resume from that list re-ingests those rows. The Strict
  ack contract above is intact (the router still returns a token only for a shard
  that durably committed); the gap is between that ack and the loader's resume
  aid. See ADR-0807. At `--pipeline-depth 1` the gap cannot arise. That is not what an
  unset flag gives: the default is derived, `ceil(250,000 x --shards / --batch-rows)` <!-- pin-allow: derived: ceil(250,000 x --shards / --batch-rows) plus a quarter, bounded by memory and the cap -->
  batches plus a quarter of it, lowered to what the `--load-memory-bytes` budget
  holds, at least 1 and at most 1,024<!-- pin: const:load.max_derived_pipeline_depth -->.
  With `--target-bytes 1` the quarter is not added.

### Opt-in client idempotency key (logs and spans)

Log and span ingest accept an optional, opaque `x-ravel-idempotency-key`
(HTTP header or gRPC metadata, `≤128` bytes; a longer key is rejected with
HTTP 400 / gRPC `InvalidArgument`, never truncated). The OTLP protobuf
schemas are untouched: the key travels only as transport metadata.

A keyed request that sends no `x-ravel-ingest-mode` header is strict under
any `--default-ingest-mode` (ADR-5361 decision 3), because only a strict
write records the marker below; a keyed request that names `buffered` is
buffered and writes no marker. The one exception is a retry: the marker
lookup runs in every mode, so a request that names `buffered` under a key
whose marker already exists replays the stored receipt, and its response
says `strict`. Under `--required-ingest-mode strict` a keyed request that
names `buffered` is strict, and on logs and traces it writes the marker.
Metrics and OTAP requests take the same rules, though neither writes a
marker.

**Ordering guarantee.** For a keyed request the gateway writes the
idempotency marker *after* the data is durably committed and *before* the
response returns, so the client can never observe an ack for data whose
marker was not yet written:

```
data PUT -> commit PUT -> marker PUT (CreateIfAbsent) -> ack
```

The marker records the original request's written row/span count and its
`x-ravel-commit-token` header value verbatim. A marker is written only for a
request whose *every* shard committed durably; buffered-mode and
fully-rejected requests commit no durable data and write no marker. A
multi-shard request where some but not all shards committed (a partial
multi-shard commit) also writes no marker, even
though it did produce a partial durable commit: a hit on this marker's
replay path reports the original commit token with zero rejections, so
marking a partial commit as the request's receipt would make the next retry
skip resending the shard that never committed, permanently losing its
records instead of the honest at-least-once duplication an unkeyed retry
gets. The recovered tokens for the durable siblings are not returned
to the OTLP client (the protocol has no error-response channel for them,
unlike the CLI's `load` path, which does report them); the gateway logs
them at `warn` for operators instead.

**Replay contract.** A retry that supplies the same key first consults the
marker by GETting its exact key for each ingest hour of the dedup window,
newest first (default 24 h<!-- pin: const:idempotency.dedup_window -->, shared with `ravel-maintain`'s sweep so the read
path and the sweep agree on the window, plus one hour of forward clock-skew
tolerance), stopping at the first marker found.
On a hit inside the window the retry skips layer-3/4 admission (structural
bounds and active-series/stream caps), normalization, and the router write
entirely, and replays the stored receipt: the original commit-token header
value byte-for-byte, and `rejected_log_records` / `rejected_spans` of 0 with
no partial-success (the original request already accounted for its own
rejections at write time). No new rows or spans are written, and no
layer-3/4 admission usage is charged. The layer-1 body-size cap and layer-2
byte-rate token bucket still apply to a replayed request exactly as they do
to any other: a replay still costs wire bytes, and a tenant well over its
byte-rate budget can still see a replayed retry rejected at layer 2 before
the marker lookup ever runs.

**Fail-open on a bad marker, fail-closed on a failed lookup, never a lost
ack.** A corrupt or unparseable marker is treated as a miss: the request
proceeds down the normal path (at-least-once), it is never surfaced as an
error to the caller. A marker written by a newer build (a marker version above
the one this build reads) is not corrupt: the keyed request is refused with the
same retryable error as a failed lookup (HTTP 503 / gRPC `UNAVAILABLE`) before
any of its data is written, since the request may already have landed under
that marker; it is counted on
`ravel_ingest_idempotency_newer_marker_refusals_total`, not on
`ravel_ingest_idempotency_lookup_failures_total`. A corrupt marker keeps the
handling above. A store error on a probe of the lookup (a marker GET
refused, `AccessDenied` included, or any other store failure; a missing marker
is a miss, not an error) at an hour newer than every marker found means the
gateway cannot tell whether the request already landed, so the keyed request
is not acknowledged: it fails with the retryable error a failed flush returns
(HTTP 503 / gRPC `UNAVAILABLE`) before the request's own data is written, so
it is safe to retry. A marker found at a newer hour than the failing probe
still replays its receipt. The lookup may use half of the request's
`ack_deadline`: a lookup still running then is refused the same way, before
any of the request's data is written. The write gets what is left of that one
`ack_deadline`, at least half of it less the in-memory normalization and
admission between the two. The bound is on the lookup: the lookup cannot leave
the write a zero budget, under which a strict write could time out after its
records were enqueued, flush durably with no marker written, and be stored
twice by the retry. The response to a failed lookup says
only that the idempotency marker lookup failed; the store error and the marker
key go to the gateway's log. A request without a key performs no lookup and is
unaffected: its write gets the whole `ack_deadline`. A `write_marker` failure after a
durable commit is logged and the request still acks success, because the data
is already committed; the retry then reingests (at-least-once) since no marker
exists.

**Honest residuals** (unchanged from ADR-0051 §5): a crash after the commit
PUT but before the marker PUT still yields a duplicate on retry; two
concurrent requests with the same key can both ingest (the window targets
sequential retry after a lost ack, the actual failure mode); and unkeyed
requests get plain at-least-once. Ravel's ingestion contract is at-least-once
and no stronger; it does not promise a single stored copy per record.

## Late and skewed data

- Event time is never trusted for discovery. Commit records are bucketed by
  ingest hour; event-time bounds ride along for pruning. Late data is always
  discoverable; queries bound their listing by `max_ingest_lag` plus catalog
  snapshots for anything older.
- Admission bounds event-time skew (ADR-0010 §8): points with
  `event_ts > ingest_ts + max_future_skew` (default 10 m<!-- pin: const:otlp_metrics.max_future_skew -->) or
  `event_ts < ingest_ts - max_ingest_lag` (default 2 h<!-- pin: server:--max-ingest-lag -->) are rejected with a
  partial-success reason. These bounds are what make the catalog listing
  window sound. Logs and spans enforce the same bounds at admission
  (ADR-0051 §4); spans bound `end_ts` by both edges (`max_future_skew` on the
  future side, `max_ingest_lag` on the late side), and reject `end_ts <
  start_ts` outright. The lag bound anchors on the span's end, not its start
  (ADR-0051 amendment 2026-08-13): a long-running span that started more than
  `max_ingest_lag` ago but ended within the window is admitted; only a span
  reported more than `max_ingest_lag` after it ended is rejected.
- The receiver's own admission clock is checked too (ADR-0051 amendment):
  a reading below a compiled floor (2020-01-01T00:00:00Z) or one that
  yields no representable ingest-hour bucket rejects the whole request with
  HTTP 503 / gRPC `UNAVAILABLE`, rather than bucketing acked data into a
  far-past or far-future hour. The same floor extends the fail-loud flush-open
  check, so a clock that goes bad between a buffered ack and flush open fails
  the flush instead of writing a nonsense bucket.
- That compiled floor bounds the *range* of a flush-open reading, not its
  *order* against earlier flushes of the same writer. The flush-open reading is
  also stamped as the commit record's `created_unix_ns`, the primary key of the
  query-time duplicate-resolution order (docs/catalog-and-mvcc.md,
  "Cross-segment duplicate samples"), so a backwards wall-clock step (an NTP
  correction, a manual set) small enough to stay above the floor could stamp a
  correction below the stale sample it supersedes and invert the resolution.
  Each shard actor therefore holds the flush-open stamp to a per-writer
  monotonic floor: every reading is raised to the highest stamp this writer has
  already issued, so stamps are non-decreasing within a process lifetime and
  each absorbed step is counted (intended for export as
  `ravel_ingest_clock_regressions_total` once the Prometheus wiring lands). A
  backwards step larger than
  a bounded hold (the catalog clock-skew allowance, `DEFAULT_CLOCK_SKEW_ALLOWANCE_NS`,
  5 min) is refused with a typed, retryable error (`Abandoned`, 503) rather than
  absorbed, so a spurious forward glitch cannot ratchet the floor into a future
  ingest hour and strand every later flush. The refused flush re-anchors the
  floor to the raw reading and re-buffers its rows rather than dropping them, so
  the next trigger flushes them once and the refusal costs availability, not
  durability. The floor is in-process state,
  reset to 0 on restart by construction; the guarantee is per-process, and a
  backwards step spanning a restart can still invert resolution. `writer_id`
  does not close this: it is not part of the duplicate-resolution comparator,
  only a final tiebreak in the catalog segment sort. ADR-1307 records the
  limitation.
- Config discipline: `max_ingest_lag` is one shared bound, not a per-signal
  one, in the sense that matters operationally, though it is not shared by
  reference: the admission checks (one `max_ingest_lag_ns` constant per
  signal crate) and the catalog listing window
  (crates/ravel-catalog/src/config.rs) each hold their own copy, which must
  be kept numerically equal by convention (ravel-maintain's own copy
  documents this with a startup equality assertion). The bound on what is
  *admitted* and the bound on what is *discoverable* must be the same
  value. Raising the admission lag for a signal or tenant is
  legal only together with the catalog-side listing-window config: widen the
  catalog window first, then the admission bound, the same ordering
  `max_flush_lifetime` follows between folders and writers
  (docs/catalog-and-mvcc.md, "Config discipline"). Lowering the admission lag
  is always safe. Raising the admission lag alone admits records the listing
  window then fails to discover on any non-token query.
- Bulk-import exception (ADR-0089): `ravel-cli load --parquet` relaxes the
  *past-event-time lag* admission bound for offline bulk loads without
  violating the paired-bound rule above, because it does not touch the listing
  side. A bulk-loaded record buckets by the flush-open wall clock, not its
  event time, so it lands in today's ingest-hour bucket regardless of how old
  the event is; the listing window's future bound (`now + clock_skew_allowance`)
  still reaches that bucket, so a query with a normal `start`/`end` window
  (compared against event-range overlap) discovers it. Future skew stays
  enforced on this path for exactly the reason above: a far-future event
  would bucket by today's wall clock but never be reached by any later query's
  listing window. See docs/guides/ingest.md "Bulk import".

## Catalog snapshot staleness

The catalog fold precomputes an immutable snapshot part per sealed ingest
hour. This is a cost optimization only: it never changes which commits a
query sees. Guarantees:

- Without a `min_commit_token`, freshness of recent commits above the fold
  watermark is listing-immediate, and sealed history below it is complete by
  the seal lemma, so staleness there is zero in healthy operation. An hour
  sealed early by an operator-asserted seal (below) is the one bounded
  exception: until the seal margin alone seals it, a commit published into it
  is visible from the next fold tick on, not immediately. The scheduled fold
  ticks every `--fold-interval-secs` (default 300 s<!-- pin: server:--fold-interval-secs -->, plus up to 10% jitter)
  and skips a tick while HEAD is younger than that interval, so the wait is
  at most about two intervals.
- Every index failure mode (HEAD or snapshot part missing, corrupt, stale, or
  a folder down for hours) degrades to wider listing, never to missing or
  wrong data. A snapshot entry whose object was since retired resolves to
  NotFound, then SnapshotInvalidated, then re-resolve.
- One narrow, documented exception: a folder whose clock runs fast beyond
  `fold_safety_margin` can seal an hour before every writer's flush for it has
  landed. A commit published into that already-sealed bucket is invisible to
  non-token queries until an operator forces a HEAD rebuild (see
  docs/guides/operations/maintenance.md "Catalog fold and verify"). The
  `min_commit_token` (read-your-write) path is unaffected: it always GETs its
  exact commit key directly, never through the snapshot.
- The same exception has a mirror direction: a writer whose own clock lags
  true time. `clock_skew_allowance` (5 minutes by default) is the bound the
  seal lemma assumes of every writer (docs/catalog-and-mvcc.md "Sealed
  hours"), so a writer lagging by more than that has already broken the
  assumption. It reaches a sealed hour only once its lag exceeds the seal
  margin, `max_flush_lifetime + clock_skew_allowance + fold_safety_margin`
  (1h20m by default). The watermark subtracts that margin from the folder's
  clock, so a smaller lag still lands in an unsealed bucket. Past the margin
  the writer publishes a commit for bucket H after wall time has sealed it,
  while its own clock shows no `max_flush_lifetime` violation.
  `CreateIfAbsent` does not consult the seal boundary, so the publish
  succeeds and the record is invisible to non-token queries the same way as
  the folder-fast case above, until a HEAD rebuild. ADR-1685 decides a
  writer-side refusal for this direction, and it is shipped: a flush whose
  raw clock reading lags the observed store time by more than
  `clock_skew_allowance` is refused with the retryable `Abandoned` (503), its
  rows re-buffer, and `clock_lag_refused` counts it, with
  `clock_lag_unchecked` counting flush-open attempts that had no observation
  to check against. Three paths still reach the publish above. Two are the
  residuals the ADR states: a process with no observation yet flushes
  unchecked, and a store (or proxy) whose own `Date` header is wrong misleads
  the check in the direction of its error. The third is deliberate: on the
  `Shutdown` and channel-close drains, once the enforced passes are exhausted,
  the drain makes up to `MAX_FLUSH_ALL_PASSES` further passes with the check
  bypassed, publishing rather than dropping rows buffered mode had already
  acknowledged, counting `clock_lag_bypassed_at_shutdown` (see docs/ingest.md
  and the ADR-1685 teardown amendment). `/metrics` renders all three counters
  as `ravel_ingest_clock_lag_refused_total`,
  `ravel_ingest_clock_lag_unchecked_total`, and
  `ravel_ingest_clock_lag_bypassed_at_shutdown_total`. Those three paths
  still publish, so this direction still needs its
  after-the-fact detector, the scheduled
  seal-divergence scrubber (`services/ravel-server/src/scrub.rs`,
  `run_seal_divergence_tick`). That tick re-lists sealed commit records and
  diffs them against the snapshot, and a late slow-writer commit surfaces as
  a `missing` entry (`SealDivergenceReport::missing`, exported as the
  `ravel_scrub_seal_divergence_total` counter). It runs on the scrub tick,
  one hour by default (a `--scrub-period` under one hour shortens it), not
  on the fold cadence. It runs only in a process that runs the maintenance
  loop (`--mode maintain`, and `--mode all` without `--disable-maintenance`),
  on the process that owns shard 0 of a signal, and covers the maintained
  signals (metrics, logs, spans). A deployment with no such process, such as
  one made only of `gateway`, `query` and `all --disable-maintenance`
  processes, runs no scrub task, so nothing detects this case there.
- The operator-asserted seal sits beside that exception. `ravel-cli catalog
  fold --writers-stopped` and `ravel-cli load --fold-after-load` seal through
  the current hour (the fold's hour, or the latest ingest hour the load
  wrote) instead of waiting for the seal margin, on the operator's assertion
  that no writer for the tenant and signal will publish into that hour or
  any earlier one (docs/catalog-and-mvcc.md "Operator-asserted seal"). The
  loader does not write into an hour it finds sealed: with
  `--fold-after-load`, a load whose current ingest hour the logs HEAD has
  already sealed is refused before any row is read or any object written.
  After its own fold, the load reads back the snapshot of the HEAD that fold
  left and checks that every commit it published is in it, as a level-0
  entry or replaced by a compaction or rewrite whose parts the snapshot
  holds. It exits non-zero naming the hours, the count of missing commits
  and up to ten of them when one is not (for example because another fold
  sealed its hour while the load was writing and the load's own fold ran only
  after that hour's natural seal, or because a rewrite with no
  output parts or a retention tombstone removed it, which leaves no level-1
  entry to cover it), and also when that HEAD or
  one of its parts cannot be read, since coverage was then not checked. Any
  writer may publish into the asserted hours after the seal, whether a live
  server, another load, or a load run without the flag: it is not refused, and
  its commit succeeds. Every fold, the scheduled fold and a load's own fold
  included, holds an hour above its seal margin hour and at or below HEAD's
  watermark open, re-lists it, and folds any commit HEAD does not hold. Such a
  commit is therefore visible to non-token queries from the next fold tick
  until the hour's natural seal, `max_flush_lifetime + clock_skew_allowance +
  fold_safety_margin` (1h20m by default) after the hour ends. Only a commit
  that no fold picks up before that natural seal, because it lands after it or
  because no fold runs in between, is invisible to non-token queries the same
  way as the folder-fast case above, until a HEAD rebuild (see
  docs/guides/operations/troubleshooting.md "Rebuild the snapshot"). A
  `min_commit_token` read sees it either way.

The fold protocol (the CAS'd HEAD pointer, watermark computation, and how
each degraded path resolves) is in docs/catalog-and-mvcc.md.

## Recent-hours read path

`max_segments` (default 1,000,000) <!-- pin: const:max_segments --> caps only the sealed, below-watermark set a
resolve extracts from snapshot parts. Recent segments listed live above the
fold watermark and token-resolved segments from an explicit
`min_commit_token` are exempt from that cap, so a hot tenant's open hour and a
read-your-write query both stay queryable through the compaction-lag window
instead of failing on segment count. Their cost is bounded separately by a
per-query request budget that returns a typed `RequestBudgetExceeded` (HTTP
422), distinct from `TooManySegments`.

This changes only which segments are admitted into a resolved snapshot.
Visibility, ordering, erasure, and the listing-immediate freshness of the open
hour are unchanged. The admission seam that enforces it across both query
surfaces, and the end-to-end reachability test, are in docs/query-engine.md.

## Compaction protocol

Compaction is publish-then-supersede (ADR-0018): a run writes its L1
segments, then publishes one `CompactionRecord` with `CreateIfAbsent` naming
its exact input set. Nothing about the inputs is mutated or removed at publish
time; physical removal is a separate, later, horizon-gated step (see Deletion
and GC below). Guarantees:

- **Overlap harmlessness** makes every intermediate state query-correct
  without locking: as long as a compaction record's parts contain every
  sample of every input it names, a resolved snapshot that includes both the
  record's parts and some or all of its listed inputs produces the same result
  as one that includes only the parts, because query-time dedup collapses the
  duplicate candidates. No dedup runs at compaction time, and a reader may
  transiently see an L0 input and its L1 replacement together and still get
  exact answers. This is the atomicity-against-convergence distinction: the
  swap is not atomic, but it converges.
- **Record-count conservation** is enforced pre-publish (ADR-0048): the sum of
  `sample_count` over the input set must exactly equal the sum over the built
  parts, or the run aborts and publishes nothing. Compaction never dedups, so
  any inequality means the merge dropped or invented records.

The mechanism (racing-compactor resolution, `input_set_hash`, the dry-run
gate, and reconciliation of two legitimately-different input sets) is in
docs/catalog-and-mvcc.md.

## Online resharding

`shard_count` is changeable online, per generation, with ingest running
(ADR-0052). A reshard never moves, rewrites, or re-keys existing data: it
appends a new `(generation, shard_count, activation_hour)` entry to the
tenant's provisioning record, and only data ingested from `activation_hour`
onward routes with the new count. Guarantees:

- A query spanning the activation hour returns complete results from both the
  old and new shard ranges: the engine merges a series' samples from any set of
  segments by series identity, and the scan rule lists every written shard
  index for each hour.
- A writer during the transition either observes the new generation before it
  activates or fail-stops on record staleness; it never silently writes to the
  wrong shard set.
- No flush writes under a shard index the read side does not scan for the
  ingest hour it pins (ADR-1642 scan-set amendment), however long the flush
  was deferred. At flush open a shard checks its index against the scan rule
  for that hour, on the tenant's generation view trusted only as long as
  routing trusts it; outside the scan set it hands the rows to the tenant's
  current generation, and on a view it cannot trust it does not open the
  flush and keeps the rows until `max_flush_lifetime` has passed with no
  provisioning read succeeding since the hold began (a successful read
  restarts it), after which it drops them unwritten once a read issued after
  the hold was spent failed, or `max_flush_lifetime` more passed with no read
  confirming the view, or a teardown drain did not confirm it
  (acknowledgement case nine). A strict write still waiting on handed-back rows
  is answered `Abandoned` (503, outcome unknown) before the rows are sent:
  they are written by a target shard or, if none can take them, by the shard
  that held them. A target shard that is dead or condemned, or whose mailbox
  closes before the rows arrive, leaves them with the shard that held them,
  which retries. A hand-back a target accepted is written unless the target's
  actor panics before writing it, which loses its buffer as any shard death
  does, or the rows cannot merge into the target's buffer, which drops them
  with an ERROR: a metrics series id already buffered under another label
  set, or, for log records in the other buffer layout (row-major against
  columnar), which are otherwise converted and merged (ADR-5213 decision 6),
  a stream conflict or a row side that cannot be converted. Those log lines
  are counted by reason in `lines_refused_without_waiter`, rendered on
  `/metrics` as `ravel_ingest_lines_refused_without_waiter_total`, as a
  refused buffered write's are (see Buffered mode above). A shard closes its mailbox before its shutdown flush and absorbs
  every hand-back still queued into the buffers that flush writes.
  Nor does a late flush write under an hour its routing generation does not
  own (ADR-1642 generation-mismatch amendment): when one generation owns the pinned hour alone and routes
  at another shard count, the rows are handed to that generation's shards the
  same way, so every row of an hour the query planner treats as one
  generation's sits at that generation's index. Inside the activation
  overlap no generation owns the hour and the flush writes in place. Such a
  hand-back to a larger shard set may not wait for room, so a full target
  mailbox leaves the rows with the shard that held them, which retries; a
  target that is dead, condemned or closed cannot come back to take them, so
  that shard writes them in place on the flush that found it (the second
  exception below).
  Three exceptions remain:
  - A shutdown or channel-close drain that still cannot confirm the view after
    re-reading the provisioning record, or cannot reach a live shard of the
    current generation, writes the rows in place rather than drop them,
    unless a flush of theirs has already been held on an untrusted view for
    `max_flush_lifetime` with no provisioning read succeeding, in which case
    the drain drops them once its own bounded re-read did not confirm the
    view (acknowledgement case nine). When
    the target was not live the rows are known to be outside the scan set:
    stored but returned by no query, logged at ERROR with the tenant, shard
    and hour, and counted on `ravel_ingest_teardown_unscanned_writes_total`.
  - Rows handed back for an hour another generation owns are written in place
    when the hand-back cannot deliver them in these cases: at once, on any
    flush, when a target is not live (a larger shard set already drained or
    draining, a condemned log or span target, a dead metrics shard); for a
    full mailbox, on a teardown drain's bypass passes, on the last pass of an
    explicit drain (`flush_all`), and once a buffer's retries have waited the
    flush deferral cap, counted from its first failed hand-back or its
    queued-flush deferral, whichever is earlier. A strict write still waiting
    on rows written at the cap is answered `Abandoned` (503); one whose target
    was not live at the liveness check is still waiting and is acknowledged
    from the in-place write, and one whose target closed only at the send was
    already answered `Abandoned`. A drain bounds its work: at most four enforced passes,
    then one last pass on an explicit drain or at most four bypass passes on
    a teardown. An explicit drain can still return with such rows buffered,
    when its last pass is refused by the clock lag or regression check, finds
    no view it can trust, or finds the hour turned into a retired-index
    hand-back that cannot deliver; a later flush retries them. A teardown
    that cannot
    confirm the view, the first exception, can also write such rows without
    detecting the mismatch. Readers find these rows, since they are inside the
    scan set, but objects are immutable, so the hour stays pushdown-eligible
    with a series at two shard indices for good, and a distributed aggregate
    over that hour can differ from the single-node answer. The trace is a
    WARN line with the tenant, shard, hour and target count, and the counter
    `ravel_ingest_generation_mismatch_in_place_writes_total` on `/metrics`.
    Rows a binary without this rule wrote in place stay split the same way,
    and a rolling deploy keeps writing them until the last process running
    such a binary exits.
  - A writer or reshard-append clock skewed beyond the tolerated clock skew
    (one hour) can make the view's scan set wider than the true one.
- Commit tokens are unaffected: a token minted under any generation resolves
  forever, because token resolution reconstructs the exact key from the
  token's own fields and never consults `shard_count`. Read-your-write holds
  across a reshard in either direction.

The operator command, the activation lead-time floor, what a writer and a
reader each observe, and pre-reshard HEAD acceptance and rejection are in
docs/catalog-and-mvcc.md; see docs/ingest.md for the decrease-specific
straggler slack window.

## Deletion and GC

Every deletion of published data in Ravel is a durable transaction first (a
retention tombstone, a compaction record, or a rewrite record), then logical
exclusion from newly resolved snapshots, then physical removal by a sweep.
The one deletion with no record is orphan collection, which removes data
objects no commit record ever published; it is gated by age and by a fresh
re-listing of the commit records instead. Only a process that runs the
maintenance loop runs compaction, retention, the sweep, and the scrubber: a
`maintain` mode process, and an `all` mode process not started with
`--disable-maintenance`. A deployment with no such process deletes no
durable data. What it still deletes is mutable per-process and scratch
state, not published data: the admission reconcile's reap of dead ingest
processes' admission snapshots, and the scratch object an HTTP Parquet table
statement's bucket probe writes under `sys/pq-probe/`
(docs/deletion-and-gc.md).

A retention tombstone in a sealed part that carries key-index leaves is
excluded logically by listing its hour in the part's `retired_hours`
(docs/catalog-and-mvcc.md "Retired hours"): no snapshot resolved from the
HEAD of the fold that observed it yields a segment of that hour, on either
key-index tier. That HEAD still names the hour's objects until the part
re-encodes or leaves HEAD, so their physical removal waits for it.

The guarantee this document is normative for: **no object a referenced
snapshot still names is ever deleted by retention or by the superseded-input
sweep.** Three gates hold it together. The protection-horizon interlock (a
validated, deployment-wide config fence) bounds a reader against the record
that made an object deletable. The HEAD-referenced-snapshot delete blocker
keeps the current HEAD snapshot safe. The unnamed-since marker gate (ADR-1133)
keeps a pinned in-flight reader's snapshot safe: a candidate HEAD no longer
names is deleted only once `max_query_duration + head_cache_ttl +
4 * clock_skew_allowance` has passed since a sweep, reading its clock after
the HEAD GET, first found it unnamed, which outlasts every query with a
validated deadline that could have pinned an earlier HEAD naming it, including
one served a cached HEAD and a Flight SQL ticket redeemed on another process.
Retention still completes and is not permanently blocked: the marker is never
rewritten, so folds do not restart its window. That is the
safety-against-liveness pair: safety is that nothing a live snapshot names is
removed; liveness is that retention nonetheless finishes and reclaims storage.

The marker gate rests on `clock_skew_allowance` bounding every clock involved
in either direction: the sweeper that writes a marker, the sweeper that
deletes, every query process, and every process that mints or redeems a Flight
SQL ticket. It holds in full only once every maintain process runs a build
with the gate and `sys/gc` is at format version 2, which stops older sweepers
from starting (docs/guides/operations/maintenance.md). It does not cover
readers that carry no validated deadline: the fold, the scrubber, compaction,
an erasure rewrite, `ravel-cli export` (which resolves once and has no
deadline), and the bench harness. A resolve that falls back to listing because
the HEAD GET failed pins no HEAD and stays bounded by `protection_horizon`
alone.

The sweep rules with their preconditions and anchors, the delete-blocker
behaviour, the timing, and the selective subject erasure staging are in
[deletion and garbage collection](deletion-and-gc.md).

## Selective subject erasure

Selective subject erasure (a GDPR/CCPA/DSAR request naming a *subject*, a
label or attribute value scattered across many hour buckets, shards, and
tiers) is predicate-granular deletion built on the same durable-transaction,
logical-exclusion, physical-removal shape as every other deletion. Query
exclusion is immediate and cache-tight: no query whose snapshot resolves after
the request ack returns matching records, from store or any cache tier, and
in-flight queries drain within the query deadline, the engine's enforced query
timeout, 11 min <!-- pin: const:query_deadline --> by default. That deadline is a distinct quantity from
`max_query_duration`, the GC protection budget it fits under, 1 h <!-- pin: const:gc.max_query_duration --> by default:
the first is what the engine cancels a query at, the second is how long the
sweeps keep an input readable for a query that pinned it. Sizing a drain
window uses the first. The erasure stage bounds are a guarantee, not a target:

| Stage | Guarantee | Worst-case bound (defaults) |
|---|---|---|
| Query exclusion | No query whose snapshot resolves after the request ack returns matching records, from store or any cache tier | immediate; all in-flight queries drain within the query deadline, the engine's enforced query timeout, 11 min <!-- pin: const:query_deadline --> by default, validated at startup against `max_query_duration`, the GC protection budget it fits under, 1 h <!-- pin: const:gc.max_query_duration --> by default |
| Rewrite complete (`.done`) | Every record that existed when the request was acknowledged is gone from every live commit-record segment a snapshot resolves, verified through the catalog resolver, and the catalog HEAD of the tenant and signal that the check read names no snapshot entry for an object the request's rewrites superseded; for a request that has a rewrite, that HEAD is also present at a version different from the HEAD this maintain process first read after it listed each live rewrite record heading a chain of a bucket where a chain the check gates holds the request, other requests' records included, so an absent HEAD never completes such a request; and, when that HEAD names a metrics rollup manifest, the manifest lists no stale day that the request's scope covers (its window, or every day without one): no such day whose source ingest-hour range holds a bucket the check judges and one of whose hours has a coverage digest other than the one that HEAD's own snapshot entries give (ADR-4747, metrics rollup amendment; no code path of this build creates the first such HEAD), which is judged for every pending metrics request, whether or not a rewrite record names it (ADR-4747, rollup scope correction), and not for logs or spans, whose HEAD names no manifest; all three HEAD conditions skip a bucket holding a retention tombstone, which the check passes before it reads HEAD; when the check has to read HEAD, a HEAD-named snapshot part or the HEAD-named rollup manifest and cannot, `.done` is withheld. A bucket still open at the ack is covered once it seals: completion waits for that seal and the rewrite that follows it rather than excluding the bucket. Records ingested after the ack are outside the request's scope. Snapshot entries, part headers, and name postings hold no string label or attribute value, so they are free of matching string values, and derived datasets are a query-time stage with nothing durable, so they are free of matching records; the per-part `.cstat` column-statistics objects are the exception the pass does not cover, because for a tenant with a `STR` or `BYTES` typed attribute column they hold that subject's own column value, and for a tenant with an `I64` or `BOOL` typed attribute column they hold that column's exact min and max, its per-value dictionary with a count per value (kept only for a segment with at most 10,000 distinct values, and droppable to fit the object's byte ceiling), and for `I64` its exact sum, from which that subject's value can be read verbatim or recovered, so a compliance lock on the catalog family costs an erasure obligation there rather than only a reclamation delay (object store contract, "Required bucket configuration", "A lock on the catalog family"); HEAD's copy of the key-index slice bounds, each inner bound an indexed `key8`, that key less one, or a cut between two keys that narrows each to an interval, is another carrier the pass does not cover, kept on every HEAD version until that version is removed (same section). The guarantee covers numeric values too (ADR-4628, question 6a; ADR-0064, declared-column stamp amendment): a retained stamp on a commit record, a compaction record or a snapshot entry holds the min and max of each declared `I64` and `BOOL` column and can hold its sum and zero count too, and a sum can recover an erased value, so the same catalog-keyspace `R` modifier applies to a tenant with any declared `I64` or `BOOL` column, through its replaced `.csnap` parts, with the bound the contract states for `.cstat`; a locked commit or compaction record's stamp goes with the record, inside `max(bound + E_v, R)` | `erasure_rewrite_deadline`, default 72 h<!-- pin-allow: no manifest key: ERASURE_REWRITE_DEADLINE_NS in crates/ravel-maintain/src/erasure_rewrite.rs -->; a pending request older than this raises an alarm metric. The wait for a bucket open at the ack is bounded by `max_ingest_lag` + one bucket span + `max_flush_lifetime` + `clock_skew_allowance` (4 h 5 min with defaults), well inside that deadline. A request whose rewrites superseded an object the HEAD the check read still names also waits until a fold re-lists that hour (docs/catalog-and-mvcc.md, "Fold reconcile pass"). The erasure pass queues that hour for the scheduled fold of the pair, in the same maintain process, on every pass that finds it, and one fold re-lists at most 168 queued hours (`frontier_reconcile_max_hours`), so N such hours take about N / 168 folds, a wait the terms above do not include. In a maintain process with no scheduled fold (`--disable-fold`), the wait for an hour outside the fold's reconcile window lasts until the retention-frontier band reaches the hour, an operator fold names it (`ravel-cli catalog fold` with `--refold-from-hour` and `--refold-to-hour`) or an operator rebuilds HEAD, and with no fold of that hour the request stays pending past the deadline. A request held by a stale rollup day waits for a HEAD whose manifest no longer lists that day, which the next fold that writes a HEAD publishes, and one held by an unreadable rollup manifest waits until the manifest is readable or HEAD names another one or none; the deletion of the superseded inputs ends neither wait, and neither has a bound here |
| Physical bytes gone from the bucket | Superseded inputs swept. A pre-rewrite part's `.cstat` is on a separate path: it stays referenced, and so unsweepable, while the live HEAD still names that part | `.done` + `protection_horizon` (default 25 h 5 min<!-- pin: const:gc.default_protection_horizon -->: `max_query_duration` + `grace` + `clock_skew_allowance` = 1 h + 24 h + 5 min) + up to two full-sweep intervals (`interior_reverify_ns`, default 6 h <!-- pin: server:--maintain-interior-reverify --> each, ADR-1133). The superseded-input sweep reaches an interior hour only on the full sweep, not on every maintain tick: the first full sweep past the horizon writes the input's unnamed-since marker, and the delete waits for the first full sweep at which that marker is older than the pinned-query window (`max_query_duration` + `head_cache_ttl` + 4 * `clock_skew_allowance` = 1 h + 30 s + 20 min), which with defaults is the next one. In general that second term is one full-sweep interval plus the window rounded up to a whole number of full-sweep intervals. With defaults, about four and a half days end to end (72 h + 25 h 5 min + 12 h). Retention is not on this cadence: a tombstoned bucket awaiting its sweep is re-evaluated every maintain tick, so its delete trails the window by at most one tick. A scoped compliance lock on a superseded input's commit record does not stop the sweep's delete, which lands as a delete marker; the locked version stays in storage until both its retain-until `R` (a time) has passed and noncurrent-version expiry has fired, `E_v` after the delete, so that record's physical-removal bound is `max(bound + E_v, R)`. For a tenant with a `STR` or `BYTES` typed attribute column, or with an `I64` or `BOOL` one, the stale `.cstat`, with its `.csnap` part and `.kidx` leaves, is deleted by the catalog sweep once HEAD no longer names it and it is older than `protection_horizon`. For a `.done` written under the completion check's HEAD conditions, the HEAD that stops naming the request's superseded objects is written before the `.done`, so this path ends by `max(T_done, T_w + protection_horizon) + S`, plus `E_v` on a versioned bucket, where `T_done` is the `.done`'s `completed_unix_ns`, `T_w` the stale object's `last_modified` and `S` one interval of the catalog sweep, which runs on each maintain tick (5 min by default), not a full-sweep interval. No bound counted from `.done` is stated for an hour whose bucket holds a retention tombstone, which the check passes before it reads HEAD (ADR-4747, fold race amendment, Residuals item 18), or for a `.done` written without the HEAD conditions (the paragraph after this table); for those the bound counted from the reconcile stands, `max(T_f, T_w + protection_horizon) + S`, plus `E_v` on a versioned bucket, where `T_f` is when the fold reconciles that hour (or HEAD is rebuilt). There is none while a legal hold covers catalog keys (ADR-4747 decision (c)), and the path is open-ended under a Maintain IAM policy predating the catalog deny narrowing, which refuses the sweep's first catalog delete every pass; the bound under a lock and the IAM ceiling are in the object store contract's "Required bucket configuration", "A lock on the catalog family" |
| Physical bytes gone from query-node disk caches | Non-durable local copies aged out | sweep + disk-tier entry max-age (24 h); or immediately, by deleting cache directories (ADR-0046: a node with its cache directory deleted mid-flight answers every query correctly) |

A `.done` written by v0.37.0 or earlier, or by an older maintain process
during a rolling upgrade, was written on the served-set check alone,
without the catalog HEAD conditions of the Rewrite complete (`.done`) row,
so the refold of its hours can come after it. For such a `.done` the
catalog bound of the row Physical bytes gone from the bucket counts from
that refold, as the object store contract states, not from the `.done`,
and nothing on the `.done` says which rule wrote it. A `.done` is written
under the HEAD conditions once every maintain process serving the store
runs a build that applies them (ADR-4747, Consequences, and its fold race
amendment, Residuals item 15).

The alarm metric for `erasure_rewrite_deadline` is
`ravel_maintain_erasure_requests_past_deadline`, the count of requests still
pending past the deadline, beside
`ravel_maintain_erasure_oldest_pending_request_age_seconds`; each request's
age runs from its acknowledgement on the maintenance clock, and the shipped
rule `RavelMaintainErasureRequestPastDeadline` fires when the count is above 0.
The 72 h is a fixed threshold, not a configurable setting.

The mechanism behind these bounds (the durable predicate record, the
rewrite-and-supersede pass, the `.done` completion gate, the modifiers that
extend the bounds, and the scope and interactions with index, analytics, and
replica state) is in [deletion and garbage collection](deletion-and-gc.md).
