# Deletion and Garbage Collection

Mechanism, not guarantee. The guarantee these mechanics implement, that no
object a referenced snapshot still names is ever deleted by retention, is
stated in [the consistency model](consistency-model.md#deletion-and-gc), which
is normative for it. This page is how that guarantee is achieved, plus the
timing and preconditions of every sweep rule.

Only a process that runs the maintenance loop runs compaction, retention, the
sweep, and the scrubber: a `maintain` mode process, and an `all` mode process
not started with `--disable-maintenance`. A deployment with no such process
deletes no durable data: its L0 segments accumulate unmerged, retention
windows have no effect, and nothing reclaims storage. It still deletes
mutable per-process and scratch objects: a `gateway` or `all` process's
admission reconcile reaps the admission snapshots of dead ingest processes,
and the bucket probe of an HTTP Parquet table statement in a `query` or
`all` process deletes the scratch object it wrote under `sys/pq-probe/`. See
docs/guides/operations/maintenance.md.

## The sweep and its anchors

Deletion of published data is always a durable transaction first (a
retention tombstone, a compaction record, or a rewrite record), then logical
exclusion from new snapshots, then physical removal via a sweeper. Orphan
collection, which removes objects no commit record ever published, has no
record to anchor on and is gated by age and a fresh re-listing instead (the
first rule below). Orphan collection does not delete the object outright: it
moves it to a `quarantine/` prefix for a second horizon and a reaper deletes it
only after that, so a small out-of-band commit-record loss below the
mass-orphan breaker's thresholds is recoverable rather than permanent
(ADR-0058 amendment; see the orphan-GC section below). One sweeper component implements all rules below; all are
stateless per pass and restartable from zero, and every delete is
idempotent. Reader leases are not implemented; the one `LeaseCheck` that
protects anything is legal hold (ADR-0042 decision 2), and the "legal hold"
and "lease check" preconditions below are that check. The first four rules anchor on
durable timestamps (never wall-clock at sweep time); `protection_horizon
>= max_query_duration + grace + clock_skew_allowance` and `grace`
(default 24 h<!-- pin: const:gc.grace -->) are shared across those four. The fifth rule (idempotency
marker) anchors on the marker's own `<ingest_hour>` instead, and its own age
gate carries a forward-skew tolerance the other four don't need (see below the
table).

**Legal hold blocks deletes per delete batch** (ADR-0042, the delete-batch
re-read amendment). A legal hold whose set record was durable before a delete
batch re-read the hold set is honored by that batch; every delete batch
re-reads the hold set immediately before its first delete, and a batch that
cannot read it deletes nothing. The batches are a superseded chain group, a
retention bucket, a shard's orphan quarantine moves, a shard's quarantine
purges, a signal's erasure-request (`.dreq`) deletes, a signal's catalog
object deletes, a signal's idempotency-marker deletes, a shard's unreferenced
`l1/` part and `cidx/` count-index deletes, an alert retention pass's deletes and one hour of
query-audit retention deletes. Planning earlier in the pass reads the tick's
hold snapshot, except the erasure-request sweep's chain-hold observation,
which joins the snapshot with one re-read of its own ("The hold is read off
the superseded-input sweep" below); the
delete itself is judged from the batch's own read. A hold
written after a batch's re-read and before its delete requests return is not
honored by that batch. A failed re-read is counted on
`ravel_maintain_legal_hold_refresh_failures_total` and the pass goes on to
its next batch.

`protection_horizon`, `grace`, `max_query_duration`, `max_flush_lifetime`, and
`head_cache_ttl` are not per-process knobs each component sets independently.
They are recorded once, deployment-wide, in the durable object `sys/gc` at the
bucket root (ADR-0050 section 4 and its sys/gc version 2 amendment). Format
version 1 records no `head_cache_ttl`, and readers take the compiled default
(30 s<!-- pin: const:catalog.head_cache_ttl -->); format version 2 records it (ADR-1133 decision 4). A build reads both
and refuses any other version. The first process to touch a fresh bucket bootstraps
`sys/gc` from the maintain defaults via `CreateIfAbsent` (the defaults satisfy
`protection_horizon >= max_query_duration + grace + clock_skew_allowance` by
construction; a racing loser re-reads the winner's object, so a fresh bucket
never fails startup). Bootstrap always writes version 1, so a new build does
not lock older ones out of a fresh bucket. Only `ravel-cli gc-config set`
mutates it, enforcing the constraint at write time and swapping with
`CasVersion`; `set --head-cache-ttl` writes version 2, and `set` without the
flag keeps the stored version and its recorded TTL. Every mode then validates
itself against `sys/gc` at startup and refuses to start on a real violation:
maintain's configured horizon and grace must equal the stored values, and the
stored horizon must cover its clock-skew allowance and its compaction lifetime
(the two maintain-startup checks below); a query
engine's deadline must be `<= max_query_duration`, and the HEAD cache TTL its
catalog runs on `<= head_cache_ttl`; a Flight SQL ticket-TTL ceiling must be
`<= protection_horizon - grace`. `ravel-cli maintain sweep` reads `sys/gc` the
same way and sweeps on its protection horizon, grace and maximum flush
lifetime, and gates its superseded-input deletes on its `max_query_duration`
and `head_cache_ttl` through the pinned-query window (ADR-1133, below), as the
server's maintenance loop gates both its retention and superseded-input deletes. A process that can
read a bootstrapped `sys/gc` and finds a real violation does not start; there is
no "assume defaults" path, because assumed defaults are precisely the
cross-process drift this object exists to prevent.

## The GC/reader interlock

**The GC/reader interlock is this validated config, and it is a real fence.**
The four horizon-gated rules below enforce a
reader's pinned snapshot purely by `protection_horizon` arithmetic against a
durable anchor; there is no store-side lock on the objects a live reader holds.
What makes that arithmetic sound against a sweeper whose clock disagrees is the
`clock_skew_allowance` term in the constraint. A reader holds a resolved
snapshot for at most `max_query_duration`. A sweeper deletes an anchored object
once its own clock reads `now >= anchor + protection_horizon`; if that clock
leads true time (and the reader's) by up to `clock_skew_allowance`, the sweeper
reaches its threshold that much early in true time. So the horizon must budget
for both: the reader's full hold **and** the sweeper's lead, with `grace`
absorbing any residual. The bound

```text
protection_horizon >= max_query_duration + grace + clock_skew_allowance
```

is exactly that budget. The `clock_skew_allowance` is not stored in `sys/gc`:
it is a per-process input to the constraint, supplied from the sweeper's
`CompactorConfig::clock_skew_allowance_ns` (default 5 min<!-- pin: cli:gc-config set:--clock-skew-allowance -->), and each process
that deletes validates its own value against the stored ones (point 2 below).
A stored copy would not bind a sweeper configured with another value. The fence is
enforced at two choke points, and needs both to be sound against the sweeper
that actually deletes:

1. **Write time.** `ravel-cli gc-config set` (the single `sys/gc` mutation path,
   `ravel_maintain::set_gc_config`) refuses fail-closed any config that does not
   meet the bound, taking the skew from the CLI's `--clock-skew-allowance`, and
   the bootstrap defaults meet it by construction. A skew-uncovered horizon
   cannot be written in the first place.
2. **Maintain startup.** The write-time skew and the running sweeper's
   `CompactorConfig::clock_skew_allowance_ns` are independent knobs: a
   deployment could write `sys/gc` with a 5 min skew while running sweepers
   configured with a *larger* one, leaving the durable horizon skew-uncovered
   for the process that actually deletes (the write fence alone does not
   close this). So at maintain startup the
   server RE-ASSERTS the same bound with the skew taken from THIS running
   sweeper's config (`ravel_maintain::validate_maintain_skew`, called from
   `maintain::spawn` on the shipping `start` -> `spawn` -> `run_loop` path,
   before any delete). A violation fails closed: `spawn` returns
   `GcConfigError::MaintainSkewUncovered` and the sweep loop is never entered, so
   startup fails before any listener binds rather than let the sweeper delete a
   pinned snapshot. (The must-match check `validate_maintain` cannot catch this
   on its own; it only requires the configured horizon and grace to EQUAL the
   stored values, and the skew term is in neither field.) `ravel-cli maintain
   sweep` runs `validate_maintain` and `validate_maintain_skew` against its own
   `clock_skew_allowance` the same way, and refuses before it sweeps.

The same two choke points hold a second bound on the horizon, the premise the
pinned-query window's one marker per record rests on (ADR-1133, its
compaction-lifetime amendment):

```text
protection_horizon >= max_compaction_lifetime + 4 * clock_skew_allowance
```

A compaction or rewrite run that could still publish over a record's inputs
must do so before the sweeper finds that record past its horizon, and a run
past `max_compaction_lifetime` abandons without publishing. `gc-config set`
refuses a horizon below the bound with `GcConfigError::CompactionLifetimeViolation`,
against this build's compiled `max_compaction_lifetime` (1 h, no flag) and the
CLI's `--clock-skew-allowance`. At maintain startup
`ravel_maintain::validate_maintain_compaction_lifetime` re-checks it against
the running process's own `CompactorConfig::max_compaction_lifetime_ns` and
`clock_skew_allowance_ns`, beside `validate_maintain_skew` in both
`maintain::spawn` and `ravel-cli maintain sweep`, and a violation
(`GcConfigError::MaintainCompactionLifetimeUncovered`) refuses before any
delete. The defaults (a 25 h 5 min <!-- pin: const:gc.default_protection_horizon --> horizon against a 1 h 20 min bound) pass.

Because both fences hold, a skew-uncovered horizon can neither be written nor
run against. The horizon on its own does not keep a pinned reader safe: it is
anchored on the record that made an object deletable, and says nothing about
when HEAD stopped naming the object. The retention and superseded-input rules
therefore also wait for the pinned-query window (ADR-1133, "The pinned-query
window" below), and with it, **no reachable sweeper config can delete an object
a covered pinned reader still holds**. Residual not covered by the config
fence: a sweeper whose *real* clock skew exceeds its OWN declared
`clock_skew_allowance` (a mis-measurement of the hardware, not a config
mismatch the startup re-assert now catches), or a query that runs longer than
the declared `max_query_duration` (the query engine's own deadline enforcement,
validated `<= max_query_duration` at startup, is what keeps the latter honest).
The pinned-query window rests on a stronger reading of `clock_skew_allowance`
than the horizon does: it must bound, in either direction from true time,
every clock the window's argument uses, which is the sweeper that writes a
marker, the sweeper that deletes, every query process that resolves HEAD, and
every process that mints or redeems a Flight SQL ticket. No startup check
measures a clock offset. All of these are mis-declarations of the deployment's
own parameters, not gaps a correctly declared config leaves open.

## Sweep rules

| rule | targets | preconditions (ALL must hold) | anchor |
|---|---|---|---|
| orphan (first implementation, ADR-0010 §11; batched re-verify and breaker, ADR-0048 decisions 4-5; quarantine, ADR-0058 amendment) | data object with no commit record | age > grace + max_flush_lifetime (default 1 h<!-- pin: server:--gc-max-flush-lifetime -->); record absence re-verified by one fresh LIST shared by every candidate in the pass; the mass-orphan circuit breaker not tripped (or deliberately overridden). A candidate that clears these is moved to `quarantine/`, not deleted | object last_modified |
| quarantine reaper (ADR-0058 amendment) | a `quarantine/<original key>/q<ns>` object an orphan pass moved out of the live keyspace | age since the quarantine timestamp embedded in the key > quarantine_horizon (default 7 days<!-- pin: const:gc.quarantine_horizon -->); a key whose `/q<ns>` segment does not parse is skipped, never deleted | quarantine key's own `/q<ns>` timestamp |
| superseded input (ADR-0018, HEAD-reachability gate ADR-0020) | L0 commit records + data objects named in a compaction or rewrite record's input list; a whole superseded predecessor record together with the parts it names, whether a rewrite record or a version 2 compaction record supersedes it; an erasure-dominated version 2 compaction record with its parts, in the chain group of the rewrite that dominates it; an erasure-dominated version 1 compaction record (one a single live rewrite's effective inputs cover in full) with its parts, in the rewrite's chain group, or the group over a raw-L0 rewrite's own inputs, ahead of the chain's own records; with each record's parts, the count index its field 12 names (ADR-5255 decision 8) | now >= record.created_unix_ns + protection_horizon, for the rewrite or version 2 record the chain group is entered from, or for the newest dominated version 1 record the group holds when that is newer; the live catalog HEAD snapshot names none of the objects the delete would remove (delete blocker, see below; a count index is named by a part header's `count_indexes` reference whose hour that part's HEAD reference does not list in `retired_hours`); the unnamed-since marker keyed by that record matches it and `observed_unix_ns + max_query_duration + head_cache_ttl + 4 * clock_skew_allowance <= now` (pinned-query window, see below); no legal hold on any key of the chain group. The group's objects are deleted, then its marker; the record the group is entered from is not in the group | compaction, rewrite or version 2 record created_unix_ns; for the window, the marker's observed_unix_ns |
| unreferenced part | `l1/` object, or `cidx/<shard>/<ingest_hour>/` count index (ADR-5255 decision 8), referenced by no compaction or rewrite record in its bucket (an index is referenced by a record's field 12) | a compaction record OR a retention tombstone exists for the bucket (a tombstone makes future compaction impossible, so a record-less part can never be re-referenced); age > grace + max_compaction_lifetime; the branch condition (non-reference, or record-absent-and-tombstoned) re-verified immediately before delete | part last_modified |
| retention (ADR-0019, HEAD-reachability gate ADR-0020) | everything in a tombstoned bucket, every key a LIST of its `cidx/<shard>/<ingest_hour>/` prefix finds included, named by a record or not, tombstone deleted last | now >= tombstone.retired_at_ns + protection_horizon; the live catalog HEAD snapshot names no object inside the bucket, by an entry or by a part header's `count_indexes` reference whose hour that part's HEAD reference does not list in `retired_hours` (delete blocker, see below); the bucket's unnamed-since marker matches the tombstone and `observed_unix_ns + max_query_duration + head_cache_ttl + 4 * clock_skew_allowance <= now` (pinned-query window, see below); bucket LIST-verified empty (its commit prefix holds only the tombstone, and its `l1/` and `cidx/` prefixes nothing), then the marker deleted, before the tombstone itself is deleted | tombstone retired_at_ns; for the window, the marker's observed_unix_ns |
| orphan unnamed-since marker (ADR-1133 decision 6) | `t/<tenant_hash>/<signal>/maint/unn/<shard>/<ingest_hour>/<stem>.unn` whose tombstone or record is gone | run by every deleting pass that gated a retention or superseded candidate, and by every full sweep pass (`sweep_shard`), per shard, as one signal-wide LIST of `maint/unn/` spanning every shard (the gate's LIST when that pass already ran one) plus one anchor HEAD for each listed marker the pass did not gate, write or delete; the anchor the key names is absent; `observed_unix_ns` older than `protection_horizon` on the sweeper's clock; a key that does not parse as a marker key is counted and skipped, never deleted, and a body that does not decode is counted and left; an anchor HEAD, marker GET or marker DELETE that fails is counted and the reap moves on to the next key | the marker's observed_unix_ns |
| idempotency marker (ADR-0051 §5; logs and spans only, run once per signal rather than per shard) | `t/<tenant_hash>/<signal>/idem/<keyhash32>.<ingest_hour>.idm` marker object | marker's `<ingest_hour>` older than `now_hour - idem_dedup_window_hours - IDEM_MARKER_FORWARD_SKEW_TOLERANCE_HOURS`; a key that fails to parse as `<keyhash32>.<ingest_hour>.idm` is skipped, never deleted | marker key's own `<ingest_hour>` |
| alert retention (ADR-1688; tombstone-free, alerts shard only, see "Alert signal retention" below) | an L0 commit record under the tenant's alerts commit prefix, then the data object it names | `alert_retention_window_ns` nonzero; the tenant's alert state memo readable and its watermark hour (clamped to the sweeper's own hour) at or above the expiry floor's hour; the record's ingest hour strictly below that watermark; max_event_ts older than now - window and now >= created_unix_ns + protection_horizon; its max_event_ts not the `ts_ns` of any record the memo holds; the legal-hold lease check clear | record max_event_ts and created_unix_ns |

## HEAD-referenced snapshot delete blocker

**A HEAD-referenced snapshot blocks retention deletion (ADR-0020).** The
protection-horizon arithmetic above bounds a *pinned in-flight reader* against
the current snapshot's history; it does not on its own prove that the *current*
HEAD snapshot has stopped naming the bucket. A retention tombstone is written at
its own bucket's ingest-hour key, which is the tenant's retention window
behind the fold watermark, so it lands far outside the fold's fixed
near-watermark reconcile window. To close the gap, the physical retention sweep,
before deleting anything in a bucket, loads the `(tenant, signal)` HEAD and the
snapshot part(s) whose hour range covers the bucket's ingest hour, and refuses
the delete if any snapshot entry names an object inside the bucket (same shard
and ingest hour). Nothing is deleted and the tombstone is left in place, so
bucket-wide exclusion still holds and a later sweep finishes the job. The block
is cleared by the fold: its retention-frontier reconcile pass re-lists the
snapshot-named hours at or approaching the tenant's retirement frontier (derived
from the tenant's durable retention window and the protection horizon, bounded
per fold and carried across folds), observes the out-of-window tombstone, and
drops the bucket from the next published snapshot. Once HEAD no longer names the
bucket, the sweep proceeds. Together these guarantee that **no object a
HEAD-referenced snapshot still names is ever deleted by retention**, while
retention still completes (it is not permanently blocked). Without the
blocker, a query that resolved a stale snapshot naming an already-deleted
object would fail permanently with `SnapshotInvalidated` (503).

**The superseded-input sweep is gated the same way.** The same blocker, the
same three answers, and the same per-pass cache apply to a compaction or
rewrite record's superseded inputs, with the question asked per object rather
than per bucket: after a compaction or a rewrite the snapshot legitimately
names the output parts sitting in the same bucket, so only the specific objects
a delete would remove may be tested. The horizon alone is not enough there for
the same reason it is not enough for retention. A selective-erasure rewrite
record can land in any sealed hour, including one both the fold's fixed
reconcile window and its retention-frontier band miss, and the snapshot part
covering that hour then keeps naming the pre-rewrite inputs. An input the live
HEAD still names is held for a later pass instead of deleted, and the pass
reports how many objects it held under each of the three reasons, summed on
`/metrics` as `ravel_maintain_superseded_inputs_held_total` with
`reason="named"` for an object HEAD still names, `reason="unreadable_head"`
for a HEAD, covering part or unnamed-since marker that cannot be read, and
`reason="pinned_window"` for an object HEAD no longer names whose marker has
not yet aged past the pinned-query window (below).

A rewrite record can itself be superseded by a later rewrite applying a
different erasure request, so the objects one delete unit covers are a whole
supersession chain, not a single record's own outputs. The gate is asked over
the entire chain at once, down to the raw inputs the oldest generation
superseded: a HEAD naming anything in the chain holds all of it. Asking per
generation would clear on a stale HEAD, which names the raw inputs rather than
any generation's outputs, and would delete a record while the inputs it erased
a subject out of were still resolvable. A version 2 compaction record on a
rewrite's chain is a link, not an end: the chain continues to the record it
re-encodes, so a rewrite over a version 2 record reclaims that record's
predecessor too.

A version 2 compaction record supersedes the compaction record it re-encodes,
and the sweep reclaims that predecessor, with its parts, as a chain group of
the same kind, entered from the version 2 record at the head of the chain and
followed to its end: over C3, C2 and C1, the group entered from C3 holds C2
and C1. It is gathered only once the version 2 record's protection horizon has
passed, the HEAD gate decides it whole, and a legal hold on any key in it holds
all of it. It holds no raw input: those are the version 2 record's own inputs,
copied verbatim, and the input rule decides them exactly as for any compaction
record. A version 2 record naming a record that is not present reclaims
nothing.

A version 2 record whose predecessor a present rewrite record also supersedes
is dominated: its parts re-encode the pre-erasure data. A rewrite that names
it directly reaches it on its own chain walk; otherwise no record on the chain
names it, so it joins the chain group of the rewrite whose chain reaches the
record it names, and is deleted with its parts under that group's horizon,
HEAD gate and hold. A HEAD that still names its parts holds the whole group,
and with it every erasure request the live rewrite applied and every one the
group's records applied. Dominated records are deleted ahead of the chain's
own records and newest first, so a crash between two deletes never leaves one
undominated. A dominated record whose predecessor is already gone joins the
group of the rewrite whose chain ends at that same absent key, even when that
group holds nothing else; one that no group takes is logged and counted in the
pass's `dominated_records_unattached`, not skipped silently.

In a bucket whose version 2 supersession does not resolve (a cycle, a chain
past the depth bound, or a version 2 record whose inputs differ from the
record it names), which records a version 2 record supersedes is not known. A
rewrite's chain group there that reaches a version 2 record reclaims nothing,
not even the records above the link: the group is one unit, and deleting its
upper records would leave the rest resolvable with nothing naming them as
erased. The pass reports that chain as held: the rewrite's applied requests,
and the bucket as a truncated one, since the refused walk collects no request
a rewrite between it and the link applied. A chain walk that passes the depth
bound the catalog's resolve applies, or that revisits a record, is refused and
reported the same way in any bucket. A refused chain is contained to its own
bucket: the pass returns normally and still reclaims, or observes, the shard's
other buckets. Every pass refuses these chains when it walks them, but only
the observing pass walks every rewrite's chain: a deleting pass skips a
rewrite still inside its horizon and every record below it. No observing pass
walks a version 2 head's chain, and it needs none: that chain holds only
compaction records, and a compaction record applies no erasure request, so a
refusal there cannot hide a request a `.dreq` waits on. So the erasure-request
sweep decides only from an observing pass it runs itself, which sees every
refused chain, and takes no deleting pass's holds in its place.

A rewrite record landing outside both the fixed reconcile window and the
frontier band is not left to wait indefinitely for one of those two passes to
eventually cover its hour: `Catalog::fold_with_refold_request` (the
ADR-0063 amendment) takes a caller-supplied set of ingest hours and re-lists
them in the same fold call, closing the gap on demand instead of on a
schedule. Two senders supply those hours. The first is the maintain-role
sweep: each tick hands the hours it held because the live HEAD still names
their superseded inputs to the scheduled fold of the pair, through an
in-process queue, when the process runs the scheduled fold and owns shard 0
of the pair, and therefore folds it. Only that process sweeps the pair,
every shard of it, so a hold on any shard reaches the fold
(docs/catalog-and-mvcc.md, "Targeted re-fold requests"). The second is the
erasure pass, which runs in the same process and sends through the same
queue the hours whose HEAD entries hold back a pending erasure request's
`.done` (ADR-4747 decision (a) rule 1; "The stages in detail" below). The
same send also carries the hours whose HEAD entries keep a completed
request's `.dreq` past its horizon, which the erasure-request sweep at the
end of the pass reports (ADR-4747, "A `.done` already written"; "The hold
is read off the superseded-input sweep" below). A
fold that does not advance the watermark (nothing newly sealed beyond the
previous watermark) still runs the targeted pass whenever the request names hours,
leaving out only the hours an operator-asserted seal holds open
(docs/catalog-and-mvcc.md, "Operator-asserted seal"). Such a fold loads the
whole snapshot, lists one bucket per shard of each hour it re-lists, and
publishes one HEAD at the same watermark only when an entry changed or an
hour retired; otherwise it is a no-op that still reports the hours it
re-listed. A requested hour no snapshot entry names is not listed and not
counted. With an empty request such a fold returns before loading the
snapshot. The queue keeps a request after a no-op fold that reconciled none
of its hours, and removes it after any fold that is not a no-op or that
reconciled at least one of them, so the hand-off does not wait for another
sweep. A request whose hours no snapshot entry names therefore stays queued,
and costs that snapshot load on each fold, until a fold that advances the
watermark removes it. Each fold takes at most `frontier_reconcile_max_hours`
of the pair's oldest queued hours, the most it reconciles, and the rest stay
queued for the pair's next fold that advances the watermark or reconciles
them. A request lost with the process on restart, evicted from the full
queue, or cut past an entry's 1024-hour cap is sent again by the next sweep
pass that finds the hold, or by the next erasure pass that finds HEAD still
naming a superseded input. `FoldReport`'s `refold_hours_reconciled` field
reports the count, and is `0` on a plain `Catalog::fold` call, on a first
fold or a rebuild, and on any request naming only hours the pass did not
reach: hours another pass lists this fold, held-open hours, or hours no
snapshot entry names (docs/adrs/0064-selective-subject-erasure.md, the
no-op carve-out, which ADR-4747 owner question 1 narrows to a fold given an
empty request).

HEAD read failures are explicit. An **absent** HEAD is NOT a block: with no
snapshot naming anything, the sweep proceeds (ADR-0020: the catalog index is a
pure optimization; a missing HEAD degrades to listing). A HEAD, or a covering
part, that is **present but unreadable** (undecodable, checksum/blake3 mismatch,
an unsupported newer format, a HEAD-named part that is missing, or a snapshot
entry whose identity fields do not fit the shape a fold writes) blocks the
sweep **fail-closed**: non-reachability cannot be proven from data that cannot
be read, and a wrongly-permitted delete is unrecoverable while a delayed one is
not. HEAD and each covering part are read at most once per sweep pass (cached
across the pass's buckets and, for superseded inputs, across the pass's
records), never once per bucket or once per input. A pass that finds nothing
past its horizon reads neither.

### The pinned-query window (ADR-1133)

A clear HEAD answer is not yet a delete. A query resolves one HEAD and reads
what it names until its deadline, and a resolve can be served a cached HEAD
for up to `head_cache_ttl` after the fold replaced it, so a query that pinned
a HEAD naming the candidate can still be reading it after HEAD dropped it. The
first pass that finds a retention or superseded candidate past its horizon and
unnamed writes an **unnamed-since marker** with `CreateIfAbsent` (an
`AlreadyExists` reads the existing marker back): one per tombstoned bucket at
`<signal>/maint/unn/<shard>/<ingest_hour>/retire.unn`, and one per chain group
at `.../<record file stem>.unn`, keyed by the record the group is entered
from. Its body records `observed_unix_ns`, the writing sweeper's clock read
after the HEAD GET that found the candidate unnamed has returned, and the
identity of the tombstone or record it was written for (kind, key, its
`retired_at_ns` or `created_unix_ns`, and its store version). The candidate
is deleted only once

```text
marker.observed_unix_ns + max_query_duration + head_cache_ttl + 4 * clock_skew_allowance <= now
```

on the deleting sweeper's clock; until then the gate answers
`SnapshotBlock::PinnedWindow`, counted per pass as `blocked_by_pinned_window`
(retention) and `superseded_held_by_pinned_window` (superseded inputs). The
window covers a query with a validated deadline: `head_cache_ttl` for the
cached resolve, `max_query_duration` for the query, `2 * clock_skew_allowance`
for a Flight SQL ticket minted on one clock and redeemed on another, and
`2 * clock_skew_allowance` for comparing the marker writer's clock with the
deleting sweeper's. Nothing rewrites a marker, so folds that rewrite HEAD
every hour do not stall the sweep.

- **A marker counts only for its anchor.** One whose anchor identity does not
  match the current tombstone or record is deleted and replaced, and the
  window restarts.
- **A re-named candidate restarts its window.** A pass that finds HEAD naming
  the candidate again deletes its marker.
- **Any doubt blocks.** A marker GET, PUT or DELETE error, a body that does
  not decode, or a superseded group whose anchor record the pass did not read
  blocks the delete as `SnapshotBlock::Unreadable`. A retention tombstone that
  cannot be read fails the retention pass for that bucket instead, before any
  marker is read or written. An absent or unreadable HEAD keeps the answer
  above, except that a clear answer still needs an aged, matching marker.
- **Order.** Retention deletes the bucket's objects, verifies the bucket
  empty, deletes the marker, then the tombstone. The superseded sweep deletes
  every object of every group under one marker, then the marker; a marker a
  group not deleted whole still needs is kept.
- **Scope.** Only the retention and superseded-input sweeps write markers,
  never for the alerts signal, whose records no catalog HEAD names. A dry run
  writes none and reports what a deleting pass would decide at that instant.
  The erasure-request sweep's observing pass reads markers and never writes or
  deletes one: a chain with no marker, or one inside its window, holds the
  `.dreq`.
- **Cost.** One PUT per candidate lifetime, one GET of the body per pass while
  the window runs (cached for the pass), and one DELETE when it goes. The
  gate's signal-wide LIST of `maint/unn/` runs once per shard pass that gates
  an unnamed candidate, and once per deleting shard pass that finds a named
  one (to delete a re-named candidate's marker): once per shard pass, not
  once per `(tenant, signal)`. The orphan reaper reuses that LIST, and adds
  one anchor HEAD for each listed marker the pass did not gate, write or
  delete. A marker carries no tenant data and the sweeps do not consult legal
  holds before deleting one.

The idempotency-marker rule's age gate subtracts
`IDEM_MARKER_FORWARD_SKEW_TOLERANCE_HOURS` (1 h) from its lower bound, the
same tolerance `ravel_ingest::idempotency::read_marker` grants on its own
upper bound: this protects a reader whose clock lags the sweeper's by up
to that much from ever finding a marker gone that `read_marker`'s own
window would still call a Hit.

## Orphan GC

- Orphan GC (data objects with no commit record) considers only objects
  with last_modified age > grace + max_flush_lifetime. Writers abandon any
  flush older than max_flush_lifetime and never publish it afterward; the
  interlock is what makes orphan deletion safe (ADR-0010 §11). A pass runs
  in three phases: candidate selection over one listing of the shard's
  data objects, checked against the shard's commit-record identities from
  one initial commit-prefix LIST; one fresh, read-after-write consistent LIST of
  that same commit prefix, shared by every surviving candidate, dropping
  any whose identity now appears (the batched re-verify, ADR-0048 decision
  5, one extra LIST per pass, not one per candidate); then the
  mass-orphan circuit breaker gate below; then, for every surviving
  candidate, a move to quarantine (see "Quarantine and the second horizon"
  below), never a direct delete. The breaker is all-or-nothing: a
  tripped, non-overridden breaker quarantines zero candidates that pass.
- **Candidate selection's initial listing runs on the full-sweep cadence, not
  every maintain tick.** That listing is the one phase of a
  pass that cannot be hour-scoped (L0 data keys carry no ingest-hour
  component), so it would otherwise re-list the whole shard's `l0/`
  data prefix on every maintain tick (default 300 s<!-- pin: server:--maintain-interval-secs -->) even though rules 2 and
  3 already list only the tick's zone-scoped hours. `ravel-maintain`'s
  per-tick sweep runs candidate selection only on the tick a full sweep
  is due -- the same cadence memo (`MaintainMemo::full_sweep_due`,
  `interior_reverify_ns`, default 6 h<!-- pin: server:--maintain-interior-reverify -->) that already governs when rules 2 and
  3 fall back to their own unscoped pass. Every other tick skips candidate
  selection entirely: no LIST of the `l0/` data prefix, and that pass's
  orphan and breaker figures (deleted, quarantined, quarantine-refused, and
  the breaker fields) are reported as zero rather than a value carried over
  from the last tick that did run it. Those zeros mean "the rule did not
  run", not "the rule looked and found nothing", and the two are
  indistinguishable from the counts alone, so the report records which pass
  it was and a consumer that keeps a last-observed-value gauge must not
  publish the skipped kind. The `ravel_maintain_orphans_present` and
  `ravel_maintain_orphans_withheld` gauges are therefore written only by a
  pass that ran the rule: they report the last completed orphan pass and are
  refreshed once per full-sweep interval rather than reset to zero by every
  tick in between. Publishing the zeros would silently disable the
  `orphans_present > 0 for 12h` alert
  (`docs/guides/operations/troubleshooting.md`), since on the defaults 71 <!-- pin-allow: derived: all but one of the 72 ticks of 5 min in one 6 h full-sweep interval --> of
  every 72 ticks skip the rule. The per-pass counters
  (`orphans_quarantined`, `orphans_quarantine_refused`, `quarantine_reaped`,
  and the breaker-trip counter) are unaffected: a skipped pass adds zero,
  which is the truth about the events it performed. The quarantine reaper
  runs on the full-sweep cadence too: it is a different
  rule over the separate `quarantine/` prefix, but it runs only on a pass that
  ran candidate selection, so the breaker's hold on it cannot be stepped
  around by the next tick (see "A tripped breaker holds the reaper" below).
  Objects already quarantined keep aging out, one full-sweep interval at a
  time rather than one tick at a time, which moves the effective second
  horizon later by at most one full-sweep interval and never earlier.
- The mass-orphan circuit breaker (ADR-0048 decision 4) trips when a
  pass's surviving candidate count is at least `orphan_breaker_min_count`
  (default 50<!-- pin: const:gc.orphan_breaker_min_count -->) AND exceeds `orphan_breaker_max_ratio` (default 0.10<!-- pin: const:gc.orphan_breaker_max_ratio -->) of
  the shard's listed data objects; both conditions must hold, so a tiny
  shard's small orphan count never trips on ratio alone, and a genuinely
  mass orphan population trips regardless of shard size. This shape (many
  record-less objects appearing at once) is the signature of commit
  records lost out-of-band, not routine cleanup: the same physical delete
  that is safe for a handful of true orphans would be permanent data loss
  if applied to a shard whose commit records vanished by accident. A
  tripped pass deletes nothing and halts, but the halt is not a latch on
  the underlying loss: the predicate is recomputed from live counts on
  every pass, with no memory of a prior trip, so a shard can stop tripping
  while the missing commit records are still missing. Two distinct
  mechanisms produce this: dilution, where new well-recorded writes to the
  same shard lower the orphan ratio below `orphan_breaker_max_ratio` even
  though the orphan count itself hasn't changed (55 orphans among 500
  objects trips at 11%; 200 further writes with no data loss give 55/700 =
  7.9%, which does not trip, and the 55 still-orphaned objects are
  deleted); and partial restoration, where an operator restores some but
  not all of the missing records and the remaining candidate count crosses
  below `orphan_breaker_min_count` (55 orphans trips; restoring 6 leaves
  49 candidates, under the default floor of 50<!-- pin: const:gc.orphan_breaker_min_count -->, so the pass stops tripping
  and deletes the other 49 before they were restored). An operator relying
  on the breaker to hold a shard open until every missing record is back
  is relying on a guarantee the code does not provide: the only durable
  way to stop deletion is to restore records (or use
  `CompactorConfig::force_orphan_gc` deliberately in the other direction,
  see below) before the next pass runs, not to assume the trip persists.
  The breaker also has three scope limits, known and deliberate rather than
  fixed by design: it evaluates one (tenant, signal,
  shard) in isolation, with no cross-shard or cross-tenant aggregation, so
  loss spread thin across many shards can stay under every shard's
  threshold; it never trips below `orphan_breaker_min_count` regardless of
  ratio, so small-shard total loss is always deletable; and because it
  only trips once the ratio exceeds `orphan_breaker_max_ratio` (10%), up
  to that fraction of a large shard's objects is deletable in a single
  pass without ever tripping. An operator can still deliberately force a
  pass through a trip via
  `CompactorConfig::force_orphan_gc`, a one-shot flag the server itself
  never sets. The other two sweep rules are unaffected by a tripped
  orphan breaker and still run, since they are anchored on durable records
  an operator or compactor deliberately wrote, never on record absence.

### Quarantine and the second horizon (ADR-0058 amendment)

The breaker catches mass loss but, by design, lets small or thinly-spread
loss through: fewer than `orphan_breaker_min_count` candidates, or a count
under `orphan_breaker_max_ratio` of a large shard, does not trip it (the
three scope limits above). Deleting those candidates at the first horizon
would make an out-of-band commit-record loss below the thresholds permanent,
with no recovery window and nothing paging. Orphan GC therefore does not
delete a candidate at all. It moves each surviving candidate to a `quarantine/`
prefix and a separate reaper deletes it only after a second horizon:

- **The move is copy-first, delete-second.** An object store has no atomic
  rename, so the move is a copy (`get` the bytes, `put` them under
  `quarantine/<original key>/q<quarantined_at_ns>`) followed by a delete of
  the live key. The copy always precedes the delete, so a crash or a store
  fault between the two leaves the bytes in at least one location, never
  none. A candidate whose copy fails is left live and counted as refused
  (`ravel_maintain_orphans_quarantine_refused`), and the live delete never
  runs for it; the candidate is retried on the next pass. The `put` is an
  overwrite, which makes a retry idempotent within one pass. It is not
  idempotent across passes: the destination key embeds that pass's timestamp,
  so a crash between the copy and the live delete leaves the object live and
  the next pass writes a second copy under a different `/q<ns>`. That
  duplicate is self-cleaning, because the reaper collects each copy on its own
  horizon, and the live object is never deleted while no copy of it exists.
- **The quarantine key carries its own timestamp.** The trailing `/q<ns>`
  segment records when the object was quarantined, taken from the injected
  clock. The reaper reads the second horizon from that segment, not from the
  copy's store `last_modified`, so the horizon is deterministic and does not
  depend on the store preserving a copy's modification time. The whole
  original key is preserved verbatim (strip the `quarantine/` prefix and the
  `/q<ns>` segment) so an operator can copy the bytes back to their original
  key to recover.
- **The reaper is the only place orphan-GC'd data is physically deleted.**
  It lists `quarantine/t/<tenant_hash>/<signal>/l0/<shard>/`, and for each
  object whose embedded timestamp is more than `quarantine_horizon_ns`
  (default 7 days<!-- pin: const:gc.quarantine_horizon -->) behind the clock, deletes it. A key whose `/q<ns>`
  segment cannot be parsed is skipped, never deleted (fail-closed: an
  unreadable age is treated as not-yet-expired). It runs on the same pass as
  orphan GC's candidate selection, so on the full-sweep cadence
  (`interior_reverify_ns`, default 6 h<!-- pin: server:--maintain-interior-reverify -->) rather than on every maintain tick,
  whole-shard like orphan GC itself (quarantine keys are not hour-bucketed),
  and is stateless and idempotent.
- **A tripped breaker holds the reaper.** A pass whose mass-orphan breaker
  tripped reaps nothing, whatever the quarantine ages say. A loss that grows
  over time reaches the breaker's thresholds days after it started, so
  reaping on such a pass deletes the copies taken while it was still small.
  The two horizons are therefore chained, not independent, and they are
  chained because both run on the same pass: a pass that skipped candidate
  selection never evaluated the breaker, so it reports not-tripped
  structurally, and reaping there would delete on the next tick exactly what
  the trip just held. Tying the reaper to candidate selection's cadence makes
  the hold hold by construction, with no breaker state persisted between
  passes. A `force_orphan_gc` override is not a trip and still reclaims.
- **The event is visible in the logs and on `/metrics`.** A pass counts
  objects quarantined (equal to the retained `orphans_deleted` count of
  candidates removed from the live set), refused, and reaped, and emits a
  `warn`-level tracing event for each nonzero count. `/metrics` renders all
  three per signal as `ravel_maintain_orphans_quarantined_total`,
  `ravel_maintain_orphans_quarantine_refused_total` and
  `ravel_maintain_quarantine_reaped_total`. The observability guide lists
  what `/metrics` exposes.

The cost is storage plus transfer. A quarantined object occupies the bucket
for the second horizon before it is reclaimed, and the `quarantine/` prefix
would leak without the reaper, which is why the reaper is part of the
mechanism, not a follow-up. The request cost per candidate is a full-object
GET and a full PUT on top of the live-key DELETE, run serially with no cap
on candidates per pass, and the reaper
adds one LIST per swept unit per full-sweep interval: it runs on the pass
that ran candidate selection, not on every tick. The thin-spread record
loss this feature exists for is also the expensive case, because it moves
those bytes twice through a single maintain tick. The per-pass
unboundedness is an acknowledged open item, not a property anything
enforces. `force_orphan_gc` (the breaker override) still quarantines rather
than deletes, so even a forced pass keeps the recovery window.

## Superseded input and unreferenced part

- Superseded-input and unreferenced-part deletion never depend on reader
  leases or on removing an input before its compaction record is durable;
  the horizon bounds how long a pinned query can still need an input,
  together with the HEAD delete blocker and the pinned-query window for
  superseded inputs, and orphan-GC-style convergence handles crash remnants (a
  compactor that died mid-publish leaves record-less parts, which the
  unreferenced-part rule collects once old enough).
- Superseded-input deletion is gated on HEAD reachability exactly as
  retention is (ADR-0020, "HEAD-referenced snapshot delete blocker" above),
  asked per object rather than per bucket. The horizon bounds a pinned
  in-flight reader; it does not prove the *current* snapshot has stopped
  naming the input. An input a part named by the live HEAD still references
  is skipped, and the record that superseded it stays in place so the next
  pass retries. A superseded predecessor record and the parts it names are
  held or deleted together: dropping the record while a still-named part is
  held would leave that part unreferenced, and the unreferenced-part rule
  would then collect it and undo the hold.
- **An input is superseded only where the record a query reads names it.**
  When two compaction records in one bucket name overlapping input sets, the
  resolver picks one authoritative record per overlap group and serves every
  input the winner does not name as a raw segment. The sweep applies that same
  choice: a losing record's inputs count as superseded only where the winner
  also names them, so an input only a loser names is left in place, because
  that raw object is where a query still reads those rows from. Deleting it on
  the strength of the losing record alone would turn duplicated rows into
  missing rows. The losing record's own parts are served from nowhere, but
  they stay referenced for as long as the losing record exists, and no rule
  removes a losing record today: the sweep reclaims neither, so an overlap
  leaves the loser's parts in place as a bounded storage cost. A record a
  present version 2 record supersedes is excluded like a loser but is
  reclaimed (above). While it is present, an input counts as superseded only
  where an authoritative record names it both with and without that
  supersession applied, since excluding the predecessor can hand its overlap
  group to another record.
- **A rewrite record outlives every input it superseded.** A whole
  supersession chain, from the live record back to the raw inputs its oldest
  generation superseded, is one indivisible delete unit: the HEAD gate decides
  it all at once, and within a pass the superseded inputs and each
  generation's parts are deleted before the records that superseded them,
  oldest generation first. A record is the only durable statement that a
  subject was erased out of a particular set of inputs, so a record that
  disappeared while one of those inputs remained would leave that input
  present with nothing naming it as erased.
- **The legal-hold gate decides a chain group as a whole, never part of
  one.** Every key in the group, the raw inputs, each generation's parts, and
  each generation's records, is checked against `LegalHoldCheck` before
  anything is deleted, first against the tick's snapshot and then against
  the hold set the group re-reads before its first delete; if a hold protects
  any one of them the whole group is skipped for this pass and nothing in it
  is deleted. Hold scopes are per
  prefix, so a hold covering a shard's data prefixes but not its commit
  prefix would otherwise let one pass delete a chain's records while the
  input bytes those records account for survive. The pass counts each
  skipped group, summed on `/metrics` as
  `ravel_maintain_superseded_groups_held_by_legal_hold_total`.
- A held input costs storage until the fold reconciles its hour or an
  operator rebuilds HEAD; nothing else about the hour changes, and every
  query over it keeps resolving normally. That is the deliberate trade
  against the alternative, a permanently failing query.

## Count indexes (ADR-5255 decision 8)

A count index lives at
`t/<tenant_hash>/<signal>/cidx/<shard>/<ingest_hour>/<input_set_hash16>.<blake3_16>.cidx`,
a sibling of `l1/`, and is named by the compaction or rewrite record that
publishes it (record field 12). It is deleted by the rules that delete the
output's parts, each extended to that one key; there is no rule of its own.
Count indexes exist for the logs signal only (ADR-5255 decision 1), so every
`cidx/` LIST below runs on the logs signal and on no other: alerts, audit,
metrics, profiles and spans issue the requests they did before.

- **Unreferenced.** The unreferenced-part rule lists `cidx/` beside `l1/`
  and deletes an index key no record in its bucket names, under the same
  conditions as a part: a record or a retention tombstone in the bucket, an
  age above `grace + max_compaction_lifetime`, and the branch re-verified
  before the delete. This covers a crash between the index PUT and the
  record, and the loser of two builders of one bucket. A key under `cidx/`
  that does not parse as `<ingest_hour>/<16 hex>.<16 hex>.cidx` is logged and
  skipped by this rule. Retention deletes any key under a tombstoned
  bucket's `cidx/<shard>/<ingest_hour>/` prefix, whatever its name.
- **Superseded.** The superseded-input rule deletes a superseded record's
  index in the same chain group as the record's parts, after them and before
  the record. The HEAD-reachability blocker reads the `count_indexes`
  references of the live part headers as well as their entries. A reference
  whose ingest hour the HEAD's reference to that part lists in
  `retired_hours` is not counted, as resolve does not count that hour's
  entries.
- **Retention.** Retention LISTs `cidx/<shard>/<ingest_hour>/` and deletes
  every key there, whether a record names it or not, after the L1 segments and
  before the tombstone. The verifying LIST before the tombstone delete
  includes that prefix, so a crash after the record delete leaves the index
  for the next pass to find by LIST rather than by a record.
- **Refused LIST.** A `cidx/` LIST the store refuses with access denied
  (`StoreError::AccessDenied`) does not fail the pass. The unreferenced rule
  deletes the parts it finds and no index. Retention deletes the bucket's
  records, data objects and L1 segments, and keeps the tombstone when either
  its first `cidx/` LIST or the verifying one was refused. The pass logs one
  warning and adds one to `ravel_maintain_count_index_list_refused_total` per
  (tenant, signal, shard). Every other error fails the pass as before. The
  kept tombstone hides the bucket from queries and keeps it in reach of the
  next retention pass, which lists `cidx/` again. Once the LIST is allowed,
  that pass deletes every index there and then the tombstone, so a refusal
  strands no index past its bucket's tombstone.
- **Legal hold.** Index deletes go in the same delete batches the hold gate
  checks: the retention bucket, the superseded chain group and the shard's
  unreferenced-part batch. A hold over the bucket's `cidx/` prefix holds the
  whole retention bucket and the whole chain group, as long as the `cidx/`
  LIST is allowed: when it is refused, retention judges only the keys it
  listed, so a hold scoped to `cidx/` alone does not stop the bucket's record
  and data deletes. Held index keys are still never deleted then, since the
  refused LIST names none, and the tombstone stays. The prefixes
  `shard_hold_scopes` returns (and `ravel-cli hold` writes for a shard) are
  `l0/`, `c/` and `l1/` only, and holds already written keep that form. A
  shard hold protects that shard's count indexes through the `l1/` prefix
  check: the unreferenced-part rule judges an index by its own key and by the
  `l1/<shard>/<ingest_hour>/` prefix of the same tenant, signal, shard and
  hour, in the pass snapshot and in the batch's re-read, and a hold on either
  keeps it. The retention bucket and the chain group are held through the
  tombstone, records and parts beside the index.
- **Erasure completion.** ADR-4747 rule 1 gains no clause: completion's HEAD
  check reads entries only, and the fold writes a part's index references
  from the same live records as its entries. `.done` does not wait for the
  old index's physical deletion (ADR-4747 rule 2).

Deletion bounds (ADR-5255 decision 8, amending ADR-4747 decision (e)):

| Stale index | Deleted by | Bound |
|---|---|---|
| Named by a superseded compaction or rewrite record | the superseded-input rule, with that record's parts | `.done` + `protection_horizon` + up to two full sweeps (row 1's bound) |
| Unreferenced (a crash before its record, or a builder race's loser) | the unreferenced-part rule | `max(T_write + grace + max_compaction_lifetime, T_first_record) + S_full`, where `S_full` is the full-pass interval (`DEFAULT_INTERIOR_REVERIFY_NS`, 6 h); about 31 h after the write at the defaults (24 h <!-- pin: const:gc.grace --> grace + 1 h `max_compaction_lifetime` + 6 h, derived in ADR-5255) |

Compaction, `migrate`, the erasure rewrite and the force-2 re-encode
(`--reencode-compaction-parts`) of a logs output write an index, and a
record naming it, only with `count_index_build` on and with `didx` active
(ADR-5255 decisions 6, 8 and 12). `ravel-server` sets `count_index_build`
for the maintenance loop by default (`--count-index-build`). In `ravel-cli`
only `maintain migrate --reencode-compaction-parts --count-index-build` sets
it, for the re-encode alone and off by default. Compaction, `migrate` and the force-2 re-encode also need
`compaction-record` active at 3, and the erasure rewrite a `rewrite-record`
ceiling of 2. The erasure rewrite builds its index over the rows it keeps,
so an erased row is not counted, and its record names it at version 2. The
force-2 re-encode builds its index over its re-encoded parts, and its
superseding compaction record names it at version 3; without the index that
record is version 2. The only command that runs it is `ravel-cli maintain
migrate --reencode-compaction-parts`, which publishes the index only with
`--count-index-build`; the server's maintenance loop does not run the
re-encode. For both rewrites the superseded output's
index leaves with that output's parts under the superseded-input rule. The
writer PUTs the index `CreateIfAbsent` before the record. When that PUT
answers that the key exists, it HEADs the key once the record is published
and PUTs it again if it is absent; that
check is not atomic with the unreferenced rule, so a record can still name
an index that rule deleted, which reads `missing` and scans. The loser of a
record race HEADs the index the winner's record names and leaves its own,
when its key differs, to the unreferenced rule. The server's maintain loop
and the `ravel-cli` maintain commands run these rules today, so on a store
written by a default build the logs `cidx/` prefixes are empty, the extra
LISTs find nothing and no delete outcome changes.

## Retention sweep order

- Retention sweep deletes in a fixed order: L0 commit records, compaction
  records, L0 data objects, L1 segments, count indexes (every key under
  `cidx/<shard>/<hour>/`), the bucket's unnamed-since marker,
  then the tombstone last. The marker and the tombstone go only after a
  verifying LIST of `c/<shard>/<hour>/` (must contain only the
  tombstone by then), `l1/<shard>/<hour>/` and `cidx/<shard>/<hour>/` (both
  must be empty). Any residue found by that LIST, or a `cidx/` LIST refused
  with access denied (see "Count indexes" above): leave the marker and the
  tombstone in place and retry on the next pass. The marker sits under `maint/`, outside the
  bucket's commit prefix, so that LIST never sees it. Expiry evaluation reuses the bucket's already-decoded
  commit and compaction records (no footer reads needed), taking
  max(max_event_ts) across both.
- Observing a tombstone invalidates that bucket's cached commit and
  compaction records (the trigger ADR-0010 §10 promises).
- The retention window a sweep applies to a bucket is resolved by a single
  precedence, the same one the fold applies (ADR-0078): the durable per-tenant
  retention window wins when set, otherwise the deployment default, where the
  deployment default is the per-tenant deployment override if one is configured
  and the deployment-wide default otherwise. So a durable per-tenant record
  overrides both deployment settings. The sweep reads that durable record from
  object storage under the same key and through the same decoder the fold uses,
  so the sweep and the fold always resolve the same window for a tenant. This
  agreement is required, not incidental: the two passes run independently, and a
  sweep using a shorter window than the fold would tombstone an hour the fold's
  snapshot still names and whose retention-frontier reconcile never drops,
  leaving the physical sweep blocked on the HEAD-referenced-snapshot delete
  blocker on every pass.
- Retention is durable and irreversible: raising a tenant's retention
  window after a bucket is tombstoned never resurrects it. A token whose
  bucket is tombstoned never resolves as `unsatisfiable token`; the data was
  retired on purpose, not lost to a race. What it adds to the snapshot
  follows step 5 of docs/catalog-and-mvcc.md, "Snapshot resolution by
  listing": nothing when its commit record is absent, while a present record
  can still add its own level-0 input.
- A store NotFound on a segment pinned by a running query surfaces as
  SnapshotInvalidated; the frontend re-resolves and retries once before
  failing the query.

## Alert signal retention (ADR-1688)

`Signal::Alerts` is outside the maintained signals the maintenance tick loops
over, so nothing compacts it and the ADR-0019 tombstone flow above never runs
on it. That flow must also stay off it: the alert evaluator's fold refuses any
entry under the alerts commit prefix that is not a commit or compaction
record, so a tombstone there would break the fold. Its history is bounded by a
separate sweep that
the worker owning the tenant's `(alerts, 0)` unit runs on the ordinary
maintenance tick.

- **The sweep is tombstone-free and hard-scoped.** It lists the alerts shard's
  commit prefix, skips a record whose ingest hour already proves it is not
  expired, and deletes an expired, past-horizon record's commit record before
  the data object it names, so no reference ever dangles. The window is
  `alert_retention_window_ns` (`--alert-retention`, default 90 days<!-- pin: server:--alert-retention -->), an age on
  the transition's own timestamp.
- **Each alert identity's current-state record is kept whatever its age.** The
  keep set is read from the tenant's alert state memo: its watermark hour and
  the `ts_ns` of every record it holds, which equals that record's commit
  `max_event_ts_ns`. An expired record whose `max_event_ts_ns` is in the set is
  kept, and no record at or above the watermark hour is deleted, since the memo
  is complete only below it. A shared `ts_ns` can only make the sweep keep
  more. After a sweep the prefix holds at least every transition inside the
  window plus one current-state record per identity (records under a legal
  hold, inside the protection horizon, or at or above the watermark hour can
  survive too), and a cold-start fold over it yields
  the same latest record per identity as a fold over the unswept history.
- **No usable memo means no sweep for that tenant that tick.** The driver
  clamps the memo's watermark hour to its own clock's hour before using it,
  which can only lower it. It counts each skip under
  `ravel_alert_retention_skipped_total{reason}`, whose reasons the
  [observability guide](guides/observability.md#alert-retention-skips-ravel_alert_retention_skipped_total)
  enumerates. A tenant with no memo and no alert commit records is neither
  swept nor counted.
- **`--alert-retention 0` turns off the retention sweep and its memo read
  only.** A nonzero window shorter than one hour plus the memo's seal margin is
  refused at startup, since the watermark could never reach the floor.
- **The alerts shard gets the orphan sweep whatever the window.** A crash
  between the retention sweep's record delete and its data delete leaves a data
  object no commit record names, and the evaluator abandons a transition whose
  write outlived `max_flush_lifetime`, leaving the same. The same tick runs the
  shard sweep over the alerts shard, so orphan GC quarantines those under the
  rules above. A mass-orphan breaker trip there counts under
  `ravel_maintain_orphan_breaker_tripped_total{signal="alerts"}`.
- **The alerts shard sweep is skipped for a tenant with no alert objects.**
  Unless that tick's memo read or the absent-memo listing of the alert commit
  prefix already found an object, the driver first lists the tenant's whole
  alert keyspace (`t/<tenant_hash>/a/`) and the quarantine mirror of it
  (`quarantine/t/<tenant_hash>/a/`), one bounded listing each, and skips the
  sweep only when both come back empty. The commit prefix alone is not enough:
  an orphan data object sits under `l0/` beside an empty `c/`, and the
  quarantine reaper still has copies after orphan GC moved the last live
  object. Every rule the sweep runs lists under one of those two prefixes, so
  both empty means every rule would find nothing, and an object written after
  either listing is younger than every age gate the sweep applies, so skipping
  that tick defers no work the sweep could have done. A gate listing that fails
  has not shown the keyspace empty, so the sweep runs.
- The sweep's outcome (records and data deleted, records kept, and those kept
  only as current state) is a log line, not part of the per-signal maintenance
  report or safety metrics.

## Selective subject erasure (ADR-0064)

Everything above destroys whole objects at bucket
granularity (age-based retention, supersession, orphan GC). Selective subject
erasure (a GDPR/CCPA/DSAR request naming a *subject*, a label or attribute
value scattered across many hour buckets, shards, and tiers) is
predicate-granular deletion built on the same three-step shape every other
deletion in Ravel has: a durable transaction first, logical exclusion from new
snapshots second, physical removal third. The mechanism is a durable erasure
request, immediate query-time exclusion, then an asynchronous
rewrite-and-supersede pass in Maintain, then the existing horizon-gated
physical sweep. The stage bounds this mechanism achieves are a guarantee and
live in [the consistency model](consistency-model.md#selective-subject-erasure).
See the lifecycle diagram:
[diagrams/erasure-lifecycle.svg](diagrams/erasure-lifecycle.svg).

An erasure request is submitted under the Admin credential
(`ravel-cli erase submit`) and lands as a durable, immutable predicate record
at `t/<tenant_hash>/<signal>/del/<request_id>.dreq` (`CreateIfAbsent`). The
predicate is a conjunction of exact-match label/attribute matchers plus an
optional event-time range; v1 predicates are equality-only (exact semantics by
default). The `CreateIfAbsent` ack timestamp is `t = 0`, the point from which
every bound is measured.

What a matcher tests depends on the signal: series labels for metrics; for
logs, a record's own attributes or its merged resource, scope and record
attributes (a record attribute wins on a key collision); for spans, the
span's attributes, which already merge resource and scope at ingest. A column
copied from a declared log body path (ADR-5699) is not an attribute, so no
matcher tests it, like the body it was copied from. Declaring a path that holds
personal data makes a second copy of that data, and a rewrite that drops a
record drops its body and the copy together: the rewrite reads the columns, and
the statistics over them, from the bodies of the records it keeps
(`an_erasure_rewrite_leaves_no_copy_of_an_erased_body_value`,
`crates/ravel-maintain/tests/rlog6_body_path_backfill.rs`). Only a
string value matches. Query-time exclusion and the rewrite apply the same
rule, so a subject named only in a log record's resource or scope attributes
is dropped by the rewrite and stays erased after the request is swept
(ADR-0064, attribute scope amendment).

That guarantee covers a bucket whose rewrite for the request ran on a build
with this rule (0.35.0 onward). Builds before it matched log record
attributes only. A bucket such a build already rewrote for a request
is skipped as already applied, even while the request is still pending, and
keeps the records that build did not match; they are served again once the
request is swept. For a logs request whose subject can appear in a resource
or scope attribute and that ran on an earlier build, submit a new request
with a new id for the same subject: its rewrite drops those records.

### Erasure under IPCrypt

Under an IPCrypt policy ([ingest.md](ingest.md#pseudonymization-ipcrypt)) the
stored value is the address's ciphertext, so a matcher that names the address
would match nothing. `ravel-cli erase submit --ipcrypt-config <file>` takes the
file ingest ran with, plus the top-level `--tenant-hash-key-file`, and
encrypts for the caller (ADR-2993 decision 8):

- A matcher whose key has a rule for `--signal` carries that rule's ciphertext
  of its value. The matcher key is submitted as written. A value that is not
  an address is submitted unchanged.
- On the metric signals the rule lookup sanitizes the matcher key, but series
  labels are matched exactly (ADR-0064), so a metric matcher must name the
  label as stored. A series received over Remote Write as `client.address` is
  matched by `client.address`, not `client_address`, and both spellings are
  encrypted under the rule written as `client.address`. A tenant that receives
  both spellings submits one erasure request per spelling.
- Data encrypted under a retired epoch holds a different ciphertext, so the
  command submits one request per epoch of the rule: its `epoch`, then each of
  its `retired_epochs`. Several encrypted matchers submit one request per
  combination of their epochs. More than 16 requests is refused before
  anything is written, naming each rule and its epochs.
- A single request carries `--request-id` (or a generated id). Several
  requests each carry an id derived from that base id and the request's
  matcher keys and epochs, so rerunning with the same `--request-id`
  re-submits the same requests and finds them already present. A failure
  part-way names the base id to rerun with, except when a request conflicts
  with a different request already stored under its derived id: a rerun
  derives the same id and conflicts again, so that error carries no rerun
  hint.
- With several requests the output lists the base id, then each derived id
  with its epochs (a metric matcher whose key differs from its rule's key
  shows `<key> (rule <rule key>) epoch <n>`) and, under it, the
  `ravel-cli <flags> erase status --tenant <tenant> --signal <signal>
  --request-id <derived id>` command for that request, then `<n> erasure
  requests: <c> created, <p> already present`. Both the store flags and the
  tenancy flags are top-level and go between `ravel-cli` and `erase`; after
  `erase` they do not parse. `<flags>` holds the ones the submit ran with:
  `--store`, under `--store s3` each S3 flag set away from its default
  other than the inline credentials (`--s3-credentials-file` by its path),
  and `--tenant-hash-key-file` by its path or `--tenant-hash-unkeyed`.
  S3 access keys, secret keys and session tokens are never printed; they
  are left to their `RAVEL_S3_*` environment variables, and one given as a
  flag with its variable unset prints `<your S3 credential flags>` where
  those flags go. Nothing is stored under the base id, so `erase status`
  takes the derived ids; given the base id it reports `UNKNOWN`.

`--plaintext-matcher KEY=VALUE` (repeatable) is for data written before the
key's rule existed, which holds the raw value:

- The value is submitted exactly as written: no encryption and no epoch
  fan-out of its own. It is added to every request the command submits.
- The erasure log stores the value in the clear. Before submitting, the
  command prints a warning to stderr naming the keys concerned.
- The key must have a rule for `--signal` in `--ipcrypt-config`, looked up
  by its sanitized form on the metric signals. A key with no rule is
  refused, since an ordinary `--matcher` already submits its value as
  written.
- A command that combines a plaintext matcher with an ordinary matcher the
  policy would encrypt is refused before anything is written. Matchers in
  one request are a conjunction: data written before the rules holds raw
  values for both keys, and data written after holds ciphertext for both,
  so no record could match. To erase a subject across both periods, submit
  one command with `--plaintext-matcher` and one with `--matcher`.

Every submit, with or without `--ipcrypt-config`, reads the
`sys/ipcrypt/policy` marker ([ingest.md](ingest.md#startup-marker)) after
planning the requests and before writing any of them, and never writes the
marker (ADR-2993, erasure amendment):

- A marker whose fingerprint differs from the local policy's refuses, and so
  does a marker that cannot be read; a read failure is never taken for an
  absent marker.
- No marker and an empty policy proceeds.
- No marker and a policy with rules means the bucket's data was written
  without the policy, so an encrypted matcher would match nothing. A request
  with at least one matcher the policy would encrypt is refused, naming
  those matchers, and nothing is written; pass those values with
  `--plaintext-matcher` instead of `--matcher`. A request with no encrypted
  matcher (every matcher is a plaintext matcher, its key has no rule for
  `--signal`, or its ruled value is not an address) is submitted as written,
  and no marker is written.

### The stages in detail

- **Query exclusion is immediate and cache-tight.** Snapshot resolution lists
  `t/<th>/<sig>/del/` per resolve and attaches every pending `.dreq`
  predicate to the resolved snapshot; the scan/materialization layer filters
  matching series, rows, and spans out of results *after* fetch, *after*
  cache, before any result reaches the caller. So the filter applies to
  cached bytes exactly as to freshly-fetched bytes, and no cache tier can
  surface an excluded record. A query already running keeps its pinned
  snapshot (snapshot isolation) and is bounded by `max_query_duration`. This
  is the bounded *bridge* between request and physical rewrite; alone it
  would be "query exclusion, not erasure," which is why the rewrite pass
  below is not optional.

- **The rewrite pass physically erases by rewrite-and-supersede.** A Maintain
  rule reads each in-scope sealed bucket's live segments, decodes, drops the
  matching records, re-encodes into new segments of the *same frozen format
  version* (RSEG/RLOG/RSPAN, producing new valid instances of a frozen
  format is not a format change), and publishes one `RewriteRecord` that
  atomically supersedes its named inputs, exactly as a `CompactionRecord`
  does. A conservation gate asserts `sum(output sample_count) + sum(dropped
  counts) == sum(input sample_count)` pre-publish; any inequality aborts and
  publishes nothing, leaving the inputs live (the ADR-0048 gate rearranged
  for deliberate drops). Unlike compaction, overlap harmlessness does *not*
  hold for a rewrite (its outputs deliberately lack records the inputs
  contain), so the query-time filter (Query exclusion, above) stays active
  for a request's
  predicate until its `.dreq` is removed, which by construction happens only
  after no resolvable snapshot can still reference a pre-rewrite input.

- **Compaction and format migration refuse a bucket that already holds a live
  rewrite record.** This is the producer-side half of the same rule, and it is
  a correctness requirement rather than an optimization: because overlap
  harmlessness does not hold for a rewrite, a compaction (or migration) record
  published over the same inputs leaves one bucket serving two record sets,
  and a snapshot naming both resurrects the erased records through query-time
  dedup. `compact_bucket` and `migrate_bucket_format` therefore gate on the
  bucket's rewrite records exactly as they gate on its compaction records, and
  report `RewritePresent`: the bucket is left untouched, its L0 inputs stay
  live behind the rewrite record, and the maintenance pass memoizes the
  refusal as terminal. The query-time filter (Query exclusion, above) remains
  the guarantee that covers the window before a rewrite lands. This refusal
  closes the case where the rewrite record is already durable when the
  compactor lists the bucket; it does not close the concurrent case, where
  compaction and the rewrite pass each list before the other publishes and
  neither can see the other's record yet. The maintenance driver's per-bucket
  serialization of compaction and rewrite is what covers that case today, and
  it remains load-bearing -- not an optimization this refusal makes
  unnecessary. Closing the residual window needs a compare-and-swap or an
  explicit claim on the bucket; this change does not add one.

- **The 72 h rewrite bound derives from the maintenance ownership cadence
  (ADR-0065).** The rewrite pass runs on the Maintain worker that owns each
  `(tenant_hash, signal, shard)` unit under ADR-0065's rendezvous-hash
  ownership. A dead or wedged owner's units are taken over by a live sibling
  within `3 * H` (heartbeat interval `H`, default 60 s<!-- pin: const:fleet.heartbeat_interval -->, so ~3 min), and even
  a terminal *interior*-zone bucket, where a subject's historical data
  most often sits, is re-verified at least every `maintain_interior_reverify`
  (default 6 h<!-- pin: server:--maintain-interior-reverify -->), or immediately when erasure's rewrite orders drive it out of
  terminal state through ADR-0065's `invalidate` hook. So every in-scope
  bucket is revisited on a cadence far tighter than the 72 h
  `erasure_rewrite_deadline`; the deadline is the outer alarm, not the
  expected latency. That cadence bounds the rewrite, not `.done`: while the
  HEAD the completion check read still names an object the request's
  rewrites superseded, `.done` also waits until a fold re-lists that hour
  (below). Once it has finished judging, the pass queues that hour for
  the scheduled fold of the pair, which runs in the same process (the owner
  of shard 0 of the pair), and queues it again on every pass that finds it;
  one fold re-lists at most 168 queued hours. In a process with no scheduled
  fold (`--disable-fold`) the maintain tick instead logs the hours in a WARN
  line containing `no refold route`, and the request waits for an operator
  fold (`ravel-cli catalog fold` with `--refold-from-hour` and
  `--refold-to-hour`). Such a request is counted on the gauge
  `ravel_maintain_erasure_requests_blocked_by_head`; in a process with no
  scheduled fold each pass also adds one for it to the counter
  `ravel_maintain_erasure_requests_without_refold_route_total`.
  Completion is *verified, not assumed*, and verified
  through the SAME resolver a query runs: the pass writes the `.done` record
  only when, for every bucket in the request's scope, the catalog resolver
  (`resolve_rewrite_supersession`, the exact supersession chase a snapshot
  resolve and the index fold use) serves nothing that could carry the subject:
  no live raw L0 input, no un-rewritten compaction part, and no live
  sibling rewrite whose drops omit this request; and the catalog HEAD of the
  tenant and signal that the pass read names no snapshot entry for an object
  one of the request's rewrites superseded (ADR-4747 decision (a)), except in
  a bucket holding a retention tombstone, which the pass passes before it
  reads HEAD; and, for a request that has a rewrite, that HEAD is present at
  a version different from the HEAD this maintain process first read after
  it listed each live rewrite record heading a chain of a bucket where a
  chain the check gates holds the request, other requests' records included
  (ADR-4747, the fold race amendment). This condition, like the HEAD check, skips a bucket
  holding a retention tombstone, which the pass passes before it reads HEAD.
  It covers a fold that listed the hour before the rewrite record existed and
  publishes its HEAD, naming the superseded inputs, after the pass read an
  older one. So, outside such a bucket, the pass that first lists a rewrite
  record never completes its request, an absent HEAD never completes a
  request with a gated chain, and
  the request waits for a fold of its tenant and signal to write a new HEAD.
  The amendment's waits, summed from the defaults and not measured: for an
  hour above HEAD's watermark, at most about 25 min after the earliest
  possible rewrite; for a covered hour HEAD names nothing of, until the next
  fold that advances the watermark, at most about 1 h 11 min. The first
  sights are in memory only (their count, summed over the pairs a process's
  last cycle ran, is the gauge `ravel_maintain_erasure_first_sights`), so a
  restart of the maintain process, or a move
  of shard 0 of the pair to another process, starts the same wait again. A
  failed listing or gather does not: a pass drops the first sights of records
  it did not gather only when it deferred nothing and learned which rewrite
  records head the chains of every bucket it gathered. With
  no fold of the pair (`--disable-fold`) such a request stays pending until
  an operator runs a fold. A tenant the `--maintain-tenant` or
  `--tenant-token` restriction leaves out gets no maintain tick at all, so no
  pass judges its request and no operator fold completes it: naming the
  tenant with `--maintain-tenant` does. An operator sees, on every pass that
  holds a request only on this condition, the INFO line `maintenance: erasure
  completion held for a newer catalog HEAD` naming the ids of those requests
  and the hours this condition held any request in on that pass, and the
  gauge `ravel_maintain_erasure_requests_waiting_for_newer_head` counting
  them (with, in a process with no scheduled fold, the counter
  `ravel_maintain_erasure_requests_without_refold_route_total` rising by one
  a pass for each), then, as the request
  ages, `ravel_maintain_erasure_oldest_pending_request_age_seconds` and, past
  the 72 h deadline, `ravel_maintain_erasure_requests_past_deadline` with its
  WARN line. A third condition covers the metrics rollup, whose rows hold
  sample values (ADR-4747, the metrics rollup amendment and the rollup scope
  correction). It is for the metrics signal only. In each bucket the check
  judges, it is judged on the same HEAD for every pending request that the
  served set and the entry check left open. No rewrite record has to name the
  request: a second rewrite can omit it, and a request for a subject already
  erased is never named, while a rollup part built before the first rewrite is
  still named
  (`a_second_rewrite_that_does_not_name_the_request_keeps_the_rollup_hold`,
  `an_emptied_bucket_rewritten_again_keeps_the_rollup_hold`,
  `a_later_request_for_an_erased_subject_is_held_by_the_rollup`). Nor does it
  need a superseded input to be left: the superseded-input sweep deletes those
  without reading the manifest. An
  absent HEAD, and one that names no rollup manifest, meet it. `.done` is
  withheld while any of these holds:

  - **A stale day.** The manifest lists a day that the request's scope covers
    (its window, or every day without one) and whose ingest-hour range holds the
    judged bucket, and at least one of the day's hours has a
    coverage digest that differs from the one that HEAD's own snapshot entries
    give. A request whose window misses every stale day is not held
    (`a_request_whose_window_misses_every_stale_day_completes`). The hold ends at the first pass that reads a HEAD whose manifest no
    longer lists such a day, or that names no manifest, and not when the
    superseded inputs are deleted
    (`the_rollup_hold_outlives_the_superseded_inputs_stale_day`). A fold that
    drops the day publishes that HEAD: a fold that writes a HEAD drops every day
    whose digests its new snapshot does not give
    (`a_changed_hour_drops_its_day_in_the_same_cas`). The entries of the hour are
    already the rewritten ones, so the pass queues no hour for a refold.
  - **An unreadable manifest.** The manifest is missing, its GET fails, its
    bytes are not the ones HEAD names, it fails to decode or a checksum, a
    newer build wrote it, or it names another tenant. The hold ends at the
    first pass that can use the manifest HEAD names and finds no stale day in
    it, or that reads a HEAD that names none. Deleting the superseded inputs
    does not end it
    (`the_rollup_hold_outlives_the_superseded_inputs_unreadable_manifest`). A
    manifest from a newer build needs a build that reads it.
  - **An unreadable HEAD.** With no superseded input to check, HEAD does
    not decode, is of a newer version, or names another tenant or signal, or a
    snapshot part it names cannot be read when a day has to be compared
    (`an_undecodable_head_withholds_done_for_an_ungated_request`).

  In each case the request is counted on
  `ravel_maintain_erasure_requests_blocked_by_head`, and each pass that holds
  it logs a WARN line, `erasure completion withheld by the rollup manifest the
  catalog HEAD names`, whose `cause` is `stale_rollup_day` or
  `rollup_manifest_unreadable`, or `erasure completion withheld by a catalog
  HEAD that cannot be read`, whose `cause` is `catalog_head_unreadable`. The
  condition costs one GET of the manifest per HEAD read
  (`completion_reads_the_rollup_manifest_once_per_head_read`). In a pass that
  has no superseded input to check, it also costs the one HEAD GET, and one GET
  of each snapshot part HEAD names when the manifest lists a day in an open
  request's scope over a judged bucket. Every request and bucket of the pass
  shares these, and a pass with nothing pending costs none
  (`the_rollup_condition_costs_one_head_read_a_pass_while_a_request_is_pending`).
  A logs or spans request with no superseded input to check reads no HEAD
  (`a_logs_request_with_no_gated_chain_reads_no_head`). A bucket
  holding a retention tombstone is passed before HEAD is read, so it asks about
  no day: a stale day holds a request until every bucket in its ingest-hour
  range is retired
  (`a_stale_day_holds_until_every_bucket_in_its_range_is_retired`). The check is
  in the shipping maintain loop. A fold carries a named manifest forward. The
  rollup build pass, `Catalog::build_rollups`, is the one code path that creates
  a first one, and no server path calls it yet, so on a running deployment the
  condition reads HEAD and holds nothing on a manifest.

  The question whether HEAD names such an object is
  asked per supersession chain and per request id, as the superseded-input
  sweep's observing pass asks it, so a chain only another request's rewrite or
  a compaction superseded holds nothing. A chain the pass cannot walk to its
  end, because a generation's record is gone, names no request id, so while
  HEAD still names an object on it every pending request of the tenant and
  signal stays pending; once HEAD names none, the cut chain holds nothing.
  When the check has to read HEAD, a HEAD-named snapshot part or the
  HEAD-named rollup manifest and cannot, `.done` is withheld, and an absent
  HEAD names nothing. Deriving completion
  from the rewrite pass's own one-hop live-record view instead would let a `.done` land
  while a snapshot still resolves an L0 input the one hop never excluded
  (ADR-0064 §4); the completion gate blocks exactly
  that. Overlapping compaction records are read here under the same
  authoritative-record rule the resolver and the sweep use: only a winning
  record's inputs count as compacted away, so a raw L0 that only a losing
  record names stays in the gate's live set, and a losing record's parts,
  which no query reads, do not by themselves keep a request blocked.

- **An object the rewrite cannot write blocks its own bucket, not every
  request of its tenant and signal.** A log object written before the RLOG
  writer checked `stream_attrs` blobs can carry one the writer refuses.
  Compaction leaves such an object out of its merge, so it stays live as raw
  L0. When a bucket holding one has no compaction record, its erasure rewrite
  would have to carry the object: the pass checks every input before the
  merge, builds and publishes nothing for that bucket, and reports it blocked
  by the object. A blocked bucket writes nothing, so every live object in it,
  healthy ones included, stays live, and the completion gate counts each as
  live raw L0 like any other: a request whose event-time window reaches any
  of them never completes while the object exists, and the request's `.dreq`
  and its query-time filter stay. Every other bucket of the tenant and signal
  is rewritten and verified as usual on the same tick, so a request whose
  window reaches no live object of a blocked bucket completes. In a bucket
  that does have a compaction record the rewrite rewrites only that record's
  parts and never reaches the object; the completion gate keeps a request
  whose window covers the object pending there too, and nothing is counted or
  warned. The operator sees the blocked case as
  `ravel_maintain_erasure_unwritable_objects_total{signal="logs",reason="unwritable_stream_attrs"}`
  rising by one per object (objects, not passes, each counted once per process;
  the counter resets on restart), one `WARN` line per object per process,
  `erasure rewrite of a bucket is blocked by an input object it cannot
  rewrite`, carrying the bucket and the escaped `object_key`, and every request
  whose window reaches a live object of the bucket still pending with no
  `.done`. No supported procedure removes or repairs such an object yet;
  retention removes it with its bucket.

- **Physical removal reuses the existing sweep.** A rewrite's superseded
  inputs become inputs to the superseded-input sweep, deleted after
  `protection_horizon`, under the same `LegalHoldCheck` gate as every other
  delete. That sweep is gated on HEAD reachability the same way retention is
  (ADR-0020, "HEAD-referenced snapshot delete blocker" above): an input a
  snapshot part the fold has not reconciled still names is held rather than
  deleted, and collected once the fold reconciles the hour or an operator
  rebuilds HEAD (see "Scope and interactions" below for what a query sees
  meanwhile). The `.dreq` itself contains the subject
  identifier and is therefore not kept forever: a sweep rule deletes it once
  its `.done` exists, `now >= done.completed_unix_ns + protection_horizon`,
  the superseded-input sweep held nothing belonging to that request on this
  pass, no compaction record that conflicts with a live rewrite applying the
  request is live, no bucket's conflicts are unknown because a rewrite's
  chain names a record that is gone, and the legal-hold check passes. The horizon and that hold
  together are what guarantee the query-time filter only disappears after no
  resolvable snapshot can still include a pre-rewrite input: the horizon
  covers the ordinary case, and the hold covers the two cases that outlive
  it, an input the HEAD gate is holding and an input a legal hold over the
  data prefixes preserves (such a hold does not cover the request keyspace,
  so it would otherwise retire the filter over data it is preserving). The
  `.done` record carries only a hash of the canonical
  predicate, timestamps, and optionally per-bucket dropped counts, no subject
  identifier, and is permanent, deny-delete audit evidence for every role
  (ADR-0055 amendment).

- **The hold is read off the superseded-input sweep, not rediscovered.** The
  erasure rule runs that sweep itself, as an observing pass that deletes
  nothing, and that pass already knows, per chain group, which requests the
  chain applied and whether the group was held. It reports two things: the request ids whose superseded inputs it held this
  pass, for any of the reasons it holds a chain group (the live HEAD names
  an object in it; HEAD, a snapshot part or its unnamed-since marker cannot
  be read; its unnamed-since marker is missing, was written for another
  anchor or is younger than the pinned-query window; a legal hold covers
  one of its keys; or its chain walk was refused), and
  the buckets in which it held the inputs of a chain it could not walk back
  to a raw input. The
  erasure rule holds a `.dreq` past its horizon when its request id is in the
  first set, or when the second set is non-empty at all, and counts each one
  it holds, summed on `/metrics` as
  `ravel_maintain_dreq_held_by_superseded_inputs_total`.

  The observation also reports, per request, the ingest hours of the chain
  groups it held because the live HEAD names an object in them. For each
  `.dreq` that has its `.done`, is past its horizon and is not
  lease-protected, the erasure rule returns those hours, and the maintain
  tick queues them for the scheduled fold of the pair in the erasure pass's
  one send. Nothing else asks for them while the chain is young: the
  completion pass does not look at a completed request, and the deleting
  sweep walks a chain only once its live record is past the horizon. A group
  held for any other reason adds no hour: HEAD, a snapshot part or its
  unnamed-since marker cannot be read; its unnamed-since marker is missing,
  was written for another anchor or is younger than the pinned-query window;
  or a legal hold covers one of its keys. A `.dreq` held only because the second
  set is non-empty adds no hour of its own. A chain cut at a missing rewrite
  record adds its hour only when the live HEAD names an object in it, and
  then under the requests its surviving records name, so the hour is queued
  only when one of those requests' `.dreq` meets the three conditions. A
  chain walk that was refused (too deep, a version 2 link or a cycle) is not
  gated on HEAD and adds no hour. The hours are derived
  again on every pass that keeps the `.dreq` for that reason and are never
  remembered. A fold that re-lists such an hour writes a HEAD naming none of
  the chain's inputs, which ends only that reason: the observation then holds
  the chain for the pinned-query window until a deleting sweep has walked it
  and written its unnamed-since marker and the marker has aged, so the
  `.dreq` stays at least that long after the refold. With no refold route in
  the process the tick logs a WARN naming the tenant, signal and hours, and
  does not count the request on
  `ravel_maintain_erasure_requests_without_refold_route_total`, which counts
  only requests still waiting on the catalog.

  **The hold is computed over every supersession chain a HEAD-named part
  still resolves, whether or not the chain is old enough to delete.** Two
  filters decide whether a chain is collectable *yet*: the protection horizon
  on the live record's own `created_unix_ns`, and the rule that a record
  another present rewrite supersedes is processed only as part of that
  rewrite's chain group. Both bound deletion only. Neither says anything about
  whether a snapshot still resolves the chain's inputs, which is the only
  question this hold turns on, and a chain still inside its own horizon is the
  likeliest one a stale HEAD names. So the observation gathers and gates every
  chain in the signal and applies neither filter. A chain that is merely young
  contributes exactly the request ids and buckets it will contribute after its
  horizon; that a pass could not have deleted it is not recorded and not
  consulted. A deleting pass applies both filters, so its holds miss every
  chain under a rewrite still inside its horizon; no entry to this rule takes
  them in place of the observation. Without the second filter a chain group
  is gathered more than once, from a predecessor's own entry and again from a
  successor's chain walk, and the two gathers share their oldest record but
  not the generations above it: the group is gated once, over the union of
  both gathers' objects, so a HEAD naming a part only the successor's walk
  reached holds it whichever entry the listing puts first.

  **A completion record's bucket list is informational only.** No part of this
  rule reads `bucket_drops`: not the hold decision, and not the scope of the
  observation. The field is optional on the wire and completions written by
  older servers carry it empty. The production completion writer lists every
  bucket its pass reached whose rewrite chain has a record naming the
  request, including a bucket whose heads the completion gather did not
  determine (a retention-tombstoned bucket, or one not yet judgeable): it
  lists such a bucket once more to find them. When it cannot walk every such
  chain (a LIST or GET fails, or a record's key does not match the record or
  the bucket) it writes no `.done` that pass, and the request stays pending.
  Request ids compare in canonical UUID spelling, as the completion gather
  compares them. Each entry's `dropped_count` is the largest, over the
  bucket's chains, of the request's drops summed along one chain: the
  generations of one chain drop disjoint records, while two live sibling
  rewrites over the same superseded record or raw inputs drop the same
  ones, so a sibling set counts once. The count is a lower bound where the
  siblings read different inputs, and where a superseded generation was
  already swept. A bucket whose rewrite records retention has already
  deleted has no chain left and is not listed. Narrowing either the decision
  or the observation by the list would still be wrong: an empty list from an
  older server names no bucket, though the request did touch some. The
  observation is therefore always whole-signal: one listing of the commit
  keyspace enumerates the signal's shards, and every shard is observed across
  every hour. A shard with no commit key holds nothing, so that scope costs
  listing, never correctness. For the holds, the rule issues no GET of its
  own beyond the sweep's, the completions it must read anyway, and its one
  hold re-read (below), whose record GETs the hold record cache serves after
  their first read; it reads a verdict that sweep produced while doing its
  own work. The late-commit keep (below) adds one GET per commit record that
  same listing classifies as late and, only when there is one, one GET per
  candidate `.dreq`.

- **An erasure request's `.dreq` outlives every input any rewrite in its
  supersession chain superseded.** The hold does not look only for the record
  that applied this request. The superseded-input sweep gathers each live
  record's whole chain, from the record back to the raw inputs at its end,
  collecting the requests every generation applied, and reports every request
  on a chain whose objects it held. A superseded generation's own parts count:
  they still carry whatever the generation above them erased. When the walk
  cannot reach a raw input because a rewrite generation's record is already
  gone, or because the walk was refused, the requests the unwalked
  generations applied are not collected by the walk; the sweep reports that
  bucket as one where a chain was cut, and any candidate `.dreq` is held
  while such a bucket exists, since the walk cannot say which requests those
  generations applied. A missing compaction record
  applied no request, so a walk that ends at one cuts nothing. A chain group
  the legal-hold gate skipped holds its requests' `.dreq`s the same way a
  HEAD-held one does, which is what keeps a data-prefix-only hold from
  retiring a filter over data it is preserving. The observation judges that
  gate from the tick's hold snapshot joined with a hold re-read it takes
  itself, once per pass before walking the shards (ADR-0042, the delete-batch
  re-read amendment): a chain group is held when either covers one of its
  keys, so a hold written after the snapshot, which the deleting pass's batch
  re-read honors, keeps the `.dreq` too. If that re-read fails, every
  candidate `.dreq` of the pass is kept and the failure is counted on
  `ravel_maintain_legal_hold_refresh_failures_total`. A hold written after the
  snapshot and cleared before this re-read is not seen by the observation,
  even if the deleting pass held a chain group for it earlier in the tick.

- **The pinned-query window lengthens the `.dreq`'s life.** The observing
  pass holds a chain whose unnamed-since marker is missing or younger than
  the window, so a `.dreq` is kept until every chain holding it has a marker
  older than the window or is gone, at the earliest one window after a
  deleting pass first found the chain unnamed (ADR-1133). For a chain in an
  interior hour, which the superseded-input sweep reaches only on the full
  sweep (`interior_reverify_ns`, default 6 h<!-- pin: server:--maintain-interior-reverify -->), that takes up to two full-sweep
  intervals past the chain's horizon: one to write the marker and one to
  delete once it has aged. The `.dreq` carries the subject identifier, so this
  delays the end of its retention, not only the physical delete.

- **A conflicting compaction record keeps the `.dreq`.** A compaction
  record of either version (a version 2 migrate re-encode carries its
  predecessor's inputs) that shares an input with a live erasure rewrite but
  that no one live rewrite dominates is a conflict
  (`ErasureDominance::conflicts`, ADR-1029's 2026-11-21 conflict amendment).
  Both records are served, and the compaction record's parts can hold rows the rewrite
  erased, so the query-time filter is what hides them. The superseded-input
  sweep reports, per bucket, the requests every such rewrite applied, its
  own drops and those of every generation its present chain reaches, and the
  erasure rule keeps each of those `.dreq`s past its horizon, counts it in
  `ravel_maintain_dreq_held_by_superseded_inputs_total`, and logs one warn
  line per kept request. Nothing records the keep: every pass recomputes the
  conflicts, so the `.dreq` is released on the first pass after the record is
  deleted or a later rewrite dominates it. The keep lasts as long as the
  conflict, which no sweep resolves on its own; an operator sees it on
  `ravel_catalog_erasure_overlap_conflicts_total` and the catalog's warn line.
  A rewrite chain that names a record no longer present (rule 2 reclaims a
  predecessor generation under its live successor) has lost that record's
  inputs and requests: the dominance pass resolves the rewrite to fewer
  inputs than it superseded, so a compaction record over the missing ones is
  no longer reported as a conflict, and the requests the missing generation
  applied are named by no surviving record. The sweep then reports the bucket
  instead (`conflict_truncated_buckets`) whenever such a rewrite either has a
  conflict or shares its bucket with a served compaction record (one that is
  neither dominated nor named by another record), and the erasure rule keeps
  every candidate `.dreq` for the tenant and signal while any bucket is
  reported, with the same count and warn line. The two cases cannot be told
  apart from the records present, so this keep also covers a served record
  that shares nothing with the rewrite, and lasts until that record is
  deleted or dominated or retention removes the bucket. A bucket whose
  dominance pass fails (a version 2 record whose present predecessor names a
  different input set, or a supersession chain past its depth bound) is
  reported the same way, since its conflicts are unknown.

- **A late commit record keeps the `.dreq`.** A commit record the store
  stamped at or after its bucket's late-commit cutoff (ADR-4561) is served,
  but no compaction, migration or raw-L0 erasure rewrite plans from it, so no
  rewrite erased it. The completion gate reads it, but a record the store
  applies after the request's `.done` was written was never seen by that
  gate, and the query-time filter is then all that hides a subject it
  holds. The erasure rule classifies the records of the commit-keyspace
  listing the observation already takes by the same stamp rule the planners
  use, whether or not the fence is on, and reads each late record's
  event-time span. It keeps a candidate `.dreq` past its horizon while any
  bucket of the tenant and signal holds a late record whose span the
  request's window may overlap (a request with no window overlaps every such
  bucket), counts it in
  `ravel_maintain_dreq_held_by_superseded_inputs_total`, and logs one warn
  line per kept request naming the bucket. A retention tombstone does not end
  the keep: a bucket a HEAD already folded is served from that HEAD until the
  fold that observes the tombstone, so the late rows stay readable until
  retention deletes the record. Nothing records the keep: every pass
  recomputes it, so the `.dreq` is released on the first pass after the
  record is deleted. A late record the store
  applies after the pass's commit listing is not seen by that pass, and a
  request whose `.dreq` that pass deletes is not kept by it.

- **Why the hold terminates.** Apart from a refused chain, the cut-chain hold
  counts only objects the superseded-input sweep actually held on this pass,
  never the bare presence of a commit record in the bucket: a bucket with a cut chain and no held
  object releases the `.dreq`. Two properties make that reachable. First, the
  delete order within a chain (inputs and each generation's parts before the
  records that superseded them, oldest generation first) means a missing
  generation record implies everything that generation superseded is already
  gone, so a cut never outlives the data it stands in for; and a chain whose
  predecessor record is absent forms no delete group at all, so it has
  nothing to hold. Second, an object that lands in an already-swept hour
  after the fact, a late L0 flush into a sealed bucket, is an input of no
  record that has passed its horizon: it forms no group and is held by
  nothing, so it pins no request's filter through the superseded-input
  hold. With the late-commit fence on (ADR-4561), a commit record stamped at
  or after its bucket's maintain cutoff is an input of no later record
  either: every compaction, migration and raw-L0 erasure rewrite of the
  bucket leaves it out, so it stays raw, served and unswept for the life of
  the bucket. Such a record does pin the filter of every request whose window
  may overlap it, through the late-commit keep (above), for as long as it is
  stored: that keep ends when an operator deletes the record, when retention
  deletes the tombstoned bucket's records, or when a compaction run with
  `--late-commit-fence off` supersedes the record and rule 2 reclaims it.
  That last path carries the record's rows into the compaction's parts, which
  a completed request's rewrite never revisits, so it is safe only when no
  completed request's window overlaps the record (ADR-4561, residuals). So
  each hold is discharged by the event that released the objects behind it,
  the fold reconciling the hour, an operator rebuilding HEAD, or a human
  clearing the legal hold, and no state pins a request forever. A conflicting
  compaction record (above) keeps a `.dreq` only while the conflict is live,
  and ends when the record is deleted or dominated; a bucket whose conflicts
  are unknown keeps every `.dreq` while its served compaction record lives,
  and ends the same way. A refused chain is the
  one hold the HEAD gate does not decide: it lasts while its bucket's
  supersession does not resolve, which is also every resolve over that bucket
  failing, so it ends when an operator repairs the bucket, and each pass logs
  the refusal until then.

### Modifiers to the bound

Each of these extends the bounds rather than being silently absorbed
into them. An operator with erasure obligations must budget them deliberately.

- **`+D`, bucket-default Object Lock retention.** If the operator enabled
  compliance-mode default retention `D` (the out-of-band step ADR-0042
  documents; Ravel cannot set or enforce per-object retention through
  `object_store`), S3 does not refuse the sweep's deletes. Object Lock needs
  a versioned bucket, every Ravel delete names no version id
  (`S3Store::delete` calls `object_store`'s delete, which sends a
  `DeleteObjects` request, `POST /?delete`, whose body carries only the
  key), and on a versioned bucket that request succeeds and inserts a delete marker:
  Object Lock protects object versions, not the current-version pointer.
  The key reads as absent to Ravel at once, and the locked version stays in
  storage as a noncurrent version until its retain-until passes and the
  `NoncurrentDays = E_v` expiration rule (below) removes it, which lifecycle
  does not do while the version is locked. The physical-removal bound
  becomes `max(bound + E_v, D)`, the later of the two: it comes from
  noncurrent-version expiry and `D`, not from the sweep waiting.
  docs/object-store-contract.md "Required bucket configuration" advises
  operators with erasure obligations to prefer scoped legal holds over
  blanket default retention, or to keep `D` inside their erasure SLA.

- **`R`, scoped per-object compliance retention on commit records
  (`t/*/*/c/*`).** Under the scoped posture (bucket default retention OFF,
  an operator-run mechanism applying per-object retention instead;
  docs/object-store-contract.md "Required bucket configuration", ADR-0072
  decision 3), a superseded commit record still locked, with retain-until
  `R` (a time: the moment the mechanism locked it plus the retention period
  it chose), behaves as `+D` describes: the sweep's delete succeeds as a
  delete marker, the chain's collection carries on as if the record were
  unlocked, and the locked version is physically removed at
  `max(bound + E_v, R)`, the later of `bound + E_v` and `R`.

  The refusal path `sweep_superseded` tolerates per chain is reached by a
  deny policy or a credential without `s3:DeleteObject`, not by Object
  Lock. It is the only maintenance pass that tolerates a refusal per chain:
  every other pass that deletes, ADR-0019 retention deletion and the
  unreferenced-catalog sweep among them, fails as a whole on the first
  refused delete. S3 reports that refusal per key inside the `DeleteObjects` 200
  response, and `S3Store::delete` maps a per-key `AccessDenied` (and every
  other 403 code) to `StoreError::AccessDenied` and a per-key
  `PreconditionFailed` to `StoreError::PreconditionFailed`, so it reaches
  this path per chain rather than failing the pass as a retryable error;
  docs/object-store-contract.md "Required bucket configuration" lists every
  mapped code. It runs three delete loops in order over every cleared chain: every
  chain's input commit records first, then every chain's input data
  objects, then every chain's own compaction or rewrite records last. A
  refused delete (access denied, a failed precondition, or a permanent
  error) stops only the chain
  it belongs to: that chain deletes none of its later keys in that pass, in
  any of the three loops, so its own deletes stop where a crash at that key
  would stop them. Another chain can still delete a key in the stopped
  chain's tail when the two share it, and that is safe: a chain moves past a
  key only once that key is deleted, and every object a record supersedes
  sits earlier in that record's own chain. The pass reports the chain's
  requests as held, counts the refusal in its `deletes_refused` (summed on
  `/metrics` as `ravel_maintain_superseded_deletes_refused_total`), and still
  collects every other chain, provided at least one delete in the pass
  succeeds. A pass in which every delete it attempted was refused fails with
  the first refusal's error, which is what a credential without delete
  permission produces. A refusal on a chain's input commit record therefore
  holds that chain's data until the refusal is lifted. A refusal on a
  chain's own compaction or rewrite record is met only after that chain's
  input records and their data are already gone: it holds only that record,
  and the ones above it, for the next pass to retry. A delete that
  fails with a retryable error (a timeout, throttling, a transient fault), a
  read-only store, or a backend with no delete support still fails the whole
  pass. `sys/*`, `t/*/*/prov`, and
  `t/*/catalog/*/*` carry the same scoped retention but are never targets
  of supersession GC, ADR-0019 retention deletion, or ADR-0064 erasure.
  That is a statement about those three mechanisms and nothing wider: the
  catalog family is swept by a fourth one, the unreferenced-catalog sweep,
  which carries its own erasure bound under `R` for some tenants (below). The
  sweep's progress on superseded chains does not depend on `R`, since
  Object Lock refuses none of its deletes.

- **`R` again, scoped per-object compliance retention on the catalog
  keyspace (`t/*/catalog/*/*`).** A compliance lock on this keyspace
  costs an erasure obligation, not only reclamation. The unreferenced-catalog
  sweep deletes the snapshot and index objects the current HEAD no longer
  names, and for a tenant with a `STR` or `BYTES` typed attribute column a
  per-part `.cstat` index object among them holds that subject's own column
  value. For a tenant with an `I64` or `BOOL` typed attribute column a
  `.cstat` holds that column's exact min and max, for `I64` its exact sum,
  and its per-value dictionary with a count per value where the fold keeps
  one (the cap and the byte-ceiling drop are below), so it holds or can
  recover that subject's value too. For a tenant with any declared `I64` or `BOOL` column the same
  holds of a replaced `.csnap` snapshot part, whose snapshot entries carry
  the stamp described under "Three index object kinds hold no string
  value" below, so the modifier applies to that tenant too. A lock over the
  keyspace does not delay that delete, which
  succeeds as a delete marker as under `+D`, but the locked version holding
  the value stays in storage. The sweep deletes the stale `.cstat` or
  `.csnap` only
  once the fold has reconciled the hour (or HEAD is rebuilt) and the
  object's `last_modified` age exceeds `protection_horizon` (25 h 5 min
  with defaults), and the locked version then stays until its retain-until
  `R` has passed and noncurrent-version expiry has fired `E_v` after the
  delete: counted from the reconcile, the erased value persists until
  `max(max(T_f, T_w + protection_horizon) + S + E_v, R)`, where `T_f` is
  when the fold reconciles that hour (or HEAD is rebuilt), `T_w` is the
  stale object's `last_modified`, `S` is one sweep interval (default
  5 min<!-- pin: server:--maintain-interval-secs -->), and `R` is the locked version's retain-until. For a `.done`
  written under the HEAD conditions of the completion check in "The stages
  in detail", the HEAD that stops naming the objects the request's
  rewrites superseded is written before the `.done`, so the bound counts
  from the `.done`:
  `max(max(T_done, T_w + protection_horizon) + S + E_v, R)`, where
  `T_done` is the `.done`'s `completed_unix_ns`, the bound the object
  store contract states. No bound counted from `.done` is stated for an
  hour whose bucket holds a retention tombstone, which the check passes
  before it reads HEAD (ADR-4747, fold race amendment, Residuals item 18),
  or for a `.done` written without the HEAD
  conditions (docs/consistency-model.md, "Selective subject erasure"); for
  those the bound counted from the reconcile stands. While a legal hold
  covers catalog keys the sweep does not delete the objects it covers, and
  they have no bound (ADR-4747 decisions (c) and (e)). While HEAD names a
  rollup manifest the sweep cannot use (missing, a failed GET, bytes that are
  not the ones HEAD names, a manifest that fails to decode or a checksum, one
  a newer build wrote or one of another tenant), the sweep deletes nothing for
  that tenant and signal, so none of these objects has a bound until the
  manifest is readable or HEAD names another one it can read, or none. The
  server logs each such pass as a WARN line, `maintenance: unreferenced
  catalog object sweep pass failed`, whose `error` names the manifest and the
  cause. Otherwise the sweep keeps the manifest and every `.rday` part it
  lists beside what HEAD names itself, and deletes any other `.rday` or
  `.rroot` past the same age. The
  shipped Maintain IAM policy permits that delete, with its catalog deny
  scoped to `catalog/<signal>/HEAD`; a copy of that template predating the
  narrowing denies it outright, which fails the whole `(tenant, signal)`
  pass of that sweep every tick and leaves the bound open-ended until it is
  re-applied. HEAD is part of that keyspace and holds the key-index slice
  bounds: each part ref copies its leaves' `key8_lo` and `key8_hi`. In a
  HEAD this build writes, an inner bound lies strictly between two
  neighbouring indexed `key8` values of the part wherever they differ by 3
  or more, and still confines each neighbour to an interval of `2^t`
  values (`t` the cut's trailing zero bits), which for an `I64` field with
  small gaps is a few values and can be one; where they differ by less (a
  dense `I64` column, rarely a hashed field) it is an indexed `key8` or one
  less, and it can equal the `key8` of an entry uncovered for the field.
  Leaves and HEAD versions written before keep bounds that are an indexed
  `key8` or one less until the part is re-encoded or rebuilt or the version
  replaced (ADR-4747 decision (g)). A lock on HEAD alone keeps
  the snapshot and index objects out of the lock, but it still keeps the
  slice bounds on every locked HEAD version until the later of the
  noncurrent-version expiration (`E_v` after its replacement) and `R`. For
  a tenant with erasure obligations, the recommended catalog posture is to
  lock HEAD alone among catalog keys and keep the retain-until on HEAD
  inside the erasure deadline, as for commit records (ADR-4747 decision
  (b)). The four-step mechanism,
  the exact bound, the IAM ceiling, the slice bounds HEAD holds, and that
  rule for a HEAD-only lock are in
  docs/object-store-contract.md's "Required bucket configuration" section,
  "A lock on the catalog family".

- **`+E_v`, bucket versioning.** On a versioned bucket every physical delete
  becomes a soft delete, and the noncurrent version survives until the
  operator's required `NoncurrentDays = E_v` expiration rule reaps it. Every
  physical-erasure and retention bound then gains `+E_v`. Versioning without
  that expiration rule is an unsupported configuration that silently inverts
  every deletion guarantee here; see the object-store contract.

- **paused, overlapping legal hold.** The rewrite pass and the
  superseded-input sweep both consult `LegalHoldCheck`; a bucket under an
  overlapping hold is skipped, the request stays pending, and its status
  records `deferred: legal hold <scope>`. The erasure-latency clock is
  explicitly *paused* for held ranges: a hold preserves evidence against
  destruction and wins over erasure until an authorized human clears it via
  the separate Admin-only legal-hold operation (ADR-0042/ADR-0055). Erasure
  never clears a hold, and no re-submission is needed; the next pass
  completes once the hold clears. Query-time exclusion (above) stays active
  throughout: a hold does not oblige Ravel to keep *serving* the data.
  A hold scoped to catalog keys only (`t/<tenant_hex>/catalog/`) pauses
  neither the rewrite, the refold nor `.done`, since both the rewrite and
  completion check holds over the bucket's own records only
  (`bucket_is_held` in `crates/ravel-maintain/src/erasure_rewrite.rs`). It
  keeps the catalog objects HEAD no longer names out of the catalog sweep
  until it clears, and `ravel_maintain_catalog_objects_held_by_legal_hold`
  counts those older than the protection horizon: none younger, and none
  for a signal with no catalog HEAD.

- **+ replica residue, a level 1 or level 2 DR replica exists.** When the operator
  runs a cross-region cross-account replica (the DR posture of ADR-0077
  decision 1; see [guides/disaster-recovery.md](guides/disaster-recovery.md)),
  a subject erased on the primary survives on the replica until the replica's
  own noncurrent-version expiration reaps it. With `DeleteMarkerReplication`
  enabled, the delete marker the primary's delete inserts replicates and the
  replica's copy is physically gone within **replication lag + `E_v_r`** after
  the primary sweep (`E_v_r` is the replica's `NoncurrentDays` rule). This is
  additive to the primary's own `+E_v`: the primary carries erased-subject
  residue for up to `E_v`, the replica for up to replication lag + `E_v_r`. A
  level 2 replica under bucket-default Object Lock retention `D_r` further
  extends the replica bound to `max(replication lag + E_v_r, D_r)`, exactly as
  `+D` does on the primary. Erasure applies only to the primary bucket; the
  replica is written by the platform's replication channel, and the operator
  must apply the same lifecycle discipline to it (ADR-0077 decision 1,
  Consequences).

  > **Unsupported configuration: a replica without `DeleteMarkerReplication`.**
  > Every Ravel delete names no version id (a `DeleteObjects` entry carrying
  > only the key), which becomes a delete marker on a
  > versioned bucket and replicates **only** when `DeleteMarkerReplication` is
  > enabled. A replica configured without it never receives the delete markers
  > that reap erased (or retention-, orphan-, supersession-deleted) bytes, so
  > **erased bytes persist on the replica indefinitely.** For any deployment
  > with erasure obligations this is an **unsupported configuration**:
  > `DeleteMarkerReplication` is mandatory (ADR-0077 decision 1;
  > [guides/disaster-recovery.md](guides/disaster-recovery.md)).

### Scope and interactions

- **What the `.done` pass verifies, and the one object it does not.** The
  completion pass walks `c/<shard>/<hour>/` commit records and verifies the
  segment data a snapshot resolves is subject-free, and it reads HEAD and the
  `.csnap` parts HEAD names to check that the HEAD it read names no snapshot
  entry for an object the request's rewrites superseded. When that HEAD names
  a rollup manifest it reads the manifest too, and no `.rday` part. The
  server's pass
  also applies the first-sight condition on the HEAD version for this check
  (ADR-4747, the fold race amendment; above, under the 72 h rewrite bound).
  It reads no `.cstat` or
  `.kidx` object and does NOT walk analytics. For analytics that is sound (below); for
  the catalog family it is sound for the string values of three of its four
  object kinds, and not for the fourth or for the numeric stamps on
  snapshot entries:
  - **Three index object kinds hold no string value, and `.cstat` is the
    exception.** `SnapshotEntry`, `SnapshotPartHeader`, and name postings
    hold identities, hashes, counts, and metric names, never a string
    label/attribute value. A snapshot entry's own typed-column stamp is
    restricted to `I64` and `BOOL` columns (proto/ravel/commit.proto,
    `DeclaredColumnStatValue`), so it cannot represent a `STR` or `BYTES`
    value, but it does hold numeric values. A retained stamp on a commit
    record, a compaction record or a snapshot entry holds the min and max of
    each declared `I64` and `BOOL` column over the rows it covers, and can
    hold its sum and zero count too (the sum for `I64` only; ADR-4628). A sum
    can recover an erased value: the pre-rewrite sum less the sum over the
    rows the rewrite kept is the sum of the erased rows, which for one
    erased row is its exact value, and a zero count can tell whether that
    value was zero. The erasure guarantee covers numeric values (ADR-4628,
    question 6a; ADR-0064, declared-column stamp amendment), so for a
    tenant with any declared `I64` or `BOOL` column the catalog-keyspace
    `R` modifier above applies to replaced `.csnap` parts, with the same
    bound it states for `.cstat`: the unreferenced-catalog sweep lists
    `snap/` beside `idx/`, keeps what HEAD names, and deletes the rest past
    the same `protection_horizon` age gate (`sweep_unreferenced_catalog_objects`
    in ravel-maintain). A locked commit or compaction record's stamp goes with the record,
    inside the `max(bound + E_v, R)` bound the commit-record `R` modifier
    above states. The per-part `.cstat` column-statistics objects are the
    exception the catalog-keyspace `R` modifier above sets out: for a tenant with a `STR` or
    `BYTES` typed attribute column they hold that column's exact min, max,
    and distinct-value dictionary with a count per value (the dictionary
    only up to 10,000 distinct values a segment, and dropped when a fold
    needs the room to fit the object's byte ceiling; the min and max
    always), so an erased subject's own value can sit in one verbatim. For
    a tenant with an `I64` or `BOOL` typed attribute column they hold the
    same figures for that column, and for `I64` its exact sum as well, so
    an erased subject's value can sit in one verbatim or be recovered from
    the sum as from a stamp's. So the deny-deleted `prov` and `sys/*` prefixes hold
    nothing an erasure subject can match, while the `catalog/` prefix does:
    the deny list's "disjoint by construction" claim no longer holds for the
    catalog family. ADR-0064 §6 names these exceptions inline, through its
    kidx subject-values and declared-column stamp amendments. The three kinds are free of string
    values *only if* subject identifiers appear as label/attribute
    values and never inside metric names (a documented requirement; see
    docs/object-store-contract.md "Required bucket
    configuration" point 5). A snapshot entry whose object a rewrite
    superseded is refreshed only when the fold reconciles that hour, through
    the fixed window or the retention-frontier band (docs/catalog-and-mvcc.md,
    "Fold reconcile pass"), through a targeted re-fold request, which a fold
    that does not advance the watermark runs too (same document, "Targeted
    re-fold requests"), or because an operator-asserted seal holds the hour
    open, which every fold then re-lists (same document, "Operator-asserted
    seal"), or when a HEAD rebuild re-derives every hour.
    The request's `.done` waits for that refresh too: the completion pass
    withholds it while HEAD still names such an entry, except for a bucket
    holding a retention tombstone, which the pass passes before it reads HEAD.
    Until then the superseded-input sweep holds those inputs rather than
    deleting them, because the live HEAD still names them. A query over that
    hour keeps resolving the pre-rewrite inputs from the stale part and the
    query-time predicate removes the erased records after fetch, exactly as it
    did before the horizon elapsed; the request stays live for as long as any
    held input does, so the filter never retires under a snapshot that can
    still resolve one. That holds however many rewrite generations the hour has
    accumulated: each rewrite record stays in place behind the inputs it
    superseded, and each request's filter stays live behind the whole chain,
    not just behind the one generation that applied it. The cost of the held
    inputs is storage, not a failed query, and it ends when the fold
    reconciles the hour or an operator rebuilds HEAD: the next sweep deletes
    the inputs, then the records that superseded them, and the requests
    become removable behind both.
  - **ADR-0028 analytics/derived datasets are a pure query-time stage, not a
    persisted store.** `ravel-analytics` carries no clock, IO, object-store,
    or catalog (docs/analytics.md): every analytic runs in memory over query
    output, *after* the query-time exclusion filter (Query exclusion, above),
    and persists nothing durable. A derived result therefore can never
    surface an erased subject once the `.dreq` is live, and there is no
    durable derived object for the pass to clear. The only persisted
    analytics-adjacent store that can retain subject values is the
    query-audit keyspace, covered next.

  So the pass's commit-record scope covers the data objects a snapshot
  resolves and the three value-free index kinds, and it covers no `.cstat`:
  a stale column-statistics object the live HEAD still names sits outside
  everything the pass verifies. At a `.done` written under the HEAD check
  above, the HEAD the check read names no entry for an object the request's
  rewrites superseded outside a bucket holding a retention tombstone, and the
  refold that drops such an entry leaves no `.cstat` segment of it
  (`crates/ravel-catalog/src/fold/tests/erasure_refold_carriers.rs`), so
  outside such a bucket that HEAD names no stale column-statistics segment of
  the request's pre-rewrite objects. The check passes a bucket holding a
  retention tombstone before it reads HEAD. What covers that gap is not the
  pass and not the row-level exclusion filter (no row is ever sourced from a
  `.cstat`) but the statistics gate named below, which declines every
  metadata-only answer while an erasure predicate is pending; the filter
  covers the held inputs. The filter cannot retire while the
  superseded-input sweep still holds an input this request's rewrites
  superseded (`crates/ravel-maintain/src/sweep.rs`), which is the same
  condition under which the stale `.cstat` is still HEAD-referenced, and a
  metadata-only answer read from typed-column statistics is refused
  outright while any erasure predicate is pending
  (`crates/ravel-sql/src/logs_scan/mod.rs`).

- **The query-audit keyspace is the one excluded derived store.** It may
  retain matcher values from audited query text, and it is deny-deleted
  under ADR-0055, so the erasure guarantee explicitly does not reach the
  audit keyspace.

- **Erasure applies to the primary bucket only.** Replicas or external
  backups are outside Ravel's deletion reach by definition (ADR-0058/0059/0077
  DR posture); an operator with replicated buckets must apply the same
  lifecycle discipline (docs/object-store-contract.md) to replicas, and the
  sanctioned replica configuration and its residue bound are the "+ replica
  residue" modifier above and the level 1 and level 2 postures in
  [guides/disaster-recovery.md](guides/disaster-recovery.md). Per-tenant KMS
  crypto-erasure is the complementary, backup-reaching,
  tenant-granularity layer to this ADR's subject-granularity physical
  erasure.
