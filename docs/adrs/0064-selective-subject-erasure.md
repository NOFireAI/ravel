# ADR-0064: selective subject erasure and required bucket lifecycle configuration

Status: Accepted

Amends: ADR-0055 (the role table, `del/**`), ADR-0077 (the Tier 2 erasure bound)
Amended-by: ADR-0063, ADR-0873, ADR-1029, ADR-2677, ADR-2707, ADR-4628, ADR-4747

## Context

This ADR covers three gaps: no selective or per-subject deletion (the
current guarantee is "query exclusion plus whole-object deletion, not
erasure"), bucket lifecycle and versioning interactions unaddressed, and
delete on a versioned bucket leaving recoverable prior versions invisible
to `verify-custody`. Selective per-subject erasure (with per-tenant KMS)
is one of the two capabilities a compliance-bound customer demands on day
one, getting strictly more expensive with every TB stored.

### What deletion means in Ravel today

Every deletion primitive Ravel has destroys whole objects, never rows:

- **Age-based retention** (ADR-0019): a per-bucket `RetentionTombstone`
  written `CreateIfAbsent` to `t/<th>/<sig>/c/<shard>/<hour>/retire.tmb`,
  logical exclusion at snapshot resolution, then a horizon-gated physical
  sweep (`crates/ravel-maintain/src/retention.rs`). Granularity is one
  (tenant, signal, shard, ingest-hour) bucket.
- **Supersession sweep** (ADR-0018) and **orphan/unreferenced GC**
  (ADR-0010 §11, ADR-0048): delete redundant or record-less whole objects.
- **Whole-bucket destruction**: outside Ravel entirely.

A GDPR/CCPA erasure request names a *subject* — a label or attribute value
(`user_id="u123"`, `client.address=...`) scattered across every hour bucket,
every shard, both L0 and L1, for as long as the tenant has retained data.
Nothing can act on that. Nothing detects it, and recovery today is
"destroy whole bucket, or wait for age-out."
ADR-0019's consequences anticipated this exactly: "the same tombstone-then-
sweep machinery is the natural substrate for future explicit deletion
(tenant offboarding, GDPR-style deletes); those need their own ADR for
selection semantics but no new visibility mechanism." This is that ADR.

### The immutability invariant shapes the only possible mechanisms

Data objects, commit records, manifests, and index objects are immutable
(repo invariant; docs/catalog-and-mvcc.md MVCC rules). "Selective deletion"
therefore cannot be in-place editing of any object. The mechanisms
compatible with the invariant are:

1. **Rewrite-and-supersede**: build new segments without the subject's
   records, publish a record that atomically swaps inputs for outputs in
   new snapshots (exactly compaction's publish-then-supersede shape), and
   let the existing horizon-gated sweep physically remove the inputs.
2. **Durable predicate + query-time exclusion**: a tombstone-like record
   that resolvers observe and queries filter by. Alone this is precisely
   the "query exclusion, not erasure" posture section 11 rejects, but it is
   the correct *bridge* while a rewrite is in flight.
3. **Crypto-shredding**: physical bytes survive; the key dies. Examined and
   rejected below.

### What bucket configuration must guarantee

The whole deletion and GC story silently assumes the bucket has no
lifecycle expiration or versioning rules, and no document states it. Two
concrete failure rows:

- Lifecycle expiration on data prefixes: mass permanent loss under
  live commit records, data unrecoverable. ADR-0019 already *rejected*
  S3 lifecycle rules as a retention mechanism for this reason, but rejecting
  them as our mechanism is not the same as telling operators they must not
  configure them. Meanwhile incomplete-multipart reaping
  currently *depends* on an undocumented lifecycle rule.
- Delete on a versioned bucket: 'deleted' data recoverable as a
  prior version, incomplete erasure, invisible to `verify-custody`. A
  versioned bucket silently converts every Ravel delete — retention,
  sweep, and this ADR's erasure — into a soft delete.

### Constraints already landed that this ADR must compose with

- **ADR-0055 (landed)**: per-role credentials. Only the Maintain role
  holds any `s3:DeleteObject` grant, and only over `l0/`, `l1/`, `c/`,
  `idem/`. Every role is denied delete on `sys/*`, `prov`, `catalog/*`, and
  the audit prefix `t/<th>/u/**`. (ADR-0055's 2026-09-23 amendment narrows
  the catalog deny to `catalog/*/HEAD` and grants Maintain delete on
  `catalog/*/snap/*` and `catalog/*/idx/*`, which is what makes an
  unreferenced `.cstat` holding an erased subject's own column value
  reclaimable; see issue #1847.) ADR-0055's consequences call this out by
  name: this ADR's role placement is most naturally an extension of
  Maintain's existing delete-capable role rather than a fifth role. The
  obligation is binding on whichever ADR lands second; this ADR is second,
  and §6 of the Decision addresses it.
- **ADR-0042 (legal hold)**: a `LegalHoldCheck` consulted before every
  physical delete in sweep and retention; a hold present means the delete
  is skipped. Hold records are immutable set/clear audit records folded to
  current state (`crates/ravel-maintain/src/legal_hold.rs`). Erasure must
  define its resolution order against an active hold.
- **ADR-0042 decision 3 / ADR-0055 §3**: bucket-level S3 Object Lock is an
  out-of-band operator step Ravel can neither set nor enforce per object
  (`object_store` 0.14.1 has no per-PUT retention API); `store qualify`
  carries an informational Object Lock/versioning probe. A bucket-default
  retention period is a direct constraint on erasure latency.
- **ADR-0048**: compaction's record-count conservation gate (outputs must
  conserve input sample counts exactly, pre-publish). A rewrite that
  *deliberately* drops records needs its own conservation arithmetic, not
  an exemption.
- **ADR-0046 (read cache)**: query nodes hold raw byte ranges of immutable
  content-addressed objects on local disk, and there is no
  delete-driven invalidation. The acceptance criterion "a subsequent query
  cannot return them from a cache" must hold against both tiers.
- **Catalog contents**: `SnapshotEntry` and `SnapshotPartHeader`
  (proto/ravel/catalog.proto) carry identities, hashes, counts, and
  timestamps — no label or attribute values. Name postings carry metric
  names only. So catalog objects (delete-denied on HEAD under ADR-0055, as
  amended 2026-09-23) hold no subject identifiers, *provided* subject
  identifiers appear only as label/
  attribute values, never inside metric names. That proviso becomes a
  documented requirement (§7). (No longer true of every catalog object:
  `.cstat` and `.kidx` hold attribute values; see the kidx subject-values
  amendment below. A snapshot entry's declared-column stamp holds numeric
  values; see the declared-column stamp amendment below. HEAD holds a copy
  of each `.kidx` slice bound, and an inner bound can be an indexed `key8`
  or confine one to an interval; see the HEAD slice-bound amendment below.)

## Decision

Selective erasure is a **durable erasure request, immediate query-time
exclusion, then an asynchronous rewrite-and-supersede pass in Maintain,
then the existing horizon-gated physical sweep** — the same
transaction-first, exclusion-second, physical-removal-third shape every
other deletion in Ravel already has (docs/consistency-model.md "Deletion
and GC"), extended from bucket granularity to predicate granularity.

### 1. The erasure request: a durable, immutable predicate record

A new additive protobuf message `ErasureRequest` (proto/ravel/commit.proto)
and two additive keys in the object layout (docs/catalog-and-mvcc.md):

```
t/<tenant_hash>/<signal>/del/<request_id>.dreq    erasure request (CreateIfAbsent, immutable)
t/<tenant_hash>/<signal>/del/<request_id>.done    completion record (CreateIfAbsent, immutable)
```

`ErasureRequest` fields: identity (tenant_hash, signal, request_id,
created_unix_ns from the injected clock), a **predicate** — a conjunction of
exact-match label/attribute matchers (`key = value` pairs; which attributes
each signal's matcher tests is stated by the attribute scope amendment below)
plus an optional event-time range — and an optional free-text reason. v1
predicates are equality-only: exact semantics by default, no regex (see
Rejected Alternatives). Matching granularity: for metrics, every sample of
every series whose labels satisfy the conjunction (intersected with the time
range if present); for logs and spans, every row/span whose attributes
satisfy it.

Requests are submitted by `ravel-cli erase submit` under the **Admin**
credential — erasure is an operator/compliance workflow, deliberately not a
tenant-facing HTTP endpoint in v1 (see Rejected Alternatives). The request
is durable at `CreateIfAbsent` ack; that ack timestamp is when every latency
bound below starts.

The `.dreq` object necessarily contains the subject identifier — which is
itself personal data. It is therefore *not* retained forever: §5 defines its
deletion. The `.done` completion record carries only a blake3 hash of the
canonical predicate encoding, the per-bucket dropped counts, timestamps, and
any deferral cause — no plaintext subject identifier — and is permanent
audit evidence of the erasure.

### 2. Immediate logical exclusion (visibility guarantee)

Snapshot resolution gains one small LIST of `t/<th>/<sig>/del/` per resolve
(the prefix is empty for any tenant with no pending erasure, and the listing
shares the resolve's existing store round-trips; if it ever measures as a
cost problem, folding pending-request presence into the catalog HEAD is a
follow-up optimization, not a correctness change). Every pending `.dreq`
predicate is attached to the resolved snapshot, and the scan/materialization
layer filters matching series, rows, and spans out of results — after
fetch, after cache, before any result reaches the caller.

This is the same "durable object in the store, never resolver-side config"
principle ADR-0019 used to reject config-driven age filtering: exclusion
correctness anchors on an object every resolver observes identically, so
there is no config-rollout split-brain.

**Visibility bound**: a query whose snapshot resolves after the request is
durable can never return matching records. Queries already running keep
their pinned snapshots (snapshot isolation), bounded by
`max_query_duration`. So matching data is unreturnable by any query
starting more than 0 seconds — and by *all* queries within
`max_query_duration` (default 30 s) — after the ack.

**Caches**: the disk tier caches raw compressed byte ranges keyed by
content hash (ADR-0046); cached bytes of a pre-rewrite object can only be
consulted by a query whose snapshot references that object, and the filter
above applies to those bytes exactly as to fetched bytes, so no cache tier
can ever surface excluded records to a caller. This satisfies the
acceptance criterion at the semantic level immediately. Physical residue in
caches is bounded separately: the disk tier gains a per-entry max-age
(default 24 h, checked on hit, by the existing eviction walk, and by the
periodic background sweep for entries that are never re-read),
so raw bytes of an erased subject persist on any node's disposable local disk
at most that long past the sweep; RAM-tier decoded structures for a superseded
object are dropped by the same invalidation trigger tombstone observation
already uses (ADR-0010 §10, ADR-0019 consequences). ADR-0046's own posture
("a node with its cache directory deleted mid-flight answers every query
correctly") means an operator needing faster physical cache scrubbing can
simply delete cache directories with zero correctness impact; the
operations guide documents this.

### 3. The rewrite pass: physical erasure by rewrite-and-supersede

A new maintenance rule in `Mode::Maintain` (alongside compaction, retention,
and sweep in `crates/ravel-maintain`), driven per tenant by the same loop:

1. **Scope**: for each pending `.dreq`, every sealed bucket whose live
   record set (`c/<shard>/<hour>/` listing) could overlap the predicate's
   time range (all buckets when no range is given). Event-time pruning uses
   the records' existing `min/max_event_ts_ns`; unsealed (current) buckets
   are deferred to the next pass — their data is already unreturnable via
   §2, and sealing is bounded by `max_ingest_lag` plus one bucket span.
2. **Rewrite**: read the bucket's live segments (L0 objects, or L1 parts if
   a compaction record is live), decode, drop matching records, re-encode
   into new segments of the **same frozen format version** (RSEG for
   metrics, RLOG for logs, RSPAN for spans — producing new valid instances
   of a frozen format is not a format change; no version bump needed), and
   PUT them under the existing L1 part key shape.
3. **Publish**: one new additive record type, `RewriteRecord`
   (proto/ravel/commit.proto; key `c/<shard>/<hour>/rw.<input_set_hash16>.cmt`,
   same prefix as every other record so the existing single LIST discovers
   it; the hash's preimage and the predecessor field are corrected by the
   rewrite key binding amendment below). It names its exact input set — L0
   commit identities and/or the
   compaction record it supersedes — its output parts, the request_ids
   applied, and per-request dropped counts. Published with
   `CreateIfAbsent`; racing publishers resolve exactly as compaction races
   do.
4. **Conservation, adapted, not waived**: pre-publish the pass asserts
   `sum(output sample_count) + sum(dropped counts) == sum(input
   sample_count)`, the ADR-0048 gate rearranged for deliberate drops. Any
   inequality aborts with a typed error and publishes nothing; the inputs
   stay live and the abandoned parts age out under the unreferenced-part
   rule, exactly as an aborted compaction's do.
5. **Resolver semantics**: a `RewriteRecord` excludes its inputs from new
   snapshots exactly as a `CompactionRecord` does. But **overlap
   harmlessness does not hold for rewrites** — the outputs deliberately
   lack records the inputs contain, so a snapshot including both would
   resurrect erased records through query-time dedup. Two things close
   that hole: (a) the maintenance driver serializes compaction and rewrite
   per bucket — both already run inside the single per-tenant Maintain
   loop (single-replica Recreate deployment, ADR-0034), and leased
   maintenance (ADR-0065) must preserve per-bucket exclusivity as a stated
   requirement; (b) the §2 query-time filter remains active for a
   request's predicate until the `.dreq` is removed in §5, which by
   construction happens only after no resolvable snapshot can still
   reference any pre-rewrite input. Correctness therefore never depends on
   the race not happening; the serialization is an efficiency measure.
   **Amended:** that last clause is wrong for the producer side. The
   query-time filter bounds what a query returns while a request is pending,
   but it does not stop a compactor from publishing a second record set over
   a bucket a rewrite already covers, and once both records are live the
   bucket serves two part sets for good -- including after the `.dreq` is
   removed and the filter stops applying, which is exactly when the erased
   records become returnable again. Compaction
   (`crate::compact::compact_bucket`) and format migration
   (`crate::rewrite::migrate_bucket_format`) now refuse a bucket whose listing
   already holds a rewrite record, reporting `RewritePresent` and leaving the
   bucket untouched. This closes the case where the rewrite record is already
   durable by the time the compactor lists the bucket, and that closure is a
   correctness requirement, not an efficiency measure. It does not replace the
   driver's per-bucket serialization of compaction and rewrite, which stays
   load-bearing for the concurrent case: both the guard and the rewrite pass
   list-then-act with no compare-and-swap, and the two passes publish under
   different keys, so neither can observe the other's record before it
   commits. An interleaving where compaction lists first (no rewrite record
   yet), then the rewrite pass lists, resolves, and publishes before
   compaction publishes, still ends with both records live and neither
   superseding the other -- worse than the original hazard, because every
   later rewrite pass over that bucket then fails on multiple live records
   and the pending request's marker is never removed. That window is closed
   only by a compare-and-swap or an explicit claim on the bucket, and this
   change does not close it (closed since: see the compaction-fence
   amendment below).
6. **Physical removal**: the rewrite's inputs become superseded inputs to
   the existing sweep (`sweep_superseded`), deleted after
   `protection_horizon`, under the same `LegalHoldCheck` gate as every
   other delete.

### Amendment: the rewrite key must bind to the applied request set, and a rewrite must be able to name a non-L0 predecessor

<!-- amendment-applies: sections="3. The rewrite pass: physical erasure by rewrite-and-supersede" pointer="rewrite key binding amendment" -->

Implementing decision 1 and this decision's `RewriteRecord`
shape found two problems a checkpoint proved rather than
merely argued.

**The collision.** `input_set_hash` was specified as "blake3 over the
sorted inputs" and the key as `rw.<input_set_hash16>.cmt`. A second
erasure batch over a bucket whose live record set has not otherwise
changed since a prior rewrite -- the ordinary case, since sealed buckets
are largely static -- names the identical L0 input set and therefore
hashes to the identical key. Published `CreateIfAbsent`, the second
batch can never land: it collides with the first rewrite's own record
and is silently rejected as already-existing. This defeats "once per
request batch" (decision 3 point 3) for every batch after the first over
a given bucket, which is a compliance dead end for a subject named in a
second, later DSAR against data a first DSAR already caused to be
rewritten.

**The predecessor gap.** Decision 3 point 3 already says a rewrite names
"L0 commit identities *and/or* the compaction record it supersedes" --
but the checkpoint found no field able to carry the second case, and
none able to name a *prior rewrite* as a predecessor at all, which
decision 3 point 3's "recursively" implication (a rewrite superseding an
earlier rewrite, for a bucket erased twice) requires. Reusing
`CompactionInputIdentity` (`RewriteRecord.inputs`, field 6) only names L0
identities; it cannot name a `CompactionRecord` or `RewriteRecord` key.

**Fix, both additive, no field renumbered:**

- `RewriteRecord` gains `string superseded_record_key = 11` (the next
  free field number): the exact key of the live `CompactionRecord` or
  `RewriteRecord` this rewrite supersedes as a whole, populated instead
  of `inputs` when the bucket's live record set is already a compaction
  or rewrite output rather than raw L0 objects. `inputs` (field 6) is
  used exactly as before when the live record set is raw L0. Exactly one
  of `inputs` (non-empty) or `superseded_record_key` (non-empty) is set;
  a decoder must reject a record with both empty or both non-empty as
  invalid. This directly satisfies decision 3 point 3's "and/or" clause,
  which was previously aspirational text with no schema behind it, and
  makes recursive supersession (rewrite-of-a-rewrite) nameable: the
  predecessor's key is just a string, regardless of whether it is a
  `l1.<hash16>.cmt` or an `rw.<hash16>.cmt` key.
- `input_set_hash`'s preimage is corrected to bind the applied request
  set, not only the input set: `blake3(canonical_input_bytes ++
  sorted(applied request_ids))`, where `canonical_input_bytes` is the
  sorted-inputs encoding the field already used (or, when
  `superseded_record_key` is set instead, that key's own bytes) and
  `sorted(applied request_ids)` is the lexicographically sorted list of
  `RewriteDrop.request_id` values this record applies (field 9). Two
  batches with different request_ids now hash differently and never
  collide, closing the bug. A retry of the *same* batch (same inputs,
  same applied request_ids -- the crash-and-retry case decision 3's
  `CreateIfAbsent` idempotency depends on) still hashes identically and
  still lands for free, so idempotent retry is preserved exactly as
  designed.

This is a key-derivation and schema-additivity correction to decision 3,
not a new decision; it must land before any code that encodes
supersession matching on top of `RewriteRecord` or that
publishes rewrite records.

### 4. Completion, verification, and the stated worst-case bound

When every bucket in a request's scope has a live record set consisting
only of rewrite outputs with that request applied (re-verified by a fresh
LIST per bucket, the ADR-0048 re-verify discipline), the pass writes the
`.done` record. Completion is verified, not assumed. The unsealed bucket
completion amendment below adds a second condition: no `.done` while a
bucket that was in the request's scope at the acknowledgement is still
open. The catalog completion amendment at the end of this ADR adds a
condition on the catalog HEAD.

**The deletion guarantee Ravel makes**, to be stated normatively in a new
"Deletion guarantees" section of docs/consistency-model.md:

| Stage | Guarantee | Worst-case bound (defaults) |
|---|---|---|
| Query exclusion | No query whose snapshot resolves after the request ack returns matching records, from store or any cache tier | immediate; all in-flight queries drained within `max_query_duration` (30 s) |
| Rewrite complete (`.done`) | Every live segment, index entry, and derived dataset is free of matching records (scope narrowed, and proved sufficient, by the completion resolver amendment below; the catalog completion amendment below adds a condition on the catalog HEAD) | `erasure_rewrite_deadline`, default 72 h; a pending request older than this raises an alarm metric |
| Physical bytes gone from the bucket | Superseded inputs swept | `.done` + `protection_horizon` (default `max_query_duration` + 24 h grace) + one sweep interval — with defaults, under 4 days end to end |
| Physical bytes gone from query-node disk caches | Non-durable local copies aged out | sweep + disk-tier entry max-age (24 h); or immediately, by deleting cache directories |

Modifiers, each documented in the same section rather than silently
absorbed: **+D** if the operator enabled bucket-default Object Lock
retention D (§6); **+E_v** noncurrent-version expiration window if bucket
versioning is on (§7); **paused** under an overlapping legal hold (§6). The
un-modified default bound (< 4 days) sits comfortably inside GDPR's
one-month "without undue delay" window; the modifiers are what an operator
must budget deliberately.

Indexes and derived datasets: catalog snapshot entries for superseded
inputs resolve to NotFound → SnapshotInvalidated → re-resolve (the
existing path), and the next fold rebuilds snapshots over the rewrite
outputs; entries and postings themselves contain no subject values
(Context). Exemplar sections ride inside segments and are rewritten with
them. Idempotency markers store only key hashes and commit-token receipts.
The query-audit keyspace is the one derived store that may hold subject
values (matcher values in audited query text); it is deny-deleted
under ADR-0055 and owned by the audit work (ADR-0062) — see Consequences.

**Correction:** "the next fold rebuilds snapshots over the rewrite outputs"
above is true only within `fold_reconcile_window_hours` (default 26h) of
the fold that observes the rewrite -- ADR-0063's incremental fold does not
re-list an already-folded hour outside that window, and a rewrite's inputs
stay physically GET-able (no `NotFound` to force a re-resolve) until the
horizon-gated sweep runs, so there was no other mechanism to fall back on.
A later change closed the in-window case by adding `RewriteRecord` to the fold
reconcile pass's trigger set (docs/catalog-and-mvcc.md "Fold reconcile
pass"), so a rewrite into a bucket within the window is picked up by the
very next fold, same as a late compaction record. The out-of-window case
remains open: the rewrite pass's own scope (§3.1, "every sealed bucket ...
all buckets when no range is given") is far wider than 26 hours, so a DSAR
against data outside the reconcile window is not automatically re-folded,
and the folded snapshot can keep serving the pre-erasure input until
something else forces a re-fold of that hour. The targeted refold
amendment below names that mechanism and makes it callable on demand.

This is now a **binding requirement on the rewrite pass**, not a
follow-up nicety: the pass's completion verification (§4 above, "re-verified by
a fresh LIST per bucket") must not write `.done` for a bucket based on a
fresh LIST alone, because a fresh LIST is blind to what the FOLDED
snapshot currently serves -- it can correctly observe "this bucket's live
record set is now rewrite-output-only" and still write `.done` while a
stale folded snapshot, outside the reconcile window, keeps resolving the
pre-rewrite input. The pass must derive its "is this bucket's contribution
current" check the same way the resolver and the fold do (through
`resolve_rewrite_supersession` and `classify_bucket`, not a bucket LIST in
isolation), or must force a reconcile of every bucket in a request's scope
(regardless of window) before writing `.done`. Either approach is
acceptable; writing `.done` from a fresh-LIST check alone is not.
(The catalog completion amendment at the end of this ADR adds a condition
to either approach: completion also waits for the catalog HEAD.)

**The sibling case makes the same requirement sharper.** Decision 3 point 5
already says overlap harmlessness does not hold for rewrites. Two live
rewrites over one bucket, neither superseding the other, therefore defeat
each other: request A's subject is dropped from rewrite A's output but
still present in rewrite B's, and vice versa. A completion check phrased
as "this bucket's live record set is rewrite-output-only" reads TRUE in
exactly that state, so the pass would write `.done` for request A, §5 would
then delete A's `.dreq` after the horizon, the §2 query-time filter would
stop applying, and A's subject would be served permanently out of rewrite
B's output. The pass's per-bucket completion condition for request R is
therefore not "rewrite-output-only" but "**every live (non-superseded)
rewrite record in this bucket names R in its `drops`**"; anything weaker
turns the sibling state into permanent, silent erasure failure. A later change
makes the state observable: `Catalog::rewrite_sibling_conflicts` is
raised by every site that resolves rewrite supersession (snapshot
resolution, the index fold, and the read-your-write token fallback), so a
deployment that ever reaches it alarms rather than serving it as ordinary
overlap.

Also folded into this correction: `resolve_rewrite_supersession`'s
absent-predecessor case (a named `superseded_record_key` no longer present
in the bucket's live listing) currently stops the chase cleanly and
excludes only what it has already discovered up to that point. This is
sound when the predecessor was genuinely swept (its own inputs are gone
too), but is a silent under-exclusion if a sweep-ordering anomaly ever
left the predecessor's inputs live while the predecessor record itself was
removed. The pass's completion verification is the intended safety net for this
case too (a live but un-superseded-per-the-chain input fails the "live
record set is rewrite-output-only" check), so the pass must not derive that
check independently of the same exclusion logic the resolver uses, or this
net has a hole matching the shape above.

### Amendment: a targeted refold closes the out-of-window gap on demand

<!-- amendment-applies: sections="4. Completion, verification, and the stated worst-case bound" pointer="targeted refold amendment" -->

The "out-of-window case remains open" correction above named the gap but no
mechanism to close it on demand; `Catalog::fold_with_refold_request` (issue
#526, ADR-0063 amendment) is that "something else." It takes a
caller-supplied set of ingest hours and re-lists them in the same fold call
that would otherwise only run the fixed reconcile window and the
retention-frontier band, so a DSAR against an out-of-window hour can be
re-folded without waiting for the horizon-gated sweep or a coincidental later
write into that bucket. (The catalog completion amendment at the end of this
ADR adds the erasure completion pass as a requester of this refold, and
says which part of that is on main.)

**The no-op carve-out (#1781 review item):** a request submitted to a fold
call that turns out to be a no-op (nothing newly sealed beyond the previous
watermark) reconciles **zero hours**, regardless of what it names. The
targeted pass sits inside the same reconcile branch as the fixed window and
the frontier band, and a no-op fold returns `no_op_report(...)` before that
branch is ever reached -- the request is not evaluated and denied, it is
never inspected at all. `FoldReport::refold_hours_reconciled` reports the
count of hours the pass actually re-listed and is `0` on the no-op path, so a
caller retrying a DSAR-driven refold against an unchanged watermark can tell
"nothing sealed since last time" apart from "the request was serviced" by
reading that field rather than assuming success from `no_op: false`.
(Narrowed by the held-open refold amendment at the end of this ADR: a no-op
fold over hours an operator-asserted seal holds open does run the targeted
pass, and can report reconciled hours.)
(Narrowed again by the refold without advance amendment at the end of this
ADR: a no-op fold given a non-empty request runs the pass too.)

### Amendment: completion routes through the catalog resolver, and the `.done` scope is stated to match what the pass verifies

<!-- amendment-applies: sections="4. Completion, verification, and the stated worst-case bound" pointer="completion resolver amendment" -->

A later change closes two checkpoint findings (F1 and F3) against the
landed rewrite pass (`services/ravel-server/src/maintain.rs`).

**F1 (completion diverged from the query path).** The pass decided
completion from its own bucket outcomes, which classify each bucket through
ravel-maintain's LOCAL one-hop `resolve_live_record` -- it picks a bucket's
live compaction/rewrite record but never computes which raw L0 inputs a
query still resolves through the full chain. That is precisely the blindness
this §4 correction forbids: a bucket whose live rewrite names the request,
but whose chain fails to exclude an L0 input a snapshot still serves (the
absent-predecessor / partial-input case, or a live sibling rewrite), read
"done" to the pass while the query kept serving the subject. Fixed by
routing completion through the SAME resolver the query runs:
`resolve_rewrite_supersession` (now `pub`) is called from a new
`ravel_maintain::bucket_erasure_completion`, which reconstructs
`Catalog::process_bucket`'s served set on a fresh per-bucket listing and
blocks a request whose subject is still served by a live L0 record,
compaction part, or sibling rewrite. `run_erasure_pass` writes a `.done`
only for a request no in-scope bucket blocks. The pass still resolves its
own rewrite inputs one-hop (the ADR permits that for the rewrite's own
decode); the residual is that a genuinely inconsistent bucket the two
resolvers disagree on is not re-rewritten this tick -- the gate blocks its
`.done` and the request alarms on `erasure_rewrite_deadline` rather than
falsely completing. Blocking is the safe failure.

**F3 (the `.done` scope over-asserted).** §4's table row claimed "every live
segment, index entry, and derived dataset is free of matching records," but
the pass walks only `c/<shard>/<hour>/` commit records. Determination: index
objects and ADR-0028 analytics CANNOT hold a record matching an erasure
subject, so the commit-record pass is sufficient, not under-asserting.
Index objects (`SnapshotEntry`, `SnapshotPartHeader`, name postings) carry
identities, hashes, counts, and metric names -- never label/attribute values
(§7 point 5's requirement; narrowed by the kidx subject-values amendment
below, since `.kidx` leaves and `.cstat` objects do hold attribute values
and are cleared by the fold and the catalog sweep instead; narrowed again
by the declared-column stamp amendment below, since a `SnapshotEntry`'s
stamp holds numeric values; narrowed again by the HEAD slice-bound
amendment below, since HEAD copies each `.kidx` leaf's slice bounds; and the
catalog completion amendment below has the pass check what the HEAD it read
names). ADR-0028
analytics is a pure query-time stage
(`ravel-analytics` has no clock/IO/object-store/catalog) that runs *after*
the query-time exclusion filter and persists nothing durable, so a derived
result can never surface an erased subject and there is no derived object to
clear. docs/consistency-model.md's `.done` row and "Scope and interactions"
section are narrowed to state this proof explicitly. The two honest
residuals are unchanged and already tracked: the out-of-window folded
snapshot (§4 open item, above) and the query-audit keyspace (ADR-0062).
(The catalog completion amendment below makes the first of them hold
`.done` back.)

### Amendment: completion waits for a bucket that was open at the acknowledgement

<!-- amendment-applies: sections="4. Completion, verification, and the stated worst-case bound" pointer="unsealed bucket completion amendment" -->

2026-09-07. Section 3 point 1 defers an unsealed bucket to the next pass. The
completion gate in section 4 read that deferral as an exclusion from scope and
let a request complete while such a bucket was still open. Completion now
blocks instead: no `.done` is written while any bucket that was in the
request's scope at acknowledgement is unsealed.

"In scope at acknowledgement" includes the hour open at the ack even before its
first commit record is published. Bucket discovery is a listing of the
commit-record prefix, and a flush still buffering at the ack has not published a
commit record, so that hour has no entry in the listing yet -- "nothing
committed yet" is exactly the state such a flush leaves behind. A pass that
examined only the listed hours would never see the bucket, complete the request,
and leave the hour to seal carrying the subject's pre-ack records that no later
pass revisits: the same resurrection this amendment prevents, reached by never
discovering the bucket rather than by deferring an examined one. The pass
therefore derives the ack hour from the request's `created_unix_ns` and
considers its bucket whether or not the listing returned it; the scope test that
then judges the bucket is the same one it applies to a listed bucket, so the two
paths cannot disagree about what "in scope" means.

The two readings differ in outcome, not in wording. Deferral is a statement
about which pass does the rewrite, and it holds only while a later pass will
still run. A `.done` is what stops the request being pending, so completing on
a deferred bucket turns "the next pass rewrites it" into "no pass rewrites
it": the bucket seals carrying the subject's pre-ack records, nothing revisits
it, and the records are served again as soon as the `.dreq` and its query-time
exclusion filter are released under section 5.

Blocking does not reintroduce the section 5 failure it was thought to. A
request's scope is fixed at its acknowledgement (section 1), so a record
ingested afterwards is not data the request can erase, and the bucket that
receives it is not a bucket the request waits on. Only the bucket open at the
acknowledgement can impose the wait, and it seals within `max_ingest_lag` plus
one bucket span plus the seal margin (`max_flush_lifetime +
clock_skew_allowance`): 4 h 5 min with defaults, far inside
`erasure_rewrite_deadline`. A tenant that never stops ingesting therefore
still completes, and its `.dreq` is still released on schedule; the wait ends
on its own rather than on ingest stopping.

Section 3 point 1 is unchanged: the rewrite pass still defers an unsealed
bucket, and the data stays unreturnable through section 2 while it waits.
docs/consistency-model.md's `.done` row carries the normative wording.

### 5. Erasing the erasure request itself

The `.dreq` contains the subject identifier, so it must not outlive its
purpose. A new sweep rule deletes `.dreq` when **all** hold: its `.done`
exists; `now >= done.created_unix_ns + protection_horizon` (the field is
named `completed_unix_ns`, and a further hold applies: see the `.dreq`
release amendment below); and the `LegalHoldCheck` passes. The horizon
wait guarantees no resolvable snapshot
can still include a pre-rewrite input by the time the query-time filter
disappears, closing the §3.5 race window durably. The `.done` record (hash
only, no PII) is permanent.

### Amendment: the .dreq release rule names completed_unix_ns and holds while a superseded input is still resolvable

<!-- amendment-applies: sections="5. Erasing the erasure request itself" pointer="`.dreq` release amendment" -->

2026-09-03. Landing the superseded-input sweep found two mismatches between
section 5 above and the shipped rule.

The completion record's timestamp field is `completed_unix_ns`, not
`created_unix_ns`: `ErasureCompletion` carries no `created_unix_ns`. The
horizon wait in section 5 reads `now >= completed_unix_ns +
protection_horizon`. The sweep also holds a `.dreq` past that horizon while
any input a rewrite in the request's supersession chain superseded is still
resolvable through a HEAD-named snapshot part, and while the sweep holds a
bucket whose chain it could not walk back to a raw input for the request's
signal.

The horizon alone proved the query-time filter outlives a resolvable
pre-rewrite input only for the case where the fold had already reconciled
the rewrite by the time the horizon elapsed. The added hold closes the case
where it has not: a chain a snapshot still resolves, or a chain the sweep
could not walk back to a raw input, keeps its requests' `.dreq`s alive past
the horizon. docs/deletion-and-gc.md carries the normative wording of the
rule.

### 6. Interaction with ADR-0055 (WORM / credential scoping / legal hold) — the landed-second obligation

Stated explicitly, per ADR-0055's own consequence:

- **Erasure runs under the Maintain role. No fifth role.** The rewrite
  writes `l1/**` parts and `c/**` records and the sweep deletes `l0/`,
  `l1/`, `c/` objects — all inside grants Maintain already holds. ADR-0055
  predicted this placement; this ADR confirms it.
- **New prefix grants (ADR-0055 §1 table amendment, landed with this
  epic's first implementing commit):** Admin gains `CreateIfAbsent` write
  on `t/*/*/del/**` (submit) — Admin still deletes no tenant data; its only
  delete grants are the `sys/qualify/*` and `sys/pq-probe/*` scratch prefixes.
  Query and Maintain gain read on `del/**` (resolve-time listing; pass
  scoping). Maintain gains delete on `del/*.dreq` **only** (§5).
  `del/*.done` joins the deny-delete set for every role including
  Maintain: completion records are permanent erasure evidence, and they
  can be permanent precisely because they carry no subject identifier.
- **Erasure never touches ADR-0055's deny-delete prefixes.** `sys/*`,
  `prov`, `catalog/*` (narrowed to `catalog/*/HEAD` by ADR-0055's 2026-09-23
  amendment, which is what lets an unreferenced `.cstat` holding an erased
  value be deleted at all), and `u/**` hold no subject attribute values
  (Context; §7 requirement; `catalog/*/idx/` `.cstat` and `.kidx` objects
  are the exception, see the kidx subject-values amendment below, and so
  are `.csnap` snapshot parts through their numeric stamps, see the
  declared-column stamp amendment below, and so is `catalog/*/HEAD` itself
  through its copy of the `.kidx` slice bounds, which leave HEAD through a
  fold that re-encodes the part and not by a delete, though a re-encode does
  not always clear an erased value from them, and which a replaced HEAD
  version keeps for `E_v`, or under a lock until the later of that and its
  retain-until, see the HEAD slice-bound amendment below), so the
  WORM boundary and subject erasure are
  disjoint by construction (replaced by the catalog completion amendment
  below) — except the audit keyspace, which ADR-0062
  fixes (Consequences).
- **Legal hold wins over erasure, and the precedence is visible.** The
  rewrite pass and the superseded-input sweep both consult
  `LegalHoldCheck`; a bucket under an overlapping hold is skipped, the
  request stays pending, and its status (via `ravel-cli erase status` and
  the eventual `.done`) records `deferred: legal hold <scope>`. Query-time
  exclusion (§2) stays active throughout — a hold preserves evidence
  against destruction; it does not oblige Ravel to keep serving the data
  in query results. Erasure never clears a hold: clearing is the existing
  Admin-only, separately-audited `ravel-cli` legal-hold operation
  (ADR-0042/ADR-0055), a deliberate human act. When the hold clears, the
  next pass completes the erasure with no re-submission. The erasure-
  latency clock for held ranges is explicitly paused, and the deletion-
  guarantees doc says so — a deployment whose legal obligations can
  conflict (a litigation hold against an erasure demand) gets a truthful
  mechanical answer: the hold wins until an authorized human clears it.
  (The catalog completion amendment below states what a hold over a
  catalog key pauses.)
- **Bucket-level Object Lock**: if the operator enabled compliance-mode
  default retention D (the out-of-band step ADR-0042 documents), S3 itself
  refuses the sweep's deletes until each object's retain-until passes
  (corrected by the 2026-09-30 Object Lock amendment below: it does not); the
  physical bound becomes `max(bound, D)` (corrected by the same 2026-09-30
  Object Lock amendment: it is `max(bound + E_v, D)`) and §7's
  required-configuration section instructs operators with erasure
  obligations to prefer scoped legal holds over blanket default retention, or keep D inside their
  erasure SLA. Ravel's code needs no change for this: sweep deletes
  already treat per-object failures as retryable residue (moot under the
  2026-09-30 Object Lock amendment below: Object Lock refuses none of these
  deletes, and that amendment states which sweeps tolerate a refusal from a
  deny policy) and the
  tombstone/record-last ordering already tolerates partial passes.

### 7. Required bucket configuration

A new normative "Required bucket configuration" section in
docs/object-store-contract.md (summarized in docs/guides/operations.md and
kubernetes.md), replacing an unstated assumption with a stated
contract:

1. **Object versioning: OFF unless deliberately paired.** On an
   unversioned bucket, Ravel's deletes are physical; every bound in §4
   holds as stated. If versioning is enabled (an operator DR choice), the
   operator MUST configure noncurrent-version expiration with
   `NoncurrentDays = E_v` plus expired-delete-marker cleanup on all `t/`
   prefixes, and every physical-erasure and retention bound gains +E_v.
   Versioning without that rule silently inverts every deletion guarantee
   in the system and is an unsupported configuration.
2. **No lifecycle expiration or transition-to-archival rules on any Ravel
   prefix** (`t/**`, `sys/**`). A lifecycle expiration deletes data out
   from under live commit records (mass permanent loss);
   transitions to non-instant-retrieval classes break reads. Ravel's own
   retention (ADR-0019) is the only sanctioned age-out mechanism.
   Instant-access storage-class transitions (e.g. to IA) are permitted.
3. **Exactly two sanctioned lifecycle rules**:
   `AbortIncompleteMultipartUpload` (required with a cleanup period of 7
   days or less per docs/object-store-contract.md, because nothing in Ravel
   reaps abandoned multipart parts — this also converts an undocumented
   dependency into a documented one), and
   the noncurrent-version expiration of point 1 when versioning is on.
4. **Object Lock**: bucket-default retention is supported but extends the
   erasure bound per §6; scoped legal holds (ADR-0042) are the recommended
   compliance mechanism when erasure obligations coexist. (The
   catalog completion amendment below states the recommended catalog lock
   scope.)
5. **Subject identifiers live in label/attribute values, not metric
   names.** Name postings under the `catalog/` prefix (whose HEAD is
   delete-denied; see ADR-0055's 2026-09-23 amendment) retain
   metric names; a deployment that embeds subject IDs in metric names is
   outside the erasure guarantee, and the doc says so.

Enforcement teeth, matching what the platform can actually see:
`ravel-cli store qualify`'s existing informational probe (ADR-0055 §3) is
extended to report bucket versioning state and the presence/absence of the
sanctioned lifecycle rules where the backend exposes them, recorded
alongside `sys/qualification`; `ravel-cli verify-custody` gains a
versioning-aware mode that, on a versioned bucket, also lists noncurrent
versions under swept keys and reports "deleted but recoverable as prior
version" as a distinct anomaly class — closing the "invisible to
verify-custody" gap. Both remain informational-plus-alarming rather
than startup-blocking, consistent with ADR-0042/0055's honest-gap framing:
`object_store` cannot enforce bucket policy, so Ravel reports what it can
observe and documents what it requires.

## Rejected alternatives

**Query-time exclusion only (durable predicate tombstones, no rewrite).**
Rejected as the end state — it is, verbatim, the posture already
condemned: "query exclusion plus whole-object
deletion, not erasure." Bytes remain in the bucket, in backups, and in
caches indefinitely; a credential holder or a versioned-bucket restore
recovers them. It survives in this design only as the bounded bridge (§2)
between request and rewrite, which is what makes the acceptance
criterion's "a subsequent query cannot return them from a cache" hold
immediately rather than at rewrite completion.

**Crypto-shredding (per-subject or per-record keys; erasure = key
destruction).** Rejected for subject granularity. (a) Subjects are not
known at write time: an erasure request may name any attribute value, so
per-subject encryption would require partitioning every segment by every
potential future subject — but segments are deliberately columnar,
multi-series, content-addressed objects; per-subject partitioning explodes
object count and destroys the 8 MiB-object economics the whole store is
built on. (b) Per-record keys put a key lookup on every read path and make
query latency a KMS function. (c) Key destruction moves the erasure
guarantee's root of trust outside the bucket into a KMS, while "object
storage is the source of truth" is the repo's first invariant, and
out-of-bucket durability dependencies are their own
risk class. (d) Ravel does not even have per-*tenant* KMS yet
(ADR-0062). Tenant-granularity crypto-erasure via
per-tenant KMS revocation is that work's natural complement to this ADR — it
covers offboarding and backup-copy erasure, which rewrite cannot reach —
and this ADR deliberately leaves that layer to it rather than half-building
it here. Flagged in Consequences.

**Synchronous rewrite-on-request (erase inline in the request path).**
Rejected. (a) Cost is unbounded and front-loaded: a subject spread across
every hour bucket means a full tenant scan-decode-reencode inside one
request. (b) It cannot actually deliver "immediately erased": superseded
inputs still must outlive `protection_horizon` for pinned queries, so the
physical bound barely moves. (c) It would put segment writes and deletes
in whatever process serves the request — under ADR-0055 that process's
credential would need write+delete grants that deliberately exist only in
Maintain; a synchronous path would reopen the credential boundary ADR-0055 just
closed. (d) Visibility, the thing that genuinely must be immediate, is
already immediate via §2 without any of this cost.

**Applying erasure predicates during regular compaction instead of a
dedicated pass.** Rejected: compaction is a verbatim page copy with an
exact conservation gate (ADR-0048) and runs once per bucket — buckets
already compacted (the common case for a subject's history) would never be
revisited, so erasure latency would be unbounded for exactly the data most
likely to be covered. A dedicated `RewriteRecord` also keeps "this record
deliberately dropped N records for request R" auditable and
conservation-checkable, instead of overloading compaction's "outputs equal
inputs exactly" invariant with a second meaning.

**Regex or non-equality predicates in v1.** Rejected: erasure is
irreversible, so over-matching is unrecoverable; exact-match conjunctions
are auditable, cheap to evaluate at scan time, and match the shape of real
DSAR requests (a known identifier). Widening the predicate language is
additive later.

**A tenant-facing HTTP erasure endpoint in v1.** Rejected for now: a
tenant bearer token that can irreversibly destroy data is a new
threat-model surface (forged-request and audit-gap concerns already
exist on the existing surfaces), and DSAR fulfilment is an
operator workflow in practice. The CLI/Admin path establishes the
mechanism; an authenticated API can be layered on once the audit
hardening (ADR-0062) lands. Additive later.

**Deny-delete `del/` entirely and keep requests forever.** Rejected: the
request record contains the subject identifier — retaining it forever is
itself a GDPR violation (the same trap as the audit PII gap). Split
records (`.dreq` deletable after completion + horizon, `.done` permanent
and PII-free) get permanent audit evidence without permanent PII.

## Consequences

- **New additive frozen-contract surface, via this ADR as the required
  ADR**: two protobuf messages (`ErasureRequest`, `RewriteRecord`) in
  proto/ravel/commit.proto, and three additive key shapes (`del/*.dreq`,
  `del/*.done`, `c/.../rw.<hash>.cmt`) in docs/catalog-and-mvcc.md.
  Existing keys, messages, and segment formats are untouched; rewritten
  segments are new instances of existing frozen versions. No version
  bumps.
- **docs/consistency-model.md gains a normative "Deletion guarantees"
  section** (§4's table plus modifiers) and its Deletion-and-GC table
  gains two rules (rewrite supersession; `.dreq` removal).
  **docs/object-store-contract.md gains "Required bucket configuration"**
  (§7). Operations and kubernetes guides updated in the same commits as
  the behavior.
- **ADR-0055's role table is amended** (Admin write on `del/**`;
  Query/Maintain read; Maintain delete on `.dreq` only; `.done`
  deny-deleted) with matching IAM policy JSON in the operations guide,
  following ADR-0055's own in-place amendment precedent.
- **Maintain gains a third destructive responsibility** after retention
  and sweep. It stays inside the existing single per-tenant loop;
  per-bucket exclusivity between compaction and rewrite becomes a stated
  requirement on the leased-maintenance design (ADR-0065).
- **Rewrite is the first machinery that decodes and re-encodes segments
  with intentional record drops.** The adapted conservation gate (outputs
  + dropped = inputs) is the guard rail; property tests must cover all
  three signal codecs' filter-and-reencode paths, and corrupt-input tests
  must produce typed errors, never partial rewrites.
- **Cost**: erasure of a widely-spread subject re-reads and re-writes
  every covered bucket once per request batch. The pass batches all
  pending requests per bucket into one rewrite (one `RewriteRecord` can
  apply many request_ids), so N concurrent DSARs cost one rewrite, not N.
  Storage temporarily doubles for covered buckets until the horizon-gated
  sweep clears inputs — same transient shape as compaction.
- **Interaction with the audit work (ADR-0062), flagged as required**: (a)
  the query-audit keyspace persists matcher values under a
  deny-deleted prefix, so audited erasure-adjacent queries can retain
  subject identifiers outside this ADR's reach — ADR-0062's PII
  policy (hash/tokenize matcher values) is what closes that, and this
  ADR's guarantee statement must name the audit keyspace as excluded
  until it lands; (b) per-tenant KMS revocation (ADR-0062) is the
  tenant-granularity, backup-reaching crypto-erasure complement to this
  ADR's subject-granularity physical erasure — the deletion-guarantees
  doc will present them as the two layers they are.
- **Interaction with ADR-0058/0059 (DR posture)**: replicas or external
  backups of the bucket are outside Ravel's deletion reach by definition;
  the deletion-guarantees section states that erasure applies to the
  primary bucket, and operators with replicated buckets must apply the
  same lifecycle discipline (§7) to replicas — an honest scope statement,
  not a new mechanism.
- **What this ADR does not do**: no tenant-facing API (v1), no regex
  predicates, no crypto-shredding, no per-tenant KMS, no change to
  retention semantics, no fifth credential role.
- **Sequencing with leased maintenance (ADR-0065)**: ADR-0065 recommends
  this work land after it, because the rewrite pass breaks its "interior
  zone is inert" scheduling assumption and needs its `invalidate` hook.
  This ADR's rewrite pass should call that hook once leased maintenance
  lands; if this work starts first, it must not assume the hook exists.

## Amendment (2026-09-30, #2220): Object Lock does not refuse the sweep's delete

<!-- amendment-applies: sections="6. Interaction with ADR-0055 (WORM / credential scoping / legal hold) — the landed-second obligation" pointer="2026-09-30 Object Lock amendment" -->
<!-- amendment-supersedes: phrase="refuses the sweep's deletes until each object's retain-until passes" pointer="2026-09-30 Object Lock amendment" -->
<!-- amendment-supersedes: phrase="the physical bound becomes `max(bound, D)`" pointer="2026-09-30 Object Lock amendment" -->
<!-- amendment-supersedes: phrase="treat per-object failures as retryable residue" pointer="2026-09-30 Object Lock amendment" -->

Decision 6's "Bucket-level Object Lock" bullet says S3 refuses the sweep's
deletes under a compliance-mode default retention `D`. It does not. Object
Lock requires a versioned bucket, and every Ravel delete names no version
id: `S3Store::delete` calls `object_store` 0.14.1's `ObjectStoreExt::delete`,
which for S3 goes through `delete_stream` to `bulk_delete_request` and sends
a `DeleteObjects` request (`POST /?delete`) whose body carries only the
`Key`, never a `VersionId`. Only `disable_bulk_delete`, which Ravel never
sets, would send a path DELETE instead, and that carries no version id
either. On a versioned bucket that request succeeds and inserts a delete
marker. Object Lock protects object versions, not the current-version
pointer, so it refuses a delete naming a locked version's id and a lifecycle
expiration of that version, and nothing Ravel sends. The request Ravel sends
is pinned by `a_delete_is_one_delete_objects_request_with_no_version_id` in
`crates/ravel-object-store/tests/s3_http_faults.rs`; what S3 does with it is
AWS S3 semantics, not something the repository can test.

So under `D` the sweep's deletes succeed, the key reads as absent to Ravel,
and the sweep carries on as on an unlocked bucket. The locked version stays
in storage as a noncurrent version until its retain-until has passed and the
`NoncurrentDays = E_v` expiration rule §7 requires removes it; lifecycle does
not remove a version while it is locked. The physical bound is therefore
`max(bound + E_v, D)`, and it comes from noncurrent-version expiry and `D`,
not from the sweep waiting. The advice to prefer scoped legal holds over
blanket default retention, or to keep `D` inside the erasure SLA, stands. The
refusals a sweep does meet come from a deny policy or a credential without
`s3:DeleteObject`. S3 reports such a refusal per key inside the
`DeleteObjects` 200 response, and `S3Store::delete` maps a per-key
`AccessDenied` to `StoreError::AccessDenied`. The superseded-input sweep
tolerates that class per supersession chain, holding back only the refused
key's chain unless every delete in the pass was refused. No other sweep
tolerates it: the unreferenced-catalog sweep, the orphan and
unreferenced-part sweeps, and the erasure-request sweep each fail their pass
on the first refused delete.

docs/object-store-contract.md "Required bucket configuration" and
docs/deletion-and-gc.md "Modifiers to the bound" carry the corrected
behaviour, including the same correction for a scoped per-object retention
on commit records and the catalog keyspace, whose locked version's
retain-until they write `R`.

## Amendment (2026-10-03, #2199): the compaction-fence amendment

<!-- amendment-applies: sections="3. The rewrite pass: physical erasure by rewrite-and-supersede" pointer="compaction-fence amendment" -->

Decision 3 point 5 left one window open: a compaction that lists a bucket
before an erasure rewrite of it publishes can still publish afterwards,
because the two records have different keys and neither pass sees the
other's record before it commits. ADR-1029's 2026-10-03 amendment closes it
with an explicit claim, the remedy point 5 names. Every pass that publishes
a compaction record or an erasure rewrite record of a bucket (the
supervisor's compaction and erasure passes, `ravel-cli maintain
compact-bucket`, `compact-tenant` and `migrate`) takes that bucket's
compaction claim before it builds and holds it through its record PUT, and
re-lists the bucket's records just before publishing, publishing nothing if
the set it planned from changed. A pass refused the claim backs off; an
erasure rewrite that backs off is deferred, so its request's `.done` is not
written and the query-time filter keeps applying. Callers that take no claim
(`--no-claim`, `coordination = off`) keep only the re-list, and a claimed
owner that stalls past its lease between its re-list and its PUT is caught by
neither; ADR-1029's amendment states both windows.

## Amendment (2026-10-10, #2691): a no-op held-open fold runs the targeted pass

<!-- amendment-applies: sections="Amendment: a targeted refold closes the out-of-window gap on demand" pointer="held-open refold amendment" -->

ADR-2677's held-open amendment keeps an hour sealed early by an
operator-asserted seal open to late commits until the margin passes it:
every fold re-lists that hour, including a fold that does not advance the
watermark. Such a fold now also runs the targeted re-fold pass for the
requested hours outside the held range, before it decides whether it is a
no-op, so `FoldReport::refold_hours_reconciled` can be nonzero on a fold
that reports `no_op: true`. The no-op carve-out above still holds for every
other no-op fold: one with no held-open hour returns before the pass and
reconciles zero hours. (Since the refold without advance amendment at the
end of this ADR, that holds only for a fold with an empty request.) The
scheduled folder removes a queued request after a
fold that is not a no-op, as before, and after a no-op fold only when that
fold reconciled at least one requested hour. A request whose hours all lie
in the held range counts zero and stays queued until the first fold that
advances the watermark, which removes it. (Since the refold without advance
amendment at the end of this ADR, the first fold once no hour is held open
re-lists the named ones and removes it, which can come before the watermark
advances.)

## Amendment (2026-10-15, #2994): `.kidx` leaves carry subject values

<!-- amendment-applies: sections="Constraints already landed that this ADR must compose with|Amendment: completion routes through the catalog resolver, and the `.done` scope is stated to match what the pass verifies|6. Interaction with ADR-0055 (WORM / credential scoping / legal hold) — the landed-second obligation" pointer="kidx subject-values amendment" -->

ADR-2707 decision 4 adds the per-part key-index leaf,
`t/<tenant_hash>/catalog/<signal>/idx/<watermark>.<hash16>.kidx`, which the
catalog fold now writes for logs and spans (docs/catalog-and-mvcc.md,
"Per-part key-index leaves"). A leaf holds the `key8` of every indexed
value: an `I64` value verbatim (its sign-flipped big-endian bytes, which
are reversible), the first 8 bytes of the blake3 of a string or bytes
value, and the first 8 bytes of a trace id. The Context's catalog-contents
bullet, the F3 determination in the completion resolver amendment, and §6's
statement that `catalog/*` holds no subject attribute values each say that
index objects carry no label or attribute values. That stops being true for
`.kidx`, as it already had for the per-part `.cstat` (issue #1848), whose
statistics hold declared column values.

What follows for erasure:

- The erasure completion rule for stale catalog objects (issue #1848)
  covers `.kidx` the same way it covers `.cstat`. An erasure rewrite
  supersedes its inputs; the fold that applies the rewrite record
  re-encodes the covering part and builds its leaves from the rewritten
  entries' own KEY_IDX sections, so the new leaf no longer holds the
  subject's `key8` (its slice bounds, which HEAD copies, can still be that
  `key8` or sit beside it: see the HEAD slice-bound amendment below); the
  stale leaf is then named by no HEAD, and the catalog
  sweep deletes it past the protection horizon and counts it in
  `ravel_maintain_catalog_objects_deleted_total{kind="kidx"}`. Leaves live
  under `catalog/*/idx/`, which ADR-0055's 2026-09-23 amendment lets
  Maintain delete.
- Until the rewrite lands, the pending-erasure predicate (§2) keeps
  filtering rows after the index. A leaf names part entries and blocks,
  never rows, so a lookup through it reads the rows the predicate then
  filters, and the index cannot surface an erased subject in a result. No
  query reads a leaf yet; the query path ADR-2707 plans (T10, T11) must keep
  this order.

## Amendment (2026-11-20, #4503): the attribute scope of a matcher, per signal

<!-- amendment-applies: sections="1. The erasure request: a durable, immutable predicate record" pointer="attribute scope amendment" -->
<!-- amendment-supersedes: phrase="logs match row attributes" pointer="attribute scope amendment" -->

Decision 1 said logs match row attributes and did not say whether a subject
named only in a resource or scope attribute is in scope. The query-time
exclusion has matched the merged resource, scope and record view since
`retain_unerased_log_records` became the authoritative exclusion, while the
rewrite matched record attributes only. A logs request naming a resource or
scope attribute was therefore hidden while pending, completed with zero
drops, and served again once its `.dreq` was swept, against decision 2 and
`DreqRemovalCannotResurrect` (#4503).

The scope is now stated, and it is the same for the query-time exclusion and
the rewrite: the rewrite drops exactly the records the exclusion hides, never
more and never fewer.

- Metrics: the series labels. A windowless request drops every sample of a
  matching series; a windowed one drops the in-window samples.
- Logs: the record's own attributes, or its merged view, which is the
  stream's scalar resource and scope attributes overlaid with the record's
  own, the record's value winning on a key collision. A matcher reads the
  first string value under its key in each view; a non-string value never
  matches. The record is dropped when the request's window holds its `ts_ns`
  and the conjunction matches either view.
- Spans: the span's merged attributes, into which ingest already folds the
  resource and scope attributes.

The guarantee covers a bucket whose rewrite for the request ran on a build
with this rule. A bucket an earlier build already rewrote for the request is
skipped as already applied and keeps the records that build did not match;
a new request with a new id for the same subject rewrites it under this
rule.

## Amendment (2026-11-23, #4670): declared-column stamps carry subject values

<!-- amendment-applies: sections="Constraints already landed that this ADR must compose with|Amendment: completion routes through the catalog resolver, and the `.done` scope is stated to match what the pass verifies|6. Interaction with ADR-0055 (WORM / credential scoping / legal hold) — the landed-second obligation" pointer="declared-column stamp amendment" -->

ADR-0873 stamps the min, max and null count of each declared `I64` and
`BOOL` column on logs commit records, compaction records and snapshot
entries, and ADR-4628 adds the exact sum (`I64` only) and the zero count
(`I64` and `BOOL`). (No producer writes it for `BOOL` any more: see the
BOOL zero count correction below.) The logs flush, `ravel-cli load`
included, writes the
sum and zero count from issue #4670 on. A producer process setting
withholds them (`IngestConfig::emit_declared_stat_aggregates`, ADR-4628
decision 8); docs/ingest.md names the server and loader flags that set it.
Logs compaction, migrate and force 2
write them from issue #4671 on, under
`CompactorConfig::emit_declared_stat_aggregates`. These are numeric values
of the stamped rows. A sum can recover an erased value: the pre-rewrite sum
less the sum over the rows the rewrite kept is the sum of the erased rows,
which for one erased row is its exact value, and in an object with three
non-null rows the sum less the min and the max is the third value.

The stamp's numeric values count as subject values, as an `I64` `key8` in
a `.kidx` leaf does (the kidx subject-values amendment). ADR-4628 question
6a reads the guarantee as covering every label and attribute value of an
erased record, numeric included, and any figure one can be recovered from;
the matcher rule that a non-string value never matches (the attribute
scope amendment) says which records a request selects, not which of their
values the guarantee covers. The Context's catalog-contents bullet and the
F3 determination each say a snapshot entry holds no label or attribute
value, and §6 says `catalog/*` holds no subject attribute values; that
stops being true of a snapshot entry's stamp, and so of the `.csnap` part
that holds it.

What follows for erasure:

- An erasure rewrite's outputs carry no stamp, so a fold that applies the
  rewrite record writes a snapshot entry without one, and the replaced
  `.csnap` part is then named by no HEAD and swept past the protection
  horizon, the same rule as for `.cstat`. A commit record or compaction
  record the rewrite superseded is swept with its chain.
- Under per-object compliance retention, a locked version keeps its stamp
  until its retain-until. For a commit record or a compaction record, both
  under `t/*/*/c/*`, that is inside the `max(bound + E_v, R)` bound
  docs/deletion-and-gc.md states for commit-record retention; for a
  `.csnap` part it is the catalog-keyspace bound
  docs/object-store-contract.md states for `.cstat`, and that modifier
  applies to a tenant with any declared `I64` or `BOOL` column.

## Amendment (2026-12-01, #4754): the catalog HEAD holds `.kidx` slice bounds

<!-- amendment-applies: sections="Constraints already landed that this ADR must compose with|Amendment: completion routes through the catalog resolver, and the `.done` scope is stated to match what the pass verifies|6. Interaction with ADR-0055 (WORM / credential scoping / legal hold) — the landed-second obligation" pointer="HEAD slice-bound amendment" -->

Each part ref in the catalog HEAD (`SnapshotHead.parts`) lists that part's
key-index leaves (`SnapshotPartRef.key_index`), one
`SnapshotKeyIndexLeafRef` per field and key slice, and each ref copies its
leaf header's inclusive slice, `key8_lo` and `key8_hi`
(proto/ravel/catalog.proto). A fold that builds key-index leaves writes
these refs for the parts it re-encodes, and `ravel-cli catalog fold --rebuild-key-index` attaches them
to parts already in HEAD.

A field's slices tile `[0, u64::MAX]`, so a field kept in one slice has
only the bounds 0 and `u64::MAX`. The fold cuts between two neighbouring
`key8` values of the part, `k_lo < k_hi`: within a pass when the next
`key8`'s entries would take the leaf body over its ceiling, and between
passes when the field gives up its highest `key8` run, which ends that pass
and starts the next. At a cut `c` the later slice's `key8_lo` is `c` and the
earlier slice's `key8_hi` is `c - 1` (`split_sorted` and `choose_slice_cut`
in `crates/ravel-catalog/src/snapshot_format/kidx.rs`, `FieldBuild::cut`,
`key_index_pass_cut` and `key_index_pass_slices` in
`crates/ravel-catalog/src/fold.rs`). Where `c` falls depends on the build
that wrote the leaf:

- A build of v0.37.0 or earlier cuts at `k_hi`, so every inner bound is an
  indexed `key8` or one less than one. The leaves it wrote, and the refs to
  them in every HEAD that carries their parts, keep those bounds until the
  part is re-encoded or rebuilt.
- A later build cuts between the keys (ADR-4747 decision (g)). Where
  `k_hi - k_lo` is 3 or more, `c` is the value with the most trailing zero
  bits in `k_lo + 2` through `k_hi - 1`, so neither bound is a key, but the
  cut still confines each neighbour to an interval of `2^t` values, `t` the
  cut's trailing zero bits. Where the keys differ by 1 or 2, `c` is `k_hi`
  and the bounds are a key and that key less one. A cut at the leaf body
  ceiling sees only the covered entries' keys, so a bound can also equal
  the key of an entry uncovered for the field.

What a bound gives back follows the key type
(`crates/ravel-codec/src/key_idx.rs`). An `I64` `key8` is the value's
reversible sign-flipped big-endian bit pattern, so a bound at a key gives
back the value, and a bound between keys gives an interval of values that
is a few values, and can be one, when the column's values sit close
together. A `trace_id` `key8` is the first 8 bytes of the trace id. A
string or bytes `key8` is 8 bytes of the value's blake3, which confirms a
guessed value. For trace ids and hashed keys, neighbouring keys are far
apart, so a bound between them gives a wide interval.

That makes HEAD a carrier of subject values on the same basis as the kidx
subject-values amendment: a leaf's `key8` values are subject values, and HEAD
holds some of them, or values that narrow them. The Context's catalog-contents bullet, the F3
determination and §6's deny-delete bullet each say or imply that HEAD holds
none; that stops being true. docs/object-store-contract.md, "HEAD holds
key-index slice bounds", states the same exposure.

What follows for erasure:

- HEAD is delete-denied: `DenyDeleteProtected` in deploy/iam/maintain.json
  names `t/*/catalog/*/HEAD`. No erasure step and no sweep deletes it; the
  catalog sweep lists only the `snap/` and `idx/` prefixes
  (`sweep_unreferenced_catalog_objects` in
  `crates/ravel-maintain/src/sweep.rs`).
- The current HEAD keeps a part's bounds until a fold re-encodes that part.
  A part the fold carries forward by reference keeps its refs unchanged; a
  sealed part re-encodes when the fold reconciles its hour, as it does for
  an erasure rewrite, or when HEAD is rebuilt (docs/catalog-and-mvcc.md,
  "Per-part key-index leaves"). The re-encode cuts the slices again over
  the entries that survive, so it does not always clear an erased value:
  a new cut between two surviving neighbours can put a bound at the erased
  value's `key8` or next to it. For an `I64` field whose erased value `e`
  sits between surviving values `e - 1` and `e + 1`, a cut there falls at
  `e + 1` under either build, and the slice below it ends at `e`, the
  erased value itself.
- A HEAD write is a compare-and-swap PUT, so on a versioned bucket a
  replaced HEAD version stays as a noncurrent version for the
  noncurrent-version expiry `E_v` (§7). Under a per-object lock it stays
  until the later of that and its retain-until `R`: the bound form the
  Object Lock amendment (2026-09-30) gives as `max(bound + E_v, D)`, with
  that version's `R` in place of `D`.

This amendment records a fact and changes no rule of this ADR. A later
amendment may follow.

## Amendment (2026-12-01, #4747): a fold that does not advance runs a queued refold

<!-- amendment-applies: sections="Amendment: a targeted refold closes the out-of-window gap on demand|Amendment (2026-10-10, #2691): a no-op held-open fold runs the targeted pass" pointer="refold without advance amendment" -->

ADR-4747's owner question 1 was decided on 2026-12-01 (#4747, comments
7303013492 and 7303121381): a fold that does not advance the watermark runs
the targeted pass whenever hours are queued. It landed in #4786.

A fold over a valid HEAD that does not advance the watermark and holds no
hour open now runs the targeted pass whenever its refold request names
hours, over every requested hour a snapshot entry names, oldest first and
capped at `frontier_reconcile_max_hours`. It loads the whole snapshot to do
so, lists no fixed window and no frontier band, and writes one HEAD at the
same watermark only when an entry changed or an hour retired; otherwise it
is a no-op whose `FoldReport::refold_hours_reconciled` counts the hours it
re-listed. With an empty request it still returns before loading the
snapshot, and a first fold or a rebuild still reconciles nothing from the
request. Source: the `Catalog::fold_with_refold_request` doc
(`crates/ravel-catalog/src/fold.rs` near 4795 to 4815) and the `refold_only`
branch (near 5157 to 5215; the no-op return near 5713 to 5730).

The scheduled fold removes the hours it passed after a fold that returned
`Ok` and either was not a no-op or reconciled at least one of them. A
request whose hours no snapshot entry names stays queued, and costs that
snapshot load on each fold, until a fold that advances the watermark
(`services/ravel-server/src/fold.rs`, the `RefoldQueue` doc near 273 to 293
and the `run_tick` doc near 853 to 875). A request whose hours are all held
open costs that load on each fold while they are held; once no hour is held
open, the next fold re-lists the named ones and removes the request, which
can come before the watermark advances (docs/catalog-and-mvcc.md, "Targeted
re-fold requests").

## Correction (2026-12-01, #4729): no producer writes a BOOL zero count

<!-- amendment-applies: sections="Amendment (2026-11-23, #4670): declared-column stamps carry subject values" pointer="BOOL zero count correction" -->

That amendment says ADR-4628 adds a zero count for `I64` and `BOOL` columns
and that the logs flush, `ravel-cli load`, logs compaction, migrate and
force 2 write it. Since ADR-4628's two amendments of 2026-12-01 (pull
requests #4762 and #4775), each of those producers attaches the zero count
to an `I64` stamp only: the flush and the loader attach it only to an `I64`
figure (`attach_zero_count`, `crates/ravel-ingest/src/log_declared_stats.rs`
near 114 to 180 and 958), and compaction, migrate and force 2 pass none for
a `BOOL` column (`build_stamps`, `crates/ravel-maintain/src/rlog.rs` near
6691 to 6725). A `BOOL` stamp written by a v0.37.0 process, an older
compactor during a rolling upgrade included, can still carry one (ADR-4747,
"Format rule answers"). Nothing else in that amendment changes.

## Amendment (2026-12-01, #4747): completion waits for the catalog HEAD

<!-- amendment-applies: sections="4. Completion, verification, and the stated worst-case bound|Amendment: a targeted refold closes the out-of-window gap on demand|Amendment: completion routes through the catalog resolver, and the `.done` scope is stated to match what the pass verifies|6. Interaction with ADR-0055 (WORM / credential scoping / legal hold) — the landed-second obligation|7. Required bucket configuration" pointer="catalog completion amendment" -->
<!-- amendment-supersedes: phrase="disjoint by construction" pointer="catalog completion amendment" -->

This applies ADR-4747's change B to this ADR ("Changes to ADR-0064 and
ADR-4628"), decided with ADR-4747 on 2026-12-01 (#4747, comments
7303013492 and 7303121381). Its basis is ADR-4747's decisions (a), (b),
(c) and (e) and its fold race amendment.

**Section 4, the `.done` row and the out-of-window paragraphs.** A request
completes only when the served-set check blocks nothing for it and the
catalog HEAD of the tenant and signal that the check read names no
snapshot entry for an object the request's rewrites superseded. That HEAD
must be present and readable, and its version must differ from the
version first seen after the record heading each gated chain was listed;
an absent HEAD is a first sight and never completes a request (ADR-4747
decision (a), rule 1, and its fold race amendment, decision items 1 to
3). The pass asks for the refold of the hours it blocks on. With no
refold route, `.done` is withheld and the request is counted. (The first
of the two cases below changed on 2026-12-30 and again on 2026-12-31: see
the rollup hold correction and the rollup scope correction at the end of
this ADR.) Two cases
read no HEAD, as ADR-4747 states: a request with no gated chain, none of
whose rewrites' objects is left to name, completes as before (fold race
amendment, decision item 5), and a tombstoned bucket blocks no request
before the HEAD check (fold race amendment, residual 18). The condition
applies to either approach the binding requirement names, and a stale
folded snapshot outside the reconcile window holds the request pending
instead of staying an open gap.

On main the HEAD check is in ravel-maintain: `bucket_erasure_completion`
blocks a request while the HEAD it read names such an entry, and reports
the hours in `refold_hours` (`crates/ravel-maintain/src/erasure_rewrite.rs`
near 3160 to 3253, #4783), and an absent HEAD still blocks nothing there.
The first-sight condition, the absent-HEAD rule, the pass's refold
request and the no-route counter come with ADR-4747 tasks W1b and W2.
Until both are in a release, the condition holds for the HEAD the check
read, not for a HEAD that a fold already in flight publishes afterwards
(ADR-4747, fold race amendment).

**The targeted refold amendment.** The completion pass becomes a second
requester of the targeted refold, beside the superseded-input sweep, and
sends its blocked hours through the same in-process queue, the process's
`RefoldQueue`. The erasure pass and the fold of a tenant and signal both
run in the process that owns shard 0 of the pair, so the hand-off stays in
one process (ADR-4747 decision (a), "The refold request reaches the
process that folds"). On main only the sweeps send hours to that queue
(`run_tick_with_refold`, `services/ravel-server/src/maintain.rs` near
3082); the completion pass's sending comes with task W2.

**The completion resolver amendment, F3.** The pass also checks that the
HEAD it read names no stale catalog object: no snapshot entry for an
object the request's rewrites superseded. Deleting the stale `.csnap`,
`.cstat` and `.kidx` objects that HEAD stops naming stays in the physical
stage, by the catalog sweep, and completion does not wait for it. ADR-4747
decision (e) states that bound. It counts from `.done` only for a `.done`
written under the whole of decision (a), the fold race condition included;
for any other `.done` it counts from the fold that stops naming the
objects (ADR-4747, fold race amendment, "Residuals added", item 15). The
out-of-window folded snapshot that F3 names as a residual now holds
`.done` back, as section 4 above says.

**Section 6, the deny-delete bullet.** "Disjoint by construction" is
replaced. Erasure deletes no catalog object itself. A catalog object that
holds a value is replaced by the refold that completion waits for, and
deleted by the catalog sweep, which lists only the `snap/` and `idx/`
prefixes (`sweep_unreferenced_catalog_objects`,
`crates/ravel-maintain/src/sweep.rs` near 4141 to 4230). HEAD is the
exception: no erasure step and no sweep deletes it, and its bound is the
one the HEAD slice-bound amendment above states.

**Section 6, the legal-hold bullet.** A hold over a catalog key pauses
that object's physical stage only. The catalog sweep keeps a held stale
`.csnap`, `.cstat` or `.kidx` until the hold clears, and that object's
erasure clock is paused. The hold does not pause the rewrite, the refold
or `.done`, because none of them deletes a catalog object (ADR-4747
decision (c)). That is what the code on main does: the catalog sweep
checks the hold for every candidate, and the completion check consults
holds on the bucket's records only (`bucket_is_held`,
`crates/ravel-maintain/src/erasure_rewrite.rs` near 674). This amendment
does not restate the deferral cause that bullet names for a held request;
ADR-4747, "Contradictions found, reported and not fixed", item 1, reports
it (#1129). (The sentence on the rewrite, the refold and `.done` holds for
a hold scoped to catalog keys only: see the legal-hold scope correction
below.)

**Section 7, point 4.** For a tenant with erasure obligations, the
recommended catalog lock scope is `catalog/<signal>/HEAD` alone, with the
retain-until `R` on HEAD, and on commit records, inside the erasure
deadline. Each locked HEAD version keeps its `.kidx` slice bounds until
the later of `R` and `E_v` after the fold that replaced it (the HEAD
slice-bound amendment above). A lock with `R` past the
deadline stays a modifier the operator budgets, with the bound its
posture states, not an unsupported configuration (ADR-4747 decision (b),
owner question 2).

## Correction (2026-12-04, #4882): which legal holds pause the rewrite and .done

<!-- amendment-applies: sections="Amendment (2026-12-01, #4747): completion waits for the catalog HEAD" pointer="legal-hold scope correction" -->

This section corrects one sentence of the catalog completion amendment
above, read on `main` at 51e22b130. It changes no decision, no code and no
persistent format. That amendment's "Section 6, the legal-hold bullet"
says that the hold does not pause the rewrite, the refold or `.done`. That
is true of a hold scoped to catalog keys only (`t/<tenant_hex>/catalog/`).
It is not true of a hold that covers a bucket's commit records, and a
whole-tenant scope covers both the catalog keys and the commit records.

A legal hold scope is a key prefix (`LegalHoldCheck::is_protected`,
`crates/ravel-maintain/src/legal_hold.rs`). A bucket's commit records sit
under `t/<tenant_hex>/<signal>/c/<shard>/` (`keys::commit_shard_prefix`,
`crates/ravel-commit/src/keys.rs`). A whole-tenant scope
(`t/<tenant_hex>/`), a signal scope (`t/<tenant_hex>/<signal>/`) and a
shard hold (`shard_hold_scopes`, which returns the shard's `l0/`,
commit-record and `l1/` prefixes) all cover them. `bucket_is_held`
(`crates/ravel-maintain/src/erasure_rewrite.rs`) tests a bucket's commit,
compaction and rewrite record keys against the holds. When one is held,
`erasure_rewrite_bucket` returns `ErasureRewriteOutcome::Held`, and
`served_set_answer` marks the bucket unresolved and returns
`ServedSetEnd::NotJudged`, so the maintain pass defers and writes no
`.done` (`services/ravel-server/src/maintain.rs`). For that bucket the
completion check adds no refold hour: `gate_head_chains` is the only place
a completion adds one, and a bucket that ends `NotJudged` reaches it on
neither completion path.

As ADR-4747's correction "gauge wording, signal and shard holds, the
refold" states it: a hold that covers a bucket's commit records, as a
whole-tenant, signal or shard scope does, pauses the erasure rewrite of
that bucket and the request's `.done`; a hold scoped to catalog keys only
pauses neither of them, nor the refold. For a pending request in a bucket
whose commit records are held, the completion check adds no refold hour
until the hold clears. A hold that covers catalog keys, as a catalog-only
or whole-tenant scope does, keeps the stale catalog objects it covers out
of the catalog sweep, as the bullet says; a signal or shard scope covers no
catalog key (ADR-4747's correction, point 2). This is section 6's rule that
a legal hold wins over erasure.

Refs: #4882, #4747

## Correction (2026-12-30, #5730): a request with no gated chain can read HEAD

<!-- amendment-applies: sections="Amendment (2026-12-01, #4747): completion waits for the catalog HEAD" pointer="rollup hold correction" -->

The amendment above says a request with no gated chain reads no HEAD and
completes as before. That is no longer true of every such request. A
catalog HEAD can name a metrics rollup manifest (ADR-0118), and a rollup
part holds sample values, so ADR-4747's rollup amendment withholds `.done`
while the manifest lists a stale day over a bucket the request rewrote, or
cannot be read. Since task #5730 that condition is judged for every
pending request that a live rewrite record names in a bucket without a
retention tombstone (every pending metrics request since #5798, see the
rollup scope correction below), whether or not a chain is gated: a chain stops being
gated once the superseded-input sweep has deleted the rewrite's inputs,
and the rollup part can outlast them (ADR-4747, the correction of
2026-12-30, point 7).

So for such a request the completion check now reads HEAD, once per pass
and shared with every other request of the tenant and signal:

- no HEAD object, or a HEAD that names no manifest: the request completes
  as before, with no further read;
- a HEAD that names a manifest: the rollup condition is judged;
- a HEAD that cannot be decoded or is of a newer version: `.done` is
  withheld until it can be read or is absent, with the cause
  `catalog_head_unreadable`. Before, this request completed.

A request that no live rewrite record names, and a request all of whose
rewritten buckets hold a tombstone, still read no HEAD. (Not so for the
first: see the rollup scope correction below.) The first-sight
rule is not applied without a gated chain. Tests
`the_rollup_hold_outlives_the_superseded_inputs_stale_day` and
`an_undecodable_head_withholds_done_for_an_ungated_request`
(`crates/ravel-maintain/tests/erasure_rollup.rs`) hold these.

Refs: #5730, #5723

## Correction (2026-12-31, #5798): every pending metrics request can read HEAD

<!-- amendment-applies: sections="Amendment (2026-12-01, #4747): completion waits for the catalog HEAD|Correction (2026-12-30, #5730): a request with no gated chain can read HEAD" pointer="rollup scope correction" -->

The correction above ties the HEAD read to a live rewrite record that names
the request. A request can lose that record to a second rewrite, or never
have one, while a named rollup part still holds the erased value (ADR-4747,
the correction of 2026-12-31, which lists the three cases and the rule).
Which requests read HEAD now:

- **Metrics:** every pending request, in each bucket the completion check
  judges, unless the served set or the entry check already holds it there.
  One HEAD GET per pass serves them all
  (`the_rollup_condition_costs_one_head_read_a_pass_while_a_request_is_pending`).
  A HEAD that cannot be read withholds `.done` for each of them, whether or
  not a rewrite names it. An absent HEAD, and one that names no manifest,
  hold none of them on this condition.
- **Logs and spans:** only a request with a gated chain, as before #5730,
  because their HEAD names no rollup manifest
  (`a_logs_request_with_no_gated_chain_reads_no_head`).
- **A bucket holding a retention tombstone** still reads no HEAD.

Refs: #5798, #5723
