# Rollup lifecycle TLA+ model

A TLA+ model of the life of one exact metrics rollup day, as
[ADR-0118](../../../docs/adrs/0118-exact-rollup-tier.md) decides it, its
amendments and corrections included (issues #5728, #5779 and #5877, epic #5723): the build,
the HEAD write that names the day, the fold that drops it, erasure, retention, the
catalog sweep and a read.

`RollupLifecycle.tla` is the spec; `MCRollupLifecycle.tla` is the model-checking
entry point that extends it. The spec instantiates the shared
`RavelObjectStore.tla` (under `../common`) as the store: HEAD is written only by
`PutCasVersion`, every other object by `PutCreateIfAbsent`, and the sweep deletes
with `Delete`.

## Status: checked by TLC

TLC has run every configuration of this area. [results.md](results.md) has the
figures, and `bands.tsv` pins the distinct-state counts of the passing
configurations: smoke, live, exhaustive and the ones in `positive/`.

The fold's drop, the builder, the completion check and the sweep are in the code,
and the model follows their order of reads and writes. No server path calls the
builder yet. The reader is modelled from the ADR: no query code reads a rollup.
This area has no `traceability.md` and no `antithesis-mutants.tsv`; issue #5735
adds both.

## What this model claims

The claim is bounded: the properties below hold for the finite instance each
`.cfg` states, under two assumptions, a bound on a cached HEAD's life and one on
how long a HEAD write is in flight. It is not a proof for other sizes and proves
nothing about the Rust code.

The sweep's age gate counts from the object's PUT, it does not spare an object a
builder has adopted, and its re-verify and its delete are two steps, all as
shipped. HEAD, and a reader's cached HEAD, can therefore name an object the store
does not hold. The properties hold with that.

One thing differs. The shipped sweep reads HEAD once more for its whole batch of
candidates and then deletes them one after the other. The model reads HEAD again
before each delete, which is the stronger sweep: it never deletes a second object
of a day that HEAD named after the first delete. `positive/batch-sweep.cfg` has the
shipped form with an erasure and a crash, reaches more states, and holds. The other
configurations, `live.cfg` included, have the stronger sweep.

### HEAD's version

HEAD's version is its content, as an S3 ETag is a hash of the bytes. The content
includes a writer id, for a fold's `folder_id` and `created_unix_ns` and for the
fresh `folder_id` of a naming write. The shared store module gives every write a
counter version, so the area maps one to the other (`CounterVersion`): a CAS
succeeds when HEAD's content is the content the writer read, however many writes
came between. No other area is affected.

## What the model contains

- Two shards, one event day of two hours, two sealed ingest hours and a third
  that is unsealed at the start, two series (`keep`, `erased`), and five records:
  `a1` (both series), `a1r` (its erasure rewrite), `l1` (a late record in a sealed
  bucket), `b2` (the record retention retires) and `u3` (a record in the unsealed
  hour).
- `a1` starts in one of three places (`ErasedRecord`): in the first HEAD
  (`folded`); in hour 3, above the first watermark (`unfolded`); or there with its
  samples and the request's window outside the day (`outside`). A fold held since
  before the rewrite can bring `a1` into HEAD only in the last two. In the last,
  the builder does not refuse the day while the request is pending.
- One HEAD, which holds a writer id, a watermark, the entries of the hours up to it, the
  retired buckets, and at most one rollup day through one manifest.
- Fold workers that fold, build and crash; one erasure completion check; one
  catalog sweep; the sweep of the erasure request; the delete of the superseded
  input; one reader with a cached HEAD.
- A coverage digest modelled as the entry set it hashes.
- Time as ages. A tick ages every rollup object, the `.done` and the cached HEAD,
  and an age stops one past the horizon, so time has no bound and the state graph
  is finite.
- A pending erasure as a listed `.dreq`, for the reader and for the builder. A
  `.done` does not end it: `list_pending_erasure` in
  `crates/ravel-catalog/src/catalog.rs` skips `.done` records and returns every
  `.dreq`. It ends when the sweep removes the `.dreq`, once the `.done` exists and
  is a horizon old.

The watermark advances. `HourEnds` ends an ingest hour, and a fold uses the ended
hour up: a fold that finds none returns without a step, writes no HEAD and looks
for no object. The first advance seals hour 3 and folds `u3` when it is there. An
advance after that seals hours that hold nothing of the day, so the modelled
watermark stays at 3. A configuration in which hour 3 holds no record starts there.

| Step | Actions | Function |
|---|---|---|
| choice and build of a day | `BuildPutPart` | `rollup_pass`, `choose_days` and `build_and_store` in `crates/ravel-catalog/src/fold/rollup_builder.rs` |
| one attempt to name | `NameRead`, `NameJudge`, `NamePutManifest`, `NameCas` | `name_days`, `days_to_name`, `store_manifest` and `put_named_head` in the same file |
| a worker that stops | `Crash` | none |
| fold supersession, the fold that records a retired hour, and the drop of an absent object ((d) rule 6) | `HourEnds`, `FoldRead`, `FoldList`, `FoldCas`, `QuietFold` | `Catalog::fold` in `crates/ravel-catalog/src/fold.rs`, with `crates/ravel-catalog/src/fold/rollup_carry.rs` |
| late commit, commit in the unsealed hour | `LateCommit`, `UnsealedCommit` | none: these are existing commits, seen by the fold and by resolve |
| erasure | `RequestErasure`, `PublishRewrite`, `TakeFirstSight`, `LoseFirstSight`, `CompletionRead`, `CompletionWrite` | `gather_erasure_completion`, `judge_erasure_completion` and `withhold_by_rollup` in `crates/ravel-maintain/src/erasure_rewrite.rs` |
| delete of the superseded input | `SweepSuperseded` | `sweep_superseded` in `crates/ravel-maintain/src/sweep.rs` |
| removal of the request | `SweepRequest` | `sweep_erasure_requests` in `crates/ravel-maintain/src/sweep.rs` |
| retention | `Tombstone` | `retention_sweep_bucket` in `crates/ravel-maintain/src/retention.rs` |
| catalog sweep | `SweepVerify`, `SweepDelete` | `sweep_unreferenced_catalog_objects` and `read_head_reference` in `crates/ravel-maintain/src/sweep.rs` |
| read | `RefreshCache`, `Resolve`, `ReadManifestAndChoose`, `EndStatement` | not built. It will extend `prefetch_metric_plans` and `resolve_unadmitted` in `crates/ravel-query/src/engine.rs`. Admission is a separate step after the resolve (`crates/ravel-query/src/segment_admission.rs`) and is not modelled |

`BuildPutPart` picks a day the manifest does not list, or lists with other
sources, and PUTs its part. An attempt to name then has four steps. `NameRead`
reads HEAD, its manifest and the stored parts. `NameJudge` lists the erasure
requests. `NamePutManifest` and `NameCas` write, the CAS on the version of the HEAD
that `NameRead` read. Every day, built or listed, is judged against that HEAD: its
part is stored, no source is retired and its digests match. So an attempt can also
drop a listed day, and a pass that built nothing can run for that alone. A lost CAS
repeats the attempt and not the build.

The completion check has two conditions. The entry condition applies while a
rewrite's chain is gated, which here is while `a1` is stored: HEAD does not name
`a1`, and HEAD's version differs from the first sight, the version read after the
rewrite record was listed. The rollup condition applies always: the named manifest
is there and lists no stale day.

`FoldRead` reads HEAD, GETs the manifest and lists the entries. A manifest that is
not found leaves the next HEAD without one. `FoldList` then lists the `.rday` keys
and drops the day when its part is missing. `FoldCas` writes. An object can be
deleted or PUT between any two of them. A worker that loses its CAS starts again
at `FoldRead`, so no listing judges a manifest read after it.

## Invariants

An invariant over a read uses `stmt`, which holds what the statement's own steps
observed. The one over the completion check uses `check`, which holds the HEAD
the check read, and the one over the sweep uses `sweep`, which holds the days that
the HEAD it re-verified against names. `DoneImpliesNoSupersededEntryNamed` is over
the current HEAD. Each invariant but the last has a negative configuration of its
own.

| Invariant | Guard it depends on | Negative configuration |
|---|---|---|
| `RollupHourMatchesResolvedEntries` | the digest comparison in `WantedHours` | `reader-skips-digest-check` |
| `TokenStatementReadsRaw` | the token test in `AsksRollup` | `reader-ignores-token` |
| `PendingErasureReadsRaw` | the pending test in `AsksRollup` | `reader-ignores-pending-erasure` |
| `DoneImpliesNoStaleDayNamed` | the drop in `FoldRead` and the manifest test in `CompletionRead` | `completion-skips-manifest` (both off); `completion-returns-early-without-chain` (the drop off, and the manifest test off without a gated chain) |
| `DoneImpliesNoSupersededEntryNamed` | the fresh writer id in `NameCas` and the first sight in `CompletionRead` | `naming-write-keeps-writer-id` |
| `ChangedHourDropsDay` | the drop in `FoldRead` | `fold-keeps-stale-day` |
| `OneSourcePerHour` | the edge-hour test in `WantedHours` | `edge-hour-also-from-rollup` |
| `RawOnlyRowReadsRaw` | the row test in `AsksRollup` | `raw-only-row-served` |
| `SweepDeletesOnlyUnnamed` | the reference set in `SweepVerify` | `sweep-ignores-manifest` |
| `AbsentObjectReadsRaw` | the not-found test in `ReadManifestAndChoose` | `reader-serves-past-absent-part` |
| `RetiredDayNeverRenamed` | the retired test in `BuildPutPart` and `NameRead` | `builder-rebuilds-retired-day` |
| `NoErasedValueServedAfterDone` | the pending test in `AsksRollup`; and one of the drop in `FoldRead`, the manifest test in `CompletionRead` and the digest comparison in `WantedHours` | none of its own |

`reader-serves-past-absent-part.cfg` corresponds to the runtime mutant
`rollup-reader-serves-past-absent-part`. The model holds one part of the day. With
the switch on, that part stands for one of several: it is not found, and the
reader keeps the hours it has from the others.

`NoErasedValueServedAfterDone` rests on different guards at two times:

- While the `.dreq` is listed, the reader's pending test is the only guard for a
  reader whose HEAD was cached before the fold dropped the day. The digest
  comparison does not help: it compares the old day with the entries of the same
  old HEAD. Removing the pending test alone violates the invariant.
- Once the `.dreq` is gone, a reader's cached HEAD was read after `.done` ("The
  cached HEAD's life" below), and any one of the other three guards is enough.
  With the pending test in place, the invariant fails only when all three are
  removed.

It has no configuration in `negative/`. `reader-ignores-pending-erasure.cfg`
removes the guard that decides it, but `PendingErasureReadsRaw` fails first there,
on a shorter trace. [results.md](results.md) has the run of every combination.

`completion-skips-manifest.cfg` and `completion-returns-early-without-chain.cfg`
leave `ChangedHourDropsDay` out of their lists. The fold switch breaks that
invariant by itself, before `.done` is written, and it would be the one reported.
Either completion switch alone violates nothing: a correct fold names no stale day.
So no invariant fails when the check only ignores a named manifest that is absent.

Five statements needed a reading:

- `DoneImpliesNoStaleDayNamed`: the rule of (e) 4 covers a day the request's
  window overlaps. The invariant asks it of every day, and it holds.
- `PendingErasureReadsRaw`: pending means pending in the statement's own
  resolve, as decision (b) step 3 says: a listed `.dreq`, with or without its
  `.done`. A request that lands after the resolve does not change that statement.
- `RetiredDayNeverRenamed`: a bucket counts as retired once a HEAD records it. A
  build can still name the day after the tombstone is written and before a fold
  has read it.
- `NoErasedValueServedAfterDone`: covers every statement resolved after `.done`,
  including one whose reader cached its HEAD before `.done`. A statement resolved
  before `.done` is outside it, even when it answers later.
- `SweepDeletesOnlyUnnamed`: the HEAD the sweep read before the delete is the one
  of its re-verify. A HEAD that names the object after that read does not violate
  the invariant. That is interleaving 3 of the amendment.

## Liveness

Two properties hold under `FairSpec`. They are checked on one instance in three
files, because all together do not fit the 300 s budget:

- `StaleDayEventuallyDroppedAndSwept` (`live.cfg`): a day HEAD names whose coverage differs
  from the sealed entries in the store is later in no manifest, with both its
  objects deleted.
- `AbsentObjectEventuallyUnnamed`: an object HEAD names and the store does not hold
  is later unnamed, or held again. `positive/absent-part-unnamed.cfg` checks it for
  the parts and `positive/absent-manifest-unnamed.cfg` for the manifests.

The amendment words the second one without "or held again", and in that form it is
false (`unenrolled/absent-object-restored.cfg`). The sweep deletes the objects of a
day around the CAS that names it. A builder finds no manifest behind HEAD, builds the
day again and PUTs both objects under the same keys. HEAD now names objects the
store holds, and no fold has a reason to unname them. The day is whole and nothing wrong is served.

`FairSpec` assumes weak fairness of:

- `FoldRead`, `FoldList` and `FoldCas` of each worker;
- `NameRead` of a worker that has built, `NameJudge`, `NamePutManifest` and
  `NameCas`, because a pass that has built goes on to its end;
- `HourEnds`, because a fold needs the watermark to advance. Without it the second
  property is false (`unenrolled/live-still-watermark.cfg`): HEAD names an absent
  object and no fold writes another HEAD;
- `SweepVerify` and `SweepDelete`;
- `Tick`, because no object passes the age gate if time stops.

Starting a builder's pass has no fairness. That includes a pass that would only
drop a day whose object is gone, so with a builder that runs again and again the
second property needs less than is assumed here. `live.cfg` allows two builds. A
safety configuration has no bound on them.

### The heal can repeat

Rule 8 of the amendment says of a dropped day whose surviving objects are swept
once more that "the part is PUT fresh, so it ends". It ends only when less than a
horizon passes between the PUT of an object and the CAS that names it. The design
does not state that bound. Without it (`unenrolled/heal-cycle.cfg`) the cycle has
no end: a builder PUTs the objects, a horizon passes, the sweep deletes one, the
CAS names it, the fold drops the day, and a builder starts again. Statements read
raw all the time, and no safety invariant fails.

The scale matters for reading this. The default horizon is 25 h 5 min, and a
builder names what it PUT in its next HEAD edition, which normally follows
within about an hour, so a fresh PUT is far inside the bound. For the cycle to
go on, the delay has to exceed the horizon in every round: HEAD editions that
stay more than a horizon apart (a watermark that does not move, a stalled
fold), or adopted objects older than the horizon that lose the race with the
sweep each time. The cycle also appears with `ProtectionHorizon = 3`, so it is
not an effect of the one-tick horizon the configurations use. ADR-0118's
correction of 2026-12-30 states the bound.

## The three interleavings of the amendment

Each was a violation of the withdrawn invariant `NamedPartsExist` in the first
version of this model. Each is still reached, which one probe in `unenrolled/`
shows:

| Interleaving | Probe | What follows |
|---|---|---|
| 1, a reader's cached HEAD | `probe-cached-head` | the statement gets not-found and reads raw; the current HEAD does not name the object |
| 2, an object swept before the CAS that names it | `probe-unnamed-object-swept` | statements read raw; the next fold that counts unnames it |
| 3, a CAS between the re-verify and the delete | `probe-delete-after-verify` | as 2 |

`AbsentObjectReadsRaw` covers the read in all three, and
`AbsentObjectEventuallyUnnamed` covers the end of 2 and 3.

## The cached HEAD's life

`NoErasedValueServedAfterDone` needs one bound, the constant
`CacheLifeBelowHorizon`: no statement resolves from a cached HEAD as old as the
protection horizon. The amendment states it as an assumption. It is TRUE in every
configuration the harness runs. With it FALSE
(`unenrolled/cached-head-outlives-horizon.cfg`): a reader caches a HEAD that names
a day; an erasure completes; the horizon passes and the sweep removes the `.dreq`;
the reader resolves from its old HEAD, sees no pending erasure, and takes the
erased value from the old day.

The real bound is the distance between two settings:

- a cached HEAD lives for `head_cache_ttl`, 30 s by default
  (`DEFAULT_HEAD_CACHE_TTL_NS` in `crates/ravel-catalog/src/config.rs`), and a
  query process refuses to start with a longer one than `sys/gc` records
  (`validate_query_head_cache_ttl` in `crates/ravel-maintain/src/gc_config.rs`);
- the `.dreq` goes no earlier than `protection_horizon` after the `.done`
  (`sweep_erasure_requests` in `crates/ravel-maintain/src/sweep.rs`), 25 h 5 min
  by default (`DEFAULT_PROTECTION_HORIZON_NS` in
  `crates/ravel-maintain/src/config.rs`).

No check in `gc_config.rs` compares them: `sys/gc` accepts a recorded
`head_cache_ttl` above its `protection_horizon`. The bound holds with a wide
margin at the defaults, and nothing refuses a configuration that breaks it
(residual 12 of the ADR).

## How long a fold is in flight

`DoneImpliesNoSupersededEntryNamed` needs the constant `FoldEndsWithinHorizon`: no
HEAD write that lists the superseded input is in flight when the sweep deletes that
input. It is TRUE in every configuration the harness runs. With it FALSE
(`unenrolled/fold-outlives-horizon.cfg`) the invariant fails with every guard in
place:

1. a fold reads HEAD and lists `a1`;
2. the rewrite `a1r` is published;
3. the superseded-input sweep deletes `a1`, which HEAD does not name;
4. the fold's CAS wins, because HEAD has not changed, and HEAD names `a1`;
5. no chain is gated, because `a1` is gone, so the completion check asks neither for
   a first sight nor what HEAD's entries are, and `.done` is written.

HEAD then names an object the store does not hold. A read of it finds nothing, so
this trace serves no erased value.

The sweep deletes `a1` only once the rewrite record is a `protection_horizon` old,
25 h 5 min by default. The model does not count that age, so the trace shows that
the age gate is the only protection and not that a horizon was exceeded. The fold
would have to stay between its listing and its CAS for that long. Nothing in the
code refuses such a CAS. It is residual 17 of ADR-4747.

## Reductions

These make the searches end. None changes a safety verdict.

In every configuration:

- A HEAD that names no manifest is not cached, and a cached HEAD too old to
  resolve from is dropped. A statement over either takes nothing from a rollup.
- A statement takes the cached HEAD with it. A reader writes nothing, so a second
  statement over one cached HEAD does what it does in a behaviour without the
  first.
- A statement has at most one of a token, a raw-only row and an edge hour. Each
  alone is enough to read raw.
- Without an erasure in the events, `NameJudge` is not a step: no request can be
  listed.

Under the constant `Reduced`, which every safety configuration but
`positive/held-fold-unreduced.cfg` sets and the liveness ones do not:

- An ingest hour has always ended. `HourEnds` can always run just before a fold.
- A CAS that wins restarts every worker whose version cannot come back, which is one
  with another writer id than the new HEAD. All such a worker could still do is lose
  its own CAS. A worker between `NameRead` and its manifest PUT goes on to that PUT,
  which other steps can see. With `NamingWriteKeepsWriterId` the writer id stays, so
  the held fold stays too. `positive/held-fold-unreduced.cfg` keeps the fold in
  flight across the naming writes with the guard in place, and holds.
- A worker gives up a built day that no later HEAD can have.
- The first sight is taken in the step that publishes the rewrite. No version comes
  back, so a completion that a later sight permits is also permitted by this one.
  In the negative configuration that keeps the writer id a version does come back;
  it was also run without `Reduced` and fails in the same way.
- A sight is not lost in a restart, which only makes a completion wait.
- The delete of the superseded input waits while a completion check is between its
  read and its write. The check has read all it uses by then.
- The sweep leaves a dead object alone, and `View` drops it: an object of a
  coverage that no HEAD can have again and that no HEAD, worker, statement or
  sweep step names.

In `View`, for safety only:

- Writer ids become one question, whether a version that a worker or the first sight
  holds has HEAD's writer id. If so its days stay, and if not it never comes back.
- The first sight goes once no step will read it, and so does whether `a1` is stored
  once the check has passed.
- Of the HEAD the completion check read, only the verdict of
  `DoneImpliesNoStaleDayNamed` stays, which is its only reader.
- An answered statement, or one that can only read raw, keeps nothing but itself.
  The rest of such a state is also reached without the statement.

`SYMMETRY` treats the two workers as alike. [results.md](results.md) has a
comparison with the model without these reductions.

## What the model simplifies

- One day of two event hours, one tenant, one HEAD. The manifest lists one day
  and the day has one part. So a dropped day leaves HEAD without a manifest, where
  the design writes a manifest of the days that are left.
- No object is damaged. Rule 7 of decision (d), a manifest that reads and cannot
  be used, is not modelled, and neither is a manifest of a newer build. Rule 8,
  the check of an adopted object's bytes, is not checked: `AlreadyExists` is
  success.
- A GET or a LIST does not fail. A GET that fails with anything but not-found
  fails the fold, which is no step here. A failed LIST would let a fold write a
  HEAD that still names a day with a missing part.
- The listing of the `.rday` keys is one step. With one part, a longer traversal
  sees that key at one moment of it, which is the same thing.
- A fold whose edition equals HEAD in all that the model holds ends without a
  write. The code writes the advanced watermark, and a worker that holds the
  old version then loses its CAS. `QuietFold` is that write, and it is a step only
  while HEAD is the first sight and names no superseded entry, where `.done` could
  not follow without it.
- A fold that takes up a tombstone always records the retired bucket. A metrics fold
  without key-index leaves removes the entries and records no retired hour (ADR-0118,
  builder correction), which is not modelled.
- An erased record above the first watermark is not combined with a record that
  arrives in the unsealed hour.
- An early re-fold request and a held-open hour, which let a fold write a HEAD
  without an advance, are not modelled.
- The listing fallback for an unreadable snapshot part is not modelled. The
  digest mismatch of a correct fold comes only from the unsealed hour.
- A day is buildable at any time: the seal, compaction and settle rules of (d)
  rule 2 and (f) rule 3 are not modelled. The builder's refusals for a pending
  erasure and a retired bucket are.
- The build reads HEAD and PUTs the part in one step. `NameRead` reads HEAD, the
  manifest and the listing of the parts in one step. The fold reads HEAD, GETs
  the manifest and lists the entries in one step. The erasure rewrite publishes in
  one step. A statement's resolve reads the cached HEAD, the unsealed hour and the
  `.dreq` in one step, and its GETs of the manifest and the part are one step.
- The sweep's first listing is not a step. Only this sweep deletes a rollup
  object, so an object that was old enough when listed still is at the re-verify.
- There is one erasure request per behaviour. The sweep removes its `.dreq` on
  the `.done` and the horizon alone; the other conditions of
  `sweep_erasure_requests`, which only keep a `.dreq` for longer, are not
  modelled.
- The age gate of the superseded-input sweep is not counted: the delete can come at
  any time after the rewrite, apart from `FoldEndsWithinHorizon`. Of the first-sight
  rule, the order of the pass's stamps is not modelled: a sight is one read of HEAD.
- A bucket is judged whether it is tombstoned or not. The code judges no tombstoned
  bucket (residual 18 of ADR-4747).
- Legal holds are not modelled. The lifecycle area covers them.
- The sample-level checks of (b) step 7, admission, distribution and the
  `sys/compat` gates are not modelled.
- A statement's token, matrix row and window are drawn at its last step. No
  earlier step reads them.
- While an answered statement waits to end, the other actions wait. Ending is
  enabled there and changes only the reader.
