# Rollup lifecycle TLA+ model

A TLA+ model of the life of one exact metrics rollup day, as
[ADR-0118](../../../docs/adrs/0118-exact-rollup-tier.md) decides it (task V1,
issue #5728, epic #5723): the build, the HEAD write that names the day, the fold
that drops it, erasure, retention, the catalog sweep and a read.

`RollupLifecycle.tla` is the spec; `MCRollupLifecycle.tla` is the model-checking
entry point that extends it. The spec instantiates the shared
`RavelObjectStore.tla` (under `../common`) as the store: HEAD is written only by
`PutCasVersion`, every other object by `PutCreateIfAbsent`, and the sweep deletes
with `Delete`.

## Status: checked by TLC as a design

TLC has run every configuration of this area. [results.md](results.md) has the
figures, and `bands.tsv` pins the distinct-state counts of the four passing
configurations: smoke, live, exhaustive and `positive/late-commit.cfg`.

The ADR's code does not exist yet, so this is a model of a design. This area has
no `traceability.md` and no `antithesis-mutants.tsv`; issue #5735 adds both.

## What this model claims

The claim is bounded: the invariants below hold for the finite instance each
`.cfg` states, under the assumptions below. It is not a proof for other sizes and
says nothing about the Rust code. The three assumptions about the sweep do not
hold for the shipped one. With any one assumption off, TLC finds a violation.

## What the model contains

- Two shards, one event day of two hours, two sealed ingest hours and one
  unsealed ingest hour above the HEAD watermark, two series (`keep`, `erased`),
  and five records: `a1` (both series), `a1r` (its erasure rewrite), `l1` (a
  late record in a sealed bucket), `b2` (the record retention retires) and `u3`
  (a record in the unsealed hour).
- One HEAD, which holds the entries of the sealed hours, the retired buckets,
  and at most one rollup day through one manifest.
- Fold workers that fold, build and crash; one erasure completion check; one
  catalog sweep; the sweep of the erasure request; one reader with a cached HEAD.
- A coverage digest modelled as the entry set it hashes.
- Time as ages. A tick ages every rollup object, the `.done` and the cached HEAD,
  and an age stops one past the horizon, so time has no bound and the state graph
  is finite.
- A pending erasure as a listed `.dreq`, for the reader and for the builder. A
  `.done` does not end it: `list_pending_erasure` in
  `crates/ravel-catalog/src/catalog.rs` skips `.done` records and returns every
  `.dreq`. It ends when the sweep removes the `.dreq`, once the `.done` exists and
  is a horizon old.

| Step | Actions | Existing function its future code extends |
|---|---|---|
| build | `BuildPutPart`, `BuildPutManifest`, `BuildReadHead`, `BuildCas`, `Crash` | `Catalog::fold` in `crates/ravel-catalog/src/fold.rs` |
| fold supersession, and the fold that records a retired hour | `FoldRead`, `FoldCas` | `Catalog::fold` in `crates/ravel-catalog/src/fold.rs` |
| late commit, commit in the unsealed hour | `LateCommit`, `UnsealedCommit` | none: these are existing commits, seen by the fold and by resolve |
| erasure | `RequestErasure`, `PublishRewrite`, `CompletionRead`, `CompletionWrite` | `bucket_erasure_completion_with_reach` and `judge_erasure_completion` in `crates/ravel-maintain/src/erasure_rewrite.rs` |
| removal of the request | `SweepRequest` | none: `sweep_erasure_requests` in `crates/ravel-maintain/src/sweep.rs` is unchanged |
| retention | `Tombstone` | none: `retention_sweep_bucket` in `crates/ravel-maintain/src/retention.rs` is unchanged |
| catalog sweep | `SweepList`, `SweepVerify`, `SweepDelete` | `sweep_unreferenced_catalog_objects` and `read_head_reference` in `crates/ravel-maintain/src/sweep.rs` |
| read | `RefreshCache`, `Resolve`, `ReadManifestAndChoose`, `EndStatement` | `prefetch_metric_plans` and `resolve_bounded` in `crates/ravel-query/src/engine.rs` |

## Invariants

An invariant over a read uses `stmt`, which holds what the statement's own steps
observed. The one over the completion check uses `check`, which holds the HEAD
the check read. Each invariant but the last has one negative configuration.

| Invariant | Guard it depends on | Negative configuration |
|---|---|---|
| `RollupHourMatchesResolvedEntries` | the digest comparison in `TakesRollup` | `reader-skips-digest-check` |
| `TokenStatementReadsRaw` | the token test in `TakesRollup` | `reader-ignores-token` |
| `PendingErasureReadsRaw` | the pending test in `TakesRollup` | `reader-ignores-pending-erasure` |
| `DoneImpliesNoStaleDayNamed` | the drop in `FoldRead` and the manifest test in `CompletionRead` | `completion-skips-manifest` (both off) |
| `ChangedHourDropsDay` | the drop in `FoldRead` | `fold-keeps-stale-day` |
| `OneSourcePerHour` | the edge-hour test in `TakesRollup` | `edge-hour-also-from-rollup` |
| `RawOnlyRowReadsRaw` | the row test in `TakesRollup` | `raw-only-row-served` |
| `NamedPartsExist` | the reference set in `Sweepable` | `sweep-ignores-manifest` |
| `RetiredDayNeverRenamed` | the retired test in `BuildPutPart` | `builder-rebuilds-retired-day` |
| `NoErasedValueServedAfterDone` | the pending test in `TakesRollup`; and one of the drop in `FoldRead`, the manifest test in `CompletionRead` and the digest comparison in `TakesRollup` | none of its own |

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

`completion-skips-manifest.cfg` leaves `ChangedHourDropsDay` out of its list. The
fold switch breaks that invariant by itself, before `.done` is written, and it
would be the one reported.

Three statements needed a reading:

- `PendingErasureReadsRaw`: pending means pending in the statement's own
  resolve, as decision (b) step 3 says: a listed `.dreq`, with or without its
  `.done`. A request that lands after the resolve does not change that statement.
- `RetiredDayNeverRenamed`: a bucket counts as retired once a HEAD records it. A
  build can still name the day after the tombstone is written and before a fold
  has read it.
- `NoErasedValueServedAfterDone`: covers every statement resolved after `.done`,
  including one whose reader cached its HEAD before `.done`. A statement resolved
  before `.done` is outside it, even when it answers later. This is wider than
  ADR-0118, which covers only "a reader with a HEAD read after" `.done`. For
  that narrower form the ADR names three guards and says removing any one of
  them leaves the invariant true, and [results.md](results.md) agrees: the
  digest check, the fold's drop and the completion check each hold it when one
  is removed. The model widens the invariant to a HEAD cached before `.done`,
  and the wider form needs a fourth guard, the reader's pending test: removing
  it alone breaks the wider form, in a trace that needs such a cached HEAD. So
  the ADR's sentence is true of what it covers, and what an amendment to
  ADR-0118 owes is the wider scope and the fourth guard.

## Liveness

`StaleDayEventuallyDroppedAndSwept`: a day HEAD names whose coverage differs from
the sealed entries in the store is later in no manifest, with both its objects
deleted. `FairSpec` assumes weak fairness of:

- `FoldRead` and `FoldCas` of each worker;
- `BuildPutManifest`, `BuildReadHead` and `BuildCas` of each worker, because a
  build is part of the fold process and a build that stalls forever would keep
  its objects from the sweep;
- `SweepList`, `SweepVerify` and `SweepDelete` (`SweepVerify` is never enabled in
  `live.cfg`, where the re-verify is part of the delete);
- `Tick`, because no object passes the age gate if time stops.

Starting a build has no fairness. A record in the unsealed hour does not make a
day stale here, because no fold reads that hour.

## Three assumptions ADR-0118 does not state

`NamedPartsExist` needs all three. They are assumptions that the design does not
yet guarantee. ADR-0118 states none of them, and the shipped sweep keeps none of
them. Task R3 (#5730, the sweep) and task R4 (#5731, the builder) owe the rules
that make them hold or make their failure harmless. An ADR-0118 amendment that
settles them is being written separately.

Each is a constant, TRUE in every configuration the harness runs. `unenrolled/`
holds one configuration with each FALSE, and TLC finds `NamedPartsExist` violated
in all three. The harness does not read that directory.

1. **`AgeFromUnnaming`: the age gate counts from the HEAD write that stopped
   naming the object.** Decision (e) rule 5 says a dropped object is deleted
   "once it is older than `protection_horizon`". The shipped sweep takes that age
   from `last_modified` (`object_age_ns` in `sweep.rs`), which is the time of the
   PUT. Counted that way (`unenrolled/sweep-age-from-put.cfg`):
   a day is built and named, and its part is older than the horizon; a reader
   caches HEAD; a fold drops the day; the sweep deletes the part at once; the
   reader's HEAD is inside the horizon and names a part that is gone.
2. **`SweepSparesInFlight`: the sweep keeps an object a live worker has PUT, or
   adopted through `AlreadyExists`, and not yet named.** Without it
   (`unenrolled/sweep-races-in-flight-build.cfg`): a worker PUTs the part; the
   horizon passes; the worker PUTs the manifest and reads HEAD; the sweep finds
   the part old and unnamed and deletes it; the worker's CAS succeeds, because the
   sweep does not write HEAD; HEAD names a missing part. The comment on
   `sweep_unreferenced_catalog_objects` already says its age gate is not a writer
   interlock.
3. **`SweepVerifyDeleteAtomic`: nothing happens between the sweep's re-verify of
   an object and its delete.** The shipped sweep reads HEAD again and then
   deletes, and the comment on `sweep_unreferenced_catalog_objects` says that the
   window between the two is open and that no age gate closes it. With the two
   steps apart (`unenrolled/sweep-delete-after-verify.cfg`, the other two
   assumptions TRUE): a worker PUTs the part and crashes; the horizon passes; the
   sweep lists the part and re-verifies it, old, unnamed and in no live worker's
   hands; a worker builds the same coverage and adopts the part through
   `AlreadyExists`, PUTs the manifest, reads HEAD and wins its CAS; the sweep's
   delete lands; HEAD names a missing part.

## The cached HEAD's life

`NoErasedValueServedAfterDone` needs one more bound, the constant
`CacheLifeBelowHorizon`: no statement resolves from a cached HEAD as old as the
protection horizon. It is TRUE in every configuration the harness runs. With it
FALSE (`unenrolled/cached-head-outlives-horizon.cfg`): a reader caches a HEAD
that names a day; an erasure completes; the horizon passes and the sweep removes
the `.dreq`; the reader resolves from its old HEAD, sees no pending erasure, and
takes the erased value from the old day.

The real bound is the distance between two settings:

- a cached HEAD lives for `head_cache_ttl`, 30 s by default
  (`DEFAULT_HEAD_CACHE_TTL_NS` in `crates/ravel-catalog/src/config.rs`), and a
  query process refuses to start with a longer one than `sys/gc` records
  (`validate_query_head_cache_ttl` in `crates/ravel-maintain/src/gc_config.rs`);
- the `.dreq` goes no earlier than `protection_horizon` after the `.done`
  (`sweep_erasure_requests` in `crates/ravel-maintain/src/sweep.rs`), 25 h 5 min
  by default (`DEFAULT_PROTECTION_HORIZON_NS` in
  `crates/ravel-maintain/src/config.rs`).

ADR-0118 does not state that the first must be below the second. No check in
`gc_config.rs` compares them either: `sys/gc` accepts a recorded `head_cache_ttl`
above its `protection_horizon`. So the bound holds with a wide margin at the
defaults, and nothing refuses a configuration that breaks it.

## What the model simplifies

- One day of two event hours, one tenant, one HEAD. The manifest lists one day
  and the day has one part.
- The watermark does not move, so the unsealed hour is never folded.
- The listing fallback for an unreadable snapshot part is not modelled. The
  digest mismatch of a correct fold comes only from the unsealed hour.
- A day is buildable at any time: the seal, compaction and settle rules of (d)
  rule 2 and (f) rule 3 are not modelled. The builder's refusals for a pending
  erasure and a retired bucket are.
- Naming a day is a HEAD write of its own, not part of a fold's edition.
- The completion check's manifest read never fails. ADR-4747's rule that `.done`
  is withheld when the manifest cannot be read is not modelled.
- The build reads HEAD and PUTs the part in one step. The fold reads HEAD and
  lists the store in one step. The erasure rewrite publishes in one step. A
  statement's resolve reads the cached HEAD, the unsealed hour and the `.dreq` in
  one step.
- The sweep's re-verify judges the age and the in-flight test again, as well as
  HEAD's reference set. The shipped re-verify reads HEAD only.
- There is one erasure request per behaviour. The sweep removes its `.dreq` on
  the `.done` and the horizon alone; the other conditions of
  `sweep_erasure_requests`, which only keep a `.dreq` for longer, are not
  modelled.
- The first-sight rule of ADR-4747, legal holds and the deletion of superseded
  data objects are not modelled. The lifecycle area covers the last two.
- The sample-level checks of (b) step 7, admission, distribution and the
  `sys/compat` gates are not modelled.
- A statement's token, matrix row and window are drawn at its last step. No
  earlier step reads them.
- While an answered statement waits to end, the other actions wait. Ending is
  enabled there and changes only the statement.
