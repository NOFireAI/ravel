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

## Status: not yet checked by TLC

The host this area was written on has no Java, so `scripts/check-tla.sh` exits 2
there and TLC has run no configuration of this area. There is no `bands.tsv`,
because a band is a measured figure and none exists. Until a row for `live.cfg`
is added, the `live` lane reports that file as SKIP. [results.md](results.md)
says what was run instead and what is owed.

The ADR's code does not exist yet, so this is a model of a design. This area has
no `traceability.md` and no `antithesis-mutants.tsv`; issue #5735 adds both.

## What this model claims

Once TLC has passed the configurations, the claim is bounded: the invariants
below hold for the finite instance each `.cfg` states, under the assumptions
below. It is not a proof for other sizes and says nothing about the Rust code.

## What the model contains

- Two shards, one event day of two hours, two sealed ingest hours and one
  unsealed ingest hour above the HEAD watermark, two series (`keep`, `erased`),
  and five records: `a1` (both series), `a1r` (its erasure rewrite), `l1` (a
  late record in a sealed bucket), `b2` (the record retention retires) and `u3`
  (a record in the unsealed hour).
- One HEAD, which holds the entries of the sealed hours, the retired buckets,
  and at most one rollup day through one manifest.
- Fold workers that fold, build and crash; one erasure completion check; one
  catalog sweep; one reader with a cached HEAD.
- A coverage digest modelled as the entry set it hashes.
- Time as ages. A tick ages every rollup object and the cached HEAD, and an age
  stops one past the horizon, so time has no bound and the state graph is finite.

| Step | Actions | Existing function its future code extends |
|---|---|---|
| build | `BuildPutPart`, `BuildPutManifest`, `BuildReadHead`, `BuildCas`, `Crash` | `Catalog::fold` in `crates/ravel-catalog/src/fold.rs` |
| fold supersession, and the fold that records a retired hour | `FoldRead`, `FoldCas` | `Catalog::fold` in `crates/ravel-catalog/src/fold.rs` |
| late commit, commit in the unsealed hour | `LateCommit`, `UnsealedCommit` | none: these are existing commits, seen by the fold and by resolve |
| erasure | `RequestErasure`, `PublishRewrite`, `CompletionRead`, `CompletionWrite` | `bucket_erasure_completion_with_reach` and `judge_erasure_completion` in `crates/ravel-maintain/src/erasure_rewrite.rs` |
| retention | `Tombstone` | none: `retention_sweep_bucket` in `crates/ravel-maintain/src/retention.rs` is unchanged |
| catalog sweep | `SweepList`, `SweepDelete` | `sweep_unreferenced_catalog_objects` and `read_head_reference` in `crates/ravel-maintain/src/sweep.rs` |
| read | `RefreshCache`, `Resolve`, `ReadManifestAndChoose`, `EndStatement` | `prefetch_metric_plans` and `resolve_bounded` in `crates/ravel-query/src/engine.rs` |

## Invariants

An invariant over a read uses `stmt`, which holds what the statement's own steps
observed. The one over the completion check uses `check`, which holds the HEAD
the check read. Each guarded invariant has one negative configuration.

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
| `NoErasedValueServedAfterDone` | the first, fourth and fifth rows' guards together | none |

`completion-skips-manifest.cfg` leaves `ChangedHourDropsDay` out of its list. The
fold switch breaks that invariant by itself, before `.done` is written, and it
would be the one reported.

Three statements needed a reading:

- `PendingErasureReadsRaw`: pending means pending in the statement's own
  resolve, as decision (b) step 3 says. A request that lands after the resolve
  does not change that statement.
- `RetiredDayNeverRenamed`: a bucket counts as retired once a HEAD records it. A
  build can still name the day after the tombstone is written and before a fold
  has read it.
- `NoErasedValueServedAfterDone`: covers a reader whose HEAD was read after
  `.done`. A reader that still holds an older cached HEAD is outside it. After
  `.done` nothing is pending, so that reader takes the old day from the rollup;
  its raw path resolves the same old entries.

## Liveness

`StaleDayEventuallyDroppedAndSwept`: a day HEAD names whose coverage differs from
the sealed entries in the store is later in no manifest, with both its objects
deleted. `FairSpec` assumes weak fairness of:

- `FoldRead` and `FoldCas` of each worker;
- `BuildPutManifest`, `BuildReadHead` and `BuildCas` of each worker, because a
  build is part of the fold process and a build that stalls forever would keep
  its objects from the sweep;
- `SweepList` and `SweepDelete`;
- `Tick`, because no object passes the age gate if time stops.

Starting a build has no fairness. A record in the unsealed hour does not make a
day stale here, because no fold reads that hour.

## Two assumptions ADR-0118 does not state

`NamedPartsExist` needs both. Each is a constant, TRUE in every checked
configuration, and `unenrolled/` holds one configuration with each FALSE. The
harness does not read that directory. Neither is a decision this area makes: they
are open points for ADR-0118.

1. **`AgeFromUnnaming`: the age gate counts from the HEAD write that stopped
   naming the object.** Decision (e) rule 5 says a dropped object is deleted
   "once it is older than `protection_horizon`". The shipped sweep takes that age
   from `last_modified` (`object_age_ns` in `sweep.rs`), which is the time of the
   PUT. Counted that way (`unenrolled/sweep-age-from-put.cfg`):
   a day is built and named; its objects grow older than the horizon while named;
   a reader caches HEAD; a fold drops the day; the sweep deletes the part at once;
   the reader's HEAD is inside the horizon and names a part that is gone.
2. **`SweepSparesInFlight`: the sweep keeps an object a live worker has PUT, or
   adopted through `AlreadyExists`, and not yet named.** Without it
   (`unenrolled/sweep-races-in-flight-build.cfg`): a worker PUTs the part and the
   manifest and reads HEAD; the horizon passes; the sweep finds the part old and
   unnamed and deletes it; the worker's CAS succeeds, because the sweep does not
   write HEAD; HEAD names a missing part. The comment on
   `sweep_unreferenced_catalog_objects` already says its age gate is not a writer
   interlock.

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
- The build reads HEAD and PUTs the part in one step. The fold reads HEAD and
  lists the store in one step. The erasure rewrite publishes in one step.
- The sweep's re-verify read and its delete are one step, so the window between
  them that the comment in `sweep.rs` describes is not explored.
- The first-sight rule of ADR-4747, legal holds, the deletion of superseded data
  objects, and the removal of the `.dreq` are not modelled. The lifecycle area
  covers the last three.
- The sample-level checks of (b) step 7, admission, distribution and the
  `sys/compat` gates are not modelled.
- A statement's token, matrix row and window are drawn at its last step. No
  earlier step reads them.
- While an answered statement waits to end, the other actions wait. Ending is
  enabled there and changes only the statement.
