# Rollup area: results

## Host and toolchain

All figures here are from 2026-12-30, on one host: arm64 (Apple M5 Pro, 15 cores,
24 GB), OpenJDK 25.0.1, `tla2tools` 1.7.4 (TLC2 2.19), heap `-Xmx2g`, 2 workers
unless a row says 1. Other work ran on the host, so the times are indicative.

`smoke.cfg`, `live.cfg`, `positive/` and `negative/` with 2 workers ran through
`scripts/check-tla.sh ci -a rollup`. The other runs used the command line of that
script directly.

## Configurations that pass

| Configuration | Workers | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|
| `smoke.cfg` | 2 | 3168830 | 517279 | 54 | 30 s |
| `smoke.cfg` | 1 | 3168827 | 517279 | 54 | 58 s |
| `live.cfg` | 2 | 801748 | 241743 | 37 | 1 min 57 s |
| `live.cfg` | 1 | 801748 | 241743 | 37 | 3 min 52 s |
| `positive/late-commit.cfg` | 2 | 4434415 | 705466 | 54 | 40 s |
| `positive/late-commit.cfg` | 1 | 4434413 | 705466 | 54 | 1 min 19 s |
| `exhaustive.cfg` | 2 | 202162274 | 26562507 | 59 | 42 min 21 s |

Each search ran to the end. The distinct count is the same with 1 worker and with
2 where both were run, so `bands.tsv` pins it exactly. The generated count moves by
a few states because the workers race for the state that stands for its view.

### The full event set

`exhaustive.cfg` has every event of the model, the late commit included, and one
crash. It was run once, with TLC directly, because it does not fit one local
command. It has not run on a hosted runner. An earlier version of this model ran
`positive/late-commit.cfg` in 2 min 55 s here and in 131 s on the hosted runner
with all its cores, so the hosted run should take less than the 42 min. Its
`budget_s` is 5400.

No combination of the four events with up to one crash is left unsearched. Not
searched: two crashes, more than two workers, a horizon above one tick, a second
day or part.

## Negative configurations

Each violated the invariant its `.expect` names. Distinct is the count when the
search stopped, and it changes from run to run with 2 workers. Trace is the number
of states in the trace, the initial state included.

| Configuration | Violated | Distinct | Trace |
|---|---|---|---|
| `reader-skips-digest-check` | `RollupHourMatchesResolvedEntries` | 533 | 9 |
| `reader-ignores-token` | `TokenStatementReadsRaw` | 184 | 8 |
| `reader-ignores-pending-erasure` | `PendingErasureReadsRaw` | 545 | 9 |
| `completion-skips-manifest` | `DoneImpliesNoStaleDayNamed` | 1369 | 12 |
| `fold-keeps-stale-day` | `ChangedHourDropsDay` | 499 | 9 |
| `edge-hour-also-from-rollup` | `OneSourcePerHour` | 192 | 8 |
| `raw-only-row-served` | `RawOnlyRowReadsRaw` | 189 | 8 |
| `sweep-ignores-manifest` | `SweepDeletesOnlyUnnamed` | 93 | 8 |
| `reader-serves-past-absent-part` | `AbsentObjectReadsRaw` | 476 | 12 |
| `builder-rebuilds-retired-day` | `RetiredDayNeverRenamed` | 180 | 8 |

## Unenrolled configurations

Every guard is in place in each, and each is expected to fail. These ran with 1
worker.

| Configuration | Violated | Distinct | Trace |
|---|---|---|---|
| `cached-head-outlives-horizon` | `NoErasedValueServedAfterDone` | 4364 | 16 |
| `probe-cached-head` | `ProbeCachedHeadKeepsItsObjects` | 2436 | 13 |
| `probe-unnamed-object-swept` | `ProbeNamedObjectsExist` | 155 | 9 |
| `probe-delete-after-verify` | `ProbeVerifiedKeyStaysUnnamed` | 135 | 8 |
| `live-still-watermark` | `AbsentObjectEventuallyUnnamed` | 391 | 11 |
| `absent-object-restored` | `AbsentObjectUnnamedAsWorded` | 11484 | 23 |
| `heal-cycle` | `HealingEnds` | 3332 | 17 |

### The three interleavings

The first version of this model held `NamedPartsExist` only under three
assumptions about the sweep. The probes use the events and crashes of the three
configurations that showed those assumptions were needed. Their traces:

1. `probe-cached-head`: a late commit lands; a worker builds and names the day
   while its part grows older than the horizon; a reader caches HEAD; a fold drops
   the day; the sweep re-verifies the part, old and unnamed; a statement resolves
   from the cached HEAD. After the delete that statement gets not-found.
2. `probe-unnamed-object-swept`: a worker PUTs the part; the horizon passes; it
   PUTs the manifest and reads HEAD; the sweep deletes the part; HEAD names it.
3. `probe-delete-after-verify`: as 2, with the worker's CAS between the sweep's
   re-verify and its delete.

The same events and crashes are inside `exhaustive.cfg`, where
`AbsentObjectReadsRaw` holds, and `live.cfg` reaches 2 and 3, where
`AbsentObjectEventuallyUnnamed` holds.

### The two liveness findings

- `absent-object-restored`: a worker PUTs both objects, a horizon passes, and it
  reads HEAD. The sweep deletes the part, and a second worker PUTs it again. The
  sweep deletes the manifest. The first worker's CAS names the day, and the second
  worker's manifest PUT creates the `.rroot`. HEAD names a day whose objects are
  both there, and it stays named.
- `heal-cycle`: two workers PUT the objects of one day; the horizon passes; the
  sweep deletes them; a CAS names the day; a fold drops it. The trace then returns
  to its first state, apart from the versions.

## NoErasedValueServedAfterDone

Every combination of the four guards in front of this invariant, with the
constants of `smoke.cfg` but `EnvEvents = {"erase"}`, this invariant alone checked
and 1 worker. "Holds" means that the search ran to the end.

| Guards removed | Result | Distinct | Trace |
|---|---|---|---|
| none | holds | 48065 | |
| reader's pending test | violated | 2537 | 14 |
| reader's digest check | holds | 48065 | |
| fold's drop | holds | 50466 | |
| completion's manifest check | holds | 48065 | |
| pending, digest | violated | 2537 | 14 |
| pending, fold | violated | 13489 | 20 |
| pending, completion | violated | 2537 | 14 |
| digest, fold | holds | 50466 | |
| digest, completion | holds | 48065 | |
| fold, completion | holds | 102404 | |
| pending, digest, fold | violated | 13489 | 20 |
| pending, digest, completion | violated | 2537 | 14 |
| pending, fold, completion | violated | 3892 | 15 |
| digest, fold, completion | violated | 5618 | 17 |
| all four | violated | 3876 | 15 |

One removal is enough: the reader's pending test. In that trace a reader caches a
HEAD that names the day, the fold drops the day, `.done` is written, and the
reader takes the erased value from the old day while the `.dreq` is still listed.

With the pending test in place, only the removal of all three other guards
violates the invariant, after the sweep has removed the `.dreq`.

So every combination without the pending test is violated. Two of them held before
the sweep was modelled as shipped: pending with fold, and pending with digest and
fold. There a HEAD kept naming the stale day, and the completion check withheld
`.done`. Now the `.rroot` of the stale day can be absent. The fold then drops the
day for that reason, `.done` is written, a second builder's PUT creates the
`.rroot` again, and a reader with an older HEAD takes the erased value.

## The reductions compared with the model without them

README.md, "Reductions", argues that the reductions change no safety verdict. As a
check, this model was compared with its own earlier state before the reductions,
which has every step, a reader that caches any HEAD, and no symmetry. For each
event set, every distinct value of two things was collected in both searches, each
run to the end: what an answered statement over a named day observed and chose, and
HEAD with the sweep's record, the completion check's step and the absent objects
HEAD names. The sets were equal in every case.

| Events | Crashes | Distinct, without | Distinct, with | Answers | HEAD values |
|---|---|---|---|---|---|
| none | 0 | 80740 | 2314 | 6 | 9 |
| none | 1 | 165636 | 4643 | 6 | 9 |
| `tombstone` | 0 | 230270 | 6190 | 6 | 11 |
| `unsealed` | 0 | 2133740 | 59496 | 18 | 31 |
| `late` | 0 | 2258682 | 48335 | 12 | 22 |
| `erase` | 0 | 2802645 | 48065 | 20 | 26 |

No two events were compared together: `unsealed` with `erase` passed 14.5 million
distinct states without the reductions and was stopped.
