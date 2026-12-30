# Rollup area: results

## Host and toolchain

All figures here are from 2026-12-30, on one host: arm64 (Apple M5 Pro, 15 cores,
24 GB), OpenJDK 25.0.1, `tla2tools` 1.7.4 (TLC2 2.19), heap `-Xmx2g`, 2 workers
unless a row says 1. Other work ran on the host, so the times are indicative.

`smoke.cfg`, `live.cfg` and `negative/` ran through
`scripts/check-tla.sh ci -a rollup`. The other runs used the command line of that
script directly.

## Configurations that pass

| Configuration | Workers | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|
| `smoke.cfg` | 2 | 1319311 | 474445 | 29 | 11 s |
| `smoke.cfg` | 1 | 1319311 | 474445 | 29 | 20 s |
| `live.cfg` | 2 | 67612 | 21093 | 21 | 24 s |
| `live.cfg` | 1 | 67612 | 21093 | 21 | 44 s |
| `exhaustive.cfg` | 2 | 22076489 | 7308446 | 38 | 3 min 0 s |
| `exhaustive.cfg` | 1 | 22076489 | 7308446 | 38 | 5 min 41 s |

Each search ran to the end. The distinct count is the same with 1 worker and with
2, so `bands.tsv` pins it exactly. It waives depth, which TLC can report one level
too high when workers race.

### The cut

`exhaustive.cfg` has every event of the model except `late`, the late commit into
a sealed bucket. With all four events and one crash, on the model as it was before
`SweepRequest` existed, a run passed 25 million distinct states in 11 minutes with
its queue still growing. That run was stopped, and the full event set has never
been searched to the end.

The event was chosen by its cost. From `erase` alone with no crash (163695 distinct
states), adding one thing gave:

| Added | Distinct | Factor |
|---|---|---|
| `late` | 4832513 | 29.5 |
| `tombstone` | 707160 | 4.3 |
| one crash | 594093 | 3.6 |
| `unsealed` (`smoke.cfg`) | 474445 | 2.9 |

The crash stays because the trace of `unenrolled/sweep-delete-after-verify.cfg`
needs one. What still covers a late commit:

- `live.cfg`, for the temporal property only;
- `negative/fold-keeps-stale-day.cfg` and `unenrolled/sweep-age-from-put.cfg`,
  which stop at a violation;
- `positive/late-commit.cfg`, the `late` row above: `smoke.cfg` with
  `EnvEvents = {"late", "erase"}`, every invariant checked, searched to the end
  at 4832513 distinct states and depth 37 with no violation, in 1 min 59 s when
  first run by hand and 2 min 55 s through `scripts/check-tla.sh positive`.
  `bands.tsv` pins its count and the positive lane runs it in CI. On the
  hosted runner, with `RAVEL_TLA_WORKERS=auto`, it took 131 s of the lane's
  300 s and gave the same count (Actions run 52719982889, job
  `tla-models (rollup)`, 2026-12-30); smoke took 14 s there and live 25 s.

A late commit together with a crash, a tombstone or a record in the unsealed hour
has not been searched to the end.

## Negative configurations

Each violated the invariant its `.expect` names. Distinct is the count when the
search stopped, and it changes from run to run with 2 workers. Trace is the number
of states in the trace, the initial state included.

| Configuration | Violated | Distinct | Trace |
|---|---|---|---|
| `reader-skips-digest-check` | `RollupHourMatchesResolvedEntries` | 2392 | 9 |
| `reader-ignores-token` | `TokenStatementReadsRaw` | 1121 | 8 |
| `reader-ignores-pending-erasure` | `PendingErasureReadsRaw` | 4617 | 9 |
| `completion-skips-manifest` | `DoneImpliesNoStaleDayNamed` | 11045 | 11 |
| `fold-keeps-stale-day` | `ChangedHourDropsDay` | 2178 | 8 |
| `edge-hour-also-from-rollup` | `OneSourcePerHour` | 1107 | 8 |
| `raw-only-row-served` | `RawOnlyRowReadsRaw` | 1015 | 8 |
| `sweep-ignores-manifest` | `NamedPartsExist` | 1274 | 9 |
| `builder-rebuilds-retired-day` | `RetiredDayNeverRenamed` | 1523 | 8 |

## Unenrolled configurations

One assumption FALSE in each, every guard in place, every invariant checked.

| Configuration | FALSE | Violated | Distinct | Trace |
|---|---|---|---|---|
| `sweep-age-from-put` | `AgeFromUnnaming` | `NamedPartsExist` | 26496 | 13 |
| `sweep-races-in-flight-build` | `SweepSparesInFlight` | `NamedPartsExist` | 1572 | 9 |
| `sweep-delete-after-verify` | `SweepVerifyDeleteAtomic` | `NamedPartsExist` | 6641 | 12 |
| `cached-head-outlives-horizon` | `CacheLifeBelowHorizon` | `NoErasedValueServedAfterDone` | 71148 | 16 |

## NoErasedValueServedAfterDone

Every combination of the four guards in front of this invariant, with the
constants of `smoke.cfg` but `EnvEvents = {"erase"}`, and this invariant alone
checked. "Holds" means that the search ran to the end.

| Guards removed | Result | Distinct | Trace |
|---|---|---|---|
| none | holds | 163695 | |
| reader's pending test | violated | 30651 | 14 |
| reader's digest check | holds | 163695 | |
| fold's drop | holds | 138720 | |
| completion's manifest check | holds | 163695 | |
| pending, digest | violated | 31012 | 14 |
| pending, fold | holds | 138720 | |
| pending, completion | violated | 30722 | 14 |
| digest, fold | holds | 138720 | |
| digest, completion | holds | 163695 | |
| fold, completion | holds | 157737 | |
| pending, digest, fold | holds | 138720 | |
| pending, digest, completion | violated | 30928 | 14 |
| pending, fold, completion | violated | 32244 | 14 |
| digest, fold, completion | violated | 52525 | 16 |
| all four | violated | 31854 | 14 |

One removal is enough: the reader's pending test. In that trace a reader caches a
HEAD that names the day, the fold drops the day, `.done` is written, and the
reader takes the erased value from the old day while the `.dreq` is still listed.

Two combinations that contain the pending test hold: with the fold's drop also
removed and the completion's manifest check in place, HEAD keeps naming the stale
day, the check withholds `.done`, and no statement comes after it.

With the pending test in place, only the removal of all three other guards
violates the invariant, after the sweep has removed the `.dreq`.
