# Rollup area: results

## TLC

None. The host this area was written on (aarch64, Debian, 4 cores) has no Java
and `scripts/check-tla.sh ci -a rollup` exits 2 there. No distinct-state count,
depth or time from TLC exists for any configuration, so there is no `bands.tsv`.

Owed by the first run on a host with Java 17 or newer:

- `scripts/check-tla.sh ci -a rollup`, then a `bands.tsv` row for `smoke.cfg`
  and one for `live.cfg`, which enrols the live lane;
- `scripts/check-tla.sh exhaustive -a rollup` and its row. Whether
  `exhaustive.cfg` ends inside the 3600 s budget is not known. If it does not,
  the first bound to cut is `MaxCrashes`, from 1 to 0: a crash clears a worker's
  local state, and a worker that stops taking steps is already explored;
- the two configurations in `unenrolled/`, run by hand.

## What was run instead

A scratch program parsed `RollupLifecycle.tla` and `RavelObjectStore.tla`, with
the `tla` 0.0.4 Python package, and searched the state graph of the committed
text breadth first. It is not TLC, it is not in this repository, and nothing here
can be reproduced from the tree. The figures below show that the text was
executed. They are not bands and do not stand in for a TLC run.

Every negative configuration reported the invariant its `.expect` names. A state
count is the count when the search stopped; steps is the length of the trace.

| Configuration | Violated | Distinct | Steps |
|---|---|---|---|
| `reader-skips-digest-check` | `RollupHourMatchesResolvedEntries` | 2821 | 8 |
| `reader-ignores-token` | `TokenStatementReadsRaw` | 1075 | 7 |
| `reader-ignores-pending-erasure` | `PendingErasureReadsRaw` | 4664 | 8 |
| `completion-skips-manifest` | `DoneImpliesNoStaleDayNamed` | 12012 | 10 |
| `fold-keeps-stale-day` | `ChangedHourDropsDay` | 2352 | 7 |
| `edge-hour-also-from-rollup` | `OneSourcePerHour` | 1072 | 7 |
| `raw-only-row-served` | `RawOnlyRowReadsRaw` | 1069 | 7 |
| `sweep-ignores-manifest` | `NamedPartsExist` | 1278 | 8 |
| `builder-rebuilds-retired-day` | `RetiredDayNeverRenamed` | 1810 | 7 |
| `unenrolled/sweep-age-from-put` | `NamedPartsExist` | 26582 | 12 |
| `unenrolled/sweep-races-in-flight-build` | `NamedPartsExist` | 1536 | 8 |

`smoke.cfg` and `exhaustive.cfg` were not searched to the end. In 40 s the search
reached 99320 and 108750 distinct states with no violation.

`live.cfg` was searched to the end: 21093 distinct states, depth 21, and no fair
cycle that violates `StaleDayEventuallyDroppedAndSwept`. On a smaller or equal
instance, removing the fairness of `FoldRead`, `FoldCas`, `BuildCas`, `SweepList`,
`SweepDelete` or `Tick`, one at a time, gave a violation each time.

### NoErasedValueServedAfterDone

With one worker, `EnvEvents = {"erase"}`, no crash, and this invariant alone
checked, each search ran to the end except the last, which stopped at a violation:

| Guards removed | Result | Distinct |
|---|---|---|
| reader's digest check | holds | 14811 |
| fold's drop | holds | 5171 |
| completion's manifest check | holds | 14811 |
| fold's drop and completion's manifest check | holds | 6367 |
| fold's drop and reader's digest check | holds | 5171 |
| all three | violated | 5181 |

So it is not the invariant any one-guard removal violates, and it is not vacuous:
it fails when all three guards are gone.
