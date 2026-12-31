# Rollup area: results

## Host and toolchain

All figures here are from 2026-12-31, on one host: arm64 (Apple M5 Pro, 15 cores,
24 GB), OpenJDK 25.0.1, `tla2tools` 1.7.4 (TLC2 2.19), heap `-Xmx2g`, 2 workers
unless a row says 1. Other work ran on the host, so the times are indicative.

`smoke.cfg`, `live.cfg`, `positive/` and `negative/` with 2 workers ran through
`scripts/check-tla.sh ci -a rollup`. The other runs used the command line of that
script directly.

## Configurations that pass

| Configuration | Workers | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|
| `smoke.cfg` | 2 | 5250239 | 851209 | 60 | 1 min 2 s |
| `smoke.cfg` | 1 | 5250231 | 851209 | 60 | 1 min 45 s |
| `live.cfg` | 2 | 1642491 | 513607 | 50 | 2 min 6 s |
| `live.cfg` | 1 | 1642491 | 513607 | 50 | 3 min 43 s |
| `positive/absent-part-unnamed.cfg` | 2 | 1642491 | 513607 | 50 | 1 min 49 s |
| `positive/absent-part-unnamed.cfg` | 1 | 1642491 | 513607 | 50 | 5 min 17 s |
| `positive/absent-manifest-unnamed.cfg` | 2 | 1642491 | 513607 | 50 | 1 min 54 s |
| `positive/absent-manifest-unnamed.cfg` | 1 | 1642491 | 513607 | 50 | 3 min 38 s |
| `positive/held-fold-unreduced.cfg` | 2 | 9650109 | 1304569 | 57 | 59 s |
| `positive/held-fold-unreduced.cfg` | 1 | 9636189 | 1302697 | 57 | 3 min 34 s |
| `positive/late-commit.cfg` | 2 | 6262112 | 994244 | 60 | 1 min 21 s |
| `positive/late-commit.cfg` | 1 | 6262107 | 994244 | 60 | 2 min 5 s |
| `positive/held-fold.cfg` | 2 | 2950770 | 392863 | 47 | 22 s |
| `positive/held-fold.cfg` | 1 | 2951636 | 392863 | 47 | 37 s |
| `positive/unfolded-erasure.cfg` | 2 | 3908935 | 621494 | 59 | 50 s |
| `positive/unfolded-erasure.cfg` | 1 | 3909165 | 621494 | 59 | 1 min 9 s |
| `positive/batch-sweep.cfg` | 2 | 1876743 | 260008 | 52 | 17 s |
| `positive/batch-sweep.cfg` | 1 | 1876743 | 260008 | 52 | 31 s |
| `exhaustive.cfg` | 2 | 263935798 | 34591901 | 68 | 1 h 17 min 43 s |

Each search ran to the end. The distinct count is the same with 1 worker and with
2 where both were run, so `bands.tsv` pins it exactly. The exception is
`positive/held-fold-unreduced.cfg`: without `Reduced`, TLC can order the two workers
by a value `VIEW` drops, and the count moves by about 0.1 %. Its band is 0.5 % each
way. The generated count moves by
a few states because the workers race for the state that stands for its view.

The three liveness files are one instance. In one file the properties took
7 min 49 s. `live.cfg` depends most on the load of the host: with 2 workers it took
between 1 min 49 s and 4 min 44 s of its 300 s. In the runs after the split of the
second property, each of the three took less than 2 min.

### The change of 2026-12-31

The model before issue #5877 had a counter as HEAD's version, a builder that did
not repeat a naming attempt, no first sight and no delete of the superseded input.
Its figures on the same host:

| Configuration | Distinct before | Distinct now |
|---|---|---|
| `smoke.cfg` | 517279 | 851209 |
| `live.cfg` | 241743 (both properties) | 513607 (one property) |
| `positive/late-commit.cfg` | 705466 | 994244 |
| `exhaustive.cfg` | 26562507 | 34591901 |

### The full event set

`exhaustive.cfg` has every event of the model, the late commit included, and one
crash. It was run once, with TLC directly, because it does not fit one local
command. Other builds slowed it for about 15 minutes. This version has not run on a
hosted runner. An earlier version of this model ran `positive/late-commit.cfg` in
2 min 55 s here and in 131 s on the hosted runner with all its cores, so the hosted
run may take less than the time above. Its `budget_s` is 7200, inside the
160 minutes of the nightly job.

### What is not searched

- Two crashes, more than two workers, a horizon above one tick, a second day or
  part.
- An erased record above the first watermark with any event but the erasure. With a
  crash it is searched only when its samples are outside the day
  (`positive/held-fold.cfg`).
- One re-verify for a batch of deletes with any event but the erasure of a folded
  record, and under liveness.
- Liveness with any event but the late commit, or with a crash.

## Negative configurations

Each violated the invariant its `.expect` names. Distinct is the count when the
search stopped, and it changes from run to run with 2 workers. Trace is the number
of states in the trace, the initial state included.

| Configuration | Violated | Distinct | Trace |
|---|---|---|---|
| `reader-skips-digest-check` | `RollupHourMatchesResolvedEntries` | 480 | 9 |
| `reader-ignores-token` | `TokenStatementReadsRaw` | 139 | 8 |
| `reader-ignores-pending-erasure` | `PendingErasureReadsRaw` | 496 | 10 |
| `completion-skips-manifest` | `DoneImpliesNoStaleDayNamed` | 1742 | 13 |
| `completion-returns-early-without-chain` | `DoneImpliesNoStaleDayNamed` | 2501 | 14 |
| `naming-write-keeps-writer-id` | `DoneImpliesNoSupersededEntryNamed` | 60670 | 18 |
| `fold-keeps-stale-day` | `ChangedHourDropsDay` | 381 | 9 |
| `edge-hour-also-from-rollup` | `OneSourcePerHour` | 160 | 8 |
| `raw-only-row-served` | `RawOnlyRowReadsRaw` | 168 | 8 |
| `sweep-ignores-manifest` | `SweepDeletesOnlyUnnamed` | 75 | 8 |
| `reader-serves-past-absent-part` | `AbsentObjectReadsRaw` | 452 | 12 |
| `builder-rebuilds-retired-day` | `RetiredDayNeverRenamed` | 147 | 8 |

### The two traces of issue #5877

`naming-write-keeps-writer-id`:

1. an erasure is requested; a fold reads HEAD `{b2}`, version V, and lists `a1`;
2. the rewrite `a1r` is published, and the first sight is V;
3. a builder names the day. HEAD's content changes and its writer id does not;
4. the completion check passes, because HEAD differs from V and does not name `a1`,
   and `.done` is written;
5. the sweep, which had verified the part before step 3, deletes it;
6. a builder leaves out the day because its part is gone. HEAD's content is V again;
7. the held fold's CAS on V wins, and HEAD names `a1` after `.done`.

With a fresh writer id the model holds (`positive/held-fold.cfg`, and
`positive/held-fold-unreduced.cfg`, where the held fold stays in flight and tries its
CAS). The violation is
also found with an `unfolded` record (trace 18), and without the constant `Reduced`,
where the first sight is a step of its own (trace 20).

`completion-returns-early-without-chain`:

1. a builder reads HEAD `{a1, b2}`, finds no request and is about to name the day;
2. an erasure is requested and `a1r` is published; the builder names the day;
3. a fold takes `a1r` up and, with its drop switched off, keeps the stale day;
4. the superseded-input sweep deletes `a1`, so no chain is gated;
5. the completion check returns before the rollup condition, and `.done` is written
   while HEAD names the day built from `a1`.

The fold's defect alone holds (93652 distinct states), and so does the early return
with a correct fold (88945). With both, but without the step that deletes `a1`, the
model also holds (92536).

## Unenrolled configurations

Every guard is in place in each, and each is expected to fail. These ran with 1
worker.

| Configuration | Violated | Distinct | Trace |
|---|---|---|---|
| `cached-head-outlives-horizon` | `NoErasedValueServedAfterDone` | 6399 | 17 |
| `fold-outlives-horizon` | `DoneImpliesNoSupersededEntryNamed` | 284 | 8 |
| `probe-cached-head` | `ProbeCachedHeadKeepsItsObjects` | 1754 | 13 |
| `probe-unnamed-object-swept` | `ProbeWinningCasNamesStoredObjects` | 71 | 8 |
| `probe-delete-after-verify` | `ProbeVerifiedKeyStaysUnnamed` | 107 | 8 |
| `live-still-watermark` | `AbsentObjectEventuallyUnnamed` | 427 | 11 |
| `absent-object-restored` | `AbsentObjectUnnamedAsWorded` | 9822 | 21 |
| `heal-cycle` | `HealingEnds` | 6180 | 23 |

### The three interleavings

The first version of this model held `NamedPartsExist` only under three
assumptions about the sweep. The probes use the events and crashes of the three
configurations that showed those assumptions were needed. Their traces:

1. `probe-cached-head`: a late commit lands; a worker builds and names the day
   while its part grows older than the horizon; a reader caches HEAD; a fold drops
   the day; the sweep re-verifies the part, old and unnamed; a statement resolves
   from the cached HEAD. After the delete that statement gets not-found.
2. `probe-unnamed-object-swept`: a worker PUTs the part; the horizon passes; it
   reads HEAD and the stored parts and PUTs the manifest; the sweep deletes the
   part; the worker holds HEAD's version, so its CAS can win. The builder's listing of
   the stored parts leaves out a part that was deleted before that listing.
3. `probe-delete-after-verify`: as 2, with the worker's CAS between the sweep's
   re-verify and its delete.

The same events and crashes are inside `exhaustive.cfg`, where
`AbsentObjectReadsRaw` holds, and the three liveness files reach 2 and 3, where
`AbsentObjectEventuallyUnnamed` holds.

### The two liveness findings

- `absent-object-restored`: a worker PUTs both objects and a horizon passes. The
  sweep deletes the part and verifies the manifest; the worker's CAS names the day;
  the sweep deletes the manifest. A builder finds no manifest behind HEAD, builds the
  day again, PUTs both objects and names the same day. HEAD names a day whose objects
  are both there, and it stays named.
- `heal-cycle`: two workers build one day; the horizon passes; the sweep deletes an
  object between a worker's read and its CAS; the CAS names the day; a fold drops
  it. The trace then returns to its first state, apart from the versions.

## NoErasedValueServedAfterDone

Every combination of the four guards in front of this invariant, with the
constants of `smoke.cfg` but `EnvEvents = {"erase"}`, this invariant alone checked
and 1 worker. "Holds" means that the search ran to the end.

| Guards removed | Result | Distinct | Trace |
|---|---|---|---|
| none | holds | 88945 | |
| reader's pending test | violated | 3394 | 15 |
| reader's digest check | holds | 88945 | |
| fold's drop | holds | 93652 | |
| completion's manifest check | holds | 88945 | |
| pending, digest | violated | 3394 | 15 |
| pending, fold | violated | 10198 | 18 |
| pending, completion | violated | 3394 | 15 |
| digest, fold | holds | 93652 | |
| digest, completion | holds | 88945 | |
| fold, completion | holds | 284219 | |
| pending, digest, fold | violated | 10185 | 18 |
| pending, digest, completion | violated | 3394 | 15 |
| pending, fold, completion | violated | 5734 | 16 |
| digest, fold, completion | violated | 9060 | 18 |
| all four | violated | 5696 | 16 |

One removal is enough: the reader's pending test. In that trace a reader caches a
HEAD that names the day, the fold drops the day, `.done` is written, and the
reader takes the erased value from the old day while the `.dreq` is still listed.

With the pending test in place, only the removal of all three other guards
violates the invariant, after the sweep has removed the `.dreq`.

Each verdict is that of the model before issue #5877. Its traces were one state
shorter, where the pending test alone or all three others are removed: 14 and 17.
The builder's listing of the erasure requests is the added step.

## The reductions compared with the model without them

README.md, "Reductions", argues that the reductions change no safety verdict. Two
comparisons check that. For each, every distinct value of two things was collected
in both searches, each run to the end: what an answered statement over a named day
observed and chose; and HEAD without its writer id, with the sweep's record, the
completion check's step, whether `.done` is there, and the absent objects HEAD
names. Of the sweep's record, an object of a coverage no HEAD can have again was
left out, because under `Reduced` the sweep leaves it alone. The sets were equal in
every case.

The first is `Reduced` FALSE against TRUE, both with `VIEW` and `SYMMETRY`:

| Events | Crashes | `ErasedRecord` | Distinct, without | Distinct, with | Answers | HEAD values |
|---|---|---|---|---|---|---|
| `unsealed` | 0 | `folded` | 478376 | 77088 | 18 | 33 |
| `tombstone` | 0 | `folded` | 38095 | 9464 | 6 | 12 |
| `late` | 0 | `folded` | 429796 | 55134 | 12 | 22 |
| `late` | 1 | `folded` | 918579 | 116179 | 12 | 22 |
| `erase` | 0 | `folded` | 595289 | 88945 | 20 | 24 |
| `erase` | 0 | `unfolded` | 8600155 | 621494 | 44 | 57 |
| `erase` | 0 | `outside` | 1302683 | 189300 | 20 | 77 |
| `unsealed`, `tombstone` | 0 | `folded` | 1167758 | 188570 | 18 | 35 |
| `late`, `tombstone` | 0 | `folded` | 1057335 | 137683 | 12 | 24 |
| `erase`, `tombstone` | 0 | `folded` | 1463708 | 218076 | 20 | 28 |

The second is for `VIEW` and `SYMMETRY`, both sides with `Reduced` TRUE, the event
`erase` with an `unfolded` record, and one build: 594201 distinct states without
them and 8509 with them, and 101 values on both sides.

Not compared: `unsealed` with `erase`, `late` with `erase`, `late` with `unsealed`,
three events or more, and the reductions the README lists as in every
configuration.
