# Results: catalog MVCC model

Entry module: `MCCatalogMVCC.tla` over `CatalogMVCC.tla`. The per-run figures
are written to `.cache/tla/last-run.tsv`; the enforced bands live in
`bands.tsv`, and `scripts/check-tla.sh` fails a PASS run whose distinct-state
count or depth falls outside them.

Toolchain: TLC2 2.19 (tla2tools 1.7.4, sha256 verified by the harness),
Temurin OpenJDK 21.0.12 on x86_64 Linux, `-workers auto` on a 4-core host.
The smoke, exhaustive, positive and carry-forward rows are later: they were
measured on OpenJDK 17 with two workers on another x86_64 host, as the
late-commit fence note in the Bands section says.

## Recorded runs

| Config | Spec | Distinct states | Depth | Result | Run |
|---|---|---|---|---|---|
| smoke.cfg | Spec (safety, symmetry-reduced) | 3905496 | 33 | PASS | 20261128T063827Z-b5fdb4e36d81c9258b2457c8926d7613cdd77f81 |
| exhaustive.cfg | FairSpec (safety + QueryTerminates liveness) | 3986424 | 31 | PASS | 20261128T064152Z-b5fdb4e36d81c9258b2457c8926d7613cdd77f81 |
| positive/plan-leaves-late-record-out.cfg | Spec (safety, the late-commit fence at three publishes) | 790769 | 29 | PASS | direct TLC run, 2026-11-28 (see the late-commit fence note below) |
| carryforward.cfg | Spec (safety, three-hour carry-forward) | 23416527 | 37 | PASS | direct TLC run, 2026-11-28 (see the late-commit fence note below) |
| negative/head-names-unwritten-part.cfg | Spec | first counterexample | n/a | HeadNamesOnlyCompleteParts violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/compaction-swaps-record.cfg | Spec | first counterexample | n/a | CompactionPreservesMultiset violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/compaction-loser-overwrites.cfg | Spec | first counterexample | n/a | CompactionRecordImmutable violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/reconcile-on-tick.cfg | Spec | first counterexample | n/a | ReconcileOnlyOnWatermarkAdvance violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/snapshot-changes-mid-attempt.cfg | Spec | first counterexample | n/a | PinnedSnapshotStableWithinAttempt violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/lost-cas-proceeds.cfg | Spec | first counterexample | n/a | NoLiveCommitOmittedByLostCas violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/metrics-dedup-dropped.cfg | Spec | first counterexample | n/a | SignalDedupContract violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/sweep-superseded-no-head-gate.cfg | Spec | first counterexample | n/a | HeadNamedObjectNeverDeleted violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/carryforward-nonvacuity.cfg | Spec | first counterexample | n/a | NoCarryForward violated (probe), exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/query-fails-closed-on-missing-index.cfg | Spec | first counterexample | n/a | MissingIndexDegradesToListing violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/corrupt-head-ignores-delete-gate.cfg | Spec | first counterexample | n/a | CorruptHeadFailsClosedOnDeletePaths violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/part-corruption-ignores-delete-gate.cfg | Spec | first counterexample | n/a | CorruptHeadFailsClosedOnDeletePaths violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/entry-corruption-ignores-delete-gate.cfg | Spec | first counterexample | n/a | CorruptHeadFailsClosedOnDeletePaths violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/fold-names-entry-above-watermark.cfg | Spec | first counterexample | n/a | SnapshotEntriesBelowWatermark violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/fold-includes-tombstoned-entries.cfg | Spec | first counterexample | n/a | TombstonedBucketContributesNothing violated, exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/frontier-reconcile-nonvacuity.cfg | Spec | first counterexample | n/a | NoFrontierReconcile violated (probe), exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/compaction-loser-diverged-nonvacuity.cfg | Spec | first counterexample | n/a | NoCompactionLoserDivergence violated (probe), exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/head-corruption-nonvacuity.cfg | Spec | first counterexample | n/a | NoHeadCorrupted violated (probe), exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/part-unreadable-nonvacuity.cfg | Spec | first counterexample | n/a | NoPartUnreadable violated (probe), exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/entry-undecodable-nonvacuity.cfg | Spec | first counterexample | n/a | NoEntryUndecodable violated (probe), exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/overlap-nonvacuity.cfg | Spec | first counterexample | n/a | NoOverlappingL1Output violated (probe), exit 12 | 20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739 |
| negative/plan-takes-late-record.cfg | Spec | first counterexample | n/a | PlanLeavesLateRecordsOut violated, exit 12 | direct TLC run, 2026-11-28 |
| negative/late-record-left-out-nonvacuity.cfg | Spec | first counterexample | n/a | NoLateRecordLeftOut violated (probe), exit 12 | direct TLC run, 2026-11-28 |
| negative/late-recreate-nonvacuity.cfg | Spec | first counterexample | n/a | NoLateRecreate violated (probe), exit 12 | 2026-12-30 (see the late re-create note below) |
| negative/late-recreate-fence-off-nonvacuity.cfg | Spec | first counterexample | n/a | NoLateRecreate violated (probe), exit 12 | 2026-12-30 (see the late re-create note below) |
| counterexamples/late-recreate-plan-leaves-late-records-out.cfg | Spec (safety, `LateRecreate` on, no lane runs it) | first counterexample | n/a | PlanLeavesLateRecordsOut violated, exit 12: a finding, not a control | direct TLC run, 2026-12-30 (see the late re-create note below) |

The twenty-five `negative/` configs each flip exactly one switch (or, for
`carryforward-nonvacuity.cfg`, `frontier-reconcile-nonvacuity.cfg`,
`compaction-loser-diverged-nonvacuity.cfg`, `head-corruption-nonvacuity.cfg`,
`part-unreadable-nonvacuity.cfg`, `entry-undecodable-nonvacuity.cfg`,
`overlap-nonvacuity.cfg`, `late-record-left-out-nonvacuity.cfg`,
`late-recreate-nonvacuity.cfg`, and
`late-recreate-fence-off-nonvacuity.cfg`, check a
refuted probe) and must exit 12 reporting
exactly the named property; each `.expect` pins that exit code and
property, and the negative lane fails if any config passes or reports a
different property. The late-commit fence note below gives this round's
run ids, which are not one `all` invocation. Before it, the twenty-one
configs of the time were run together with smoke and
exhaustive in one `scripts/check-tla.sh all
-a catalog` invocation, run id `20260904T191103Z-603bb3e163736f80cd14b07574344d946567a739`
(`.cache/tla/last-run.tsv`); the Run column above cites that id uniformly
because `all` truncates `.cache/tla/last-run.tsv` and generates one run id
per invocation, so every config it runs shares that id in the same tsv. An
earlier revision of this table cited two different run ids across these rows
while this paragraph claimed one: `smoke`, `negative`, `traceability`, and
`exhaustive` had been run as four separate `check-tla.sh` invocations, each
minting its own run id, and the rows were hand-merged from more than one such
invocation (issue #1121 finding 2). `carryforward.cfg` is not part of `all`
and keeps the separate run id and figures from when it was last run; see the
note below the bands table.

`counterexamples/late-supersession-shrink.cfg` is a recorded temporal shrink,
not a gate: run under `FairSpec` with `PROPERTY LateSupersessionEventuallyReflected`
it exits 13 (temporal property violated), reproducing the finite-model liveness
limitation documented in `counterexamples/late-supersession-shrink.md`. It is
not run by any harness lane.

## Bands

A run outside these is a regression to investigate, not to widen; see
`bands.tsv`.

- smoke distinct states in [3898000, 3913000], depth in [33, 33].
- exhaustive distinct states in [3978000, 3995000], depth in [31, 31].
- positive/plan-leaves-late-record-out.cfg distinct states in [789000,
  793000], depth in [29, 29].

The paragraphs below record how the bands moved, round by round; the
late-commit fence note at the end of this section gives the current
figures.

The safety model runs to a fixed complete state graph, so its distinct-state
count and depth are deterministic; the band carries a small margin only to
absorb a future toolchain change. This round's `MissingIndexDegradesToListing`
and `SignalDedupContract` fixes (issue #1121 round two) changed `QueryServedView`
and its resolve-time witnesses, which shrank the smoke state graph from the
prior round's 3165708 distinct states to 2910784 (same depth, 32): a query
now dedups the entries it actually serves before recording `dupServed` rather
than carrying a separately-toggled duplicate-count field, collapsing some
previously-distinct `qy` states.

Finding 5 (ADR-0020 retention-frontier reconcile) then grew the smoke graph
again, from 2910784 to 8408098 distinct states (depth unchanged, 32):
`DoFoldStart` and `DoRivalFoldWin` now each existentially choose a frontier
hour from `Hours \cup {-1}`, a three-way branch (no pick, pick hour 0, pick
hour 1) at smoke's two-hour bounds, at every fold-start and rival-fold-win
transition in the graph. This is a real, surfaced cost, not an incidental
shift: a full `SUBSET Hours` frontier choice would have been `2^|Hours|`
branches per fold-start instead of `|Hours| + 1`; the model takes the
single-hour-per-fold abstraction instead (documented beside
`IncrementalFoldEntries` in `CatalogMVCC.tla`) on the argument that each
hour's tombstone filtering is independent of every other hour's, so what a
multi-hour batch reconciles in one fold, a run of single-hour folds
reconciles the same way across several folds -- sound for the safety
invariants this model checks, not a claim about reconcile throughput.

Finding 6 (the `resolve_already_exists` compaction-loser outcome alphabet)
then grew the smoke graph again to 34 million-plus states in progress at the
300-second smoke wall-clock ceiling (`scripts/check-tla.sh` hardcodes this
budget; it is out of `formal/tla/catalog`'s edit scope), before finishing at
all: `lastCompact.outcome` splitting `"converged"` from `"diverged"` is
STORE-derived from `l0[H]` versus `crec[H][g].in`, so it un-collapses many
`l0[H]` subsets that the old boolean `mutated` witness folded into one state,
and that finer state persists in `lastCompact` for the rest of the run
instead of being forgotten. Unlike finding 5's change this added no new
per-transition branching factor (`DoCompactLoser` still has exactly one
successor per firing); the cost is purely from carrying more real
information forward. Rather than widen the smoke band past what the fixed
300-second budget can run to completion, `Records` shrank from `{rA, rB}` to
`{rA}` in `smoke.cfg` (see Smoke constants below): this halves the reachable
`l0[H]` subset space per hour, which is exactly the space
`"converged"`/`"diverged"` classification depends on, and brought the run
back to 1866396 distinct states at depth 31 (one step shallower than before)
in 60 seconds. `CompactionSwapsRecord` is FALSE throughout smoke, so its own
swap mutation (which needs spare capacity in `Records \ inputs`) was never
exercised by smoke's PASS invariants either before or after this change; it
keeps its own non-vacuity proof in `negative/compaction-swaps-record.cfg`
with its own, unaffected bounds.

Issue #1121 round three (finding 1: widening `CorruptHeadFailsClosedOnDeletePaths`
to three fail-closed triggers) then grew the smoke graph again, from 1866396
to 3463504 distinct states, depth 31 to 33: the new one-shot `DoCorruptPart`
and `DoPoisonEntry` actions each add a transition reachable from any state
where a part or entry exists to corrupt, and the widened invariant's extra
`lastDelete` witness fields (`partUnreadable`, `entryUndecodable`) un-collapse
states that the single-trigger version folded together. Round three's finding
2 (dropping `MissingIndexDegradesToListing`'s inert `indexReadableAtResolve`
antecedent, and the matching `qy` field) was re-measured against this new
baseline and confirmed to change nothing: 3463504 distinct states, depth 33,
unchanged, because the removed field never influenced reachability, only the
served/resolved comparison. The band above reflects a fresh measurement of
this round's smoke.cfg run at its current bounds, including all three
rounds' costs. `exhaustive.cfg`'s graph grows by a comparable factor from the
same two new actions; see the Exhaustive band below for the fresh
measurement this round took.

Issue #1121 round four then found that round three's growth, measured
against `exhaustive.cfg`'s larger bounds rather than smoke's, blew the
60-minute per-configuration ceiling (`EXHAUSTIVE_BUDGET=3600` in
`scripts/check-tla.sh`): `13690096` distinct states, depth `33`, `21204`
seconds (353 minutes), against the round-two baseline of `3422524` distinct
states, depth `31`, `1115` seconds -- a 4x growth in states and 19x in wall
clock from finding 1's two new one-shot actions (`DoCorruptPart`,
`DoPoisonEntry`), each reachable from nearly every state once a part or
entry exists to corrupt. It was recorded PASS only because the host running
that measurement lacked `timeout`/`gtimeout` to enforce the ceiling; under
CI's enforcement it would be killed and reported TIMEOUT.

The fix (round four) is a new constant, `EnableDeletePathCorruption`, that
gates `DoCorruptPart` and `DoPoisonEntry` out of `Next` entirely. This is
lever 2 of the three suggested in issue #1121 (gate the new triggers behind
a constant on only in configs checking the invariant against them), chosen
over lever 1 (bound to one occurrence per behaviour) because that bound was
already in place before round four -- both actions were already one-shot
(`partCorruptionUsed`, `entryCorruptionUsed`) and fixed to a single
canonical hour, the same shape as the pre-existing `DoCorruptHead`; the cost
was from being unconditionally enabled at nearly every reachable state, not
from repetition. Lever 3 (shrinking constants) was not needed once lever 2
applied, so no coverage was traded away by narrowing `Hours`, `Records`, or
similar bounds.

`exhaustive.cfg` sets `EnableDeletePathCorruption = FALSE`: it now checks
`CorruptHeadFailsClosedOnDeletePaths` against the HEAD-status trigger only
(`DoCorruptHead`, which stays ungated and unconditional in every
configuration). `smoke.cfg` sets `EnableDeletePathCorruption = TRUE` and is
the configuration that still checks the invariant against all three
triggers together (HEAD-status, covering-part, entry-identity);
`carryforward.cfg` sets it `FALSE`, matching exhaustive.

With the gate off, `exhaustive.cfg` reverts to exactly the round-two graph:
`3422524` distinct states, depth `31`, `PASS` in 362 seconds (well inside
the 3600-second ceiling), run id
`20260904T084623Z-fe770728243fd8e009a9c765ac56521babffadb7`. Band recorded
above and in `bands.tsv`: `[3415000, 3430000]` distinct states, depth
`[31, 31]`, mirroring smoke's existing margin proportion. The round-three
band (`[13680000, 13700000]` distinct states, depth `[33, 33]`) is retired:
it described a graph exhaustive.cfg no longer generates.

Gating the two triggers out of `Next` does not by itself prove they remain
reachable wherever a config still enables them. Three new non-vacuity
probes cover that: `HeadCorruptedExercised`/`NoHeadCorrupted`,
`PartUnreadableExercised`/`NoPartUnreadable`, and
`EntryUndecodableExercised`/`NoEntryUndecodable`, each checked as the sole
`INVARIANT` in its own `negative/*-nonvacuity.cfg` (see Non-vacuity below).
All three ran VIOLATED (exit 12) as expected, proving each fail-closed
trigger is independently reachable, not dead code behind the new gate.

`carryforward.cfg` gets no band row: it is a targeted three-hour carry-forward
pass, not the banded gate config, and its full graph (4,481,272 distinct
states, depth 37, recorded here from the prior round) was not re-run this
round; it is not one of this task's required gates. The negative configs are
NOT deterministic: they stop at the first counterexample TLC finds, and under
multiple workers which state that is varies between runs, so a negative gets no
band. Each negative is pinned instead by its `.expect` file.

Issue #1121 round five (finding 1: `DedupSurvivors`, replacing the
independent-per-identity `Dedup` selection) added `DedupPreservesCoverage`
as a permanent `INVARIANT` in `smoke.cfg` and `exhaustive.cfg`. Neither
config's bounds reach the two-shared-source conflict the fix addresses, so
both reproduce their round-four baselines exactly: smoke at 3463504
distinct states, depth 33; exhaustive at 3422524 distinct states, depth 31
in 790 seconds, well inside the 3600-second ceiling. Neither band above
changed.

Issue #1121 round six (finding 7: whole-entry dedup could serve one record
identity twice when it appeared in two overlapping L1 outputs) replaced
`Dedup`'s whole-entry survivor selection with a contribution-level one:
`Dedup` now returns a subset of `AllEntries \X Records`
(`ContribSurvivors`), so the pass can drop one `(entry, identity)`
contribution without dropping the entry that carries other identities. This
changed `TypeOK`'s type for `qy.pinned`, `qy.pinnedAtAttempt`, and
`qy.resolvedView` from `SUBSET AllEntries` to `SUBSET (AllEntries \X
Records)`, and `DoQueryRun`'s deletion check now reads `c[1]` off each
contribution rather than the entry directly. Both `smoke.cfg` (one record)
and `exhaustive.cfg` (two records, `MaxOps = 2`) reproduce their round-five
baselines exactly: smoke at 3463504 distinct states, depth 33, 109 seconds;
exhaustive at 3422524 distinct states, depth 31, 510 seconds, well inside
the 3600-second ceiling. The richer per-identity representation adds no new
distinguishable states at either config's bounds: a given pinned entry set
still resolves to exactly one contribution set under `Serves`, so it carries
more information forward without adding branching, the same shape finding 6
described for `lastCompact.outcome`. Neither band above changed. See
`overlap.cfg` (Overlap constants below) and `counterexamples/overlap-nonvacuity.md`
for the config that does reach the fixed case.

The ADR-4561 late-commit fence (issue #4561) added the `late` variable, a
`leftOut` witness on each compaction record, the `PlanInputs` exclusion in
`DoCompact`, the invariant `PlanLeavesLateRecordsOut` and its switch
`PlanTakesLateRecord`. Every figure below is TLC 1.7.4 on Java 17, two
workers, on the gcp2 build host. Smoke grew from 3463504 to 3905496
distinct states, depth 33 unchanged, in 132 seconds (run
`20261128T063827Z-b5fdb4e36d81c9258b2457c8926d7613cdd77f81`). Exhaustive
grew from 3422524 to 3986424, depth 31 unchanged, in 1513 seconds, inside
the 3600-second ceiling (run
`20261128T064152Z-b5fdb4e36d81c9258b2457c8926d7613cdd77f81`). Both grow
only because a commit landing at the maintenance-seal tick now carries the
late flag, which splits states that were one before. Neither config reaches
a compaction beside a late record: smoke has one record, and exhaustive
spends its two publishes on two commits, or on one commit and its
compaction. So `positive/plan-leaves-late-record-out.cfg` checks every
safety invariant at three publishes over one hour: 2361719 states
generated, 790769 distinct, depth 29, 20 seconds. At two hours the same
config took 643 seconds for 16168394 distinct states, past the positive
lane's 300-second budget; the fence acts on each hour alone, so one hour
loses nothing it checks. `negative/late-record-left-out-nonvacuity.cfg`
shows the fence leaves a late record out at those bounds, and
`negative/plan-takes-late-record.cfg` violates `PlanLeavesLateRecordsOut`
there (see `counterexamples/`). Each negative passed in the run that
checked all twenty-three: `scripts/check-tla.sh negative -a catalog`,
before `Hours` in the three late-fence configs went from `{0, 1}` to
`{0}`, and the two late-fence configs again by hand at `{0}`.

`carryforward.cfg` was re-run by hand at the same commit: 127377684 states
generated, 23416527 distinct, depth 37, PASS, 1337 seconds. Its
`FoldSealDelay = 0` makes the maintenance and fold seals one tick, so no
commit there can be late, and the fence changes nothing in its graph. The
growth from the 4481272 distinct states recorded above comes from rounds
that changed the model since that figure was taken without re-running it.

## Invariant derivation audit

Every invariant observes the modelled STORE (objects present, their content, the
HEAD register, an L0 commit or L1 compaction record) or an effect WITNESS that
records what an action actually did, never a compliance flag the model set for
itself. The derivation comment beside each invariant in `CatalogMVCC.tla` is the
authority; the table restates it.

| Invariant | Reads |
|---|---|
| TypeOK | structural: all state variables against their declared domains |
| HeadNamesOnlyCompleteParts | STORE: the HEAD register and the set of present snapshot parts |
| CompactionPreservesMultiset | STORE: the L1 compaction-record plane (`crec`) |
| CompactionRecordImmutable | WITNESS: `lastCompact.outcome` (`"converged"`, `"diverged"`, or `"overwrite"`), set from comparing the loser's recomputed input set to the winner's stored one; only `"overwrite"` changes the stored record |
| ReconcileOnlyOnWatermarkAdvance | WITNESS: `lastHead` wm delta and `entriesChanged` of the last HEAD write |
| SnapshotEntriesBelowWatermark | STORE: the HEAD register |
| PinnedSnapshotStableWithinAttempt | WITNESS: `qy.pinnedAtAttempt` (resolve-time view) versus `qy.pinned` (served now) |
| NoLiveCommitOmittedByLostCas | STORE/WITNESS: HEAD register, the L0 plane, and `maxValidWm` (highest watermark ever on a valid HEAD) |
| MissingIndexDegradesToListing | WITNESS: `qy.pinnedAtAttempt` (what was served at resolve time) versus `qy.resolvedView` (what the store listing said should be served, computed without the `QueryFailsClosedOnMissingIndex` switch); pinned at attempt rather than `qy.pinned` so a later `DoQueryTamper` mutation of `qy.pinned` cannot mask what the resolve itself served |
| CorruptHeadFailsClosedOnDeletePaths | WITNESS: `lastDelete.headStatus`, the HEAD status at the last real object removal |
| HeadNamedObjectNeverDeleted | STORE: the HEAD register, the L0 plane, and the L1 compaction-record plane |
| TombstonedBucketContributesNothing | WITNESS: `lastHead.entries`, `lastHead.tombAtWrite`, `lastHead.reconcileLo`, and `lastHead.frontierReconciled` of the last fold |
| SignalDedupContract | WITNESS: `qy.dupServed`, recomputed (`RawDupIdentities`) on the entry set the query actually served after `Dedup` ran on it, not on the switch that gates `Dedup` |
| DedupPreservesCoverage | STORE: recomputes `Sources` and `Dedup` fresh against `FallbackView` at every reachable state, rather than reading any witness the model set for itself |
| PlanLeavesLateRecordsOut | STORE: the L1 compaction-record plane (`crec[H][g].in`) and the commit records' stamps (`late`), which `DoCommit` sets from the clock whatever `PlanTakesLateRecord` says |

## Non-vacuity: behaviour mutant per invariant

Each named safety invariant is shown load-bearing by a behaviour mutant. All
thirteen have a dedicated switch and a negative-control config that flips it and
drives TLC to exit 12 on that invariant (the recorded lines are in the run
table above). `CorruptHeadFailsClosedOnDeletePaths` has three: one per
fail-closed trigger (unreadable HEAD, unreadable part, undecodable entry) on
the shared delete-gate guard.

| Invariant | Mutant | TLC evidence |
|---|---|---|
| HeadNamesOnlyCompleteParts | switch `HeadNamesUnwrittenPart` | negative/head-names-unwritten-part.cfg, exit 12 |
| CompactionPreservesMultiset | switch `CompactionSwapsRecord` | negative/compaction-swaps-record.cfg, exit 12 |
| CompactionRecordImmutable | switch `CompactionLoserOverwrites` | negative/compaction-loser-overwrites.cfg, exit 12 |
| ReconcileOnlyOnWatermarkAdvance | switch `ReconcileOnTick` | negative/reconcile-on-tick.cfg, exit 12 |
| PinnedSnapshotStableWithinAttempt | switch `SnapshotChangesMidAttempt` | negative/snapshot-changes-mid-attempt.cfg, exit 12 |
| NoLiveCommitOmittedByLostCas | switch `LostCasProceedsOnStaleRead` | negative/lost-cas-proceeds.cfg, exit 12 |
| SignalDedupContract | switch `DropMetricsDedup` | negative/metrics-dedup-dropped.cfg, exit 12 |
| HeadNamedObjectNeverDeleted | switch `SweepSupersededNoHeadGate` | negative/sweep-superseded-no-head-gate.cfg, exit 12 |
| MissingIndexDegradesToListing | switch `QueryFailsClosedOnMissingIndex` | negative/query-fails-closed-on-missing-index.cfg, exit 12 |
| CorruptHeadFailsClosedOnDeletePaths | switch `DeletePathIgnoresUnreadableHead` | negative/corrupt-head-ignores-delete-gate.cfg, exit 12 |
| CorruptHeadFailsClosedOnDeletePaths | switch `DeletePathIgnoresUnreadablePart` | negative/part-corruption-ignores-delete-gate.cfg, exit 12 |
| CorruptHeadFailsClosedOnDeletePaths | switch `DeletePathIgnoresUndecodableEntry` | negative/entry-corruption-ignores-delete-gate.cfg, exit 12 |
| SnapshotEntriesBelowWatermark | switch `FoldNamesEntryAboveWatermark` | negative/fold-names-entry-above-watermark.cfg, exit 12 |
| TombstonedBucketContributesNothing | switch `FoldIncludesTombstonedEntries` | negative/fold-includes-tombstoned-entries.cfg, exit 12 |
| PlanLeavesLateRecordsOut | switch `PlanTakesLateRecord` | negative/plan-takes-late-record.cfg, exit 12 |

`DedupPreservesCoverage` (finding 1, issue #1121 round five) is proven
non-vacuous by a different route than the switch-and-negative-control
pattern above, and has no row in the mutant table or a `negative/*.cfg`
counterpart: it is STORE-derived (recomputes `Dedup` fresh against
`FallbackView` at every reachable state), and the bug it catches is a
defect in `Dedup` itself, not a behaviour a switch can re-enable. It is
shown load-bearing instead by a historical before/after demonstration:
violated against the pre-fix `Dedup` (827 states generated, 463 distinct,
depth 6, exit 12), and holding against the fixed `Dedup` by simulation,
since exhaustive re-exploration at the probe's bounds turned out to be
intractable (both the buggy and fixed `Dedup` generate tens of millions of
states there; TLC's small pre-fix count is a first-violation halt, not the
size of the reachable graph). See
`counterexamples/dedup-starvation-fixed.md` for the full trace and
methodology.

The bounded incremental fold's carry-forward branch is shown non-vacuous
separately by `negative/carryforward-nonvacuity.cfg`, which checks the refuted
probe `NoCarryForward` and exits 12: a watermark-advancing fold is reachable at
those bounds and carries a below-floor hour forward, so the paired
`carryforward.cfg` safety pass is not vacuous.

`TombstonedBucketContributesNothing`'s `frontierReconciled` disjunct (added
for finding 5, ADR-0020) is shown non-vacuous the same way, by
`negative/frontier-reconcile-nonvacuity.cfg`, which checks the refuted probe
`NoFrontierReconcile` and exits 12: a second, watermark-advancing fold
reachable at those bounds picks an already-tombstoned, below-floor hour into
its frontier set, so the frontier-filtering branch of `FrontierAdmits` is
exercised and not dead code. See
`counterexamples/frontier-reconcile-nonvacuity.md` for the recorded trace.

`lastCompact.outcome` (finding 6) now carries the real `resolve_already_exists`
alphabet as far as this model's store state supports: `"converged"` (the
loser's recomputed input set matches the winner's, STORE-derived by comparing
`l0[H]` against `crec[H][g].in`) and `"diverged"` (it does not, the real
`InputSetHashDivergence` path) both leave the record untouched; only
`"overwrite"`, gated by the `CompactionLoserOverwrites` switch, mutates it,
and `negative/compaction-loser-overwrites.cfg` continues to show
`CompactionRecordImmutable` non-vacuous against that switch (unchanged by this
widening: the mutant still flips `"overwrite"` regardless of which of the two
real outcomes would otherwise have applied). The `"diverged"` branch itself is
shown non-vacuous by `negative/compaction-loser-diverged-nonvacuity.cfg`,
which checks the refuted probe `NoCompactionLoserDivergence` and exits 12: at
two-record bounds, a second commit lands in `l0[H]` after the winner already
published, so the loser's retry reads a diverged input set (state 6, depth 6,
1063 states generated, 595 distinct states found). See
`counterexamples/compaction-loser-diverged-nonvacuity.md` for the recorded
trace. One real outcome is intentionally NOT modeled: `ConvergedWinnerPartMissing`,
the fail-closed case where the input sets converge but a referenced L1 part is
missing and unrepairable. This model has no per-part presence in the object
store (`crec` is an abstract record with no tracked part objects), so there is
no store state to ground a third fail-closed branch honestly; adding one would
be a compliance flag standard (a) forbids, not a real gap-closing fix. This is
a disclosed modeling limitation, not a silently dropped finding.

Issue #1121 round four gated `DoCorruptPart` and `DoPoisonEntry` behind
`EnableDeletePathCorruption` to fit exhaustive.cfg's 60-minute ceiling (see
Bands above), which sets that constant `FALSE`. Each of
`CorruptHeadFailsClosedOnDeletePaths`'s three fail-closed triggers is shown
independently reachable, wherever the config that enables it, by its own
non-vacuity probe: `negative/head-corruption-nonvacuity.cfg` checks the
refuted probe `NoHeadCorrupted` (`EnableDeletePathCorruption = FALSE`, since
`DoCorruptHead` stays ungated in every config); `negative/part-unreadable-nonvacuity.cfg`
checks `NoPartUnreadable` and `negative/entry-undecodable-nonvacuity.cfg`
checks `NoEntryUndecodable` (both `EnableDeletePathCorruption = TRUE`, since
`DoCorruptPart`/`DoPoisonEntry` cannot fire otherwise). All three exit 12 as
expected: `NoHeadCorrupted` at depth 2 (12174 states generated, 6488
distinct), `NoPartUnreadable` in one step from Init (42 states, 37 distinct),
`NoEntryUndecodable` in one step from Init (51 states, 46 distinct). This
proves the gate removes only branching, not the underlying behaviour: the
same triggers `negative/corrupt-head-ignores-delete-gate.cfg`,
`negative/part-corruption-ignores-delete-gate.cfg`, and
`negative/entry-corruption-ignores-delete-gate.cfg` mutate against remain
reachable everywhere the invariant is checked, including in exhaustive.cfg's
own HEAD-status-only coverage.

The overlapping-L1-output case (finding 7, issue #1121 round six) is shown
non-vacuous the same way, by `negative/overlap-nonvacuity.cfg`, which checks
the refuted probe `NoOverlappingL1Output` and exits 12: at three-record,
two-hour bounds the same record identity is committed into two different
hours and separately compacted in each, so two published L1 outputs whose
`out` sets overlap are reachable, not a case the model's per-hour commit
check happens to rule out. `SignalDedupContract` is then shown to fail
against the pre-fix whole-entry `Dedup` at those same bounds (94884 states
generated, 45619 distinct states found, depth 10, exit 12) and to hold
against the fixed contribution-level `Dedup` by random simulation, since
exhaustive re-exploration at the probe's bounds turned out to be intractable
the same way `dedup-starvation-fixed.md` records for `DedupPreservesCoverage`
(23,990,591 states generated in about five minutes and still climbing): 3000
traces to depth 14, 42046 states checked, no violation, exit 0. See
`counterexamples/overlap-nonvacuity.md` for the full trace and methodology.

## Fairness

`FairSpec` adds only per-action weak fairness: `WF_vars(DoTick)`,
`WF_vars(FoldProgress)`, and `WF_vars(QueryProgress)`. There is no `WF` or `SF`
over the whole `Next`, and no safety invariant depends on fairness; fairness is
present only so `QueryTerminates` can hold under the bounded clock.

## Smoke constants

`Keys = {hk}`, `Content = {hd, nc}` (`NoContent = nc`), `Clients = {f1}`,
`Hours = {0, 1}`, `Records = {rA}`, `CompIds = {g1}`, `MaxClock = 3`,
`MaxOps = 2`, `FoldSealDelay = 1`, `MaintSealDelay = 0`, `ProtectionHorizon = 1`,
`RetentionHorizon = 2`, `LagBound = 1`, `DedupBySignal = TRUE`, all fifteen
mutation switches FALSE, `EnableDeletePathCorruption = TRUE`,
`SYMMETRY Symmetry`. `Records` shrank from `{rA, rB}` to `{rA}` this round
(finding 6, see Bands above) to keep the smoke run inside the fixed
300-second wall-clock budget. `EnableDeletePathCorruption = TRUE` (issue
#1121 round four) makes smoke.cfg the configuration that checks
`CorruptHeadFailsClosedOnDeletePaths` against all three fail-closed triggers
together; see Bands above.

## Exhaustive constants

`Keys = {hk}`, `Content = {hd, nc}` (`NoContent = nc`), `Clients = {f1}`,
`Hours = {0, 1}`, `Records = {rA, rB}`, `CompIds = {g1, g2}`, `MaxClock = 3`,
`MaxOps = 2`, `FoldSealDelay = 1`, `MaintSealDelay = 0`, `ProtectionHorizon = 1`,
`RetentionHorizon = 2`, `LagBound = 1`, `DedupBySignal = TRUE`, all fifteen
mutation switches FALSE, `EnableDeletePathCorruption = FALSE`, `FairSpec`
(no symmetry, so liveness is checked soundly). Two records and a second
compaction identity keep the multiset and dedup conflicts non-vacuous. The
version-matched HEAD CAS is exercised without a second modeled folder because
`DoRivalFoldWin` advances HEAD and bumps its object version under an
in-flight fold, so that fold reaches its CAS with a stale base version and
takes the losing branch. `EnableDeletePathCorruption = FALSE` (issue #1121
round four) drops `DoCorruptPart`/`DoPoisonEntry` from this config's `Next`
to fit the 60-minute ceiling; exhaustive.cfg now checks
`CorruptHeadFailsClosedOnDeletePaths` against the HEAD-status trigger only.
See Bands above.

## Carry-forward constants

`Keys = {hk}`, `Content = {hd, nc}` (`NoContent = nc`), `Clients = {f1}`,
`Hours = {0, 1, 2}`, `Records = {rA}`, `CompIds = {g1}`, `MaxClock = 3`,
`MaxOps = 2`, `FoldSealDelay = 0`, `MaintSealDelay = 0`, `ProtectionHorizon = 1`,
`RetentionHorizon = 2`, `LagBound = 2`, `DedupBySignal = TRUE`, all fifteen
mutation switches FALSE, `EnableDeletePathCorruption = FALSE`,
`SYMMETRY Symmetry`. Three hours let a valid HEAD fold
at successive watermarks; both seal delays are zero so all three hours seal
within `MaxClock = 3`. The compact-strictly-before-fold gap (`FoldSealDelay = 1`)
is orthogonal to carry-forward and is covered by the smoke and exhaustive
configs. Under this config the full safety invariant set holds while the
incremental fold carries a below-floor hour forward verbatim.

## Overlap constants

`Keys = {hk}`, `Content = {hd, nc}` (`NoContent = nc`), `Clients = {f1}`,
`Hours = {0, 1}`, `Records = {rA, rB, rC}`, `CompIds = {g1}`, `MaxClock = 3`,
`MaxOps = 6`, `FoldSealDelay = 1`, `MaintSealDelay = 0`, `ProtectionHorizon = 1`,
`RetentionHorizon = 2`, `LagBound = 1`, `DedupBySignal = TRUE`, all fifteen
mutation switches FALSE, `EnableDeletePathCorruption = FALSE`,
`SYMMETRY Symmetry`. A third record and a wider `MaxOps` than smoke or
exhaustive let the same record identity be committed into two different
hours (`DoCommit` only checks the current hour's L0 set) and separately
compacted in each, producing two published L1 outputs whose `out` sets
overlap (finding 7). This is the case `smoke.cfg` (one record) and
`exhaustive.cfg` (two records, `MaxOps = 2`) cannot reach. `overlap.cfg`
gets no band row, the same as `carryforward.cfg`: it is a targeted safety
pass, not the banded gate config, and the fixed model's full graph at these
bounds did not finish exploring within five minutes (see Bands above and
`counterexamples/overlap-nonvacuity.md`). Paired non-vacuity probe:
`negative/overlap-nonvacuity.cfg`, same bounds, checks `NoOverlappingL1Output`.

## Late-commit fence constants

`positive/plan-leaves-late-record-out.cfg`: `Keys = {hk}`,
`Content = {hd, nc}` (`NoContent = nc`), `Clients = {f1}`, `Hours = {0}`,
`Records = {rA, rB}`, `CompIds = {g1}`, `MaxClock = 3`, `MaxOps = 3`,
`FoldSealDelay = 1`, `MaintSealDelay = 0`, `ProtectionHorizon = 1`,
`RetentionHorizon = 2`, `LagBound = 1`, `DedupBySignal = TRUE`, every
mutation switch FALSE, `EnableDeletePathCorruption = FALSE`,
`SYMMETRY Symmetry`, every safety invariant. Three publishes let one commit
land on time, a second land late, and a compaction plan the hour.
`FoldSealDelay = 1` leaves the one tick, between the maintenance seal and
the fold seal, in which a commit lands late. Paired non-vacuity probe:
`negative/late-record-left-out-nonvacuity.cfg`, same bounds, checks
`NoLateRecordLeftOut`. `negative/plan-takes-late-record.cfg` uses the same
bounds with `PlanTakesLateRecord = TRUE`.

## Late re-create (issue #5567 task 13, issue #5695)

The late re-create note. `DoLateRecreate` and its switch `LateRecreate` were
added with the witness `relanded` and the probe pair `LateRecreateExercised`
and `NoLateRecreate`. Result: a finding. With the action on, the fence on and
the invariant list of `positive/plan-leaves-late-record-out.cfg`, TLC reports
`PlanLeavesLateRecordsOut` violated at depth 7; the trace and its reading
are in `counterexamples/late-recreate-plan-leaves-late-records-out.md`. The
config that shows it is kept beside that note and no lane runs it, so no
`bands.tsv` row was added and the positive lane still holds one config.

Every figure below is TLC 1.7.4 on OpenJDK 25.0.1, `-workers 2`, `-Xmx2g`,
on an arm64 macOS host (Apple M5 Pro), 2026-12-30, on the tree of the commit
that adds this section, which is built on main at `2aea97dd7`. The host was
shared with other work, so the seconds are not a benchmark.

| Config | States generated | Distinct | Depth | Seconds | Result |
|---|---|---|---|---|---|
| smoke.cfg, before any edit (main at `2aea97dd7`) | 18872791 | 3905496 | 33 | 257 | PASS |
| smoke.cfg, `ci -a catalog` | 18872791 | 3905496 | 33 | 184 | PASS, inside its band |
| positive/plan-leaves-late-record-out.cfg, `ci -a catalog` | 2361719 | 790769 | 29 | 21 | PASS, inside its band |
| exhaustive.cfg, `exhaustive -a catalog` | 15547464 | 3986424 | 31 | 1548 | PASS, inside its band |
| negative/late-recreate-nonvacuity.cfg, direct | 1215 | 812 | 7 | 1 | NoLateRecreate violated, exit 12 |
| negative/late-recreate-fence-off-nonvacuity.cfg, direct | 1431 | 974 | 8 | 1 | NoLateRecreate violated, exit 12 |
| counterexamples/late-recreate-plan-leaves-late-records-out.cfg, direct | 1160 | 775 | 7 | 1 | PlanLeavesLateRecordsOut violated, exit 12 |
| the same config less `INVARIANT PlanLeavesLateRecordsOut`, direct, not checked in | 9366997 | 2457777 | 32 | 84 | PASS, fourteen invariants |

The counts of a run that stops at its first violation differ from run to
run with two workers: in the `ci -a catalog` run the two probes printed
1270 and 844, and 1433 and 973. That run reported all twenty-five negative
configs violated as expected and the traceability lane resolving 27 rows.

With `LateRecreate = FALSE` the action is disabled and `relanded` never
changes, so smoke, exhaustive and the positive config print the distinct
counts and depths they printed before the change (smoke on the untouched
tree in the first row; exhaustive and the positive config against the
3986424 at depth 31 and the 790769 at depth 29 recorded above). No band
moved.

Bounds of the finding's config: those of
`positive/plan-leaves-late-record-out.cfg`, unchanged (`Hours = {0}`,
`Records = {rA, rB}`, `CompIds = {g1}`, `MaxClock = 3`, `MaxOps = 3`,
`FoldSealDelay = 1`, `MaintSealDelay = 0`, `ProtectionHorizon = 1`). They
already reach the action: a commit at clock 0, the compaction at clock 1,
the sweep and the late create at clock 2. `DoLateRecreate` is not charged to
`MaxOps`. `relanded` only grows and `l0` is bounded, so the graph is finite
without the charge, and the run with the one invariant removed finished in
84 seconds. Uncharged, a record can be swept and land again any number of
times, and these bounds reach a second landing: after the first one the
sweep's guards hold again (the compaction record names the record, its
horizon has passed, no HEAD names it), and the create after that sweep
returns to the state the first landing left, since `relanded` is a set. No
probe asserts the second landing on its own.

What the runs show. At these bounds a commit record that lands again after
the sweep puts the store in a state where a used compaction record names a
record stamped late, which `PlanLeavesLateRecordsOut` forbids, and the
other fourteen invariants of the config hold over the whole graph with the
action on. What they do not show: anything past one hour, two record
identities, one compaction identity and a clock of 3; a second compaction of
the hour, which needs a second compaction identity; or either half-state of
an L0 entry, which stands for a commit record and its data object together.
A data object that lands again without its commit record is one. A commit
record that lands again without its data object is the other, and it is the
state the code reaches after this trace, since the late create is the
commit record PUT alone and the sweep has deleted the data object. So the
fourteen invariants hold of a model in which the data object comes back
with the record; a query that pinned the L0 entry before the compaction
completes in the model (`ObjectDeleted` is false again) and would find the
object gone in the code. A bounded model check is not a proof, and nothing
here shows the code safe against a late create.

The probes were shown to tell wrong models of the action apart, one edit at
a time, each through `scripts/check-tla.sh negative -a catalog`:

| Wrong model | Probe that failed its expectation | Harness line |
|---|---|---|
| guard `r \in l0[H]` in place of `r \notin l0[H]` | both | `catalog negative late-recreate-nonvacuity: expected exit=12 violating NoLateRecreate, got exit=0` (and the same line for the fence-off probe) |
| guard `~PlanTakesLateRecord` added | fence-off only | `catalog negative late-recreate-fence-off-nonvacuity: expected exit=12 violating NoLateRecreate, got exit=0` |
| guard `~FoldSealed(H)` added | both | the two lines of the first row |

In the third row both fail because the sweep cannot run before the fold
seal: `ASSUME ProtectionHorizon >= FoldSealDelay` puts it at or after that
tick. A config left without `LateRecreate` does not start: TLC prints
`Error: The constant parameter LateRecreate is not assigned a value by the
configuration file.` and exits 151.
