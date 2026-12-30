# late-recreate-plan-leaves-late-records-out

A finding, not a negative control. No switch is broken here.
`late-recreate-plan-leaves-late-records-out.cfg` (beside this note, run by no
harness lane) is `positive/plan-leaves-late-record-out.cfg` with
`LateRecreate = TRUE`: the late-commit fence is on
(`PlanTakesLateRecord = FALSE`), every mutation switch is FALSE, and the
invariant list is that config's. The one new behaviour is `DoLateRecreate`:
the store applies, after the superseded-input sweep, a commit record create
that the writer sent before (issue #5567, task 13; issue #5695).

Violated invariant: `PlanLeavesLateRecordsOut` (safety, TLC exit 12).

## Trace (from the recorded run)

1. State 2: `DoCommit` lands `rA` in hour 0 at clock 0, on time:
   `late[0] = {}`.
2. State 3: `DoTick` advances the clock to 1, hour 0's maintenance seal.
3. State 4: `DoCompact` plans hour 0 from `PlanInputs(0) = {rA}` and
   publishes `crec[0][g1].in = {rA}` at clock 1. The record names no late
   commit record, and the invariant holds.
4. State 5: `DoTick` advances the clock to 2, hour 0's fold seal and the
   compaction record's protection horizon.
5. State 6: `DoSweepSuperseded` deletes `rA`: no HEAD exists to name it
   (`head.status = "absent"`), so `l0[0] = {}`.
6. State 7: `DoLateRecreate` lands `rA` again. The hour is
   maintenance-sealed, so the store's stamp is late: `l0[0] = {rA}`,
   `late[0] = {rA}`, `relanded[0] = {rA}`.

At State 7 `crec[0][g1].in \cap late[0] = {rA}`, so
`PlanLeavesLateRecordsOut` is false: a published compaction record names a
commit record its hour now holds as late.

Recorded run (`-workers 2`, `-Xmx2g`): 1160 states generated, 775 distinct
states found, depth 7 of search, exit 12. TLC stops at the first violation,
so the two counts differ from run to run (an earlier run printed 1188 and
793); the trace has no shorter form, since each of the six steps enables
the next.

## The Rust behind each step

| Step | Rust |
|---|---|
| `DoCommit` | `crates/ravel-commit/src/publish.rs::publish_deferring_evidence` PUTs the commit record `CreateIfAbsent` |
| `DoTick` | the clock; nothing in the code bounds it |
| `DoCompact` | `crates/ravel-maintain/src/publish.rs::publish_record_with_conservation`, over the plan `crates/ravel-maintain/src/read.rs::BucketListing::planning_commit_keys` gives |
| `DoSweepSuperseded` | `crates/ravel-maintain/src/sweep.rs::sweep_superseded_impl` deletes a compaction record's L0 inputs past the protection horizon when the HEAD gate clears |
| `DoLateRecreate` | the store applies a second send of the same create. The loop in `crates/ravel-commit/src/publish.rs::put_commit_record` calls `store.put` again after a retryable error (the arm guarded by `is_retryable`), so one flush can send the create twice: the writer stops waiting for the first send (a timeout or a 5xx answer) while the store still holds it, and the next send lands on time, which is step 1. The first send lands here. The key is absent after the sweep, so its `CreateIfAbsent` precondition holds |

The late stamp of step 6 is the store's `last_modified` on the new object,
which `crates/ravel-maintain/src/read.rs::is_late_stamp` compares with the
bucket's cutoff. Each step is one the code can take. The step the code
cannot rule out is the last: docs/adrs/4561-late-commit-fence.md says
nothing bounds when the store applies a PUT already sent.

## What the violation is, and what it is not

The compaction did not plan a late record. `rA` was on time when the plan
took it, and the publish-side check
(`crates/ravel-maintain/src/late_commit.rs::assert_names_no_late_record`)
judges a record against the listing it was planned from, so this trace does
not show that check failing. The invariant in the model is a state invariant
over the store: at every state, no used compaction record names a commit
record the hour holds with a late stamp. The late create breaks that later,
by stamping again a record a compaction already took.

So the fence's rule "a record is either planned or late, never both" does
not hold of the store once a swept commit record can land again. What reads
the store by stamp sees a late record that is also a superseded input:

- `crates/ravel-maintain/src/sweep.rs::late_commit_buckets` classifies every
  commit record of the keyspace by its stamp, so it counts the record that
  landed again as late. This is from reading the function; a search of the
  ravel-maintain tests found none where a record becomes late after a
  compaction took it.
- In the model the sweep takes the record again: `DoSweepSuperseded` is
  enabled at State 7, because the compaction record still names `rA`, its
  protection horizon has passed and no HEAD names `rA`. `DoLateRecreate` is
  then enabled again and returns to State 7, since `relanded` is a set. So
  these bounds reach a second landing, as a cycle that adds no state after
  the first pass. The variant run below explores it.

## The same run without the one invariant

Run once with `INVARIANT PlanLeavesLateRecordsOut` removed and nothing else
changed (the variant is not checked in): TLC explores the whole graph and
finds no violation of the other fourteen. 9366997 states generated, 2457777
distinct, depth 32, 84 seconds, `-workers 2`, `-Xmx2g`.

So at these bounds no reader-facing invariant breaks. The reason is in the
model's views: a record that landed again is still in
`SupersededInputs(H)`, so `FoldEntriesFor`, `ListingView` and the HEAD a
fold writes all leave it out, and a query serves its rows from the L1 entry
alone.

## Every reader and writer of `l0`, with the record back

- `DoCommit`: cannot add it. While the record is present the guard
  `r \notin l0[H]` refuses, and after a second sweep the hour is fold-sealed
  (`ASSUME ProtectionHorizon >= FoldSealDelay`).
- `DoCompact` and `PlanInputs`: with the fence on the record is late and is
  left out. With the fence off a second plan would take it; these bounds
  have one compaction identity (`CompIds = {g1}`), already used, so no run
  here reaches a second plan.
- `DoCompactLoser`: enabled again, since `l0[H]` is no longer empty. It
  recomputes over `l0[H]`, converges or diverges, and never changes the
  record.
- `DoSweepSuperseded`: takes the record again once HEAD does not name it.
- `SupersededInputs`, `FoldEntriesFor`: the record is a superseded input, so
  no fold names it.
- `DoTombstone`: does not read `l0`. The late create has no tombstone guard,
  so it can land in a tombstoned hour; every view leaves a tombstoned hour
  out.
- `ListingView`, `QueryServedView`: leave it out, as a superseded input.

## Every invariant of the config

- `TypeOK`: `relanded` is typed; holds.
- `HeadNamesOnlyCompleteParts`, `SnapshotEntriesBelowWatermark`: read HEAD
  and the parts, which the action does not write.
- `CompactionPreservesMultiset`: reads `crec`, which the action does not
  write.
- `CompactionRecordImmutable`: the loser can run again but never overwrites.
- `ReconcileOnlyOnWatermarkAdvance`, `TombstonedBucketContributesNothing`:
  read what a fold wrote, and a fold leaves the record out.
- `PinnedSnapshotStableWithinAttempt`, `MissingIndexDegradesToListing`:
  read the query's witnesses, set at a resolve.
- `NoLiveCommitOmittedByLostCas`: skips superseded inputs.
- `CorruptHeadFailsClosedOnDeletePaths`: the second sweep runs under the
  same three guards.
- `SignalDedupContract`, `DedupPreservesCoverage`: the views do not gain the
  L0 entry, so no identity gains a source.
- `HeadNamedObjectNeverDeleted`: the action only makes an object present.
- `PlanLeavesLateRecordsOut`: violated, as above.

## Limits

This is a bounded model check of an abstraction: one hour, two record
identities, one compaction identity, a clock to 3. An L0 entry stands for a
commit record and its data object together, so a data object that lands
again with no commit record is not modelled. The run does not show the code
safe against a late create, and it does not show the state above to be
harmful in the code; it shows the state is reachable and that the model's
other invariants hold in it at these bounds.
