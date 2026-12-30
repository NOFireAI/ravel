# late-recreate-nonvacuity

Non-vacuity probe, not a mutation. `negative/late-recreate-nonvacuity.cfg`
checks `NoLateRecreate` (no late create ever puts back an identity the sweep
deleted) with `LateRecreate = TRUE` and the late-commit fence on
(`PlanTakesLateRecord = FALSE`), at the bounds of
`counterexamples/late-recreate-plan-leaves-late-records-out.cfg`. The probe
MUST be violated: it proves `DoLateRecreate` fires on a swept identity at
those bounds, so the finding recorded in
`late-recreate-plan-leaves-late-records-out.md` and the run beside it that
passes the other fourteen invariants are runs in which the action did work.
Every config other than the three added with this action (this probe,
`negative/late-recreate-fence-off-nonvacuity.cfg` and
`counterexamples/late-recreate-plan-leaves-late-records-out.cfg`) sets
`LateRecreate = FALSE`, where the action is disabled.

Violated invariant: `NoLateRecreate` (probe, TLC exit 12).

## Trace shape (from the recorded run)

1. State 2: `DoCommit` lands `rA` in hour 0 at clock 0, on time.
2. State 3: `DoTick` advances the clock to 1, hour 0's maintenance seal.
3. State 4: `DoCompact` publishes `crec[0][g1].in = {rA}` at clock 1.
4. State 5: `DoTick` advances the clock to 2, the record's protection
   horizon.
5. State 6: `DoSweepSuperseded` deletes `rA`: `l0[0] = {}`.
6. State 7: `DoLateRecreate` lands `rA` again: `l0[0] = {rA}`,
   `relanded[0] = {rA}`.

At State 7 `LateRecreateExercised` holds, so `NoLateRecreate` is false.

Recorded run (one hour, `Hours = {0}`): 1215 states generated, 812 distinct
states found, depth 7 of search, exit 12.

## What the probe tells apart

`relanded` gains what the create added to the store (`{r} \ l0[H]`), not a
flag that the action ran. Three wrong models of the action were each run
through `scripts/check-tla.sh negative -a catalog`. Two made this probe
fail its expectation (TLC exit 0, no violation), and the fence-off probe
with it:

- the action guarded by `r \in l0[H]`, so the create lands only while the
  key exists and adds nothing;
- the action guarded by `~FoldSealed(H)`, as `DoCommit` is. At these bounds
  the sweep cannot run before the fold seal: the compaction publishes no
  earlier than the maintenance seal (clock 1), the sweep no earlier than
  `ProtectionHorizon` after that (clock 2), and clock 2 is the fold seal.

The third, the action guarded by `~PlanTakesLateRecord`, does not fail this
probe, which runs with the fence on. It fails only the fence-off probe (see
`late-recreate-fence-off-nonvacuity.md`).
