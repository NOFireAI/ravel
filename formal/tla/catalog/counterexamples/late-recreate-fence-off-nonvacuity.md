# late-recreate-fence-off-nonvacuity

Non-vacuity probe, not a mutation of the late create.
`negative/late-recreate-fence-off-nonvacuity.cfg` is
`negative/late-recreate-nonvacuity.cfg` with the late-commit fence off
(`PlanTakesLateRecord = TRUE`), and checks the same `NoLateRecreate`. The
probe MUST be violated: it proves `DoLateRecreate` does not depend on the
fence. The fence decides what a compaction plans, not what the store
accepts, so a create that lands after the sweep lands under either setting.

Violated invariant: `NoLateRecreate` (probe, TLC exit 12).

## Trace shape (from the recorded run)

The six steps of `late-recreate-nonvacuity.md`: `DoCommit` of `rA` at clock
0, `DoTick`, `DoCompact` at clock 1 (with the fence off `PlanInputs(0)` is
`l0[0] = {rA}`, the same set here, since `rA` is on time), `DoTick`,
`DoSweepSuperseded` at clock 2, and `DoLateRecreate`, after which
`relanded[0] = {rA}`.

Recorded run (one hour, `Hours = {0}`): 1431 states generated, 974 distinct
states found, depth 8 of search, exit 12. The trace has seven states; TLC
printed depth 8 for this run and depth 7 for the fence-on probe.

## What the probe tells apart

With the action guarded by `~PlanTakesLateRecord`, run through
`scripts/check-tla.sh negative -a catalog`, this probe fails its expectation
(TLC exit 0, no violation) while `late-recreate-nonvacuity` still passes its
own. No other config a lane runs sets both switches, so none would notice
that guard.
