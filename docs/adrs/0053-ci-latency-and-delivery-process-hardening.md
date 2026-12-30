# ADR-0053: CI latency and delivery process hardening

Status: Accepted

Amends: none

## Context

Four days of measured evidence across 321 CI runs and 131 merged PRs:

- CI median wall time grew from 10.1m to 24-25m over the window. For a
  clean code PR with auto-merge, CI is 95-100% of PR lifetime; the
  `coverage` job (22-26m, required) alone sets the merge critical path. It
  has no threshold gate: `--summary-only` exits 0 regardless of the
  number, so the only failures it can produce are test failures `check`
  already catches, or infra failures. It also runs the workspace suite
  twice (text summary, then JSON, as two separate `cargo llvm-cov`
  invocations).
- `required_status_checks.strict` is false and there is no merge queue.
  Two individually green PRs combined by rebase-merge broke main at least
  three times in the window (one instance: a 4th `start()` parameter
  vs three new 3-arg call sites left main red ~40 minutes; same
  shape twice more). The local cold-gate rule cannot catch this class: it
  gates the pre-rebase tree.
- `k8s-integration` is the only lane that proves the operator reconciles
  and the shipped images start, and it caught a real regression (the
  deployment-keyed tenant hash change), but it is not a required check,
  so that change auto-merged while red and crash-looped fresh
  RavelCluster deployments (fixed the next day). The job is also flaky
  (readiness timeout with no diagnostics dump, plus a kubectl download
  failure mode) and has
  breached its own documented remedy trigger (ci.yml names 25m warm-cache
  as the split-the-binary-build threshold; observed 17m/20m/44m).
- All 10 compiling jobs fan out in parallel behind the `changes` job. A
  `cargo fmt` failure at second five still burns 22-26m of coverage and up
  to 44m of k8s work. There is no `concurrency:` group (a push to an open
  PR leaves the superseded run executing to completion) and no
  `timeout-minutes` anywhere (default 360m; two manual re-runs already
  produced 360m+ "run durations").
- The only path granularity is docs-only (every changed file `\.md$`). A
  one-line change in any crate runs every lane. Six mutually non-sharing
  compile configurations exist across jobs (dev-metadata, ci-profile
  codegen, dev codegen, dev+sql feature, coverage-instrumented, release);
  within `check` alone, clippy, nextest (`ci` profile) and doctests (dev
  profile) cannot share artifacts. Seven jobs compete for the 10 GB GHA
  cache budget.
- Correctness gaps: only `k8s-integration` uses `--locked`; a stale
  `Cargo.lock` passes all eight required checks. Four cargo features
  (`ravel-server/otap`, `ravel-server/flight-sql` with `ravel-sql`,
  `ravel-bench/parquet-baseline`, `ravel-bench/flight-egress`) are never
  compiled by any CI job, leaving e2e tests unreachable and three bench
  binaries never built. `scripts/test_process_metrics.py` has no runner.
- Process friction outside ci.yml: executors append pure fmt/style fixup
  commits instead of formatting before committing (9 of 268 main commits),
  and `wip:` headers reach protected main because the merge path never
  squashes or rewords. Three ADR number collisions in one day from
  parallel work. Derived doc counts (docs/query-engine.md corpus count)
  broke a textually clean parallel merge once and are checked by nothing.
  A reviewed, merged read-cache once shipped that no production code
  path ever constructed; crate-level tests cannot catch dead wiring.

## Decision

Seven decisions, ordered by leverage.

### D1. Merge queue on main

Enable the GitHub merge queue for `main`; add a `merge_group` trigger to
ci.yml so required checks run on the queued merge result. This tests the
exact tree that will become main, closing the green+green=red class
structurally instead of procedurally. The queue run narrows its lanes by
the queued change the way a pull request does (see the queue narrowing
amendment below).

### D2. Correct the required-check set

`coverage` leaves the required set and stops running on PRs
entirely, except on request through the run-coverage label amendment
below; it runs on pushes to main (badge and JSON artifact unchanged,
and given a floor by the main-push coverage ratchet amendment below) and
its double test execution collapses to one `--no-report` run followed
by two `report` invocations. `k8s-integration` joins the required set, but
only after D5 makes it fast and non-flaky. Net effect: the PR-blocking
critical path drops from coverage's 22-26m to `check`'s 13-17m
immediately, and the one lane that catches shipped-artifact regressions
starts gating merges.

### D3. Fail fast, cancel dead work, bound everything

A new first-stage `lint` job runs `cargo fmt --all --check` then workspace
clippy plus the sql-feature clippy (metadata-only compile, ~4-5m). The
expensive lanes (`k8s-integration`, main-push `coverage`) gain
`needs: lint`; the cheap lanes keep fanning out behind `changes` so a
green run pays no extra serialization on its critical path. `check` and
`sql` drop their now-duplicate fmt/clippy steps. Every job gets
`timeout-minutes`; the workflow gets a per-ref `concurrency:` group with
`cancel-in-progress: true` for PR refs.

### D4. Run less, share more

- Extend the `changes` job to per-area outputs and skip lanes that cannot
  be affected: `k8s-integration` only when server, operator, deploy,
  kind/demo scripts, Dockerfile, or workspace-level files change; `sql`
  only on ravel-sql, ravel-server, ravel-query, or workspace-level
  changes; `promql-difftest` only on promql, query, difftest, or
  workspace-level changes; `object-store-contract` and `bench-smoke` only
  on object-store, bench, commit, catalog, ingest, or workspace-level
  changes. Workspace-level (Cargo.toml, Cargo.lock, rust-toolchain.toml,
  .github, proto) always runs everything. Skipped required checks still
  satisfy branch protection. Mappings are conservative; when in doubt a
  lane runs. A push of prose on top of a green pull request run skips them
  all; see the green-run reuse amendment below. A change of prose alone also
  skips lanes outside the cargo set; see the prose fast path amendment below.
- Unify `check` on the `ci` profile: nextest already uses it; doctests
  move to `--profile ci`, collapsing one full compile configuration. The
  profile is now `ci-opt`; see the check on ci-opt amendment below.
- `docker-build` stops cloning full history to decide "no"; it consumes a
  `changes` output.
- `free-disk-space` (0.5-4m per job) remains only where a lane actually
  needs the space (k8s-integration, coverage, docker builds) and is
  dropped elsewhere.

### D5. Make k8s-integration trustworthy, then required

Execute the remedy ci.yml already names: split the release binary build
into a build job that uploads the two binaries as artifacts;
k8s-integration downloads them, assembles images, and runs kind. Add the
diagnostics dump on readiness timeout (describe pods,
events, operator logs), pin or retry the kubectl download, and raise the
readiness timeout to cover measured startup. When it holds green for a
probation window on main, flip it required (D2).

### D6. Close the correctness gaps

`--locked` on every cargo invocation in CI and in gates.sh. A new cheap
`features` lane runs `cargo check` on the never-compiled feature combos
(`ravel-server --features otap`, `--features flight-sql`, `ravel-bench
--features parquet-baseline,flight-egress`). A generated-docs step
regenerates the derived corpus count in docs/query-engine.md and diffs it.
`scripts/test_process_metrics.py` gets a runner in the lint lane or the
script pair is deleted.

### D7. Delivery process determinism (skills and scripts, not ci.yml)

- fleet-task-spec: the spec template makes `cargo fmt --all` plus scoped
  clippy a mandatory step before every commit, so style fixups never ride
  result branches.
- merge flow (merge-fleet-result skill, fleet-result-merge.sh): squash or
  reword `wip:`/fixup/style commits before the PR is opened; `wip:`
  headers must not reach main.
- deliver-epic: ADR numbers are claimed by committing a one-line stub to
  main via PR at the moment the number is chosen, before the ADR is
  written; the epic acceptance checklist requires an end-to-end
  reachability test proving the feature is constructed and attached in the
  shipping binary (the read-cache dead-wiring lesson; the "prove the read
  cache is attached" test is the template).
- gates.sh: use nextest with the `ci` profile where nextest is installed,
  matching CI's configuration so local and CI runs exercise the same
  artifacts. That match no longer holds; see the check on ci-opt amendment
  below.

## Rejected alternatives

- `required_status_checks.strict: true` instead of a merge queue: every
  update-branch re-burns the full CI critical path and serializes merges
  by hand at a measured ~33 PRs/day; the queue batches and tests the same
  combined tree without manual churn.
- Keep `coverage` required with a threshold gate: a hard threshold on a
  codebase growing 2,000+ lines/day generates noise merges can trip over,
  while the job still duplicates `check`'s test run. Visibility, not
  gating, is what coverage provides here on pull requests; the main-push
  coverage ratchet amendment below gates main pushes alone, and prices
  that difference.
- `needs: check` on expensive lanes for fail-fast: serializes 13-17m in
  front of k8s/coverage on every green run. The metadata-only `lint` job
  gives the same early kill for one-third the serialized cost.
- Self-hosted beefy runner or larger hosted runners: measured queue time
  is 0.0-0.7m; compute concurrency is not the bottleneck, the critical
  path shape is. ci-16gb stays reserved for fleet execution.
- nextest test sharding across runners: real complexity (partition
  stitching, per-shard caches) targeted at `check`'s 9-11m test step, and
  cheaper wins (D2-D4) come first. Revisit if `check` exceeds ~20m.
  Revisited and adopted in the check sharding amendment below.
- Remote build cache (sccache to S3, Bazel-class systems): premature
  against a 10 GB GHA budget not yet proven insufficient after D4 reduces
  the configuration count.
- ADR numbers derived from issue numbers: breaks the contiguous
  sequence readers navigate; a claim-stub PR is one minute of work.

## Consequences

- PR-blocking CI drops from 22-26m to 13-17m at once (D2), and further as
  D4 trims lanes per area; docs-only stays at seconds.
- Main can no longer break from two green PRs merging around each other;
  the queue's own CI run becomes the last line of defense, replacing the
  unreliable "cold-gate the merged tree locally" step for this class.
- A red fmt/clippy PR dies in ~5m having spent ~3 job-minutes, not ~90.
- k8s-integration becomes a required, diagnosable gate; operator
  regressions of that shape cannot auto-merge red again.
- Stale lockfiles, dead feature code, and derived-doc drift become CI
  failures instead of post-merge archaeology.
- Merge queue adds per-PR queue latency (one extra CI cycle when the
  queue is contended); accepted in exchange for structural integrity.
- Coverage numbers update only on main; PR authors lose the per-PR
  coverage summary. Accepted: it gated nothing and cost 25m.
- ci.yml becomes the most-edited file of this work; all ci.yml tasks are
  same-file and therefore serialize into distinct waves by design.

## Amendment: main-push coverage ratchet

<!-- amendment-applies: sections="D2. Correct the required-check set|Rejected alternatives" pointer="main-push coverage ratchet amendment" -->

External review finding J-7 observes that coverage is measured and
badged but never gated, so the number can only fall silently. Read
quickly, that asks this ADR to reverse one of its own rejected
alternatives:

> Keep `coverage` required with a threshold gate: a hard threshold on a
> codebase growing 2,000+ lines/day generates noise merges can trip
> over, while the job still duplicates `check`'s test run. Visibility,
> not gating, is what coverage provides here.

That rejection stands. It priced a specific mechanism, a PR-required
threshold check, and both of its named costs are real: threshold noise
that blocks merges, and a duplicated workspace test run sitting on the
merge critical path D2 just cut from 22-26m to 13-17m. Nothing observed
since changes that price, and this amendment does not pay it. No
coverage measurement returns to pull requests, the merge queue, or the
required-check set (a pull request now runs it only on request, outside
the required set: see the run-coverage label amendment below). The
PR-blocking critical path is untouched.

What the rejection did not price is the failure mode J-7 names: on
main, the number can decay for weeks and nothing raises its hand. The
badge is visibility only for someone who happens to look. This
amendment makes the existing main-push visibility self-alarming.

### Decision

The main-push `coverage` job (D2) gains a ratchet step after it renders
`coverage.json`. No new job, no new test execution, no PR trigger (the
run-coverage label amendment below adds an opt-in one).

- The job stores a full-precision baseline (workspace line-coverage
  percent plus the main SHA that produced it) as a second file in the
  badge gist it already writes. The badge file itself stays unchanged
  as a rendered one-decimal display value.
- After measuring, the job compares the fresh percent against the
  stored baseline. At or above baseline minus a deadband: pass; the
  badge updates to the fresh number, and the baseline updates only if
  the fresh number exceeds it (a high-water mark; a first run with no
  stored baseline seeds it). Below baseline minus deadband: the step
  fails the job, and neither badge nor baseline is updated, so the
  baseline holds its pre-drop value and every subsequent main push
  stays red until coverage recovers or the drop is deliberately
  accepted. The baseline never moves down on a green run: without the
  high-water rule, repeated drops each just inside the deadband would
  re-base downward every push and decay silently forever. With it,
  total unalarmed decay is bounded by one deadband below the best
  number main has ever held.
- The deadband and an optional explicit re-baseline value live in a
  small checked-in config the job reads (start at 0.25 percentage
  points; retune from observed jitter without a new ADR). Accepting a
  legitimate drop is therefore a one-line PR whose commit message
  carries the justification. It is never a bot commit to protected
  main, and never silent.
- A failed gist read skips the comparison with a loud workflow warning
  instead of failing the job. The threat model is silent decay, not
  adversarial bypass, and infra flake must not fabricate red runs on
  main. A successfully read baseline that the fresh number undershoots
  fails hard.

### Why this satisfies J-7 without unwinding D2

J-7's harm clause is "the number cannot decay unobserved". Under this
ratchet a real drop turns main's own push run red, and because main
merges land one rebase (or one queue batch) per push, the red run
attributes the drop to a one-PR-wide window. The failure is sticky: it
repeats on every push until someone restores coverage or re-bases the
floor with a written reason. Decay is now loud, attributed, and
persistent, which is what "cannot decay unobserved" requires.

What this deliberately does not provide is prevention at merge time. A
PR that lowers coverage still merges; main tells us immediately
afterward. Prevention is exactly the mechanism the rejected alternative
priced at 22-26 minutes per PR plus a duplicated suite, and J-7's own
wording targets unobserved decay, not the existence of a PR gate. If a
recurring pattern emerges of drops that a PR-time signal would have
cheaply prevented, that is new evidence, and a future amendment can
weigh a diff-coverage advisory comment (never a required check) against
it. The epic exit criterion "a floor that fails the build" is met by
the main-push build failing; the epic ledger should read it so.

### Consequences

- PR-blocking CI: unchanged, `check`'s 13-17m. Nothing in this
  amendment runs on a PR ref.
- A slow legitimate decline (new code consistently a little under the
  workspace average) will eventually trip the ratchet even though no
  single merge was at fault. Accepted, and intended: the ratchet
  converts slow decline from a silent trend into a periodic deliberate
  decision, recorded in a re-baseline commit.
- The gate reads the workspace line percent, so one crate's collapse
  can hide inside another's growth. The job's per-crate table in the
  step summary is the diagnostic for a tripped ratchet. Per-crate
  ratchets are rejected for now: 26 independent floors multiply flap
  for marginal signal. Revisit only if a real decay is shown to have
  hidden this way.
- Baseline state lives in the badge gist, outside the repo. Accepted:
  it is already the trust anchor for the published number, writes
  require the same `GIST_PAT` secret only main-push runs hold, and the
  authority to accept a lower floor stays in-repo behind PR review.
- Added cost per main push: one gist read, one compare, one gist write.
  Zero added test execution anywhere.

## Amendment: check sharding

<!-- amendment-applies: sections="Rejected alternatives" pointer="check sharding amendment" -->

Dated 2026-10-04. Tracked in issue #2518 under epic #2526.

Rejected alternatives turned down nextest sharding across runners and set
the revisit trigger at `check` exceeding about 20 minutes. This amendment
adopts sharding before that trigger is met, and records why the trigger
was the wrong one.

### What changed since the rejection

- The job is 18.2 minutes at the median over 2026-09-30 to 2026-10-04,
  under the 20-minute trigger. Its test step is no longer the 9 to 11
  minutes the rejection priced: it ran 641 seconds for 9,483 tests, and
  the suite grew from 8,321 to 9,483 tests inside those four days.
- The test step is CPU-bound. The tests summed to 2,374 CPU-seconds, which
  is 594 seconds on a four-core runner, so nothing done inside one runner
  recovers more than about 47 seconds. The cheaper wins the rejection
  deferred to are spent: D2 to D4 landed, and the job is still the
  second-longest in the workflow.
- The two costs the rejection named did not materialise. There is no
  partition stitching: nextest's hash partition assigns every test to
  exactly one of N legs, and the leg count comes from the strategy. There
  are no per-shard caches: every leg builds the same workspace, so the
  legs share the one cache entry the unsplit job saved.
- A wall-time trigger on one job was the wrong measure. A pull request
  pays for two runs back to back, its own and the merge queue's, so the
  longest job is paid twice per landing. `features` held that place at
  23.7 minutes and was split into a matrix first (issue #1793); `check`
  is the longest job once that lands.

### Decision

`check` runs as a `check-shard` matrix of four legs, each building the
workspace and running one hash partition, with doctests in one leg. A
`check` job that reports on the matrix keeps the required-check name, and
fails on a failed or cancelled leg, on a failed `changes` job, and on a
matrix result that does not match what a docs-only change expects.

### Cost

Measured on one run of each form on the same tree apart from the workflow
file (runs 37192194679 and 37192261796):

| | wall | runner minutes | tests run |
|---|---|---|---|
| one job | 17 min 47 s | 17.8 | 9,553 |
| four legs | 11 min 54 s (slowest leg) | 42.4 | 9,553 |

The split costs about 25 more runner minutes per run, all of it three
extra workspace builds of about 7 minutes each. It buys about 6 minutes of
wall time per run, twice per landing. Runner queue time was 0.0 minutes at
the median and 0.1 at the 90th percentile before the split; if three more
concurrent jobs per run push the 90th percentile above 1 minute, the leg
count comes down.

The build is now 60 to 70 percent of each leg, so a fifth leg would buy
almost nothing. The next lever is the build itself (issue #2523), not
more legs.

## Amendment: check on ci-opt

<!-- amendment-applies: sections="D4. Run less, share more|D7. Delivery process determinism (skills and scripts, not ci.yml)" pointer="check on ci-opt amendment" -->

Dated 2026-10-04. Tracked in issue #2524 under epic #2526.

D4 unified `check` on the `ci` profile, and D7 had `gates.sh` use the same
profile so that a local run and CI exercise the same artifacts. `check` now
runs on `ci-opt`: the `ci` profile with third-party dependencies at
`opt-level = 2`. `gates.sh` and the fleet executors stay on `ci`. D4's
point, one compile configuration inside the job, still holds, since the
tests and the doctests both use `ci-opt`. D7's match between local and CI
artifacts does not.

### Why

The test phase of `check` is CPU-bound, and the CPU goes to dependencies
built unoptimised: 41 tests over 10 seconds each used 1,236 of 2,374
CPU-seconds, in zstd, arrow and datafusion. With dependencies optimised,
the 2,404 tests of one shard took 329 CPU-seconds where they had taken
618, 46.9 percent less. Workspace crates stay unoptimised, with debug
assertions and overflow checks on, so they compile as fast as before.

### Why not everywhere

Optimising dependencies is paid when they are built. CI restores a
dependency cache and pays once per cache key. A local gate or a fleet
executor builds cold and would pay on every run: the cold build of a
`check` leg went from about 7 minutes to between 22 and 28. So the profile
is used where a cache absorbs the cost and nowhere else.

### What is given up

A local `ci` run and CI's `ci-opt` run compile dependencies differently,
so a test whose result depends on that can pass locally and fail the
required check. This is not hypothetical: the first run on `ci-opt` failed
`ravel-sql`'s differential gate, because a sum over NaNs returned a
different NaN from the reference (issue #2558, ADR-0022's NaN propagation
amendment). That test had only ever run unoptimised, and it fails on the
release profile too, which is the reason to want the required check closer
to how the binaries are built, not further from it.

To reproduce a failure that appears only in CI:
`cargo nextest run --locked --workspace --cargo-profile ci-opt`.

### Cost

Until the first `main` run saves the new cache entry, every run builds
dependencies cold; the leg timeout is 45 minutes for that case. The cache
key names the profile, so that entry is written; a profile change that
kept the old key would restore the old subtree on every run and never
save the new one.

## Amendment: the run-coverage label and coverage on the ci profile

<!-- amendment-applies: sections="D2. Correct the required-check set|Amendment: main-push coverage ratchet" pointer="run-coverage label amendment" -->

Dated 2026-11-02. Tracked in issue #3674.

The `coverage` job failed on every push to main from 2026-10-27, because
`cargo llvm-cov --no-report --workspace` under the `dev` profile ran the
runner out of disk: one run started with 89,520 MiB free, its cleanup freed
19,472 MiB more, and it still fell to 37 MiB. The job now builds under the
`ci` profile, which differs from `dev` only in carrying no debug info.
Instrumented coverage keeps its mapping in its own object sections, so this
changes what the job stores, not what it measures. Both `report` calls take
the same profile.

Because the job ran only after a merge, no pull request could show a change
to it working. A pull request carrying the `run-coverage` label now runs the
job too, the way `run-k8s` gates the kind lane. It stays out of the
required-check set and off the PR-blocking critical path that D2 cut, and a
pull request without the label runs it no more than before. The label has to
be on the pull request before the push that triggers the run, since the
workflow does not run on a label event.

The first labelled run (41456540729) built cold, kept at least 54,757 MiB
free, and finished in 54 minutes. The job's timeout rises from 60 to 75
minutes so a cold run can finish and save its cache.

## Amendment: queue narrowing

<!-- amendment-applies: sections="D1. Merge queue on main" pointer="queue narrowing amendment" -->

Dated 2026-11-17. Tracked in issue #4415.

The `changes` job forced every lane on in a `merge_group` run, so a queued
docs-only change paid the same 53-job run as a change to `ravel-query`. The
NOFireAI organisation shares one pool of 60 concurrent hosted jobs across all
its repositories, and ravel's queue and main-push runs held most of it. Of the
150 pull requests merged from 2026-11-09 to 2026-11-17, 19 were docs-only and
each still paid a full queue run.

A `merge_group` run now classifies its change the way a pull request run does,
diffing `merge_group.base_sha` against the queued head. The queued head holds
every entry ahead of it in the group, so the diff is the union of their
changes. A base the job cannot find still forces the full run.

D1's guarantee, that the queue tests the exact tree that becomes main, is
narrowed to the lanes the change reaches. What that keeps:

- A change with any non-docs file still runs `lint`, every `check` shard,
  `features`, `all-features`, `supply-chain`, `fuzz` and `invariants`, so two
  entries that compile apart and break together are still caught.
- The area lanes (`sql`, `flight-sql`, `features-agents`, `features-mcp`,
  `object-store-contract`, `bench-smoke`, `promql-difftest`, the kind lanes)
  run when the change reaches them through `scripts/ci-lane-areas.tsv`, the
  reverse-dependency map the pull request run already uses.
- A docs-only change compiles nothing in the queue, as on its pull request.

What it gives up: no run tests every lane against each landed tree. The push
to `main` narrows against `github.event.before` in the same way, so a lane
runs on main only when a change reaches it. A failure that the area map does
not route to its lane is found later, by the next change that reaches that
lane or by a nightly workflow, and not at the queue. The pull request run had
the same exposure already; the queue no longer adds a second, wider check.

## Amendment: green-run reuse

<!-- amendment-applies: sections="D4. Run less, share more" pointer="green-run reuse amendment" -->

Dated 2026-12-25. Tracked in issue #5506. The run it reuses must have passed
more jobs since the prose fast path amendment below.

The docs-only filter classifies the whole pull request, so a push that fixes a
sentence in a pull request with code reran the cargo lanes that had just
passed. In a 14-day sample, 61 of 158 pull request pushes differed from the
last green head only in Markdown or SVG. The filter already skipped 25 of them.

### Decision

On a new push to a pull request, the `changes` job reuses the pull request's
last green run when only prose that no test reads changed since that run's
head. It emits the outputs of a docs-only change, so every required check still
reports. All of these must hold:

- The run is the newest successful one of the same head repository and branch
  in which `lint`, `check-shard` and the job of every area lane this head needs
  ran and passed. A run that itself reused a result does not count.
- Its commit is an ancestor of the new head, with the same merge base.
- No newer run failed, and no newer cancelled or unfinished run has a failed
  lane.
- The base was never retargeted, and no other pull request used the branch.
- Every changed file is `.md` or `.svg`, is not in the workflow's
  `test_read_docs` list, and has a file name that appears in no `.rs` file. The
  normative documents that set `formal_area` are in that list.

Any other case, and any API or git error, runs the lanes. `merge_group` and
`push` runs make no lookup. The `tla` models still run when the new prose is
under `formal/`.

Closing and reopening the pull request, "Re-run all jobs", or a change to any
other file forces a full run.

### Rejected alternatives

- Workflow-level path filters: a required check of a workflow that a filter
  skips stays pending, so the pull request cannot merge.
- A published action that skips duplicate runs: it judges changed files by name
  only, so it cannot see that a test reads a document, and it counts a run
  whose lanes all skipped as green.
- Reuse after a change to comments only: Rust doc comments hold doctests, and
  some tests read source files as text, so a comment can change a result.

### What is given up

The reused result was tested against `main` as it was then. If `main` moved
since, the pull request's checks do not show whether the two still work
together. The merge queue tests the change against current `main`, in the lanes
the change reaches.

## Amendment: prose fast path

<!-- amendment-applies: sections="D4. Run less, share more|Amendment: green-run reuse" pointer="prose fast path amendment" -->

Dated 2026-12-26. Tracked in issue #5541.

A run that skipped every cargo lane still took a median of 22.1 minutes on a
pull request and 26.2 minutes in the merge queue (5 and 3 runs, 2026-12-25
16:30 to 2026-12-26 08:30 UTC, issue #5541). The time went to the three legs of
`doc-scripts-suite`, to `compat-tests` and to `doc-scripts-rest`, none of which
looked at what had changed.

### Decision

The `changes` job has one more output, `prose_only`. It is `true` only when all
of these hold:

- The event is `pull_request` or `merge_group`. A push to `main` runs
  everything.
- `docs_only` is `true`.
- The diff that decided it only adds or edits `.md` and `.svg` files outside
  `formal/`. That diff is the whole change, or the one since the reused green
  run. Git's rename detection is off, so a renamed file is a deletion.
- No job or step that would be skipped reads one of those files.

When it is `true`, `doc-scripts-suite` and `compat-tests` skip, and
`doc-scripts-rest` skips the slower script self-tests. The test-hygiene guard
skips as well: it reads Rust sources and seed files only. A self-test may read
other files of the repository and still skip, because prose changes none of
them: a Dockerfile, a workflow, a compose file, a Rust source. If it reads a
document, its row lists the document, and a change to it runs everything. Every
check that reads documents, the changelog or the pull request runs always.

The required check `doc-scripts` accepts a skipped suite only when `changes`
succeeded and `prose_only` is `true`. A failed `changes` job runs everything.

`scripts/ci-prose-gate.tsv` lists each skipped script and job with the documents
it names, the files it uses and the reason it may skip.
`scripts/guards/check-ci-prose-gate.py` answers `prose_only` from that list. In
every run it also fails when the list and `ci.yml` differ, or when a listed file
names a document that its row does not cover.

The run that green-run reuse stands on must also have run and passed
`compat-tests` and every `doc-scripts-suite` leg, because a prose push on top of
it now skips them.

### Rejected alternatives

- A list of the documents alone, kept by hand: nothing fails when a suite starts
  to read another one. The list in the issue had missed four documents that the
  investigations suite reads.
- Tracing the files each suite opens: one run shows the reads of that run only,
  and the suites take 11.6 to 18.8 minutes each (run 51852523222).
- Counting only real reads, and not documents named in a message or a docstring:
  a script cannot tell the two apart. The cost is a full run for some prose
  changes that did not need one.

### What is given up

The scan finds names. A script that walks a directory of documents without
naming a `.md` file is covered only if its row lists the directory.

A script self-test that breaks for a reason outside the diff, such as a new
runner image, no longer shows on a prose change. It shows on the next change
with code, and on the push to `main`.
