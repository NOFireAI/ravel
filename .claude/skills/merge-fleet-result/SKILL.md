---
name: merge-fleet-result
description: Use when a fleet task finishes - fetch its result branch, re-run gates locally, merge to main, push, and clean up; never trust executor-claimed green
---

# Merging a fleet result branch

Executor gate claims are not the gate. An executor can report fmt/clippy/
test clean while its branch does not compile from a cold build, because an
incremental build cache can mask an error (a stale-cache lifetime error is
the known shape). Local gates on the merged tree are the only acceptance.

**Run the verify-dispatch skill on the result branch before merging.** It
runs the same gates this skill's procedure below runs, but in an isolated
worktree with a cold `CARGO_TARGET_DIR` (defeating exactly that
incremental-cache masking) instead of on the primary checkout after the
merge has already landed there, plus a set of narrow adversarial checks
for defect classes this repo has shipped before. On a tier-1 FAIL,
verify-dispatch's own procedure covers filing an issue and re-dispatching
a fix; don't duplicate that here. Once verify-dispatch reports tier-1
PASS, continue with the procedure below.

## main is landed through a PR, never a direct push

`main` has required branch protection: a PR is mandatory, required status
checks must pass, and history is linear (rebase-merge only). No process,
`fleet-result-merge.sh` included, pushes `main` directly. The script
lands a result branch by cleaning its history, pushing that cleaned history
to a `task/<id>/merge` head branch, and opening a PR against `main`. The
rebase-merge keeps each commit's own message, so per-commit `Fixes:`/
`Refs:` trailers still close their issues when they land.

**The PR opens WITHOUT auto-merge by default (standing rule, 2026-08-26).**
A bot review posts as a review comment, not a required status check, so
`--auto` merges before that review lands -- \#749/\#750 landed with 6 real
findings unaddressed this way. The script asks for the review itself: after
opening the PR it posts one comment whose whole body is
`@claude-fleet review`, which is the trigger (ADR-1586; anything after
`review` is parsed as arguments, and an unrecognized word gets a confused
reaction and no review; see "Asking for the next round" below for the two
scope words). Wait for the `claude-fleet[bot]` review, then fix
or explicitly answer every finding not marked `nit` (each inline comment
starts with its severity; one with no severity counts as actionable). A
review whose findings are all nits is clean: the bot runs Claude Opus 5,
which reports nits on almost every PR, so waiting for a zero-finding review never ends. Do not push nit
fixes and ask for another round; a push moves the head and needs a fresh
review. After 3 review rounds on one PR, stop and hand it to a person.
Merge by hand once the review is clean and CI is green:

```sh
bin/agent-cli pr <pr-number>          # one line: CI counts, review at head,
                                      # findings by severity, unreplied count
bin/agent-cli pr-findings <pr-number> # each finding: severity, path, replied
bin/agent-cli merge-line <pr-number>  # the exact merge command, pinned to the
                                      # head it checked, or why there is none
```

`merge-line` runs `scripts/pr-review-status.sh` and prints only its
merge line or the notes that withheld it; exit 1 means no line, exit 2
means the script reached no verdict.

`FLEET_MERGE_AUTO=1` restores the old `gh pr merge --auto --rebase`
behavior for the rare case that genuinely does not need to wait for a
review; do not set it out of impatience. The review still arrives, after
the merge, so sweep it rather than skipping it.

### Asking for the next round

A push never starts a review. After pushing fixes for a round's findings,
ask for the next round with `bin/agent-cli pr-review <pr> --scope delta`,
which posts `@claude-fleet review delta`. A delta round looks for new
findings only in the change since the last completed review, and still
carries and re-classifies every earlier finding, so the approval rules do
not change. A plain `@claude-fleet review` follows the repository's
setting, which reads the whole pull request again unless the bot operator
listed this repository for delta-first reviews; the word makes the choice
explicit either way.

The bot decides whether the delta holds, not the reviewer. It reads the
whole diff anyway when the branch was rebased or force-pushed, when the
base branch was merged into it, when the change is over 400 added and
deleted lines or over half the pull request, or when GitHub cannot compare
the two heads. So push fixes as new commits on top of the reviewed head:
an amend, a rebase or a merge of `main` costs a whole-diff round as well as
the CI cycle. The task comment's `Scope:` line says what the round read.
A comment with no `Scope:` line was not a delta-first round.

Only a review that finished with a structured result counts as the last
completed review. After a dead task or an unstructured review, a delta
round compares against the last structured one, so `--scope delta` is
still safe there. On a first review the scope word changes nothing.

Ask for `--scope full` instead when the fix changes a contract that code
outside the change relies on: a function's signature or error cases, an
invariant, a format, or a doc claim that other files repeat. The delta
prompt tells the reviewer to read unchanged code only as far as the
changed lines depend on it, so code that depends on the changed lines,
such as a caller the fix left untouched, is not read again.

## Result-branch history is cleaned before the PR is opened

Before it pushes anything, `fleet-result-merge.sh` scans the result
branch's own commits (everything between its merge base against
`origin/main` and its tip) and rewrites two classes of commit out so they
never reach main:

- `wip:` headers. Work-in-progress snapshot commits have reached
  protected main when the merge path carried a result branch through
  verbatim.
- Pure formatting/style fixups. When an executor gates first and formats
  second, a formatting-only commit rides along on top of the real work
  and ends up on main as noise.

The rewrite rebuilds the branch linearly with `cherry-pick` onto a
throwaway `_fleet_rewrite_<id>` branch (a merge commit anywhere in the
range aborts the whole run with a clear message, because cherry-pick
cannot replay a merge). Each flagged commit is folded into the previous *retained*
commit, but its own `Refs:`/`Fixes:`/`Signed-off-by:` trailers are carried
into that commit's message first (via `git interpret-trailers
--if-exists addIfDifferent`), so a required trailer that lived only on a
`wip:` snapshot is never dropped. A flagged commit that is the *first*
retained commit has nothing to fold into, so it is reworded instead: the
`wip:` prefix is stripped and, if what remains has no Conventional Commits
type, a `chore:` type is prepended so the subject stays a valid header. The
formatting-fixup detector is deliberately conservative: it fires only when
the subject mentions `fmt`/`style fix` AND the diff is empty under
`git diff -w`, so a commit that reformats and also changes real content is
left alone. A branch with no flagged commits is left byte-for-byte
untouched and pushed as-is. The cleaned history is what becomes the PR
head, so the PR only ever contains clean commits. The fleet-task-spec skill
stops these commits being created in the first place (specs tell executors
to format before the gated commit); this step is the backstop for branches
written before that discipline, or that slip.

After that clean, a second pass always runs: it replays every retained
commit under the merger's git identity, drops the fleet-executor
`Signed-off-by`, and drops any AI attribution line (a `Co-Authored-By`
naming Claude or Anthropic, a `Generated with` line, a `Claude-Session`
line) through `scripts/guards/strip-attribution-trailers.sh`. An executor's
harness adds such a line by default, and `assert-clean-authorship.sh`
refuses a branch that carries one, so without the strip the script would
do all of its rewriting and then fail at its own guard. A `Co-Authored-By`
naming a person is kept. The tree is never changed by either pass, so a
gates-pass receipt for the result tree stays valid.

## Procedure

`fleet-result-merge.sh` is the path: it enforces the pre-flight guard
(refuses unless HEAD is a clean `main`/`origin/main`, so a stale HEAD can
never produce a too-old merge base), does the history clean above, runs the
local pre-flight gates on the cleaned tree, and only then pushes the PR
head and opens the PR (without auto-merge; see above).

Fetch into a destination unique to this process, never `FETCH_HEAD`: it is
shared by every git command in the checkout, so a concurrent fetch landing
between the fetch and the read below resolves to someone else's ref
(issue #4079).

```sh
TASK=<task-id>
DEST=refs/agent-cli/fetch/merge-skill-$$-$RANDOM
git fetch origin "+refs/heads/task/$TASK/result:$DEST"
git log --oneline origin/main..$DEST   # exactly the expected commits?
git diff --stat origin/main...$DEST    # scope: only the task's dirs?
git update-ref -d "$DEST"

# Write the PR message: first line is the PR title, everything after the
# blank line is the PR body (put Fixes: #<issue> / Refs: #<issue> here).
scripts/fleet-result-merge.sh $TASK message.txt   # add -p CRATE to scope local gates
```

- Scope creep in the diff (files outside the task's stated dirs): stop and
  review those hunks before running the script; do not open the PR if they
  are wrong.
- The PR's required status checks are the real gate. The script's local
  pre-flight gate run only catches obvious breakage before a PR is opened;
  a failure there means fix the branch (or re-dispatch) before retrying,
  not push anything. Never try to bypass the required checks.
- When the exact tree being merged already passed the full gates locally
  (the orchestrator gated the result branch before or after a local fix
  commit), `FLEET_MERGE_SKIP_GATES=1` skips the script's repeat run and
  lets the PR checks carry it. Not for conflict resolutions or any tree
  that differs from what was gated.
- Commit header not in repo convention: amend on the branch before running
  the script (the script only rewrites `wip:`/fixup subjects, not arbitrary
  non-conforming ones).

## Recurring mechanical conflicts and gotchas

- Run the script from a clean `main` checkout (or a fresh worktree of
  `origin/main`), not from the worktree you reviewed or fixed the branch
  in. The script's own guard exists because that mistake recurs; it
  refuses any other HEAD.
- Append-heavy index files (`docs/adrs/README.md` is the usual one)
  conflict on almost every landing, because `main` moves with unrelated
  entries. This is not a premise conflict. Mechanical resolve: keep both
  sides' entries, delete the duplicate of your own entry, keep the file's
  existing order, re-run the gates.
- Before running cargo on any hand-combined tree (a rebase, a multi-branch
  land), do a textual pass first: for every struct whose field list the
  combined diff changes, `grep -rn '<StructName> {'` across the whole
  workspace and fix every literal. Otherwise a changed field list surfaces
  as a long series of `E0063` (missing field) errors, one full cargo cycle
  at a time; the grep finds the whole class at once.
- `gh api` sends every `-f` value as a string. A boolean or number field
  needs `-F` (`-F strict=false`), or the API answers with
  `"false" is not a boolean`.
- `gh pr merge --auto --rebase` (only under `FLEET_MERGE_AUTO=1`, or the
  final by-hand merge once the review is clean) can fail once with a
  GraphQL error naming a merge method you never requested ("squash merging
  is not allowed"). That is API flakiness around enabling auto-merge:
  retry once before investigating repo settings.
- Disabling auto-merge on a PR that is already mid-merge fails silently:
  GitHub can complete a merge within seconds of a required check going
  green, and a `gh pr merge --disable-auto` call that loses that race just
  finds the PR already merged. This is why the default is to never enable
  auto-merge in the first place, not to enable-then-disable it.

## After the PR is open

**Under `FLEET_MERGE_AUTO=1`** (auto-merge already enabled): run
`bin/agent-cli pr-landed <number> --wait 540` until it reports merged, then
go straight to cleanup below. Do not run a second, manual `gh pr merge`
against a PR GitHub is already landing for you.

**Otherwise** (the default): run `bin/agent-cli pr-wait <number>` (a
bounded poll, exit 75 means run it again), then read `bin/agent-cli pr
<number>` until CI is green, `mergeStateStatus` is `CLEAN` or `UNSTABLE` (`DIRTY`/
`DRAFT`/`BEHIND` mean it isn't mergeable regardless of CI or review state
-- resolve those first), and it reports a review against the PR's current
head commit in state `COMMENTED` or `APPROVED` (`PENDING`, `DISMISSED`, and
`CHANGES_REQUESTED` are all not clean; the bot itself only ever posts
`COMMENTED`, so do not read "not approved" as "not clean"). That state, and
the inline-comment count beside it, cover reviews from ANY author, so a
maintainer's `CHANGES_REQUESTED` at head blocks even though `protect-main`
requires no approvals; the presence check that says a review happened at all
stays scoped to the bot, since a human review is not the agent review the
gate asks for. When it reports
no review at head, read WHICH of the five states it names: nobody asked, a
malformed trigger, a task queued or running, a task that went terminal with
no review (nothing retries it -- post the trigger again), or a review at an
older commit. The review's inline-comment count does not drop to zero once
you fix something -- the REST API never removes a comment just because the
code it flagged changed -- so "clean" here means every comment has been
individually read and its finding fixed or explicitly answered (a reply on
the thread, or a commit message noting why it doesn't apply), never that the
count reaches zero. A review with zero comments from the start is the one
case that is actually clean by count. Findings the bot could not place
inline sit in the review BODY under "Findings outside the diff:" and are
counted separately on the status line; read those too. Once every finding is
accounted for, `bin/agent-cli merge-line <number>` prints the exact merge command, pinned
to the head SHA it just checked via `--match-head-commit` so the merge
refuses if the branch moved since. Run it as printed:

```sh
ALLOW_LITERAL_SHA=1 gh pr merge <number> --rebase --match-head-commit <sha>
```

The PreToolUse hook refuses a bare 40-character SHA unless the command
carries `ALLOW_LITERAL_SHA=1`, and this is the case the prefix exists for:
the pinned SHA is the check. Never swap it for a head resolved at merge time
(`gh pr view --json headRefOid`), which matches whatever the head is by then
and merges a push that landed after the review.

**A merge queue landed on `protect-main` on 2026-09-13, and it changes what
that command does.** The PR is added to the queue rather than merged on the
spot: GitHub rebases it onto current main, runs full CI on the combined result
(`ci.yml` already carries the `merge_group:` trigger), and lands it only if
that is green. Consequences here:

- **Do not hand-rebase a PR because main moved.** That was how CI was got onto
  main-plus-PR before, and the queue now does it. Rebasing anyway costs a CI
  cycle and invalidates the review at head for no gain.
- `mergeStateStatus` and the merge-base guard stay worth reading, but a
  behind-ness count is no longer a reason to act. The guard covers a merge that
  bypasses the queue.
- The PR does not merge the instant the command returns. Run
  `bin/agent-cli pr-landed <number> --wait 540` as under `FLEET_MERGE_AUTO=1`.
  A queue entry can also be ejected (its batch went red, or it conflicted after
  the rebase); an ejected PR sits open with the queue gone, which `pr-landed`
  reports as `reason=ejected` with exit 1 once the entry it saw is gone for
  two reads, so "still open ten minutes later" is something to look at rather
  than something to wait out.
- The queue is `ALLGREEN` and batches up to 5, so one bad PR fails its whole
  batch and the rest requeue. When a batch fails, read which check went red on
  the `merge_group` run, not on the PR.
- **`--delete-branch` is gone from that command and must not come back.** `gh`
  refuses it once a queue is enabled ("Cannot use `-d` or `--delete-branch`
  when merge queue enabled") and fails before merging anything. Nothing is
  lost: the repository sets `delete_branch_on_merge`, so the `task/<id>/merge`
  head is removed when the merge lands. `gh` also prints "The merge strategy
  for main is set by the merge queue", which is informational, not an error.

This removes the `task/$TASK/merge` head once it merges. The script
deliberately leaves `task/$TASK/result` and `task/$TASK/start` in place
regardless of merge mode: opening a PR is not landing, and deleting them
before the checks (and the review wait) finish would mean a failed
check or an unresolved finding leaves the PR open with no way to recover
the original result branch.

Watch the PR (`bin/agent-cli pr-landed <number> --wait 540`) until it reports
merged. Once merged, delete the task refs yourself:

```sh
git push origin --delete task/$TASK/result task/$TASK/start
```

If a required check fails instead, the PR stays open with the task refs
still intact; fix the branch (or re-dispatch) and retry, do not delete
anything.

Close the issue if no landed commit trailer did (`Fixes:` closes it,
`Refs:` does not). Update the in-flight task ledger. If the agent's report
listed deviations, ambiguities, or discovered bugs, file follow-up issues
now, before the context is lost.
