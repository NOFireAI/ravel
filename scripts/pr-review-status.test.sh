#!/usr/bin/env bash
# Cases for the two filters behind scripts/pr-review-status.sh:
# lib/fleet-review-task-state.jq, which classifies the review bot's task
# comment for the head commit into one word and so decides whether a missing
# review means "wait", "re-trigger" or "nobody asked"; and
# lib/fleet-review-outside-diff.jq, which counts the findings the bot reports
# in a review BODY instead of inline.
#
# Fixtures only: no network, no gh. Each case is a comment or review shape the
# bot actually emits (reviewbot/format.go, reviewbot/result.go) or one observed
# on a real PR, named with the PR it came from.
#
# Exit 0 all pass, 1 on a failure.
set -uo pipefail

TASK_FILTER="$(dirname "$0")/lib/fleet-review-task-state.jq"
[[ -r "${TASK_FILTER}" ]] || { echo "missing ${TASK_FILTER}" >&2; exit 64; }
UNSTRUCTURED_FILTER="$(dirname "$0")/lib/fleet-review-unstructured.jq"
[[ -r "${UNSTRUCTURED_FILTER}" ]] || { echo "missing ${UNSTRUCTURED_FILTER}" >&2; exit 64; }
OUTSIDE_FILTER="$(dirname "$0")/lib/fleet-review-outside-diff.jq"
[[ -r "${OUTSIDE_FILTER}" ]] || { echo "missing ${OUTSIDE_FILTER}" >&2; exit 64; }

SHA="0c65a3d3983384d663189257a25cc2d40ca95d32"
OTHER="1111111111111111111111111111111111111111"
BOT="claude-fleet[bot]"
passes=0
fails=0

run_case() {
  local filter="$1" name="$2" want="$3" json="$4" got
  got="$(printf '%s' "${json}" | jq -r --arg sha "${SHA}" --arg bot "${BOT}" -f "${filter}")" || got="ERROR"
  if [[ "${got}" == "${want}" ]]; then
    printf 'ok    %s\n' "${name}"
    passes=$((passes + 1))
  else
    printf 'FAIL  %s: want %s, got %s\n' "${name}" "${want}" "${got}"
    fails=$((fails + 1))
  fi
}

check_task() { run_case "${TASK_FILTER}" "$@"; }
check_outside() { run_case "${OUTSIDE_FILTER}" "$@"; }
check_unstructured() { run_case "${UNSTRUCTURED_FILTER}" "$@"; }

# --- lib/fleet-review-task-state.jq --------------------------------------
#
# The five words this filter emits are five different next actions, and two of
# them are opposites: `running` means wait, `dead` means the review will never
# arrive and the trigger has to be posted again. A filter that collapsed them
# would either hang the gate forever or clear a PR nothing reviewed.

QUEUED_HEAD="Review task queued.\n\nTask: 3d030033-05ed-48d5-98f1-b086b1684655\nCommit: ${SHA}\nModel: executor default (effort high)\nExecutor: pending"
RUNNING_HEAD="Review task queued.\n\nTask: 3d030033-05ed-48d5-98f1-b086b1684655\nCommit: ${SHA}\nModel: executor default (effort high)\nExecutor: pimox5"

check_task "no comments at all is none" none '[]'

check_task "a task comment at a DIFFERENT commit is none" none "$(cat <<EOF
[{"user":{"login":"${BOT}"},
  "body":"Review task queued.\n\nTask: t1\nCommit: ${OTHER}\nModel: opus (effort high)\nExecutor: rp2\nStatus: done. Review posted."}]
EOF
)"

check_task "queued, executor still pending, is running" running "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${QUEUED_HEAD}"}]
EOF
)"

check_task "claimed by an executor, no status line, is running" running "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}"}]
EOF
)"

check_task "done with the review posted is done" "done" "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}\nStatus: done. Review posted."}]
EOF
)"

# A delta-first round adds a Scope: line between Model: and Executor:
# (reviewbot/format.go, InfoComment). It must not change the classification.
DELTA_HEAD="Review task queued.\n\nTask: t2\nCommit: ${SHA}\nModel: opus (effort medium)\nScope: the change since the last review\nExecutor: pimox5"
check_task "a delta round with no status line is running" running "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${DELTA_HEAD}"}]
EOF
)"
check_task "a delta round with the review posted is done" "done" "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${DELTA_HEAD}\nStatus: done. Review posted."}]
EOF
)"
check_task "a delta round that failed is dead" dead "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${DELTA_HEAD}\nStatus: failed (setup). No review posted."}]
EOF
)"

# The bot posts the agent's raw text as the review when it cannot parse a
# structured result, so a review DOES exist and the gate must read it.
check_task "done (unstructured) is done, because a review was still posted" "done" "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}\nStatus: done (unstructured)."}]
EOF
)"

# Every terminal-without-a-review path the bot writes, one case each. These are
# the cases that must never read as `running`: nothing retries them.
check_task "failed with a class is dead" dead "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}\nStatus: failed (setup). No review posted.\nTranscript: fleet-cp task 3d030033."}]
EOF
)"

check_task "the sidecar losing the task status is dead" dead "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}\nStatus: failed (sidecar could not read the task status). No review posted."}]
EOF
)"

check_task "a timeout is dead" dead "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}\nStatus: timeout. The sidecar stopped waiting after 3h0m0s. No review posted."}]
EOF
)"

check_task "abandoned before enqueue is dead" dead "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${QUEUED_HEAD}\nStatus: abandoned (sidecar restarted before enqueue)."}]
EOF
)"

# The nastiest of the set: the task finished and the agent wrote a review, but
# GitHub refused it. The word "done" is in the line, so a filter that matched
# on it loosely would report a review that does not exist.
check_task "done but the review post failed is dead, not done" dead "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}\nStatus: done, but posting the review failed (422 Unprocessable Entity)."}]
EOF
)"

# A status string this filter has never seen must surface as "read it by hand"
# rather than being folded into whichever branch is checked last.
check_task "an unrecognized status line is unknown" unknown "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}\nStatus: something new upstream."}]
EOF
)"

# Only the bot's own task comment counts. A human pasting the shape (quoting a
# failure while asking about it, say) must not decide the gate.
check_task "a human comment in the task-comment shape is none" none "$(cat <<EOF
[{"user":{"login":"pmoust"},
  "body":"Review task queued.\n\nTask: t1\nCommit: ${SHA}\nStatus: done. Review posted."}]
EOF
)"

# The bot's OTHER comments carry a Commit: line too. Only the comment that
# opens with the task-comment first line is a task comment.
check_task "a bot comment that is not the task comment is none" none "$(cat <<EOF
[{"user":{"login":"${BOT}"},
  "body":"A review task already runs for this commit.\n\nCommit: ${SHA}"}]
EOF
)"

# A Commit: line has to name the whole sha. A prefix match would let a task
# comment for one commit answer for any commit sharing its first hex digits.
check_task "a Commit line naming a prefix of the head is none" none "$(cat <<EOF
[{"user":{"login":"${BOT}"},
  "body":"Review task queued.\n\nTask: t1\nCommit: ${SHA:0:12}\nStatus: done. Review posted."}]
EOF
)"

# Two tasks for one commit: the first went terminal, a re-trigger made another.
# The last one is the live one, so it decides.
check_task "with two task comments for the head, the last decides" running "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":"${RUNNING_HEAD}\nStatus: failed (setup). No review posted."},
 {"user":{"login":"${BOT}"},"body":"${QUEUED_HEAD}"}]
EOF
)"

check_task "null body is tolerated" none "$(cat <<EOF
[{"user":{"login":"${BOT}"},"body":null}]
EOF
)"

# --- lib/fleet-review-outside-diff.jq ------------------------------------
#
# A finding GitHub will not accept inline goes into the review body. Nothing on
# the review-comments endpoint sees it, which is how #908 shipped an
# unaddressed finding while `inline_comments` read as stale-and-fixed.

check_outside "no reviews at all" 0 '[]'

check_outside "a body with no findings block" 0 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Verdict: comment.\n\nI verified the bloom counter against page.rs:43.\n\nTask t1 on rp2, model opus, effort high."}]
EOF
)"

check_outside "one finding in the body block" 1 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Verdict: comment.\n\nFindings outside the diff:\n- scripts/foo.sh:12 (major): the guard is inverted.\n\nTask t1 on rp2, model opus, effort high."}]
EOF
)"

check_outside "three findings in the body block" 3 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Findings outside the diff:\n- a.rs:1: one\n- b.rs:2: two\n- c.rs: three\n\nTask t1 on rp2, model opus, effort high."}]
EOF
)"

# The bot appends a SECOND block when GitHub answers 422 to an inline line it
# will not take (MoveCommentsToBody), so both blocks in one body must count.
check_outside "two blocks in one body both count" 3 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Findings outside the diff:\n- a.rs:1: one\n- b.rs:2: two\n\nTask t1 on rp2.\n\nFindings outside the diff:\n- c.rs:3: moved out of the diff by a 422\n"}]
EOF
)"

# The "Not checked:" list uses the same bullet syntax EARLIER in the same body.
# Counting bullets only inside an open block is what keeps it out; a regex over
# the whole body would report the gaps a review names as findings, which is a
# false block on every honest review.
check_outside "the Not checked list is not counted as findings" 1 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Verdict: comment.\n\nNot checked:\n- the k8s manifests\n- the bench lane\n\nFindings outside the diff:\n- a.rs:1: one\n\nTask t1 on rp2."}]
EOF
)"

# Head discipline, the same rule the review count uses: a body on a superseded
# commit describes code that is no longer on the branch.
check_outside "a block on another commit does not count" 0 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${OTHER}",
  "body":"Findings outside the diff:\n- a.rs:1: one\n"}]
EOF
)"

check_outside "a human review with the same block does not count" 0 "$(cat <<EOF
[{"user":{"login":"pmoust"},"commit_id":"${SHA}",
  "body":"Findings outside the diff:\n- a.rs:1: one\n"}]
EOF
)"

check_outside "two reviews at the head sum" 2 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Findings outside the diff:\n- a.rs:1: one\n"},
 {"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Findings outside the diff:\n- b.rs:2: two\n"}]
EOF
)"

check_outside "null body is tolerated" 0 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}","body":null}]
EOF
)"

# A finding body can carry newlines, so a wrapped finding's continuation lines
# sit under its bullet. Closing the block on those under-counted -- the
# false-clear direction this filter refuses -- and the second finding then
# neither showed on the summary line nor blocked the merge.
check_outside "a wrapped finding does not end the block" 2 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Findings outside the diff:\n- a.rs:1 (major): the retry drops the error and\n  the caller cannot tell\n- b.rs:2: second finding\n\nTask t1 on rp2."}]
EOF
)"

check_outside "a blank line between bullets does not end the block" 2 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Findings outside the diff:\n- a.rs:1: one\n\n- b.rs:2: two\n\nTask t1 on rp2."}]
EOF
)"

# What DOES end a block: a non-empty line at column 0 that is not a bullet, in
# practice the footer. Without this the walk would run to the end of the body
# and count bullets from unrelated prose after the footer.
check_outside "the footer ends the block, so later prose bullets do not count" 1 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"Findings outside the diff:\n- a.rs:1: one\n\nTask t1 on rp2, model opus, effort high.\n\n- this bullet is after the footer\n"}]
EOF
)"

# The heading has to be the whole line. Prose that mentions the phrase mid-line
# does not open a block, so a review discussing this mechanism does not block
# itself.
check_outside "the phrase inside a prose line does not open a block" 0 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"I checked that the Findings outside the diff: list is parsed correctly.\n- this bullet is prose, not a finding\n"}]
EOF
)"

# The accepted limit, pinned so it is a decision rather than a surprise: a body
# that reproduces a whole block verbatim counts those bullets. Over-counting
# costs one read of the body; under-counting ships unfixed findings.
check_outside "a verbatim quoted block still counts (accepted over-count)" 1 "$(cat <<EOF
[{"user":{"login":"${BOT}"},"commit_id":"${SHA}",
  "body":"The bot writes this shape:\n\nFindings outside the diff:\n- a.rs:1: an example finding\n"}]
EOF
)"

# --- end-to-end, with gh and git stood in for ----------------------------

E2E_DIR="$(mktemp -d)"
trap 'rm -rf "${E2E_DIR}"' EXIT
mkdir -p "${E2E_DIR}/bin"
cat >"${E2E_DIR}/bin/gh" <<'SHIM'
#!/usr/bin/env bash
# Fixture-backed stand-in for gh, dispatching on the endpoint in the args.
# The /pulls/*/reviews case must precede /pulls/*/comments: both are pulls.
case "$*" in
  *"pr view"*)              cat "${FIXTURES}/pr-view.json" ;;
  *"/pulls/"*"/reviews"*)   cat "${FIXTURES}/reviews.json" ;;
  *"/issues/"*"/comments"*) cat "${FIXTURES}/issue-comments.json" ;;
  *"/pulls/"*"/comments"*)  cat "${FIXTURES}/review-comments.json" ;;
  *"/rules/branches/"*)
    for a in "$@"; do case "$a" in *"/rules/branches/"*) echo "$a" >>"${FIXTURES}/rules-path.log" ;; esac; done
    echo "gh rules" >>"${FIXTURES}/calls.log"
    [[ "$(cat "${FIXTURES}/rules.json")" == "GH_FAILS" ]] && exit 1
    cat "${FIXTURES}/rules.json" ;;
  *) echo "unexpected gh call: $*" >&2; exit 90 ;;
esac
SHIM
chmod +x "${E2E_DIR}/bin/gh"

# Stand-in for git, so the merge-base guard the script calls runs offline and
# deterministically. Fresh by default; E2E_GIT_STALE=1 puts the pull request's
# base three commits behind main. The unseen-commit subjects carry an escape
# sequence and a carriage return on purpose: the guard is supposed to strip
# both before the text reaches a terminal, and a test below checks that it did.
cat >"${E2E_DIR}/bin/git" <<'SHIM'
#!/usr/bin/env bash
# Recorded so a test can assert the freshness check was NOT reached.
[[ -n "${FIXTURES:-}" ]] && { echo "git $1" >>"${FIXTURES}/calls.log"; [[ "$1" == "fetch" ]] && echo "$*" >>"${FIXTURES}/fetch-args.log"; }
tip=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
old=cccccccccccccccccccccccccccccccccccccccc
resolve() {
  case "$1" in
    *freshness-check*) printf '%s' "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" ;;
    [0-9a-f][0-9a-f]*) printf '%s' "$1" ;;
    *) printf '%s' "${tip}" ;;
  esac
}
# E2E_GIT_FAIL_AT names one call the guard makes and fails exactly that one, so
# each of the guard's internal failure paths can be reached on its own. The two
# rev-parse calls are distinguished by which ref they resolve, since reverting
# only the second one's exit code is otherwise invisible.
fail_at="${E2E_GIT_FAIL_AT:-}"
case "$1:${2:-}" in
  "rev-parse:refs/remotes/origin/main")
    [[ "${fail_at}" == "rev-parse-tip" ]] && exit 1 ;;
  "rev-parse:refs/remotes/origin/freshness-check-"*)
    [[ "${fail_at}" == "rev-parse-local" ]] && exit 1 ;;
esac
case "$1" in
  merge-base|rev-list) [[ "${fail_at}" == "$1" ]] && exit 1 ;;
esac
case "$1" in
  fetch)
    # E2E_GIT_FETCH_FAIL=1 makes the fetch fail while the remote still has the
    # pull request ref, which is the guard's "could not answer" path.
    if [[ "${E2E_GIT_FETCH_FAIL:-0}" == "1" ]]; then exit 1; fi
    exit 0
    ;;
  update-ref|ls-remote) exit 0 ;;
  rev-parse)
    if [[ "$2" == "--short" ]]; then
      resolve "$3" | cut -c1-8
    else
      resolve "$2"
      printf '\n'
    fi
    ;;
  merge-base)
    if [[ "${E2E_GIT_STALE:-0}" == "1" ]]; then printf '%s\n' "${old}"
    else printf '%s\n' "${tip}"; fi
    ;;
  rev-list) printf '3\n' ;;
  log) printf 'ccccccc1 innocent\033[31mSPOOFED\033[0m\rsubject\ncccccc2 tab:\there\ncccccc3 fix: rebase onto the new base helper\n' ;;
  *) echo "unexpected git call: $*" >&2; exit 91 ;;
esac
SHIM
chmod +x "${E2E_DIR}/bin/git"

# Stand-in for assert-struct-literals-current.sh, which has its own suite
# against real git. Clean by default, so every case above is unaffected;
# E2E_STRUCT_RC and E2E_STRUCT_OUT drive the cases at the end.
cat >"${E2E_DIR}/bin/struct-guard" <<'SHIM'
#!/usr/bin/env bash
[[ -n "${FIXTURES:-}" ]] && echo "$*" >>"${FIXTURES}/struct-args.log"
[[ -n "${E2E_STRUCT_OUT:-}" ]] && printf '%s\n' "${E2E_STRUCT_OUT}"
exit "${E2E_STRUCT_RC:-0}"
SHIM
chmod +x "${E2E_DIR}/bin/struct-guard"

# Everything except the review body is held constant and clean: CI green,
# mergeState CLEAN, one COMMENTED review at head, zero inline comments, and a
# task comment saying the review for the head was posted. So the only thing
# that can move the verdict is the body -- or, in the cases below, one of the
# E2E_* overrides.
DONE_TASK_COMMENT="$(cat <<EOF
[{"user":{"login":"${BOT}"},"created_at":"2026-01-02T00:00:00Z",
  "body":"Review task queued.\n\nTask: t1\nCommit: ${SHA}\nModel: opus (effort high)\nExecutor: rp2\nStatus: done. Review posted."}]
EOF
)"

e2e() {
  local review_body="$1"
  shift
  local fx="${E2E_DIR}/fx"
  rm -rf "${fx}"
  mkdir -p "${fx}"
  local rollup="${E2E_ROLLUP:-}"
  if [[ -z "${rollup}" ]]; then
    rollup='[{"name":"ci","status":"COMPLETED","conclusion":"SUCCESS"}]'
  fi
  if [[ -n "${E2E_PR_VIEW:-}" ]]; then
    printf '%s\n' "${E2E_PR_VIEW}" >"${fx}/pr-view.json"
  else
    printf '{"state":"OPEN","mergeStateStatus":"CLEAN","statusCheckRollup":%s,"headRefOid":"%s"}\n' \
      "${rollup}" "${SHA}" >"${fx}/pr-view.json"
  fi
  : >"${fx}/calls.log"
  : >"${fx}/rules-path.log"
  : >"${fx}/fetch-args.log"
  printf '%s\n' "${E2E_REVIEWS:-$(printf '[{"user":{"login":"%s"},"state":"%s","commit_id":"%s","body":%s}]' \
    "${BOT}" "${E2E_REVIEW_STATE:-COMMENTED}" "${SHA}" "${review_body}")}" >"${fx}/reviews.json"
  printf '%s\n' "${E2E_ISSUE_COMMENTS:-${DONE_TASK_COMMENT}}" >"${fx}/issue-comments.json"
  printf '%s\n' "${E2E_REVIEW_COMMENTS:-[]}" >"${fx}/review-comments.json"
  # Branch rules in effect. Default: protection WITHOUT a merge queue, so the
  # stale-base refusal is the default behaviour every existing case expects.
  #
  # The default lives in a variable, not inline in the ${...:-} default: a
  # literal `}` inside the expansion closes it early, which silently produced
  # invalid JSON with the tail appended as literal text.
  local default_rules='[{"type":"pull_request"},{"type":"required_status_checks"}]'
  printf '%s\n' "${E2E_RULES:-$default_rules}" >"${fx}/rules.json"
  FIXTURES="${fx}" PATH="${E2E_DIR}/bin:${PATH}" \
    PR_REVIEW_STATUS_STRUCT_GUARD="${E2E_STRUCT_GUARD:-${E2E_DIR}/bin/struct-guard}" \
    bash "${E2E_SCRIPT:-$(dirname "$0")/pr-review-status.sh}" 908 "$@"
}

check_eq() {
  local name="$1" want="$2" got="$3"
  if [[ "${got}" == "${want}" ]]; then
    printf 'ok    %s\n' "${name}"
    passes=$((passes + 1))
  else
    printf 'FAIL  %s:\n  want: %s\n  got:  %s\n' "${name}" "${want}" "${got}"
    fails=$((fails + 1))
  fi
}

CLEAN_BODY_JSON='"Verdict: comment.\n\nI read the diff and the code around it.\n\nTask t1 on rp2, model opus, effort high."'
FINDING_BODY_JSON='"Verdict: comment.\n\nFindings outside the diff:\n- scripts/foo.sh:12 (major): the guard is inverted.\n\nTask t1 on rp2, model opus, effort high."'

clean_out="$(e2e "${CLEAN_BODY_JSON}")"
finding_out="$(e2e "${FINDING_BODY_JSON}")"
confirmed_out="$(e2e "${FINDING_BODY_JSON}" --confirm-addressed)"

# A body with no findings: no extra summary field, and the clean verdict.
check_eq "no findings: summary line carries no outside-diff field" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=1 pass/0 pending/0 fail | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0" \
  "$(printf '%s\n' "${clean_out}" | sed -n 1p)"
check_eq "no findings: verdict is clean" \
  "  -> clean: CI green, review at the current head with zero findings" \
  "$(printf '%s\n' "${clean_out}" | sed -n 2p)"
check_eq "no findings: merge command printed" \
  "  -> scripts/guards/assert-fresh-merge-base.sh 908 origin main && ALLOW_LITERAL_SHA=1 gh pr merge 908 --rebase --match-head-commit ${SHA}" \
  "$(printf '%s\n' "${clean_out}" | sed -n 3p)"

# The #908 regression: same PR, same green CI, same zero inline comments, one
# outside-diff finding in the body. It must be visible and it must block.
check_eq "outside-diff body finding: counted on the summary line" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=1 pass/0 pending/0 fail | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0 outside_diff_body_findings@head=1" \
  "$(printf '%s\n' "${finding_out}" | sed -n 1p)"
check_eq "outside-diff body finding: verdict is not clean" \
  "  -> 1 outside-diff finding(s) in the review BODY at head, not inline; read the body with \`ALLOW_LITERAL_SHA=1 gh api repos/NOFireAI/ravel/pulls/908/reviews --jq '.[] | select(.commit_id==\"${SHA}\") | .body'\`, then re-run with --confirm-addressed once each is fixed or answered" \
  "$(printf '%s\n' "${finding_out}" | sed -n 2p)"
check_eq "outside-diff body finding: no merge command offered" \
  "" \
  "$(printf '%s\n' "${finding_out}" | sed -n 3p)"

# --confirm-addressed overrides it, in the same shape as the inline branch.
check_eq "outside-diff body finding: --confirm-addressed clears it" \
  "  -> clean (operator confirmed all 1 outside-diff body finding(s) addressed): CI green, review at the current head" \
  "$(printf '%s\n' "${confirmed_out}" | sed -n 2p)"
check_eq "outside-diff body finding: --confirm-addressed prints the merge command" \
  "  -> scripts/guards/assert-fresh-merge-base.sh 908 origin main && ALLOW_LITERAL_SHA=1 gh pr merge 908 --rebase --match-head-commit ${SHA}" \
  "$(printf '%s\n' "${confirmed_out}" | sed -n 3p)"

# An inline comment blocks the same way, and names the other flag path.
E2E_REVIEW_COMMENTS="$(printf '[{"user":{"login":"%s"},"body":"the retry drops the error"}]' "${BOT}")"
inline_out="$(e2e "${CLEAN_BODY_JSON}")"
inline_confirmed_out="$(e2e "${CLEAN_BODY_JSON}" --confirm-addressed)"
unset E2E_REVIEW_COMMENTS

check_eq "inline comment: blocks until confirmed" \
  "  -> 1 inline review comment(s); read them, then re-run with --confirm-addressed once each is fixed or answered (the API cannot tell; see the header comment)" \
  "$(printf '%s\n' "${inline_out}" | sed -n 2p)"
check_eq "inline comment: --confirm-addressed clears it" \
  "  -> clean (operator confirmed all 1 inline comment(s) addressed): CI green, review at the current head" \
  "$(printf '%s\n' "${inline_confirmed_out}" | sed -n 2p)"

# --- no review at head: five states, five different next actions ---------
#
# Everything else in these fixtures stays clean, so the ONLY thing that moves
# the verdict is what the review and the task comment say. Under a check that
# only asked "is there a review object", four of these five read identically.

E2E_REVIEWS='[]'

E2E_ISSUE_COMMENTS='[]'
noask_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS

check_eq "nobody asked: summary says no task at head" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=1 pass/0 pending/0 fail | review: task@head=none reviews@head=0 last=none inline_comments=0" \
  "$(printf '%s\n' "${noask_out}" | sed -n 1p)"
check_eq "nobody asked: verdict says to post the trigger" \
  "  -> no review at head and nobody asked for one: comment \`@claude-fleet review\` on the PR (that exact body, arguments after \`review\` are parsed and an unrecognized word gets a confused reaction and no review)" \
  "$(printf '%s\n' "${noask_out}" | sed -n 2p)"
check_eq "nobody asked: no merge command offered" \
  "0" \
  "$(printf '%s\n' "${noask_out}" | grep -c 'gh pr merge')"

# Asked, but no task comment came back: the mention was malformed (a confused
# reaction and nothing else) or the app is not installed. Distinguishing this
# from "nobody asked" is the whole point -- the operator's next move differs.
E2E_ISSUE_COMMENTS='[{"user":{"login":"pmoust"},"body":"@claude-fleet review this PR carefully"}]'
malformed_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS

check_eq "asked but no task: verdict says the mention did not take" \
  "  -> 1 \`@claude-fleet review\` comment(s) and no task comment anywhere on this PR: if the last one is seconds old, the task comment lands within seconds, so re-run this; otherwise the mention was malformed (check for a confused reaction on it), the app is not installed here, or the bot is not receiving deliveries" \
  "$(printf '%s\n' "${malformed_out}" | sed -n 2p)"

# The most common state this script runs in, and the one it used to misdiagnose:
# the bot reviewed commit A, the author pushed B, so there is a trigger and a
# task comment but neither is for the head. One task comment anywhere proves the
# app is installed, the deliveries arrive and the trigger parses, so the answer
# is "ask again", not "the mention did not take".
E2E_ISSUE_COMMENTS="$(printf '[{"user":{"login":"pmoust"},"body":"@claude-fleet review"},{"user":{"login":"%s"},"body":"Review task queued.\\n\\nTask: t1\\nCommit: %s\\nModel: opus (effort high)\\nExecutor: rp2\\nStatus: done. Review posted."}]' "${BOT}" "${OTHER}")"
E2E_REVIEWS="$(printf '[{"user":{"login":"%s"},"state":"COMMENTED","commit_id":"%s","body":"Verdict: comment."}]' "${BOT}" "${OTHER}")"
headmoved_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS
# Back to the section-wide "no review anywhere" fixture this block borrowed.
E2E_REVIEWS='[]'

check_eq "head moved after the last request: says ask again, not malformed" \
  "  -> the head moved after the last review request (1 task comment(s) at earlier commits, none for ${SHA}): ask again with \`bin/agent-cli pr-review 908 --scope delta\` (posts \`@claude-fleet review delta\`; see the merge-fleet-result skill for when to ask for full), since a push never starts a review" \
  "$(printf '%s\n' "${headmoved_out}" | sed -n 2p)"
check_eq "head moved after the last request: no merge command offered" \
  "0" \
  "$(printf '%s\n' "${headmoved_out}" | grep -c 'gh pr merge')"

# A mention that is not the trigger. Without the word boundary after `review`,
# "@claude-fleet reviews are useful here" counted as somebody asking.
E2E_ISSUE_COMMENTS='[{"user":{"login":"pmoust"},"body":"@claude-fleet reviews are useful here"}]'
notatrigger_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS

check_eq "\"@claude-fleet reviews are useful\" is not a trigger" \
  "  -> no review at head and nobody asked for one: comment \`@claude-fleet review\` on the PR (that exact body, arguments after \`review\` are parsed and an unrecognized word gets a confused reaction and no review)" \
  "$(printf '%s\n' "${notatrigger_out}" | sed -n 2p)"

# The bot quoting the trigger in its own comment is not somebody asking.
E2E_ISSUE_COMMENTS="$(printf '[{"user":{"login":"%s"},"body":"Write @claude-fleet review to start a review."}]' "${BOT}")"
botquote_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS

check_eq "the bot quoting the trigger does not count as asking" \
  "  -> no review at head and nobody asked for one: comment \`@claude-fleet review\` on the PR (that exact body, arguments after \`review\` are parsed and an unrecognized word gets a confused reaction and no review)" \
  "$(printf '%s\n' "${botquote_out}" | sed -n 2p)"

E2E_ISSUE_COMMENTS="$(printf '[{"user":{"login":"%s"},"body":"Review task queued.\\n\\nTask: t1\\nCommit: %s\\nModel: opus (effort high)\\nExecutor: pending"}]' "${BOT}" "${SHA}")"
running_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS

check_eq "task running: verdict says wait" \
  "  -> review task for ${SHA} is queued or running; wait (the bot edits its task comment in place, and posts the review when the task finishes)" \
  "$(printf '%s\n' "${running_out}" | sed -n 2p)"

# The state that must never read as "wait": nothing retries a failed task, so a
# check that folded this into `running` waits forever.
E2E_ISSUE_COMMENTS="$(printf '[{"user":{"login":"%s"},"body":"Review task queued.\\n\\nTask: t1\\nCommit: %s\\nModel: opus (effort high)\\nExecutor: rp2\\nStatus: failed (setup). No review posted."}]' "${BOT}" "${SHA}")"
dead_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS

check_eq "task dead: verdict says re-trigger, not wait" \
  "  -> review task for ${SHA} went terminal with NO review posted; nothing will arrive, so re-trigger with \`@claude-fleet review\` (read the task comment for the failure class: \`gh api repos/NOFireAI/ravel/issues/908/comments --jq '.[] | select(.user.login==\"${BOT}\") | .body'\`)" \
  "$(printf '%s\n' "${dead_out}" | sed -n 2p)"
check_eq "task dead: no merge command offered" \
  "0" \
  "$(printf '%s\n' "${dead_out}" | grep -c 'gh pr merge')"

# The task says it posted a review and no review object is there. Whatever that
# is, it is not a merge: say so instead of clearing on the task comment alone.
donenoreview_out="$(e2e "${CLEAN_BODY_JSON}")"

check_eq "task done but no review object: verdict says check by hand" \
  "  -> the task comment for ${SHA} says the review was posted, but no review object at that commit is visible; check by hand before merging" \
  "$(printf '%s\n' "${donenoreview_out}" | sed -n 2p)"

E2E_ISSUE_COMMENTS="$(printf '[{"user":{"login":"%s"},"body":"Review task queued.\\n\\nTask: t1\\nCommit: %s\\nModel: opus (effort high)\\nExecutor: rp2\\nStatus: something new upstream."}]' "${BOT}" "${SHA}")"
unknown_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS

check_eq "task in an unrecognized state: verdict says read it by hand" \
  "  -> review task for ${SHA} is in an unrecognized state (unknown); read its task comment by hand before merging" \
  "$(printf '%s\n' "${unknown_out}" | sed -n 2p)"

# A review for an EARLIER commit is the case where the head moved after a
# review. It must not clear the head, and the count belongs on the line so the
# operator can tell it from "never reviewed".
E2E_REVIEWS="$(printf '[{"user":{"login":"%s"},"state":"COMMENTED","commit_id":"%s","body":"Verdict: comment."}]' "${BOT}" "${OTHER}")"
E2E_ISSUE_COMMENTS="$(printf '[{"user":{"login":"%s"},"body":"Review task queued.\\n\\nTask: t1\\nCommit: %s\\nModel: opus (effort high)\\nExecutor: rp2\\nStatus: done. Review posted."}]' "${BOT}" "${OTHER}")"
stalereview_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_REVIEWS E2E_ISSUE_COMMENTS

check_eq "review at an older commit: reported on the summary line" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=1 pass/0 pending/0 fail | review: task@head=none reviews@head=0 last=none inline_comments=0 reviews_at_older_commits=1" \
  "$(printf '%s\n' "${stalereview_out}" | sed -n 1p)"
check_eq "review at an older commit: does not clear the head" \
  "  -> the head moved after the last review request (1 task comment(s) at earlier commits, none for ${SHA}): ask again with \`bin/agent-cli pr-review 908 --scope delta\` (posts \`@claude-fleet review delta\`; see the merge-fleet-result skill for when to ask for full), since a push never starts a review" \
  "$(printf '%s\n' "${stalereview_out}" | sed -n 2p)"
check_eq "review at an older commit: the head-moved note is printed" \
  "     (1 review(s) exist at older commits; the head moved after them, so they do not cover it)" \
  "$(printf '%s\n' "${stalereview_out}" | sed -n 3p)"

# Proof this pins the rule rather than passing anyway: flip the single marked
# condition off, which leaves a check that clears on green CI alone, and the
# SAME unreviewed fixture must come back clean with a merge command.
FLIP_DIR="${E2E_DIR}/flip"
mkdir -p "${FLIP_DIR}"
ln -s "$(cd "$(dirname "$0")" && pwd)/lib" "${FLIP_DIR}/lib"
# The copy resolves its own script_dir, so the guard has to be reachable from
# there too; without this the flipped script cannot run the guard, reads that
# as a refusal, and the case proves nothing.
ln -s "$(cd "$(dirname "$0")" && pwd)/guards" "${FLIP_DIR}/guards"
sed 's/^elif .*# PROVE-FLIP$/elif false; then/' \
  "$(dirname "$0")/pr-review-status.sh" >"${FLIP_DIR}/pr-review-status.sh"
if grep -q '^elif false; then$' "${FLIP_DIR}/pr-review-status.sh"; then
  printf 'ok    %s\n' "prove: PROVE-FLIP line found and flipped"
  passes=$((passes + 1))
else
  printf 'FAIL  %s\n' "prove: PROVE-FLIP line found and flipped: sed did not match the marked line"
  fails=$((fails + 1))
fi

E2E_REVIEWS='[]' E2E_ISSUE_COMMENTS='[]' E2E_SCRIPT="${FLIP_DIR}/pr-review-status.sh"
flipped_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_REVIEWS E2E_ISSUE_COMMENTS E2E_SCRIPT

check_eq "prove: without the review conjunct, an unreviewed PR reads clean" \
  "  -> clean: CI green, review at the current head with zero findings" \
  "$(printf '%s\n' "${flipped_out}" | sed -n 2p)"
check_eq "prove: without it, the merge command is even offered" \
  "  -> scripts/guards/assert-fresh-merge-base.sh 908 origin main && ALLOW_LITERAL_SHA=1 gh pr merge 908 --rebase --match-head-commit ${SHA}" \
  "$(printf '%s\n' "${flipped_out}" | sed -n 3p)"

unset E2E_REVIEWS

# A review state that is neither APPROVED nor COMMENTED blocks. The bot never
# approves and never requests changes, so this catches a dismissed review or a
# human's CHANGES_REQUESTED, and it can only ever block, never clear.
E2E_REVIEW_STATE=DISMISSED
dismissed_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_REVIEW_STATE

check_eq "a DISMISSED review at head blocks" \
  "  -> the current-head review state is DISMISSED (need APPROVED or COMMENTED); not clean" \
  "$(printf '%s\n' "${dismissed_out}" | sed -n 2p)"

# COMMENTED is the bot's success state, so it must NOT be treated as "not
# approved, therefore not clean" -- the first e2e case above already proves
# that. APPROVED is accepted too.
E2E_REVIEW_STATE=APPROVED
approved_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_REVIEW_STATE

check_eq "an APPROVED review at head is also clean" \
  "  -> clean: CI green, review at the current head with zero findings" \
  "$(printf '%s\n' "${approved_out}" | sed -n 2p)"

# A HUMAN review at head, which is the half the state branch used to miss: both
# counts filtered on the bot login, so a maintainer's CHANGES_REQUESTED was
# invisible, and `protect-main` requires zero approvals, so mergeStateStatus
# stays CLEAN and nothing else caught it either. The bot's own COMMENTED review
# sits at the same head here, so only the human review can move the verdict.
E2E_REVIEWS="$(printf '[{"user":{"login":"%s"},"state":"COMMENTED","commit_id":"%s","body":"Verdict: comment."},{"user":{"login":"pmoust"},"state":"CHANGES_REQUESTED","commit_id":"%s","body":"not yet"}]' "${BOT}" "${SHA}" "${SHA}")"
human_cr_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_REVIEWS

check_eq "a human CHANGES_REQUESTED at head blocks" \
  "  -> the current-head review state is CHANGES_REQUESTED (need APPROVED or COMMENTED); not clean" \
  "$(printf '%s\n' "${human_cr_out}" | sed -n 2p)"
check_eq "a human review at head is counted on the summary line" \
  "1" \
  "$(printf '%s\n' "${human_cr_out}" | sed -n 1p | grep -c 'reviews@head_all_authors=2')"

# The mirror: a human COMMENTED after the bot leaves the PR clean, so the case
# above is not passing because any second review blocks.
E2E_REVIEWS="$(printf '[{"user":{"login":"%s"},"state":"COMMENTED","commit_id":"%s","body":"Verdict: comment."},{"user":{"login":"pmoust"},"state":"COMMENTED","commit_id":"%s","body":"agreed"}]' "${BOT}" "${SHA}" "${SHA}")"
human_comment_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_REVIEWS

check_eq "a human COMMENTED review at head does not block" \
  "  -> clean: CI green, review at the current head with zero findings" \
  "$(printf '%s\n' "${human_comment_out}" | sed -n 2p)"

# A human's INLINE findings live on the same endpoint as the bot's and are now
# counted with them; counting only the bot's hid them from the status line and
# from the blocking branch.
E2E_REVIEW_COMMENTS='[{"user":{"login":"pmoust"},"body":"this drops the error"}]'
human_inline_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_REVIEW_COMMENTS

check_eq "a human inline comment blocks until confirmed" \
  "  -> 1 inline review comment(s); read them, then re-run with --confirm-addressed once each is fixed or answered (the API cannot tell; see the header comment)" \
  "$(printf '%s\n' "${human_inline_out}" | sed -n 2p)"

# --- merge-base freshness end-to-end --------------------------------------
#
# Same clean fixture throughout; the only thing that moves is what git says
# about the base. The fresh direction is already covered by the very first e2e
# case, which comes back clean with a merge command, so these two cover the
# ways the check can refuse, and the third covers not being able to check.

# Exported, not just assigned: unlike E2E_ISSUE_COMMENTS, which e2e() reads
# itself, this one is read by the stand-in git two processes down.
export E2E_GIT_STALE=1
stale_base_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_STALE

check_eq "stale merge base: blocks a verdict that is otherwise clean" \
  "  -> merge base is behind origin/main; rebase and let CI re-run before merging" \
  "$(printf '%s\n' "${stale_base_out}" | sed -n 2p)"
check_eq "stale merge base: no merge command offered" \
  "0" \
  "$(printf '%s\n' "${stale_base_out}" | grep -c 'gh pr merge')"

# Issue #1758. The two halves of the same question: a base behind origin/main
# is a refusal only when nothing else will re-validate it. With a merge queue
# on the base branch the queue rebases the entry onto current main and runs
# full CI on the result, so the behind-ness is information and the merge
# command must still print. Without one, the refusal above stands.
QUEUE_RULES='[{"type":"pull_request"},{"type":"required_status_checks"},{"type":"merge_queue","parameters":{"merge_method":"REBASE"}}]'

export E2E_GIT_STALE=1
queued_out="$(E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_STALE

# Greps for `rebase` ANYWHERE in the block, not for one exact sentence. The
# first version of this looked for "rebase and let CI re-run before merging"
# while the guard's own closing line says "rebase onto origin/main and let CI
# re-run before merging" -- four words apart, so it counted 0 and passed while
# the block told the operator to rebase.
# Two separate properties, because one grep cannot tell the script's own advice
# from a commit's subject. The fixture's third unseen commit is deliberately
# subjected "fix: rebase onto the new base helper".
#
# (a) None of the script's OWN verdict lines (`  -> `) advises a rebase. The
#     merge command is excluded: its --rebase is the merge method, not advice.
#     The first version of this grepped one exact sentence four words off the
#     guard's wording, counted 0, and passed while the block advised a rebase.
check_eq "#1758 queue present: no verdict line advises a rebase" \
  "0" \
  "$(printf '%s\n' "${queued_out}" | grep '^  -> ' | grep -v 'gh pr merge' | grep -ci 'rebase')"
# (b) The guard's own trailing advisory is gone, tested by SHAPE rather than by
#     wording: the last line of the embedded note must be an unseen-commit line,
#     not prose. Re-embedding the guard output puts its advisory there instead.
check_eq "#1758 queue present: the note ends on a commit, not on advice" \
  "1" \
  "$(printf '%s\n' "${queued_out}" | grep '^     ' | tail -1 | grep -cE '^ +[0-9a-f]{7,} ')"

# The filter that removes the guard's advisory must not remove a COMMIT whose
# subject happens to say the same thing. cccccc3's subject is
# "fix: rebase onto the new base helper" precisely so an unanchored filter
# would drop it -- hiding the commit an operator most needs to scrutinise
# while the header above still counts it.
check_eq "#1758 queue present: every unseen commit survives the advisory filter" \
  "3" \
  "$(printf '%s\n' "${queued_out}" | grep -cE 'ccccccc1|cccccc2|cccccc3')"
check_eq "#1758 queue present: the merge command is offered, pinned to the head" \
  "  -> ALLOW_LITERAL_SHA=1 gh pr merge 908 --rebase --match-head-commit ${SHA}" \
  "$(printf '%s\n' "${queued_out}" | grep '^  -> ALLOW_LITERAL_SHA=1 gh pr merge')"
# The landing-loop revert detector CLAUDE.md names survives: the unseen commits
# are still printed, and the reader is still told to look at them.
check_eq "#1758 queue present: the unseen commits are still reported" \
  "1" \
  "$(printf '%s\n' "${queued_out}" | grep -c 'information, not a blocker')"
check_eq "#1758 queue present: the reader is still pointed at an unrecognised base" \
  "1" \
  "$(printf '%s\n' "${queued_out}" | grep -c 'do not recognise')"
# The printed command must NOT re-run the guard, which would refuse on exactly
# the behind-ness the queue handles. That was the bug.
# Anchored on CONTENT, not on the line start. The first version grepped
# `^  -> gh pr merge` and then counted `assert-fresh-merge-base` within it;
# restoring the guard prefix changes that line to `  -> scripts/guards/...`,
# which no longer matches the anchor, so the inner grep counted 0 on empty
# input and the case passed under the exact revert it names.
check_eq "#1758 queue present: the guard is not re-run anywhere in the output" \
  "0" \
  "$(printf '%s\n' "${queued_out}" | grep -c 'assert-fresh-merge-base')"

# Fails closed. A queue is only believed when the rules were actually read; a
# guard that could not run at all still blocks even with a queue, because
# "could not check" is not "fresh".
export E2E_GIT_STALE=1 E2E_GIT_FAIL_AT=rev-list
queue_unreadable_guard_out="$(E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_STALE E2E_GIT_FAIL_AT
check_eq "#1758 queue present but the guard could not run: still blocks" \
  "1" \
  "$(printf '%s\n' "${queue_unreadable_guard_out}" | grep -c 'could not check merge-base freshness')"

# Laziness. The freshness check is reached from the verdict chain, not computed
# ahead of it, so a pull request an earlier branch answers costs no fetch and
# no rules call. Asserting the calls that must NOT happen, because the version
# that computed this eagerly passed every other test in this file.
closed_pr_json='{"state":"MERGED","mergeStateStatus":"UNKNOWN","statusCheckRollup":[{"name":"ci","status":"COMPLETED","conclusion":"SUCCESS"}],"headRefOid":"'"${SHA}"'"}'
export E2E_GIT_STALE=1
closed_out="$(E2E_PR_VIEW="${closed_pr_json}" e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_STALE
check_eq "#1758 a closed PR is answered without touching git or the rules API" \
  "0" \
  "$(cat "${E2E_DIR}/fx/calls.log" 2>/dev/null | wc -l | tr -d ' ')"
check_eq "#1758 a closed PR still gets its own verdict" \
  "  -> PR is MERGED, not open; nothing to merge" \
  "$(printf '%s\n' "${closed_out}" | sed -n 2p)"

# "Could not ask" is not "there is no queue". Both block, which is the safe
# direction, but only one of them is a diagnosis the operator can act on: a
# failed rules lookup must not hand back the pre-#1758 advice looking exactly
# like the ordinary no-queue path. Neither failure path was pinned before.
export E2E_GIT_STALE=1
rules_api_down_out="$(E2E_RULES="GH_FAILS" e2e "${CLEAN_BODY_JSON}")"
rules_unparseable_out="$(E2E_RULES="not json at all" e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_STALE
for pair in "rules_api_down:${rules_api_down_out}" "rules_unparseable:${rules_unparseable_out}"; do
  name="${pair%%:*}"; out="${pair#*:}"
  check_eq "#1758 ${name}: the stale base still blocks" \
    "1" \
    "$(printf '%s\n' "${out}" | grep -c 'merge base is behind origin/main')"
  check_eq "#1758 ${name}: and says the queue check did not answer" \
    "1" \
    "$(printf '%s\n' "${out}" | grep -c 'could not read the base branch.s rules')"
  check_eq "#1758 ${name}: no merge command is offered" \
    "0" \
    "$(printf '%s\n' "${out}" | grep -c 'gh pr merge')"
done

# base_ref: the point of reading baseRefName is asking about the PR's OWN base,
# which no case exercised because the fixture never carried the field and the
# shim matched any path. Assert the branch actually asked about.
main_base_json='{"state":"OPEN","mergeStateStatus":"CLEAN","statusCheckRollup":[{"name":"ci","status":"COMPLETED","conclusion":"SUCCESS"}],"headRefOid":"'"${SHA}"'","baseRefName":"main"}'
slash_base_json='{"state":"OPEN","mergeStateStatus":"CLEAN","statusCheckRollup":[{"name":"ci","status":"COMPLETED","conclusion":"SUCCESS"}],"headRefOid":"'"${SHA}"'","baseRefName":"release/1.2"}'
export E2E_GIT_STALE=1
E2E_PR_VIEW="${main_base_json}" E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}" >/dev/null
main_path="$(cat "${E2E_DIR}/fx/rules-path.log")"
E2E_PR_VIEW="${slash_base_json}" E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}" >/dev/null
slash_path="$(cat "${E2E_DIR}/fx/rules-path.log")"
unset E2E_GIT_STALE
check_eq "#1758 base_ref: asks about the PR's own base branch" \
  "repos/NOFireAI/ravel/rules/branches/main" \
  "${main_path}"
# A branch name with a slash must be encoded, or the request addresses a
# different path entirely and 404s, which would read as "no queue".
check_eq "#1758 base_ref: a slash in the branch name is encoded" \
  "repos/NOFireAI/ravel/rules/branches/release%2F1.2" \
  "${slash_path}"

# The guard must measure against the PR's OWN base, or the two halves of the
# verdict are about different branches: the note would say "behind origin/main"
# while the queue being consulted is the one on release/1.2.
export E2E_GIT_STALE=1
E2E_PR_VIEW="${slash_base_json}" E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}" >/dev/null
slash_fetch="$(cat "${E2E_DIR}/fx/fetch-args.log")"
unset E2E_GIT_STALE
check_eq "#1758 base_ref: the freshness guard measures against the PR's base" \
  "1" \
  "$(printf '%s\n' "${slash_fetch}" | grep -c 'release/1.2')"

# A queue plus a base that is fresh AT CHECK TIME. The prefix would refuse the
# moment main moves between this check and the operator running the line, which
# is the pre-#1758 refusal reached through the fresh path rather than the stale
# one. No case covered this: every other queue case runs with a stale base.
fresh_queue_out="$(E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}")"
check_eq "#1758 queue + fresh base: the merge command carries no guard prefix" \
  "0" \
  "$(printf '%s\n' "${fresh_queue_out}" | grep -c 'assert-fresh-merge-base')"
check_eq "#1758 queue + fresh base: the pinned merge command is still offered" \
  "  -> ALLOW_LITERAL_SHA=1 gh pr merge 908 --rebase --match-head-commit ${SHA}" \
  "$(printf '%s\n' "${fresh_queue_out}" | grep '^  -> ALLOW_LITERAL_SHA=1 gh pr merge')"
# No queue and a fresh base keeps the prefix: that is the case it is for.
noqueue_fresh_out="$(e2e "${CLEAN_BODY_JSON}")"
check_eq "#1758 no queue + fresh base: the guard prefix stays" \
  "1" \
  "$(printf '%s\n' "${noqueue_fresh_out}" | grep -c 'assert-fresh-merge-base')"

# Every operator-facing mention of the base branch names the PR's OWN base, not
# a hardcoded main. Four sites had to agree: the internal guard call, the two
# behind-notes, and the printed command. A release/1.2 PR with no queue.
slash_noqueue_out="$(E2E_PR_VIEW="${slash_base_json}" e2e "${CLEAN_BODY_JSON}")"
check_eq "#1758 non-main base: the printed guard command names that base" \
  "  -> scripts/guards/assert-fresh-merge-base.sh 908 origin release/1.2 && ALLOW_LITERAL_SHA=1 gh pr merge 908 --rebase --match-head-commit ${SHA}" \
  "$(printf '%s\n' "${slash_noqueue_out}" | grep '^  -> scripts/guards/')"
export E2E_GIT_STALE=1
slash_stale_noqueue_out="$(E2E_PR_VIEW="${slash_base_json}" e2e "${CLEAN_BODY_JSON}")"
slash_stale_queue_out="$(E2E_PR_VIEW="${slash_base_json}" E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_STALE
check_eq "#1758 non-main base: the refusal names that base" \
  "  -> merge base is behind origin/release/1.2; rebase and let CI re-run before merging" \
  "$(printf '%s\n' "${slash_stale_noqueue_out}" | grep 'merge base is behind')"
check_eq "#1758 non-main base: the queue note names that base, not main" \
  "0" \
  "$(printf '%s\n' "${slash_stale_queue_out}" | grep '^  -> base is behind' | grep -c 'origin/main')"

# A failed rules lookup on the FRESH path. Blocking is right either way, but
# the operator must be able to tell a failed lookup from an ordinary no-queue
# repository, or they copy a guard-prefixed command believing no queue exists.
# The existing rules_api_down / rules_unparseable cases all run stale, so this
# path had no coverage.
fresh_api_down_out="$(E2E_RULES="GH_FAILS" e2e "${CLEAN_BODY_JSON}")"
fresh_unparseable_out="$(E2E_RULES="not json at all" e2e "${CLEAN_BODY_JSON}")"
for pair in "fresh_api_down:${fresh_api_down_out}" "fresh_unparseable:${fresh_unparseable_out}"; do
  name="${pair%%:*}"; out="${pair#*:}"
  check_eq "#1758 ${name}: the guard prefix stays" \
    "1" \
    "$(printf '%s\n' "${out}" | grep -c 'assert-fresh-merge-base')"
  check_eq "#1758 ${name}: and says the queue check did not answer" \
    "1" \
    "$(printf '%s\n' "${out}" | grep -c 'could not read the base branch.s rules')"
done

# One rules lookup per invocation. The memoisation has no path reaching both
# call sites today, so this pins the property rather than the mechanism: if a
# third caller is ever added, this is what keeps it to one call.
export E2E_GIT_STALE=1
E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}" >/dev/null
unset E2E_GIT_STALE
check_eq "#1758 the base branch's rules are read at most once per run" \
  "1" \
  "$(grep -c 'gh rules' "${E2E_DIR}/fx/calls.log")"

# A non-CLEAN mergeState with a stale base and a queue. base_stale_blocks lets
# the chain fall through, so this branch answers instead of the clean one, and
# the unseen-commit list must survive: an operator told to verify by hand is
# otherwise verifying without the landing-loop detector.
blocked_json='{"state":"OPEN","mergeStateStatus":"BLOCKED","statusCheckRollup":[{"name":"ci","status":"COMPLETED","conclusion":"SUCCESS"}],"headRefOid":"'"${SHA}"'","baseRefName":"main"}'
export E2E_GIT_STALE=1
blocked_out="$(E2E_PR_VIEW="${blocked_json}" E2E_RULES="${QUEUE_RULES}" e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_STALE
check_eq "#1758 queue + BLOCKED + stale: still says mergeState is the problem" \
  "1" \
  "$(printf '%s\n' "${blocked_out}" | grep -c 'mergeState is BLOCKED')"
check_eq "#1758 queue + BLOCKED + stale: the unseen commits survive" \
  "3" \
  "$(printf '%s\n' "${blocked_out}" | grep -cE 'ccccccc1|cccccc2|cccccc3')"
check_eq "#1758 queue + BLOCKED + stale: no merge command is offered" \
  "0" \
  "$(printf '%s\n' "${blocked_out}" | grep -c 'gh pr merge')"
# The stand-in git puts an escape sequence and a carriage return in the first
# unseen subject. Both must be gone by the time the text is printed: a subject
# is attacker-controlled and this output is what the operator reads before
# deciding to merge.
check_eq "stale merge base: printed commit subjects carry no control bytes" \
  "0" \
  "$(printf '%s' "${stale_base_out}" | LC_ALL=C tr -cd '\000-\010\013-\037\177' | wc -c | tr -d ' ')"
# The other half of the filter's claim. Counting bytes in the complement of the
# code's own delete set cannot see a set that is too WIDE, and a set eating tab
# and newline would flatten this listing into one line while still passing the
# count above. So: the tab in the second stub subject survives, and the three
# subjects are still three prefixed lines.
check_eq "stale merge base: the filter keeps tab" \
  "1" \
  "$(printf '%s' "${stale_base_out}" | LC_ALL=C grep -cF "$(printf 'tab:\there')")"
check_eq "stale merge base: one prefixed line per unseen commit" \
  "3" \
  "$(printf '%s\n' "${stale_base_out}" | grep -c '^ \{1,\}c\{1,\}[123] ')"

# A guard that cannot run at all must not be reported as a stale base: one is
# fixed by rebasing and the other by fixing the checkout, and the headline is
# the line the operator acts on.
NOGUARD_DIR="${E2E_DIR}/noguard"
mkdir -p "${NOGUARD_DIR}"
ln -s "$(cd "$(dirname "$0")" && pwd)/lib" "${NOGUARD_DIR}/lib"
cp "$(dirname "$0")/pr-review-status.sh" "${NOGUARD_DIR}/pr-review-status.sh"
E2E_SCRIPT="${NOGUARD_DIR}/pr-review-status.sh"
noguard_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_SCRIPT

check_eq "a guard that cannot run is not reported as a stale base" \
  "  -> could not check merge-base freshness (guard exit 127); check by hand before merging" \
  "$(printf '%s\n' "${noguard_out}" | sed -n 2p)"

# The guard's own half of that contract: 2 for a question it cannot answer, and
# 1 kept for the stale verdict. The case above only exercises bash's 127 for a
# missing file, which the guard never reaches, so without these two the guard
# could go back to exiting 1 on every internal failure unnoticed.
guard_direct_rc=0
"$(dirname "$0")/guards/assert-fresh-merge-base.sh" not-a-number >/dev/null 2>&1 \
  || guard_direct_rc=$?
check_eq "the guard exits 2 on an argument it cannot use" \
  "2" \
  "${guard_direct_rc}"

export E2E_GIT_FETCH_FAIL=1
fetchfail_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_FETCH_FAIL

check_eq "a fetch that fails is reported as could-not-check, not as behind" \
  "  -> could not check merge-base freshness (guard exit 2); check by hand before merging" \
  "$(printf '%s\n' "${fetchfail_out}" | sed -n 2p)"
# And which diagnostic it chose: the guard asks the remote whether the pull
# request ref exists at all, and reporting "no such pull request" for a fetch
# that merely failed sends the operator somewhere else entirely.
check_eq "a fetch that fails says so, rather than blaming the pull request" \
  "     git fetch origin (main, refs/pull/908/head) failed" \
  "$(printf '%s\n' "${fetchfail_out}" | sed -n 3p)"

# The guard's remaining internal failure paths, one at a time, so that a revert
# of any single `exit 2` in it shows up as a verdict of "behind" here. Without
# these only two of its seven such sites are pinned.
for failing_call in rev-parse-tip rev-parse-local merge-base; do
  export E2E_GIT_FAIL_AT="${failing_call}"
  failed_call_out="$(e2e "${CLEAN_BODY_JSON}")"
  unset E2E_GIT_FAIL_AT
  check_eq "a failing ${failing_call} is reported as could-not-check" \
    "  -> could not check merge-base freshness (guard exit 2); check by hand before merging" \
    "$(printf '%s\n' "${failed_call_out}" | sed -n 2p)"
done

# rev-list runs only after the base is known to be behind, so this one needs
# the stale mode too.
export E2E_GIT_STALE=1 E2E_GIT_FAIL_AT=rev-list
revlist_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_GIT_STALE E2E_GIT_FAIL_AT
check_eq "a failing rev-list is reported as could-not-check" \
  "  -> could not check merge-base freshness (guard exit 2); check by hand before merging" \
  "$(printf '%s\n' "${revlist_out}" | sed -n 2p)"

# The caller pins the guard to its own checkout with a `cd`, and that `cd`
# failing is its own outcome rather than a stale base: left bare in the `&&` it
# exits 1, the code reserved for "behind", and the operator is told to rebase
# over a guard that never ran. Reaching it needs the script's directory to
# disappear after the last thing the script reads from there, which is the
# outside-diff jq filter, so this jq passes every call through to the real one
# and removes the tree once that filter has been served.
VANISH_DIR="${E2E_DIR}/vanish"
mkdir -p "${VANISH_DIR}/scripts" "${VANISH_DIR}/bin"
ln -s "$(cd "$(dirname "$0")" && pwd)/lib" "${VANISH_DIR}/scripts/lib"
ln -s "$(cd "$(dirname "$0")" && pwd)/guards" "${VANISH_DIR}/scripts/guards"
cp "$(dirname "$0")/pr-review-status.sh" "${VANISH_DIR}/scripts/pr-review-status.sh"
REAL_JQ="$(command -v jq)"
cat >"${VANISH_DIR}/bin/jq" <<SHIM
#!/usr/bin/env bash
"${REAL_JQ}" "\$@"
rc=\$?
case "\$*" in
  *fleet-review-outside-diff.jq*) rm -rf "${VANISH_DIR}/scripts" ;;
esac
exit \$rc
SHIM
chmod +x "${VANISH_DIR}/bin/jq"

vanished_out="$(E2E_SCRIPT="${VANISH_DIR}/scripts/pr-review-status.sh" \
  PATH="${VANISH_DIR}/bin:${PATH}" e2e "${CLEAN_BODY_JSON}")"

check_eq "a cd that fails is reported as could-not-check, not as behind" \
  "  -> could not check merge-base freshness (guard exit 2); check by hand before merging" \
  "$(printf '%s\n' "${vanished_out}" | sed -n 2p)"

# The usage path, which no e2e case can reach because the caller always passes
# the pull request number it was given.
guard_noarg_rc=0
"$(dirname "$0")/guards/assert-fresh-merge-base.sh" >/dev/null 2>&1 || guard_noarg_rc=$?
check_eq "the guard exits 2 when given no argument at all" \
  "2" \
  "${guard_noarg_rc}"

# --- skipped checks are not passes -------------------------------------
#
# A path-filtered pull request (a docs-only change, say) comes back with every
# required check COMPLETED/SKIPPED. GitHub treats that as satisfying the
# ruleset, so the merge is allowed and nothing here should block it -- but
# folding those into the pass count reported "19 pass" for a pull request on
# which nothing ran, which is what an operator reads as "the suite covered
# this change".

E2E_ROLLUP='[{"name":"check","status":"COMPLETED","conclusion":"SKIPPED"},{"name":"lint","status":"COMPLETED","conclusion":"SKIPPED"}]'
all_skipped_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ROLLUP

check_eq "all checks skipped: counted as skipped, not as passes" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=0 pass/0 pending/0 fail/2 skipped | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0" \
  "$(printf '%s\n' "${all_skipped_out}" | sed -n 1p)"
check_eq "all checks skipped: the verdict does not claim CI green" \
  "  -> clean: every check skipped, nothing ran, review at the current head with zero findings" \
  "$(printf '%s\n' "${all_skipped_out}" | sed -n 2p)"
check_eq "all checks skipped: the merge command is still offered" \
  "  -> scripts/guards/assert-fresh-merge-base.sh 908 origin main && ALLOW_LITERAL_SHA=1 gh pr merge 908 --rebase --match-head-commit ${SHA}" \
  "$(printf '%s\n' "${all_skipped_out}" | sed -n 3p)"

# The mirror: one real pass beside one skip still says CI green, so the case
# above is not passing because the phrase changed unconditionally.
E2E_ROLLUP='[{"name":"check","status":"COMPLETED","conclusion":"SUCCESS"},{"name":"k8s","status":"COMPLETED","conclusion":"SKIPPED"}]'
mixed_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ROLLUP

check_eq "one pass beside one skip: both counted, separately" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=1 pass/0 pending/0 fail/1 skipped | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0" \
  "$(printf '%s\n' "${mixed_out}" | sed -n 1p)"
check_eq "one pass beside one skip: the verdict still says CI green" \
  "  -> clean: CI green, review at the current head with zero findings" \
  "$(printf '%s\n' "${mixed_out}" | sed -n 2p)"

# A check that ran twice on the same head (a re-run, or a fresh suite after the
# pull request was closed and reopened) counts once, by its newest run. The
# older cancelled sql run must not hold back the newer success, and in the
# other direction a newer failure must not hide behind an older success.
E2E_ROLLUP='[{"name":"sql","workflowName":"ci","status":"COMPLETED","conclusion":"CANCELLED","startedAt":"2026-10-20T17:57:40Z"},{"name":"sql","workflowName":"ci","status":"COMPLETED","conclusion":"SUCCESS","startedAt":"2026-10-20T18:52:55Z"},{"name":"lint","workflowName":"ci","status":"COMPLETED","conclusion":"SUCCESS","startedAt":"2026-10-20T18:52:55Z"}]'
rerun_ok_out="$(e2e "${CLEAN_BODY_JSON}")"
E2E_ROLLUP='[{"name":"sql","workflowName":"ci","status":"COMPLETED","conclusion":"FAILURE","startedAt":"2026-10-20T18:52:55Z"},{"name":"sql","workflowName":"ci","status":"COMPLETED","conclusion":"SUCCESS","startedAt":"2026-10-20T17:57:40Z"}]'
rerun_fail_out="$(e2e "${CLEAN_BODY_JSON}")"
E2E_ROLLUP='[{"name":"sql","workflowName":"ci","status":"COMPLETED","conclusion":"SUCCESS","startedAt":"2026-10-20T18:52:55Z"},{"name":"sql","workflowName":"nightly","status":"COMPLETED","conclusion":"FAILURE","startedAt":"2026-10-20T17:57:40Z"}]'
rerun_two_workflows_out="$(e2e "${CLEAN_BODY_JSON}")"
E2E_ROLLUP='[{"name":"sql","workflowName":"ci","status":"COMPLETED","conclusion":"SUCCESS","startedAt":"2026-10-20T18:52:55Z"},{"name":"sql","workflowName":"ci","status":"QUEUED","conclusion":null,"startedAt":null}]'
rerun_queued_out="$(e2e "${CLEAN_BODY_JSON}")"
E2E_ROLLUP='[{"context":"dco","state":"PENDING"},{"context":"dco","state":"SUCCESS"}]'
context_pending_first_out="$(e2e "${CLEAN_BODY_JSON}")"
unset E2E_ROLLUP

check_eq "superseded run: an older cancelled run under a newer success counts once, as a pass" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=2 pass/0 pending/0 fail | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0" \
  "$(printf '%s\n' "${rerun_ok_out}" | sed -n 1p)"
check_eq "superseded run: the verdict is clean" \
  "  -> clean: CI green, review at the current head with zero findings" \
  "$(printf '%s\n' "${rerun_ok_out}" | sed -n 2p)"
check_eq "superseded run: a newer failure over an older success counts as a failure" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=0 pass/0 pending/1 fail (sql) | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0" \
  "$(printf '%s\n' "${rerun_fail_out}" | sed -n 1p)"
check_eq "superseded run: same job name in two workflows is two checks" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=1 pass/0 pending/1 fail (sql) | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0" \
  "$(printf '%s\n' "${rerun_two_workflows_out}" | sed -n 1p)"
check_eq "superseded run: a queued re-run with no startedAt reads as pending, not as the older pass" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=0 pass/1 pending/0 fail | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0" \
  "$(printf '%s\n' "${rerun_queued_out}" | sed -n 1p)"
check_eq "superseded run: a pending status context outranks a settled one listed after it" \
  "PR #908 @ ${SHA}: state=OPEN mergeState=CLEAN CI=0 pass/1 pending/0 fail | review: task@head=done reviews@head=1 last=COMMENTED inline_comments=0" \
  "$(printf '%s\n' "${context_pending_first_out}" | sed -n 1p)"

# The post-fork shape guard (issue #2811) sits last before the merge line. A
# hit refuses the merge line outright; a guard that could not answer prints a
# warning but keeps the line, since "could not check" is not "clean" and must
# not hide the command either.
STRUCT_HIT="guard:   src/server/audit.rs: struct ServerConfig literal (line 2; changed on origin/main by ab46fe9 feat(server): audit wiring (#2809))"
MERGE_LINE="  -> scripts/guards/assert-fresh-merge-base.sh 908 origin main && ALLOW_LITERAL_SHA=1 gh pr merge 908 --rebase --match-head-commit ${SHA}"

struct_clean_out="$(e2e "${CLEAN_BODY_JSON}")"
check_eq "shape guard: asked about the pull request head against origin/<base>" \
  "refs/pull/908/head origin/main" "$(cat "${E2E_DIR}/fx/struct-args.log")"
check_eq "shape guard clean: output is the clean verdict and the merge line, nothing more" \
  "$(printf '%s\n%s' "  -> clean: CI green, review at the current head with zero findings" "${MERGE_LINE}")" \
  "$(printf '%s\n' "${struct_clean_out}" | sed -n '2,$p')"

struct_hit_out="$(E2E_STRUCT_RC=1 E2E_STRUCT_OUT="${STRUCT_HIT}" e2e "${CLEAN_BODY_JSON}")"
check_eq "shape guard exit 1: refuses with the rebase advice" \
  "  -> code landed on origin/main after this PR forked still uses a shape the PR changes; rebase onto origin/main, update the site, and let CI re-run before merging" \
  "$(printf '%s\n' "${struct_hit_out}" | sed -n 2p)"
check_eq "shape guard exit 1: prints the guard's finding" \
  "       src/server/audit.rs: struct ServerConfig literal (line 2; changed on origin/main by ab46fe9 feat(server): audit wiring (#2809))" \
  "$(printf '%s\n' "${struct_hit_out}" | sed -n 3p)"
check_eq "shape guard exit 1: no merge line" \
  "0" "$(printf '%s\n' "${struct_hit_out}" | grep -c 'gh pr merge' || true)"
# Catches: a refusal that never names the override.
check_eq "shape guard exit 1: points at the override, last" \
  "  -> if every site above is verified by hand as a false positive, re-run with ALLOW_STALE_SHAPE_SITES=1" \
  "$(printf '%s\n' "${struct_hit_out}" | sed -n '$p')"

# ALLOW_STALE_SHAPE_SITES=1 lets a hit through to the merge line. Catches: the
# variable ignored (no merge line), the hits dropped once overridden, and the
# override reported as a could-not-check warning.
struct_override_out="$(ALLOW_STALE_SHAPE_SITES=1 E2E_STRUCT_RC=1 E2E_STRUCT_OUT="${STRUCT_HIT}" e2e "${CLEAN_BODY_JSON}")"
check_eq "shape guard exit 1 overridden: the clean verdict, the note, the hits, the merge line" \
  "$(printf '%s\n%s\n%s\n%s' \
    "  -> clean: CI green, review at the current head with zero findings" \
    "  -> NOTE: the shape guard's refusal was overridden with ALLOW_STALE_SHAPE_SITES=1; these are the sites it reported:" \
    "       src/server/audit.rs: struct ServerConfig literal (line 2; changed on origin/main by ab46fe9 feat(server): audit wiring (#2809))" \
    "${MERGE_LINE}")" \
  "$(printf '%s\n' "${struct_override_out}" | sed -n '2,$p')"
# Catches: the note printed whenever the variable is set, hit or not.
struct_override_clean_out="$(ALLOW_STALE_SHAPE_SITES=1 e2e "${CLEAN_BODY_JSON}")"
check_eq "shape guard clean with the override set: output unchanged" \
  "${struct_clean_out}" "${struct_override_clean_out}"

# A merge queue does not lift it: the queue's rebase is where the break shows.
struct_queue_out="$(E2E_RULES="${QUEUE_RULES}" E2E_STRUCT_RC=1 E2E_STRUCT_OUT="${STRUCT_HIT}" e2e "${CLEAN_BODY_JSON}")"
check_eq "shape guard exit 1 under a merge queue: no merge line" \
  "0" "$(printf '%s\n' "${struct_queue_out}" | grep -c 'gh pr merge' || true)"

struct_err_out="$(E2E_STRUCT_RC=2 E2E_STRUCT_OUT="guard: git fetch origin main failed" e2e "${CLEAN_BODY_JSON}")"
check_eq "shape guard exit 2: warns" \
  "  -> WARNING: could not check for post-fork struct literals and call sites (guard exit 2), which is not the same as none; check by hand before running the merge line" \
  "$(printf '%s\n' "${struct_err_out}" | sed -n 3p)"
check_eq "shape guard exit 2: prints the guard's output" \
  "     git fetch origin main failed" "$(printf '%s\n' "${struct_err_out}" | sed -n 4p)"
check_eq "shape guard exit 2: the merge line is still printed, last" \
  "${MERGE_LINE}" "$(printf '%s\n' "${struct_err_out}" | sed -n '$p')"

# A checkout behind the commit that added the guard has no such file: 127 from
# the shell, which must read as could-not-check, never as clean or as a hit.
struct_missing_out="$(E2E_STRUCT_GUARD="${E2E_DIR}/no-such-guard" e2e "${CLEAN_BODY_JSON}")"
check_eq "shape guard missing: warns with exit 127" \
  "  -> WARNING: could not check for post-fork struct literals and call sites (guard exit 127), which is not the same as none; check by hand before running the merge line" \
  "$(printf '%s\n' "${struct_missing_out}" | sed -n 3p)"
check_eq "shape guard missing: the merge line is still printed, last" \
  "${MERGE_LINE}" "$(printf '%s\n' "${struct_missing_out}" | sed -n '$p')"

# --- lib/fleet-review-unstructured.jq and the refusal it drives ----------
#
# A review the bot could not parse has no findings list and no inline comments,
# so every count reads zero. The negative cases come first: a filter that said
# true for everything would refuse every clean review, and the e2e cases below
# would not notice.

UNSTRUCTURED_LINE='Review task finished without a structured result (no ```json block in final message). Raw tail follows.'
UNSTRUCTURED_BODY_JSON="$(printf '%s\n\nLet me check one more file.' "${UNSTRUCTURED_LINE}" | jq -Rs .)"

check_unstructured "no reviews at all is false" false '[]'
check_unstructured "a structured review at the commit is false" false "$(printf '[{"user":{"login":"%s"},"commit_id":"%s","body":"Verdict: comment."}]' "${BOT}" "${SHA}")"
check_unstructured "the marker at another commit is false" false "$(printf '[{"user":{"login":"%s"},"commit_id":"%s","body":%s}]' "${BOT}" "${OTHER}" "${UNSTRUCTURED_BODY_JSON}")"
check_unstructured "the marker from a human is false" false "$(printf '[{"user":{"login":"pmoust"},"commit_id":"%s","body":%s}]' "${SHA}" "${UNSTRUCTURED_BODY_JSON}")"
check_unstructured "the marker quoted inside a body is false" false "$(printf '[{"user":{"login":"%s"},"commit_id":"%s","body":"Verdict: comment. An earlier run said Review task finished without a structured result."}]' "${BOT}" "${SHA}")"
check_unstructured "a null body is false" false "$(printf '[{"user":{"login":"%s"},"commit_id":"%s","body":null}]' "${BOT}" "${SHA}")"
check_unstructured "a later structured review of the commit supersedes it" false "$(printf '[{"user":{"login":"%s"},"commit_id":"%s","body":%s},{"user":{"login":"%s"},"commit_id":"%s","body":"Verdict: comment."}]' "${BOT}" "${SHA}" "${UNSTRUCTURED_BODY_JSON}" "${BOT}" "${SHA}")"
check_unstructured "the marker on the last bot review at the commit is true" true "$(printf '[{"user":{"login":"%s"},"commit_id":"%s","body":%s}]' "${BOT}" "${SHA}" "${UNSTRUCTURED_BODY_JSON}")"
check_unstructured "a later unparsed review overrides an earlier structured one" true "$(printf '[{"user":{"login":"%s"},"commit_id":"%s","body":"Verdict: comment."},{"user":{"login":"%s"},"commit_id":"%s","body":%s}]' "${BOT}" "${SHA}" "${BOT}" "${SHA}" "${UNSTRUCTURED_BODY_JSON}")"

UNSTRUCTURED_REFUSAL="  -> the last review at head finished without a structured result, so its zero findings mean nothing; read its body, and re-trigger with \`@claude-fleet review\` unless it is a complete review (then re-run with ALLOW_UNSTRUCTURED_REVIEW=1)"

unstructured_out="$(e2e "${UNSTRUCTURED_BODY_JSON}")"
check_eq "unstructured review: refused, not called clean" \
  "${UNSTRUCTURED_REFUSAL}" "$(printf '%s\n' "${unstructured_out}" | sed -n 2p)"
check_eq "unstructured review: no merge line" \
  "0" "$(printf '%s\n' "${unstructured_out}" | grep -c 'gh pr merge' || true)"

# --confirm-addressed says findings were read, and this review reported none.
unstructured_confirmed_out="$(e2e "${UNSTRUCTURED_BODY_JSON}" --confirm-addressed)"
check_eq "unstructured review: --confirm-addressed does not clear it" \
  "${UNSTRUCTURED_REFUSAL}" "$(printf '%s\n' "${unstructured_confirmed_out}" | sed -n 2p)"
check_eq "unstructured review: --confirm-addressed prints no merge line" \
  "0" "$(printf '%s\n' "${unstructured_confirmed_out}" | grep -c 'gh pr merge' || true)"

# The re-trigger advice is wrong once a newer task is already running.
E2E_ISSUE_COMMENTS="$(printf '[{"user":{"login":"%s"},"body":"%s"}]' "${BOT}" "${RUNNING_HEAD}")"
unstructured_running_out="$(e2e "${UNSTRUCTURED_BODY_JSON}")"
unset E2E_ISSUE_COMMENTS
check_eq "unstructured review with a newer task running: says wait" \
  "  -> the last review at head finished without a structured result, and a newer review task is running; wait" \
  "$(printf '%s\n' "${unstructured_running_out}" | sed -n 2p)"
check_eq "unstructured review with a newer task running: no merge line" \
  "0" "$(printf '%s\n' "${unstructured_running_out}" | grep -c 'gh pr merge' || true)"

# A body read by hand as a complete review can pass, and the output says so.
unstructured_override_out="$(ALLOW_UNSTRUCTURED_REVIEW=1 e2e "${UNSTRUCTURED_BODY_JSON}")"
check_eq "unstructured review overridden: the clean verdict, the note, the merge line" \
  "$(printf '%s\n%s\n%s' \
    "  -> clean: CI green, review at the current head with zero findings" \
    "  -> NOTE: the review at head has no structured result; ALLOW_UNSTRUCTURED_REVIEW=1 says its body was read by hand" \
    "${MERGE_LINE}")" \
  "$(printf '%s\n' "${unstructured_override_out}" | sed -n '2,$p')"
# Catches: the note printed whenever the variable is set.
check_eq "structured review with the override set: output unchanged" \
  "${struct_clean_out}" "$(ALLOW_UNSTRUCTURED_REVIEW=1 e2e "${CLEAN_BODY_JSON}")"

printf '\n%d passed, %d failed\n' "${passes}" "${fails}"
[[ "${fails}" -eq 0 ]]
