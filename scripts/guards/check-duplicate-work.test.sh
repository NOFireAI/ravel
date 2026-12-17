#!/usr/bin/env bash
# Cases for scripts/guards/check-duplicate-work.sh.
#
# The guard's whole value is the IDENTICAL branch, and its only real-world
# case (#1786 and #1788, two sessions bumping rustls for the same advisory
# twenty minutes apart) was closed as soon as it was found. So that branch
# cannot be exercised against live data, and a guard whose important path is
# never run is a guard nobody knows works. These cases build the collision
# synthetically instead.
#
# `gh` and the network are stubbed; the git side is real, against a scratch
# repository built per case, because patch-id over real commits is the thing
# under test and stubbing it would test nothing.
#
# Run by hand:   bash scripts/guards/check-duplicate-work.test.sh
set -euo pipefail

SCRIPT="${SCRIPT:-$(cd "$(dirname "$0")" && pwd)/check-duplicate-work.sh}"
pass=0
fail=0

check_eq() {
  local label="$1" want="$2" got="$3"
  if [[ "${got}" == "${want}" ]]; then
    pass=$((pass + 1)); printf 'ok    %s\n' "${label}"
  else
    fail=$((fail + 1)); printf 'FAIL  %s\n  want: %s\n  got:  %s\n' "${label}" "${want}" "${got}"
  fi
}

check_contains() {
  local label="$1" needle="$2" hay="$3"
  if printf '%s' "${hay}" | grep -qF -- "${needle}"; then
    pass=$((pass + 1)); printf 'ok    %s\n' "${label}"
  else
    fail=$((fail + 1)); printf 'FAIL  %s\n  missing: %s\n  in: %s\n' "${label}" "${needle}" "${hay}"
  fi
}

check_absent() {
  local label="$1" needle="$2" hay="$3"
  if printf '%s' "${hay}" | grep -qF -- "${needle}"; then
    fail=$((fail + 1)); printf 'FAIL  %s\n  unexpectedly present: %s\n' "${label}" "${needle}"
  else
    pass=$((pass + 1)); printf 'ok    %s\n' "${label}"
  fi
}

# Build a scratch repo with a main branch and two PR branches. `same` decides
# whether branch B makes byte-identical changes to branch A (the duplicate
# case) or a different change to the same file (the overlap case).
#
# The two branches always differ in commit message, author and branch name, so
# a passing IDENTICAL case proves patch-id is matching CONTENT and not any of
# the metadata a title-based check would have keyed on.
build_repo() {
  local dir="$1" same="$2"
  mkdir -p "${dir}"
  git -C "${dir}" init --quiet -b main
  git -C "${dir}" config user.email t@example.com
  git -C "${dir}" config user.name  T
  printf 'base\n' > "${dir}/shared.txt"
  printf 'other\n' > "${dir}/only-a.txt"
  git -C "${dir}" add -A
  git -C "${dir}" commit -qm 'base'

  git -C "${dir}" checkout -q -b pr-a main
  printf 'bumped\n' > "${dir}/shared.txt"
  git -C "${dir}" add -A
  git -C "${dir}" commit -qm 'fix(deps): bump the thing'

  git -C "${dir}" checkout -q -b pr-b main
  if [[ "${same}" == "same" ]]; then
    printf 'bumped\n' > "${dir}/shared.txt"
  else
    printf 'bumped differently\n' > "${dir}/shared.txt"
  fi
  git -C "${dir}" add -A
  git -C "${dir}" -c user.email=u@example.com -c user.name=U \
    commit -qm 'chore(deps): take the thing'

  git -C "${dir}" checkout -q main
  # GitHub serves each pull request's head as refs/pull/<n>/head, and the guard
  # fetches it from there.
  git -C "${dir}" update-ref refs/pull/101/head pr-a
  git -C "${dir}" update-ref refs/pull/102/head pr-b
  # The guard fetches `origin`; point it at itself so the fetch is a no-op
  # that succeeds, and pre-create the remote-tracking refs it resolves.
  git -C "${dir}" remote add origin "${dir}"
  git -C "${dir}" update-ref refs/remotes/origin/main main
  git -C "${dir}" fetch origin --quiet 2>/dev/null || true
}

# A `gh` stub: titles and file lists per PR number, and a fixed list of open
# PRs. It does not answer `headRefName`: the guard must not need a branch name,
# which a fork pull request does not have on this remote.
write_gh_stub() {
  local bin="$1" files_b="$2"
  mkdir -p "${bin}"
  cat > "${bin}/gh" <<STUB
#!/usr/bin/env bash
# gh api repos/<o>/<r>/pulls/<n>/files --paginate --jq .[].filename
# gh pr view <n> --json <fields> --jq <expr>   |   gh pr list ...
# No \`files\` branch under \`pr view\`: the guard reads file lists from the REST
# endpoint above, and a stub that still answered the old call would let a
# regression back to it pass green, which is how the .path bug shipped.
if [[ "\$1" == "api" ]]; then
  n="\$(printf '%s' "\$2" | sed 's#.*/pulls/##; s#/files\$##')"
  # Model the RESPONSE SHAPE, not just the output. This endpoint keys a path as
  # \`filename\`; \`gh pr view --json files\` keys it as \`path\`. An earlier stub
  # printed paths whatever --jq asked for, so the guard asking for the wrong one
  # of those two returned empty against real gh and passed every case here.
  # Refuse any other expression instead of answering it.
  jqx=""
  prev=""
  for a in "\$@"; do
    if [[ "\${prev}" == "--jq" ]]; then jqx="\$a"; fi
    prev="\$a"
  done
  if [[ "\${jqx}" != ".[].filename" ]]; then
    echo "stub: refusing --jq '\${jqx}': the pulls/N/files endpoint keys paths as .filename" >&2
    exit 1
  fi
  case "\${n}" in
    101) printf 'shared.txt\n' ;;
    102) printf '${files_b}\n' ;;
    *) exit 1 ;;
  esac
  exit 0
fi
if [[ "\$1" == "pr" && "\$2" == "list" ]]; then
  echo 101
  echo 102
  exit 0
fi
if [[ "\$1" == "pr" && "\$2" == "view" ]]; then
  n="\$3"
  want=""
  for a in "\$@"; do case "\$a" in title) want=title;; esac; done
  case "\${want}:\${n}" in
    title:101)  echo 'fix(deps): bump the thing' ;;
    title:102)  echo 'chore(deps): take the thing' ;;
    *) exit 1 ;;
  esac
  exit 0
fi
exit 1
STUB
  chmod +x "${bin}/gh"
}

run_case() {
  local same="$1" files_b="$2"
  local root; root="$(mktemp -d)"
  build_repo "${root}/repo" "${same}"
  write_gh_stub "${root}/bin" "${files_b}"
  set +e
  ( cd "${root}/repo" && PATH="${root}/bin:${PATH}" sh "${SCRIPT}" 101 origin 2>&1 )
  local rc=$?
  set -e
  rm -rf "${root}"
  return ${rc}
}

# --- identical change, different title/branch/author -> IDENTICAL, exit 1 ---
out="$(run_case same shared.txt || true)"
set +e
( run_case same shared.txt >/dev/null 2>&1 ); rc=$?
set -e
check_eq       "identical: exits 1"            "1" "${rc}"
check_contains "identical: reports IDENTICAL"  "IDENTICAL: #101 and #102" "${out}"
check_absent   "identical: not merely OVERLAP" "OVERLAP: #101 and #102"   "${out}"

# --- different change to the same file -> OVERLAP, not IDENTICAL ---
out="$(run_case diff shared.txt || true)"
check_contains "overlap: reports OVERLAP"      "OVERLAP: #101 and #102"   "${out}"
# Match the FINDING line, not the bare word: the guard's closing advice
# explains what IDENTICAL means, so a bare-word absence check matches the
# explanation and fails on a correct run. Caught by this case doing exactly
# that on its first run.
check_absent   "overlap: no IDENTICAL finding" "IDENTICAL: #101"          "${out}"
check_contains "overlap: names the file"       "shared.txt"               "${out}"
# Pin the exact count, not that some number appeared: the fixture shares
# exactly one file, and a count computed from a mis-parsed value would still
# have rendered something here.
check_contains "overlap: counts exactly one"   "share 1 file(s)"          "${out}"

# --- different change, no shared file -> clean, exit 0 ---
set +e
( run_case diff only-b.txt >/dev/null 2>&1 ); rc=$?
set -e
out="$(run_case diff only-b.txt || true)"
check_eq       "disjoint: exits 0"             "0" "${rc}"
check_contains "disjoint: says so"             "overlaps no other open pull request" "${out}"
# Both checks above passed against a guard that printed
# "[: Illegal number: 0\n0" to stderr once per non-overlapping PR: the exit
# code and the message were right, and only the noise was wrong, so nothing
# here noticed. run_case folds stderr into the output, so assert it is clean.
check_absent   "disjoint: no shell error noise" "Illegal number"     "${out}"
check_absent   "disjoint: no integer error"     "integer expression" "${out}"

# --- a peer's file list unreadable -> say so, and do NOT report a clean bill ---
# `files_of` pipes gh's stdout into `sort`, so gh's exit code is discarded and a
# failed call and an empty list collapse to the same empty capture. That is what
# the guard has to work with, so the honest way to build this case is to give
# the stub an empty file list for #102 rather than to make it exit non-zero.
root="$(mktemp -d)"
build_repo "${root}/repo" diff
write_gh_stub "${root}/bin" ""
set +e
out="$( cd "${root}/repo" && PATH="${root}/bin:${PATH}" sh "${SCRIPT}" 101 origin 2>&1 )"
rc=$?
set -e
rm -rf "${root}"
check_contains "unreadable peer: names it"          "could not read #102's file list" "${out}"
check_contains "unreadable peer: qualifies clean"   "comparison was INCOMPLETE" "${out}"
check_absent   "unreadable peer: no clean bill"     "overlaps no other open pull request" "${out}"
check_eq       "unreadable peer: exits 2 not 0"     "2" "${rc}"

# --- scan hit its cap -> NOT a clean bill, even with nothing found ---
# Same class as the unreadable peer, one branch over, and it survived the fix
# for that one: the cap printed a stderr NOTE and still reached exit 0 with the
# clean message, making the header's "only exit 0 means compared everything"
# false. Force the cap with a limit of 1 so two stubbed PRs exceed it.
root="$(mktemp -d)"
build_repo "${root}/repo" diff
write_gh_stub "${root}/bin" only-b.txt
set +e
out="$( cd "${root}/repo" && DUPCHK_SCAN_LIMIT=1 PATH="${root}/bin:${PATH}" sh "${SCRIPT}" 101 origin 2>&1 )"
rc=$?
set -e
rm -rf "${root}"
check_contains "capped scan: says it was capped"  "compared only the first 1 open" "${out}"
check_contains "capped scan: qualifies clean"     "comparison was INCOMPLETE" "${out}"
check_absent   "capped scan: no clean bill"       "overlaps no other open pull request" "${out}"
check_eq       "capped scan: exits 2 not 0"       "2" "${rc}"

# --- fork pull requests: heads exist only under refs/pull -> still compared ---
# A fork PR's branch is not under refs/heads on this remote; only
# refs/pull/<n>/head is. Delete both branches so a guard that resolved heads by
# branch name exits 2 here ("could not resolve a diff for #101").
root="$(mktemp -d)"
build_repo "${root}/repo" same
write_gh_stub "${root}/bin" shared.txt
git -C "${root}/repo" branch -D pr-a pr-b --quiet
set +e
out="$( cd "${root}/repo" && PATH="${root}/bin:${PATH}" sh "${SCRIPT}" 101 origin 2>&1 )"
rc=$?
set -e
rm -rf "${root}"
check_contains "fork heads: reports IDENTICAL"       "IDENTICAL: #101 and #102" "${out}"
check_absent   "fork heads: resolves its own diff"   "could not resolve a diff" "${out}"
check_absent   "fork heads: resolves the other diff" "could not resolve #102" "${out}"
check_eq       "fork heads: exits 1, not 2"          "1" "${rc}"

# --- other side's diff unfetchable -> say so ---
# The IDENTICAL branch needs the other PR's head. When its refs/pull head
# cannot be fetched, patch_id_of returns empty. That is "could not compute",
# not "did not match": staying quiet would downgrade a real duplicate to the
# advisory OVERLAP signal with nothing saying why. Build exactly that case by
# deleting pr-b's head from the remote while the gh stub still reports its
# files.
root="$(mktemp -d)"
build_repo "${root}/repo" same
write_gh_stub "${root}/bin" shared.txt
git -C "${root}/repo" branch -D pr-b --quiet
git -C "${root}/repo" update-ref -d refs/pull/102/head
set +e
out="$( cd "${root}/repo" && PATH="${root}/bin:${PATH}" sh "${SCRIPT}" 101 origin 2>&1 )"
rc=$?
set -e
rm -rf "${root}"
check_contains "unfetchable other: says it could not resolve" "could not resolve #102's diff" "${out}"
check_contains "unfetchable other: still reports the overlap" "OVERLAP: #101 and #102" "${out}"
check_absent   "unfetchable other: claims no IDENTICAL"       "IDENTICAL: #101" "${out}"
check_eq       "unfetchable other: still exits 1"             "1" "${rc}"

# --- a missing pull request is 'could not tell' (2), never 'clean' (0) ---
root="$(mktemp -d)"
build_repo "${root}/repo" diff
write_gh_stub "${root}/bin" shared.txt
cat > "${root}/bin/gh" <<'STUB'
#!/usr/bin/env bash
exit 1
STUB
chmod +x "${root}/bin/gh"
set +e
( cd "${root}/repo" && PATH="${root}/bin:${PATH}" sh "${SCRIPT}" 999 origin >/dev/null 2>&1 ); rc=$?
set -e
rm -rf "${root}"
check_eq "unresolvable pull request exits 2, not 0" "2" "${rc}"

printf '\n%d passed, %d failed\n' "${pass}" "${fail}"
[[ "${fail}" -eq 0 ]]
