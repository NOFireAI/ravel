#!/usr/bin/env bash
# Cases for the `check` step of ci.yml's `changes` job: reuse_green_run, which
# lets a push of prose to a pull request stand on that pull request's last green
# run, and the prose_only output, which skips the script suites. The last
# section covers the `doc-scripts` job, which judges those skips. Add a case
# here before changing a rule.
#
# The scripts are read from ci.yml, so these run what CI runs. The
# repository is a throwaway, and a stub `curl` on PATH serves the GitHub API
# from fixture files and records every call. Needs git and jq.
#
# CI_REUSE_WORKFLOW points the suite at another ci.yml; that is how each FLIP
# below was shown failing.
#
# Run: bash scripts/guards/ci-reuse-green-run.test.sh
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "${HERE}/../.." && pwd)"
WORKFLOW="${CI_REUSE_WORKFLOW:-${REPO}/.github/workflows/ci.yml}"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/ci-reuse-green-run-test.XXXXXX")"
trap 'rm -rf "${TMP}"' EXIT
API="${TMP}/api"
R="${TMP}/repo"
mkdir -p "${TMP}/bin" "${TMP}/runner" "${API}"

fails=0
passes=0

sed -n '/^      - id: check$/,/^$/p' "${WORKFLOW}" | sed '1,2d; s/^          //' >"${TMP}/step.sh"
if ! grep -q '^reuse_green_run() {$' "${TMP}/step.sh"; then
  echo "FAIL  no reuse_green_run in the check step of ${WORKFLOW}"
  exit 1
fi

# --- the stubbed API ---------------------------------------------------------

# API_DOWN and API_GARBAGE name the endpoint (or `all`) that answers 500, as
# `curl -f` reports it, or a body that is not JSON. Anything but a GET exits
# 99: the job's token is read-only.
cat >"${TMP}/bin/curl" <<'EOF'
#!/usr/bin/env bash
out="" url="" get=false data=false
args=("$@")
for ((i = 0; i < $#; i++)); do
  case "${args[i]}" in
    -o) out="${args[i + 1]}" ;;
    -G) get=true ;;
    -d | --data*) data=true ;;
    -X | --request | -T) echo "write $*" >>"${API}/calls"; exit 99 ;;
    https://*) url="${args[i]}" ;;
  esac
done
if [[ "${data}" == true && "${get}" == false ]]; then
  echo "write $*" >>"${API}/calls"
  exit 99
fi
case "${url}" in
  */pulls) name=pulls ;;
  */issues/5/events\?*) name=events ;;
  */workflows/ci.yml/runs) name=runs ;;
  */actions/runs/*/jobs\?*) name=jobs ;;
  *) name=unknown ;;
esac
echo "${name} $*" >>"${API}/calls"
if [[ "${API_DOWN:-}" == all || "${API_DOWN:-}" == "${name}" ]]; then
  echo "curl: (22) The requested URL returned error: 500" >&2
  exit 22
fi
if [[ "${API_GARBAGE:-}" == all || "${API_GARBAGE:-}" == "${name}" ]]; then
  echo '<html>' >"${out}"
  exit 0
fi
file="${API}/${name}.json"
if [[ "${name}" == jobs ]]; then
  id="${url#*/actions/runs/}"
  file="${API}/jobs-${id%%/*}.json"
fi
cp "${file}" "${out}" || exit 22
EOF
chmod +x "${TMP}/bin/curl"

# runs <id>:<sha>[:<conclusion>[:<head repo id>]]...: the branch's runs. The
# conclusion `running` is a run that has not finished.
runs() {
  local spec id sha result repo
  for spec in "$@"; do
    IFS=: read -r id sha result repo <<<"${spec}"
    jq -n --argjson id "${id}" --arg sha "${sha}" --arg result "${result:-success}" \
      --argjson repo "${repo:-7}" '
      {id: $id, head_sha: $sha, event: "pull_request", head_repository: {id: $repo}}
      + if $result == "running" then {status: "in_progress", conclusion: null}
        else {status: "completed", conclusion: $result} end'
  done | jq -s '{workflow_runs: .}' >"${API}/runs.json"
}

# jobs <run id> <name=conclusion>...: a full run's jobs, with these results
# changed. `<name>=skipped` on a matrix leaves the one bare-named row GitHub
# reports.
jobs() {
  local id="$1" spec
  shift
  for spec in lint "check-shard (1)" "check-shard (2)" "sql-shard (endpoints, 1/2)" \
    "flight-sql-shard (1)" features-agents features-mcp promql-difftest \
    object-store-contract "tla-models (commit)" sdk supply-chain compat-tests \
    doc-scripts-rest "doc-scripts-suite (metricsbench-1)" "doc-scripts-suite (metricsbench-2)" \
    "doc-scripts-suite (clickbench-kit)" "doc-scripts-suite (investigations)" \
    check sql flight-sql features tla coverage doc-scripts; do
    printf '%s=success\n' "${spec}"
  done >"${TMP}/jobs.txt"
  printf '%s\n' "$@" >"${TMP}/changed.txt"
  jq -n --rawfile base "${TMP}/jobs.txt" --rawfile changed "${TMP}/changed.txt" '
    def rows: split("\n") | map(select(. != "") | split("=") | {name: .[0], conclusion: .[1]});
    ($changed | rows) as $new
    | ($base | rows | map(select(.name as $n | $new
        | any(.name as $c | $n == $c or ($n | startswith($c + " ("))) | not))) + $new
    | {total_count: length, jobs: .}' >"${API}/jobs-${id}.json"
}

# A run that skipped every lane, as one that reused an earlier result does.
reused_jobs() {
  jobs "$1" lint=skipped check-shard=skipped sql-shard=skipped flight-sql-shard=skipped \
    features-agents=skipped features-mcp=skipped promql-difftest=skipped \
    object-store-contract=skipped tla-models=skipped sdk=skipped supply-chain=skipped \
    compat-tests=skipped doc-scripts-suite=skipped
}

pulls() { printf '%s\n' "$@" | jq -s 'map({number: .})' >"${API}/pulls.json"; }
events() { printf '"%s"\n' "$@" | jq -s 'map({event: .})' >"${API}/events.json"; }

# --- the repository ----------------------------------------------------------

g() { git -C "${R}" "$@"; }

# change <path...>: append a line to each path, commit, print the commit.
change() {
  local f
  for f in "$@"; do
    mkdir -p "${R}/$(dirname "${f}")"
    echo "change ${RANDOM}${RANDOM}" >>"${R}/${f}"
  done
  g add -A
  g commit -qm "change $*"
  g rev-parse HEAD
}
at() { g checkout -q --detach "$1"; }

git init -q -b main "${R}"
g config user.email cases@example.invalid
g config user.name cases
g config commit.gpgsign false
mkdir -p "${R}/scripts/guards" "${R}/crates/ravel-types/src"
cp "${REPO}/scripts/guards/check-ci-lane-areas.sh" "${R}/scripts/guards/"
cp "${REPO}/scripts/ci-lane-areas.tsv" "${R}/scripts/"
cp "${REPO}/scripts/guards/check-ci-prose-gate.py" "${R}/scripts/guards/"
cp "${REPO}/scripts/ci-prose-gate.tsv" "${R}/scripts/"
# A document a Rust source names and the workflow's list does not.
echo 'const DOC: &str = "docs/named-by-a-test.md";' >"${R}/crates/ravel-types/src/lib.rs"
seq 60 >"${R}/seq.txt"
mkdir -p "${R}/crates/ravel-sql/src"
mv "${R}/seq.txt" "${R}/crates/ravel-sql/src/lib.rs"
# The runbook is one kit.test.sh reads, the README one searchbench.test.sh does.
RUNBOOK=docs/internal/clickbench-aws-runbook.md
seq 60 | sed 's/^/runbook /' >"${R}/runbook.txt"
mkdir -p "${R}/docs/internal"
mv "${R}/runbook.txt" "${R}/${RUNBOOK}"
BASE="$(change benchmarks/searchbench/README.md docs/adrs/1-a.md docs/adrs/2-b.md docs/named-by-a-test.md \
  docs/guides/caching.md docs/ingest.md docs/diagrams/a.svg formal/tla/commit/notes.md)"
SQL=crates/ravel-sql/src/lib.rs
CODE="$(change "${SQL}")"
DOC1="$(change docs/adrs/1-a.md docs/diagrams/a.svg)"
DOC2="$(change docs/adrs/2-b.md)"
at "${BASE}"
MAIN2="$(change crates/ravel-types/src/new.rs)"

# --- the cases ---------------------------------------------------------------

# expect <name> <reuse|full|docs> <event> <base> <head> [VAR=value...]
#
# reuse: docs_only=true, and the notice names the green run. docs: docs_only
# is true through the whole-pull-request filter, with no API call. full: the
# lanes run. FORMAL=<true|false> also checks formal_area, PROSE=<true|false>
# prose_only, and CALLS=0 that the API was never called. prose_only is never
# true without docs_only.
expect() {
  local name="$1" want="$2" event="$3" base="$4" head="$5" sha rc=0 got formal="" prose=""
  local calls="" bad="" arg extra=()
  shift 5
  for arg in "$@"; do
    case "${arg}" in
      FORMAL=*) formal="${arg#*=}" ;;
      PROSE=*) prose="${arg#*=}" ;;
      CALLS=*) calls="${arg#*=}" ;;
      *) extra+=("${arg}") ;;
    esac
  done
  if [[ "${event}" == pull_request ]]; then
    at "${base}"
    g merge -q --no-ff -m merge "${head}" >/dev/null 2>&1 || bad="fixture merge failed"
  else
    at "${head}"
  fi
  sha="$(g rev-parse HEAD)"
  sed "s/\\\${{ github\\.event_name }}/${event}/g
    s/\\\${{ github\\.event\\.[a-z_.]*base[._]sha }}/${base}/g
    s/\\\${{ github\\.event\\.before }}/${base}/g
    s/\\\${{ github\\.sha }}/${sha}/g" "${TMP}/step.sh" >"${TMP}/run.sh"
  : >"${TMP}/output"
  : >"${API}/calls"
  (
    cd "${R}" || exit 98
    env PATH="${TMP}/bin:${PATH}" API="${API}" RUNNER_TEMP="${TMP}/runner" \
      GITHUB_OUTPUT="${TMP}/output" GITHUB_EVENT_NAME="${event}" GITHUB_RUN_ID=99 \
      GITHUB_RUN_ATTEMPT=1 GITHUB_API_URL=https://api.invalid GITHUB_REPOSITORY=o/r \
      GH_TOKEN=t EVENT_ACTION=synchronize HEAD_REF=topic HEAD_SHA="${head}" \
      HEAD_REPO_ID=7 HEAD_OWNER=o PR_NUMBER=5 LABEL_K8S=false LABEL_COVERAGE=false \
      ${extra[@]+"${extra[@]}"} bash -e "${TMP}/run.sh" >"${TMP}/log" 2>&1
  ) || rc=$?
  got=full
  if grep -q '^docs_only=true$' "${TMP}/output"; then
    got=docs
    if grep -q 'only prose changed since' "${TMP}/log"; then got=reuse; fi
  fi
  [[ "${rc}" -eq 0 ]] || bad="exit ${rc}"
  [[ "$(wc -l <"${TMP}/output")" -eq 11 ]] || bad="${bad} not eleven outputs"
  [[ "${got}" == "${want}" ]] || bad="${bad} got ${got}, wanted ${want}"
  if [[ -n "${formal}" ]] && ! grep -q "^formal_area=${formal}\$" "${TMP}/output"; then
    bad="${bad} formal_area is not ${formal}"
  fi
  if [[ -n "${prose}" ]] && ! grep -q "^prose_only=${prose}\$" "${TMP}/output"; then
    bad="${bad} prose_only is not ${prose}"
  fi
  if [[ "${got}" == full ]] && ! grep -q '^prose_only=false$' "${TMP}/output"; then
    bad="${bad} prose_only is not false on a full run"
  fi
  # A reused result must turn on no lane but tla.
  if [[ "${got}" == reuse ]] && grep -v '^docs_only=\|^formal_area=\|^prose_only=' "${TMP}/output" | grep -q '=true$'; then
    bad="${bad} a reused result turned a lane on"
  fi
  if [[ "${calls}" == 0 && -s "${API}/calls" ]]; then bad="${bad} called the API"; fi
  if grep -q '^write \|^unknown ' "${API}/calls"; then bad="${bad} unexpected API call"; fi
  if [[ -z "${bad}" ]]; then
    printf 'ok    %s\n' "${name}"
    passes=$((passes + 1))
  else
    printf 'FAIL  %s: %s\n' "${name}" "${bad# }"
    fails=$((fails + 1))
  fi
}
pr() { local name="$1" want="$2" head="$3"; shift 3; expect "${name}" "${want}" pull_request "${BASE}" "${head}" "$@"; }

# The state most cases start from: one green run, of CODE.
reset() {
  pulls 5
  events labeled head_ref_force_pushed
  runs "1:${CODE}"
  jobs 1
}
reset

# FLIP: make reuse_green_run `return 1` at its top.
pr "docs push after green" reuse "${DOC1}" FORMAL=false PROSE=true
if grep -q '^runs .*branch=topic' "${API}/calls" && grep -q '^pulls .*head=o:topic' "${API}/calls"; then
  printf 'ok    the lookups name the head branch\n'
  passes=$((passes + 1))
else
  printf 'FAIL  the lookups name the head branch\n'
  fails=$((fails + 1))
fi

# --- only a new push to a pull request ---

# FLIP: drop the GITHUB_EVENT_NAME test.
expect "merge_group runs everything and calls no API" full merge_group "${BASE}" "${DOC1}" CALLS=0
expect "push runs everything and calls no API" full push "${BASE}" "${DOC1}" CALLS=0
# FLIP: drop the EVENT_ACTION test.
pr "opened" full "${DOC1}" EVENT_ACTION=opened CALLS=0
pr "closed and reopened" full "${DOC1}" EVENT_ACTION=reopened CALLS=0
# FLIP: drop the GITHUB_RUN_ATTEMPT test.
pr "re-run of all jobs" full "${DOC1}" GITHUB_RUN_ATTEMPT=2 CALLS=0
at "${BASE}"
X="$(change docs/adrs/1-a.md)"
pr "whole pull request is docs: the older filter decides" docs "${X}" CALLS=0 PROSE=true

# --- prose_only on a whole change ---

expect "a queue group of prose" docs merge_group "${BASE}" "${X}" CALLS=0 PROSE=true
# FLIP: drop the GITHUB_EVENT_NAME test in prose_only.
expect "a push of prose to main runs every suite" docs push "${BASE}" "${X}" CALLS=0 PROSE=false
at "${BASE}"
X="$(change docs/adrs/1-a.md crates/ravel-types/src/lib.rs)"
expect "a queue group of prose and one source file" full merge_group "${BASE}" "${X}"
runs
pr "a pull request of prose and one source file" full "${X}"
reset
for f in formal/tla/commit/M.tla scripts/check-tla.sh formal/tla/commit/notes.md; do
  at "${BASE}"
  X="$(change docs/adrs/1-a.md "${f}")"
  pr "prose and ${f}" docs "${X}" FORMAL=true PROSE=false
done
# FLIP: drop the runbook from kit.test.sh's row in scripts/ci-prose-gate.tsv.
at "${BASE}"
X="$(change docs/adrs/1-a.md "${RUNBOOK}")"
pr "a document a suite reads" docs "${X}" PROSE=false
expect "a document a suite reads, in the queue" docs merge_group "${BASE}" "${X}" PROSE=false
at "${BASE}"
X="$(change benchmarks/searchbench/README.md)"
pr "a document in a suite's own directory" docs "${X}" PROSE=false
at "${BASE}"
g rm -q docs/adrs/2-b.md
g commit -qm "delete a document"
pr "a deleted document" docs "$(g rev-parse HEAD)" PROSE=false
# docs_only follows renames, so it sees one new .md here. prose_only does not:
# --no-renames shows the deletion, and an R line would be refused as well.
at "${BASE}"
g mv scripts/guards/check-ci-lane-areas.sh docs/adrs/3-c.md
g commit -qm "rename a script to .md"
pr "a script renamed to .md" docs "$(g rev-parse HEAD)" PROSE=false
at "${BASE}"
ln -s 1-a.md "${R}/docs/adrs/4-d.md"
g add -A
g commit -qm "add a link"
g rm -q docs/adrs/1-a.md
ln -s 2-b.md "${R}/docs/adrs/1-a.md"
g add -A
g commit -qm "a document becomes a link"
pr "a document replaced by a link" docs "$(g rev-parse HEAD)" PROSE=false
# FLIP: answer true when the script fails.
at "${BASE}"
X="$(change docs/adrs/1-a.md)"
cat >"${TMP}/bin/python3" <<'EOF'
#!/usr/bin/env bash
echo true
exit 70
EOF
chmod +x "${TMP}/bin/python3"
pr "the prose check cannot run" docs "${X}" PROSE=false
rm "${TMP}/bin/python3"

# --- finding the green run ---

runs
pr "first push, no earlier run" full "${CODE}"
pr "docs push, no earlier run" full "${DOC1}"
# FLIP: accept conclusion cancelled as success.
runs "1:${CODE}:cancelled"
pr "docs push after a cancelled run, nothing green before" full "${DOC1}"
runs "1:${CODE}" "2:${DOC1}:cancelled"
jobs 2 "check-shard (2)=cancelled" check=failure sql=failure
pr "docs push after a cancelled docs run, green before that" reuse "${DOC2}"
# FLIP: `continue` on a cancelled run without reading its jobs.
jobs 2 "check-shard (2)=failure" check=failure
pr "cancelled run in which a lane had failed" full "${DOC2}"
jobs 2 supply-chain=failure
pr "cancelled run in which an ungated-by-area job had failed" full "${DOC2}"
# FLIP: select completed runs only in the runs query.
runs "1:${CODE}" "2:${DOC1}:running"
pr "unfinished run in which a lane had failed" full "${DOC2}"
# FLIP: `continue` on failure instead of `return 1`.
runs "1:${CODE}" "2:${DOC1}:failure"
pr "newer red run" full "${DOC2}"
runs "1:${CODE}" "2:${CODE}:failure"
pr "newer red run on the green commit" full "${DOC1}"
# FLIP: accept the first successful run without looking at its jobs.
runs "1:${CODE}" "2:${DOC1}"
reused_jobs 2
pr "chained docs pushes stand on the run that ran the lanes" reuse "${DOC2}"
if grep -q "since ${CODE}, whose run 1 passed" "${TMP}/log"; then
  printf 'ok    the notice names the real run, not the reused one\n'
  passes=$((passes + 1))
else
  printf 'FAIL  the notice names the real run, not the reused one: %s\n' "$(grep notice "${TMP}/log")"
  fails=$((fails + 1))
fi
runs "2:${DOC1}"
pr "only a reused run left to stand on" full "${DOC2}"
reset
jobs 1 sql-shard=skipped
pr "green run skipped a lane this head needs" full "${DOC1}"
jobs 1 object-store-contract=skipped sdk=skipped tla-models=skipped
pr "green run skipped only lanes this head does not need" reuse "${DOC1}"
# FLIP: drop compat-tests from want, or one leg from reuse_green_run's list.
jobs 1 compat-tests=skipped
pr "green run skipped compat-tests" full "${DOC1}"
jobs 1 compat-tests=failure
pr "green run in which compat-tests failed" full "${DOC1}"
for leg in metricsbench-1 metricsbench-2 clickbench-kit investigations; do
  jobs 1 "doc-scripts-suite (${leg})=failure"
  pr "green run in which the ${leg} suite failed" full "${DOC1}"
  jobs 1 "doc-scripts-suite (${leg})=skipped"
  pr "green run skipped the ${leg} suite" full "${DOC1}"
done
jobs 1 doc-scripts-suite=skipped
pr "green run skipped every suite" full "${DOC1}"
jobs 1
jq '.total_count += 1' "${API}/jobs-1.json" >"${TMP}/x" && mv "${TMP}/x" "${API}/jobs-1.json"
pr "job list is incomplete" full "${DOC1}"
reset
pr "run-coverage label the green run did not have" full "${DOC1}" LABEL_COVERAGE=true
runs "1:${DOC1}"
pr "same head again" full "${DOC1}"

# --- whose run it is ---

runs "1:${CODE}:success:8"
pr "same-named branch of another repository" full "${DOC1}"
pr "fork pull request, read-only token" reuse "${DOC1}" HEAD_REPO_ID=8 HEAD_OWNER=forker
pr "head repository was deleted" full "${DOC1}" HEAD_REPO_ID= HEAD_OWNER=
reset
# FLIP: drop the `length == 1` test on the pulls answer.
pulls 5 4
pr "second pull request on the same branch" full "${DOC1}"
reset
# FLIP: drop the events lookup.
events labeled base_ref_changed
pr "base was retargeted" full "${DOC1}"
# shellcheck disable=SC2046 # one word per event is the point
events $(yes labeled | head -100)
pr "a full page of events" full "${DOC1}"
reset

# --- what changed since ---

at "${CODE}"
X="$(change docs/adrs/1-a.md "${SQL}")"
pr "docs and code" full "${X}"
# The relevant change is the one since the green run, not the pull request.
at "${CODE}"
X="$(change docs/adrs/1-a.md "${RUNBOOK}")"
pr "a document a suite reads, since the green run" reuse "${X}" PROSE=false
at "${BASE}"
Y="$(change "${SQL}" "${RUNBOOK}")"
runs "1:${Y}"
X="$(change docs/adrs/1-a.md)"
pr "a document a suite reads, before the green run" reuse "${X}" PROSE=true
reset
at "${CODE}"
g rm -q docs/adrs/2-b.md
g commit -qm "delete a document"
pr "a document deleted since the green run" reuse "$(g rev-parse HEAD)" PROSE=false
# FLIP: drop docs/guides/caching.md from test_read_docs.
at "${CODE}"
X="$(change docs/guides/caching.md)"
pr "document a test reads" full "${X}"
# FLIP: drop the basename search from inert_docs.
at "${CODE}"
X="$(change docs/named-by-a-test.md)"
pr "document a Rust source names and the list does not" full "${X}"
at "${CODE}"
X="$(change docs/ingest.md)"
pr "normative document" full "${X}" FORMAL=true
at "${CODE}"
X="$(change formal/tla/commit/notes.md)"
pr "prose under formal/ still runs tla" reuse "${X}" FORMAL=true PROSE=false
jobs 1 tla-models=skipped
pr "prose under formal/, green run skipped tla" full "${X}" FORMAL=true
reset
# FLIP: drop --no-renames. The green commit also changed another source, or
# the whole pull request would be the rename and the older filter would decide.
at "${CODE}"
Y="$(change crates/ravel-types/src/other.rs)"
runs "1:${Y}"
g mv "${SQL}" docs/adrs/3-c.md
g commit -qm rename
X="$(g rev-parse HEAD)"
pr "source renamed to .md" full "${X}"
reset
at "${BASE}"
W="$(change Cargo.toml)"
X="$(change docs/adrs/1-a.md)"
runs "1:${W}"
pr "workspace-level pull request, every lane ran" reuse "${X}"
jobs 1 sdk=skipped
pr "workspace-level pull request, green run skipped one" full "${X}"
reset

# --- history ---

at "${MAIN2}"
g cherry-pick "${CODE}" "${DOC1}" >/dev/null 2>&1
X="$(g rev-parse HEAD)"
expect "push after a rebase" full pull_request "${MAIN2}" "${X}"
# FLIP: drop the --is-ancestor test. Same merge base, and prose alone differs.
at "${CODE}"
echo amended >>"${R}/docs/adrs/1-a.md"
g commit -qa --amend -m amended
pr "green commit was amended" full "$(g rev-parse HEAD)"
at "${CODE}"
g merge -q --no-ff -m "merge main" "${MAIN2}"
X="$(change docs/adrs/1-a.md)"
expect "main merged into the branch" full pull_request "${MAIN2}" "${X}"
# FLIP: drop the merge-base comparison; the tree then differs from the green
# one only in prose, and the pull request would revert main unseen.
at "${CODE}"
g merge -q --no-ff -m "merge main" "${MAIN2}"
g revert --no-edit -m 1 HEAD >/dev/null
X="$(change docs/adrs/1-a.md)"
expect "main merged in and reverted" full pull_request "${MAIN2}" "${X}"
# The documented limit: the merge queue re-tests against current main.
expect "main moved since the green run" reuse pull_request "${MAIN2}" "${DOC1}"

# --- the API ---

for name in all pulls events runs jobs; do
  pr "API answers 500 (${name})" full "${DOC1}" API_DOWN="${name}"
  pr "API answers malformed JSON (${name})" full "${DOC1}" API_GARBAGE="${name}"
done

# --- the legs reuse_green_run asks for are the matrix's ---

asked="$(sed -n 's/^ *and (\["\(.*\)"\]$/\1/p' "${TMP}/step.sh" | sed 's/", "/ /g')"
matrix="$(sed -n '/^  doc-scripts-suite:$/,/^    steps:$/s/^        suite: \[\(.*\)\]$/\1/p' "${WORKFLOW}" | sed 's/, / /g')"
if [[ -n "${matrix}" && "${asked}" == "${matrix}" ]]; then
  printf 'ok    reuse asks for every leg of the matrix\n'
  passes=$((passes + 1))
else
  printf 'FAIL  reuse asks for every leg of the matrix: asks for "%s", matrix is "%s"\n' "${asked}" "${matrix}"
  fails=$((fails + 1))
fi

# --- the doc-scripts job ---

sed -n '/^      - name: Decide the doc-scripts lane$/,/^$/p' "${WORKFLOW}" \
  | sed '1,/^        run: |$/d; s/^          //' >"${TMP}/decide.sh"
if ! grep -q SUITE_RESULT "${TMP}/decide.sh"; then
  echo "FAIL  no decision script in the doc-scripts job of ${WORKFLOW}"
  exit 1
fi

# Every combination of results and output, against the rule: rest passed, and
# the suites passed, or were skipped because a `changes` that succeeded said
# prose_only. A suite that ran on prose_only means the gating is wrong.
# FLIP: drop either half of the `if` that sets want_suite.
combos=0
wrong=0
for changes in success failure cancelled skipped; do
  for prose in true false "" True; do
    for rest in success failure cancelled skipped; do
      for suite in success failure cancelled skipped; do
        want=1
        if [[ "${rest}" == success ]]; then
          if [[ "${changes}/${prose}" == success/true ]]; then
            if [[ "${suite}" == skipped ]]; then want=0; fi
          elif [[ "${suite}" == success ]]; then
            want=0
          fi
        fi
        got=0
        CHANGES_RESULT="${changes}" PROSE_ONLY="${prose}" REST_RESULT="${rest}" \
          SUITE_RESULT="${suite}" bash -e "${TMP}/decide.sh" >/dev/null 2>&1 || got=$?
        combos=$((combos + 1))
        if [[ "${got}" -ne "${want}" ]]; then
          printf 'FAIL  doc-scripts: changes=%s prose_only=%s rest=%s suite=%s exits %s, wanted %s\n' \
            "${changes}" "${prose}" "${rest}" "${suite}" "${got}" "${want}"
          wrong=$((wrong + 1))
        fi
      done
    done
  done
done
if [[ "${combos}" -eq 256 && "${wrong}" -eq 0 ]]; then
  printf 'ok    doc-scripts decides all 256 combinations\n'
  passes=$((passes + 1))
else
  fails=$((fails + 1))
fi

printf '\n%d passed, %d failed\n' "${passes}" "${fails}"
[[ "${fails}" -eq 0 ]]
