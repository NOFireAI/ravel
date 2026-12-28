#!/usr/bin/env bash
# Cases for check-ci-prose-gate.py (issue #5541): the answer the `changes` job
# reads, and the check that the list still matches ci.yml and the scripts. Add
# a case here before changing a rule.
#
# The check runs in a throwaway repository with a small ci.yml, since the guard
# finds its files from its own path. Needs git and python3.
#
# CI_PROSE_GATE points the suite at another copy of the guard; that is how each
# FLIP below was shown failing.
#
# Run: bash scripts/guards/check-ci-prose-gate.test.sh
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
GUARD="${CI_PROSE_GATE:-${HERE}/check-ci-prose-gate.py}"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/check-ci-prose-gate-test.XXXXXX")"
trap 'rm -rf "${TMP}"' EXIT

fails=0
passes=0

ok() {
  printf 'ok    %s\n' "$1"
  passes=$((passes + 1))
}

not_ok() {
  printf 'FAIL  %s: %s\n' "$1" "$2"
  fails=$((fails + 1))
}

# --- the throwaway repository ------------------------------------------------

# fresh: a repository on which the check is clean.
# shellcheck disable=SC2016 # fixture text
fresh() {
  R="${TMP}/repo"
  rm -rf "${R}"
  mkdir -p "${R}/.github/workflows" "${R}/scripts/guards" "${R}/docs/adrs" \
    "${R}/docs/guides" "${R}/bench/kit" "${R}/crates/ravel-segment"
  cp "${GUARD}" "${R}/scripts/guards/check-ci-prose-gate.py"
  cat >"${R}/.github/workflows/ci.yml" <<'EOF'
on: push
jobs:
  changes:
    outputs:
      prose_only: x
    steps:
      - run: echo
  doc-scripts-rest:
    needs: changes
    if: ${{ !cancelled() }}
    steps:
      - uses: actions/checkout
      - name: a guard's own cases
        if: needs.changes.outputs.prose_only != 'true'
        run: bash scripts/guard.test.sh
      - name: the guard
        run: scripts/guard.sh
  # A comment that says prose_only.
  doc-scripts-suite:
    needs: changes
    if: ${{ !cancelled() && needs.changes.outputs.prose_only != 'true' }}
    steps:
      - name: suite
        run: |
          python3 -m venv x
          KIT=1 bash bench/kit/kit.test.sh
  doc-scripts:
    needs: [changes, doc-scripts-rest, doc-scripts-suite]
    if: always()
    steps:
      - run: echo prose_only
  compat-tests:
    needs: changes
    if: ${{ !cancelled() && needs.changes.outputs.prose_only != 'true' }}
    steps:
      - run: cargo test --locked -p ravel-segment
  lint:
    steps:
      - run: echo
EOF
  printf '%s\t%s\t%s\t%s\n' \
    scripts/guard.test.sh - scripts/guard.sh "fixtures" \
    bench/kit/kit.test.sh 'docs/runbook.md,$HERE/README.md=bench/kit/README.md' bench/kit/ "stub tools" \
    compat-tests - crates/ravel-segment/ "builds Rust" >"${R}/scripts/ci-prose-gate.tsv"
  echo 'echo hi' >"${R}/scripts/guard.sh"
  # shellcheck disable=SC2016 # fixture text
  printf '%s\n' '# See docs/adrs/1-a.md.' 'bash guard.sh "${d}/fixture-only.md"' >"${R}/scripts/guard.test.sh"
  # shellcheck disable=SC2016 # fixture text
  printf '%s\n' 'cat "$ROOT/docs/runbook.md" "$HERE/README.md"' >"${R}/bench/kit/kit.test.sh"
  echo '// docs/adrs/1-a.md' >"${R}/crates/ravel-segment/lib.rs"
  touch "${R}/docs/runbook.md" "${R}/docs/adrs/1-a.md" "${R}/docs/adrs/README.md" \
    "${R}/README.md" "${R}/bench/kit/README.md" "${R}/docs/ingest.md" "${R}/docs/guides/ingest.md"
  git init -q "${R}"
  git -C "${R}" add -A
}

# edit <file> <sed script>
edit() {
  sed "$2" "${R}/$1" >"${TMP}/edited"
  if cmp -s "${TMP}/edited" "${R}/$1"; then not_ok "edit of $1" "'$2' changed nothing"; fi
  cp "${TMP}/edited" "${R}/$1"
}

# check <name> <want exit> [<want text>]
check() {
  local name="$1" want="$2" text="${3:-}" out rc=0
  git -C "${R}" add -A
  out="$(python3 "${R}/scripts/guards/check-ci-prose-gate.py" 2>&1)" || rc=$?
  if [[ "${rc}" -ne "${want}" ]]; then
    not_ok "${name}" "exit ${rc}, wanted ${want}: ${out}"
  elif [[ "${out}" != *"${text}"* ]]; then
    not_ok "${name}" "output lacks '${text}': ${out}"
  else
    ok "${name}"
  fi
}

# answer <name> <want> <name-status line>...
answer() {
  local name="$1" want="$2" out rc=0
  shift 2
  out="$(printf '%b' "${@/%/\\n}" | python3 "${R}/scripts/guards/check-ci-prose-gate.py" --prose-only)" || rc=$?
  if [[ "${rc}" -eq 0 && "${out}" == "${want}" ]]; then
    ok "${name}"
  else
    not_ok "${name}" "exit ${rc}, printed '${out}', wanted '${want}'"
  fi
}

# --- the answer --------------------------------------------------------------

fresh
answer "edited prose" true 'M\tdocs/adrs/1-a.md'
answer "added prose and a diagram" true 'A\tdocs/new.md' 'M\tdocs/x.svg'
answer "no change at all" false
# FLIP: use `any` for `all` over the lines.
answer "prose and a script" false 'M\tdocs/adrs/1-a.md' 'M\tscripts/guard.sh'
# FLIP: accept D in PROSE_LINE.
answer "a deletion" false 'M\tdocs/adrs/1-a.md' 'D\tdocs/x.md'
answer "a type change" false 'T\tdocs/x.md'
answer "a rename, had git reported one" false 'R100\tscripts/a.sh\tdocs/a.md'
answer "a name git quotes" false 'M\t"docs/\\303\\251.md"'
answer "a name that only contains .md" false 'M\tdocs/a.md.sh'
# FLIP: drop the formal/ lookahead.
answer "prose under formal/" false 'M\tformal/tla/a.md'
# FLIP: leave self.documents out of Row.reads.
answer "a document a suite reads" false 'M\tdocs/adrs/1-a.md' 'M\tdocs/runbook.md'
# FLIP: leave self.inputs out of Row.reads.
answer "a document in a suite's directory" false 'M\tbench/kit/sub/notes.md'
answer "a directory that shares the prefix" true 'M\tbench/kit-notes.md'
printf 'x\t!docs/*.md\t-\tr\n' >>"${R}/scripts/ci-prose-gate.tsv"
answer "a pattern listed as not read" true 'M\tdocs/adrs/1-a.md'

# FLIP: return an empty list instead of raising in read_rows.
for body in '' '# only a comment\n' 'a\tb\tc\n' 'a\t-\t-\t\n'; do
  fresh
  printf '%b' "${body}" >"${R}/scripts/ci-prose-gate.tsv"
  rc=0
  out="$(echo 'M	docs/adrs/1-a.md' | python3 "${R}/scripts/guards/check-ci-prose-gate.py" --prose-only 2>/dev/null)" || rc=$?
  if [[ "${rc}" -eq 70 && -z "${out}" ]]; then
    ok "no answer from the list '${body}'"
  else
    not_ok "no answer from the list '${body}'" "exit ${rc}, printed '${out}'"
  fi
done
rm "${R}/scripts/ci-prose-gate.tsv"
check "a missing list" 70 "cannot read"

# --- the list against ci.yml -------------------------------------------------

fresh
check "a list that matches" 0 "clean (3 rows)"
# FLIP: drop the loop over `skipped - listed`.
edit .github/workflows/ci.yml "s/^        run: scripts\/guard.sh$/        if: needs.changes.outputs.prose_only != 'true'\n        run: scripts\/guard.sh/"
check "a gated step without a row" 1 "scripts/guard.sh: ci.yml skips it on prose_only and the list has no row"
fresh
edit .github/workflows/ci.yml 's/KIT=1 bash bench\/kit\/kit.test.sh/&\n          bash bench\/new.test.sh/'
check "a suite script without a row" 1 "bench/new.test.sh: ci.yml skips it"
fresh
# FLIP: drop the loop over `listed - skipped`.
edit .github/workflows/ci.yml "/^        if: needs/{N;s/.*\n//;}
  s/^        run: scripts\/guard.sh$/        if: needs.changes.outputs.prose_only != 'true'\n&/"
check "a row whose step is not gated" 1 "scripts/guard.test.sh: listed, and ci.yml does not skip it"
fresh
edit .github/workflows/ci.yml "s/^        if: needs.*/        if: needs.changes.outputs.prose_only == 'false'/"
check "a gate that skips on a failed changes job" 1 "gated step"
fresh
edit .github/workflows/ci.yml "/^        if: needs/d"
check "no gated step at all" 70 "no step gated on prose_only"
# FLIP: drop the comparison with JOBS.
for job in doc-scripts-rest doc-scripts-suite compat-tests; do
  fresh
  edit .github/workflows/ci.yml "/^  ${job}:\$/,/^    steps:/{/^    needs:/d;}"
  check "${job} without needs" 1 "ci.yml: ${job} has \`needs: None\`"
done
fresh
edit .github/workflows/ci.yml 's/needs: \[changes, /needs: [/'
check "doc-scripts without needs on changes" 1 "ci.yml: doc-scripts has \`needs:"
for job in doc-scripts-suite compat-tests; do
  fresh
  edit .github/workflows/ci.yml "/^  ${job}:\$/,/^    steps:/s/!cancelled() && //"
  check "${job} without a status function" 1 "ci.yml: ${job} has"
done
fresh
# shellcheck disable=SC2016 # fixture text
edit .github/workflows/ci.yml '/^    if: \${{ !cancelled() }}$/d'
check "doc-scripts-rest without a status function" 1 "ci.yml: doc-scripts-rest has"
fresh
edit .github/workflows/ci.yml "s/^  lint:/  lint:\n    if: needs.changes.outputs.prose_only != 'true'/"
check "another job gated on prose_only" 1 "job lint reads prose_only"
fresh
edit .github/workflows/ci.yml 's/-p ravel-segment/& -p ravel-rspan/'
check "a crate compat-tests builds and the row omits" 1 "builds crates/ravel-rspan/"

# --- the list against the scripts --------------------------------------------

# FLIP: skip the loop over `named`.
fresh
# shellcheck disable=SC2016 # fixture text
echo 'cat "$ROOT/docs/adrs/1-a.md"' >>"${R}/bench/kit/kit.test.sh"
check "a suite starts to read a document" 1 "bench/kit/kit.test.sh:2: names docs/adrs/1-a.md"
fresh
echo 'DOC=1-a.md' >>"${R}/bench/kit/lib.sh"
check "a file in the suite's directory names one" 1 "bench/kit/lib.sh:1: names docs/adrs/1-a.md"
fresh
echo 'cat docs/adrs/1-a.md' >>"${R}/scripts/guard.sh"
check "the script under test names one" 1 "scripts/guard.sh:2: names docs/adrs/1-a.md"
# FLIP: scan a row's inputs and not its step.
fresh
echo 'cat docs/adrs/1-a.md' >>"${R}/scripts/guard.test.sh"
check "the gated script itself names one" 1 "scripts/guard.test.sh:3: names docs/adrs/1-a.md"
# FLIP: drop the JOINED substitution.
fresh
echo 'ADRS = os.path.join(HERE, "..", "docs", "adrs", "README.md")' >"${R}/scripts/guard.sh"
check "a path built from parts" 1 "names docs/adrs/README.md"
fresh
echo 'include_str!("../../docs/adrs/1-a.md")' >>"${R}/crates/ravel-segment/lib.rs"
check "a crate reads one" 1 "crates/ravel-segment/lib.rs:2: names docs/adrs/1-a.md"
# FLIP: use COMMENT for Rust files too.
fresh
echo '#[doc = include_str!("../../docs/adrs/1-a.md")]' >>"${R}/crates/ravel-segment/lib.rs"
check "a crate reads one in an attribute" 1 "crates/ravel-segment/lib.rs:2: names docs/adrs/1-a.md"
# A name several documents share.
fresh
echo 'cat README.md' >>"${R}/scripts/guard.sh"
check "a bare shared name means the root's" 1 "names README.md, which"
check "a bare shared name means the root's alone" 1 " 1 finding(s)"
# FLIP: drop `tail in found`.
fresh
# shellcheck disable=SC2016 # fixture text
echo 'cat "$ROOT/README.md"' >>"${R}/scripts/guard.sh"
# shellcheck disable=SC2016 # fixture text
check "a root name behind a variable, no directory listed" 1 '`$ROOT/README.md` does not say which document'
# shellcheck disable=SC2016 # fixture text
edit scripts/ci-prose-gate.tsv 's/^\(scripts.guard.test.sh\)\t-/\1\t$ROOT\/README.md=README.md/'
check "a root name the row says the document of" 0
answer "a change to that root document" false 'M\tREADME.md'
fresh
echo 'cat ingest.md' >>"${R}/scripts/guard.sh"
check "a shared name with none at the root means each" 1 "names docs/guides/ingest.md"
# FLIP: accept a shared name when the row reads any document of that name.
fresh
mkdir "${R}/docs/b"
touch "${R}/docs/adrs/table.md" "${R}/docs/b/table.md"
# shellcheck disable=SC2016 # fixture text
echo 'cat "$area/table.md"' >>"${R}/scripts/guard.sh"
edit scripts/ci-prose-gate.tsv 's/^\(scripts.guard.test.sh\)\t-/\1\tdocs\/adrs\/table.md/'
check "a shared name with one of its documents listed" 1 "names docs/b/table.md"
edit scripts/ci-prose-gate.tsv 's/docs.adrs.table.md/&,docs\/b\/table.md/'
check "a shared name with all of its documents listed" 0
# FLIP: return [] for a shared name with a variable in front.
fresh
# shellcheck disable=SC2016 # fixture text
echo 'cat "$ADRS/README.md"' >>"${R}/bench/kit/kit.test.sh"
# shellcheck disable=SC2016 # fixture text
check "a shared name behind another variable" 1 '`$ADRS/README.md` does not say which document'
# FLIP: look only for a variable in ELSEWHERE.
# shellcheck disable=SC2016 # fixture text
for name in '"$ADRS"/README.md' '../README.md' 'x/../README.md'; do
  fresh
  echo "cat ${name}" >>"${R}/bench/kit/kit.test.sh"
  check "a shared name that can lie elsewhere: ${name}" 1 "README.md\` does not say which document"
done
fresh
# shellcheck disable=SC2016 # fixture text
echo 'cat "$ADRS/README.md"' >>"${R}/bench/kit/kit.test.sh"
# FLIP: drop the `=` part of an entry instead of reading the document.
# shellcheck disable=SC2016 # fixture text
edit scripts/ci-prose-gate.tsv 's/docs.runbook.md,/&$ADRS\/README.md=docs\/adrs\/README.md,/'
check "a shared name the row says the document of" 0
answer "a change to a document given that way" false 'M\tdocs/adrs/README.md'
edit scripts/ci-prose-gate.tsv 's/=docs.adrs.README.md/=docs\/adrs\/gone.md/'
check "a document given that way that is gone" 1 "lists docs/adrs/gone.md"
fresh
echo 'cat README.md' >>"${R}/bench/kit/kit.test.sh"
check "a bare shared name in the suite's directory means that one" 0
# FLIP: return [] for a name with a wildcard or a variable.
# shellcheck disable=SC2016 # fixture text
for name in 'docs/*.md' 'docs/$n.md' 'docs/${n}.md' '"$n".md'; do
  fresh
  echo "cat ${name}" >>"${R}/scripts/guard.sh"
  check "a name that cannot be resolved: ${name}" 1 "does not say which document"
done
fresh
# shellcheck disable=SC2016 # fixture text
echo '[[ $p == docs/*.md ]]' >>"${R}/scripts/guard.sh"
edit scripts/ci-prose-gate.tsv 's/^\(scripts.guard.test.sh\)\t-/\1\t!docs\/*.md/'
check "a pattern listed as not read passes the check" 0
fresh
edit scripts/ci-prose-gate.tsv 's/docs\/runbook.md/&,docs\/gone.md/'
check "a listed document that is gone" 1 "lists docs/gone.md"
fresh
edit scripts/ci-prose-gate.tsv 's/scripts\/guard.sh/scripts\/moved.sh/'
check "a listed input that is gone" 1 "lists scripts/moved.sh"
fresh
printf 'bench/kit/kit.test.sh\t-\t-\tagain\n' >>"${R}/scripts/ci-prose-gate.tsv"
check "a step listed twice" 1 "listed twice"

# --- the real list -----------------------------------------------------------

# The four slowest self-tests read files of the repository, so their rows and
# gates are checked against the real tree: ungating one, or dropping a document
# from its row, has to fail.
REAL="${HERE}/../.."
real() {
  python3 "${HERE}/check-ci-prose-gate.py" "$@" 2>&1
}

# real_finds <name> <want text> <guard argument>...
real_finds() {
  local name="$1" text="$2" out rc=0
  shift 2
  out="$(real "$@")" || rc=$?
  if [[ "${rc}" -eq 1 && "${out}" == *"${text}"* ]]; then
    ok "${name}"
  else
    not_ok "${name}" "exit ${rc}: ${out}"
  fi
}

for step in deploy/metricsbench/tests/every_comparator_pins_an_image_digest.test.sh \
  scripts/check-tla.test.sh scripts/chaos/lib.test.sh .claude/guards/pretooluse.test.sh; do
  # FLIP: remove the step's `if:` from ci.yml.
  awk -v run="        run: bash ${step}" '
    $0 == run { held = "" }
    held != "" { print held }
    { held = "" }
    /^        if: needs\.changes\.outputs\.prose_only/ { held = $0; next }
    { print }' "${REAL}/.github/workflows/ci.yml" >"${TMP}/ungated.yml"
  real_finds "${step} without its gate" "${step}: listed, and ci.yml does not skip it" \
    --workflow "${TMP}/ungated.yml"
done
for pair in scripts/check-tla.test.sh:formal/tla/commit/traceability.md \
  scripts/check-tla.test.sh:antithesis/ingest-durability/README.md \
  .claude/guards/pretooluse.test.sh:AGENTS.md; do
  step="${pair%%:*}" doc="${pair#*:}"
  awk -F '\t' -v OFS='\t' -v step="${step}" -v doc="${doc}" '
    $1 == step { sub(doc, "", $2); gsub(/^,|,$/, "", $2); if ($2 == "") $2 = "-" }
    { print }' "${REAL}/scripts/ci-prose-gate.tsv" >"${TMP}/short.tsv"
  real_finds "${step} without ${doc} in its row" "names ${doc}, which" --list "${TMP}/short.tsv"
  # FLIP: leave the document out of the row.
  if [[ "$(printf 'M\t%s\n' "${doc}" | real --prose-only)" == false ]]; then
    ok "a change to ${doc} runs everything"
  else
    not_ok "a change to ${doc} runs everything" "prose_only is not false"
  fi
done

# Each Searchbench row covers what it uses of the ClickBench kit by itself.
grep -v '^benchmarks/clickbench/kit/kit.test.sh' "${REAL}/scripts/ci-prose-gate.tsv" >"${TMP}/no-clickbench.tsv"
for step in benchmarks/searchbench/searchbench.test.sh benchmarks/searchbench/kit/kit.test.sh; do
  # FLIP: leave docs/internal/clickbench-aws-runbook.md out of the row.
  grep "^${step}" "${TMP}/no-clickbench.tsv" >"${TMP}/one.tsv"
  if [[ "$(printf 'M\tdocs/internal/clickbench-aws-runbook.md\n' | real --prose-only --list "${TMP}/one.tsv")" == false ]]; then
    ok "${step} covers the ClickBench runbook"
  else
    not_ok "${step} covers the ClickBench runbook" "prose_only is not false"
  fi
done

printf '\n%d passed, %d failed\n' "${passes}" "${fails}"
[[ "${fails}" -eq 0 ]]
