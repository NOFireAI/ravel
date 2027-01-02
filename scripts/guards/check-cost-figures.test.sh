#!/usr/bin/env bash
# Cases for check-cost-figures.py: each changes one thing in a copy of the real
# pages and the run file, and states the exit code and a part of the output.
#
# Run: bash scripts/guards/check-cost-figures.test.sh
# The dollars and backticks of the cases are text.
# shellcheck disable=SC2016
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "${HERE}/../.." && pwd)"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/check-cost-figures-test.XXXXXX")"
trap 'rm -rf "${TMP}"' EXIT

MODEL=docs/guides/cost-model.md
MEASURED=docs/guides/cost-measured-run.md
RUN=scripts/bench/cost-runs/52660548772.json
failures=0
ran=0

# check NAME WANT_CODE WANT_TEXT [FILE OLD NEW]: OLD must be in FILE, and every
# occurrence of it is replaced. An OLD of "-" removes FILE.
check() {
  local name="$1" want="$2" text="$3" dir="${TMP}/$((ran += 1))" out code=0
  mkdir -p "${dir}/docs/guides" "${dir}/scripts/bench/cost-runs"
  for f in "${MODEL}" "${MEASURED}" README.md "${RUN}"; do
    cp "${ROOT}/${f}" "${dir}/${f}" || { echo "FAIL ${name}: no ${f}"; failures=$((failures + 1)); return; }
  done
  if [[ $# -gt 3 ]]; then
    python3 - "${dir}/$4" "$5" "${6:-}" <<'PY' || { echo "FAIL ${name}: the case does not apply"; failures=$((failures + 1)); return; }
import os
import sys

path, old, new = sys.argv[1:]
if old == "-":
    os.remove(path)
    sys.exit(0)
with open(path, encoding="utf-8") as f:
    text = f.read()
if old not in text:
    sys.exit(f"{old!r} is not in {path}")
with open(path, "w", encoding="utf-8") as f:
    f.write(text.replace(old, new))
PY
  fi
  out="$(python3 "${HERE}/check-cost-figures.py" "${dir}" 2>&1)" || code=$?
  if [[ "${code}" != "${want}" || "${out}" != *"${text}"* ]]; then
    echo "FAIL ${name}: exit ${code}, want ${want} with '${text}'"
    echo "${out}"
    failures=$((failures + 1))
  else
    echo "ok   ${name}"
  fi
}

check "the tree as it is" 0 "follow from"

# The worked example.
check "an amount that is not its formula's" 1 "Ingest: the formula gives \$5.18, the page has \$5.19" \
  "${MODEL}" '| $5.18 | two PUTs' '| $5.19 | two PUTs'
check "a formula changed and not its amount" 1 "Maintenance, the shard of the query audit: the formula gives \$0.09" \
  "${MODEL}" '`288 x M x (p + g)`' '`288 x M x (2p + g)`'
check "a formula changed and not the sum" 1 "the sum is **\$17.96**" \
  "${MODEL}" '`288 x M x (p + g)` | $0.05' '`288 x M x (2p + g)` | $0.09'
check "a sum that is not that of the rows" 1 "the page has **\$17.90**" \
  "${MODEL}" '**$17.91**' '**$17.90**'
check "an input changed and not the amounts" 1 "Worker record: the formula gives \$1.40" \
  "${MODEL}" '| Server processes | P | 1 |' '| Server processes | P | 3 |'
check "a scaled amount" 1 "does not have 'from \$5.28 to \$7.06'" \
  "${MODEL}" '$5.28 to $7.06' '$5.28 to $7.07'
check "dollars per billion rows" 1 "4,750 rows per object give \$2.11" \
  "${MODEL}" '| 4,750 | $2.11 |' '| 4,750 | $2.44 |'
check "a query formula that is not the run's count" 1 "the run measured \$0.025950" \
  "${MODEL}" '2.375 x g' '2.4 x g'

# The measured run.
check "a count of the request table" 1 "the row 'fold' of the request table" \
  "${MEASURED}" '| fold | 9 | 35 | 539 |' '| fold | 9 | 35 | 593 |'
check "a merged row of the request table" 1 "the row 'resolve and plan (40 queries)'" \
  "${MEASURED}" '$0.001038000' '$0.001028400'
check "a row that the run has not" 1 "has 'scrub', which the run has not" \
  "${MEASURED}" '| all | 76 |' $'| scrub | 1 | 1 | 1 | $0 | $0 |\n| all | 76 |'
check "a unit cost" 1 "the unit cost 'per billion rows'" \
  "${MEASURED}" '$2.443860' '$2.443680'
check "the background share" 1 "64 percent." \
  "${MEASURED}" '64 percent' '46 percent'
check "the cost of a start" 1 "\$0.005490800 at" \
  "${MEASURED}" '$0.005490800' '$0.005490000'
check "the README's price of a query" 1 "README.md: the price of 1,000 queries" \
  README.md '| $0.026, measured |' '| $0.025, measured |'
check "the README cites another run" 1 "does not cite the run of" \
  README.md 'GitHub Actions run 52660548772' 'GitHub Actions run 52573695004'
check "the run's cost per billion rows beside the table" 1 "the run's own \$2.44 includes" \
  "${MODEL}" "the run's own \$2.44" "the run's own \$2.11"
check "a run file that is not the page's" 1 "the row 'ingest'" \
  "${RUN}" '278600' '278601'

# The ranked savings.
check "the amount of a saving" 1 "on every resolve: the formula gives \$0.15" \
  "${MEASURED}" '`Q x p` | $0.15' '`Q x p` | $0.51'
check "a saving out of order" 1 "where one per shard would do: costs more than the row above it" \
  "${MEASURED}" '`288 x M x G x S x 37/12 x p` | $1.07' '`28 x M x G x S x 37/12 x p` | $0.10'
check "an input changed and not the savings" 1 "on every resolve: the formula gives \$0.30" \
  "${MODEL}" '| Queries per day | Q | 1,000 |' '| Queries per day | Q | 2,000 |'

# Nothing that could not be checked passes.
check "a page that names another run" 2 "52660548773.json: No such file" \
  "${MEASURED}" 'GitHub Actions run 52660548772' 'GitHub Actions run 52660548773'
check "no run file" 2 "${RUN}: No such file" "${RUN}" -
check "a run file of another shape" 2 "not the economics.json of a run" \
  "${RUN}" '"unit_costs"' '"costs"'
check "a run file without the total" 2 "could not check: KeyError('all')" \
  "${RUN}" '"task": "all"' '"task": "sum"'
check "a run file without the cost of a query" 2 "could not check: KeyError" \
  "${RUN}" '"per_thousand_queries"' '"per_query"'
check "unit costs that are a list" 2 "could not check: AttributeError" \
  "${RUN}" '"unit_costs": {' '"unit_costs": [], "unit": {'
check "an input row without a value" 2 "could not check: IndexError" \
  "${MODEL}" '| Server processes | P | 1 |' '| Server processes | P |'
check "no rows in an object" 2 "could not check: ZeroDivisionError" \
  "${MODEL}" '| 4,750 | $2.11 |' '| 0 | $2.11 |'
check "no worked example" 2 "0 tables start with" \
  "${MODEL}" '| Input | Symbol |' '| In | Symbol |'
check "an input that is gone" 2 "the inputs are" \
  "${MODEL}" '| Server processes | P | 1 |' '| Server processes | N | 1 |'
check "a formula that is not arithmetic" 2 "cannot evaluate" \
  "${MODEL}" '`4,320 x P x g`' '`4,320 x max(P, 1) x g`'
check "a row with no formula" 2 "has no formula" \
  "${MODEL}" '`4,320 x P x g`' 'some'

code=0
python3 "${HERE}/check-cost-figures.py" --nope > /dev/null 2>&1 || code=$?
[[ "${code}" == 64 ]] || { echo "FAIL bad usage: exit ${code}, want 64"; failures=$((failures + 1)); }

if [[ "${failures}" -gt 0 ]]; then
  echo "${failures} case(s) failed"
  exit 1
fi
echo "all $((ran + 1)) cases passed"
