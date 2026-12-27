#!/usr/bin/env bash
# Cases for scripts/bench-s3-compare.py: what makes it exit non-zero. Each
# report is the newest run of the committed envelope with one change.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
# BENCH_S3_COMPARE points the cases at another copy of the script, to show a
# case failing against a broken one.
SCRIPT="${BENCH_S3_COMPARE:-$HERE/bench-s3-compare.py}"
ENVELOPE="$HERE/../bench/baselines/s3-envelope.json"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

fails=0
pass() { echo "ok   $1"; }
fail() { echo "FAIL $1: $2"; fails=$((fails + 1)); }

# report OUT [EDIT]: EDIT is Python run with `r` (the report) and `env` (the
# envelope's bounds) in scope.
report() {
  python3 - "$ENVELOPE" "$1" "${2:-}" <<'PY'
import json
import sys

envelope, out, edit = sys.argv[1:]
with open(envelope, encoding="utf-8") as fh:
    doc = json.load(fh)
run = doc["runs"][-1]
env = doc["envelope"]
r = {
    "environment": doc["environment"],
    "ingest": {"strict_ack_latency_ms": run["strict_ack_latency_ms"],
               "accepted_points": run["accepted_points"]},
    "query": {"cold_latency_ms": {"p50": run["cold_latency_ms_p50"]},
              "warm_latency_ms": run["warm_latency_ms"],
              "matched_series": run["matched_series"]},
    "s3_requests": run["s3_requests"],
    "bytes": run["bytes"],
}
exec(edit)
with open(out, "w", encoding="utf-8") as fh:
    json.dump(r, fh)
PY
}

# check NAME WANT_EXIT WANT_LINE: compares $TMP/r.json; WANT_LINE is a fixed
# string that must start one line of the output, or - for none.
check() {
  local code=0
  python3 "$SCRIPT" --envelope "$ENVELOPE" --report "$TMP/r.json" >"$TMP/out" 2>&1 || code=$?
  if [ "$code" != "$2" ]; then
    fail "$1" "exit $code, want $2: $(tail -n 1 "$TMP/out")"
  elif [ "$3" != - ] && ! awk -v want="$3" 'index($0, want) == 1 { found = 1 } END { exit !found }' "$TMP/out"; then
    fail "$1" "no line starts with: $3"
  else
    pass "$1"
  fi
}

# case NAME WANT_EXIT WANT_LINE [EDIT]
case_() {
  if report "$TMP/r.json" "${4:-}"; then check "$1" "$2" "$3"; else fail "$1" "could not build the report"; fi
}

case_ "every figure inside its band" 0 "0 blocking and 0 advisory findings over 17 figures"

for figure in put get list put_attempts get_attempts list_attempts; do
  name="s3_requests.$figure"
  case_ "$name above its band" 1 "::error::$name = " \
    "r['s3_requests']['$figure'] = int(env['$name']['max'] * 1.11) + 1"
  case_ "$name below its band" 1 "::error::$name = " \
    "r['s3_requests']['$figure'] = int(env['$name']['min'] * 0.89)"
  case_ "$name zero" 1 "::error::$name = 0 " "r['s3_requests']['$figure'] = 0"
  case_ "$name missing" 1 "::error::$name is missing" "del r['s3_requests']['$figure']"
done
for figure in read written; do
  name="bytes.$figure"
  case_ "$name above its band" 1 "::error::$name = " "r['bytes']['$figure'] = int(env['$name']['max'] * 1.11)"
  case_ "$name below its band" 1 "::error::$name = " "r['bytes']['$figure'] = int(env['$name']['min'] * 0.89)"
  case_ "$name missing" 1 "::error::$name is missing" "del r['bytes']['$figure']"
done
case_ "a count just inside its lower bound" 0 "s3_requests.list: " \
  "r['s3_requests']['list'] = int(env['s3_requests.list']['min'] * 0.91)"
case_ "a count that is not a number" 1 "::error::s3_requests.list = nan" "r['s3_requests']['list'] = float('nan')"
# PUT differs between the envelope's runs, so it has a band and not one value.
case_ "PUT one above the envelope max is inside its band" 0 "s3_requests.put: " \
  "assert env['s3_requests.put']['min'] < env['s3_requests.put']['max']; r['s3_requests']['put'] = env['s3_requests.put']['max'] + 1"
case_ "PUT one below the envelope min is inside its band" 0 "s3_requests.put: " \
  "r['s3_requests']['put'] = env['s3_requests.put']['min'] - 1"
case_ "an exact figure off by one" 1 "::error::ingest.accepted_points = " "r['ingest']['accepted_points'] += 1"
case_ "an exact figure missing" 1 "::error::query.matched_series is missing" "del r['query']['matched_series']"

# A repeated key cannot be built through a dict, so it is put in the text. The
# second value equals the first: being there twice is the finding.
repeat() {
  report "$TMP/r.json" && python3 - "$TMP/r.json" "$1" <<'PY'
import re
import sys

path, key = sys.argv[1:]
with open(path, encoding="utf-8") as fh:
    text = fh.read()
text, count = re.subn(rf'("{key}": (?:\d[\d.]*|\{{[^{{}}]*\}}))', r"\1, \1", text, count=1)
assert count == 1, key
with open(path, "w", encoding="utf-8") as fh:
    fh.write(text)
PY
}
repeated() {
  if repeat "$2"; then check "$1" "$3" "$4"; else fail "$1" "could not build the report"; fi
}
repeated "a count present twice" list 1 "::error::s3_requests.list is in the report more than once"
repeated "a section of counts present twice" bytes 1 "::error::bytes.read is in the report more than once"
repeated "an exact figure present twice" accepted_points 1 \
  "::error::ingest.accepted_points is in the report more than once"
repeated "a latency section present twice" warm_latency_ms 0 \
  "::warning::query.warm_latency_ms.p50 is in the report more than once"

for path in "ingest strict_ack_latency_ms p50" "ingest strict_ack_latency_ms p95" \
  "ingest strict_ack_latency_ms p99" "query warm_latency_ms p50" "query warm_latency_ms p95" \
  "query warm_latency_ms p99" "query cold_latency_ms p50"; do
  read -r section block pct <<<"$path"
  name="$section.$block.$pct"
  edit="r['$section']['$block']['$pct'] = env['$name']['max'] * 1.26"
  case_ "$name out of band is annotated and exits zero" 0 "::warning::$name = " "$edit"
  case_ "$name out of band is printed" 0 "$name: " "$edit"
done
case_ "a missing latency figure exits zero" 0 "::warning::query.cold_latency_ms.p50 is missing" \
  "del r['query']['cold_latency_ms']"
case_ "a latency and a count out of band exit non-zero" 1 "::warning::query.cold_latency_ms.p50 = " \
  "r['query']['cold_latency_ms']['p50'] = 1e9; r['s3_requests']['list'] = 1"

case_ "another environment is not a comparison" 2 "::error::bench-s3-compare: not a comparison" \
  "r['environment']['region'] = 'us-east-1'"
echo '{' >"$TMP/r.json"
check "an unreadable report is not a comparison" 2 "::error::bench-s3-compare: not a comparison"

if [ "$fails" -ne 0 ]; then
  echo "$fails case(s) failed"
  exit 1
fi
echo "all cases passed"
