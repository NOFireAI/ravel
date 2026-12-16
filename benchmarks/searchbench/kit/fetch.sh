#!/usr/bin/env bash
# Collect and judge a searchbench kit run (ADR-4991).
#
# It reads the run's local record (runs/<run-id>/teardown.json and run.toml,
# written by launch.sh), downloads s3://<bucket>/<prefix>/runs/<run-id>/out/
# to runs/<run-id>/out/, refuses a run with a FAILED marker (printing its
# step) or without a DONE marker, then runs judge against prereg.toml. When
# the local run.toml sets hits_reference, it then runs
# benchmarks/searchbench/check-hits --reference <hits_reference> with the
# round-1 results log and --max-timeouts from the dataset's timeouts band in
# prereg.toml (or the room its answered band leaves under the supported
# statement count, expected_statements less the unsupported band). That budget
# covers Ravel's timeouts only: check-hits does not charge a reference-side
# timeout to it. It keeps that output,
# whose first line names the reference by file name and sha256, in
# runs/<run-id>/check-hits.txt, and fails clearly when check-hits is absent.
# An otel_logs_1b run whose run.toml sets no hits_reference fails with exit 7
# after judging; on the smaller datasets the hits check is skipped, and fetch
# prints that it was.
#
# SB_KIT_RUNS_DIR (default runs/ beside this script) relocates the local
# records, SB_KIT_CHECK_HITS the check-hits script and SB_KIT_PREREG the
# prereg.toml judge reads; kit.test.sh uses all three.
#
# Exit codes:
#   0   judged: every figure present once and inside its band (and the hits
#       check passed, when hits_reference is set)
#   1   judge found a figure outside its band, missing or duplicated
#   3   the run failed on the box: FAILED is in out/ (its step is printed)
#   4   the run has not finished: no DONE in out/
#   5   hits_reference is set and check-hits is absent or not executable
#   6   check-hits failed
#   7   an otel_logs_1b run with no hits_reference: judged, hits not checked
#   64  bad usage, or no local record for the run
#   65  the download failed
set -uo pipefail

usage() {
  cat <<'EOF'
usage: benchmarks/searchbench/kit/fetch.sh RUN_ID

Downloads the run's out/ to runs/RUN_ID/out/ and judges it against
prereg.toml.
EOF
}

KIT_DIR="$(cd "$(dirname "$0")" && pwd)"
RUNS_DIR="${SB_KIT_RUNS_DIR:-$KIT_DIR/runs}"
CHECK_HITS="${SB_KIT_CHECK_HITS:-$KIT_DIR/../check-hits}"
PREREG="${SB_KIT_PREREG:-$KIT_DIR/prereg.toml}"

case "${1:-}" in
  --help|-h) usage; exit 0 ;;
  ""|-*) usage >&2; exit 64 ;;
esac
[ $# -eq 1 ] || { usage >&2; exit 64; }
RUN_ID="$1"
[[ "$RUN_ID" =~ ^searchbench-[0-9TZ-]+$ ]] || { echo "fetch: '$RUN_ID' is not a run id" >&2; exit 64; }
DIR="$RUNS_DIR/$RUN_ID"
RECORD="$DIR/teardown.json"
[ -f "$RECORD" ] && [ -f "$DIR/run.toml" ] \
  || { echo "fetch: no local record for $RUN_ID in $DIR (launch.sh writes teardown.json and run.toml there)" >&2; exit 64; }

field() {
  python3 -B -c 'import json, sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$RECORD" "$1"
}

REGION="$(field region)" || exit 64
BUCKET="$(field bucket)" || exit 64
PREFIX="$(field prefix)" || exit 64
OUT_URI="s3://$BUCKET/$PREFIX/runs/$RUN_ID/out/"

rm -rf "$DIR/out"
mkdir -p "$DIR/out"
aws s3 cp --region "$REGION" --only-show-errors --recursive "$OUT_URI" "$DIR/out/" \
  || { echo "fetch: download of $OUT_URI failed" >&2; exit 65; }

if [ -f "$DIR/out/FAILED" ]; then
  echo "fetch: run $RUN_ID FAILED on the box: $(head -n 1 "$DIR/out/FAILED")" >&2
  exit 3
fi
[ -f "$DIR/out/DONE" ] || { echo "fetch: run $RUN_ID has not finished (no DONE in $OUT_URI)" >&2; exit 4; }

code=0
python3 -B "$KIT_DIR/judge" --prereg "$PREREG" --run-toml "$DIR/run.toml" --out "$DIR/out" || code=$?
[ "$code" -eq 0 ] || code=1

REFERENCE="$(python3 -B "$KIT_DIR/lib/sbkit.py" get "$DIR/run.toml" hits_reference 2>/dev/null || true)"
if [ -z "$REFERENCE" ]; then
  DATASET="$(python3 -B "$KIT_DIR/lib/sbkit.py" get "$DIR/run.toml" dataset)" \
    || { echo "fetch: cannot read dataset from runs/$RUN_ID/run.toml" >&2; exit 64; }
  if [ "$DATASET" = otel_logs_1b ]; then
    echo "fetch: $DATASET needs hits_reference in runs/$RUN_ID/run.toml; set it and run fetch.sh again" >&2
    [ "$code" -ne 0 ] || code=7
  else
    echo "fetch: hits check skipped: run.toml sets no hits_reference"
  fi
else
  if [ ! -x "$CHECK_HITS" ]; then
    echo "fetch: hits_reference is set but $CHECK_HITS is absent or not executable (it comes from issue #4993)" >&2
    exit 5
  fi
  # The timeouts check-hits may leave uncompared: the dataset's timeouts band
  # in prereg.toml, or the room its answered band leaves, or none.
  MAX_TIMEOUTS="$(python3 -B - "$KIT_DIR/lib" "$PREREG" "$DIR/run.toml" <<'PY'
import sys
sys.path.insert(0, sys.argv[1])
import sbkit
prereg = sbkit.parse_toml(sys.argv[2])
ds = sbkit.parse_toml(sys.argv[3])["dataset"]
timeouts = prereg.get("band.%s.timeouts" % ds)
answered = prereg.get("band.%s.answered" % ds)
unsupported = prereg.get("band.%s.unsupported" % ds)
if timeouts:
    print(timeouts["max"])
elif answered and unsupported:
    supported = prereg["meta"]["expected_statements"] - unsupported["max"]
    print(supported - answered["min"])
else:
    print(0)
PY
)" || { echo "fetch: cannot read the timeouts band from prereg.toml" >&2; exit 2; }
  hits=0
  "$CHECK_HITS" --reference "$REFERENCE" --max-timeouts "$MAX_TIMEOUTS" "$DIR/out/round-1.results.log" \
    >"$DIR/check-hits.txt" || hits=$?
  cat "$DIR/check-hits.txt"
  if [ "$hits" -ne 0 ]; then
    echo "fetch: check-hits exited $hits" >&2
    [ "$code" -ne 0 ] || code=6
  fi
fi
exit "$code"
