#!/usr/bin/env bash
# Runs the named measurement runs one at a time, from the repository root:
#   run.sh <commit> <run>...      run = <rel|prof>-<256|512|1024>-<a|b|c>
# Writes <run>.json (stdout), <run>.err (stderr) and <run>.meta beside itself.
set -euo pipefail
commit=$1
shift
out=benchmarks/rlog-compaction/run-group-memory-5419
for run in "$@"; do
  IFS=- read -r build mib _ <<<"$run"
  [ ! -e "$out/$run.json" ] || { echo "refused: $run exists" >&2; exit 1; }
  waited=0
  while awk '{exit !($1 > 6)}' /proc/loadavg; do
    sleep 10
    waited=$((waited + 10))
  done
  scratch=.gate-logs/scratch/$run
  mkdir "$scratch"
  env_args=()
  if [ "$build" = prof ]; then
    env_args=(RAVEL_BENCH_PROFILE_SVG=".gate-logs/$run.svg" RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1)
  fi
  cmd=(env "${env_args[@]}" taskset -c 2,4,5,7 ".gate-logs/bin/$build-$commit"
    --inputs 600 --median-records 9400 --min-records 6000 --max-records 14000
    --streams 1250 --min-streams-per-object 1200 --max-streams-per-object 1250
    --scratch-dir "$scratch" --merge-resident-ceiling-bytes 4294967296
    --l1-part-memory-target-bytes 503316480 --level2-workers 3
    --scatter --scatter-scratch-need-percent 600 --scatter-spill-workers 3
    --scatter-group-memory-bytes $((mib * 1048576)))
  before=$(cut -d' ' -f1 /proc/loadavg)
  start=$(date -u +%FT%TZ)
  code=0
  "${cmd[@]}" >"$out/$run.json" 2>"$out/$run.err" || code=$?
  {
    echo "command: ${cmd[*]}"
    echo "start_utc: $start"
    echo "end_utc: $(date -u +%FT%TZ)"
    echo "waited_for_load_s: $waited"
    echo "load_1m_before: $before"
    echo "load_1m_after: $(cut -d' ' -f1 /proc/loadavg)"
    echo "exit: $code"
  } >"$out/$run.meta"
  rm -rf "$scratch"
  echo "$run exit $code load $before"
done
