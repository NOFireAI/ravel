#!/usr/bin/env bash
# Runs the named measurement runs one at a time, from the repository root:
#   run.sh <commit> <run>...      run = <rel|prof>-<256|512|1024>-<c|d|e>
# Writes <run>.json (stdout), <run>.err (stderr) and <run>.meta beside itself.
# Each run waits up to 30 minutes for a quiet host, then runs either way with
# the state recorded. Runs a and b were made before this check, by a version
# that waited only while the 1-minute load average was above 6.
set -euo pipefail
commit=$1
shift
out=benchmarks/rlog-compaction/run-group-memory-5419
load1() { cut -d' ' -f1 /proc/loadavg; }
builds() { pgrep -cx 'cargo|rustc|clippy-driver' || true; }
free_gb() { df -BG --output=avail . | tail -n 1 | tr -dc 0-9; }
quiet() {
  awk '{exit !($1 < 2)}' /proc/loadavg && [ "$(builds)" -eq 0 ] && [ "$(free_gb)" -ge 60 ]
}
for run in "$@"; do
  IFS=- read -r build mib _ <<<"$run"
  [ ! -e "$out/$run.json" ] || { echo "refused: $run exists" >&2; exit 1; }
  waited=0
  while ! quiet && [ "$waited" -lt 1800 ]; do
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
  before=$(load1)
  builds_before=$(builds)
  free_before=$(free_gb)
  start=$(date -u +%FT%TZ)
  code=0
  "${cmd[@]}" >"$out/$run.json" 2>"$out/$run.err" || code=$?
  {
    echo "command: ${cmd[*]}"
    echo "start_utc: $start"
    echo "end_utc: $(date -u +%FT%TZ)"
    echo "waited_for_load_s: $waited"
    echo "load_1m_before: $before"
    echo "load_1m_after: $(load1)"
    echo "build_processes_before: $builds_before"
    echo "build_processes_after: $(builds)"
    echo "free_gb_before: $free_before"
    echo "exit: $code"
  } >"$out/$run.meta"
  rm -rf "$scratch"
  echo "$run exit $code load $before"
done
