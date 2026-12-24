#!/usr/bin/env bash
# box/run.sh: one selective-investigations run (issue #3699, ADR-3692
# decision 8), from an empty store to results.<lane>.json.
#
#   run.sh --lane local --run-toml FILE --out DIR --bin-dir DIR --rustfs PATH
#          [--pylib DIR] [--dry-run]
#   run.sh --lane s3 --run-toml FILE --out DIR [--dry-run]
#
# --lane local runs on the machine it is started on, against a loopback
# RustFS it starts itself (--rustfs), with ravel-cli and ravel-server release
# binaries already built (--bin-dir; ravel-server with --features sql). It
# never shuts anything down.
#
# --lane s3 runs only on the instance box/launch.sh started (it refuses
# without that box's /root/inv/RUN_ID): it builds both binaries at run.toml's
# box.sha, measures against the real S3 bucket box.store_bucket through the
# instance role, uploads out/ and terminates the instance, on success and on
# failure alike.
#
# --dry-run prints every step (STEP), command (DRY-RUN:) and stamp (STAMP) in
# order and executes nothing; it needs no binary, store or credential.
#
# Steps: bootstrap, store, host, corpus, declare, load-base, then one step per
# run.toml state (fold transitions inside them), then evaluate and finish.
# A failure before the states (or of run.sh's own bookkeeping) ends the run
# with out/FAILED. A load, fold, leaf rebuild, compaction or erasure command
# that exits non-zero inside a state records that state in
# stamps/failed_states.jsonl and the run goes on with the next state. Either
# way the failed command's log is copied to out/logs/, which the upload
# carries, and the FAILED or failed_states line names it.
# out/ holds run.toml, truth.json, calls.jsonl, stamps/ and evaluate.py's
# results.<lane>.json and summary.<lane>.txt; out/work/ holds logs, plans,
# the store's data and the run's secrets and is never uploaded.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INV_DIR="$(cd "$HERE/.." && pwd)"
LIB="$HERE/lib/inv.py"
BOX_ROOT=/root/inv
BOX_MARKER="$BOX_ROOT/RUN_ID"

LANE=""
RUN_TOML_IN=""
OUT=""
BIN_DIR=""
RUSTFS_BIN=""
PYLIB=""
DRY_RUN=0

usage() {
  sed -n '5,8p' "${BASH_SOURCE[0]}" >&2
  exit 64
}

while [ $# -gt 0 ]; do
  case "$1" in
    --lane) LANE="${2:-}"; shift 2 ;;
    --run-toml) RUN_TOML_IN="${2:-}"; shift 2 ;;
    --out) OUT="${2:-}"; shift 2 ;;
    --bin-dir) BIN_DIR="${2:-}"; shift 2 ;;
    --rustfs) RUSTFS_BIN="${2:-}"; shift 2 ;;
    --pylib) PYLIB="${2:-}"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    *) usage ;;
  esac
done
case "$LANE" in local | s3) ;; *) usage ;; esac
[ -n "$RUN_TOML_IN" ] && [ -f "$RUN_TOML_IN" ] && [ -n "$OUT" ] || usage

# The s3 lane terminates the machine it runs on. Outside a dry run it runs
# only where launch.sh's user-data wrote the box marker.
if [ "$LANE" = s3 ] && [ "$DRY_RUN" = 0 ] && [ ! -f "$BOX_MARKER" ]; then
  echo "run.sh: --lane s3 runs only on a box launch.sh started (no $BOX_MARKER); use --dry-run here" >&2
  exit 64
fi
if [ "$LANE" = local ] && [ "$DRY_RUN" = 0 ]; then
  [ -x "$BIN_DIR/ravel-cli" ] && [ -x "$BIN_DIR/ravel-server" ] \
    || { echo "run.sh: --lane local needs --bin-dir holding ravel-cli and ravel-server" >&2; exit 64; }
  [ -x "$RUSTFS_BIN" ] || { echo "run.sh: --lane local needs --rustfs PATH" >&2; exit 64; }
fi

# Amazon Linux 2023's python3 is 3.9, without tomllib; launch.sh's user-data
# installs python3.11 before it starts this script.
# HOST_PY runs what a dry run executes too (config reads, free ports), so a
# dry run of the s3 lane needs only the local python3.
PY=python3
[ "$LANE" = s3 ] && PY=python3.11
HOST_PY="$PY"
[ "$DRY_RUN" = 1 ] && HOST_PY=python3
# A dry run's DRY-RUN lines go to fd 3, the script's stdout, so a command
# whose output the real run sends to a log still prints its line.
exec 3>&1
STAMPS="$OUT/stamps"
WORK="$OUT/work"
RUN_TOML="$OUT/run.toml"
PROGRESS="$WORK/progress.log"
CALLS="$OUT/calls.jsonl"
STATEMENTS="$INV_DIR/statements.toml"
AUTH_DIR="$WORK/auth"
TOKEN_FILE="$WORK/auth/tokens"
CURRENT_STEP=""
# The state run_state is in, and what the failed command of it was
# (failed_at sets them; state_failed and fail_logged read them).
STATE=""
FAIL_STEP=""
FAIL_CODE=0
FAIL_LOG=""
FINISHED=0
SERVER_PID=""
SERVER_N=0
SERVER_LOG=""
STATE_SERVER_LOG=""
RUSTFS_PID=""
VERDICT=none

say() { printf 'run.sh: %s\n' "$*" >&2; }
utc_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
now_hour() { echo $(($(date +%s) / 3600)); }

step() {
  CURRENT_STEP="$1"
  printf 'STEP %s\n' "$1"
  [ "$DRY_RUN" = 1 ] || printf '%s STEP %s\n' "$(utc_now)" "$1" >>"$PROGRESS"
}

run() {
  if [ "$DRY_RUN" = 1 ]; then
    {
      printf 'DRY-RUN:'
      printf ' %q' "$@"
      printf '\n'
    } >&3
    # INV_DRY_RUN_FAIL (the cases' hook): a dry-run command whose words
    # contain it exits 3, so the failure paths run with no binary or store.
    if [ -n "${INV_DRY_RUN_FAIL:-}" ] && [[ " $* " == *"$INV_DRY_RUN_FAIL"* ]]; then
      return 3
    fi
    return 0
  fi
  "$@"
}

# stamp FILE FIELD...: write stamps/FILE (a .jsonl FILE is appended to).
stamp() {
  local file="$1" append=()
  shift
  printf 'STAMP stamps/%s\n' "$file"
  [ "$DRY_RUN" = 1 ] && return 0
  case "$file" in *.jsonl) append=(--append) ;; esac
  "$PY" "$LIB" stamp --file "$STAMPS/$file" ${append[@]+"${append[@]}"} "$@" || fail "stamp $file"
}

cfg() { "$HOST_PY" "$LIB" get "$RUN_TOML_IN" "$@"; }

# --- failure and the end of the run -----------------------------------------

stop_server() {
  [ -n "$SERVER_PID" ] || return 0
  local i
  kill -TERM "$SERVER_PID" 2>/dev/null
  for ((i = 1; i <= 600; i++)); do
    kill -0 "$SERVER_PID" 2>/dev/null || break
    sleep 0.1
  done
  kill -KILL "$SERVER_PID" 2>/dev/null
  wait "$SERVER_PID" 2>/dev/null
  SERVER_PID=""
}

stop_store() {
  [ -n "$RUSTFS_PID" ] || return 0
  kill -TERM "$RUSTFS_PID" 2>/dev/null
  wait "$RUSTFS_PID" 2>/dev/null
  RUSTFS_PID=""
}

# upload_out: every result except the DONE/FAILED marker, which
# upload_marker puts on its own once this has exited 0, so a prefix holding
# a marker holds the results it describes.
upload_out() {
  [ "$LANE" = s3 ] && [ "$DRY_RUN" = 0 ] || return 0
  aws s3 cp --region "$REGION" --only-show-errors --recursive --exclude 'work/*' --exclude DONE \
    --exclude FAILED "$OUT" "$OUT_URI/" || return 1
  aws s3 cp --region "$REGION" --only-show-errors "$PROGRESS" "$OUT_URI/progress.log"
}

upload_marker() {
  [ "$LANE" = s3 ] && [ "$DRY_RUN" = 0 ] || return 0
  aws s3 cp --region "$REGION" --only-show-errors "$OUT/$1" "$OUT_URI/$1"
}

# terminate_self: the s3 lane's last act, through the instance role, then
# shutdown whatever happened (launch.sh set shutdown behavior to terminate).
terminate_self() {
  [ "$LANE" = s3 ] && [ "$DRY_RUN" = 0 ] && [ -f "$BOX_MARKER" ] || return 0
  local token id
  trap - EXIT HUP INT TERM
  token="$(curl -sS --max-time 5 -X PUT http://169.254.169.254/latest/api/token \
    -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')" || token=""
  id="$(curl -sS --max-time 5 -H "X-aws-ec2-metadata-token: $token" \
    http://169.254.169.254/latest/meta-data/instance-id)" || id=""
  if [[ "$id" =~ ^i-[0-9a-z]+$ ]]; then
    aws ec2 terminate-instances --region "$REGION" --instance-ids "$id" --output text >/dev/null
  fi
  shutdown -h now
}

# fail MESSAGE: FAILED naming the step and the message, outputs kept (and on
# the s3 lane uploaded), every process this run started stopped.
fail() {
  FINISHED=1
  say "FAILED step=$CURRENT_STEP: $*"
  [ "$DRY_RUN" = 1 ] && exit 1
  stop_server
  stop_store
  mkdir -p "$OUT"
  printf 'FAILED step=%s at=%s: %s\n' "$CURRENT_STEP" "$(utc_now)" "$*" >"$OUT/FAILED"
  if [ "$LANE" = s3 ]; then
    keep_run_log
    upload_out && upload_marker FAILED
    terminate_self
  fi
  exit 1
}

# keep_log LOG: copy a failed command's log from work/ (never uploaded) to
# out/logs/ (uploaded) and print the copy's path.
keep_log() {
  local kept
  kept="out/logs/$(basename "$1")"
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: copy %s to %s\n' "$1" "$kept" >&3
  elif ! { mkdir -p "$OUT/logs" && cp "$1" "$OUT/logs/"; } 2>/dev/null; then
    kept="none ($1 could not be copied)"
  fi
  printf '%s\n' "$kept"
}

# keep_state_log STATE: copy the log of the last server STATE started or
# sent a call to (STATE_SERVER_LOG) to out/logs/server-<state>-last.log, so a
# state that failed, lost its server or simply ran to completion has its
# server's log travel with out/. Past 2 MB the copy holds only the last 2000
# lines, with a first line noting the truncation and the original size. A
# state that neither started a server nor sent a call (run_state clears
# STATE_SERVER_LOG) copies nothing, rather than an earlier state's log under
# its own name.
keep_state_log() {
  local state="$1" dest size
  dest="out/logs/server-$state-last.log"
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: copy the last server log to %s, truncated to its last 2000 lines past 2 MB\n' "$dest"
    return 0
  fi
  [ -n "$STATE_SERVER_LOG" ] && [ -f "$STATE_SERVER_LOG" ] || return 0
  mkdir -p "$OUT/logs" 2>/dev/null || return 0
  size="$(wc -c <"$STATE_SERVER_LOG" 2>/dev/null || echo 0)"
  size=$((size + 0))  # BSD wc pads the count with spaces
  if [ "$size" -gt 2097152 ]; then
    { printf '... truncated to the last 2000 lines (original %s bytes) ...\n' "$size"
      tail -n 2000 "$STATE_SERVER_LOG"; } >"$OUT/logs/server-$state-last.log" 2>/dev/null
  else
    cp "$STATE_SERVER_LOG" "$OUT/logs/server-$state-last.log" 2>/dev/null
  fi
}

# failed_at STEP CODE [LOG]: name the command that exited CODE, for
# state_failed or fail_logged; returns 1.
failed_at() {
  FAIL_STEP="$1"
  FAIL_CODE="$2"
  FAIL_LOG="${3:-}"
  return 1
}

# fail_logged: fail on the command failed_at named, its log kept.
fail_logged() {
  local kept=none
  [ -z "$FAIL_LOG" ] || kept="$(keep_log "$FAIL_LOG")"
  fail "$FAIL_STEP exit $FAIL_CODE (log $kept)"
}

# fail_log MESSAGE LOG: fail, with the command's log kept and named, for the
# steps before the states whose commands write a log under work/.
fail_log() {
  local kept
  kept="$(keep_log "$2")"
  fail "$1 (log $kept)"
}

# state_failed: the command failed_at named stopped the current state. The
# state is recorded failed with that step, its exit code and its log kept
# under out/logs/; run_state returns and the run goes on with the next state.
state_failed() {
  local kept=none
  [ -z "$FAIL_LOG" ] || kept="$(keep_log "$FAIL_LOG")"
  printf 'STATE-FAILED %s: %s exit %s (log %s); the run goes on\n' "$STATE" "$FAIL_STEP" "$FAIL_CODE" "$kept"
  say "state $STATE failed at $FAIL_STEP (exit $FAIL_CODE), log $kept; the run goes on with the next state"
  [ "$DRY_RUN" = 1 ] || printf '%s STATE-FAILED %s at %s exit %s\n' "$(utc_now)" "$STATE" "$FAIL_STEP" \
    "$FAIL_CODE" >>"$PROGRESS"
  stop_server
  stamp failed_states.jsonl state="$STATE" step="$FAIL_STEP" exit:="$FAIL_CODE" log="$kept" at="$(utc_now)"
}

on_exit() {
  [ "$FINISHED" = 1 ] || fail "unexpected exit"
}
trap on_exit EXIT
trap 'fail "signal"' HUP INT TERM

# --- servers -----------------------------------------------------------------

free_port() {
  "$HOST_PY" -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

# start_server [MODE TOKEN_FILE FLAG...]: the server, in --mode query with
# the run's token file unless the retired_hour state names another mode
# (maintain, which writes its retention tombstones), token file and flags.
start_server() {
  local mode="${1:-query}" tokens="${2:-$TOKEN_FILE}"
  [ "$#" -lt 2 ] || shift 2
  SERVER_N=$((SERVER_N + 1))
  SERVER_LOG="$WORK/server-$SERVER_N.log"
  STATE_SERVER_LOG="$SERVER_LOG"
  if [ "$DRY_RUN" = 1 ]; then
    run "$SERVER_BIN" --mode "$mode" --tenant-token-file "$tokens" ${1+"$@"}
    return 0
  fi
  # --mode query: --mode all runs a scheduled fold and compaction that would
  # change the state under measurement.
  "$SERVER_BIN" --mode "$mode" --store s3 --shards "$SHARDS" --tenant-hash-unkeyed \
    --tenant-token-file "$tokens" --listen-http "127.0.0.1:$HTTP_PORT" \
    --listen-health "127.0.0.1:$HEALTH_PORT" --listen-grpc "127.0.0.1:$GRPC_PORT" \
    --audit-mode off ${SERVER_EXTRA[@]+"${SERVER_EXTRA[@]}"} ${1+"$@"} </dev/null >"$SERVER_LOG" 2>&1 &
  SERVER_PID=$!
  local i
  for ((i = 1; i <= 600; i++)); do
    curl -sf --max-time 2 "http://127.0.0.1:$HEALTH_PORT/readyz" >/dev/null 2>&1 && return 0
    kill -0 "$SERVER_PID" 2>/dev/null || { say "server exited before ready; see $SERVER_LOG"; return 1; }
    sleep 0.2
  done
  say "server not ready after 120 s"
  return 1
}

# drop_page_cache: the s3 lane must drop it; the local lane drops it when it
# can and says so when it cannot (not root).
drop_page_cache() {
  if sync && echo 3 2>/dev/null >/proc/sys/vm/drop_caches; then
    CACHE_DROP=dropped
  elif [ "$LANE" = s3 ]; then
    return 1
  else
    CACHE_DROP="unavailable (not root)"
  fi
}

# restart_for LINE: the server restart and page-cache drop before one cold
# or prefold call, then the startup cache warmup's end, stamped with the
# call's key (and its temp, when the line names one).
restart_for() {
  local line="$1" statement state try temp="" warm
  # Regexes with groups live in variables: bash 3.2 cannot parse them inline.
  local re_statement='"statement": "([^"]+)"' re_state='"state": "([^"]+)"' re_try='"try": ([0-9]+)'
  local re_temp='"temp": "([^"]+)"'
  [[ "$line" =~ $re_statement ]] && statement="${BASH_REMATCH[1]}"
  [[ "$line" =~ $re_state ]] && state="${BASH_REMATCH[1]}"
  [[ "$line" =~ $re_try ]] && try="${BASH_REMATCH[1]}"
  [[ "$line" =~ $re_temp ]] && temp="${BASH_REMATCH[1]}"
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: restart the server for %s/%s, drop the page cache, wait for the warmup\n' "$statement" "$state"
    return 0
  fi
  local t0
  t0="$(date +%s.%N)"
  stop_server
  drop_page_cache || fail "page cache drop before $statement/$state/$try"
  start_server || fail "server start before $statement/$state/$try"
  warm="$("$PY" "$LIB" warmup --log "$SERVER_LOG" --timeout 300)" || fail "warmup of server $SERVER_N"
  "$PY" "$LIB" stamp --file "$STAMPS/restarts.jsonl" --append statement="$statement" state="$state" \
    try:="$try" ${temp:+temp="$temp"} server_n:="$SERVER_N" pid:="$SERVER_PID" cache_drop="$CACHE_DROP" \
    warmup:="$warm" restart_s:="$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN { printf "%.3f", b - a }')" \
    at="$(utc_now)" || fail "stamp restarts.jsonl"
}

# --- steps -------------------------------------------------------------------

load_config() {
  # A dry run creates these (empty) too: the commands it prints redirect
  # into them.
  mkdir -p "$OUT" "$STAMPS" "$WORK" "$AUTH_DIR" || fail "create $OUT"
  [ "$DRY_RUN" = 1 ] || cp "$RUN_TOML_IN" "$RUN_TOML" || fail "copy run.toml"
  local toml_lane
  toml_lane="$(cfg run.lane)" || fail "run.toml run.lane"
  # evaluate.py names its outputs and judges timing by run.toml's lane.
  [ "$toml_lane" = "$LANE" ] || fail "run.toml run.lane is '$toml_lane', not --lane $LANE"
  STATES="$(cfg run.states)" || fail "run.toml run.states"
  COLD_RUNS="$(cfg run.cold_runs)" || fail "run.toml run.cold_runs"
  WARM_RUNS="$(cfg run.warm_runs --default 1)"
  HITS="$(cfg run.hits --default false)"
  MIXED_WAIT="$(cfg run.mixed_wait_max_minutes --default 70)"
  # Set by fold(); empty until a fold ran, which the mixed state checks
  # before it waits (set -u would otherwise end the run there).
  FOLD_HOUR=""
  # Set by leaf_off_flag before the first fold meant to build no leaf.
  LEAF_OFF=""
  LEAF_OFF_READ=0
  RUN_MAX_MINUTES="$(cfg run.max_minutes --default 540)"
  STEP_ESTIMATE_DEFAULT="$(cfg step_estimate_minutes.default --default 30)"
  NEEDLE_MAX="$(cfg run.needle_blocks_max_objects --default 0)"
  SPLIT_BASE="$(cfg run.split_base_load --default false)"
  MP_TPH="$(cfg many_parts.traces_per_hour --default 10)"
  MP_MAX_ENTRIES="$(cfg many_parts.snapshot_part_max_entries --default 1)"
  # ADR-3939's harness-state amendment ("Two states"): the 7-day state at box
  # D's logs rate, the 30-day state at a reduced one (README "day_parts_N").
  DP7_TPD="$(cfg day_parts.traces_per_day_7 --default 19999992)"
  DP30_TPD="$(cfg day_parts.traces_per_day_30 --default 4000008)"
  # The 30-day state's leaf build budget: run.example.toml [day_parts] gives
  # the arithmetic that puts S (slices per day part) at 3 or more.
  DP30_MAX_PAIRS="$(cfg day_parts.key_index_build_max_pairs_30 --default 1600000)"
  RH_C1="$(cfg retired_hour.c1_sha --default "")"
  RH_R2="$(cfg retired_hour.r2_sha --default "")"
  RH_INTERVAL="$(cfg retired_hour.maintain_interval_secs --default 30)"
  RH_WAIT="$(cfg retired_hour.wait_minutes --default 20)"
  # The repair_arms state's pair budgets, one arm each in this order (README
  # "repair_arms"); read only when run.states lists repair_arms.
  REPAIR_BUDGETS=""
  # The day_parts_N states listed, as "7 30"; DP7_OK is set once day_parts_7
  # built its tenant, which retired_hour runs on.
  DP_DAYS=""
  DP7_OK=0
  TRACES="$(cfg corpus.traces)" || fail "run.toml corpus.traces"
  HOURS="$(cfg corpus.hours)" || fail "run.toml corpus.hours"
  SEED="$(cfg corpus.seed)" || fail "run.toml corpus.seed"
  SPANS_PER="$(cfg corpus.spans_per_trace --default 10)"
  LOGS_PER="$(cfg corpus.logs_per_trace --default 5)"
  TENANT="$(cfg server.tenant --default inv)"
  SHARDS="$(cfg server.shards --default 8)"
  SERVER_EXTRA=()
  local budget extra_flags
  budget="$(cfg server.memory_budget_bytes --default "")"
  [ -z "$budget" ] || SERVER_EXTRA+=(--memory-budget-bytes "$budget")
  extra_flags="$("$HOST_PY" "$LIB" server-extra-flags "$RUN_TOML_IN")" || fail "run.toml server.extra_flags"
  # One element per line, read as is: no word splitting and no globbing, so
  # "--flag=*" reaches the server as written.
  local flag
  while IFS= read -r flag; do
    case "$flag" in
      --count-index-reads | --count-index-reads=*)
        fail "run.toml server.extra_flags names $flag; run.sh passes --count-index-reads=false itself" ;;
    esac
    [ -z "$flag" ] || SERVER_EXTRA+=("$flag")
  done <<EOF
$extra_flags
EOF
  # The has_word count statements measure the scan; the server's default
  # answers them from the count index. On every server start_server launches,
  # and in the stamped server_flags.
  SERVER_EXTRA+=(--count-index-reads=false)
  RQ_STATS="${RQ_STATS:-1}"
  if [ "$LANE" = s3 ]; then
    SHA="$(cfg box.sha)" || fail "run.toml box.sha"
    REPO_URL="$(cfg box.repo_url)" || fail "run.toml box.repo_url"
    REGION="$(cfg box.region)" || fail "run.toml box.region"
    STORE_BUCKET="$(cfg box.store_bucket)" || fail "run.toml box.store_bucket"
    local bucket prefix run_id=DRY-RUN
    bucket="$(cfg box.bucket)" || fail "run.toml box.bucket"
    prefix="$(cfg box.prefix --default investigations)"
    [ "$DRY_RUN" = 1 ] || run_id="$(cat "$BOX_MARKER")"
    OUT_URI="s3://$bucket/$prefix/runs/$run_id/out"
    # user-data starts this script with no HOME; rustup installs under it.
    [ "$DRY_RUN" = 1 ] || export HOME="$BOX_ROOT"
    BIN_DIR="$BOX_ROOT/bin"
    SERVER_BIN="$BIN_DIR/ravel-server-$SHA"
    BIN="$BIN_DIR/ravel-cli-$SHA"
    PYLIB="$BOX_ROOT/pylib"
  else
    SERVER_BIN="$BIN_DIR/ravel-server"
    BIN="$BIN_DIR/ravel-cli"
  fi
  [ -z "$PYLIB" ] || export PYTHONPATH="$PYLIB${PYTHONPATH:+:$PYTHONPATH}"
  HITS_CORPUS="$INV_DIR/../clickbench/hits.corpus.json"
  HITS_MAPPING="$INV_DIR/../clickbench/hits.mapping.toml"
  CLI=("$BIN" --store s3 --tenant-hash-unkeyed)
  # tenant:store-signal:label for every fold, leaf rebuild and inspect stamp
  # of the shared states; a many_parts_N state folds its own tenant alone.
  TRIPLES="$TENANT:spans:spans $TENANT:logs:logs"
  [ "$HITS" != true ] || TRIPLES="$TRIPLES hits:logs:hits"
  TENANTS="$TENANT"
  [ "$HITS" != true ] || TENANTS="$TENANTS hits"
  MP_SIZES=""
  local s rh_seen=0
  for s in $STATES; do
    # retired_hour's maintain server compacts every tenant with a durable
    # config record (services/ravel-server/src/maintain.rs), whatever its
    # token file names, so no state may measure a tenant after it.
    [ "$rh_seen" = 0 ] || fail "run.toml run.states: $s is listed after retired_hour, whose maintain pass can compact every tenant's buckets; list retired_hour last"
    case "$s" in
      many_parts_*)
        [[ "${s#many_parts_}" =~ ^[1-9][0-9]*$ ]] || fail "run.toml state $s: N must be a positive integer"
        MP_SIZES="$MP_SIZES ${s#many_parts_}"
        TENANTS="$TENANTS mp${s#many_parts_}" ;;
      day_parts_7 | day_parts_30)
        local tpd="$DP7_TPD"
        [ "$s" = day_parts_7 ] || tpd="$DP30_TPD"
        # --even-hours deals traces / hours to every hour: a whole number only
        # when the per-day count is a multiple of 24.
        [[ "$tpd" =~ ^[1-9][0-9]*$ ]] && [ $((tpd % 24)) = 0 ] \
          || fail "run.toml day_parts.traces_per_day_${s#day_parts_} = $tpd: not a positive multiple of 24"
        [ "$s" = day_parts_7 ] || [[ "$DP30_MAX_PAIRS" =~ ^[1-9][0-9]*$ ]] \
          || fail "run.toml day_parts.key_index_build_max_pairs_30 = $DP30_MAX_PAIRS: not a positive whole number"
        fold_binary_shas_set "$s"
        DP_DAYS="$DP_DAYS ${s#day_parts_}"
        TENANTS="$TENANTS dp${s#day_parts_}" ;;
      retired_hour)
        case " $DP_DAYS " in
          *" 7 "*) ;;
          *) fail "run.toml run.states: retired_hour runs on the day_parts_7 tenant, so day_parts_7 must come before it" ;;
        esac
        fold_binary_shas_set "$s"
        [[ "$RH_INTERVAL" =~ ^[1-9][0-9]*$ ]] || fail "run.toml retired_hour.maintain_interval_secs = $RH_INTERVAL: not a positive whole number"
        [[ "$RH_WAIT" =~ ^[1-9][0-9]*$ ]] || fail "run.toml retired_hour.wait_minutes = $RH_WAIT: not a positive whole number"
        rh_seen=1 ;;
      repair_arms)
        REPAIR_BUDGETS="$(cfg repair.budgets --default "")" || fail "run.toml repair.budgets"
        [ -n "$REPAIR_BUDGETS" ] || fail "run.toml run.states lists repair_arms and repair.budgets is absent or empty"
        local b seen=" "
        for b in $REPAIR_BUDGETS; do
          [[ "$b" =~ ^[1-9][0-9]*$ ]] || fail "run.toml repair.budgets: $b is not a positive whole number"
          case "$seen" in *" $b "*) fail "run.toml repair.budgets: $b is listed twice, and each arm needs its own tenant" ;; esac
          seen="$seen$b "
          TENANTS="$TENANTS $(repair_tenant "$b")"
        done ;;
      unfolded | folded_no_leaves | folded_leaves | mixed | advanced_leaves | compaction_in_flight | erasure_in_flight) ;;
      *) fail "run.toml run.states: unknown state $s" ;;
    esac
    estimate_s "$s" >/dev/null || fail "run.toml step_estimate_minutes.$s"
  done
  SERVER_FLAGS="--mode query --store s3 --shards $SHARDS --tenant-hash-unkeyed --audit-mode off ${SERVER_EXTRA[*]+${SERVER_EXTRA[*]}}"
  RUN_START="$(date +%s)"
}

# fold_binary_shas_set STATE: refuses an empty [retired_hour] c1_sha or
# r2_sha for a state that writes a fold binary stamp. An empty SHA reads as
# not carried, which turns A3, A4, W3 and W8 not requested instead of judged.
fold_binary_shas_set() {
  [ -n "$RH_C1" ] || fail "run.toml retired_hour.c1_sha is empty: $1 writes the fold binary stamp, which needs it"
  [ -n "$RH_R2" ] || fail "run.toml retired_hour.r2_sha is empty: $1 writes the fold binary stamp, which needs it"
}

# build_pkg NAME CARGO_ARGS...: one release build of the clone from inside
# it, with frame pointers, into the shared target; its output goes to
# out/build-NAME.log so a failed build travels with the FAILED marker.
build_pkg() {
  local name="$1"
  shift
  # One command for the dry run and the real run, so the dry run shows the
  # directory the build runs in (env -C: coreutils 8.28 and later; Amazon
  # Linux 2023 ships 9.x).
  local cmd=(env -C "$BOX_ROOT/ravel" CARGO_TARGET_DIR="$BOX_ROOT/target-fp" RUSTFLAGS="-C force-frame-pointers=yes"
    cargo build --release --locked "$@")
  if [ "$DRY_RUN" = 1 ]; then
    run ${cmd[@]+"${cmd[@]}"}
    return 0
  fi
  mkdir -p "$OUT"
  run ${cmd[@]+"${cmd[@]}"} >"$OUT/build-$name.log" 2>&1
}

# keep_run_log: copy the box's own run.log (launch.sh's user-data redirects
# run.sh's output there, outside out/) into out/, so one upload carries
# whatever a FAILED marker names.
keep_run_log() {
  [ "$LANE" = s3 ] && [ "$DRY_RUN" = 0 ] || return 0
  [ -f "$BOX_ROOT/run.log" ] || return 0
  mkdir -p "$OUT"
  cp "$BOX_ROOT/run.log" "$OUT/run.log" 2>/dev/null || true
}

step_bootstrap() {
  step bootstrap
  if [ "$LANE" = s3 ]; then
    local src="$BOX_ROOT/ravel" target="$BOX_ROOT/target-fp"
    run dnf install -y git gcc gcc-c++ make cmake pkgconfig openssl-devel perl jq python3.11 python3.11-pip \
      || fail "dnf install"
    run "$PY" -m pip install --quiet --target "$PYLIB" pyarrow==17.0.0 || fail "pip install pyarrow"
    run curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o "$BOX_ROOT/rustup-init.sh" || fail "rustup download"
    run sh "$BOX_ROOT/rustup-init.sh" -y --default-toolchain none || fail "rustup install"
    [ "$DRY_RUN" = 1 ] || . "$HOME/.cargo/env" || fail "cargo env"
    run rm -rf "$src"
    run git clone "$REPO_URL" "$src" || fail "git clone"
    run git -C "$src" checkout -q --detach "$SHA" || fail "checkout $SHA"
    if [ "$DRY_RUN" = 0 ]; then
      [ "$(git -C "$src" rev-parse HEAD)" = "$SHA" ] || fail "HEAD is not $SHA"
      [ -z "$(git -C "$src" status --porcelain)" ] || fail "checkout is dirty"
    fi
    # Two invocations, not one: a combined -p ravel-cli -p ravel-server
    # --features ravel-server/sql build left ravel-server without its SQL
    # routes (404) on this tree. Each runs inside the clone (build_pkg):
    # rustup reads rust-toolchain.toml from the current directory, not from
    # --manifest-path, and the installer above sets no default toolchain.
    build_pkg ravel-cli -p ravel-cli || fail "build ravel-cli (out/build-ravel-cli.log)"
    build_pkg ravel-server -p ravel-server --features sql || fail "build ravel-server (out/build-ravel-server.log)"
    run install -D -m 0755 "$target/release/ravel-cli" "$BIN" || fail "install ravel-cli"
    run install -D -m 0755 "$target/release/ravel-server" "$SERVER_BIN" || fail "install ravel-server"
    stamp build.json lane=s3 sha="$SHA" build="separate cargo build --release --locked per package, RUSTFLAGS=-C force-frame-pointers=yes, ravel-server --features sql" \
      ravel_cli_sha256="$(sha256 "$BIN")" ravel_server_sha256="$(sha256 "$SERVER_BIN")" \
      rustc="$([ "$DRY_RUN" = 1 ] && echo dry-run || (cd "$src" && rustc --version))"
  else
    local sha dirty porcelain
    sha="$(git -C "$INV_DIR" rev-parse HEAD 2>/dev/null)" || sha=unknown
    # A git status that fails is no count: null, which evaluate.py reports
    # missing.
    if porcelain="$(git -C "$INV_DIR" status --porcelain -- . 2>/dev/null)"; then
      dirty=0
      [ -z "$porcelain" ] || dirty="$(printf '%s\n' "$porcelain" | wc -l | tr -d ' ')"
    else
      dirty=null
    fi
    [ "$DRY_RUN" = 0 ] || printf 'DRY-RUN: build.json dirty_paths %s\n' "$dirty"
    stamp build.json lane=local sha="$sha" dirty_paths:="$dirty" \
      build="prebuilt binaries from --bin-dir; README.md \"Local lane\" gives the build" \
      ravel_cli_sha256="$(sha256 "$BIN")" ravel_server_sha256="$(sha256 "$SERVER_BIN")"
  fi
  # Every server start passes --count-index-reads=false. A server from before
  # the count-index default flip takes no value there and would refuse its
  # command line only at the first measurement, so ask it here.
  run "$SERVER_BIN" --count-index-reads=false --help >/dev/null 2>&1 \
    || fail "ravel-server refuses --count-index-reads=false: box.sha (or --bin-dir) must be at or after the count-index default flip"
}

sha256() {
  [ "$DRY_RUN" = 1 ] && { echo dry-run; return 0; }
  sha256sum "$1" | cut -d' ' -f1
}

write_secrets() {
  [ "$DRY_RUN" = 1 ] && return 0
  local t tok
  (
    umask 077
    : >"$TOKEN_FILE"
    for t in $TENANTS; do
      tok="$("$PY" -c 'import secrets; print(secrets.token_hex(24))')" || exit 1
      printf '%s=%s\n' "$tok" "$t" >>"$TOKEN_FILE"
      printf 'Authorization: Bearer %s\n' "$tok" >"$AUTH_DIR/$t.auth"
    done
  )
}

# stamp_tenants: every tenant's hash, for the per-tenant census.
stamp_tenants() {
  local t out fields=() re_hash='t/([0-9a-f]+)/'
  for t in $TENANTS; do
    if [ "$DRY_RUN" = 1 ]; then
      run "${CLI[@]}" tenancy resolve "$t"
      continue
    fi
    out="$("${CLI[@]}" tenancy resolve "$t" 2>&1)" || fail "tenancy resolve $t: $out"
    [[ "$out" =~ $re_hash ]] || fail "tenancy resolve $t printed no t/<hash>/: $out"
    fields+=("$t=${BASH_REMATCH[1]}")
  done
  stamp tenants.json ${fields[@]+"${fields[@]}"}
}

step_store() {
  step store
  write_secrets || fail "secrets"
  HTTP_PORT="$(free_port)" HEALTH_PORT="$(free_port)" GRPC_PORT="$(free_port)" || fail "free ports"
  if [ "$LANE" = local ]; then
    local port key secret
    port="$(free_port)" || fail "free port"
    key="$("$HOST_PY" -c 'import secrets; print(secrets.token_hex(10))')"
    secret="$("$HOST_PY" -c 'import secrets; print(secrets.token_hex(20))')"
    export RAVEL_S3_ENDPOINT="http://127.0.0.1:$port" RAVEL_S3_BUCKET=ravel-inv RAVEL_S3_REGION=us-east-1 \
      RAVEL_S3_ACCESS_KEY="$key" RAVEL_S3_SECRET_KEY="$secret"
    if [ "$DRY_RUN" = 1 ]; then
      run "$RUSTFS_BIN" --address "127.0.0.1:PORT" "$WORK/rustfs-data"
    else
      mkdir -p "$WORK/rustfs-data"
      RUSTFS_ACCESS_KEY="$key" RUSTFS_SECRET_KEY="$secret" \
        "$RUSTFS_BIN" --address "127.0.0.1:$port" "$WORK/rustfs-data" </dev/null >"$WORK/rustfs.log" 2>&1 &
      RUSTFS_PID=$!
    fi
    run "$PY" "$LIB" s3 wait --timeout 120 || fail_log "RustFS did not answer" "$WORK/rustfs.log"
    local i ok=0
    for i in 1 2 3 4 5 6 7 8 9 10; do
      run "$PY" "$LIB" s3 mkbucket && { ok=1; break; }
      sleep 1
    done
    [ "$ok" = 1 ] || fail "create bucket"
  else
    export RAVEL_S3_AUTH=instance-role RAVEL_S3_BUCKET="$STORE_BUCKET" RAVEL_S3_REGION="$REGION"
    local listing="$WORK/store-listing.json"
    run aws s3api list-objects-v2 --region "$REGION" --bucket "$STORE_BUCKET" --max-items 1 --output json \
      >"$listing" || fail "list store_bucket"
    if [ "$DRY_RUN" = 0 ] && grep -q '"Key"' "$listing"; then
      fail "store_bucket $STORE_BUCKET is not empty"
    fi
  fi
  run "${CLI[@]}" store qualify >"$WORK/qualify.out" 2>&1 || fail_log "store qualify" "$WORK/qualify.out"
  stamp store.json lane="$LANE" bucket="${RAVEL_S3_BUCKET:-}" qualified:=true empty_at_start:=true at="$(utc_now)"
  stamp_tenants
}

step_host() {
  step host
  local itype=local
  if [ "$LANE" = s3 ] && [ "$DRY_RUN" = 0 ]; then
    local token
    token="$(curl -sS --max-time 5 -X PUT http://169.254.169.254/latest/api/token \
      -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')"
    itype="$(curl -sS --max-time 5 -H "X-aws-ec2-metadata-token: $token" \
      http://169.254.169.254/latest/meta-data/instance-type)" || itype=unknown
  fi
  [ "$DRY_RUN" = 1 ] || drop_page_cache || fail "page cache drop (the s3 lane needs root)"
  stamp host.json lane="$LANE" arch="$(uname -m)" nproc:="$(nproc)" kernel="$(uname -r)" \
    mem_total_kb:="$(mem_total_kb)" instance_type="$itype" \
    page_cache_drop="${CACHE_DROP:-dry-run}" disk="$(df -h "$OUT" 2>/dev/null | tail -n 1)" \
    rq_stats="$RQ_STATS" at="$(utc_now)"
}

# mem_total_kb: /proc/meminfo's MemTotal; on a local lane without /proc
# (macOS), hw.memsize in KiB; null when neither answers.
mem_total_kb() {
  local kb
  kb="$(awk '/^MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null)"
  [ -n "$kb" ] || kb="$(sysctl -n hw.memsize 2>/dev/null | awk '{print int($1 / 1024)}')"
  printf '%s\n' "${kb:-null}"
}

step_corpus() {
  step corpus
  local h0 extra_traces n subs=() mp="{}" dp="{}"
  h0="$(now_hour)"
  CORPUS_H0="$h0"
  extra_traces=$((TRACES / HOURS))
  [ "$extra_traces" -ge 1 ] || extra_traces=1
  run "$PY" "$INV_DIR/gen_corpus.py" --traces "$TRACES" --hours "$HOURS" --seed "$SEED" \
    --spans-per-trace "$SPANS_PER" --logs-per-trace "$LOGS_PER" --start-hour $((h0 - HOURS)) \
    --format parquet --out "$WORK/corpus" >"$WORK/corpus.out" 2>&1 || fail_log "gen_corpus base" "$WORK/corpus.out"
  # The mixed state's extra hour: planted like the base corpus (its own saved
  # traces, request id, needles and failing cell), a different seed so no
  # trace id repeats, event time the hour after the base corpus.
  run "$PY" "$INV_DIR/gen_corpus.py" --traces "$extra_traces" --hours 1 --seed $((SEED + 1)) \
    --spans-per-trace "$SPANS_PER" --logs-per-trace "$LOGS_PER" --start-hour "$h0" --tail \
    --format parquet --out "$WORK/corpus-tail" >"$WORK/corpus-tail.out" 2>&1 \
    || fail_log "gen_corpus tail" "$WORK/corpus-tail.out"
  subs+=(--sub "tail=$WORK/corpus-tail/truth.json")
  # Each many_parts_N tenant's corpus: N event hours ending four hours before
  # this one, so its strided ingest hours (one later than the event hours)
  # all end below the hour the state runs in. --even-hours puts exactly
  # traces_per_hour traces in every hour, so batch k of the strided load (a
  # fixed --batch-rows of rows / N) holds event hour k and nothing else: with
  # a random hour per trace the batches drift off their hours and the loader
  # refuses the first batch whose events pass its ingest hour's end plus
  # max_ingest_lag (README "many_parts_N").
  for n in $MP_SIZES; do
    run "$PY" "$INV_DIR/gen_corpus.py" --traces $((n * MP_TPH)) --hours "$n" --seed $((SEED + n)) --even-hours \
      --spans-per-trace "$SPANS_PER" --logs-per-trace "$LOGS_PER" --start-hour $((h0 - n - 4)) \
      --format parquet --out "$WORK/corpus-mp$n" >"$WORK/corpus-mp$n.out" 2>&1 \
      || fail_log "gen_corpus many_parts_$n" "$WORK/corpus-mp$n.out"
    subs+=(--sub "many_parts_$n=$WORK/corpus-mp$n/truth.json")
    mp="$("$HOST_PY" -c 'import json, sys; d = json.loads(sys.argv[1]); d[sys.argv[2]] = {"traces": int(sys.argv[3]), "hours": int(sys.argv[2]), "seed": int(sys.argv[4]), "start_hour": int(sys.argv[5]), "ingest_hour_start": int(sys.argv[5]) + 1, "even_hours": True}; print(json.dumps(d))' \
      "$mp" "$n" $((n * MP_TPH)) $((SEED + n)) $((h0 - n - 4)))" || fail "many_parts corpus record"
  done
  # Each day_parts_N tenant's corpus: N whole UTC days ending before the
  # current hour (inv.py day-parts-window), traces_per_day_N a day dealt
  # evenly over its hours, so batch k of the strided load (rows / 24N rows)
  # holds event hour k alone. The window is computed here, once, and the
  # state loads it: time only moves forward, so it stays before the hour.
  # One gen_corpus run per UTC day (seed state_seed * 1000 + day, its own
  # present request id), then gen_corpus.py merge-days streams the days into
  # one file per signal and one truth.json, so the generator holds one day
  # in memory whatever N is (README "day_parts_N").
  local tpd start win k dstart days
  for n in $DP_DAYS; do
    tpd="$DP7_TPD"
    [ "$n" = 7 ] || tpd="$DP30_TPD"
    win="$WORK/day-parts-window-$n.json"
    if [ "$DRY_RUN" = 1 ]; then
      run "$PY" "$LIB" day-parts-window --days "$n"
      start="D0_$n"
    else
      "$PY" "$LIB" day-parts-window --days "$n" >"$win" 2>&1 || fail_log "day-parts-window $n" "$win"
      start="$("$PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["start_hour"])' "$win")" \
        || fail "day_parts_$n window start"
    fi
    printf -v "DP_START_$n" '%s' "$start"
    days=()
    for ((k = 0; k < n; k++)); do
      dstart="$start+$((24 * k))"
      [[ "$start" =~ ^[0-9]+$ ]] && dstart=$((start + 24 * k))
      run "$PY" "$INV_DIR/gen_corpus.py" --traces "$tpd" --hours 24 --seed $(((SEED + 100 + n) * 1000 + k)) \
        --even-hours --spans-per-trace "$SPANS_PER" --logs-per-trace "$LOGS_PER" --start-hour "$dstart" \
        --present-id "$(printf 'req-planted-present-d%03d' "$k")" \
        --format parquet --out "$WORK/corpus-dp$n/day-$k" >"$WORK/corpus-dp$n-day$k.out" 2>&1 \
        || fail_log "gen_corpus day_parts_$n day $k" "$WORK/corpus-dp$n-day$k.out"
      days+=(--day "$WORK/corpus-dp$n/day-$k")
    done
    run "$PY" "$INV_DIR/gen_corpus.py" merge-days --seed $((SEED + 100 + n)) --remove-day-rows ${days[@]+"${days[@]}"} \
      --out "$WORK/corpus-dp$n" >"$WORK/corpus-dp$n.out" 2>&1 \
      || fail_log "gen_corpus merge-days day_parts_$n" "$WORK/corpus-dp$n.out"
    # The midnight lookup (statements.toml window "midnight") runs in
    # day_parts_7 only.
    if [ "$n" = 7 ]; then
      run "$PY" "$LIB" midnight-truth --corpus "$WORK/corpus-dp$n" --truth "$WORK/corpus-dp$n/truth.json" \
        >"$WORK/midnight-dp$n.out" 2>&1 || fail_log "midnight-truth day_parts_$n" "$WORK/midnight-dp$n.out"
    fi
    subs+=(--sub "day_parts_$n=$WORK/corpus-dp$n/truth.json")
    dp="$("$HOST_PY" -c 'import json, sys; d = json.loads(sys.argv[1]); d[sys.argv[2]] = {"days": int(sys.argv[2]), "traces_per_day": int(sys.argv[3]), "traces": int(sys.argv[3]) * int(sys.argv[2]), "hours": 24 * int(sys.argv[2]), "merge_seed": int(sys.argv[4]), "day_seeds": [int(sys.argv[4]) * 1000 + k for k in range(int(sys.argv[2]))], "start_hour": sys.argv[5] if not sys.argv[5].isdigit() else int(sys.argv[5]), "even_hours": True}; print(json.dumps(d))' \
      "$dp" "$n" "$tpd" $((SEED + 100 + n)) "$start")" || fail "day_parts corpus record"
  done
  run "$PY" "$LIB" merge-truth --base "$WORK/corpus/truth.json" ${subs[@]+"${subs[@]}"} --out "$OUT/truth.json" \
    || fail "merge-truth"
  stamp corpus.json traces:="$TRACES" hours:="$HOURS" seed:="$SEED" start_hour:=$((h0 - HOURS)) \
    tail_traces:="$extra_traces" tail_seed:=$((SEED + 1)) tail_start_hour:="$h0" many_parts:="$mp" day_parts:="$dp" \
    truth_sha256="$(sha256 "$OUT/truth.json")"
}

# corpus_rows DIR SIGNAL: rows gen_corpus wrote (a dry run prints ROWS).
corpus_rows() {
  [ "$DRY_RUN" = 1 ] && { echo ROWS; return 0; }
  "$PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["rows_written"][sys.argv[2]])' \
    "$1/truth.json" "$2" || fail "rows of $1/$2"
}

# batch_rows ROWS PARTS: ceil(ROWS / PARTS), symbolic in a dry run.
batch_rows() {
  [ "$DRY_RUN" = 1 ] && { echo "ceil($1/$2)"; return 0; }
  echo $((($1 + $2 - 1) / $2))
}

step_declare() {
  step declare
  run "${CLI[@]}" typed-attr-column set "$TENANT" --from-mapping "$WORK/corpus/logs.mapping.toml" \
    --key-index request_id --index-trace-id true --readers-rolled-out >"$WORK/declare.out" 2>&1 \
    || fail_log "typed-attr-column set $TENANT" "$WORK/declare.out"
  run "${CLI[@]}" typed-attr-column show "$TENANT" >"$WORK/declare-show.out" 2>&1 \
    || fail_log "typed-attr-column show" "$WORK/declare-show.out"
  # Each day_parts_N tenant declares the same key index as the shared one,
  # before its load, so its fold can build leaves.
  local n dp_tenants=""
  for n in $DP_DAYS; do
    run "${CLI[@]}" typed-attr-column set "dp$n" --from-mapping "$WORK/corpus-dp$n/logs.mapping.toml" \
      --key-index request_id --index-trace-id true --readers-rolled-out >>"$WORK/declare.out" 2>&1 \
      || fail_log "typed-attr-column set dp$n" "$WORK/declare.out"
    dp_tenants="${dp_tenants:+$dp_tenants }dp$n"
  done
  # So does each repair_arms tenant: its repair then builds both fields.
  local b repair_tenants=""
  for b in $REPAIR_BUDGETS; do
    run "${CLI[@]}" typed-attr-column set "$(repair_tenant "$b")" --from-mapping "$WORK/corpus/logs.mapping.toml" \
      --key-index request_id --index-trace-id true --readers-rolled-out >>"$WORK/declare.out" 2>&1 \
      || fail_log "typed-attr-column set $(repair_tenant "$b")" "$WORK/declare.out"
    repair_tenants="${repair_tenants:+$repair_tenants }$(repair_tenant "$b")"
  done
  local hits_show=""
  if [ "$HITS" = true ]; then
    run "${CLI[@]}" typed-attr-column set hits --from-mapping "$HITS_MAPPING" --key-index UserID \
      --readers-rolled-out >>"$WORK/declare.out" 2>&1 || fail_log "typed-attr-column set hits" "$WORK/declare.out"
    run "${CLI[@]}" typed-attr-column show hits >"$WORK/declare-show-hits.out" 2>&1 \
      || fail_log "typed-attr-column show hits" "$WORK/declare-show-hits.out"
    [ "$DRY_RUN" = 1 ] || hits_show="$(cat "$WORK/declare-show-hits.out")"
  fi
  stamp declare.json tenant="$TENANT" key_index=request_id index_trace_id:=true \
    from_mapping=logs.mapping.toml show="$( [ "$DRY_RUN" = 1 ] || cat "$WORK/declare-show.out")" \
    hits_key_index="$([ "$HITS" = true ] && echo UserID)" hits_show="$hits_show" day_parts_tenants="$dp_tenants" \
    ${repair_tenants:+repair_tenants="$repair_tenants"}
}

# load_signal LABEL SIGNAL CORPUS_DIR TENANT [LOAD_FLAG...]: one measured
# load, stamped in loads.jsonl; non-zero (failed_at set) when it failed.
load_signal() {
  local label="$1" sig="$2" dir="$3" tenant="$4" log m code=0
  shift 4
  log="$WORK/load-$label-$sig.out"
  m="$WORK/load-$label-$sig.measure.json"
  run "$PY" "$LIB" measure --out "$m" --stdout "$log" -- "${CLI[@]}" load --signal "$sig" \
    --parquet "$dir/$sig.parquet" --tenant "$tenant" --mapping "$dir/$sig.mapping.toml" --shards "$SHARDS" \
    "$@" || code=$?
  stamp loads.jsonl hour="$label" signal="$sig" tenant="$tenant" exit:="$code" ingest_hour:="$(now_hour)" \
    flags="$*" measure@="$m" report%="$log"
  [ "$code" = 0 ] || failed_at "load $label/$sig" "$code" "$log"
}

load_hits() {
  local ds="$BOX_ROOT/hits.parquet" url sha rows m="$WORK/load-hits.measure.json" code=0
  url="$(cfg hits.dataset_url)" || fail "run.toml hits.dataset_url"
  sha="$(cfg hits.dataset_sha256)" || fail "run.toml hits.dataset_sha256"
  rows="$(cfg hits.rows_expected)" || fail "run.toml hits.rows_expected"
  run curl -sSfL "$url" -o "$ds" || fail "download $url"
  [ "$DRY_RUN" = 1 ] || [ "$(sha256 "$ds")" = "$sha" ] || fail "hits dataset sha256 is not $sha"
  # The T12 load recipe (#3692): 398 objects at the ADR's object size.
  run "$PY" "$LIB" measure --out "$m" --stdout "$WORK/load-hits.out" -- "${CLI[@]}" load \
    --parquet "$ds" --tenant hits --mapping "$HITS_MAPPING" --shards "$SHARDS" --batch-rows 100000 \
    --target-bytes 1850000000 --max-flush-delay 30s --pipeline-depth 32 --load-memory-bytes 6500000000 \
    || code=$?
  stamp loads.jsonl hour=base signal=hits tenant=hits exit:="$code" rows_expected:="$rows" \
    measure@="$m" report%="$WORK/load-hits.out"
  [ "$code" = 0 ] || { failed_at "load base/hits" "$code" "$WORK/load-hits.out"; fail_logged; }
}

step_load_base() {
  step load-base
  local flags=() sig
  for sig in spans logs; do
    flags=()
    if [ "$SPLIT_BASE" = true ]; then
      # Two batches, each flushed alone: two L0 objects per shard and hour,
      # the inputs compaction_in_flight's compaction needs.
      flags=(--batch-rows "$(batch_rows "$(corpus_rows "$WORK/corpus" "$sig")" 2)" --target-bytes 1)
    fi
    load_signal base "$sig" "$WORK/corpus" "$TENANT" ${flags[@]+"${flags[@]}"} || fail_logged
  done
  [ "$HITS" != true ] || load_hits
}

# fold TRANSITION [FOLD_FLAG...]: one catalog fold per $TRIPLES entry,
# sealing through the current hour (--writers-stopped: nothing else writes).
# Non-zero (failed_at set) at the first fold that failed.
fold() {
  local transition="$1" triple tenant sig label code log m
  shift
  stop_server
  for triple in $TRIPLES; do
    IFS=: read -r tenant sig label <<<"$triple"
    log="$WORK/fold-$transition-$label.out"
    m="$WORK/fold-$transition-$label.measure.json"
    code=0
    run "$PY" "$LIB" measure --out "$m" --stdout "$log" -- "${CLI[@]}" catalog fold --tenant "$tenant" \
      --shards "$SHARDS" --signal "$sig" --writers-stopped --json "$@" || code=$?
    stamp folds.jsonl transition="$transition" tenant="$tenant" signal="$label" kind="fold${1:+ $*}" \
      exit:="$code" hour:="$(now_hour)" measure@="$m" report%="$log"
    [ "$code" = 0 ] || { failed_at "fold $transition/$label" "$code" "$log"; return 1; }
  done
  FOLD_HOUR="$(now_hour)"
}

# leaf_off_flag: LEAF_OFF, the flag that keeps a catalog fold from building
# key-index leaves, read once per run from "$BIN" catalog fold --help into
# work/fold-help-leaves.out: --no-key-index-leaves when an option line lists
# it (a ravel-cli built after issue #4200, which builds leaves unless told
# not to), empty otherwise (built before it: no leaf unless asked). Stamped
# as stamps/fold_flags.json. A dry run prints the read and takes the help
# from INV_DRY_RUN_FOLD_HELP (the cases' hook), else from no text. Non-zero
# (failed_at set) when the help could not be read.
leaf_off_flag() {
  [ "$LEAF_OFF_READ" = 0 ] || return 0
  local help="$WORK/fold-help-leaves.out" code=0
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: %q catalog fold --help lists --no-key-index-leaves\n' "$BIN"
    help="${INV_DRY_RUN_FOLD_HELP:-/dev/null}"
  else
    "$BIN" catalog fold --help >"$help" 2>&1 || code=$?
    [ "$code" = 0 ] || { failed_at "catalog fold --help" "$code" "$help"; return 1; }
  fi
  local option='^ {0,6}(-[[:alnum:]], )?' lists="" spelling=opt-in folds='"folded_no_leaves", "many_parts_N"'
  [ -z "$REPAIR_BUDGETS" ] || folds="$folds, \"repair_arms_B\""
  LEAF_OFF=""
  if grep -Eq -e "${option}--key-index-leaves([ =]|\$)" "$help"; then lists='"--key-index-leaves"'; fi
  if grep -Eq -e "${option}--no-key-index-leaves([ =]|\$)" "$help"; then
    LEAF_OFF=--no-key-index-leaves
    spelling=opt-out
    lists="${lists:+$lists, }\"--no-key-index-leaves\""
  fi
  LEAF_OFF_READ=1
  printf 'LEAF-OFF %s\n' "${LEAF_OFF:-<none>}"
  stamp fold_flags.json leaf_off="$LEAF_OFF" spelling="$spelling" lists:="[$lists]" \
    command="ravel-cli catalog fold --help" folds:="[$folds]"
}

# rebuild_leaves TRANSITION [BUDGET]: attach key-index leaves to the parts
# already in HEAD, per $TRIPLES entry, one ravel-cli process each; BUDGET,
# when given, is the repair's --key-index-build-max-pairs. A
# --key-index-leaves fold right after a plain one has no hour left to seal,
# so it re-encodes nothing and writes no leaf (its report says no_op).
# Non-zero (failed_at set) at the first that failed.
rebuild_leaves() {
  local transition="$1" triple tenant sig label code log m budget=()
  [ -z "${2:-}" ] || budget=(--key-index-build-max-pairs "$2")
  stop_server
  for triple in $TRIPLES; do
    IFS=: read -r tenant sig label <<<"$triple"
    log="$WORK/fold-$transition-$label.out"
    m="$WORK/fold-$transition-$label.measure.json"
    code=0
    run "$PY" "$LIB" measure --out "$m" --stdout "$log" -- "${CLI[@]}" catalog fold --tenant "$tenant" \
      --shards "$SHARDS" --signal "$sig" --rebuild-key-index --json ${budget[@]+"${budget[@]}"} || code=$?
    stamp folds.jsonl transition="$transition" tenant="$tenant" signal="$label" \
      kind="rebuild-key-index${budget[*]+ ${budget[*]}}" exit:="$code" hour:="$(now_hour)" measure@="$m" \
      report%="$log"
    [ "$code" = 0 ] || { failed_at "rebuild-key-index $transition/$label" "$code" "$log"; return 1; }
  done
}

# list_store NAME: the store's census into work/census-NAME.json and its keys
# into work/keys-NAME.tsv, unstamped (census stamps it; retired_hour polls
# with it).
list_store() {
  local name="$1" f="$WORK/census-$1.json"
  local tenants=(--tenants "$STAMPS/tenants.json" --keys-out "$WORK/keys-$1.tsv")
  if [ "$LANE" = local ]; then
    run "$PY" "$LIB" s3 census "${tenants[@]}" --out "$f" || fail "census $name"
  else
    run aws s3api list-objects-v2 --region "$REGION" --bucket "$STORE_BUCKET" --output json \
      >"$WORK/listing-$name.json" || fail_log "list store_bucket for census $name" "$WORK/listing-$name.json"
    run "$PY" "$LIB" census-listing --listing "$WORK/listing-$name.json" --bucket "$STORE_BUCKET" \
      "${tenants[@]}" --out "$f" || fail "census $name"
  fi
}

# census STATE: the store's census (classes, and per tenant and signal) and,
# for every $TRIPLES entry, the state's inspect stamps; then the binaries and
# server flags the state's calls run against.
census() {
  local state="$1" f="$WORK/census-$1.json" keys="$WORK/keys-$1.tsv" triple tenant sig label ranges
  list_store "$state"
  stamp census.jsonl state="$state" census@="$f"
  for triple in $TRIPLES; do
    IFS=: read -r tenant sig label <<<"$triple"
    printf 'STAMP stamps/%s.%s.{catalog,object,kidx}.json stamps/%s.%s.tenant.txt\n' "$state" "$label" "$state" "$label"
    # Row 3 divides probe wire by the unfolded window's candidate objects,
    # counted from every data object's event range.
    ranges=()
    if [ "$state" = unfolded ]; then
      ranges=(--ranges-keys "$keys")
      printf 'STAMP stamps/%s.%s.ranges.json\n' "$state" "$label"
    fi
    run "$PY" "$LIB" inspect-stamp --cli-bin "$BIN" --census "$f" --tenant "$tenant" --signal "$sig" \
      --label "$label" --state "$state" --out-dir "$STAMPS" ${ranges[@]+"${ranges[@]}"} \
      || fail "inspect stamps $state/$label"
  done
  stamp "$state.server.json" state="$state" sha="${SHA:-$(git -C "$INV_DIR" rev-parse HEAD 2>/dev/null)}" \
    ravel_cli_sha256="$(sha256 "$BIN")" ravel_server_sha256="$(sha256 "$SERVER_BIN")" \
    server_flags="$SERVER_FLAGS" \
    fold_off="--mode query runs no scheduled fold or compaction; ravel-server refuses --disable-fold in query mode, so the flag is not passed"
}

# line_statement LINE: a planned call line's "statement" field.
line_statement() {
  local line="$1" re_statement='"statement": "([^"]+)"'
  [[ "$line" =~ $re_statement ]] && printf '%s\n' "${BASH_REMATCH[1]}"
}

# record_server_death LINE N: the Nth death on LINE's call. The dying
# server's log is kept under out/logs/ (named in the appended line), and a
# server_died call is appended to calls.jsonl for LINE's statement/state/
# try/temp, with the exact reason text evaluate.py reports the figure
# missing with.
record_server_death() {
  local line="$1" n="$2" statement state try temp sig=0 code=0 kept=none
  local re_statement='"statement": "([^"]+)"' re_state='"state": "([^"]+)"'
  local re_try='"try": ([0-9]+)' re_temp='"temp": "([^"]+)"'
  [[ "$line" =~ $re_statement ]] && statement="${BASH_REMATCH[1]}"
  [[ "$line" =~ $re_state ]] && state="${BASH_REMATCH[1]}"
  [[ "$line" =~ $re_try ]] && try="${BASH_REMATCH[1]}"
  [[ "$line" =~ $re_temp ]] && temp="${BASH_REMATCH[1]}"
  wait "$SERVER_PID" 2>/dev/null || code=$?
  SERVER_PID=""
  [ "$code" -le 128 ] || sig=$((code - 128))
  [ -z "$SERVER_LOG" ] || kept="$(keep_log "$SERVER_LOG")"
  say "server died (death $n) during $statement/$state try $try, signal $sig; log $kept"
  "$PY" "$LIB" stamp --file "$CALLS" --append statement="$statement" state="$state" try:="$try" \
    temp="$temp" outcome=server_died signal:="$sig" exit:="$code" log="$kept" \
    reason="server died during $statement/$state try $try, signal $sig" at="$(utc_now)" \
    || fail "stamp calls.jsonl server_died"
}

# statements STATE [PLAN_FLAG...]: every planned call of STATE. A cold or
# prefold (--temp prefold) call follows a server restart; an inflight call (--temp inflight) does not. Past
# the run deadline every remaining call is recorded not-run, unsent. A call
# whose server died (inv.py call exit 75, and the process is actually gone)
# is recorded server_died and the loop moves on to the next planned call;
# the dead try is not retried. Nothing is restarted for the dead try: the
# next cold call restarts the server as every cold call does (one
# restarts.jsonl stamp per cold try, under that try's own key), and a warm
# or inflight call reached while the server is down is recorded not-run,
# since it is defined by the server it follows. Three deaths across one
# statement's own tries (moving on to a different statement resets the
# count) stop that statement: its remaining tries are recorded not-run and
# the state goes on with the next statement.
statements() {
  local state="$1" plan="$WORK/plan-$1.jsonl" line flags=() deadline=$((RUN_START + RUN_MAX_MINUTES * 60))
  shift
  local args=(plan --statements "$STATEMENTS" --state "$state" --runs "$COLD_RUNS" --warm-runs "$WARM_RUNS"
    --truth "$OUT/truth.json" --out "$plan" "$@")
  [ "$HITS" != true ] || args+=(--hits --hits-corpus "$HITS_CORPUS")
  run "$PY" "$LIB" "${args[@]}" >/dev/null || fail "plan $state"
  [ "$RQ_STATS" != 1 ] || flags=(--rq-stats)
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: per planned cold call: stop server, drop page cache, start server, wait for readyz and the cache warmup\n'
    stamp restarts.jsonl
    printf 'DRY-RUN: per planned call: RQ_STATS=%s inv.py call --rq-stats --deadline-unix-s RUN_START+%s min into calls.jsonl\n' \
      "$RQ_STATS" "$RUN_MAX_MINUTES"
    return 0
  fi
  local death_statement="" deaths=0 server_down=0 stopped="" stmt code not_run
  while IFS= read -r line; do
    stmt="$(line_statement "$line")"
    [ "$stmt" = "$death_statement" ] || { death_statement="$stmt"; deaths=0; }
    not_run=""
    if [ -n "$stopped" ] && [ "$stmt" = "$stopped" ]; then
      not_run="the server died 3 times during $stmt in $state; its remaining tries were not sent"
    else
      case "$line" in
        *'"unsupported_reason"'* | *'"not_run_reason"'*) ;;
        *'"temp": "cold"'* | *'"temp": "prefold"'*)
          if [ "$(date +%s)" -lt "$deadline" ]; then
            restart_for "$line"
            server_down=0
          fi
          ;;
        *)
          if [ "$server_down" = 1 ]; then
            not_run="the server died earlier in $state and no cold call has restarted it"
          elif [ "$(date +%s)" -lt "$deadline" ]; then
            STATE_SERVER_LOG="$SERVER_LOG"
          fi
          ;;
      esac
    fi
    code=0
    "$PY" "$LIB" call --line "$line" --server "http://127.0.0.1:$HTTP_PORT" --auth-dir "$AUTH_DIR" \
      --pid "${SERVER_PID:-0}" --calls "$CALLS" --deadline-unix-s "$deadline" ${flags[@]+"${flags[@]}"} \
      ${not_run:+--not-run} ${not_run:+"$not_run"} || code=$?
    [ "$code" = 0 ] && continue
    # 75 (inv.py call's own code): the connection failed, and inv.py wrote no
    # calls.jsonl line for it. A server still alive and merely unreachable (a
    # hung request, a refused connection with the process up) is the old,
    # ordinary failure; only an actually dead server is recorded and moved
    # past, not retried: the try is lost (missing from calls.jsonl's view of
    # it, present in the server_died line evaluate.py reads instead), and the
    # loop goes on to the next planned call rather than repeating this one.
    [ "$code" = 75 ] && ! kill -0 "${SERVER_PID:-0}" 2>/dev/null || fail "call against an unreachable server"
    deaths=$((deaths + 1))
    record_server_death "$line" "$deaths"
    server_down=1
    [ "$deaths" -lt 3 ] || stopped="$stmt"
  done <"$plan"
  return 0
}

transition() {
  stamp transitions.jsonl state="$1" at="$(utc_now)" ingest_hour:="$(now_hour)" note="$2"
}

# wait_next_hour: the mixed state's extra hour must land in an ingest hour
# the last fold did not seal; a commit into a sealed hour stays invisible.
wait_next_hour() {
  local deadline=$(($(date +%s) + MIXED_WAIT * 60))
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: wait until the ingest hour is past the last fold hour (at most %s minutes)\n' "$MIXED_WAIT"
    return 0
  fi
  while [ "$(( ($(date +%s) - 5) / 3600 ))" -le "$FOLD_HOUR" ]; do
    [ "$(date +%s)" -lt "$deadline" ] || fail "the hour after $FOLD_HOUR did not start within $MIXED_WAIT minutes"
    sleep 20
  done
}

not_run() {
  printf 'NOT-RUN %s: %s\n' "$1" "$2"
  stamp not_run.jsonl state="$1" reason="$2" at="$(utc_now)"
}

# estimate_s STATE: the seconds one load, fold, leaf rebuild or compaction of
# STATE is taken to need at most, from run.toml [step_estimate_minutes]
# (STATE, else default, else 30 minutes). load_config checks every state's.
estimate_s() {
  local m
  m="$(cfg "step_estimate_minutes.$1" --default "$STEP_ESTIMATE_DEFAULT")" || return 1
  [[ "$m" =~ ^[0-9]+$ ]] || { printf 'run.toml step_estimate_minutes.%s = %s: not whole minutes\n' "$1" "$m" >&2; return 1; }
  printf '%s\n' "$((m * 60))"
}

# fits STATE STEP BOUND_S: true when the run deadline leaves BOUND_S seconds
# for STEP; otherwise STATE is recorded not-run, so evaluate and the upload
# still run before the instance's own cap.
fits() {
  local left=$((RUN_START + RUN_MAX_MINUTES * 60 - $(date +%s)))
  [ "$left" -lt "$3" ] || return 0
  not_run "$1" "deadline: $2 needs up to $3 s, $left s left of run.max_minutes $RUN_MAX_MINUTES"
  return 1
}

# needle_blocks: the logs needles' block counts as rlog inspect reads them,
# beside the generator's own count in truth.json (README "Needles").
needle_blocks() {
  run "$PY" "$LIB" needle-blocks --cli-bin "$BIN" --census "$WORK/census-unfolded.json" \
    --keys "$WORK/keys-unfolded.tsv" --tenant "$TENANT" --truth "$OUT/truth.json" --max-objects "$NEEDLE_MAX" \
    --out "$STAMPS/needle_blocks.json" || fail "needle-blocks"
  printf 'STAMP stamps/needle_blocks.json\n'
}

# compact_child: maintain compact-tenant over every sealed hour of both
# signals, run in the background while the in-flight statements run. The two
# signals compact at once, so each signal's calls can overlap its own
# compaction whichever order the statements run in.
# Each signal whose compaction exited non-zero is a "SIGNAL CODE" line of
# work/compact-failed.txt.
compact_child() {
  local sig pid pids=() code=0 c i=0 sigs=(spans logs)
  for sig in spans logs; do
    "$PY" "$LIB" measure --out "$WORK/compact-$sig.measure.json" --stdout "$WORK/compact-$sig.out" -- \
      "${CLI[@]}" maintain compact-tenant --tenant "$TENANT" --signal "$sig" --shards "$SHARDS" \
      --max-flush-lifetime 0s ${COMPACT_FENCE[@]+"${COMPACT_FENCE[@]}"} --no-claim &
    pids+=("$!")
  done
  for pid in "${pids[@]}"; do
    c=0
    wait "$pid" || c=$?
    if [ "$c" != 0 ]; then
      code="$c"
      printf '%s %s\n' "${sigs[$i]}" "$c" >>"$WORK/compact-failed.txt"
    fi
    i=$((i + 1))
  done
  return "$code"
}

# compact_fence_flags: a ravel-cli whose maintain compact-tenant --help lists
# --late-commit-fence refuses --max-flush-lifetime 0s while that fence is on
# (ADR-4561), and an older one rejects the flag, so COMPACT_FENCE holds
# "--late-commit-fence off" only when this binary's --help lists it.
COMPACT_FENCE=()
compact_fence_flags() {
  local code=0
  COMPACT_FENCE=()
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: %q maintain compact-tenant --help lists --late-commit-fence\n' "$BIN"
    COMPACT_FENCE=(--late-commit-fence off)
    return 0
  fi
  "$BIN" maintain compact-tenant --help >"$WORK/compact-help.out" 2>&1 || code=$?
  [ "$code" = 0 ] || { failed_at "maintain compact-tenant --help" "$code" "$WORK/compact-help.out"; return 1; }
  if grep -q -e '--late-commit-fence' "$WORK/compact-help.out"; then
    COMPACT_FENCE=(--late-commit-fence off)
  fi
  return 0
}

# wait_sealed: compact-tenant seals an hour at its end plus
# --max-flush-lifetime (0s) plus the compactor's 300 s clock-skew allowance,
# so every hour before the current one is compactable 310 s into it.
WAIT_SEALED_MAX_S=310
wait_sealed() {
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: wait until 310 s past the current hour start, so every earlier hour is sealed\n'
    return 0
  fi
  while [ "$(( $(date +%s) % 3600 ))" -lt "$WAIT_SEALED_MAX_S" ]; do
    sleep 10
  done
}

state_compaction() {
  local code=0 sig failed_sig=""
  # The sealed-hour wait and the compaction run back to back: both must fit.
  local compact_s
  compact_s="$(estimate_s compaction_in_flight)" || fail "run.toml step_estimate_minutes.compaction_in_flight"
  fits compaction_in_flight "wait_sealed and compaction" "$((WAIT_SEALED_MAX_S + compact_s))" || return 0
  compact_fence_flags || return 1
  stop_server
  wait_sealed
  # One restart before the in-flight calls; they run against this server.
  restart_for '{"statement": "compaction_in_flight", "state": "compaction_in_flight", "try": 0}'
  transition compaction_in_flight "maintain compact-tenant running in the background"
  if [ "$DRY_RUN" = 1 ]; then
    for sig in spans logs; do
      run "$PY" "$LIB" measure --out "$WORK/compact-$sig.measure.json" --stdout "$WORK/compact-$sig.out" -- \
        "${CLI[@]}" maintain compact-tenant --tenant "$TENANT" --signal "$sig" --shards "$SHARDS" \
        --max-flush-lifetime 0s ${COMPACT_FENCE[@]+"${COMPACT_FENCE[@]}"} --no-claim \
        || { code=$?; failed_sig="${failed_sig:-$sig}"; }
    done
    printf 'DRY-RUN: the compactions above run as background children, both signals at once, while the in-flight calls run\n'
    statements compaction_in_flight --temp inflight
    printf 'DRY-RUN: wait for the compaction child before the next transition\n'
  else
    rm -f "$WORK/compact-failed.txt"
    compact_child </dev/null &
    local child=$!
    statements compaction_in_flight --temp inflight
    wait "$child" || code=$?
    [ ! -s "$WORK/compact-failed.txt" ] || read -r failed_sig code <"$WORK/compact-failed.txt"
  fi
  for sig in spans logs; do
    stamp compaction.jsonl signal="$sig" exit:="$code" measure@="$WORK/compact-$sig.measure.json" \
      report:="$(run "$PY" "$LIB" kv-report --log "$WORK/compact-$sig.out" || echo null)"
  done
  if [ "$code" != 0 ]; then
    failed_at "maintain compact-tenant ${failed_sig:-spans}" "$code" "$WORK/compact-${failed_sig:-spans}.out"
    return 1
  fi
  transition compaction_done "maintain compact-tenant finished"
  census compaction_done
  statements compaction_done
  return 0
}

state_erasure() {
  local rid out="$WORK/erase-submit.out" code=0
  rid="$("$PY" -c 'import json, sys; v = json.load(open(sys.argv[1])).get("erasure_victim"); print(v["request_id"] if v else "")' \
    "$OUT/truth.json" 2>/dev/null)"
  [ "$DRY_RUN" = 0 ] || rid=VICTIM_REQUEST_ID
  if [ -z "$rid" ]; then
    not_run erasure_in_flight "the corpus holds no erasure victim at this scale"
    return 0
  fi
  stop_server
  run "${CLI[@]}" erase status --tenant "$TENANT" --signal logs >"$WORK/erase-status-before.out" 2>&1 \
    || { failed_at "erase status before submit" "$?" "$WORK/erase-status-before.out"; return 1; }
  run "${CLI[@]}" erase submit --tenant "$TENANT" --signal logs --matcher "request_id=$rid" \
    --reason "investigations erasure_in_flight" >"$out" 2>&1 || code=$?
  [ "$code" = 0 ] || { failed_at "erase submit" "$code" "$out"; return 1; }
  run "${CLI[@]}" erase status --tenant "$TENANT" --signal logs >"$WORK/erase-status-after.out" 2>&1 \
    || { failed_at "erase status after submit" "$?" "$WORK/erase-status-after.out"; return 1; }
  # ravel-cli erase status prints "<request id>: PENDING" for a request with
  # a .dreq and no .done (services/ravel-cli/src/erase.rs print_state).
  if [ "$DRY_RUN" = 0 ] && ! grep -q ': PENDING$' "$WORK/erase-status-after.out"; then
    failed_at "erase status after submit shows no PENDING request" 1 "$WORK/erase-status-after.out"
    return 1
  fi
  stamp erasure.jsonl victim_request_id="$rid" \
    submit:="$(run "$PY" "$LIB" kv-report --log "$out" || echo null)" \
    status_before:="$(run "$PY" "$LIB" kv-report --log "$WORK/erase-status-before.out" || echo null)" \
    status_after:="$(run "$PY" "$LIB" kv-report --log "$WORK/erase-status-after.out" || echo null)"
  transition erasure_in_flight "erase submit on the victim's request_id; erase status reads pending"
  census erasure_in_flight
  statements erasure_in_flight
  return 0
}

# state_many_parts N: a fresh spans tenant mpN, one batch per strided ingest
# hour, folded into parts of at most MP_MAX_ENTRIES entries.
state_many_parts() {
  local n="$1" t="mp$1" dir="$WORK/corpus-mp$1" saved="$TRIPLES" start
  local est rows why code=0
  est="$(estimate_s "many_parts_$n")"
  start="$("$HOST_PY" -c 'import sys; print(int(sys.argv[1]) - int(sys.argv[2]) - 3)' "$CORPUS_H0" "$n")"
  fits "many_parts_$n" load "$est" || return 0
  rows="$(batch_rows "$(corpus_rows "$dir" spans)" "$n")"
  # The loader checks each batch's latest event time against its ingest
  # hour's end plus max_ingest_lag before writing it, and a refusal leaves a
  # partial tenant behind. The same check over the whole file first: a
  # corpus it would refuse records the state not-run with that refusal
  # (exit 1, the refusal on stdout). A check that could not run (exit 70 or
  # 64, its error on stderr) fails the state with that log, since an
  # unchecked corpus is not a refused one.
  local stride_log="$WORK/stride-check-mp$n.out"
  why="$(run "$PY" "$LIB" stride-check --parquet "$dir/spans.parquet" --batch-rows "$rows" --batches "$n" \
    --ingest-hour-start "$start" 2>"$stride_log")" || code=$?
  case "$code" in
    0) ;;
    1) not_run "many_parts_$n" "$why"; return 0 ;;
    *) failed_at "stride-check many_parts_$n" "$code" "$stride_log"; return 1 ;;
  esac
  stop_server
  load_signal "many_parts_$n" spans "$dir" "$t" --ingest-hour-stride 1 --ingest-hour-start "$start" \
    --batch-rows "$rows" --target-bytes 1 || return 1
  TRIPLES="$t:spans:spans"
  fits "many_parts_$n" fold "$est" || { TRIPLES="$saved"; return 0; }
  leaf_off_flag || { TRIPLES="$saved"; return 1; }
  fold "many_parts_$n" --snapshot-part-max-entries "$MP_MAX_ENTRIES" ${LEAF_OFF:+"$LEAF_OFF"} || { TRIPLES="$saved"; return 1; }
  fits "many_parts_$n" "leaf rebuild" "$est" || { TRIPLES="$saved"; return 0; }
  rebuild_leaves "many_parts_${n}_leaf_rebuild" || { TRIPLES="$saved"; return 1; }
  transition "many_parts_$n" "tenant $t: $n strided ingest hours from $start, parts of at most $MP_MAX_ENTRIES entries${LEAF_OFF:+, folded with $LEAF_OFF}"
  census "many_parts_$n"
  statements "many_parts_$n" --tenant "$t" --sub "many_parts_$n"
  TRIPLES="$saved"
  return 0
}

# repair_tenant BUDGET: the repair_arms tenant of one arm, the run's tenant
# and the arm's pair budget run together (inv and 8000000 give invr8000000).
repair_tenant() { printf '%sr%s\n' "$TENANT" "$1"; }

# repair_preconditions STATE BUDGET: per $TRIPLES entry,
# stamps/STATE.LABEL.preconditions.json (inv.py repair-preconditions) from the
# state's catalog stamp: each declared field's leaf refs, the parts lacking a
# leaf of one and the largest such part's entries (E), beside the ravel-cli
# path, its SHA-256 and the build SHA the repair runs on. Non-zero (failed_at
# set) when one could not be written.
repair_preconditions() {
  local state="$1" triple tenant sig label fields log code
  for triple in $TRIPLES; do
    IFS=: read -r tenant sig label <<<"$triple"
    fields=trace_id
    [ "$sig" != logs ] || fields=request_id,trace_id
    log="$WORK/preconditions-$state-$label.out"
    code=0
    printf 'STAMP stamps/%s.%s.preconditions.json\n' "$state" "$label"
    run "$PY" "$LIB" repair-preconditions --catalog "$STAMPS/$state.$label.catalog.json" --fields "$fields" \
      --budget "$2" --cli-bin "$BIN" --cli-sha256 "$(sha256 "$BIN")" \
      --sha "${SHA:-$(git -C "$INV_DIR" rev-parse HEAD 2>/dev/null)}" \
      --out "$STAMPS/$state.$label.preconditions.json" >"$log" 2>&1 || code=$?
    [ "$code" = 0 ] || { failed_at "repair-preconditions $state/$label" "$code" "$log"; return 1; }
  done
}

# state_repair_arms: issue #4347's key-index repair at each run.toml
# repair.budgets pair budget, one arm per budget in that order. An arm loads
# the base corpus into its own tenant (repair_tenant; a repair leaves its
# tenant indexed, so no two arms share one), folds it on folded_no_leaves's
# leaf-off path as transition repair_arms_B, stamps what the repair starts
# from (census repair_arms_B, repair_preconditions), then repairs it in a
# fresh ravel-cli process per signal at --key-index-build-max-pairs B as
# transition leaf_rebuild_B. No statement runs. The deadline check covers a
# whole arm, since a part of one measures nothing.
state_repair_arms() {
  local b t saved="$TRIPLES" est
  # One arm's loads, leaf-off fold and repair (run.example.toml derives 35
  # minutes from #4347's pre-registered figures).
  est="$(estimate_s repair_arms)" || fail "run.toml step_estimate_minutes.repair_arms"
  for b in $REPAIR_BUDGETS; do
    t="$(repair_tenant "$b")"
    fits repair_arms "arm $b (the load, fold and repair of tenant $t)" "$est" || return 0
    stop_server
    load_signal "repair_arms_$b" spans "$WORK/corpus" "$t" || return 1
    load_signal "repair_arms_$b" logs "$WORK/corpus" "$t" || return 1
    TRIPLES="$t:spans:spans $t:logs:logs"
    leaf_off_flag || { TRIPLES="$saved"; return 1; }
    fold "repair_arms_$b" ${LEAF_OFF:+"$LEAF_OFF"} || { TRIPLES="$saved"; return 1; }
    transition "repair_arms_$b" "tenant $t: the base corpus, catalog fold --writers-stopped${LEAF_OFF:+ $LEAF_OFF}, no leaves"
    census "repair_arms_$b"
    repair_preconditions "repair_arms_$b" "$b" || { TRIPLES="$saved"; return 1; }
    rebuild_leaves "leaf_rebuild_$b" "$b" || { TRIPLES="$saved"; return 1; }
    transition "leaf_rebuild_$b" "tenant $t: catalog fold --rebuild-key-index --key-index-build-max-pairs $b"
    TRIPLES="$saved"
  done
  transition repair_arms "arms at budgets $REPAIR_BUDGETS, each on its own tenant"
  return 0
}

# fold_binary_stamp STATE: stamps/STATE.logs.fold_binary.json, the fold
# binary's SHA and whether it carries run.toml's [retired_hour] c1_sha and
# r2_sha (inv.py fold-binary; load_config refuses an empty one). Every state whose figures are gated on the binary writes it:
# retired_hour (W2, W3, W8) and day_parts_N (A3, A4). 0 written; 2 when no
# SHA names the binary, the reason in FB_WHY; 1 (failed_at set) on failure.
fold_binary_stamp() {
  local state="$1" repo="$INV_DIR" sha dirty log="$WORK/fold-binary-$1.out"
  FB_WHY=""
  [ "$LANE" != s3 ] || repo="$BOX_ROOT/ravel"
  if [ -n "${SHA:-}" ]; then
    sha="$SHA"
  else
    # The local lane's binaries carry no SHA of their own: the checkout's
    # HEAD names them only when no tracked file differs from it.
    if ! dirty="$(git -C "$INV_DIR" status --porcelain --untracked-files=no 2>&1)"; then
      FB_WHY="git status failed in the checkout, so its HEAD cannot name the fold binary: $dirty"
      return 2
    fi
    if [ -n "$dirty" ]; then
      FB_WHY="run.toml box.sha is empty and the checkout has $(printf '%s\n' "$dirty" | wc -l | tr -d ' ') modified tracked paths, so its HEAD does not name the fold binary $state's figures are judged on; commit them or set box.sha"
      return 2
    fi
    sha="$(git -C "$INV_DIR" rev-parse HEAD 2>/dev/null)"
  fi
  printf 'STAMP stamps/%s.logs.fold_binary.json\n' "$state"
  run "$PY" "$LIB" fold-binary --repo "$repo" --sha "$sha" --c1 "$RH_C1" --r2 "$RH_R2" \
    --out "$STAMPS/$state.logs.fold_binary.json" >"$log" 2>&1 \
    || { failed_at "fold-binary $state" 1 "$log"; return 1; }
  return 0
}

# state_day_parts N: a fresh tenant dpN (spans and logs for 7, logs only for
# 30) over the N whole UTC days step_corpus chose, one strided ingest hour
# per batch; its unfolded (prefold) reference calls; one catalog fold
# --writers-stopped --key-index-leaves, stamped as the state's fold (for 7, a
# second fold over the same HEAD, row A4); the state's calls; then the
# advance as the mixed state makes it, a tail hour loaded into the next
# ingest hour and folded (day_parts_N_advance), stamped.
state_day_parts() {
  local n="$1" t="dp$1" st="day_parts_$1" dir="$WORK/corpus-dp$1" saved="$TRIPLES" start_var="DP_START_$1"
  local start="${!start_var}" sigs="spans logs" sig col rows est why code=0 stride_log label budget=()
  [ "$n" = 7 ] || sigs=logs
  # The 30-day state's reduced rate needs a smaller leaf build budget for S
  # of at least 3 (run.example.toml [day_parts]); both its folds use it, so
  # the advance rebuilds today's leaves at the budget the state built with.
  [ "$n" = 7 ] || budget=(--key-index-build-max-pairs "$DP30_MAX_PAIRS")
  est="$(estimate_s "$st")" || fail "run.toml step_estimate_minutes.$st"
  fits "$st" load "$est" || return 0
  # A3 and A4 are judged only on a binary carrying R2: without the stamp
  # they are incomplete, so a binary no SHA names leaves the state running.
  fold_binary_stamp "$st" || code=$?
  case "$code" in
    0) ;;
    2) printf 'NOTE %s: no fold binary stamp: %s\n' "$st" "$FB_WHY" ;;
    *) return 1 ;;
  esac
  # The loader's own refusal, checked over the whole file first (as
  # many_parts_N does): exit 1 records the state not-run with it.
  for sig in $sigs; do
    col=ts
    [ "$sig" = logs ] || col=end_ts
    rows="$(batch_rows "$(corpus_rows "$dir" "$sig")" $((24 * n)))"
    stride_log="$WORK/stride-check-dp$n-$sig.out"
    code=0
    why="$(run "$PY" "$LIB" stride-check --parquet "$dir/$sig.parquet" --event-column "$col" --batch-rows "$rows" \
      --batches $((24 * n)) --ingest-hour-start "$start" 2>"$stride_log")" || code=$?
    case "$code" in
      0) ;;
      1) not_run "$st" "$sig: $why"; return 0 ;;
      *) failed_at "stride-check $st/$sig" "$code" "$stride_log"; return 1 ;;
    esac
  done
  stop_server
  for sig in $sigs; do
    rows="$(batch_rows "$(corpus_rows "$dir" "$sig")" $((24 * n)))"
    load_signal "$st" "$sig" "$dir" "$t" --ingest-hour-stride 1 --ingest-hour-start "$start" \
      --batch-rows "$rows" --target-bytes 1 || return 1
  done
  TRIPLES=""
  for sig in $sigs; do
    TRIPLES="${TRIPLES:+$TRIPLES }$t:$sig:$sig"
  done
  statements "$st" --temp prefold --tenant "$t" --sub "$st"
  fits "$st" fold "$est" || { TRIPLES="$saved"; return 0; }
  fold "$st" --key-index-leaves ${budget[@]+"${budget[@]}"} || { TRIPLES="$saved"; return 1; }
  if [ "${#budget[@]}" != 0 ]; then
    stamp "$st.logs.build_budget.json" state="$st" tenant="$t" key_index_build_max_pairs:="$DP30_MAX_PAIRS" \
      traces_per_day:="$DP30_TPD" source="run.toml day_parts.key_index_build_max_pairs_30"
  fi
  if [ "$n" = 7 ]; then
    fits "$st" refold "$est" || { TRIPLES="$saved"; return 0; }
    fold "${st}_refold" --key-index-leaves || { TRIPLES="$saved"; return 1; }
  fi
  transition "$st" "tenant $t: $n days from hour $start, one strided ingest hour per batch, catalog fold --writers-stopped --key-index-leaves"
  census "$st"
  for sig in $sigs; do
    printf 'STAMP stamps/%s.%s.day_parts.json\n' "$st" "$sig"
    run "$PY" "$LIB" day-parts-stamp --stamps "$STAMPS" --state "$st" --label "$sig" || fail "day-parts-stamp $st/$sig"
  done
  statements "$st" --tenant "$t" --sub "$st"
  [ "$n" != 7 ] || DP7_OK=1
  # The advance: the state above already measured, so a failure from here on
  # is the derived state's (as mixed records fold_advance's).
  STATE="${st}_advance"
  fits "${st}_advance" "the wait for the next ingest hour" "$((MIXED_WAIT * 60))" || { TRIPLES="$saved"; return 0; }
  wait_next_hour
  fits "${st}_advance" load "$est" || { TRIPLES="$saved"; return 0; }
  stop_server
  # The whole tail in one batch flushed at once, so each (shard, hour) bucket
  # gets one commit and the retired_hour maintain pass has no level-0 pair
  # to compact here: a compaction record in dp7 fails that state.
  for sig in $sigs; do
    rows="$(batch_rows "$(corpus_rows "$WORK/corpus-tail" "$sig")" 1)"
    load_signal "${st}_tail" "$sig" "$WORK/corpus-tail" "$t" --batch-rows "$rows" --target-bytes 1 \
      || { TRIPLES="$saved"; return 1; }
  done
  fits "${st}_advance" fold "$est" || { TRIPLES="$saved"; return 0; }
  fold "${st}_advance" --key-index-leaves ${budget[@]+"${budget[@]}"} || { TRIPLES="$saved"; return 1; }
  transition "${st}_advance" "tenant $t: one tail hour loaded into the next ingest hour, then folded with --key-index-leaves"
  census "${st}_advance"
  for label in $sigs; do
    printf 'STAMP stamps/%s_advance.%s.day_parts.json\n' "$st" "$label"
    run "$PY" "$LIB" day-parts-stamp --stamps "$STAMPS" --state "${st}_advance" --label "$label" \
      || fail "day-parts-stamp ${st}_advance/$label"
  done
  TRIPLES="$saved"
  return 0
}

# retired_hour_tokens: a token file naming dp7 alone. It limits which tenant
# the server authenticates, not which tenants the maintain pass compacts:
# that is every tenant with a durable config record, which is why
# retired_hour runs last (load_config) and maint_records checks dp7.
retired_hour_tokens() {
  local f="$AUTH_DIR/tokens-dp7"
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: write %s, the dp7 line of %s\n' "$f" "$TOKEN_FILE" >&3
  else
    (umask 077 && grep '=dp7$' "$TOKEN_FILE" >"$f") || return 1
  fi
  printf '%s\n' "$f"
}

# maintain_key_file: the --maintain-key-file --mode maintain requires
# (ADR-3130; parse_fragment_keys, services/ravel-server/src/config.rs): one
# 32-byte key as 64 hex characters on its own line, from Python's
# secrets.token_hex(32), written once per run with umask 077. Only this
# run's one maintain process reads it, so no other process has to share it.
maintain_key_file() {
  local f="$AUTH_DIR/maintain.key"
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: write %s, one secrets.token_hex(32) line\n' "$f" >&3
  elif [ ! -s "$f" ]; then
    (umask 077 && "$PY" -c 'import secrets; print("# ravel-server --maintain-key-file, one key per line"); print(secrets.token_hex(32))' >"$f") \
      || return 1
  fi
  printf '%s\n' "$f"
}

# maint_records STATE: the compaction and rewrite records the maintain pass
# added to dp7's logs buckets, from the census before it (keys-STATE-before)
# and after it (keys-STATE-after), stamped as STATE.logs.maint_records.json.
# The fold that follows reconciles any such bucket and re-encodes its day
# part, and W2's and W3's counters are fold-wide, so any added record fails
# the state. Non-zero (failed_at set) on failure.
maint_records() {
  local state="$1" hash code=0 log="$WORK/maint-records-$1.out"
  if [ "$DRY_RUN" = 1 ]; then
    hash=DP7_HASH
  else
    hash="$("$PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["dp7"])' "$STAMPS/tenants.json")" \
      || { failed_at "dp7 hash from tenants.json" 1; return 1; }
  fi
  printf 'STAMP stamps/%s.logs.maint_records.json\n' "$state"
  run "$PY" "$LIB" maint-records --before "$WORK/keys-$state-before.tsv" --after "$WORK/keys-$state-after.tsv" \
    --tenant-hash "$hash" --signal-code l --out "$STAMPS/$state.logs.maint_records.json" >"$log" 2>&1 || code=$?
  [ "$code" = 0 ] || { failed_at "maint-records $state" "$code" "$log"; return 1; }
}

# retire_through STATE K: tombstone ingest hours D0..D0+K of dp7's logs (the
# day_parts_7 load's batches 0..K, D0 the first hour of its oldest day) and
# nothing later. retention-cutoff picks a retention window R that expires
# batch K and not K+1; a maintain-mode server with that window, its own
# fold off, writes the tombstones (ravel-maintain retention.rs); the store
# is listed until every (shard, hour) bucket of those hours that holds a
# commit record holds its tombstone and no other bucket does, at most
# retired_hour.wait_minutes. maint_records then checks the pass compacted
# nothing of dp7's logs. It waits for the ingest hour after the last fold,
# so the fold that follows advances its watermark, and loads the tail
# corpus's logs into dp7 there (STATE_tail), so that fold also publishes a
# new tail as a fold after live ingest does. Then `catalog fold
# --retention-default Rs`, which carries R into the fold and reconciles the
# retirement frontier, is stamped as STATE's fold; the store is listed
# again (keys-STATE-folded) and inv.py part-puts stamps the snapshot parts
# that fold wrote since keys-STATE-after, and how many have a watermark
# hour in D0..D0+23, as STATE.logs.retired_part_puts.json; inv.py fold-watermark
# stamps its watermark before and after as STATE.logs.fold_watermark.json
# and fails the state unless it advanced. A second fold is stamped as
# STATE_refold; then the
# segments a catalog resolve returns for the tombstone stamp's hour, as
# STATE.logs.retired_resolve.json, unless that step does not fit the deadline
# (STATE_resolve recorded not-run) or fails (STEP-FAILED, its log kept): the
# stamp is then not written and the state goes on. Non-zero (failed_at set)
# on any other failure.
retire_through() {
  local state="$1" k="$2" d0="$DP_START_7" cut="$WORK/retention-$1.json" r rows tokens key hash
  local tlog="$WORK/tombstone-check-$1.out" wlog="$WORK/fold-watermark-$1.out" deadline code=0 rflag trows
  local plog="$WORK/part-puts-$1.out"
  rows="$(batch_rows "$(corpus_rows "$WORK/corpus-dp7" logs)" 168)"
  if [ "$DRY_RUN" = 1 ]; then
    run "$PY" "$LIB" retention-cutoff --parquet "$WORK/corpus-dp7/logs.parquet" --event-column ts \
      --batch-rows "$rows" --batch "$k"
    r=RETENTION_S
    rflag="dp7=RETENTION_S"
  else
    "$PY" "$LIB" retention-cutoff --parquet "$WORK/corpus-dp7/logs.parquet" --event-column ts \
      --batch-rows "$rows" --batch "$k" >"$cut" 2>&1 || { failed_at "retention-cutoff $state" "$?" "$cut"; return 1; }
    r="$("$PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["retention_s"])' "$cut")" \
      || { failed_at "retention-cutoff $state" 1 "$cut"; return 1; }
    rflag="dp7=${r}s"
  fi
  tokens="$(retired_hour_tokens)" || { failed_at "dp7 token file $state" 1; return 1; }
  key="$(maintain_key_file)" || { failed_at "maintain key file $state" 1; return 1; }
  stop_server
  list_store "$state-before"
  start_server maintain "$tokens" --maintain-key-file "$key" --disable-fold --retention-tenant "$rflag" \
    --maintain-interval-secs "$RH_INTERVAL" || { failed_at "maintain server $state" 1 "$SERVER_LOG"; return 1; }
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: census and per-bucket tombstone-check --first %s --last %s+%s every %s s until it passes, at most %s minutes\n' \
      "$d0" "$d0" "$k" "$RH_INTERVAL" "$RH_WAIT"
  else
    hash="$("$PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["dp7"])' "$STAMPS/tenants.json")" \
      || fail "dp7 hash from tenants.json"
    deadline=$(($(date +%s) + RH_WAIT * 60))
    while :; do
      list_store "$state-poll"
      code=0
      "$PY" "$LIB" tombstone-check --keys "$WORK/keys-$state-poll.tsv" --tenant-hash "$hash" --signal-code l \
        --first "$d0" --last $((d0 + k)) >"$tlog" 2>&1 || code=$?
      [ "$code" = 0 ] && break
      [ "$code" = 1 ] || { failed_at "tombstone-check $state" "$code" "$tlog"; return 1; }
      [ "$(date +%s)" -lt "$deadline" ] || { failed_at "tombstone-check $state (after $RH_WAIT minutes)" 1 "$tlog"; return 1; }
      sleep "$RH_INTERVAL"
    done
  fi
  stop_server
  stamp "$state.logs.tombstone.json" state="$state" tenant=dp7 signal=logs hour:="$d0" first_hour:="$d0" \
    last_hour:="$([ "$DRY_RUN" = 1 ] && echo null || echo $((d0 + k)))" batches:=$((k + 1)) retention_s="$r" \
    unit="unix hours, the unit catalog part ranges count in" check@="$tlog" cutoff@="$cut"
  list_store "$state-after"
  maint_records "$state" || return 1
  # A fold whose watermark does not advance returns before the retention-
  # frontier reconcile that observes a tombstone. --writers-stopped seals
  # through the wall-clock hour, so the wait for the next hour is what
  # advances it. The tail is not needed for that: it makes the fold publish
  # a new tail part as a fold after live ingest does, in one batch flushed
  # at once, after the maintain pass so nothing compacts it.
  wait_next_hour
  trows="$(batch_rows "$(corpus_rows "$WORK/corpus-tail" logs)" 1)"
  load_signal "${state}_tail" logs "$WORK/corpus-tail" dp7 --batch-rows "$trows" --target-bytes 1 || return 1
  # The fold reads the tenant's retention from --retention-default when the
  # tenant's config record sets none, as dp7's does not; R is the same
  # window the maintain server tombstoned with.
  fold "$state" --key-index-leaves --retention-default "${r}s" || return 1
  # Row W3's part PUTs: the snapshot parts this fold wrote whose watermark
  # hour lies in the tombstoned day, so neither the tail nor a seal of
  # another UTC day enters.
  list_store "$state-folded"
  printf 'STAMP stamps/%s.logs.retired_part_puts.json\n' "$state"
  run "$PY" "$LIB" part-puts --before "$WORK/keys-$state-after.tsv" --after "$WORK/keys-$state-folded.tsv" \
    --tenant-hash "${hash:-DP7_HASH}" --signal-code l --first "$d0" \
    --last "$([ "$DRY_RUN" = 1 ] && echo "$d0+23" || echo $((d0 + 23)))" \
    --out "$STAMPS/$state.logs.retired_part_puts.json" >"$plog" 2>&1 || { failed_at "part-puts $state" "$?" "$plog"; return 1; }
  printf 'STAMP stamps/%s.logs.fold_watermark.json\n' "$state"
  run "$PY" "$LIB" fold-watermark --report "$WORK/fold-$state-logs.out" --state "$state" \
    --out "$STAMPS/$state.logs.fold_watermark.json" >"$wlog" 2>&1 || { failed_at "fold-watermark $state" "$?" "$wlog"; return 1; }
  fold "${state}_refold" --key-index-leaves --retention-default "${r}s" || return 1
  # Row W3's resolve over hour d0: `rlog footprint --tenant` measures every
  # segment a catalog resolve returns, which skips the parts' retired_hours,
  # and hour-segments counts those of ingest hour d0 on either tier. Only
  # W3's segments figure reads this stamp, so a step that does not fit the
  # deadline or fails leaves it unwritten (the figure reads missing) and the
  # state goes on.
  local fp="$WORK/resolve-$state.json" flog="$WORK/resolve-$state.out" est step kept
  est="$(estimate_s retired_hour)" || fail "run.toml step_estimate_minutes.retired_hour"
  fits "${state}_resolve" "rlog footprint" "$est" || return 0
  list_store "$state-resolved"
  code=0
  step="rlog footprint $state"
  run "${CLI[@]}" rlog footprint --tenant dp7 --shards "$SHARDS" --json >"$fp" 2>"$flog" || code=$?
  if [ "$code" = 0 ]; then
    step="hour-segments $state"
    run "$PY" "$LIB" hour-segments --footprint "$fp" --keys "$WORK/keys-$state-resolved.tsv" \
      --tenant-hash "${hash:-DP7_HASH}" --signal-code l --hour "$d0" \
      --out "$STAMPS/$state.logs.retired_resolve.json" >"$flog" 2>&1 || code=$?
  fi
  if [ "$code" != 0 ]; then
    [ "$DRY_RUN" = 1 ] || rm -f "$STAMPS/$state.logs.retired_resolve.json"
    kept="$(keep_log "$flog")"
    printf 'STEP-FAILED %s: %s exit %s (log %s); stamps/%s.logs.retired_resolve.json not written, the state goes on\n' \
      "$state" "$step" "$code" "$kept" "$state"
    say "state $state: $step failed (exit $code), log $kept; its retired_resolve stamp is not written"
    [ "$DRY_RUN" = 1 ] || printf '%s STEP-FAILED %s at %s exit %s\n' "$(utc_now)" "$state" "$step" \
      "$code" >>"$PROGRESS"
    return 0
  fi
  printf 'STAMP stamps/%s.logs.retired_resolve.json\n' "$state"
  return 0
}

# retire_budget_s EST_S: the seconds one retire_through step needs at most.
# The maintain pass runs inside the wait for the ingest hour after
# FOLD_HOUR, so the waits cost whichever of retired_hour.wait_minutes and
# the time to that hour is longer; the tail load and the retention fold
# take EST_S each.
retire_budget_s() {
  local wait_s=$(((${FOLD_HOUR:-0} + 1) * 3600 + 5 - $(date +%s)))
  [ "$wait_s" -gt $((RH_WAIT * 60)) ] || wait_s=$((RH_WAIT * 60))
  printf '%s\n' "$((wait_s + 2 * $1))"
}

# state_retired_hour: on the day_parts_7 tenant (dp7: the 7-day state holds
# the oldest day and the hour-0 part whose retirement the rows measure), the
# first hour of the oldest day tombstoned and reconciled by a fold
# (retired_hour); then the rest of that day (retired_hour_drop, row W3).
# Before either, the fold binary stamp: whether the binary's SHA carries
# run.toml's c1_sha and r2_sha.
state_retired_hour() {
  local saved="$TRIPLES" est code=0
  if [ "$DP7_OK" != 1 ]; then
    not_run retired_hour "the day_parts_7 state did not build its tenant dp7, which this state runs on"
    return 0
  fi
  est="$(estimate_s retired_hour)" || fail "run.toml step_estimate_minutes.retired_hour"
  # Without --retention-default a CLI fold has no retention window, skips
  # the retention-frontier reconcile and never sees the tombstones: every
  # figure would read a fold that retired nothing.
  if [ "$DRY_RUN" = 1 ]; then
    printf 'DRY-RUN: %q catalog fold --help lists --retention-default\n' "$BIN"
  else
    "$BIN" catalog fold --help >"$WORK/fold-help.out" 2>&1 \
      || { failed_at "catalog fold --help" "$?" "$WORK/fold-help.out"; return 1; }
    if ! grep -q -e '--retention-default' "$WORK/fold-help.out"; then
      not_run retired_hour "this ravel-cli's catalog fold --help lists no --retention-default, so its fold carries no retention window and reconciles no tombstone"
      return 0
    fi
  fi
  fold_binary_stamp retired_hour || code=$?
  case "$code" in
    0) ;;
    2) not_run retired_hour "$FB_WHY"; return 0 ;;
    *) return 1 ;;
  esac
  fits retired_hour "maintain retention, the wait for the next ingest hour, the tail load and the retention fold" "$(retire_budget_s "$est")" || return 0
  TRIPLES="dp7:logs:logs"
  retire_through retired_hour 0 || { TRIPLES="$saved"; return 1; }
  transition retired_hour "tenant dp7: ingest hour $DP_START_7 (hour 0 of the oldest day) tombstoned by maintain retention, a tail hour loaded into the next ingest hour, then catalog fold --retention-default"
  census retired_hour
  STATE=retired_hour_drop
  fits retired_hour_drop "maintain retention, the wait for the next ingest hour, the tail load and the retention fold" "$(retire_budget_s "$est")" || { TRIPLES="$saved"; return 0; }
  retire_through retired_hour_drop 23 || { TRIPLES="$saved"; return 1; }
  transition retired_hour_drop "tenant dp7: every hour of the oldest day tombstoned by maintain retention, a tail hour loaded into the next ingest hour, then catalog fold --retention-default"
  census retired_hour_drop
  TRIPLES="$saved"
  return 0
}

state_unfolded() {
  transition unfolded "base hours loaded, no fold"
  census unfolded
  needle_blocks
  statements unfolded
  return 0
}

state_folded_no_leaves() {
  fits folded_no_leaves fold "$(estimate_s folded_no_leaves)" || return 0
  leaf_off_flag || return 1
  fold folded_no_leaves ${LEAF_OFF:+"$LEAF_OFF"} || return 1
  transition folded_no_leaves "catalog fold --writers-stopped${LEAF_OFF:+ $LEAF_OFF}, no leaves"
  census folded_no_leaves
  statements folded_no_leaves
  return 0
}

state_folded_leaves() {
  fits folded_leaves fold "$(estimate_s folded_leaves)" || return 0
  fold folded_leaves --key-index-leaves || return 1
  fits folded_leaves "leaf rebuild" "$(estimate_s folded_leaves)" || return 0
  rebuild_leaves leaf_rebuild || return 1
  transition folded_leaves "catalog fold --writers-stopped --key-index-leaves, then catalog fold --rebuild-key-index"
  census folded_leaves
  statements folded_leaves
  return 0
}

state_mixed() {
  fits mixed "the wait for the next ingest hour" "$((MIXED_WAIT * 60))" || return 0
  if [ -z "$FOLD_HOUR" ]; then
    not_run mixed "no fold ran before the mixed state (its fold states were skipped or not listed), so the tail hour has no sealed hour to follow"
    return 0
  fi
  wait_next_hour
  fits mixed load "$(estimate_s mixed)" || return 0
  stop_server
  load_signal tail spans "$WORK/corpus-tail" "$TENANT" || return 1
  load_signal tail logs "$WORK/corpus-tail" "$TENANT" || return 1
  transition mixed "folded hours plus one unfolded tail hour"
  census mixed
  statements mixed
  fits fold_advance fold "$(estimate_s mixed)" || return 0
  # A failed fold here is fold_advance's, the derived state (as the deadline
  # check above records it), not mixed's: mixed already measured, and a
  # failure recorded against it would discard its figures and every row
  # that requires mixed live.
  fold fold_advance --key-index-leaves || { STATE=fold_advance; return 1; }
  transition fold_advance "the fold that seals the mixed state's tail hour"
  census fold_advance
  return 0
}

# state_advanced_leaves: row 18's key-set lookups against the catalog
# fold_advance left, so the leaves have been through one advance and carry
# its extra slices. It folds nothing. It stamps the state, then fails
# (STATE-FAILED) unless fold_advance folded every signal with
# --key-index-leaves and the logs request_id leaves carry more slices per
# part than the leaf rebuild wrote (inv.py advance-check).
state_advanced_leaves() {
  local log="$WORK/advance-check.out" code=0
  stop_server
  transition advanced_leaves "the catalog fold_advance left: leaves after one advance, no fold"
  census advanced_leaves
  run "$PY" "$LIB" advance-check --stamps "$STAMPS" --labels spans logs >"$log" 2>&1 || code=$?
  [ "$code" = 0 ] || { failed_at "advance-check advanced_leaves" "$code" "$log"; return 1; }
  statements advanced_leaves
  return 0
}

# run_state STATE: one state. A state function returns 0 when it ran or was
# recorded not-run, and 1 after failed_at named the command that stopped it,
# which state_failed records before the run goes on with the next state.
run_state() {
  local state="$1" code=0
  step "state:$state"
  STATE="$state"
  FAIL_STEP=""
  STATE_SERVER_LOG=""
  case "$state" in
    unfolded) state_unfolded ;;
    folded_no_leaves) state_folded_no_leaves ;;
    folded_leaves) state_folded_leaves ;;
    mixed) state_mixed ;;
    advanced_leaves) state_advanced_leaves ;;
    compaction_in_flight) state_compaction ;;
    erasure_in_flight) state_erasure ;;
    many_parts_*) state_many_parts "${state#many_parts_}" ;;
    day_parts_7 | day_parts_30) state_day_parts "${state#day_parts_}" ;;
    retired_hour) state_retired_hour ;;
    repair_arms) state_repair_arms ;;
    *) fail "unknown state $state" ;;
  esac || code=$?
  keep_state_log "$state"
  [ "$code" = 0 ] && return 0
  [ -n "$FAIL_STEP" ] || fail "state $state returned $code with no failed command named"
  state_failed
}

step_evaluate() {
  step evaluate
  stop_server
  local code=0
  run "$PY" "$INV_DIR/evaluate.py" --run "$OUT" >"$WORK/evaluate.out" 2>&1 || code=$?
  case "$code" in
    0) VERDICT=pass ;;
    1)
      # fail or incomplete: the results file names which.
      VERDICT=fail
      [ "$DRY_RUN" = 1 ] || VERDICT="$("$HOST_PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["verdict"])' \
        "$OUT/results.$LANE.json")" || fail "read the verdict from results.$LANE.json" ;;
    *) fail "evaluate.py exit $code" ;;
  esac
  [ "$DRY_RUN" = 1 ] || cat "$WORK/evaluate.out"
}

finish() {
  step finish
  FINISHED=1
  stop_server
  stop_store
  if [ "$DRY_RUN" = 1 ]; then
    [ "$LANE" = local ] || printf 'DRY-RUN: upload out/ (no DONE, FAILED or work/) to %s\n' "$OUT_URI"
    printf 'DRY-RUN: write DONE\n'
    [ "$LANE" = local ] || printf 'DRY-RUN: put DONE to %s/DONE once the upload exited 0, then terminate the instance\n' "$OUT_URI"
    exit 0
  fi
  if [ "$LANE" = s3 ]; then
    keep_run_log
    upload_out || { FINISHED=0; fail "upload out/"; }
  fi
  printf 'DONE verdict=%s at=%s\n' "$VERDICT" "$(utc_now)" >"$OUT/DONE"
  if [ "$LANE" = s3 ]; then
    upload_marker DONE || { FINISHED=0; fail "put DONE"; }
    terminate_self
  fi
  [ "$VERDICT" = pass ]
  exit $?
}

# run_states: every run.toml state in order; a failed one is recorded and
# the next one runs.
run_states() {
  local s elapsed
  for s in $STATES; do
    elapsed=$(($(date +%s) - RUN_START))
    if [ "$elapsed" -ge $((RUN_MAX_MINUTES * 60)) ]; then
      not_run "$s" "deadline: run.max_minutes $RUN_MAX_MINUTES passed ($((elapsed / 60)) minutes elapsed)"
      continue
    fi
    run_state "$s"
  done
}

main() {
  load_config
  [ "$DRY_RUN" = 1 ] || : >"$CALLS"
  step_bootstrap
  step_store
  step_host
  step_corpus
  step_declare
  step_load_base
  run_states
  step_evaluate
  finish
}

# Sourced (the cases' harness for the real, non-dry-run state paths), run.sh
# only defines its functions and parses the arguments given to `source`.
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  main
fi
