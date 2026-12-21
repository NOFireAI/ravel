# shellcheck shell=bash
# Shared by every verb of the searchbench Ravel adapter. Sourced, never run.
#
# Configuration comes only from the RAVEL_SB_* environment variables listed in
# README.md; each verb calls sb_require for the ones it reads, so a missing one
# fails the verb before it does anything.

SB_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Read by the verbs that source this file.
# shellcheck disable=SC2034
SB_MAPPING="$SB_HERE/otel_logs.mapping.toml"
# shellcheck disable=SC2034
SB_QUERIES="$SB_HERE/queries.sql"

sb_die() {
  printf 'ravel adapter: %s\n' "$*" >&2
  exit 1
}

# sb_require VAR...: every named variable is set and non-empty.
sb_require() {
  local v
  for v in "$@"; do
    [ -n "${!v:-}" ] || sb_die "$v is not set (see ravel/README.md)"
  done
}

sb_state() {
  sb_require RAVEL_SB_STATE_DIR
  mkdir -p "$RAVEL_SB_STATE_DIR" || sb_die "cannot create $RAVEL_SB_STATE_DIR"
  RAVEL_SB_STATE_DIR="$(cd "$RAVEL_SB_STATE_DIR" && pwd)" || sb_die "cannot enter $RAVEL_SB_STATE_DIR"
}

# sb_store_env: the RAVEL_S3_* variables both binaries read, from RAVEL_SB_*.
# With RAVEL_SB_S3_ENDPOINT the store is a loopback S3-compatible server with
# static keys; without it, credentials come from the instance role, and static
# keys are refused rather than silently ignored.
sb_store_env() {
  sb_require RAVEL_SB_BUCKET RAVEL_SB_REGION
  unset RAVEL_S3_ENDPOINT RAVEL_S3_ACCESS_KEY RAVEL_S3_SECRET_KEY RAVEL_S3_AUTH \
    RAVEL_S3_SESSION_TOKEN RAVEL_S3_CREDENTIALS_FILE
  # shellcheck disable=SC2153 # RAVEL_SB_* come from the caller's environment
  export RAVEL_S3_BUCKET="$RAVEL_SB_BUCKET" RAVEL_S3_REGION="$RAVEL_SB_REGION"
  if [ -n "${RAVEL_SB_S3_ENDPOINT:-}" ]; then
    sb_require RAVEL_SB_S3_ACCESS_KEY RAVEL_SB_S3_SECRET_KEY
    export RAVEL_S3_ENDPOINT="$RAVEL_SB_S3_ENDPOINT" \
      RAVEL_S3_ACCESS_KEY="$RAVEL_SB_S3_ACCESS_KEY" \
      RAVEL_S3_SECRET_KEY="$RAVEL_SB_S3_SECRET_KEY"
  else
    if [ -n "${RAVEL_SB_S3_ACCESS_KEY:-}${RAVEL_SB_S3_SECRET_KEY:-}" ]; then
      sb_die "RAVEL_SB_S3_ACCESS_KEY/RAVEL_SB_S3_SECRET_KEY are only read with RAVEL_SB_S3_ENDPOINT"
    fi
    export RAVEL_S3_AUTH=instance-role
  fi
}

# sb_refuse_nonempty_tenant: refuses, through sb_die, a tenant that holds
# objects, and one whose size data-size cannot measure. A second load into a
# tenant that holds a corpus counts every row twice. Call it after sb_store_env
# and before anything is stopped, cleared, read or written.
sb_refuse_nonempty_tenant() {
  local size
  size="$("$SB_HERE/data-size")" || sb_die "cannot measure the tenant's objects before the load"
  [ "$size" = 0 ] \
    || sb_die "tenant $RAVEL_SB_TENANT already holds $size bytes in s3://$RAVEL_SB_BUCKET; load into a fresh RAVEL_SB_TENANT"
}

# sb_aws ARGS...: the AWS CLI against the configured store, in a subshell so
# the AWS_* variables stay out of the caller. Call sb_store_env first.
sb_aws() {
  (
    export AWS_DEFAULT_REGION="$RAVEL_SB_REGION" AWS_PAGER=""
    if [ -n "${RAVEL_SB_S3_ENDPOINT:-}" ]; then
      export AWS_ACCESS_KEY_ID="$RAVEL_SB_S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$RAVEL_SB_S3_SECRET_KEY" \
        AWS_EC2_METADATA_DISABLED=true
      exec aws --endpoint-url "$RAVEL_SB_S3_ENDPOINT" "$@"
    fi
    exec aws "$@"
  )
}

# sb_tenancy_args: sets SB_TENANCY_ARGS, the tenant-hash flags every ravel-cli
# and ravel-server invocation carries. With RAVEL_SB_TENANT_HASH_KEY_FILE it is
# --tenant-hash-key-file with that file as an absolute path (start runs the
# server from the state directory); without it, --tenant-hash-unkeyed.
sb_tenancy_args() {
  local f="${RAVEL_SB_TENANT_HASH_KEY_FILE:-}"
  if [ -z "$f" ]; then
    SB_TENANCY_ARGS=(--tenant-hash-unkeyed)
    return 0
  fi
  [ -r "$f" ] || sb_die "RAVEL_SB_TENANT_HASH_KEY_FILE is not a readable file: $f"
  [[ "$f" == /* ]] || f="$PWD/$f"
  SB_TENANCY_ARGS=(--tenant-hash-key-file "$f")
}

# sb_cache_mode: sets SB_CACHE_MODE from RAVEL_SB_CACHE_MODE: tail (the
# default), warm or cold.
sb_cache_mode() {
  SB_CACHE_MODE="${RAVEL_SB_CACHE_MODE:-tail}"
  case "$SB_CACHE_MODE" in
    tail | warm | cold) ;;
    *) sb_die "RAVEL_SB_CACHE_MODE must be tail, warm or cold, got '$SB_CACHE_MODE'" ;;
  esac
}

# sb_count_index_reads: sets SB_COUNT_INDEX_READS from
# RAVEL_SB_COUNT_INDEX_READS, true or false (the default).
sb_count_index_reads() {
  SB_COUNT_INDEX_READS="${RAVEL_SB_COUNT_INDEX_READS:-false}"
  case "$SB_COUNT_INDEX_READS" in
    true | false) ;;
    *) sb_die "RAVEL_SB_COUNT_INDEX_READS must be true or false, got '$SB_COUNT_INDEX_READS'" ;;
  esac
}

# sb_cli ARGS...: ravel-cli against the configured store.
sb_cli() {
  sb_tenancy_args
  "$RAVEL_SB_CLI_BIN" --store s3 "${SB_TENANCY_ARGS[@]}" "$@"
}

# sb_epoch: the wall clock in whole epoch seconds. sb_sleep SECONDS: wait.
# RAVEL_SB_TEST_CLOCK names a file holding epoch seconds, a test hook: sb_epoch
# reads it and sb_sleep adds to it instead of sleeping.
sb_epoch() {
  if [ -n "${RAVEL_SB_TEST_CLOCK:-}" ]; then
    cat "$RAVEL_SB_TEST_CLOCK"
  else
    date +%s
  fi
}
sb_sleep() {
  if [ -n "${RAVEL_SB_TEST_CLOCK:-}" ]; then
    printf '%s\n' "$(($(cat "$RAVEL_SB_TEST_CLOCK") + $1))" >"$RAVEL_SB_TEST_CLOCK"
  else
    sleep "$1"
  fi
}

# sb_tenant_listing OUT: list-objects-v2 (every page) of the tenant's prefix
# into OUT, and the prefix on stdout. Call sb_store_env first.
sb_tenant_listing() {
  local prefix
  prefix="$(sb_cli tenancy resolve "$RAVEL_SB_TENANT")" || sb_die "ravel-cli tenancy resolve failed"
  [[ "$prefix" =~ ^t/[0-9a-zA-Z_-]+/$ ]] || sb_die "tenancy resolve printed no t/<hash>/ prefix: $prefix"
  sb_aws s3api list-objects-v2 --bucket "$RAVEL_SB_BUCKET" --prefix "$prefix" \
    --output json >"$1" || sb_die "listing s3://$RAVEL_SB_BUCKET/$prefix failed"
  printf '%s' "$prefix"
}

# sb_logs_key_segment FOOTPRINT PREFIX: the logs signal's segment of the
# tenant's object keys (PREFIX<segment>/...), read from the keys of the data
# objects in FOOTPRINT (`rlog footprint --json`), which the server's key
# builders wrote. With no object listed (before the first load) it is `l`,
# Signal::Logs.key_prefix() in crates/ravel-types/src/lib.rs. Fails when a key
# lies outside PREFIX or the keys disagree.
sb_logs_key_segment() {
  local segs n
  segs="$(jq -r --arg p "$2" '[.objects[]? | .key
      | if type == "string" and startswith($p) then ltrimstr($p) | split("/")[0]
        else error("footprint object key \(.) is not under \($p)") end]
    | unique | .[]' "$1")" || sb_die "cannot read the object keys of $1"
  n="$(printf '%s' "$segs" | grep -c .)"
  case "$n" in
    0) printf 'l' ;;
    1)
      [[ "$segs" =~ ^[0-9A-Za-z_-]+$ ]] || sb_die "the footprint's object keys carry the signal segment '$segs'"
      printf '%s' "$segs"
      ;;
    *) sb_die "the footprint's object keys carry $n signal segments: $(printf '%s' "$segs" | paste -sd' ' -)" ;;
  esac
}

# sb_backlog_outputs_total BACKLOG: the compaction outputs a `maintain backlog
# --json` report counts, the sum of every bucket's winning_compaction_records
# (each winning compaction record names one output). Fails when a bucket
# carries no such number.
sb_backlog_outputs_total() {
  jq -r '[.buckets[] | .winning_compaction_records]
    | if all(type == "number") then add // 0
      else error("a bucket carries no winning_compaction_records") end' "$1"
}

# sb_server_log_failures LOG: prints every line of LOG (ANSI colour removed)
# that fails a server-compacted load: a count index not published, abandoned,
# or named by its record and not confirmed present (ADR-5255 decision 7,
# ravel-maintain publish.rs and rlog.rs), a run abandoned past
# max_compaction_lifetime (publish.rs, erasure_rewrite.rs), or a unit admitted
# by a forced grant (compact.rs). Exit 0 when it printed any, 1 when LOG has
# none, 2 when LOG cannot be read.
SB_SERVER_FAILURE_PATTERNS=(
  'count index not published'
  'count index abandoned'
  'and not confirmed present'
  'abandoning without publish'
  'compaction admitted a unit whose estimate passes the admission limit'
)
sb_server_log_failures() {
  local p args=()
  [ -r "$1" ] || { printf 'ravel adapter: cannot read server log %s\n' "$1" >&2; return 2; }
  for p in "${SB_SERVER_FAILURE_PATTERNS[@]}"; do args+=(-e "$p"); done
  sed 's/\x1b\[[0-9;]*m//g' "$1" | grep -F "${args[@]}"
}

# sb_maintain_log: the log of the last start-maintain server, or nothing.
sb_maintain_log() {
  local n
  n="$(cat "$RAVEL_SB_STATE_DIR/maintain.count" 2>/dev/null)" || return 0
  [[ "$n" =~ ^[0-9]+$ ]] && [ -f "$RAVEL_SB_STATE_DIR/server-$n.log" ] \
    && printf '%s' "$RAVEL_SB_STATE_DIR/server-$n.log"
  return 0
}

# sb_compact_until_sealed STATE_DIR: maintain compact-tenant, repeated until no
# bucket is unsealed. A bucket seals only after its hour ends plus the
# compactor's seal margin, and compact-tenant reports an unsealed bucket as
# not_sealed and still exits 0. The tenant is quiescent once ravel-cli load
# has exited, so the flush lifetime is 0s (which needs the late-commit fence
# off); the clock-skew allowance still applies, so the hour the load ended in
# seals only after its end plus that allowance. Any pass reporting a bucket
# failed, refused or held, or a publish it abandoned,
# is fatal, as is a final pass that compacted nothing. Sets SB_COMPACT_S (time
# in passes), SB_SEAL_WAIT_S (time waiting between them), SB_COMPACT_PASSES,
# SB_COMPACTED (buckets compacted over all passes) and SB_BELOW_MIN, and
# SB_COMPACT_BUCKET_CONCURRENCY and SB_COMPACT_CURSOR_BUDGET_BYTES (the values
# requested, empty when not). RAVEL_SB_COMPACT_BUCKET_CONCURRENCY and
# RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES, when non-empty, must be whole numbers
# above 0; they become --bucket-concurrency and --merge-cursor-budget-bytes,
# and a pass whose report does not echo the value fails the load.
# RAVEL_SB_SEAL_WAIT bounds the time spent waiting between passes (default
# 5400 s), not the passes themselves, which take as long as the merge does; and
# RAVEL_SB_SEAL_POLL the wait between passes (default 60 s). Each pass is a
# full compact-tenant walk whose wall time counts in the compact phase, so a
# short default would charge polling to that published figure.
sb_compact_counter() {
  local n
  n="$(grep -c "^$1: " "$2")"
  [ "$n" = 1 ] || sb_die "$2 carries $1 $n times, not once"
  sed -n "s/^$1: //p" "$2"
}

sb_compact_until_sealed() {
  local state="$1" out t k v ns already
  local args=(maintain compact-tenant --tenant "$RAVEL_SB_TENANT" --signal logs
    --shards "$RAVEL_SB_SHARDS" --max-flush-lifetime 0s --late-commit-fence off)
  if [ -n "${RAVEL_SB_SCRATCH_DIR:-}" ]; then
    mkdir -p "$RAVEL_SB_SCRATCH_DIR" || sb_die "cannot create RAVEL_SB_SCRATCH_DIR $RAVEL_SB_SCRATCH_DIR"
    args+=(--scratch-dir "$RAVEL_SB_SCRATCH_DIR")
  fi
  SB_COMPACT_BUCKET_CONCURRENCY="${RAVEL_SB_COMPACT_BUCKET_CONCURRENCY:-}"
  SB_COMPACT_CURSOR_BUDGET_BYTES="${RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES:-}"
  for k in SB_COMPACT_BUCKET_CONCURRENCY SB_COMPACT_CURSOR_BUDGET_BYTES; do
    v="${!k}"
    [ -z "$v" ] || { [[ "$v" =~ ^[0-9]+$ ]] && [[ ! "$v" =~ ^0+$ ]]; } \
      || sb_die "RAVEL_SB_${k#SB_} must be a whole number above 0, got '$v'"
  done
  [ -z "$SB_COMPACT_BUCKET_CONCURRENCY" ] || args+=(--bucket-concurrency "$SB_COMPACT_BUCKET_CONCURRENCY")
  [ -z "$SB_COMPACT_CURSOR_BUDGET_BYTES" ] || args+=(--merge-cursor-budget-bytes "$SB_COMPACT_CURSOR_BUDGET_BYTES")
  SB_COMPACT_S=0 SB_SEAL_WAIT_S=0 SB_COMPACT_PASSES=0 SB_COMPACTED=0 SB_BELOW_MIN=0
  while :; do
    SB_COMPACT_PASSES=$((SB_COMPACT_PASSES + 1))
    out="$state/load-compact-$SB_COMPACT_PASSES.out"
    t="$(date +%s.%N)"
    sb_cli "${args[@]}" >"$out" 2>&1 \
      || { tail -n 20 "$out" >&2; sb_die "maintain compact-tenant failed (pass $SB_COMPACT_PASSES); see $out"; }
    SB_COMPACT_S="$(awk -v a="$SB_COMPACT_S" -v t="$t" -v n="$(date +%s.%N)" 'BEGIN { printf "%.3f", a + n - t }')"
    for k in failed geometry_unsupported claim_skipped claim_cancelled held_out_of_window \
      held_reader_bound rewrite_present tombstoned; do
      v="$(sb_compact_counter "$k" "$out")" || exit 1
      [ "$v" = 0 ] || sb_die "compaction pass $SB_COMPACT_PASSES reports $k: $v; see $out"
    done
    if [ -n "$SB_COMPACT_BUCKET_CONCURRENCY" ]; then
      v="$(sb_compact_counter bucket_concurrency "$out")" || exit 1
      [ "$v" = "$SB_COMPACT_BUCKET_CONCURRENCY" ] \
        || sb_die "compaction pass $SB_COMPACT_PASSES printed bucket_concurrency: $v, requested $SB_COMPACT_BUCKET_CONCURRENCY; see $out"
    fi
    if [ -n "$SB_COMPACT_CURSOR_BUDGET_BYTES" ]; then
      v="$(sb_compact_counter merge_cursor_budget_bytes "$out")" || exit 1
      [ "${v%% *}" = "$SB_COMPACT_CURSOR_BUDGET_BYTES" ] \
        || sb_die "compaction pass $SB_COMPACT_PASSES printed merge_cursor_budget_bytes: $v, requested $SB_COMPACT_CURSOR_BUDGET_BYTES; see $out"
    fi
    if grep -q '^publish: Abandoned' "$out"; then
      sb_die "compaction pass $SB_COMPACT_PASSES abandoned a bucket's publish; see $out"
    fi
    v="$(sb_compact_counter compacted "$out")" || exit 1
    [[ "$v" =~ ^[0-9]+$ ]] || sb_die "compacted in $out is not a whole number: $v"
    SB_COMPACTED=$((SB_COMPACTED + v))
    ns="$(sb_compact_counter not_sealed "$out")" || exit 1
    [ "$ns" = 0 ] && break
    awk -v w="$SB_SEAL_WAIT_S" -v cap="${RAVEL_SB_SEAL_WAIT:-5400}" 'BEGIN { exit !(w < cap) }' \
      || sb_die "buckets still unsealed after ${SB_SEAL_WAIT_S}s of waiting between compaction passes; see $out"
    t="$(date +%s.%N)"
    sleep "${RAVEL_SB_SEAL_POLL:-60}"
    SB_SEAL_WAIT_S="$(awk -v a="$SB_SEAL_WAIT_S" -v t="$t" -v n="$(date +%s.%N)" 'BEGIN { printf "%.3f", a + n - t }')"
  done
  already="$(sb_compact_counter already "$out")" || exit 1
  SB_BELOW_MIN="$(sb_compact_counter below_min "$out")" || exit 1
  [ $((SB_COMPACTED + already)) -gt 0 ] \
    || sb_die "compaction compacted no bucket (below_min: $SB_BELOW_MIN); see $out"
}

sb_sql_url() {
  sb_require RAVEL_SB_HTTP_PORT
  printf 'http://127.0.0.1:%s/api/v1/sql' "$RAVEL_SB_HTTP_PORT"
}

sb_token() {
  local f="$RAVEL_SB_STATE_DIR/token"
  [ -s "$f" ] || sb_die "no bearer token at $f: run ./start first"
  cat "$f"
}

# sb_window_file: the path of the load's query window, window.json.
sb_window_file() {
  local f="$RAVEL_SB_STATE_DIR/window.json"
  [ -s "$f" ] || sb_die "no query window at $f: run ./load first"
  printf '%s' "$f"
}

# sb_post_sql STATEMENT OUT [WINDOW_FILE]: POST one statement, the response body
# into OUT. Prints "<http_code> <time_total>" from curl. With WINDOW_FILE, the
# request carries its "start" and "end". Exit status is curl's.
sb_post_sql() {
  local statement="$1" out="$2" window="${3:-}" req auth
  req="$(mktemp)"
  if [ -n "$window" ]; then
    jq -nc --arg q "$statement" --slurpfile w "$window" \
      '{query: $q, start: $w[0].start, end: $w[0].end}' >"$req" || { rm -f "$req"; return 1; }
  else
    jq -nc --arg q "$statement" '{query: $q}' >"$req" || { rm -f "$req"; return 1; }
  fi
  auth="$(mktemp)"
  printf 'Authorization: Bearer %s\n' "$(sb_token)" >"$auth"
  local rc=0
  curl -sS --max-time "${RAVEL_SB_CURL_MAX_TIME:-3600}" -o "$out" \
    -w '%{http_code} %{time_total}' -H @"$auth" -H 'Content-Type: application/json' \
    --data-binary @"$req" "$(sb_sql_url)" || rc=$?
  rm -f "$req" "$auth"
  return "$rc"
}

# sb_server_pid: the running server's pid, or nothing.
sb_server_pid() {
  local f="$RAVEL_SB_STATE_DIR/server.pid" pid
  [ -s "$f" ] || return 0
  pid="$(cat "$f")"
  if [[ "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
    printf '%s' "$pid"
  fi
}

sb_utc_now() {
  date -u +%Y-%m-%dT%H:%M:%SZ
}

# sb_load_json WINDOW_FILE: print the load.json document on stdout. It reads
# these shell variables: load_start, load_end (epoch seconds), files, expected,
# written, counted (whole numbers), cpu, ingest_s, fold_s, declare_s,
# visible_s, verify_s (seconds), and SB_COMPACT_S, SB_SEAL_WAIT_S,
# SB_COMPACT_PASSES, SB_COMPACTED, SB_BELOW_MIN, SB_COMPACT_BUCKET_CONCURRENCY
# and SB_COMPACT_CURSOR_BUDGET_BYTES (set by sb_compact_until_sealed; the last
# two empty when not requested, null in the document). An unset or non-numeric one fails the jq program.
# No jq variable is named after a jq keyword: jq 1.6 does not compile one.
sb_load_json() {
  jq -n --arg load_start "$load_start" --arg load_end "$load_end" --argjson files "$files" \
    --argjson expected "$expected" --argjson written "$written" --argjson counted "$counted" \
    --arg cpu "$cpu" --arg ingest "$ingest_s" --arg compact "$SB_COMPACT_S" --arg fold "$fold_s" \
    --arg sealwait "$SB_SEAL_WAIT_S" --argjson passes "$SB_COMPACT_PASSES" \
    --argjson compacted "$SB_COMPACTED" --argjson belowmin "$SB_BELOW_MIN" \
    --arg bconc "$SB_COMPACT_BUCKET_CONCURRENCY" --arg cbudget "$SB_COMPACT_CURSOR_BUDGET_BYTES" \
    --arg declare "$declare_s" --arg visible "$visible_s" --arg verify "$verify_s" \
    --slurpfile w "$1" \
    '{load_start: ($load_start | tonumber), load_end: ($load_end | tonumber), files: $files,
      rows_expected: $expected, rows_written: $written, rows_counted: $counted,
      window: $w[0], load_process_cpu_seconds: ($cpu | tonumber),
      compaction: {passes: $passes, buckets_compacted: $compacted, buckets_below_min: $belowmin,
                   bucket_concurrency: (if $bconc == "" then null else ($bconc | tonumber) end),
                   cursor_budget_bytes: (if $cbudget == "" then null else ($cbudget | tonumber) end)},
      phases: {ingest: ($ingest | tonumber), compact: ($compact | tonumber),
               seal_wait: ($sealwait | tonumber),
               fold: ($fold | tonumber), declare: ($declare | tonumber),
               declared_visible: ($visible | tonumber), verify: ($verify | tonumber)}}'
}
