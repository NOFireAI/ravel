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

# sb_cli ARGS...: ravel-cli against the configured store.
sb_cli() {
  "$RAVEL_SB_CLI_BIN" --store s3 --tenant-hash-unkeyed "$@"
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
