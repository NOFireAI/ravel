#!/usr/bin/env bash
# Acknowledgement upgrade drill (issue #5487, ADR-5479 decision 6).
#
# Starts the published 0.38.1 ravel-server on an empty bucket and writes to it,
# upgrades to the build under test, SIGKILLs that build right after an
# acknowledgement while a stream of writes runs, restarts it with nothing
# local left, and checks every acknowledged id against what the server's own
# query API returns. One leg per run:
#   default    nothing changed after the upgrade
#   required   --required-ingest-mode strict added after the upgrade
#
# usage: ack-upgrade-drill.sh PHASE --leg default|required
#   preflight     check the 0.38.1 binaries' sha256 against the pinned ones;
#                 print both servers' versions and the commit under test
#   old           0.38.1 on an empty bucket: metrics, logs and traces, naming
#                 strict and naming nothing; graceful stop
#   upgrade-kill  the build under test on the same bucket: a continuous stream
#                 naming nothing, strict and buffered; SIGKILL at an
#                 acknowledgement (on the default leg, a buffered one)
#   restart       the build under test again, with a new working directory,
#                 HOME, cache and temporary directory
#   reconcile     read every id back until two reads a flush window apart
#                 agree, then stop the server
#   verdict       one row per rule; exit 1 when any row failed or is missing
#   all           every phase above in order
#   stop          stop whatever a phase left running
#
# Environment (required unless a default is given in brackets):
#   DRILL_S3_ENDPOINT, DRILL_S3_ACCESS_KEY, DRILL_S3_SECRET_KEY
#                    the RustFS to run on, never a shared or production store
#   DRILL_OLD        0.38.1 asset directory [.dd-tools/v0381], holding
#                    ravel-server-linux-<arch> and ravel-cli-linux-<arch>
#   DRILL_NEW        ravel-server under test [debug/ravel-server in the
#                    cargo target directory], built with --features sql: the
#                    read-back uses /api/v1/sql
#   DRILL_NEW_SHA    the commit DRILL_NEW was built from [HEAD]; printed, not
#                    checked, since the binary does not report it
#   DRILL_RUN        state directory [.dd-tools/ack-upgrade]; one subdirectory
#                    per leg, and a leg that ran once needs a fresh one
#   DRILL_BUCKET     bucket [ack-upgrade-<leg>]; created here, must be empty
#   DRILL_PORT       first of the two local ports a server binds [39610]
#   DRILL_ALLOW_UNPINNED_OLD=1
#                    accept 0.38.1 binaries with another sha256 (your own
#                    build of the tag). The verdict prints that it was set.
#
# The configuration is the ravel-server service of
# deploy/docker-compose/ravel.yml at tag v0.38.1. Changed from it:
#   --listen-http 0.0.0.0:4318, --listen-grpc 0.0.0.0:4317
#       now 127.0.0.1 and $DRILL_PORT, $DRILL_PORT+1: there is no container
#       boundary here, and compose publishes both on 127.0.0.1 only
#   RAVEL_S3_ENDPOINT, _BUCKET, _ACCESS_KEY, _SECRET_KEY
#       this run's store
#   RAVEL_AUDIT_TOKEN_KEY
#       a random key per run instead of the checked-in development one
# The bucket is qualified by the release's own ravel-cli, as compose does. It
# is created without the Object Lock, versioning and lifecycle rule compose
# sets. The release's IAM role templates are not exercised: they are AWS
# policies, and the drill uses one RustFS credential for everything.
#
# A metrics point stored twice collapses at query time
# (docs/consistency-model.md), so the stored-once row judges logs and traces.
set -euo pipefail

# The oldest a missing buffered row may be at the kill. 40 s is the wait of a
# buffer under 256 KiB (max_flush_delay_idle; docs/consistency-model.md,
# "Buffered mode"). 10 s is this drill's allowance for the flush itself, a
# data PUT and a commit PUT against a RustFS on this host: a chosen bound, not
# a documented one.
FLUSH_DELAY_S=40
FLUSH_ALLOWANCE_S=10
FLUSH_WINDOW_S=$((FLUSH_DELAY_S + FLUSH_ALLOWANCE_S))
# How long the stream runs before the kill. The default leg outlasts the
# window, so that some buffered ids are old enough to be required.
STREAM_DEFAULT_S=$((FLUSH_WINDOW_S + 20))
STREAM_REQUIRED_S=20
# Writers per signal and header. A strict flush answers all its waiters at
# once, so the required leg runs more, for some to be unanswered at the kill.
WORKERS_DEFAULT=1
WORKERS_REQUIRED=4
OLD_EACH=5

OLD_VERSION=0.38.1
ROWS_COMMON="old-release old-stop old-tokens coverage kill vacuous stored-once reads-settled"
ROWS_DEFAULT="headerless-buffered named-mode-kept strict-present missing-in-window"
ROWS_REQUIRED="all-strict acknowledged-present"

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/scripts/compat"
# shellcheck source=scripts/compat/drill-lib.sh
. "$HERE/drill-lib.sh"

usage() {
  sed -n '2,/^set -euo/p' "$0" | sed '$d'
  exit 64
}

PHASE=${1:-}
[ "${2:-}" = --leg ] && [ $# -eq 3 ] || usage
LEG=$3
case "$LEG" in
  default) ROWS="$ROWS_COMMON $ROWS_DEFAULT" ;;
  required) ROWS="$ROWS_COMMON $ROWS_REQUIRED" ;;
  *) usage ;;
esac

# The pins are from the SHA256SUMS of release v0.38.1, read 2026-12-26.
case "$(uname -m)" in
  x86_64)
    ARCH=amd64
    PIN_SERVER=e6ecd342e0f842f19108d3fb52527aa9c180b3ab9fc6aa893c01cfa562404ce5
    PIN_CLI=af6e7355121c79e1f5f358e1c70f27d56af1ac75c0d0985df239a6e988df7e44
    ;;
  aarch64 | arm64)
    ARCH=arm64
    PIN_SERVER=3adbe19709e650b2311b7707cd38ed5e69d731b129f489f39227e0645f573b66
    PIN_CLI=74d34c1592212b49404781fa6d2b3a1c04f59cd4275e0e83157bc62ed868a510
    ;;
  *) die "no 0.38.1 release asset for $(uname -m)" ;;
esac

OLD=$(realpath -m "${DRILL_OLD:-$ROOT/.dd-tools/v0381}")
OLD_SERVER="$OLD/ravel-server-linux-$ARCH"
OLD_CLI="$OLD/ravel-cli-linux-$ARCH"
NEW=$(realpath -m "${DRILL_NEW:-${CARGO_TARGET_DIR:-$ROOT/target}/debug/ravel-server}")
D=$(realpath -m "${DRILL_RUN:-$ROOT/.dd-tools/ack-upgrade}")/$LEG
BUCKET=${DRILL_BUCKET:-ack-upgrade-$LEG}
PORT=${DRILL_PORT:-39610}
URL="http://127.0.0.1:$PORT"
# Upper bound on the life of every server the drill starts.
# shellcheck disable=SC2034  # read by spawn in drill-lib.sh
LIFE=30m

store_env() {
  : "${DRILL_S3_ENDPOINT:?set it to the RustFS endpoint}"
  : "${DRILL_S3_ACCESS_KEY:?}" "${DRILL_S3_SECRET_KEY:?}"
  export S3_ENDPOINT=$DRILL_S3_ENDPOINT AWS_REGION=us-east-1
  export AWS_ACCESS_KEY_ID=$DRILL_S3_ACCESS_KEY AWS_SECRET_ACCESS_KEY=$DRILL_S3_SECRET_KEY
  export RAVEL_S3_ENDPOINT=$DRILL_S3_ENDPOINT RAVEL_S3_ALLOW_HTTP=true RAVEL_S3_BUCKET=$BUCKET
  export RAVEL_S3_REGION=us-east-1 RAVEL_S3_ACCESS_KEY=$DRILL_S3_ACCESS_KEY RAVEL_S3_SECRET_KEY=$DRILL_S3_SECRET_KEY
}

need() {
  [ -s "$1" ] || die "no $1: run the $2 phase first"
}

# Server $2 under state name $1 on store $3, extra arguments after that, in a
# working directory, HOME, cache and temporary directory made for it here.
start_server() {
  local name=$1 bin=$2 store=$3 w=$D/$1.dir
  shift 3
  if curl -sS -o /dev/null -m 2 "$URL/readyz" 2> /dev/null; then
    die "something already answers on $URL"
  fi
  mkdir "$w" "$w/work" "$w/home" "$w/cache" "$w/tmp" || die "$w exists: a server starts only in a new directory"
  spawn "$D/$name" env -C "$w/work" HOME="$w/home" XDG_CACHE_HOME="$w/cache" TMPDIR="$w/tmp" NO_COLOR=1 \
    "$bin" --mode all --store "$store" \
    --listen-http "127.0.0.1:$PORT" --listen-grpc "127.0.0.1:$((PORT + 1))" \
    --shards 4 --tenant-token demo-token=demo-tenant --tenant-hash-unkeyed "$@"
  wait_ready "$URL" || die "$name never became ready (see $D/$name.log)"
}

start_on_bucket() {
  local name=$1 bin=$2
  shift 2
  store_env
  need "$D/audit.key" preflight
  RAVEL_AUDIT_TOKEN_KEY=$(cat "$D/audit.key")
  export RAVEL_AUDIT_TOKEN_KEY RAVEL_AUDIT_MODE=required
  start_server "$name" "$bin" s3 "$@"
}

start_new() {
  if [ "$LEG" = required ]; then
    start_on_bucket "$1" "$NEW" --required-ingest-mode strict
  else
    start_on_bucket "$1" "$NEW"
  fi
}

stop_all() {
  local f pid
  for f in "$D"/*.pid; do
    [ -f "$f" ] || continue
    pid=$(cat "$f")
    stop_pid "$f"
    # stop_pid's SIGKILL reaches timeout only; take the server with it.
    kill -KILL -- "-$pid" 2> /dev/null || true
  done
}

check_old_pins() {
  local allow=${DRILL_ALLOW_UNPINNED_OLD:-0} line
  line=$(drill_check_pin "$OLD_SERVER" "$PIN_SERVER" "$allow") || die "ravel-server $OLD_VERSION: $line"
  echo "stamp old_server $line"
  line=$(drill_check_pin "$OLD_CLI" "$PIN_CLI" "$allow") || die "ravel-cli $OLD_VERSION: $line"
  echo "stamp old_cli $line"
}

# Neither binary has --version; a running server answers it on buildinfo.
server_version() {
  start_server "probe-$1" "$2" memory
  curl -fsS -m 10 "$URL/api/v1/status/buildinfo" > "$D/$1.buildinfo" || die "$1: no buildinfo"
  stop_pid "$D/probe-$1.pid"
  python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["data"]["version"])' "$D/$1.buildinfo"
}

phase_preflight() {
  local pins old_v new_v
  # An assignment, so that a refusal inside stops the drill here.
  pins=$(check_old_pins)
  [ -x "$NEW" ] || die "no ravel-server under test at $NEW"
  mkdir -p "$(dirname "$D")"
  mkdir "$D" || die "$D exists: name a fresh DRILL_RUN"
  # Only now: before this, the pid files in $D would be another run's.
  [ "$PHASE" != all ] || trap stop_all EXIT
  old_v=$(server_version old "$OLD_SERVER")
  new_v=$(server_version new "$NEW")
  [ "$old_v" = "$OLD_VERSION" ] || die "the old server says it is $old_v, not $OLD_VERSION"
  (umask 077 && openssl rand -hex 32 > "$D/audit.key")
  {
    echo "stamp leg $LEG arch $ARCH flush_window_s $FLUSH_WINDOW_S"
    echo "$pins"
    echo "stamp old_version $old_v"
    echo "stamp new_version $new_v commit ${DRILL_NEW_SHA:-$(git -C "$ROOT" rev-parse HEAD)} $(sha256sum "$NEW" | cut -d' ' -f1)"
  } > "$D/stamps"
  cat "$D/stamps"
}

phase_old() {
  local listing
  need "$D/stamps" preflight
  # Again here: the file could have changed since preflight.
  check_old_pins > /dev/null
  store_env
  python3 "$HERE/drill_s3.py" mb "$BUCKET" || die "could not create bucket $BUCKET"
  listing=$(python3 "$HERE/drill_s3.py" ls "$BUCKET") || die "could not list $BUCKET"
  [ -z "$listing" ] || die "bucket $BUCKET is not empty: name a fresh DRILL_BUCKET"
  "$OLD_CLI" --store s3 store qualify > "$D/qualify.log" 2>&1 || die "store qualify failed (see $D/qualify.log)"
  start_on_bucket old "$OLD_SERVER"
  timeout 300 python3 "$HERE/ack_drill.py" old --url "$URL" --records "$D/records.old" --each "$OLD_EACH"
  stop_pid "$D/old.pid"
  say "old: $(cat "$D/old.stop")"
}

phase_upgrade_kill() {
  local secs=$STREAM_DEFAULT_S on=buffered workers=$WORKERS_DEFAULT
  if [ "$LEG" = required ]; then
    secs=$STREAM_REQUIRED_S
    on=any
    workers=$WORKERS_REQUIRED
  fi
  need "$D/old.stop" old
  start_new upgraded
  say "upgrade-kill: streaming for $secs s, then SIGKILL"
  timeout 300 python3 "$HERE/ack_drill.py" stream --url "$URL" --records "$D/records.new" \
    --secs "$secs" --kill-pid "$(cat "$D/upgraded.pid")" --kill-on "$on" --workers "$workers" || die "the stream did not end in a kill"
  rm -f "$D/upgraded.pid"
}

phase_restart() {
  need "$D/records.new" upgrade-kill
  # Nothing local may survive the kill, so what the killed server had is gone
  # before the next one starts.
  rm -rf "$D/upgraded.dir"
  start_new restarted
}

phase_reconcile() {
  need "$D/restarted.pid" restart
  timeout 900 python3 "$HERE/ack_drill.py" read --url "$URL" --out "$D/reads" --gap "$FLUSH_WINDOW_S" \
    || die "the read-back did not settle"
  stop_pid "$D/restarted.pid"
}

phase_verdict() {
  local code name detail how c=0 bad
  need "$D/stamps" preflight
  need "$D/reads" reconcile
  rm -f "$D/verdict" "$D/judged"
  python3 "$HERE/ack_drill.py" judge --leg "$LEG" --old "$D/records.old" --new "$D/records.new" \
    --reads "$D/reads" --window "$FLUSH_WINDOW_S" --classes "$D/classes" > "$D/judged" || die "judge failed"
  {
    grep -q '^stamp old_server ' "$D/stamps" || c=1
    row "$c" old-release "$(sed -n 's/^stamp old_\(server\|cli\) /\1 /p' "$D/stamps" | paste -sd' ')"
    how=$(cat "$D/old.stop" 2> /dev/null) || how=missing
    c=0
    [ "${how%% *}" = graceful ] || c=1
    row "$c" old-stop "$how"
    while IFS=$'\t' read -r code name detail; do
      row "$code" "$name" "$detail"
    done < "$D/judged"
  } > "$D/verdict"
  cat "$D/stamps" "$D/verdict"
  # shellcheck disable=SC2086  # ROWS is a list of words
  if bad=$(drill_rows_pass "$D/verdict" $ROWS); then
    echo "DRILL PASS leg=$LEG"
  else
    echo "$bad"
    echo "DRILL FAIL leg=$LEG"
    return 1
  fi
}

case "$PHASE" in
  preflight) phase_preflight ;;
  old) phase_old ;;
  upgrade-kill) phase_upgrade_kill ;;
  restart) phase_restart ;;
  reconcile) phase_reconcile ;;
  verdict) phase_verdict ;;
  stop) stop_all ;;
  all)
    phase_preflight
    phase_old
    phase_upgrade_kill
    phase_restart
    phase_reconcile
    phase_verdict
    ;;
  *) usage ;;
esac
