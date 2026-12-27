#!/usr/bin/env bash
# Retention upgrade drill (issue #5570, ADR-5558).
#
# v0.39.0's retention pass lists cidx/ before its first delete, and the
# maintain role it shipped does not allow that, so under it expired logs stay
# in the bucket. This drill shows that with the published v0.39.0 binaries on
# a store that enforces the role files, and then that the build under test
# deletes them. One leg per run:
#   walk       the operator who copied the old role: v0.39.0 through all three
#              retention steps, the build under test under the same role, then
#              under the corrected one
#   corrected  the operator who updated the role first: the build under test
#              under the corrected role from its first pass
#
# usage: retention-upgrade-drill.sh PHASE --leg walk|corrected
#   preflight        binary pins, versions, a store of this run's own, the role
#                    policy preflight on its own bucket, one store user per role
#   old              v0.39.0 writes logs that will expire, logs that will not,
#                    and logs that will expire under a legal hold
#   old-retention    (walk) v0.39.0, old role: tombstone, marker, refused LIST
#   upgrade-refused  (walk) the build under test, old role, one pass
#   access-returns   (walk) the same build with the corrected role's user
#   corrected        (corrected) the build under test, corrected role
#   verdict          one row per rule; exit 1 when any failed or is missing
#   all              every phase of the leg in order
#   stop             stop whatever a phase left running
#   figures          print the figures the verdict will want; runs nothing
#   plan             print the steps the phases take; runs nothing
# The objects under the hold are counted after every phase, not in one of
# their own. The count-index legs of ADR-5558 decision 3 are not here yet.
#
# Exit: 0 passed, 1 refused or failed, 64 bad usage. A process that would not
# follow the moved clock is not started; a "faketime:" line says why.
#
# Environment (defaults in brackets):
#   DRILL_STORE_BIN  the RustFS 1.0.0 glibc server binary, copied out of the
#                    image .github/workflows/retention-upgrade-drill.yml pins
#                    (required). The drill starts it itself, on an empty
#                    directory, so it never touches another store.
#   DRILL_OLD        v0.39.0 asset directory [.dd-tools/v0390], holding
#                    ravel-server-linux-<arch> and ravel-cli-linux-<arch>
#   DRILL_NEW        ravel-server under test [debug/ravel-server in the cargo
#                    target directory]
#   DRILL_NEW_SHA    the commit DRILL_NEW was built from [HEAD]; printed, not
#                    checked, since the binary does not report it
#   DRILL_RUN        state directory [.dd-tools/retention-upgrade]; one
#                    subdirectory per leg, and a leg that ran needs a fresh one
#   DRILL_PORT       first of the five local ports used [39640]
#   DRILL_FAKETIME_LIB
#                    libfaketimeMT.so.1 [where Debian and Ubuntu install it]
#   DRILL_RULES      the alert rule file [deploy/prometheus/ravel.rules.yaml]
#   DRILL_MC         see drill-lib.sh; without it the admin client needs docker
#   DRILL_ALLOW_UNPINNED_OLD=1
#                    accept v0.39.0 binaries with another sha256, such as an
#                    arm64 host's, for which no pin is recorded here. The
#                    verdict prints that it was set.
#
# The clock. Retention works in hours, so the clock is moved with libfaketime.
# The store, both servers, ravel-cli, the writer and the S3 helper read one
# offset file and start through drill-faketime-run.sh. The admin client (mc)
# is a Go program, which reads the clock without libc, so a preloaded library
# does not move it. The store refuses a
# signature 900 s off its own time, so every user and policy exists before the
# first jump. curl on /readyz and the clock proof sign nothing and stay on the
# real clock. Seven jumps, H being the hour the first logs land in:
#   align              to H:05, so that no write straddles an hour
#   seal               past H's seal: v0.39.0 compacts the first logs
#   superseded         past the protection horizon of that compaction's inputs
#   superseded-window  past their pinned-query window: v0.39.0 deletes them
#   expiry, horizon, window
#                      the three retention steps of ADR-5558 decision 3
# The seal and superseded jumps are here because the superseded-input sweep
# runs before the LIST the role refuses (sweep_shard_with_holds in
# crates/ravel-maintain/src/sweep.rs), so v0.39.0 would delete inputs still
# there at expiry, and "expired objects deleted" would not be 0. The
# fixture-* rows fail if v0.39.0 did not delete them before that.
#
# Rules on the path of these two legs that read a store last_modified (they
# hold only because the store is moved too; clock-* rows prove it was):
#   crates/ravel-maintain/src/read.rs is_late_stamp: a commit stamped after
#     its hour's cutoff is left out of a compaction
#   crates/ravel-maintain/src/sweep.rs object_age_ns: the age of an
#     unreferenced part or index, and of an orphaned data object; its third
#     caller, the unreferenced-catalog sweep, has nothing to judge here
#   crates/ravel-maintain/src/claim_guard.rs: when a compaction claim expires
#   crates/ravel-maintain/src/memo_snapshot.rs check_listed and admit: which
#     memo snapshots a starting maintain process reads
#   crates/ravel-fleet/src/worker_set.rs mtime_stale: which maintain workers
#     are alive
#   crates/ravel-ingest/src/reconcile.rs: the gateway's reconcile loop, every
#     10 s by default; the gateways of these legs live for less than that
# Not crossed: late_writes.rs (needs sys/compat), migrate.rs (an operator
# command), sweep.rs late_commit_buckets (needs an erasure request).
#
# Changed from a shipped deployment: --disable-fold, so there is no catalog
# HEAD and its delete-blocker never applies; retention 72 h; a 20 s maintain
# interval; three shards. Each maintain process gets a maintain key of its
# own, so that the registry record of the one before it, which outlives it by
# minutes, does not take a share of the shards.
set -euo pipefail

SHARDS=3
RETENTION_H=72
INTERVAL_S=20
# How far a process's clock may be from the offset: the Date header has whole
# seconds and libfaketime rereads the offset every 2 s.
CLOCK_TOLERANCE_S=5

# The jumps, in seconds after the one before. DEFAULT_PROTECTION_HORIZON_NS is
# 25 h 05 min and the pinned-query window 3600 + 30 + 4 * 300 = 4830 s
# (crates/ravel-maintain/src/config.rs); each jump past one adds 5 min.
JUMP_SEAL_S=$((2 * 3600 + 600))             # H+2:15; H seals at H+2:05
JUMP_SUPERSEDED_S=$((25 * 3600 + 600))      # H+27:25
JUMP_SUPERSEDED_WINDOW_S=$((12 * 3600))     # H+39:25, late enough that the logs written then outlive the drill
JUMP_EXPIRY_S=$((36 * 3600))                # H+75:25; the second logs expire at H+74:15
JUMP_HORIZON_S=$((25 * 3600 + 600))         # H+100:35
JUMP_WINDOW_S=$((4830 + 300))               # H+102:00; the kept logs expire at H+111:25

# The fixture. One stream, so one shard, per tenant.
COMPACTED_WRITES=2    # the plain tenant, hour H: two commits, compacted into one part
LONE_WRITES=1         # the plain tenant, hour H+2: a lone commit is not compacted
KEPT_WRITES=1         # the plain tenant, hour H+39: does not expire
HELD_WRITES=1         # the held tenant, hour H
TENANTS=2
EXPIRED_BUCKETS=2     # of the plain tenant: hours H and H+2
HELD_BUCKETS=1
ADMIN_CALLS=5         # the policy preflight and four users

OLD_VERSION=0.39.0
ALERT=RavelMaintainCountIndexListRefused
PIN_SERVER_AMD64=54ecf5f47b69f77c3ed3268aedb46a071f7c4a87b709f172420c862a215fa621
PIN_CLI_AMD64=d0674e70635918f9a4af23122a57e1d5588dbc67cbb0a0d405e8b4dc4d6f02d9

PHASES_WALK="old old-retention upgrade-refused access-returns"
PHASES_CORRECTED="old corrected"

# Which processes each clock-<step> row reads.
CLOCK_COMMON="align:store,maintain,gateway seal:store,maintain,gateway superseded:store,maintain superseded-window:store,maintain,gateway expiry:store,maintain horizon:store,maintain window:store,maintain"
CLOCK_WALK="$CLOCK_COMMON refused:store,maintain returns:store,maintain"
CLOCK_CORRECTED="$CLOCK_COMMON"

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
  walk) PHASES=$PHASES_WALK CLOCK=$CLOCK_WALK ;;
  corrected) PHASES=$PHASES_CORRECTED CLOCK=$CLOCK_CORRECTED ;;
  *) usage ;;
esac

# The figures the verdict wants, "<name> <value>", from the fixture above.
stated_figures() {
  local p
  # What is left to expire, of the plain tenant.
  echo "fixture-commit-records $LONE_WRITES"     # hour H's were compacted, and swept
  echo "fixture-compaction-records 1"            # hour H
  echo "fixture-data-objects $LONE_WRITES"
  echo "fixture-parts 1"
  echo "fixture-kept $((KEPT_WRITES * 2))"       # a commit record and a data object each
  echo "fixture-held $((HELD_WRITES * 2))"
  echo "admin-calls $ADMIN_CALLS"
  echo "admin-calls-after-jump 0"
  # A hold stops the deletes, not the tombstone or the marker.
  echo "tombstones-written $((EXPIRED_BUCKETS + HELD_BUCKETS))"
  echo "markers-written $((EXPIRED_BUCKETS + HELD_BUCKETS))"
  for p in $PHASES; do echo "held-deleted-$p 0"; done
  echo "kept-deleted 0"
  # Everything of the fixture that expired and is not held.
  echo "deleted-commit-records $LONE_WRITES"
  echo "deleted-compaction-records 1"
  echo "deleted-data-objects $LONE_WRITES"
  echo "deleted-parts 1"
  echo "new-failed-passes 0"
  # The last process of the build under test finished its sweep of every
  # tenant and shard, so a refusal count of 0 there is a count, not a gap.
  echo "new-sweeps-complete $((TENANTS * SHARDS))"
  echo "end-tombstones 0"
  echo "end-markers 0"
  if [ "$LEG" = walk ]; then
    echo "old-denied-units $TENANTS"             # one shard per tenant has an expired bucket
    echo "old-deleted 0"
    echo "refused-tombstones $EXPIRED_BUCKETS"
    echo "refused-markers $EXPIRED_BUCKETS"
    echo "refused-swept-partial $EXPIRED_BUCKETS"
    # Once per tenant and shard: retention lists only a shard with an expired
    # bucket, and does so before it looks at the hold; the first pass of a
    # process sweeps every shard.
    echo "refusals-retention $TENANTS"
    echo "refusals-sweep $((TENANTS * SHARDS))"
    echo "alert-scrapes 2"                       # before and after the refused pass
    echo "returns-refusals-retention 0"
    echo "returns-refusals-sweep 0"
  else
    echo "refusals-retention 0"
    echo "refusals-sweep 0"
  fi
}

# Every row the verdict must hold, exactly once.
row_names() {
  local item
  echo old-release
  echo policy-preflight
  for item in $CLOCK; do echo "clock-${item%%:*}"; done
  stated_figures | cut -d' ' -f1
  if [ "$LEG" = walk ]; then
    echo old-list-denied
    echo alert
  fi
}

case "$(uname -m)" in
  x86_64) ARCH=amd64 PIN_SERVER=$PIN_SERVER_AMD64 PIN_CLI=$PIN_CLI_AMD64 LIBDIR=x86_64-linux-gnu ;;
  aarch64 | arm64) ARCH=arm64 PIN_SERVER=none-recorded PIN_CLI=none-recorded LIBDIR=aarch64-linux-gnu ;;
  *) die "no v0.39.0 release asset for $(uname -m)" ;;
esac

OLD=$(realpath -m "${DRILL_OLD:-$ROOT/.dd-tools/v0390}")
OLD_SERVER="$OLD/ravel-server-linux-$ARCH"
OLD_CLI="$OLD/ravel-cli-linux-$ARCH"
NEW=$(realpath -m "${DRILL_NEW:-${CARGO_TARGET_DIR:-$ROOT/target}/debug/ravel-server}")
D=$(realpath -m "${DRILL_RUN:-$ROOT/.dd-tools/retention-upgrade}")/$LEG
RULES=${DRILL_RULES:-$ROOT/deploy/prometheus/ravel.rules.yaml}
LIB=${DRILL_FAKETIME_LIB:-/usr/lib/$LIBDIR/faketime/libfaketimeMT.so.1}
NEW_ROLE="$ROOT/deploy/iam/maintain.json"
JUDGE="$HERE/retention_drill.py"
BUCKET=retention-upgrade-$LEG
PORT=${DRILL_PORT:-39640}
GATEWAY_URL="http://127.0.0.1:$PORT"
MAINTAIN_URL="http://127.0.0.1:$((PORT + 2))"
STORE_URL="http://127.0.0.1:$((PORT + 4))"
# Upper bound on the life of every process the drill starts.
# shellcheck disable=SC2034  # read by spawn in drill-lib.sh
LIFE=45m

# In front of every process that has to follow the clock.
CLOCKED=(env LD_PRELOAD="$LIB" FAKETIME_TIMESTAMP_FILE="$D/offset" FAKETIME_CACHE_DURATION=2
  FAKETIME_DONT_FAKE_MONOTONIC=1 "$HERE/drill-faketime-run.sh")

need() {
  [ "$PHASE" = plan ] || [ -s "$1" ] || die "no $1: run the $2 phase first"
}

# --- steps -------------------------------------------------------------------
#
# A phase is a list of the functions below. Each names itself to `step` first,
# which records it in $D/steps, or, for `plan`, prints it and skips the rest.

step() {
  if [ "$PHASE" = plan ]; then
    echo "$*"
    return 1
  fi
  echo "$*" >> "$D/steps"
  say "$*"
}

store_env() {
  export DRILL_S3_ENDPOINT=$STORE_URL DRILL_S3_ACCESS_KEY=drillroot
  DRILL_S3_SECRET_KEY=$(cat "$D/root.secret") || die "no $D/root.secret: run the preflight phase first"
  export DRILL_S3_SECRET_KEY
}

store_up() {
  step store-up || return 0
  local i
  if (exec 3<> "/dev/tcp/127.0.0.1/${STORE_URL##*:}") 2> /dev/null; then
    die "something already listens on ${STORE_URL#http://}"
  fi
  mkdir "$D/store" "$D/store/data" "$D/store/home"
  store_env
  RUSTFS_ACCESS_KEY=$DRILL_S3_ACCESS_KEY RUSTFS_SECRET_KEY=$DRILL_S3_SECRET_KEY \
    spawn "$D/store.server" env -C "$D/store" HOME="$D/store/home" RUSTFS_ADDRESS="${STORE_URL#http://}" \
    RUSTFS_CONSOLE_ENABLE=false RUSTFS_OBS_LOG_DIRECTORY= "${CLOCKED[@]}" "$STORE_BIN" "$D/store/data"
  for i in $(seq 1 60); do
    if curl -fsS -o /dev/null -m 2 "$STORE_URL/health" 2> /dev/null; then return 0; fi
    sleep 1
  done
  die "the store did not become healthy (see $D/store.server.log)"
}

policy_preflight() {
  step admin policy-preflight || return 0
  store_env
  drill_iam_preflight "$D/policy" "retention-policy-$LEG" || die "the store does not enforce the role files"
}

# Store user $1 with role file $2 on the drill's own bucket.
admin_user() {
  step admin user "$1" || return 0
  store_env
  mkdir -p "$D/users"
  drill_iam_user "$D/users" "$1" "$2" "$BUCKET" < /dev/null || die "no store user $1 (see $D/users/$1.admin.log)"
}

make_bucket() {
  step bucket || return 0
  s3 root mb "$BUCKET" || die "could not create bucket $BUCKET"
}

# drill_s3.py under the drill's clock, as store user $1 or root.
s3() {
  local user=$1 key secret
  shift
  store_env
  if [ "$user" = root ]; then
    key=$DRILL_S3_ACCESS_KEY secret=$DRILL_S3_SECRET_KEY
  else
    key=$user secret=$(cat "$D/users/$user.secret")
  fi
  S3_ENDPOINT=$STORE_URL AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=$key AWS_SECRET_ACCESS_KEY=$secret \
    "${CLOCKED[@]}" python3 "$HERE/drill_s3.py" "$@"
}

# The environment of a Ravel process that runs as store user $1.
role_env() {
  store_env
  export RAVEL_S3_ENDPOINT=$STORE_URL RAVEL_S3_ALLOW_HTTP=true RAVEL_S3_BUCKET=$BUCKET RAVEL_S3_REGION=us-east-1
  export RAVEL_S3_ACCESS_KEY=$1
  RAVEL_S3_SECRET_KEY=$(cat "$D/users/$1.secret") || die "no store user $1"
  export RAVEL_S3_SECRET_KEY
}

# Moves the clock of every process under it by $2 seconds.
jump() {
  step jump "$1" "$2" || return 0
  local now
  now=$(($(sed 's/^+//' "$D/offset") + $2))
  echo "+$now" > "$D/offset.new"
  mv "$D/offset.new" "$D/offset"
  # The time of the jump on the moved clock: samples from before it are not
  # evidence about after it.
  echo $(($(date +%s) + now)) >> "$D/last-jump"
  # Past FAKETIME_CACHE_DURATION.
  sleep 3
}

# To five past an hour, at least ten minutes ahead so that the jump shows.
align_seconds() {
  local now=$1 left
  left=$(((300 - now % 3600 + 3600) % 3600))
  [ "$left" -ge 600 ] || left=$((left + 3600))
  echo "$left"
}

# Reads the clocks of the store and of $2.. for the row clock-$1.
clock_proof() {
  local name=$1 process url now
  shift
  step proof "$name" "$@" || return 0
  now=$(sed 's/^+//' "$D/offset")
  for process in store "$@"; do
    case "$process" in
      store) url=$STORE_URL/health ;;
      gateway) url=$GATEWAY_URL/readyz ;;
      maintain) url=$MAINTAIN_URL/readyz ;;
    esac
    python3 "$JUDGE" clock --step "$name" --process "$process" --url "$url" --offset "$now" >> "$D/clock"
  done
}

# Server binary $3 under state name $1, answering on port $2, arguments after
# that, in a new working directory, HOME, cache and temporary directory.
start_server() {
  local name=$1 port=$2 bin=$3 w=$D/$1.dir
  shift 3
  if (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null; then
    die "something already listens on port $port"
  fi
  mkdir "$w" "$w/work" "$w/home" "$w/cache" "$w/tmp" || die "$w exists: a server starts only in a new directory"
  spawn "$D/$name" env -C "$w/work" HOME="$w/home" XDG_CACHE_HOME="$w/cache" TMPDIR="$w/tmp" NO_COLOR=1 \
    "${CLOCKED[@]}" "$bin" --listen-http "127.0.0.1:$port" --listen-grpc "127.0.0.1:$((port + 1))" --shards "$SHARDS" "$@"
  wait_ready "http://127.0.0.1:$port" || die "$name never became ready (see $D/$name.log)"
}

# Stops server $1. One that has to be killed ends the run: its writes and its
# last scrape are then no longer those of a server that worked.
stop_server() {
  local pid
  pid=$(cat "$D/$1.pid")
  stop_pid "$D/$1.pid"
  # stop_pid's SIGKILL reaches timeout only; take the server with it.
  kill -KILL -- "-$pid" 2> /dev/null || true
  grep -q '^graceful ' "$D/$1.stop" || die "$1 did not stop gracefully: $(cat "$D/$1.stop")"
}

# The maintain loop of binary $2 as store user $3. Its counters are scraped
# before its first pass, which starts INTERVAL_S after it does.
maintain_up() {
  step maintain-up "$1" "$3" || return 0
  (
    umask 077
    openssl rand -hex 32 > "$D/$1.maintain-key"
  )
  (
    role_env "$3"
    start_server "$1" $((PORT + 2)) "$2" --mode maintain --store s3 --tenant-hash-key-file "$D/tenant-hash.key" \
      --maintain-key-file "$D/$1.maintain-key" --disable-fold --retention-default "${RETENTION_H}h" \
      --maintain-interval-secs "$INTERVAL_S"
  ) || exit 1
  python3 "$JUDGE" scrape --url "$MAINTAIN_URL" --out "$D/scrape.$1.before" || die "could not scrape $1"
}

# Waits for the first pass of maintain process $1, scrapes and stops it, so
# that its counters are those of one pass.
one_pass() {
  step one-pass "$1" || return 0
  python3 "$JUDGE" scrape --url "$MAINTAIN_URL" --out "$D/scrape.$1.after" --after-pass 300 \
    || die "$1: no scrape after a pass (see $D/$1.log)"
  stop_server "$1"
}

server_down() {
  step server-down "$1" || return 0
  stop_server "$1"
}

gateway_up() {
  step gateway-up "$1" || return 0
  (
    role_env gateway
    start_server "$1" "$PORT" "$OLD_SERVER" --mode gateway --store s3 --tenant-hash-key-file "$D/tenant-hash.key" \
      --tenant-token plain-token=plain --tenant-token held-token=held
  ) || exit 1
}

# $2 strict writes of tenant $1, one after the other, so one commit each.
write_logs() {
  step write "$1" "$2" || return 0
  local i
  for i in $(seq 1 "$2"); do
    "${CLOCKED[@]}" python3 "$JUDGE" write --url "$GATEWAY_URL" --token "$1-token" --seq "$i" >> "$D/tokens.$1" \
      || die "a write of tenant $1 failed"
  done
}

old_cli() {
  step cli "$@" || return 0
  (
    role_env admin
    "${CLOCKED[@]}" "$OLD_CLI" --store s3 "$@" >> "$D/cli.log" 2>&1
  ) || die "ravel-cli $* failed (see $D/cli.log)"
}

qualify() { old_cli store qualify; }

# The tenants' hashes are keyed, so they are read off the bucket: the plain
# tenant writes first.
name_tenant() {
  step name-tenant "$1" || return 0
  local other=
  if [ "$1" = held ]; then other=$(cat "$D/plain.hash"); fi
  s3 root ls "$BUCKET" t/ > "$D/keys.named-$1" || die "could not list $BUCKET"
  python3 "$JUDGE" tenant --keys "$D/keys.named-$1" --not "$other" > "$D/$1.hash" || die "no hash for tenant $1"
}

hold_logs() {
  step hold || return 0
  (
    role_env admin
    "${CLOCKED[@]}" "$OLD_CLI" --store s3 --tenant-hash-key-file "$D/tenant-hash.key" \
      hold set --tenant held --scope "t/$(cat "$D/held.hash")/l/" --reason retention-upgrade-drill >> "$D/cli.log" 2>&1
  ) || die "hold set failed (see $D/cli.log)"
}

# Every tenant key in the bucket now, as $D/keys.$1.
snapshot() {
  step snapshot "$1" || return 0
  s3 root ls "$BUCKET" t/ > "$D/keys.$1" || die "could not list $BUCKET"
}

# Whether the store refuses the old role's LIST now, asked directly.
probe_denied_list() {
  step probe-list || return 0
  s3 old-maintain probe list "$BUCKET" "t/$(cat "$D/plain.hash")/l/cidx/" > "$D/list-probe"
}

# --- phases ------------------------------------------------------------------

check_old_pins() {
  local allow=${DRILL_ALLOW_UNPINNED_OLD:-0} line
  line=$(drill_check_pin "$OLD_SERVER" "$PIN_SERVER" "$allow") || die "ravel-server $OLD_VERSION: $line"
  echo "stamp old_server $line"
  line=$(drill_check_pin "$OLD_CLI" "$PIN_CLI" "$allow") || die "ravel-cli $OLD_VERSION: $line"
  echo "stamp old_cli $line"
}

# Neither binary has --version; a running server answers it on buildinfo.
server_version() {
  start_server "probe-$1" "$PORT" "$2" --mode all --store memory --tenant-token t=t --tenant-hash-unkeyed
  curl -fsS -m 10 "$GATEWAY_URL/api/v1/status/buildinfo" > "$D/$1.buildinfo" || die "$1: no buildinfo"
  stop_server "probe-$1"
  python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["data"]["version"])' "$D/$1.buildinfo"
}

# Everything that is checked before the run writes anywhere else.
prepare() {
  step prepare || return 0
  { echo "$PINS"; echo "stamp leg $LEG arch $ARCH retention_h $RETENTION_H shards $SHARDS"; } > "$D/stamps"
  echo +0 > "$D/offset"
  (
    umask 077
    openssl rand -hex 16 > "$D/root.secret"
    openssl rand -hex 32 > "$D/tenant-hash.key"
  )
  local old_v new_v
  old_v=$(server_version old "$OLD_SERVER")
  new_v=$(server_version new "$NEW")
  [ "$old_v" = "$OLD_VERSION" ] || die "the old server says it is $old_v, not $OLD_VERSION"
  {
    echo "stamp old_version $old_v"
    echo "stamp new_version $new_v commit ${DRILL_NEW_SHA:-$(git -C "$ROOT" rev-parse HEAD)} $(sha256sum "$NEW" | cut -d' ' -f1)"
    echo "stamp store $(sha256sum "$STORE_BIN" | cut -d' ' -f1)"
    echo "stamp rules $(sha256sum "$RULES" | cut -d' ' -f1)"
  } >> "$D/stamps"
  cat "$D/stamps"
}

phase_preflight() {
  if [ "$PHASE" != plan ]; then
    STORE_BIN=$(realpath -m "${DRILL_STORE_BIN:?set it to the RustFS glibc binary}")
    # An assignment, so that a refusal inside stops the drill here.
    PINS=$(check_old_pins)
    [ -x "$NEW" ] || die "no ravel-server under test at $NEW"
    [ -x "$STORE_BIN" ] || die "no store binary at $STORE_BIN"
    [ -r "$LIB" ] || die "no libfaketime at $LIB: install it, or set DRILL_FAKETIME_LIB"
    mkdir -p "$(dirname "$D")"
    mkdir "$D" || die "$D exists: name a fresh DRILL_RUN"
    # Only now: before this, the pid files in $D would be another run's.
    [ "$PHASE" != all ] || trap stop_all EXIT
  fi
  prepare
  store_up
  policy_preflight
  make_bucket
  admin_user admin "$ROOT/deploy/iam/admin.json"
  admin_user gateway "$ROOT/deploy/iam/gateway.json"
  admin_user old-maintain "$DRILL_IAM_OLD_MAINTAIN"
  admin_user new-maintain "$NEW_ROLE"
}

phase_old() {
  need "$D/users/new-maintain.secret" preflight
  jump align "$(align_seconds "$(date +%s)")"
  qualify
  # Maintain first: it creates sys/gc, which the gateway may only read.
  maintain_up old-boot "$OLD_SERVER" old-maintain
  gateway_up old-gateway-1
  clock_proof align maintain gateway
  write_logs plain "$COMPACTED_WRITES"
  name_tenant plain
  write_logs held "$HELD_WRITES"
  name_tenant held
  hold_logs
  snapshot written
  server_down old-gateway-1
  server_down old-boot

  jump seal "$JUMP_SEAL_S"
  maintain_up old-seal "$OLD_SERVER" old-maintain
  gateway_up old-gateway-2
  clock_proof seal maintain gateway
  write_logs plain "$LONE_WRITES"
  server_down old-gateway-2
  one_pass old-seal

  jump superseded "$JUMP_SUPERSEDED_S"
  maintain_up old-superseded "$OLD_SERVER" old-maintain
  clock_proof superseded maintain
  one_pass old-superseded

  jump superseded-window "$JUMP_SUPERSEDED_WINDOW_S"
  maintain_up old-superseded-window "$OLD_SERVER" old-maintain
  gateway_up old-gateway-3
  clock_proof superseded-window maintain gateway
  one_pass old-superseded-window
  snapshot expiring
  write_logs plain "$KEPT_WRITES"
  server_down old-gateway-3
}

# The three retention steps with binary $1 as store user $2, the maintain
# processes named $3<step>.
retention_steps() {
  local bin=$1 user=$2 prefix=$3
  jump expiry "$JUMP_EXPIRY_S"
  maintain_up "${prefix}expiry" "$bin" "$user"
  clock_proof expiry maintain
  one_pass "${prefix}expiry"
  snapshot expiry

  jump horizon "$JUMP_HORIZON_S"
  maintain_up "${prefix}horizon" "$bin" "$user"
  clock_proof horizon maintain
  one_pass "${prefix}horizon"
  snapshot horizon

  jump window "$JUMP_WINDOW_S"
  maintain_up "${prefix}window" "$bin" "$user"
  clock_proof window maintain
  one_pass "${prefix}window"
}

phase_old_retention() {
  need "$D/keys.phase-old" old
  retention_steps "$OLD_SERVER" old-maintain old-
  probe_denied_list
}

phase_upgrade_refused() {
  need "$D/keys.phase-old-retention" old-retention
  maintain_up refused "$NEW" old-maintain
  clock_proof refused maintain
  one_pass refused
}

phase_access_returns() {
  need "$D/keys.phase-upgrade-refused" upgrade-refused
  maintain_up returns "$NEW" new-maintain
  clock_proof returns maintain
  one_pass returns
}

phase_corrected() {
  need "$D/keys.phase-old" old
  retention_steps "$NEW" new-maintain ""
}

# Phase $1, then the listing its held-deleted row reads.
run_phase() {
  case "$1" in
    old) phase_old ;;
    old-retention) phase_old_retention ;;
    upgrade-refused) phase_upgrade_refused ;;
    access-returns) phase_access_returns ;;
    corrected) phase_corrected ;;
  esac
  snapshot "phase-$1"
}

# One verdict row per stated figure: report $1 must hold it once, and exactly.
figure_rows() {
  local name want line c
  while read -r name want; do
    c=0
    line=$(drill_check_figure "$1" "$name" "$want" "$want") || c=1
    row "$c" "$name" "$line"
  done < <(stated_figures)
}

phase_verdict() {
  local name code detail got c=0 bad rows
  need "$D/stamps" preflight
  need "$D/steps" preflight
  rm -f "$D/verdict" "$D/judged" "$D/report"
  python3 "$JUDGE" clocks --run "$D" --want "$CLOCK" --tolerance "$CLOCK_TOLERANCE_S" > "$D/judged" \
    || say "the clock was not judged"
  python3 "$JUDGE" measure --leg "$LEG" --run "$D" --phases "$PHASES" > "$D/report" || say "the run was not measured"
  if [ "$LEG" = walk ]; then
    python3 "$JUDGE" alert --run "$D" --rules "$RULES" --name "$ALERT" --scrapes "refused.before refused.after" \
      >> "$D/judged" || say "the alert was not evaluated"
  fi
  {
    grep -q '^stamp old_server ' "$D/stamps" || c=1
    row "$c" old-release "$(sed -n 's/^stamp old_\(server\|cli\) /\1 /p' "$D/stamps" | paste -sd' ')"
    c=0
    cut -d' ' -f3 "$D/policy/verdict" | grep -qvx pass && c=1
    [ -s "$D/policy/verdict" ] || c=1
    row "$c" policy-preflight "$(grep -c ' pass ' "$D/policy/verdict") rows passed"
    while IFS=$'\t' read -r code name detail; do
      row "$code" "$name" "$detail"
    done < "$D/judged"
    if [ "$LEG" = walk ]; then
      got=$(cat "$D/list-probe" 2> /dev/null) || got=missing
      c=0
      [ "$got" = denied ] || c=1
      row "$c" old-list-denied "LIST of cidx/ as the old maintain role: $got"
    fi
    figure_rows "$D/report"
  } > "$D/verdict"
  cat "$D/stamps" "$D/verdict"
  mapfile -t rows < <(row_names)
  if bad=$(drill_iam_rows_exact "$D/verdict" "${rows[@]}"); then
    echo "DRILL PASS leg=$LEG rows=${#rows[@]}"
  else
    echo "$bad"
    echo "DRILL FAIL leg=$LEG"
    return 1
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

case "$PHASE" in
  preflight) phase_preflight ;;
  verdict) phase_verdict ;;
  stop) stop_all ;;
  figures) stated_figures ;;
  plan | all)
    phase_preflight
    for p in $PHASES; do run_phase "$p"; done
    [ "$PHASE" = plan ] || phase_verdict
    ;;
  *)
    case " $PHASES " in
      *" $PHASE "*) run_phase "$PHASE" ;;
      *) usage ;;
    esac
    ;;
esac
