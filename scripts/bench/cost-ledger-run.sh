#!/usr/bin/env bash
# One run of the S3 cost ledger (issue #5663, ADR-5559 decisions 7 and 8).
#
# Starts one ravel-server (--mode all) on the bucket the environment names,
# saves a scrape of /metrics, sends a fixed workload, waits until its rows are
# in the store and the maintenance loop and the catalog fold have run after
# it, saves a second scrape, stops the server, and prices the difference with
# `ravel-cli cost ledger`. The figures that can be predicted are printed with
# their bands and formulas before the server starts, and judged at the end.
#
# One process is enough for a ledger: --mode all takes writes, answers queries
# and runs the maintenance loop and the scheduled fold, so one /metrics has the
# requests of all of them. The other modes (gateway, query, maintain) each run a
# part of that. A run therefore does not show what only several processes or
# tenants cause: the slices of distributed queries, a gateway and a maintain
# process that each list for themselves, the split of units between maintain
# processes, or the lists and folds of further tenants. Nor does it show the
# compaction or the fold of its own rows, whose hour is not sealed yet.
#
# usage: cost-ledger-run.sh [--out DIR]
#          a run. DIR [.gate-logs/cost-ledger/<run id>] must not exist yet
#        cost-ledger-run.sh figures
#          prints the pre-registered figures (name, low, high, formula); runs
#          nothing
#        cost-ledger-run.sh judge DIR
#          judges the files of a run again; needs no store
#        cost-ledger-run.sh economics DIR
#          writes DIR/economics.md and DIR/economics.json again; needs no store
#        cost-ledger-run.sh bill DIR FILE...
#          joins the files of one delivery of a billing export with the run in
#          DIR, into DIR/bill.json and DIR/bill.md; needs ravel-cli and
#          RAVEL_S3_BUCKET, and sends nothing to the store
#
# Exit: 0 every pre-registered figure is present once and inside its band,
# 1 a step failed or a figure did not pass, 64 bad usage or environment. Of
# bill: 0 both residuals are inside their bands, 64 bad usage or environment,
# anything else is the exit code of ravel-cli cost ledger.
#
# Environment (defaults in brackets):
#   RAVEL_S3_BUCKET, RAVEL_S3_REGION, RAVEL_S3_ACCESS_KEY, RAVEL_S3_SECRET_KEY
#                    the store (required); ravel-server and ravel-cli read them
#   RAVEL_S3_ENDPOINT
#                    its URL, for a store other than AWS [unset]
#   COST_LEDGER_SERVER, COST_LEDGER_CLI
#                    the binaries [release/ in the cargo target directory]
#   COST_LEDGER_COMMIT
#                    the commit they were built from [HEAD]; stamped, not
#                    checked, since the binaries do not report it
#   COST_LEDGER_RUN_ID
#                    [UTC time and pid]; letters, digits and "-". The tenant is
#                    cost-ledger-<run id>
#   COST_LEDGER_TENANT_HASH_KEY_FILE
#                    the deployment key of a bucket whose tenant hash is keyed.
#                    Without it the server runs with --tenant-hash-unkeyed,
#                    which pins a fresh bucket to the unkeyed hash for good
#   COST_LEDGER_PORT first of the two local ports used [19660]
#   COST_LEDGER_REGION_PROFILE
#                    a store cost profile with the prices of the bucket's region
#                    [unset]; scripts/bench/cost-profiles/ has those of
#                    eu-central-1. The run is then priced a second time, into
#                    ledger-region.json and ledger-region.md. Of bill: the
#                    profile of the join [that of the run in DIR]
#   COST_LEDGER_BILL_FROM, COST_LEDGER_BILL_TO
#                    of bill: the hours to join [the lines of DIR/run.txt]
#   COST_LEDGER_BILL_BAND_TIER1, COST_LEDGER_BILL_BAND_TIER2
#                    of bill: the bands of the two residuals, as LOW..HIGH
#                    [those under "The bill" below]
#
# What it leaves in DIR: before.prom, after.prom, inventory.json, profile.toml,
# ledger.json, ledger.md, server.log, judged.md, economics.md, economics.json,
# and the inputs of the judge: expected.tsv, client.tsv, exits.tsv and run.txt.
#
# Economics. After the judge, the script derives the figures that a ledger
# implies and that do not depend on how long the run lasted, each with a band
# (economics_figures in cost_ledger_run.py): the listings of one query's
# resolve, the request cost of 1,000 queries, the share of it that is listings,
# and the attempts of ingest for each data object. A figure outside its band
# fails the run as one of the judge does. economics.md also has the requests by
# task and the unit costs at each profile, and what the server sent before the
# first scrape, which no ledger of the run holds: a start of the server.
#
# The bill. `bill` runs ravel-cli cost ledger --bill on the scrapes of DIR, with
# the region profile when DIR has one, over the hours of run.txt and the bucket
# of RAVEL_S3_BUCKET. It names one part of each residual itself: the requests of
# the server before the first scrape, read from before.prom. What is left has
# to be inside a band, in requests, stated here before any bill was joined
# (predicted, not measured): tier 1 from -5 to 80, or from 1000 to 2300 when DIR
# has a qualify.log; tier 2 from -5 to 350, or to 500 with a qualify.log. The
# part that is left holds the script's own listings through ravel-cli, the
# server's requests between the second scrape and its exit, and store qualify.
# Anything else that used the bucket in those hours is in it too, so join only
# hours in which nothing else did. The export delivers an hour six hours or
# more after it ends.
#
# The times in run.txt, which judged.md repeats, are UTC by this host's clock:
# "started:" is before the first request to the store, "first scrape:" and
# "second scrape:" are when before.prom and after.prom had been saved, and
# "ended:" is after the server and the last ravel-cli that uses the store have
# exited. In a run that gets that far, `ravel-cli cost ledger` and the judge
# follow it; they read DIR and send nothing to the store. "bill from:" and "bill
# to:" are the whole hours to look up in a bill: from the hour of "started:" to
# the hour after "ended:", exclusive. They hold what this script and its child
# processes sent to the store. They do not cover a job step that uses the store
# before the script; the s3 run of .github/workflows/cost-ledger-run.yml has none
# today. A script that is killed with SIGKILL writes no "ended:" and no bill lines,
# and neither does one whose server is still there 10 s after its SIGKILL. When the
# bill hours cannot be computed, "ended:" is there with no bill lines, and the run
# exits non-zero.
#
# The wait before the second scrape is for two maintenance passes, and two folds
# of this run's tenant for each of logs and metrics. /metrics has neither per
# tenant: the fold counter rises once for each tenant folded. So on a bucket where
# the server maintains N tenants the wait is for 3N - 1 folds of each signal, which
# hold two of each tenant (class Background in cost_ledger_run.py), and the second
# scrape then has the passes and folds of those other tenants in it as well. A pass
# that did not scan every unit does not count, so on a bucket where the units of
# some maintained tenant fail in each pass the wait times out and the run fails.
#
# What it leaves in the bucket: this script deletes nothing from the store and
# has no option to. The objects of its tenant stay, and so do the server's
# records under sys/. When the bucket has no sys/qualification it runs
# `ravel-cli store qualify` first, which leaves about two thousand small objects
# under sys/qualify/<its run id>/ and deletes five scratch objects of its own
# there (four when RAVEL_S3_UPLOAD_INTEGRITY or RAVEL_S3_REQUEST_STORED_CHECKSUM
# turns its checksum probe off), so the credential needs s3:DeleteObject on that
# prefix. The server runs the maintenance loop and the admission reconcile as
# shipped, with no retention set, and those can delete what they delete in any
# deployment. The loop lists the bucket's tenants, so its cost grows with the runs
# a bucket has seen, and it maintains this run's tenant and any tenant that has a
# config record (services/ravel-server/src/tenant_discovery.rs). So do not point
# this at a bucket whose tenants matter.
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
# say, die, spawn, stop_pid and wait_ready.
# shellcheck source=scripts/compat/drill-lib.sh
. "$HERE/../compat/drill-lib.sh"
CLIENT="$HERE/cost_ledger_run.py"

# --- the workload ------------------------------------------------------------

# Requests of each signal, one of each every SEND_INTERVAL_MS.
REQUESTS=100
SEND_INTERVAL_MS=100
# The send phase fails above this; the data PUT band is computed from it.
SEND_WINDOW_MAX_S=20
# Records of one log request, spread over LOG_SERVICES log streams.
LOG_RECORDS=640
LOG_SERVICES=64
# Points of one metric request: one for each series of one gauge.
METRIC_SERIES=500
# Rounds of the four queries of QUERIES in cost_ledger_run.py: a PromQL
# instant query, a range query, a log count and a series listing.
QUERY_ROUNDS=10
QUERIES_PER_ROUND=4

# --- the server --------------------------------------------------------------

# --shards; 4 is also the server's default.
SHARDS=4
# The default --max-flush-delay. The server is started without the flag: the
# run is at the shipped flush settings, and this only feeds the band.
MAX_FLUSH_DELAY_S=2
# The default of both flags is 300 s. A shorter one means more passes and folds
# per hour, so the background cost of a run is not that of a deployment.
MAINTAIN_INTERVAL_S=10
FOLD_INTERVAL_S=10
# A buffer under 256 KiB waits 40 s for its flush (--max-flush-delay-idle), so
# the first one has to be well above that.
FLUSHED_TIMEOUT_S=120
BACKGROUND_TIMEOUT_S=120
# Upper bound on the life of the server.
# shellcheck disable=SC2034  # read by spawn in drill-lib.sh
LIFE=20m

usage() {
  sed -n '/^# usage:/,/^# Exit:/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2
  exit 64
}

# One line per figure: name, low, high, formula, tab-separated.
figures() {
  local signal rows queries=$((QUERY_ROUNDS * QUERIES_PER_ROUND))
  figure() { printf '%s\t%s\t%s\t%s\n' "$@"; }
  figure send_window_seconds 0 "$SEND_WINDOW_MAX_S" "at most SEND_WINDOW_MAX_S"
  for signal in logs metrics; do
    if [ "$signal" = logs ]; then
      rows="$((REQUESTS * LOG_RECORDS)) REQUESTS x LOG_RECORDS"
    else
      rows="$((REQUESTS * METRIC_SERIES)) REQUESTS x METRIC_SERIES"
    fi
    figure "requests_sent_$signal" "$REQUESTS" "$REQUESTS" "REQUESTS"
    figure "requests_acknowledged_$signal" "$REQUESTS" "$REQUESTS" \
      "requests sent: HTTP 200 with no partial success"
    figure "requests_counted_$signal" "$REQUESTS" "$REQUESTS" \
      "requests sent, on ravel_ingest_acknowledgements_total (buffered, default)"
    figure "rows_admitted_$signal" "${rows%% *}" "${rows%% *}" "rows sent: ${rows#* }"
    # Every shard gets rows and flushes them at least once. A shard opens an age
    # flush once its oldest row is MAX_FLUSH_DELAY_S old, so two flushes of a
    # shard are at least that far apart and all but the last open inside the
    # send window. The rows are too few for the 8 MiB size trigger.
    figure "data_puts_$signal" "$SHARDS" \
      "$((SHARDS * (SEND_WINDOW_MAX_S / MAX_FLUSH_DELAY_S + 1)))" \
      "SHARDS to SHARDS x (SEND_WINDOW_MAX_S / MAX_FLUSH_DELAY_S + 1): one object per flush, flushes by age"
  done
  figure queries_sent "$queries" "$queries" "QUERY_ROUNDS x QUERIES_PER_ROUND"
  figure queries_answered "$queries" "$queries" "queries sent: each with the expected answer"
  figure queries_counted "$queries" "$queries" "queries sent, in the ledger"
  figure queries_interactive "$queries" "$queries" "queries sent: HTTP queries are all interactive"
  for signal in unattributed harness; do
    figure "calls_$signal" 0 0 "none: the server tags its handles with other tasks (ADR-5559 decision 1)"
    figure "attempts_$signal" 0 0 "none: the server tags its handles with other tasks (ADR-5559 decision 1)"
  done
  figure ledger_exit_json 0 0 "ravel-cli cost ledger --json exits 0"
  figure ledger_exit_markdown 0 0 "ravel-cli cost ledger exits 0"
  figure bill_line 1 1 "the line \"no bill joined\", once"
}

refuse() {
  say "refused: $*" >&2
  exit 64
}

# bill_join DIR FILE...: the join of one delivery with the run in DIR.
bill_join() {
  local dir=$1 cli from to profile band1 band2 file line named code=0
  local -a join=()
  shift
  cli=$(realpath -m "${COST_LEDGER_CLI:-${CARGO_TARGET_DIR:-$ROOT/target}/release/ravel-cli}")
  [ -x "$cli" ] || refuse "no binary at $cli"
  [ -n "${RAVEL_S3_BUCKET:-}" ] || refuse "RAVEL_S3_BUCKET is not set"
  for file in before.prom after.prom inventory.json run.txt; do
    [ -f "$dir/$file" ] || refuse "$dir has no $file: it is not a finished run"
  done
  from=${COST_LEDGER_BILL_FROM:-$(sed -n 's/^bill from: //p' "$dir/run.txt")}
  to=${COST_LEDGER_BILL_TO:-$(sed -n 's/^bill to: //p' "$dir/run.txt")}
  [ -n "$from" ] && [ -n "$to" ] \
    || refuse "$dir/run.txt has no bill hours: set COST_LEDGER_BILL_FROM and COST_LEDGER_BILL_TO"
  profile=$dir/profile.toml
  if [ -f "$dir/profile-region.toml" ]; then profile=$dir/profile-region.toml; fi
  profile=${COST_LEDGER_REGION_PROFILE:-$profile}
  [ -f "$profile" ] || refuse "no profile at $profile"
  if [ -f "$dir/qualify.log" ]; then
    band1=1000..2300
    band2=-5..500
  else
    band1=-5..80
    band2=-5..350
  fi
  band1=${COST_LEDGER_BILL_BAND_TIER1:-$band1}
  band2=${COST_LEDGER_BILL_BAND_TIER2:-$band2}
  join=(--before "$dir/before.prom" --after "$dir/after.prom" --inventory "$dir/inventory.json"
    --store-cost-profile "$profile" --bill-bucket "$RAVEL_S3_BUCKET" --bill-from "$from" --bill-to "$to"
    --bill-band-tier1 "$band1" --bill-band-tier2 "$band2")
  for file in "$@"; do
    [ -f "$file" ] || refuse "no file $file"
    join+=(--bill "$file")
  done
  named=$(python3 "$CLIENT" contributors --run "$dir") || refuse "could not read the first scrape of $dir"
  while IFS= read -r line; do
    if [ -n "$line" ]; then join+=(--bill-contributor "$line"); fi
  done <<< "$named"
  say "joining $# files, hours $from to $to, with the prices of $profile"
  say "bands of what is left of each residual: tier 1 $band1, tier 2 $band2"
  "$cli" cost ledger "${join[@]}" --json > "$dir/bill.json" || code=$?
  "$cli" cost ledger "${join[@]}" > "$dir/bill.md" || code=$?
  if [ -s "$dir/bill.md" ]; then sed -n '/^## Bill/,$p' "$dir/bill.md"; fi
  if [ "$code" -ne 0 ]; then
    say "ravel-cli cost ledger exited $code: a residual is outside its band, or the join failed" >&2
  fi
  exit "$code"
}

OUT=
case "${1:-}" in
  figures)
    [ $# -eq 1 ] || usage
    figures
    exit 0
    ;;
  judge)
    [ $# -eq 2 ] || usage
    exec python3 "$CLIENT" judge --run "$2"
    ;;
  economics)
    [ $# -eq 2 ] || usage
    exec python3 "$CLIENT" economics --run "$2"
    ;;
  bill)
    [ $# -ge 3 ] || usage
    shift
    bill_join "$@"
    ;;
  --out)
    [ $# -eq 2 ] && [ -n "$2" ] || usage
    OUT=$2
    ;;
  "") ;;
  *) usage ;;
esac

RUN_ID=${COST_LEDGER_RUN_ID:-$(date -u +%Y%m%dt%H%M%Sz)-$$}
[[ "$RUN_ID" =~ ^[A-Za-z0-9-]{1,64}$ ]] || refuse "COST_LEDGER_RUN_ID may hold letters, digits and - only"
TENANT=cost-ledger-$RUN_ID
PORT=${COST_LEDGER_PORT:-19660}
URL=http://127.0.0.1:$PORT
BIN=${CARGO_TARGET_DIR:-$ROOT/target}/release
SERVER=$(realpath -m "${COST_LEDGER_SERVER:-$BIN/ravel-server}")
CLI=$(realpath -m "${COST_LEDGER_CLI:-$BIN/ravel-cli}")
OUT=$(realpath -m "${OUT:-$ROOT/.gate-logs/cost-ledger/$RUN_ID}")

for name in RAVEL_S3_BUCKET RAVEL_S3_REGION RAVEL_S3_ACCESS_KEY RAVEL_S3_SECRET_KEY; do
  [ -n "${!name:-}" ] || refuse "$name is not set"
done
for bin in "$SERVER" "$CLI"; do
  [ -x "$bin" ] || refuse "no binary at $bin"
done
REGION_PROFILE=${COST_LEDGER_REGION_PROFILE:-}
if [ -n "$REGION_PROFILE" ]; then
  REGION_PROFILE=$(realpath -m "$REGION_PROFILE")
  [ -f "$REGION_PROFILE" ] || refuse "no profile at $REGION_PROFILE"
fi
[ ! -e "$OUT" ] || refuse "$OUT exists: a run writes to a new directory"
for port in "$PORT" "$((PORT + 1))"; do
  if (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null; then
    refuse "something already listens on port $port"
  fi
done

utc() { date -u +%Y-%m-%dT%H:%M:%SZ; }

# The last times of run.txt, once: call it when nothing uses the store any more.
ended() {
  local now
  if [ ! -f "$OUT/run.txt" ] || grep -q '^ended: ' "$OUT/run.txt"; then return 0; fi
  now=$(utc)
  {
    echo "ended: $now"
    python3 "$CLIENT" bill --started "$STARTED" --ended "$now"
  } | tee -a "$OUT/run.txt"
}

mkdir -p "$OUT"
# The server's working directory and the bearer token, outside DIR so that
# neither is in an uploaded artifact.
PRIVATE=$(mktemp -d)

# Stops the server and what is left of its process group: stop_pid's SIGKILL
# reaches timeout only. Returns 1 when a process of the group is still there.
# The pid is that of the only background command, so an interrupted stop, which
# may have removed server.pid already, can be done again.
STOPPED=
stop_server() {
  local pid=${!:-} i
  if [ -z "$pid" ] || [ -n "$STOPPED" ]; then return 0; fi
  stop_pid "$OUT/server.pid"
  kill -KILL -- "-$pid" 2> /dev/null || true
  for i in $(seq 1 100); do
    if ! kill -0 -- "-$pid" 2> /dev/null; then
      STOPPED=1
      return 0
    fi
    sleep 0.1
  done
  say "a process of the server's group $pid is still there after SIGKILL" >&2
  return 1
}

finish() {
  local code=$?
  trap - EXIT
  if stop_server; then ended || true; fi
  rm -rf "$PRIVATE"
  # A run that stopped early still gets its table, with what is missing.
  if [ ! -f "$OUT/judged.md" ] && [ -f "$OUT/expected.tsv" ]; then
    python3 "$CLIENT" judge --run "$OUT" || true
  fi
  if [ "$code" -ne 0 ]; then say "failed, exit $code; see $OUT" >&2; fi
  exit "$code"
}
trap finish EXIT
trap 'exit 1' INT TERM

if [ -n "${COST_LEDGER_TENANT_HASH_KEY_FILE:-}" ]; then
  HASH=(--tenant-hash-key-file "$(realpath -m "$COST_LEDGER_TENANT_HASH_KEY_FILE")")
else
  HASH=(--tenant-hash-unkeyed)
fi

figures > "$OUT/expected.tsv"
STARTED=$(utc)
{
  echo "run: $RUN_ID"
  echo "tenant: $TENANT"
  echo "commit: ${COST_LEDGER_COMMIT:-$(git -C "$ROOT" rev-parse HEAD)}"
  echo "store: ${RAVEL_S3_ENDPOINT:-AWS S3}, region $RAVEL_S3_REGION"
  echo "server: --mode all --shards $SHARDS --metrics-tenant-labels --maintain-interval-secs $MAINTAIN_INTERVAL_S --fold-interval-secs $FOLD_INTERVAL_S"
  echo "started: $STARTED"
} > "$OUT/run.txt"
cat "$OUT/run.txt"
say "pre-registered figures: name, low, high, formula"
cat "$OUT/expected.tsv"

# The prices of docs/guides/operations/configuration.md, "The store cost
# profile", with the storage table of its example.
cat > "$OUT/profile.toml" << 'EOF'
name = "s3-intra-region-2026"
put_class_nanodollars = 5000
get_class_nanodollars = 400
delete_class_nanodollars = 0
transfer_nanodollars_per_gib = 0
retrieval_nanodollars_per_gib = 0

[storage_nanodollars_per_gib_month]
STANDARD = 23000000
STANDARD_IA = 12500000
EOF
if [ -n "$REGION_PROFILE" ]; then
  cp "$REGION_PROFILE" "$OUT/profile-region.toml"
  say "pricing a second time, with $REGION_PROFILE"
else
  say "COST_LEDGER_REGION_PROFILE is not set: priced with the reference profile only, not with the region's prices"
fi

# A server refuses a bucket with no qualification record.
"$CLI" --store s3 store inventory --prefix sys/qualification --json > "$PRIVATE/qualified.json" \
  || die "could not list the bucket"
if [ "$(python3 -c 'import json, sys; print(json.load(sys.stdin)["total"]["objects"])' < "$PRIVATE/qualified.json")" = 0 ]; then
  say "the bucket has no sys/qualification: running ravel-cli store qualify"
  "$CLI" --store s3 store qualify > "$OUT/qualify.log" 2>&1 || die "store qualify failed (see $OUT/qualify.log)"
fi

(
  umask 077
  echo "$(openssl rand -hex 24)=$TENANT" > "$PRIVATE/token"
)
mkdir "$PRIVATE/work" "$PRIVATE/home" "$PRIVATE/tmp"
say "starting ravel-server"
spawn "$OUT/server" env -C "$PRIVATE/work" HOME="$PRIVATE/home" XDG_CACHE_HOME="$PRIVATE/home" TMPDIR="$PRIVATE/tmp" \
  NO_COLOR=1 "$SERVER" --mode all --store s3 --listen-http "127.0.0.1:$PORT" --listen-grpc "127.0.0.1:$((PORT + 1))" \
  --shards "$SHARDS" "${HASH[@]}" --tenant-token-file "$PRIVATE/token" --metrics-tenant-labels \
  --maintain-interval-secs "$MAINTAIN_INTERVAL_S" --fold-interval-secs "$FOLD_INTERVAL_S"
wait_ready "$URL" || die "the server never became ready (see $OUT/server.log)"

python3 "$CLIENT" scrape --url "$URL" --out "$OUT/before.prom"
echo "first scrape: $(utc)" | tee -a "$OUT/run.txt"
say "sending $REQUESTS log and $REQUESTS metric requests"
python3 "$CLIENT" send --url "$URL" --token-file "$PRIVATE/token" --requests "$REQUESTS" --records "$LOG_RECORDS" \
  --services "$LOG_SERVICES" --series "$METRIC_SERIES" --interval-ms "$SEND_INTERVAL_MS" \
  --window-max "$SEND_WINDOW_MAX_S" --out "$OUT/client.tsv"
say "waiting for the last flush"
python3 "$CLIENT" wait --url "$URL" --for flushed --timeout "$FLUSHED_TIMEOUT_S"
# The background wait counts from here, so the passes and folds it waits for
# also come after the last flush, and it overlaps the queries.
python3 "$CLIENT" scrape --url "$URL" --out "$PRIVATE/flushed.prom"
say "sending $((QUERY_ROUNDS * QUERIES_PER_ROUND)) queries"
python3 "$CLIENT" query --url "$URL" --token-file "$PRIVATE/token" --rounds "$QUERY_ROUNDS" \
  --rows "$((REQUESTS * LOG_RECORDS))" --series "$METRIC_SERIES" --out "$OUT/client.tsv"
say "waiting until the server has run two maintenance passes and two folds of this tenant since the last flush"
python3 "$CLIENT" wait --url "$URL" --for background --since "$PRIVATE/flushed.prom" --timeout "$BACKGROUND_TIMEOUT_S"
python3 "$CLIENT" scrape --url "$URL" --out "$OUT/after.prom"
echo "second scrape: $(utc)" | tee -a "$OUT/run.txt"

say "stopping ravel-server"
stop_server
grep -q '^graceful ' "$OUT/server.stop" || die "the server did not stop by itself: $(cat "$OUT/server.stop")"

HASHED=$(python3 "$CLIENT" tenant --scrape "$OUT/after.prom")
echo "tenant prefix: t/$HASHED/" | tee -a "$OUT/run.txt"
"$CLI" --store s3 store inventory --prefix "t/$HASHED/" --store-cost-profile "$OUT/profile.toml" --json \
  > "$OUT/inventory.json" || die "store inventory failed"
ended

ledger() {
  local name=$1 out=$2 profile=$3 code=0
  shift 3
  "$CLI" cost ledger --before "$OUT/before.prom" --after "$OUT/after.prom" --inventory "$OUT/inventory.json" \
    --store-cost-profile "$OUT/$profile" "$@" > "$out" || code=$?
  printf '%s\t%s\n' "$name" "$code" >> "$OUT/exits.tsv"
}
ledger ledger_json "$OUT/ledger.json" profile.toml --json
ledger ledger_markdown "$OUT/ledger.md" profile.toml
if [ -f "$OUT/profile-region.toml" ]; then
  ledger ledger_region_json "$OUT/ledger-region.json" profile-region.toml --json
  ledger ledger_region_markdown "$OUT/ledger-region.md" profile-region.toml
fi

code=0
python3 "$CLIENT" judge --run "$OUT" || code=1
python3 "$CLIENT" economics --run "$OUT" || code=1
exit "$code"
