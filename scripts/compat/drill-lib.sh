# shellcheck shell=bash
# Shared by the compat drills, scripts/compat/released-binary-drill.sh,
# ack-upgrade-drill.sh and retention-upgrade-drill.sh, and by their case
# suites: the process helpers, then the fence drill's decision logic, which
# reads files and prints or returns, with no network and no state. The
# drill_iam_* part at the end is for the retention upgrade drill (ADR-5558
# decision 2): it runs each Ravel role as its own store user. The
# policy-preflight job in .github/workflows/retention-upgrade-drill.yml calls
# it on its own.

say() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() {
  say "refused: $*" >&2
  exit 1
}

# Start a daemon in its own session, bounded by LIFE (set by the
# caller), pid in $1.pid. The pid is timeout's, and it leads the process
# group that holds the server.
spawn() {
  local name=$1
  shift
  setsid timeout "$LIFE" "$@" > "$name.log" 2>&1 < /dev/null &
  echo $! > "$name.pid"
}

# Stops the process in $1 and records how in ${1%.pid}.stop: "graceful" (it
# exited within 120 s of SIGTERM), "killed", or "absent" (it was no longer
# running, so this stop observed nothing).
stop_pid() {
  local pidfile=$1 pid i how=absent
  [ -f "$pidfile" ] || return 0
  pid=$(cat "$pidfile")
  if kill -0 "$pid" 2> /dev/null; then
    # timeout forwards SIGTERM to the server: a graceful stop.
    kill -TERM "$pid" 2> /dev/null || true
    how=graceful
    for i in $(seq 1 120); do
      kill -0 "$pid" 2> /dev/null || break
      sleep 1
    done
    if kill -0 "$pid" 2> /dev/null; then
      say "$pidfile did not stop in 120 s, killing"
      kill -KILL "$pid" 2> /dev/null || true
      how=killed
    fi
  fi
  echo "$how $(date -u +%s)" > "${pidfile%.pid}.stop"
  rm -f "$pidfile"
}

wait_ready() {
  local url=$1 i
  for i in $(seq 1 60); do
    if curl -fsS -o /dev/null "$url/readyz" 2> /dev/null; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# One verdict row: "verdict <row>-<tag> pass|FAIL <detail>" from the exit
# code of the check that ran before it.
row() {
  local code=$1 name=$2
  shift 2
  if [ "$code" -eq 0 ]; then echo "verdict $name pass $*"; else echo "verdict $name FAIL $*"; fi
}

# Every row in $2.. present exactly once in verdict file $1 and passed. Prints
# one line per row that is missing, repeated or failed; returns 1 on any.
drill_rows_pass() {
  local file=$1 name n rc=0
  shift
  for name in "$@"; do
    n=$(awk -v r="$name" '$1 == "verdict" && $2 == r { n++ } END { print n + 0 }' "$file")
    if [ "$n" -ne 1 ]; then
      echo "row $name present $n times (want exactly 1)"
      rc=1
    elif [ "$(awk -v r="$name" '$1 == "verdict" && $2 == r { print $3 }' "$file")" != pass ]; then
      echo "row $name failed"
      rc=1
    fi
  done
  return "$rc"
}

# Binary $1 against its pinned sha256 $2. Prints "pinned sha256=<sha>", or
# "UNPINNED ..." when they differ and $3 is 1 (the caller's explicit
# override). Returns 1 when they differ without it.
drill_check_pin() {
  local file=$1 want=$2 allow=${3:-0} got
  got=$(sha256sum "$file") || return 1
  got=${got%% *}
  if [ "$got" = "$want" ]; then
    echo "pinned sha256=$got"
  elif [ "$allow" = 1 ]; then
    echo "UNPINNED sha256=$got want=$want (override set)"
  else
    echo "sha256 mismatch: $file is $got, pinned $want"
    return 1
  fi
}

# A listing file holds one key per line: "<key>\t<LastModified>\t<size>",
# LastModified as ISO 8601 UTC (what ListObjectsV2 returns).

# Keys written between two listings: present in $2 and absent from $1, or
# present in both with a different LastModified or size (an overwrite).
# Prints "<key>\t<LastModified>\t<size>" lines from $2.
drill_written_keys() {
  local before=$1 after=$2
  awk -F'\t' 'NR == FNR { seen[$1] = $2 "\t" $3; next }
              !($1 in seen) || seen[$1] != ($2 "\t" $3) { print }' "$before" "$after"
}

# Keys present in $1 and absent from $2 (deleted between the listings).
drill_removed_keys() {
  local before=$1 after=$2
  awk -F'\t' 'NR == FNR { now[$1] = 1; next } !($1 in now) { print }' "$after" "$before"
}

# ISO 8601 UTC to Unix seconds (fraction dropped).
drill_epoch() {
  date -u -d "$1" +%s
}

# The v0.33.0 ingest grace horizon for a fence written at Unix second $1:
# a v0.33.0 router trusts its cached provisioning view until the hour
# hour_of(R) + 2, R being its last successful refresh (R <= the fence), and a
# flush opened in the last trusted hour publishes until the end of that hour
# plus max_flush_lifetime (3600 s, compiled in). So the latest publish is
# (hour_of(fence) + 3) * 3600, plus the store request timeout margin $2.
drill_ingest_horizon() {
  local fence=$1 margin=$2
  echo $(( (fence / 3600 + 3) * 3600 + margin ))
}

# The last second a running v0.33.0 router may still accept ingest when R,
# Unix second $1, is its last successful provisioning refresh before the
# fence: it trusts that cached view until the hour hour_of(R) + 2
# (min_lead_hours of the 60 s refresh interval, v0.33.0 ravel-ingest
# generation.rs). A process started after the fence has no view to trust;
# its limit is the fence itself, which the caller passes instead.
drill_trust_limit() {
  echo $(( ($1 / 3600 + 2) * 3600 ))
}

# A lower bound on R for the routers serving kinds $3 (a regex over the drive
# log's kind column), from drive log $1 and the second the fence began, $2.
# A router refreshes its view on the first write after the view is older
# than the refresh interval $4, so the view that served the last 2xx write
# ending at or before $2 was refreshed at most $4 seconds before that request
# began, and the request began at most $5 seconds (the driver's curl -m)
# before it ended. Prints that end second minus $4 minus $5; returns 1 when
# no such write exists. v0.33.0 does not log its refreshes, so a later R is
# possible and the limit drill_trust_limit gives for this bound may be an hour
# early, never late.
drill_last_refresh_floor() {
  awk -F'\t' -v t="$2" -v k="^($3)\$" -v r="$4" -v m="$5" \
    '$1 <= t && $2 ~ k && $3 ~ /^2[0-9][0-9]$/ && $1 > last { last = $1 }
     END { if (last == "") exit 1; print last - r - m }' "$1"
}

# The drive log's kinds per signal router of v0.33.0: remote write lands in
# the metrics router.
DRILL_INGEST_ROUTERS="metrics:otlp-metrics|remote-write logs:otlp-logs spans:otlp-traces"

# Trust table for a running process: one "<signal>\t<kinds>\t<R floor>\t<limit>"
# line per router in DRILL_INGEST_ROUTERS, from drive log $1, the second the
# fence began $2, refresh interval $3 and request bound $4. A router with no
# 2xx write before the fence gets "none" for both and the table returns 1.
drill_trust_table() {
  local log=$1 start=$2 refresh=$3 margin=$4 r sig kinds floor rc=0
  for r in $DRILL_INGEST_ROUTERS; do
    sig=${r%%:*}
    kinds=${r#*:}
    if floor=$(drill_last_refresh_floor "$log" "$start" "$kinds" "$refresh" "$margin"); then
      printf '%s\t%s\t%s\t%s\n' "$sig" "$kinds" "$floor" "$(drill_trust_limit "$floor")"
    else
      printf '%s\t%s\tnone\tnone\n' "$sig" "$kinds"
      rc=1
    fi
  done
  return "$rc"
}

# Trust table for a process started after the fence, Unix second $1: every
# router's limit is the fence, and its floor column is "cold".
drill_trust_table_cold() {
  local r
  for r in $DRILL_INGEST_ROUTERS; do
    printf '%s\t%s\tcold\t%s\n' "${r%%:*}" "${r#*:}" "$1"
  done
}

# Ingest 2xx responses in drive log $1 requested after their router's limit
# in trust table $2, request bound $3 (drill_count_2xx_after). Prints the
# total; returns 1 unless the table holds exactly one line per router of
# DRILL_INGEST_ROUTERS, each with an integer limit.
drill_ingest_2xx_after_trust() {
  local log=$1 table=$2 margin=$3 r sig kinds n limit total=0
  for r in $DRILL_INGEST_ROUTERS; do
    sig=${r%%:*}
    kinds=${r#*:}
    n=$(awk -F'\t' -v s="$sig" -v k="$kinds" '$1 == s && $2 == k { n++ } END { print n + 0 }' "$table")
    limit=$(awk -F'\t' -v s="$sig" -v k="$kinds" '$1 == s && $2 == k { print $4 }' "$table")
    case "$n:$limit" in
      1:'' | 1:*[!0-9]*) n=0 ;;
    esac
    if [ "$n" -ne 1 ]; then
      echo "missing"
      return 1
    fi
    total=$((total + $(drill_count_2xx_after "$log" "$limit" "$kinds" "$margin")))
  done
  echo "$total"
}

# Count of keys in listing $1 whose key starts with $2.
drill_count_prefix() {
  awk -F'\t' -v p="$2" 'index($1, p) == 1 { n++ } END { print n + 0 }' "$1"
}

# Figure check, per CLAUDE.md "Measurement and cost discipline": report $1
# must hold exactly one "figure <name> <value>" line for $2, with an integer
# value inside [$3, $4]. Prints "band-ok"/"band-miss" lines; returns 1 on a
# miss.
drill_check_figure() {
  local report=$1 name=$2 lo=$3 hi=$4 n v
  n=$(awk -v k="$name" '$1 == "figure" && $2 == k { n++ } END { print n + 0 }' "$report")
  if [ "$n" -ne 1 ]; then
    echo "band-miss $name present $n times (want exactly 1)"
    return 1
  fi
  v=$(awk -v k="$name" '$1 == "figure" && $2 == k { print $3 }' "$report")
  case "$v" in
    '' | *[!0-9]*)
      echo "band-miss $name value '$v' is not a non-negative integer"
      return 1
      ;;
  esac
  if [ "$v" -lt "$lo" ] || [ "$v" -gt "$hi" ]; then
    echo "band-miss $name=$v outside [$lo, $hi]"
    return 1
  fi
  echo "band-ok $name=$v in [$lo, $hi]"
}

# Whether key $1 of tenant hash $2 matches one of the exempt patterns $3
# (whitespace-separated globs relative to t/<h>/). A glob matches only a key
# with the same number of path segments, so "*" never spans a "/".
drill_exempt() {
  local key=$1 h=$2 patterns=$3 rel p
  case "$key" in
    "t/$h/"*) rel=${key#"t/$h/"} ;;
    *) return 1 ;;
  esac
  for p in $patterns; do
    # shellcheck disable=SC2053
    if [[ $rel == $p ]] && [ "${rel//[!\/]/}" = "${p//[!\/]/}" ]; then
      return 0
    fi
  done
  return 1
}

# Trailer the release writes for a data object under signal prefix $1:
# "<magic> <version>". RSEG 7 for metrics, RLOG 5 for logs and alerts,
# RSPAN 5 for spans (v0.33.0 ravel-ingest config.rs).
drill_release_trailer() {
  case "$1" in
    m) echo "RSG1 7" ;;
    l | a) echo "RLG1 5" ;;
    s) echo "RSP1 5" ;;
    *) return 1 ;;
  esac
}

# Data-object key a commit record key $1 pairs with in listing $2: same
# tenant, signal, shard and <writer>.<epoch>.<seq>. Prints the one match;
# returns 1 when there is none or more than one.
drill_commit_data_key() {
  local key=$1 listing=$2 base sig shard stem
  base=${key%/*}
  stem=${key##*/}
  stem=${stem%.cmt}
  # base is t/<h>/<sig>/c/<shard>/<hour>
  sig=$(echo "$base" | cut -d/ -f3)
  shard=$(echo "$base" | cut -d/ -f5)
  awk -F'\t' -v p="$(echo "$base" | cut -d/ -f1-2)/$sig/l0/$shard/$stem." \
    'index($1, p) == 1 && $1 ~ /\.rseg$/ && substr($1, length(p) + 1) !~ /\// { print $1; n++ }
     END { exit n == 1 ? 0 : 1 }' "$listing"
}

# Positive control (a): every write path the drill drives landed keys, per
# prefix under t/<h>/. Appends "figure <name> <count>" lines to report $3
# and checks each is present once and at least 1; returns 1 otherwise.
PC_PREFIXES="m/l0 m/c l/l0 l/c s/l0 s/c catalog/m catalog/l catalog/s m/admission l/admission s/admission a/alert-lease a/state a/l0 a/c u/l0 u/c"
positive_control() {
  local listing=$1 h=$2 report=$3 p name fail=0
  for p in $PC_PREFIXES; do
    name="pc_$(echo "$p" | tr '/' '_')"
    echo "figure $name $(drill_count_prefix "$listing" "t/$h/$p")" >> "$report"
  done
  for p in $PC_PREFIXES; do
    name="pc_$(echo "$p" | tr '/' '_')"
    drill_check_figure "$report" "$name" 1 1000000 || fail=1
  done
  return "$fail"
}

pc_ready() {
  local listing=$1 h=$2 p
  for p in $PC_PREFIXES; do
    [ "$(drill_count_prefix "$listing" "t/$h/$p")" -ge 1 ] || return 1
  done
}

# Post-fence events over a chain of listings taken in time order: $1 is the
# phase name (running or teardown), $2 the fence's Unix second, $3.. the
# listings. Prints "<op>\t<key>\t<LastModified>\t<phase>" once per distinct
# event: op "write" for a key some pair shows written with a LastModified
# after the fence, "remove" (LastModified of the last listing that held it)
# for a key some pair shows removed. A key written and removed between two
# listings is invisible here, which is why the drill lists the warm bucket
# more than once while it runs.
drill_post_fence_events() {
  local phase=$1 fence=$2 prev="" cur key lm size
  shift 2
  for cur in "$@"; do
    if [ -n "$prev" ]; then
      drill_written_keys "$prev" "$cur" | while IFS=$'\t' read -r key lm size; do
        if [ "$(drill_epoch "$lm")" -gt "$fence" ]; then
          printf 'write\t%s\t%s\t%s\n' "$key" "$lm" "$phase"
        fi
      done
      drill_removed_keys "$prev" "$cur" | while IFS=$'\t' read -r key lm size; do
        printf 'remove\t%s\t%s\t%s\n' "$key" "$lm" "$phase"
      done
    fi
    prev=$cur
  done | awk '!seen[$0]++'
}

# Class of one post-fence event (ADR-4233 decision 4 enumeration on issue
# #4243, revised pre-registration): op $1, key $2, LastModified $3, phase $4,
# tenant hash $5, ingest horizon $6, alerts horizon $7 (Unix seconds), exempt
# patterns $8 (drill_exempt globs).
#   root                  not under t/<h>/: recorded, outside the fenced scope
#   exempt-advisory       a write matching $8, or a remove of an admission
#                         snapshot (the sibling DELETE)
#   audit-unfenced        u/l0/... and u/c/... written: per-query audit
#                         records, the "audit: unfenced by design" class
#                         (decision 4 does not fence audit); recorded
#   prerequisite-only     m/meta, any other u/... event (u/l1, u/maint,
#                         audit removals), a/... removals (alert retention
#                         and sweep), enc, config
#   alerts-grace          a/alert-lease, a/state/, a/l0/, a/c/ written up to
#                         the alerts horizon
#   alerts-late           the same written after it                    (fails)
#   ingest-grace          <sig>/l0/...rseg, <sig>/c/...cmt written while
#                         running, up to the ingest horizon
#   l0c-after-horizon     the same written while running, after it     (fails)
#   teardown-data         the same written at the graceful stop  (data-bearing)
#   idem                  l/idem/<k>.<hour>.idm, s/idem/...      (data-bearing)
#   maintenance           any other write or remove under <sig>/ or
#                         catalog/<sig>/: fold, compaction, retention,
#                         sweep, rewrite, maint cursor, .unn          (fails)
#   unclassified          any other t/<h>/ event                       (fails)
# <sig> is m, l or s.
drill_post_fence_class() {
  local op=$1 key=$2 lm=$3 phase=$4 h=$5 ingest_h=$6 alerts_h=$7 exempt=$8 rel t
  case "$key" in
    "t/$h/"*) rel=${key#"t/$h/"} ;;
    *)
      echo root
      return
      ;;
  esac
  t=$(drill_epoch "$lm")
  if { [ "$op" = write ] && drill_exempt "$key" "$h" "$exempt"; } \
    || { [ "$op" = remove ] && [[ $rel =~ ^[mls]/admission/[^/]+\.snapshot$ ]]; }; then
    echo exempt-advisory
  elif [ "$op" = write ] && [[ $rel =~ ^u/(l0|c)/ ]]; then
    echo audit-unfenced
  elif [ "$rel" = m/meta ] || [ "$rel" = enc ] || [ "$rel" = config ] || [[ $rel == u/* ]] \
    || { [ "$op" = remove ] && [[ $rel == a/* ]]; }; then
    echo prerequisite-only
  elif [ "$op" = write ] && { [ "$rel" = a/alert-lease ] || [[ $rel =~ ^a/(state|l0|c)/ ]]; }; then
    if [ "$t" -gt "$alerts_h" ]; then echo alerts-late; else echo alerts-grace; fi
  elif [ "$op" = write ] && [[ $rel =~ ^[mls]/(l0/.*\.rseg|c/.*\.cmt)$ ]]; then
    if [ "$phase" = teardown ]; then
      echo teardown-data
    elif [ "$t" -gt "$ingest_h" ]; then
      echo l0c-after-horizon
    else
      echo ingest-grace
    fi
  elif [ "$op" = write ] && [[ $rel =~ ^[ls]/idem/[^/]+\.idm$ ]]; then
    echo idem
  elif [[ $rel =~ ^(catalog/)?[mls]/ ]]; then
    echo maintenance
  else
    echo unclassified
  fi
}

# Every class drill_post_fence_class prints, and the band its count must sit
# in: the fail rows at [0, 0], the recorded classes at [0, 1000000].
DRILL_CLASS_BANDS="root:0:1000000 exempt-advisory:0:1000000 audit-unfenced:0:1000000 prerequisite-only:0:1000000 alerts-grace:0:1000000 alerts-late:0:0 ingest-grace:0:1000000 l0c-after-horizon:0:0 teardown-data:0:1000000 idem:0:1000000 maintenance:0:0 unclassified:0:0"

# Classifies events file $1 (drill_post_fence_events output) into $2 as
# "<class>\t<op>\t<key>\t<LastModified>\t<phase>", appends one
# "figure class_<class>_<tag> <n>" line per class in DRILL_CLASS_BANDS to
# report $3 ($4 is the tag) and checks each. $5..$8: tenant hash, ingest
# horizon, alerts horizon, exempt patterns. Returns 1 when any count misses
# its band.
drill_classify_events() {
  local events=$1 out=$2 report=$3 tag=$4 h=$5 ingest_h=$6 alerts_h=$7 exempt=$8 op key lm phase c b name lo hi rc=0
  : > "$out"
  while IFS=$'\t' read -r op key lm phase; do
    [ -n "$key" ] || continue
    c=$(drill_post_fence_class "$op" "$key" "$lm" "$phase" "$h" "$ingest_h" "$alerts_h" "$exempt")
    printf '%s\t%s\t%s\t%s\t%s\n' "$c" "$op" "$key" "$lm" "$phase" >> "$out"
  done < "$events"
  for b in $DRILL_CLASS_BANDS; do
    IFS=: read -r name lo hi <<< "$b"
    echo "figure class_${name}_$tag $(awk -F'\t' -v c="$name" '$1 == c { n++ } END { print n + 0 }' "$out")" >> "$report"
  done
  for b in $DRILL_CLASS_BANDS; do
    IFS=: read -r name lo hi <<< "$b"
    drill_check_figure "$report" "class_${name}_$tag" "$lo" "$hi" || rc=1
  done
  return "$rc"
}

# Responses of kinds $3 (a regex over the drive log's kind column) with a 2xx
# status whose end second is more than $4 seconds after Unix second $2, in
# drive log $1 ("<end second>\t<kind>\t<status>"). The driver bounds every
# request at $4 seconds (curl -m), so such a response was requested after $2.
drill_count_2xx_after() {
  awk -F'\t' -v t="$2" -v k="^($3)\$" -v m="$4" \
    '$1 > t + m && $2 ~ k && $3 ~ /^2[0-9][0-9]$/ { n++ } END { print n + 0 }' "$1"
}

# Version check of one data-bearing key $1 (LastModified $2) for tenant hash
# $3 against listing $4 and trailer file $5 ("<key>\t<magic>\t<version>"): a
# data object must carry the release's trailer for its signal, a commit
# record's single paired data object must, and an idem object has no trailer
# rule so it fails. Prints one "ok|bad <what> <key> <LastModified> ..." line
# and returns 1 on bad.
drill_data_version() {
  local key=$1 lm=$2 h=$3 listing=$4 trailers=$5 rel sig data want got
  rel=${key#"t/$h/"}
  sig=${rel%%/*}
  case "$rel" in
    [mls]/l0/*.rseg) data=$key ;;
    [mls]/c/*.cmt)
      data=$(drill_commit_data_key "$key" "$listing") || {
        echo "bad commit $key $lm no single paired data object"
        return 1
      }
      ;;
    *)
      echo "bad other $key $lm no version rule covers this key"
      return 1
      ;;
  esac
  want=$(drill_release_trailer "$sig")
  got=$(awk -F'\t' -v k="$data" '$1 == k { print $2 " " $3; n++ } END { exit n == 1 ? 0 : 1 }' "$trailers") || {
    echo "bad data $key $lm trailer of $data not read"
    return 1
  }
  if [ "$got" != "$want" ]; then
    echo "bad version $key $lm data=$data trailer '$got' want '$want'"
    return 1
  fi
  if [ "$data" = "$key" ]; then
    echo "ok data $key $lm $got"
  else
    echo "ok commit $key $lm data=$data $got"
  fi
}

# Warm observation row: one full scrub rotation after the ingest horizon $3
# and a graceful stop. Appends to report $1, from classes file $2
# (drill_classify_events output) and the stop records $5.. (stop_pid's
# "<how> <Unix second>" files, the server's first):
#   warm_tail_s                       server stop second minus $3, >= $4
#   warm_scrub_cursor_after_horizon   exempt scrub cursor writes after $3, >= 1
#   warm_graceful_stops               "graceful" stop records, all of them
# Returns 1 when any misses its band.
drill_warm_observation() {
  local report=$1 classes=$2 horizon=$3 tail=$4 stopped n lm rc=0
  shift 4
  stopped=$(cut -d' ' -f2 "$1")
  n=0
  while IFS= read -r lm; do
    if [ "$(drill_epoch "$lm")" -gt "$horizon" ]; then n=$((n + 1)); fi
  done < <(awk -F'\t' '$1 == "exempt-advisory" && $2 == "write" && $3 ~ /\/maint\/scrub\/[^\/]+\.cursor$/ { print $4 }' "$classes")
  {
    echo "figure warm_tail_s $((stopped - horizon))"
    echo "figure warm_scrub_cursor_after_horizon $n"
    echo "figure warm_graceful_stops $(cat "$@" | grep -c '^graceful ' || true)"
  } >> "$report"
  drill_check_figure "$report" warm_tail_s "$tail" 1000000000 || rc=1
  drill_check_figure "$report" warm_scrub_cursor_after_horizon 1 1000000 || rc=1
  drill_check_figure "$report" warm_graceful_stops "$#" "$#" || rc=1
  return "$rc"
}

# --- one store user per role file (ADR-5558 decision 2) ----------------------
#
# Environment of drill_iam_user and drill_iam_preflight:
#   DRILL_S3_ENDPOINT, DRILL_S3_ACCESS_KEY, DRILL_S3_SECRET_KEY
#              the store and its root credential, never a shared store
#   DRILL_MC   a MinIO client binary to run instead of DRILL_MC_IMAGE. It is
#              not checked against a pin; the preflight prints that it was set.

DRILL_LIB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
DRILL_MC_IMAGE=cgr.dev/chainguard/minio-client@sha256:6bca8665beeac562caf45207060372e49e24b60a94eded2107d78a10345852c3

# deploy/iam/maintain.json at tag v0.39.0, before the t/*/l/cidx/* grants.
DRILL_IAM_OLD_MAINTAIN="$DRILL_LIB_DIR/fixtures/iam-v0.39.0/maintain.json"
DRILL_IAM_OLD_SHA256=7d147d8682a8e00e2d9532f9de618c7b1816c9e9807d9dd8157c3a74fc91a91c

# "<store user> <role file>" of the preflight.
DRILL_IAM_USERS="old-maintain $DRILL_IAM_OLD_MAINTAIN
new-maintain $DRILL_LIB_DIR/../../deploy/iam/maintain.json
query $DRILL_LIB_DIR/../../deploy/iam/query.json
gateway $DRILL_LIB_DIR/../../deploy/iam/gateway.json
admin $DRILL_LIB_DIR/../../deploy/iam/admin.json"

# Every removal drill_iam.py may make, as "<store user>:<Sid>:<key or kms>".
DRILL_IAM_REMOVALS="
old-maintain:MaintainProvCreate:s3:if-none-match
old-maintain:MaintainProvCas:s3:if-match
old-maintain:MaintainEncCreate:s3:if-none-match
old-maintain:MaintainEncCas:s3:if-match
old-maintain:MaintainTenantKms:kms
new-maintain:MaintainProvCreate:s3:if-none-match
new-maintain:MaintainProvCas:s3:if-match
new-maintain:MaintainEncCreate:s3:if-none-match
new-maintain:MaintainEncCas:s3:if-match
new-maintain:MaintainTenantKms:kms
query:QueryManifestCreate:s3:if-none-match
query:QueryEncCreate:s3:if-none-match
query:QueryEncCas:s3:if-match
query:QueryTenantKms:kms
gateway:GatewayProvCreate:s3:if-none-match
gateway:GatewayIpcryptMarkerCreate:s3:if-none-match
gateway:GatewayEncCreate:s3:if-none-match
gateway:GatewayEncCas:s3:if-match
gateway:GatewayTenantKms:kms
admin:AdminProvCreate:s3:if-none-match
admin:AdminProvCas:s3:if-match
admin:AdminTenantKms:kms"

# The tenant hash the preflight writes under.
DRILL_IAM_T=t/5558aaaa5558bbbb5558cccc5558dddd

# The calls: "<row> <store user> <call> <key or prefix> <want>", "-" being the
# whole bucket. Every list covers a key the root user wrote. The DELETE and the
# root read after it come last, since a store that allows the DELETE would
# spoil the reads.
DRILL_IAM_CALLS="
01-old-maintain-list-cidx old-maintain list $DRILL_IAM_T/l/cidx/ denied
02-old-maintain-list-l0 old-maintain list $DRILL_IAM_T/l/l0/ allowed
03-new-maintain-list-cidx new-maintain list $DRILL_IAM_T/l/cidx/ allowed
04-old-maintain-get-cidx old-maintain get $DRILL_IAM_T/l/cidx/one.cidx denied
05-new-maintain-get-cidx new-maintain get $DRILL_IAM_T/l/cidx/one.cidx allowed
06-query-put-cidx query put $DRILL_IAM_T/l/cidx/by-query.cidx denied
07-query-list-cidx query list $DRILL_IAM_T/l/cidx/ allowed
08-new-maintain-put-cidx new-maintain put $DRILL_IAM_T/l/cidx/by-new.cidx allowed
09-old-maintain-put-cidx old-maintain put $DRILL_IAM_T/l/cidx/by-old.cidx denied
10-old-maintain-list-bucket old-maintain list - denied
11-gateway-put-l0 gateway put $DRILL_IAM_T/l/l0/by-gateway allowed
12-gateway-put-cidx gateway put $DRILL_IAM_T/l/cidx/by-gateway.cidx denied
13-admin-list-cidx admin list $DRILL_IAM_T/l/cidx/ allowed
14-admin-put-l0 admin put $DRILL_IAM_T/l/l0/by-admin denied
15-old-maintain-delete-cidx old-maintain delete $DRILL_IAM_T/l/cidx/one.cidx denied
16-root-get-cidx-after-delete root get $DRILL_IAM_T/l/cidx/one.cidx allowed"

# The admin client with arguments $2.., against the alias "drill". File $1 is
# readable to it under the same path.
drill_iam_mc() {
  local file=$1 scheme=${DRILL_S3_ENDPOINT%%://*} host=${DRILL_S3_ENDPOINT#*://}
  shift
  local -x MC_HOST_drill="$scheme://$DRILL_S3_ACCESS_KEY:$DRILL_S3_SECRET_KEY@${host%/}"
  if [ -n "${DRILL_MC:-}" ]; then
    "$DRILL_MC" "$@"
  else
    docker run --rm --network host -e MC_HOST_drill -v "$file:$file:ro" --entrypoint mc "$DRILL_MC_IMAGE" "$@"
  fi
}

# Adapts role file $3 for bucket $4 into $1/$2.policy.json, and what was
# removed into $1/$2.removed. $2 is the store user it is for.
drill_iam_adapt() {
  python3 "$DRILL_LIB_DIR/drill_iam.py" adapt "$3" "$4" "$1/$2.policy.json" > "$1/$2.removed"
}

# Creates store user $2 with a random secret, kept in $1/$2.secret, and
# attaches role file $3 adapted for bucket $4. $1 is an absolute directory.
# The client's output goes to $1/$2.admin.log.
drill_iam_user() {
  local dir=$1 user=$2 log=$1/$2.admin.log policy=$1/$2.policy.json
  drill_iam_adapt "$dir" "$user" "$3" "$4" || return 1
  # The client may run as another user in its image.
  chmod 644 "$policy" || return 1
  (umask 077 && openssl rand -hex 16 > "$dir/$user.secret") || return 1
  {
    drill_iam_mc "$policy" admin user add drill "$user" "$(cat "$dir/$user.secret")" \
      && drill_iam_mc "$policy" admin policy create drill "$user" "$policy" \
      && drill_iam_mc "$policy" admin policy attach drill "$user" --user "$user"
  } > "$log" 2>&1
}

# drill_s3.py with arguments $3.. as store user $2 of directory $1, or as the
# root user.
drill_iam_s3() {
  local dir=$1 user=$2 key=$DRILL_S3_ACCESS_KEY secret=$DRILL_S3_SECRET_KEY
  shift 2
  if [ "$user" != root ]; then
    key=$user
    secret=$(cat "$dir/$user.secret") || return 1
  fi
  S3_ENDPOINT=$DRILL_S3_ENDPOINT AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=$key AWS_SECRET_ACCESS_KEY=$secret \
    python3 "$DRILL_LIB_DIR/drill_s3.py" "$@"
}

# Creates the empty bucket $2 and the two objects the calls read.
drill_iam_seed() {
  local dir=$1 bucket=$2 key got
  drill_iam_s3 "$dir" root mb "$bucket" || return 1
  got=$(drill_iam_s3 "$dir" root probe list "$bucket" "") || return 1
  [ "$got" = empty ] || { echo "bucket $bucket is not empty ($got): name a fresh one"; return 1; }
  for key in "$DRILL_IAM_T/l/cidx/one.cidx" "$DRILL_IAM_T/l/l0/seg1"; do
    got=$(drill_iam_s3 "$dir" root probe put "$bucket" "$key") || return 1
    [ "$got" = allowed ] || { echo "the root user could not write $key: $got"; return 1; }
  done
}

# Issues every call of DRILL_IAM_CALLS on bucket $2 and prints
# "<row> <outcome>", the outcome being what drill_s3.py probe printed.
drill_iam_calls() {
  local dir=$1 bucket=$2 name user call key want got
  while read -r name user call key want; do
    [ -n "$name" ] || continue
    [ "$key" != - ] || key=""
    got=$(drill_iam_s3 "$dir" "$user" probe "$call" "$bucket" "$key") || got="error the probe did not run"
    echo "$name $got"
  done <<< "$DRILL_IAM_CALLS"
}

# Verdict rows, "call-<row>", for the results of drill_iam_calls on stdin:
# passes when the outcome is the one DRILL_IAM_CALLS wants.
drill_iam_judge() {
  local name got line code
  while read -r name got; do
    line=$(awk -v r="$name" '$1 == r' <<< "$DRILL_IAM_CALLS")
    code=0
    [ "$got" = "${line##* }" ] || code=1
    row "$code" "call-$name" "got=${got// /_} want=${line##* } ($(cut -d' ' -f2-4 <<< "$line"))"
  done
}

# Verdict rows, "removed-<user>:<Sid>:<key or kms>", for every line of the
# $1/<user>.removed files: passes when DRILL_IAM_REMOVALS lists it.
drill_iam_removed_rows() {
  local dir=$1 user file sid what detail code
  while read -r user file; do
    while IFS=$'\t' read -r sid what detail; do
      code=0
      grep -qxF -- "$user:$sid:$detail" <<< "$DRILL_IAM_REMOVALS" || code=1
      row "$code" "removed-$user:$sid:$detail" "$what of ${file##*/}"
    done < "$dir/$user.removed"
  done <<< "$DRILL_IAM_USERS"
}

# drill_rows_pass over verdict file $1 and the row names $2.., and in addition
# no row that is not among them.
drill_iam_rows_exact() {
  local file=$1 rc=0 name
  shift
  drill_rows_pass "$file" "$@" || rc=1
  while read -r name; do
    echo "row $name is not an expected row"
    rc=1
  done < <(awk '$1 == "verdict" { print $2 }' "$file" | grep -vxF -f <(printf '%s\n' "$@"))
  return "$rc"
}

# Proves that the store enforces the role files, before a drill starts a
# server on it: creates the users of DRILL_IAM_USERS and bucket $2 on a fresh
# store, issues DRILL_IAM_CALLS, and leaves the rows in $1/verdict. $1 is a
# directory that does not exist yet. It writes to the bucket, so a drill names
# another one for its own objects. Returns 1 when a file is not the pinned one,
# a policy does not load, or a row is missing, repeated, unexpected or failed.
drill_iam_preflight() {
  local dir=$1 bucket=$2 line user file name rest code rc=0 removed=() loaded=() calls=()
  : "${DRILL_S3_ENDPOINT:?set it to the store}" "${DRILL_S3_ACCESS_KEY:?}" "${DRILL_S3_SECRET_KEY:?}"
  line=$(drill_check_pin "$DRILL_IAM_OLD_MAINTAIN" "$DRILL_IAM_OLD_SHA256") \
    || { say "refused: v0.39.0 maintain role: $line"; return 1; }
  mkdir -p "$(dirname "$dir")" && mkdir "$dir" && dir=$(cd "$dir" && pwd) \
    || { say "refused: $dir is not a new directory"; return 1; }
  say "v0.39.0 maintain role: $line"
  if [ -n "${DRILL_MC:-}" ]; then say "admin client: UNPINNED $DRILL_MC"; else say "admin client: $DRILL_MC_IMAGE"; fi
  while read -r user file; do
    drill_iam_adapt "$dir" "$user" "$file" "$bucket" || return 1
    loaded+=("loaded-$user")
  done <<< "$DRILL_IAM_USERS"
  while read -r name; do
    [ -z "$name" ] || removed+=("removed-$name")
  done <<< "$DRILL_IAM_REMOVALS"
  while read -r name rest; do
    [ -z "$name" ] || calls+=("call-$name")
  done <<< "$DRILL_IAM_CALLS"

  drill_iam_removed_rows "$dir" | tee "$dir/verdict"
  drill_iam_rows_exact "$dir/verdict" "${removed[@]}" \
    || { say "PREFLIGHT FAIL: the removals are not the expected ones"; return 1; }

  # The client reads stdin, which here is the list of users.
  while read -r user file; do
    code=0
    drill_iam_user "$dir" "$user" "$file" "$bucket" < /dev/null || code=1
    row "$code" "loaded-$user" "${file##*/}: $(tail -n 1 "$dir/$user.admin.log" 2> /dev/null)"
  done <<< "$DRILL_IAM_USERS" | tee -a "$dir/verdict"
  drill_iam_rows_exact "$dir/verdict" "${removed[@]}" "${loaded[@]}" \
    || { say "PREFLIGHT FAIL: a policy did not load (see $dir/*.admin.log)"; return 1; }

  drill_iam_seed "$dir" "$bucket" || { say "PREFLIGHT FAIL: could not prepare bucket $bucket"; return 1; }
  drill_iam_calls "$dir" "$bucket" > "$dir/calls"
  drill_iam_judge < "$dir/calls" | tee -a "$dir/verdict"
  drill_iam_rows_exact "$dir/verdict" "${removed[@]}" "${loaded[@]}" "${calls[@]}" || rc=1
  if [ "$rc" -eq 0 ]; then say "PREFLIGHT PASS"; else say "PREFLIGHT FAIL"; fi
  return "$rc"
}
