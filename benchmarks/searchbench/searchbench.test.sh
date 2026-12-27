#!/usr/bin/env bash
# Cases for the searchbench Ravel adapter (benchmarks/searchbench/ravel) and
# check-hits. Bash, python3, jq and curl; no network beyond a loopback stub,
# no cargo, no Ravel binary.
#
#   bash benchmarks/searchbench/searchbench.test.sh
#
# The conditions handed to eval are single-quoted on purpose: eval expands them
# once, inside check, with their nested quotes intact.
# shellcheck disable=SC2016
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# SB_TEST_ADAPTER_DIR points the cases at another copy of the adapter, to show
# a case failing against a broken one.
ADAPTER="${SB_TEST_ADAPTER_DIR:-$HERE/ravel}"
QUERIES="$ADAPTER/queries.sql"
TMP="$(mktemp -d)"
# SB_TEST_COMPARE_ALL does the same for kit/compare-all.
COMPARE_ALL="${SB_TEST_COMPARE_ALL:-$HERE/kit/compare-all}"
STUB_PID=""
cleanup() {
  [ -z "$STUB_PID" ] || kill "$STUB_PID" 2>/dev/null
  rm -rf "$TMP"
}
trap cleanup EXIT

PASS=0
FAIL=0
ok() { PASS=$((PASS + 1)); printf 'ok   %s\n' "$1"; }
bad() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; [ -z "${2:-}" ] || printf '     %s\n' "$2"; }
# check NAME COND...: COND is a command; its exit status decides.
check() {
  local name="$1"
  shift
  if "$@"; then ok "$name"; else bad "$name" "$*"; fi
}
eq() { [ "$1" = "$2" ] || { printf '     want [%s] got [%s]\n' "$2" "$1"; return 1; }; }

for tool in python3 jq curl; do
  command -v "$tool" >/dev/null 2>&1 || { echo "searchbench.test.sh needs $tool" >&2; exit 1; }
done

# --- queries.sql -------------------------------------------------------------

# tag task, one per tag line, in file order.
grep -E '^-- Q[0-9]+ task=' "$QUERIES" | sed -E 's/^-- (Q[0-9]+) task=([a-z_]+).*/\1 \2/' >"$TMP/tags.txt"
check "queries.sql: 92 tags Q01-Q92 in order with upstream's tasks" \
  diff -u "$HERE/testdata/upstream-tags.txt" "$TMP/tags.txt"

# tag<TAB>statement: the line right after each tag line.
awk '/^-- Q[0-9]+ task=/ { tag = $2; getline s; print tag "\t" s }' "$QUERIES" >"$TMP/pairs.tsv"
check "queries.sql: every tag line is followed by a statement" \
  eq "$(awk -F'\t' '$2 == "" || $2 ~ /^--/' "$TMP/pairs.tsv" | wc -l | tr -d ' ')" 0
check "queries.sql: statement lines are exactly the 92 after the tags" \
  eq "$(grep -cvE '^(--|$)' "$QUERIES")" 92

awk -F'\t' '$2 ~ /^UNSUPPORTED:/ { print $1 }' "$TMP/pairs.tsv" | paste -sd' ' - >"$TMP/unsupported.txt"
want_unsupported="Q13 Q22 Q23 Q24 Q33 Q34 Q35 Q36 Q37 Q38 Q39 Q40 Q41 Q42 Q43 Q44 Q45 Q46 Q47 Q48 Q49 Q50 Q51 Q52 Q53 Q59"
check "queries.sql: exactly the 26 statements Q13, Q22-Q24, Q33-Q53 and Q59 are UNSUPPORTED" \
  eq "$(cat "$TMP/unsupported.txt")" "$want_unsupported"

awk -F'\t' '$2 !~ /^UNSUPPORTED:/ { print $2 }' "$TMP/pairs.tsv" >"$TMP/supported.sql"
check "queries.sql: 66 supported statements" eq "$(wc -l <"$TMP/supported.sql" | tr -d ' ')" 66
for pat in '\\b' '\\w' 'hasToken' 'hasAllTokens' 'hasAnyTokens' 'matchPhrase' 'toStartOfMinute' \
  "\\[[[:space:]]*'" 'otel_logs' 'count\(\)'; do
  check "queries.sql: no supported statement contains /$pat/" \
    eq "$(grep -cE "$pat" "$TMP/supported.sql")" 0
done
check "queries.sql: no supported statement names a corpus column by its upstream name" \
  eq "$(grep -cE '\b(Timestamp|TimestampTime|TraceId|SpanId|TraceFlags|ServiceName|ScopeName|ScopeVersion|SeverityText|SeverityNumber|Body|ResourceAttributes|ScopeAttributes|LogAttributes|ResourceSchemaUrl|ScopeSchemaUrl)\b' "$TMP/supported.sql")" 0
check "queries.sql: the statements that share a translation are Q16/Q21, Q18/Q20/Q25 and Q87/Q92" \
  eq "$(awk -F'\t' '$2 !~ /^UNSUPPORTED:/ { s = $2; sub(/^\/\* Q[0-9]+ \*\/ /, "", s); print s "\t" $1 }' "$TMP/pairs.tsv" \
    | sort | awk -F'\t' '{ g[$1] = g[$1] (g[$1] == "" ? "" : "/") $2; n[$1]++ }
        END { for (k in n) if (n[k] > 1) print g[k] }' | sort | paste -sd' ' -)" "Q16/Q21 Q18/Q20/Q25 Q87/Q92"
check "queries.sql: each supported statement opens with its own /* QNN */ tag" \
  eq "$(awk -F'\t' '$2 !~ /^UNSUPPORTED:/ && index($2, "/* " $1 " */ SELECT ") != 1' "$TMP/pairs.tsv" | wc -l | tr -d ' ')" 0
check "queries.sql: every regexp_like passes the 'i' flag" \
  eq "$(grep -o "regexp_like(" "$TMP/supported.sql" | wc -l | tr -d ' ')" \
  "$(grep -o "', 'i')" "$TMP/supported.sql" | wc -l | tr -d ' ')"
check "queries.sql: regexp_like in exactly Q16-Q21, Q25-Q27, Q58, Q74, Q82, Q87 and Q92" \
  eq "$(awk -F'\t' '$2 ~ /regexp_like/ { print $1 }' "$TMP/pairs.tsv" | paste -sd' ' -)" \
  "Q16 Q17 Q18 Q19 Q20 Q21 Q25 Q26 Q27 Q58 Q74 Q82 Q87 Q92"

# --- otel_logs.mapping.toml ---------------------------------------------------

# One line per attribute entry: KIND KEY COLUMN MAP_KEY TYPE, "-" for no map_key.
mapping_entries() {
  python3 -I -c '
import sys, tomllib
logs = tomllib.load(open(sys.argv[1], "rb"))["logs"]
for kind in ("resource_attribute", "attribute"):
    for e in logs.get(kind, []):
        print(kind, e["key"], e["column"], e.get("map_key", "-"), e["type"])
' "$1"
}
check "otel_logs.mapping.toml: resource attributes are service.name from ServiceName and k8s.pod.name from ResourceAttributes by map_key; scope.name is a record attribute" \
  eq "$(mapping_entries "$ADAPTER/otel_logs.mapping.toml" | paste -sd'|' -)" \
  "resource_attribute service.name ServiceName - str|resource_attribute k8s.pod.name ResourceAttributes k8s.pod.name str|attribute scope.name ScopeName - str"

# The load's step 6 waits for a statement naming the declared columns; one it
# leaves out could still be unresolved when the load reports success.
probe_names_every_mapped_key() {
  local probe key missing=""
  probe="$(grep -F 'FROM logs LIMIT 1' "$ADAPTER/load")" || return 1
  [ "$(printf '%s\n' "$probe" | wc -l)" -eq 1 ] || { echo "     want one probe line"; return 1; }
  while read -r _ key _; do
    case "$probe" in *"\"$key\""*) ;; *) missing="$missing $key" ;; esac
  done < <(mapping_entries "$ADAPTER/otel_logs.mapping.toml")
  [ -z "$missing" ] || { echo "     probe does not name:$missing"; return 1; }
}
check "load: the step 6 declaration probe names every attribute the mapping declares" \
  probe_names_every_mapped_key

# logical_lines FILE: each shell command of FILE on one line, backslash
# continuations joined, prefixed with the line number the command starts on.
logical_lines() {
  awk '
    { line = $0; if (buf == "") start = NR }
    /\\$/ { sub(/\\$/, "", line); buf = buf line " "; next }
    { print start ": " buf line; buf = "" }
  ' "$1"
}
# The flush writes KEY_IDX only from the declaration in force when it runs, so
# the declaration with its key index has to come before the first load.
declares_key_index_before_load() {
  local lines decl load fold after
  lines="$(logical_lines "$ADAPTER/load")"
  decl="$(printf '%s\n' "$lines" | grep -E '^[0-9]+: *sb_cli typed-attr-column set ')"
  [ "$(printf '%s\n' "$decl" | grep -c .)" -eq 1 ] \
    || { echo "     want exactly one typed-attr-column set command, got: $decl"; return 1; }
  case "$decl" in *'--from-mapping "$SB_MAPPING"'*) ;; *) echo "     no --from-mapping \"\$SB_MAPPING\": $decl"; return 1 ;; esac
  case "$decl" in *'--key-index service.name'*) ;; *) echo "     no --key-index service.name: $decl"; return 1 ;; esac
  case "$decl" in *'--readers-rolled-out'*) ;; *) echo "     no --readers-rolled-out: $decl"; return 1 ;; esac
  load="$(printf '%s\n' "$lines" | grep -E '^[0-9]+: *sb_cli load ' | head -n 1 | cut -d: -f1)"
  fold="$(printf '%s\n' "$lines" | grep -E '^[0-9]+: *sb_cli catalog fold ' | head -n 1 | cut -d: -f1)"
  [ -n "$load" ] || { echo "     no sb_cli load line"; return 1; }
  [ -n "$fold" ] || { echo "     no sb_cli catalog fold line"; return 1; }
  [ "${decl%%:*}" -lt "$load" ] \
    || { echo "     typed-attr-column set is on line ${decl%%:*}, the first ravel-cli load on line $load"; return 1; }
  after="$(awk -v f="$fold" 'NR > f && /typed-attr-column set/' "$ADAPTER/load")"
  [ -z "$after" ] || { echo "     typed-attr-column set after the fold (line $fold): $after"; return 1; }
}
check "load: typed-attr-column set --key-index service.name --readers-rolled-out runs before the first ravel-cli load, none after the fold" \
  declares_key_index_before_load

# --- query against a stub /api/v1/sql ---------------------------------------

STUB="$TMP/stub"
STATE="$TMP/state"
mkdir -p "$STUB" "$STATE"
python3 -I "$HERE/testdata/stub_sql_server.py" "$STUB" &
STUB_PID=$!
for _ in $(seq 1 100); do [ -s "$STUB/port" ] && break; sleep 0.05; done
[ -s "$STUB/port" ] || { echo "the stub server did not start" >&2; exit 1; }
export RAVEL_SB_STATE_DIR="$STATE" RAVEL_SB_HTTP_PORT
RAVEL_SB_HTTP_PORT="$(cat "$STUB/port")"
printf 'testtoken0123' >"$STATE/token"
printf '{"start": 1758585600, "end": 1796744503}\n' >"$STATE/window.json"

stmt() { awk -v t="-- $1 " 'index($0, t) == 1 { getline s; print s; exit }' "$QUERIES"; }
respond() { printf '%s' "$2" >"$STUB/response.json"; printf '%s' "$1" >"$STUB/status"; }
# run_query STATEMENT: stdout to $TMP/out, stderr to $TMP/err, exit code in RC.
run_query() {
  RC=0
  printf '%s\n' "$1" | "$ADAPTER/query" >"$TMP/out" 2>"$TMP/err" || RC=$?
}
last_err() { tail -n 1 "$TMP/err"; }
rows_tag() { grep -oE '^SEARCHBENCH_ROWS=[0-9]+$' "$TMP/err" | cut -d= -f2; }
last_stats() { tail -n 1 "$STATE/stats.jsonl"; }
requests() { find "$STUB" -name 'request-*.json' | wc -l | tr -d ' '; }

PHASES='"stats":{"phases":[{"phase":"resolve","s3GetRequests":2,"s3GetHttpRequests":2,"s3GetWireBytes":100,"s3ListRequests":1},{"phase":"plan","s3GetRequests":4,"s3GetHttpRequests":9,"s3GetWireBytes":70,"s3ListRequests":0,"tailSectionWireBytes":20,"tailSectionGetRequests":3,"wholeObjectWireBytes":40,"wholeObjectGetRequests":1,"bridgedWireBytes":10,"bridgedGetRequests":1},{"phase":"probe","s3GetRequests":0,"s3GetHttpRequests":0,"s3GetWireBytes":0,"s3ListRequests":0,"tailSectionWireBytes":15,"tailSectionGetRequests":2,"wholeObjectWireBytes":25,"wholeObjectGetRequests":1,"otherWireBytes":5,"otherGetRequests":1},{"phase":"keyIndex","s3GetRequests":1,"s3GetHttpRequests":1,"s3GetWireBytes":30,"s3ListRequests":0},{"phase":"scan","s3GetRequests":3,"s3GetHttpRequests":7,"s3GetWireBytes":50,"s3ListRequests":0}],"signals":[{"table":"logs","segments":9,"segmentsPruned":4,"phases":[]}]}'

q01="$(stmt Q01)"
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},'"$PHASES"'}'
run_query "$q01"
check "query count: exits 0" eq "$RC" 0
check "query count: prints the count on stdout" eq "$(cat "$TMP/out")" 42
check "query count: SEARCHBENCH_ROWS is the count, not the one row" eq "$(rows_tag)" 42
check "query count: the last stderr line is the elapsed seconds" \
  grep -qE '^[0-9]+(\.[0-9]+)?$' <(last_err)
n="$(requests)"
check "query count: sends the statement" eq "$(jq -r .query "$STUB/request-$n.json")" "$q01"
check "query count: sends start from window.json" eq "$(jq -c .start "$STUB/request-$n.json")" 1758585600
check "query count: sends end from window.json" eq "$(jq -c .end "$STUB/request-$n.json")" 1796744503
check "query count: sends the state directory's bearer token" eq "$(cat "$STUB/auth-$n.txt")" "Bearer testtoken0123"
check "query count: appends one stats line" eq "$(wc -l <"$STATE/stats.jsonl" | tr -d ' ')" 1
check "query count: stats line carries tag, task, hits and rows" \
  eq "$(last_stats | jq -c '[.tag, .task, .hits, .rows, .ok, .http_status, .call]')" '["Q01","count",42,1,true,200,1]'
check "query count: stats line sums the phases and segmentsPruned" \
  eq "$(last_stats | jq -c '[.s3GetRequests, .s3GetWireBytes, .s3ListRequests, .segmentsPruned]')" '[10,250,1,4]'
# ADR-5171 decision 5. Catches: s3GetRequests' sum (10) written under the
# HTTP key, or one phase's figure (the plan's 9) taken for the statement's.
# The phases carry 2, 9, 0, 1 and 7.
check "query count: stats line sums s3GetHttpRequests over the phases" \
  eq "$(last_stats | jq -c '.s3GetHttpRequests')" '19'
check "query count: stats line keeps the resolve phase's bytes apart" \
  eq "$(last_stats | jq -c '.resolveS3GetWireBytes')" '100'
# Catches: the plan phase's whole s3GetWireBytes (70) or its whole-object
# bytes (40) taken as its tail-section bytes.
check "query count: stats line carries the plan phase's tail-section bytes" \
  eq "$(last_stats | jq -c '.planTailSectionWireBytes')" '20'
# Catches: the plan phase's tail-section bytes (20), or the probe phase's
# whole-object (25) or other (5) bytes, taken as the probe's tail-section bytes.
check "query count: stats line carries the probe phase's tail-section bytes" \
  eq "$(last_stats | jq -c '.probeTailSectionWireBytes')" '15'
# Catches: the keyIndex phase's bytes left off the stats line, or another
# phase's (the scan's 50, the plan's 70) taken as the keyIndex phase's.
check "query count: stats line carries the keyIndex phase's wire bytes" \
  eq "$(last_stats | jq -c '.keyIndexS3GetWireBytes')" '30'
# Issue #5405: the GET requests of each phase. Catches: the statement's sum
# (10) under a phase's key, another phase's count, and no key for the probe
# entry's 0, which the response does carry.
PHASE_GETS='[.resolveS3GetRequests, .planS3GetRequests, .probeS3GetRequests, .keyIndexS3GetRequests, .scanS3GetRequests]'
SPLIT_GETS='[.planTailSectionGetRequests, .planWholeObjectGetRequests, .probeTailSectionGetRequests]'
check "query count: stats line carries each phase's GET requests" \
  eq "$(last_stats | jq -c "$PHASE_GETS")" '[2,4,0,1,3]'
check "query count: stats line carries the plan's and the probe's GET request split" \
  eq "$(last_stats | jq -c "$SPLIT_GETS")" '[3,1,2]'
check "query count: the per-phase GET requests sum to s3GetRequests" \
  eq "$(last_stats | jq -c "[($PHASE_GETS | add), .s3GetRequests]")" '[10,10]'
check "query count: a response with no fetch phase writes no fetchS3GetRequests" \
  eq "$(last_stats | jq -c 'has("fetchS3GetRequests")')" false
check "query count: stats elapsed equals the timing line" \
  eq "$(awk -v a="$(last_stats | jq -r .elapsed)" -v b="$(last_err)" 'BEGIN { print ((a + 0 == b + 0) ? "same" : a " vs " b) }')" same

respond 200 '{"status":"success","data":{"columns":[{"name":"severity_num","type":"Int64"},{"name":"cnt","type":"Int64"}],"rows":[[9,10],[17,5]]},'"$PHASES"'}'
run_query "$(stmt Q54)"
check "query group_by: exits 0" eq "$RC" 0
check "query group_by: SEARCHBENCH_ROWS sums the cnt column only (15, not 2 rows or 41)" eq "$(rows_tag)" 15
check "query group_by: prints one tab-separated line per group" eq "$(cat "$TMP/out")" "$(printf '9\t10\n17\t5')"
check "query group_by: stats line" eq "$(last_stats | jq -c '[.tag, .task, .hits, .rows, .call]')" '["Q54","group_by",15,2,2]'

respond 200 '{"status":"success","data":{"columns":[{"name":"ts","type":"Timestamp"},{"name":"body","type":"Utf8"}],"rows":[[3,"c\tx"],[2,null],[1,"a"]]},'"$PHASES"'}'
run_query "$(stmt Q68)"
check "query recent: SEARCHBENCH_ROWS is the rows returned" eq "$(rows_tag)" 3
check "query recent: escapes a tab and prints NULL for a null" \
  eq "$(cat "$TMP/out")" "$(printf '3\tc\\tx\n2\tNULL\n1\ta')"

respond 200 '{"status":"success","data":{"columns":[{"name":"count(DISTINCT a.trace_id)","type":"Int64"}],"rows":[[7]]},'"$PHASES"'}'
run_query "$(stmt Q92)"
check "query join: SEARCHBENCH_ROWS is the count" eq "$(rows_tag)" 7
check "query join: the /* Q92 */ comment labels the stats line, not Q87's same text" \
  eq "$(last_stats | jq -r .tag)" Q92

# Catches: a missing plan split written as null, which the judge refuses.
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"plan","s3GetRequests":1,"s3GetWireBytes":5}]}}'
run_query "$q01"
check "query count: a plan phase with no tail-section split writes 0 tail-section bytes" \
  eq "$(last_stats | jq -c '.planTailSectionWireBytes')" '0'
check "query count: a response with no probe phase writes 0 probe tail-section bytes" \
  eq "$(last_stats | jq -c '.probeTailSectionWireBytes')" '0'
check "query count: a response with no keyIndex phase writes 0 keyIndex bytes" \
  eq "$(last_stats | jq -c '.keyIndexS3GetWireBytes')" '0'
# ADR-5171 decision 5. Catches: a server that does not report HTTP GET
# requests recorded as a statement that sent none. The response above carries
# s3GetRequests 1 and no s3GetHttpRequests.
check "query count: a response with no s3GetHttpRequests writes no such key, not 0" \
  eq "$(last_stats | jq -c '[has("s3GetHttpRequests"), .s3GetRequests]')" '[false,1]'

# Catches: a partial sum (5) over the phases that carry the figure.
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"plan","s3GetRequests":1,"s3GetHttpRequests":5,"s3GetWireBytes":5},{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}]}}'
run_query "$q01"
check "query count: s3GetHttpRequests on some phases only writes no such key, not their sum" \
  eq "$(last_stats | jq -c '[has("s3GetHttpRequests"), .s3GetRequests]')" '[false,3]'

# Catches: an adapter that tests each phase for the key's presence and not for
# a number, which sums 5 and null to 5.
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"plan","s3GetRequests":1,"s3GetHttpRequests":5,"s3GetWireBytes":5},{"phase":"scan","s3GetRequests":2,"s3GetHttpRequests":null,"s3GetWireBytes":9}]}}'
run_query "$q01"
check "query count: a phase whose s3GetHttpRequests is null writes no such key" \
  eq "$(last_stats | jq -c '[has("s3GetHttpRequests"), .s3GetRequests]')" '[false,3]'

# ADR-5173 decision 6: the threshold route's counters and byte figures. Every
# value below differs from every other, so a key holding its neighbour's
# figure fails. Catches: the statement's summed s3GetWireBytes (700) or the
# plan entry's (70) written as the scan entry's (530); the plan entry's
# tail-section bytes (20) written as its whole-object bytes (43).
TOPK_STATS='"stats":{"phases":[{"phase":"resolve","s3GetRequests":2,"s3GetHttpRequests":2,"s3GetWireBytes":100,"s3ListRequests":1},{"phase":"plan","s3GetRequests":4,"s3GetHttpRequests":9,"s3GetWireBytes":70,"s3ListRequests":0,"tailSectionWireBytes":20,"wholeObjectWireBytes":43},{"phase":"scan","s3GetRequests":3,"s3GetHttpRequests":7,"s3GetWireBytes":530,"s3ListRequests":0,"thresholdUnitWireBytes":310,"thresholdUnitGetRequests":11,"unplannedWireBytes":170,"unplannedGetRequests":5}],"pruning":{"blocksSkippedByThreshold":13,"segmentsSkippedByThreshold":2,"blocksSkippedBeforeFetch":59,"thresholdUnitsFetched":61,"thresholdUnitsDecoded":47,"unplannedSegmentsOpened":89}}'
TOPK_KEYS='[.segmentsSkippedByThreshold, .blocksSkippedByThreshold, .blocksSkippedBeforeFetch, .thresholdUnitsFetched, .thresholdUnitsDecoded, .unplannedSegmentsOpened, .scanS3GetWireBytes, .thresholdUnitWireBytes, .thresholdUnitGetRequests, .unplannedWireBytes, .unplannedGetRequests, .planWholeObjectWireBytes]'
TOPK_HAS='[has("segmentsSkippedByThreshold"), has("blocksSkippedByThreshold"), has("blocksSkippedBeforeFetch"), has("thresholdUnitsFetched"), has("thresholdUnitsDecoded"), has("unplannedSegmentsOpened"), has("scanS3GetWireBytes"), has("thresholdUnitWireBytes"), has("thresholdUnitGetRequests"), has("unplannedWireBytes"), has("unplannedGetRequests"), has("planWholeObjectWireBytes")]'
respond 200 '{"status":"success","data":{"columns":[{"name":"ts","type":"Timestamp"},{"name":"body","type":"Utf8"}],"rows":[[3,"c"],[2,"b"]]},'"$TOPK_STATS"'}'
run_query "$(stmt Q70)"
check "query recent: stats line carries the threshold counters, the scan entry's bytes and split, and the plan's whole-object bytes" \
  eq "$(last_stats | jq -c "$TOPK_KEYS")" '[2,13,59,61,47,89,530,310,11,170,5,43]'
check "query recent: the statement's summed wire bytes stay beside the scan entry's" \
  eq "$(last_stats | jq -c '[.s3GetWireBytes, .scanS3GetWireBytes]')" '[700,530]'

# Catches: 0 written for a figure the response does not carry, which reads as
# a statement that skipped no unit, fetched none and opened no object. The
# response has a scan entry and a plan entry and nothing else of the twelve.
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"plan","s3GetRequests":1,"s3GetWireBytes":5},{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}]}}'
run_query "$q01"
check "query count: a response with no threshold figure writes the scan entry's bytes and none of the other keys, not 0" \
  eq "$(last_stats | jq -c "[$TOPK_HAS, .scanS3GetWireBytes]")" '[[false,false,false,false,false,false,true,false,false,false,false,false],9]'
# Catches: a key written for a figure that is present and not a number, and a
# scan-entry figure read from the phases when the response has no scan entry.
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"plan","s3GetRequests":1,"s3GetWireBytes":5,"wholeObjectWireBytes":null}],"pruning":{"thresholdUnitsFetched":null,"thresholdUnitsDecoded":7,"blocksSkippedBeforeFetch":"3"}}}'
run_query "$q01"
check "query count: a null or string figure and a missing scan entry write no key; the one numeric counter is written" \
  eq "$(last_stats | jq -c "[$TOPK_HAS, .thresholdUnitsDecoded]")" '[[false,false,false,false,true,false,false,false,false,false,false,false],7]'

# Issue #5405, with the six phases the server renders and no two figures
# equal. Catches: a key that reads a neighbour's figure, which the counts
# above can hide where two of them are equal, and a dropped fetch phase.
SIX_PHASES='{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"resolve","s3GetRequests":2,"s3GetWireBytes":1},{"phase":"plan","s3GetRequests":31,"s3GetWireBytes":1,"tailSectionGetRequests":17,"wholeObjectGetRequests":11,"bridgedGetRequests":3},{"phase":"probe","s3GetRequests":5,"s3GetWireBytes":1,"tailSectionGetRequests":19,"wholeObjectGetRequests":23,"otherGetRequests":29},{"phase":"scan","s3GetRequests":83,"s3GetWireBytes":1},{"phase":"keyIndex","s3GetRequests":7,"s3GetWireBytes":1},{"phase":"fetch","s3GetRequests":13,"s3GetWireBytes":1}]}}'
SIX_GETS='[.resolveS3GetRequests, .planS3GetRequests, .probeS3GetRequests, .keyIndexS3GetRequests, .scanS3GetRequests, .fetchS3GetRequests]'
SIX_HAS='[has("resolveS3GetRequests"), has("planS3GetRequests"), has("probeS3GetRequests"), has("keyIndexS3GetRequests"), has("scanS3GetRequests"), has("fetchS3GetRequests"), has("planTailSectionGetRequests"), has("planWholeObjectGetRequests"), has("probeTailSectionGetRequests")]'
respond 200 "$SIX_PHASES"
run_query "$q01"
check "query count: six phases, each key holds its own entry's GET requests" \
  eq "$(last_stats | jq -c "$SIX_GETS + $SPLIT_GETS")" '[2,31,5,7,83,13,17,11,19]'
check "query count: six phases, the per-phase GET requests sum to s3GetRequests" \
  eq "$(last_stats | jq -c "[($SIX_GETS | add), .s3GetRequests]")" '[141,141]'
# Catches: 0 or null written for a figure the entry lacks or carries as null
# or a string, which reads as a phase that sent no request. The entries stay,
# and the figures left in place keep their keys.
respond 200 "$(printf '%s' "$SIX_PHASES" | jq -c '.stats.phases |= map(
  if .phase == "plan" then del(.tailSectionGetRequests) | .wholeObjectGetRequests = null
  elif .phase == "probe" then .tailSectionGetRequests = "19"
  elif .phase == "keyIndex" or .phase == "fetch" then del(.s3GetRequests) else . end)')"
run_query "$q01"
check "query count: a phase entry without a GET request figure writes no key for it, not 0" \
  eq "$(last_stats | jq -c "[$SIX_HAS, .planS3GetRequests, .scanS3GetRequests]")" '[[true,true,true,false,true,false,false,false,false],31,83]'
# Catches: 0 written for each phase the response has no entry for.
respond 200 "$(printf '%s' "$SIX_PHASES" | jq -c '.stats.phases |= map(select(.phase == "scan"))')"
run_query "$q01"
check "query count: a response with a scan entry only writes scanS3GetRequests and no other phase's key" \
  eq "$(last_stats | jq -c "[$SIX_HAS, .scanS3GetRequests]")" '[[false,false,false,false,true,false,false,false,false],83]'
# Catches: every phase's figure missing, and any of the nine keys written.
respond 200 "$(printf '%s' "$SIX_PHASES" | jq -c '.stats.phases |= map({phase, s3GetWireBytes})')"
run_query "$q01"
check "query count: phase entries with no GET request figure at all write none of the nine keys" \
  eq "$(last_stats | jq -c "$SIX_HAS")" '[false,false,false,false,false,false,false,false,false]'

# ADR-5255 decision 11: S3's body-page figure is stats.pruning.blocksScanned.
# Catches: a copy that drops it, and one that writes 0 when it is absent (which
# would read as a fully covered count).
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}],"pruning":{"blocksScanned":17}}}'
run_query "$q01"
check "query count: stats line carries pruning.blocksScanned" \
  eq "$(last_stats | jq -c '.blocksScanned')" 17
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}],"pruning":{"blocksScanned":0}}}'
run_query "$q01"
check "query count: a blocksScanned of 0 is written as 0" \
  eq "$(last_stats | jq -c '.blocksScanned')" 0
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}]}}'
run_query "$q01"
check "query count: no pruning object writes no blocksScanned key" \
  eq "$(last_stats | jq -c 'has("blocksScanned")')" false

# Issue #5496: the plan route counters of a logs scan (stats.pruning, issue
# #5489). Catches: a copy that drops one, one that writes 0 for a counter the
# response lacks, and one that swaps two of them (every value is distinct).
ROUTE_KEYS='[.subBoundSegments, .subBoundNeeded, .subBoundPlansSkipped, .subBoundPlansKept, .scansWithFetch, .scansWithLimitHint, .thresholdRouteScans, .fastPathScans, .speculativeOpens, .speculativeOpenBytes, .speculativeWaits, .speculativeBudgetLifted]'
ROUTE_HAS='[has("subBoundSegments"), has("subBoundNeeded"), has("subBoundPlansSkipped"), has("subBoundPlansKept"), has("scansWithFetch"), has("scansWithLimitHint"), has("thresholdRouteScans"), has("fastPathScans"), has("speculativeOpens"), has("speculativeOpenBytes"), has("speculativeWaits"), has("speculativeBudgetLifted")]'
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}],"pruning":{"subBoundSegments":29,"subBoundNeeded":32,"subBoundPlansSkipped":0,"subBoundPlansKept":1,"scansWithFetch":3,"scansWithLimitHint":5,"thresholdRouteScans":7,"fastPathScans":11,"speculativeOpens":13,"speculativeOpenBytes":17,"speculativeWaits":19,"speculativeBudgetLifted":23}}}'
run_query "$q01"
check "query count: stats line carries the plan route counters" \
  eq "$(last_stats | jq -c "$ROUTE_KEYS")" '[29,32,0,1,3,5,7,11,13,17,19,23]'
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}],"pruning":{"subBoundSegments":29,"scansWithLimitHint":"5","fastPathScans":null,"speculativeWaits":"19"}}}'
run_query "$q01"
check "query count: only a route counter the response carries as a number gets a key" \
  eq "$(last_stats | jq -c "$ROUTE_HAS")" '[true,false,false,false,false,false,false,false,false,false,false,false]'
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}]}}'
run_query "$q01"
check "query count: no pruning object writes no route counter" \
  eq "$(last_stats | jq -c "$ROUTE_HAS")" '[false,false,false,false,false,false,false,false,false,false,false,false]'

# Issue #5466: the figures of the wanted-bytes rule, from stats.pruning and the
# scan entry. Catches: a copy that drops or swaps one (every value is distinct),
# one that copies the two decision counts as an object, and one that writes a
# key for a figure the server left null.
WANTED_KEYS='["wantedSegmentsRanged","wantedSegmentsWhole","probesDeclined","wantedFraction","measuredFirstByteMicros","measuredThroughputBytesPerSecond","wantedProbeWireBytes","wantedProbeGetRequests","wantedRangeWireBytes","wantedRangeGetRequests","wantedBridgedWireBytes"]'
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9,"wantedProbeWireBytes":13,"wantedProbeGetRequests":17,"wantedRangeWireBytes":19,"wantedRangeGetRequests":23,"wantedBridgedWireBytes":29}],"pruning":{"wantedBytesSegments":{"ranged":31,"whole":37},"probesDeclined":41,"wantedFraction":0.25,"measuredFirstByteMicros":43,"measuredThroughputBytesPerSecond":47}}}'
run_query "$q01"
check "query count: stats line carries the wanted-bytes figures" \
  eq "$(last_stats | jq -c --argjson k "$WANTED_KEYS" '. as $s | $k | map($s[.])')" '[31,37,41,0.25,43,47,13,17,19,23,29]'
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}],"pruning":{"wantedBytesSegments":{"ranged":0,"whole":"1"},"probesDeclined":0,"wantedFraction":null,"measuredFirstByteMicros":null,"measuredThroughputBytesPerSecond":null}}}'
run_query "$q01"
check "query count: only a wanted-bytes figure the response carries as a number gets a key" \
  eq "$(last_stats | jq -c --argjson k "$WANTED_KEYS" '. as $s | $k | map(select(. as $n | $s | has($n)))')" '["wantedSegmentsRanged","probesDeclined"]'
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}]}}'
run_query "$q01"
check "query count: no pruning object writes no wanted-bytes key" \
  eq "$(last_stats | jq -c --argjson k "$WANTED_KEYS" '. as $s | $k | map(select(. as $n | $s | has($n)))')" '[]'

# ADR-5255 decision 9: the count index's own figures. Catches: a copy that
# drops or renames a field, or keeps only some of them.
COUNT_INDEX='{"outputs":{"covered":3,"erasure_pending":1,"no_index":0},"coveredRows":41,"rowsTotalOutputs":2,"reads":{"probe":{"getRequests":5,"wireBytes":6007},"plan":{"getRequests":8,"wireBytes":909}},"verifyBlocksDecoded":10,"edgeBlocksDecoded":11,"voidedOutputs":0,"scanSegments":12}'
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"countIndex":'"$COUNT_INDEX"',"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}]}}'
run_query "$q01"
check "query count: stats line carries stats.countIndex verbatim beside the other fields" \
  eq "$(last_stats | jq -c '[.countIndex, .s3GetRequests]')" "[$COUNT_INDEX,2]"
# Catches: a copy that writes zeros, or null, when the server returned no
# countIndex: that reads as an index that was asked and covered nothing.
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},'"$PHASES"'}'
run_query "$q01"
check "query count: a response with no stats.countIndex writes no such key" \
  eq "$(last_stats | jq -c '[has("countIndex"), .s3GetRequests]')" '[false,10]'

# ADR-1195's aggregate partition amendment: the planned count and the rule
# outcome. Catches: a copy that drops or renames either field, or writes a
# key when the server sent none.
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},"stats":{"partitions":{"planned":64,"outcome":"aggregate"},"phases":[{"phase":"scan","s3GetRequests":2,"s3GetWireBytes":9}]}}'
run_query "$q01"
check "query count: stats line carries stats.partitions verbatim beside the other fields" \
  eq "$(last_stats | jq -c '[.partitions, .s3GetRequests]')" '[{"planned":64,"outcome":"aggregate"},2]'
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[42]]},'"$PHASES"'}'
run_query "$q01"
check "query count: a response with no stats.partitions writes no such key" \
  eq "$(last_stats | jq -c '[has("partitions"), .s3GetRequests]')" '[false,10]'

# The rows of every answered call, for kit/compare-rows. Catches: the count
# recorded and the rows dropped, a line keyed by another call than the stats
# line's, and cells rewritten the way stdout escapes them (a tab, a null).
rows_before="$(wc -l <"$STATE/rows.jsonl" | tr -d ' ')"
respond 200 '{"status":"success","data":{"columns":[{"name":"ts","type":"Timestamp"},{"name":"body","type":"Utf8"}],"rows":[[3,"c\tx"],[2,null],[1,"a"]]},'"$PHASES"'}'
run_query "$(stmt Q68)"
check "query recent: appends one rows line" \
  eq "$(($(wc -l <"$STATE/rows.jsonl") - rows_before))" 1
check "query recent: the rows line carries the tag, the columns and the cells as the response had them" \
  eq "$(tail -n 1 "$STATE/rows.jsonl" | jq -c '[.tag, .columns, .rows]')" '["Q68",["ts","body"],[[3,"c\tx"],[2,null],[1,"a"]]]'
check "query recent: the rows line and the stats line carry the same call counter" \
  eq "$(tail -n 1 "$STATE/rows.jsonl" | jq -c .call)" "$(last_stats | jq -c .call)"
check "query: one rows line per answered call so far" \
  eq "$(wc -l <"$STATE/rows.jsonl" | tr -d ' ')" "$(jq -c 'select(.ok)' "$STATE/stats.jsonl" | wc -l | tr -d ' ')"

rows_before="$(wc -l <"$STATE/rows.jsonl" | tr -d ' ')"
respond 400 '{"status":"error","errorType":"bad_data","error":"unknown column nosuch"}'
run_query "$q01"
check "query 4xx: appends no rows line" eq "$(wc -l <"$STATE/rows.jsonl" | tr -d ' ')" "$rows_before"
check "query 4xx: exits non-zero" test "$RC" -ne 0
check "query 4xx: stderr carries the server's message" grep -q 'unknown column nosuch' "$TMP/err"
check "query 4xx: prints no SEARCHBENCH_ROWS" eq "$(rows_tag)" ""
check "query 4xx: stats line marks the call failed" eq "$(last_stats | jq -c '[.ok, .http_status]')" '[false,400]'
check "query 4xx: stats line carries no s3GetHttpRequests" eq "$(last_stats | jq -c 'has("s3GetHttpRequests")')" 'false'

respond 503 '{"status":"error","errorType":"unavailable","error":"over capacity"}'
run_query "$q01"
check "query 5xx: exits non-zero with the message" \
  eval '[ "$RC" -ne 0 ] && grep -q "over capacity" "$TMP/err"'

respond 200 '{"status":"error","errorType":"execution","error":"boom at scan"}'
run_query "$q01"
check "query error body on 200: exits non-zero with the message" \
  eval '[ "$RC" -ne 0 ] && grep -q "boom at scan" "$TMP/err"'

before="$(requests)"
lines="$(wc -l <"$STATE/stats.jsonl")"
run_query "$(stmt Q13)"
check "query UNSUPPORTED: exits 0" eq "$RC" 0
check "query UNSUPPORTED: prints nothing on stdout" eq "$(cat "$TMP/out")" ""
check "query UNSUPPORTED: no numeric stderr line, so the driver records null" \
  eq "$(grep -cE '^[[:space:]]*[0-9]+(\.[0-9]+)?[[:space:]]*$' "$TMP/err")" 0
check "query UNSUPPORTED: sends no request and writes no stats line" \
  eq "$(requests) $(wc -l <"$STATE/stats.jsonl")" "$before $lines"

rm "$STATE/window.json"
respond 200 '{"status":"success","data":{"columns":[],"rows":[[1]]}}'
run_query "$q01"
check "query without window.json: exits non-zero before any request" \
  eval '[ "$RC" -ne 0 ] && [ "$(requests)" = "$before" ]'
printf '{"start": 1758585600, "end": 1796744503}\n' >"$STATE/window.json"

# --- check, stop, start ----------------------------------------------------

respond 200 '{"status":"success","data":{"columns":[{"name":"Int64(1)","type":"Int64"}],"rows":[[1]]}}'
check "check: exits 0 on a success answer to SELECT 1" "$ADAPTER/check"
check "check: sent SELECT 1" eq "$(jq -r .query "$STUB/request-$(requests).json")" "SELECT 1"
respond 500 '{"status":"error","error":"not ready"}'
check "check: exits non-zero on a 500" eval '! "$ADAPTER/check"'
check "stop: with no server is a success" "$ADAPTER/stop"
check "start: refuses static keys without RAVEL_SB_S3_ENDPOINT, and launches nothing" eval '
  ! RAVEL_SB_SERVER_BIN=/bin/true RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b \
    RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT= RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s \
    "$ADAPTER/start" 2>"$TMP/err" && grep -q "only read with RAVEL_SB_S3_ENDPOINT" "$TMP/err" \
    && [ ! -e "$STATE/server.pid" ]'
# A relative RAVEL_SB_SERVER_BIN is hashed as the binary that start launched,
# not resolved against the state directory start runs the server from.
mkdir -p "$TMP/srvbin"
printf '#!/bin/sh\nexec sleep 30\n' >"$TMP/srvbin/fake-server"
chmod +x "$TMP/srvbin/fake-server"
respond 200 '{"status":"success","data":{"columns":[{"name":"Int64(1)","type":"Int64"}],"rows":[[1]]}}'
RC=0
(cd "$TMP/srvbin" && RAVEL_SB_SERVER_BIN=./fake-server RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 \
  RAVEL_SB_BUCKET=b RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k \
  RAVEL_SB_S3_SECRET_KEY=s "$ADAPTER/start") >"$TMP/out" 2>"$TMP/err" || RC=$?
want_sha="$(python3 -I -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$TMP/srvbin/fake-server")"
check "start: a relative RAVEL_SB_SERVER_BIN starts" eq "$RC" 0
check "start: stamps the launched binary's sha256" grep -q "sha256=$want_sha " "$STATE/stamps.log"
"$ADAPTER/stop"
# ADR-5087 decision 2: a driver run's read cache holds tail sections only, which
# start sets when no cache mode is given. tail_cache_argv FILE passes when the
# argv in FILE (one argument per line) sets each cache flag once: --cache-admit
# tail, a positive --cache-max-bytes (the server refuses tail with a zero cache)
# and --decoded-cache-max-bytes 0, with no --disable-cache.
tail_cache_argv() {
  awk '
    prev == "--cache-max-bytes" { cmb = $0; ncmb++ }
    prev == "--cache-admit" { adm = $0; nadm++ }
    prev == "--decoded-cache-max-bytes" { dec = $0; ndec++ }
    $0 == "--disable-cache" { dis++ }
    { prev = $0 }
    END {
      exit !(ncmb == 1 && nadm == 1 && ndec == 1 && dis == 0 \
        && cmb ~ /^[0-9]+$/ && cmb !~ /^0+$/ && adm == "tail" && dec == "0")
    }' "$1"
}
printf -- '--cache-max-bytes\n0\n--decoded-cache-max-bytes\n0\n' >"$TMP/argv-off"
check "start cache flags: the check refuses caches off" eval '! tail_cache_argv "$TMP/argv-off"'
printf -- '--cache-max-bytes\n0\n--cache-admit\ntail\n--decoded-cache-max-bytes\n0\n' >"$TMP/argv-zero"
check "start cache flags: the check refuses tail with --cache-max-bytes 0" eval '! tail_cache_argv "$TMP/argv-zero"'
printf -- '--cache-max-bytes\n1073741824\n--cache-admit\nall\n--decoded-cache-max-bytes\n0\n' >"$TMP/argv-all"
check "start cache flags: the check refuses --cache-admit all" eval '! tail_cache_argv "$TMP/argv-all"'
printf -- '--cache-max-bytes\n1\n--cache-admit\ntail\n--decoded-cache-max-bytes\n0\n' >"$TMP/argv-once"
check "start cache flags: the check accepts the tail flags once" tail_cache_argv "$TMP/argv-once"
cat "$TMP/argv-once" "$TMP/argv-once" >"$TMP/argv-twice"
check "start cache flags: the check refuses the tail flags twice" eval '! tail_cache_argv "$TMP/argv-twice"'
printf '#!/bin/sh\nprintf "%%s\\n" "$@" >"%s"\nexec sleep 30\n' "$TMP/argv-start" >"$TMP/srvbin/argv-server"
chmod +x "$TMP/srvbin/argv-server"
TAIL_FLAGS="--cache-max-bytes 1073741824 --cache-admit tail --decoded-cache-max-bytes 0"
unset RAVEL_SB_CACHE_MODE RAVEL_SB_COUNT_INDEX_READS
RC=0
RAVEL_SB_SERVER_BIN="$TMP/srvbin/argv-server" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b \
  RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s \
  "$ADAPTER/start" >"$TMP/out" 2>"$TMP/err" || RC=$?
# start returns once the stub answers SELECT 1, which can be before the
# launched fake server has written its argv: wait for the file, bounded.
for _ in $(seq 1 50); do [ -s "$TMP/argv-start" ] && break; sleep 0.1; done
check "start: launches the server with the argv recorded" eval '[ "$RC" = 0 ] && [ -s "$TMP/argv-start" ]'
check "start: with no cache mode the tail-only flags are each set once in the argv" \
  tail_cache_argv "$TMP/argv-start"
check "start: with no cache mode stamps the tail-only flags as its own, and no extra flags" \
  eq "$(grep ' start n=' "$STATE/stamps.log" | tail -n 1 | sed 's/\\ / /g; s/.* 127\.0\.0\.1:[0-9]* //')" \
  "$TAIL_FLAGS --count-index-reads=false --mode query cache_mode=tail count_index_reads=false extra=''"
check "README: gives the tail mode's flags as start passes them" \
  eval 'grep "^| .RAVEL_SB_CACHE_MODE. |" "$ADAPTER/README.md" | grep -qF -- "\`tail\` (the default): \`$TAIL_FLAGS\`"'
"$ADAPTER/stop"
# An executable it cannot read passes start's -x check and fails only the hash.
# Root reads any file, so the case needs an unprivileged user (CI's runner).
if [ "$(id -u)" != 0 ]; then
  printf '#!/bin/sh\nexec sleep 30\n' >"$TMP/srvbin/unreadable"
  chmod 111 "$TMP/srvbin/unreadable"
  RC=0
  RAVEL_SB_SERVER_BIN="$TMP/srvbin/unreadable" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b \
    RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s \
    "$ADAPTER/start" >"$TMP/out" 2>"$TMP/err" || RC=$?
  check "start: refuses a binary it cannot hash, and launches nothing" \
    eval '[ "$RC" = 1 ] && [ ! -e "$STATE/server.pid" ] && grep -q "cannot hash" "$TMP/err"'
  "$ADAPTER/stop"
else
  printf 'skip start hash refusal: running as root, which reads any file\n'
fi

# --- start: query mode only ---------------------------------------------------
# mode_argv FILE passes when the argv in FILE (one argument per line) holds
# the word --mode exactly once and the next word is query, or holds --mode=query
# once and no other mode word.
mode_argv() {
  awk '
    prev == "--mode" { nval++; val = $0 }
    $0 == "--mode" { nmode++ }
    $0 ~ /^--mode=/ { neq++; eqval = $0 }
    { prev = $0 }
    END {
      ok = (nmode == 1 && neq == 0 && nval == 1 && val == "query") \
        || (nmode == 0 && neq == 1 && eqval == "--mode=query")
      exit !ok
    }' "$1"
}
printf -- '--store\ns3\n' >"$TMP/argv-nomode"
printf -- '--mode\nall\n' >"$TMP/argv-modeall"
printf -- '--mode\nquery\n--mode\nquery\n' >"$TMP/argv-modetwice"
printf -- '--mode\nquery\n' >"$TMP/argv-modeq"
check "mode_argv: the check refuses an argv with no --mode" eval '! mode_argv "$TMP/argv-nomode"'
check "mode_argv: the check refuses --mode all" eval '! mode_argv "$TMP/argv-modeall"'
check "mode_argv: the check refuses --mode twice" eval '! mode_argv "$TMP/argv-modetwice"'
check "mode_argv: the check accepts --mode query once" mode_argv "$TMP/argv-modeq"

# start_extra EXTRA: ./start with RAVEL_SB_SERVER_EXTRA_FLAGS=EXTRA and the
# argv-server fake; exit code in RC, stderr in $TMP/err. A started server's
# argv is waited for, bounded.
start_extra() {
  rm -f "$TMP/argv-start"
  RC=0
  RAVEL_SB_SERVER_EXTRA_FLAGS="$1" RAVEL_SB_SERVER_BIN="$TMP/srvbin/argv-server" RAVEL_SB_TENANT=t \
    RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 \
    RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s "$ADAPTER/start" >"$TMP/out" 2>"$TMP/err" || RC=$?
  if [ "$RC" = 0 ]; then
    for _ in $(seq 1 50); do [ -s "$TMP/argv-start" ] && break; sleep 0.1; done
  fi
}
# last_stamp: the last " start " line of stamps.log.
last_stamp() { grep ' start n=' "$STATE/stamps.log" | tail -n 1; }
n_starts() { grep -c ' start n=' "$STATE/stamps.log" 2>/dev/null || true; }
"$ADAPTER/stop"

start_extra ""
check "start: with no extra flags passes --mode query exactly once" \
  eval '[ "$RC" = 0 ] && [ "$(grep -cx -- --mode "$TMP/argv-start")" = 1 ] && mode_argv "$TMP/argv-start" \
    && last_stamp | grep -q " mode=query " && grep -q -- "--mode query" "$TMP/err"'
check "start: the stamp puts mode=query between sha256= and flags=, and extra= last" \
  eval 'last_stamp | grep -qE " sha256=[0-9a-f]+ mode=query flags=.+ extra=[^ ]*\$"'
"$ADAPTER/stop"

start_extra "--mode query --store-get-concurrency 8"
check "start: --mode query in the extra flags is not added twice" \
  eval '[ "$RC" = 0 ] && [ "$(grep -cx -- --mode "$TMP/argv-start")" = 1 ] && mode_argv "$TMP/argv-start"'
check "start: the stamp's extra= field still reads the flags as given" \
  eval '[ "$(last_stamp | sed "s/.* extra=//; s/\\\\ / /g")" = "--mode query --store-get-concurrency 8" ]'
"$ADAPTER/stop"

start_extra "--mode=query"
check "start: --mode=query in the extra flags starts with no second mode word" \
  eval '[ "$RC" = 0 ] && [ "$(grep -c -- "^--mode" "$TMP/argv-start")" = 1 ] && mode_argv "$TMP/argv-start"'
"$ADAPTER/stop"

for refused in "--mode all" "--mode=all" "--mode maintain" "--base x --mode" "--disable-maintenance" \
  "--disable-maintenance=true" "--mode query --mode all"; do
  count_before="$(cat "$STATE/server.count")"
  starts_before="$(n_starts)"
  rm -f "$STATE/server.pid"
  start_extra "$refused"
  check "start: refuses extra flags '$refused'" \
    eval '[ "$RC" = 1 ] && grep -q RAVEL_SB_SERVER_EXTRA_FLAGS "$TMP/err" && [ ! -e "$STATE/server.pid" ] \
      && [ ! -e "$TMP/argv-start" ] && [ "$(cat "$STATE/server.count")" = "$count_before" ] \
      && [ "$(n_starts)" = "$starts_before" ]'
done

# Refusals in a fresh state directory: the shared one holds a token and a
# count from earlier starts, so a refusal that wrote them first would pass
# there. A refused start leaves the directory empty. ENVSET is one NAME=VALUE
# for the server's environment, or "-" for none.
unset RAVEL_AUDIT_MODE
fresh_n=0
start_fresh() {
  local extra="$1" envset="$2"
  fresh_n=$((fresh_n + 1))
  FRESH="$TMP/fresh-$fresh_n"
  rm -f "$TMP/argv-start"
  RC=0
  if [ "$envset" = - ]; then envset="RAVEL_SB_UNRELATED=1"; fi
  env "$envset" RAVEL_SB_STATE_DIR="$FRESH" RAVEL_SB_SERVER_EXTRA_FLAGS="$extra" \
    RAVEL_SB_SERVER_BIN="$TMP/srvbin/argv-server" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b \
    RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k \
    RAVEL_SB_S3_SECRET_KEY=s "$ADAPTER/start" >"$TMP/out" 2>"$TMP/err" || RC=$?
  if [ "$RC" = 0 ]; then
    for _ in $(seq 1 50); do [ -s "$TMP/argv-start" ] && break; sleep 0.1; done
  fi
}
# refused_fresh WHAT: exit 1, WHAT named on stderr, nothing launched, and the
# state directory holds no file at all (no token, tenant-tokens, server.count,
# server.pid, stamps.log or log).
refused_fresh() {
  [ "$RC" = 1 ] && grep -q -- "$1" "$TMP/err" && [ ! -e "$TMP/argv-start" ] \
    && [ -z "$(ls -A "$FRESH")" ]
}
refuse_case() {
  local label="$1" extra="$2" envset="$3" named="$4"
  start_fresh "$extra" "$envset"
  check "start: refuses $label in a fresh state directory, names $named, writes no file" refused_fresh "$named"
}
refuse_case "--audit-mode required" "--audit-mode required" - "--audit-mode"
refuse_case "--audit-mode=best-effort" "--audit-mode=best-effort" - "--audit-mode"
refuse_case "--audit-mode=off" "--audit-mode=off" - "--audit-mode"
refuse_case "a trailing --audit-mode" "--store-get-concurrency 8 --audit-mode" - "--audit-mode"
refuse_case "--alert-rules-file /x" "--alert-rules-file /x" - "--alert-rules-file"
refuse_case "--alert-rules-file=/x" "--alert-rules-file=/x" - "--alert-rules-file"
refuse_case "--mode all" "--mode all" - "RAVEL_SB_SERVER_EXTRA_FLAGS"
refuse_case "--disable-maintenance" "--disable-maintenance" - "RAVEL_SB_SERVER_EXTRA_FLAGS"
refuse_case "RAVEL_AUDIT_MODE=required" "" RAVEL_AUDIT_MODE=required "RAVEL_AUDIT_MODE"
refuse_case "RAVEL_AUDIT_MODE=best-effort" "" RAVEL_AUDIT_MODE=best-effort "RAVEL_AUDIT_MODE"
refuse_case "RAVEL_AUDIT_MODE=on" "--store-get-concurrency 8" RAVEL_AUDIT_MODE=on "RAVEL_AUDIT_MODE"
refuse_case "a newline in the extra flags" "$(printf -- '--mode query\n--store-get-concurrency 8')" - "newline"
refuse_case "a newline that hides a second mode" "$(printf -- '--mode query\n--mode all')" - "newline"
for ok_env in "RAVEL_AUDIT_MODE=off" "RAVEL_AUDIT_MODE=" "-"; do
  start_fresh "--store-get-concurrency 8" "$ok_env"
  check "start: accepts the audit environment [$ok_env] and launches in query mode" \
    eval '[ "$RC" = 0 ] && mode_argv "$TMP/argv-start" && [ -s "$FRESH/token" ] && [ -s "$FRESH/server.count" ]'
  RAVEL_SB_STATE_DIR="$FRESH" "$ADAPTER/stop"
done

# --- start: cache mode and count-index reads ----------------------------------
# flag_words FILE: the cache and count-index words of the argv in FILE, each
# with the word after it when that is not another flag, on one line.
flag_words() {
  awk '
    /^--/ { on = ($0 ~ /^--(cache-|decoded-cache-|disable-cache|count-index-)/) }
    on { printf "%s%s", sep, $0; sep = " " }' "$1"
}
COLD_FLAGS="--cache-max-bytes 0 --decoded-cache-max-bytes 0"
# mode_case LABEL CACHE_MODE READS WANT_FLAGS WANT_STAMP: the argv's cache and
# count-index words, and the resolved flags in the start record.
mode_case() {
  RAVEL_SB_CACHE_MODE="$2" RAVEL_SB_COUNT_INDEX_READS="$3" start_fresh "" -
  check "start: $1 starts" eq "$RC" 0
  check "start: $1 passes exactly [$4]" eq "$(flag_words "$TMP/argv-start")" "$4"
  stamped="$(grep ' start n=1 ' "$FRESH/stamps.log" | sed 's/\\ / /g')"
  check "start: $1 stamps the same flags" \
    grep -qE -- " flags=.* 127\.0\.0\.1:[0-9]+ ${4:+$4 }--mode query $5 extra=" <<<"$stamped"
  RAVEL_SB_STATE_DIR="$FRESH" "$ADAPTER/stop"
}
# Catches: a default that is warm, whose hot tries the kit's judge would count
# as leaks (ADR-5087 decision 2).
mode_case "with neither variable set" "" "" "$TAIL_FLAGS --count-index-reads=false" "cache_mode=tail count_index_reads=false"
mode_case "tail with reads false" tail false "$TAIL_FLAGS --count-index-reads=false" "cache_mode=tail count_index_reads=false"
mode_case "tail with reads true" tail true "$TAIL_FLAGS --count-index-reads" "cache_mode=tail count_index_reads=true"
# Catches: a warm mode that still passes any cache flag of the adapter's.
mode_case "warm with reads false" warm false "--count-index-reads=false" "cache_mode=warm count_index_reads=false"
mode_case "warm with reads true" warm true "--count-index-reads" "cache_mode=warm count_index_reads=true"
mode_case "cold with reads false" cold false "$COLD_FLAGS --count-index-reads=false" "cache_mode=cold count_index_reads=false"
mode_case "cold with reads true" cold true "$COLD_FLAGS --count-index-reads" "cache_mode=cold count_index_reads=true"
refuse_case "a cache mode that is not tail, warm or cold" "" RAVEL_SB_CACHE_MODE=hot "RAVEL_SB_CACHE_MODE"
refuse_case "a reads value that is neither true nor false" "" RAVEL_SB_COUNT_INDEX_READS=on "RAVEL_SB_COUNT_INDEX_READS"
# Catches: reads turned on behind a start record that says they are off.
refuse_case "--count-index-reads in the extra flags" "--count-index-reads" - "RAVEL_SB_COUNT_INDEX_READS"
refuse_case "an inherited RAVEL_COUNT_INDEX_READS" "" RAVEL_COUNT_INDEX_READS=true "RAVEL_COUNT_INDEX_READS"
# Catches: the cache flags passed to the server twice, and extra flags that change the caches behind a start record that names the mode.
for m in "" warm cold; do
  for w in "$TAIL_FLAGS" "--cache-max-bytes=5" "--store-get-concurrency 8 --cache-admit all" "--cache-admit=all" \
    "--decoded-cache-max-bytes 5" "--decoded-cache-max-bytes=5" "--disable-cache"; do
    refuse_case "the extra flags '$w' with cache mode '${m:-unset}'" "$w" "RAVEL_SB_CACHE_MODE=$m" \
      "RAVEL_SB_SERVER_EXTRA_FLAGS carries .*use RAVEL_SB_CACHE_MODE"
  done
done

# running_case HAVE WANT: with a server running in mode HAVE, start in mode WANT
# ("" for none given; that is tail) is left alone when the modes are the same and
# refused, naming the recorded mode, when they differ. The server stays up and
# nothing is launched or stamped either way.
running_case() {
  local have="${1:-tail}" want="${2:-tail}"
  stamps_before="$(wc -l <"$STATE/stamps.log")"
  pid_before="$(cat "$STATE/server.pid")"
  RAVEL_SB_CACHE_MODE="$2" start_extra ""
  untouched='[ "$(wc -l <"$STATE/stamps.log")" = "$stamps_before" ] && [ "$(cat "$STATE/server.pid")" = "$pid_before" ] && kill -0 "$pid_before"'
  if [ "$have" = "$want" ]; then
    check "start: a running $have server is left alone when '$2' is asked for" eval "[ \"\$RC\" = 0 ] && $untouched"
  else
    check "start: a running $have server is refused when '$2' is asked for" \
      eval "[ \"\$RC\" = 1 ] && grep -q 'started with cache_mode=$have .*not cache_mode=$want .*run ./stop first' \"\$TMP/err\" && $untouched"
  fi
}
for have in "" warm cold; do
  RAVEL_SB_CACHE_MODE="$have" start_extra ""
  check "start: starts in mode '$have' for the running-server cases" eq "$RC" 0
  for want in "" tail warm cold; do running_case "$have" "$want"; done
  "$ADAPTER/stop"
done

RAVEL_SB_CACHE_MODE=warm start_extra ""
RAVEL_SB_CACHE_MODE=warm RAVEL_SB_COUNT_INDEX_READS=true start_extra ""
check "start: a running reads-off server is refused when reads are asked for" \
  eval '[ "$RC" = 1 ] && grep -q "count_index_reads=false.*run ./stop first" "$TMP/err"'
# Catches: a running server from an adapter whose warm mode set the caches,
# left alone as if it ran at the server's defaults.
cp "$STATE/stamps.log" "$TMP/stamps.keep"
sed "s/ flags=/ flags=--cache-max-bytes\\\\ 1073741824\\\\ /" "$TMP/stamps.keep" >"$STATE/stamps.log"
RAVEL_SB_CACHE_MODE=warm start_extra ""
check "start: a running warm server whose record shows adapter cache flags is refused" \
  eval '[ "$RC" = 1 ] && grep -q "cache flags of the adapter.*run ./stop first" "$TMP/err"'
# Catches: a record with no cache_mode= field read as warm.
sed 's/ cache_mode=[a-z]* count_index_reads=[a-z]*//' "$TMP/stamps.keep" >"$STATE/stamps.log"
running_case tail ""
running_case tail warm
cp "$TMP/stamps.keep" "$STATE/stamps.log"
"$ADAPTER/stop"

# The kit reads a start's extra= field back with kit/lanes.sh lines 145 to 150
# (stamp from stamps.log, then the sed that undoes printf %q's escaped spaces);
# the same parsing is applied to the stamp the real start writes.
lanes_extra="--mode query --tag k=v --note a=b"
start_fresh "$lanes_extra" -
check "start: writes a stamp for flags that hold spaces and equals signs" eval '[ "$RC" = 0 ]'
n="$(cat "$FRESH/server.count")"
stamp="$(grep " start n=$n " "$FRESH/stamps.log" 2>/dev/null | tail -n 1)" || stamp=""
recorded="$(printf '%s' "${stamp#* extra=}" | sed 's/\\ / /g')"
check "start: the extra= field round-trips through the kit's stamp parsing" eq "$recorded" "$lanes_extra"
case " $recorded " in
  *" --mode query "*) ok "start: the kit's --mode query test accepts the real stamp" ;;
  *) bad "start: the kit's --mode query test accepts the real stamp" "recorded [$recorded]" ;;
esac
RAVEL_SB_STATE_DIR="$FRESH" "$ADAPTER/stop"

# A running server whose start record shows no query mode is refused.
start_extra ""
check "start: starts for the already-running cases" eval '[ "$RC" = 0 ]'
n="$(cat "$STATE/server.count")"
starts_before="$(n_starts)"
stamps_before="$(wc -l <"$STATE/stamps.log")"
RC=0
RAVEL_SB_SERVER_BIN="$TMP/srvbin/argv-server" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b \
  RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s \
  "$ADAPTER/start" >"$TMP/out" 2>"$TMP/err" || RC=$?
check "start: a running server with a mode=query record is left alone and writes no stamp" \
  eval '[ "$RC" = 0 ] && [ "$(wc -l <"$STATE/stamps.log")" = "$stamps_before" ]'
cp "$STATE/stamps.log" "$TMP/stamps.keep"
sed -i.bak "/ start n=$n /s/ mode=query / /; /\\ start n=$n /s/ extra=.*/ extra=''/" "$STATE/stamps.log" && rm -f "$STATE/stamps.log.bak"
pid_before="$(cat "$STATE/server.pid")"
RC=0
RAVEL_SB_SERVER_BIN="$TMP/srvbin/argv-server" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b \
  RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s \
  "$ADAPTER/start" >"$TMP/out" 2>"$TMP/err" || RC=$?
check "start: a running server not in query mode is refused, names ./stop, stays alive" \
  eval '[ "$RC" = 1 ] && grep -q "\./stop" "$TMP/err" && grep -q "pid $pid_before" "$TMP/err" \
    && kill -0 "$pid_before" 2>/dev/null'
rm -f "$STATE/server.count"
RC=0
RAVEL_SB_SERVER_BIN="$TMP/srvbin/argv-server" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b \
  RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s \
  "$ADAPTER/start" >"$TMP/out" 2>"$TMP/err" || RC=$?
check "start: a running server with no server.count is refused" \
  eval '[ "$RC" = 1 ] && grep -q "\./stop" "$TMP/err"'
printf '%s\n' "$n" >"$STATE/server.count"
cp "$TMP/stamps.keep" "$STATE/stamps.log"
"$ADAPTER/stop"

# load checks what its last steps need before it ingests anything.
mkdir -p "$TMP/loaddata"
cp "$HERE/testdata/upstream-tags.txt" "$TMP/loaddata/part_000.parquet"
printf '#!/bin/sh\necho called >>"%s"\n' "$TMP/loadcli.calls" >"$TMP/loadcli"
chmod +x "$TMP/loadcli"
RC=0
(unset RAVEL_SB_SERVER_BIN; RAVEL_SB_CLI_BIN="$TMP/loadcli" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 \
  RAVEL_SB_BUCKET=b RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k \
  RAVEL_SB_S3_SECRET_KEY=s SEARCHBENCH_DATA_DIR="$TMP/loaddata" "$ADAPTER/load") >"$TMP/out" 2>"$TMP/err" || RC=$?
check "load: refuses an unset RAVEL_SB_SERVER_BIN before calling ravel-cli" \
  eval '[ "$RC" = 1 ] && grep -q RAVEL_SB_SERVER_BIN "$TMP/err" && [ ! -e "$TMP/loadcli.calls" ]'

# load and install refuse a tenant that holds objects, before they stop, start
# or call ravel-cli. A copy of the adapter carries stub data-size, stop, start
# and parquet_rows.py that log their calls; ravel-cli is a stub that logs and
# fails.
RF="$TMP/refuse"
mkdir -p "$RF/adapter" "$RF/bin"
cp "$ADAPTER"/* "$RF/adapter/"
printf '#!/bin/sh\necho "$0" >>"%s/calls"\nexit 0\n' "$RF" >"$RF/adapter/stop"
printf '#!/bin/sh\necho "$0" >>"%s/calls"\nexit 0\n' "$RF" >"$RF/adapter/start"
printf 'print(1)\n' >"$RF/adapter/parquet_rows.py"
printf '#!/bin/sh\nprintf "%%s\\n" "$*" >>"%s/cli.calls"\nexit 1\n' "$RF" >"$RF/cli"
printf '#!/bin/sh\nexit 0\n' >"$RF/bin/aws"
printf '#!/bin/sh\nexit 0\n' >"$RF/bin/curl"
printf '#!/bin/sh\nexit 0\n' >"$RF/bin/jq"
chmod +x "$RF"/adapter/stop "$RF"/adapter/start "$RF/cli" "$RF"/bin/*
# refuse_run VERB MODE: MODE is a size to print, or "fail" for a data-size that exits 1.
refuse_run() {
  rm -f "$RF/calls" "$RF/cli.calls"
  rm -rf "$RF/state"
  mkdir -p "$RF/state"
  printf 'tok\n' >"$RF/state/token"
  if [ "$2" = fail ]; then
    printf '#!/bin/sh\necho boom >&2\nexit 1\n' >"$RF/adapter/data-size"
  else
    printf '#!/bin/sh\necho %s\n' "$2" >"$RF/adapter/data-size"
  fi
  chmod +x "$RF/adapter/data-size"
  RC=0
  (PATH="$RF/bin:$PATH" RAVEL_SB_CLI_BIN="$RF/cli" RAVEL_SB_SERVER_BIN="$RF/cli" RAVEL_SB_TENANT=t \
    RAVEL_SB_SHARDS=1 RAVEL_SB_HTTP_PORT=1 RAVEL_SB_BUCKET=b RAVEL_SB_REGION=r \
    RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s \
    RAVEL_SB_STATE_DIR="$RF/state" SEARCHBENCH_DATA_DIR="$TMP/loaddata" "$RF/adapter/$1") \
    >"$TMP/out" 2>"$TMP/err" || RC=$?
}
refused_before_work() {
  [ "$RC" = 1 ] && [ ! -e "$RF/cli.calls" ] && [ ! -e "$RF/calls" ]
}
refuse_run load 12345
check "load: a tenant holding 12345 bytes is refused with install's message" \
  eval 'grep -qxF "ravel adapter: tenant t already holds 12345 bytes in s3://b; load into a fresh RAVEL_SB_TENANT" "$TMP/err"'
check "load: a non-empty tenant exits 1 with no ravel-cli call and no stop or start" refused_before_work
refuse_run load fail
check "load: a data-size that fails is a refusal, not an empty tenant" \
  eval 'grep -q "cannot measure the tenant" "$TMP/err"'
check "load: a failing data-size exits 1 with no ravel-cli call and no stop or start" refused_before_work
refuse_run load 0
check "load: a tenant of 0 bytes proceeds to the declaration step" \
  eval '[ "$(grep -c -- "^--store s3 --tenant-hash-unkeyed typed-attr-column set t " "$RF/cli.calls")" = 1 ] && [ "$(wc -l <"$RF/cli.calls" | tr -d " ")" = 1 ]'
check "load: a tenant of 0 bytes draws no refusal" eval '! grep -q "already holds" "$TMP/err"'
refuse_run install 12345
check "install: a tenant holding 12345 bytes is refused with the same message" \
  eval 'grep -qxF "ravel adapter: tenant t already holds 12345 bytes in s3://b; load into a fresh RAVEL_SB_TENANT" "$TMP/err"'
check "install: a non-empty tenant exits 1 before stop, start or ravel-cli" refused_before_work

check "parquet_rows.py: a file with no Parquet trailer is an error, not a count" eval '
  ! python3 -I "$ADAPTER/parquet_rows.py" "$QUERIES" >"$TMP/out" 2>"$TMP/err" \
    && grep -q "no PAR1 trailer" "$TMP/err" && [ ! -s "$TMP/out" ]'

# --- compaction loop (sb_compact_until_sealed) -------------------------------
# A fake ravel-cli prints the next canned compact-tenant report from a list and
# records its argv, so the loop's handling of each counter is pinned without a
# store.
CMP="$TMP/compact"
mkdir -p "$CMP"
cat >"$CMP/ravel-cli" <<'FAKE'
#!/usr/bin/env bash
n=$(($(cat "$FAKE_DIR/calls" 2>/dev/null || echo 0) + 1))
printf '%s\n' "$n" >"$FAKE_DIR/calls"
printf '%s\n' "$*" >>"$FAKE_DIR/argv"
[ -z "${FAKE_SLEEP:-}" ] || sleep "$FAKE_SLEEP"
cat "$FAKE_DIR/report-$n"
FAKE
chmod +x "$CMP/ravel-cli"
# report FILE COMPACTED NOT_SEALED [KEY=VALUE...]: a compact-tenant summary.
report() {
  local f="$1" compacted="$2" not_sealed="$3" k
  shift 3
  {
    for k in compacted already rewrite_present not_sealed below_min tombstoned claim_skipped \
      claim_cancelled held_out_of_window geometry_unsupported held_reader_bound failed; do
      case "$k" in
        compacted) printf 'compacted: %s\n' "$compacted" ;;
        not_sealed) printf 'not_sealed: %s\n' "$not_sealed" ;;
        *) printf '%s: 0\n' "$k" ;;
      esac
    done
  } >"$f"
  for k in "$@"; do
    sed -i.bak "s/^${k%%=*}: .*/${k%%=*}: ${k#*=}/" "$f" && rm -f "$f.bak"
  done
}
# run_compact: the loop in a subshell; RC, and PASSES/COMPACTED when it passed.
run_compact() {
  RC=0
  (
    export RAVEL_SB_CLI_BIN="$CMP/ravel-cli" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=4 \
      RAVEL_SB_SEAL_POLL=0 FAKE_DIR="$CMP"
    # shellcheck source=ravel/lib.sh
    . "$ADAPTER/lib.sh"
    sb_compact_until_sealed "$CMP"
    printf '%s %s %s\n' "$SB_COMPACT_PASSES" "$SB_COMPACTED" "$SB_BELOW_MIN" >"$CMP/result"
  ) >"$TMP/out" 2>"$TMP/err" || RC=$?
}
reset_compact() { rm -f "$CMP"/report-* "$CMP/calls" "$CMP/argv" "$CMP/result"; }

reset_compact
report "$CMP/report-1" 5 2
report "$CMP/report-2" 3 0
RAVEL_SB_SCRATCH_DIR="$CMP/scratch" run_compact
check "compaction: repeats while buckets are unsealed, then passes" eq "$RC" 0
check "compaction: two passes, buckets compacted summed over both" eq "$(cat "$CMP/result" 2>/dev/null)" "2 8 0"
check "compaction: every pass names a 0s flush lifetime and the fence off" \
  eq "$(grep -c -- '--max-flush-lifetime 0s --late-commit-fence off' "$CMP/argv")" 2
check "compaction: RAVEL_SB_SCRATCH_DIR becomes --scratch-dir" \
  grep -q -- "--scratch-dir $CMP/scratch" "$CMP/argv"

for bad in failed geometry_unsupported claim_skipped claim_cancelled held_out_of_window \
  held_reader_bound rewrite_present tombstoned; do
  reset_compact
  report "$CMP/report-1" 5 0 "$bad=1"
  run_compact
  check "compaction: a pass reporting $bad fails the load" eq "$RC" 1
  check "compaction: names $bad" grep -q "reports $bad: 1" "$TMP/err"
done

reset_compact
report "$CMP/report-1" 0 0
run_compact
check "compaction: a walk that compacted no bucket fails the load" eq "$RC" 1

reset_compact
report "$CMP/report-1" 0 1
RAVEL_SB_SEAL_WAIT=0 run_compact
check "compaction: buckets still unsealed past RAVEL_SB_SEAL_WAIT fail the load" eq "$RC" 1
check "compaction: says they are unsealed" grep -q 'still unsealed' "$TMP/err"

reset_compact
report "$CMP/report-1" 5 0
printf 'not_sealed: 0\n' >>"$CMP/report-1"
report "$CMP/report-2" 0 0
run_compact
check "compaction: a counter printed twice fails the load" eq "$RC" 1
check "compaction: names the twice-printed counter, on the first pass" \
  grep -q 'carries not_sealed 2 times' "$TMP/err"
check "compaction: stops at the first pass with the twice-printed counter" eq "$(cat "$CMP/calls")" 1

reset_compact
report "$CMP/report-1" 5 0
printf 'publish: Abandoned (past lifetime deadline)\n' >>"$CMP/report-1"
run_compact
check "compaction: a pass that abandoned a publish fails the load" eq "$RC" 1
check "compaction: says it abandoned a publish" grep -q 'abandoned a bucket' "$TMP/err"

# A pass longer than RAVEL_SB_SEAL_WAIT must not count against it: the bound
# is the time spent waiting between passes, and a 1B merge takes as long as it
# takes.
reset_compact
report "$CMP/report-1" 5 1
report "$CMP/report-2" 3 0
FAKE_SLEEP=2 RAVEL_SB_SEAL_WAIT=1 run_compact
check "compaction: a pass longer than RAVEL_SB_SEAL_WAIT does not use up the wait" eq "$RC" 0

# The flags: neither variable set means neither flag, byte for byte.
reset_compact
report "$CMP/report-1" 5 0
run_compact
check "compaction: with neither variable set the argv names neither flag" \
  eq "$(cat "$CMP/argv")" \
  "--store s3 --tenant-hash-unkeyed maintain compact-tenant --tenant t --signal logs --shards 4 --max-flush-lifetime 0s --late-commit-fence off"

reset_compact
report "$CMP/report-1" 5 1
report "$CMP/report-2" 3 0
for f in "$CMP/report-1" "$CMP/report-2"; do
  printf 'bucket_concurrency: 3\nmerge_cursor_budget_bytes: 8700000000 (flag, per bucket)\n' >>"$f"
done
RAVEL_SB_COMPACT_BUCKET_CONCURRENCY=3 RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES=8700000000 run_compact
check "compaction: the concurrency and budget variables become flags" \
  eval '[ "$RC" = 0 ] && [ "$(cat "$CMP/calls")" = 2 ] && [ "$(wc -l <"$CMP/argv" | tr -d " ")" = 2 ] \
    && [ "$(grep -c -- " --bucket-concurrency 3 --merge-cursor-budget-bytes 8700000000\$" "$CMP/argv")" = 2 ]'

# creq_run BUCKET_LINE BUDGET_LINE [VAR=VALUE...]: one pass whose report ends
# with the given lines (empty: omitted), the request in the variables.
creq_run() {
  local b="$1" m="$2"
  shift 2
  reset_compact
  report "$CMP/report-1" 5 0
  [ -z "$b" ] || printf '%s\n' "$b" >>"$CMP/report-1"
  [ -z "$m" ] || printf '%s\n' "$m" >>"$CMP/report-1"
  env "$@" bash -c '
    cd "$1" && export RAVEL_SB_CLI_BIN="$1/ravel-cli" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=4 RAVEL_SB_SEAL_POLL=0 FAKE_DIR="$1"
    . "$2/lib.sh"; sb_compact_until_sealed "$1"' _ "$CMP" "$ADAPTER" >"$TMP/out" 2>"$TMP/err" && RC=0 || RC=$?
}
creq_run "bucket_concurrency: 1" "" RAVEL_SB_COMPACT_BUCKET_CONCURRENCY=3
check "compaction: a pass that printed another bucket_concurrency fails the load" eq "$RC" 1
check "compaction: the message names the printed and the requested concurrency" \
  grep -q 'bucket_concurrency: 1, requested 3' "$TMP/err"
creq_run "" "merge_cursor_budget_bytes: 100 (flag, per bucket)" RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES=8700000000
check "compaction: a pass that printed another budget fails the load" eq "$RC" 1
check "compaction: the message names the printed and the requested budget" \
  grep -q 'merge_cursor_budget_bytes: 100 (flag, per bucket), requested 8700000000' "$TMP/err"
creq_run "" "" RAVEL_SB_COMPACT_BUCKET_CONCURRENCY=3
check "compaction: a pass with no bucket_concurrency line fails the load" eq "$RC" 1
check "compaction: says the line is missing" grep -q 'carries bucket_concurrency 0 times' "$TMP/err"
creq_run "" "" RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES=5
check "compaction: a pass with no merge_cursor_budget_bytes line fails the load" eq "$RC" 1
for bad in abc 0 00 -1 1.5 "3 4"; do
  creq_run "bucket_concurrency: 3" "" "RAVEL_SB_COMPACT_BUCKET_CONCURRENCY=$bad"
  check "compaction: a concurrency of '$bad' is refused before any pass" \
    eval '[ "$RC" = 1 ] && [ ! -e "$CMP/calls" ] && grep -q RAVEL_SB_COMPACT_BUCKET_CONCURRENCY "$TMP/err"'
done
creq_run "" "" RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES=big
check "compaction: a non-numeric budget is refused before any pass" \
  eval '[ "$RC" = 1 ] && [ ! -e "$CMP/calls" ] && grep -q RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES "$TMP/err"'

# The default poll: a stub sleep first on PATH records its argument.
mkdir -p "$CMP/bin"
printf '#!/bin/sh\nprintf "%%s\\n" "$*" >>"%s/sleeps"\n' "$CMP" >"$CMP/bin/sleep"
chmod +x "$CMP/bin/sleep"
reset_compact
rm -f "$CMP/sleeps"
report "$CMP/report-1" 5 1
report "$CMP/report-2" 3 0
RC=0
(
  export PATH="$CMP/bin:$PATH" RAVEL_SB_CLI_BIN="$CMP/ravel-cli" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=4 FAKE_DIR="$CMP"
  unset RAVEL_SB_SEAL_POLL
  . "$ADAPTER/lib.sh"
  sb_compact_until_sealed "$CMP"
) >"$TMP/out" 2>"$TMP/err" || RC=$?
check "compaction: the seal poll defaults to 60 s" \
  eval '[ "$RC" = 0 ] && [ "$(cat "$CMP/sleeps")" = 60 ]'

# --- sb_load_json -------------------------------------------------------------
# The load.json document, from fixed values: compared byte for byte, so key
# order, indentation and number formatting are pinned.
printf '{"start": 1758585600, "end": 1796744503}\n' >"$TMP/lj-window.json"
cat >"$TMP/lj-want.json" <<'WANT'
{
  "load_start": 1758585000,
  "load_end": 1758589000.5,
  "files": 3,
  "rows_expected": 300,
  "rows_written": 301,
  "rows_counted": 302,
  "window": {
    "start": 1758585600,
    "end": 1796744503
  },
  "load_process_cpu_seconds": 12.345,
  "compaction": {
    "passes": 2,
    "buckets_compacted": 4,
    "buckets_below_min": 1,
    "bucket_concurrency": 3,
    "cursor_budget_bytes": 8700000000
  },
  "phases": {
    "ingest": 10.5,
    "compact": 20.25,
    "seal_wait": 30,
    "fold": 40.125,
    "declare": 1.5,
    "declared_visible": 2.5,
    "verify": 3.5
  }
}
WANT
lj_call() {
  (
    # shellcheck source=ravel/lib.sh disable=SC1091
    . "$ADAPTER/lib.sh"
    # Read by sb_load_json.
    # shellcheck disable=SC2034
    load_start=1758585000 load_end=1758589000.5 files=3 expected=300 written=301 counted=302
    # shellcheck disable=SC2034
    cpu=12.345 ingest_s=10.5 fold_s=40.125 declare_s=1.5 visible_s=2.5 verify_s=3.5
    # shellcheck disable=SC2034
    SB_COMPACT_S=20.25 SB_SEAL_WAIT_S=30 SB_COMPACT_PASSES=2 SB_COMPACTED=4 SB_BELOW_MIN=1
    # shellcheck disable=SC2034
    SB_COMPACT_BUCKET_CONCURRENCY="${LJ_CONC-3}" SB_COMPACT_CURSOR_BUDGET_BYTES="${LJ_BUDGET-8700000000}"
    [ -z "${1:-}" ] || unset "$1"
    sb_load_json "$TMP/lj-window.json"
  )
}
lj_call >"$TMP/lj-got.json" 2>"$TMP/lj-err"
check "sb_load_json: prints the exact load.json document" \
  cmp "$TMP/lj-got.json" "$TMP/lj-want.json"
check "sb_load_json: an integer stays an integer and a fractional stays fractional" \
  eval '[ "$(jq -c "[.files, .load_end, .phases.seal_wait, .compaction.passes]" "$TMP/lj-got.json")" = "[3,1758589000.5,30,2]" ]'
for v in load_start load_end files expected written counted cpu ingest_s fold_s declare_s visible_s verify_s \
  SB_COMPACT_S SB_SEAL_WAIT_S SB_COMPACT_PASSES SB_COMPACTED SB_BELOW_MIN \
  SB_COMPACT_BUCKET_CONCURRENCY SB_COMPACT_CURSOR_BUDGET_BYTES; do
  check "sb_load_json: fails with $v unset" eval '! lj_call "$v" >"$TMP/lj-out" 2>/dev/null'
done

LJ_CONC= LJ_BUDGET= lj_call >"$TMP/lj-null.json" 2>"$TMP/lj-err"
check "sb_load_json: compaction.bucket_concurrency and cursor_budget_bytes are null when not requested" \
  eval '[ "$(jq -c "[.compaction.bucket_concurrency, .compaction.cursor_budget_bytes]" "$TMP/lj-null.json")" = "[null,null]" ]'

# --- load-cpu-usage -----------------------------------------------------------
# Reads /proc/<pid>/stat, so it runs where /proc exists (CI's Linux runners).
if [ -r /proc/self/stat ]; then
  CPU_STATE="$TMP/cpu-state"
  mkdir -p "$CPU_STATE"
  sleep 300 &
  CPU_PID=$!
  printf '%s' "$CPU_PID" >"$CPU_STATE/server.pid"
  live="$(RAVEL_SB_STATE_DIR="$CPU_STATE" "$ADAPTER/load-cpu-usage" --live-only)"
  printf '12.5\n' >"$CPU_STATE/server-cpu-carry"
  with_carry="$(RAVEL_SB_STATE_DIR="$CPU_STATE" "$ADAPTER/load-cpu-usage")"
  check "load-cpu-usage: the reading is the live server's CPU plus server-cpu-carry" \
    eq "$(awk -v a="$live" -v b="$with_carry" 'BEGIN { print ((b - a > 12.49 && b - a < 12.51) ? "carried" : a " then " b) }')" carried
  check "load-cpu-usage: --live-only leaves the carry out" \
    eq "$(RAVEL_SB_STATE_DIR="$CPU_STATE" "$ADAPTER/load-cpu-usage" --live-only)" "$live"
  kill "$CPU_PID" 2>/dev/null || true
  wait "$CPU_PID" 2>/dev/null || true
else
  printf 'skip load-cpu-usage: no /proc on this host\n'
fi

# --- S3: keyed mode, compat-setup, load-paced, start-maintain, stamps --------
# A copy of the adapter with a parquet_rows.py that prints FAKE_FOOTER_ROWS,
# a fake ravel-cli that logs every argv line and keeps a fake sys/compat, a
# fake aws and a fake ravel-server that logs its argv and, in maintain or all
# mode, prints maintain-log.txt as its log.
unset RAVEL_SB_SERVER_EXTRA_FLAGS RAVEL_SB_TEST_CLOCK
S3T="$TMP/s3t"
mkdir -p "$S3T/adapter" "$S3T/bin" "$S3T/slices"
cp "$ADAPTER"/* "$S3T/adapter/"
printf 'import os\nprint(os.environ.get("FAKE_FOOTER_ROWS", "30"))\n' >"$S3T/adapter/parquet_rows.py"
cat >"$S3T/ravel-cli" <<'FAKE'
#!/usr/bin/env bash
d="$FAKE_DIR"
printf '%s\n' "$*" >>"$d/cli.argv"
args=" $* "
case "$args" in *"${FAKE_FAIL_MATCH:-%none%}"*) echo "refused: fake" >&2; exit 5 ;; esac
compat_json() {
  if [ ! -s "$d/compat-state" ]; then printf '{"outcome":"absent"}\n'; return; fi
  read -r cr rr dx <"$d/compat-state"
  fam='{"family":"rlog","active_write_version":1}'
  fam="$fam,{\"family\":\"compaction-record\",\"active_write_version\":$cr}"
  fam="$fam,{\"family\":\"rewrite-record\",\"active_write_version\":$rr}"
  [ "$dx" = 0 ] || fam="$fam,{\"family\":\"didx\",\"active_write_version\":$dx}"
  printf '{"outcome":"status","families":[%s]}\n' "$fam"
}
case "$args" in
  *" tenancy resolve "*) printf 't/abc123/\n' ;;
  *" compat status --json "*) compat_json ;;
  *" compat status "*) compat_json | jq -r '.families[]? | "  \(.family): active_write_version=\(.active_write_version)"' ;;
  *" compat init "*) printf '%s 0 0\n' "${FAKE_INIT_CR:-1}" >"$d/compat-state" ;;
  *" compat activate "*)
    read -r cr rr dx <"$d/compat-state"
    fam="$(printf '%s\n' "$args" | sed -n 's/.* --family \([^ ]*\) .*/\1/p')"
    ver="$(printf '%s\n' "$args" | sed -n 's/.* --version \([^ ]*\) .*/\1/p')"
    case "$fam" in
      compaction-record) cr="$ver" ;;
      rewrite-record) rr="$ver" ;;
      didx) [ "${FAKE_COMPAT_DROP:-}" = didx ] || dx="$ver" ;;
    esac
    printf '%s %s %s\n' "$cr" "$rr" "$dx" >"$d/compat-state" ;;
  *" load "*)
    if [ -n "${RAVEL_SB_TEST_CLOCK:-}" ]; then
      printf '%s\n' "$(cat "$RAVEL_SB_TEST_CLOCK")" >>"$d/load-clock"
      printf '%s\n' "$(($(cat "$RAVEL_SB_TEST_CLOCK") + ${FAKE_LOAD_SECS:-0}))" >"$RAVEL_SB_TEST_CLOCK"
    fi
    printf 'rows_written: %s\n' "${FAKE_ROWS:-10}" ;;
  *" maintain compact-tenant "*)
    for k in compacted already rewrite_present not_sealed below_min tombstoned claim_skipped \
      claim_cancelled held_out_of_window geometry_unsupported held_reader_bound failed; do
      [ "$k" = compacted ] && { echo 'compacted: 1'; continue; }
      echo "$k: 0"
    done ;;
  *" maintain backlog "*)
    [ -z "${FAKE_RM_LOG:-}" ] || rm -f "$RAVEL_SB_STATE_DIR"/server-*.log
    n=$(($(cat "$d/backlog-calls" 2>/dev/null || echo 0) + 1))
    printf '%s\n' "$n" >"$d/backlog-calls"
    if [ -f "$d/backlog-$n.json" ]; then cat "$d/backlog-$n.json"; else cat "$d/backlog-last.json"; fi ;;
  *" rlog footprint "*) cat "$d/footprint.json" ;;
  *" catalog inspect "*) cat "$d/head.json" ;;
esac
exit 0
FAKE
cat >"$S3T/ravel-server" <<'FAKE'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$FAKE_DIR/server.argv"
: >"$FAKE_DIR/tenancy-pinned"
case " $* " in
  *" --mode maintain "* | *" --mode all "* | *" --mode=maintain "* | *" --mode=all "*) cat "$FAKE_DIR/maintain-log.txt" ;;
esac
exec sleep 30
FAKE
cat >"$S3T/bin/aws" <<'FAKE'
#!/usr/bin/env bash
case " $* " in
  *" head-object "*" --key sys/tenancy "*)
    # FAKE_UNPINNED: a fresh bucket with no marker until a server has started.
    if [ -n "${FAKE_HEAD_DENIED:-}" ]; then echo "An error occurred (403) when calling the HeadObject operation: Forbidden" >&2; exit 254; fi
    if [ -n "${FAKE_UNPINNED:-}" ] && [ ! -e "$FAKE_DIR/tenancy-pinned" ]; then echo "An error occurred (404) when calling the HeadObject operation: Not Found" >&2; exit 254; fi ;;
  *" list-objects-v2 "*) cat "$FAKE_LISTING" ;;
esac
exit 0
FAKE
chmod +x "$S3T/ravel-cli" "$S3T/ravel-server" "$S3T/bin/aws" "$S3T"/adapter/*
printf 'k3y\n' >"$S3T/key"
printf '{}\n' >"$S3T/empty-listing.json"
printf 'PAR1' >"$S3T/slices/part_000.parquet"
printf 'PAR1' >"$S3T/slices/part_001.parquet"
printf 'PAR1' >"$S3T/slices/part_002.parquet"
RESOLVED_LINE='2026-12-21T00:00:00.000000Z  INFO ravel_server::config: performance default resolved setting="rlog_l1_part_memory_target_bytes" value=268435456 source="derived" count_index_build=true count_index_deduction_bytes=671088640'
PUBLISHED_LINE=' INFO ravel_maintain::publish: count index published; the compaction record names it signal=Logs key=t/abc123/l/cidx/0/491000/a.b.cidx size=1 reput=false'
# bucket_json SHARD SEALED WINNING ELIGIBLE [UNSEALED] [STRANDED] [LATE]: one
# bucket of a maintain backlog report.
bucket_json() {
  printf '{"shard":%s,"hour":491000,"sealed":%s,"winning_compaction_records":%s,"eligible_outstanding_rows":%s,"unsealed_rows":%s,"stranded_rows":%s,"late_rows":%s,"tombstoned":false}' \
    "$1" "$2" "$3" "$4" "${5:-0}" "${6:-0}" "${7:-0}"
}
printf '{"head_key":"k","head":{"watermark_hour":491002}}\n' >"$S3T/head.json"

# s3t_reset: a fresh state directory and fake store. The backlog shows one
# bucket compacted and one not yet, then both (two winning records); the
# footprint resolves two L1 objects under the real key layout; the maintain
# log publishes a count index for each of the two outputs.
s3t_reset() {
  rm -rf "$S3T/state"
  rm -f "$S3T"/cli.argv "$S3T"/server.argv "$S3T"/compat-state "$S3T"/backlog-calls "$S3T"/load-clock \
    "$S3T"/backlog-*.json
  mkdir -p "$S3T/state"
  printf '%s\n' "$RESOLVED_LINE" "$PUBLISHED_LINE" "$PUBLISHED_LINE" >"$S3T/maintain-log.txt"
  printf '{"buckets":[%s,%s]}\n' "$(bucket_json 0 true 1 0)" "$(bucket_json 1 true 0 10)" >"$S3T/backlog-1.json"
  printf '{"buckets":[%s,%s]}\n' "$(bucket_json 0 true 1 0)" "$(bucket_json 1 true 1 0)" >"$S3T/backlog-last.json"
  printf '{"total":{"object_count":2,"total_bytes":4567},"objects":[%s,%s]}\n' \
    '{"key":"t/abc123/l/l1/0/491000/a.0000.b.rseg","level":1}' \
    '{"key":"t/abc123/l/l1/1/491000/c.0000.d.rseg","level":1}' >"$S3T/footprint.json"
}
# s3t_run VERB [ARGS...]: the verb from the adapter copy with the fake
# binaries; extra NAME=VALUE settings come from the environment of the call.
# Exit code in RC, stdout in $TMP/out, stderr in $TMP/err.
s3t_run() {
  local verb="$1"
  shift
  RC=0
  # shellcheck disable=SC2031 # PATH is read here, not set: refuse_run's subshell set its own
  env PATH="$S3T/bin:$PATH" FAKE_DIR="$S3T" FAKE_LISTING="${FAKE_LISTING:-$S3T/empty-listing.json}" \
    RAVEL_SB_CLI_BIN="$S3T/ravel-cli" RAVEL_SB_SERVER_BIN="$S3T/ravel-server" RAVEL_SB_TENANT=t \
    RAVEL_SB_SHARDS=2 RAVEL_SB_BUCKET=b RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 \
    RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s RAVEL_SB_STATE_DIR="$S3T/state" \
    RAVEL_SB_SLICES="$S3T/slices" SEARCHBENCH_DATA_DIR="$S3T/slices" RAVEL_SB_SEAL_POLL="${RAVEL_SB_SEAL_POLL:-0}" \
    "$S3T/adapter/$verb" "$@" >"$TMP/out" 2>"$TMP/err" || RC=$?
}
s3t_stop() { RAVEL_SB_STATE_DIR="$S3T/state" "$S3T/adapter/stop" >/dev/null 2>&1; }
# all_keyed FILE: FILE has lines, each carries --tenant-hash-key-file KEY
# and none --tenant-hash-unkeyed.
all_keyed() {
  [ -s "$1" ] || { echo "     no invocation recorded in $1"; return 1; }
  if grep -q -- '--tenant-hash-unkeyed' "$1" || grep -vqF -- "--tenant-hash-key-file $S3T/key" "$1"; then
    echo "     an invocation without --tenant-hash-key-file $S3T/key:"; grep -vF -- "--tenant-hash-key-file $S3T/key" "$1" | head -n 3
    return 1
  fi
}
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[30]]}}'

# Keyed mode: every ravel-cli and ravel-server invocation of every verb.
# Catches: a verb (data-size, the fold, start) that still hard-codes
# --tenant-hash-unkeyed. Each verb's own invocations are checked apart, so a
# verb that made none, or one that missed the flag, fails by name.
s3t_reset
export RAVEL_SB_TENANT_HASH_KEY_FILE="$S3T/key"
s3t_run data-size
check "keyed: data-size exits 0" eq "$RC" 0
check "keyed: every data-size ravel-cli call carries --tenant-hash-key-file" all_keyed "$S3T/cli.argv"
rm -f "$S3T/cli.argv"
s3t_run install
check "keyed: install exits 0" eq "$RC" 0
check "keyed: every install ravel-cli call carries --tenant-hash-key-file" all_keyed "$S3T/cli.argv"
rm -f "$S3T/cli.argv"
# A fresh keyed bucket has no sys/tenancy, and ravel-cli refuses a key there:
# install pins the tenancy with one server start after qualify. Catches: an
# install that measures the tenant through ravel-cli (refused on a real
# store), one that never starts the server, and one that pins a bucket that
# already holds tenant data.
rm -f "$S3T/server.argv" "$S3T/tenancy-pinned"
FAKE_UNPINNED=1 s3t_run install
check "keyed: install on an unpinned empty bucket exits 0" eq "$RC" 0
check "keyed: install on an unpinned bucket starts the server once to pin the tenancy" \
  eq "$(grep -c -- '--mode query' "$S3T/server.argv")" 1
check "keyed: install on an unpinned bucket never asks ravel-cli to resolve the tenant" \
  eval '! grep -q "tenancy resolve" "$S3T/cli.argv"'
check "keyed: install stamps the pinned tenancy" grep -q ' tenancy pinned keyed$' "$S3T/state/stamps.log"
"$S3T/adapter/stop" >/dev/null 2>&1 || true
rm -f "$S3T/cli.argv" "$S3T/server.argv" "$S3T/tenancy-pinned"
printf '{"Contents":[{"Key":"t/abc/l/x"}]}\n' >"$S3T/listing-t.json"
FAKE_UNPINNED=1 FAKE_LISTING="$S3T/listing-t.json" s3t_run install
check "keyed: install refuses an unpinned bucket that holds tenant data, and starts no server" \
  eval '[ "$RC" = 1 ] && grep -q "has tenant data under t/ but no sys/tenancy marker" "$TMP/err" && [ ! -s "$S3T/server.argv" ]'
# Catches: an emptiness check that reads a listing printing nothing as tenant
# data (data-size documents that output for an empty prefix).
"$S3T/adapter/stop" >/dev/null 2>&1 || true
rm -f "$S3T/cli.argv" "$S3T/server.argv" "$S3T/tenancy-pinned"
: >"$S3T/listing-blank.json"
FAKE_UNPINNED=1 FAKE_LISTING="$S3T/listing-blank.json" s3t_run install
check "keyed: install reads a listing that prints nothing as an empty bucket" eq "$RC" 0
"$S3T/adapter/stop" >/dev/null 2>&1 || true
# Catches: every head-object failure read as "marker absent".
rm -f "$S3T/cli.argv" "$S3T/server.argv" "$S3T/tenancy-pinned"
FAKE_HEAD_DENIED=1 s3t_run install
check "keyed: install dies on a denied sys/tenancy HEAD, naming it, and starts no server" \
  eval '[ "$RC" = 1 ] && grep -q "cannot read s3://.*/sys/tenancy: .*403" "$TMP/err" && [ ! -s "$S3T/server.argv" ]'
# Catches: a key file checked only after the server is stopped and the state
# directory cleared.
rm -f "$S3T/tenancy-pinned"
printf 'keep\n' >"$S3T/state/window.json"
RAVEL_SB_TENANT_HASH_KEY_FILE="$S3T/no-such-key" FAKE_UNPINNED=1 s3t_run install
check "keyed: install refuses an unreadable key file before it clears the state directory" \
  eval '[ "$RC" = 1 ] && grep -q "is not a readable file" "$TMP/err" && [ -s "$S3T/state/window.json" ]'
rm -f "$S3T/cli.argv" "$S3T/tenancy-pinned"
s3t_run compat-setup
check "keyed: compat-setup exits 0" eq "$RC" 0
check "keyed: every compat-setup ravel-cli call carries --tenant-hash-key-file" all_keyed "$S3T/cli.argv"
rm -f "$S3T/cli.argv"
printf '%s\n' 1767225600 >"$S3T/clock"
RAVEL_SB_TEST_CLOCK="$S3T/clock" FAKE_ROWS=10 s3t_run load-paced
check "keyed: load-paced exits 0" eq "$RC" 0
check "keyed: every load-paced ravel-cli call carries --tenant-hash-key-file" all_keyed "$S3T/cli.argv"
rm -f "$S3T/cli.argv"
s3t_run start-maintain
check "keyed: start-maintain exits 0" eq "$RC" 0
check "keyed: every start-maintain ravel-cli call (backlog, fold) carries --tenant-hash-key-file" all_keyed "$S3T/cli.argv"
check "keyed: start-maintain ran the fold" grep -q -- 'catalog fold --tenant t --shards 2 --signal logs --writers-stopped' "$S3T/cli.argv"
check "keyed: both servers start-maintain launched (maintain, then query) carry --tenant-hash-key-file" \
  eval '[ "$(wc -l <"$S3T/server.argv" | tr -d " ")" = 2 ] && all_keyed "$S3T/server.argv"'
s3t_stop
rm -f "$S3T/cli.argv" "$S3T/server.argv"
FAKE_LISTING="$S3T/empty-listing.json" s3t_run stamps after
check "keyed: stamps exits 0" eq "$RC" 0
check "keyed: every stamps ravel-cli call carries --tenant-hash-key-file" all_keyed "$S3T/cli.argv"
check "stamps: compat_status lists every family at its version after compat-setup" \
  grep -qx 'compat_status=rlog:1,compaction-record:3,rewrite-record:2,didx:1' "$TMP/out"
# load runs the compaction loop, the fold, stop and start.
rm -rf "$S3T/state"; mkdir -p "$S3T/state"; printf 'tok' >"$S3T/state/token"
rm -f "$S3T/cli.argv" "$S3T/server.argv"
FAKE_ROWS=10 s3t_run load
check "keyed: load exits 0" eq "$RC" 0
check "keyed: every load ravel-cli call (declare, load, compact, fold) carries --tenant-hash-key-file" \
  eval 'all_keyed "$S3T/cli.argv" && grep -q "maintain compact-tenant" "$S3T/cli.argv" && grep -q "catalog fold" "$S3T/cli.argv"'
check "keyed: the server load restarts (start) carries --tenant-hash-key-file" all_keyed "$S3T/server.argv"
s3t_stop
# A relative key file reaches the server, which runs from the state
# directory, as an absolute path.
rm -f "$S3T/server.argv"
RC=0
(cd "$S3T" && RAVEL_SB_TENANT_HASH_KEY_FILE=key s3t_run start && exit "$RC") || RC=$?
check "keyed: start with a relative key file passes it as an absolute path" \
  eval '[ "$RC" = 0 ] && all_keyed "$S3T/server.argv"'
s3t_stop
RAVEL_SB_TENANT_HASH_KEY_FILE="$S3T/nosuch" s3t_run data-size
check "keyed: an unreadable key file is refused, naming it" \
  eval '[ "$RC" = 1 ] && grep -q "RAVEL_SB_TENANT_HASH_KEY_FILE is not a readable file" "$TMP/err"'
unset RAVEL_SB_TENANT_HASH_KEY_FILE
rm -f "$S3T/cli.argv"
s3t_run data-size
check "unkeyed: without the key file data-size passes --tenant-hash-unkeyed" \
  eq "$(cat "$S3T/cli.argv")" "--store s3 --tenant-hash-unkeyed tenancy resolve t"
export RAVEL_SB_TENANT_HASH_KEY_FILE="$S3T/key"

# compat-setup: init, then the activations in ADR-5255 decision 6's order.
compat_calls() { grep -o 'compat .*' "$S3T/cli.argv" | sed 's/ --pre-baseline-processes-terminated --writer-roles-can-read-compat/ +attest/'; }
s3t_reset
s3t_run compat-setup
check "compat-setup: exits 0 and prints compat status" \
  eval '[ "$RC" = 0 ] && grep -qx "  didx: active_write_version=1" "$TMP/out"'
check "compat-setup: status, init, then compaction-record 2 and 3, rewrite-record 2 and didx 1, each attested, then status" \
  eq "$(compat_calls | paste -sd'|' -)" \
  "compat status --json|compat init --json|compat status --json|compat activate --family compaction-record --version 2 +attest|compat activate --family compaction-record --version 3 +attest|compat activate --family rewrite-record --version 2 +attest|compat activate --family didx --version 1 +attest|compat status --json|compat status"
s3t_reset
FAKE_INIT_CR=2 s3t_run compat-setup
check "compat-setup: compaction-record left at 2 by init gets no second activation to 2" \
  eval '[ "$RC" = 0 ] && ! grep -q "compaction-record --version 2" "$S3T/cli.argv" && grep -q "compaction-record --version 3" "$S3T/cli.argv"'
# Catches: a setup that trusts the activation exit codes alone.
s3t_reset
FAKE_COMPAT_DROP=didx s3t_run compat-setup
check "compat-setup: a final status missing didx fails, naming it" \
  eval '[ "$RC" = 1 ] && grep -q "didx is active at none, not 1" "$TMP/err"'
s3t_reset
FAKE_FAIL_MATCH='--family rewrite-record' s3t_run compat-setup
check "compat-setup: a failing activation stops the sequence there and fails, naming the step" \
  eval '[ "$RC" = 1 ] && grep -q "step activate-rewrite-record-2 failed" "$TMP/err" && ! grep -q -- "--family didx" "$S3T/cli.argv"'
s3t_reset
printf '1 0 0\n' >"$S3T/compat-state"
s3t_run compat-setup
check "compat-setup: a store whose sys/compat exists is refused before init" \
  eval '[ "$RC" = 1 ] && grep -q "already exists" "$TMP/err" && ! grep -q "compat init" "$S3T/cli.argv"'
s3t_reset
RC=0
(unset RAVEL_SB_TENANT_HASH_KEY_FILE; s3t_run compat-setup; exit "$RC") || RC=$?
check "compat-setup: refuses without RAVEL_SB_TENANT_HASH_KEY_FILE and calls nothing" \
  eval '[ "$RC" = 1 ] && grep -q RAVEL_SB_TENANT_HASH_KEY_FILE "$TMP/err" && [ ! -e "$S3T/cli.argv" ]'

# load-paced: one slice per wall-clock hour, on the test clock. The first
# slice starts at 50 minutes into hour H and takes 100 s; each later slice
# starts at the next hour boundary plus the 120 s margin.
H=491000
s3t_reset
printf '%s\n' $((H * 3600 + 3000)) >"$S3T/clock"
RAVEL_SB_TEST_CLOCK="$S3T/clock" FAKE_LOAD_SECS=100 FAKE_ROWS=10 s3t_run load-paced
check "load-paced: exits 0" eq "$RC" 0
# Catches: slices loaded back to back, or a wait to the boundary with no
# margin (starts at ...3600 rather than ...3720).
check "load-paced: slices start at H:50:00, H+1:02:00 and H+2:02:00 by the test clock" \
  eq "$(paste -sd' ' "$S3T/load-clock")" "$((H * 3600 + 3000)) $(((H + 1) * 3600 + 120)) $(((H + 2) * 3600 + 120))"
check "load-paced: each slice's ingest hour follows the previous one's" \
  eq "$(jq -c '[.slices[] | (.start / 3600 | floor)]' "$S3T/state/load-paced.json" 2>/dev/null)" "[$H,$((H + 1)),$((H + 2))]"
check "load-paced: runs no compaction and no fold" \
  eval '! grep -qE "maintain compact|catalog fold" "$S3T/cli.argv"'
check "load-paced: declares the columns with the key index before the first load" \
  eq "$(grep -oE '(typed-attr-column set t --from-mapping [^ ]+ --key-index service.name --readers-rolled-out|load --parquet)' "$S3T/cli.argv" | sed 's/ --from-mapping [^ ]*//' | paste -sd'|' -)" \
  "typed-attr-column set t --key-index service.name --readers-rolled-out|load --parquet|load --parquet|load --parquet"
check "load-paced: load-paced.json records 30 rows written and the window ends an hour past the last slice" \
  eval '[ "$(jq -c "[.rows_written, .rows_expected]" "$S3T/state/load-paced.json")" = "[30,30]" ] \
    && [ "$(jq -c .end "$S3T/state/window.json")" = "$(((H + 2) * 3600 + 220 + 3600))" ]'
s3t_reset
printf '%s\n' $((H * 3600 + 3000)) >"$S3T/clock"
RAVEL_SB_TEST_CLOCK="$S3T/clock" FAKE_LOAD_SECS=100 FAKE_ROWS=10 FAKE_FOOTER_ROWS=31 s3t_run load-paced
check "load-paced: a rows_written total short of the footers fails" \
  eval '[ "$RC" = 1 ] && grep -q "wrote 30 rows; the Parquet footers declare 31" "$TMP/err"'
s3t_reset
printf '{"Contents":[{"Key":"t/abc123/config","Size":99}]}\n' >"$S3T/nonempty-listing.json"
FAKE_LISTING="$S3T/nonempty-listing.json" s3t_run load-paced
check "load-paced: a non-empty tenant is refused before any write" \
  eval '[ "$RC" = 1 ] && grep -q "already holds 99 bytes" "$TMP/err" && [ "$(grep -vc "tenancy resolve" "$S3T/cli.argv")" = 0 ]'
# Catches: a load-paced that only records a slice whose load runs past its
# hour. The first slice starts at H:50:00 and takes 700 s, ending at
# H+1:01:40.
s3t_reset
printf '%s\n' $((H * 3600 + 3000)) >"$S3T/clock"
RAVEL_SB_TEST_CLOCK="$S3T/clock" FAKE_LOAD_SECS=700 FAKE_ROWS=10 s3t_run load-paced
check "load-paced: a slice whose load ends in the next hour fails after recording it, and loads no further slice" \
  eval '[ "$RC" = 1 ] && grep -q "slice 1 ran from $((H * 3600 + 3000)) to $(((H + 1) * 3600 + 100)), past the end of its ingest hour $H" "$TMP/err" \
    && grep -q "load-paced slice=1 .* start_hour=$H end_hour=$((H + 1)) " "$S3T/state/stamps.log" \
    && [ "$(grep -c "load --parquet" "$S3T/cli.argv")" = 1 ]'
check "load-paced: the hour-crossing failure tells the operator to rerun on a fresh, empty bucket" \
  grep -qF "rerun from compat-setup on a fresh, empty bucket" "$TMP/err"
s3t_reset
printf '%s\n' $((H * 3600)) >"$S3T/clock"
RC=0
(unset RAVEL_SB_TENANT_HASH_KEY_FILE; RAVEL_SB_TEST_CLOCK="$S3T/clock" s3t_run load-paced; exit "$RC") || RC=$?
check "load-paced: refuses without RAVEL_SB_TENANT_HASH_KEY_FILE and calls nothing" \
  eval '[ "$RC" = 1 ] && grep -q "RAVEL_SB_TENANT_HASH_KEY_FILE is not set" "$TMP/err" && [ ! -e "$S3T/cli.argv" ]'

# start-maintain: the server compacts, the adapter waits, folds, counts.
# s3t_sm_prep [LOG_LINE]: s3t_reset plus load-paced's state files, with
# LOG_LINE appended to the maintain log. s3t_sm_run: start-maintain on the
# test clock. s3t_start_maintain [LOG_LINE]: both.
s3t_sm_prep() {
  s3t_reset
  printf '{"rows_written":30}\n' >"$S3T/state/load-paced.json"
  printf '{"start":1758585600,"end":1796744503}\n' >"$S3T/state/window.json"
  printf 'tok' >"$S3T/state/token"
  [ -z "${1:-}" ] || printf '%s\n' "$1" >>"$S3T/maintain-log.txt"
  printf '%s\n' 1767225600 >"$S3T/clock"
}
s3t_sm_run() { RAVEL_SB_TEST_CLOCK="$S3T/clock" s3t_run start-maintain; }
s3t_start_maintain() {
  s3t_sm_prep "${1:-}"
  s3t_sm_run
}
s3t_start_maintain
check "start-maintain: exits 0 once every bucket is sealed and compacted" eq "$RC" 0
check "start-maintain: prints the server's rlog_l1_part_memory_target_bytes resolved line" \
  grep -qxF "$RESOLVED_LINE" "$TMP/out"
check "start-maintain: launches the server in --mode maintain with --count-index-build" \
  eval 'head -n 1 "$S3T/server.argv" | grep -q -- "--count-index-build.*--mode maintain"'
# Catches: a maintain server started without --maintain-key-file, which a
# real ravel-server --mode maintain refuses at startup (ADR-3130).
check "start-maintain: passes a --maintain-key-file holding one 64-hex-character key" \
  eval 'k="$(head -n 1 "$S3T/server.argv" | sed -n "s/.*--maintain-key-file \([^ ]*\).*/\1/p")"; [ -n "$k" ] && grep -qxE "[0-9a-f]{64}" "$k"'
check "start-maintain: the count check's query server gets no --maintain-key-file" \
  eval '! grep -- "--mode query" "$S3T/server.argv" | grep -q -- "--maintain-key-file"'
check "start-maintain: polls the backlog until the second report shows every bucket done" \
  eq "$(grep -c 'maintain backlog --tenant t --signal logs --json' "$S3T/cli.argv")" 2
check "start-maintain: folds with --writers-stopped after the last poll" \
  eq "$(grep -oE 'maintain backlog|catalog fold .*--writers-stopped' "$S3T/cli.argv" | tail -n 1)" "catalog fold --tenant t --shards 2 --signal logs --writers-stopped"
check "start-maintain: stamps.log records outputs_total and the published and scatter counts it was checked against" \
  grep -q ' maintain compacted buckets=2 polls=2 outputs_total=2 outputs_index_published=2 outputs_route_scatter=0$' "$S3T/state/stamps.log"
check "start-maintain: checks the footprint for live L0 after the fold" \
  eq "$(grep -oE 'catalog fold|rlog footprint' "$S3T/cli.argv" | paste -sd'|' -)" "catalog fold|rlog footprint"
s3t_stop
# Issue #5425. sm_argv_case NAME EXTRA OWN QUERY_EXTRA: start-maintain with
# RAVEL_SB_SERVER_EXTRA_FLAGS=EXTRA runs through its count check, and the whole
# argv of both servers is compared. OWN is the maintain-only flags the adapter
# adds itself, QUERY_EXTRA what the query server gets of EXTRA.
# Catches: extra flags passed to ./start whole (it refuses the mode after the
# compaction), a flag stripped with its value left behind, the flags stripped
# from the maintain server too, an unrelated flag dropped, and a flag passed
# twice, which ravel-server refuses.
sm_argv_case() {
  local name="$1" extra="$2" own="$3" query_extra="$4" common tries=0
  s3t_sm_prep
  RAVEL_SB_SERVER_EXTRA_FLAGS="$extra" s3t_sm_run
  # start can return before the launched fake server has written its argv.
  while [ "$RC" = 0 ] && [ "$(wc -l <"$S3T/server.argv")" -lt 2 ] && [ "$tries" -lt 100 ]; do
    tries=$((tries + 1))
    sleep 0.1
  done
  s3t_stop
  common="--store s3 --tenant-hash-key-file $S3T/key --shards 2"
  check "start-maintain extra flags, $name: exits 0 with two servers launched" \
    eq "$RC $(wc -l <"$S3T/server.argv" | tr -d ' ')" "0 2"
  check "start-maintain extra flags, $name: the maintain server's argv" \
    eq "$(sed -n 1p "$S3T/server.argv")" \
    "$common --listen-http 127.0.0.1:$RAVEL_SB_HTTP_PORT${own:+ $own}${extra:+ $extra}"
  check "start-maintain extra flags, $name: the query server's argv" \
    eq "$(sed -n 2p "$S3T/server.argv")" \
    "$common --tenant-token-file $S3T/state/tenant-tokens --listen-http 127.0.0.1:$RAVEL_SB_HTTP_PORT --cache-max-bytes 1073741824 --cache-admit tail --decoded-cache-max-bytes 0 --count-index-reads=false --mode query${query_extra:+ $query_extra}"
}
SM_KEY="--maintain-key-file $S3T/state/maintain.key"
sm_argv_case "none" "" "--count-index-build --mode maintain $SM_KEY" ""
sm_argv_case "--mode maintain and an unrelated flag" "--mode maintain --store-get-concurrency 4" \
  "--count-index-build $SM_KEY" "--store-get-concurrency 4"
sm_argv_case "every maintain-only flag as '--flag value'" \
  "--store-get-concurrency 4 --mode all --count-index-build true --maintain-key-file $S3T/key --sql-partition-count 8" \
  "" "--store-get-concurrency 4 --sql-partition-count 8"
sm_argv_case "every maintain-only flag as '--flag=value'" \
  "--mode=maintain --count-index-build=true --store-get-concurrency=4 --maintain-key-file=$S3T/key" \
  "" "--store-get-concurrency=4"
# Catches: the flag after a --count-index-build with no value taken as its value.
sm_argv_case "--count-index-build with no value" "--count-index-build --store-get-concurrency 4" \
  "--mode maintain $SM_KEY" "--store-get-concurrency 4"

# sm_refuse_case NAME EXTRA MESSAGE: refused with MESSAGE, nothing launched.
sm_refuse_case() {
  s3t_sm_prep
  RAVEL_SB_SERVER_EXTRA_FLAGS="$2" s3t_sm_run
  check "start-maintain: refuses $1 in the extra flags and launches nothing" \
    eval '[ "$RC" = 1 ] && grep -qF -- "'"$3"'" "$TMP/err" && [ ! -e "$S3T/server.argv" ]'
  s3t_stop
}
sm_refuse_case "a relative --maintain-key-file" "--maintain-key-file key" "not an absolute path of a readable file: key"
sm_refuse_case "a trailing --maintain-key-file" "--maintain-key-file" "ends in '--maintain-key-file' with no value"
sm_refuse_case "two --maintain-key-file flags" "--maintain-key-file $S3T/key --maintain-key-file=$S3T/key" "--maintain-key-file 2 times"
sm_refuse_case "two --count-index-build flags" "--count-index-build --count-index-build=true" "--count-index-build 2 times"
RAVEL_SB_MAINTAIN_KEY_FILE="$S3T/key" \
  sm_refuse_case "--maintain-key-file beside RAVEL_SB_MAINTAIN_KEY_FILE" "--maintain-key-file $S3T/key" "give the key file once"
# Catches: RAVEL_SB_MAINTAIN_KEY_FILE ignored, or passed to the query server.
s3t_sm_prep
printf '%064d\n' 7 >"$S3T/mkey"
RAVEL_SB_MAINTAIN_KEY_FILE="$S3T/mkey" s3t_sm_run
check "start-maintain: RAVEL_SB_MAINTAIN_KEY_FILE reaches the maintain server and not the query server" \
  eval '[ "$RC" = 0 ] && head -n 1 "$S3T/server.argv" | grep -q -- "--maintain-key-file $S3T/mkey" && ! grep -- "--mode query" "$S3T/server.argv" | grep -q -- "--maintain-key-file"'
s3t_stop
# Catches: a done check that ignores outputs without a published index. Two
# winning records, one published count index: the other built none
# (share_too_small or tokenizer) and logged nothing.
s3t_sm_prep
printf '%s\n' "$RESOLVED_LINE" "$PUBLISHED_LINE" >"$S3T/maintain-log.txt"
s3t_sm_run
check "start-maintain: published below outputs_total fails before the fold" \
  eval '[ "$RC" = 1 ] && grep -q "of 2 compaction outputs (winning records in .*), 1 published a count index (0 took the scatter route)" "$TMP/err" \
    && ! grep -q "catalog fold" "$S3T/cli.argv"'
s3t_stop
# Catches: a check that counts a scatter output as done without its index.
# The scatter route builds and publishes the index like every route, so a
# scatter line does not stand in for a published line.
s3t_sm_prep
printf '%s\n' "$RESOLVED_LINE" "$PUBLISHED_LINE" \
  ' INFO ravel_maintain::rlog::scatter: scatter route built the unit signal=Logs shard=1' >"$S3T/maintain-log.txt"
s3t_sm_run
check "start-maintain: a scatter output with no published index fails before the fold" \
  eval '[ "$RC" = 1 ] && grep -q "of 2 compaction outputs (winning records in .*), 1 published a count index (1 took the scatter route)" "$TMP/err" \
    && ! grep -q "catalog fold" "$S3T/cli.argv"'
s3t_stop
s3t_sm_prep
printf '%s\n' "$RESOLVED_LINE" "$PUBLISHED_LINE" "$PUBLISHED_LINE" \
  ' INFO ravel_maintain::rlog::scatter: scatter route built the unit signal=Logs shard=1' >"$S3T/maintain-log.txt"
s3t_sm_run
check "start-maintain: two published indexes of two outputs, one on the scatter route, passes" eq "$RC" 0
check "start-maintain: with RAVEL_SB_MIN_INDEXED_OUTPUTS unset, prints the published count and the scatter route's share" \
  grep -qF "RAVEL_SB_MIN_INDEXED_OUTPUTS is unset, so only 1 published index is required: 2 of 2 outputs published an index (1 took the scatter route)" "$TMP/err"
s3t_stop
# Catches: a done check that passes when every output took the scatter route,
# so no count index exists and every query scans.
s3t_sm_prep
printf '%s\n' "$RESOLVED_LINE" \
  ' INFO ravel_maintain::rlog::scatter: scatter route built the unit signal=Logs shard=0' \
  ' INFO ravel_maintain::rlog::scatter: scatter route built the unit signal=Logs shard=1' >"$S3T/maintain-log.txt"
s3t_sm_run
check "start-maintain: an all-scatter run with no published index fails before the fold" \
  eval '[ "$RC" = 1 ] && grep -q "of 2 compaction outputs (winning records in .*), 0 published a count index (2 took the scatter route)" "$TMP/err" \
    && ! grep -q "catalog fold" "$S3T/cli.argv"'
s3t_stop
s3t_sm_prep
printf '%s\n' "$RESOLVED_LINE" "$PUBLISHED_LINE" "$PUBLISHED_LINE" >"$S3T/maintain-log.txt"
RAVEL_SB_MIN_INDEXED_OUTPUTS=3 s3t_sm_run
check "start-maintain: fewer published indexes than RAVEL_SB_MIN_INDEXED_OUTPUTS fails" \
  eval '[ "$RC" = 1 ] && grep -q "requires at least 3" "$TMP/err"'
s3t_stop
# Catches: a done check that ignores late_rows. Both buckets are otherwise
# done on the first poll.
s3t_sm_prep
printf '{"buckets":[%s,%s]}\n' "$(bucket_json 0 true 1 0)" "$(bucket_json 1 true 1 0 0 0 7)" >"$S3T/backlog-1.json"
s3t_sm_run
check "start-maintain: late_rows above 0 fails at that poll and folds nothing" \
  eval '[ "$RC" = 1 ] && grep -q "maintain backlog reports 7 late row(s) (poll 1)" "$TMP/err" \
    && [ "$(cat "$S3T/backlog-calls")" = 1 ] && ! grep -q "catalog fold" "$S3T/cli.argv" && [ ! -e "$S3T/state/server.pid" ]'
s3t_stop
s3t_sm_prep
printf '{"total":{"object_count":3,"total_bytes":4567},"objects":[%s,%s,%s]}\n' \
  '{"key":"t/abc123/l/l0/0/w.1.1.aa.rlog","level":0}' \
  '{"key":"t/abc123/l/l1/0/491000/a.0000.b.rseg","level":1}' \
  '{"key":"t/abc123/l/l1/1/491000/c.0000.d.rseg","level":1}' >"$S3T/footprint.json"
s3t_sm_run
check "start-maintain: a live L0 object after the fold fails before the count" \
  eval '[ "$RC" = 1 ] && grep -q "after the fold the catalog still resolves 1 L0 object(s)" "$TMP/err" \
    && grep -q "catalog fold" "$S3T/cli.argv" && ! grep -q "maintain count" "$S3T/state/stamps.log"'
s3t_stop
# Catches: a grep error on the log (exit 2) read as a clean log. The fake
# ravel-cli removes the server log on each backlog poll.
s3t_sm_prep
FAKE_RM_LOG=1 s3t_sm_run
check "start-maintain: a server log that cannot be read fails, stops the server and folds nothing" \
  eval '[ "$RC" = 1 ] && grep -q "cannot read the server log" "$TMP/err" \
    && [ ! -e "$S3T/state/server.pid" ] && ! grep -q "catalog fold" "$S3T/cli.argv"'
s3t_stop
# Catches: zero buckets polled for the whole wait. The wait is 600 s of test
# clock at a 60 s poll, so a poller makes 11 calls; the check makes 1.
s3t_sm_prep
printf '{"buckets":[]}\n' >"$S3T/backlog-1.json"
RAVEL_SB_SEAL_POLL=60 RAVEL_SB_MAINTAIN_WAIT=600 s3t_sm_run
check "start-maintain: a backlog with no bucket fails on the first poll" \
  eval '[ "$RC" = 1 ] && grep -q "maintain backlog reports no bucket for tenant t (poll 1)" "$TMP/err" \
    && [ "$(cat "$S3T/backlog-calls")" = 1 ] && [ ! -e "$S3T/state/server.pid" ]'
s3t_stop
# A bucket that is never done keeps start-maintain polling until the wait
# runs out on the test clock: polls at 0, 60, ..., 600 s, the 11th fails.
for undone in 'unsealed:1 false 0 0 10 0' 'no winning record:1 true 0 10 0 0' 'stranded rows:1 true 1 0 0 5'; do
  name="${undone%%:*}"
  read -r -a b <<<"${undone#*:}"
  s3t_sm_prep
  printf '{"buckets":[%s,%s]}\n' "$(bucket_json 0 true 1 0)" "$(bucket_json "${b[@]}")" >"$S3T/backlog-last.json"
  rm -f "$S3T/backlog-1.json"
  RAVEL_SB_SEAL_POLL=60 RAVEL_SB_MAINTAIN_WAIT=600 s3t_sm_run
  check "start-maintain: a bucket with $name keeps it polling for the whole wait, then fails" \
    eval '[ "$RC" = 1 ] && grep -q "buckets not all sealed and compacted after 600s (1 of 2)" "$TMP/err" \
      && [ "$(cat "$S3T/backlog-calls")" = 11 ] && [ "$(cat "$S3T/clock")" = $((1767225600 + 600)) ] \
      && ! grep -q "catalog fold" "$S3T/cli.argv"'
  s3t_stop
done
# Catches: a start-maintain that ignores the server log. Each line is one
# the server writes (ravel-maintain publish.rs, rlog.rs, compact.rs).
for failure in \
  ' WARN ravel_maintain::publish: count index not published; the compaction record is published without it signal=Logs shard=0 ingest_hour_bucket=491000 reason=didx_inactive' \
  ' WARN ravel_maintain::rlog: count index abandoned for this compaction output, erasure rewrite output or force-2 re-encode output; the output is published without it reason=block_geometry' \
  ' WARN ravel_maintain::publish: count index named by the compaction record and not confirmed present signal=Logs shard=0 ingest_hour_bucket=491000 key=t/abc123/l/cidx/0/491000/a.b.cidx size=10 reason=head_failed' \
  ' WARN ravel_maintain::publish: compaction run exceeded max_compaction_lifetime; abandoning without publish' \
  ' WARN ravel_maintain::compact: compaction admitted a unit whose estimate passes the admission limit even with the whole merge budget, because no other unit is running; the after-plan and deadline checks abandon it if it cannot publish inside max_compaction_lifetime'; do
  s3t_start_maintain "$failure"
  check "start-maintain: fails on [${failure:0:60}...], stops the server and folds nothing" \
    eval '[ "$RC" = 1 ] && grep -q "count-index or compaction failure line" "$TMP/err" \
      && [ ! -e "$S3T/state/server.pid" ] && ! grep -q "catalog fold" "$S3T/cli.argv"'
  s3t_stop
done
s3t_reset
printf '%s\n' "${RESOLVED_LINE/count_index_build=true/count_index_build=false}" >"$S3T/maintain-log.txt"
printf '{"rows_written":30}\n' >"$S3T/state/load-paced.json"
printf '{"start":1,"end":2}\n' >"$S3T/state/window.json"
s3t_run start-maintain
check "start-maintain: a server whose resolved line shows count_index_build=false fails" \
  eval '[ "$RC" = 1 ] && grep -q "count_index_build=true" "$TMP/err"'
s3t_stop
s3t_reset
printf '{"rows_written":30}\n' >"$S3T/state/load-paced.json"
printf '{"start":1,"end":2}\n' >"$S3T/state/window.json"
RAVEL_SB_SERVER_EXTRA_FLAGS='--mode query' s3t_run start-maintain
check "start-maintain: refuses --mode query in the extra flags and launches nothing" \
  eval '[ "$RC" = 1 ] && grep -q "only --mode maintain or --mode all" "$TMP/err" && [ ! -e "$S3T/server.argv" ]'
RAVEL_SB_SERVER_EXTRA_FLAGS='--mode all --disable-maintenance' s3t_run start-maintain
check "start-maintain: refuses --disable-maintenance in the extra flags and launches nothing" \
  eval '[ "$RC" = 1 ] && grep -q "disable-maintenance" "$TMP/err" && [ ! -e "$S3T/server.argv" ]'
# Catches: a count check that is skipped or compares against the footers'
# rows rather than the rows load-paced wrote.
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[29]]}}'
s3t_start_maintain
check "start-maintain: a count that differs from the rows load-paced wrote fails" \
  eval '[ "$RC" = 1 ] && grep -q "answers 29; load-paced wrote 30" "$TMP/err"'
s3t_stop
respond 200 '{"status":"success","data":{"columns":[{"name":"count(*)","type":"Int64"}],"rows":[[30]]}}'

# stamps: each key exactly once, values from the store and the server log.
# The fixture uses the real key layout (docs/catalog-and-mvcc.md): the logs
# signal's segment is l, and the metrics cidx and del keys must not count.
# Catches: a stamps grep on a logs/ segment, which counts 0 here.
s3t_reset
cat >"$S3T/stamps-listing.json" <<'EOF'
{"Contents":[{"Key":"t/abc123/l/l0/0/w.1.1.aa.rlog","Size":1},
 {"Key":"t/abc123/l/cidx/0/491000/a.b.cidx","Size":1},
 {"Key":"t/abc123/l/cidx/1/491000/c.d.cidx","Size":1},
 {"Key":"t/abc123/l/del/r1.dreq","Size":1},
 {"Key":"t/abc123/l/del/r1.done","Size":1},
 {"Key":"t/abc123/l/del/r2.dreq","Size":1},
 {"Key":"t/abc123/m/cidx/0/491000/e.f.cidx","Size":1},
 {"Key":"t/abc123/m/del/r3.dreq","Size":1}]}
EOF
printf '{"total":{"object_count":3,"total_bytes":4567},"objects":[%s,%s,%s]}\n' \
  '{"key":"t/abc123/l/l0/0/w.1.1.aa.rlog","level":0}' \
  '{"key":"t/abc123/l/l1/0/491000/a.0000.b.rseg","level":1}' \
  '{"key":"t/abc123/l/l1/1/491000/c.0000.d.rseg","level":1}' >"$S3T/footprint.json"
rm -f "$S3T/backlog-1.json"
printf '{"buckets":[%s,%s]}\n' "$(bucket_json 0 true 1 0)" "$(bucket_json 1 true 2 0)" >"$S3T/backlog-last.json"
STAMP_KEYS="stamp_phase objects l0_objects live_objects live_bytes cidx_objects pending_erasure fold_watermark outputs_total server_log outputs_route_scatter outputs_index_published outputs_index_not_published outputs_index_abandoned outputs_not_published_by_reason compat_status test_clock"
once_each() {
  local k n
  for k in $STAMP_KEYS; do
    n="$(grep -c "^$k=" "$TMP/out")"
    [ "$n" = 1 ] || { echo "     $k appears $n times"; return 1; }
  done
  [ "$(wc -l <"$TMP/out" | tr -d ' ')" = "$(wc -w <<<"$STAMP_KEYS" | tr -d ' ')" ] || { echo "     extra lines"; return 1; }
}
FAKE_LISTING="$S3T/stamps-listing.json" s3t_run stamps before
check "stamps before: exits 0" eq "$RC" 0
check "stamps before: prints each key exactly once" once_each
check "stamps before: with no maintain server log every output count is 0" \
  eq "$(grep -E '^(server_log|outputs_[a-z]+_)' "$TMP/out" | paste -sd' ' -)" \
  "server_log=none outputs_route_scatter=0 outputs_index_published=0 outputs_index_not_published=0 outputs_index_abandoned=0 outputs_not_published_by_reason=none"
mkdir -p "$S3T/state"
printf '7\n' >"$S3T/state/maintain.count"
{
  printf '%s\n' "$RESOLVED_LINE"
  printf ' INFO ravel_maintain::rlog::scatter: scatter route built the unit signal=Logs shard=1\n'
  printf ' INFO ravel_maintain::publish: count index published; the compaction record names it key=a size=1 reput=false\n'
  printf ' INFO ravel_maintain::publish: count index published; the compaction record names it key=b size=1 reput=false\n'
  printf ' WARN ravel_maintain::publish: count index not published; the compaction record is published without it signal=Logs shard=0 reason=record_ceiling\n'
} >"$S3T/state/server-7.log"
FAKE_LISTING="$S3T/stamps-listing.json" s3t_run stamps after
check "stamps after: prints each key exactly once" once_each
check "stamps after: store figures" \
  eq "$(grep -E '^(stamp_phase|objects|l0_objects|live_objects|live_bytes|cidx_objects|pending_erasure|fold_watermark|outputs_total)=' "$TMP/out" | paste -sd' ' -)" \
  "stamp_phase=after objects=8 l0_objects=1 live_objects=3 live_bytes=4567 cidx_objects=2 pending_erasure=1 fold_watermark=491002 outputs_total=3"
check "stamps after: outputs by route and reason from the server log" \
  eq "$(grep -E '^outputs_[a-z]+_' "$TMP/out" | paste -sd' ' -)" \
  "outputs_route_scatter=1 outputs_index_published=2 outputs_index_not_published=1 outputs_index_abandoned=0 outputs_not_published_by_reason=record_ceiling:1"
check "stamps after: compat_status=absent on a store with no sys/compat" \
  grep -qx 'compat_status=absent' "$TMP/out"
check "stamps: appends one stamps line per call to stamps.log" \
  eq "$(grep -c ' stamps stamp_phase=' "$S3T/state/stamps.log")" 2
check "stamps: stamps.log carries test_clock=unset and outputs_total when no test clock is set" \
  eval '[ "$(grep -c " stamps stamp_phase=.* outputs_total=3 .* test_clock=unset$" "$S3T/state/stamps.log")" = 2 ]'
printf '%s\n' 1767225600 >"$S3T/clock"
RAVEL_SB_TEST_CLOCK="$S3T/clock" FAKE_LISTING="$S3T/stamps-listing.json" s3t_run stamps after
check "stamps: test_clock=set under RAVEL_SB_TEST_CLOCK, printed and in stamps.log" \
  eval '[ "$RC" = 0 ] && grep -qx "test_clock=set" "$TMP/out" && tail -n 1 "$S3T/state/stamps.log" | grep -q " test_clock=set$"'
# Before the first load the footprint lists no object, so the segment is the
# server's Signal::Logs key prefix, l.
printf '{"total":{"object_count":0,"total_bytes":0},"objects":[]}\n' >"$S3T/footprint.json"
FAKE_LISTING="$S3T/stamps-listing.json" s3t_run stamps before
check "stamps: with no footprint object the logs segment is l and counts the same objects" \
  eval '[ "$RC" = 0 ] && grep -qx "cidx_objects=2" "$TMP/out" && grep -qx "pending_erasure=1" "$TMP/out"'
printf '{"total":{"object_count":1,"total_bytes":1},"objects":[{"key":"t/other/l/l1/0/1/a.0000.b.rseg","level":1}]}\n' >"$S3T/footprint.json"
FAKE_LISTING="$S3T/stamps-listing.json" s3t_run stamps after
check "stamps: a footprint object key outside the tenant's prefix fails" \
  eval '[ "$RC" = 1 ] && grep -q "cannot read the object keys" "$TMP/err"'
printf '{"total":{"object_count":2,"total_bytes":2},"objects":[%s,%s]}\n' \
  '{"key":"t/abc123/l/l1/0/1/a.0000.b.rseg","level":1}' '{"key":"t/abc123/logs/l1/0/1/c.0000.d.rseg","level":1}' >"$S3T/footprint.json"
FAKE_LISTING="$S3T/stamps-listing.json" s3t_run stamps after
check "stamps: footprint object keys that disagree on the signal segment fail" \
  eval '[ "$RC" = 1 ] && grep -q "carry 2 signal segments: l logs" "$TMP/err"'
RC=0
(unset RAVEL_SB_TENANT_HASH_KEY_FILE; s3t_run stamps after; exit "$RC") || RC=$?
check "stamps: refuses without RAVEL_SB_TENANT_HASH_KEY_FILE" \
  eval '[ "$RC" = 1 ] && grep -q "RAVEL_SB_TENANT_HASH_KEY_FILE is not set" "$TMP/err"'
unset RAVEL_SB_TENANT_HASH_KEY_FILE

# --- rounds: cold and warm tries ----------------------------------------------
# The adapter copy with three statements (Q13 is UNSUPPORTED) and fakes of sync
# and sudo that log each call to events. The sudo line records how many servers
# start had launched by then and whether the state directory's server was alive.
awk '/^-- (Q01|Q13|Q68) / { print; getline; print }' "$QUERIES" >"$S3T/adapter/queries.sql"
cat >"$S3T/bin/sync" <<'FAKE'
#!/usr/bin/env bash
echo sync >>"$FAKE_DIR/events"
FAKE
cat >"$S3T/bin/sudo" <<'FAKE'
#!/usr/bin/env bash
alive=no
[ ! -s "$RAVEL_SB_STATE_DIR/server.pid" ] || ! kill -0 "$(cat "$RAVEL_SB_STATE_DIR/server.pid")" || alive=yes
printf 'drop starts=%s alive=%s argv=%s\n' \
  "$(grep -c ' start n=' "$RAVEL_SB_STATE_DIR/stamps.log")" "$alive" "$*" >>"$FAKE_DIR/events"
exit "${FAKE_SUDO_RC:-0}"
FAKE
chmod +x "$S3T/bin/sync" "$S3T/bin/sudo"
# rounds_prep: a fresh loaded state directory and no recorded request.
rounds_prep() {
  s3t_reset
  rm -f "$S3T/events"
  printf '{"start": 1758585600, "end": 1796744503}\n' >"$S3T/state/window.json"
  requests_before="$(requests)"
}
# sent: the statements the stub received since rounds_prep, one tag (or
# SELECT1, start's check) per request, in order.
sent() {
  local i
  for i in $(seq $((requests_before + 1)) "$(requests)"); do
    jq -r '.query | if . == "SELECT 1" then "SELECT1" else ltrimstr("/* ")[0:3] end' "$STUB/request-$i.json"
  done | paste -sd' ' -
}
tries() { grep ' try ' "$1" | sed -E "s/.* try $2.*/$3/" | paste -sd' ' -; }

RD="$TMP/rounds"
rm -rf "$RD"
mkdir -p "$RD"
answer() { # COUNT: the stub's answer to every statement, with countIndex figures
  respond 200 '{"status":"success","data":{"columns":[{"name":"n","type":"Int64"}],"rows":[['"$1"']]},"stats":{"countIndex":'"$COUNT_INDEX"',"phases":[]}}'
}
answer 42
rounds_prep
RAVEL_SB_ROUNDS=2 RAVEL_SB_COUNT_INDEX_READS=true s3t_run rounds "$RD/on"
check "rounds: two rounds of three statements exit 0" eq "$RC" 0
# Catches: a restart once per round (drops at starts=0 and starts=6 only), a
# drop before the stop (alive=yes), and a drop after the start (starts=1).
check "rounds: every cold try syncs, then drops the page cache, with the old server stopped and the cold one not started" \
  eq "$(cat "$S3T/events" 2>/dev/null)" "$(for n in 0 2 4 6 8 10; do
    printf 'sync\ndrop starts=%s alive=no argv=-n sh -c echo 3 >/proc/sys/vm/drop_caches\n' "$n"
  done)"
check "rounds: the restart counter goes up by one before every cold try and equals the cold tries" \
  eq "$(tries "$RD/on/stamps.log" '.* cache_mode=cold .* restarts=([0-9]+) ' '\1' | tr ' ' '\n' | grep -xE '[0-9]+' | paste -sd' ' -)" "1 2 3 4 5 6"
check "rounds: the end stamp's restarts equal the 6 cold tries" \
  grep -q ' rounds end rounds=2 statements=3 restarts=6 failed=0 primes_failed=0$' "$S3T/state/stamps.log"
check "rounds: starts a cold server, then a warm one, for every statement" \
  eq "$(grep ' start n=' "$S3T/state/stamps.log" | sed -E 's/.* cache_mode=([a-z]+) count_index_reads=([a-z]+) .*/\1:\2/' | paste -sd' ' -)" \
  "$(for _ in 1 2 3 4 5 6; do printf 'cold:true warm:true '; done | sed 's/ $//')"
# SELECT1 is start's check, so it marks a new server process. Catches: no
# priming run, and one on another server than the recorded try's.
check "rounds: each statement runs cold, then a restart, the priming run and the warm try on one server; the refused one sends nothing" \
  eq "$(sent)" "$(for _ in 1 2; do printf 'SELECT1 Q01 SELECT1 Q01 Q01 SELECT1 SELECT1 SELECT1 Q68 SELECT1 Q68 Q68 '; done | sed 's/ $//')"
check "rounds: each try's stamp carries the round, statement, cache mode, reads flag, drop and outcome" \
  eq "$(tries "$RD/on/stamps.log" 'round=([0-9]+) tag=(Q[0-9]+) cache_mode=([a-z]+) count_index_reads=([a-z]+) restarts=([0-9]+) drop_caches=([a-z-]+) .* outcome=([a-z]+)' '\1\/\2\/\3\/\4\/\5\/\6\/\7')" \
  "1/Q01/cold/true/1/on/answered 1/Q01/warm/true/1/-/answered 1/Q13/cold/true/2/on/refused 1/Q13/warm/true/2/-/refused 1/Q68/cold/true/3/on/answered 1/Q68/warm/true/3/-/answered 2/Q01/cold/true/4/on/answered 2/Q01/warm/true/4/-/answered 2/Q13/cold/true/5/on/refused 2/Q13/warm/true/5/-/refused 2/Q68/cold/true/6/on/answered 2/Q68/warm/true/6/-/answered"
check "rounds: stamps primed=1 on every warm try and primed=- on every cold one" \
  eq "$(tries "$RD/on/stamps.log" '.* cache_mode=([a-z]+) .* primed=([^ ]+) ' '\1:\2' | tr ' ' '\n' | grep -E '^(cold|warm):' | paste -sd' ' -)" \
  "$(for _ in 1 2 3 4 5 6; do printf 'cold:- warm:1 '; done | sed 's/ $//')"
check "rounds: writes cold/ and warm/ with three files per round, and stamps.log" \
  eq "$(cd "$RD/on" 2>/dev/null && find . -type f | sort | paste -sd' ' -)" \
  "./cold/round-1.results.log ./cold/round-1.rows.jsonl ./cold/round-1.stats.jsonl ./cold/round-2.results.log ./cold/round-2.rows.jsonl ./cold/round-2.stats.jsonl ./stamps.log ./warm/round-1.results.log ./warm/round-1.rows.jsonl ./warm/round-1.stats.jsonl ./warm/round-2.results.log ./warm/round-2.rows.jsonl ./warm/round-2.stats.jsonl"
check "rounds: a round's stats lines are its own statements', with stats.countIndex" \
  eq "$(jq -c '[.tag, .call, .countIndex.coveredRows]' "$RD/on/warm/round-2.stats.jsonl" 2>/dev/null | paste -sd' ' -)" '["Q01",6,41] ["Q68",8,41]'
check "rounds: leaves no server running" eval '[ ! -e "$S3T/state/server.pid" ]'
s3t_stop

rounds_prep
RAVEL_SB_ROUNDS=2 RAVEL_SB_COUNT_INDEX_READS=false s3t_run rounds "$RD/off"
check "rounds: the reads-off reference stamps count_index_reads=false on every try" \
  eq "$RC $(grep -c ' try .* count_index_reads=false ' "$RD/off/stamps.log" 2>/dev/null)" "0 12"
# run_ca A B: compare-all; exit code in RC, output in $TMP/out.
run_ca() {
  RC=0
  python3 -I "$COMPARE_ALL" "$1" "$2" >"$TMP/out" 2>&1 || RC=$?
}
for mode in cold warm; do
  run_ca "$RD/off/$mode" "$RD/on/$mode"
  check "rounds: compare-all reads the $mode output of a reads-off and a reads-on run" \
    eq "$RC $(cat "$TMP/out")" "0 compare-all: 3 statement(s) compared, 3 identical, 0 tied, 0 open, 0 different"
done
# Catches: rows files compare-all accepts but that do not hold the answers.
answer 43
rounds_prep
RAVEL_SB_ROUNDS=2 RAVEL_SB_DROP_CACHES=off s3t_run rounds "$RD/other"
run_ca "$RD/off/cold" "$RD/other/cold"
check "rounds: compare-all names both answered statements when the second run answered otherwise" \
  eval '[ "$RC" = 1 ] && grep -q "^DIFF Q1:" "$TMP/out" && grep -q "^DIFF Q68:" "$TMP/out" && ! grep -q "Q13" "$TMP/out"'
check "rounds: RAVEL_SB_DROP_CACHES=off drops nothing and stamps every cold try drop_caches=off" \
  eval '[ ! -e "$S3T/events" ] && [ "$(grep -c " try .* cache_mode=cold .* drop_caches=off " "$RD/other/stamps.log")" = 6 ]'

# Catches: a drop whose failure is ignored, which measures a warm page cache
# as cold.
answer 42
rounds_prep
FAKE_SUDO_RC=7 RAVEL_SB_ROUNDS=2 s3t_run rounds "$RD/nodrop"
check "rounds: a failed page-cache drop fails the run before any server starts or statement runs" \
  eval '[ "$RC" = 1 ] && grep -q "dropping the OS page cache failed (exit 7)" "$TMP/err" \
    && ! grep -q " start n=" "$S3T/state/stamps.log" && [ "$(requests)" = "$requests_before" ] \
    && grep -q " rounds failed drop_caches=failed exit=7 " "$S3T/state/stamps.log"'

# A curl that numbers the statements it sends (start's SELECT 1 apart) and
# writes the number over the answer's 42; the FAKE_CURL_FAIL-th fails as a
# timeout does, before it is sent.
cat >"$S3T/bin/curl" <<FAKE
#!/usr/bin/env bash
real="$(command -v curl)"
FAKE
cat >>"$S3T/bin/curl" <<'FAKE'
[ -n "${FAKE_CURL_FAIL:-}" ] || exec "$real" "$@"
out="" data="" prev=""
for a in "$@"; do
  case "$prev" in -o) out="$a" ;; --data-binary) data="${a#@}" ;; esac
  prev="$a"
done
[ "$(jq -r .query "$data")" != "SELECT 1" ] || exec "$real" "$@"
echo x >>"$FAKE_DIR/curl-calls"
n="$(wc -l <"$FAKE_DIR/curl-calls" | tr -d ' ')"
[ "$n" != "$FAKE_CURL_FAIL" ] || { printf '000 0.1'; exit 28; }
"$real" "$@" || exit
sed "s/\[\[42\]\]/[[$n]]/" "$out" >"$out.new" && mv "$out.new" "$out"
FAKE
chmod +x "$S3T/bin/curl"
# numbers DIR MODE: the numbers of the statements recorded in round 1, from the
# rows file and then from the results log.
numbers() {
  { jq -r '.rows[0][0]' "$1/$2/round-1.rows.jsonl"; grep -xE '[0-9]+' "$1/$2/round-1.results.log"; } 2>/dev/null | paste -sd' ' -
}
# Statements 1 to 3 are Q01's cold try, priming run and warm try, 4 to 6 Q68's.
# Catches: the priming run recorded beside the try, or in place of it.
rounds_prep
rm -f "$S3T/curl-calls"
FAKE_CURL_FAIL=none RAVEL_SB_ROUNDS=1 s3t_run rounds "$RD/numbered"
check "rounds: the results, rows and stats files hold the recorded tries only, not the priming runs" \
  eq "$RC $(numbers "$RD/numbered" cold) / $(numbers "$RD/numbered" warm) / $(wc -l <"$RD/numbered/warm/round-1.stats.jsonl")" "0 1 4 1 4 / 3 6 3 6 / 2"
check "rounds: the state directory's stats, rows and call counter hold the 4 recorded tries only" \
  eq "$(wc -l <"$S3T/state/stats.jsonl") $(wc -l <"$S3T/state/rows.jsonl") $(cat "$S3T/state/query.calls")" "4 4 4"
# Catches: a priming run whose exit status is dropped, and one whose failure
# ends the run or skips the recorded try.
rounds_prep
rm -f "$S3T/curl-calls"
FAKE_CURL_FAIL=2 RAVEL_SB_ROUNDS=1 s3t_run rounds "$RD/primefail"
check "rounds: a failed priming run is logged, every try still runs, and the run exits 1" \
  eval '[ "$RC" = 1 ] && grep -q "round 1 warm Q01: priming run: timeout: " "$TMP/err" \
    && grep -q "0 of 6 tries failed or timed out, and 1 of 3 priming runs" "$TMP/err" \
    && grep -qE " prime failed round=1 tag=Q01 server_n=2 outcome=timeout\$" "$RD/primefail/stamps.log" \
    && grep -q " rounds end .* failed=0 primes_failed=1\$" "$RD/primefail/stamps.log" \
    && [ "$(numbers "$RD/primefail" warm)" = "3 6 3 6" ]'
check "rounds: the warm try after a failed priming run is stamped primed=0, the others primed=1" \
  eq "$(grep ' try .* cache_mode=warm ' "$RD/primefail/stamps.log" | sed -E 's/.* tag=(Q[0-9]+) .* primed=([^ ]+) .*/\1:\2/' | paste -sd' ' -)" "Q01:0 Q13:1 Q68:1"

# Catches: a failed statement that ends the run, or that a run exits 0 on.
# start's SELECT 1 needs an answer, so the failure is one query rejects: a
# count statement whose cell is no number.
respond 200 '{"status":"success","data":{"columns":[{"name":"n","type":"Utf8"}],"rows":[["x"]]}}'
rounds_prep
RAVEL_SB_ROUNDS=1 s3t_run rounds "$RD/fail"
check "rounds: a statement that fails is logged as rows: err, the others still run, and the run exits 1" \
  eval '[ "$RC" = 1 ] && grep -q "2 of 6 tries failed" "$TMP/err" \
    && grep -qx "===== Q1 (rows: err) =====" "$RD/fail/cold/round-1.results.log" \
    && grep -qx "===== Q68 (rows: 1) =====" "$RD/fail/warm/round-1.results.log"'

# Catches: extra flags that change the caches of a run stamped cold and warm.
for w in "--cache-max-bytes 5" "--cache-admit=tail" "--decoded-cache-max-bytes 5" "--disable-cache" "--store-get-concurrency 8 --cache-dir /x"; do
  rounds_prep
  RAVEL_SB_SERVER_EXTRA_FLAGS="$w" s3t_run rounds "$RD/extra"
  check "rounds: refuses the extra flags '$w' before anything runs" \
    eval '[ "$RC" = 1 ] && grep -q "RAVEL_SB_SERVER_EXTRA_FLAGS carries .*cache" "$TMP/err" && [ ! -e "$RD/extra" ] && [ ! -e "$S3T/state/stamps.log" ]'
done

rounds_prep
s3t_run rounds "$RD/on"
check "rounds: refuses an output directory that holds files" \
  eval '[ "$RC" = 1 ] && grep -q "not an empty directory" "$TMP/err" && [ ! -e "$S3T/events" ]'
RAVEL_SB_ROUNDS=0 s3t_run rounds "$RD/zero"
check "rounds: refuses RAVEL_SB_ROUNDS=0" eval '[ "$RC" = 1 ] && grep -q "RAVEL_SB_ROUNDS must be" "$TMP/err"'
answer 42
awk '/^-- Q01 / { print; getline; print }' "$QUERIES" >"$S3T/adapter/queries.sql"
rounds_prep
s3t_run rounds "$RD/default"
check "rounds: RAVEL_SB_ROUNDS defaults to 5 rounds" \
  eval '[ "$RC" = 0 ] && [ "$(find "$RD/default" -name "round-*.results.log" | wc -l | tr -d " ")" = 10 ]'
# Catches: a timeout logged as any other failure; ADR-5255 counts timeouts.
printf '0.6' >"$STUB/delay"
rounds_prep
RAVEL_SB_CURL_MAX_TIME=0.2 RAVEL_SB_ROUNDS=1 s3t_run rounds "$RD/timeout"
rm -f "$STUB/delay"
check "rounds: a statement past curl's --max-time is logged as rows: timeout and fails the run" \
  eval '[ "$RC" = 1 ] && grep -qx "===== Q1 (rows: timeout) =====" "$RD/timeout/cold/round-1.results.log" \
    && [ "$(grep -c " try .* outcome=timeout$" "$RD/timeout/stamps.log")" = 2 ]'
s3t_stop

# compare-all: rows for a statement the log refuses. Catches: the message that
# says the log does not name the tag, when it does.
CAF="$TMP/ca-refused"
mkdir -p "$CAF"
printf '===== Q13 (rows: err) =====\nUNSUPPORTED: fixture\n----- result -----\n\n' >"$CAF/round-1.results.log"
printf '{"tag":"Q13","call":1,"columns":["n"],"rows":[[1]]}\n' >"$CAF/round-1.rows.jsonl"
run_ca "$CAF" "$CAF"
check "compare-all: rows for a refused statement exit 2 and say the log records it as refused" \
  eval '[ "$RC" = 2 ] && grep -q "holds an answer for Q13, which round-1.results.log records as refused" "$TMP/out" \
    && ! grep -q "does not name" "$TMP/out"'
printf '{"tag":"Q99","call":1,"columns":["n"],"rows":[[1]]}\n' >"$CAF/round-1.rows.jsonl"
run_ca "$CAF" "$CAF"
check "compare-all: rows for a tag the log lacks still say it does not name it" \
  eval '[ "$RC" = 2 ] && grep -q "holds an answer for Q99, which round-1.results.log does not name" "$TMP/out"'

# --- check-hits ---------------------------------------------------------------

CH="$HERE/check-hits"
FIX="$TMP/hits"
mkdir -p "$FIX"
cat >"$FIX/queries.sql" <<'EOF'
-- Q01 task=count filter=term
SELECT 1;
-- Q02 task=group_by filter=term
SELECT 2;
-- Q03 task=recent filter=term
SELECT 3;
-- Q04 task=join filter=term
SELECT 4;
-- Q05 task=top_k filter=term
UNSUPPORTED: fixture
EOF
cat >"$FIX/bands.toml" <<'EOF'
[default]
min_ratio = 1
max_ratio = 1

[Q2]
min_ratio = 0.9
max_ratio = 1.1
reason = "fixture band"
EOF
# round_log FILE Q1 Q2A Q2B Q3ROWS Q4: a round log in the driver's format.
round_log() {
  {
    printf '===== Q1 (rows: 1) =====\nSELECT 1;\n----- result -----\n%s\n\n' "$2"
    printf '===== Q2 (rows: 2) =====\nSELECT 2;\n----- result -----\nerror\t%s\n\t%s\n\n' "$3" "$4"
    printf '===== Q3 (rows: %s) =====\nSELECT 3;\n----- result -----\n' "$5"
    seq 1 "$5"
    printf '\n===== Q4 (rows: 1) =====\nSELECT 4;\n----- result -----\n%s\n\n' "$6"
    printf '===== Q5 (rows: 0) =====\nUNSUPPORTED: fixture\n----- result -----\n\n'
  } >"$1"
}
round_log "$FIX/ref.log" 1000000 600 400 100 77
gzip -c "$FIX/ref.log" >"$FIX/ref.log.gz"
round_log "$FIX/exact.log" 1000000 600 400 100 77
round_log "$FIX/offbyone.log" 1000001 600 400 100 77
round_log "$FIX/inband.log" 1000000 560 400 100 77
round_log "$FIX/outband.log" 1000000 300 400 100 77
sed '/^===== Q4 /,/^$/d' "$FIX/exact.log" >"$FIX/missing.log"
# run_ch ARGS...: check-hits with the fixture queries and bands; exit code in RC.
run_ch() {
  RC=0
  "$CH" --queries "$FIX/queries.sql" --bands "$FIX/bands.toml" "$@" >"$TMP/out" 2>"$TMP/err" || RC=$?
}
run_ch --reference "$FIX/ref.log.gz" "$FIX/exact.log"
check "check-hits: an exact fixture passes (gzip reference)" eq "$RC" 0
check "check-hits: prints one row per statement" eq "$(grep -cE '^Q[0-9]' "$TMP/out")" 5
check "check-hits: first line names the reference by file name and sha256" \
  eq "$(head -n 1 "$TMP/out")" "reference: ref.log.gz sha256=$(python3 -I -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$FIX/ref.log.gz")"
check "check-hits: group_by hits are the summed counts" grep -qE '^Q2 +1000 +1000 ' "$TMP/out"
run_ch --reference "$FIX/ref.log" "$FIX/offbyone.log"
check "check-hits: one row off on an exact-band statement fails" eq "$RC" 1
check "check-hits: names the statement that is off" grep -qE '^Q1 +1000000 +1000001 .*FAIL' "$TMP/out"
sed 's/^===== Q4 (rows: 1) =====$/===== Q4 (rows: timeout) =====/' "$FIX/exact.log" >"$FIX/timeout.log"
run_ch --reference "$FIX/ref.log.gz" "$FIX/timeout.log"
check "check-hits: a timed-out statement fails under the default --max-timeouts 0" eq "$RC" 1
check "check-hits: says how many timed out" grep -q 'Ravel timed out on 1 statement(s), more than --max-timeouts 0' "$TMP/out"
sed 's/^===== Q4 (rows: 1) =====$/===== Q4 (rows: timeout) =====/' "$FIX/ref.log" >"$FIX/ref-timeout.log"
run_ch --reference "$FIX/ref-timeout.log" "$FIX/exact.log"
check "check-hits: a timeout on the reference side only costs Ravel's budget nothing" eq "$RC" 0
check "check-hits: reports it as the reference's" grep -qE '^Q4 .*not compared: timed out on reference' "$TMP/out"
sed 's/^\(===== Q[0-9]* (rows: [0-9]*) =====\)$/\1/; /^SELECT/s/^SELECT.*/UNSUPPORTED: fixture/' "$FIX/ref.log" >"$FIX/ref-nothing.log"
run_ch --reference "$FIX/ref-nothing.log" "$FIX/exact.log"
check "check-hits: a run that compared no statement fails" eq "$RC" 1
check "check-hits: says so" grep -q 'no statement was compared' "$TMP/out"
run_ch --max-timeouts 1 --reference "$FIX/ref.log.gz" "$FIX/timeout.log"
check "check-hits: a timed-out statement within --max-timeouts is not compared and passes" eq "$RC" 0
check "check-hits: says it timed out" grep -qE '^Q4 .*not compared: timed out on ravel' "$TMP/out"
run_ch --reference "$FIX/ref.log" "$FIX/inband.log"
check "check-hits: a statement inside its own band passes" eq "$RC" 0
run_ch --reference "$FIX/ref.log" "$FIX/outband.log"
check "check-hits: a statement outside its own band fails" eq "$RC" 1
run_ch --reference "$FIX/ref.log" "$FIX/missing.log"
check "check-hits: a statement missing from Ravel's side fails" eq "$RC" 1
run_ch --reference "$FIX/missing.log" "$FIX/exact.log"
check "check-hits: a statement missing from the reference fails" eq "$RC" 1
: >"$FIX/empty.log"
run_ch --reference "$FIX/empty.log" "$FIX/exact.log"
check "check-hits: an empty reference is the no-reference code 3" eq "$RC" 3
check "check-hits: says so" grep -q 'no reference' "$TMP/err"
run_ch --reference "$FIX/nosuch.log" "$FIX/exact.log"
check "check-hits: a missing reference is the no-reference code 3" eq "$RC" 3
RC=0
"$CH" "$FIX/exact.log" >"$TMP/out" 2>"$TMP/err" || RC=$?
check "check-hits: no --reference is a usage error, code 2" eq "$RC" 2
printf '[default]\nmin_ratio = 2\nmax_ratio = 1\n' >"$FIX/badbands.toml"
RC=0
"$CH" --queries "$FIX/queries.sql" --bands "$FIX/badbands.toml" --reference "$FIX/ref.log" \
  "$FIX/exact.log" >"$TMP/out" 2>"$TMP/err" || RC=$?
check "check-hits: a band with min_ratio above max_ratio is a usage error, code 2" eq "$RC" 2
printf 'not a round log\n' >"$FIX/junk.log"
run_ch --reference "$FIX/junk.log" "$FIX/exact.log"
check "check-hits: a reference that parses to no statement fails" eq "$RC" 1
{
  printf '{"tag":"Q01","ok":true,"hits":1000000}\n{"tag":"Q02","ok":true,"hits":1000}\n'
  printf '{"tag":"Q03","ok":true,"hits":100}\n{"tag":"Q04","ok":true,"hits":77}\n'
} >"$FIX/stats.jsonl"
run_ch --reference "$FIX/ref.log" "$FIX/stats.jsonl"
check "check-hits: reads stats.jsonl, Q05 unsupported from the queries file" eq "$RC" 0
check "check-hits: the default band file is exact by default" \
  eval 'python3 -I -c "import tomllib, sys; d = tomllib.load(open(sys.argv[1], \"rb\"))[\"default\"]; sys.exit(0 if (d[\"min_ratio\"], d[\"max_ratio\"]) == (1, 1) else 1)" "$HERE/hits-bands.toml"'

printf '\n%d passed, %d failed\n' "$PASS" "$FAIL"
[ "$FAIL" = 0 ]
