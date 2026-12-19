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
# ADR-5087 decision 2: the read cache holds tail sections only. tail_cache_argv
# FILE passes when the argv in FILE (one argument per line) sets each cache
# flag once: --cache-admit tail, a positive --cache-max-bytes (the server
# refuses tail with a zero cache) and --decoded-cache-max-bytes 0, with no
# --disable-cache.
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
printf '#!/bin/sh\nprintf "%%s\\n" "$@" >"%s"\nexec sleep 30\n' "$TMP/argv-start" >"$TMP/srvbin/argv-server"
chmod +x "$TMP/srvbin/argv-server"
RC=0
RAVEL_SB_SERVER_BIN="$TMP/srvbin/argv-server" RAVEL_SB_TENANT=t RAVEL_SB_SHARDS=1 RAVEL_SB_BUCKET=b \
  RAVEL_SB_REGION=r RAVEL_SB_S3_ENDPOINT=http://127.0.0.1:1 RAVEL_SB_S3_ACCESS_KEY=k RAVEL_SB_S3_SECRET_KEY=s \
  "$ADAPTER/start" >"$TMP/out" 2>"$TMP/err" || RC=$?
# start returns once the stub answers SELECT 1, which can be before the
# launched fake server has written its argv: wait for the file, bounded.
for _ in $(seq 1 50); do [ -s "$TMP/argv-start" ] && break; sleep 0.1; done
check "start: launches the server with the argv recorded" eval '[ "$RC" = 0 ] && [ -s "$TMP/argv-start" ]'
check "start: passes --cache-admit tail, a non-zero --cache-max-bytes and --decoded-cache-max-bytes 0" \
  tail_cache_argv "$TMP/argv-start"
check "start: stamps --cache-admit tail in the flag list" grep -q 'cache-admit\\ tail' "$STATE/stamps.log"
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
