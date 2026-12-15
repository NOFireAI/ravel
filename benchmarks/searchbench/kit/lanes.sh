#!/usr/bin/env bash
# Run named statements cold in several concurrency cells against an already
# loaded tenant, then judge them (issue 5194).
#
#   lanes.sh --adapter DIR --out DIR [--cells LIST] [--statements LIST]
#            [--tries N] [--iface NAME] [--base-extra-flags STRING]
#
# Cells are "GETPERMITS/SQLPARTITIONS". Every try restarts the server with the
# cell's flags, so every try is cold. Needs the adapter environment
# (RAVEL_SB_*, at least RAVEL_SB_STATE_DIR) and a state directory that holds
# the load's window.json. Every start passes --mode query, so the server serves
# queries and runs no maintenance loop. Exit 0 or 1: lanes-judge's code. 64: usage or a
# refusal before anything started. 69: the session cannot be trusted.
# LANES_PROC_ROOT (default /proc) is a test hook: the directory read for
# net/dev, stat and PID/status.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
refuse() { printf 'lanes.sh: %s\n' "$*" >&2; exit 64; }
abort() { printf 'lanes.sh: %s\n' "$*" >&2; exit 69; }

adapter="" out="" cells="32/32 64/64 64/32 32/64" statements="Q74 Q01 Q05"
tries=3 iface="" base_extra=""
while [ $# -gt 0 ]; do
  [ $# -ge 2 ] || refuse "$1 needs a value"
  case "$1" in
    --adapter) adapter="$2" ;;
    --out) out="$2" ;;
    --cells) cells="$2" ;;
    --statements) statements="$2" ;;
    --tries) tries="$2" ;;
    --iface) iface="$2" ;;
    --base-extra-flags) base_extra="$2" ;;
    *) refuse "unknown argument $1" ;;
  esac
  shift 2
done
proc_root="${LANES_PROC_ROOT:-/proc}"
cells="${cells//,/ }"
statements="${statements//,/ }"

[ -n "$adapter" ] || refuse "--adapter is required"
case " $base_extra " in
  *" --mode"*) refuse "--base-extra-flags must not carry --mode: lanes.sh sets --mode query" ;;
esac
[ -n "$out" ] || refuse "--out is required"
for v in start stop query; do
  [ -x "$adapter/$v" ] || refuse "$adapter/$v is not an executable verb"
done
[ -f "$adapter/queries.sql" ] || refuse "$adapter/queries.sql is missing"
[[ "$tries" =~ ^[1-9][0-9]*$ ]] || refuse "--tries must be a positive integer, got '$tries'"
[ -n "${RAVEL_SB_STATE_DIR:-}" ] || refuse "RAVEL_SB_STATE_DIR is not set (the adapter environment)"
if [ -e "$out" ]; then
  if [ ! -d "$out" ] || [ -n "$(ls -A "$out")" ]; then
    refuse "--out $out exists and is not empty"
  fi
fi
read -r -a cell_list <<<"$cells"
read -r -a stmt_list <<<"$statements"
[ "${#cell_list[@]}" -gt 0 ] || refuse "no cells"
[ "${#stmt_list[@]}" -gt 0 ] || refuse "no statements"
for c in "${cell_list[@]}"; do
  [[ "$c" =~ ^[1-9][0-9]*/[1-9][0-9]*$ ]] || refuse "cell '$c' is not two positive integers GET/PARTITIONS"
done
for t in "${stmt_list[@]}"; do
  grep -Eq "^[[:space:]]*--[[:space:]]*${t}[[:space:]]" "$adapter/queries.sql" \
    || refuse "tag '$t' is not in $adapter/queries.sql"
done
mkdir -p "$RAVEL_SB_STATE_DIR" || refuse "cannot create $RAVEL_SB_STATE_DIR"
state="$(cd "$RAVEL_SB_STATE_DIR" && pwd)" || refuse "cannot enter $RAVEL_SB_STATE_DIR"
export RAVEL_SB_STATE_DIR="$state"
[ -s "$state/window.json" ] || refuse "no window.json in $state: restore the load's state first"
if [ -z "$iface" ]; then
  iface="$(ip route show default 2>/dev/null | awk '{for (i = 1; i < NF; i++) if ($i == "dev") { print $(i + 1); exit }}')"
  [ -n "$iface" ] || refuse "no default-route interface; pass --iface"
fi
grep -q "^ *${iface}:" "$proc_root/net/dev" || refuse "interface $iface is not in $proc_root/net/dev"

mkdir -p "$out" || refuse "cannot create $out"
out="$(cd "$out" && pwd)"
: >"$out/tries.jsonl"

rx_bytes() { sed 's/:/ /' "$proc_root/net/dev" | awk -v i="$iface" '$1 == i { print $2; exit }'; }
cpu_line() { awk '/^cpu / { print $2, $3, $4, $5, $6, $7, $8, $9; exit }' "$proc_root/stat"; }
allowance() {
  local v
  v=""
  if command -v ethtool >/dev/null 2>&1; then
    v="$(ethtool -S "$iface" 2>/dev/null | awk '/bw_in_allowance_exceeded:/ { print $2; exit }')" || v=""
  fi
  printf '%s' "$v"
}
now() { date +%s.%N; }
stats_lines() { [ -f "$state/stats.jsonl" ] && awk 'END { print NR }' "$state/stats.jsonl" || echo 0; }

# sampler FILE: one "epoch rx_bytes" line at once and then every second.
sampler() {
  while :; do
    printf '%s %s\n' "$(now)" "$(rx_bytes)" >>"$1"
    sleep 1
  done
}

# setting_value FILE NAME: the value of the resolved line for setting NAME.
setting_value() {
  sed 's/\x1b\[[0-9;]*m//g' "$1" 2>/dev/null \
    | awk -v n="$2" '
      { s = ""; v = ""
        if (match($0, /setting="?[A-Za-z0-9_]+"?/)) { s = substr($0, RSTART, RLENGTH); gsub(/setting=|"/, "", s) }
        if (match($0, /value="?[^ "]+"?/)) { v = substr($0, RSTART, RLENGTH); gsub(/value=|"/, "", v) }
        if (s == n) { print v; exit } }'
}

statement_of() {
  awk -v t="$1" '
    found && $0 !~ /^[[:space:]]*(--.*)?$/ { print; exit }
    $0 ~ "^[[:space:]]*--[[:space:]]*" t "[[:space:]]" { found = 1 }' "$adapter/queries.sql"
}

start_utc="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
order=0
n_cells="${#cell_list[@]}"

for ((r = 1; r <= tries; r++)); do
  for ((i = 0; i < n_cells; i++)); do
    cell="${cell_list[$(((i + r - 1) % n_cells))]}"
    g="${cell%%/*}"
    p="${cell##*/}"
    for tag in "${stmt_list[@]}"; do
      order=$((order + 1))
      stmt="$(statement_of "$tag")"
      [ -n "$stmt" ] || abort "no statement text under tag $tag"

      rc=0
      "$adapter/stop" >/dev/null 2>"$out/stop-$order.err" || rc=$?
      [ "$rc" = 0 ] || abort "stop verb exited $rc before try $order; see $out/stop-$order.err"
      flags="${base_extra:+$base_extra }--mode query --store-get-concurrency $g --sql-partition-count $p"
      rc=0
      RAVEL_SB_SERVER_EXTRA_FLAGS="$flags" "$adapter/start" >/dev/null 2>"$out/start-$order.err" || rc=$?
      [ "$rc" = 0 ] || abort "start verb exited $rc for cell $cell; see $out/start-$order.err"

      n="$(cat "$state/server.count" 2>/dev/null)" || n=""
      [[ "$n" =~ ^[0-9]+$ ]] || abort "no server.count after start for cell $cell"
      settings="$state/settings-$n.txt"
      stamp="$(grep " start n=$n " "$state/stamps.log" 2>/dev/null | tail -n 1)" || stamp=""
      recorded="$(printf '%s' "${stamp#* extra=}" | sed 's/\\ / /g')"
      case " $recorded " in
        *" --mode query "*) ;;
        *) "$adapter/stop" >/dev/null 2>&1; abort "the start record for n=$n in $state/stamps.log does not show --mode query (extra: '${recorded:-missing}'); the server would run its maintenance loop on the tenant" ;;
      esac
      got_g="$(setting_value "$settings" store_get_concurrency)"
      [ "$got_g" = "$g" ] || { "$adapter/stop" >/dev/null 2>&1; abort "setting store_get_concurrency is '${got_g:-missing}' in $settings, cell $cell asked for $g"; }
      got_p="$(setting_value "$settings" sql_partition_count)"
      [ "$got_p" = "$p" ] || { "$adapter/stop" >/dev/null 2>&1; abort "setting sql_partition_count is '${got_p:-missing}' in $settings, cell $cell asked for $p"; }

      pid="$(cat "$state/server.pid" 2>/dev/null)" || pid=""
      rx0="$(rx_bytes)"
      cpu0="$(cpu_line)"
      al0="$(allowance)"
      lines0="$(stats_lines)"
      samples="$out/rx-$order.samples"
      : >"$samples"
      sampler "$samples" &
      sampler_pid=$!
      qrc=0
      printf '%s\n' "$stmt" | "$adapter/query" >"$out/query-$order.out" 2>"$out/query-$order.err" || qrc=$?
      kill "$sampler_pid" 2>/dev/null
      wait "$sampler_pid" 2>/dev/null
      printf '%s %s\n' "$(now)" "$(rx_bytes)" >>"$samples"
      rx1="$(rx_bytes)"
      cpu1="$(cpu_line)"
      al1="$(allowance)"
      lines1="$(stats_lines)"
      hwm=""
      if [ -n "$pid" ] && [ -r "$proc_root/$pid/status" ]; then
        hwm="$(awk '/^VmHWM:/ { print $2; exit }' "$proc_root/$pid/status")"
      fi

      added=$((lines1 - lines0))
      stat_line=""
      if [ "$added" = 1 ]; then
        stat_line="$(tail -n 1 "$state/stats.jsonl")"
      elif [ "$added" = 0 ] && [ "$qrc" != 0 ]; then
        stat_line="{}"
      else
        "$adapter/stop" >/dev/null 2>&1
        abort "stats.jsonl grew by $added lines for try $order (cell $cell, $tag), not by one"
      fi

      peak="$(awk '
        NR > 1 { dt = $1 - t; if (dt >= 0.5) { rate = ($2 - b) / dt; if (!seen || rate > m) m = rate; seen = 1 } }
        { t = $1; b = $2 }
        END { if (seen) printf "%.0f", m }' "$samples")"
      busy="$(awk -v a="$cpu0" -v b="$cpu1" 'BEGIN {
        split(a, x, " "); split(b, y, " "); ta = 0; tb = 0
        for (k = 1; k <= 8; k++) { ta += x[k]; tb += y[k] }
        idle = (y[4] + y[5]) - (x[4] + x[5]); tot = tb - ta
        if (tot > 0) printf "%.6f", 1 - idle / tot }')"
      delta=""
      if [ -n "$al0" ] && [ -n "$al1" ]; then delta=$((al1 - al0)); fi

      jq -nc --argjson s "$stat_line" --arg cell "$cell" --argjson g "$g" --argjson p "$p" \
        --arg tag "$tag" --argjson tryn "$r" --argjson order "$order" --argjson qrc "$qrc" \
        --arg rx0 "$rx0" --arg rx1 "$rx1" --arg peak "$peak" --arg busy "$busy" \
        --arg delta "$delta" --arg hwm "$hwm" --arg settings "$(basename "$settings")" \
        '($s.tag // null) as $st
         | {cell: $cell, get_permits: $g, sql_partitions: $p, tag: $tag, "try": $tryn, order: $order,
            ok: (($qrc == 0) and ($s.ok == true) and ($st == $tag)),
            hits: ($s.hits // null), elapsed: ($s.elapsed // null),
            s3GetWireBytes: ($s.s3GetWireBytes // null), s3GetRequests: ($s.s3GetRequests // null)}
         + (if $s.s3GetHttpRequests != null then {s3GetHttpRequests: $s.s3GetHttpRequests} else {} end)
         + {rx_bytes: (if $rx0 == "" or $rx1 == "" then null else (($rx1 | tonumber) - ($rx0 | tonumber)) end),
            rx_peak_bytes_per_s: ($peak | tonumber? // null),
            cpu_busy_fraction: ($busy | tonumber? // null),
            bw_in_allowance_exceeded_delta: ($delta | tonumber? // null),
            vm_hwm_kb: ($hwm | tonumber? // null), settings_file: $settings}' \
        >>"$out/tries.jsonl" || abort "cannot write tries.jsonl for try $order"
      rm -f "$samples"
    done
  done
done

"$adapter/stop" >/dev/null 2>&1 || true
cp "$state/stamps.log" "$out/" 2>/dev/null || true
for f in "$state"/settings-*.txt; do
  [ -e "$f" ] && cp "$f" "$out/"
done
end_utc="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
sha="$(grep ' start n=' "$state/stamps.log" 2>/dev/null | tail -n 1 | grep -oE 'sha256=[0-9a-f]+' | cut -d= -f2)" || sha=""
memkb="$(awk '/^MemTotal:/ { print $2; exit }' "$proc_root/meminfo")"
jq -nc --arg nproc "$(nproc)" --arg mem "$memkb" --arg kernel "$(uname -r)" --arg iface "$iface" \
  --arg sha "$sha" --arg s "$start_utc" --arg e "$end_utc" \
  '{nproc: ($nproc | tonumber), mem_total_kb: ($mem | tonumber), kernel: $kernel, interface: $iface,
    server_sha256: (if $sha == "" then null else $sha end), utc_start: $s, utc_end: $e}' \
  >"$out/environment.json" || abort "cannot write environment.json"

jrc=0
python3 -I "$HERE/lanes-judge" "$out" "${LANES_PREREG:-$HERE/lanes-prereg.toml}" | tee "$out/judge.txt" || jrc=$?
exit "$jrc"
