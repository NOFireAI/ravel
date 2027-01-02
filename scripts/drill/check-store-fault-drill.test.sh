#!/usr/bin/env bash
# Case suite of scripts/drill/check-store-fault-drill.py (test P3 of ADR-5567):
# the checker on canned runs. The values of a canned run are typed here and not
# read from the band file, so a changed band shows as a failed case. No store,
# no proxy, no ravel binary.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
CHECK="$HERE/check-store-fault-drill.py"
BANDS="$HERE/store-fault-drill.bands.toml"
SHA=$(python3 -c 'import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$BANDS")

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

pass=0
fail=0
ok() {
  pass=$((pass + 1))
  echo "ok   $1"
}
bad() {
  fail=$((fail + 1))
  echo "FAIL $1"
}

# usage: canned.py DIR CELLS EDIT
# Writes a run of CELLS (comma-separated) that passes, after the Python
# statements of EDIT have changed it. They see fig(), report() and log().
cat > "$TMP/canned.py" << 'PY'
import json, os, sys

out, cells, edit = sys.argv[1], sys.argv[2].split(","), sys.argv[3]
SERVERS = ["1", "2", "3"]
figures = {}   # (cell, arm, step, server) -> {figure: [value, ...]}
reports = {}   # the same key -> the proxy's report
logs = {}      # the same key -> the proxy's log lines

SHED = "ravel_ingest_buffer_shed_total"
LOST = "ravel_ingest_acknowledged_rows_lost_total"
DEFERRED = "ravel_ingest_flush_trigger_deferred_total"
ADMITTED = 'ravel_ingest_head_hold_total{outcome="admitted"}'
REFUSED = 'ravel_ingest_head_hold_total{outcome="refused"}'
CLEAN = {SHED: 0, "ravel_ingest_concurrency_shed_total": 0, "ravel_ingest_deferral_cap_refused_total": 0,
         "ravel_ingest_pending_ack_shed_total": 0, ADMITTED: 0, REFUSED: 0, LOST: 0,
         "client_answers_other_than_2xx": 0, "client_dropped_lines": 0}
REFUSES = dict(CLEAN, **{SHED: 12, "client_answers_other_than_2xx": 12})

FORWARD = {"hold": "to_window_end", "then": "forward"}
FAILED = {"hold": {"hold_ms": 5000}, "then": {"status": 503}}

def rule(end, ordinal, action, held=0, block=0, start=0, prefix=""):
    one = {"key_prefix": prefix, "window": {"start_ms": start, "end_ms": end}, "ordinal": ordinal, "action": action}
    if block:
        one["share"] = {"held": held, "block": block}
    return one

def place(cell, arm, step, values, classes=()):
    """classes: (rule, class size, held, lowest, highest)."""
    if cell not in cells:
        return
    for server in SERVERS:
        key = (cell, arm, step, server)
        figures[key] = {name: [str(value)] for name, value in values.items()}
        if not classes:
            continue
        lines = []
        reports[key] = {"seed": 5567, "time_zero_unix_ms": 1798000000000, "rules": [c[0] for c in classes],
                        "classes": [], "puts_in_no_class": 3, "other_requests": 40, "upstream_errors": 0,
                        "upstream_bodies_cut": 0}
        for index, (one, size, held, low, high) in enumerate(classes):
            reports[key]["classes"].append({
                "rule": index, "class_size": size, "held_count": held, "held_lowest": low, "held_highest": high,
                "first_arrival_ms": 0, "last_arrival_ms": 2000, "answered_2xx_before_end": 0 if size == held else 9})
            lines += held_lines(index, one, held)
        logs[key] = lines

def held_lines(index, one, held):
    lines = []
    for n in range(held):
        arrival = one["window"]["start_ms"] + n
        hold = one["action"]["hold"]
        length = one["window"]["end_ms"] - arrival if hold == "to_window_end" else hold["hold_ms"]
        outcome = {"forward": 200, "close": "client_gone"}.get(str(one["action"]["then"]), 503)
        if outcome == "client_gone":
            length = 20000
        lines.append({"arrival_ms": arrival, "rule": index, "key": "t/x", "ordinal": 1, "n": n,
                      "action": one["action"], "held_ms": length + 2, "outcome": outcome})
    return lines

# A and B, no fault.
for arm, gauge in (("today", 44.5), ("after", 36.5)):
    deferred = {DEFERRED: 0} if arm == "after" else {}
    place("A", arm, "only", dict(CLEAN, gauge_mean=gauge, longest_time_a_shard_completed_no_upload=1.2, **deferred))
    place("B", arm, "only", dict(CLEAN, charged_bytes_a_line=649.8))

# S. Today refuses at 5.4 s; after stays clean and the gauge rises by 22.7 MB/s.
def by_second(name, values, first=1):
    return {"%s@%d" % (name, n): value for n, value in enumerate(values, first)}

for arm, base, refusal, lines, gauge, held in (
        ("today", REFUSES, 5.4, [140000] * 5 + [90000] * 3, [44, 135, 226, 317, 408, 499, 530, 530, 530], 8),
        ("after", CLEAN, -1, [140000] * 8, [36, 59, 82, 105, 127, 150, 173, 195, 218], 16)):
    values = dict(base, first_refusal=refusal, gauge_peak=max(gauge))
    values.update(by_second("gauge", gauge, 0))
    values.update(by_second("lines_admitted", lines))
    for name in ("hold_admitted", "hold_refused"):
        values.update(by_second(name, [0] * 8))
    for shard in "0123":
        values.update(by_second("shard_queue_depth/" + shard, [5] * 8))
        for name in ("shard_messages_enqueued", "shard_messages_processed"):
            values.update(by_second(name + "/" + shard, [70] * 8))
    shard_data = rule(8000, "any", FORWARD, prefix="t/0123456789abcdef0123456789abcdef/l/l0/0002/")
    place("S", arm, "only", values, [(shard_data, held, held, held, held)])

for arm in ("today", "after", "piece_at_8"):
    for step in (3, 4, 5, 6, 8):
        place("O", arm, "%ds" % step, CLEAN if step < 5 else REFUSES, [(rule(step * 1000, "any", FORWARD), 30, 30, 30, 30)])
    place("N1", arm, "only", dict(CLEAN, gauge_peak=287 if arm == "today" else 117),
          [(rule(18000, "any", FAILED, 1, 20), 472, 24, 23, 24)])
    for step, size, held, share, low, high in (("0.05", 4722, 236, 1, 236, 237), ("0.10", 4984, 498, 2, 498, 500),
                                               ("0.20", 5607, 1121, 4, 1120, 1124)):
        values = dict(REFUSES if arm == "today" else CLEAN, gauge_peak=213, queued_flushes_highest=20)
        if arm == "after":
            values.update({"scrape_intervals_of_20_s_with_deferred_triggers": 0, "objects_over_1.2_MB": 0})
        place("N4", arm, step, values, [(rule(180000, "any", FAILED, share, 20), size, held, low, high)])

for arm in ("today", "after"):
    today = arm == "today"
    values = REFUSES if today else dict(CLEAN, gauge_peak=303, queued_flushes_highest=60)
    place("N2", arm, "only", values, [(rule(18000, "any", FAILED, 4, 20), 561, 112, 112, 113)])
    values = REFUSES if today else dict(CLEAN, gauge_peak=461)
    place("N3", arm, "only", values, [(rule(18000, "any", FAILED, 6, 20), 641, 192, 192, 193)])
    values = REFUSES if today else dict(CLEAN, gauge_peak=265, **{DEFERRED: 0})
    place("R1", arm, "only", values, [(rule(18000, "first", FAILED, 4, 25), 449, 72, 71, 72),
                                      (rule(18000, "retry", FAILED, 3, 13), 93, 22, 21, 23)])
    place("R1c", arm, "only", dict(REFUSES, gauge_peak=500, **{DEFERRED: 7}),
          [(rule(8000, "first", FAILED, 9, 25), 200, 72, 72, 72), (rule(8000, "retry", FAILED, 3, 13), 40, 9, 9, 10)])
    values = REFUSES if today else dict(CLEAN, gauge_peak=393, queued_flushes_highest=50, **{DEFERRED: 52})
    place("R2", arm, "only", values, [(rule(18000, "first", FAILED, 5, 20), 449, 112, 110, 115),
                                      (rule(18000, "retry", FAILED, 7, 20), 172, 60, 56, 63)])
    place("T", arm, "only", dict(REFUSES, refused_input_lines=9000),
          [(rule(13000, "first", FAILED, 4, 20), 324, 65, 64, 68), (rule(13000, "retry", FAILED, 7, 20), 100, 35, 35, 35),
           (rule(18000, "any", FAILED, start=13000), 60, 60, 60, 60)])
    tenant = rule(60000, "any", FORWARD, 10, 20, prefix="t/0123456789abcdef0123456789abcdef/")
    place("H", arm, "only", dict(CLEAN, healthy_tenant_refused_requests=0, stalled_tenant_unwritten_highest=200),
          [(tenant, 200, 100, 100, 100)])

for arm in ("piece_at_8", "after"):
    for step, window, action in (("8s", 8000, None), ("20s", 20000, None), ("40s", 40000, None), ("120s", 120000, None),
                                 ("no_answer_90s", 90000, {"hold": {"hold_ms": 25000}, "then": "close"})):
        values = dict(REFUSES, flushes_abandoned=0, first_refusal_by_the_byte_budget=5.1, first_refusal_by_the_hold=-1,
                      recovery_to_last_commit=2.5, queued_flushes_highest=60)
        if step != "no_answer_90s":
            values["window_end_to_last_data_put"] = 2.4
        if step == "120s":
            values["put_requests_a_second_after_60_s"] = 69 if arm == "piece_at_8" else 148
        fast = {"hold": {"hold_ms": 20}, "then": {"status": 503}}
        place("FF", arm, step, values, [(rule(window, "any", action or fast), 80, 80, 80, 80)])

for step in ("r1", "r1_store_scheduling", "r2", "r2_store_scheduling"):
    faults = ([(rule(18000, "first", FAILED, 4, 25), 449, 72, 71, 72), (rule(18000, "retry", FAILED, 3, 13), 93, 22, 21, 23)]
              if step.startswith("r1") else
              [(rule(18000, "first", FAILED, 5, 20), 449, 112, 110, 115), (rule(18000, "retry", FAILED, 7, 20), 172, 60, 56, 63)])
    place("SS", "piece_at_8", step, dict(CLEAN, hold_held_seconds=0, queued_flushes_highest=29), faults)

def fig(cell, arm, server, figure, *values, step="only"):
    """Replace the lines of one figure; no value removes it."""
    figures[cell, arm, step, str(server)][figure] = [str(v) for v in values]

def report(cell, arm, server, step="only"):
    return reports[cell, arm, step, str(server)]

def log(cell, arm, server, step="only"):
    return logs[cell, arm, step, str(server)]

def hold(cell, arm, server, index, held, step="only"):
    """Change how many requests the proxy held in a class, in both files."""
    one = report(cell, arm, server, step)
    one["classes"][index]["held_count"] = held
    lines = [l for l in log(cell, arm, server, step) if l["rule"] != index]
    logs[cell, arm, step, str(server)] = lines + held_lines(index, one["rules"][index], held)

exec(edit)

os.makedirs(out)
with open(os.path.join(out, "figures.tsv"), "w") as f:
    for key, values in figures.items():
        for name, all_values in values.items():
            for value in all_values:
                f.write("\t".join(key + (name, value)) + "\n")
for key, one in reports.items():
    where = os.path.join(out, "proxy", *key)
    os.makedirs(where)
    if one is not None:
        with open(os.path.join(where, "report.json"), "w") as f:
            json.dump(one, f)
    with open(os.path.join(where, "faults.jsonl"), "w") as f:
        f.writelines(json.dumps(line) + "\n" for line in logs[key])
PY

# check CODE TEXT NAME COMMAND...: the command exits CODE and prints a line that
# contains TEXT.
check() {
  local want=$1 text=$2 name=$3 code=0
  shift 3
  "$@" > "$TMP/out" 2>&1 || code=$?
  if [ "$code" -eq "$want" ] && grep -qF -- "$text" "$TMP/out"; then
    ok "$name"
  else
    bad "$name: exit $code, want $want with \"$text\""
    grep -v '^SHARE\|^REPORTED\|^PASS' "$TMP/out" | head -40 | sed 's/^/     /'
  fi
}

# Another line of the last output.
also() {
  if grep -qF -- "$2" "$TMP/out"; then ok "$1"; else bad "$1: no \"$2\""; fi
}
never() {
  if grep -qF -- "$2" "$TMP/out"; then bad "$1: has \"$2\""; else ok "$1"; fi
}

runs=0
# judged CODE TEXT NAME CELLS ARMS [EDIT]: judge a canned run of CELLS.
judged() {
  local code=$1 text=$2 name=$3 cells=$4 arms=$5 edit=${6:-pass}
  runs=$((runs + 1))
  python3 "$TMP/canned.py" "$TMP/run$runs" "$cells" "$edit"
  check "$code" "$text" "$name" python3 "$CHECK" --bands "$BANDS" --bands-sha256 "$SHA" \
    --run "$TMP/run$runs" --cells "$cells" --arms "$arms"
}

echo "# a full run"
ALL=A,B,S,O,N1,N2,N3,N4,R1,R1c,R2,T,FF,H,SS
judged 0 "PASS: cells A, B, S, O, N1, N2, N3, N4, R1, R1c, R2, T, FF, H, SS, arms today, after, piece_at_8" \
  "a run of every cell and arm passes" $ALL today,after,piece_at_8
also "nothing is left unselected" "cells not selected: none"
also "the realised share is beside the planned one" \
  "SHARE     R1 after only server 2 rule 1 (retry): held 22 of 93 = 0.2366, planned 3 in every 13 = 0.2308, schedule 21 to 23"
also "the log of a step whose clients all left is named" \
  "FF after no_answer_90s server 1 rule 0 (any): 80 of 80 clients left before the hold ended"

# Every judged figure of that run with its band and the number of servers it must
# hold on, typed from the ADR's table. A band that was loosened, added or removed
# is a difference. The bands on lost rows are all the same and are counted.
bands_of() {
  awk '
    / servers, void on [0-9]+, must hold on [0-9]+$/ {
      name = $0; sub(/^PASS +/, "", name); sub(/: inside on .*/, "", name); need[name] = $NF
    }
    /^PASS .* server 2 .*, band / {
      name = $2 " " $3 " " $4 " " $7; band = $0; sub(/.*, band /, "", band); bands[name] = band
    }
    END { for (name in bands) print name " | " bands[name] " | " need[name] }' "$1" | LC_ALL=C sort
}
LC_ALL=C sort > "$TMP/want" << 'EOF'
A today only clean | at least 1 | 3
A today only gauge_mean | 40 to 50 | 3
A after only clean | at least 1 | 3
A after only gauge_mean | 28 to 42 | 3
A after only ravel_ingest_flush_trigger_deferred_total | at most 0 | 3
B today only charged_bytes_a_line | 600 to 700 | 3
B after only charged_bytes_a_line | 600 to 700 | 3
S today only outcome | a first refusal at 4.5 to 6.5 s, or no refusal and a second with no line admitted | 3
S after only outcome | clean with a peak of 160 to 300 MB and no second with no line admitted, or no refusal and such a second | 3
S after only gauge_ratio | at most 0.5 | 3
O today every largest_clean_step | 4 to 5 | 3
O after every largest_clean_step | 4 to 5 | 3
O piece_at_8 every largest_clean_step | 4 to 5 | 3
N1 today only clean | at least 1 | 3
N1 today only gauge_peak | 150 to 470 | 3
N1 after only clean | at least 1 | 3
N1 after only gauge_peak | under 200 | 3
N1 piece_at_8 only clean | at least 1 | 3
N1 piece_at_8 only gauge_peak | under 200 | 3
N2 today only refuses | at least 1 | 3
N2 after only clean | at least 1 | 3
N2 after only gauge_peak | under 470 | 3
N2 after only queued_flushes_highest | at most 64 | 3
N4 after 0.05 clean | at least 1 | 3
N4 after 0.05 gauge_peak | under 480 | 3
N4 after 0.10 clean | at least 1 | 3
N4 after 0.10 gauge_peak | under 480 | 3
N4 after 0.20 clean | at least 1 | 3
N4 after 0.20 gauge_peak | under 480 | 3
N4 piece_at_8 0.05 ravel_ingest_buffer_shed_total | at most 0 | 3
N4 piece_at_8 0.05 gauge_peak | under 280 | 3
R1 today only refuses | at least 1 | 2
R1 after only clean | at least 1 | 3
R1 after only gauge_peak | under 445 | 3
R1 after only ravel_ingest_flush_trigger_deferred_total | at most 0 | 2
R2 today only refuses | at least 1 | 3
FF piece_at_8 8s flushes_abandoned | at most 0 | 3
FF piece_at_8 20s flushes_abandoned | at most 0 | 3
FF piece_at_8 40s flushes_abandoned | at most 0 | 3
FF piece_at_8 120s flushes_abandoned | at most 0 | 3
FF piece_at_8 120s put_requests_a_second_after_60_s | 50 to 90 | 3
FF piece_at_8 no_answer_90s flushes_abandoned | at most 0 | 3
FF after 8s flushes_abandoned | at most 0 | 3
FF after 20s flushes_abandoned | at most 0 | 3
FF after 40s flushes_abandoned | at most 0 | 3
FF after 120s flushes_abandoned | at most 0 | 3
FF after 120s put_requests_a_second_after_60_s | 110 to 190 | 3
FF after no_answer_90s flushes_abandoned | at most 0 | 3
SS piece_at_8 r1 ravel_ingest_head_hold_total{outcome="refused"} | at most 0 | 3
SS piece_at_8 r1_store_scheduling ravel_ingest_head_hold_total{outcome="refused"} | at most 0 | 3
EOF
bands_of "$TMP/out" > "$TMP/all"
grep -v ' ravel_ingest_acknowledged_rows_lost_total | ' "$TMP/all" > "$TMP/got" || true
if diff "$TMP/want" "$TMP/got" > "$TMP/diff"; then
  ok "the bands are the ones typed here"
else
  bad "the bands are not the ones typed here (< typed, > judged)"
  sed 's/^/     /' "$TMP/diff"
fi
lost=$(grep -cF ' ravel_ingest_acknowledged_rows_lost_total | at most 0 | 3' "$TMP/all" || true)
if [ "$lost" -eq 61 ]; then
  ok "no lost row is allowed in any of the 61 steps"
else
  bad "no lost row is allowed in $lost steps and not in 61"
fi

echo "# each counter on its own"
# The counters of "clean" and "refuses", typed from the ADR's definition.
REFUSALS="ravel_ingest_buffer_shed_total ravel_ingest_concurrency_shed_total
  ravel_ingest_deferral_cap_refused_total ravel_ingest_pending_ack_shed_total
  ravel_ingest_head_hold_total{outcome=\"refused\"}"
for counter in $REFUSALS 'ravel_ingest_head_hold_total{outcome="admitted"}' \
  ravel_ingest_acknowledged_rows_lost_total client_answers_other_than_2xx client_dropped_lines; do
  judged 1 "MISS      A today only server 1 clean = 0 ($counter = 1), band at least 1" "$counter alone is not clean" \
    A today "fig('A', 'today', 1, '$counter', 1)"
done
for counter in $REFUSALS; do
  judged 0 "PASS      N2 today only server 1 refuses = 1 ($counter = 1), band at least 1" "$counter alone is a refusal" \
    N2 today "fig('N2', 'today', 1, SHED, 0); fig('N2', 'today', 1, '$counter', 1)"
done

echo "# an expectation of the ADR that is not a band"
CLEAN_SERVER='for c, s in (("N3", "only"), ("N4", "0.10"), ("N4", "0.20")): fig(c, "today", 1, SHED, 0, step=s)'
judged 0 "REPORTED  N3 today only refuses: server 1 0; server 2 1 (" "N3 today without a refusal is reported" \
  N3,N4 today "$CLEAN_SERVER"
also "N4 today at 0.10 as well" "REPORTED  N4 today 0.10 refuses: server 1 0; server 2 1 ("
also "N4 today at 0.20 as well" "REPORTED  N4 today 0.20 refuses: server 1 0; server 2 1 ("
judged 1 "MISS      N2 today only server 1 refuses = 0, band at least 1" "N2 today has the band and misses it" \
  N2 today 'fig("N2", "today", 1, SHED, 0)'

echo "# figures of a cell without a fault"
judged 0 "PASS      A today only server 1 gauge_mean = 44.5, band 40 to 50" "cell A passes" A today,after
judged 1 "MISSING   A today only server 2 gauge_mean" "a removed figure" A today,after \
  'fig("A", "today", 2, "gauge_mean")'
judged 1 "MISSING   A after only server 3 longest_time_a_shard_completed_no_upload" "a removed reported figure" A today,after \
  'fig("A", "after", 3, "longest_time_a_shard_completed_no_upload")'
judged 1 "REPEATED  A today only server 1 gauge_mean is there 2 times: 99, 44.5" \
  "a figure written twice, the last one inside its band" A today,after 'fig("A", "today", 1, "gauge_mean", 99, 44.5)'
judged 1 "REPEATED  A today only server 1 gauge_mean is there 2 times: 44.5, 44.5" "a figure written twice with one value" \
  A today,after 'fig("A", "today", 1, "gauge_mean", 44.5, 44.5)'
judged 1 "MISS      A today only server 3 gauge_mean = 39.9, band 40 to 50" "just below the lower edge" A today,after \
  'fig("A", "today", 3, "gauge_mean", 39.9)'
also "the tally names the count of servers" "A today only gauge_mean: inside on 2 of 3 servers, void on 0, must hold on 3"
judged 1 "MISS      A today only server 3 gauge_mean = 50.1, band 40 to 50" "just above the upper edge" A today,after \
  'fig("A", "today", 3, "gauge_mean", 50.1)'
judged 0 "PASS      A today only server 2 gauge_mean = 50, band 40 to 50" "both edges are inside" A today,after \
  'fig("A", "today", 1, "gauge_mean", 40); fig("A", "today", 2, "gauge_mean", 50)'
judged 1 "MISS      A after only server 1 ravel_ingest_flush_trigger_deferred_total = 1, band at most 0" \
  "one deferred trigger" A today,after 'fig("A", "after", 1, DEFERRED, 1)'
judged 1 "UNKNOWN   A today only server 1 gauge_median: not in the band file" "an unknown figure" A today,after \
  'fig("A", "today", 1, "gauge_median", 44)'
judged 1 "UNKNOWN   A today only server 1 clean: the checker computes it" "clean as an input" A today,after \
  'fig("A", "today", 1, "clean", 1)'
judged 1 "4 gauge_mean: no such cell, arm, step or server" "a fourth server" A today,after \
  'figures["A", "today", "only", "4"] = {"gauge_mean": ["44"]}'
judged 1 "M today only server 1 figure: no such cell, arm, step or server" "a line of cell M" A today,after \
  'figures["M", "today", "only", "1"] = {"figure": ["1"]}'
for value in nan inf 1e999 "" 44.5MB; do
  judged 1 "INVALID   A today only server 2 gauge_mean = '$value' is not a finite number" "the value '$value'" A today,after \
    "fig('A', 'today', 2, 'gauge_mean', '$value')"
done
judged 1 "INVALID   A after only server 2 longest_time_a_shard_completed_no_upload = 'nan'" "nan in a reported figure" \
  A today,after 'fig("A", "after", 2, "longest_time_a_shard_completed_no_upload", "nan")'
judged 1 "INVALID   A today only server 2 client_dropped_lines = -1 is negative" "a counter that fell" A today,after \
  'fig("A", "today", 2, "client_dropped_lines", -1)'
judged 1 "MISS      A after only server 1 clean = 0 (client_dropped_lines = 3)" "a dropped line is not clean" A today,after \
  'fig("A", "after", 1, "client_dropped_lines", 3)'
judged 1 'clean = 0 (ravel_ingest_head_hold_total{outcome="admitted"} = 1)' "a request that waited is not clean" A today,after \
  'fig("A", "after", 1, ADMITTED, 1)'
judged 3 "VOID      A today only server 2: longest_time_a_shard_completed_no_upload = 4.8, void from 4.8" \
  "cell A, a shard with no upload for 4.8 s" A today,after 'fig("A", "today", 2, "longest_time_a_shard_completed_no_upload", 4.8)'
judged 0 "PASS: cells A" "cell A, 4.7 s" A today,after \
  'fig("A", "today", 2, "longest_time_a_shard_completed_no_upload", 4.7)'

echo "# figures of a cell with a fault"
judged 0 "PASS: cells R1, arms today, after" "cell R1 passes" R1 today,after
also "the lighter fault is named" 'reported as "a fault at the shares measured on C" and not as the event'
judged 0 "PASS: cells R1" "one server dropped half of C's loss" R1 today,after \
  'fig("R1", "today", 2, "client_dropped_lines", 289144)'
never "then the event's name stays open" "a fault at the shares measured on C"
judged 1 "MISS      R1 after only server 2 gauge_peak = 445, band under 445" "an edge that is outside" R1 today,after \
  'fig("R1", "after", 2, "gauge_peak", 445)'
judged 1 "MISSING   R1 after only server 2 gauge_peak" "a removed figure in a cell with a fault" R1 today,after \
  'fig("R1", "after", 2, "gauge_peak")'
judged 0 "OUTSIDE   R1 today only server 3 refuses = 0" "R1 today refuses on 2 of 3" R1 today,after \
  'fig("R1", "today", 3, SHED, 0)'
judged 1 "R1 today only refuses: inside on 1 of 3 servers, void on 0, must hold on 2" "R1 today refuses on 1 of 3" R1 today,after \
  'fig("R1", "today", 3, SHED, 0); fig("R1", "today", 2, SHED, 0)'
judged 1 "R1 today only refuses: inside on 1 of 3" "a wait at the head is no refusal" R1 today,after \
  'fig("R1", "today", 3, SHED, 0); fig("R1", "today", 2, SHED, 0); fig("R1", "today", 2, ADMITTED, 9)'
judged 0 "PASS: cells R1" "a refusal by the hold is one" R1 today,after \
  'fig("R1", "today", 3, SHED, 0); fig("R1", "today", 2, SHED, 0); fig("R1", "today", 2, REFUSED, 9)'
judged 0 "OUTSIDE   R1 after only server 1 ravel_ingest_flush_trigger_deferred_total = 102" "102 deferred on the third" \
  R1 today,after 'fig("R1", "after", 1, DEFERRED, 102)'
judged 1 "MISS      R1 after only server 1 ravel_ingest_flush_trigger_deferred_total = 103" "103 deferred on the third" \
  R1 today,after 'fig("R1", "after", 1, DEFERRED, 103)'
judged 1 "ravel_ingest_flush_trigger_deferred_total: inside on 1 of 3" "one deferred on two servers" \
  R1 today,after 'fig("R1", "after", 1, DEFERRED, 1); fig("R1", "after", 2, DEFERRED, 1)'
judged 1 "MISS      N2 today only server 2 refuses = 0" "N2 today needs all three" N2 today,after 'fig("N2", "today", 2, SHED, 0)'
judged 1 "FF after 120s server 1 put_requests_a_second_after_60_s = 190.1, band 110 to 190" "FF's rate at 16 permits" \
  FF after,piece_at_8 'fig("FF", "after", 1, "put_requests_a_second_after_60_s", 190.1, step="120s")'
judged 1 "first_refusal_by_the_hold = 6 and its counters did not rise" "a refusal time with no refusal" \
  FF after,piece_at_8 'fig("FF", "after", 1, "first_refusal_by_the_hold", 6, step="8s")'

echo "# void"
R1="R1 today,after"
# shellcheck disable=SC2086 # cells and arms are two words
{
  judged 3 "VOID      R1 after only server 2: rule 1 (retry) held 20 of 93 requests, outside the schedule's 21 to 23" \
    "one held request too few" $R1 'hold("R1", "after", 2, 1, 20)'
  also "the void server is not passed" "VOID      R1 after only server 2 clean = 1"
  also "the cell is void and not failed" "VOID: cells R1"
  judged 3 "VOID      R1 after only server 2: rule 1 (retry) held 24 of 93 requests, outside the schedule's 21 to 23" \
    "one held request too many" $R1 'hold("R1", "after", 2, 1, 24)'
  judged 0 "held 21 of 93" "the lower end of a partial block" $R1 'hold("R1", "after", 2, 1, 21)'
  judged 0 "held 23 of 93" "the upper end of a partial block" $R1 'hold("R1", "after", 2, 1, 23)'
  judged 3 "VOID      R1 after only server 2: upstream_errors is 1 and not 0" "an upstream error" $R1 \
    'report("R1", "after", 2)["upstream_errors"] = 1'
  judged 3 "VOID      R1 after only server 2: upstream_bodies_cut is 1 and not 0" "a cut body" $R1 \
    'report("R1", "after", 2)["upstream_bodies_cut"] = 1'
  judged 3 "VOID      R1 after only server 2: the proxy's rules are not the planned fault" "another share" $R1 \
    'report("R1", "after", 2)["rules"][1]["share"] = {"held": 4, "block": 13}'
  judged 3 "VOID      R1 after only server 2: the proxy's rules are not the planned fault" "another window" $R1 \
    'report("R1", "after", 2)["rules"][0]["window"]["end_ms"] = 17000'
  judged 3 "VOID      R1 after only server 2: the proxy's rules are not the planned fault" "a rule less" $R1 \
    'del report("R1", "after", 2)["rules"][1]'
  judged 3 "VOID      R1 after only server 2: the proxy was never armed" "a proxy never armed" $R1 \
    'report("R1", "after", 2)["time_zero_unix_ms"] = None'
  judged 3 "rule 0 (first): the hold is +501 ms off its length at request 4" "a hold 501 ms too long" $R1 \
    'log("R1", "after", 2)[4]["held_ms"] = 5501'
  judged 3 "rule 0 (first): the hold is -501 ms off its length at request 4" "a hold 501 ms too short" $R1 \
    'log("R1", "after", 2)[4]["held_ms"] = 4499'
  judged 0 "PASS: cells R1" "a hold 500 ms too long" $R1 'log("R1", "after", 2)[4]["held_ms"] = 5500'
  judged 3 "rule 0 (first) held 72 requests and the log has 71 lines for it" "a log that lacks a line" $R1 \
    'del log("R1", "after", 2)[0]'
  judged 1 "MISSING   R1 after only server 2 proxy file:" "no report" $R1 'reports["R1", "after", "only", "2"] = None'
  judged 1 "FAIL      R1 after only server 2 proxy file is not one of store_fault_proxy" "a report without a field" $R1 \
    'del report("R1", "after", 2)["upstream_errors"]'
  judged 1 "the report states held_lowest 20 and held_highest 23, the schedule gives 21 and 23 for 93 requests" \
    "a report with a schedule of its own" $R1 'hold("R1", "after", 2, 1, 20); report("R1", "after", 2)["classes"][1]["held_lowest"] = 20'
  also "its held count is judged by the checker's schedule" "rule 1 (retry) held 20 of 93 requests, outside"
  judged 1 "STOP      R1 after only server 2 ravel_ingest_acknowledged_rows_lost_total = 5" "a lost row in a void cell" $R1 \
    'hold("R1", "after", 2, 1, 20); fig("R1", "after", 2, LOST, 5)'
  judged 1 "MISS      R1 after only server 1 gauge_peak = 500" "a miss beside a void server" $R1 \
    'hold("R1", "after", 2, 1, 20); fig("R1", "after", 1, "gauge_peak", 500)'
  judged 3 "VOID      R1 after only server 2 gauge_peak = 500" "a void server does not miss a band" $R1 \
    'hold("R1", "after", 2, 1, 20); fig("R1", "after", 2, "gauge_peak", 500)'
  judged 3 "VOID      R1 today only refuses: inside on 1 of 3 servers, void on 1, must hold on 2" \
    "2 of 3 is open with one void and one outside" $R1 'hold("R1", "today", 2, 1, 20); fig("R1", "today", 3, SHED, 0)'
}
judged 3 "VOID      S after only server 1: rule 0 (any) acts on every PUT and answered_2xx_before_end is 1" \
  "an answer inside a full hold" S today,after 'report("S", "after", 1)["classes"][0]["answered_2xx_before_end"] = 1'
judged 3 "VOID      S after only server 1: rule 0 (any): the window is -601 ms off its length at request 15" \
  "a window that closed early" S today,after 'log("S", "after", 1)[15]["held_ms"] -= 603'
judged 3 "VOID      S after only server 1: the proxy's rules are not the planned fault" "a prefix that is no shard's" S today,after \
  'report("S", "after", 1)["rules"][0]["key_prefix"] = "t/"'
judged 3 "VOID      O after 3s server 1: the proxy held no request, so no fault was injected" "a fault that met no request" \
  O today,after,piece_at_8 'hold("O", "after", 1, 0, 0, "3s")
report("O", "after", 1, "3s")["classes"][0].update(class_size=0, held_lowest=0, held_highest=0)'
also "a void step leaves the largest clean step open" "VOID      O after every server 1 largest_clean_step"

echo "# cell S"
S="S today,after"
# shellcheck disable=SC2086 # cells and arms are two words
{
  STOPS='
def stops(arm, server):
    """Admission stops in second 5 with no refusal."""
    for name, value in CLEAN.items():
        fig("S", arm, server, name, value)
    fig("S", arm, server, "first_refusal", -1)
    for second in (5, 6):
        fig("S", arm, server, "lines_admitted@%d" % second, 0)
def runs_on(arm, server):
    """Neither a refusal nor a second without a line."""
    stops(arm, server)
    for second in (5, 6):
        fig("S", arm, server, "lines_admitted@%d" % second, 140000)
'
  judged 0 "PASS      S today only server 1 outcome = first refusal at 5.4 s, lines admitted in every second" "S today refuses" $S
  also "the ratio is taken at the last second before the refusal" \
    "PASS      S after only server 1 gauge_ratio = 0.3006 at second 5 (150 / 499 MB), band at most 0.5"
  judged 0 "PASS      S today only server 2 outcome = no refusal, no line admitted in second 5" "S today stops admitting" $S \
    "$STOPS"'stops("today", 2)'
  also "the ratio is taken at the last second before the stop" "server 2 gauge_ratio = 0.3113 at second 4 (127 / 408 MB)"
  judged 1 "MISS      S today only server 2 outcome = no refusal, lines admitted in every second" "S today with neither" $S \
    "$STOPS"'runs_on("today", 2)'
  judged 1 "MISS      S today only server 2 outcome = first refusal at 4.4 s" "S today refuses too early" $S \
    'fig("S", "today", 2, "first_refusal", 4.4)'
  judged 1 "MISS      S today only server 2 outcome = first refusal at 6.6 s" "S today refuses too late" $S \
    'fig("S", "today", 2, "first_refusal", 6.6)'
  judged 0 "PASS      S after only server 2 outcome = no refusal, no line admitted in second 5" "S after stops admitting" $S \
    "$STOPS"'stops("after", 2)'
  judged 1 "MISS      S after only server 2 outcome = no refusal, lines admitted in every second, peak 301 MB" \
    "S after is clean with a high peak" $S 'fig("S", "after", 2, "gauge_peak", 301)'
  judged 1 "MISS      S after only server 2 outcome = first refusal at 7 s" "S after refuses" $S \
    'fig("S", "after", 2, SHED, 1); fig("S", "after", 2, "first_refusal", 7)'
  judged 0 "gauge_ratio = 0.5 at second 5" "a ratio of exactly 0.5" $S 'fig("S", "after", 2, "gauge@5", 249.5)'
  judged 1 "MISS      S after only server 2 gauge_ratio = 0.501 at second 5" "a ratio above 0.5" $S \
    'fig("S", "after", 2, "gauge@5", 250)'
  judged 1 "MISSING   S after only server 2 gauge@5" "a gauge second that is not there" $S 'fig("S", "after", 2, "gauge@5")'
  judged 1 "first_refusal = -1 and its counters rose" "a refusal with no time" $S 'fig("S", "today", 2, "first_refusal", -1)'
  judged 3 "VOID      S after only server 2 gauge_ratio" "a void today arm leaves the ratio open" $S \
    'report("S", "today", 2)["upstream_errors"] = 2'
}
judged 0 "not judged: S gauge_ratio: it needs the arms today and after, and one was selected" "S with one arm" S today
never "then no ratio is printed" "gauge_ratio ="

echo "# cell O"
O="O today,after,piece_at_8"
# shellcheck disable=SC2086 # cells and arms are two words
{
  CLEAN_AT='
def clean_at(arm, server, *steps):
    for step in (3, 4, 5, 6, 8):
        for name, value in (CLEAN if step in steps else REFUSES).items():
            fig("O", arm, server, name, value, step="%ds" % step)
'
  judged 0 "PASS      O today every server 1 largest_clean_step = 4s, band 4 to 5" "4 s is the largest clean step" $O
  judged 0 "server 3 largest_clean_step = 5s" "5 s is the largest clean step" $O "$CLEAN_AT"'clean_at("after", 3, 3, 4, 5)'
  judged 1 "MISS      O after every server 3 largest_clean_step = 6s" "6 s is the largest clean step" $O \
    "$CLEAN_AT"'clean_at("after", 3, 3, 4, 5, 6)'
  judged 1 "MISS      O piece_at_8 every server 3 largest_clean_step = 3s" "3 s is the largest clean step" $O \
    "$CLEAN_AT"'clean_at("piece_at_8", 3, 3)'
  judged 1 "largest_clean_step = clean at 5s and not at a shorter step" "a gap in the clean steps" $O \
    "$CLEAN_AT"'clean_at("after", 3, 3, 5)'
}

echo "# what was not judged"
python3 "$TMP/canned.py" "$TMP/partial" A,R1,N1 'fig("N1", "after", 1, "gauge_peak", 999)'
partial() { python3 "$CHECK" --bands "$BANDS" --bands-sha256 "$SHA" --run "$TMP/partial" "$@"; }
check 0 "cells not selected: B, S, O, N2, N3, N4, R1, R1c, R2, T, FF, H, SS" "a partial run names the other cells" \
  partial --cells A,N1 --arms today
also "and the other arms" "arms not selected: after, piece_at_8"
also "and the arms of a judged cell" "cell N1 was not judged in: after, piece_at_8"
also "and counts the lines it left" "lines of cells and arms that were not selected"
python3 "$TMP/canned.py" "$TMP/lost" A,R1 'fig("R1", "after", 1, LOST, 2)'
check 1 "STOP      R1 after only server 1 ravel_ingest_acknowledged_rows_lost_total = 2" "a lost row in a cell not selected" \
  python3 "$CHECK" --bands "$BANDS" --bands-sha256 "$SHA" --run "$TMP/lost" --cells A --arms today,after
python3 "$TMP/canned.py" "$TMP/odd" A,R1 'fig("R1", "after", 1, LOST, "5 ")'
check 1 "INVALID   R1 after only server 1 ravel_ingest_acknowledged_rows_lost_total = '5 '" \
  "a lost-row value that is no number, in a cell not selected" \
  python3 "$CHECK" --bands "$BANDS" --bands-sha256 "$SHA" --run "$TMP/odd" --cells A --arms today,after

echo "# usage"
check 64 "'M' is not in the band file" "cell M" partial --cells M --arms today
check 64 "'K' is not in the band file" "cell K" partial --cells A,K --arms today
check 64 "'later' is not in the band file" "an unknown arm" partial --cells A --arms later
check 64 "required: --arms" "no --arms" partial --cells A
check 64 "required: --cells" "no --cells" partial --arms today
check 64 "cell A has the arms today, after, and --arms has none of them" "a cell with no selected arm" \
  partial --cells A,N1 --arms piece_at_8
check 64 "is not a directory" "no run directory" \
  python3 "$CHECK" --bands "$BANDS" --bands-sha256 "$SHA" --run "$TMP/none" --cells A --arms today
check 64 "required: --bands-sha256" "no hash" \
  python3 "$CHECK" --bands "$BANDS" --run "$TMP/partial" --cells A --arms today
ZEROS=$(printf '0%.0s' $(seq 64))
check 64 "nothing was judged" "a wrong hash" \
  python3 "$CHECK" --bands "$BANDS" --bands-sha256 "$ZEROS" --run "$TMP/partial" --cells A --arms today
never "a wrong hash prints no verdict" "PASS"
echo "not [ a band file" > "$TMP/broken.toml"
check 64 "the SHA-256 of $TMP/broken.toml is" "a wrong hash is refused before the file is parsed" \
  python3 "$CHECK" --bands "$TMP/broken.toml" --bands-sha256 "$SHA" --run "$TMP/partial" --cells A --arms today
check 64 "needs Python 3.11 or later (tomllib); this is 3.10" "an older Python" \
  python3 -c 'import runpy, sys; sys.version_info = (3, 10, 0); runpy.run_path(sys.argv[1], run_name="__main__")' "$CHECK"

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
