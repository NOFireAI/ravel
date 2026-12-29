#!/usr/bin/env bash
# Case suite of the cost ledger run (scripts/bench/cost-ledger-run.sh,
# cost_ledger_run.py): the judge on canned scrapes and ledgers, and the client
# against a fake server on loopback. No store, no ravel binary.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
RUN="$HERE/cost-ledger-run.sh"
CLIENT="$HERE/cost_ledger_run.py"
# The scrapes and the report that ravel-cli's own tests hold.
FIXTURE="$HERE/../../services/ravel-cli/tests/fixtures/cost_ledger"

TMP=$(mktemp -d)
FAKE_PID=""
cleanup() {
  if [ -n "$FAKE_PID" ]; then kill "$FAKE_PID" 2> /dev/null || true; fi
  rm -rf "$TMP"
}
trap cleanup EXIT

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

# expect NAME CODE TEXT COMMAND...: the command exits CODE and its output
# contains TEXT.
expect() {
  local name=$1 want=$2 text=$3 code=0
  shift 3
  "$@" > "$TMP/out" 2>&1 || code=$?
  if [ "$code" -eq "$want" ] && grep -qF -- "$text" "$TMP/out"; then
    ok "$name"
  else
    bad "$name: exit $code, want $want with \"$text\""
    sed 's/^/     /' "$TMP/out"
  fi
}

# A passing run in DIR, with one figure changed.
# usage: canned.py DIR [FIGURE below|above|missing|doubled]
cat > "$TMP/canned.py" << 'EOF'
import json, os, sys

out, figure, how = (sys.argv[1:] + ["", ""])[:3]
want = dict(l.split("\t")[:2] for l in open(os.path.join(os.path.dirname(out), "figures")))
want = {k: int(v) for k, v in want.items()}
want.update(send_window_seconds=10, data_puts_logs=20, data_puts_metrics=4)
high = {"send_window_seconds": 21, "data_puts_logs": 45, "data_puts_metrics": 45}
if figure and figure not in want:
    sys.exit("no figure " + figure)
if how == "above":
    want[figure] = high.get(figure, want[figure] + 1)
if how == "below":
    want[figure] = 3 if figure.startswith("data_puts") else want[figure] - 1

def lines(name):
    """How often the source of a figure is there."""
    return 1 if name != figure else {"missing": 0, "doubled": 2}.get(how, 1)

def write(name, text):
    with open(os.path.join(out, name), "w") as f:
        f.write(text)

def keyed(pairs):
    """An object whose member NAME comes from figure FIGURE: repeated or left
    out as asked. `again:` is taken off after the dump."""
    obj = {}
    for key, name in pairs:
        for n in range(lines(name)):
            obj["again:" * n + key] = want[name]
    return obj

CLIENT = ["requests_sent_logs", "requests_sent_metrics", "requests_acknowledged_logs",
          "requests_acknowledged_metrics", "send_window_seconds", "queries_sent", "queries_answered"]
write("client.tsv", "".join("%s\t%s\n" % (n, want[n]) * lines(n) for n in CLIENT))
write("exits.tsv", "".join("%s\t%s\n" % (n.replace("exit_", ""), want[n]) * lines(n)
                           for n in ("ledger_exit_json", "ledger_exit_markdown")))
write("ledger.md", "# Cost ledger\n\n## Bill\n\n" + "no bill joined\n" * lines("bill_line"))
write("run.txt", "run: canned\n")

def scrape(rises):
    """Counters that start at 7, so that a judge that reads one scrape alone
    is wrong."""
    text = ""
    for signal in ("logs", "metrics", "spans"):
        name = "requests_counted_" + signal
        for source in ("header", "default"):
            moves = source == "default" and name in want
            line = 'ravel_ingest_acknowledgements_total{mode="all",signal="%s",ack_mode="buffered",source="%s"} %d\n' % (
                signal, source, 7 + (want[name] if moves and rises else 0))
            text += line * (lines(name) if moves else 1)
    for op in ("put", "get", "head", "list", "list_delimited", "delete"):
        for task in ("ingest", "harness", "unattributed"):
            name = "calls_" + task
            moves = name in want and op == "list"
            rise = want[name] if moves else 5 if task == "ingest" else 0
            line = 'ravel_store_calls_total{mode="all",op="%s",task="%s"} %d\n' % (op, task, 7 + (rise if rises else 0))
            text += line * (lines(name) if moves else 1)
    return text

write("before.prom", scrape(False))
write("after.prom", scrape(True))

puts = []
for signal in ("logs", "metrics"):
    name = "data_puts_" + signal
    if lines(name):
        # Two triggers that add up; the doubled case repeats one of them.
        puts.append({"trigger": "manual", "signal": signal, "data_puts": 1, "body_bytes": 10})
    puts += [{"trigger": "age", "signal": signal, "data_puts": want[name] - 1, "body_bytes": 10}] * lines(name)
ledger = {
    "requests": {"rows": [{"task": "ingest", "op": "put", "attempts": 24}], "total": {"nanodollars": 120000}},
    "ingest_data_puts": {"rows": puts, "body_bytes": 40},
    "unit_costs": {
        "per_billion_rows": {"nanodollars": 5, "rows_admitted_by_signal": dict(
            keyed([("logs", "rows_admitted_logs"), ("metrics", "rows_admitted_metrics")]), spans=0)},
        "per_thousand_queries": dict(
            keyed([("queries", "queries_counted")]), nanodollars=5,
            queries_by_workload_class=keyed([("interactive", "queries_interactive")])),
        "per_gib_month": {"nanodollars": None, "reason": "nothing is priced"},
    },
    "apart": {"tasks": [{"task": t, "attempts": want["attempts_" + t]} for t in ("harness", "unattributed")
                        for _ in range(lines("attempts_" + t))]},
    "background": {"nanodollars": 9},
}
write("ledger.json", json.dumps(ledger).replace("again:", ""))
write("inventory.json", json.dumps({"total": {"objects": 3, "bytes": 30}}))
write("expected.tsv", open(os.path.join(os.path.dirname(out), "figures")).read())
EOF

canned() {
  rm -rf "$TMP/run"
  mkdir "$TMP/run"
  python3 "$TMP/canned.py" "$TMP/run" "$@"
}

# judged FIGURE HOW TEXT: the canned run fails on that figure alone.
judged() {
  local figure=$1 how=$2 text=$3 code=0 failing
  canned "$figure" "$how"
  "$RUN" judge "$TMP/run" > "$TMP/out" 2>&1 || code=$?
  failing=$(grep '| FAIL' "$TMP/run/judged.md" || true)
  if [ "$code" -eq 1 ] && [ "$(grep -c . <<< "$failing")" -eq 1 ] \
    && [[ "$failing" == "| $figure |"* ]] && [[ "$failing" == *"| FAIL: $text |"* ]]; then
    ok "$figure $how"
  else
    bad "$figure $how: exit $code, want 1 with one failing row \"$text\", got: ${failing:-no failing row}"
  fi
}

# --- the figures -------------------------------------------------------------

"$RUN" figures > "$TMP/figures"
expect "a run with every figure in its band passes" 0 "22 of 22 figures passed." \
  bash -c "mkdir '$TMP/run' && python3 '$TMP/canned.py' '$TMP/run' && '$RUN' judge '$TMP/run'"

while IFS=$'\t' read -r figure low _; do
  if [ "$figure" != bill_line ]; then judged "$figure" above "outside the band"; fi
  if [ "$low" -gt 0 ] && [ "$figure" != bill_line ]; then judged "$figure" below "outside the band"; fi
  judged "$figure" missing missing
  judged "$figure" doubled "present 2 times"
done < "$TMP/figures"

expect "the bands follow from the constants" 0 $'data_puts_logs\t4\t44\t' "$RUN" figures
expect "a band states its formula" 0 $'rows_admitted_logs\t64000\t64000\trows sent: REQUESTS x LOG_RECORDS' "$RUN" figures

# --- the judge's inputs ------------------------------------------------------

canned
rm "$TMP/run/ledger.json" "$TMP/run/after.prom"
expect "a run with no ledger and no second scrape fails" 1 "| rows_admitted_logs | 64000 | none | FAIL: missing |" \
  "$RUN" judge "$TMP/run"
canned
sed -i '/^bill_line/d' "$TMP/run/expected.tsv"
expect "a figure left out of expected.tsv is refused" 1 "differ on the figures ['bill_line']" "$RUN" judge "$TMP/run"
canned
sed -i '/^bill_line/p' "$TMP/run/expected.tsv"
expect "a figure stated twice is refused" 1 "names a figure twice" "$RUN" judge "$TMP/run"
canned
rm "$TMP/run/expected.tsv"
expect "a run with nothing stated is refused" 1 "absent, empty or names a figure twice" "$RUN" judge "$TMP/run"
canned
expect "a cost nobody knows is recorded, not judged" 0 "| per_gib_month | not known |" "$RUN" judge "$TMP/run"

# The names the judge reads are the ones the ledger writes.
canned
cp "$FIXTURE/before.prom" "$FIXTURE/after.prom" "$TMP/run/"
cp "$FIXTURE/report.json" "$TMP/run/ledger.json"
cp "$FIXTURE/report.md" "$TMP/run/ledger.md"
"$RUN" judge "$TMP/run" > /dev/null 2>&1 || true
for row in "rows_admitted_logs | 64000 | 250000" "rows_admitted_metrics | 50000 | 400000" "data_puts_logs | 4 to 44 | 320" \
  "data_puts_metrics | 4 to 44 | 150" "queries_counted | 40 | 50" "queries_interactive | 40 | 40" \
  "attempts_harness | 0 | 1" "attempts_unattributed | 0 | 0" "calls_harness | 0 | 1" "calls_unattributed | 0 | 0" \
  "bill_line | 1 | 1"; do
  if grep -qF "| $row |" "$TMP/run/judged.md"; then
    ok "in ravel-cli's own report: $row"
  else
    bad "in ravel-cli's own report: want $row, got: $(grep -F "| ${row%% *} |" "$TMP/run/judged.md")"
  fi
done

# --- the client --------------------------------------------------------------

# /metrics answers scrape N as if a pass and a fold ended between any two; the
# writes and queries answer as the file `mode` says.
cat > "$TMP/fake.py" << 'EOF'
import http.server, json, sys

tmp, scrapes = sys.argv[1], 0

class Fake(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def answer(self, body):
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        partial = open(tmp + "/mode").read() == "partial" and self.path == "/v1/logs"
        self.answer(b"\x0a\x02\x08\x05" if partial else b"")

    def do_GET(self):
        global scrapes
        mode = open(tmp + "/mode").read()
        if self.path == "/metrics":
            scrapes += 1
            moved = 0 if mode == "stuck" else scrapes
            rows = 3 if mode == "stuck" else 0
            self.answer("".join(
                ["ravel_maintain_last_cycle_completed_timestamp_seconds{mode=\"all\"} %d\n" % moved]
                + ["ravel_catalog_fold_cycles_total{mode=\"all\",signal=\"%s\"} %d\n" % (s, moved) for s in ("logs", "metrics")]
                + ["ravel_ingest_acknowledged_rows_unwritten{mode=\"all\",signal=\"%s\"} %d\n" % (s, rows) for s in ("logs", "metrics")]
            ).encode())
        elif self.path.startswith("/api/v1/series"):
            self.answer(json.dumps({"data": [{}] * 6}).encode())
        elif self.path.startswith("/api/v1/query_range"):
            self.answer(json.dumps({"data": {"result": [{}] * 5}}).encode())
        else:
            count = 6 if "count%28" in self.path else 10
            count -= mode == "short" and count == 10
            self.answer(json.dumps({"data": {"result": [{"value": [0, str(count)]}]}}).encode())

server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Fake)
with open(tmp + "/port.new", "w") as f:
    f.write(str(server.server_port))
import os
os.rename(tmp + "/port.new", tmp + "/port")
server.serve_forever()
EOF
echo "token=tenant" > "$TMP/token"
printf good > "$TMP/mode"
python3 "$TMP/fake.py" "$TMP" &
FAKE_PID=$!
for _ in $(seq 1 100); do
  [ ! -f "$TMP/port" ] || break
  sleep 0.1
done
URL="http://127.0.0.1:$(cat "$TMP/port")"

send() {
  rm -f "$TMP/client.tsv"
  python3 "$CLIENT" send --url "$URL" --token-file "$TMP/token" --requests 2 --records 5 --services 2 --series 6 \
    --interval-ms 1 --window-max "$1" --out "$TMP/client.tsv" && cat "$TMP/client.tsv"
}
ask() {
  python3 "$CLIENT" query --url "$URL" --token-file "$TMP/token" --rounds 2 --rows 10 --series 6 --out "$TMP/asked.tsv" \
    && cat "$TMP/asked.tsv"
}
expect "requests acknowledged in full are counted" 0 $'requests_acknowledged_logs\t2' send 20
expect "a send phase above the window is refused" 1 "above the 0 s" send 0
expect "queries with the expected answers are counted" 0 $'queries_answered\t8' ask
expect "the background wait ends after two passes and folds" 0 "maintenance passes: 2" \
  python3 "$CLIENT" wait --url "$URL" --for background --timeout 20
expect "the flushed wait ends with no row only in memory" 0 "rows only in memory" \
  python3 "$CLIENT" wait --url "$URL" --for flushed --timeout 20
printf partial > "$TMP/mode"
expect "a partial success is not an acknowledgement" 1 "not acknowledged in full: logs request 0" send 20
if [ "$(grep -c $'^requests_acknowledged_logs\t0$' "$TMP/client.tsv")" -eq 1 ]; then
  ok "a partial success is recorded as sent and not acknowledged"
else
  bad "a partial success is recorded as sent and not acknowledged"
fi
printf short > "$TMP/mode"
expect "a query that misses a row fails" 1 "logs: got 9.0, want 10" ask
printf stuck > "$TMP/mode"
expect "a flush that does not come fails the run" 1 "no flushed after 1 s" \
  python3 "$CLIENT" wait --url "$URL" --for flushed --timeout 1
expect "a maintenance loop that does not run fails the run" 1 "no background after 1 s" \
  python3 "$CLIENT" wait --url "$URL" --for background --timeout 1

# --- usage -------------------------------------------------------------------

expect "an unknown flag is bad usage" 64 "usage: cost-ledger-run.sh" "$RUN" --what
expect "--out needs a directory" 64 "usage: cost-ledger-run.sh" "$RUN" --out
expect "a run with no store is refused" 64 "RAVEL_S3_BUCKET is not set" env -u RAVEL_S3_BUCKET "$RUN"
STORE=(env RAVEL_S3_BUCKET=b RAVEL_S3_REGION=r RAVEL_S3_ACCESS_KEY=a RAVEL_S3_SECRET_KEY=s)
expect "a missing binary is refused" 64 "no binary at $TMP/none" "${STORE[@]}" COST_LEDGER_SERVER="$TMP/none" "$RUN"
expect "an output directory that exists is refused" 64 "exists: a run writes to a new directory" \
  "${STORE[@]}" COST_LEDGER_SERVER=/bin/true COST_LEDGER_CLI=/bin/true "$RUN" --out "$TMP"
expect "a run id that is no tenant name is refused" 64 "COST_LEDGER_RUN_ID may hold" \
  "${STORE[@]}" COST_LEDGER_RUN_ID=a/b "$RUN"

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
