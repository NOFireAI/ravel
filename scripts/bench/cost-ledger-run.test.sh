#!/usr/bin/env bash
# Case suite of the cost ledger run (scripts/bench/cost-ledger-run.sh,
# cost_ledger_run.py): the judge on canned scrapes and ledgers, and the client
# against a fake server on loopback. No store, no ravel binary.
set -euo pipefail

# The workflow sets the mode for its whole job. Each case names the mode it is
# for, and a case of the short mode in the other one waits for the next hour.
unset COST_LEDGER_MODE

HERE=$(cd "$(dirname "$0")" && pwd)
RUN="$HERE/cost-ledger-run.sh"
CLIENT="$HERE/cost_ledger_run.py"
# The scrapes and the report that ravel-cli's own tests hold.
FIXTURE="$HERE/../../services/ravel-cli/tests/fixtures/cost_ledger"

TMP=$(mktemp -d)
FAKE_PID=""
cleanup() {
  local file
  if [ -n "$FAKE_PID" ]; then kill "$FAKE_PID" 2> /dev/null || true; fi
  # The servers of the whole runs, should a run have left one.
  for file in "$TMP"/*/fake.pid; do
    if [ -f "$file" ]; then kill -KILL "$(cat "$file")" 2> /dev/null || true; fi
  done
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
want = {k: int(float(v)) for k, v in want.items()}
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

# The server of the client's cases, and of the whole run below. /metrics answers
# scrape N as if a pass and a fold ended between any two. The file `mode` changes
# the answers: a word, or NAME=VALUE pairs that set figures of /metrics. A VALUE
# of A,B,C is the figure at each scrape since the mode was set, C from then on.
# With a file `stubborn` the server ignores SIGTERM.
# usage: fake.py DIR [PORT ROWS SERIES]
cat > "$TMP/fake.py" << 'EOF'
import http.server, json, os, signal, sys, time

tmp, scrapes = sys.argv[1], 0
mode_now, mode_scrapes = None, 0
if os.path.exists(tmp + "/stubborn"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
with open(tmp + "/fake.pid", "w") as f:
    f.write(str(os.getpid()))
port, rows_sent, series_sent = [int(a) for a in sys.argv[2:]] or (0, 10, 6)

def metrics(mode):
    global mode_now, mode_scrapes
    mode_scrapes = mode_scrapes + 1 if mode == mode_now else 0
    mode_now = mode
    moved = 0 if mode == "stuck" else scrapes
    now = {"folds": moved, "tenants": 1, "failed": 0, "restarts": 0, "undiscovered": 0, "unheld": 0, "unscanned": 0}
    if "=" in mode:
        for name, value in (pair.split("=") for pair in mode.split()):
            steps = value.split(",")
            now[name] = steps[min(mode_scrapes, len(steps) - 1)]
    # A figure that rises with every scrape.
    now = {name: moved if value == "rising" else int(value) for name, value in now.items()}
    text = "ravel_maintain_last_cycle_completed_timestamp_seconds{mode=\"all\"} %d\n" % moved
    text += "ravel_maintain_tenants_maintained{mode=\"all\"} %d\n" % now["tenants"]
    text += "ravel_maintain_tenant_discovery_failures_total{mode=\"all\"} %d\n" % now["undiscovered"]
    text += "ravel_maintain_legal_hold_refresh_failures_total{mode=\"all\"} %d\n" % now["unheld"]
    # As on a bucket with no deployment key, the series are absent unless set.
    if "refused" in now:
        text += "ravel_compat_publish_refused_total{mode=\"all\",family=\"rseg\",reason=\"view_stale\"} 0\n"
        text += "ravel_compat_publish_refused_total{mode=\"all\",family=\"csnap\",reason=\"view_stale\"} %d\n" % now["refused"]
    text += "ravel_admission_admitted_total{mode=\"all\",tenant_hash=\"%s\"} 1\n" % ("ab" * 16)
    # A provisioning check that fails is of one signal; here it is the spans.
    for signal in ("metrics", "logs", "spans"):
        text += "ravel_maintain_units_scan_failed{mode=\"all\",signal=\"%s\"} %d\n" % (
            signal, now["unscanned"] if signal == "spans" else 0)
    for signal in ("logs", "metrics"):
        labels = "{mode=\"all\",signal=\"%s\"}" % signal
        text += "ravel_catalog_fold_cycles_total%s %d\n" % (labels, now["folds"])
        text += "ravel_catalog_fold_failures_total%s %d\n" % (labels, now["failed"])
        text += "ravel_catalog_fold_loop_restarts_total%s %d\n" % (labels, now["restarts"])
        text += "ravel_ingest_acknowledged_rows_unwritten%s %d\n" % (labels, 3 if mode == "stuck" else 0)
    return text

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
        if mode == "slow" and self.path != "/metrics":
            time.sleep(2)
        if mode == "gone" and self.path != "/metrics":
            self.close_connection = True
            return
        if self.path == "/metrics":
            scrapes += 1
            self.answer(metrics(mode).encode())
        elif self.path.startswith("/api/v1/series"):
            self.answer(json.dumps({"data": [{}] * series_sent}).encode())
        elif self.path.startswith("/api/v1/query_range"):
            self.answer(json.dumps({"data": {"result": [{}] * 5}}).encode())
        else:
            count = series_sent if "count%28" in self.path else rows_sent
            count -= mode == "short" and count == rows_sent
            self.answer(json.dumps({"data": {"result": [{"value": [0, str(count)]}]}}).encode())

server = http.server.ThreadingHTTPServer(("127.0.0.1", port), Fake)
with open(tmp + "/port.new", "w") as f:
    f.write(str(server.server_port))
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
  python3 "$CLIENT" query --url "$URL" --token-file "$TMP/token" --rounds 2 --rows 10 --series 6 --timeout "${1:-20}" --out "$TMP/asked.tsv" \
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
printf slow > "$TMP/mode"
expect "a query without an answer in time fails" 1 "no answer to the query metrics instant within 1 s" ask 1
expect "a slow answer in time is counted" 0 $'queries_answered\t8' ask
printf gone > "$TMP/mode"
expect "a query whose connection closes fails" 1 "no answer to the query metrics instant: RemoteDisconnected" ask
printf stuck > "$TMP/mode"
expect "a flush that does not come fails the run" 1 "no flushed after 1 s" \
  python3 "$CLIENT" wait --url "$URL" --for flushed --timeout 1
expect "a maintenance loop that does not run fails the run" 1 "no background after 1 s" \
  python3 "$CLIENT" wait --url "$URL" --for background --timeout 1

# --- two folds of this run's tenant ------------------------------------------

# background BEFORE AFTER: the background wait from a scrape with the figures
# BEFORE, on a server that has the figures AFTER from then on.
background() {
  printf '%s' "$1" > "$TMP/mode"
  python3 "$CLIENT" scrape --url "$URL" --out "$TMP/since.prom"
  printf '%s' "$2" > "$TMP/mode"
  python3 "$CLIENT" wait --url "$URL" --for background --since "$TMP/since.prom" --timeout 2
}
expect "two folds of the only tenant are enough" 0 "of 2 each that hold two of each of 1 tenants" \
  background "folds=7 tenants=1" "folds=9 tenants=1"
# The two folds may be one of each tenant.
expect "two folds in all, one of this tenant, are not enough" 1 "of 5 each that hold two of each of 2 tenants" \
  background "folds=7 tenants=2" "folds=9 tenants=2"
# They may be 2 of the round that was running, after this tenant's turn, the 3 of
# the next round and 2 of the third, before its turn.
expect "seven folds of three tenants can hold one tenant only once" 1 "of 8 each" \
  background "folds=7 tenants=3" "folds=14 tenants=3"
expect "eight folds of three tenants hold each one twice" 0 "of 8 each that hold two of each of 3 tenants" \
  background "folds=7 tenants=3" "folds=15 tenants=3"
expect "a tenant that is new to the bucket is counted" 1 "of 5 each" background "folds=7 tenants=1" "folds=9 tenants=2"
expect "a failed fold starts the count again" 1 "'logs': 0.0" \
  background "folds=7 tenants=3 failed=1" "folds=15 tenants=3 failed=2"
for text in "started again 1 times (ravel_catalog_fold_failures_total logs 1 to 2, ravel_catalog_fold_failures_total metrics 1 to 2)" \
  "a failed fold of any tenant" "a refused write of any family"; do
  if grep -qF "$text" "$TMP/out"; then
    ok "the timeout message says: $text"
  else
    bad "the timeout message says: $text, got: $(cat "$TMP/out")"
  fi
done
expect "enough folds after a failed one end the wait" 0 "started again 1 times" \
  background "folds=7 tenants=1 failed=1" "folds=8,10 tenants=1 failed=2"
# The other tenant folds first and this one panics: the loop starts again after
# 1, 2, 4 and 8 s, and folds the other tenant once in each of five attempts.
expect "five folds of the other tenant by a loop that panics are not enough" 1 \
  "ravel_catalog_fold_loop_restarts_total logs 0 to" \
  background "folds=7 tenants=2 restarts=0" "folds=8,9,10,11,12 tenants=2 restarts=1,2,3,4,5"
expect "a refused fold starts the count again" 1 "'logs': 0.0" \
  background "folds=7 tenants=3 refused=1" "folds=15 tenants=3 refused=2"
expect "a keyed bucket with no refusal is waited for as any other" 0 "of 8 each" \
  background "folds=7 tenants=3 refused=1" "folds=15 tenants=3 refused=1"
expect "a pass that found no tenants is not a pass" 1 "maintenance passes: 0 of 2" \
  background "folds=7 undiscovered=rising" "folds=15 undiscovered=rising"
expect "a pass that skipped a tenant is not a pass" 1 "maintenance passes: 0 of 2" \
  background "folds=7 unheld=rising" "folds=15 unheld=rising"
# The gauge has the figure of one pass, so it is the same after each of them.
expect "a pass that skipped the units of a signal is not a pass" 1 "maintenance passes: 0 of 2" \
  background "folds=7 unscanned=4" "folds=15 unscanned=4"

# --- the hours of the bill ---------------------------------------------------

# billed NAME STARTED ENDED FROM TO
billed() {
  local code=0
  python3 "$CLIENT" bill --started "$2" --ended "$3" > "$TMP/out" 2>&1 || code=$?
  if [ "$code" -eq 0 ] && [ "$(cat "$TMP/out")" = "bill from: $4"$'\n'"bill to: $5" ]; then
    ok "$1"
  else
    bad "$1: exit $code, got: $(cat "$TMP/out")"
  fi
}
billed "a run inside one hour is billed in that hour" \
  2026-12-29T10:05:00Z 2026-12-29T10:07:30Z 2026-12-29T10:00:00Z 2026-12-29T11:00:00Z
billed "a run that crosses an hour is billed in both" \
  2026-12-31T23:59:30Z 2027-01-01T00:01:00Z 2026-12-31T23:00:00Z 2027-01-01T01:00:00Z
billed "a run that ends on the hour is billed in the hour it ends in too" \
  2026-12-29T10:58:00Z 2026-12-29T11:00:00Z 2026-12-29T10:00:00Z 2026-12-29T12:00:00Z
expect "an end before the start is refused" 1 "before it started" \
  python3 "$CLIENT" bill --started 2026-12-29T11:00:00Z --ended 2026-12-29T10:59:59Z

# --- run.txt of a whole run --------------------------------------------------

# The script against the fake server and a ravel-cli that answers with nothing
# to judge, so a run ends with exit 1 after its last step. The runs are
# independent, each with its own directory and ports, and run at the same time.
cat > "$TMP/server" << EOF
#!/usr/bin/env bash
while [ "\$1" != --listen-http ]; do shift; done
exec python3 "$TMP/fake.py" "\$FAKE_DIR" "\${2##*:}" 64000 500
EOF
cat > "$TMP/cli" << EOF
#!/usr/bin/env bash
[ ! -f "\$FAKE_DIR/no-store" ] || exit 1
echo '{"total": {"objects": 1}}'
EOF
# Ahead of the real ones in PATH: a sleep of 0.1 s, so that the 120 s bound of a
# stop is 12 s here, and a python3 that cannot compute bill hours.
mkdir "$TMP/fast" "$TMP/no-bill-bin" "$TMP/judge-ok-bin"
# A python3 whose judge passes whatever the run holds, so that the exit code of
# a run is that of its economics.
cat > "$TMP/judge-ok-bin/python3" << EOF
#!/usr/bin/env bash
[ "\${2:-}" != judge ] || exit 0
exec "$(command -v python3)" "\$@"
EOF
chmod +x "$TMP/judge-ok-bin/python3"
cat > "$TMP/fast/sleep" << EOF
#!/usr/bin/env bash
exec "$(command -v sleep)" 0.1
EOF
cat > "$TMP/no-bill-bin/python3" << EOF
#!/usr/bin/env bash
[ "\${2:-}" != bill ] || exit 1
exec "$(command -v python3)" "\$@"
EOF
chmod +x "$TMP/server" "$TMP/cli" "$TMP/fast/sleep" "$TMP/no-bill-bin/python3"
# Five pairs of free ports next to each other.
read -r -a FREE < <(python3 -c '
import socket
held, pairs = [], []
while len(pairs) < 5:
    a, b = socket.socket(), socket.socket()
    held += [a, b]
    a.bind(("127.0.0.1", 0))
    try:
        b.bind(("127.0.0.1", a.getsockname()[1] + 1))
    except (OSError, OverflowError):
        continue
    pairs.append(str(a.getsockname()[1]))
print(*pairs)')
# whole NAME PORT [PATH_ENTRY]: a run in $TMP/NAME/run, its output and exit code
# beside it.
whole() {
  local dir=$TMP/$1 code=0
  env RAVEL_S3_BUCKET=b RAVEL_S3_REGION=r RAVEL_S3_ACCESS_KEY=a RAVEL_S3_SECRET_KEY=s COST_LEDGER_COMMIT=c \
    PATH="${3:+$3:}$PATH" FAKE_DIR="$dir" COST_LEDGER_PORT="$2" COST_LEDGER_SERVER="$TMP/server" \
    COST_LEDGER_REGION_PROFILE="${REGION:-}" \
    COST_LEDGER_CLI="$TMP/cli" "$RUN" --out "$dir/run" > "$dir/out" 2>&1 || code=$?
  echo "$code" > "$dir/code"
}
# came_out NAME: what that run printed, and its exit code.
came_out() {
  cat "$TMP/$1/out"
  return "$(cat "$TMP/$1/code")"
}
for name in whole early stubborn no-bill judge-ok; do
  mkdir "$TMP/$name"
  printf good > "$TMP/$name/mode"
done
touch "$TMP/early/no-store" "$TMP/stubborn/stubborn"
REGION="$HERE/cost-profiles/s3-eu-central-1.toml" whole whole "${FREE[0]}" &
RUNS=("$!")
whole stubborn "${FREE[1]}" "$TMP/fast" &
RUNS+=("$!")
whole no-bill "${FREE[2]}" "$TMP/no-bill-bin" &
RUNS+=("$!")
wait "${RUNS[@]}"
# It ends before it starts a server, so it can have the port of a finished run.
whole early "${FREE[0]}"
whole judge-ok "${FREE[1]}" "$TMP/judge-ok-bin"

# The row passes only when the script itself ran ravel-cli cost ledger.
expect "a run goes on to the judge" 1 "| ledger_exit_markdown | 0 | 0 | pass |" came_out whole
RUN_TXT="$TMP/whole/run/run.txt"
TIME='20[0-9]{2}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z'
for line in "started: $TIME" "first scrape: $TIME" "second scrape: $TIME" "ended: $TIME" \
  "bill from: ${TIME%%:*}:00:00Z" "bill to: ${TIME%%:*}:00:00Z"; do
  if [ "$(grep -cxE "$line" "$RUN_TXT")" -eq 1 ] && [ "$(grep -cxE "$line" "$TMP/whole/run/judged.md")" -eq 1 ]; then
    ok "in run.txt and judged.md once: ${line%%: *}"
  else
    bad "in run.txt and judged.md once: ${line%%: *}, got: $(cat "$RUN_TXT")"
  fi
done
stamps=$(sed -nE 's/^(started|first scrape|second scrape|ended): //p' "$RUN_TXT")
if [ "$(wc -l <<< "$stamps")" -eq 4 ] && sort -c <<< "$stamps"; then
  ok "the times of a run are in order"
else
  bad "the times of a run are in order: $stamps"
fi
expect "a run that stops early fails" 1 "could not list the bucket" came_out early
if [ "$(grep -cE "^(ended|bill from|bill to): " "$TMP/early/run/run.txt")" -eq 3 ] \
  && ! grep -q "scrape: " "$TMP/early/run/run.txt" && grep -q "^bill to: " "$TMP/early/run/judged.md"; then
  ok "a run that stops early has its end and its hours, and no scrape"
else
  bad "a run that stops early has its end and its hours, and no scrape: $(cat "$TMP/early/run/run.txt")"
fi
expect "a server that ignores SIGTERM fails the run" 1 "the server did not stop by itself: killed" came_out stubborn
# A zombie has exited: it only waits for its parent to collect it.
stubborn=$(ps -o stat= -p "$(cat "$TMP/stubborn/fake.pid")" || true)
if [[ "$stubborn" =~ ^(Z.*)?$ ]] && [ "$(grep -c '^ended: ' "$TMP/stubborn/run/run.txt")" -eq 1 ]; then
  ok "a server that ignores SIGTERM is gone when the run has ended"
else
  bad "a server that ignores SIGTERM is gone when the run has ended: state \"$stubborn\", $(cat "$TMP/stubborn/run/run.txt")"
fi
expect "a run whose bill hours cannot be computed fails" 1 "failed, exit 1" came_out no-bill
if [ "$(grep -c '^ended: ' "$TMP/no-bill/run/run.txt")" -eq 1 ] && ! grep -q '^bill ' "$TMP/no-bill/run/run.txt" \
  && [ ! -e "$TMP/no-bill/run/ledger.json" ]; then
  ok "such a run has its end, no hours and no ledger"
else
  bad "such a run has its end, no hours and no ledger: $(cat "$TMP/no-bill/run/run.txt")"
fi

# --- the sealed hour: a whole run --------------------------------------------

# A run by a clock that starts at 23:48:30 and goes 400 times as fast, for the
# script (date, sleep), its client and the server (time, through sitecustomize).
# The sending is left out: client.tsv gets what it would have written.
mkdir "$TMP/clock" "$TMP/clock-py"
CLOCK_FROM=$(date -u -d 2026-12-29T23:48:30Z +%s)
cat > "$TMP/clock-py/sitecustomize.py" << 'EOF'
import os, time
start, began, speed = (float(v) for v in open(os.environ["FAKE_DIR"] + "/clock").read().split())
real, nap = time.time, time.sleep
time.time = lambda: start + (real() - began) * speed
time.monotonic = time.time
time.sleep = lambda s: nap(s / speed)
EOF
cat > "$TMP/clock/date" << EOF
#!/usr/bin/env bash
read -r start began speed < "\$FAKE_DIR/clock"
now=\$(awk -v s="\$start" -v b="\$began" -v n="\$("$(command -v date)" +%s.%N)" -v k="\$speed" 'BEGIN { printf "%d", s + (n - b) * k }')
exec "$(command -v date)" -u -d "@\$now" "\${@: -1}"
EOF
# No shorter than 0.1 s, so that the 120 s bound of a stop is 12 s.
cat > "$TMP/clock/sleep" << EOF
#!/usr/bin/env bash
read -r _ _ speed < "\$FAKE_DIR/clock"
exec "$(command -v sleep)" "\$(awk -v s="\$1" -v k="\$speed" 'BEGIN { t = s / k; print (t < 0.1 ? 0.1 : t) }')"
EOF
cat > "$TMP/clock/python3" << EOF
#!/usr/bin/env bash
if [ "\${2:-}" = send ]; then
  echo "\$*" > "\$FAKE_DIR/send-args"
  printf '%s\t600\n' requests_{sent,acknowledged}_{logs,metrics} > "\${@: -1}"
  exit 0
fi
if [ "\${2:-}" = query ]; then echo "\$*" > "\$FAKE_DIR/query-args"; fi
PYTHONPATH="$TMP/clock-py" exec "$(command -v python3)" "\$@"
EOF
cat > "$TMP/clock-server" << EOF
#!/usr/bin/env bash
echo "\$*" > "\$FAKE_DIR/server-args"
while [ "\$1" != --listen-http ]; do shift; done
exec python3 "$TMP/long.py" "\$FAKE_DIR" "\${2##*:}"
EOF
cat > "$TMP/clock-cli" << EOF
#!/usr/bin/env bash
echo "\$*" >> "\$FAKE_DIR/cli-args"
echo '{"total": {"objects": 1, "bytes": 30}, "key_classes": [{"key_class": "data_l1", "objects": 8}]}'
EOF
# The server: a pass every 320 s and a fold of each signal every 310 s, by its
# clock. The first pass 66 minutes after the hour merges it, and the first fold 80
# minutes after it folds it, unless the file no-fold is there. That one also takes
# 20 minutes over a query.
cat > "$TMP/long.py" << 'EOF'
import http.server, json, os, sys, time

sys.path.insert(0, os.environ["BENCH"])
import cost_ledger_run as c

folder, port = sys.argv[1], int(sys.argv[2])
with open(folder + "/fake.pid", "w") as f:
    f.write(str(os.getpid()))
start = time.time()
open(folder + "/server-start", "w").write(time.strftime(c.UTC, time.gmtime(start)))
hour_end = (start // 3600 + 1) * 3600

def since(first, every, now, after):
    """Cycles that ended by now, and whether one of them began after `after`."""
    n = int((now - start - first) // every) + 1
    return max(n, 0), start + first + (n - 1) * every if n > 0 else 0, n > 0 and start + first + (n - 1) * every >= after

def metrics():
    now = time.time()
    passes, stamp, merged = since(20, 320, now, hour_end + 3960)
    folds, _, folded = since(10, 310, now, hour_end + 4800)
    folded = folded and not os.path.exists(folder + "/no-fold")
    text = "%s %d\n%s 1\n%s 1\n%s 0\n%s 0\n" % (
        c.LAST_PASS, stamp, c.MAINTAINED, c.DISCOVERED, c.NOT_DISCOVERED, c.NOT_HELD)
    text += '%s{tenant_hash="%s"} 1\n' % (c.ADMITTED, "ab" * 16)
    for s in c.LOOPS:
        text += '%s{signal="%s"} %d\n%s{signal="%s"} 0\n%s{signal="%s"} 0\n' % (c.FOLDS, s, folds, c.NOT_SCANNED, s, c.FOLDS_FAILED, s)
    for s in c.SIGNALS:
        text += '%s{signal="%s"} %d\n%s{signal="%s"} 0\n' % (c.MERGED, s, 4 * merged, c.UNWRITTEN, s)
    for cache, n in (("commit", 1900), ("compaction", 8)):
        text += '%s{cache="%s"} 0\n%s{cache="%s"} %d\n' % (c.CACHE_HITS, cache, c.CACHE_MISSES, cache, n * folded)
    calls = {
        ("maintenance", "list"): 56 * passes, ("maintenance", "list_delimited"): 15 * passes,
        ("compaction", "list"): 8 * passes, ("compaction", "list_delimited"): passes,
        ("compaction", "get"): passes + 8410 * merged, ("compaction", "put"): 32 * merged,
        ("fold", "list"): folds + 336 * folded, ("fold", "list_delimited"): 3 * folds,
    }
    for task in ("maintenance", "compaction", "fold"):
        for op in c.OPS:
            text += '%s{op="%s",task="%s"} %d\n' % (c.CALLS, op, task, calls.get((task, op), 0))
    for metric in ("ravel_cpu_gate_jobs_total", "ravel_cpu_gate_inline_total"):
        text += '%s{gate="read",site="scrub"} 16\n%s{gate="read",site="resolve"} %d\n' % (metric, metric, now)
    return text.encode()

class Fake(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path == "/metrics":
            body = metrics()
        elif self.path.startswith("/api/v1/series"):
            if os.path.exists(folder + "/no-fold"):
                time.sleep(1200)
            body = json.dumps({"data": [0] * 8000}).encode()
        elif self.path.startswith("/api/v1/query_range"):
            body = json.dumps({"data": {"result": [0] * 5}}).encode()
        else:
            count = 8000 if "count%28" in self.path else 1228800
            body = json.dumps({"data": {"result": [{"value": [0, str(count)]}]}}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

http.server.ThreadingHTTPServer(("127.0.0.1", port), Fake).serve_forever()
EOF
chmod +x "$TMP/clock/"* "$TMP/clock-server" "$TMP/clock-cli"
# long NAME PORT: a sealed-hour run, as whole does a short one.
long() {
  local dir=$TMP/$1 code=0
  echo "$CLOCK_FROM $(date +%s.%N) 400" > "$dir/clock"
  env RAVEL_S3_BUCKET=b RAVEL_S3_REGION=r RAVEL_S3_ACCESS_KEY=a RAVEL_S3_SECRET_KEY=s COST_LEDGER_COMMIT=c \
    COST_LEDGER_MODE=sealed-hour PATH="$TMP/clock:$PATH" FAKE_DIR="$dir" BENCH="$HERE" COST_LEDGER_PORT="$2" \
    COST_LEDGER_SERVER="$TMP/clock-server" COST_LEDGER_CLI="$TMP/clock-cli" \
    "$RUN" --out "$dir/run" > "$dir/out" 2>&1 || code=$?
  echo "$code" > "$dir/code"
}
mkdir "$TMP/hour" "$TMP/gave-up"
touch "$TMP/gave-up/no-fold"
long hour "${FREE[3]}" &
RUNS=("$!")
long gave-up "${FREE[4]}" &
RUNS+=("$!")
wait "${RUNS[@]}"

# The stub of ravel-cli prices nothing, so both runs end with a failed judge.
expect "a sealed-hour run says that it waits for the next hour" 1 "waiting for the next hour" came_out hour
if [[ "$(cat "$TMP/hour/server-start")" == 2026-12-30T00:0* ]] \
  && grep -qx "ingest hour ends: 2026-12-30T01:00:00Z" "$TMP/hour/run/run.txt"; then
  ok "its server starts in the next hour, which is of the next day"
else
  bad "its server starts in the next hour, which is of the next day: $(cat "$TMP/hour/server-start" "$TMP/hour/run/run.txt")"
fi
text="--maintain-interval-secs 300 --fold-interval-secs 300 --idle-tenant-state-ttl 30m"
if grep -qF -- "$text" "$TMP/hour/server-args"; then ok "its server has $text"; else bad "its server has $text"; fi
for text in "--requests 600 --records 2048 --services 1024 --series 8000 --interval-ms 1000" "--body-words 80 --pod-hex 64"; do
  if grep -qF -- "$text" "$TMP/hour/send-args"; then ok "its sending has $text"; else bad "its sending has $text"; fi
done
if grep -qF -- "--rounds 1 --timeout 690 " "$TMP/hour/query-args"; then
  ok "its queries wait longer than the deadline of the server"
else
  bad "its queries wait longer than the deadline of the server: $(cat "$TMP/hour/query-args")"
fi
for figure in merges_logs merges_metrics compaction_puts_besides_objects fold_compaction_records_read maintenance_pass_lists \
  maintenance_pass_delimited_lists compaction_pass_lists compaction_pass_delimited_lists fold_tick_delimited_lists \
  fold_tick_lists_metrics ledger_exit_sealed_json ledger_exit_sealed_markdown; do
  if grep -F "| $figure |" "$TMP/hour/run/judged.md" | grep -qF "| pass |"; then
    ok "a whole sealed-hour run measures $figure"
  else
    bad "a whole sealed-hour run measures $figure: $(grep -F "| $figure |" "$TMP/hour/run/judged.md" || tail -n 20 "$TMP/hour/out")"
  fi
done
priced() { grep -cF -- "--before $TMP/$1/run/$2.prom --after $TMP/$1/run/$3.prom" "$TMP/$1/cli-args" || true; }
if [ "$(priced hour before after)" -eq 2 ] && [ "$(priced hour after sealed)" -eq 2 ] && [ "$(priced hour before sealed)" -eq 0 ] \
  && [ -s "$TMP/hour/run/ledger.json" ] && [ -s "$TMP/hour/run/ledger-sealed.json" ] && [ -s "$TMP/hour/run/ledger-sealed.md" ]; then
  ok "the sending and the sealed hour are priced apart"
else
  bad "the sending and the sealed hour are priced apart: $(cat "$TMP/hour/cli-args")"
fi
stamps=$(sed -nE 's/^(started|first scrape|second scrape|third scrape|ended): //p' "$TMP/hour/run/run.txt")
if [ "$(wc -l <<< "$stamps")" -eq 5 ] && sort -c <<< "$stamps" && grep -qx "mode: sealed-hour" "$TMP/hour/run/run.txt"; then
  ok "a sealed-hour run names its mode and has a third scrape, in order"
else
  bad "a sealed-hour run names its mode and has a third scrape, in order: $(cat "$TMP/hour/run/run.txt")"
fi
expect "a wait that gives up says what is missing" 1 \
  "still missing: the fold of the hour, compaction records read 0 of 8" came_out gave-up
waited=$(sed -nE 's/.*no sealed hour after ([0-9]+) s;.*/\1/p' "$TMP/gave-up/out")
if [ -n "$waited" ] && [ "$waited" -le 8500 ]; then
  ok "the 9,700 s of the wait count from the last flush, a query of 1,200 s included"
else
  bad "the 9,700 s of the wait count from the last flush, a query of 1,200 s included: waited ${waited:-nothing}"
fi
if [ -s "$TMP/gave-up/run/last.prom" ] && [ ! -e "$TMP/gave-up/run/sealed.prom" ] && [ -s "$TMP/gave-up/run/ledger.json" ] \
  && [ ! -e "$TMP/gave-up/run/ledger-sealed.json" ] && [ -s "$TMP/gave-up/run/inventory.json" ] \
  && grep -qF "| fold_compaction_records_read | 8 | none | FAIL: missing |" "$TMP/gave-up/run/judged.md" \
  && [ "$(grep -c '^ended: ' "$TMP/gave-up/run/run.txt")" -eq 1 ]; then
  ok "such a run keeps its files, prices its first part and is judged"
else
  bad "such a run keeps its files, prices its first part and is judged: $(ls "$TMP/gave-up/run")"
fi
if grep -q "mode: " "$TMP/whole/run/run.txt" || ls "$TMP/whole/run" | grep -qE "sealed|last.prom|pass-|fold"; then
  bad "a short run leaves no file and no line of the sealed hour: $(ls "$TMP/whole/run")"
else
  ok "a short run leaves no file and no line of the sealed hour"
fi

# --- the second profile of a whole run ---------------------------------------

if cmp -s "$HERE/cost-profiles/s3-eu-central-1.toml" "$TMP/whole/run/profile-region.toml" \
  && [ "$(grep -c '^ledger_region_' "$TMP/whole/run/exits.tsv")" -eq 2 ] \
  && [ -s "$TMP/whole/run/ledger-region.json" ] && [ -s "$TMP/whole/run/ledger-region.md" ]; then
  ok "a run with a region profile is priced a second time"
else
  bad "a run with a region profile is priced a second time: $(cat "$TMP/whole/run/exits.tsv")"
fi
expect "a run goes on from the judge to the economics" 1 "| ledger_exit_region_json | 0 | 0 | pass |" came_out whole
if [ -s "$TMP/whole/run/economics.md" ] && [ -s "$TMP/whole/run/economics.json" ]; then
  ok "a run leaves its economics"
else
  bad "a run leaves its economics"
fi
expect "a run whose judge passes fails on its economics" 1 "| resolve_lists_per_query | 5 | none | FAIL: missing |" \
  came_out judge-ok
expect "a run with no region profile says so" 1 "COST_LEDGER_REGION_PROFILE is not set" came_out stubborn
if [ ! -e "$TMP/stubborn/run/profile-region.toml" ] && ! grep -q region "$TMP/stubborn/run/exits.tsv"; then
  ok "a run with no region profile is priced once"
else
  bad "a run with no region profile is priced once: $(cat "$TMP/stubborn/run/exits.tsv")"
fi

# --- the economics -----------------------------------------------------------

# A run in DIR whose ledger passes every figure of the economics, with one thing
# changed. The ledger has listings of other tasks and GETs of resolve, so that a
# count of the wrong rows is outside the band.
# usage: econ.py DIR [lists|repeat|shards|region|region-absent|region-differs]
cat > "$TMP/econ.py" << 'EOF'
import json, os, sys

out, how = (sys.argv[1:] + [""])[:2]

def write(name, text):
    with open(os.path.join(out, name), "w") as f:
        f.write(text)

def ledger(name, put, get, attempts=1297):
    cost = {"PUT": put, "GET": get}
    rows = [("ingest", "put", 51, "PUT"), ("ingest", "get", 9, "GET"), ("ingest", "list_delimited", 4, "PUT"),
            ("maintenance", "list", 222, "PUT"), ("maintenance", "delete", 7, None), ("fold", "get", 450, "GET"),
            ("resolve", "get", 71, "GET"),
            ("resolve", "list", {"lists": 240, "retry": 201, "retry-unknown": 201}.get(how, 200), "PUT"),
            ("plan", "get", 24, "GET")]
    if how == "repeat":
        rows.append(rows[-1])
    return {
        "profile": {"name": name, "put_class_nanodollars": put, "get_class_nanodollars": get},
        "requests": {
            # The ingest puts hold two aborts of multipart uploads, which bill
            # nothing and are no data object's attempt.
            # A retried listing is an attempt and no listing of resolve's.
            "rows": [{"task": t, "op": o, "attempts": n + 2 * (o == "put"),
                      "retries": None if how == "retry-unknown" else int(how == "retry" and (t, o) == ("resolve", "list")),
                      "attempts_by_kind": {"whole": n, "multipart_abort": 2} if o == "put" else {"whole": n},
                      "request_nanodollars": 0 if c is None else (200 if o == "list" and t == "resolve" else n) * cost[c]}
                     for t, o, n, c in rows],
            "total": {"attempts": attempts, "nanodollars": 3251200, "retries": 0,
                      "failed_calls_by_class": {"not_found": 549}},
        },
        "ingest_data_puts": {"data_puts": 24},
        "unit_costs": {
            "per_billion_rows": {"nanodollars": 2443859649},
            "per_thousand_queries": {"nanodollars": 25 * (200 * put + 95 * get), "queries": 40,
                                     "of": {"nanodollars": 200 * put + 95 * get}},
            "per_gib_month": {"nanodollars": None},
        },
        "background": {"nanodollars": 1934600},
    }

write("run.txt", "run: canned\nserver: --mode all%s --metrics-tenant-labels\n" % ("" if how == "shards" else " --shards 4"))
write("ledger.json", json.dumps(ledger("reference", 5000, 400)))
write("before.prom", "".join(
    'ravel_store_attempts_total{mode="all",op="%s",task="%s",kind="%s"} %d\n' % row
    for row in (("put", "control", "whole", 3), ("list", "resolve", "whole", 2), ("put", "ingest", "multipart_part", 1),
                ("get", "resolve", "range", 10), ("head", "control", "whole", 1), ("delete", "maintenance", "whole", 4),
                ("put", "ingest", "multipart_abort", 6))))
if how.startswith("region"):
    write("profile-region.toml", "")
    if how != "region-absent":
        write("ledger-region.json", json.dumps(ledger("region", 5400, 430, 1298 if how == "region-differs" else 1297)))
        write("exits.tsv", "ledger_json\t0\nledger_region_json\t0\nledger_region_markdown\t0\n")
EOF
econ() {
  rm -rf "$TMP/econ"
  mkdir "$TMP/econ"
  python3 "$TMP/econ.py" "$TMP/econ" "$@"
}

econ
expect "a ledger with every figure in its band passes the economics" 0 "5 of 5 figures passed." \
  "$RUN" economics "$TMP/econ"
for text in "| resolve_lists_per_query | 5 | 5 | pass |" "| query_nanodollars_per_1000 | 25000000 to 27000000 | 25950000 | pass |" \
  "| list_percent_of_query_cost | 90 to 100 | 96.339 | pass |" "| ingest_attempts_per_data_put | 2 to 4 | 2.667 | pass |" \
  "| ingest | 51 | 4 | 9 | \$0.000278600 |" "| maintenance | 0 | 222 | 0 | \$0.001110000 |" \
  "| tier 1 attempts of the server before the first scrape | 6 |" \
  "| tier 2 attempts of the server before the first scrape | 11 |" \
  "| their cost, a start of the server | \$0.000034400 |" "| background percent of all requests | 59.5 |"; do
  if grep -qF -- "$text" "$TMP/econ/economics.md"; then
    ok "in the economics: $text"
  else
    bad "in the economics: $text"
    sed 's/^/     /' "$TMP/econ/economics.md"
  fi
done
if [ "$(python3 -c 'import json, sys; d = json.load(open(sys.argv[1])); print(d["passed"], len(d["figures"]))' \
  "$TMP/econ/economics.json")" = "5 5" ]; then
  ok "economics.json has the same verdicts"
else
  bad "economics.json has the same verdicts"
fi
printf 'mode: sealed-hour\n' >> "$TMP/econ/run.txt"
expect "a sealed hour has no band for the cost of its queries" 0 "3 of 3 figures passed." "$RUN" economics "$TMP/econ"
econ lists
expect "a sixth listing of a query's resolve fails the economics" 1 \
  "| resolve_lists_per_query | 5 | 6 | FAIL: outside the band |" "$RUN" economics "$TMP/econ"
econ retry
expect "a retried listing is not a sixth listing" 0 "| resolve_lists_per_query | 5 | 5 | pass |" "$RUN" economics "$TMP/econ"
econ retry-unknown
expect "listings whose retries are not known have no figure" 1 "| resolve_lists_per_query | 5 | none | FAIL: missing |" \
  "$RUN" economics "$TMP/econ"
econ repeat
expect "a row that the ledger has twice fails the economics" 1 "| request_rows_repeated | 0 | 1 | FAIL: outside the band |" \
  "$RUN" economics "$TMP/econ"
econ shards
expect "a run.txt with no --shards has no band" 1 "| resolve_lists_per_query | none | 5 | FAIL: no band" \
  "$RUN" economics "$TMP/econ"
econ
rm "$TMP/econ/ledger.json"
expect "a run with no ledger fails the economics" 1 "| ingest_attempts_per_data_put | 2 to 4 | none | FAIL: missing |" \
  "$RUN" economics "$TMP/econ"
econ region
expect "a second ledger of the same scrapes passes" 0 "8 of 8 figures passed." "$RUN" economics "$TMP/econ"
expect "the tables have a column for each profile" 0 "| all | 51 | 426 | 554 | \$0.002606600 | \$0.002814020 |" \
  "$RUN" economics "$TMP/econ"
econ region-absent
expect "a region profile with no second ledger fails" 1 "| ledger_exit_region_json | 0 | none | FAIL: missing |" \
  "$RUN" economics "$TMP/econ"
econ region-differs
expect "a second ledger of other scrapes fails" 1 "| region_attempts_less_profile_attempts | 0 | 1 | FAIL: outside the band |" \
  "$RUN" economics "$TMP/econ"

# The names the economics read are the ones the ledger writes.
econ
cp "$FIXTURE/report.json" "$TMP/econ/ledger.json"
"$RUN" economics "$TMP/econ" > /dev/null 2>&1 || true
for row in "resolve_lists_per_query | 5 | 0.200 | FAIL: outside the band" "ingest_attempts_per_data_put | 2 to 4 | 2.280 | pass" \
  "request_rows_repeated | 0 | 0 | pass"; do
  if grep -qF "| $row |" "$TMP/econ/economics.md"; then
    ok "in ravel-cli's own report: $row"
  else
    bad "in ravel-cli's own report: want $row, got: $(grep -F "| ${row%% *} |" "$TMP/econ/economics.md")"
  fi
done

# --- the bill ----------------------------------------------------------------

expect "the months of hours inside one month" 0 "2026-12" \
  python3 "$CLIENT" periods --from 2026-12-29T17:00:00Z --to 2026-12-29T18:00:00Z
expect "hours that end with a month are of that month only" 0 "1" \
  bash -c "python3 '$CLIENT' periods --from 2026-12-31T23:00:00Z --to 2027-01-01T00:00:00Z | wc -l"
expect "hours across a year are of both months" 0 $'2026-12\n2027-01' \
  python3 "$CLIENT" periods --from 2026-12-31T23:00:00Z --to 2027-01-01T01:00:00Z
expect "hours that do not end after their start are refused" 1 "not after" \
  python3 "$CLIENT" periods --from 2026-12-29T17:00:00Z --to 2026-12-29T17:00:00Z
econ
expect "the requests before the first scrape, by tier" 0 \
  $'tier1:6:requests of the server before the first scrape\ntier2:11:requests of the server before the first scrape' \
  python3 "$CLIENT" contributors --run "$TMP/econ"

# A ravel-cli that prints its arguments, one on a line, and exits as told.
cat > "$TMP/bill-cli" << 'EOF'
#!/usr/bin/env bash
printf '%s\n' "$@"
echo "## Bill"
exit "${FAKE_EXIT:-0}"
EOF
chmod +x "$TMP/bill-cli"
touch "$TMP/bill-1.csv.gz" "$TMP/bill-2.csv.gz"
# joined [qualified]: a finished run in $TMP/econ, with a qualify.log when asked.
joined() {
  econ
  touch "$TMP/econ/after.prom" "$TMP/econ/inventory.json" "$TMP/econ/profile.toml"
  printf 'bill from: 2026-12-29T17:00:00Z\nbill to: 2026-12-29T18:00:00Z\n' >> "$TMP/econ/run.txt"
  if [ -n "${1:-}" ]; then touch "$TMP/econ/qualify.log"; fi
}
BILL=(env RAVEL_S3_BUCKET=bucket COST_LEDGER_CLI="$TMP/bill-cli" "$RUN" bill "$TMP/econ" "$TMP/bill-1.csv.gz" "$TMP/bill-2.csv.gz")
# passed NAME ARGUMENT VALUE: bill.json, the arguments of the join, has the pair.
passed() {
  if grep -qxF -A1 -- "$2" "$TMP/econ/bill.json" && [ "$(grep -xF -A1 -- "$2" "$TMP/econ/bill.json" | grep -cxF -- "$3")" -ge 1 ]; then
    ok "$1"
  else
    bad "$1: want $2 $3, got: $(tr '\n' ' ' < "$TMP/econ/bill.json")"
  fi
}
joined
expect "a join in its bands exits 0" 0 "## Bill" "${BILL[@]}"
passed "the join is of the hours of run.txt" --bill-from 2026-12-29T17:00:00Z
passed "the join of a short run ends at its second scrape" --after "$TMP/econ/after.prom"
passed "the join ends with the hours of run.txt" --bill-to 2026-12-29T18:00:00Z
passed "the join is of the bucket of the environment" --bill-bucket bucket
passed "a run on a qualified bucket has the narrow tier 1 band" --bill-band-tier1 -5..80
passed "a run on a qualified bucket has the narrow tier 2 band" --bill-band-tier2 -5..350
passed "the join names the tier 1 requests before the first scrape" --bill-contributor \
  "tier1:6:requests of the server before the first scrape"
passed "the join names the tier 2 requests before the first scrape" --bill-contributor \
  "tier2:11:requests of the server before the first scrape"
passed "the join prices with the reference profile of a run that has no other" --store-cost-profile "$TMP/econ/profile.toml"
if [ "$(grep -cxF -- --bill "$TMP/econ/bill.json")" -eq 2 ] && [ "$(grep -cxF -- --json "$TMP/econ/bill.json")" -eq 1 ] \
  && ! grep -qxF -- --json "$TMP/econ/bill.md"; then
  ok "the join passes each file, and asks for JSON once"
else
  bad "the join passes each file, and asks for JSON once"
fi
joined
touch "$TMP/econ/sealed.prom"
expect "a join of a sealed-hour run exits 0" 0 "## Bill" "${BILL[@]}"
passed "the join of a sealed-hour run ends at its third scrape" --after "$TMP/econ/sealed.prom"
joined qualified
touch "$TMP/econ/profile-region.toml"
expect "a join of a run that qualified its bucket exits 0" 0 "tier 1 1000..2300, tier 2 -5..500" "${BILL[@]}"
passed "a run that qualified its bucket has the wide tier 1 band" --bill-band-tier1 1000..2300
passed "the join prices with the region profile of a run that has one" --store-cost-profile "$TMP/econ/profile-region.toml"
joined
expect "a band of the environment replaces the script's" 0 "tier 1 0..9, tier 2 -5..350" \
  env COST_LEDGER_BILL_BAND_TIER1=0..9 "${BILL[@]}"
joined
expect "a residual outside its band is the exit code of the join" 3 "ravel-cli cost ledger exited 3" \
  env FAKE_EXIT=3 "${BILL[@]}"
joined
sed -i '/^bill /d' "$TMP/econ/run.txt"
expect "a run with no bill hours is refused" 64 "has no bill hours" "${BILL[@]}"
expect "the hours of the environment stand in for those of run.txt" 0 "hours 2026-12-29T17:00:00Z to 2026-12-29T18:00:00Z" \
  env COST_LEDGER_BILL_FROM=2026-12-29T17:00:00Z COST_LEDGER_BILL_TO=2026-12-29T18:00:00Z "${BILL[@]}"
joined
expect "a join with no bucket is refused" 64 "RAVEL_S3_BUCKET is not set" env -u RAVEL_S3_BUCKET \
  COST_LEDGER_CLI="$TMP/bill-cli" "$RUN" bill "$TMP/econ" "$TMP/bill-1.csv.gz"
expect "a bill file that is not there is refused" 64 "no file $TMP/none.csv" env RAVEL_S3_BUCKET=bucket \
  COST_LEDGER_CLI="$TMP/bill-cli" "$RUN" bill "$TMP/econ" "$TMP/none.csv"
rm "$TMP/econ/after.prom"
expect "a directory that is no finished run is refused" 64 "has no after.prom" "${BILL[@]}"
joined
: > "$TMP/econ/before.prom"
expect "a first scrape with no attempts is refused" 64 "could not read the first scrape" "${BILL[@]}"
expect "bill needs a file" 64 "usage: cost-ledger-run.sh" "$RUN" bill "$TMP/econ"
expect "economics needs a directory" 64 "usage: cost-ledger-run.sh" "$RUN" economics

# --- the sealed hour: its figures --------------------------------------------

# A passing sealed-hour run in DIR, over the one of canned.py, with one figure
# changed. The truth is typed here and not read from the figures: 1,000 log and
# 900 metric objects, 4 shards, 28 tenant prefixes. Before the second scrape and
# after each window the counters hold other amounts, so a judge that reads the
# wrong two scrapes is outside the bands.
# usage: sealed.py DIR [FIGURE below|above|missing|doubled]
cat > "$TMP/sealed.py" << 'EOF'
import json, os, sys

out, figure, how = (sys.argv[1:] + ["", ""])[:3]
LOGS, METRICS = 1000, 900
# Four of the eight merges wrote two objects.
MERGED = 12
off = {"above": 1, "below": -1}.get(how, 0)
copies = {"missing": 0, "doubled": 2}.get(how, 1)

def moved(*figures):
    return off if figure in figures else 0

FAMILY = {
    "lag": "ravel_maintain_hour_publish_lag_seconds_count", "calls": "ravel_store_calls_total",
    "hits": "ravel_catalog_record_cache_hits_total", "misses": "ravel_catalog_record_cache_misses_total",
    "folds": "ravel_catalog_fold_cycles_total", "bytes": "ravel_store_bytes_total",
}
# What happens in each step, by series: (family, labels).
def call(task, op):
    return ("calls", (("op", op), ("task", task)))
def by(family, name, value):
    return (family, ((name, value),))

LAG = {s: by("lag", "signal", s) for s in ("logs", "metrics")}
FOLDS = {s: by("folds", "signal", s) for s in ("logs", "metrics", "spans")}
every_fold = lambda n: {FOLDS[s]: n for s in FOLDS}
merging = {
    LAG["logs"]: 4 + moved("merges_logs"), LAG["metrics"]: 4 + moved("merges_metrics"),
    call("compaction", "get"): 6 * METRICS + 3 * LOGS + 10 + 3 + {
        "compaction_gets_besides_inputs": 3 * off, "compaction_gets_per_input": 2000 * off}.get(figure, 0),
    call("compaction", "list_delimited"): 3, call("compaction", "list"): 40,
    call("compaction", "put"): 3 * 8 + MERGED + moved("compaction_puts_besides_objects"),
    call("maintenance", "list"): 300, call("maintenance", "list_delimited"): 75, call("maintenance", "get"): 250,
    call("fold", "list"): 9, call("fold", "list_delimited"): 27, call("fold", "get"): 864, **every_fold(9),
    ("bytes", (("op", "get"), ("task", "compaction"))): 5000, ("bytes", (("op", "put"), ("task", "compaction"))): 2000,
}
# The fold of the hour: 21 GETs besides its records and what an idle fold sends.
folding = {
    by("misses", "cache", "compaction"): 8 + moved("fold_compaction_records_read"),
    by("hits", "cache", "commit"): moved("fold_reads_per_commit_record"),
    by("misses", "cache", "commit"): LOGS + METRICS + moved("fold_gets_per_commit_record"),
    call("fold", "get"): 3 * 32 + LOGS + METRICS + 8 + 21, call("fold", "list"): 337, call("fold", "list_delimited"): 3, **every_fold(1),
}
if figure == "fold_gets_per_commit_record":
    folding[by("hits", "cache", "commit")] -= off
one_pass = {
    call("maintenance", "list_delimited"): 15 + moved("maintenance_pass_delimited_lists"),
    call("maintenance", "list"): 56 + moved("maintenance_pass_lists"), call("maintenance", "get"): 66,
    call("compaction", "list_delimited"): 1 + moved("compaction_pass_delimited_lists"),
    call("compaction", "list"): 8 + moved("compaction_pass_lists"), call("compaction", "get"): 1,
}
if figure == "compaction_pass_delimited_lists":
    one_pass[call("compaction", "get")] += off
ticking = {
    call("fold", "list_delimited"): 6 + 6 * moved("fold_tick_delimited_lists"),
    call("fold", "list"): 2 + 2 * moved("fold_tick_lists_metrics"), call("fold", "get"): 192, **every_fold(2),
}
OPS = ("put", "get", "head", "list", "list_delimited", "delete")
SERIES = [*LAG.values(), *FOLDS.values()] + [by(f, "cache", c) for f in ("hits", "misses") for c in ("commit", "compaction")]
SERIES += [call(t, o) for t in ("compaction", "maintenance", "fold") for o in OPS]
SERIES += [("bytes", (("op", o), ("task", "compaction"))) for o in ("get", "put")]

# The series whose absence or repetition takes one figure, and where.
SOURCE = {
    "fold_compaction_records_read": (by("misses", "cache", "compaction"), ("fold-before", "folded")),
    "maintenance_pass_delimited_lists": (call("maintenance", "list_delimited"), ("pass-start", "pass-end")),
    "maintenance_pass_lists": (call("maintenance", "list"), ("pass-start", "pass-end")),
    "compaction_pass_delimited_lists": (call("compaction", "list_delimited"), ("pass-start", "pass-end")),
    "compaction_pass_lists": (call("compaction", "list"), ("pass-start", "pass-end")),
    "fold_reads_per_commit_record": (by("hits", "cache", "commit"), ("fold-before", "folded")),
    "fold_tick_delimited_lists": (call("fold", "list_delimited"), ("sealed",)),
    "fold_tick_lists_metrics": (call("fold", "list"), ("sealed",)),
}
source, where = SOURCE.get(figure, (None, ()))

state = {s: 7 for s in SERIES}
def scrape(name, *steps):
    for step in steps:
        for series, n in step.items():
            state[series] += n
    text = open(os.path.join(out, name + ".prom")).read() if name == "after" else ""
    for (family, labels), value in state.items():
        line = '%s{mode="all",%s} %d\n' % (FAMILY[family], ",".join('%s="%s"' % pair for pair in labels), value)
        text += line * (copies if (family, labels) == source and name in where else 1)
    text += 'ravel_maintain_tenants_discovered{mode="all"} 28\n'
    with open(os.path.join(out, name + ".prom"), "w") as f:
        f.write(text)

scrape("after")
scrape("fold-before", merging)
scrape("folded", folding)
scrape("pass-start")
scrape("pass-end", one_pass)
scrape("sealed", ticking)

ledger = json.load(open(os.path.join(out, "ledger.json")))
ledger["ingest_data_puts"]["rows"] = [
    {"trigger": "age", "signal": s, "data_puts": n, "body_bytes": 10} for s, n in (("logs", LOGS), ("metrics", METRICS))]
json.dump(ledger, open(os.path.join(out, "ledger.json"), "w"))
json.dump({"requests": {"rows": [{"task": "compaction", "op": "put", "attempts": 32}], "total": {"nanodollars": 77}}},
          open(os.path.join(out, "ledger-sealed.json"), "w"))
stored = {"below": 0, "above": 2**31 + 1}.get(how, 30) if figure == "stored_bytes" else 30
text = '{"total": {"objects": 3%s}' % ((', "bytes": %d' % stored) * (copies if figure == "stored_bytes" else 1))
text += ', "key_classes": [{"key_class": "data_l0", "objects": 1900}, {"key_class": "data_l1", "objects": %d}]}' % MERGED
open(os.path.join(out, "inventory.json"), "w").write(text)
with open(os.path.join(out, "exits.tsv"), "a") as f:
    for name in ("sealed_json", "sealed_markdown"):
        mine = figure == "ledger_exit_" + name
        f.write("ledger_%s\t%d\n" % (name, off if mine else 0) * (copies if mine else 1))
with open(os.path.join(out, "run.txt"), "a") as f:
    f.write("mode: sealed-hour\nserver: --mode all --shards 4\n")
EOF

mkdir "$TMP/long"
COST_LEDGER_MODE=sealed-hour "$RUN" figures > "$TMP/long/figures"
# sealed [FIGURE HOW]: a canned sealed-hour run in $TMP/long/run.
sealed() {
  rm -rf "$TMP/long/run"
  mkdir "$TMP/long/run"
  python3 "$TMP/canned.py" "$TMP/long/run"
  python3 "$TMP/sealed.py" "$TMP/long/run" "$@"
}
# sealed_judged FIGURE HOW TEXT [OTHERS]: that figure fails so, and no figure
# fails but it and OTHERS, which are made from the same series.
sealed_judged() {
  local figure=$1 how=$2 text=$3 others=" $1 ${4:-} " code=0 row name wrong=
  sealed "$figure" "$how"
  "$RUN" judge "$TMP/long/run" > "$TMP/out" 2>&1 || code=$?
  while IFS= read -r row; do
    name=${row#| }
    name=${name%% *}
    if [[ "$others" != *" $name "* ]]; then wrong="$wrong $name"; fi
  done < <(grep '| FAIL' "$TMP/long/run/judged.md" || true)
  if [ "$code" -eq 1 ] && [ -z "$wrong" ] && grep -F "| $figure |" "$TMP/long/run/judged.md" | grep -qF "| FAIL: $text |"; then
    ok "sealed hour: $figure $how"
  else
    bad "sealed hour: $figure $how: exit $code, want it to fail with \"$text\", also failing:${wrong:- none}, got: $(
      grep -F "| $figure |" "$TMP/long/run/judged.md" || cat "$TMP/out")"
  fi
}

sealed
expect "a sealed-hour run with every figure in its band passes" 0 "39 of 39 figures passed." "$RUN" judge "$TMP/long/run"
for row in "merges_logs | 4 | 4" "merges_metrics | 4 | 4" "compaction_gets_besides_inputs | 8 to 12 | 10" \
  "fold_compaction_records_read | 8 | 8" "fold_reads_per_commit_record | 1 | 1" "maintenance_pass_lists | 56 | 56" \
  "maintenance_pass_delimited_lists | 15 | 15" "fold_tick_delimited_lists | 1 | 1" \
  "sealed hour, not predicted: merged objects | 12" \
  "sealed hour, not predicted: GETs of the maintenance pass | 66" \
  "sealed hour, not predicted: GETs of the fold of the hour besides its records and the idle folds | 21" \
  "sealed hour, not predicted: plain LISTs of the fold in the same window | 337" \
  "sealed hour, not predicted: bytes the merges read | 5000" "sealed hour, not predicted: attempts, compaction put | 32"; do
  if grep -qF "| $row |" "$TMP/long/run/judged.md"; then
    ok "in a judged sealed hour: $row"
  else
    bad "in a judged sealed hour: want $row, got: $(grep -F "| ${row%% |*} |" "$TMP/long/run/judged.md")"
  fi
done

# The figures that the sealed hour adds. An input's GETs are in both figures of
# the compaction's GETs, so a change of the one fails the other too.
while IFS=$'\t' read -r figure low _; do
  pair=
  if [ "$figure" = compaction_gets_per_input ]; then pair=compaction_gets_besides_inputs; fi
  sealed_judged "$figure" above "outside the band" "$pair"
  if [ "$low" != 0 ]; then sealed_judged "$figure" below "outside the band" "$pair"; fi
done < <(sed '1,/^bill_line/d' "$TMP/long/figures")
# The figures with a source of their own, in the scrapes that bound them.
for figure in fold_compaction_records_read fold_reads_per_commit_record maintenance_pass_delimited_lists \
  maintenance_pass_lists compaction_pass_delimited_lists compaction_pass_lists fold_tick_delimited_lists \
  fold_tick_lists_metrics ledger_exit_sealed_json ledger_exit_sealed_markdown stored_bytes; do
  sealed_judged "$figure" missing missing
  sealed_judged "$figure" doubled "present 2 times"
done
# series_in FILE SERIES missing|doubled: one line of a scrape left out or repeated.
series_in() {
  if [ "$3" = missing ]; then sed -i "/^$2 /d" "$TMP/long/run/$1"; else sed -i "/^$2 /p" "$TMP/long/run/$1"; fi
}
# The others come from the third scrape, where one series feeds several.
while IFS='|' read -r figure series; do
  for how in missing doubled; do
    sealed
    series_in sealed.prom "$series" "$how"
    want="| FAIL: missing |"
    if [ "$how" = doubled ]; then want="| FAIL: present 2 times |"; fi
    "$RUN" judge "$TMP/long/run" > "$TMP/out" 2>&1 && code=0 || code=$?
    if [ "$code" -eq 1 ] && grep -F "| $figure |" "$TMP/long/run/judged.md" | grep -qF "$want"; then
      ok "sealed hour: $figure $how"
    else
      bad "sealed hour: $figure $how: exit $code, got: $(grep -F "| $figure |" "$TMP/long/run/judged.md")"
    fi
  done
done << 'EOF'
merges_logs|ravel_maintain_hour_publish_lag_seconds_count{mode="all",signal="logs"}
merges_metrics|ravel_maintain_hour_publish_lag_seconds_count{mode="all",signal="metrics"}
compaction_gets_per_input|ravel_store_calls_total{mode="all",op="get",task="compaction"}
compaction_gets_besides_inputs|ravel_store_calls_total{mode="all",op="get",task="compaction"}
compaction_puts_besides_objects|ravel_store_calls_total{mode="all",op="put",task="compaction"}
EOF
for how in missing doubled; do
  sealed
  series_in folded.prom 'ravel_catalog_record_cache_misses_total{mode="all",cache="commit"}' "$how"
  want="FAIL: missing"
  if [ "$how" = doubled ]; then want="FAIL: present 2 times"; fi
  expect "sealed hour: fold_gets_per_commit_record $how" 1 "$want | one each: the record cache" "$RUN" judge "$TMP/long/run"
done
sealed
sed -i 's/{"key_class": "data_l1", "objects": 12}/{"key_class": "data_l1", "objects": 8}/' "$TMP/long/run/inventory.json"
expect "a merged object that the PUTs hold and the bucket does not fails" 1 \
  "| compaction_puts_besides_objects | 24 | 28 | FAIL: outside the band |" "$RUN" judge "$TMP/long/run"

sealed
rm "$TMP/long/run/sealed.prom" "$TMP/long/run/ledger-sealed.json"
expect "a run whose wait gave up has no merges to judge" 1 "| merges_logs | 4 | none | FAIL: missing |" \
  "$RUN" judge "$TMP/long/run"
expect "and keeps the figures of its first part" 1 "| rows_admitted_logs | 1228800 | 1228800 | pass |" \
  "$RUN" judge "$TMP/long/run"
sealed
sed -i '/^mode: /d' "$TMP/long/run/run.txt"
expect "a run that does not name its mode is not judged as a sealed hour" 1 "differ on the figures" "$RUN" judge "$TMP/long/run"
LONG=(env COST_LEDGER_MODE=sealed-hour "$RUN")
expect "the bands of the sealed hour follow from its constants" 0 $'data_puts_logs\t748\t1224\t' "${LONG[@]}" figures
expect "the GETs of an input have the band of the formula" 0 $'compaction_gets_per_input\t4.14198\t4.86816\t' "${LONG[@]}" figures
expect "the short mode has no figure of the sealed hour" 0 "22" bash -c "'$RUN' figures | wc -l"
expect "an unknown mode is refused" 64 "COST_LEDGER_MODE is short or sealed-hour, not long" env COST_LEDGER_MODE=long "$RUN" figures

# --- the sealed hour: its clock ----------------------------------------------

# The script asks for 720 s.
expect "the sending has room when 59 minutes are left" 0 "0 2026-12-29T11:00:00Z" \
  python3 "$CLIENT" hour --now 2026-12-29T10:01:00Z --need 720
expect "the sending has room when 12 minutes are left" 0 "0 2026-12-29T11:00:00Z" \
  python3 "$CLIENT" hour --now 2026-12-29T10:48:00Z --need 720
expect "a second less than 12 minutes is waited out" 0 "719 2026-12-29T12:00:00Z" \
  python3 "$CLIENT" hour --now 2026-12-29T10:48:01Z --need 720
expect "11 minutes are waited out" 0 "660 2026-12-29T12:00:00Z" \
  python3 "$CLIENT" hour --now 2026-12-29T10:49:00Z --need 720
expect "11 minutes at the end of a year are waited out into the next day" 0 "660 2027-01-01T01:00:00Z" \
  python3 "$CLIENT" hour --now 2026-12-31T23:49:00Z --need 720
expect "the last hour of a day ends on the next day" 0 "0 2027-01-01T00:00:00Z" \
  python3 "$CLIENT" hour --now 2026-12-31T23:01:00Z --need 720
expect "a new hour has room" 0 "0 2027-01-01T01:00:00Z" \
  python3 "$CLIENT" hour --now 2027-01-01T00:00:00Z --need 720

# --- the sealed hour: its wait -----------------------------------------------

# One story of scrapes for SealedHour, with the time of each in seconds from the
# end of the hour, and one thing changed. Prints each scrape's time at which the
# state changed and, when the wait ended, "done at T" and what bounds the windows.
cat > "$TMP/wait.py" << 'EOF'
import sys

sys.path.insert(0, sys.argv[1])
import cost_ledger_run as c

how = sys.argv[2]
HOUR_END = 1_800_000_000
base = {"stamp": HOUR_END - 2900, "logs": 0, "metrics": 0, "commit": 50, "compaction": 0, "tenants": 1, "unscanned": 0,
        "fold_logs": 9, "fold_metrics": 9, "fold_spans": 9, "fold": 500, "maintenance": 300, "compacting": 0, "unheld": 0,
        "scrub_inline": 16, "scrub_job": 0}

def scrape(now):
    text = "%s %d\n%s %d\n%s 0\n%s %d\n" % (
        c.LAST_PASS, now["stamp"], c.MAINTAINED, now["tenants"], c.NOT_DISCOVERED, c.NOT_HELD, now["unheld"])
    for s in c.LOOPS:
        text += '%s{signal="%s"} %d\n' % (c.FOLDS, s, now["fold_" + s])
        text += '%s{signal="%s"} %d\n' % (c.NOT_SCANNED, s, now["unscanned"])
        text += '%s{signal="%s"} 0\n' % (c.FOLDS_FAILED, s)
    for s in c.SIGNALS:
        text += '%s{signal="%s"} %d\n' % (c.MERGED, s, now[s])
    for cache in ("commit", "compaction"):
        text += '%s{cache="%s"} 3\n%s{cache="%s"} %d\n' % (c.CACHE_HITS, cache, c.CACHE_MISSES, cache, now[cache])
    for task, calls in (("fold", "fold"), ("maintenance", "maintenance"), ("compaction", "compacting")):
        for op in c.OPS:
            text += '%s{op="%s",task="%s"} %d\n' % (c.CALLS, op, task, now[calls] if op == "get" else 1)
    for metric, n in (("ravel_cpu_gate_jobs_total", "scrub_job"), ("ravel_cpu_gate_inline_total", "scrub_inline")):
        text += '%s{gate="read",site="scrub"} %d\n%s{gate="read",site="resolve"} %d\n' % (metric, now[n], metric, now["fold"])
    return text

folds = {"fold_logs": 1, "fold_metrics": 1, "fold_spans": 1}
story = [
    (4000, {"logs": 2, "metrics": 1, "compacting": 800}),            # a part of the merges
    (4020, {"logs": 2, "metrics": 3, "compacting": 800}),            # all of them
    (4025, {"stamp": ("at", 4024), "maintenance": 70}),              # the pass that merged ends
    (4040, {"stamp": ("at", 4039), "maintenance": 50}),              # the pass that follows it at once
    (4350, {"stamp": ("at", 4349), "maintenance": 70}),
    (4660, {"stamp": ("at", 4659), "maintenance": 70}),
    (4790, dict(folds, fold=96)),                                    # folds that find nothing: not sealed yet
    (4970, {"stamp": ("at", 4969), "maintenance": 70}),
    (5090, {"fold": 40, "commit": 900, "compaction": 4}),            # the fold of the hour, halfway
    (5100, dict(folds, fold=60, commit=1000, compaction=4)),         # and ended
    (5280, {"stamp": ("at", 5279), "maintenance": 70}),              # a pass after the fold
    (5390, {"fold": 20}),                                            # one more fold, halfway
    (5400, dict(folds, fold=76)),
    (5590, {"stamp": ("at", 5589), "maintenance": 70}),              # one more pass
    (5700, dict(folds, fold=96)),
    (5900, {"stamp": ("at", 5899), "maintenance": 70}),
]
if how == "folded-first":
    story[1] = (4020, {"logs": 2, "metrics": 2, "commit": 1000, "compacting": 700})
if how == "per-signal":                                              # one shard of each signal
    story[0], story[1] = (4000, {"logs": 1, "metrics": 1, "compacting": 800}), (4020, {"compacting": 1})
    for n in (8, 9):
        story[n][1].update(commit=0)
if how == "no-fold":
    del story[8:10]
    story[10] = (5400, {"compacting": 0})
if how == "spans-late":                                              # the spans loop advances an interval later
    del story[9][1]["fold_spans"]
if how == "two-tenants":
    story[3][1]["tenants"] = 1
if how == "unscanned":
    story[10][1]["unscanned"] = 4
    story[13][1]["unscanned"] = -4
if how == "unheld":
    story[10][1]["unheld"] = 1
if how.startswith("scrub"):                                          # scrub-inline-5200: one checked object at 5200
    _, kind, at = how.split("-")
    story = sorted(story + [(int(at), {"scrub_" + kind: 1})], key=lambda step: step[0])

now = dict(base)
first = scrape(now)
watch = c.SealedHour(first, HOUR_END, 4)
ends, names = {}, set()
for t in range(-2400, 6001, 5):
    while story and story[0][0] <= t:
        for name, rise in story.pop(0)[1].items():
            now[name] = HOUR_END + rise[1] if isinstance(rise, tuple) else now[name] + rise
    done, state = watch.see(scrape(now), HOUR_END + t)
    for name, text in watch.scrapes.items():
        if ends.get(name, ("", 0))[0] != text:
            ends[name] = (text, t)
    if t in (4020, 4800, 5085, 5100, 5300, 5315):
        print("at %d %s" % (t, state))
    if done:
        print("done at %d" % t)
        break
else:
    print("never done; " + state)
    sys.exit(1)
stamps = {n: int(c.one(watch.scrapes[n], c.LAST_PASS)) - HOUR_END for n in ("pass-start", "pass-end")}
print("pass from %(pass-start)d to %(pass-end)d" % stamps)
print("fold window %d lookups, folded at %d" % (
    c.one(watch.scrapes["folded"], c.CACHE_MISSES, cache="commit")
    - c.one(watch.scrapes["fold-before"], c.CACHE_MISSES, cache="commit"), ends["folded"][1]))
EOF
WAIT=(python3 "$TMP/wait.py" "$HERE")
# The fold is at rest again at the scrape after the one that saw it end: 5105. The
# pass that ends at 5279 may have begun before the fold ended by what its first
# stamp says (4969 + 300 = 5269, after 5105), so it did not.
expect "the wait ends after the merge, the fold, and a pass and a fold more" 0 "done at 5405" "${WAIT[@]}" good
for text in "at 4020 still missing: the fold of the hour" "at 5085 still missing: the fold of the hour, compaction records read 0 of 8" \
  "at 5300 still missing: one more maintenance pass after the fold, with the scrubber at rest" \
  "at 5315 still missing: one more fold of each signal" "pass from 4969 to 5279" "fold window 1900 lookups, folded at 5105"; do
  if grep -qF -- "$text" "$TMP/out"; then ok "the wait: $text"; else bad "the wait: $text, got: $(cat "$TMP/out")"; fi
done
expect "a merge with no fold does not end the wait" 1 "never done; still missing: the fold of the hour" "${WAIT[@]}" no-fold
expect "a merge of one shard of each signal does not end the wait" 1 \
  "the merge of every shard, merged so far {'logs': 1, 'metrics': 1} of 4 each" "${WAIT[@]}" per-signal
expect "a fold before the merge ends the run" 1 "the hour was folded before it was merged" "${WAIT[@]}" folded-first
expect "the wait is for the spans loop's fold of the hour too" 0 "folded at 5405" "${WAIT[@]}" spans-late
expect "two maintained tenants end the run" 1 "the server maintains 2 tenants" "${WAIT[@]}" two-tenants
expect "a pass that skipped units is not the pass" 0 "pass from 5279 to 5589" "${WAIT[@]}" unscanned
expect "a pass that skipped a tenant is not the pass" 0 "pass from 5279 to 5589" "${WAIT[@]}" unheld
# The pass is seen to start at 4970 and to end at 5280. The next one starts there.
for at in inline-5200 job-5200 inline-4970 inline-4945; do
  expect "a pass with the scrubber at ${at#*-} is not the pass ($at)" 0 "pass from 5279 to 5589" "${WAIT[@]}" "scrub-$at"
done
for at in 5255 5280 5310; do
  expect "neither of two passes is the pass with the scrubber at $at, near where they meet" 0 "pass from 5589 to 5899" \
    "${WAIT[@]}" "scrub-inline-$at"
done
for at in inline-4940 inline-5315; do
  expect "a pass with the scrubber at ${at#*-} only is the pass" 0 "pass from 4969 to 5279" "${WAIT[@]}" "scrub-$at"
done
expect "the sealed wait needs its hour" 2 "needs --since, --hour-end, --out and --shards" \
  python3 "$CLIENT" wait --url http://127.0.0.1:1 --for sealed --timeout 1

# --- usage -------------------------------------------------------------------

expect "an unknown flag is bad usage" 64 "usage: cost-ledger-run.sh" "$RUN" --what
expect "--out needs a directory" 64 "usage: cost-ledger-run.sh" "$RUN" --out
expect "a run with no store is refused" 64 "RAVEL_S3_BUCKET is not set" env -u RAVEL_S3_BUCKET "$RUN"
STORE=(env RAVEL_S3_BUCKET=b RAVEL_S3_REGION=r RAVEL_S3_ACCESS_KEY=a RAVEL_S3_SECRET_KEY=s)
expect "a missing binary is refused" 64 "no binary at $TMP/none" "${STORE[@]}" COST_LEDGER_SERVER="$TMP/none" "$RUN"
expect "a sealed hour on a keyed bucket is refused" 64 "for a bucket with the unkeyed tenant hash" "${STORE[@]}" \
  COST_LEDGER_SERVER=/bin/true COST_LEDGER_CLI=/bin/true COST_LEDGER_MODE=sealed-hour \
  COST_LEDGER_TENANT_HASH_KEY_FILE=/dev/null "$RUN" --out "$TMP/none"
expect "an output directory that exists is refused" 64 "exists: a run writes to a new directory" \
  "${STORE[@]}" COST_LEDGER_SERVER=/bin/true COST_LEDGER_CLI=/bin/true "$RUN" --out "$TMP"
expect "a run id that is no tenant name is refused" 64 "COST_LEDGER_RUN_ID may hold" \
  "${STORE[@]}" COST_LEDGER_RUN_ID=a/b "$RUN"

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
