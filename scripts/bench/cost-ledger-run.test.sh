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

# The server of the client's cases, and of the whole run below. /metrics answers
# scrape N as if a pass and a fold ended between any two. The file `mode` changes
# the answers: a word, or NAME=VALUE pairs that set figures of /metrics. A VALUE
# of A,B,C is the figure at each scrape since the mode was set, C from then on.
# With a file `stubborn` the server ignores SIGTERM.
# usage: fake.py DIR [PORT ROWS SERIES]
cat > "$TMP/fake.py" << 'EOF'
import http.server, json, os, signal, sys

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
# Three pairs of free ports next to each other.
read -r -a FREE < <(python3 -c '
import socket
held, pairs = [], []
while len(pairs) < 3:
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
