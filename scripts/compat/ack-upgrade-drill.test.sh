#!/usr/bin/env bash
# Case suite of the acknowledgement upgrade drill
# (scripts/compat/ack-upgrade-drill.sh, ack_drill.py, drill-lib.sh): the judge
# on canned records, the writer and reader against a fake server on loopback,
# and the pinned checksum. No RustFS, no ravel binary.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=scripts/compat/drill-lib.sh
. "$HERE/drill-lib.sh"
DRILL="$HERE/ack-upgrade-drill.sh"
ACK="$HERE/ack_drill.py"

TMP=$(mktemp -d)
FAKE_PID=""
cleanup() {
  if [ -n "$FAKE_PID" ]; then kill -KILL -- "-$FAKE_PID" 2> /dev/null || true; fi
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

# The shipped constants and row lists, read from the drill itself.
eval "$(grep -E '^(FLUSH_[A-Z_]+|ROWS_[A-Z]+)=' "$DRILL")"

# Canned records of a passing leg, changed by EDIT, python run with:
#   old, new   event lists;   ids   {signal: {id: count}} of both reads
#   ack(id), sent(id), drop(id), T (kill, ns), S (one second, ns)
cat > "$TMP/canned.py" << 'EOF'
import json, sys
leg, out, edit = sys.argv[1:4]
S = 10**9
T = 1_800_000_000 * S
old, new = [], []
ids = {"metrics": {}, "logs": {}, "traces": {}}


def write(events, rid, sig, asked, mode, token, acked, stored):
    base = {"id": rid, "signal": sig, "asked": asked, "sent_ns": acked - S // 10}
    events.append(dict(base, ev="sent"))
    events.append(dict(base, ev="done", code=200, mode=mode, token=token, partial=False, acked_ns=acked))
    if stored:
        ids[sig][rid] = 1


for sig in ids:
    for asked in ("strict", "none"):
        write(old, "old-%s-%s" % (sig, asked), sig, asked, None, "tok", T - 200 * S, True)
    for asked in ("none", "strict", "buffered"):
        mode = "strict" if leg == "required" or asked == "strict" else "buffered"
        token = "tok" if mode == "strict" else None
        write(new, "%s-%s-early" % (sig, asked), sig, asked, mode, token, T - 60 * S, True)
        write(new, "%s-%s-late" % (sig, asked), sig, asked, mode, token, T - S, mode == "strict")
new.append({"ev": "sent", "id": "flying", "signal": "logs", "asked": "none", "sent_ns": T - S})
new.append({"ev": "out", "id": "flying", "signal": "logs", "asked": "none", "sent_ns": T - S, "out_ns": T - S // 2})
new.append({"ev": "error", "id": "flying", "signal": "logs", "asked": "none", "sent_ns": T - S, "failed_ns": T + S, "error": "reset"})
new.append({"ev": "kill", "kill_ns": T, "after_id": "logs-none-late", "after_mode": "buffered"})
new.append({"ev": "dead", "dead_ns": T + S})


def ack(rid):
    return next(e for e in old + new if e["ev"] == "done" and e["id"] == rid)


def sent(rid):
    return next(e for e in old + new if e["ev"] == "sent" and e["id"] == rid)


def drop(rid):
    for s in ids:
        ids[s].pop(rid, None)


gap = 50
exec(edit)
for name, events in (("old", old), ("new", new)):
    with open("%s/%s" % (out, name), "w") as f:
        f.writelines(json.dumps(e) + "\n" for e in events)
with open(out + "/reads", "w") as f:
    json.dump([{"at_ns": T + 100 * S, "ids": ids}, {"at_ns": T + (100 + gap) * S, "ids": ids}], f)
EOF

# Judges what is in $TMP/c and leaves the judged rows in $TMP/c/rows.
judge() {
  python3 "$ACK" judge --leg "$1" --old "$TMP/c/old" --new "$TMP/c/new" --reads "$TMP/c/reads" \
    --window "$FLUSH_WINDOW_S" --classes "$TMP/c/classes" > "$TMP/c/rows" 2> "$TMP/c/err"
}

canned() {
  rm -rf "$TMP/c"
  mkdir "$TMP/c"
  python3 "$TMP/canned.py" "$1" "$TMP/c" "$2"
}

# case LEG "FAILED ROWS" NAME EDIT: exactly the named rows fail.
case_rows() {
  local leg=$1 want=$2 name=$3 got
  canned "$leg" "$4"
  if ! judge "$leg"; then
    bad "$name: judge failed: $(cat "$TMP/c/err")"
    return
  fi
  got=$(awk -F'\t' '$1 != 0 { print $2 }' "$TMP/c/rows" | sort | paste -sd' ')
  if [ "$got" = "$want" ]; then ok "$leg: $name"; else bad "$leg: $name: failed rows '$got', want '$want'"; fi
}

has() {
  if grep -qF -- "$2" "$1"; then ok "$3"; else bad "$3: no '$2' in: $(cat "$1")"; fi
}

[ "$FLUSH_WINDOW_S" -eq $((FLUSH_DELAY_S + FLUSH_ALLOWANCE_S)) ] && ok "window is $FLUSH_WINDOW_S s" || bad "window $FLUSH_WINDOW_S"

case_rows default "" "a good leg passes every row" ""
has "$TMP/c/rows" "missing=6 oldest_missing=" "the missing count and the oldest are printed"
has "$TMP/c/rows" "@1.000s" "the oldest missing id's age is printed"
case_rows required "" "a good leg passes every row" ""
has "$TMP/c/rows" "in_flight=1 of_which_stored=0" "the in-flight count is printed"

# strict-present, over every id acknowledged as strict.
case_rows default "strict-present" "a missing 0.38.1 id that named strict" "drop('old-logs-strict')"
case_rows default "strict-present" "a missing 0.38.1 id that named nothing" "drop('old-metrics-none')"
case_rows default "strict-present" "a missing strict id of the build under test" "drop('traces-strict-late')"
case_rows default "headerless-buffered strict-present" "a missing headerless id that was answered strict" \
  "ack('logs-none-late').update(mode='strict', token='tok')"
case_rows default "strict-present" "ids are compared, not counts: an unacknowledged id is stored, a strict one is not" \
  "drop('logs-strict-early'); ids['logs']['flying'] = 1"

# The mode each response named.
case_rows default "headerless-buffered" "a headerless response that says strict" "ack('logs-none-early').update(mode='strict', token='tok')"
case_rows default "headerless-buffered" "a headerless response that names no mode" "ack('traces-none-early').update(mode=None)"
case_rows default "headerless-buffered missing-in-window" "a missing id whose response named no mode" "ack('traces-none-late').update(mode=None)"
case_rows default "named-mode-kept" "a request that named strict answered buffered" "ack('logs-strict-early').update(mode='buffered', token=None)"
case_rows required "all-strict" "a response that says buffered" "ack('logs-buffered-early').update(mode='buffered')"
case_rows required "all-strict" "a response that names no mode" "ack('logs-none-early').update(mode=None)"

# The flush window, measured from the time the response was complete.
case_rows default "missing-in-window" "a missing buffered id acknowledged before the window" "drop('metrics-buffered-early')"
case_rows default "" "a missing buffered id acknowledged exactly a window before the kill" \
  "ack('logs-none-late')['acked_ns'] = T - $FLUSH_WINDOW_S * S"
case_rows default "missing-in-window" "a missing buffered id acknowledged 1 ns before the window" \
  "ack('logs-none-late')['acked_ns'] = T - $FLUSH_WINDOW_S * S - 1"
case_rows default "" "a missing id sent before the window and acknowledged inside it" \
  "[e.update(sent_ns=T - 70 * S) for e in (ack('logs-none-late'), sent('logs-none-late'))]"
case_rows default "missing-in-window" "no buffered id older than the window: the rule judged nothing" \
  "[e.update(acked_ns=T - S) for e in new if e['ev'] == 'done']"

# Vacuous legs.
case_rows default "vacuous" "nothing lost at the kill is vacuous" "[ids[s].update({'%s-%s-late' % (s, k): 1}) for s in ids for k in ('none', 'buffered')]"
has "$TMP/c/rows" "buffered_missing=0 vacuous" "a vacuous default leg is named"
case_rows required "vacuous" "nothing in flight at the kill is vacuous" "new[:] = [e for e in new if e.get('id') != 'flying']"
has "$TMP/c/rows" "in_flight=0 of_which_stored=0 vacuous" "a vacuous required leg is named"
case_rows required "vacuous" "a request the dead server refused was not in flight" "new[:] = [e for e in new if e['ev'] != 'out']"
case_rows required "vacuous" "a request that went out after the kill was not in flight" "[e.update(out_ns=T + 1) for e in new if e['ev'] == 'out']"
case_rows required "vacuous" "a request that failed before the kill was not in flight" "[e.update(failed_ns=T - 1) for e in new if e['ev'] == 'error']"

# Required leg: everything acknowledged is present.
case_rows required "acknowledged-present" "a missing id that named buffered" "drop('traces-buffered-late')"
case_rows required "acknowledged-present" "a missing 0.38.1 id" "drop('old-traces-none')"

# Both legs.
for leg in default required; do
  case_rows "$leg" "stored-once" "an id stored twice" "ids['logs']['logs-strict-early'] = 2"
  case_rows "$leg" "stored-once" "an unacknowledged id stored twice" "ids['logs']['flying'] = 2"
  case_rows "$leg" "stored-once" "a stored id nobody sent" "ids['logs']['stranger'] = 1"
  case_rows "$leg" "old-tokens" "a 0.38.1 success without a token" "ack('old-logs-none')['token'] = None"
  case_rows "$leg" "coverage" "a signal and header with no acknowledgement" "[e.update(code=503) for e in old if e.get('id') == 'old-logs-none' and e['ev'] == 'done']"
  case_rows "$leg" "coverage" "a partial success" "new.append(dict(ack('logs-none-early'), id='flying', partial=True)); new += [dict(e, id='flying2') for e in new if e.get('id') == 'flying' and e['ev'] in ('sent', 'out')]"
  case_rows "$leg" "kill" "the server's port still answers" "new[:] = [e for e in new if e['ev'] != 'dead']"
  case_rows "$leg" "kill" "a kill at no acknowledgement" "[e.update(after_id='flying') for e in new if e['ev'] == 'kill']"
  case_rows "$leg" "reads-settled" "two reads closer than the window" "gap = $FLUSH_WINDOW_S - 1"
done
canned default ""
python3 - "$TMP/c/reads" << 'EOF'
import json, sys
r = json.load(open(sys.argv[1]))
r[0]["ids"]["logs"].pop("logs-strict-early")
json.dump(r, open(sys.argv[1], "w"))
EOF
judge default
[ "$(awk -F'\t' '$1 != 0 { print $2 }' "$TMP/c/rows")" = reads-settled ] && ok "two reads that differ" || bad "reads that differ: $(cat "$TMP/c/rows")"

# A torn last line is dropped and counted; a torn line elsewhere is refused.
canned default ""
printf '{"ev": "done", "id": "logs-no' >> "$TMP/c/new"
judge default && [ "$(awk -F'\t' '$1 != 0' "$TMP/c/rows")" = "" ] && ok "records survive a torn last line" || bad "torn last line: $(cat "$TMP/c/err")"
has "$TMP/c/err" "old=0 new=1" "the torn line is counted"
printf '\n{"ev": "dead"}\n' >> "$TMP/c/new"
if judge default; then bad "a torn line in the middle was accepted"; else ok "a torn line in the middle is refused"; fi

# Every row the drill expects is one the judge (or the drill) prints, and a
# row that is absent, repeated or failed fails the verdict.
for leg in default required; do
  canned "$leg" ""
  judge "$leg"
  {
    row 0 old-release x
    row 0 old-stop x
    while IFS=$'\t' read -r code name detail; do row "$code" "$name" "$detail"; done < "$TMP/c/rows"
  } > "$TMP/v"
  extra=$ROWS_DEFAULT
  [ "$leg" = default ] || extra=$ROWS_REQUIRED
  read -ra rows <<< "$ROWS_COMMON $extra"
  drill_rows_pass "$TMP/v" "${rows[@]}" > "$TMP/o" && ok "$leg: all ${#rows[@]} rows present" || bad "$leg rows: $(cat "$TMP/o")"
  [ "$(grep -c . "$TMP/v")" -eq "${#rows[@]}" ] && ok "$leg: no row outside the list" || bad "$leg: $(cat "$TMP/v")"
  for r in "${rows[@]}"; do
    grep -v "^verdict $r " "$TMP/v" > "$TMP/v2"
    if drill_rows_pass "$TMP/v2" "${rows[@]}" > "$TMP/o"; then bad "$leg: verdict passed without $r"; else ok "$leg: absent $r fails"; fi
    sed "s/^verdict $r pass/verdict $r FAIL/" "$TMP/v" > "$TMP/v2"
    if drill_rows_pass "$TMP/v2" "${rows[@]}" > "$TMP/o"; then bad "$leg: verdict passed with $r failed"; else ok "$leg: failed $r fails"; fi
  done
  cat "$TMP/v" "$TMP/v" > "$TMP/v2"
  if drill_rows_pass "$TMP/v2" "${rows[@]}" > "$TMP/o"; then bad "$leg: repeated rows passed"; else ok "$leg: repeated rows fail"; fi
done

# A fake ravel-server: strict answers after 0.3 s and is stored first; buffered
# answers after 0.3 s and is never stored. Its version comes from FAKE_VERSION,
# its arguments go to the file FAKE_ARGS, and the file FAKE_SQL can hold a
# fault for its SQL answers: http500, warnings or growing.
cat > "$TMP/fake" << 'EOF'
#!/usr/bin/env python3
import json, os, re, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
stored = {"metrics": {}, "logs": {}, "traces": {}}


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, body=b"", headers=(), code=200):
        self.send_response(code)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply(json.dumps({"data": {"version": os.environ.get("FAKE_VERSION", "0.38.1")}}).encode())

    def do_POST(self):
        body = self.rfile.read(int(self.headers["content-length"]))
        if self.path == "/api/v1/sql":
            req = json.loads(body)
            q = req["query"]
            fault = os.environ.get("FAKE_SQL", "")
            fault = open(fault).read().strip() if os.path.exists(fault) else ""
            sig = {"samples": "metrics", "logs": "logs", "spans": "traces"}[re.search(r"FROM (\w+)", q).group(1)]
            rows = [[k, v] for k, v in stored[sig].items()]
            if fault == "growing":
                rows.append(["grown-%d" % time.monotonic_ns(), 1])
            doc = {"status": "success", "data": {"rows": rows}}
            if fault == "warnings":
                doc["warnings"] = ["partial"]
            # Answers only a request that names a start hours back.
            code = 500 if fault == "http500" or not req["start"] < time.time() - 7200 else 200
            return self.reply(json.dumps(doc).encode(), code=code)
        time.sleep(0.3)
        # The length byte ends the id: the next field's tag can be a digit.
        m = re.search(rb"([\s\S])((?:old|new)-[0-9a-f]{8}-\w+-\w+-\d+)", body)
        rid = m.group(2)[: m.group(1)[0]].decode()
        if self.headers.get("x-ravel-ingest-mode") == "strict":
            stored[self.path.split("/")[-1]][rid] = 1
            return self.reply(headers=[("x-ravel-effective-ingest-mode", "strict"), ("x-ravel-commit-token", "tok")])
        self.reply(headers=[("x-ravel-effective-ingest-mode", "buffered")])


if "FAKE_ARGS" in os.environ:
    with open(os.environ["FAKE_ARGS"], "w") as f:
        f.write("\n".join(sys.argv[1:]) + "\n")
addr = sys.argv[sys.argv.index("--listen-http") + 1]
ThreadingHTTPServer(("127.0.0.1", int(addr.split(":")[1])), H).serve_forever()
EOF
chmod +x "$TMP/fake"
FPORT=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
# shellcheck disable=SC2034  # read by spawn in drill-lib.sh
LIFE=2m
export FAKE_SQL="$TMP/fault"
spawn "$TMP/server" "$TMP/fake" --listen-http "127.0.0.1:$FPORT"
FAKE_PID=$(cat "$TMP/server.pid")
wait_ready "http://127.0.0.1:$FPORT" || bad "the fake server did not start"

python3 "$ACK" old --url "http://127.0.0.1:$FPORT" --records "$TMP/r.old" --each 2
[ "$(grep -c '"ev": "done"' "$TMP/r.old")" -eq 12 ] && ok "old: 2 requests per signal and header" || bad "old: $(cat "$TMP/r.old")"
python3 "$ACK" read --url "http://127.0.0.1:$FPORT" --out "$TMP/r.reads" --gap 0.1 > /dev/null
# An answer that is refused, incomplete or still changing is not a read-back.
for f in "http500|HTTP 500" "warnings|not a complete answer" "growing|no two consecutive reads agreed"; do
  echo "${f%%|*}" > "$FAKE_SQL"
  if python3 "$ACK" read --url "http://127.0.0.1:$FPORT" --out "$TMP/r.fault" --gap 0.1 --rounds 3 > /dev/null 2> "$TMP/o"; then
    bad "read: ${f%%|*} was accepted"
  else
    has "$TMP/o" "${f#*|}" "read: ${f%%|*} is refused"
  fi
done
rm -f "$FAKE_SQL"
python3 "$ACK" stream --url "http://127.0.0.1:$FPORT" --records "$TMP/r.new" --secs 1.5 --kill-pid "$FAKE_PID" --kill-on buffered --workers 2 \
  && ok "the stream ends in a kill" || bad "stream failed"
if python3 - "$TMP" << 'EOF'
import json, sys
T = sys.argv[1]
old, new = ([json.loads(x) for x in open("%s/r.%s" % (T, n))] for n in ("old", "new"))
done = [e for e in old + new if e["ev"] == "done"]
# The fake answers 0.3 s after it has the request, so a stamp taken at the
# send cannot be this late.
assert all(e["acked_ns"] - e["sent_ns"] >= 300_000_000 for e in done), "acked_ns is not the time of the response"
reads = json.load(open(T + "/r.reads"))
want = {e["id"] for e in old if e["ev"] == "done" and e["asked"] == "strict"}
assert {i for s in reads[-1]["ids"].values() for i in s} == want and len(want) == 6, "read-back ids"
kill, = [e for e in new if e["ev"] == "kill"]
trigger, = [e for e in new if e["ev"] == "done" and e["id"] == kill["after_id"]]
assert trigger["mode"] == "buffered" and 0 <= kill["kill_ns"] - trigger["acked_ns"] < 1_000_000_000, "kill not at a buffered acknowledgement"
assert [e for e in new if e["ev"] == "dead"], "server not seen dead"
assert {(e["signal"], e["asked"]) for e in new if e["ev"] == "done"} == {(s, a) for s in ("metrics", "logs", "traces") for a in ("none", "strict", "buffered")}
assert len({e["id"] for e in done}) == len(done), "an id was used twice"
assert [e for e in new if e["ev"] == "error" and e["failed_ns"] >= kill["kill_ns"]], "no request was cut by the kill"
out = {e["id"]: e["out_ns"] for e in old + new if e["ev"] == "out"}
assert all(e["sent_ns"] <= out[e["id"]] <= e["acked_ns"] for e in done), "an answered request has no time it went out"
assert not [e for e in new if e["ev"] == "error" and "ConnectionRefused" in e["error"] and e["id"] in out], "a refused request is recorded as out"
EOF
then ok "records: response time, ids, headers, and the kill at a buffered acknowledgement"; else bad "stream records"; fi
# The port is closed now, so every connection is refused.
python3 "$ACK" old --url "http://127.0.0.1:$FPORT" --records "$TMP/r.dead" --each 1
[ "$(grep -c '"ev": "error"' "$TMP/r.dead")" -eq 6 ] && ! grep -q '"ev": "out"' "$TMP/r.dead" \
  && ok "a refused request is not recorded as out" || bad "refused requests: $(cat "$TMP/r.dead")"

# The pinned checksum. A wrong binary stops preflight before it runs; with the
# override, preflight goes on and the verdict shows it.
case "$(uname -m)" in x86_64) arch=amd64 ;; *) arch=arm64 ;; esac
mkdir "$TMP/old"
cp "$TMP/fake" "$TMP/old/ravel-server-linux-$arch"
cp "$TMP/fake" "$TMP/old/ravel-cli-linux-$arch"
preflight() {
  DRILL_OLD="$TMP/old" DRILL_NEW="$TMP/fake" DRILL_NEW_SHA=cafe DRILL_RUN="$1" DRILL_PORT=$FPORT \
    bash "$DRILL" preflight --leg default > "$TMP/o" 2>&1
}
code=0
preflight "$TMP/run1" || code=$?
[ "$code" -eq 1 ] && [ ! -e "$TMP/run1" ] && ok "a wrong sha256 stops the drill before anything runs" || bad "wrong sha256: exit $code: $(cat "$TMP/o")"
has "$TMP/o" "sha256 mismatch" "the mismatch is named"
code=0
DRILL_ALLOW_UNPINNED_OLD=1 preflight "$TMP/run2" || code=$?
[ "$code" -eq 0 ] && ok "the override lets preflight go on" || bad "override: exit $code: $(cat "$TMP/o")"
has "$TMP/o" "stamp new_version 0.38.1 commit cafe" "preflight prints the version and commit under test"
canned default ""
cp "$TMP/c/reads" "$TMP/run2/default/reads"
cp "$TMP/c/old" "$TMP/run2/default/records.old"
cp "$TMP/c/new" "$TMP/run2/default/records.new"
verdict() {
  DRILL_RUN="$TMP/run2" bash "$DRILL" verdict --leg default > "$TMP/o" 2>&1
}
code=0
verdict || code=$?
[ "$code" -eq 1 ] && ok "a verdict without a graceful 0.38.1 stop fails" || bad "no stop record: exit $code"
echo "graceful 1" > "$TMP/run2/default/old.stop"
code=0
verdict || code=$?
[ "$code" -eq 0 ] && ok "the verdict phase passes a good leg" || bad "verdict: exit $code: $(cat "$TMP/o")"
grep -q '^verdict old-release pass server UNPINNED .*override set' "$TMP/o" && ok "the verdict shows the override" || bad "override not shown: $(cat "$TMP/o")"
grep -v '"kill"' "$TMP/c/new" > "$TMP/run2/default/records.new"
code=0
verdict || code=$?
[ "$code" -eq 1 ] && ok "the verdict phase fails a leg without a kill" || bad "no kill: exit $code"
if FAKE_VERSION=0.39.0 DRILL_ALLOW_UNPINNED_OLD=1 preflight "$TMP/run3"; then bad "an old server of another version passed"; else ok "an old server of another version is refused"; fi

# The restart phase: the leg's own setting reaches the server, and nothing the
# killed server had is left.
for leg in default required; do
  d="$TMP/run4/$leg"
  mkdir -p "$d/upgraded.dir/cache"
  echo key > "$d/audit.key"
  cp "$TMP/c/new" "$d/records.new"
  drill() {
    FAKE_ARGS="$TMP/args.$leg" DRILL_NEW="$TMP/fake" DRILL_RUN="$TMP/run4" DRILL_PORT=$FPORT \
      DRILL_S3_ENDPOINT=http://127.0.0.1:1 DRILL_S3_ACCESS_KEY=a DRILL_S3_SECRET_KEY=b \
      bash "$DRILL" "$1" --leg "$leg" > "$TMP/o" 2>&1
  }
  drill restart && ok "$leg: the restart phase starts a server" || bad "$leg restart: $(cat "$TMP/o")"
  [ ! -e "$d/upgraded.dir" ] && ok "$leg: the killed server's directory is gone" || bad "$leg: upgraded.dir is left"
  got=$(grep -A1 -x -- --required-ingest-mode "$TMP/args.$leg" | paste -sd' ' || true)
  want=""
  [ "$leg" = default ] || want="--required-ingest-mode strict"
  [ "$got" = "$want" ] && ok "$leg: the server is started with '${want:-no mode setting}'" || bad "$leg: started with '$got'"
  drill stop || bad "$leg stop: $(cat "$TMP/o")"
done

echo "passed=$pass failed=$fail"
[ "$fail" -eq 0 ]
