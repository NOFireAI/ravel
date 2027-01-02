#!/usr/bin/env bash
# Case suite of scripts/drill/store-fault-drill-record.py and
# store-fault-drill-run.py. The real recorder runs against a small HTTP fake of
# the server, the proxy and the load generator on loopback, on a clock that only
# the fake moves. The real driver runs against a fake kubectl on PATH, which
# starts the real recorder in the same way. What they write then goes through the
# real converter and the real checker with the real band file. No cluster, no
# store, no ravel binary.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
BANDS="$HERE/store-fault-drill.bands.toml"
SHA=$(python3 -c 'import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$BANDS")
export FAKE_RECORDER="$HERE/store-fault-drill-record.py" FAKE_BANDS="$BANDS"

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
export PYTHONDONTWRITEBYTECODE=1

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

# usage: fake.py DIR RULES EDIT ARGUMENT...
# Runs the real recorder with the ARGUMENTs, and with files of DIR and addresses
# of the fake in place of those of the pod. EDIT is Python that changes the world
# `w` before it starts; `n` is the number of the step and `server` the server.
cat > "$TMP/fake.py" << 'PY'
import gzip, http.server, importlib.util, json, os, sys, threading, time

START = 1798000000000  # 2026-12-23T04:26:40Z
MB = 1000000
SHED = "ravel_ingest_buffer_shed_total"
LOST = "ravel_ingest_acknowledged_rows_lost_total"
TENANT = "0123456789abcdef0123456789abcdef"

def stamp(ms, places=6):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(ms // 1000)) + "." + ("%03d" % (ms % 1000)).ljust(places, "0") + "Z"

class Clock:
    def __init__(self, world):
        self.world, self.now = world, START
    def now_ms(self):
        return self.now
    def sleep_ms(self, ms):
        self.now += ms
        self.world.tick()

class World:
    def __init__(self, directory, rules, refund, permits, system):
        self.directory, self.rules, self.system = directory, rules, system
        self.clock = Clock(self)
        self.zero = None
        self.closes = max((rule["window"]["end_ms"] for rule in rules), default=0)
        # Times are in ms after START until the proxy is armed, and `s` is the
        # second of the cell.
        self.ready, self.load = 2000, 4000
        self.quiet = lambda t: 45 * MB
        self.peak = 180 * MB
        self.rises = []  # (series, ms after START, n)
        self.fails = lambda t, s: False
        self.slow = {}  # second of the cell: ms that its scrape takes
        self.gone = ()  # families that /metrics does not have
        self.answers = {}  # code: (before the arming, after)
        self.retries = 0
        self.upstream_errors = 0
        self.late = (0, 0)  # proxy log lines that are written late, and by how many s
        self.split = False
        self.resolved = ("ingest flush permits and head hold (ADR-3718) resolved \x1b[3mlogs_permits\x1b[0m\x1b[2m=\x1b[0m%s "
                         "logs_permits_source=max-inflight-flushes-logs logs_queue_cap=8 logs_refund_rule=%s "
                         "logs_hold_bound=32 metrics_spans_permits=8 metrics_spans_refund_rule=%s hold=on" % (permits, refund, refund))
        self.written, self.text, self.rotated = -1, [], 0
        self.faults_written = 0
        self.logs = os.path.join(directory, "logs")
        os.makedirs(self.logs)
        self.proxy_log = os.path.join(directory, "proxy.jsonl")
        open(self.proxy_log, "w").close()

    def start(self):
        self.line(0, "INFO", 'ravel_server::config: performance default resolved setting="cache_max_bytes" value=7516192768 source="flag"')
        if self.resolved:
            self.line(10, "INFO", "ravel_server::ingest_settings: " + self.resolved)
        self.line(1900, "INFO", "ravel_server: ravel-server listening http=0.0.0.0:4318 grpc=Some(0.0.0.0:4317)")

    # The server's log, as the container runtime writes it -----------------

    def line(self, at, level, text):
        whole = "%s %5s %s" % (stamp(START + at), level, text)
        self.text.append(whole + "\n")
        prefix = stamp(START + at, 9)
        path = os.path.join(self.logs, "0.log")
        with open(path, "a") as f:
            if not self.split or at < 10:
                f.write("%s stdout F %s\n" % (prefix, whole))
                return
            f.write("%s stdout P %s\n" % (prefix, whole[:50]))
            f.write("%s stderr F %s\n" % (prefix, "a line of the other stream"))
            self.text.insert(-1, "a line of the other stream\n")
        # A rotation between the two parts of a line.
        if self.rotated < 2 and at > 40000 * (self.rotated + 1):
            self.rotated += 1
            moved = path + ".20270102-00000%d" % self.rotated
            os.rename(path, moved)
            if self.rotated == 1:
                with open(moved, "rb") as f, gzip.open(moved + ".gz", "wb") as packed:
                    packed.write(f.read())
                os.unlink(moved)
        with open(path, "a") as f:
            f.write("%s stdout F %s\n" % (prefix, whole[50:]))

    def tick(self):
        """Writes what the server and the proxy have logged up to now."""
        t = self.clock.now - START
        while 1000 * (self.written + 1) + 500 <= t:
            self.written += 1
            at = 1000 * self.written + 500
            for shard in range(4) if at > self.load else ():
                self.line(at, "INFO", "put_data_object{key=t/%s/l/l0/%04d/6f1c.1.%020d.%016x.rseg len=780000}: "
                          "ravel_commit::publish: data object put" % (TENANT, shard, at, at))
                self.line(at, "DEBUG", "ravel_ingest::flush_log: flush committed signal=Logs shard=%d writer_seq=7" % shard)
        if self.zero is not None and self.rules:
            lines = self.held()
            now = self.clock.now - self.zero - self.closes
            ready = 0 if now < 5000 else len(lines) - (self.late[0] if now < 1000 * self.late[1] else 0)
            with open(self.proxy_log, "a") as f:
                for line in lines[self.faults_written:ready]:
                    f.write(json.dumps(line) + "\n")
            self.faults_written = max(ready, self.faults_written)

    # The proxy -------------------------------------------------------------

    def sizes(self):
        share = self.rules[0].get("share", {"held": 1, "block": 1})
        size = 30 if share["block"] == 1 else 472
        k, r = divmod(size, share["block"])
        low = k * share["held"] + max(0, share["held"] - (share["block"] - r))
        return size, low, k * share["held"] + min(share["held"], r)

    def held(self):
        action = self.rules[0]["action"]
        to_end = action["hold"] == "to_window_end"
        return [{"arrival_ms": n, "rule": 0, "key": "t/x", "ordinal": 1, "n": n, "action": action,
                 "held_ms": self.closes - n if to_end else action["hold"]["hold_ms"], "outcome": 200 if to_end else 503}
                for n in range(self.sizes()[2])]

    def report(self):
        size, low, high = self.sizes()
        return {"seed": 5567, "time_zero_unix_ms": self.zero, "rules": self.rules, "puts_in_no_class": 3,
                "other_requests": 40, "upstream_errors": self.upstream_errors, "upstream_bodies_cut": 0, "classes": [{
                    "rule": 0, "class_size": size, "held_count": high, "held_lowest": low, "held_highest": high,
                    "first_arrival_ms": 0, "last_arrival_ms": 2000, "answered_2xx_before_end": 0 if size == high else 9}]}

    # The pages -------------------------------------------------------------

    def metrics(self):
        t = self.clock.now - START
        armed = self.zero is not None and self.rules and self.clock.now < self.zero + self.closes
        loaded = max(0, t - self.load)
        put = 4 * sum(1000 * k + 500 <= t and 1000 * k + 500 > self.load for k in range(t // 1000 + 1))
        values = {'ravel_ingest_buffer_bytes{mode="all"}': self.peak if armed else self.quiet(t),
                  'ravel_ingest_buffer_bytes_peak_1m{mode="all"}': 505 * MB}
        for name in (SHED, "ravel_ingest_concurrency_shed_total", "ravel_ingest_pending_ack_shed_total",
                     "ravel_log_lines_dropped_total"):
            values['%s{mode="all"}' % name] = 4
        for outcome in ("admitted", "refused"):
            values['ravel_ingest_head_hold_total{mode="all",outcome="%s"}' % outcome] = 6
        for signal in ("metrics", "logs"):
            for name in ("ravel_ingest_deferral_cap_refused_total", "ravel_ingest_flush_trigger_deferred_total"):
                values['%s{mode="all",signal="%s"}' % (name, signal)] = 2
            for cause in ("retry_exhausted", "gate_fault"):
                values['%s{mode="all",signal="%s",cause="%s"}' % (LOST, signal, cause)] = 0
        logs = '{mode="all",signal="logs"}'
        values["ravel_ingest_buffered_items_total" + logs] = 140 * loaded
        values["ravel_ingest_buffered_bytes_total" + logs] = 140 * 650 * loaded
        values["ravel_ingest_queued_flushes" + logs] = 1
        for shard in range(4):
            for name, value in (("messages_enqueued_total", loaded // 100), ("messages_processed_total", loaded // 100),
                                ("queue_depth", 0)):
                values['ravel_ingest_shard_%s{mode="all",signal="logs",shard="%d"}' % (name, shard)] = value
        for trigger in ("by_size", "by_age", "by_age_adaptive", "by_age_floor", "by_arrival", "manual"):
            values["ravel_ingest_data_puts_%s_total%s" % (trigger, logs)] = put if trigger == "by_size" else 0
        for series, at, rise in self.rises:
            values[series] += rise if t >= at else 0
        return "# HELP x A page with a { and a \"quote\".\n" + "".join(
            "%s %s\n" % pair for pair in values.items() if pair[0].split("{")[0] not in self.gone)

    def writer(self):
        late = self.zero is not None or self.clock.now > START + 150000
        page = "".join('%s{system="%s"} %d\n' % (name, self.system, value) for name, value in (
            ("logbench_lines_dropped_total", 40), ("logbench_send_retries_total", 7 + self.retries * late),
            ("logbench_send_line_errors_total", 3)))
        for code, both in self.answers.items():
            if both[late] is not None:
                page += 'logbench_answers_total{system="%s",code="%s"} %s\n' % (self.system, code, both[late])
                page += 'logbench_answers_total{system="another",code="%s"} %s\n' % (code, 5000 * (1 + late))
        return page

def serve(world):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass
        def answer(self, code, text):
            body = text.encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def do_GET(self):
            t = world.clock.now - START
            second = None if world.zero is None else round((world.clock.now - world.zero) / 1000)
            code, text = 200, ""
            if self.path == "/readyz":
                code = 200 if t >= world.ready else 503
            elif self.path == "/metrics":
                code, text = (500, "no") if world.fails(t, second) else (200, world.metrics())
            elif self.path == "/writer":
                text = world.writer()
            elif self.path == "/report":
                text = json.dumps(world.report())
            else:
                code = 404
            # Time passes in a request, as on a real host.
            world.clock.sleep_ms(world.slow.get(second, 7) if self.path == "/metrics" else 3)
            self.answer(code, text)
        def do_POST(self):
            if self.path != "/arm" or world.zero is not None:
                return self.answer(409, "")
            # Time zero is neither the time of the question nor that of the answer.
            world.clock.sleep_ms(100)
            world.zero = world.clock.now
            world.clock.sleep_ms(120)
            self.answer(200, json.dumps({"time_zero_unix_ms": world.zero}))
    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    return "http://127.0.0.1:%d" % server.server_port

def main():
    directory, rules, edit, *given = sys.argv[1:]
    os.makedirs(directory, exist_ok=True)
    spec = importlib.util.spec_from_file_location("recorder", os.environ["FAKE_RECORDER"])
    recorder = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(recorder)
    path = os.path.join(directory, "rules.json")
    with open(path, "w") as f:
        f.write(rules)
    arm = dict(arg[2:].split("=", 1) for arg in given)
    w = World(directory, json.loads(rules), arm["expect-refund"], arm["expect-logs-permits"], arm["system"])
    exec(edit, globals() | {"w": w, "n": int(os.environ.get("FAKE_STEP", 1)), "server": int(w.system[-1])})
    w.start()
    url = serve(w)
    own = {"out": os.path.join(directory, "raw"), "bands": os.environ["FAKE_BANDS"], "rules": path,
           "server-log-dir": w.logs, "proxy-log": w.proxy_log, "writer": url + "/writer", "server": url, "admin": url}
    code = recorder.main(["--%s=%s" % pair for pair in (arm | own).items()], w.clock)
    with open(os.path.join(directory, "expected.log"), "w") as f:
        f.writelines(w.text)
    with open(os.path.join(directory, "armed"), "w") as f:
        f.write(str(w.zero))
    sys.exit(code)

main()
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
    head -40 "$TMP/out" | cut -c1-300 | sed 's/^/     /'
  fi
}
also() {
  if grep -qF -- "$2" "${3:-$TMP/out}"; then ok "$1"; else bad "$1: no \"$2\""; fi
}
not_also() {
  if grep -qF -- "$2" "${3:-$TMP/out}"; then bad "$1: there is \"$2\""; else ok "$1"; fi
}
same() {
  if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: \"$2\" and not \"$3\""; fi
}
absent() {
  if [ ! -e "$2" ]; then ok "$1"; else bad "$1: $2 exists"; fi
}

N1='[{"key_prefix": "", "window": {"start_ms": 0, "end_ms": 18000}, "ordinal": "any", "share": {"held": 1, "block": 20}, "action": {"hold": {"hold_ms": 5000}, "then": {"status": 503}}}]'
IMAGES=(--server-image=r/server@sha256:"$(printf '%064d' 1)" --drill-image=r/drill@sha256:"$(printf '%064d' 2)")
runs=0
# record RULES EDIT [ARGUMENT...]: the recorder's directory is $D/raw.
record() {
  local rules=$1 edit=$2
  shift 2
  python3 "$TMP/fake.py" "$D" "$rules" "$edit" --system=drill-1 --expect-refund=request --expect-logs-permits=8 \
    "${IMAGES[@]}" "$@"
}
new() {
  runs=$((runs + 1))
  D="$TMP/record$runs"
}
# converted CODE TEXT NAME CELL: the real converter reads the directory as that of
# each of the three servers of CELL today.
converted() {
  local server
  mkdir -p "$D/all/$4/today/only"
  for server in 1 2 3; do cp -r "$D/raw" "$D/all/$4/today/only/$server"; done
  check "$1" "$2" "$3" python3 "$HERE/store-fault-drill-figures.py" --bands "$BANDS" --raw "$D/all" \
    --out "$D/figures.tsv" --cells "$4" --arms today
}
figure() {
  if grep -qxF -- "$(printf '%s' "$2" | tr ' ' '\t')" "$D/figures.tsv"; then ok "$1"; else bad "$1: no line \"$2\""; fi
}

recorder_cases() {
echo "# the recorder: a cell with a fault and one with none"
new
# The last scrape of the warm-up is outside the quiet band, and their mean is not.
check 0 "recorded $D/raw" "a cell with a fault is recorded" record "$N1" 'w.quiet = lambda t: (90 if 123000 <= t < 125000 else 45) * MB'
ZERO=$(cat "$D/armed")
same "  cell.json has the proxy's time zero, the window and the drain" "$(cat "$D/raw/cell.json")" \
  "{\"start_unix_ms\": $ZERO, \"end_unix_ms\": $((ZERO + 78000)), \"system\": \"drill-1\"}"
converted 0 "figures of cells N1, arms today" "  the real converter takes it" N1
figure "  the peak is that of the window" "N1 today only 1 gauge_peak 180"
same "  the scrapes do not drift from whole seconds after time zero" \
  "$(sed -n 's/^# SCRAPE //p' "$D/raw/metrics.prom" | awk -v z="$ZERO" '$1 > z + 500 && ($1 - z) % 1000 > 3' | wc -l | tr -d ' ')" 0
also "  stamp.json has the startup line of the performance settings" 'performance default resolved setting=\"cache_max_bytes\"' "$D/raw/stamp.json"
also "  and the one of the permits" 'logs_refund_rule=request' "$D/raw/stamp.json"
also "  and the images" '"server_image": "r/server@sha256:0000' "$D/raw/stamp.json"
absent "  a load generator that counts no answers gives no writer-answers.json" "$D/raw/writer-answers.json"
CANNED=$D

new
check 0 "recorded $D/raw" "a cell with no fault is recorded" record '[]' pass --length-s=60
same "  the proxy is not armed" "$(cat "$D/armed")" None
converted 0 "figures of cells A, arms today" "  the real converter takes it" A
figure "  with the mean of the gauge" "A today only 1 gauge_mean 45"
absent "  and it has no report of the proxy" "$D/raw/proxy-report.json"

echo "# the recorder: the cell may not start"
# not_armed TEXT NAME EDIT [ARGUMENT...]
not_armed() {
  local text=$1 name=$2 edit=$3
  shift 3
  new
  check 3 "$text" "$name" record "$N1" "$edit" "$@"
  also "  NOT ARMED is its line" "NOT ARMED "
  same "  and the proxy is not armed" "$(cat "$D/armed")" None
}
not_armed "ravel_ingest_buffer_bytes over the last 30 scrapes is 88.5 MB and not inside 20 to 60" \
  "a buffer above the quiet band, with a last scrape inside it" 'w.quiet = lambda t: (45 if t > 123000 else 90) * MB'
not_armed "over the last 30 scrapes is 6.3 MB and not inside 20 to 60" \
  "a buffer below it, with a last scrape inside it" 'w.quiet = lambda t: (45 if t > 123000 else 5) * MB'
not_armed "ravel_ingest_buffer_shed_total rose by 3 in the warm-up" "a refusal in the warm-up" \
  'w.rises = [(SHED + "{mode=\"all\"}", 30000, 3)]'
not_armed 'ravel_ingest_head_hold_total{outcome="refused"} rose by 1' "a refusal by the hold" \
  'w.rises = [("ravel_ingest_head_hold_total{mode=\"all\",outcome=\"refused\"}", 30000, 1)]'
not_armed "a scrape of the warm-up has no ravel_ingest_pending_ack_shed_total" "a counter of refusals that is absent" \
  'w.gone = ("ravel_ingest_pending_ack_shed_total",)'
not_armed "the startup line says that logs_refund_rule is piece and not request" "a startup line with the wrong rule" \
  'w.resolved = w.resolved.replace("rule=request", "rule=piece")'
not_armed "the startup line says that logs_permits is 16 and not 8" "a startup line with the wrong permits" \
  'w.resolved = w.resolved.replace("\x1b[0m8 ", "\x1b[0m16 ")'
not_armed 'no startup line "ingest flush permits and head hold (ADR-3718) resolved"' "no startup line" 'w.resolved = None'
also "  and the server's log is kept" "ravel-server listening" "$D/raw/server.log"
new
check 0 "recorded" "a wait admitted in the warm-up is no refusal" record '[]' \
  'w.rises = [("ravel_ingest_head_hold_total{mode=\"all\",outcome=\"admitted\"}", 30000, 1)]' --length-s=30
new
check 1 "FAILED the server is not ready after 20 s: GET http://127.0.0.1:" "a server that does not get ready" \
  record "$N1" 'w.ready = 10**9' --ready-timeout-s=20
new
check 1 "FAILED no load came after 20 s: ravel_ingest_buffered_items_total of logs is not above 0" "a load that does not come" \
  record "$N1" 'w.load = 10**9' --ready-timeout-s=20

echo "# the recorder: what is missing stays missing"
new
check 0 "/metrics answered 500" "a scrape that fails is left out" record "$N1" 'w.fails = lambda t, s: s == 40'
ZERO=$(cat "$D/armed")
same "  there is no sample for its second" \
  "$(sed -n 's/^# SCRAPE //p' "$D/raw/metrics.prom" | awk -v z="$ZERO" '$1 > z + 38500 && $1 < z + 41500 {print int(($1 - z) / 1000)}' | tr '\n' ' ')" "39 41 "
converted 1 "second 40 has no scrape within 400 ms" "  and the real converter refuses the gap" N1
new
check 0 "the one before took too long" "a scrape that would start too late is left out" record "$N1" 'w.slow = {40: 1700}'
converted 1 "second 41 has no scrape within 400 ms" "  and the real converter refuses the gap" N1

echo "# the recorder: the logs"
new
check 0 "recorded" "a log in three files, one of them gzipped, with partial lines" record '[]' 'w.split = True' --length-s=30
same "  three files were there" "$(cd "$D/logs" && echo *)" "0.log 0.log.20270102-000001.gz 0.log.20270102-000002"
if cmp -s "$D/expected.log" "$D/raw/server.log"; then ok "  server.log is the log as the server wrote it"; else
  bad "  server.log is not the log as the server wrote it"
  diff "$D/expected.log" "$D/raw/server.log" | head -5 | cut -c1-200 | sed 's/^/     /' || true
fi
new
check 0 "recorded" "the proxy's log is one line short at first" record "$N1" 'w.late = (1, 90)'
same "  and is stored with every line" "$(wc -l < "$D/raw/faults.jsonl" | tr -d ' ')" 24
new
check 0 "WARNING the proxy held 24 requests and its log has 23 lines after 60 s" "it is short for good" \
  record "$N1" 'w.late = (1, 10**6)'
same "  and is stored as it is" "$(wc -l < "$D/raw/faults.jsonl" | tr -d ' ')" 23

echo "# the recorder: the load generator's answers"
new
check 0 "recorded" "answers other than 2xx are counted" record "$N1" \
  'w.retries = 11; w.answers = {"200": (900, 4000), "204": (5, 9), "503": (2, 11), "429": (None, 2)}'
same "  from the rise of each code of this system" "$(cat "$D/raw/writer-answers.json")" '{"other_than_2xx": 11}'
converted 0 "figures of cells N1" "  the real converter takes it" N1
figure "  as the figure" "N1 today only 1 client_answers_other_than_2xx 11"
new
check 1 "FAILED logbench_answers_total of code 503 fell in the cell" "a count of answers that falls" record "$N1" \
  'w.answers = {"200": (900, 4000), "503": (12, 11)}'

echo "# the recorder: usage"
new
mkdir -p "$D/raw"
check 64 "--out: [Errno 17] File exists" "an --out that exists" record "$N1" pass
new
check 64 "--length-s is for a cell with no fault" "a length for a cell with a fault" record "$N1" pass --length-s=60
new
check 64 "a cell with no fault needs --length-s" "no length for a cell with none" record '[]' pass
new
check 64 "--warmup-s is under the 30 scrapes" "a warm-up under the quiet check's 30 scrapes" record "$N1" pass --warmup-s=29
}

recorder_cases

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
