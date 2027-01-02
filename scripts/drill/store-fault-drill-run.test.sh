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
        self.answers = {"200": (900, 4000)}  # code: (before the arming, after)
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
  "$@" > "$W/out" 2>&1 || code=$?
  if [ "$code" -eq "$want" ] && grep -qF -- "$text" "$W/out"; then
    ok "$name"
  else
    bad "$name: exit $code, want $want with \"$text\""
    head -40 "$W/out" | cut -c1-300 | sed 's/^/     /'
  fi
}
also() {
  if grep -qF -- "$2" "${3:-$W/out}"; then ok "$1"; else bad "$1: no \"$2\""; fi
}
not_also() {
  if grep -qF -- "$2" "${3:-$W/out}"; then bad "$1: there is \"$2\""; else ok "$1"; fi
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
  D="$W/record$runs"
}
# The time the proxy was armed, 0 when it was not.
zero() { sed 's/None/0/' "$D/armed"; }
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
ZERO=$(zero)
same "  cell.json has the proxy's time zero, the window and the drain" "$(cat "$D/raw/cell.json")" \
  "{\"start_unix_ms\": $ZERO, \"end_unix_ms\": $((ZERO + 78000)), \"system\": \"drill-1\"}"
converted 0 "figures of cells N1, arms today" "  the real converter takes it" N1
figure "  the peak is that of the window" "N1 today only 1 gauge_peak 180"
same "  the scrapes do not drift from whole seconds after time zero" \
  "$(sed -n 's/^# SCRAPE //p' "$D/raw/metrics.prom" | awk -v z="$ZERO" '$1 > z + 500 && ($1 - z) % 1000 > 3' | wc -l | tr -d ' ')" 0
also "  stamp.json has the startup line of the performance settings" 'performance default resolved setting=\"cache_max_bytes\"' "$D/raw/stamp.json"
also "  and the one of the permits" 'logs_refund_rule=request' "$D/raw/stamp.json"
also "  and the images" '"server_image": "r/server@sha256:0000' "$D/raw/stamp.json"
same "  a load generator that got no other answer than 2xx counts 0" "$(cat "$D/raw/writer-answers.json")" '{"other_than_2xx": 0}'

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
not_armed 'metrics have no logbench_answers_total with system="drill-1" and a code' "a load generator that counts no answers" 'w.answers = {}'
not_armed 'metrics have no logbench_answers_total with system="drill-1" and a code' "one that counts those of another system alone" \
  'page = w.writer; w.writer = lambda: page().replace("logbench_answers_total{system=\"drill-1\"", "logbench_answers_total{system=\"drill-9\"")'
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
ZERO=$(zero)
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

# --- The driver --------------------------------------------------------------

mkdir "$TMP/bin"
printf '#!/bin/sh\nexec python3 -S "%s" "$@"\n' "$TMP/kubectl.py" > "$TMP/bin/kubectl"
chmod +x "$TMP/bin/kubectl"
# A kubectl that keeps its objects as files under $FAKE, and each call as a line
# of $FAKE/calls. A recorder that is started in a pod is the real one in fake.py,
# with the world changed by $FAKE_EDIT. With $FAKE_CANNED it is a copy of that raw
# directory. $FAKE_FAILS is a pattern of the calls that fail, and $FAKE_SIGNAL the
# signal that the driver gets while the first recorder runs.
cat > "$TMP/kubectl.py" << 'PY'
import json, os, re, shutil, signal, sys, time

fake, here = os.environ["FAKE"], os.path.dirname(os.path.realpath(__file__))
assert sys.argv[1:5] == ["--context", "gke_p_z_c", "--namespace", "drill"], sys.argv
verb, *args = sys.argv[5:]
objects = os.path.join(fake, "objects")
stdin = sys.stdin.read() if verb == "create" else ""

def note(text):
    with open(os.path.join(fake, "calls"), "a") as f:
        f.write(text + "\n")
    if os.environ.get("FAKE_FAILS") and re.search(os.environ["FAKE_FAILS"], text):
        sys.exit("fake kubectl: refused")

def steps(more=0):
    path = os.path.join(fake, "steps")
    number = int(open(path).read()) if os.path.exists(path) else 0
    if more:
        with open(path, "w") as f:
            f.write(str(number + more))
    return number + more

if verb == "create":
    assert args == ["-f", "-"], args
    for text in [stdin] if stdin.startswith("{") else stdin.split("\n---\n"):
        if stdin.startswith("{"):
            one = json.loads(stdin)
            kind, name = one["kind"].lower(), one["metadata"]["name"]
            with open(os.path.join(fake, "rules"), "a") as f:
                f.write(one["data"]["rules.json"] + "\n")
            assert one["data"]["bands.toml"] == open(os.environ["FAKE_BANDS"]).read()
            steps(1)
        else:
            kind, name = re.search(r"^kind: (\w+)$", text, re.M)[1].lower(), re.search(r'^  name: "?([a-z0-9-]+)"?$', text, re.M)[1]
        with open(os.path.join(objects, kind + "." + name), "x") as f:
            f.write(text)
        shutil.copyfile(os.path.join(objects, kind + "." + name), os.path.join(fake, "made." + name))
        note("create %s %s" % (kind, name))
elif verb == "get":
    assert args[0] == "pod" and args[-2:] == ["-o", "json"], args
    items = []
    for name in args[1:-2]:
        assert os.path.exists(os.path.join(objects, "pod." + name)), name
        phase = os.environ.get("FAKE_PHASE", "Running")
        items.append({"metadata": {"name": name}, "status": {"phase": phase, "podIP": "10.0.%d.%s" % ("writer" in name, name[-1]),
                                                             "containerStatuses": [{"state": {"running": {}}}] * 3}})
    print(json.dumps({"kind": "List", "items": items}))
elif verb == "logs":
    print("qualify: the store refused the request")
elif verb == "delete":
    note("delete " + " ".join(args))
    if "-l" in args:
        gone = [name for name in os.listdir(objects) if name.startswith(args[0] + ".") and
                "store-fault-drill" in open(os.path.join(objects, name)).read()]
    else:
        gone = [args[0] + "." + name for name in args[1:] if not name.startswith("--")]
    for name in gone:
        os.unlink(os.path.join(objects, name))
elif verb == "exec":
    pod, command = args[0], args[args.index("--") + 1:]
    assert os.path.exists(os.path.join(objects, "pod." + pod)), pod
    own = os.path.join(fake, "pods", pod)
    if command[0] == "tar":
        assert command == ["tar", "-czf", "-", "-C", "/raw/out", "."], command
        note("exec %s tar" % pod)
        os.execvp("tar", ["tar", "-czf", "-", "-C", os.path.join(own, "raw"), "."])
    note("exec %s recorder %s" % (pod, " ".join(command[2:])))
    if os.environ.get("FAKE_SIGNAL"):
        if pod.endswith("-1"):
            os.kill(os.getppid(), getattr(signal, os.environ["FAKE_SIGNAL"]))
        time.sleep(20)
    if os.environ.get("FAKE_CANNED"):
        shutil.copytree(os.environ["FAKE_CANNED"], os.path.join(own, "raw"))
        sys.exit(0)
    number = steps()
    os.environ["FAKE_STEP"] = str(number)
    rules = open(os.path.join(fake, "rules")).read().splitlines()[number - 1]
    os.execvp("python3", ["python3", os.path.join(here, "fake.py"), own, rules, os.environ.get("FAKE_EDIT", "pass"), *command[2:]])
else:
    sys.exit("fake kubectl: %s" % verb)
PY

cat > "$TMP/flags" << 'EOF'
# Of a start with no --gcs-endpoint.
--cache-max-bytes=7516192768
--logs-fetch-policy=cost-based

--store-get-concurrency=128
--sql-partition-count=128
EOF
cat > "$TMP/writer.yaml" << 'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: "{{POD_NAME}}"
spec:
  containers:
    - name: generator
      env: [{name: TOKEN, value: "not-to-be-shown"}]
      args: ["--target={{SERVER_IP}}:4317", "--system={{SYSTEM}}"]
EOF

# A new fake cluster, $FAKE, with one pod that is not the driver's and has the
# label of its pods. $OUT is the driver's --out.
cluster() {
  runs=$((runs + 1))
  export FAKE="$W/cluster$runs"
  OUT="$W/out$runs"
  mkdir -p "$FAKE/objects" "$FAKE/pods"
  printf 'kind: Pod\nmetadata:\n  name: store-fault-drill-of-another\n  labels:\n    app.kubernetes.io/name: store-fault-drill\n' \
    > "$FAKE/objects/pod.store-fault-drill-of-another"
  : > "$FAKE/calls"
}
# drive CELLS ARMS [ARGUMENT...]. A later argument takes the place of an earlier.
drive() {
  local cells=$1 arms=$2
  shift 2
  PATH="$TMP/bin:$PATH" python3 "$HERE/store-fault-drill-run.py" --context gke_p_z_c --namespace drill --bands "$BANDS" \
    --bands-sha256 "$SHA" --cells "$cells" --arms "$arms" --out "$OUT" "${IMAGES[@]}" --bucket drill-b1 --bucket drill-b2 \
    --bucket drill-b3 --node-selector example.com/pool=n1 --node-selector example.com/pool=n2 \
    --node-selector example.com/pool=n3 --service-account drill-sa --tenant-token-secret drill-tokens \
    --tenant-prefix t/0123456789abcdef0123456789abcdef/ --writer-manifest "$TMP/writer.yaml" --writer-metrics-port 9100 \
    --server-flags-file "$TMP/flags" --seed 5567 "$@"
}
started() { grep -c '^create configmap ' "$FAKE/calls" || true; }
cleaned() {
  same "  what it made is deleted, and the pod of another is not" "$(cd "$FAKE/objects" && echo *)" "pod.store-fault-drill-of-another"
}

run_cases() {
echo "# the driver: a run"
cluster
# 180 MB is inside the band of both arms.
check 0 "PASS: cells N1, arms today, after" "two steps are run and the checker's 0 comes through" drive N1 today,after
also "  and its last line says so" "the run ends with 0"
same "  each step is run once" "$(started)" 2
cleaned
same "  the load generators go first" "$(sed -n 's/^delete \([a-z]*\) store-fault-drill-[0-9a-f]*-1-\([a-z]*\).*/\1 \2/p' "$FAKE/calls" | tr '\n' ' ')" \
  "pod writer pod server configmap config "
same "  each delete has a time limit" "$(grep '^delete ' "$FAKE/calls" | grep -vc -- ' --timeout=300s$' || true)" 0
same "  the load generator's address reaches the recorder" \
  "$(grep -c 'exec .*-1-server-2 recorder .*--writer=http://10.0.1.2:9100/metrics --system=drill-2 ' "$FAKE/calls")" 1
same "  the rule and the permits of each arm do too" \
  "$(sed -n 's/^exec .*-server-1 recorder .*\(--expect-refund=[a-z]* --expect-logs-permits=[0-9]*\).*/\1/p' "$FAKE/calls" | tr '\n' ' ')" \
  "--expect-refund=request --expect-logs-permits=8 --expect-refund=piece --expect-logs-permits=16 "
if grep -rqF not-to-be-shown "$OUT" "$W/out"; then bad "  the load generator's manifest is not kept"; else ok "  the load generator's manifest is not kept"; fi
same "  no archive is left in the output directory" "$(find "$OUT" -name '*.tar.gz' | wc -l | tr -d ' ')" 0
check 64 "$OUT exists, and --resume was not given" "an --out that exists" drive N1 today,after
check 0 "SKIP N1 after only, it is complete" "--resume runs no complete step" drive N1 today,after --resume
same "  none at all here" "$(started)" 2
check 64 "--resume: seed is not that of" "--resume with another argument" drive N1 today,after --resume --seed 1

for server in 1 2 3; do
  made="$FAKE/made.$(sed -n "s/^create pod \(.*-2-server-$server\)$/\1/p" "$FAKE/calls")"
  if grep -qF "\"--gcs-bucket=drill-b$server\"" "$made" && grep -qF "\"example.com/pool\": \"n$server\"" "$made"; then
    ok "  server $server has its bucket and its node"
  else
    bad "  server $server has its bucket and its node"
  fi
done
also "  the server's flags are those of the file and of the arm" '"--ingest-budget-refund=piece",' "$made"
also "  on one line for the file's" \
  '"--cache-max-bytes=7516192768", "--logs-fetch-policy=cost-based", "--store-get-concurrency=128", "--sql-partition-count=128"' "$made"
also "  the tenant's limit on bytes a second is lifted" '"--limits-file=/etc/drill/limits.toml"' "$made"
also "  by a file of the step's config map" '"limits.toml": "[defaults]\ningest_bytes_per_sec = \"unlimited\"\n"' "${made%-server-*}-config"
same "  the pod bears the taint of its node pool" "$(grep -A4 '^  tolerations:' "$made" | tr -s ' \n' ' ')" \
  ' tolerations: - key: "example.com/pool" operator: Equal value: "n3" effect: NoSchedule '
also "  the store is behind the proxy" '"--gcs-endpoint=http://127.0.0.1:9000"' "$made"
not_also "  the pod has no limit" "limits:" "$made"
same "  one container mounts the container logs, read-only" \
  "$(grep -A3 -- '- name: container-logs' "$made" | grep -c 'readOnly: true')" 1

}

verdict_cases() {
echo "# the driver: the exit codes"
cluster
FAKE_EDIT='w.peak = 100 * MB' check 1 "FAIL: cells N1, arms today" "the checker's 1 comes through" drive N1 today
same "  a miss is not run again" "$(started)" 1
cluster
FAKE_EDIT='w.upstream_errors = int(server == 2)' check 3 "VOID: cells N1, arms today" "the checker's 3 comes through" drive N1 today
also "  the void step is run once more" "VOID N1 today only, it is run once more"
same "  and not a third time" "$(started)" 2
same "  on all three servers" "$(grep -c -- '-2-server-[123] recorder' "$FAKE/calls")" 3
same "  both raw directories are kept" "$(cd "$OUT/steps/N1/today/only" && echo */*/metrics.prom)" \
  "attempt-1/1/metrics.prom attempt-1/2/metrics.prom attempt-1/3/metrics.prom attempt-2/1/metrics.prom attempt-2/2/metrics.prom attempt-2/3/metrics.prom"
cluster
FAKE_EDIT='w.upstream_errors = int(server == 2 and n == 1)' check 0 "PASS: cells N1, arms today" \
  "a void step that is good the second time passes" drive N1 today
same "  it is run twice" "$(started)" 2
cluster
FAKE_EDIT='w.fails = lambda t, s: s == 40' check 1 "the converter refused the record" "a record that the converter refuses" drive N1 today
also "  ends with 1" "the run ends with 1"

}

stop_cases() {
echo "# the driver: a lost row"
cluster
FAKE_EDIT='
if n == 1 and server == 2:
    w.rises = [(LOST + "{mode=\"all\",signal=\"logs\",cause=\"gate_fault\"}", 150000, 2)]
    w.fails = lambda t, s: s == 40' \
  check 1 "STOP N1 today only server 2: ravel_ingest_acknowledged_rows_lost_total rose by 2" "a lost row stops the run" drive N1 today,after
same "  before the next step" "$(started)" 1
cleaned
absent "  and before the converter, which would refuse this record" "$OUT/judged-1"
check 1 "this run is not gone on with" "  --resume does not go on with it" drive N1 today,after --resume
same "  and starts nothing" "$(started)" 1
cluster
FAKE_EDIT='w.gone = (LOST,) if server == 3 else ()' \
  check 1 "STOP N1 today only server 3: ravel_ingest_acknowledged_rows_lost_total cannot be read: scrape 1 of metrics.prom has no" \
  "a count of lost rows that cannot be read stops it too" drive N1 today,after
same "  before the next step" "$(started)" 1

echo "# the driver: a step that fails"
cluster
FAKE_EDIT='w.quiet = lambda t: (5 if n == 2 and server == 1 else 45) * MB' \
  check 1 "N1 after only server 1 was not recorded, its recorder ended with 3: NOT ARMED" "a cell that may not start ends the run with 1" \
  drive N1 today,after
cleaned
check 0 "SKIP N1 today only, it is complete" "--resume skips the complete step" drive N1 today,after --resume
also "  and starts the other over in a new directory" "RUN N1 after only, attempt-2"
same "  and nothing else" "$(started)" 3
if [ -e "$OUT/steps/N1/after/only/attempt-1/1/metrics.prom" ]; then ok "  the first one is kept"; else bad "  the first one is kept"; fi
cluster
FAKE_FAILS='^create pod .*-writer-2$' check 1 "kubectl create ended with 1: fake kubectl: refused" "a load generator that cannot be made" \
  drive N1 today
cleaned
cluster
FAKE_PHASE=Failed check 1 "ended before its containers ran" "a pod that ends at once" drive N1 today
also "  its log is shown" "qualify: the store refused the request"
cleaned
cluster
FAKE_CANNED="$CANNED/raw" FAKE_FAILS='^delete pod .*-writer-' check 1 "LEFT BEHIND pod store-fault-drill-" \
  "what cannot be deleted is named" drive N1 today
for stop in "SIGINT 130" "SIGTERM 143"; do
  cluster
  FAKE_SIGNAL=${stop% *} check "${stop#* }" "interrupted by signal" "${stop% *} ends the run" drive N1 today,after
  cleaned
  same "  before the next step" "$(started)" 1
done

}

plan_cases() {
echo "# the driver: cells A and B are one run"
cluster
check 0 "PASS: cells A, B, arms today" "A and B pass" drive A,B today
same "  from one step" "$(started)" 1
also "  B's stamp says that it is a copy" '"copy_of": "A today only"' "$OUT/judged-1/raw/B/today/only/2/stamp.json"
not_also "  and A's does not" copy_of "$OUT/judged-1/raw/A/today/only/2/stamp.json"
if cmp -s "$OUT/judged-1/raw/B/today/only/2/metrics.prom" "$OUT/steps/A/today/only/attempt-1/2/metrics.prom"; then
  ok "  it is a copy"
else
  bad "  it is a copy"
fi
check 0 "step 1: B today only" "B alone is a step of its own" drive B today --out "$W/none" --dry-run
also "  as long as cell A" "length 1020 s, 120 s of warm-up and 900 s of the cell"

echo "# the driver: the rules of the six cells"
# A raw directory that the converter refuses, so that no step is run again.
cp -r "$CANNED/raw" "$W/canned"
rm "$W/canned/writer-after.prom"
sed -i.old '/"writer-after.prom"/d' "$W/canned/stamp.json" && rm "$W/canned/stamp.json.old"
cluster
FAKE_CANNED="$W/canned" check 1 "the converter refused the record" "one step for each fault of the arm today" \
  drive A,B,S,O,N1,N4 today
hold() {
  printf '[{"key_prefix": "%s", "window": {"start_ms": 0, "end_ms": %d}, "ordinal": "any", "action": {"hold": "to_window_end", "then": "forward"}}]\n' "$1" "$2"
}
share() {
  printf '[{"key_prefix": "", "window": {"start_ms": 0, "end_ms": %d}, "ordinal": "any", "share": {"held": %d, "block": 20}, "action": {"hold": {"hold_ms": 5000}, "then": {"status": 503}}}]\n' "$1" "$2"
}
{
  echo '[]'
  hold t/0123456789abcdef0123456789abcdef/l/l0/0002/ 8000
  for ms in 3000 4000 5000 6000 8000; do hold "" $ms; done
  share 18000 1
  for held in 1 2 4; do share 180000 $held; done
} > "$W/rules"
if cmp -s "$W/rules" "$FAKE/rules"; then ok "  their rules are the typed ones"; else
  bad "  their rules are not the typed ones"
  diff "$W/rules" "$FAKE/rules" | head -8 | cut -c1-250 | sed 's/^/     /' || true
fi

echo "# the driver: the plan"
cluster
check 0 "total: 11 steps, 3412 s = 0 h 56 min" "--dry-run has the time of the arm today" drive A,B,S,O,N1,N4 today --dry-run
also "  the flags of a step" "flags --ingest-budget-refund=request --max-inflight-flushes-logs=8"
also "  and its rules" '"key_prefix": "t/0123456789abcdef0123456789abcdef/l/l0/0002/"'
check 0 "total: 31 steps, 9028 s = 2 h 30 min" "and of all three" drive A,B,S,O,N1,N4 today,after,piece_at_8 --dry-run
also "  the third arm is by piece at 8 permits" "flags --ingest-budget-refund=piece --max-inflight-flushes-logs=8"
absent "  it makes no directory" "$OUT"
same "  and calls no kubectl" "$(wc -c < "$FAKE/calls" | tr -d ' ')" 0

echo "# the driver: usage"
# refused TEXT NAME ARGUMENT...
refused() {
  local text=$1 name=$2
  shift 2
  check 64 "$text" "$name" drive N1 today "$@"
}
refused "the SHA-256 of $BANDS is $SHA and not 0000" "another hash, before all else" --bands-sha256 "$(printf '%064d' 0)" --seed x
refused "an image is given by its digest" "a server image by tag" --server-image r/server:v1
refused "an image is given by its digest" "a drill image by tag" --drill-image r/drill:v1
refused "--service-account: 'a\"b' is refused" "a value with a quote" --service-account 'a"b'
refused "--service-account: 'a\\n' is refused" "a value with a line end" --service-account $'a\n'
refused "--bucket has to be given 3 times" "a fourth bucket" --bucket drill-b4
refused "cell 'N2' is not supported, only A, B, S, O, N1, N4 are" "a cell that it does not cover" --cells N2
refused "cell A has the arms today, after, and --arms has none of them" "an arm that the cell does not have" --cells A --arms piece_at_8
# flagged TEXT NAME LINE: a flags file with one line more.
flagged() {
  { cat "$TMP/flags"; echo "$3"; } > "$W/flags.more"
  refused "$1" "$2" --server-flags-file "$W/flags.more"
}
flagged "--tenant-token is not one that can be given there" "a token in the flags file" "--tenant-token=a=b"
not_also "  which is not printed" "a=b"
flagged "--limits-file is not one that can be given there" "another limits file in the flags file" "--limits-file=/x"
flagged "--ingest-hold-queued-flushes is not one that can be given there" "the hold's bound in the flags file" "--ingest-hold-queued-flushes=32"
flagged "flag 5 is not --name=value of plain characters" "a flag with a quote" '--mode="all"'
grep -v logs-fetch-policy "$TMP/flags" > "$W/flags.less"
refused "--logs-fetch-policy is missing" "a flags file without one of the four" --server-flags-file "$W/flags.less"
# manifest TEXT NAME SED
manifest() {
  sed "$3" "$TMP/writer.yaml" > "$W/writer.other"
  refused "$1" "$2" --writer-manifest "$W/writer.other"
}
manifest "--writer-manifest has no {{SYSTEM}}" "a load generator without its system" 's/{{SYSTEM}}/x/'
manifest 'the lines "kind: Pod" and "  name: {{POD_NAME}}"' "one of another kind" 's/^kind: Pod/kind: Deployment/'
manifest 'the lines "kind: Pod" and "  name: {{POD_NAME}}"' "one of another name" 's/^  name: .*/  name: x # {{POD_NAME}}/'
manifest "'{{OTHER}}\"]', which is not filled in" "one with an unknown name" 's/{{SYSTEM}}/{{SYSTEM}} {{OTHER}}/'
absent "no usage error makes the directory" "$OUT"
check 64 "needs Python 3.11 or later (tomllib); this is 3.10" "an older Python" \
  python3 -c 'import runpy, sys; sys.version_info = (3, 10, 0); runpy.run_path(sys.argv[1], run_name="__main__")' "$HERE/store-fault-drill-run.py"
}

# A raw directory for the cases that need no more than one.
W="$TMP/first"
mkdir "$W"
new
CANNED=$D
record "$N1" pass > /dev/null

# The groups share nothing but the files above, and run at the same time. Each
# has a directory of its own, $W.
GROUPS_OF_CASES=(recorder_cases run_cases verdict_cases stop_cases plan_cases)
for group in "${GROUPS_OF_CASES[@]}"; do
  (
    W="$TMP/$group"
    mkdir "$W"
    "$group"
    echo "$pass $fail" > "$W/counts"
  ) > "$TMP/$group.log" 2>&1 &
done
wait
for group in "${GROUPS_OF_CASES[@]}"; do
  cat "$TMP/$group.log"
  if read -r passed failed 2> /dev/null < "$TMP/$group/counts"; then
    pass=$((pass + passed))
    fail=$((fail + failed))
  else
    bad "$group ended before its last case"
  fi
done

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
