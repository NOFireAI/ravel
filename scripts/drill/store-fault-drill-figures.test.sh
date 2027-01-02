#!/usr/bin/env bash
# Case suite of scripts/drill/store-fault-drill-figures.py: the converter on raw
# directories whose values are typed here, and its figures.tsv against one typed
# here. The full runs then go through check-store-fault-drill.py with the real
# band file. No store, no proxy, no ravel binary.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
# Another converter to run the cases on, to show that a broken one fails.
FIGURES=${STORE_FAULT_DRILL_FIGURES:-$HERE/store-fault-drill-figures.py}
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

# usage: raw.py DIR CELLS ARMS EDIT
# Writes the raw directory of CELLS and ARMS (comma-separated) after the Python
# statements of EDIT have changed it. They see the servers as at(cell, arm,
# step, server), each with the fields of class Raw.
cat > "$TMP/raw.py" << 'PY'
import json, os, sys, time

out, cells, arms, edit = sys.argv[1], sys.argv[2].split(","), sys.argv[3].split(","), sys.argv[4]
START = 1798000000000  # 2026-12-23T04:26:40Z
SIGNALS = ("metrics", "logs", "spans")
SHED = "ravel_ingest_buffer_shed_total"
HOLD = "ravel_ingest_head_hold_total"
LOST = "ravel_ingest_acknowledged_rows_lost_total"
DEFERRED = "ravel_ingest_flush_trigger_deferred_total"
GAUGE = 'ravel_ingest_buffer_bytes{mode="all"}'
TENANT = "0123456789abcdef0123456789abcdef"
TRIGGERS = ("by_size", "by_age", "by_age_adaptive", "by_age_floor", "by_arrival", "manual")

def one(name, **labels):
    return name + "{%s}" % ",".join('%s="%s"' % pair for pair in dict(mode="all", **labels).items())

def logs(name, **labels):
    return one(name, signal="logs", **labels)

def stamp(ms):
    """A log line's time, `ms` after the start."""
    at = START * 1000 + round(ms * 1000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(at // 1000000)) + ".%06dZ" % (at % 1000000)

class Raw:
    def __init__(self, length):
        self.cell = {"start_unix_ms": START, "end_unix_ms": START + length, "system": "ravel-1"}
        # Scrape k is asked for near second k. `shift` moves all of them.
        self.shift = 0
        self.scrapes = list(range(-3, length // 1000 + 4))
        self.times = {}  # scrape k: its time after the start, when it is not 1000 k
        # series: its value at second k
        self.series = {}
        # Changes to the finished pages: page(k, lines) gives the lines.
        self.page = lambda k, lines: lines
        self.writer = {  # family: before, after
            "logbench_lines_sent_total": (5000000, 9000000), "logbench_lines_dropped_total": (40, 40),
            "logbench_send_retries_total": (7, 7), "logbench_send_line_errors_total": (3, 3),
            "logbench_queue_length": (0, 0)}
        self.answers = None
        self.log = [(-60000, "INFO", "ravel_server: ravel-server listening http=0.0.0.0:8080 grpc=Some(0.0.0.0:4317)")]
        self.colour = False
        self.report = None
        self.faults = []
        self.gone = []
        # Changes to a finished file: edited[NAME](text) gives its text.
        self.edited = {}
        for name in (SHED, "ravel_ingest_concurrency_shed_total", "ravel_ingest_pending_ack_shed_total",
                     "ravel_log_lines_dropped_total"):
            self.counter(one(name), 4)
        for name in ("ravel_ingest_deferral_cap_refused_total", DEFERRED):
            for signal in SIGNALS:
                self.counter(one(name, signal=signal), 2)
        for outcome in ("admitted", "refused"):
            self.counter(one(HOLD, outcome=outcome), 6)
        for signal in SIGNALS:
            for cause in ("retry_exhausted", "gate_fault", "queue_deadline"):
                self.counter(one(LOST, signal=signal, cause=cause), 0)
            for name, rate in (("items", 1000), ("bytes", 650000)):
                self.counter(one("ravel_ingest_buffered_%s_total" % name, signal=signal), 9, each=rate)
            self.gauge(one("ravel_ingest_queued_flushes", signal=signal), 1)
            for shard in range(4):
                self.counter(one("ravel_ingest_shard_messages_enqueued_total", signal=signal, shard=shard), 50, each=9)
                self.counter(one("ravel_ingest_shard_messages_processed_total", signal=signal, shard=shard), 40, each=9)
                self.gauge(one("ravel_ingest_shard_queue_depth", signal=signal, shard=shard), 10)
            for trigger in TRIGGERS:
                self.counter(one("ravel_ingest_data_puts_%s_total" % trigger, signal=signal), 30)
        # The highest gauge of the minute before the cell.
        self.gauge('ravel_ingest_buffer_bytes_peak_1m{mode="all"}', 505000000)

    def counter(self, series, base, rises=None, each=0):
        """Rises by `each` a second, and by rises[k] in second k, the time
        between the scrapes k-1 and k."""
        rises = rises or {}
        self.series[series] = lambda k: base + each * (k + 3) + sum(n for at, n in rises.items() if at <= k)

    def gauge(self, series, usual, values=None):
        values = values or {}
        self.series[series] = lambda k: values.get(k, usual)

    def commits(self, every, shards=range(4), quiet=()):
        """A flush of each shard each `every` ms, but for quiet = (shard, from, to)."""
        end = self.cell["end_unix_ms"] - START
        for shard in shards:
            for at in range(-2000, end + 2000, every):
                if not any(shard == q and a < at < b for q, a, b in quiet):
                    self.commit(at, shard)

    def commit(self, at, shard, signal="Logs"):
        self.log.append((at, "DEBUG", "ravel_ingest::flush_log: flush committed signal=%s shard=%d writer_seq=7 "
                         "rows=45000 input_bytes=7300000 trigger=\"size\" deferred_ms=0 seal_to_commit_ms=210 "
                         "data_requests=1 commit_requests=1" % (signal, shard)))

    def objects(self, sizes, prefix="l/l0", message="data object put"):
        """sizes: (ms, bytes) of each data object put. The counter of the size
        trigger rises with each one of logs."""
        for n, (at, size) in enumerate(sizes):
            key = "t/%s/%s/0002/6f1c.1.%020d.%016x.rseg" % (TENANT, prefix, n, n)
            self.log.append((at, "INFO", "put_data_object{key=%s len=%d}: ravel_commit::publish: %s" % (key, size, message)))
        if prefix == "l/l0":
            rises = {}
            for at, _ in sizes:
                rises[at // 1000 + 1] = rises.get(at // 1000 + 1, 0) + 1
            self.counter(logs("ravel_ingest_data_puts_by_size_total"), 30, rises)

    def fault(self, rule, size, held, low, high):
        """The proxy's report and log for one rule, which the checker reads."""
        self.report = {
            "seed": 5567, "time_zero_unix_ms": START, "rules": [rule], "puts_in_no_class": 3, "other_requests": 40,
            "upstream_errors": 0, "upstream_bodies_cut": 0, "classes": [{
                "rule": 0, "class_size": size, "held_count": held, "held_lowest": low, "held_highest": high,
                "first_arrival_ms": 0, "last_arrival_ms": 2000, "answered_2xx_before_end": 0 if size == held else 9}]}
        to_end = rule["action"]["hold"] == "to_window_end"
        self.faults = [{
            "arrival_ms": n, "rule": 0, "key": "t/x", "ordinal": 1, "n": n, "action": rule["action"],
            "held_ms": rule["window"]["end_ms"] - n if to_end else 5000, "outcome": 200 if to_end else 503}
            for n in range(held)]

    def refuses(self, n):
        """What the load generator shows when it got n answers other than 2xx."""
        self.writer["logbench_send_retries_total"] = (7, 7 + n)
        self.answers = n

    def write(self, where):
        os.makedirs(where)
        def save(name, text):
            if name not in self.gone:
                with open(os.path.join(where, name), "w", encoding="utf-8") as f:
                    f.write(self.edited.get(name, lambda text: text)(text))
        save("cell.json", json.dumps(self.cell))
        text = ""
        for k in self.scrapes:
            text += "# SCRAPE %d\n" % (START + self.times.get(k, 1000 * k) + self.shift)
            lines, family = [], None
            for series, value in self.series.items():
                name = series.split("{")[0]
                if name != family:
                    lines += ["# HELP %s Help text with a { and a \"quote\"." % name, "# TYPE %s counter" % name]
                family = name
                lines.append("%s %s" % (series, value(k)))
            text += "".join(line + "\n" for line in self.page(k, lines))
        save("metrics.prom", text)
        for which, name in enumerate(("writer-before.prom", "writer-after.prom")):
            save(name, "".join('%s{system="%s"} %s\n' % (family, system, values[which])
                               for family, values in self.writer.items() for system in (self.cell["system"],))
                 + 'logbench_lines_dropped_total{system="another"} %d\n' % (11 + 100 * which))
        if self.answers is not None:
            save("writer-answers.json", json.dumps({"other_than_2xx": self.answers}))
        log = ""
        for at, level, text in sorted(self.log, key=lambda line: line[0]):
            if self.colour:
                target, message = text.split(": ", 1) if not text.startswith("put_") else text.split("}: ", 1)
                if text.startswith("put_"):
                    text = ("\x1b[1mput_data_object\x1b[0m\x1b[1m{\x1b[0m" + target[16:].replace("=", "\x1b[0m\x1b[2m=\x1b[0m")
                            + "\x1b[1m}\x1b[0m\x1b[2m:\x1b[0m \x1b[2m" + message.replace(": ", "\x1b[0m\x1b[2m:\x1b[0m ", 1))
                else:
                    text = "\x1b[2m" + target + "\x1b[0m\x1b[2m:\x1b[0m " + message.replace("=", "\x1b[0m\x1b[2m=\x1b[0m")
                log += "\x1b[2m%s\x1b[0m \x1b[34m%5s\x1b[0m %s\n" % (stamp(at), level, text)
            else:
                log += "%s %5s %s\n" % (stamp(at), level, text)
        save("server.log", log)
        if self.report is not None:
            save("proxy-report.json", json.dumps(self.report))
            # Not part of the raw layout: kept here for the checker.
            save("faults.jsonl", "".join(json.dumps(line) + "\n" for line in self.faults))

servers = {}
def at(cell, arm, step, server):
    return servers[(cell, arm, step, str(server))]

def add(cell, arm, step, server, length):
    servers[(cell, arm, step, str(server))] = raw = Raw(length)
    # Server 2 is scraped 150 ms late and server 3 as early, so that the scrape
    # of second 0 is after the start on one and before it on the other.
    raw.shift = {1: 0, 2: 150, 3: -150}[server]
    raw.colour = server == 3
    return raw

for server in (1, 2, 3):
    for arm in ("today", "after"):
        if "A" in cells:
            raw = add("A", arm, "only", server, 30000)
            quiet = {"today": 44500000, "after": 36500000}[arm]
            # 3.1 MB more for one second, and a value outside the cell.
            raw.gauge(GAUGE, quiet + server * 100000,
                      {10: quiet + server * 100000 + 3100000, -2: 90000000, 32: 90000000})
            # Shard 2 is quiet from 12.0 s to 14.4 s, 14.8 s or 15.2 s.
            raw.commits(400, quiet=[(2, 12000, 14000 + 400 * server)])
            raw.commit(13000, 2, signal="Metrics")
        if "B" in cells:
            raw = add("B", arm, "only", server, 20000)
            raw.gauge(GAUGE, 44500000)
            raw.counter(logs("ravel_ingest_buffered_items_total"), 700, each=140000)
            raw.counter(logs("ravel_ingest_buffered_bytes_total"), 900, each=140000 * 649 + 140000 * server // 10)

FORWARD = {"hold": "to_window_end", "then": "forward"}
FAILED = {"hold": {"hold_ms": 5000}, "then": {"status": 503}}

def rule(end, action, held=0, prefix=""):
    share = {"share": {"held": held, "block": 20}} if held else {}
    return {"key_prefix": prefix, "window": {"start_ms": 0, "end_ms": end}, "ordinal": "any", "action": action, **share}

def by_second(first, values):
    return dict(enumerate(values, first))

# S, 12 s long. Lists start at second 0 for the gauge and at second 1 otherwise.
S_GAUGE = {
    "today": [44, 135, 226, 317, 408, 499, 530, 531, 530, 400, 90, 60, 50],
    "after": [36, 59, 82, 105, 127, 150, 173, 195, 210, 120, 60, 40, 36]}
S_LINES = {"today": [140, 141, 139, 140, 138, 90, 70, 65, 200, 180, 140, 140],
           "after": [140, 141, 139, 142, 137, 143, 136, 144, 140, 140, 140, 140]}
for server in (1, 2, 3):
    for arm in ("today", "after") if "S" in cells else ():
        raw = add("S", arm, "only", server, 12000)
        held = {"today": 8, "after": 16}[arm]
        raw.fault(rule(8000, FORWARD, prefix="t/%s/l/l0/0002/" % TENANT), held, held, held, held)
        raw.gauge(GAUGE, 30000000, by_second(0, [(n + server) * 1000000 + 250000 for n in S_GAUGE[arm]]))
        raw.counter(logs("ravel_ingest_buffered_items_total"), 800,
                    by_second(1, [n * 1000 + server for n in S_LINES[arm]]))
        for shard in range(4):
            # Each shard has its own numbers, and each second too.
            raw.gauge(logs("ravel_ingest_shard_queue_depth", shard=shard), 3,
                      {k: 100 * shard + 10 * k + server for k in range(1, 9)})
            raw.counter(logs("ravel_ingest_shard_messages_enqueued_total", shard=shard), 500,
                        {k: 70 + shard + k for k in range(1, 9)})
            raw.counter(logs("ravel_ingest_shard_messages_processed_total", shard=shard), 400,
                        {k: 60 + shard + k + server for k in range(1, 9)})
    if "S" in cells:
        raw = at("S", "today", "only", server)
        # Server 2 refuses by the hold first, a second before the others.
        raw.counter(one(SHED), 4, {6: 10 * server, 8: 2})
        raw.counter(one(HOLD, outcome="admitted"), 6, {4: 3, 5: server})
        raw.counter(one(HOLD, outcome="refused"), 6, {5: 4, 7: 1} if server == 2 else {})
        raw.writer["logbench_lines_dropped_total"] = (40, 40 + 1000 * server)
        raw.refuses({1: 12, 2: 27, 3: 32}[server])

# N4, 185 s long, so the last 20 s interval is one of 5 s.
N4_PEAK = {("today", "0.05"): 377, ("today", "0.10"): 530, ("today", "0.20"): 536,
           ("after", "0.05"): 145, ("after", "0.10"): 213, ("after", "0.20"): 363,
           ("piece_at_8", "0.05"): 146, ("piece_at_8", "0.10"): 243, ("piece_at_8", "0.20"): 500}
N4_FAULT = {"0.05": (1, 4722, 236, 236, 237), "0.10": (2, 4984, 498, 498, 500), "0.20": (4, 5607, 1121, 1120, 1124)}
for (arm, step), peak in N4_PEAK.items() if "N4" in cells else ():
    for server in (1, 2, 3):
        raw = add("N4", arm, step, server, 185000)
        held, *sizes = N4_FAULT[step]
        raw.fault(rule(180000, FAILED, held), *sizes)
        raw.gauge(GAUGE, 40000000, {60 + server: peak * 1000000 + server * 500000})
        raw.gauge(logs("ravel_ingest_queued_flushes"), 5, {70: peak // 10 + server, -2: 90, 188: 90})
        raw.gauge(one("ravel_ingest_queued_flushes", signal="spans"), 99)
        if arm == "today" and step != "0.05":
            raw.counter(one(SHED), 4, {100: 9})
            raw.refuses(9)
        if (arm, step) == ("after", "0.20"):
            # Second 20 ends the first interval and second 21 is in the next.
            raw.counter(logs(DEFERRED), 2, {1: {20: 3, 21: 1}, 2: {19: 5, 20: 1}, 3: {5: 1, 100: 4}}[server])
            raw.counter(one(DEFERRED, signal="metrics"), 2, {184: 2} if server == 3 else {})
            # Over 1.2 MB in the cell: one on server 1, two on server 2, three
            # on server 3. The first and the last are outside it.
            over = [(7500, 1200001), (9500, 2850000), (170500, 1300000)][:server]
            raw.objects([(-1500, 3000000), (500, 780000), (1500, 1200000), *over, (186500, 3000000)])

# O and N1, as short as their windows allow.
for server in (1, 2, 3):
    for arm in ("today", "after", "piece_at_8"):
        for length in (3, 4, 5, 6, 8) if "O" in cells else ():
            raw = add("O", arm, "%ds" % length, server, 1000 * length + 500)
            raw.fault(rule(1000 * length, FORWARD), 30, 30, 30, 30)
            raw.gauge(GAUGE, 44500000)
            if length > 5:
                # Only the scrape after the end shows it.
                raw.counter(one(SHED), 4, {length + 1: 8})
                raw.refuses(8)
        if "N1" in cells:
            raw = add("N1", arm, "only", server, 24000)
            raw.fault(rule(18000, FAILED, 1), 472, 24, 23, 24)
            raw.gauge(GAUGE, 60000000, {12: 180000000})

exec(edit)
for key, raw in servers.items():
    if key[1] in arms:
        raw.write(os.path.join(out, *key))
PY

# usage: typed.py < TABLE
# Writes out a typed figures.tsv. "@ CELL ARM STEP" starts a place. A row is
# "FIGURE | VALUES | VALUES | VALUES", one column for each server, or one for all
# of them. NAME@1..8 takes 8 values.
cat > "$TMP/typed.py" << 'PY'
import sys

places = []
for line in sys.stdin.read().splitlines():
    if line.startswith("@ "):
        places.append((line[2:].split(), []))
    elif line:
        name, *columns = [field.strip() for field in line.split("|")]
        names = [name]
        if ".." in name:
            base, _, seconds = name.partition("@")
            first, last = seconds.split("..")
            names = ["%s@%d" % (base, k) for k in range(int(first), int(last) + 1)]
        columns = [column.split() for column in (columns * 3 if len(columns) == 1 else columns)]
        assert len(columns) == 3 and all(len(column) == len(names) for column in columns), line
        places[-1][1].append((names, columns))
for place, rows in places:
    for server in range(3):
        for names, columns in rows:
            for name, value in zip(names, columns[server]):
                print("\t".join([*place, str(server + 1), name, value]))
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
  if grep -qF -- "$2" "$TMP/out"; then ok "$1"; else bad "$1: no \"$2\""; fi
}
absent() {
  if [ ! -e "$2" ]; then ok "$1"; else bad "$1: $2 exists"; fi
}
# One line of a figures.tsv, its fields separated by spaces.
line() {
  if grep -qxF -- "$(printf '%s' "$3" | tr ' ' '\t')" "$2"; then ok "$1"; else
    bad "$1: no line \"$3\""
    grep -F -- "$(printf '%s' "${3% *}" | tr ' ' '\t')" "$2" | sed 's/^/     /' || true
  fi
}

figures() { python3 "$FIGURES" --bands "$BANDS" "$@"; }

runs=0
# made CELLS ARMS [EDIT]: a raw directory as $RAW, its figures go to $OUT.
made() {
  runs=$((runs + 1))
  RAW="$TMP/raw$runs"
  OUT="$TMP/figures$runs.tsv"
  python3 "$TMP/raw.py" "$RAW" "$1" "$2" "${3:-pass}"
}
# refused WHERE TEXT NAME CELL ARM EDIT: exit 1, a line for WHERE with TEXT, no
# output file.
refused() {
  local code=0
  made "$4" "$5" "$6"
  figures --raw "$RAW" --out "$OUT" --cells "$4" --arms "$5" > "$TMP/out" 2>&1 || code=$?
  if [ "$code" -eq 1 ] && grep -F -- "REFUSED $1: " "$TMP/out" | grep -qF -- "$2"; then
    ok "$3"
  else
    bad "$3: exit $code, want 1 with a line \"REFUSED $1: \" that has \"$2\""
    head -40 "$TMP/out" | cut -c1-300 | sed 's/^/     /'
  fi
  absent "  and no output file" "$OUT"
  rm -rf "$RAW"
}
# judged NAME CELLS ARMS: the real checker passes $OUT with the real band file.
judged() {
  local run="$TMP/run$runs" report where
  mkdir -p "$run"
  cp "$OUT" "$run/figures.tsv"
  while IFS= read -r report; do
    where=$(dirname "${report#"$RAW"/}")
    mkdir -p "$run/proxy/$where"
    cp "$report" "$run/proxy/$where/report.json"
    cp "$(dirname "$report")/faults.jsonl" "$run/proxy/$where/faults.jsonl"
  done < <(find "$RAW" -name proxy-report.json)
  check 0 "PASS: cells ${2//,/, }, arms ${3//,/, }" "$1" python3 "$CHECK" --bands "$BANDS" --bands-sha256 "$SHA" \
    --run "$run" --cells "$2" --arms "$3"
}

echo "# cells A, S and N4 in full"
CLEAN='ravel_ingest_buffer_shed_total | 0
ravel_ingest_concurrency_shed_total | 0
ravel_ingest_deferral_cap_refused_total | 0
ravel_ingest_pending_ack_shed_total | 0
ravel_ingest_head_hold_total{outcome="admitted"} | 0
ravel_ingest_head_hold_total{outcome="refused"} | 0
ravel_ingest_acknowledged_rows_lost_total | 0
client_answers_other_than_2xx | 0
client_dropped_lines | 0'
REFUSED9='ravel_ingest_buffer_shed_total | 9
ravel_ingest_concurrency_shed_total | 0
ravel_ingest_deferral_cap_refused_total | 0
ravel_ingest_pending_ack_shed_total | 0
ravel_ingest_head_hold_total{outcome="admitted"} | 0
ravel_ingest_head_hold_total{outcome="refused"} | 0
ravel_ingest_acknowledged_rows_lost_total | 0
client_answers_other_than_2xx | 9
client_dropped_lines | 0'
S_SHARDS='shard_queue_depth/0@1..8 | 11 21 31 41 51 61 71 81 | 12 22 32 42 52 62 72 82 | 13 23 33 43 53 63 73 83
shard_queue_depth/1@1..8 | 111 121 131 141 151 161 171 181 | 112 122 132 142 152 162 172 182 | 113 123 133 143 153 163 173 183
shard_queue_depth/2@1..8 | 211 221 231 241 251 261 271 281 | 212 222 232 242 252 262 272 282 | 213 223 233 243 253 263 273 283
shard_queue_depth/3@1..8 | 311 321 331 341 351 361 371 381 | 312 322 332 342 352 362 372 382 | 313 323 333 343 353 363 373 383
shard_messages_enqueued/0@1..8 | 71 72 73 74 75 76 77 78
shard_messages_enqueued/1@1..8 | 72 73 74 75 76 77 78 79
shard_messages_enqueued/2@1..8 | 73 74 75 76 77 78 79 80
shard_messages_enqueued/3@1..8 | 74 75 76 77 78 79 80 81
shard_messages_processed/0@1..8 | 62 63 64 65 66 67 68 69 | 63 64 65 66 67 68 69 70 | 64 65 66 67 68 69 70 71
shard_messages_processed/1@1..8 | 63 64 65 66 67 68 69 70 | 64 65 66 67 68 69 70 71 | 65 66 67 68 69 70 71 72
shard_messages_processed/2@1..8 | 64 65 66 67 68 69 70 71 | 65 66 67 68 69 70 71 72 | 66 67 68 69 70 71 72 73
shard_messages_processed/3@1..8 | 65 66 67 68 69 70 71 72 | 66 67 68 69 70 71 72 73 | 67 68 69 70 71 72 73 74'
python3 "$TMP/typed.py" > "$TMP/want.tsv" << EOF
@ A today only
$CLEAN
gauge_mean | 44.7 | 44.8 | 44.9
longest_time_a_shard_completed_no_upload | 2.4 | 2.8 | 3.2
@ A after only
$CLEAN
gauge_mean | 36.7 | 36.8 | 36.9
ravel_ingest_flush_trigger_deferred_total | 0
longest_time_a_shard_completed_no_upload | 2.4 | 2.8 | 3.2
@ S today only
ravel_ingest_buffer_shed_total | 12 | 22 | 32
ravel_ingest_concurrency_shed_total | 0
ravel_ingest_deferral_cap_refused_total | 0
ravel_ingest_pending_ack_shed_total | 0
ravel_ingest_head_hold_total{outcome="admitted"} | 4 | 5 | 6
ravel_ingest_head_hold_total{outcome="refused"} | 0 | 5 | 0
ravel_ingest_acknowledged_rows_lost_total | 0
client_answers_other_than_2xx | 12 | 27 | 32
client_dropped_lines | 1000 | 2000 | 3000
first_refusal | 6 | 5 | 6
gauge_peak | 532.25 | 533.25 | 534.25
gauge@0..8 | 45.25 136.25 227.25 318.25 409.25 500.25 531.25 532.25 531.25 | 46.25 137.25 228.25 319.25 410.25 501.25 532.25 533.25 532.25 | 47.25 138.25 229.25 320.25 411.25 502.25 533.25 534.25 533.25
lines_admitted@1..8 | 140001 141001 139001 140001 138001 90001 70001 65001 | 140002 141002 139002 140002 138002 90002 70002 65002 | 140003 141003 139003 140003 138003 90003 70003 65003
hold_admitted@1..8 | 0 0 0 3 1 0 0 0 | 0 0 0 3 2 0 0 0 | 0 0 0 3 3 0 0 0
hold_refused@1..8 | 0 0 0 0 0 0 0 0 | 0 0 0 0 4 0 1 0 | 0 0 0 0 0 0 0 0
$S_SHARDS
@ S after only
$CLEAN
first_refusal | -1
gauge_peak | 211.25 | 212.25 | 213.25
gauge@0..8 | 37.25 60.25 83.25 106.25 128.25 151.25 174.25 196.25 211.25 | 38.25 61.25 84.25 107.25 129.25 152.25 175.25 197.25 212.25 | 39.25 62.25 85.25 108.25 130.25 153.25 176.25 198.25 213.25
lines_admitted@1..8 | 140001 141001 139001 142001 137001 143001 136001 144001 | 140002 141002 139002 142002 137002 143002 136002 144002 | 140003 141003 139003 142003 137003 143003 136003 144003
hold_admitted@1..8 | 0 0 0 0 0 0 0 0
hold_refused@1..8 | 0 0 0 0 0 0 0 0
$S_SHARDS
@ N4 today 0.05
$CLEAN
gauge_peak | 377.5 | 378 | 378.5
queued_flushes_highest | 38 | 39 | 40
@ N4 after 0.05
$CLEAN
gauge_peak | 145.5 | 146 | 146.5
queued_flushes_highest | 15 | 16 | 17
scrape_intervals_of_20_s_with_deferred_triggers | 0
objects_over_1.2_MB | 0
@ N4 piece_at_8 0.05
$CLEAN
gauge_peak | 146.5 | 147 | 147.5
queued_flushes_highest | 15 | 16 | 17
@ N4 today 0.10
$REFUSED9
gauge_peak | 530.5 | 531 | 531.5
queued_flushes_highest | 54 | 55 | 56
@ N4 after 0.10
$CLEAN
gauge_peak | 213.5 | 214 | 214.5
queued_flushes_highest | 22 | 23 | 24
scrape_intervals_of_20_s_with_deferred_triggers | 0
objects_over_1.2_MB | 0
@ N4 piece_at_8 0.10
$CLEAN
gauge_peak | 243.5 | 244 | 244.5
queued_flushes_highest | 25 | 26 | 27
@ N4 today 0.20
$REFUSED9
gauge_peak | 536.5 | 537 | 537.5
queued_flushes_highest | 54 | 55 | 56
@ N4 after 0.20
$CLEAN
gauge_peak | 363.5 | 364 | 364.5
queued_flushes_highest | 37 | 38 | 39
scrape_intervals_of_20_s_with_deferred_triggers | 2 | 1 | 3
objects_over_1.2_MB | 1 | 2 | 3
@ N4 piece_at_8 0.20
$CLEAN
gauge_peak | 500.5 | 501 | 501.5
queued_flushes_highest | 51 | 52 | 53
EOF
ARMS=today,after,piece_at_8
made A,S,N4 $ARMS
check 0 "$OUT: 1224 figures of cells A, S, N4, arms today, after, piece_at_8" "cells A, S and N4 are converted" \
  figures --raw "$RAW" --out "$OUT" --cells A,S,N4 --arms $ARMS
if cmp -s "$TMP/want.tsv" "$OUT"; then
  ok "their figures.tsv is the typed one, byte for byte"
else
  bad "their figures.tsv is not the typed one"
  diff "$TMP/want.tsv" "$OUT" | head -40 | sed 's/^/     /' || true
fi
judged "the checker passes it" A,S,N4 $ARMS

echo "# the other cells"
made B,O,N1 $ARMS
check 0 "figures of cells B, O, N1" "cells B, O and N1 are converted" \
  figures --raw "$RAW" --out "$OUT" --cells B,O,N1 --arms $ARMS
line "the charged bytes a line" "$OUT" "B after only 2 charged_bytes_a_line 649.2"
line "a refusal that only the scrape after the end shows" "$OUT" "O today 8s 1 ravel_ingest_buffer_shed_total 8"
judged "the checker passes them" B,O,N1 $ARMS

echo "# how a figure is read"
# one NAME CELL ARM EDIT LINE: the conversion passes and has LINE.
one() {
  made "$2" "$3" "$4"
  check 0 "figures of cells" "$1" figures --raw "$RAW" --out "$OUT" --cells "$2" --arms "$3"
  line "  $5" "$OUT" "$5"
  rm -rf "$RAW"
}
A2='raw = at("A", "after", "only", 2); '
S2='raw = at("S", "after", "only", 2); '
N42='raw = at("N4", "after", "0.20", 2); '
one "two label sets that both rise are summed" A after \
  "$A2"'raw.counter(one(DEFERRED, signal="metrics"), 2, {5: 3}); raw.counter(logs(DEFERRED), 2, {9: 4})' \
  "A after only 2 ravel_ingest_flush_trigger_deferred_total 7"
one "and so are two labels" A after \
  "$A2"'raw.counter(logs(LOST, cause="gate_fault"), 0, {5: 3}); raw.counter(one(LOST, signal="spans", cause="queue_deadline"), 0, {9: 40})' \
  "A after only 2 ravel_ingest_acknowledged_rows_lost_total 43"
one "a scrape 400 ms off its second is taken" A after \
  "$A2"'raw.shift = 0; raw.times[7] = 7400; raw.gauge(GAUGE, 1000000, {7: 32000000})' "A after only 2 gauge_mean 2"
one "the scrapes before the start are not in the gauge" S after \
  "$S2"'raw.gauge(GAUGE, 30000000, {-1: 900000000, 13: 900000000, 3: 31000000})' "S after only 2 gauge_peak 31"
one "a rise before the first scrape is not counted, one in the scrape interval of the start is" A after \
  "$A2"'raw.counter(one(SHED), 4, {-1: 100, 0: 7}); raw.refuses(7)' "A after only 2 ravel_ingest_buffer_shed_total 7"
one "a refusal by any of the counters is the first" S after \
  "$S2"'raw.counter(one("ravel_ingest_pending_ack_shed_total"), 4, {3: 1}); raw.counter(one(SHED), 4, {7: 1}); raw.refuses(2)' \
  "S after only 2 first_refusal 3"
one "a wait at the head is no refusal" S after \
  "$S2"'raw.counter(one(HOLD, outcome="admitted"), 4, {3: 1})' "S after only 2 first_refusal -1"
one "a refusal after the last second has the next one" S after \
  "$S2"'raw.shift = 0; raw.cell["end_unix_ms"] += 500; raw.counter(one(SHED), 4, {13: 1}); raw.refuses(1)' \
  "S after only 2 first_refusal 13"
one "a proxy armed 50 ms from the start is taken" S after \
  "$S2"'raw.report["time_zero_unix_ms"] += 50' "S after only 2 first_refusal -1"
one "the load generator's exponent form is a number" A after \
  "$A2"'raw.writer["logbench_lines_dropped_total"] = ("1.44e+06", "1.440289e+06")' "A after only 2 client_dropped_lines 289"
one "an idle shard is the longest time of all" A after \
  "$A2"'raw.log = raw.log[:1]; raw.commits(400, shards=(0, 1, 3))' \
  "A after only 2 longest_time_a_shard_completed_no_upload 30"
one "the time up to the end counts too" A after \
  "$A2"'raw.log = raw.log[:1]; raw.commits(400, quiet=[(1, 27000, 99000)])' \
  "A after only 2 longest_time_a_shard_completed_no_upload 3.2"
one "an object whose PUT had landed before is one object" N4 after \
  "$N42"'raw.log = raw.log[:1]; raw.objects([(7500, 1200001)], message="data object already present (idempotent)")' \
  "N4 after 0.20 2 objects_over_1.2_MB 1"
one "an object of spans is none" N4 after \
  "$N42"'raw.objects([(7600, 2000000)], prefix="s/l0")' "N4 after 0.20 2 objects_over_1.2_MB 2"

echo "# refusals: the scrapes"
EVERY="A after only server 2 every figure"
refused "$EVERY" "second 7 has no scrape within 400 ms, the nearest is at -850 ms" "a missing second" A after \
  "$A2"'raw.scrapes.remove(7)'
refused "$EVERY" "second 7 has no scrape within 400 ms, the nearest is at +401 ms" "a scrape 401 ms off" A after \
  "$A2"'raw.shift = 0; raw.times[7] = 7401'
refused "$EVERY" "metrics.prom has no scrape at or before the start" "scrapes that begin after the start" A after \
  "$A2"'raw.scrapes = [k for k in raw.scrapes if k >= 0]'
refused "$EVERY" "metrics.prom has no scrape at or after the end" "scrapes that end before the end" A after \
  "$A2"'raw.shift = -150; raw.scrapes = [k for k in raw.scrapes if k <= 30]'
refused "$EVERY" "the nearest scrape at or after the end is 2150 ms from it" "a missing scrape after the end" A after \
  "$A2"'raw.cell["end_unix_ms"] += 160; raw.scrapes.remove(31); raw.times[32] = 32160'
refused "$EVERY" "metrics.prom has the scrape of 1798000007150 after that of 1798000007150" "two scrapes of one time" A after \
  "$A2"'raw.times[8] = 7000'
refused "$EVERY" 'metrics.prom has the marker' "a marker with no time" A after \
  "$A2"'raw.page = lambda k, lines: lines + (["# SCRAPE"] if k == 4 else [])'
refused "A after only server 2 gauge_mean" "the scrape of 1798000004150 has 2 samples of ravel_ingest_buffer_bytes{mode=\"all\"}" \
  "two samples of one series" A after "$A2"'raw.page = lambda k, lines: lines + ([GAUGE + " 5"] if k == 4 else [])'
for value in NaN +Inf -Inf; do
  refused "A after only server 2 gauge_mean" \
    "the scrape of 1798000004150 has ravel_ingest_buffer_bytes{mode=\"all\"} = $value, which is not a finite number" \
    "a gauge of $value" A after "$A2"'raw.gauge(GAUGE, 5, {4: "'$value'"})'
done
refused "A after only server 2 gauge_mean" "= 5x, which is not a finite number" "a gauge that is no number" A after \
  "$A2"'raw.gauge(GAUGE, 5, {4: "5x"})'
refused "$EVERY" "has a line that is not a sample: 'ravel_ingest_buffer_bytes{mode=\"all\"}'" "a sample with no value" A after \
  "$A2"'raw.page = lambda k, lines: lines + ([GAUGE] if k == 4 else [])'

echo "# refusals: the series"
DEFERRED_A="A after only server 2 ravel_ingest_flush_trigger_deferred_total"
refused "$DEFERRED_A" 'the counter ravel_ingest_flush_trigger_deferred_total{mode="all",signal="logs"} falls from 2 to 0 at the scrape of 1798000012150' \
  "a counter that falls, in a sum that rises" A after \
  "$A2"'raw.counter(logs(DEFERRED), 2, {12: -2}); raw.counter(one(DEFERRED, signal="metrics"), 2, {12: 50})'
refused "A after only server 2 ravel_ingest_buffer_shed_total" "falls from 9 to 4" "a counter that falls and rises again" A after \
  "$A2"'raw.counter(one(SHED), 4, {6: 5, 12: -5, 13: 30}); raw.refuses(1)'
refused "$DEFERRED_A" "has no ravel_ingest_flush_trigger_deferred_total" "an absent family" A after \
  "$A2"'raw.series = {name: v for name, v in raw.series.items() if not name.startswith(DEFERRED)}'
refused "$DEFERRED_A" "the scrape of 1798000012150 has no ravel_ingest_flush_trigger_deferred_total" \
  "a family that one scrape does not have" A after \
  "$A2"'raw.page = lambda k, lines: [l for l in lines if k != 12 or not l.startswith(DEFERRED)]'
refused "$DEFERRED_A" 'ravel_ingest_flush_trigger_deferred_total{mode="all",signal="spans"} is not in every scrape: the scrape of 1798000012150 does not have it' \
  "a label set that one scrape does not have" A after \
  "$A2"'raw.page = lambda k, lines: [l for l in lines if k != 12 or not l.startswith(one(DEFERRED, signal="spans"))]'
refused 'A after only server 2 ravel_ingest_head_hold_total{outcome="refused"}' 'has no ravel_ingest_head_hold_total{outcome="refused"}' \
  "an absent label set" A after "$A2"'del raw.series[one(HOLD, outcome="refused")]'
refused "S after only server 2 shard_queue_depth/3@1" 'has no ravel_ingest_shard_queue_depth{shard="3",signal="logs"}' "an absent shard" S after \
  "$S2"'del raw.series[logs("ravel_ingest_shard_queue_depth", shard=3)]'
refused "$EVERY" 'the counter ravel_ingest_buffered_items_total{mode="all",signal="logs"} falls from' "a restart that the log does not show" \
  A after "$A2"'raw.counter(logs("ravel_ingest_buffered_items_total"), 800000, {9: -800000}, each=1)'
refused "$EVERY" 'the process start time changed: server.log has "ravel-server listening" 9.250 s after the start' \
  "a changed process start time" A after \
  "$A2"'raw.log.append((9250, "INFO", "ravel_server: ravel-server listening http=0.0.0.0:8080 grpc=None"))'
refused "B after only server 2 charged_bytes_a_line" "no line was admitted in the cell" "no line to divide by" B after \
  'raw = at("B", "after", "only", 2); raw.counter(logs("ravel_ingest_buffered_items_total"), 800)'

echo "# refusals: the other files"
for file in cell.json metrics.prom server.log; do
  refused "$EVERY" "$file cannot be read: No such file or directory" "no $file" A after "$A2"'raw.gone = ["'$file'"]'
done
refused "A after only server 2 client_dropped_lines" "writer-after.prom cannot be read" "no writer-after.prom" A after \
  "$A2"'raw.gone = ["writer-after.prom"]'
refused "S after only server 2 every figure" "proxy-report.json cannot be read" "no proxy-report.json" S after \
  "$S2"'raw.gone = ["proxy-report.json"]'
made A after 'del servers[("A", "after", "only", "2")]'
check 1 "REFUSED $EVERY: there is no directory" "no directory of a server" \
  figures --raw "$RAW" --out "$OUT" --cells A --arms after
absent "  and no output file" "$OUT"
refused "$EVERY" "cell.json ends at 1798000000000, which is not after its start" "a cell of no length" A after \
  "$A2"'raw.cell["end_unix_ms"] = START'
refused "$EVERY" "cell.json has start_unix_ms = None" "no start" A after "$A2"'del raw.cell["start_unix_ms"]'
refused "$EVERY" "cell.json has system = None" "no system" A after "$A2"'raw.cell["system"] = None'
refused "S after only server 2 every figure" "51 ms apart and not within 50" "a proxy armed 51 ms from the start" S after \
  "$S2"'raw.report["time_zero_unix_ms"] -= 51'
refused "S after only server 2 every figure" "the proxy was never armed" "a proxy that was not armed" S after \
  "$S2"'raw.report["time_zero_unix_ms"] = None'
refused "S after only server 2 every figure" "ends 7999 ms after its start, before the fault's window closes at 8000 ms" \
  "a cell that ends in its fault" S after "$S2"'raw.cell["end_unix_ms"] = START + 7999'

echo "# refusals: the server's log"
LONGEST="A after only server 2 longest_time_a_shard_completed_no_upload"
refused "$LONGEST" 'server.log has no "flush committed" line of logs' "a log that is not at DEBUG" A after "$A2"'raw.log = raw.log[:1]'
refused "$LONGEST" "the server dropped 3 log lines in the cell (ravel_log_lines_dropped_total)" "dropped log lines" A after \
  "$A2"'raw.counter(one("ravel_log_lines_dropped_total"), 4, {9: 3})'
LARGE="N4 after 0.20 server 2 objects_over_1.2_MB"
refused "$LARGE" "the server dropped 3 log lines" "dropped log lines, for the objects" N4 after \
  "$N42"'raw.counter(one("ravel_log_lines_dropped_total"), 4, {9: 3})'
refused "$LARGE" "server.log has 3 to 3 data objects put between the first and the last scrape, and the ravel_ingest_data_puts_*_total counters rose by 4" \
  "a log with one object less than the counters" N4 after \
  "$N42"'raw.log = [line for line in raw.log if not any(size in line[2] for size in ("len=2850000}", "len=3000000}"))]'

echo "# refusals: the load generator"
ANSWERS="A after only server 2 client_answers_other_than_2xx"
refused "$ANSWERS" "their number has to be in writer-answers.json, which is missing" "a retry with no count of answers" A after \
  "$A2"'raw.writer["logbench_send_retries_total"] = (7, 8)'
refused "$ANSWERS" "their number has to be in writer-answers.json, which is missing" "a line given up with no count of answers" A after \
  "$A2"'raw.writer["logbench_send_line_errors_total"] = (7, 2007)'
refused "$ANSWERS" "the server refused 5 requests and the load generator shows no answer other than 2xx" \
  "a refusal that the load generator does not show" A after "$A2"'raw.counter(one(SHED), 4, {6: 5})'
refused "$ANSWERS" "writer-answers.json counts 5 and neither" "a count of answers with no retry" A after "$A2"'raw.answers = 5'
refused "A after only server 2 client_dropped_lines" 'the counter logbench_lines_dropped_total{system="ravel-1"} falls from 40 in writer-before.prom to 39' \
  "a load generator's counter that falls" A after "$A2"'raw.writer["logbench_lines_dropped_total"] = (40, 39)'
# 1440289 lines, cut to 1440.
refused "A after only server 2 client_dropped_lines" "writer-after.prom does not end with a line end, so its last line is cut" \
  "a writer-after.prom that is cut in the middle of a number" A after \
  "$A2"'raw.writer["logbench_lines_dropped_total"] = (40, 1440289); raw.edited["writer-after.prom"] = lambda text: text[:text.index("1440289") + 4]'
refused "A after only server 2 client_dropped_lines" "writer-before.prom does not end with a line end, so its last line is cut" \
  "and a writer-before.prom" A after \
  "$A2"'raw.writer["logbench_lines_dropped_total"] = (1440, 1440289); raw.edited["writer-before.prom"] = lambda text: text[:text.index("1440") + 2]'
refused "A after only server 2 client_dropped_lines" 'writer-before.prom has no logbench_lines_dropped_total' "an absent family of it" \
  A after "$A2"'del raw.writer["logbench_lines_dropped_total"]'

echo "# the band file and usage"
made A after
# A band file with one more figure of cell A, as a new entry would be.
more() {
  { cat "$BANDS"; printf '\n[[figure]]\ncell = "A"\narm = ["after"]\nstep = ["only"]\nunit = "x"\nreport = true\nsource = "x"\n%s\n' "$1"; } > "$TMP/more.toml"
}
more 'figure = "ravel_ingest_flushes_manual_total"'
check 1 "REFUSED A after only server 3 ravel_ingest_flushes_manual_total: there is no rule for this figure" \
  "a figure with no rule" python3 "$FIGURES" --bands "$TMP/more.toml" --raw "$RAW" --out "$OUT" --cells A --arms after
absent "  and no output file" "$OUT"
more $'figure = "gauge_peak"\nseconds = [1, 2]'
check 1 "REFUSED A after only server 1 gauge_peak: there is no rule for this figure" \
  "a known figure by second that has no such rule" python3 "$FIGURES" --bands "$TMP/more.toml" --raw "$RAW" --out "$OUT" --cells A --arms after
more $'figure = "gauge"\nseconds = [29, 31]'
check 1 "REFUSED A after only server 1 gauge@31: the cell has no second 31, it ends 30000 ms after its start" \
  "a second after the cell" python3 "$FIGURES" --bands "$TMP/more.toml" --raw "$RAW" --out "$OUT" --cells A --arms after
absent "  and no output file" "$OUT"
for cell in N2 M; do
  check 64 "cell '$cell' is not supported, only A, B, S, O, N1, N4 are" "cell $cell" \
    figures --raw "$RAW" --out "$OUT" --cells A,$cell --arms after
done
echo "an earlier file" > "$OUT"
check 64 "$OUT exists and is not written over" "an output file that exists" figures --raw "$RAW" --out "$OUT" --cells A --arms after
if [ "$(cat "$OUT")" = "an earlier file" ]; then ok "  and it is left as it was"; else bad "  and it is left as it was"; fi
check 64 "required: --cells" "no --cells" figures --raw "$RAW" --out "$TMP/new" --arms after
check 64 "required: --arms" "no --arms" figures --raw "$RAW" --out "$TMP/new" --cells A
check 64 "cell A has the arms today, after, and --arms has none of them" "an arm that the cell does not have" \
  figures --raw "$RAW" --out "$TMP/new" --cells A --arms piece_at_8
check 64 "'later' is not in the band file" "an unknown arm" figures --raw "$RAW" --out "$TMP/new" --cells A --arms later
check 64 "$TMP/none is not a directory" "no raw directory" figures --raw "$TMP/none" --out "$TMP/new" --cells A --arms after
check 64 "needs Python 3.11 or later (tomllib); this is 3.10" "an older Python" \
  python3 -c 'import runpy, sys; sys.version_info = (3, 10, 0); runpy.run_path(sys.argv[1], run_name="__main__")' "$FIGURES"
absent "no usage error leaves an output file" "$TMP/new"

echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
