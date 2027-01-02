#!/usr/bin/env python3
"""Records one server of one step of the store fault drill (issue #6032,
ADR-5567 task 9d).

Needs Python 3.11 or later, for tomllib; an older one is refused. Standard
library only. store-fault-drill-run.py starts it in the container beside the
server, and the directory it writes is the input of store-fault-drill-figures.py,
whose head has the layout.

Usage:
  store-fault-drill-record.py --out DIR --bands FILE --rules FILE
      --writer URL --system NAME --server-log-dir DIR --proxy-log FILE
      --expect-refund request|piece --expect-logs-permits N
      --server-image IMAGE --drill-image IMAGE [--length-s N]
      [--server URL] [--admin URL] [--warmup-s N] [--quiet-mb LOW:HIGH]
      [--drain-s N] [--ready-timeout-s N]

--rules is the rule file the proxy was started with. With a rule in it the cell
is as long as the last window's end and --drain-s, and --length-s is refused.
With `[]` the cell has no fault, and --length-s is its length.

What it does, in order:

  1. It waits until the server's /readyz answers 200 and its /metrics shows a
     log line taken in, at most --ready-timeout-s.
  2. It reads the startup lines from the server's log, and scrapes /metrics
     each second for --warmup-s. The time in a scrape's marker is that of its
     request. The times of the requests are set from the first one and not from
     the one before, so they do not drift. A request that would start more than
     400 ms late is left out, and so is a scrape that fails: nothing is written
     in its place, and the converter refuses a gap inside the cell.
  3. It checks that the cell may start: the mean of ravel_ingest_buffer_bytes
     over the last 30 scrapes is inside --quiet-mb, no counter of the band
     file's [refuses] list has risen since the first scrape, and the startup
     line "ingest flush permits and head hold (ADR-3718) resolved" has the rule
     of --expect-refund and the permits of --expect-logs-permits for logs. It
     reads writer-before.prom, which has to have logbench_answers_total with the
     labels `system`, this one, and `code`: without that count the converter
     refuses a cell in which the server refused. If one of these does not hold it
     exits 3 and the proxy is not armed.
  4. It arms the proxy. Time zero is the
     time_zero_unix_ms of the proxy's answer, and the scrapes of the cell are
     asked for at whole seconds from it. In a cell with no fault time zero is
     the time of this step and nothing is armed.
  5. It scrapes to the cell's end, then reads writer-after.prom. The rise of
     logbench_answers_total over each code that is not 2xx goes into
     writer-answers.json.
  6. In a cell with a fault it waits until the proxy's log has a line for each
     held request of GET /report, at most 60 s, and stores both as
     proxy-report.json and faults.jsonl. When lines are still missing it says so
     and stores what there is: the checker calls such a server void.
  7. It writes server.log from the container's log files, cell.json, and last
     stamp.json: the startup lines, the arguments, and the size of each file.

The server's log files are those of the container runtime (CRI): N.log, and
N.log.DATE-TIME or N.log.DATE-TIME.gz for a rotated one. They are joined in
order, the runtime's prefix is taken off and its partial lines are joined. A
last line that is not whole is left out.

It reaches the server, the proxy and the load generator over HTTP alone, and
never stops or signals one of them.

Exit codes: 0 the cell was recorded; 1 it could not be; 3 the cell may not start
and the proxy was not armed; 64 bad usage or an --out that exists. After 1 and 3
the directory has what was read up to then, server.log too when it can be read.
"""

import sys

if sys.version_info < (3, 11):
    sys.stderr.write("store-fault-drill-record.py needs Python 3.11 or later (tomllib); this is %d.%d\n"
                     % tuple(sys.version_info[:2]))
    sys.exit(64)

import argparse
import contextlib
import gzip
import http.client
import json
import os
import re
import shutil
import time
import tomllib
import urllib.error
import urllib.request
from decimal import Decimal, InvalidOperation

LATE_MS = 400  # the converter takes a scrape for second k up to this far from it
QUIET_SCRAPES = 30
PROXY_LOG_WAIT_MS = 60_000
LOG_SETTLE_MS = 2_000  # for the runtime to write the server's last lines
HTTP_TIMEOUT_S = 5
MB = 1_000_000

GAUGE = "ravel_ingest_buffer_bytes"
LINES = "ravel_ingest_buffered_items_total"
ANSWERS = "logbench_answers_total"
RESOLVED = "ingest flush permits and head hold (ADR-3718) resolved"
# The startup lines that stamp.json keeps.
STARTUP = (RESOLVED, "performance default resolved", "logs fetch policy resolved", "host profile detected",
           "CPU gate permits resolved", "ravel-server listening")

SAMPLE = re.compile(r"([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?[ \t]+(\S+)\s*")
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')
NAMED = re.compile(r"([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?")
FIELD = re.compile(r'(\w+)=("[^"]*"|\S+)')
ANSI = re.compile(r"\x1b\[[0-9;]*m")
LOG_FILE = re.compile(r"([0-9]+)\.log(?:\.([0-9]{8}-[0-9]{6})(\.gz)?)?")
CRI = re.compile(rb"\S+ (stdout|stderr) ([FP])(?::\S*)?(?: (.*))?", re.DOTALL)


class Failed(Exception):
    """The cell could not be recorded."""


class NotArmed(Exception):
    """The cell may not start."""


class Clock:
    """All time and all waiting go through here."""

    def now_ms(self):
        return time.time_ns() // 1_000_000

    def sleep_ms(self, ms):
        time.sleep(ms / 1000)


def say(text):
    print(text, flush=True)


def usage(message):
    sys.stderr.write("store-fault-drill-record.py: %s\n" % message)
    sys.exit(64)


# --- Reading over HTTP -------------------------------------------------------

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def ask(url, method="GET"):
    """The body of a 200 answer."""
    request = urllib.request.Request(url, method=method, data=b"" if method == "POST" else None)
    try:
        with OPENER.open(request, timeout=HTTP_TIMEOUT_S) as answer:
            body = answer.read()
            if answer.status != 200:
                raise Failed("%s %s answered %d" % (method, url, answer.status))
            return body.decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        raise Failed("%s %s answered %d" % (method, url, e.code)) from None
    except (OSError, http.client.HTTPException) as e:
        raise Failed("%s %s: %s" % (method, url, e or type(e).__name__)) from None


def ask_page(url):
    """A page of metrics, which ends with a line end when it is whole."""
    page = ask(url)
    if not page.endswith("\n"):
        raise Failed("GET %s: the page does not end with a line end, so it is cut" % url)
    return page


def ask_json(url, method="GET"):
    try:
        value = json.loads(ask(url, method))
    except ValueError as e:
        raise Failed("%s %s: not JSON: %s" % (method, url, e)) from None
    if not isinstance(value, dict):
        raise Failed("%s %s: not a JSON object" % (method, url))
    return value


def series(page, family):
    """[(labels, value)] of a family's samples."""
    found = []
    for line in page.splitlines():
        if line.startswith(family) and (match := SAMPLE.fullmatch(line)) and match[1] == family:
            try:
                value = Decimal(match[3])
            except InvalidOperation:
                value = Decimal("NaN")
            if not value.is_finite():
                raise Failed("%s = %s is not a finite number" % (family, match[3]))
            found.append((dict(LABEL.findall(match[2] or "")), value))
    return found


def total(page, family, fixed):
    """The sum of the samples that have the fixed labels, or None without one."""
    values = [value for labels, value in series(page, family) if fixed.items() <= labels.items()]
    return sum(values) if values else None


# --- The server's log --------------------------------------------------------


def log_files(directory):
    """The container's log files, the oldest first."""
    found = {}
    for name in os.listdir(directory):
        if match := LOG_FILE.fullmatch(name):
            # The file that is written to has no stamp and comes after the rotated ones.
            order = (int(match[1]), match[2] or "~")
            # While the kubelet compresses a file both forms can be there.
            if order not in found or not match[3]:
                found[order] = os.path.join(directory, name)
    return [path for _, path in sorted(found.items())]


def read_server_log(directory):
    for attempt in range(3):
        try:
            return join_log(log_files(directory))
        except FileNotFoundError as e:
            # A file was rotated between the listing and its reading.
            missing = e
        except (OSError, EOFError) as e:
            raise Failed("the server's log cannot be read: %s" % e) from None
    raise Failed("the server's log cannot be read: %s" % missing)


def join_log(paths):
    if not paths:
        raise Failed("the server's log directory has no N.log file")
    lines, partial = [], {}
    for path in paths:
        with (gzip.open if path.endswith(".gz") else open)(path, "rb") as f:
            whole = f.read().split(b"\n")[:-1]
        for line in whole:
            match = CRI.fullmatch(line)
            if not match:
                raise Failed("%s has a line that is not the container runtime's: %r"
                             % (os.path.basename(path), line[:120]))
            stream, tag, text = match[1], match[2], match[3] or b""
            text = partial.pop(stream, b"") + text
            if tag == b"P":
                partial[stream] = text
            else:
                lines.append(text + b"\n")
    return b"".join(lines)


def startup_lines(log):
    text = ANSI.sub("", log.decode("utf-8", errors="replace"))
    return [line for line in text.splitlines() if any(message in line for message in STARTUP)]


def check_startup(lines, refund, permits):
    """Why the server does not run the arm, or None."""
    resolved = [line for line in lines if RESOLVED in line]
    if not resolved:
        return "the server's log has no startup line \"%s\"" % RESOLVED
    fields = {name: value.strip('"') for name, value in FIELD.findall(resolved[-1])}
    wrong = ["%s is %s and not %s" % (name, fields.get(name, "absent"), want)
             for name, want in (("logs_refund_rule", refund), ("logs_permits", str(permits)))
             if fields.get(name) != want]
    return "the startup line says that %s" % " and ".join(wrong) if wrong else None


# --- The scrapes -------------------------------------------------------------


class Scraper:
    def __init__(self, clock, url, path, refuses):
        self.clock = clock
        self.url = url
        self.refuses = refuses
        self.file = open(path, "x", encoding="utf-8", newline="")
        self.next = clock.now_ms()
        self.asked_for = None  # the time the last scrape was set for
        self.pages = []  # (gauge, {counter: value}) of each scrape of the warm-up

    def scrape(self, keep=False):
        """Waits for the next scrape's time and takes it. A failed one leaves
        nothing in the file."""
        while self.clock.now_ms() > self.next + LATE_MS:
            say("no scrape at %d: the one before took too long" % self.next)
            self.next += 1000
        while (ahead := self.next - self.clock.now_ms()) > 0:
            self.clock.sleep_ms(ahead)
        self.asked_for, self.next = self.next, self.next + 1000
        at = self.clock.now_ms()
        try:
            page = ask_page(self.url)
        except Failed as e:
            say("no scrape at %d: %s" % (at, e))
            return
        self.file.write("# SCRAPE %d\n%s" % (at, page))
        self.file.flush()
        if keep:
            self.pages.append((total(page, GAUGE, {}), {name: total(page, *named(name)) for name in self.refuses}))

    def check_quiet(self, low, high):
        """Why the buffer and the refusals do not allow a start."""
        reasons = []
        gauges = [gauge for gauge, _ in self.pages[-QUIET_SCRAPES:]]
        if len(gauges) < QUIET_SCRAPES or None in gauges:
            reasons.append("%d of the last %d scrapes have %s" % (
                len([g for g in gauges if g is not None]), QUIET_SCRAPES, GAUGE))
        else:
            mean = sum(gauges) / len(gauges) / MB
            if not low <= mean <= high:
                reasons.append("the mean of %s over the last %d scrapes is %.1f MB and not inside %s to %s"
                               % (GAUGE, QUIET_SCRAPES, mean, low, high))
        for name in self.refuses:
            values = [counters[name] for _, counters in self.pages]
            if not values or None in values:
                reasons.append("a scrape of the warm-up has no %s" % name)
            elif max(values) > values[0]:
                reasons.append("%s rose by %s in the warm-up" % (name, max(values) - values[0]))
        return reasons


def named(name):
    """(family, labels) of a counter's name in the band file."""
    match = NAMED.fullmatch(name)
    if not match:
        usage("--bands: %r in [refuses] is not the name of a counter" % name)
    return match[1], dict(LABEL.findall(match[2] or ""))


# --- One cell ----------------------------------------------------------------


class Recorder:
    def __init__(self, args, rules, refuses, clock):
        self.args = args
        self.rules = rules
        self.refuses = refuses
        self.clock = clock

    def path(self, name):
        return os.path.join(self.args.out, name)

    def save(self, name, text):
        with open(self.path(name), "x", encoding="utf-8", newline="") as f:
            f.write(text)

    def run(self):
        args, clock = self.args, self.clock
        self.wait_for_load()
        startup = startup_lines(read_server_log(args.server_log_dir))
        scraper = Scraper(clock, args.server + "/metrics", self.path("metrics.prom"), self.refuses)
        end = scraper.next + 1000 * args.warmup_s
        say("warm-up of %d s" % args.warmup_s)
        while scraper.next < end:
            scraper.scrape(keep=True)
        reasons = scraper.check_quiet(*args.quiet_mb)
        wrong = check_startup(startup, args.expect_refund, args.expect_logs_permits)
        if wrong:
            reasons.append(wrong)
        before = ask_page(args.writer)
        self.save("writer-before.prom", before)
        if not self.answers_by_code(before):
            reasons.append("the load generator's metrics have no %s with system=\"%s\" and a code" % (ANSWERS, args.system))
        if reasons:
            raise NotArmed("; ".join(reasons))

        zero = self.arm() if self.rules else clock.now_ms()
        length = 1000 * args.length_s if not self.rules else (
            max(rule["window"]["end_ms"] for rule in self.rules) + 1000 * args.drain_s)
        say("time zero is %d, the cell is %d ms long" % (zero, length))
        scraper.next = zero
        while scraper.asked_for < zero + length:
            scraper.scrape()
            if (scraper.next - zero) % 60_000 == 0:
                say("%d s of the cell are recorded" % ((scraper.next - zero) // 1000))
        after = ask_page(args.writer)
        self.save("writer-after.prom", after)
        self.count_answers(before, after)
        if self.rules:
            self.store_proxy_files()

        clock.sleep_ms(LOG_SETTLE_MS)
        self.save_server_log()
        self.save("cell.json", json.dumps(
            {"start_unix_ms": zero, "end_unix_ms": zero + length, "system": args.system}) + "\n")
        sizes = {name: os.path.getsize(self.path(name)) for name in sorted(os.listdir(args.out))}
        self.save("stamp.json", json.dumps(
            {"startup_lines": startup, "arguments": vars(args), "files": sizes}, indent=1) + "\n")
        say("recorded %s" % args.out)

    def wait_for_load(self):
        until = self.clock.now_ms() + 1000 * self.args.ready_timeout_s
        ready = False
        while True:
            try:
                if not ready:
                    ask(self.args.server + "/readyz")
                    ready = True
                if total(ask_page(self.args.server + "/metrics"), LINES, {"signal": "logs"}):
                    return
                last = "%s of logs is not above 0" % LINES
            except Failed as e:
                last = str(e)
            if self.clock.now_ms() >= until:
                raise Failed("%s after %d s: %s" % ("no load came" if ready else "the server is not ready",
                                                    self.args.ready_timeout_s, last))
            self.clock.sleep_ms(1000)

    def arm(self):
        answer = ask_json(self.args.admin + "/arm", "POST")
        zero = answer.get("time_zero_unix_ms")
        if type(zero) is not int:
            raise Failed("the proxy answered the arming with %s and no time_zero_unix_ms" % json.dumps(answer))
        return zero

    def answers_by_code(self, page):
        counts = {}
        for labels, value in series(page, ANSWERS):
            if labels.get("system") == self.args.system and "code" in labels:
                counts[labels["code"]] = counts.get(labels["code"], 0) + value
        return counts

    def count_answers(self, before, after):
        old, new = self.answers_by_code(before), self.answers_by_code(after)
        rises = {code: value - old.get(code, 0) for code, value in new.items()}
        for code in old.keys() | new.keys():
            if code not in new or rises[code] < 0:
                raise Failed("%s of code %s fell in the cell" % (ANSWERS, code))
        bad = sum(rise for code, rise in rises.items() if not re.fullmatch(r"2[0-9][0-9]", code))
        self.save("writer-answers.json", json.dumps({"other_than_2xx": int(bad)}) + "\n")

    def store_proxy_files(self):
        until = self.clock.now_ms() + PROXY_LOG_WAIT_MS
        while True:
            report = ask_json(self.args.admin + "/report")
            try:
                held = sum(one["held_count"] for one in report["classes"])
            except (KeyError, TypeError):
                raise Failed("the proxy's report has no held_count for each class") from None
            try:
                with open(self.args.proxy_log, "rb") as f:
                    lines = f.read().count(b"\n")
            except OSError as e:
                raise Failed("the proxy's log cannot be read: %s" % e) from None
            if lines >= held:
                break
            if self.clock.now_ms() >= until:
                say("WARNING the proxy held %d requests and its log has %d lines after %d s"
                    % (held, lines, PROXY_LOG_WAIT_MS // 1000))
                break
            self.clock.sleep_ms(1000)
        self.save("proxy-report.json", json.dumps(report) + "\n")
        shutil.copyfile(self.args.proxy_log, self.path("faults.jsonl"))

    def save_server_log(self):
        log = read_server_log(self.args.server_log_dir)
        with open(self.path("server.log"), "xb") as f:
            f.write(log)


# --- Command line ------------------------------------------------------------


class Parser(argparse.ArgumentParser):
    def error(self, message):
        usage(message)


def whole(text):
    if not re.fullmatch(r"[0-9]{1,6}", text):
        raise argparse.ArgumentTypeError("%r is not a whole number" % text)
    return int(text)


def band(text):
    match = re.fullmatch(r"([0-9]+):([0-9]+)", text)
    if not match or int(match[1]) >= int(match[2]):
        raise argparse.ArgumentTypeError("%r is not LOW:HIGH" % text)
    return int(match[1]), int(match[2])


def read_inputs(args):
    """(rules, the [refuses] counters)"""
    try:
        with open(args.bands, "rb") as f:
            refuses = tomllib.load(f)["refuses"]["any_above_zero"]
        with open(args.rules, encoding="utf-8") as f:
            rules = json.load(f)
        for rule in rules:
            int(rule["window"]["end_ms"])
    except (OSError, ValueError, KeyError, TypeError) as e:
        usage("--bands or --rules: %s: %s" % (type(e).__name__, e))
    for name in refuses:
        named(name)
    if rules and args.length_s is not None:
        usage("--length-s is for a cell with no fault, and --rules has %d" % len(rules))
    if not rules and not args.length_s:
        usage("a cell with no fault needs --length-s")
    if args.warmup_s < QUIET_SCRAPES:
        usage("--warmup-s is under the %d scrapes that the quiet check reads" % QUIET_SCRAPES)
    return rules, refuses


def main(argv=None, clock=None):
    parser = Parser(description="Record one server of one step of the store fault drill.", allow_abbrev=False)
    parser.add_argument("--out", required=True, metavar="DIR")
    parser.add_argument("--bands", required=True, metavar="FILE")
    parser.add_argument("--rules", required=True, metavar="FILE")
    parser.add_argument("--writer", required=True, metavar="URL")
    parser.add_argument("--system", required=True, metavar="NAME")
    parser.add_argument("--server-log-dir", required=True, metavar="DIR")
    parser.add_argument("--proxy-log", required=True, metavar="FILE")
    parser.add_argument("--expect-refund", required=True, choices=("request", "piece"))
    parser.add_argument("--expect-logs-permits", required=True, type=whole, metavar="N")
    parser.add_argument("--server-image", required=True, metavar="IMAGE")
    parser.add_argument("--drill-image", required=True, metavar="IMAGE")
    parser.add_argument("--length-s", type=whole, metavar="N")
    parser.add_argument("--server", default="http://127.0.0.1:4318", metavar="URL")
    parser.add_argument("--admin", default="http://127.0.0.1:9001", metavar="URL")
    parser.add_argument("--warmup-s", type=whole, default=120, metavar="N")
    parser.add_argument("--quiet-mb", type=band, default=(20, 60), metavar="LOW:HIGH")
    parser.add_argument("--drain-s", type=whole, default=60, metavar="N")
    parser.add_argument("--ready-timeout-s", type=whole, default=600, metavar="N")
    args = parser.parse_args(argv)
    rules, refuses = read_inputs(args)
    try:
        os.mkdir(args.out)
    except OSError as e:
        usage("--out: %s" % e)
    recorder = Recorder(args, rules, refuses, clock or Clock())
    try:
        recorder.run()
        return 0
    except NotArmed as e:
        say("NOT ARMED %s" % e)
        code = 3
    except Failed as e:
        say("FAILED %s" % e)
        code = 1
    with contextlib.suppress(Failed, OSError):
        recorder.save_server_log()
    return code


if __name__ == "__main__":
    sys.exit(main())
