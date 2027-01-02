#!/usr/bin/env python3
"""Turns the raw record of a store fault drill into figures.tsv (issue #6029,
ADR-5567 task 9d).

Needs Python 3.11 or later, for tomllib; an older one is refused. Standard
library only.

Usage:
  store-fault-drill-figures.py --bands FILE --raw DIR --out FILE
      --cells A,N1,... --arms today,after,piece_at_8

The band file, scripts/drill/store-fault-drill.bands.toml, says which figures
each cell, arm and step needs. The output is the figures.tsv that
check-store-fault-drill.py reads: one line for each figure and server, the
common and the reported ones too. The figures marked `computed` are left out,
because the checker works them out. A figure with no rule here is refused.
--cells and --arms have no default. Cells A and B are supported.
"""

import sys

if sys.version_info < (3, 11):
    sys.stderr.write("store-fault-drill-figures.py needs Python 3.11 or later (tomllib); this is %d.%d\n"
                     % tuple(sys.version_info[:2]))
    sys.exit(64)

import argparse
import bisect
import calendar
import contextlib
import importlib.util
import json
import os
import re
import time
import tomllib
from decimal import Decimal

SUPPORTED = ("A", "B")
NEAREST_MS = 400  # how far the scrape of second k may be from it
ZERO_SLACK_MS = 50  # how far the cell's start may be from the proxy's time zero
MB = 1_000_000

LOGS = {"signal": "logs"}
# The counters whose rise is a figure under their own name: family, fixed labels.
COUNTERS = {
    "ravel_ingest_buffer_shed_total": ("ravel_ingest_buffer_shed_total", {}),
    "ravel_ingest_concurrency_shed_total": ("ravel_ingest_concurrency_shed_total", {}),
    "ravel_ingest_deferral_cap_refused_total": ("ravel_ingest_deferral_cap_refused_total", {}),
    "ravel_ingest_pending_ack_shed_total": ("ravel_ingest_pending_ack_shed_total", {}),
    'ravel_ingest_head_hold_total{outcome="admitted"}': ("ravel_ingest_head_hold_total", {"outcome": "admitted"}),
    'ravel_ingest_head_hold_total{outcome="refused"}': ("ravel_ingest_head_hold_total", {"outcome": "refused"}),
    "ravel_ingest_acknowledged_rows_lost_total": ("ravel_ingest_acknowledged_rows_lost_total", {}),
    "ravel_ingest_flush_trigger_deferred_total": ("ravel_ingest_flush_trigger_deferred_total", {}),
}
GAUGE = "ravel_ingest_buffer_bytes"
LINES = "ravel_ingest_buffered_items_total"
CHARGED = "ravel_ingest_buffered_bytes_total"
SHARD_MESSAGES = "ravel_ingest_shard_messages_enqueued_total"
LOG_LINES_DROPPED = "ravel_log_lines_dropped_total"
SERVER_FAMILIES = {family for family, _ in COUNTERS.values()} | {
    GAUGE, LINES, CHARGED, SHARD_MESSAGES, LOG_LINES_DROPPED}

DROPPED = "logbench_lines_dropped_total"
RETRIES = "logbench_send_retries_total"
GIVEN_UP = "logbench_send_line_errors_total"

SAMPLE = re.compile(r"([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?[ \t]+(\S+)")
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"(?:,|$)')
VALUE = re.compile(r"[+-]?([0-9]+(\.[0-9]*)?([eE][+-]?[0-9]+)?|nan|inf|infinity)", re.IGNORECASE)
ANSI = re.compile(r"\x1b\[[0-9;]*m")
STAMP = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})\.([0-9]{6})Z ")
COMMITTED = "ravel_ingest::flush_log: flush committed "
LISTENING = "ravel_server: ravel-server listening "


class Refused(Exception):
    pass


def usage(message):
    sys.stderr.write("store-fault-drill-figures.py: %s\n" % message)
    sys.exit(64)


def load_checker():
    """The checker's own reading of the band file and of a figure's names."""
    sys.dont_write_bytecode = True
    path = os.path.join(os.path.dirname(os.path.realpath(__file__)), "check-store-fault-drill.py")
    spec = importlib.util.spec_from_file_location("check_store_fault_drill", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CHECKER = load_checker()


def text_of(number):
    """A plain decimal with at most 6 places."""
    text = format(Decimal(number).quantize(Decimal("0.000001")), "f")
    return text.rstrip("0").rstrip(".")


# --- The raw files -----------------------------------------------------------


def read_text(path):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read()
    except OSError as e:
        raise Refused("%s cannot be read: %s" % (os.path.basename(path), e.strerror)) from None


def read_json(path):
    try:
        value = json.loads(read_text(path))
    except ValueError as e:
        raise Refused("%s is not JSON: %s" % (os.path.basename(path), e)) from None
    if not isinstance(value, dict):
        raise Refused("%s is not a JSON object" % os.path.basename(path))
    return value


def whole(holder, name, where):
    value = holder.get(name)
    if type(value) is not int or value < 0:
        raise Refused("%s has %s = %r and not a whole number" % (where, name, value))
    return value


class Page:
    """The wanted families of one exposition page: {family: {labels: [value, ...]}}."""

    def __init__(self, name, at_ms=None):
        self.name = name
        self.at_ms = at_ms
        self.families = {}

    def take(self, line):
        match = SAMPLE.fullmatch(line.rstrip())
        labels = match and (match[2] or "")
        pairs = LABEL.findall(labels) if match else []
        if not match or LABEL.sub("", labels):
            raise Refused("%s has a line that is not a sample: %r" % (self.name, line))
        series = self.families.setdefault(match[1], {})
        series.setdefault(frozenset(pairs), []).append(match[3])

    def values(self, family, fixed):
        """{labels: value} of each series of the family that has the fixed labels."""
        named = family + label_text(fixed.items())
        found = {}
        for labels, values in self.families.get(family, {}).items():
            if not fixed.items() <= dict(labels).items():
                continue
            if len(values) > 1:
                raise Refused("%s has %d samples of %s%s" % (self.name, len(values), family, label_text(labels)))
            if not VALUE.fullmatch(values[0]) or not Decimal(values[0]).is_finite():
                raise Refused("%s has %s%s = %s, which is not a finite number"
                              % (self.name, family, label_text(labels), values[0]))
            found[labels] = Decimal(values[0])
        if not found:
            raise Refused("%s has no %s" % (self.name, named))
        return found


def label_text(labels):
    return "{%s}" % ",".join('%s="%s"' % pair for pair in sorted(labels)) if labels else ""


def read_page(path, families):
    """A file with one page, the load generator's."""
    page = Page(os.path.basename(path))
    for line in read_text(path).splitlines():
        if re.split(r"[{ \t]", line, maxsplit=1)[0] in families:
            page.take(line)
    return page


def read_scrapes(path, families):
    pages = []
    text = read_text(path)
    if not text.endswith("\n"):
        raise Refused("metrics.prom does not end with a line end, so its last scrape is cut")
    for line in text.split("\n"):
        if line.startswith("# SCRAPE"):
            stamp = re.fullmatch(r"# SCRAPE ([0-9]+)", line.rstrip())
            if not stamp:
                raise Refused("metrics.prom has the marker %r and not \"# SCRAPE <unix_ms>\"" % line)
            at = int(stamp[1])
            if pages and at <= pages[-1].at_ms:
                raise Refused("metrics.prom has the scrape of %d after that of %d" % (at, pages[-1].at_ms))
            pages.append(Page("the scrape of %d" % at, at))
        elif re.split(r"[{ \t]", line, maxsplit=1)[0] in families:
            if not pages:
                raise Refused("metrics.prom has a sample before its first \"# SCRAPE\" line")
            pages[-1].take(line)
    return pages


def micros(stamp):
    """Microseconds since 1970 of a log line's time."""
    return calendar.timegm(time.strptime(stamp[1], "%Y-%m-%dT%H:%M:%S")) * 1_000_000 + int(stamp[2])


class ServerLog:
    """What the figures need of server.log. Times are in microseconds."""

    def __init__(self, path):
        self.listening = []
        self.committed = []  # (time, shard) of each logs flush whose commit record was published
        for number, line in enumerate(read_text(path).split("\n"), 1):
            line = ANSI.sub("", line)
            if LISTENING in line:
                self.listening.append(self.time(number, line))
            elif COMMITTED in line:
                fields = line.split(COMMITTED, 1)[1].split()
                shard = [field[6:] for field in fields if re.fullmatch(r"shard=[0-9]+", field)]
                if len(shard) != 1:
                    raise Refused("server.log:%d is a flush committed line with no shard" % number)
                if "signal=Logs" in fields:
                    self.committed.append((self.time(number, line), int(shard[0])))

    @staticmethod
    def time(number, line):
        stamp = STAMP.match(line)
        if not stamp:
            raise Refused("server.log:%d does not start with a time" % number)
        return micros(stamp)


# --- One server of one step --------------------------------------------------


class Server:
    def __init__(self, bands, place, directory):
        self.refuses = bands.refuses
        self.directory = directory
        self.cache = {}
        if not os.path.isdir(directory):
            raise Refused("there is no directory %s" % directory)
        cell = read_json(self.path("cell.json"))
        self.start = whole(cell, "start_unix_ms", "cell.json")
        self.end = whole(cell, "end_unix_ms", "cell.json")
        self.system = cell.get("system")
        if self.end <= self.start:
            raise Refused("cell.json ends at %d, which is not after its start at %d" % (self.end, self.start))
        if not isinstance(self.system, str) or not self.system:
            raise Refused("cell.json has system = %r and not a name" % (self.system,))
        if bands.rules[place]:
            self.check_fault(bands.rules[place])
        self.find_seconds(read_scrapes(self.path("metrics.prom"), SERVER_FAMILIES))
        self.log = ServerLog(self.path("server.log"))
        self.check_restart()

    def path(self, name):
        return os.path.join(self.directory, name)

    def check_fault(self, rules):
        zero = read_json(self.path("proxy-report.json")).get("time_zero_unix_ms")
        if type(zero) is not int:
            raise Refused("proxy-report.json has time_zero_unix_ms = %r: the proxy was never armed" % (zero,))
        if abs(zero - self.start) > ZERO_SLACK_MS:
            raise Refused("cell.json starts at %d and the proxy's time zero is %d, %d ms apart and not within %d"
                          % (self.start, zero, abs(zero - self.start), ZERO_SLACK_MS))
        closes = max(rule["window"]["end_ms"] for rule in rules)
        if self.end - self.start < closes:
            raise Refused("cell.json ends %d ms after its start, before the fault's window closes at %d ms"
                          % (self.end - self.start, closes))

    def find_seconds(self, pages):
        """Keeps the scrapes from the last one at or before the start to the
        first one at or after the end, and finds the one of each second."""
        times = [page.at_ms for page in pages]
        first = bisect.bisect_right(times, self.start) - 1
        last = bisect.bisect_left(times, self.end)
        if first < 0:
            raise Refused("metrics.prom has no scrape at or before the start")
        if last == len(times):
            raise Refused("metrics.prom has no scrape at or after the end")
        for text, off in (("before the start", self.start - times[first]), ("after the end", times[last] - self.end)):
            if off > 1000 + NEAREST_MS:
                raise Refused("the nearest scrape at or %s is %d ms from it, so scrapes are missing there" % (text, off))
        self.pages, times = pages[first:last + 1], times[first:last + 1]
        self.seconds = []
        for second in range((self.end - self.start) // 1000 + 1):
            want = self.start + 1000 * second
            at = min(range(len(times)), key=lambda i: abs(times[i] - want))
            if abs(times[at] - want) > NEAREST_MS:
                raise Refused("second %d has no scrape within %d ms, the nearest is at %+d ms"
                              % (second, NEAREST_MS, times[at] - want))
            self.seconds.append(at)
        # From the scrape of second 0 to the last one inside the cell.
        inside = [i for i, t in enumerate(times) if self.start <= t <= self.end]
        self.inside = range(min(inside + [self.seconds[0]]), max(inside + [self.seconds[-1]]) + 1)

    def check_restart(self):
        opened, closed = self.pages[0].at_ms * 1000, self.pages[-1].at_ms * 1000
        for at in self.log.listening:
            if opened < at <= closed:
                raise Refused("the process start time changed: server.log has \"ravel-server listening\" %.3f s after "
                              "the start" % ((at - self.start * 1000) / 1e6))
        try:
            self.counter(LINES, LOGS)
        except Refused as e:
            raise Refused("%s (read in every cell, because a restart sets it to 0)" % e) from None

    # Series ----------------------------------------------------------------

    def read(self, family, fixed, may_fall):
        """The sum over the series of a family at each kept scrape. The same
        series have to be there in all of them."""
        key = (family, frozenset(fixed.items()))
        if key not in self.cache:
            sums, before = [], None
            for page in self.pages:
                values = page.values(family, fixed)
                if before is not None:
                    for labels in before.keys() ^ values.keys():
                        raise Refused("%s%s is not in every scrape: %s %s it" % (
                            family, label_text(labels), page.name, "has" if labels in values else "does not have"))
                    for labels in () if may_fall else values:
                        if values[labels] < before[labels]:
                            raise Refused("the counter %s%s falls from %s to %s at %s" % (
                                family, label_text(labels), before[labels], values[labels], page.name))
                before = values
                sums.append(sum(values.values()))
            self.cache[key] = sums
        return self.cache[key]

    def counter(self, family, fixed):
        return self.read(family, fixed, may_fall=False)

    def gauge(self, family, fixed):
        return self.read(family, fixed, may_fall=True)

    def rise(self, family, fixed):
        sums = self.counter(family, fixed)
        return sums[-1] - sums[0]

    def writer_rise(self, family):
        both = [read_page(self.path("writer-%s.prom" % when), {family}).values(family, {"system": self.system})
                for when in ("before", "after")]
        for labels in both[0].keys() ^ both[1].keys():
            raise Refused("%s%s is in one of writer-before.prom and writer-after.prom" % (family, label_text(labels)))
        for labels, value in both[0].items():
            if both[1][labels] < value:
                raise Refused("the counter %s%s falls from %s in writer-before.prom to %s in writer-after.prom"
                              % (family, label_text(labels), value, both[1][labels]))
        return sum(both[1].values()) - sum(both[0].values())

    def check_log_whole(self):
        lost = self.rise(LOG_LINES_DROPPED, {})
        if lost:
            raise Refused("the server dropped %s log lines in the cell (%s), and the figure is read from server.log"
                          % (lost, LOG_LINES_DROPPED))

    # Figures ---------------------------------------------------------------

    def refused_requests(self):
        return sum(self.rise(*COUNTERS[name]) for name in self.refuses)

    def client_answers(self):
        refused = self.refused_requests()
        rose = self.writer_rise(RETRIES) or self.writer_rise(GIVEN_UP)
        path = self.path("writer-answers.json")
        counted = None
        if os.path.exists(path):
            counted = whole(read_json(path), "other_than_2xx", "writer-answers.json")
        if rose and counted is None:
            raise Refused("%s or %s rose, so there were such answers, and neither counts answers: their number has to be "
                          "in writer-answers.json, which is missing" % (RETRIES, GIVEN_UP))
        if not rose and counted:
            raise Refused("writer-answers.json counts %d and neither %s nor %s rose" % (counted, RETRIES, GIVEN_UP))
        if refused and not counted:
            raise Refused("the server refused %s requests and the load generator shows no answer other than 2xx" % refused)
        return counted or 0

    def gauge_values(self):
        sums = self.gauge(GAUGE, {})
        return [sums[i] for i in self.inside]

    def gauge_mean(self):
        values = self.gauge_values()
        return sum(values) / len(values) / MB

    def charged_bytes_a_line(self):
        lines = self.rise(LINES, LOGS)
        if not lines:
            raise Refused("no line was admitted in the cell (%s)" % LINES)
        return self.rise(CHARGED, LOGS) / lines

    def longest_time_without_upload(self):
        self.check_log_whole()
        start, end = self.start * 1000, self.end * 1000
        if not self.log.committed:
            raise Refused("server.log has no \"flush committed\" line of logs: it needs ravel_ingest::flush_log at DEBUG")
        longest = 0
        for shard in self.shards():
            times = sorted(at for at, of in self.log.committed if of == shard and start <= at <= end)
            edges = [start, *times, end]
            longest = max(longest, *(b - a for a, b in zip(edges, edges[1:])))
        return Decimal(longest) / 1_000_000

    def shards(self):
        """The logs shards that /metrics shows."""
        values = self.pages[0].values(SHARD_MESSAGES, LOGS)
        return sorted(int(dict(labels)["shard"]) for labels in values)


# How each figure is worked out. ONCE has the figures with one name.
ONCE = {name: (lambda server, counter=counter: server.rise(*counter)) for name, counter in COUNTERS.items()}
ONCE |= {
    "client_answers_other_than_2xx": Server.client_answers,
    "client_dropped_lines": lambda server: server.writer_rise(DROPPED),
    "gauge_mean": Server.gauge_mean,
    "charged_bytes_a_line": Server.charged_bytes_a_line,
    "longest_time_a_shard_completed_no_upload": Server.longest_time_without_upload,
}


def figures_of(entry):
    """(name, rule) for each name the figure has in figures.tsv."""
    name = entry["figure"]
    if "seconds" not in entry and "shards" not in entry and name in ONCE:
        return [(name, ONCE[name])]
    raise Refused("there is no rule for this figure")


# --- Command line ------------------------------------------------------------


class Parser(argparse.ArgumentParser):
    def error(self, message):
        usage(message)


def read_bands(path):
    try:
        with open(path, "rb") as f:
            return CHECKER.Bands(tomllib.load(f))
    except OSError as e:
        usage("--bands: %s" % e)
    except (CHECKER.BadBands, ValueError, KeyError, TypeError) as e:
        usage("--bands: %s is not a band file: %s: %s" % (path, type(e).__name__, e))


def chosen(flag, text, known):
    names = text.split(",")
    for name in names:
        if name not in known:
            usage("%s: %r is not in the band file, which has %s" % (flag, name, ", ".join(known)))
    if len(set(names)) != len(names):
        usage("%s names one twice: %s" % (flag, text))
    return names


def convert(bands, raw, places):
    """(lines of figures.tsv, refusals)"""
    lines, refusals = [], []
    for place in places:
        entries = [entry for entry in bands.figures[place].values() if not entry.get("computed")]
        for server in CHECKER.SERVERS:
            where = "%s server %s" % (" ".join(place), server)
            try:
                one = Server(bands, place, os.path.join(raw, *place, server))
            except Refused as e:
                refusals.append("%s every figure: %s" % (where, e))
                continue
            for entry in entries:
                name = entry["figure"]
                try:
                    for name, rule in figures_of(entry):
                        lines.append("\t".join((*place, server, name, text_of(rule(one)))) + "\n")
                except Refused as e:
                    refusals.append("%s %s: %s" % (where, name, e))
    return lines, refusals


def main():
    parser = Parser(description="Work out the figures of a store fault drill.", allow_abbrev=False)
    parser.add_argument("--bands", required=True, metavar="FILE")
    parser.add_argument("--raw", required=True, metavar="DIR")
    parser.add_argument("--out", required=True, metavar="FILE")
    parser.add_argument("--cells", required=True, metavar="LIST")
    parser.add_argument("--arms", required=True, metavar="LIST")
    args = parser.parse_args()
    for cell in args.cells.split(","):
        if cell not in SUPPORTED:
            usage("--cells: cell %r is not supported, only %s are" % (cell, ", ".join(SUPPORTED)))
    bands = read_bands(args.bands)
    cells = chosen("--cells", args.cells, bands.cells())
    arms = chosen("--arms", args.arms, bands.arms())
    for cell in cells:
        if not set(arms) & set(bands.arms(cell)):
            usage("cell %s has the arms %s, and --arms has none of them" % (cell, ", ".join(bands.arms(cell))))
    for arm in arms:
        if not any(arm in bands.arms(cell) for cell in cells):
            usage("--arms: no selected cell has the arm %s" % arm)
    if not os.path.isdir(args.raw):
        usage("--raw: %s is not a directory" % args.raw)
    if os.path.lexists(args.out):
        usage("--out: %s exists and is not written over" % args.out)
    if not os.path.isdir(os.path.dirname(args.out) or "."):
        usage("--out: %s is in no directory" % args.out)
    lines, refusals = convert(bands, args.raw, [p for p in bands.rules if p[0] in cells and p[1] in arms])
    for refusal in refusals:
        print("REFUSED %s" % refusal)
    if refusals:
        print("%d refused, %s was not written" % (len(refusals), args.out))
        return 1
    try:
        with open(args.out, "x", encoding="utf-8", newline="") as f:
            f.writelines(lines)
    except FileExistsError:
        usage("--out: %s exists and is not written over" % args.out)
    except OSError as e:
        with contextlib.suppress(OSError):
            os.unlink(args.out)
        print("REFUSED %s cannot be written: %s" % (args.out, e))
        return 1
    print("%s: %d figures of cells %s, arms %s" % (args.out, len(lines), ", ".join(cells), ", ".join(arms)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
