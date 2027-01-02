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
--cells and --arms have no default. The cells are A, B, S, O, N1 and N4.

The raw directory has one directory for each server of each step,
DIR/CELL/ARM/STEP/SERVER/, with:

  cell.json
      {"start_unix_ms": N, "end_unix_ms": N, "system": "NAME"}. The start is
      time zero. In a cell with a fault it is the time_zero_unix_ms of the
      proxy's report to within 50 ms, and the end is not before the fault's
      window closes. Put the end after the drain, when the last flush of the
      cell has ended: a flush that ends later still raises counters. In a cell
      with no fault the load has to run to the end, because the mean gauge and
      the time without an upload are taken up to it. `system` is the load
      generator's label.
  metrics.prom
      The scrapes of the server's /metrics, one each second, each after a line
      "# SCRAPE <unix_ms>" with the time of its request. The first is at or
      before the start and the last at or after the end.
  writer-before.prom, writer-after.prom
      The load generator's metrics, read before the start and after the end. Like
      metrics.prom they end with a line end.
  server.log
      The server's log, at INFO with the target ravel_ingest::flush_log at
      DEBUG, over the same time as the scrapes. Colour codes are taken out.
  proxy-report.json
      The report of store_fault_proxy. Only for a cell with a fault.
  writer-answers.json
      {"other_than_2xx": N}, the answers other than 2xx that the load generator
      got in the cell. Needed only when it got one; see below.

All times are of one node's clock: the scraper, the server and the proxy run in
one pod.

Time. Second k is the scrape nearest to k seconds after the start, and it has to
be within 400 ms of it. NAME@k of a counter is the scrape of second k less that
of second k-1, and of a gauge the scrape of second k.

A rise is the last scrape less the first, where the first is the last one at or
before the start and the last is the first one at or after the end, summed over
every label that the figure's name does not fix. So a rise can hold up to one
scrape interval from before the start and one from after the end. It is used by
the figures named after a counter and by charged_bytes_a_line. The load
generator's rises are writer-after.prom less writer-before.prom.

The gauge figures, in MB of 1,000,000 bytes, and queued_flushes_highest use the
scrapes from that of second 0 to the last one inside the cell. They do not use
ravel_ingest_buffer_bytes_peak_1m, which also covers the minute before.

Where each figure comes from. Functions are those of
services/ravel-server/src/metrics.rs unless a path is given.

  ravel_ingest_buffer_shed_total          render_ingest_buffer_budget_family
  ravel_ingest_concurrency_shed_total     render_ingest_concurrency_family
  ravel_ingest_deferral_cap_refused_total, by signal       render_ingest_family
  ravel_ingest_flush_trigger_deferred_total, by signal     render_ingest_family
  ravel_ingest_pending_ack_shed_total     render_pending_strict_ack_family
  ravel_ingest_head_hold_total, by outcome                 render_ingest_hold_family
  ravel_ingest_acknowledged_rows_lost_total, by signal and cause
                                          render_acked_rows_families
  gauge_mean, gauge_peak, gauge@k         ravel_ingest_buffer_bytes,
                                          render_ingest_buffer_budget_family
  lines_admitted@k                        ravel_ingest_buffered_items_total of
                                          logs, render_ingest_family
  hold_admitted@k, hold_refused@k         ravel_ingest_head_hold_total
  shard_queue_depth/s@k, shard_messages_enqueued/s@k, shard_messages_processed/s@k
                                          ravel_ingest_shard_queue_depth,
                                          ..._messages_enqueued_total and
                                          ..._messages_processed_total of logs,
                                          render_ingest_shard_family
  queued_flushes_highest                  ravel_ingest_queued_flushes of logs,
                                          render_ingest_family
  charged_bytes_a_line
      The rise of ravel_ingest_buffered_bytes_total of logs over that of
      ravel_ingest_buffered_items_total of logs (render_ingest_family). On a
      logs shard the first counts the bytes that the budget was charged
      (buffered_bytes_total in crates/ravel-ingest/src/log_shard.rs, which a
      test there compares with the charge).
  first_refusal
      The first second k whose scrape shows one of the band file's [refuses]
      counters above the first scrape, or -1. No log line has the time of one
      refusal: "ingest buffer refusing requests" is written by a ticker of 1 s
      (services/ravel-server/src/ingest_buffer_watch.rs). So the refusal came
      between the scrapes of second k-1 and second k: the figure is late by up to
      1 s, and by 0.4 s more or less when those scrapes are off their seconds. It
      is a whole number so that the checker's last second before the first
      refusal is k-1. Against cell S's band of 4.5 to 6.5 s only 5 and 6 pass,
      so a refusal after 4 s and up to 6 s passes. A rise that only the last
      scrape shows is the second after the cell's last one.
  longest_time_a_shard_completed_no_upload
      From the log lines "flush committed", one for each flush whose commit
      record was published (crates/ravel-ingest/src/flush_log.rs), by their
      shard. An upload is complete when its commit record is, which is how the
      ADR measured arm A. The longest time between two of them on one shard, and
      from the start to the first and from the last to the end. The shards are
      those of ravel_ingest_shard_messages_enqueued_total of logs.
  scrape_intervals_of_20_s_with_deferred_triggers
      The intervals 0 to 20 s, 20 to 40 s and so on in which
      ravel_ingest_flush_trigger_deferred_total rose. The first begins at the
      first scrape and the last, which can be shorter, ends at the last.
  objects_over_1.2_MB
      The data objects of logs over 1,200,000 bytes that the store took from the
      start to the end. Their sizes are `len` of the span put_data_object around
      the line "data object put", or "data object already present (idempotent)"
      when an earlier request of the same PUT had landed
      (crates/ravel-commit/src/publish.rs). No metric has the size of one
      object. Their number has to agree with the rise of
      ravel_ingest_data_puts_*_total of logs (render_data_put_families), give or
      take the objects put within 1 s of the first and the last scrape.
  client_dropped_lines
      The rise of logbench_lines_dropped_total: the lines dropped at the load
      generator's full queue (docs/adrs/5200, "What T3 is judged by now").
  client_answers_other_than_2xx
      The server has no counter of its answers by status, and the load generator
      is not in this repository. After such an answer it sends again
      (logbench_send_retries_total) or gives up (logbench_send_line_errors_total,
      the same place in docs/adrs/5200). So the figure is 0 when neither rose.
      When one rose the number is not known from them: a request can be sent
      again after no answer at all, and the second counts lines. It is then
      read from writer-answers.json, and without that file it is refused.

What is refused, with exit 1 and a line that names the cell, arm, step, server
and figure ("every figure" when it is the record as a whole): a missing file, a
missing second, a counter that falls, a family or a label set that is absent in
one of the scrapes, two samples of one series in a scrape, a value that is not a
finite number, and a server that started again in the cell. /metrics has no
process start time, so that is read from the log line "ravel-server listening"
(services/ravel-server/src/main.rs) and from a fall of
ravel_ingest_buffered_items_total, which is checked in every cell. A figure read
from server.log is refused when ravel_log_lines_dropped_total rose.

An absent series is never read as 0. The server renders every counter used here
from its start, zeros included, so there is no exception. The shard families
render a shard above --shards only once it has been used, and the figures name
the four shards of a default start.

Exit codes: 0 the file was written whole; 1 the input was refused and there is
no output file; 64 bad usage, an output file that exists, or a cell that is not
supported.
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

SUPPORTED = ("A", "B", "S", "O", "N1", "N4")
NEAREST_MS = 400  # how far the scrape of second k may be from it
ZERO_SLACK_MS = 50  # how far the cell's start may be from the proxy's time zero
PUT_SLACK_US = 1_000_000  # how far a put's log line and its count in a scrape may be apart
LARGE_OBJECT = 1_200_000  # bytes, the "1.2 MB" of objects_over_1.2_MB
MB = 1_000_000

LOGS = {"signal": "logs"}
HOLD = "ravel_ingest_head_hold_total"
# The counters whose rise is a figure under their own name: family, fixed labels.
COUNTERS = {
    "ravel_ingest_buffer_shed_total": ("ravel_ingest_buffer_shed_total", {}),
    "ravel_ingest_concurrency_shed_total": ("ravel_ingest_concurrency_shed_total", {}),
    "ravel_ingest_deferral_cap_refused_total": ("ravel_ingest_deferral_cap_refused_total", {}),
    "ravel_ingest_pending_ack_shed_total": ("ravel_ingest_pending_ack_shed_total", {}),
    'ravel_ingest_head_hold_total{outcome="admitted"}': (HOLD, {"outcome": "admitted"}),
    'ravel_ingest_head_hold_total{outcome="refused"}': (HOLD, {"outcome": "refused"}),
    "ravel_ingest_acknowledged_rows_lost_total": ("ravel_ingest_acknowledged_rows_lost_total", {}),
    "ravel_ingest_flush_trigger_deferred_total": ("ravel_ingest_flush_trigger_deferred_total", {}),
}
GAUGE = "ravel_ingest_buffer_bytes"
LINES = "ravel_ingest_buffered_items_total"
CHARGED = "ravel_ingest_buffered_bytes_total"
DEFERRED = "ravel_ingest_flush_trigger_deferred_total"
QUEUED = "ravel_ingest_queued_flushes"
SHARD_DEPTH = "ravel_ingest_shard_queue_depth"
SHARD_ENQUEUED = "ravel_ingest_shard_messages_enqueued_total"
SHARD_PROCESSED = "ravel_ingest_shard_messages_processed_total"
DATA_PUTS = ["ravel_ingest_data_puts_%s_total" % trigger
             for trigger in ("by_size", "by_age", "by_age_adaptive", "by_age_floor", "by_arrival", "manual")]
LOG_LINES_DROPPED = "ravel_log_lines_dropped_total"
SERVER_FAMILIES = {family for family, _ in COUNTERS.values()} | {
    GAUGE, LINES, CHARGED, QUEUED, SHARD_DEPTH, SHARD_ENQUEUED, SHARD_PROCESSED, LOG_LINES_DROPPED, *DATA_PUTS}

DROPPED = "logbench_lines_dropped_total"
RETRIES = "logbench_send_retries_total"
GIVEN_UP = "logbench_send_line_errors_total"

SAMPLE = re.compile(r"([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?[ \t]+(\S+)")
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"(?:,|$)')
VALUE = re.compile(r"[+-]?([0-9]+(\.[0-9]*)?([eE][+-]?[0-9]+)?|nan|inf|infinity)", re.IGNORECASE)
ANSI = re.compile(r"\x1b\[[0-9;]*m")
STAMP = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})\.([0-9]{6})Z ")
COMMITTED = "ravel_ingest::flush_log: flush committed "
# A data object of logs that the store took. The key is that of ravel-commit's data_key.
STORED = re.compile(r"put_data_object\{([^}]*)\}: ravel_commit::publish: "
                    r"data object (?:put|already present \(idempotent\))\s*$")
LOGS_OBJECT = re.compile(r"t/[0-9a-f]{32}/l/l0/[0-9]+/[^/]+")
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
    text = read_text(path)
    if not text.endswith("\n"):
        raise Refused("%s does not end with a line end, so its last line is cut" % page.name)
    for line in text.splitlines():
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
        self.stored = []  # (time, bytes) of each logs data object that the store took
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
            elif stored := STORED.search(line):
                fields = dict(field.split("=", 1) for field in stored[1].split() if "=" in field)
                if "key" not in fields or not re.fullmatch(r"[0-9]+", fields.get("len", "")):
                    raise Refused("server.log:%d is a data object line with no key or no len" % number)
                if LOGS_OBJECT.fullmatch(fields["key"]):
                    self.stored.append((self.time(number, line), int(fields["len"])))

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
                raise Refused("the nearest scrape at or %s is %d ms from it, so scrapes are missing there"
                              % (text, off))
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
        rose = any([self.writer_rise(RETRIES), self.writer_rise(GIVEN_UP)])
        path = self.path("writer-answers.json")
        counted = None
        if os.path.exists(path):
            counted = whole(read_json(path), "other_than_2xx", "writer-answers.json")
        if rose and counted is None:
            raise Refused("%s or %s rose, so there can have been such answers, and neither counts answers: their number has to "
                          "be in writer-answers.json, which is missing" % (RETRIES, GIVEN_UP))
        if not rose and counted:
            raise Refused("writer-answers.json counts %d and neither %s nor %s rose" % (counted, RETRIES, GIVEN_UP))
        if refused and not counted:
            raise Refused("the server refused %s requests and the load generator shows no answer other than 2xx"
                          % refused)
        return counted or 0

    def gauge_values(self):
        sums = self.gauge(GAUGE, {})
        return [sums[i] for i in self.inside]

    def gauge_mean(self):
        values = self.gauge_values()
        return sum(values) / len(values) / MB

    def gauge_peak(self):
        return max(self.gauge_values()) / MB

    def gauge_at(self, second):
        return self.gauge(GAUGE, {})[self.at(second)] / MB

    def at(self, second):
        if second >= len(self.seconds):
            raise Refused("the cell has no second %d, it ends %d ms after its start" % (second, self.end - self.start))
        return self.seconds[second]

    def rate(self, family, fixed, second):
        sums = self.counter(family, fixed)
        return sums[self.at(second)] - sums[self.at(second - 1)]

    def depth(self, second, shard):
        return self.gauge(SHARD_DEPTH, LOGS | {"shard": str(shard)})[self.at(second)]

    def queued_flushes_highest(self):
        sums = self.gauge(QUEUED, LOGS)
        return max(sums[i] for i in self.inside)

    def first_refusal(self):
        series = [self.counter(*COUNTERS[name]) for name in self.refuses]
        for second, at in enumerate([*self.seconds, len(self.pages) - 1]):
            if any(sums[at] > sums[0] for sums in series):
                return second
        return -1

    def intervals_with_deferred(self):
        sums = self.counter(DEFERRED, {})
        edges = [0, *self.seconds[20::20], len(self.pages) - 1]
        return sum(sums[b] > sums[a] for a, b in zip(edges, edges[1:]))

    def objects_over(self):
        self.check_log_whole()
        opened, closed = self.pages[0].at_ms * 1000, self.pages[-1].at_ms * 1000
        puts = sum(self.rise(family, LOGS) for family in DATA_PUTS)
        fewest = sum(opened + PUT_SLACK_US < at < closed - PUT_SLACK_US for at, _ in self.log.stored)
        most = sum(opened - PUT_SLACK_US <= at <= closed + PUT_SLACK_US for at, _ in self.log.stored)
        if not fewest <= puts <= most:
            raise Refused("server.log has %d to %d data objects put between the first and the last scrape, and the "
                          "ravel_ingest_data_puts_*_total counters rose by %s: it is not the whole log of the cell"
                          % (fewest, most, puts))
        return sum(size > LARGE_OBJECT and self.start * 1000 <= at <= self.end * 1000 for at, size in self.log.stored)

    def charged_bytes_a_line(self):
        lines = self.rise(LINES, LOGS)
        if not lines:
            raise Refused("no line was admitted in the cell (%s)" % LINES)
        return self.rise(CHARGED, LOGS) / lines

    def longest_time_without_upload(self):
        self.check_log_whole()
        start, end = self.start * 1000, self.end * 1000
        if not self.log.committed:
            raise Refused("server.log has no \"flush committed\" line of logs: it needs "
                          "ravel_ingest::flush_log at DEBUG")
        longest = 0
        for shard in self.shards():
            times = sorted(at for at, of in self.log.committed if of == shard and start <= at <= end)
            edges = [start, *times, end]
            longest = max(longest, *(b - a for a, b in zip(edges, edges[1:])))
        return Decimal(longest) / 1_000_000

    def shards(self):
        """The logs shards that /metrics shows."""
        values = self.pages[0].values(SHARD_ENQUEUED, LOGS)
        return sorted(int(dict(labels)["shard"]) for labels in values)


# How each figure is worked out. ONCE has the figures with one name, EACH_SECOND
# those with one for each second, and EACH_SHARD those with one for each shard
# and second.
ONCE = {name: (lambda server, counter=counter: server.rise(*counter)) for name, counter in COUNTERS.items()}
ONCE |= {
    "client_answers_other_than_2xx": Server.client_answers,
    "client_dropped_lines": lambda server: server.writer_rise(DROPPED),
    "gauge_mean": Server.gauge_mean,
    "charged_bytes_a_line": Server.charged_bytes_a_line,
    "longest_time_a_shard_completed_no_upload": Server.longest_time_without_upload,
    "gauge_peak": Server.gauge_peak,
    "first_refusal": Server.first_refusal,
    "queued_flushes_highest": Server.queued_flushes_highest,
    "scrape_intervals_of_20_s_with_deferred_triggers": Server.intervals_with_deferred,
    "objects_over_1.2_MB": Server.objects_over,
}
EACH_SECOND = {
    "gauge": Server.gauge_at,
    "lines_admitted": lambda server, second: server.rate(LINES, LOGS, second),
    "hold_admitted": lambda server, second: server.rate(HOLD, {"outcome": "admitted"}, second),
    "hold_refused": lambda server, second: server.rate(HOLD, {"outcome": "refused"}, second),
}
EACH_SHARD = {
    "shard_queue_depth": Server.depth,
    "shard_messages_enqueued":
        lambda server, second, shard: server.rate(SHARD_ENQUEUED, LOGS | {"shard": str(shard)}, second),
    "shard_messages_processed":
        lambda server, second, shard: server.rate(SHARD_PROCESSED, LOGS | {"shard": str(shard)}, second),
}


def figures_of(entry):
    """(name, rule, arguments) for each name the figure has in figures.tsv, in
    the order of the checker's names_of."""
    figure, names = entry["figure"], CHECKER.names_of(entry)
    table, arguments = ONCE, [()]
    if "seconds" in entry:
        first, last = entry["seconds"]
        table, arguments = EACH_SECOND, [(second,) for second in range(first, last + 1)]
    if "shards" in entry:
        table = EACH_SHARD if "seconds" in entry else {}
        arguments = [(*rest, shard) for shard in entry["shards"] for rest in arguments]
    if figure not in table:
        raise Refused("there is no rule for this figure")
    return [(name, table[figure], given) for name, given in zip(names, arguments, strict=True)]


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
                    for name, rule, given in figures_of(entry):
                        lines.append("\t".join((*place, server, name, text_of(rule(one, *given)))) + "\n")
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
