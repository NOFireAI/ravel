#!/usr/bin/env python3
"""Judges a run of the store fault drill (issue #6006, ADR-5567 task 9d).

Needs Python 3.11 or later, for tomllib; an older one is refused. Standard
library only.

Usage:
  check-store-fault-drill.py --bands FILE --bands-sha256 HEX --run DIR
      --cells A,N1,... --arms today,after,piece_at_8

The band file is scripts/drill/store-fault-drill.bands.toml, and its head says
what an entry means. Its SHA-256 is on the tracking issue before the first cell
runs; a file with another hash is refused before it is parsed. --cells and
--arms have no default: what is not named is not judged, and the summary says
so.

The run directory:

  DIR/figures.tsv
      One line for each figure, six tab-separated fields and no header:
      cell, arm, step, server, figure, value. Cells, arms, steps and figures are
      the names of the band file, servers are 1, 2 and 3. A cell with one step
      has the step "only". A value is a plain decimal number. Every figure of
      the band file is there once for each server, the reported ones too. The
      `computed` ones are not: the checker works them out.
  DIR/proxy/CELL/ARM/STEP/SERVER/report.json
      The report that store_fault_proxy prints at its end, for each cell with a
      fault. The proxy is stopped after its last hold has ended.
  DIR/proxy/CELL/ARM/STEP/SERVER/faults.jsonl
      Its --log file.

A server is void in a step, and so neither passes nor misses a band there, when
its proxy files show one of these:

  - the proxy was never armed, or its rules are not the planned ones;
  - upstream_errors or upstream_bodies_cut is not 0;
  - a class whose held count is outside the block schedule for its size;
  - a PUT answered 2xx before the window's end, under a rule that acts on every
    PUT;
  - a hold more than 0.5 s off its planned length (see below);
  - a log that does not have one line for each held request;
  - no held request at all, so that no fault was injected.

Cell A has a void rule of its own, `void_from` in the band file.

The window's length is read from the log's held_ms, which the proxy measures
from arrival to the end of the hold. Under `to_window_end` arrival_ms + held_ms
is the moment the window closed. Under a fixed hold it shows the hold's length
and nothing in the log shows when the window opened or closed, so there the 0.5 s
is applied to the hold. A line with the outcome client_gone has the time until
the client left, so it shows a hold that was too long and never one that was too
short.

Exit codes: 0 every selected cell passed; 1 a figure is outside its band,
missing, repeated, unknown or not a number, an acknowledged row was lost (STOP),
or a proxy file is missing or contradicts the schedule; 3 nothing failed and a
cell is void; 64 bad usage, another hash, or a cell or an arm that the band file
does not have (cells M and K are not in it).
"""

import sys

if sys.version_info < (3, 11):
    sys.stderr.write("check-store-fault-drill.py needs Python 3.11 or later (tomllib); this is %d.%d\n"
                     % tuple(sys.version_info[:2]))
    sys.exit(64)

import argparse
import hashlib
import json
import math
import os
import re
import tomllib

SERVERS = ("1", "2", "3")
NUMBER = re.compile(r"-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?")
WINDOW_SLACK_MS = 500
# What the key_prefix of a rule has to look like for each `key` of the band file.
KEYS = {
    "every": re.compile(r""),
    "one_shard_data": re.compile(r"t/[0-9a-f]{32}/l/l0/[0-9]{4}/"),
    "one_tenant": re.compile(r"t/[0-9a-f]{32}/"),
}
COMPUTED = ("clean", "refuses", "refused_requests", "outcome", "gauge_ratio", "largest_clean_step")
ENTRY_KEYS = {
    "cell", "arm", "step", "figure", "unit", "source", "report", "computed", "servers", "min", "max", "below",
    "other_servers_max", "void_from", "never", "follows", "seconds", "shards", "against", "first_refusal", "peak",
    "note", "note_when_all_below",
}
BAND_KEYS = {"min", "max", "below", "first_refusal", "peak"}


class BadBands(Exception):
    pass


class BadProxyFile(Exception):
    pass


def usage(message):
    sys.stderr.write("check-store-fault-drill.py: %s\n" % message)
    sys.exit(64)


# --- The band file -----------------------------------------------------------


class Bands:
    def __init__(self, data):
        self.clean = data["clean"]["zero"]
        self.refuses = data["refuses"]["any_above_zero"]
        self.stop = data["stop"]["figure"]
        self.rules = {}  # (cell, arm, step) -> the planned rules
        self.figures = {}  # (cell, arm, step) -> {figure: entry}
        self.across = {}  # (cell, arm) -> {figure: entry}, for the step "every"
        common = {}
        for entry in data["common"]:
            self.check_entry(entry)
            if entry["figure"] in common:
                raise BadBands("two [[common]] entries for %s" % entry["figure"])
            common[entry["figure"]] = dict(entry, common=True)
        for name in self.clean + self.refuses + [self.stop]:
            if name not in common:
                raise BadBands("no [[common]] entry for %s" % name)
        for fault in data["fault"]:
            for arm in fault["arm"]:
                for step in fault["step"]:
                    place = (fault["cell"], arm, step)
                    if place in self.rules:
                        raise BadBands("two [[fault]] entries for %s" % " ".join(place))
                    self.rules[place] = fault["rules"]
                    self.figures[place] = dict(common)
        for entry in data["figure"]:
            self.check_entry(entry)
            for arm in entry["arm"]:
                for step in entry["step"]:
                    self.add(entry, entry["cell"], arm, step)

    @staticmethod
    def check_entry(entry):
        name = entry.get("figure", "?")
        if set(entry) - ENTRY_KEYS:
            raise BadBands("%s has the unknown keys %s" % (name, sorted(set(entry) - ENTRY_KEYS)))
        if not {"figure", "unit", "source"} <= set(entry):
            raise BadBands("%s has no figure, unit or source" % name)
        if bool(entry.get("report")) == bool(BAND_KEYS & set(entry)):
            raise BadBands("%s needs a band or report = true, and not both" % name)
        if not entry.get("report") and entry.get("servers") not in (1, 2, 3):
            raise BadBands("%s has a band and no servers from 1 to 3" % name)
        if bool(entry.get("computed")) != (name in COMPUTED):
            raise BadBands("%s: the checker computes %s and nothing else" % (name, ", ".join(COMPUTED)))

    def add(self, entry, cell, arm, step):
        if step == "every":
            figures = self.across.setdefault((cell, arm), {})
            known = any(place[:2] == (cell, arm) for place in self.rules)
        else:
            figures = self.figures.get((cell, arm, step), {})
            known = (cell, arm, step) in self.rules
        if not known:
            raise BadBands("%s is in %s %s %s, which has no [[fault]] entry" % (entry["figure"], cell, arm, step))
        if entry["figure"] in figures and not figures[entry["figure"]].get("common"):
            raise BadBands("two entries for %s %s %s %s" % (cell, arm, step, entry["figure"]))
        figures[entry["figure"]] = entry

    def cells(self):
        return list(dict.fromkeys(place[0] for place in self.rules))

    def arms(self, cell=None):
        return list(dict.fromkeys(place[1] for place in self.rules if cell in (None, place[0])))

    def steps(self, cell, arm):
        return [place[2] for place in self.rules if place[:2] == (cell, arm)]


def names_of(entry):
    """The names a figure has in figures.tsv: one, or one for each shard and second."""
    names = [entry["figure"]]
    if "shards" in entry:
        names = ["%s/%d" % (name, shard) for name in names for shard in entry["shards"]]
    if "seconds" in entry:
        first, last = entry["seconds"]
        names = ["%s@%d" % (name, second) for name in names for second in range(first, last + 1)]
    return names


def band_text(entry):
    def span(band):
        return "%g to %g" % (band["min"], band["max"])

    if "first_refusal" in entry:
        return "a first refusal at %s s, or no refusal and a second with no line admitted" % span(entry["first_refusal"])
    if "peak" in entry:
        return ("clean with a peak of %s MB and no second with no line admitted, or no refusal and such a second"
                % span(entry["peak"]))
    if "below" in entry:
        return "under %g" % entry["below"]
    if "min" in entry and "max" in entry:
        return span(entry)
    return "at least %g" % entry["min"] if "min" in entry else "at most %g" % entry["max"]


def inside(entry, value):
    return (entry.get("min", -math.inf) <= value <= entry.get("max", math.inf)
            and value < entry.get("below", math.inf))


# --- The proxy's files -------------------------------------------------------


def schedule(held, block, size):
    """The fewest and the most requests that `held` in every `block` can hold
    of `size` (ADR-5567, "When a cell is void")."""
    k, r = divmod(size, block)
    return k * held + max(0, held - (block - r)), k * held + min(held, r)


def count(holder, name):
    value = holder[name]
    if type(value) is not int or value < 0:
        raise BadProxyFile("%s is %r and not a count" % (name, value))
    return value


def same_rule(planned, rule):
    share = rule.get("share") or {"held": 1, "block": 1}
    return (KEYS[planned["key"]].fullmatch(rule["key_prefix"]) is not None
            and rule.get("window") == planned["window"]
            and rule["ordinal"] == planned["ordinal"]
            and share == {"held": planned["held"], "block": planned["block"]}
            and rule["action"] == planned["action"])


def planned_hold(rule, arrival_ms):
    hold = rule["action"]["hold"]
    return rule["window"]["end_ms"] - arrival_ms if hold == "to_window_end" else hold["hold_ms"]


def read_log(path, rules):
    """For each rule: its lines, those of clients that left, and the hold that
    is furthest off its plan as (ms off, request number)."""
    seen = [{"lines": 0, "gone": 0, "worst": (0, None)} for _ in rules]
    with open(path, encoding="utf-8") as f:
        for number, text in enumerate(f, 1):
            line = json.loads(text)
            index = count(line, "rule")
            if index >= len(rules):
                raise BadProxyFile("line %d names rule %d" % (number, index))
            one = seen[index]
            one["lines"] += 1
            off = count(line, "held_ms") - planned_hold(rules[index], count(line, "arrival_ms"))
            if line["outcome"] == "client_gone":
                one["gone"] += 1
                off = max(off, 0)
            if abs(off) > abs(one["worst"][0]):
                one["worst"] = (off, count(line, "n"))
    return seen


# --- The check ---------------------------------------------------------------


class Check:
    def __init__(self, bands, run, cells, arms):
        self.bands = bands
        self.run = run
        self.places = [p for p in bands.rules if p[0] in cells and p[1] in arms]
        self.pairs = list(dict.fromkeys(p[:2] for p in self.places))
        self.values = {}  # (cell, arm, step, server) -> {figure: number}
        self.shown = {}  # the same, as written in figures.tsv
        self.void = {}  # (cell, arm, step, server) -> reasons
        self.failures = []
        self.notes = []
        self.not_judged = []
        self.unselected_lines = 0

    def fail(self, word, text):
        self.failures.append("%s %s" % (word, text))
        print("%-9s %s" % (word, text))

    # Figures ---------------------------------------------------------------

    def read_figures(self):
        found = {}
        path = os.path.join(self.run, "figures.tsv")
        try:
            with open(path, encoding="utf-8", newline="") as f:
                lines = f.read().split("\n")
        except (OSError, UnicodeDecodeError) as e:
            self.fail("FAIL", "%s cannot be read: %s" % (path, e))
            lines = []
        for number, line in enumerate(lines, 1):
            if not line:
                continue
            fields = line.split("\t")
            if len(fields) != 6:
                self.fail("FAIL", "figures.tsv:%d has %d fields and not 6: %r" % (number, len(fields), line))
                continue
            *place, server, figure, value = fields
            place = tuple(place)
            if figure == self.bands.stop and NUMBER.fullmatch(value) and float(value) > 0:
                self.fail("STOP", "%s server %s %s = %s: an acknowledged row was lost, stop the run"
                          % (" ".join(place), server, figure, value))
            if place not in self.bands.rules or server not in SERVERS:
                self.fail("UNKNOWN", "figures.tsv:%d %s server %s %s: no such cell, arm, step or server"
                          % (number, " ".join(place), server, figure))
            elif place not in self.places:
                self.unselected_lines += 1
                if figure == self.bands.stop and not NUMBER.fullmatch(value):
                    self.fail("INVALID", "%s server %s %s = %r is not a finite number"
                              % (" ".join(place), server, figure, value))
            else:
                found.setdefault(place + (server,), {}).setdefault(figure, []).append(value)
        for place in self.places:
            for server in SERVERS:
                self.take(place, server, found.get(place + (server,), {}))

    def take(self, place, server, found):
        """Check that one server's figures are all there, once, and numbers."""
        values = self.values[place + (server,)] = {}
        shown = self.shown[place + (server,)] = {}
        where = "%s server %s" % (" ".join(place), server)
        known = {}
        for entry in self.bands.figures[place].values():
            if not entry.get("computed"):
                known.update(dict.fromkeys(names_of(entry), entry))
        for figure in found:
            if figure not in known:
                self.fail("UNKNOWN", "%s %s: %s" % (
                    where, figure,
                    "the checker computes it" if figure in COMPUTED else "not in the band file"))
        for figure, entry in known.items():
            raw = found.get(figure, [])
            if not raw:
                self.fail("MISSING", "%s %s" % (where, figure))
            elif len(raw) > 1:
                self.fail("REPEATED", "%s %s is there %d times: %s" % (where, figure, len(raw), ", ".join(raw)))
            elif not NUMBER.fullmatch(raw[0]) or not math.isfinite(float(raw[0])):
                self.fail("INVALID", "%s %s = %r is not a finite number" % (where, figure, raw[0]))
            elif float(raw[0]) < 0 and not (entry.get("never") and float(raw[0]) == -1):
                self.fail("INVALID", "%s %s = %s is negative" % (where, figure, raw[0]))
            else:
                values[figure], shown[figure] = float(raw[0]), raw[0]
        for figure, entry in known.items():
            self.follow(where, figure, entry, values)

    def follow(self, where, figure, entry, values):
        """The time of an event is there exactly when its counters rose."""
        if "follows" not in entry or figure not in values:
            return
        counters = self.bands.refuses if entry["follows"] == "refuses" else [entry["follows"]]
        if any(name not in values for name in counters):
            return
        rose = any(values[name] > 0 for name in counters)
        if rose != (values[figure] != -1):
            self.fail("FAIL", "%s %s = %g and its counters %s" % (
                where, figure, values[figure], "rose" if rose else "did not rise"))

    # Void ------------------------------------------------------------------

    def find_void(self):
        for place in self.places:
            for server in SERVERS:
                reasons = []
                where = "%s server %s" % (" ".join(place), server)
                if self.bands.rules[place]:
                    try:
                        reasons = self.proxy(place, server, where)
                    except OSError as e:
                        self.fail("MISSING", "%s proxy file: %s" % (where, e))
                    except (BadProxyFile, ValueError, KeyError, TypeError, AttributeError) as e:
                        self.fail("FAIL", "%s proxy file is not one of store_fault_proxy: %s: %s"
                                  % (where, type(e).__name__, e))
                for name, entry in self.bands.figures[place].items():
                    value = self.values[place + (server,)].get(name)
                    if "void_from" in entry and value is not None and value >= entry["void_from"]:
                        reasons.append("%s = %g, void from %g" % (name, value, entry["void_from"]))
                if reasons:
                    self.void[place + (server,)] = reasons
                    for reason in reasons:
                        print("%-9s %s: %s" % ("VOID", where, reason))

    def proxy(self, place, server, where):
        """The reasons why the proxy's files make a server void."""
        directory = os.path.join(self.run, "proxy", *place, server)
        planned = self.bands.rules[place]
        with open(os.path.join(directory, "report.json"), encoding="utf-8") as f:
            report = json.load(f)
        reasons = []
        if report["time_zero_unix_ms"] is None:
            reasons.append("the proxy was never armed")
        for name in ("upstream_errors", "upstream_bodies_cut"):
            if count(report, name):
                reasons.append("%s is %d and not 0" % (name, report[name]))
        rules = report["rules"]
        if len(rules) != len(planned) or not all(map(same_rule, planned, rules)):
            reasons.append("the proxy's rules are not the planned fault: %s" % json.dumps(rules))
            return reasons
        classes = report["classes"]
        if [c["rule"] for c in classes] != list(range(len(rules))):
            raise BadProxyFile("classes do not match the rules")
        log = read_log(os.path.join(directory, "faults.jsonl"), rules)
        for index, (plan, one, lines) in enumerate(zip(planned, classes, log)):
            rule = "rule %d (%s)" % (index, plan["ordinal"])
            size, held = count(one, "class_size"), count(one, "held_count")
            low, high = schedule(plan["held"], plan["block"], size)
            stated = (count(one, "held_lowest"), count(one, "held_highest"))
            print("%-9s %s %s: held %d of %d = %s, planned %d in every %d = %.4f, schedule %d to %d; "
                  "planned for an arm that refuses nothing: %s" % (
                      "SHARE", where, rule, held, size, "%.4f" % (held / size) if size else "no request",
                      plan["held"], plan["block"], plan["held"] / plan["block"], low, high, plan["planned"]))
            if stated != (low, high):
                self.fail("FAIL", "%s %s: the report states held_lowest %d and held_highest %d, the schedule gives %d "
                          "and %d for %d requests" % ((where, rule) + stated + (low, high, size)))
            if not low <= held <= high:
                reasons.append("%s held %d of %d requests, outside the schedule's %d to %d"
                               % (rule, held, size, low, high))
            if plan["held"] == plan["block"] and count(one, "answered_2xx_before_end"):
                reasons.append("%s acts on every PUT and answered_2xx_before_end is %d"
                               % (rule, one["answered_2xx_before_end"]))
            if lines["lines"] != held:
                reasons.append("%s held %d requests and the log has %d lines for it" % (rule, held, lines["lines"]))
            off, number = lines["worst"]
            if abs(off) > WINDOW_SLACK_MS:
                reasons.append("%s: the %s is %+d ms off its length at request %d, more than 0.5 s"
                               % (rule, "window" if plan["action"]["hold"] == "to_window_end" else "hold", off, number))
            if lines["gone"]:
                self.notes.append("%s %s: %d of %d clients left before the hold ended; the log does not show how long "
                                  "those holds would have been" % (where, rule, lines["gone"], lines["lines"]))
        if not any(one["held_count"] for one in classes):
            reasons.append("the proxy held no request, so no fault was injected")
        return reasons

    # Computed figures ------------------------------------------------------

    def compute(self, entry, cell, arm, step, server):
        """(value, text) of a computed figure; value is None when an input is
        missing, which has been reported as such."""
        try:
            return getattr(self, "compute_" + entry["figure"])(entry, cell, arm, step, server)
        except KeyError as e:
            return None, "not computed, %s is missing" % e

    def compute_clean(self, _entry, *where):
        values = self.values[where]
        rose = ["%s = %g" % (name, values[name]) for name in self.bands.clean if values[name] != 0]
        return (0, "0 (%s)" % ", ".join(rose)) if rose else (1, "1")

    def compute_refuses(self, _entry, *where):
        values = self.values[where]
        rose = ["%s = %g" % (name, values[name]) for name in self.bands.refuses if values[name] > 0]
        return (1, "1 (%s)" % ", ".join(rose)) if rose else (0, "0")

    def compute_refused_requests(self, _entry, *where):
        total = sum(self.values[where][name] for name in self.bands.refuses)
        return total, "%g" % total

    def zero_second(self, where):
        """The first second of the window in which no line was admitted."""
        entry = self.bands.figures[where[:3]]["lines_admitted"]
        values = [self.values[where][name] for name in names_of(entry)]
        return next((n for n, value in enumerate(values, entry["seconds"][0]) if value == 0), None)

    def compute_outcome(self, entry, *where):
        values = self.values[where]
        refused, _ = self.compute_refuses(None, *where)
        clean, _ = self.compute_clean(None, *where)
        zero = self.zero_second(where)
        at = values["first_refusal"]
        text = "%s, %s, peak %g MB" % (
            "first refusal at %g s" % at if refused else "no refusal",
            "no line admitted in second %d" % zero if zero is not None else "lines admitted in every second",
            values["gauge_peak"])
        stopped = not refused and zero is not None
        if "first_refusal" in entry:
            good = stopped or (refused and inside(entry["first_refusal"], at))
        else:
            good = stopped or (clean and zero is None and inside(entry["peak"], values["gauge_peak"]))
        return int(bool(good)), text

    def compute_gauge_ratio(self, entry, cell, arm, step, server):
        ours, other = (cell, arm, step, server), (cell, entry["against"], step, server)
        before = []
        for where in (ours, other):
            at, zero = self.values[where]["first_refusal"], self.zero_second(where)
            if at != -1:
                before.append(math.ceil(at) - 1)
            if zero is not None:
                before.append(zero - 1)
        if not before:
            return math.inf, "no refusal and no second without a line in either arm, so no second to compare at"
        second = min(before)
        first, last = self.bands.figures[(cell, arm, step)]["gauge"]["seconds"]
        if not first <= second <= last:
            return math.inf, "no gauge at second %d" % second
        above, below = (self.values[where]["gauge@%d" % second] for where in (ours, other))
        ratio = above / below if below else math.inf
        return ratio, "%.4g at second %d (%g / %g MB)" % (ratio, second, above, below)

    def compute_largest_clean_step(self, _entry, cell, arm, _step, server):
        steps = sorted(self.bands.steps(cell, arm), key=lambda s: int(s.rstrip("s")))
        clean = [s for s in steps if self.compute_clean(None, cell, arm, s, server)[0]]
        if clean != steps[:len(clean)]:
            return math.inf, "clean at %s and not at a shorter step" % clean[-1]
        return (int(clean[-1].rstrip("s")), clean[-1]) if clean else (0, "none")

    # Judging ---------------------------------------------------------------

    def judge(self):
        for cell, arm in self.pairs:
            for step in self.bands.steps(cell, arm):
                for entry in self.bands.figures[(cell, arm, step)].values():
                    self.judge_entry(entry, cell, arm, step, [(cell, arm, step)])
            for entry in self.bands.across.get((cell, arm), {}).values():
                self.judge_entry(entry, cell, arm, "every", [(cell, arm, s) for s in self.bands.steps(cell, arm)])
        for place, figures in self.bands.figures.items():
            for entry in figures.values():
                both = {place[:2], (place[0], entry.get("against"))}
                if "against" in entry and len(both & set(self.pairs)) == 1:
                    self.not_judged.append("%s %s: it needs the arms %s and %s, and one was selected"
                                           % (place[0], entry["figure"], entry["against"], place[1]))

    def judge_entry(self, entry, cell, arm, step, rests_on):
        figure = entry["figure"]
        name = "%s %s %s %s" % (cell, arm, step, figure)
        if "against" in entry:
            other = (cell, entry["against"], step)
            if other not in self.places:
                return
            rests_on = rests_on + [other]
        voids = [s for s in SERVERS if any(place + (s,) in self.void for place in rests_on)]
        results = {}
        for server in SERVERS:
            if entry.get("computed"):
                results[server] = self.compute(entry, cell, arm, step, server)
            elif "seconds" not in entry:
                where = (cell, arm, step, server)
                results[server] = (self.values[where].get(figure), self.shown[where].get(figure, "missing"))
        if entry.get("report"):
            # An input of `clean` is shown on the line of `clean` when it is not
            # 0, and a figure by second is in figures.tsv alone.
            if results and (entry.get("computed") or not entry.get("common")):
                print("%-9s %s: %s (%s), no band" % ("REPORTED", name, "; ".join(
                    "server %s %s%s" % (s, results[s][1], ", void" if s in voids else "") for s in SERVERS),
                    entry["unit"]))
            limit = entry.get("note_when_all_below")
            if limit is not None and not voids and all(
                    results[s][0] is not None and results[s][0] < limit for s in SERVERS):
                self.notes.append("%s %s %s: %s" % (cell, arm, step, entry["note"]))
            return
        need = entry["servers"]
        verdicts = []
        for server in SERVERS:
            value, text = results[server]
            if server in voids:
                verdict = "VOID"
            elif value is None:
                verdict = "MISS"
            elif bool(value) if figure == "outcome" else inside(entry, value):
                verdict = "PASS"
            elif need < len(SERVERS) and value <= entry.get("other_servers_max", math.inf):
                verdict = "OUTSIDE"
            else:
                verdict = "MISS"
            verdicts.append(verdict)
            print("%-9s %s %s %s server %s %s = %s, band %s"
                  % (verdict, cell, arm, step, server, figure, text, band_text(entry)))
        tally = "%s: inside on %d of 3 servers, void on %d, must hold on %d" % (
            name, verdicts.count("PASS"), verdicts.count("VOID"), need)
        if "MISS" in verdicts or verdicts.count("OUTSIDE") > len(SERVERS) - need:
            self.fail("FAIL", tally)
        else:
            print("%-9s %s" % ("PASS" if verdicts.count("PASS") >= need else "VOID", tally))

    def summary(self):
        cells = list(dict.fromkeys(cell for cell, _ in self.pairs))
        arms = list(dict.fromkeys(arm for _, arm in self.pairs))
        print("\nSummary")
        for note in self.notes:
            print("  note: %s" % note)
        for text in self.not_judged:
            print("  not judged: %s" % text)
        rest = [c for c in self.bands.cells() if c not in cells]
        print("  cells not selected: %s" % (", ".join(rest) or "none"))
        rest = [a for a in self.bands.arms() if a not in arms]
        print("  arms not selected: %s" % (", ".join(rest) or "none"))
        for cell in cells:
            rest = [a for a in self.bands.arms(cell) if (cell, a) not in self.pairs]
            if rest:
                print("  cell %s was not judged in: %s" % (cell, ", ".join(rest)))
        if self.unselected_lines:
            print("  figures.tsv has %d lines of cells and arms that were not selected" % self.unselected_lines)
        for failure in self.failures:
            print("  failed: %s" % failure)
        for where, reasons in self.void.items():
            print("  void: %s server %s: %s" % (" ".join(where[:3]), where[3], "; ".join(reasons)))
        code = 1 if self.failures else 3 if self.void else 0
        word = {0: "PASS", 1: "FAIL", 3: "VOID"}[code]
        print("%s: cells %s, arms %s" % (word, ", ".join(cells), ", ".join(arms)))
        return code


# --- Command line ------------------------------------------------------------


class Parser(argparse.ArgumentParser):
    def error(self, message):
        usage(message)


def chosen(flag, text, known):
    names = text.split(",")
    for name in names:
        if name not in known:
            usage("%s: %r is not in the band file, which has %s" % (flag, name, ", ".join(known)))
    if len(set(names)) != len(names):
        usage("%s names one twice: %s" % (flag, text))
    return names


def read_bands(path, want):
    if not re.fullmatch(r"[0-9a-fA-F]{64}", want):
        usage("--bands-sha256 is not 64 hex digits")
    try:
        with open(path, "rb") as f:
            raw = f.read()
    except OSError as e:
        usage("--bands: %s" % e)
    got = hashlib.sha256(raw).hexdigest()
    if got != want.lower():
        usage("--bands: the SHA-256 of %s is %s and not %s; nothing was judged" % (path, got, want.lower()))
    try:
        return Bands(tomllib.loads(raw.decode("utf-8")))
    except (BadBands, ValueError, KeyError, TypeError) as e:
        usage("--bands: %s is not a band file: %s: %s" % (path, type(e).__name__, e))


def main():
    parser = Parser(description="Judge a run of the store fault drill.", allow_abbrev=False)
    parser.add_argument("--bands", required=True, metavar="FILE")
    parser.add_argument("--bands-sha256", required=True, metavar="HEX")
    parser.add_argument("--run", required=True, metavar="DIR")
    parser.add_argument("--cells", required=True, metavar="LIST")
    parser.add_argument("--arms", required=True, metavar="LIST")
    args = parser.parse_args()
    bands = read_bands(args.bands, args.bands_sha256)
    cells = chosen("--cells", args.cells, bands.cells())
    arms = chosen("--arms", args.arms, bands.arms())
    for cell in cells:
        if not set(arms) & set(bands.arms(cell)):
            usage("cell %s has the arms %s, and --arms has none of them" % (cell, ", ".join(bands.arms(cell))))
    for arm in arms:
        if not any(arm in bands.arms(cell) for cell in cells):
            usage("--arms: no selected cell has the arm %s" % arm)
    if not os.path.isdir(args.run):
        usage("--run: %s is not a directory" % args.run)
    check = Check(bands, args.run, cells, arms)
    print("bands %s, sha256 %s" % (args.bands, args.bands_sha256.lower()))
    check.read_figures()
    check.find_void()
    check.judge()
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
