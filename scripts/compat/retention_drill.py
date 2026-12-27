#!/usr/bin/env python3
"""Client and judge of the retention upgrade drill
(scripts/compat/retention-upgrade-drill.sh, ADR-5558). Standard library only.

usage:
  retention_drill.py write   --url U --token T --seq N
  retention_drill.py clock   --step S --process P --url U --offset SECONDS
  retention_drill.py scrape  --url U --out F [--after-pass SECONDS]
  retention_drill.py tenant  --keys F [--not HASH]
  retention_drill.py measure --leg walk|corrected --run DIR --phases "P ..."
  retention_drill.py clocks  --run DIR --want "STEP:PROCESS,... ..." --tolerance S
  retention_drill.py alert   --run DIR --rules F --name ALERT --scrapes "NAME ..."

write    one strict OTLP log record; prints the commit token.
clock    prints "<step> <process> <offset> <moved>": moved is the Date header
         of U's answer minus this process's own time. Run it on the real clock.
scrape   saves /metrics under a first line "# at <Date header, Unix time>".
         With --after-pass, first waits that long for the maintain loop to
         stamp a completed pass.
tenant   the one tenant hash with logs keys in a listing, HASH left out.
measure  prints "figure <name> <value>" for everything the run recorded. It
         compares nothing: a figure it cannot measure is left out, with the
         reason on stderr.
clocks   prints "<0|1>\\t<row>\\t<detail>" for each step of --want.
alert    the same for the shipped alert, and its figure alert-scrapes.
"""

import argparse
import email.utils
import http.client
import re
import sys
import time
import urllib.parse

sys.dont_write_bytecode = True
import drill_payload as pb  # noqa: E402

REFUSED = "ravel_maintain_count_index_list_refused_total"
LAST_CYCLE = "ravel_maintain_last_cycle_completed_timestamp_seconds"
PASS_DONE = "maintenance: retention + compaction pass complete"
PASS_FAILED = "maintenance: retention/compaction pass failed"
# The shard sweep, the idempotency-marker sweep and the unreferenced-catalog
# sweep each log their failure with these words.
SWEEP_FAILED = "sweep pass failed"
SWEEP_DONE = "maintenance: sweep pass complete"
KINDS = ("commit-records", "compaction-records", "data-objects", "parts")


class Missing(Exception):
    """Something the run should have recorded is not there."""


# --- client ------------------------------------------------------------------


def call(url, method="GET", body=None, headers=None):
    u = urllib.parse.urlsplit(url)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=30)
    try:
        conn.request(method, u.path or "/", body=body, headers=headers or {})
        resp = conn.getresponse()
        return resp, resp.read()
    finally:
        conn.close()


def date_of(resp, url):
    value = resp.getheader("date")
    if not value:
        raise SystemExit("%s sent no Date header" % url)
    return int(email.utils.parsedate_to_datetime(value).timestamp())


def write(url, token, seq):
    headers = {
        "authorization": "Bearer " + token,
        "content-type": "application/x-protobuf",
        "x-ravel-ingest-mode": "strict",
    }
    resp, body = call(url + "/v1/logs", "POST", pb.otlp_logs(seq, time.time_ns()), headers)
    commit = resp.getheader("x-ravel-commit-token")
    # A full OTLP success is an empty message.
    if resp.status != 200 or body or not commit:
        raise SystemExit("write %d: %s token=%s %r" % (seq, resp.status, commit, body[:300]))
    print(commit)


def clock(step, process, url, offset):
    ours = time.time()
    resp, _ = call(url)
    theirs = date_of(resp, url)
    print("%s %s %d %d" % (step, process, offset, round(theirs - ours)))


def scrape(url, out, after_pass):
    deadline = time.monotonic() + (after_pass or 0)
    while True:
        resp, body = call(url + "/metrics")
        if resp.status != 200:
            raise SystemExit("/metrics answered %d" % resp.status)
        text = body.decode()
        done = [v for labels, v in samples(text, LAST_CYCLE)]
        if after_pass is None or (done and max(done) > 0):
            break
        if time.monotonic() > deadline:
            raise SystemExit("no maintenance pass completed in %d s" % after_pass)
        time.sleep(1)
    with open(out, "w") as f:
        f.write("# at %d\n%s" % (date_of(resp, url), text))


# --- what a run recorded -----------------------------------------------------


def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError as e:
        raise Missing(str(e)) from None


def samples(text, metric):
    """[(labels, value)] of one metric in the Prometheus text format."""
    found = []
    for line in text.splitlines():
        m = re.fullmatch(re.escape(metric) + r"(?:\{(.*)\})? (\S+)", line)
        if m:
            found.append((dict(re.findall(r'(\w+)="([^"]*)"', m[1] or "")), float(m[2])))
    return found


def load_scrape(run, name):
    text = read("%s/scrape.%s" % (run, name))
    m = re.match(r"# at (\d+)\n", text)
    if not m:
        raise Missing("scrape %s carries no time" % name)
    return int(m[1]), text


def keys(run, name):
    return {line.split("\t")[0] for line in read("%s/keys.%s" % (run, name)).splitlines()}


def tenant(listing, other):
    found = {k.split("/")[1] for k in listing if re.match(r"t/[0-9a-f]{32}/l/", k)} - {other}
    if len(found) != 1:
        raise SystemExit("want one tenant with logs keys, found %s" % sorted(found))
    return found.pop()


def kind(key):
    """Which of KINDS a tenant's logs key is, or None."""
    m = re.fullmatch(r"t/[0-9a-f]{32}/l/(c|l0|l1)/(.+)", key)
    if not m:
        return None
    if m[1] != "c":
        return "data-objects" if m[1] == "l0" else "parts"
    name = m[2].rsplit("/", 1)[-1]
    if not name.endswith(".cmt"):
        return None
    return "compaction-records" if name.startswith("l1.") else "commit-records"


def of_kind(listing, hash_, what=KINDS):
    return {k for k in listing if k.startswith("t/%s/" % hash_) and kind(k) in what}


def ending(listing, hash_, name):
    return {k for k in listing if k.startswith("t/%s/l/" % hash_) and k.endswith("/" + name)}


def log_lines(run, name, message):
    """The fields of every line of one server log with this message."""
    lines = [s for s in read("%s/%s.log" % (run, name)).splitlines() if message in s]
    return [(dict(re.findall(r"(\w+)=(\S+)", s)), s) for s in lines]


def refusals(run, name, site):
    _, text = load_scrape(run, name)
    got = [v for labels, v in samples(text, REFUSED) if labels.get("signal") == "logs" and labels.get("site") == site]
    if len(got) != 1:
        raise Missing("%d samples of %s for site %s in scrape %s" % (len(got), REFUSED, site, name))
    return int(got[0])


def read_steps(run):
    return [line.split() for line in read(run + "/steps").splitlines()]


def admin_calls(steps):
    """(admin calls, those at or after the first jump)."""
    first = next((i for i, s in enumerate(steps) if s[0] == "jump"), len(steps))
    at = [i for i, s in enumerate(steps) if s[0] == "admin"]
    return len(at), len([i for i in at if i > first])


# --- measure -----------------------------------------------------------------


def measure(leg, run, phases):
    def plain():
        return read(run + "/plain.hash").strip()

    def held():
        return read(run + "/held.hash").strip()

    def expiring():
        return of_kind(keys(run, "expiring"), plain())

    def kept():
        return of_kind(keys(run, "phase-old"), plain()) - expiring()

    def gone(base, name):
        return base - keys(run, name)

    def deleted(name, what):
        return len({k for k in gone(expiring(), name) if kind(k) == what})

    def left(name, file):
        return len(ending(keys(run, name), plain(), file))

    def both(name, file):
        return sum(len(ending(keys(run, name), h, file)) for h in (plain(), held()))

    def held_deleted(name):
        return len(gone(of_kind(keys(run, "written"), held()), name))

    def denied_units():
        lines = log_lines(run, "old-window", PASS_FAILED)
        return len(
            {(f.get("tenant"), f.get("shard")) for f, s in lines if f.get("signal") == "Logs" and "access denied" in s}
        )

    def swept_partial():
        # `retired` counts every outcome of an expired bucket. Swept is the
        # one that deletes the tombstone, and a bucket blocked by the
        # pinned-query window has its own field, so past the horizon the rest
        # is SweptPartial (crates/ravel-maintain/src/scan.rs, the match on
        # RetentionOutcome). A bucket blocked by a catalog HEAD is also in
        # `retired` and has no field in this line; the drill runs with
        # --disable-fold, so there is no HEAD to block one.
        lines = [f for f, _ in log_lines(run, "refused", PASS_DONE) if f.get("tenant") == plain()]
        if not lines:
            raise Missing("refused.log has no completed pass of tenant %s" % plain())
        retired = sum(int(f["retired"]) for f in lines)
        blocked = sum(int(f["blocked_by_pinned_window"]) for f in lines)
        before = ending(keys(run, "phase-old-retention"), plain(), "retire.tmb")
        return retired - blocked - len(gone(before, "phase-upgrade-refused"))

    def failed(names):
        return sum(len(log_lines(run, n, PASS_FAILED)) + len(log_lines(run, n, SWEEP_FAILED)) for n in names)

    def swept_units(name):
        # A sweep that fails before its cidx/ LIST counts no refusal, so a
        # refusal count of 0 means nothing unless every shard's sweep finished.
        lines = log_lines(run, name, SWEEP_DONE)
        return len({(f.get("tenant"), f.get("shard")) for f, _ in lines if f.get("signal") == "Logs"})

    figures = {"admin-calls": lambda: admin_calls(read_steps(run))[0]}
    figures["admin-calls-after-jump"] = lambda: admin_calls(read_steps(run))[1]
    for what in KINDS:
        figures["fixture-" + what] = lambda what=what: len([k for k in expiring() if kind(k) == what])
    figures["fixture-kept"] = lambda: len(kept())
    figures["fixture-held"] = lambda: len(of_kind(keys(run, "written"), held()))
    figures["tombstones-written"] = lambda: both("expiry", "retire.tmb")
    figures["markers-written"] = lambda: both("horizon", "retire.unn")
    for p in phases:
        figures["held-deleted-" + p] = lambda p=p: held_deleted("phase-" + p)
    last = "phase-" + phases[-1]
    figures["kept-deleted"] = lambda: len(gone(kept(), last))

    end = "phase-upgrade-refused" if leg == "walk" else "phase-corrected"
    for what in KINDS:
        figures["deleted-" + what] = lambda what=what: deleted(end, what)
    if leg == "walk":
        figures["old-denied-units"] = denied_units
        figures["old-deleted"] = lambda: len(gone(expiring(), "phase-old-retention"))
        figures["refused-tombstones"] = lambda: left(end, "retire.tmb")
        figures["refused-markers"] = lambda: left(end, "retire.unn")
        figures["refused-swept-partial"] = swept_partial
        for site in ("retention", "sweep"):
            figures["refusals-" + site] = lambda site=site: (
                refusals(run, "refused.after", site) - refusals(run, "refused.before", site)
            )
            figures["returns-refusals-" + site] = lambda site=site: refusals(run, "returns.after", site)
        final, new = "phase-access-returns", ("refused", "returns")
    else:
        final, new = end, ("expiry", "horizon", "window")
        for site in ("retention", "sweep"):
            figures["refusals-" + site] = lambda site=site: sum(refusals(run, n + ".after", site) for n in new)
    figures["end-tombstones"] = lambda: left(final, "retire.tmb")
    figures["end-markers"] = lambda: left(final, "retire.unn")
    figures["new-failed-passes"] = lambda: failed(new)
    figures["new-sweeps-complete"] = lambda: swept_units(new[-1])

    for name, fn in figures.items():
        try:
            print("figure %s %d" % (name, fn()))
        except (Missing, KeyError, ValueError) as e:
            sys.stderr.write("figure %s not measured: %s\n" % (name, e))


# --- the clock ---------------------------------------------------------------


def clocks(run, want, tolerance):
    offset, at = 0, {}
    for s in read_steps(run):
        if s[0] == "jump":
            offset += int(s[2])
        elif s[0] == "proof":
            at[s[1]] = offset
    got = {}
    for line in read(run + "/clock").splitlines():
        step, process, _, moved = line.split()
        got.setdefault((step, process), []).append(int(moved))
    for item in want.split():
        step, processes = item.split(":")
        code, detail = 0, ["offset=%s" % at.get(step)]
        for process in processes.split(","):
            seen = got.get((step, process), [])
            detail.append("%s=%s" % (process, ",".join(map(str, seen)) or "absent"))
            if len(seen) != 1 or step not in at or abs(seen[0] - at[step]) > tolerance:
                code = 1
        print("%d\tclock-%s\t%s" % (code, step, " ".join(detail)))


# --- the alert ---------------------------------------------------------------

SHAPE = re.compile(
    r"sum by \((\w+(?:, ?\w+)*)\) \(increase\((\w+)\[(\d+)([smhd])\]\)\) (>=|<=|==|!=|>|<) (\d+(?:\.\d+)?)"
)
COMPARE = {
    ">": lambda a, b: a > b,
    "<": lambda a, b: a < b,
    ">=": lambda a, b: a >= b,
    "<=": lambda a, b: a <= b,
    "==": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
}


def rule_expr(text, name):
    """The expr of alert NAME in a Prometheus rule file, on one line. Reads
    `expr: X` and a literal block, the two forms the shipped file uses."""
    lines = text.splitlines()
    at = [i for i, s in enumerate(lines) if s.strip() == "- alert: " + name]
    if len(at) != 1:
        raise Missing("%d rules named %s" % (len(at), name))
    dash = len(lines[at[0]]) - len(lines[at[0]].lstrip())
    for i in range(at[0] + 1, len(lines)):
        s = lines[i]
        indent = len(s) - len(s.lstrip())
        if s.strip() and indent <= dash:
            break
        if s.strip().startswith("expr:"):
            value = s.strip()[len("expr:") :].strip()
            if value not in ("|", "|-", ">", ">-"):
                return value
            block = []
            for t in lines[i + 1 :]:
                if t.strip() and len(t) - len(t.lstrip()) <= indent:
                    break
                block.append(t.strip())
            return " ".join(filter(None, block))
    raise Missing("rule %s has no expr" % name)


def evaluate(expr, scrapes, since):
    """(firing groups, group values, scrapes used) of EXPR at the last scrape.
    One shape only, SHAPE. increase() is the last sample minus the first among
    the scrapes inside the window, without Prometheus's extrapolation."""
    m = SHAPE.fullmatch(expr)
    if not m:
        raise Missing("the expression is not one this drill evaluates: %s" % expr)
    labels = [s.strip() for s in m[1].split(",")]
    window = int(m[3]) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m[4]]
    if not scrapes:
        raise Missing("no scrape")
    now = max(t for t, _ in scrapes)
    used = sorted((t, text) for t, text in scrapes if t > now - window and t >= since)
    series = {}
    for _, text in used:
        for found, value in samples(text, m[2]):
            series.setdefault(tuple(sorted(found.items())), []).append(value)
    groups = {}
    for ident, values in series.items():
        if len(values) >= 2:
            group = tuple(dict(ident).get(name, "") for name in labels)
            groups[group] = groups.get(group, 0) + values[-1] - values[0]
    firing = {g for g, v in groups.items() if COMPARE[m[5]](v, float(m[6]))}
    return firing, groups, len(used)


def alert(run, rules, name, names):
    try:
        expr = rule_expr(read(rules), name)
        jumps = [int(s) for s in read(run + "/last-jump").split()]
        scrapes = [load_scrape(run, n) for n in names]
        firing, groups, used = evaluate(expr, scrapes, jumps[-1])
    except (Missing, IndexError) as e:
        print("1\talert\t%s" % e)
        return
    shown = " ".join("%s=%g" % ("/".join(g), v) for g, v in sorted(groups.items()))
    print("%d\talert\tfiring=%d of [%s] scrapes=%d expr=%s" % (0 if firing else 1, len(firing), shown, used, expr))
    with open(run + "/report", "a") as f:
        f.write("figure alert-scrapes %d\n" % used)


def main():
    p = argparse.ArgumentParser(usage=__doc__, add_help=False)
    p.add_argument("command", choices=["write", "clock", "scrape", "tenant", "measure", "clocks", "alert"])
    for flag in ("url", "token", "step", "process", "out", "keys", "leg", "run", "phases", "want", "rules", "name", "scrapes"):
        p.add_argument("--" + flag)
    p.add_argument("--not", dest="other")
    for flag in ("seq", "offset", "after-pass", "tolerance"):
        p.add_argument("--" + flag, type=int)
    a = p.parse_args()
    if a.command == "write":
        write(a.url, a.token, a.seq)
    elif a.command == "clock":
        clock(a.step, a.process, a.url, a.offset)
    elif a.command == "scrape":
        scrape(a.url, a.out, a.after_pass)
    elif a.command == "tenant":
        with open(a.keys) as f:
            print(tenant({line.split("\t")[0] for line in f}, a.other))
    elif a.command == "measure":
        measure(a.leg, a.run, a.phases.split())
    elif a.command == "clocks":
        clocks(a.run, a.want, a.tolerance)
    elif a.command == "alert":
        alert(a.run, a.rules, a.name, a.scrapes.split())


if __name__ == "__main__":
    main()
