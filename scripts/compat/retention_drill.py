#!/usr/bin/env python3
"""Client and judge of the retention upgrade drill
(scripts/compat/retention-upgrade-drill.sh, ADR-5558). Standard library only.

usage:
  retention_drill.py write   --url U --token T --seq N
  retention_drill.py clock   --step S --process P --url U --offset SECONDS
  retention_drill.py scrape  --url U --out F [--after-pass SECONDS | --after-fold SECONDS]
  retention_drill.py tenant  --keys F [--not HASH]
  retention_drill.py measure --leg walk|corrected|walk-fold --run DIR --phases "P ..."
  retention_drill.py clocks  --run DIR --want "STEP:PROCESS,... ..." --tolerance S
  retention_drill.py alert   --run DIR --rules F --name ALERT --scrapes "NAME ..."

write    one strict OTLP log record; prints the commit token.
clock    prints "<step> <process> <offset> <moved>": moved is the Date header
         of U's answer minus this process's own time. Run it on the real clock.
scrape   saves /metrics under a first line "# at <Date header, Unix time>".
         With --after-pass, first waits that long for the maintain loop to
         stamp a completed pass. With --after-fold, for a completed fold of
         the logs signal and then a pass that started after it.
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
LAST_FOLD = "ravel_catalog_fold_last_success_timestamp_seconds"
PASS_DONE = "maintenance: retention + compaction pass complete"
PASS_FAILED = "maintenance: retention/compaction pass failed"
# The shard sweep, the idempotency-marker sweep and the unreferenced-catalog
# sweep each log their failure with these words.
SWEEP_FAILED = "sweep pass failed"
SWEEP_DONE = "maintenance: sweep pass complete"
FOLD_DONE = "catalog fold complete"
# services/ravel-server/src/fold.rs: a tenant's fold failed, the cycle failed
# before any tenant, the loop panicked or died; compat.rs fold_compat_gate: the
# fold was refused.
FOLD_FAILED = (
    "catalog fold failed",
    "catalog fold: tenant discovery failed",
    "catalog fold: loop task",
    "catalog fold refused",
)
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


def scrape(url, out, after_pass, after_fold=None):
    wait = after_pass or after_fold or 0
    deadline = time.monotonic() + wait
    # The stamps of the passes seen since the fold. The pass that was running
    # when it completed gives the second, so the third started after it.
    cycles = set()
    while True:
        resp, body = call(url + "/metrics")
        if resp.status != 200:
            raise SystemExit("/metrics answered %d" % resp.status)
        text = body.decode()
        done = [v for labels, v in samples(text, LAST_CYCLE)]
        if after_fold is not None:
            folded = [v for labels, v in samples(text, LAST_FOLD) if labels.get("signal") == "logs"]
            if done and folded and max(folded) > 0:
                cycles.add(max(done))
            if len(cycles) >= 3:
                break
        elif after_pass is None or (done and max(done) > 0):
            break
        if time.monotonic() > deadline:
            raise SystemExit("no maintenance pass%s completed in %d s" % (" after a fold" if after_fold else "", wait))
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


def bucket_of(key):
    """(shard, hour) of a key under c/, l1/ or maint/unn/, or None."""
    m = re.fullmatch(r"t/[0-9a-f]{32}/l/(?:c|l1|maint/unn)/(\d+)/([^/]+)/[^/]+", key)
    return (m[1], m[2]) if m else None


def by_bucket(objects):
    """{(shard, hour): its objects}. A data object's key holds no hour, so it
    goes to the bucket of the commit record it shares its name with."""
    found = {}
    for k in objects:
        if kind(k) != "data-objects":
            found.setdefault(bucket_of(k), set()).add(k)
    commits = {k.rsplit("/", 1)[-1][: -len(".cmt")]: bucket_of(k) for k in objects if kind(k) == "commit-records"}
    for k in objects:
        if kind(k) == "data-objects":
            owner = [b for stem, b in commits.items() if k.rsplit("/", 1)[-1].startswith(stem + ".")]
            if len(owner) != 1:
                raise Missing("%d commit records name %s" % (len(owner), k))
            found[owner[0]].add(k)
    return found


def head(run, name, hash_):
    """{snapshot part: the data keys its entries name} of one HEAD reading, the
    output of `ravel-cli catalog inspect --entries`
    (services/ravel-cli/src/catalog.rs render_inspect_with_entries). An absent
    HEAD, another tenant's, or fewer parts or entries than it states is Missing,
    never a HEAD that names nothing."""
    text = read("%s/head.%s" % (run, name))
    count = re.search(r"^parts: (\d+)$", text, re.M)
    if not count:
        raise Missing("head.%s shows no HEAD: %s" % (name, " ".join(text.split())[:200]))
    parts, stated, entries = {}, 0, None
    for line in text.splitlines():
        if m := re.match(r"\s*part\[\d+\] .*?\bkey=(\S+)", line):
            entries = parts.setdefault(m[1], set())
        elif m := re.match(r"\s*entries \(decoded\): (\d+)", line):
            stated += int(m[1])
        elif (m := re.match(r"\s*entry\[\d+\] .*?\bkey=(\S+)", line)) and entries is not None:
            entries.add(m[1])
    named = [k for keys_ in parts.values() for k in keys_]
    if len(parts) != int(count[1]) or len(named) != stated:
        raise Missing("head.%s: %d of %s parts, %d of %d entries" % (name, len(parts), count[1], len(named), stated))
    if not all(k.startswith("t/%s/" % hash_) for k in [*parts, *named]):
        raise Missing("head.%s names a key outside tenant %s" % (name, hash_))
    return parts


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
        # `retired` and has no field in this line; the walk leg runs with
        # --disable-fold, so there is no HEAD to block one. The walk-fold leg
        # has a HEAD and does not use this figure: see emptied and unaccounted.
        lines = [f for f, _ in log_lines(run, "refused", PASS_DONE) if f.get("tenant") == plain()]
        if not lines:
            raise Missing("refused.log has no completed pass of tenant %s" % plain())
        retired = sum(int(f["retired"]) for f in lines)
        blocked = sum(int(f["blocked_by_pinned_window"]) for f in lines)
        before = ending(keys(run, "phase-old-retention"), plain(), "retire.tmb")
        return retired - blocked - len(gone(before, "phase-upgrade-refused"))

    def failed(names):
        return sum(len(log_lines(run, n, m)) for n in names for m in (PASS_FAILED, SWEEP_FAILED, *FOLD_FAILED))

    def swept_units(name):
        # A sweep that fails before its cidx/ LIST counts no refusal, so a
        # refusal count of 0 means nothing unless every shard's sweep finished.
        lines = log_lines(run, name, SWEEP_DONE)
        return len({(f.get("tenant"), f.get("shard")) for f, _ in lines if f.get("signal") == "Logs"})

    # walk-fold. Source of each: the listings (emptied, blocked_deleted,
    # blocked_markers), the HEAD readings (named, head_buckets, parts_left), the
    # pass line and a listing (unaccounted), the fold line (folds).

    def named(name, hash_):
        return set().union(*head(run, name, hash_).values())

    def head_buckets(name):
        got = named(name, plain())
        return {b for b, objects in by_bucket(expiring()).items() if objects & got}

    def emptied(name):
        """Expired buckets whose tombstone is there and whose objects are gone."""
        listing = keys(run, name)
        tombs = {bucket_of(k) for k in ending(listing, plain(), "retire.tmb")}
        return len([b for b, objects in by_bucket(expiring()).items() if b in tombs and not objects & listing])

    def unaccounted(process, listing):
        """Expired buckets the first pass of a process left alone for a reason
        its line does not name. `retired` counts every expired bucket, whatever
        came of it; one held by the pinned-query window has a field, and one
        swept has lost its objects. Past the protection horizon what is left is
        blocked by HEAD, named or unreadable."""
        first = {}
        for f, _ in log_lines(run, process, PASS_DONE):
            if f.get("tenant") == plain() and f.get("signal") == "Logs":
                first.setdefault(f["shard"], f)
        if not first:
            raise Missing("%s.log has no completed logs pass of tenant %s" % (process, plain()))
        retired = sum(int(f["retired"]) for f in first.values())
        pinned = sum(int(f["blocked_by_pinned_window"]) for f in first.values())
        return retired - pinned - emptied(listing)

    def blocked_deleted():
        return len(expiring() & keys(run, "phase-upgrade-refused") - keys(run, "blocked"))

    def blocked_markers():
        marked = {bucket_of(k) for k in ending(keys(run, "blocked"), plain(), "retire.unn")}
        return len(marked & head_buckets("blocked.plain"))

    def folds(process):
        lines = [f for f, _ in log_lines(run, process, FOLD_DONE) if f.get("tenant") == plain()]
        return len([f for f in lines if f.get("signal") == "Logs" and f.get("no_op") == "false"])

    def parts_left(readings, name):
        stale = {
            part
            for r in readings
            for part, objects in head(run, r + ".plain", plain()).items()
            if objects & expiring()
        }
        if not stale:
            raise Missing("no HEAD reading names an expired object")
        return len(stale & keys(run, name))

    def under(listing, rest):
        return len([k for k in keys(run, listing) for h in (plain(), held()) if k.startswith("t/%s/%s" % (h, rest))])

    fold = leg == "walk-fold"
    figures = {"admin-calls": lambda: admin_calls(read_steps(run))[0]}
    figures["admin-calls-after-jump"] = lambda: admin_calls(read_steps(run))[1]
    for what in KINDS:
        figures["fixture-" + what] = lambda what=what: len([k for k in expiring() if kind(k) == what])
    figures["fixture-kept"] = lambda: len(kept())
    figures["fixture-held"] = lambda: len(of_kind(keys(run, "written"), held()))
    if fold:
        figures["head-exists"] = lambda: under("phase-old", "catalog/l/HEAD")
        figures["head-names-expiring"] = lambda: len(named("old.plain", plain()) & expiring())
        figures["head-names-held"] = lambda: len(named("old.held", held()) & keys(run, "written"))
    # In walk-fold the last tombstone comes one step later.
    figures["tombstones-written"] = lambda: both("horizon" if fold else "expiry", "retire.tmb")
    figures["markers-written"] = lambda: both("horizon", "retire.unn")
    for p in phases:
        figures["held-deleted-" + p] = lambda p=p: held_deleted("phase-" + p)
    last = "phase-" + phases[-1]
    figures["kept-deleted"] = lambda: len(gone(kept(), last))

    end = {"walk": "phase-upgrade-refused", "walk-fold": "phase-head-blocked"}.get(leg, "phase-corrected")
    for what in KINDS:
        figures["deleted-" + what] = lambda what=what: deleted(end, what)
    if leg != "corrected":
        figures["old-denied-units"] = denied_units
        figures["old-deleted"] = lambda: len(gone(expiring(), "phase-old-retention"))
        figures["refused-tombstones"] = lambda: left(end, "retire.tmb")
        figures["refused-markers"] = lambda: left(end, "retire.unn")
        if not fold:
            figures["refused-swept-partial"] = swept_partial
        for site in ("retention", "sweep"):
            figures["refusals-" + site] = lambda site=site: (
                refusals(run, "refused.after", site) - refusals(run, "refused.before", site)
            )
            figures["returns-refusals-" + site] = lambda site=site: refusals(run, "returns.after", site)
        final, new = "phase-access-returns", ("refused", "returns")
        if fold:
            new = ("refused", "blocked", "blocked-window", "returns")
            figures["upgrade-head-buckets"] = lambda: len(head_buckets("upgrade.plain"))
            figures["refused-emptied"] = lambda: emptied("phase-upgrade-refused")
            figures["blocked-head-buckets"] = lambda: len(head_buckets("blocked.plain"))
            figures["blocked-by-head"] = lambda: unaccounted("blocked", "blocked")
            figures["blocked-deleted"] = blocked_deleted
            figures["blocked-markers"] = blocked_markers
            figures["cleared-folds"] = lambda: folds("blocked")
            figures["cleared-head-buckets"] = lambda: len(head_buckets("cleared.plain"))
            figures["cleared-markers"] = lambda: left("cleared", "retire.unn")
            figures["last-emptied"] = lambda: emptied(end)
            figures["last-blocked"] = lambda: unaccounted("blocked-window", end)
            figures["end-head-expired"] = lambda: len(named("end.plain", plain()) & expiring())
            figures["end-head-kept"] = lambda: len(named("end.plain", plain()) & kept())
            readings = ("superseded", "old", "expiry", "upgrade", "blocked")
            figures["catalog-parts-left"] = lambda: parts_left(readings, final)
            figures["catalog-index-objects"] = lambda: under(final, "catalog/l/idx/")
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
        # The last jump before the scrapes: a leg may move the clock after them.
        newest = max((t for t, _ in scrapes), default=0)
        firing, groups, used = evaluate(expr, scrapes, [j for j in jumps if j <= newest][-1])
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
    for flag in ("seq", "offset", "after-pass", "after-fold", "tolerance"):
        p.add_argument("--" + flag, type=int)
    a = p.parse_args()
    if a.command == "write":
        write(a.url, a.token, a.seq)
    elif a.command == "clock":
        clock(a.step, a.process, a.url, a.offset)
    elif a.command == "scrape":
        scrape(a.url, a.out, a.after_pass, a.after_fold)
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
