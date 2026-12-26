#!/usr/bin/env python3
"""Writer, reader and judge of the acknowledgement upgrade drill
(scripts/compat/ack-upgrade-drill.sh, ADR-5479 decision 6). Standard library
only.

usage:
  ack_drill.py old    --url U --records F --each N
  ack_drill.py stream --url U --records F --secs S --kill-pid P --kill-on MODE
                      [--workers N]
  ack_drill.py read   --url U --out F --gap S [--rounds N]
  ack_drill.py judge  --leg LEG --old F --new F --reads F --window S --classes F

old     N requests per signal naming strict and N naming nothing.
stream  the same for nothing, strict and buffered, continuously, from N
        threads for each signal and header. After S seconds the first
        acknowledgement naming MODE ("buffered", or "any") SIGKILLs process
        group P, from the thread that received it.
read    count the rows of every id of the last six hours through
        POST /api/v1/sql, until two reads S seconds apart agree.
judge   print "<0|1>\\t<row>\\t<detail>" per rule, and write each id's class.

Every request carries one row, whose unique id is in the row, and is sent
once: nothing here retries. Records are JSON lines, one per event:
  sent   written before the connection is opened
  out    the whole request went to an open connection, stamped out_ns
  done   any HTTP response, stamped acked_ns once its body was read in full
  error  no response
  kill   the SIGKILL, stamped just before it was sent
  dead   the killed server's port refused a connection
"""

import argparse
import hashlib
import http.client
import json
import os
import signal
import socket
import sys
import threading
import time
import urllib.parse

sys.dont_write_bytecode = True
import drill_payload as pb  # noqa: E402

SIGNALS = ("metrics", "logs", "traces")
OLD_ASKED = ("strict", "none")
NEW_ASKED = ("none", "strict", "buffered")
AUTH = {"authorization": "Bearer demo-token"}
QUERIES = {
    "metrics": "SELECT label(labels, 'drill_id') AS id, count(*) AS n FROM samples "
    "WHERE label(labels, '__name__') = 'drill_ack' GROUP BY label(labels, 'drill_id')",
    "logs": "SELECT body AS id, count(*) AS n FROM logs GROUP BY body",
    "traces": "SELECT name AS id, count(*) AS n FROM spans GROUP BY name",
}
# The endpoint reads one hour unless told otherwise, and phases run by hand
# can be further apart than that.
READ_BACK_S = 6 * 3600

_WALL0, _MONO0 = time.time_ns(), time.monotonic_ns()


def now_ns():
    """Wall time that a clock step during the run cannot move."""
    return _WALL0 + time.monotonic_ns() - _MONO0


def payload(sig, rid, ts):
    res, scope = pb.resource("ack-drill"), pb.SCOPE
    if sig == "metrics":
        point = pb.f_bytes(7, pb.kv("drill_id", rid)) + pb.f_fixed64(3, ts) + pb.f_double(4, 1.0)
        item = pb.f_str(1, "drill_ack") + pb.f_bytes(5, pb.f_bytes(1, point))
    elif sig == "logs":
        item = pb.f_fixed64(1, ts) + pb.f_fixed64(11, ts) + pb.f_varint(2, 9)
        item += pb.f_bytes(5, pb.f_str(1, rid))
    else:
        digest = hashlib.sha256(rid.encode()).digest()
        item = pb.f_bytes(1, digest[:16]) + pb.f_bytes(2, digest[16:24]) + pb.f_str(5, rid)
        item += pb.f_varint(6, 2) + pb.f_fixed64(7, ts - 1_000_000) + pb.f_fixed64(8, ts)
    return pb.f_bytes(1, res + pb.f_bytes(2, scope + pb.f_bytes(2, item)))


class Records:
    def __init__(self, name):
        self.fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_APPEND, 0o644)
        self.lock = threading.Lock()

    def add(self, **event):
        line = (json.dumps(event, sort_keys=True) + "\n").encode()
        with self.lock:
            os.write(self.fd, line)


def load(name):
    """Events of a record file. A torn last line is dropped and counted; a bad
    line anywhere else is an error, since no interrupted append leaves one."""
    with open(name, "rb") as f:
        lines = f.read().split(b"\n")
    events, torn = [], 0
    for i, line in enumerate(lines):
        if not line:
            continue
        try:
            events.append(json.loads(line))
        except ValueError:
            if i != len(lines) - 1:
                raise SystemExit("%s:%d: unreadable record" % (name, i + 1))
            torn = 1
    return events, torn


def connect(url, timeout):
    u = urllib.parse.urlparse(url)
    return http.client.HTTPConnection(u.hostname, u.port, timeout=timeout)


def export(url, records, sig, asked, rid, on_ack=None):
    headers = dict(AUTH, **{"content-type": "application/x-protobuf"})
    if asked != "none":
        headers["x-ravel-ingest-mode"] = asked
    base = {"id": rid, "signal": sig, "asked": asked, "sent_ns": now_ns()}
    body = payload(sig, rid, base["sent_ns"])
    records.add(ev="sent", **base)
    conn = connect(url, 60)
    try:
        conn.request("POST", "/v1/" + sig, body=body, headers=headers)
        records.add(ev="out", out_ns=now_ns(), **base)
        resp = conn.getresponse()
        answer = resp.read()
        acked_ns = now_ns()
    except (OSError, http.client.HTTPException) as e:
        records.add(ev="error", failed_ns=now_ns(), error=repr(e), **base)
        return
    finally:
        conn.close()
    done = dict(
        base,
        ev="done",
        code=resp.status,
        mode=resp.getheader("x-ravel-effective-ingest-mode"),
        token=resp.getheader("x-ravel-commit-token"),
        # An OTLP full success is an empty message; anything else in a 2xx is
        # a partial success, which did not accept this request's one row.
        partial=bool(answer) and 200 <= resp.status < 300,
        acked_ns=acked_ns,
    )
    if on_ack and acknowledged(done):
        on_ack(done)
    records.add(**done)


def acknowledged(e):
    return e["ev"] == "done" and 200 <= e["code"] < 300 and not e["partial"]


def run_workers(asked_kinds, target, each=1):
    threads = [threading.Thread(target=target, args=(s, a, w)) for s in SIGNALS for a in asked_kinds for w in range(each)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def cmd_old(a):
    records, nonce = Records(a.records), os.urandom(4).hex()

    def work(sig, asked, _):
        for n in range(a.each):
            export(a.url, records, sig, asked, "old-%s-%s-%s-%d" % (nonce, sig, asked, n))

    run_workers(OLD_ASKED, work)
    return 0


def cmd_stream(a):
    records, nonce = Records(a.records), os.urandom(4).hex()
    begin, killed, lock = time.monotonic(), threading.Event(), threading.Lock()

    def on_ack(done):
        if time.monotonic() - begin < a.secs or a.kill_on not in ("any", done["mode"]):
            return
        with lock:
            if killed.is_set():
                return
            kill_ns = now_ns()
            os.killpg(a.kill_pid, signal.SIGKILL)
            killed.set()
        records.add(ev="kill", kill_ns=kill_ns, after_id=done["id"], after_mode=done["mode"])

    def work(sig, asked, n):
        while not killed.is_set():
            if time.monotonic() - begin > a.secs + 60:
                return
            export(a.url, records, sig, asked, "new-%s-%s-%s-%d" % (nonce, sig, asked, n), on_ack)
            n += a.workers
            killed.wait(0.2)

    run_workers(NEW_ASKED, work, a.workers)
    if not killed.is_set():
        sys.stderr.write("no acknowledgement naming %s arrived to kill at\n" % a.kill_on)
        return 1
    u = urllib.parse.urlparse(a.url)
    for _ in range(100):
        try:
            socket.create_connection((u.hostname, u.port), 1).close()
        except ConnectionRefusedError:
            records.add(ev="dead", dead_ns=now_ns())
            return 0
        except OSError:
            pass
        time.sleep(0.1)
    sys.stderr.write("the server's port still answers after SIGKILL\n")
    return 1


def read_signal(url, sig):
    conn = connect(url, 120)
    try:
        body = json.dumps({"query": QUERIES[sig], "start": now_ns() / 1e9 - READ_BACK_S})
        conn.request("POST", "/api/v1/sql", body, dict(AUTH, **{"content-type": "application/json"}))
        resp = conn.getresponse()
        raw = resp.read()
    finally:
        conn.close()
    if resp.status != 200:
        raise SystemExit("read %s: HTTP %d %s" % (sig, resp.status, raw[:300]))
    doc = json.loads(raw)
    if doc.get("status") != "success" or doc.get("warnings"):
        raise SystemExit("read %s: not a complete answer: %s" % (sig, raw[:300]))
    counts = {}
    for rid, n in doc["data"]["rows"]:
        counts[rid] = counts.get(rid, 0) + int(n)
    return counts


def cmd_read(a):
    rounds = []
    for i in range(a.rounds):
        if i:
            time.sleep(a.gap)
        rounds.append({"at_ns": now_ns(), "ids": {s: read_signal(a.url, s) for s in SIGNALS}})
        with open(a.out + ".tmp", "w") as f:
            json.dump(rounds, f)
        os.replace(a.out + ".tmp", a.out)
        print("read %d: %s" % (i, " ".join("%s=%d" % (s, len(rounds[i]["ids"][s])) for s in SIGNALS)))
        if i and rounds[-1]["ids"] == rounds[-2]["ids"]:
            return 0
    sys.stderr.write("no two consecutive reads agreed in %d\n" % a.rounds)
    return 1


def ack_mode(e, old_ids):
    """strict or buffered, from what the caller was told; None when it was
    told neither. 0.38.1 names no mode, and its every success is strict."""
    if e["id"] in old_ids or e["token"] or e["mode"] == "strict":
        return "strict"
    return e["mode"] if e["mode"] == "buffered" else None


def some(ids):
    ids = sorted(ids)
    return " ids=" + ",".join(ids[:5]) + (",..." if len(ids) > 5 else "") if ids else ""


def judge(leg, old, new, rounds, window_ns):
    """The rows of one leg as (code, name, detail), and each id's class."""
    rows, classes = [], []

    def row(name, good, detail):
        rows.append((0 if good else 1, name, detail))

    old_acks = [e for e in old if acknowledged(e)]
    new_acks = [e for e in new if acknowledged(e)]
    acks, old_ids = old_acks + new_acks, {e["id"] for e in old_acks}
    kills = [e for e in new if e["ev"] == "kill"]
    dead = [e for e in new if e["ev"] == "dead"]
    kill_ns = kills[0]["kill_ns"] if len(kills) == 1 else None
    last = rounds[-1]["ids"] if rounds else {}
    stored = {(s, rid): n for s in last for rid, n in last[s].items()}

    def count(e):
        return stored.get((e["signal"], e["id"]), 0)

    def age(e):
        return kill_ns - e["acked_ns"] if kill_ns is not None else None

    for e in acks:
        mode, n = ack_mode(e, old_ids), count(e)
        if n == 1:
            cls = "present"
        elif n > 1:
            cls = "stored-twice"
        elif mode == "buffered" and age(e) is not None and age(e) <= window_ns:
            cls = "missing-buffered-in-window"
        else:
            cls = "missing-%s" % (mode or "unnamed")
        classes.append((e["id"], e["signal"], e["asked"], mode or "-", e["acked_ns"], n, cls))

    no_token = [e["id"] for e in old_acks if not e["token"]]
    row("old-tokens", old_acks and not no_token, "acknowledged=%d without_token=%d%s" % (len(old_acks), len(no_token), some(no_token)))

    uncovered = []
    for name, group, kinds in (("old", old_acks, OLD_ASKED), ("new", new_acks, NEW_ASKED)):
        seen = {(e["signal"], e["asked"]) for e in group}
        uncovered += ["%s/%s/%s" % (name, s, k) for s in SIGNALS for k in kinds if (s, k) not in seen]
    answers = [e for e in old + new if e["ev"] == "done"]
    partial = [e["id"] for e in answers if e["partial"]]
    refused = sum(1 for e in answers if not 200 <= e["code"] < 300)
    row(
        "coverage",
        not uncovered and not partial,
        "old=%d new=%d refused=%d partial=%d%s" % (len(old_acks), len(new_acks), refused, len(partial), "".join(" none:" + u for u in uncovered)),
    )

    on_ack = bool(kills) and any(e["id"] == kills[0]["after_id"] for e in new_acks)
    row("kill", len(kills) == 1 and len(dead) == 1 and on_ack, "kills=%d port_closed=%d at_acknowledgement=%s" % (len(kills), len(dead), on_ack))

    if leg == "default":
        headerless = [e for e in new_acks if e["asked"] == "none"]
        wrong = [e["id"] for e in headerless if e["mode"] != "buffered"]
        row("headerless-buffered", headerless and not wrong, "headerless=%d not_buffered=%d%s" % (len(headerless), len(wrong), some(wrong)))
        named = [e for e in new_acks if e["asked"] != "none"]
        wrong = [e["id"] for e in named if e["mode"] != e["asked"]]
        row("named-mode-kept", named and not wrong, "named=%d answered_other=%d%s" % (len(named), len(wrong), some(wrong)))
        strict = [e for e in acks if ack_mode(e, old_ids) == "strict"]
        gone = [e["id"] for e in strict if count(e) == 0]
        row("strict-present", strict and not gone, "strict=%d missing=%d%s" % (len(strict), len(gone), some(gone)))

        missing = [e for e in new_acks if count(e) == 0 and ack_mode(e, old_ids) != "strict"]
        buffered = [e for e in new_acks if ack_mode(e, old_ids) == "buffered"]
        if kill_ns is None:
            row("missing-in-window", False, "no single kill to measure from")
        else:
            bad = [e["id"] for e in missing if ack_mode(e, old_ids) != "buffered" or age(e) > window_ns]
            # Ids older than the window are the ones this rule can fail on.
            older = [e for e in buffered if age(e) > window_ns]
            oldest = max(missing, key=age, default=None)
            row(
                "missing-in-window",
                older and not bad,
                "buffered=%d missing=%d oldest_missing=%s window_s=%d older_than_window=%d outside=%d%s"
                % (
                    len(buffered),
                    len(missing),
                    "%s@%.3fs" % (oldest["id"], age(oldest) / 1e9) if oldest else "none",
                    window_ns // 10**9,
                    len(older),
                    len(bad),
                    some(bad),
                ),
            )
        lost = [e for e in missing if ack_mode(e, old_ids) == "buffered"]
        row("vacuous", lost, "buffered_missing=%d%s" % (len(lost), "" if lost else " vacuous: the kill lost no buffered row, so the leg proves nothing"))
    else:
        wrong = [e["id"] for e in new_acks if e["mode"] != "strict"]
        row("all-strict", new_acks and not wrong, "acknowledged=%d not_strict=%d%s" % (len(new_acks), len(wrong), some(wrong)))
        gone = [e["id"] for e in acks if count(e) == 0]
        row("acknowledged-present", acks and not gone, "acknowledged=%d missing=%d%s" % (len(acks), len(gone), some(gone)))

        answered = {e["id"] for e in answers}
        failed = {e["id"]: e["failed_ns"] for e in new if e["ev"] == "error"}
        # From "out", not "sent": a dead server's refused connection has a
        # "sent" too, and was never in flight.
        flying = [
            e
            for e in new
            if e["ev"] == "out" and kill_ns is not None and e["out_ns"] <= kill_ns
            and e["id"] not in answered and failed.get(e["id"], kill_ns) >= kill_ns
        ]
        row(
            "vacuous",
            flying,
            "in_flight=%d of_which_stored=%d%s" % (len(flying), sum(1 for e in flying if count(e)), "" if flying else " vacuous: no request was unacknowledged at the kill, so the leg proves nothing"),
        )

    twice = [rid for (_, rid), n in stored.items() if n > 1]
    known = {(e["signal"], e["id"]) for e in old + new if "id" in e}
    unknown = [rid for k, rid in ((k, k[1]) for k in stored) if k not in known]
    row(
        "stored-once",
        stored and not twice and not unknown,
        "ids=%d twice=%d unknown=%d%s (metrics duplicates collapse at query time and are not seen here)" % (len(stored), len(twice), len(unknown), some(twice + unknown)),
    )

    settled, gap = False, 0.0
    if len(rounds) >= 2:
        gap = (rounds[-1]["at_ns"] - rounds[-2]["at_ns"]) / 1e9
        settled = rounds[-1]["ids"] == rounds[-2]["ids"] and set(last) == set(SIGNALS) and gap * 1e9 >= window_ns
    row("reads-settled", settled, "reads=%d last_gap_s=%.1f" % (len(rounds), gap))
    return rows, classes


def cmd_judge(a):
    (old, torn_old), (new, torn_new) = load(a.old), load(a.new)
    with open(a.reads) as f:
        rounds = json.load(f)
    rows, classes = judge(a.leg, old, new, rounds, int(a.window * 1e9))
    with open(a.classes, "w") as f:
        for c in classes:
            f.write("\t".join(str(x) for x in c) + "\n")
    sys.stderr.write("torn record lines dropped: old=%d new=%d\n" % (torn_old, torn_new))
    for r in rows:
        print("%d\t%s\t%s" % r)
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("old")
    c.add_argument("--url", required=True)
    c.add_argument("--records", required=True)
    c.add_argument("--each", type=int, required=True)
    c = sub.add_parser("stream")
    c.add_argument("--url", required=True)
    c.add_argument("--records", required=True)
    c.add_argument("--secs", type=float, required=True)
    c.add_argument("--kill-pid", type=int, required=True)
    c.add_argument("--kill-on", choices=("buffered", "any"), required=True)
    c.add_argument("--workers", type=int, default=1)
    c = sub.add_parser("read")
    c.add_argument("--url", required=True)
    c.add_argument("--out", required=True)
    c.add_argument("--gap", type=float, required=True)
    c.add_argument("--rounds", type=int, default=5)
    c = sub.add_parser("judge")
    c.add_argument("--leg", choices=("default", "required"), required=True)
    for name in ("--old", "--new", "--reads", "--classes"):
        c.add_argument(name, required=True)
    c.add_argument("--window", type=float, required=True)
    a = p.parse_args()
    return {"old": cmd_old, "stream": cmd_stream, "read": cmd_read, "judge": cmd_judge}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
