#!/usr/bin/env python3
"""Client and judge of scripts/bench/cost-ledger-run.sh (issue #5663, ADR-5559
decisions 7 and 8). Standard library only.

usage:
  cost_ledger_run.py send    --url U --token-file F --requests N --records N
                             --services N --series N --interval-ms N
                             --window-max S --out client.tsv
                             [--body-words N] [--pod-hex N]
  cost_ledger_run.py query   --url U --token-file F --rounds N --rows N
                             --series N --out client.tsv
  cost_ledger_run.py scrape  --url U --out F
  cost_ledger_run.py wait    --url U --for flushed --timeout S
  cost_ledger_run.py wait    --url U --for background --since F --timeout S
  cost_ledger_run.py wait    --url U --for sealed --since F --hour-end T
                             --shards N --out DIR --timeout S
  cost_ledger_run.py hour    --now T --need S
  cost_ledger_run.py bill    --started T --ended T
  cost_ledger_run.py tenant  --scrape F
  cost_ledger_run.py judge   --run DIR
  cost_ledger_run.py economics    --run DIR
  cost_ledger_run.py contributors --run DIR
  cost_ledger_run.py periods --from T --to T

send    N OTLP log requests and N OTLP metric requests, in turn, one pair every
         interval-ms, with no ingest-mode header. Stops at the first request
         that is not acknowledged in full. --body-words is the length of a log
         body, --pod-hex the length of a further label of each metric series.
query    the queries of QUERIES, N rounds, each checked against its answer.
wait     flushed: until no acknowledged log or metric row is only in memory.
         background: until two maintenance passes, and two catalog folds each of
         the logs and the metrics of this run's tenant, ended after the scrape F.
         The first of two may have been running at that scrape; the second was
         not. The class Background says how /metrics shows it.
         sealed: until the ingest hour that ended at T is merged and folded, and
         one more maintenance pass and one more fold of each signal have ended.
         The class SealedHour says how /metrics shows it. Writes the scrapes the
         judge reads to DIR, and last.prom when it gives up.
hour     "WAIT END": the seconds to wait from T until an hour has S seconds left,
         0 when this one has, and the end of the hour that then runs.
bill     the lines "bill from:" and "bill to:" of run.txt: the whole UTC hours
         that hold both times, the end exclusive.
tenant   the one tenant hash in the admission counters of a scrape.
judge    reads DIR/expected.tsv and the files of the run, writes DIR/judged.md
         and exits 1 unless every figure of expected.tsv was found exactly once
         and is inside its band.
economics
         reads DIR/ledger.json, DIR/run.txt and DIR/before.prom, and
         DIR/ledger-region.json when DIR has a profile-region.toml. Writes
         DIR/economics.md and DIR/economics.json: figures that follow from the
         ledger, each with a band, and the tables of the cost guide at each
         profile. Exits 1 unless every figure is there once and in its band.
contributors
         the requests of the first scrape, by request tier, as
         --bill-contributor arguments of ravel-cli cost ledger.
periods  the billing months (YYYY-MM) that hold the hours from T to T, the end
         exclusive.

Exit: 0 done, 1 refused or failed, 2 or 64 bad usage.
"""

import argparse
import datetime
import hashlib
import http.client
import itertools
import json
import os
import random
import re
import sys
import time
import urllib.parse

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "compat"))
from drill_payload import f_bytes, f_double, f_fixed64, f_str, f_varint, kv, resource  # noqa: E402

GAUGE = "cost_ledger_gauge"
REGIONS = 5
SIGNALS = ("logs", "metrics")
UNWRITTEN = "ravel_ingest_acknowledged_rows_unwritten"
LAST_PASS = "ravel_maintain_last_cycle_completed_timestamp_seconds"
FOLDS = "ravel_catalog_fold_cycles_total"
FOLDS_FAILED = "ravel_catalog_fold_failures_total"
FOLD_LOOP_RESTARTS = "ravel_catalog_fold_loop_restarts_total"
REFUSED = "ravel_compat_publish_refused_total"
MAINTAINED = "ravel_maintain_tenants_maintained"
NOT_DISCOVERED = "ravel_maintain_tenant_discovery_failures_total"
NOT_HELD = "ravel_maintain_legal_hold_refresh_failures_total"
NOT_SCANNED = "ravel_maintain_units_scan_failed"
ACKS = "ravel_ingest_acknowledgements_total"
CALLS = "ravel_store_calls_total"
ADMITTED = "ravel_admission_admitted_total"
# Every op of the store families; a scrape has a series for each, zeros included.
OPS = ("put", "get", "head", "list", "list_delimited", "delete")
# The signals that have a maintenance unit and a fold loop, sent or not.
LOOPS = (*SIGNALS, "spans")
MERGED = "ravel_maintain_hour_publish_lag_seconds_count"
DISCOVERED = "ravel_maintain_tenants_discovered"
CACHE_HITS = "ravel_catalog_record_cache_hits_total"
CACHE_MISSES = "ravel_catalog_record_cache_misses_total"
STORE_BYTES = "ravel_store_bytes_total"
SEALED_MODE = "sealed-hour"
# The objects the scrubber checked, on a worker of the CPU gate or inline.
SCRUBBED = ("ravel_cpu_gate_jobs_total", "ravel_cpu_gate_inline_total")
# The shipped interval of maintenance and fold, the least time between the end of
# a pass and the start of the next full one.
INTERVAL_S = 300
# An hour is sealed for the fold this long after its end: max_flush_lifetime 1 h,
# clock_skew_allowance 5 min and fold_safety_margin 15 min (sealed_watermark_hour
# in crates/ravel-catalog/src/fold.rs).
FOLD_SEALED_S = 4800
# The scrubber lists before the first object of a tick and after the last one. No
# object is checked then, so a pass counts as free of it only with this many
# seconds without a checked object on both sides. That it is enough is predicted:
# the 16 objects of a tick in run 53269771381 took 16 s together.
SCRUB_REST_S = 30

SCOPE = f_bytes(1, f_str(1, "ravel-cost-ledger-run"))
WORDS = (
    "accepted allocated batch cache checkout client closed connection customer "
    "deadline dispatch expired gateway handler inventory invoice latency lookup "
    "partition payment queue rejected replica request response retry session "
    "shipment socket timeout token upstream user worker"
).split()


def die(message):
    sys.stderr.write("cost_ledger_run.py: %s\n" % message)
    raise SystemExit(1)


# --- payloads ----------------------------------------------------------------


def logs_body(seq, records, services, now_ns, rng, words=12):
    """One export: `records` records spread over `services` resources, so over
    as many log streams. Every record has a timestamp of its own."""
    out = []
    for service in range(services):
        rows = []
        for n in range(service, records, services):
            ts = now_ns + n
            text = "%s id=%016x took=%dms" % (
                " ".join(rng.choices(WORDS, k=words)),
                rng.getrandbits(64),
                rng.randrange(5000),
            )
            rows.append(
                f_bytes(
                    2,
                    f_fixed64(1, ts)
                    + f_fixed64(11, ts)
                    + f_varint(2, 9)
                    + f_str(3, "INFO")
                    + f_bytes(5, f_str(1, text))
                    + f_bytes(6, kv("http.route", "/api/%d" % rng.randrange(20)))
                    + f_bytes(6, kv("request", str(seq))),
                )
            )
        out.append(f_bytes(1, resource("cost-ledger-%02d" % service) + f_bytes(2, SCOPE + b"".join(rows))))
    return b"".join(out)


def metrics_body(series, now_ns, rng, pod_hex=0):
    """One export: one gauge, one point for each of `series` label sets. With
    `pod_hex`, each set has a label `pod` of that many hex digits, at most 64."""

    def pod(n):
        digits = hashlib.sha256(b"%d" % n).hexdigest()[:pod_hex]
        return f_bytes(7, kv("pod", digits)) if pod_hex else b""

    points = b"".join(
        f_bytes(
            1,
            f_bytes(7, kv("instance", "i-%05d" % n))
            + f_bytes(7, kv("region", "r-%d" % (n % REGIONS)))
            + pod(n)
            + f_fixed64(3, now_ns)
            + f_double(4, round(rng.uniform(0, 1000), 3)),
        )
        for n in range(series)
    )
    metric = f_str(1, GAUGE) + f_bytes(5, points)
    return f_bytes(1, resource("cost-ledger") + f_bytes(2, SCOPE + f_bytes(2, metric)))


# --- HTTP --------------------------------------------------------------------


class Client:
    """One keep-alive connection. A request is sent once and never retried, so
    what the server counts is what was sent."""

    def __init__(self, url, token_file=None, timeout=120):
        parts = urllib.parse.urlsplit(url)
        self.connection = http.client.HTTPConnection(parts.hostname, parts.port, timeout=timeout)
        self.headers = {}
        if token_file:
            with open(token_file, encoding="utf-8") as f:
                self.headers["Authorization"] = "Bearer " + f.read().split("=", 1)[0].strip()

    def call(self, method, path, body=None, content_type=None):
        headers = dict(self.headers)
        if content_type:
            headers["Content-Type"] = content_type
        self.connection.request(method, path, body=body, headers=headers)
        response = self.connection.getresponse()
        return response.status, response.read()


def record(path, name, value):
    with open(path, "a", encoding="utf-8") as f:
        f.write("%s\t%s\n" % (name, value))


def send(args):
    client = Client(args.url, args.token_file)
    rng = random.Random(5663)
    sent = dict.fromkeys(SIGNALS, 0)
    acknowledged = dict.fromkeys(SIGNALS, 0)
    refused = None
    start = time.monotonic()
    for seq in range(args.requests):
        time.sleep(max(0.0, start + seq * args.interval_ms / 1000 - time.monotonic()))
        now = time.time_ns()
        bodies = {
            "logs": logs_body(seq, args.records, args.services, now, rng, args.body_words),
            "metrics": metrics_body(args.series, now, rng, args.pod_hex),
        }
        for signal in SIGNALS:
            sent[signal] += 1
            status, answer = client.call("POST", "/v1/" + signal, bodies[signal], "application/x-protobuf")
            # A full success is an empty ExportServiceResponse. Anything in the
            # body is a partial success, which names rows the server refused.
            if status == 200 and not answer:
                acknowledged[signal] += 1
            else:
                refused = "%s request %d: HTTP %d %r" % (signal, seq, status, answer[:300])
                break
        if refused:
            break
    window = time.monotonic() - start
    for signal in SIGNALS:
        record(args.out, "requests_sent_" + signal, sent[signal])
        record(args.out, "requests_acknowledged_" + signal, acknowledged[signal])
    record(args.out, "send_window_seconds", "%.1f" % window)
    if refused:
        die("not acknowledged in full: " + refused)
    if window > args.window_max:
        die("sending took %.1f s, above the %d s the data PUT band assumes" % (window, args.window_max))


# --- queries -----------------------------------------------------------------


def scalar(data):
    (sample,) = data["result"]
    return float(sample["value"][1])


# (name, path, parameters, what the answer must be). ROWS and SERIES stand for
# the rows and the series sent; None accepts any answer that is not empty.
QUERIES = (
    ("metrics instant", "/api/v1/query", {"query": "count(%s)" % GAUGE}, scalar, "SERIES"),
    (
        "metrics range",
        "/api/v1/query_range",
        {"query": "sum by (region) (%s)" % GAUGE, "start": "-300", "end": "0", "step": "15"},
        lambda data: len(data["result"]),
        "REGIONS",
    ),
    (
        "logs",
        "/api/v1/query",
        {"query": "sum(count_over_time(ravel_log_lines[15m]))"},
        scalar,
        "ROWS",
    ),
    ("series listing", "/api/v1/series", {"match[]": GAUGE, "start": "-900", "end": "0"}, len, "SERIES"),
)


def query(args):
    client = Client(args.url, args.token_file, args.timeout)
    want = {"SERIES": args.series, "ROWS": args.rows, "REGIONS": REGIONS}
    sent = right = 0
    wrong = []
    for _ in range(args.rounds):
        for name, path, parameters, read, expected in QUERIES:
            now = time.time()
            sending = {
                k: "%.3f" % (now + int(v)) if k in ("start", "end") else v for k, v in parameters.items()
            }
            sent += 1
            try:
                status, body = client.call("GET", path + "?" + urllib.parse.urlencode(sending))
            except TimeoutError:
                die("no answer to the query %s within %d s" % (name, args.timeout))
            except (OSError, http.client.HTTPException) as error:
                die("no answer to the query %s: %r" % (name, error))
            try:
                got = read(json.loads(body)["data"]) if status == 200 else "HTTP %d" % status
            except (ValueError, KeyError, TypeError) as error:
                got = repr(error)
            if got == want[expected]:
                right += 1
            else:
                wrong.append("%s: got %s, want %d: %r" % (name, got, want[expected], body[:300]))
    record(args.out, "queries_sent", sent)
    record(args.out, "queries_answered", right)
    if wrong:
        die("wrong answers:\n  " + "\n  ".join(wrong))


# --- scrapes -----------------------------------------------------------------


def samples(text, metric):
    """[(labels, value)] of one metric in the Prometheus text format."""
    found = []
    for line in text.splitlines():
        m = re.fullmatch(re.escape(metric) + r"(?:\{(.*)\})? (\S+)", line)
        if m:
            found.append((dict(re.findall(r'(\w+)="([^"]*)"', m[1] or "")), float(m[2])))
    return found


def one(text, metric, **labels):
    """The value of the one series of `metric` with these labels."""
    found = [v for have, v in samples(text, metric) if labels.items() <= have.items()]
    if len(found) != 1:
        die("%s%s is in the scrape %d times, not once" % (metric, labels or "", len(found)))
    return found[0]


def metrics_text(client):
    status, body = client.call("GET", "/metrics")
    if status != 200:
        die("/metrics answered HTTP %d" % status)
    return body.decode()


def scrape(args):
    with open(args.out, "w", encoding="utf-8") as f:
        f.write(metrics_text(Client(args.url)))


class Background:
    """Whether two maintenance passes, and two folds of this run's tenant for
    each signal, ended since the scrape `first`. No series of either is per
    tenant, with --metrics-tenant-labels or without.

    A pass is one new LAST_PASS stamp and covers every maintained tenant. The
    stamp also moves in three cases that are not such a pass. The pass found no
    tenants because the listing failed, or it skipped a tenant whose legal holds
    it could not read: each of those failures takes one pass off. Or it skipped
    the units of a tenant and signal whose provisioning check or shard generations
    it could not read, or the scan of a unit failed: NOT_SCANNED counts those
    units. It is a gauge that holds the figure of the last pass that listed the
    tenants, set before the stamp, so a new stamp counts only when it is 0. Two
    such passes in a row can leave it at the same value, so a rise is not the test.

    FOLDS rises by one for each tenant folded. A round of the fold loop folds
    each of the N maintained tenants once, in an order this does not rely on. Of
    3N - 1 folds in a row, at most N belong to the round that was running at the
    first, so they hold every tenant twice; for one tenant that is two. A tenant
    whose fold failed or was refused is missing from its round, so the count
    starts again when a failure or a refused write was counted. A panic raises
    neither figure and drops the rest of its round. The supervisor starts the loop
    again after a backoff, with a new round, and counts that in
    FOLD_LOOP_RESTARTS, so a rise of that starts the count again too.

    A tenant is also left out, uncounted, when its catalog HEAD is younger than
    the fold interval. Rounds of one process are an interval apart, except the
    first after a panic, and that one is where the count starts again. In any
    other round it takes a fold by another process.

    N is the maintenance loop's figure. The fold loop narrows the same listing by
    the same rule, but on its own, so this assumes that no other tenant got its
    first object or its config record during the wait. It also assumes that the
    fold loop could read the config records: a tenant whose record it could not
    read stays in its round, so that round can fold more than N tenants, and then
    3N - 1 is too small. That takes a store fault that outlasts the retries of the
    server's store client. The server folds all N itself: without
    --maintain-key-file it shares them with no other process."""

    def __init__(self, first):
        self.stamp = one(first, LAST_PASS)
        self.passes = 0
        self.failed_passes = self.passes_failed(first)
        self.tenants = one(first, MAINTAINED)
        self.first_failures = self.fold_failures(first)
        self.restarts = 0
        self.count_from(first)

    @staticmethod
    def passes_failed(text):
        return one(text, NOT_DISCOVERED) + one(text, NOT_HELD)

    @staticmethod
    def fold_failures(text):
        """{series: value} of the figures that start the count of folds again."""
        found = {
            "%s %s" % (metric, s): one(text, metric, signal=s)
            for metric in (FOLDS_FAILED, FOLD_LOOP_RESTARTS)
            for s in SIGNALS
        }
        # A server on a bucket with no deployment key has no write policy that
        # could refuse a fold, and no series of REFUSED. A series at 0 is left
        # out, so that one that is new at 0 is no change.
        for labels, value in samples(text, REFUSED):
            if value:
                found["%s %s %s" % (REFUSED, labels["family"], labels["reason"])] = value
        return found

    def count_from(self, text):
        self.failures = self.fold_failures(text)
        self.folds = {s: one(text, FOLDS, signal=s) for s in SIGNALS}

    def see(self, text):
        """(done, state) after the next scrape."""
        stamp = one(text, LAST_PASS)
        not_scanned = sum(one(text, NOT_SCANNED, signal=s) for s in LOOPS)
        if stamp != self.stamp:
            self.stamp = stamp
            self.passes += not_scanned == 0
        passes = self.passes - (self.passes_failed(text) - self.failed_passes)
        if self.fold_failures(text) != self.failures:
            self.count_from(text)
            self.restarts += 1
        # The gauge is from the start of a pass, so it counts this run's tenant
        # by the time two passes have ended.
        self.tenants = max(self.tenants, one(text, MAINTAINED))
        need = max(2, 3 * self.tenants - 1)
        folds = {s: one(text, FOLDS, signal=s) - self.folds[s] for s in SIGNALS}
        state = (
            "maintenance passes: %d of 2, units the last pass did not scan: %d, folds of all tenants: %s, "
            "of %d each that hold two of each of %d tenants; %s"
            % (passes, not_scanned, folds, need, self.tenants, self.restarted())
        )
        return passes >= 2 and self.tenants >= 1 and min(folds.values()) >= need, state

    def restarted(self):
        rises = ", ".join(
            "%s %d to %d" % (name, self.first_failures.get(name, 0), value)
            for name, value in self.failures.items()
            if value != self.first_failures.get(name, 0)
        )
        return (
            "the count of folds started again %d times (%s); a failed fold of any tenant, a restart of the "
            "logs or metrics fold loop and a refused write of any family each start it again"
            % (self.restarts, rises or "no failure since the first scrape")
        )


class SealedHour:
    """Whether the ingest hour of the run is merged for every shard of both
    signals and folded for both, and one more maintenance pass and one more fold
    of each signal ended after that. `see` takes each scrape with its time, and
    `scrapes` has the ones the judge reads, by file name.

    No series names a tenant or an hour, so this needs a server that maintains one
    tenant, whose rows are all in one hour. It gives up when there are more.

    Merged: MERGED counts one observation for each shard and hour whose
    compaction record this process published, by signal.

    Folded: the fold of the hour looks up each of its compaction records, one a
    shard and signal, in the record cache of the catalog. Nothing else does
    between the second and the third scrape: no query runs then. The cache has no
    signal label, so the records of both signals are counted together. The
    spans loop advances over the same hour and reads no record, so the folds of
    all three signals are also counted, from the first scrape after the hour was
    sealed in which no fold was running.

    The fold reads commit records by the same cache. Such a lookup before every
    shard is merged means the fold came first, and a later merge would not be in
    that fold: the run has no figure then, so the wait gives up.

    A loop is at rest when its store calls did not change between two scrapes in a
    row. A scrape that bounds a window is one at rest, so no window holds a part
    of a pass or a fold.

    The pass that is judged lies between two LAST_PASS stamps an interval or more
    apart. The pass that follows a compacting one at once looks at less than a
    full pass does, and its stamp comes sooner. The pass starts an interval after
    the first stamp at the earliest, and that has to be after the fold.

    The scrubber ticks once an hour, by a clock of its own, and its store calls
    are in the `maintenance` task too. So a pass is taken only when the scrubber
    checked no object from SCRUB_REST_S before its window until SCRUB_REST_S after
    it. Otherwise the wait goes on to the next pass."""

    def __init__(self, first, hour_end, shards):
        self.first = self.previous = first
        self.sealed_at = hour_end + FOLD_SEALED_S
        self.shards = shards
        self.stamp = one(first, LAST_PASS)
        self.failed_passes = Background.passes_failed(first)
        self.merged = self.folded = False
        self.folded_at = None
        self.since_sealed = self.since_folded = None
        self.pass_start = self.pass_seen = None
        self.scrubbed, self.scrubbed_at = self.scrubs(first), float("-inf")
        self.scrapes = {}

    @staticmethod
    def calls(text, *tasks):
        return [one(text, CALLS, task=task, op=op) for task in tasks for op in OPS]

    @staticmethod
    def folds(text):
        return {s: one(text, FOLDS, signal=s) for s in LOOPS}

    @staticmethod
    def scrubs(text):
        return sum(one(text, metric, site="scrub") for metric in SCRUBBED)

    def lookups(self, text, cache):
        return sum(one(text, m, cache=cache) - one(self.first, m, cache=cache) for m in (CACHE_HITS, CACHE_MISSES))

    def at_rest(self, text, *tasks):
        return self.calls(self.previous, *tasks) == self.calls(text, *tasks)

    def rises(self, text, since):
        now = self.folds(text)
        return {s: int(now[s] - since[s]) if since else 0 for s in LOOPS}

    def see_scrub(self, text, now):
        scrubbed = self.scrubs(text)
        if scrubbed != self.scrubbed:
            self.scrubbed, self.scrubbed_at = scrubbed, now
        if self.pass_seen and now >= self.pass_seen[1] + SCRUB_REST_S:
            began, _, scrapes = self.pass_seen
            self.pass_seen = None
            if self.scrubbed_at <= began - SCRUB_REST_S:
                self.scrapes.update(scrapes)

    def see_passes(self, text, now):
        stamp = one(text, LAST_PASS)
        if stamp == self.stamp:
            return
        failures = Background.passes_failed(text)
        whole = failures == self.failed_passes and not any(one(text, NOT_SCANNED, signal=s) for s in LOOPS)
        if self.folded and self.pass_start and "pass-end" not in self.scrapes:
            first, scrape_then, began = self.pass_start
            if whole and stamp - first >= INTERVAL_S and first + INTERVAL_S >= self.folded_at:
                self.pass_seen = (began, now, {"pass-start": scrape_then, "pass-end": text})
        self.stamp, self.failed_passes = stamp, failures
        self.pass_start = (stamp, text, now) if self.merged else None

    def see(self, text, now):
        """(done, state) after the next scrape, taken at the unix time `now`."""
        tenants = one(text, MAINTAINED)
        if tenants > 1:
            die("the server maintains %d tenants: no series tells their hours apart" % tenants)
        merges = {s: int(one(text, MERGED, signal=s) - one(self.first, MERGED, signal=s)) for s in SIGNALS}
        self.merged = min(merges.values()) >= self.shards
        commits, compactions = (int(self.lookups(text, cache)) for cache in ("commit", "compaction"))
        if commits and not self.merged:
            die("the hour was folded before it was merged: merged shards %s of %d each" % (merges, self.shards))
        fold_rests = self.at_rest(text, "fold")
        if fold_rests and (now < self.sealed_at or "fold-before" not in self.scrapes):
            self.scrapes["fold-before"] = text
        if fold_rests and now >= self.sealed_at and not self.since_sealed:
            self.since_sealed = self.folds(text)
        since_sealed = self.rises(text, self.since_sealed)
        records = len(SIGNALS) * self.shards
        if not self.folded and self.merged and fold_rests and compactions >= records and min(since_sealed.values()) >= 1:
            self.folded, self.folded_at, self.since_folded = True, now, self.folds(text)
            self.scrapes["folded"] = text
        self.see_scrub(text, now)
        self.see_passes(text, now)
        since_folded = self.rises(text, self.since_folded)
        rests = self.at_rest(text, "fold", "maintenance", "compaction")
        self.previous = text
        missing = []
        if not self.merged:
            missing.append("the merge of every shard, merged so far %s of %d each" % (merges, self.shards))
        if not self.folded:
            missing.append(
                "the fold of the hour, compaction records read %d of %d, folds since the hour was sealed %s"
                % (compactions, records, since_sealed)
            )
        if "pass-end" not in self.scrapes:
            missing.append("one more maintenance pass after the fold, with the scrubber at rest")
        if min(since_folded.values()) < 1:
            missing.append("one more fold of each signal, so far %s" % since_folded)
        if not missing and not rests:
            missing.append("a moment in which neither loop runs")
        if not missing:
            self.scrapes["sealed"] = text
            return True, "the hour is merged and folded, and one more pass and one more fold of each signal ended"
        failed = {s: int(one(text, FOLDS_FAILED, signal=s) - one(self.first, FOLDS_FAILED, signal=s)) for s in SIGNALS}
        return False, "still missing: %s; failed folds %s, units the last pass did not scan %d" % (
            "; ".join(missing), failed, sum(one(text, NOT_SCANNED, signal=s) for s in LOOPS)
        )


def wait_sealed(args):
    client = Client(args.url)
    deadline = time.monotonic() + args.timeout
    with open(args.since, encoding="utf-8") as f:
        text = first = f.read()
    hour_end = datetime.datetime.strptime(args.hour_end, UTC).replace(tzinfo=datetime.timezone.utc).timestamp()
    hour = SealedHour(first, hour_end, args.shards)
    done, steps, unanswered = False, None, 0
    try:
        while True:
            try:
                text = metrics_text(client)
                unanswered = 0
            except (OSError, http.client.HTTPException) as error:
                # A scrape changes nothing, so it can be asked for again.
                unanswered += 1
                if unanswered == 12:
                    die("/metrics did not answer %d times in a row: %r" % (unanswered, error))
                client = Client(args.url)
            if not unanswered:
                done, state = hour.see(text, time.time())
                if done:
                    print(state)
                    return
                if (hour.merged, sorted(hour.scrapes)) != steps:
                    steps = (hour.merged, sorted(hour.scrapes))
                    print("%s %s" % (time.strftime(UTC, time.gmtime()), state), flush=True)
                if time.monotonic() > deadline:
                    die("no sealed hour after %d s; %s" % (args.timeout, state))
            time.sleep(5)
    finally:
        for name, scraped in dict(hour.scrapes, **({} if done else {"last": text})).items():
            with open(os.path.join(args.out, name + ".prom"), "w", encoding="utf-8") as f:
                f.write(scraped)


def wait(args):
    if args.what == "sealed":
        return wait_sealed(args)
    client = Client(args.url)
    deadline = time.monotonic() + args.timeout
    text = metrics_text(client)
    first = text
    if args.since:
        with open(args.since, encoding="utf-8") as f:
            first = f.read()
    background = Background(first) if args.what == "background" else None
    while True:
        if args.what == "flushed":
            left = {signal: one(text, UNWRITTEN, signal=signal) for signal in SIGNALS}
            done = not any(left.values())
            state = "rows only in memory: %s" % left
        else:
            done, state = background.see(text)
        if done:
            print(state)
            return
        if time.monotonic() > deadline:
            die("no %s after %d s; %s" % (args.what, args.timeout, state))
        time.sleep(0.5)
        text = metrics_text(client)


UTC = "%Y-%m-%dT%H:%M:%SZ"


def hour(args):
    now = datetime.datetime.strptime(args.now, UTC)
    end = now.replace(minute=0, second=0) + datetime.timedelta(hours=1)
    left = int((end - now).total_seconds())
    if left >= args.need:
        print("0 " + end.strftime(UTC))
    else:
        print("%d %s" % (left, (end + datetime.timedelta(hours=1)).strftime(UTC)))


def bill(args):
    started, ended = (datetime.datetime.strptime(t, UTC) for t in (args.started, args.ended))
    if ended < started:
        die("the run ended at %s, before it started at %s" % (args.ended, args.started))
    last = ended.replace(minute=0, second=0)
    print("bill from: " + started.replace(minute=0, second=0).strftime(UTC))
    # The hour of `ended` is in, also when it is on the hour: the stamp has no
    # fraction, so the run may have reached into that hour.
    print("bill to: " + (last + datetime.timedelta(hours=1)).strftime(UTC))


def tenant(args):
    with open(args.scrape, encoding="utf-8") as f:
        hashes = {labels["tenant_hash"] for labels, value in samples(f.read(), ADMITTED) if value}
    if len(hashes) != 1 or not re.fullmatch(r"[0-9a-f]{16,}", next(iter(hashes))):
        die("%s names the tenants %s, not one tenant hash" % (ADMITTED, sorted(hashes)))
    print(hashes.pop())


# --- judge -------------------------------------------------------------------


class Repeated(list):
    """The values of a JSON key that one object has more than once."""


def no_repeats_lost(pairs):
    out = {}
    for name, value in pairs:
        if name in out:
            before = out[name]
            out[name] = Repeated([*before, value] if isinstance(before, Repeated) else [before, value])
        else:
            out[name] = value
    return out


def at(document, *path):
    """Every value at `path`: none when a step is absent or null, more than one
    when a key is repeated."""
    values = [document]
    for step in path:
        values = [value[step] for value in values if isinstance(value, dict) and step in value]
        values = [v for value in values for v in (value if isinstance(value, Repeated) else [value])]
    return [value for value in values if value is not None]


def total(groups):
    """The sum of figures that each have to be there once: `[]` when one is
    absent, two values when one is repeated."""
    if any(not group for group in groups) or not groups:
        return []
    if any(len(group) > 1 for group in groups):
        return [sum(group[0] for group in groups), sum(group[-1] for group in groups)]
    return [sum(group[0] for group in groups)]


def group_by(rows, *names):
    groups = {}
    for row in rows:
        groups.setdefault(tuple(row.get(n) for n in names), []).append(row)
    return groups


def text_of(run, name):
    try:
        with open(os.path.join(run, name), encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def rise(before, after, metric, labels, vary=None, values=(None,)):
    """How far the counter rose between the scrapes, summed over `values` of the
    label `vary`, each of which has to be in both scrapes once."""
    groups = []
    for value in values:
        want = dict(labels, **({vary: value} if vary else {}))
        first, second = (
            [v for have, v in samples(text, metric) if want.items() <= have.items()] for text in (before, after)
        )
        if not first or not second:
            return []
        groups.append([b - a for a in first for b in second])
    return total(groups)


def measure(run):
    """{figure: [value, ...]}, one value for each time the run has the figure."""
    client = {}
    for line in text_of(run, "client.tsv").splitlines():
        name, value = line.split("\t")
        client.setdefault(name, []).append(float(value))
    exits = {}
    for line in text_of(run, "exits.tsv").splitlines():
        name, value = line.split("\t")
        exits.setdefault(name, []).append(float(value))
    before, after = text_of(run, "before.prom"), text_of(run, "after.prom")
    try:
        ledger = json.loads(text_of(run, "ledger.json"), object_pairs_hook=no_repeats_lost)
    except ValueError:
        ledger = {}
    markdown = text_of(run, "ledger.md").splitlines()

    found = {name: client.get(name, []) for name in ("send_window_seconds", "queries_sent", "queries_answered")}
    puts = [row for rows in at(ledger, "ingest_data_puts", "rows") for row in rows]
    for signal in SIGNALS:
        for name in ("requests_sent_", "requests_acknowledged_"):
            found[name + signal] = client.get(name + signal, [])
        # One series per ack_mode and source; only this pair can move here.
        found["requests_counted_" + signal] = rise(
            before, after, ACKS, {"signal": signal, "ack_mode": "buffered", "source": "default"}
        )
        found["rows_admitted_" + signal] = at(
            ledger, "unit_costs", "per_billion_rows", "rows_admitted_by_signal", signal
        )
        triggers = group_by([row for row in puts if row.get("signal") == signal], "trigger")
        found["data_puts_" + signal] = total([[r["data_puts"] for r in rows] for rows in triggers.values()])
    found["queries_counted"] = at(ledger, "unit_costs", "per_thousand_queries", "queries")
    found["queries_interactive"] = at(
        ledger, "unit_costs", "per_thousand_queries", "queries_by_workload_class", "interactive"
    )
    apart = [row for rows in at(ledger, "apart", "tasks") for row in rows]
    for task in ("unattributed", "harness"):
        found["calls_" + task] = rise(before, after, CALLS, {"task": task}, "op", OPS)
        found["attempts_" + task] = [row["attempts"] for row in apart if row.get("task") == task]
    found["ledger_exit_json"] = exits.get("ledger_json", [])
    found["ledger_exit_markdown"] = exits.get("ledger_markdown", [])
    found["bill_line"] = [1 for line in markdown if line == "no bill joined"]
    if sealed_mode(run):
        found.update(measure_sealed(run, [found["data_puts_" + s] for s in SIGNALS], exits))
    return found, ledger


def sealed_mode(run):
    return "mode: " + SEALED_MODE in text_of(run, "run.txt").splitlines()


def combine(formula, *figures):
    """The formula over figures that each have to be there once: none when one is
    absent, more than one value when one is repeated, none for a division by 0."""
    found = []
    for values in itertools.product(*figures):
        try:
            found.append(formula(*values))
        except ZeroDivisionError:
            return []
    return found


class Window:
    """The rises between two scrapes of a run."""

    def __init__(self, run, first, last):
        self.ends = text_of(run, first + ".prom"), text_of(run, last + ".prom")

    def rise(self, metric, labels, vary=None, values=(None,)):
        return rise(*self.ends, metric, labels, vary, values)

    def calls(self, task, op):
        return self.rise(CALLS, {"task": task, "op": op})

    def lookups(self, cache):
        return total([self.rise(metric, {"cache": cache}) for metric in (CACHE_HITS, CACHE_MISSES)])


def sealed_windows(run):
    """From the second scrape to the third, the fold of the hour, the maintenance
    pass after it, and the folds after it."""
    return (
        Window(run, "after", "sealed"),
        Window(run, "fold-before", "folded"),
        Window(run, "pass-start", "pass-end"),
        Window(run, "folded", "sealed"),
    )


def merged_objects(run):
    classes = [row for rows in at(load_ledger(run, "inventory.json"), "key_classes") for row in rows]
    return [row["objects"] for row in classes if row.get("key_class") == "data_l1"]


def measure_sealed(run, objects, exits):
    """The figures of the sealed hour. `objects` is the figure of the data objects
    of each of SIGNALS, which are the inputs of the merges."""
    whole, fold, one_pass, ticks = sealed_windows(run)
    found = {"merges_" + s: whole.rise(MERGED, {"signal": s}) for s in SIGNALS}
    inputs = total(objects)
    # Each full pass also lists and reads the query audit's shard once, under the
    # same task, and no merge sends a delimited LIST.
    gets = combine(lambda all_gets, audits: all_gets - audits,
                   whole.calls("compaction", "get"), whole.calls("compaction", "list_delimited"))
    puts = whole.calls("compaction", "put")
    found["compaction_gets_per_input"] = combine(lambda n, d: n / d, gets, inputs)
    found["compaction_gets_besides_inputs"] = combine(
        lambda n, logs, metrics: n - LOG_INPUT_GETS * logs - METRIC_INPUT_GETS * metrics, gets, *objects
    )
    found["compaction_puts_besides_objects"] = combine(lambda n, d: n - d, puts, merged_objects(run))
    found["fold_compaction_records_read"] = fold.lookups("compaction")
    found["fold_reads_per_commit_record"] = combine(lambda n, d: n / d, fold.lookups("commit"), inputs)
    found["fold_gets_per_commit_record"] = combine(
        lambda n, d: n / d, fold.rise(CACHE_MISSES, {"cache": "commit"}), inputs
    )
    found["maintenance_pass_delimited_lists"] = one_pass.calls("maintenance", "list_delimited")
    found["maintenance_pass_lists"] = one_pass.calls("maintenance", "list")
    found["compaction_pass_delimited_lists"] = one_pass.calls("compaction", "list_delimited")
    found["compaction_pass_lists"] = one_pass.calls("compaction", "list")
    found["fold_tick_delimited_lists"] = combine(
        lambda n, d: n / d, ticks.calls("fold", "list_delimited"), ticks.rise(FOLDS, {}, "signal", LOOPS)
    )
    found["fold_tick_lists_metrics"] = combine(
        lambda n, d: n / d, ticks.calls("fold", "list"), ticks.rise(FOLDS, {"signal": "metrics"})
    )
    found["ledger_exit_sealed_json"] = exits.get("ledger_sealed_json", [])
    found["ledger_exit_sealed_markdown"] = exits.get("ledger_sealed_markdown", [])
    found["stored_bytes"] = at(load_ledger(run, "inventory.json"), "total", "bytes")
    return found


# GETs of one input of a merge: the commit record, the footer, and for metrics
# three sections and one range of pages, for logs one range of blocks.
METRIC_INPUT_GETS = 6
LOG_INPUT_GETS = 3


def recorded_sealed(run):
    """[(name, values)] of what the sealed hour sent and nobody predicted."""
    whole, fold, one_pass, _ = sealed_windows(run)
    ledger = load_ledger(run, "ledger-sealed.json")
    tenants = [v for _, v in samples(text_of(run, "folded.prom"), DISCOVERED)]
    # A fold that finds nothing reads the config record of each tenant prefix and
    # four objects more.
    others = combine(
        lambda gets, folds, t, commits, compactions: gets - folds * (t + 4) - commits - compactions,
        fold.calls("fold", "get"), fold.rise(FOLDS, {}, "signal", LOOPS), tenants,
        *(fold.rise(CACHE_MISSES, {"cache": cache}) for cache in ("commit", "compaction")),
    )
    rows = [
        ("merged objects", merged_objects(run)),
        ("GETs of the maintenance pass", one_pass.calls("maintenance", "get")),
        ("GETs of the fold of the hour besides its records and the idle folds", others),
        ("plain LISTs of the fold in the same window", fold.calls("fold", "list")),
        ("bytes the merges read", whole.rise(STORE_BYTES, {"task": "compaction", "op": "get"})),
        ("bytes the merges wrote", whole.rise(STORE_BYTES, {"task": "compaction", "op": "put"})),
        ("cost of all requests, nanodollars", at(ledger, "requests", "total", "nanodollars")),
    ]
    return rows + [
        ("attempts, %s %s" % (row.get("task"), row.get("op")), at(row, "attempts")) for row in request_rows(ledger)
    ]


def recorded(run, ledger):
    """[(name, value)] of the figures nobody predicted."""
    rows = []

    def add(name, values, unit=""):
        shown = " and ".join(str(v) for v in values)
        rows.append((name, shown + unit if values else "not known"))

    for unit in ("per_billion_rows", "per_thousand_queries", "per_gib_month"):
        add(unit, at(ledger, "unit_costs", unit, "nanodollars"), " nanodollars")
    add("cost of all requests", at(ledger, "requests", "total", "nanodollars"), " nanodollars")
    add("cost of background tasks", at(ledger, "background", "nanodollars"), " nanodollars")
    for row in [row for found in at(ledger, "requests", "rows") for row in found]:
        add("attempts, %s %s" % (row.get("task"), row.get("op")), at(row, "attempts"))
    add("data PUT body bytes", at(ledger, "ingest_data_puts", "body_bytes"))
    try:
        inventory = json.loads(text_of(run, "inventory.json"))
    except ValueError:
        inventory = {}
    add("stored objects", at(inventory, "total", "objects"))
    add("stored bytes", at(inventory, "total", "bytes"))
    for name, values in recorded_sealed(run) if sealed_mode(run) else ():
        add("sealed hour, not predicted: " + name, [number(v) for v in values])
    return rows


def verdict(values, low, high):
    if len(values) != 1:
        return "FAIL: missing" if not values else "FAIL: present %d times" % len(values)
    if not low <= values[0] <= high:
        return "FAIL: outside the band"
    return "pass"


def number(value):
    return "%d" % value if float(value).is_integer() else "%s" % value


def judge(args):
    expected = []
    for line in text_of(args.run, "expected.tsv").splitlines():
        name, low, high, formula = line.split("\t")
        expected.append((name, float(low), float(high), formula))
    names = [row[0] for row in expected]
    if not names or len(names) != len(set(names)):
        die("expected.tsv in %s is absent, empty or names a figure twice" % args.run)
    found, ledger = measure(args.run)
    if set(names) != set(found):
        die("expected.tsv and the judge differ on the figures %s" % sorted(set(names) ^ set(found)))

    failed = 0
    out = ["# Cost ledger run", "", "```", text_of(args.run, "run.txt").rstrip(), "```", ""]
    out += ["## Pre-registered figures", "", "| Figure | Expected | Measured | Verdict | Formula |", "|---|---|---|---|---|"]
    for name, low, high, formula in expected:
        values = found[name]
        answer = verdict(values, low, high)
        failed += answer != "pass"
        band = number(low) if low == high else "%s to %s" % (number(low), number(high))
        shown = " and ".join(number(v) for v in values) or "none"
        out.append("| %s | %s | %s | %s | %s |" % (name, band, shown, answer, formula))
    out += ["", "%d of %d figures passed." % (len(expected) - failed, len(expected)), ""]
    out += ["## Recorded, not pre-registered, not judged", "", "| Figure | Measured |", "|---|---|"]
    out += ["| %s | %s |" % row for row in recorded(args.run, ledger)]
    table = "\n".join(out) + "\n"
    with open(os.path.join(args.run, "judged.md"), "w", encoding="utf-8") as f:
        f.write(table)
    sys.stdout.write(table)
    return 1 if failed else 0


# --- economics ---------------------------------------------------------------

ATTEMPTS = "ravel_store_attempts_total"
# The ops that bill nothing; every other op bills in one of the two tiers.
FREE_OPS = ("delete",)
# An attempt of this kind bills nothing either; the server counts it under the
# op "put".
FREE_KIND = "multipart_abort"
TIER2_OPS = ("get", "head")
# GETs of resolve and plan that one query may add to its listings. Predicted:
# the two runs behind the guide sent 2.4 a query.
QUERY_GETS_MAX = 5
# Attempts of the ingest task for each data object. Predicted from the same two
# runs, which both sent 64 for 24.
INGEST_PER_DATA_PUT = (2, 4)
# The share of a query's request cost that is the listings of resolve, in
# percent. Predicted from the same two runs, 96.3 in both.
LIST_SHARE = (90, 100)


def tier_of(op):
    """1, 2 or None: the request tier an op bills in."""
    if op in FREE_OPS:
        return None
    return 2 if op in TIER2_OPS else 1


def column_of(op):
    if tier_of(op) is None:
        return None
    return "LIST" if op.startswith("list") else "GET" if tier_of(op) == 2 else "PUT"


def dollars(nanodollars):
    return "$%d.%09d" % divmod(int(nanodollars), 10**9)


def load_ledger(run, name):
    try:
        return json.loads(text_of(run, name), object_pairs_hook=no_repeats_lost)
    except ValueError:
        return {}


def request_rows(ledger):
    return [row for rows in at(ledger, "requests", "rows") for row in rows if isinstance(row, dict)]


def summed(rows, key, tasks=None, ops=None):
    """`[sum]` of `key` over the rows of these tasks and ops, `[]` when the
    ledger has no request rows at all: a task that sent nothing has no row."""
    if not rows:
        return []

    def value(row):
        free = (row.get("attempts_by_kind") or {}).get(FREE_KIND) or 0
        return (row.get(key) or 0) - (free if key == "attempts" else 0)

    return [
        sum(
            value(row)
            for row in rows
            if (tasks is None or row.get("task") in tasks) and (ops is None or column_of(row.get("op", "")) in ops)
        )
    ]


def ratio(above, below, scale=1):
    """`[above x scale / below]`: none when a side is absent or `below` is zero,
    one for each pair when a side is repeated."""
    return [a * scale / b for a in above for b in below if b]


def startup(run):
    """{tier: attempts} of the first scrape: what the server sent before it. The
    counters start at zero with the process."""
    found = {1: 0, 2: 0}
    lines = samples(text_of(run, "before.prom"), ATTEMPTS)
    for labels, value in lines:
        tier = tier_of(labels.get("op", ""))
        if tier and labels.get("kind") != FREE_KIND:
            found[tier] += int(value)
    return found if lines else {}


def shards_of(run):
    found = re.findall(r"^server: .*--shards (\d+)", text_of(run, "run.txt"), re.M)
    return [int(n) for n in found]


def economics_figures(run):
    """[(name, low, high, values, formula)] of the figures that are judged."""
    ledger = load_ledger(run, "ledger.json")
    rows = request_rows(ledger)
    put, get = (at(ledger, "profile", name) for name in ("put_class_nanodollars", "get_class_nanodollars"))
    queries = at(ledger, "unit_costs", "per_thousand_queries", "queries")
    shards = shards_of(run)
    figures = []

    def figure(name, low, high, values, formula):
        figures.append((name, low, high, values, formula))

    pairs = [(row.get("task"), row.get("op")) for row in rows]
    figure(
        "request_rows_repeated", 0, 0, [len(pairs) - len(set(pairs))] if rows else [],
        "none: the ledger has one row for each task and op",
    )
    lists = shards[0] + 1 if len(shards) == 1 else float("nan")
    # First sends: the band is exact, and a retry is no listing of resolve's.
    listed = [row for row in rows if row.get("task") == "resolve" and column_of(row.get("op", "")) == "LIST"]
    sent = summed(rows, "attempts", ("resolve",), ("LIST",))
    if any(not isinstance(row.get("retries"), int) for row in listed):
        sent = []
    figure(
        "resolve_lists_per_query", lists, lists,
        ratio([n - sum(row["retries"] for row in listed) for n in sent], queries),
        "--shards + 1: resolve lists each shard's hours that are not folded, and the tenant's pending erasures; "
        "attempts less retries",
    )
    known = len(put) == 1 and len(get) == 1 and len(shards) == 1
    low = 1000 * lists * put[0] if known else float("nan")
    # Both bands are for a few dozen data objects. A query of the sealed hour reads
    # a thousand or more, whose GETs nobody predicted.
    if not sealed_mode(run):
        figure(
            "query_nanodollars_per_1000", low, low + 1000 * QUERY_GETS_MAX * get[0] if known else float("nan"),
            at(ledger, "unit_costs", "per_thousand_queries", "nanodollars"),
            "1,000 x (--shards + 1) listings at the profile's price, to that plus 1,000 x %d GETs (predicted)" % QUERY_GETS_MAX,
        )
        figure(
            "list_percent_of_query_cost", *LIST_SHARE,
            ratio(
                summed(rows, "request_nanodollars", ("resolve",), ("LIST",)),
                at(ledger, "unit_costs", "per_thousand_queries", "of", "nanodollars"), 100,
            ),
            "the listings of resolve over the request cost of resolve, plan, probe and scan (predicted)",
        )
    figure(
        "ingest_attempts_per_data_put", *INGEST_PER_DATA_PUT,
        ratio(summed(rows, "attempts", ("ingest",)), at(ledger, "ingest_data_puts", "data_puts")),
        "attempts of the ingest task over data objects written (predicted)",
    )
    if os.path.exists(os.path.join(run, "profile-region.toml")):
        region = load_ledger(run, "ledger-region.json")
        exits = {}
        for line in text_of(run, "exits.tsv").splitlines():
            name, value = line.split("\t")
            exits.setdefault(name, []).append(float(value))
        names = ["ledger_region_json", "ledger_region_markdown"]
        if sealed_mode(run):
            names += ["ledger_sealed_region_json", "ledger_sealed_region_markdown"]
        for name in names:
            figure(name.replace("ledger_", "ledger_exit_"), 0, 0, exits.get(name, []), "ravel-cli cost ledger exits 0")
        both = [at(doc, "requests", "total", "attempts") for doc in (ledger, region)]
        figure(
            "region_attempts_less_profile_attempts", 0, 0,
            [both[1][0] - both[0][0]] if all(len(found) == 1 for found in both) else [],
            "none: both ledgers price the same two scrapes",
        )
    return figures, ledger


def economics_tables(run, ledger):
    """The tables nobody judges: lines of markdown, and the same as a dict."""
    region = load_ledger(run, "ledger-region.json")
    priced = [(doc, at(doc, "profile", "name")) for doc in (ledger, region)]
    priced = [(doc, names[0]) for doc, names in priced if len(names) == 1]
    out, data = [], {"profiles": [name for _, name in priced]}

    def money(values):
        return dollars(values[0]) if len(values) == 1 else "not known"

    head = "".join(" %s |" % name for _, name in priced)
    rule = "---:|" * len(priced)
    out += ["## Requests by task", "", "| Task | PUT | LIST | GET |" + head, "|---|---:|---:|---:|" + rule]
    rows = request_rows(ledger)
    tasks = list(dict.fromkeys(row.get("task") for row in rows)) + [None]
    data["tasks"] = []
    for task in tasks:
        only = None if task is None else (task,)
        counts = [summed(rows, "attempts", only, (column,))[0] for column in ("PUT", "LIST", "GET")] if rows else []
        costs = [summed(request_rows(doc), "request_nanodollars", only, ("PUT", "LIST", "GET")) for doc, _ in priced]
        out.append(
            "| %s | %s |%s" % (task or "all", " | ".join("%d" % n for n in counts), "".join(" %s |" % money(c) for c in costs))
        )
        data["tasks"].append({"task": task or "all", "attempts": counts, "request_nanodollars": [c[:1] for c in costs]})
    out += ["", "The counts are attempts. A delete and the abort of a multipart upload bill nothing and are in no column.", ""]

    out += ["## Unit costs", "", "| Unit |" + head, "|---|" + rule]
    data["unit_costs"] = {}
    for unit in ("per_billion_rows", "per_thousand_queries", "per_gib_month"):
        costs = [at(doc, "unit_costs", unit, "nanodollars") for doc, _ in priced]
        out.append("| %s |%s" % (unit, "".join(" %s |" % money(c) for c in costs)))
        data["unit_costs"][unit] = [c[:1] for c in costs]

    out += ["", "## Recorded, not judged", "", "| Figure | Measured |", "|---|---|"]
    recorded = []

    def add(name, values, shown=lambda v: "%d" % v):
        recorded.append((name, shown(values[0]) if len(values) == 1 else "not known"))

    all_cost, background = (at(ledger, *path, "nanodollars") for path in (("requests", "total"), ("background",)))
    add("cost of all requests, %s" % (priced[0][1] if priced else "no profile"), all_cost, dollars)
    add("cost of the background tasks", background, dollars)
    add("background percent of all requests", ratio(background, all_cost, 100), lambda v: "%.1f" % v)
    if len(priced) == 2:
        add(
            "cost of all requests, %s" % priced[1][1], at(region, "requests", "total", "nanodollars"), dollars
        )
        add(
            "region profile percent over the first",
            ratio([v - w for v in at(region, "requests", "total", "nanodollars") for w in all_cost], all_cost, 100),
            lambda v: "%.1f" % v,
        )
    add("retries", at(ledger, "requests", "total", "retries"))
    add("calls answered not found", at(ledger, "requests", "total", "failed_calls_by_class", "not_found"))
    first = startup(run)
    for tier in (1, 2):
        add("tier %d attempts of the server before the first scrape" % tier, [first[tier]] if first else [])
    prices = [at(ledger, "profile", name) for name in ("put_class_nanodollars", "get_class_nanodollars")]
    if first and all(len(p) == 1 for p in prices):
        add("their cost, a start of the server", [first[1] * prices[0][0] + first[2] * prices[1][0]], dollars)
    out += ["| %s | %s |" % row for row in recorded]
    data["recorded"] = dict(recorded)
    return out, data


def economics(args):
    """Writes DIR/economics.md and DIR/economics.json: the figures that follow
    from a ledger, judged as `judge` does, and the tables of the cost guide."""
    figures, ledger = economics_figures(args.run)
    failed, judged = 0, []
    out = ["# Cost ledger economics", "", "```", text_of(args.run, "run.txt").rstrip(), "```", ""]
    out += ["## Judged figures", "", "| Figure | Expected | Measured | Verdict | Formula |", "|---|---|---|---|---|"]
    for name, low, high, values, formula in figures:
        answer = verdict(values, low, high) if low == low else "FAIL: no band, run.txt or the profile is unreadable"
        failed += answer != "pass"
        band = "none" if low != low else shown_number(low) if low == high else "%s to %s" % (shown_number(low), shown_number(high))
        shown = " and ".join(shown_number(v) for v in values) or "none"
        out.append("| %s | %s | %s | %s | %s |" % (name, band, shown, answer, formula))
        judged.append({"figure": name, "low": None if low != low else low, "high": None if high != high else high,
                       "measured": values, "verdict": answer, "formula": formula})
    out += ["", "%d of %d figures passed." % (len(figures) - failed, len(figures)), ""]
    tables, data = economics_tables(args.run, ledger)
    text = "\n".join(out + tables) + "\n"
    with open(os.path.join(args.run, "economics.md"), "w", encoding="utf-8") as f:
        f.write(text)
    with open(os.path.join(args.run, "economics.json"), "w", encoding="utf-8") as f:
        json.dump(dict(data, figures=judged, passed=len(figures) - failed), f, indent=2)
        f.write("\n")
    sys.stdout.write(text)
    return 1 if failed else 0


def shown_number(value):
    return number(value) if float(value).is_integer() else "%.3f" % value


def contributors(args):
    """One `TIER:COUNT:TEXT` line for each tier in which the server sent
    requests before the first scrape: a bill has them and the ledger has not."""
    first = startup(args.run)
    if not first:
        die("%s/before.prom has no %s" % (args.run, ATTEMPTS))
    for tier in (1, 2):
        if first[tier]:
            print("tier%d:%d:requests of the server before the first scrape" % (tier, first[tier]))


def periods(args):
    """The billing months, as YYYY-MM, of the hours from `from` to `to`."""
    first, last = (datetime.datetime.strptime(t, UTC) for t in (getattr(args, "from"), args.to))
    if last <= first:
        die("the hours end at %s, not after %s" % (args.to, getattr(args, "from")))
    last -= datetime.timedelta(seconds=1)
    months = (last.year - first.year) * 12 + last.month - first.month
    for n in range(months + 1):
        year, month = divmod(first.year * 12 + first.month - 1 + n, 12)
        print("%04d-%02d" % (year, month + 1))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name, run, *flags):
        sub = commands.add_parser(name)
        sub.set_defaults(run_command=run)
        for flag in flags:
            sub.add_argument("--" + flag, required=True)
        return sub

    def numbers(sub, *flags):
        for flag in flags:
            sub.add_argument("--" + flag, required=True, type=int)

    sending = command("send", send, "url", "token-file", "out")
    numbers(sending, "requests", "records", "services", "series", "interval-ms", "window-max")
    sending.add_argument("--body-words", type=int, default=12)
    sending.add_argument("--pod-hex", type=int, default=0, choices=range(65), metavar="N")
    numbers(command("query", query, "url", "token-file", "out"), "rounds", "rows", "series", "timeout")
    command("scrape", scrape, "url", "out")
    waiting = command("wait", wait, "url")
    waiting.add_argument("--for", dest="what", required=True, choices=("flushed", "background", "sealed"))
    for flag in ("--since", "--hour-end", "--out"):
        waiting.add_argument(flag)
    waiting.add_argument("--shards", type=int)
    numbers(waiting, "timeout")
    numbers(command("hour", hour, "now"), "need")
    command("bill", bill, "started", "ended")
    command("tenant", tenant, "scrape")
    judging = commands.add_parser("judge")
    judging.set_defaults(run_command=judge)
    judging.add_argument("--run", required=True)
    command("economics", economics, "run")
    command("contributors", contributors, "run")
    command("periods", periods, "from", "to")
    args = parser.parse_args()
    if getattr(args, "what", "") == "sealed" and not (args.since and args.hour_end and args.out and args.shards):
        parser.error("wait --for sealed needs --since, --hour-end, --out and --shards")
    return args.run_command(args) or 0


if __name__ == "__main__":
    sys.exit(main())
