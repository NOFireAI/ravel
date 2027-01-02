#!/usr/bin/env python3
"""Runs the store fault drill on a cluster and judges it (issue #6032, ADR-5567
task 9d).

Needs Python 3.11 or later, for tomllib; an older one is refused. Standard
library only, and kubectl on the PATH. It covers cells A, B, S, O, N1 and N4.

Usage:
  store-fault-drill-run.py --context NAME --namespace NAME
      --bands FILE --bands-sha256 HEX --cells A,N1,... --arms today,after,piece_at_8
      --out DIR --server-image IMAGE --drill-image IMAGE
      --bucket NAME --bucket NAME --bucket NAME
      --node-selector KEY=VALUE --node-selector KEY=VALUE --node-selector KEY=VALUE
      --service-account NAME --tenant-token-secret NAME --tenant-prefix t/HASH/
      --writer-manifest FILE --writer-metrics-port N --server-flags-file FILE
      --seed N [--dry-run] [--resume]

The n-th --bucket and the n-th --node-selector are those of server n. An image is
given by its digest: NAME@sha256:HEX.

  --tenant-token-secret  a Secret of the namespace whose key `tokens` is a file
      for the server's --tenant-token-file. Only the server's container mounts
      it. This script does not read it.
  --tenant-prefix        t/ and the 32 hex digits of the load's tenant hash and /,
      the start of its object keys. Cell S stalls shard 2 of it.
  --writer-manifest      the load generator's pod, one `kind: Pod`, with
      {{POD_NAME}} as its name, {{SERVER_IP}} where it sends to (OTLP gRPC on
      4317, HTTP on 4318), and {{SYSTEM}} as the `system` label of its metrics,
      which it serves at /metrics on --writer-metrics-port. They have to have
      logbench_lines_dropped_total, logbench_send_retries_total,
      logbench_send_line_errors_total, and logbench_answers_total, the answers it
      got, by the label `code` too. Without the last one no step starts. The text
      of the manifest is not printed and not stored.
  --server-flags-file    one --name=value a line, for the server in every arm.
      Lines that are empty or start with # are left out. --cache-max-bytes,
      --logs-fetch-policy, --store-get-concurrency and --sql-partition-count have
      to be there, with the values that a start on the same host without
      --gcs-endpoint resolves: a loopback endpoint changes their defaults
      (ADR-5567, "Measured first"). The flags that the pod's manifest sets, those
      that hold a token, and --ingest-hold-queued-flushes, which the ADR leaves
      unset in every cell, are refused. The manifest's --limits-file lifts the
      tenant's limit on ingest bytes a second, 32 MiB by default: the load is one
      tenant at more than that.

The band file's hash is compared first. Then each step runs in the order of the
band file, its arms one after the other: three pods from
store-fault-drill-pod.yaml.tmpl, three load generators, and
store-fault-drill-record.py in each pod, all three at the same time. The raw
directories are fetched and everything that was made for the step is deleted, by
its name. Cells A and B have the same conditions and are one run: the raw
directory of B is a copy of that of A, and its stamp.json has "copy_of". B runs by
itself when A is not selected.

After each step the rise of ravel_ingest_acknowledged_rows_lost_total over all its
scrapes, the warm-up included, is read before anything else is looked at. When it
is above 0 on a server, or cannot be read, a line with STOP is printed and the run
ends with 1.

At the end store-fault-drill-figures.py and check-store-fault-drill.py judge the
run. A step with a server that the checker calls void is run once more on all
three servers, and the run is judged again. A second void is left as it is.

The output directory:

  DIR/plan.json                       the arguments, compared by --resume
  DIR/steps/CELL/ARM/STEP/attempt-N/
      step.json                       the rules, the flags and the names made
      SERVER/                         the raw directory of a server
      recorder-SERVER.log             what its recorder printed
      complete                        an empty file, there when the step is
  DIR/judged-N/                       the raw directory and the run directory as
                                      the converter and the checker read them,
                                      and what the two printed

A step that ran again has an attempt more, and the last complete one is judged.
--resume goes on in such a directory with the same arguments. A complete step is
not run again, and one that is not complete is started over in a new attempt. A
run that found a lost row is not gone on with.

--dry-run prints the steps with their rules, flags and lengths and the total
time, and starts nothing.

Exit codes: 0, 1 and 3 are the checker's. 1 is also: an acknowledged row was lost
(STOP), a step could not be run or recorded, or the converter refused the record.
64 bad usage, another hash, an --out that exists without --resume, or one of
another plan with it. 128 and the signal's number after SIGINT, SIGTERM or SIGHUP.
Whatever it made is deleted before it ends, and what could not be deleted is
printed.
"""

import sys

if sys.version_info < (3, 11):
    sys.stderr.write("store-fault-drill-run.py needs Python 3.11 or later (tomllib); this is %d.%d\n"
                     % tuple(sys.version_info[:2]))
    sys.exit(64)

import argparse
import contextlib
import hashlib
import importlib.util
import json
import os
import re
import secrets
import shutil
import signal
import subprocess
import tarfile
import time
from decimal import Decimal, InvalidOperation

HERE = os.path.dirname(os.path.realpath(__file__))
CONVERTER = os.path.join(HERE, "store-fault-drill-figures.py")
CHECKER = os.path.join(HERE, "check-store-fault-drill.py")
TEMPLATE = os.path.join(HERE, "store-fault-drill-pod.yaml.tmpl")
RECORDER = "/usr/local/bin/store-fault-drill-record.py"  # in the drill image

# --ingest-budget-refund and --max-inflight-flushes-logs of each arm.
ARMS = {"today": ("request", 8), "after": ("piece", 16), "piece_at_8": ("piece", 8)}
WARMUP_S = 120
DRAIN_S = 60
LIMITS = '[defaults]\ningest_bytes_per_sec = "unlimited"\n'  # the server's --limits-file
NO_FAULT_S = 900  # cell A, "none, 15 min"
STALLED_SHARD = "l/l0/0002/"  # cell S: one shard's data objects of logs
POD_TIMEOUT_S = 900
DELETE_TIMEOUT_S = 300  # above the 60 s that the pod's manifest gives a server to end
POLL_S = 2

NEEDED_FLAGS = {"--cache-max-bytes", "--logs-fetch-policy", "--store-get-concurrency", "--sql-partition-count"}
REFUSED_FLAGS = {
    "--store", "--gcs-bucket", "--gcs-endpoint", "--listen-http", "--listen-grpc", "--tenant-token",
    "--tenant-token-file", "--limits-file", "--ingest-budget-refund", "--max-inflight-flushes-logs",
    "--ingest-hold-queued-flushes", "--s3-access-key", "--s3-secret-key"}

DNS = r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?"
IMAGE = r"[a-z0-9][A-Za-z0-9._:/-]*@sha256:[0-9a-f]{64}"
PATTERNS = {
    "context": r"[A-Za-z0-9][A-Za-z0-9._:/@-]*",
    "namespace": DNS,
    "server_image": IMAGE,
    "drill_image": IMAGE,
    "bucket": r"[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]",
    "node_selector": r"([a-z0-9][a-z0-9.-]*/)?[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?=[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?",
    "service_account": r"[a-z0-9]([a-z0-9.-]*[a-z0-9])?",
    "tenant_token_secret": r"[a-z0-9]([a-z0-9.-]*[a-z0-9])?",
    "tenant_prefix": r"t/[0-9a-f]{32}/",
    "writer_metrics_port": r"[1-9][0-9]{0,4}",
    "seed": r"[0-9]{1,18}",
}
FLAG = re.compile(r"--[a-z0-9][a-z0-9-]*(=[A-Za-z0-9._:/,@%+-]*)?")
LOST_SAMPLE = re.compile(r"([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})?[ \t]+(\S+)")


class Failure(Exception):
    """The run cannot go on."""


class Interrupted(BaseException):
    """A signal. Not an Exception, so that no handler of one takes it."""


class Signals:
    """Turns the three signals into Interrupted, and holds one back while
    something is made or deleted in the cluster."""

    def __init__(self):
        self.held = False
        self.number = None

    def take(self, number, _frame):
        self.number = number
        if not self.held:
            raise Interrupted(number)

    @contextlib.contextmanager
    def hold(self):
        self.held, self.number = True, None
        try:
            yield
        finally:
            self.held = False
        if self.number is not None:
            raise Interrupted(self.number)


SIGNALS = Signals()


def say(text):
    print(text, flush=True)


def usage(message):
    sys.stderr.write("store-fault-drill-run.py: %s\n" % message)
    sys.exit(64)


def load_converter():
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location("store_fault_drill_figures", CONVERTER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


FIGURES = load_converter()
SERVERS = FIGURES.CHECKER.SERVERS


def write_json(path, value):
    with open(path, "x", encoding="utf-8") as f:
        f.write(json.dumps(value, indent=1) + "\n")


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


# --- The plan ----------------------------------------------------------------


def proxy_rules(planned, tenant_prefix):
    """The proxy's rule file of a [[fault]] entry."""
    prefixes = {"every": "", "one_shard_data": tenant_prefix + STALLED_SHARD}
    rules = []
    for rule in planned:
        one = {"key_prefix": prefixes[rule["key"]], "window": rule["window"], "ordinal": rule["ordinal"]}
        if (rule["held"], rule["block"]) != (1, 1):
            one["share"] = {"held": rule["held"], "block": rule["block"]}
        rules.append(one | {"action": rule["action"]})
    return rules


class Step:
    def __init__(self, place, rules):
        self.place = place
        self.name = " ".join(place)
        self.rules = rules
        self.refund, self.permits = ARMS[place[1]]
        self.length_s = NO_FAULT_S if not rules else max(rule["window"]["end_ms"] for rule in rules) // 1000 + DRAIN_S

    def flags(self):
        return ["--ingest-budget-refund=%s" % self.refund, "--max-inflight-flushes-logs=%d" % self.permits]


def plan(bands, cells, arms, tenant_prefix):
    """(steps to run, {place: the place whose record it is judged on})"""
    steps, records = [], {}
    for place, planned in bands.rules.items():
        cell, arm, step = place
        if cell not in cells or arm not in arms:
            continue
        records[place] = ("A", arm, step) if cell == "B" and "A" in cells else place
        if records[place] == place:
            steps.append(Step(place, proxy_rules(planned, tenant_prefix)))
    return steps, records


def print_plan(steps, records, server_flags):
    say("server flags of every step: %s" % " ".join(server_flags))
    for number, step in enumerate(steps, 1):
        copies = [" ".join(place) for place, of in records.items() if of == step.place and place != of]
        say("step %d: %s%s" % (number, step.name, "".join(", and %s as a copy" % c for c in copies)))
        say("  rules %s" % json.dumps(step.rules))
        say("  flags %s" % " ".join(step.flags()))
        say("  length %d s, %d s of warm-up and %d s of the cell" % (WARMUP_S + step.length_s, WARMUP_S, step.length_s))
    seconds = sum(WARMUP_S + step.length_s for step in steps)
    say("total: %d steps, %d s = %d h %d min. The start and the end of the pods and a second run of a void step "
        "come on top." % (len(steps), seconds, seconds // 3600, seconds % 3600 // 60))


# --- kubectl -----------------------------------------------------------------


class Cluster:
    """What is made here is deleted here, by name."""

    def __init__(self, context, namespace):
        self.base = ["kubectl", "--context", context, "--namespace", namespace]
        self.made = []  # (kind, name), the last one made first
        self.running = []

    def start(self, args, **streams):
        # In a session of its own, so that an interrupt at the terminal does not
        # end a kubectl that is making or deleting something.
        try:
            return subprocess.Popen([*self.base, *args], start_new_session=True, **streams)
        except OSError as e:
            raise Failure("kubectl cannot be started: %s" % e) from None

    def call(self, args, text=None):
        process = self.start(args, stdin=subprocess.PIPE if text is not None else subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        out, err = process.communicate(text)
        if process.returncode:
            raise Failure("kubectl %s ended with %d: %s" % (args[0], process.returncode, err.strip()[-500:]))
        return out

    def create(self, kind, names, text):
        # Noted first: a create that fails or is interrupted can have made some.
        self.made[:0] = [(kind, name) for name in names]
        with SIGNALS.hold():
            self.call(["create", "-f", "-"], text)

    def delete_made(self):
        """Deletes what was made, the load generators first. Prints what is left."""
        for process in self.running:
            with contextlib.suppress(ProcessLookupError):
                process.terminate()
            process.wait()
        self.running = []
        left = []
        groups = {}
        for kind, name in self.made:
            groups.setdefault((kind, name.rsplit("-", 1)[0]), []).append(name)
        for (kind, _), names in groups.items():
            try:
                self.call(["delete", kind, *names, "--ignore-not-found", "--wait=true",
                           "--timeout=%ds" % DELETE_TIMEOUT_S])
            except Failure as e:
                say("LEFT BEHIND %s %s: %s" % (kind, " ".join(names), e))
                left += names
        self.made = []
        return left

    def wait_for(self, names, containers):
        """{pod: its address}, when every container of the pods runs."""
        until = time.monotonic() + POD_TIMEOUT_S
        while True:
            found = json.loads(self.call(["get", "pod", *names, "-o", "json"]))
            pods = {pod["metadata"]["name"]: pod.get("status", {}) for pod in found["items"]}
            for name, state in pods.items():
                if state.get("phase") in ("Failed", "Succeeded"):
                    with contextlib.suppress(Failure):
                        say(self.call(["logs", name, "--all-containers", "--tail=20"]))
                    raise Failure("the pod %s ended before its containers ran" % name)
            ready = {name: state["podIP"] for name, state in pods.items() if state.get("podIP") and sum(
                "running" in one.get("state", {}) for one in state.get("containerStatuses", [])) >= containers}
            if set(names) <= set(ready):
                return ready
            if time.monotonic() > until:
                raise Failure("the pods %s do not run after %d s"
                              % (" ".join(sorted(set(names) - set(ready))), POD_TIMEOUT_S))
            time.sleep(POLL_S)


def fill(text, values, what):
    for name, value in values.items():
        text = text.replace("{{%s}}" % name, value)
    left = re.search(r"\{\{.*", text)
    if left:
        raise Failure("%s has %r, which is not filled in" % (what, left[0][:60]))
    return text


# --- The lost rows -----------------------------------------------------------


def lost_rows(path, family):
    """The rise of the family over every scrape of a metrics.prom. Raises
    Failure when it cannot be read."""
    sums = []
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                if not line.endswith("\n"):
                    raise Failure("metrics.prom is cut in its last line")
                if line.startswith("# SCRAPE "):
                    sums.append(None)
                elif line.startswith(family) and (match := LOST_SAMPLE.fullmatch(line.rstrip())) and match[1] == family:
                    sums[-1] = (sums[-1] or 0) + Decimal(match[3])
    except OSError as e:
        raise Failure("metrics.prom: %s" % e.strerror) from None
    except (InvalidOperation, IndexError):
        raise Failure("metrics.prom has a sample that is no number or is in no scrape") from None
    if not sums:
        raise Failure("metrics.prom has no scrape")
    if None in sums:
        raise Failure("scrape %d of metrics.prom has no %s" % (sums.index(None) + 1, family))
    if not all(value.is_finite() for value in sums) or any(b < a for a, b in zip(sums, sums[1:])):
        raise Failure("the counter falls or is not finite in metrics.prom")
    return sums[-1] - sums[0]


# --- The run -----------------------------------------------------------------


class Run:
    def __init__(self, args, bands, steps, records, server_flags, writer):
        self.args = args
        self.bands = bands
        self.steps = steps
        self.records = records
        self.server_flags = server_flags
        self.writer = writer
        self.cluster = Cluster(args.context, args.namespace)
        # Names of another run, or of an earlier start of this one, cannot be met.
        self.id = secrets.token_hex(4)
        self.count = 0
        with open(TEMPLATE, encoding="utf-8") as f:
            self.template = f.read()
        with open(args.bands, encoding="utf-8") as f:
            self.bands_text = f.read()

    # Attempts --------------------------------------------------------------

    def attempts(self, place):
        """Every attempt's directory, the first one first."""
        directory = os.path.join(self.args.out, "steps", *place)
        numbers = [int(name[8:]) for name in (os.listdir(directory) if os.path.isdir(directory) else ())
                   if re.fullmatch(r"attempt-[0-9]+", name)]
        return [os.path.join(directory, "attempt-%d" % number) for number in sorted(numbers)]

    def complete(self, place):
        return [path for path in self.attempts(place) if os.path.exists(os.path.join(path, "complete"))]

    def run_step(self, step):
        attempt = os.path.join(self.args.out, "steps", *step.place, "attempt-%d" % (len(self.attempts(step.place)) + 1))
        os.makedirs(attempt)
        say("RUN %s, %s, about %d s" % (step.name, os.path.basename(attempt), WARMUP_S + step.length_s))
        try:
            codes, unread = self.record(step, attempt)
        finally:
            with SIGNALS.hold():
                left = self.cluster.delete_made()
        self.check_lost(step, attempt, unread)
        if left:
            raise Failure("%s could not be deleted" % " ".join(left))
        for server, code in codes.items():
            if code:
                raise Failure("%s server %s was not recorded, its recorder ended with %d: %s" % (
                    step.name, server, code, last_line(os.path.join(attempt, "recorder-%s.log" % server))))
        for server in SERVERS:
            self.check_whole(step, server, os.path.join(attempt, server))
        with open(os.path.join(attempt, "complete"), "x", encoding="utf-8"):
            pass

    def record(self, step, attempt):
        """({server: its recorder's exit code}, {server: why its directory was
        not fetched})"""
        self.count += 1
        prefix = "store-fault-drill-%s-%d" % (self.id, self.count)
        config = "%s-config" % prefix
        pods = {server: "%s-server-%s" % (prefix, server) for server in SERVERS}
        writers = {server: "%s-writer-%s" % (prefix, server) for server in SERVERS}
        systems = {server: "drill-%s" % server for server in SERVERS}
        write_json(os.path.join(attempt, "step.json"), {
            "place": step.place, "rules": step.rules, "flags": self.server_flags + step.flags(),
            "config_map": config, "pods": pods, "load_generators": writers})
        self.cluster.create("configmap", [config], json.dumps({
            "apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": config},
            "data": {"rules.json": json.dumps(step.rules), "bands.toml": self.bands_text, "limits.toml": LIMITS}}))
        self.cluster.create("pod", list(pods.values()), "---\n".join(
            self.server_pod(step, server, pods[server], config) for server in SERVERS))
        addresses = self.cluster.wait_for(list(pods.values()), 3)
        self.cluster.create("pod", list(writers.values()), "\n---\n".join(
            fill(self.writer, {"POD_NAME": writers[server], "SERVER_IP": addresses[pods[server]],
                               "SYSTEM": systems[server]}, "--writer-manifest") for server in SERVERS))
        addresses |= self.cluster.wait_for(list(writers.values()), 1)

        recorders = {}
        for server in SERVERS:
            command = [
                "python3", RECORDER, "--out=/raw/out", "--bands=/etc/drill/bands.toml", "--rules=/etc/drill/rules.json",
                "--writer=http://%s:%s/metrics" % (addresses[writers[server]], self.args.writer_metrics_port),
                "--system=%s" % systems[server], "--server-log-dir=/container-logs/server",
                "--proxy-log=/proxy-log/faults.jsonl", "--expect-refund=%s" % step.refund,
                "--expect-logs-permits=%d" % step.permits, "--server-image=%s" % self.args.server_image,
                "--drill-image=%s" % self.args.drill_image, "--warmup-s=%d" % WARMUP_S,
                "--drain-s=%d" % DRAIN_S if step.rules else "--length-s=%d" % step.length_s]
            with open(os.path.join(attempt, "recorder-%s.log" % server), "xb") as log:
                recorders[server] = self.cluster.start(
                    ["exec", pods[server], "-c", "recorder", "--", *command],
                    stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
            self.cluster.running.append(recorders[server])
        codes = {server: process.wait() for server, process in recorders.items()}
        self.cluster.running = []
        unread = {}
        for server in SERVERS:
            try:
                self.fetch(pods[server], os.path.join(attempt, server))
            except Failure as e:
                unread[server] = str(e)
        return codes, unread

    def server_pod(self, step, server, name, config):
        key, value = self.args.node_selector[int(server) - 1].split("=")
        return fill(self.template, {
            "POD_NAME": name, "CONFIG_MAP": config, "SERVICE_ACCOUNT": self.args.service_account,
            "NODE_KEY": key, "NODE_VALUE": value, "SERVER_IMAGE": self.args.server_image,
            "DRILL_IMAGE": self.args.drill_image, "BUCKET": self.args.bucket[int(server) - 1],
            "SEED": self.args.seed, "REFUND": step.refund, "LOGS_PERMITS": str(step.permits),
            "TENANT_TOKEN_SECRET": self.args.tenant_token_secret,
            "SERVER_FLAGS": ", ".join('"%s"' % flag for flag in self.server_flags)}, TEMPLATE)

    def fetch(self, pod, directory):
        archive = directory + ".tar.gz"
        with open(archive, "xb") as f:
            process = self.cluster.start(["exec", pod, "-c", "recorder", "--", "tar", "-czf", "-", "-C", "/raw/out", "."],
                                         stdin=subprocess.DEVNULL, stdout=f, stderr=subprocess.PIPE)
            self.cluster.running = [process]
            _, err = process.communicate()
            self.cluster.running = []
        try:
            if process.returncode:
                raise Failure("its directory was not fetched: %s" % err.decode("utf-8", "replace").strip()[-300:])
            with tarfile.open(archive, "r:gz") as tar:
                tar.extractall(directory, filter="data")
        except (tarfile.TarError, EOFError, OSError) as e:
            raise Failure("its directory was not fetched whole: %s" % e) from None
        finally:
            os.unlink(archive)

    def check_lost(self, step, attempt, unread):
        """The one check that comes before every other on a step's record."""
        stops = []
        for server in SERVERS:
            try:
                if server in unread:
                    raise Failure(unread[server])
                lost = lost_rows(os.path.join(attempt, server, "metrics.prom"), self.bands.stop)
                if lost:
                    stops.append("STOP %s server %s: %s rose by %s, an acknowledged row was lost"
                                 % (step.name, server, self.bands.stop, lost))
                    with open(os.path.join(self.args.out, "STOP"), "a", encoding="utf-8") as f:
                        f.write(stops[-1] + "\n")
            except Failure as e:
                stops.append("STOP %s server %s: %s cannot be read: %s" % (step.name, server, self.bands.stop, e))
        if stops:
            for server in SERVERS:
                say("recorder %s: %s" % (server, last_line(os.path.join(attempt, "recorder-%s.log" % server))))
            raise Failure("\n".join(stops))

    def check_whole(self, step, server, directory):
        """Every file that the recorder wrote is there with its size."""
        try:
            sizes = read_json(os.path.join(directory, "stamp.json"))["files"]
            wrong = [name for name, size in sizes.items() if os.path.getsize(os.path.join(directory, name)) != size]
        except (OSError, ValueError, KeyError, TypeError) as e:
            raise Failure("%s server %s: its record is not whole: %s" % (step.name, server, e)) from None
        if wrong:
            raise Failure("%s server %s: %s has not the size in stamp.json" % (step.name, server, " ".join(wrong)))

    # Judging ---------------------------------------------------------------

    def judge(self):
        """(exit code, the places the checker calls void)"""
        number = 1
        while os.path.exists(os.path.join(self.args.out, "judged-%d" % number)):
            number += 1
        judged = os.path.join(self.args.out, "judged-%d" % number)
        raw, run = os.path.join(judged, "raw"), os.path.join(judged, "run")
        os.makedirs(run)
        for place, of in self.records.items():
            for server in SERVERS:
                target = os.path.join(raw, *place, server)
                shutil.copytree(os.path.join(self.complete(of)[-1], server), target, copy_function=os.link)
                if place != of:
                    stamp = os.path.join(target, "stamp.json")
                    value = read_json(stamp)
                    os.unlink(stamp)  # a link to the stamp of the run itself
                    write_json(stamp, {"copy_of": " ".join(of)} | value)
                if self.bands.rules[place]:
                    proxy = os.path.join(run, "proxy", *place, server)
                    os.makedirs(proxy)
                    os.link(os.path.join(target, "proxy-report.json"), os.path.join(proxy, "report.json"))
                    os.link(os.path.join(target, "faults.jsonl"), os.path.join(proxy, "faults.jsonl"))
        chosen = ["--cells", self.args.cells, "--arms", self.args.arms]
        code, _ = tool([CONVERTER, "--bands", self.args.bands, "--raw", raw, "--out", os.path.join(run, "figures.tsv"),
                        *chosen], os.path.join(judged, "figures.log"))
        if code:
            say("the converter refused the record, it ended with %d: nothing was judged" % code)
            return 1, []
        code, text = tool([CHECKER, "--bands", self.args.bands, "--bands-sha256", self.args.bands_sha256, "--run", run,
                           *chosen], os.path.join(judged, "checker.log"))
        void = re.findall(r"^VOID +(\S+) (\S+) (\S+) server [123]: ", text, re.MULTILINE)
        return code, list(dict.fromkeys(void))

    def run(self):
        for step in self.steps:
            if self.complete(step.place):
                say("SKIP %s, it is complete" % step.name)
            else:
                self.run_step(step)
        code, void = self.judge()
        void = {self.records[place] for place in void}
        again = [step for step in self.steps if step.place in void and len(self.complete(step.place)) < 2]
        for step in again:
            say("VOID %s, it is run once more" % step.name)
            self.run_step(step)
        if again:
            code, _ = self.judge()
        return code


def last_line(path):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return (f.read().strip().splitlines() or ["it printed nothing"])[-1]
    except OSError as e:
        return str(e)


def tool(command, log):
    """Runs one of the two scripts, and shows and keeps what it prints."""
    done = subprocess.run([sys.executable, *command], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    with open(log, "x", encoding="utf-8") as f:
        f.write(done.stdout)
    sys.stdout.write(done.stdout)
    sys.stdout.flush()
    return done.returncode, done.stdout


# --- Command line ------------------------------------------------------------

class Parser(argparse.ArgumentParser):
    def error(self, message):
        usage(message)


def read_text(flag, path):
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except (OSError, ValueError) as e:
        usage("%s: %s" % (flag, e))


def read_server_flags(path):
    flags = [line.strip() for line in read_text("--server-flags-file", path).splitlines()]
    flags = [line for line in flags if line and not line.startswith("#")]
    names = []
    for number, flag in enumerate(flags, 1):
        name = flag.split("=")[0]
        if name in REFUSED_FLAGS:
            usage("--server-flags-file: %s is not one that can be given there" % name)
        if not FLAG.fullmatch(flag):
            usage("--server-flags-file: flag %d is not --name=value of plain characters" % number)
        names.append(name)
    if missing := NEEDED_FLAGS - set(names):
        usage("--server-flags-file: %s is missing" % ", ".join(sorted(missing)))
    if len(set(names)) != len(names):
        usage("--server-flags-file names a flag twice")
    return flags


def read_writer(path):
    text = read_text("--writer-manifest", path)
    for name in ("POD_NAME", "SERVER_IP", "SYSTEM"):
        if "{{%s}}" % name not in text:
            usage("--writer-manifest has no {{%s}}" % name)
    if re.findall(r"^kind:.*", text, re.MULTILINE) != ["kind: Pod"] or not re.search(
            r'^  name: *"?\{\{POD_NAME\}\}"? *$', text, re.MULTILINE):
        usage("--writer-manifest has to be one manifest with the lines \"kind: Pod\" and \"  name: {{POD_NAME}}\"")
    try:
        fill(text, {"POD_NAME": "", "SERVER_IP": "", "SYSTEM": ""}, "--writer-manifest")
    except Failure as e:
        usage(str(e))
    return text


def check_values(args):
    for name, pattern in PATTERNS.items():
        values = getattr(args, name)
        flag = "--" + name.replace("_", "-")
        for value in values if isinstance(values, list) else [values]:
            if not re.fullmatch(pattern, value):
                usage("%s: %r is refused%s" % (flag, value, {
                    "server_image": ", an image is given by its digest, NAME@sha256:HEX",
                    "drill_image": ", an image is given by its digest, NAME@sha256:HEX"}.get(name, "")))
        if isinstance(values, list) and len(values) != len(SERVERS):
            usage("%s has to be given %d times, one for each server" % (flag, len(SERVERS)))
    if len(set(args.bucket)) != len(args.bucket):
        usage("--bucket: each server needs its own")


def choose(args, bands):
    for cell in args.cells.split(","):
        if cell not in FIGURES.SUPPORTED:
            usage("--cells: cell %r is not supported, only %s are" % (cell, ", ".join(FIGURES.SUPPORTED)))
    cells = FIGURES.chosen("--cells", args.cells, bands.cells())
    arms = FIGURES.chosen("--arms", args.arms, list(ARMS))
    for cell in cells:
        if not set(arms) & set(bands.arms(cell)):
            usage("cell %s has the arms %s, and --arms has none of them" % (cell, ", ".join(bands.arms(cell))))
    for arm in arms:
        if not any(arm in bands.arms(cell) for cell in cells):
            usage("--arms: no selected cell has the arm %s" % arm)
    return cells, arms


def open_out(args, server_flags, writer):
    """Makes --out, or compares its plan."""
    compared = {name: value for name, value in vars(args).items()
                if name not in ("out", "resume", "dry_run", "bands", "writer_manifest", "server_flags_file")}
    compared["server_flags"] = server_flags
    compared["writer_manifest_sha256"] = hashlib.sha256(writer.encode()).hexdigest()
    path = os.path.join(args.out, "plan.json")
    if not args.resume:
        try:
            os.mkdir(args.out)
        except FileExistsError:
            usage("--out: %s exists, and --resume was not given" % args.out)
        except OSError as e:
            usage("--out: %s" % e)
        write_json(path, compared)
        return
    try:
        earlier = read_json(path)
    except (OSError, ValueError) as e:
        usage("--resume: %s cannot be read: %s" % (path, e))
    for name in sorted(compared.keys() | earlier.keys()):
        if compared.get(name) != earlier.get(name):
            usage("--resume: %s is not that of %s" % (name, path))
    stop = os.path.join(args.out, "STOP")
    if os.path.exists(stop):
        raise Failure("%s\nthis run is not gone on with" % read_text("--resume", stop).strip())


def main():
    parser = Parser(description="Run the store fault drill and judge it.", allow_abbrev=False)
    for name in ("context", "namespace", "bands", "bands-sha256", "cells", "arms", "out", "server-image", "drill-image",
                 "service-account", "tenant-token-secret", "tenant-prefix", "writer-manifest", "writer-metrics-port",
                 "server-flags-file", "seed"):
        parser.add_argument("--" + name, required=True)
    for name in ("bucket", "node-selector"):
        parser.add_argument("--" + name, required=True, action="append")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    bands = FIGURES.CHECKER.read_bands(args.bands, args.bands_sha256)
    check_values(args)
    cells, arms = choose(args, bands)
    server_flags = read_server_flags(args.server_flags_file)
    writer = read_writer(args.writer_manifest)
    steps, records = plan(bands, cells, arms, args.tenant_prefix)
    if args.dry_run:
        print_plan(steps, records, server_flags)
        return 0
    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, SIGNALS.take)
    run = None
    try:
        open_out(args, server_flags, writer)
        run = Run(args, bands, steps, records, server_flags, writer)
        code = run.run()
        say("the run ends with %d" % code)
    except Failure as e:
        say(str(e))
        code = 1
    except Interrupted as e:
        say("interrupted by signal %d" % e.args[0])
        code = 128 + e.args[0]
    SIGNALS.held = True
    if run:  # only what a signal at the very start of a step's own clean-up left
        run.cluster.delete_made()
    return code


if __name__ == "__main__":
    sys.exit(main())
