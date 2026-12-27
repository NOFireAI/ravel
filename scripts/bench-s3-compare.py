#!/usr/bin/env python3
"""Compare one real-S3 bench_report run to the committed envelope.

Usage:
  scripts/bench-s3-compare.py --envelope bench/baselines/s3-envelope.json \\
      --report bench/reports/report-s3.json

Band reasoning: the five runs the envelope summarises were taken at the same
load point on a shared hosted runner, and their latency figures disagree. As
how far the envelope max sits above its min: strict-ack p50 by 40 percent,
strict-ack p99 by 29 percent, warm p50 by 39 percent and cold p50 by 53
percent. A latency figure therefore warns only past the envelope max plus 25
percent, and it is advisory: it is printed and annotated, and does not change
the exit code (ADR-0070 decision 3, as amended on 2026-12-27). Request and byte counts are not timings, but they move between runs
too: GET spans 47,205 to 78,279, by 66 percent, stepping up between the
2026-09-21 and 2026-09-28 runs (one of the envelope's unexplained items), and
bytes read by 10 percent. They have to lie between COUNT_LOWER_BAND_PCT below
the envelope min and the max plus 10 percent, and so do the billed attempt
counts (put_attempts, get_attempts, list_attempts), which
S3 charges on and which a retry regression moves while the call counts stay
put. PUTs, accepted points and matched series, identical across every run, must
equal the envelope exactly. An exact, count or byte figure that is outside its
band, missing from the report, or present twice in it fails the comparison.

This is a separate script from bench-compare.py, not a mode of it: that tool
compares criterion point estimates with one symmetric threshold, while this one
reads a bench_report JSON, checks the environment before comparing anything,
and applies a per-figure band against a range rather than a single number.

Exit codes:
  0  every exact, count and byte figure is present once and inside its band
  1  at least one of them is outside its band, missing or present twice
  2  not a comparison: the environments differ, or an input is unreadable
"""

import argparse
import json
import sys

LATENCY_BAND_PCT = 25.0
# The two bounds of a count or byte figure, each measured from the same source:
# the envelope's min and max over its five real-S3 runs of 2026-09-07 to
# 2026-10-05. The upper bound is this far above the max.
COUNT_BAND_PCT = 10.0
# The lower bound is this far below the min. The min and max are measured, on
# those runs. The two margins are a choice and rest on no measurement: the
# upper one predates this script's exit code, the lower one mirrors it.
#
# Predicted, not measured: the first weekly run after this change has six
# figures outside their bands: PUT, GET, LIST and their three attempt counts,
# which are blocking too and are no lower than the calls. PUT was 150 on
# 2026-12-21 against an exact 128. GET was 95,472 against an upper bound of
# about 86,100. LIST was 50,160, and the harness's second visibility check (per
# receipt) adds a predicted 12,500, which passes the upper bound of 55,176. The
# envelope is recorded again from five runs after this change, as
# bench/baselines/README.md describes, so the weekly job is expected to stay
# red until those five exist (pre-registered on issue #5559).
COUNT_LOWER_BAND_PCT = 10.0

# The kinds whose figures decide the exit code.
BLOCKING_KINDS = ("exact", "count")

# (figure name, path in a bench_report JSON, path in an envelope `runs` entry,
# band kind). The figure name is the report path, so a message naming the
# figure also names where it was looked for.
FIGURES = (
    ("ingest.strict_ack_latency_ms.p50", ("ingest", "strict_ack_latency_ms", "p50"),
     ("strict_ack_latency_ms", "p50"), "latency"),
    ("ingest.strict_ack_latency_ms.p95", ("ingest", "strict_ack_latency_ms", "p95"),
     ("strict_ack_latency_ms", "p95"), "latency"),
    ("ingest.strict_ack_latency_ms.p99", ("ingest", "strict_ack_latency_ms", "p99"),
     ("strict_ack_latency_ms", "p99"), "latency"),
    ("query.warm_latency_ms.p50", ("query", "warm_latency_ms", "p50"),
     ("warm_latency_ms", "p50"), "latency"),
    ("query.warm_latency_ms.p95", ("query", "warm_latency_ms", "p95"),
     ("warm_latency_ms", "p95"), "latency"),
    ("query.warm_latency_ms.p99", ("query", "warm_latency_ms", "p99"),
     ("warm_latency_ms", "p99"), "latency"),
    ("query.cold_latency_ms.p50", ("query", "cold_latency_ms", "p50"),
     ("cold_latency_ms_p50",), "latency"),
    ("s3_requests.put", ("s3_requests", "put"), ("s3_requests", "put"), "exact"),
    ("s3_requests.get", ("s3_requests", "get"), ("s3_requests", "get"), "count"),
    ("s3_requests.list", ("s3_requests", "list"), ("s3_requests", "list"), "count"),
    ("s3_requests.put_attempts", ("s3_requests", "put_attempts"),
     ("s3_requests", "put_attempts"), "count"),
    ("s3_requests.get_attempts", ("s3_requests", "get_attempts"),
     ("s3_requests", "get_attempts"), "count"),
    ("s3_requests.list_attempts", ("s3_requests", "list_attempts"),
     ("s3_requests", "list_attempts"), "count"),
    ("bytes.read", ("bytes", "read"), ("bytes", "read"), "count"),
    ("bytes.written", ("bytes", "written"), ("bytes", "written"), "count"),
    ("ingest.accepted_points", ("ingest", "accepted_points"), ("accepted_points",), "exact"),
    ("query.matched_series", ("query", "matched_series"), ("matched_series",), "exact"),
)

ENV_FIELDS = ("store_backend", "region", "shard_count", "max_flush_delay_ms")


class NotAComparison(Exception):
    pass


class _Object(dict):
    """A JSON object that remembers which of its keys the text repeats."""

    repeated = frozenset()


def _object(pairs):
    out = _Object(pairs)
    if len(out) != len(pairs):
        keys = [key for key, _value in pairs]
        out.repeated = frozenset(key for key in keys if keys.count(key) > 1)
    return out


def _is_repeated(doc, path):
    """Whether any object on `path` holds the path's next key more than once."""
    cur = doc
    for key in path:
        if key in getattr(cur, "repeated", ()):
            return True
        if not isinstance(cur, dict) or key not in cur:
            return False
        cur = cur[key]
    return False


def _dig(doc, path):
    cur = doc
    for key in path:
        if not isinstance(cur, dict) or key not in cur:
            return None
        cur = cur[key]
    return cur


def _number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value


def compute_envelope(runs):
    """Min and max of every compared figure over the envelope's runs."""
    if not runs:
        raise NotAComparison("the envelope has no runs")
    env = {}
    for name, _rpath, run_path, _kind in FIGURES:
        values = []
        for i, run in enumerate(runs):
            v = _number(_dig(run, run_path))
            if v is None:
                raise NotAComparison(f"run {i} has no numeric {'.'.join(run_path)}")
            values.append(v)
        env[name] = {"min": min(values), "max": max(values)}
    return env


def check_environment(envelope_env, report_env):
    """Raise NotAComparison naming the first environment field that differs."""
    if not isinstance(report_env, dict):
        raise NotAComparison("the report has no environment member")
    for field in ENV_FIELDS:
        if envelope_env.get(field) != report_env.get(field):
            raise NotAComparison(
                f"environment field `{field}` differs: envelope "
                f"{envelope_env.get(field)!r}, report {report_env.get(field)!r}"
            )
    ew = envelope_env.get("workload") or {}
    rw = report_env.get("workload") or {}
    for field in sorted(set(ew) | set(rw)):
        if ew.get(field) != rw.get(field):
            raise NotAComparison(
                f"environment field `workload.{field}` differs: envelope "
                f"{ew.get(field)!r}, report {rw.get(field)!r}"
            )


def band(kind, lo, hi):
    """Return (band text, check) where check(value) is True when value is outside."""
    if kind == "exact":
        if lo != hi:
            raise NotAComparison(f"an exact figure has a range in the envelope ({lo} to {hi})")
        return f"== {lo}", lambda v: v != lo
    if kind == "latency":
        limit = hi * (1.0 + LATENCY_BAND_PCT / 100.0)
        return f"<= max +{LATENCY_BAND_PCT:g}% ({limit:.6g})", lambda v: not v <= limit
    lower = lo * (1.0 - COUNT_LOWER_BAND_PCT / 100.0)
    upper = hi * (1.0 + COUNT_BAND_PCT / 100.0)
    text = (f">= min -{COUNT_LOWER_BAND_PCT:g}% ({lower:.6g}) and "
            f"<= max +{COUNT_BAND_PCT:g}% ({upper:.6g})")
    # Zero is outside whatever the envelope holds: a run that issued no request
    # of a counted kind did not do the work.
    return text, lambda v: not (v > 0 and lower <= v <= upper)


def compare(envelope_doc, report):
    """Return (lines, blocking, advisory): the table, and the findings of the
    exact, count and byte figures apart from those of the latency figures.
    Raises NotAComparison on an unusable pair."""
    check_environment(envelope_doc.get("environment") or {}, report.get("environment"))
    stored = envelope_doc.get("envelope") or {}
    lines = []
    blocking = []
    advisory = []
    for name, rpath, _run_path, kind in FIGURES:
        bounds = stored.get(name)
        if not isinstance(bounds, dict) or "min" not in bounds or "max" not in bounds:
            raise NotAComparison(f"the envelope has no bounds for {name}")
        lo, hi = bounds["min"], bounds["max"]
        text, is_outside = band(kind, lo, hi)
        findings = blocking if kind in BLOCKING_KINDS else advisory
        value = _number(_dig(report, rpath))
        if _is_repeated(report, rpath):
            lines.append(f"{name}: REPEATED band {text} envelope min {lo} max {hi}")
            findings.append(f"{name} is in the report more than once")
        elif value is None:
            lines.append(f"{name}: MISSING band {text} envelope min {lo} max {hi}")
            findings.append(f"{name} is missing from the report")
        elif is_outside(value):
            lines.append(f"{name}: {value} band {text} envelope min {lo} max {hi} OUTSIDE")
            findings.append(
                f"{name} = {value} is outside its band {text} (envelope min {lo}, max {hi})")
        else:
            lines.append(f"{name}: {value} band {text} envelope min {lo} max {hi} ok")
    return lines, blocking, advisory


def _load(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh, object_pairs_hook=_object)
    except (OSError, ValueError) as exc:
        raise NotAComparison(f"could not read {path}: {exc}") from exc


def main(argv=None):
    ap = argparse.ArgumentParser(description="compare a real-S3 bench report to the committed envelope")
    ap.add_argument("--envelope", required=True)
    ap.add_argument("--report", required=True)
    args = ap.parse_args(argv)
    try:
        envelope_doc = _load(args.envelope)
        report = _load(args.report)
        lines, blocking, advisory = compare(envelope_doc, report)
    except NotAComparison as exc:
        print(f"bench-s3-compare: not a comparison: {exc}", file=sys.stderr)
        # On stdout too, as an annotation, so a refused pair is visible in the run.
        print(f"::error::bench-s3-compare: not a comparison: {exc}")
        return 2
    print(f"bench-s3-compare: {args.report} against {args.envelope}")
    for line in lines:
        print(line)
    for finding in blocking:
        print(f"::error::{finding}")
    for finding in advisory:
        print(f"::warning::{finding}")
    print(f"{len(blocking)} blocking and {len(advisory)} advisory findings over {len(FIGURES)} figures")
    return 1 if blocking else 0


if __name__ == "__main__":
    sys.exit(main())
