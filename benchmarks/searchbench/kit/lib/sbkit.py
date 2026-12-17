#!/usr/bin/env python3
"""run.toml checks for the searchbench launch kit (ADR-4991).

launch.sh, fetch.sh, teardown.sh and judge run this on the operator's machine
and box/run.sh runs it on the box, so it uses the standard library only and
runs on Python 3.6. The TOML subset parser comes from the existing launch
kit's lib/kit.py (benchmarks/clickbench/kit/lib/kit.py): launch.sh stages that
file beside this one in the kit tarball, and in a checkout it is found at its
repository path.

Subcommands (exit 0 on success, 2 on a refusal, 3 when `get` names a key the
file lacks and that has no default, 64 on bad usage):

  check-run FILE        refuse a run.toml that misses a required key, holds a
                        key or table it does not know (named), or holds a
                        malformed or disallowed value (named)
  get FILE KEY          print one value, the default when FILE leaves the key
                        out; an array prints one item per line
  resolved-run FILE OUT write FILE's keys to OUT with every default filled in
                        and hits_reference left out (it is a local path that
                        never leaves the operator's machine)
  const NAME            print one of the pinned constants below (the
                        searchbench URL and commit, the corpus URI, region
                        and size)

judge and compare-rows also import it for what they share: tag ranges
(norm_tag, expand_tags), what a statement's text says about its order
(ts_topk) and the tie-aware comparison of two answers (compare_answers,
ADR-5173 decision 3).
"""

import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
for _cand in (HERE, os.path.join(HERE, "..", "..", "..", "clickbench", "kit", "lib")):
    if os.path.isfile(os.path.join(_cand, "kit.py")):
        sys.path.insert(0, os.path.abspath(_cand))
        break
import kit as base  # noqa: E402

Refusal = base.Refusal
parse_toml = base.parse_toml

DATASET_ROWS = {
    "otel_logs_1m": 1000000,
    "otel_logs_100m": 100000000,
    "otel_logs_1b": 1000000000,
}
REGION = "us-east-1"
SEARCHBENCH_URL = "https://github.com/quickwit-oss/searchbench"
SEARCHBENCH_SHA = "1c980fe76da93132c3010d974e5746df7d276b10"
CORPUS_URI = "s3://public-pme/text_bench/part_000.parquet"
CORPUS_REGION = "eu-west-3"
CORPUS_BYTES = 40991166725
CONSTANTS = ("SEARCHBENCH_URL", "SEARCHBENCH_SHA", "CORPUS_URI", "CORPUS_REGION", "CORPUS_BYTES")

REQUIRED = ("ravel_sha", "dataset", "region", "bucket", "prefix", "data_bucket",
            "instance_profile", "tenant", "shards")
DEFAULTS = (
    ("instance_type", "m8gd.4xlarge"),
    ("max_hours", 24),
    ("repo_url", "https://github.com/NOFireAI/ravel.git"),
    ("server_extra_flags", []),
)
OPTIONAL = ("rounds", "subnet", "security_group", "key_name", "ami", "hits_reference",
            "compact_bucket_concurrency", "compact_cursor_budget_bytes")
LOCAL_ONLY = ("hits_reference",)

_PATTERNS = {
    "ravel_sha": (r"^[0-9a-f]{40}$", "a full 40-character lowercase hex SHA"),
    "bucket": (r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", "a bucket name"),
    "data_bucket": (r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", "a bucket name"),
    "prefix": (r"^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$",
               "letters, digits, . _ - and inner / only"),
    "instance_profile": (r"^[A-Za-z0-9+=,.@_-]{1,128}$", "an instance profile name"),
    "tenant": (r"^[A-Za-z0-9_-]{1,64}$", "letters, digits, _ and - (at most 64)"),
    "instance_type": (r"^[a-z0-9-]+\.[a-z0-9-]+$", "an instance type"),
    "repo_url": (r"^https://[A-Za-z0-9./_-]+$", "an https URL"),
    "subnet": (r"^subnet-[0-9a-f]+$", "subnet-<hex>"),
    "security_group": (r"^sg-[0-9a-f]+$", "sg-<hex>"),
    "key_name": (r"^[A-Za-z0-9._ -]{1,255}$", "a key pair name"),
    "ami": (r"^ami-[0-9a-f]+$", "ami-<hex>"),
}


def _int(where, key, v, lo, hi):
    if isinstance(v, bool) or not isinstance(v, int) or not lo <= v <= hi:
        raise Refusal("%s: %s must be an integer from %d to %d, got %r" % (where, key, lo, hi, v))


def check_run(path):
    data = parse_toml(path)
    where = "run.toml %s" % path
    known = set(REQUIRED) | set(k for k, _ in DEFAULTS) | set(OPTIONAL)
    for key in sorted(data):
        if isinstance(data[key], dict):
            raise Refusal("%s: unknown table [%s]" % (where, key))
        if key == "data_prefix":
            raise Refusal("%s: unknown key 'data_prefix': Ravel's S3 store writes its "
                          "objects at the bucket root, so name a dedicated data_bucket" % where)
        if key not in known:
            raise Refusal("%s: unknown key '%s'" % (where, key))
    for key in REQUIRED:
        if key not in data:
            raise Refusal("%s: missing required key '%s'" % (where, key))
    for key, (pattern, what) in sorted(_PATTERNS.items()):
        if key in data:
            v = data[key]
            if not isinstance(v, str) or not re.match(pattern, v):
                raise Refusal("%s: %s must be %s, got %r" % (where, key, what, v))
    if data["dataset"] not in DATASET_ROWS:
        raise Refusal("%s: dataset must be one of %s, got %r"
                      % (where, ", ".join(sorted(DATASET_ROWS)), data["dataset"]))
    if data["region"] != REGION:
        raise Refusal("%s: region must be %s (the bucket and the box share the published "
                      "run's region), got %r" % (where, REGION, data["region"]))
    if data["data_bucket"] == data["bucket"]:
        raise Refusal("%s: data_bucket must differ from bucket: teardown.sh empties "
                      "data_bucket, and bucket holds %s/runs/" % (where, data["prefix"]))
    _int(where, "shards", data["shards"], 1, 1024)
    if "rounds" in data:
        _int(where, "rounds", data["rounds"], 1, 10)
    if "max_hours" in data:
        _int(where, "max_hours", data["max_hours"], 1, 48)
    if "compact_bucket_concurrency" in data:
        _int(where, "compact_bucket_concurrency", data["compact_bucket_concurrency"], 1, 64)
    if "compact_cursor_budget_bytes" in data:
        _int(where, "compact_cursor_budget_bytes", data["compact_cursor_budget_bytes"], 1, 1099511627776)
    flags = data.get("server_extra_flags", [])
    if not isinstance(flags, list):
        raise Refusal("%s: server_extra_flags must be an array of strings" % where)
    for f in flags:
        if not isinstance(f, str) or not f or re.search(r"[\s'\"\\$`]", f):
            raise Refusal("%s: server_extra_flags entry %r must be a non-empty string with "
                          "no whitespace, quote, backslash, $ or backtick" % (where, f))
    if "hits_reference" in data and (not isinstance(data["hits_reference"], str)
                                     or not data["hits_reference"]):
        raise Refusal("%s: hits_reference must be a non-empty path" % where)
    return data


def resolved(data):
    out = dict(data)
    for key, default in DEFAULTS:
        out.setdefault(key, default)
    out.setdefault("rounds", 3 if data["dataset"] == "otel_logs_1b" else 1)
    return out


def norm_tag(t):
    """Q7, Q07 and q07 name one statement; anything else is returned as is."""
    m = re.fullmatch(r"[Qq]0*([0-9]+)", str(t).strip()) if t is not None else None
    return "Q%d" % int(m.group(1)) if m else str(t)


def expand_tags(ranges, what="common_set"):
    """["Q01-Q03", "Q07"] as ["Q01", "Q02", "Q03", "Q07"]."""
    tags = []
    for r in ranges:
        m = re.match(r"^Q(\d+)-Q(\d+)$", str(r)) or re.match(r"^Q(\d+)()$", str(r))
        if not m:
            raise Refusal("%s entry %r is not Qnn or Qnn-Qmm" % (what, r))
        lo = int(m.group(1))
        hi = int(m.group(2) or lo)
        tags.extend("Q%02d" % i for i in range(lo, hi + 1))
    return tags


# --- ts-ordered TopK statements (ADR-5173) -----------------------------------

STRING_LITERAL = re.compile(r"'(?:[^']|'')*'")
_ORDER_BY = re.compile(r"\bORDER\s+BY\b", re.IGNORECASE)
_ORDER_BY_TS = re.compile(r"\bORDER\s+BY\s+(?:\"ts\"|ts)(?![\w.\"(])(?:\s+(ASC|DESC)\b)?"
                          r"(?:\s+NULLS\s+(?:FIRST|LAST)\b)?\s*(,)?", re.IGNORECASE)
_LIMIT_N = re.compile(r"\bLIMIT\s+(\d+)\b", re.IGNORECASE)
_OFFSET_N = re.compile(r"\bOFFSET\s+(\d+)\b", re.IGNORECASE)


def ts_topk(query):
    """What a statement's text says about its order: None unless its last
    ORDER BY leads with the bare ts column and a LIMIT follows it, else
    {"direction": "ASC" or "DESC", "limit": k, "offset": m, "more_keys": bool}.
    Keywords inside a string literal do not count. The text is all the kit has:
    /api/v1/sql returns no explain line."""
    code = STRING_LITERAL.sub("''", query)
    orders = list(_ORDER_BY.finditer(code))
    if not orders:
        return None
    m = _ORDER_BY_TS.match(code, orders[-1].start())
    if not m:
        return None
    limit = _LIMIT_N.search(code, m.end())
    if not limit:
        return None
    offset = _OFFSET_N.search(code, m.end())
    return {"direction": (m.group(1) or "ASC").upper(), "limit": int(limit.group(1)),
            "offset": int(offset.group(1)) if offset else 0, "more_keys": bool(m.group(2))}


def compare_answers(spec, cols_a, rows_a, cols_b, rows_b):
    """ADR-5173 decision 3 for two answers to one ts-ordered TopK statement
    whose spec ts_topk gave. Returns (same, detail, tied): tied counts the
    cuts at which two same answers hold other rows.

    The answers are the same when they hold the same multiset of ts values and
    the same rows for every ts value that is not at a cut. A cut is the last ts
    value of an answer that holds its full LIMIT, and the first one when the
    statement has an OFFSET: rows tying there are the ones SQL leaves open, and
    the two answers may hold different ones. Any other ts value lies wholly
    inside the answer, so its rows must match, in any order among themselves.
    A statement with a further sort key is compared row for row, in order.
    An answer whose ts cells are not in the statement's order is not the same
    as anything."""
    def differ(detail):
        return False, detail, 0

    if cols_a != cols_b:
        return differ("the columns differ: %s and %s" % (json.dumps(cols_a), json.dumps(cols_b)))
    if cols_a.count("ts") != 1:
        return differ("the answers have %d columns named ts, need one" % cols_a.count("ts"))
    i = cols_a.index("ts")
    for name, rows in (("first", rows_a), ("second", rows_b)):
        for r in rows:
            if not isinstance(r, list) or len(r) != len(cols_a):
                return differ("a row of the %s answer does not have %d cells" % (name, len(cols_a)))
            if isinstance(r[i], bool) or not isinstance(r[i], int):
                return differ("a ts cell of the %s answer is %s, not an integer" % (name, json.dumps(r[i])))
        if len(rows) > spec["limit"]:
            return differ("the %s answer holds %d rows, more than its LIMIT %d"
                          % (name, len(rows), spec["limit"]))
        desc = spec["direction"] == "DESC"
        for n in range(1, len(rows)):
            if rows[n][i] != rows[n - 1][i] and (rows[n][i] > rows[n - 1][i]) == desc:
                return differ("the %s answer is not in ORDER BY ts %s order at row %d"
                              % (name, spec["direction"], n + 1))
    if spec["more_keys"]:
        if rows_a == rows_b:
            return True, "%d rows equal in order (the statement has a further sort key)" % len(rows_a), 0
        n = next((k for k, (a, b) in enumerate(zip(rows_a, rows_b)) if a != b), min(len(rows_a), len(rows_b)))
        return differ("the statement has a further sort key, so the rows must be equal in order; "
                      "they differ from row %d" % (n + 1))
    groups = []
    for rows in (rows_a, rows_b):
        by_ts = {}
        for r in rows:
            by_ts.setdefault(r[i], []).append(json.dumps(r, sort_keys=True))
        groups.append({ts: sorted(keys) for ts, keys in by_ts.items()})
    ga, gb = groups
    counts_a = {ts: len(keys) for ts, keys in ga.items()}
    counts_b = {ts: len(keys) for ts, keys in gb.items()}
    if counts_a != counts_b:
        odd = sorted(ts for ts in set(counts_a) | set(counts_b) if counts_a.get(ts, 0) != counts_b.get(ts, 0))
        return differ("the ts multisets differ at %d value(s); ts %d is held %d time(s) by the first "
                      "answer and %d by the second"
                      % (len(odd), odd[0], counts_a.get(odd[0], 0), counts_b.get(odd[0], 0)))
    cuts = set()
    if ga:
        last, first = (min, max) if spec["direction"] == "DESC" else (max, min)
        if len(rows_a) == spec["limit"]:
            cuts.add(last(ga))
        if spec["offset"] > 0:
            cuts.add(first(ga))
    for ts in sorted(ga):
        if ts not in cuts and ga[ts] != gb[ts]:
            return differ("the rows at ts %d differ, and that ts is not at a cut: the first answer holds "
                          "%s there and the second %s" % (ts, ga[ts][0] if len(ga[ts]) == 1 else
                                                          "%d rows" % len(ga[ts]),
                                                          gb[ts][0] if len(gb[ts]) == 1 else "other rows"))
    tied = sum(1 for ts in cuts if ga[ts] != gb[ts])
    if tied:
        return True, ("%d rows, the same ts multiset; the rows tying at the cut (ts %s) differ, which SQL "
                      "leaves open" % (len(rows_a), ", ".join(str(t) for t in sorted(cuts)))), tied
    return True, "%d rows, the same ts multiset and the same rows" % len(rows_a), 0


def _toml_value(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, list):
        return "[" + ", ".join(_toml_value(i) for i in v) + "]"
    if isinstance(v, str):
        return json.dumps(v)
    return str(v)


def resolved_run(path, out):
    data = resolved(check_run(path))
    lines = ["# Resolved by launch.sh from the operator's run.toml: every default",
             "# filled in, local-only keys left out."]
    for key in sorted(data):
        if key not in LOCAL_ONLY:
            lines.append("%s = %s" % (key, _toml_value(data[key])))
    with open(out, "w") as f:
        f.write("\n".join(lines) + "\n")


def main(argv):
    if len(argv) < 2:
        print(__doc__, file=sys.stderr)
        return 64
    cmd, args = argv[1], argv[2:]
    try:
        if cmd == "check-run" and len(args) == 1:
            check_run(args[0])
        elif cmd == "get" and len(args) == 2:
            data = resolved(check_run(args[0]))
            if args[1] not in data:
                print("sbkit: %s: no key %s" % (args[0], args[1]), file=sys.stderr)
                return 3
            v = data[args[1]]
            for item in (v if isinstance(v, list) else [v]):
                print(_toml_value(item) if isinstance(item, bool) else item)
        elif cmd == "resolved-run" and len(args) == 2:
            resolved_run(*args)
        elif cmd == "const" and len(args) == 1 and args[0] in CONSTANTS:
            print(globals()[args[0]])
        else:
            print(__doc__, file=sys.stderr)
            return 64
    except Refusal as e:
        print("sbkit: %s" % e, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
