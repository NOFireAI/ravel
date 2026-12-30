"""Turn proxy.py's record.jsonl into the checked-in fixture format.

Usage: python3 build_fixture.py record.jsonl > grafana-<v>-tempo-<v>.jsonl

Marks each pair with its client (from the User-Agent), keeps only the
Accept request header, and drops repeats of one request shape.
"""
import json
import re
import sys

seen = set()
for line in open(sys.argv[1]):
    rec = json.loads(line)
    agent = rec["request_headers"].get("User-Agent", "")
    rec["client"] = "grafana" if agent.startswith("Grafana") else "direct"
    rec["request_headers"] = {k: v for k, v in rec["request_headers"].items() if k == "Accept"}
    shape = (
        rec["client"],
        re.sub(r"(start|end)=\d+", r"\1=N", rec["path"]),
        rec["request_headers"].get("Accept"),
        rec["status"],
    )
    if shape in seen:
        continue
    seen.add(shape)
    print(json.dumps(rec, sort_keys=True))
