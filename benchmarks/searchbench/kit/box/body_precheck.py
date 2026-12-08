#!/usr/bin/env python3
"""Count Body values longer than the loader's cap, before the timed load.

    body_precheck.py [--cap BYTES] OUT_JSON PARQUET...

ravel-cli load stops the whole load at the first log body over 65,536 bytes
(services/ravel-cli/src/load/logs.rs, RowRejected). Parquet string statistics
hold a lexicographic maximum, not a length, so this reads the Body column of
every row group and measures each value's UTF-8 byte length.

Writes OUT_JSON: {"rows", "over_cap", "max_bytes", "cap", "seconds", "files"}.
Exit codes: 0 no body over the cap; 1 at least one is over (OUT_JSON still
written); 2 usage error or an unreadable file.
"""

import argparse
import json
import sys
import time

CAP = 65536


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("--cap", type=int, default=CAP)
    ap.add_argument("out")
    ap.add_argument("parquet", nargs="+")
    args = ap.parse_args(argv)
    try:
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
    except ImportError as e:
        print(f"body_precheck: pyarrow is required: {e}", file=sys.stderr)
        return 2
    t0 = time.monotonic()
    rows = over = longest = 0
    try:
        for path in args.parquet:
            pf = pq.ParquetFile(path)
            for rg in range(pf.metadata.num_row_groups):
                col = pf.read_row_group(rg, columns=["Body"])["Body"]
                lengths = pc.binary_length(col)
                rows += len(col)
                m = pc.max(lengths).as_py()
                if m is not None and m > longest:
                    longest = m
                over += pc.sum(pc.greater(lengths, args.cap)).as_py() or 0
    except (OSError, KeyError, ValueError) as e:
        print(f"body_precheck: {e}", file=sys.stderr)
        return 2
    report = {
        "rows": rows,
        "over_cap": over,
        "max_bytes": longest,
        "cap": args.cap,
        "seconds": round(time.monotonic() - t0, 3),
        "files": args.parquet,
    }
    with open(args.out, "w") as f:
        json.dump(report, f)
        f.write("\n")
    print(json.dumps(report))
    return 1 if over else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
