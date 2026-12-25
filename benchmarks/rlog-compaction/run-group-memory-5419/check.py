#!/usr/bin/env python3
"""Reads the run documents beside it, prints every reported figure with its
file and line, and checks the bands pre-registered in
../scatter-group-memory-2026-12-25.md.

Judges runs c and d of each size, and e where a third run was made. Runs a
and b shared the host with another task's build and are not read, unless the
two letters are given as arguments: `check.py a b` judges those runs by the
same rules, and its output is kept as check-ab.out.

Exit 0: every figure present exactly once and every band held. Exit 1: a
figure missing, duplicated or outside its band.
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
SIZES = [256, 512, 1024]
STAGES = ["partition", "push", "read", "append"]
SPILL = [
    "spill: partition (scatter_spill::partition_group)",
    "spill: push (ExtentWriter::push_pieces)",
    "spill: read + decode + gather (other scatter_spill)",
]
BUILD_READ = "build: read back (load_window, ExtentReader)"
BUILD_APPEND = "build: append (append_row_runs, batch take)"
failures = []


def fail(msg):
    failures.append(msg)
    print(f"FAIL {msg}")


class Doc:
    """A pretty-printed run document, read by line so that a key's line is
    known and a key given twice in one object is seen."""

    def __init__(self, name):
        self.name = name
        text = (HERE / f"{name}.json").read_text()
        self.doc = json.loads(text)
        self.lines = text.splitlines()

    def at(self, *path):
        lo, hi = 0, len(self.lines)
        hit = None
        for depth, key in enumerate(path, 1):
            pad = "  " * depth
            head = f"{pad}{json.dumps(key)}: "
            hits = [i for i in range(lo, hi) if self.lines[i].startswith(head)]
            if len(hits) != 1:
                fail(f"{self.name}: {'.'.join(path)} appears {len(hits)} times, want 1")
                return None, None
            hit = hits[0]
            lo = hit + 1
            if self.lines[hit].endswith(("{", "[")):
                hi = next(i for i in range(lo, hi) if self.lines[i].startswith((pad + "}", pad + "]")))
        value = self.doc
        for key in path:
            value = value[key]
        if value is None:
            fail(f"{self.name}: {'.'.join(path)} is null")
        return value, hit + 1

    def samples(self, stage):
        rows = [r for r in self.doc["run"]["profile"]["scatter_stages"] if r["stage"] == stage]
        needle = f'"stage": {json.dumps(stage)}'
        hits = [i for i, l in enumerate(self.lines) if l.strip().rstrip(",") == needle]
        if len(rows) != 1 or len(hits) != 1:
            fail(f"{self.name}: stage {stage!r} appears {len(rows)} times, want 1")
            return None, None
        return rows[0]["samples"], hits[0] + 1


def meta(name):
    out = {}
    for line in (HERE / f"{name}.meta").read_text().splitlines():
        key, _, value = line.partition(": ")
        if key in out:
            fail(f"{name}.meta: {key} appears twice")
        out[key] = value
    return out


def band(label, value, lo, hi):
    held = lo <= value <= hi
    word = "HIT" if held else ("OUT, above" if value > hi else "OUT, below")
    print(f"{word}: {label} = {value:.4f}, band {lo} to {hi}")
    if not held:
        failures.append(f"{label} {value:.4f} outside {lo} to {hi}")


def load(build, mib, arm):
    name = f"{build}-{mib}-{arm}"
    d = Doc(name)
    m = meta(name)
    want = {
        ("run", "records_in"): 5979022,
        ("run", "records_out"): 5979022,
        ("run", "route"): "scatter",
        ("run", "scatter", "scatter_rows"): 5979022,
        ("run", "scatter", "fallback_rows"): 0,
        ("run", "scatter", "group_memory_bytes"): mib << 20,
        ("run", "scatter", "spill_workers"): 3,
        ("run", "scatter", "range_workers"): 3,
        ("run", "scatter", "encode_tasks"): 2,
        ("run", "build", "profiling_feature"): build == "prof",
        ("host", "available_parallelism"): 4,
        ("checks", "failures"): [],
    }
    for path, expected in want.items():
        got, _ = d.at(*path)
        if got != expected:
            fail(f"{name}: {'.'.join(path)} {got}, want {expected}")
    if m.get("exit") != "0":
        fail(f"{name}: exit {m.get('exit')}")
    if not float(m["load_1m_before"]) < 2:
        fail(f"{name}: load before {m['load_1m_before']}, want under 2")
    for key in ("build_processes_before", "build_processes_after"):
        if m.get(key) != "0":
            fail(f"{name}: {key} {m.get(key)}, want 0")
    f = {"name": name, "meta": m}
    for key, path in {
        "groups": ("run", "scatter", "spill_groups"),
        "fragments": ("run", "scatter", "spill_fragments"),
        "rows_per_fragment": ("run", "scatter", "spill_fragment_rows_mean"),
        "tracked_peak": ("run", "scatter", "spill_peak_tracked_bytes"),
        "process_peak": ("run", "peaks", "total_bytes"),
        "scratch_over_stored": ("run", "scatter", "scratch_over_stored"),
        "cpu": ("run", "cpu_us_per_input_row"),
        "wall_s": ("run", "wall_s"),
        "spill_cpu": ("run", "scatter", "stages", "spill_cpu_us_per_record"),
        "build_cpu": ("run", "scatter", "stages", "build_cpu_us_per_record"),
        "read": ("run", "scatter", "stages", "build_read_wall_us_per_record"),
        "append": ("run", "scatter", "stages", "build_append_wall_us_per_record"),
        "binary": ("run", "build", "binary_blake3"),
        "segments": ("run", "output_identity", "l1_segments_blake3"),
        "record": ("run", "output_identity", "compaction_record_blake3"),
    }.items():
        f[key], line = d.at(*path)
        print(f"  {name}.json:{line} {key} {f[key]}")
    if build == "prof":
        f["samples"] = {}
        rows = d.doc["run"]["profile"]["scatter_stages"]
        for stage in SPILL + [BUILD_READ, BUILD_APPEND]:
            f["samples"][stage], line = d.samples(stage)
            print(f"  {name}.json:{line} samples {f['samples'][stage]} {stage}")
        if None in f["samples"].values():
            return f
        f["spill_samples"] = sum(f["samples"][s] for s in SPILL)
        f["build_samples"] = sum(r["samples"] for r in rows if r["stage"].startswith("build:"))
        print(f"  {name}.json sums: spill samples {f['spill_samples']} build samples {f['build_samples']}")
    if None in f.values():
        return f
    limit = 3 * (mib << 20)
    held = f["tracked_peak"] < limit
    print(f"{'HIT' if held else 'OUT, above'}: d. {name} tracked peak = {f['tracked_peak']}, band under {limit}")
    if not held:
        failures.append(f"d. {name} tracked peak {f['tracked_peak']} not under {limit}")
    if not 0 < f["fragments"] <= f["groups"] * 1250:
        fail(f"{name}: {f['fragments']} fragments from {f['groups']} groups of 1250 streams")
    band(f"{name} scratch over stored", f["scratch_over_stored"], 3.0, 6.0)
    band(f"{name} process CPU us/record", f["cpu"], 25, 50)
    band(f"{name} wall s", f["wall_s"], 40, 160)
    return f


def mean(xs):
    return sum(xs) / len(xs)


def main():
    runs = {}
    letters = sys.argv[1:3] if len(sys.argv) == 3 else ["c", "d"]
    arms_of = {
        mib: letters + (["e"] if (HERE / f"rel-{mib}-e.json").exists() else [])
        for mib in SIZES
    }
    absent = [
        f"{build}-{mib}-{arm}.{ext}"
        for mib in SIZES
        for arm in arms_of[mib]
        for build in ("rel", "prof")
        for ext in ("json", "meta")
        if not (HERE / f"{build}-{mib}-{arm}.{ext}").exists()
    ]
    if absent:
        print(f"FAIL missing run files: {', '.join(absent)}")
        return 1
    for mib in SIZES:
        arms = arms_of[mib]
        for arm in arms:
            for build in ("rel", "prof"):
                runs[build, mib, arm] = load(build, mib, arm)
        if any(v is None for r in runs.values() for v in r.values()) or any(
            n is None for r in runs.values() for n in r.get("samples", {}).values()
        ):
            print("\na figure is missing or given twice, no band judged")
            print(f"{len(failures)} failure(s)")
            return 1
        for arm in arms:
            r, p = runs["rel", mib, arm], runs["prof", mib, arm]
            share = lambda s, whole: p["samples"][s] / p[whole]
            # Primary basis: release-build figures, the profile build giving
            # only the split of the spill's CPU.
            r["partition"] = share(SPILL[0], "spill_samples") * r["spill_cpu"]
            r["push"] = share(SPILL[1], "spill_samples") * r["spill_cpu"]
            r["four"] = sum(r[s] for s in STAGES)
            # Second basis: all four stages as sampled CPU shares.
            r["four_cpu"] = (
                r["partition"]
                + r["push"]
                + (share(BUILD_READ, "build_samples") + share(BUILD_APPEND, "build_samples"))
                * r["build_cpu"]
            )
            # Third basis: no sampling, decode and gather included.
            r["unsampled"] = r["spill_cpu"] + r["read"] + r["append"]

    print("\nper release run (us/record)")
    for (build, mib, arm), r in sorted(runs.items(), key=lambda x: (x[0][0], x[0][1], x[0][2])):
        m = r["meta"]
        tail = ""
        if build == "rel":
            tail = " ".join(f"{k} {r[k]:.3f}" for k in STAGES + ["four", "four_cpu", "unsampled"])
        print(f"{r['name']}: load {m['load_1m_before']}/{m['load_1m_after']} waited {m['waited_for_load_s']} s cpu {r['cpu']:.3f} wall {r['wall_s']:.2f} {tail}")

    rel = {mib: [r for (b, s, _), r in runs.items() if b == "rel" and s == mib] for mib in SIZES}
    print("\nper size (means of the release runs; times in us/record)")
    print("| Group memory | Groups | Fragments | Rows per fragment | Partition | Push | Read back | Append | Four stages | Process CPU | Wall s | Tracked peak bytes (max) | Scratch / stored |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    size = {}
    for mib in SIZES:
        rs = rel[mib]
        every = [r for (_, s, _), r in runs.items() if s == mib]
        for key in ("groups", "fragments", "rows_per_fragment", "scratch_over_stored"):
            if len({r[key] for r in every}) != 1:
                fail(f"{mib} MiB: {key} differs between runs: {[r[key] for r in every]}")
        s = {k: mean([r[k] for r in rs]) for k in STAGES + ["four", "four_cpu", "unsampled", "cpu", "wall_s"]}
        s.update({k: rs[0][k] for k in ("groups", "fragments", "rows_per_fragment", "scratch_over_stored")})
        s["peak"] = max(r["tracked_peak"] for r in rs)
        size[mib] = s
        print(f"| {mib} MiB | {s['groups']} | {s['fragments']} | {s['rows_per_fragment']:.2f} | "
              + " | ".join(f"{s[k]:.3f}" for k in STAGES + ["four", "cpu"])
              + f" | {s['wall_s']:.2f} | {s['peak']} | {s['scratch_over_stored']:.3f} |")
    for key in ("four_cpu", "unsampled"):
        print(f"{key}: " + ", ".join(f"{mib} MiB {size[mib][key]:.3f}" for mib in SIZES))

    print("\nbands")
    if len({size[m]["groups"] for m in SIZES}) != 3:
        fail("two sizes cut the same number of groups: the fixture cannot compare them")
    band("a. fragments 512/256", size[512]["fragments"] / size[256]["fragments"], 0.45, 0.55)
    band("a. fragments 1024/256", size[1024]["fragments"] / size[256]["fragments"], 0.20, 0.30)
    band("b. four stages 512/256", size[512]["four"] / size[256]["four"], 0.80, 0.95)
    band("c. four stages 1024/512", size[1024]["four"] / size[512]["four"], 0.92, 1.08)
    pair = {mib: mean([r["four"] for r in rel[mib][:2]]) for mib in SIZES}
    if any(len(rel[mib]) == 3 for mib in SIZES):
        print(f"b and c on runs c and d alone, not judged: 512/256 {pair[512] / pair[256]:.4f}, 1024/512 {pair[1024] / pair[512]:.4f}")
    print("d. tracked peak under group memory times 3: judged per run above")
    ids = {(r["segments"], r["record"]) for r in runs.values()}
    print(f"e. output identities over {len(runs)} runs: {len(ids)}")
    for segments, record in sorted(ids):
        print(f"   segments {segments} record {record}")
    if len(ids) != 1:
        fail("output identity differs between runs")
    for build in ("rel", "prof"):
        binaries = {r["binary"] for (b, _, _), r in runs.items() if b == build}
        if len(binaries) != 1:
            fail(f"{build} runs used {len(binaries)} binaries, want 1")
    for mib in SIZES:
        four = [r["four"] for r in rel[mib]]
        spread = abs(four[0] - four[1]) / min(four[:2])
        print(f"   {mib} MiB four stages per run: {', '.join(f'{x:.4f}' for x in four)}")
        band(f"f. {mib} MiB spread of {letters[0]} and {letters[1]}", spread, 0, 0.05)
        if spread > 0.05 and len(four) != 3:
            fail(f"f. {mib} MiB needs a third run, e")
    print("\nsecond and third basis, reported, no band")
    for key in ("four_cpu", "unsampled"):
        print(f"{key} 512/256 {size[512][key] / size[256][key]:.4f}, 1024/512 {size[1024][key] / size[512][key]:.4f}, "
              f"512 less 256 {size[512][key] - size[256][key]:.3f} us/record")

    print(f"\n{len(failures)} failure(s)")
    for f in failures:
        print(f"  {f}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
