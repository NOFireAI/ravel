#!/usr/bin/env python3
"""The dollar figures of the cost guides follow from what they cite.

Usage: check-cost-figures.py [ROOT]     (default: the repository of this script)

docs/guides/cost-model.md, "Worked example": each row's formula is evaluated
with the inputs of the table above it, and the 30-day amount, the sum and the
amounts of the "To scale it" list must be what it gives. So must the amounts of
"Rows per object".

docs/guides/cost-measured-run.md, "Savings, ranked": the same for each formula
with the same inputs, and the rows are in the order of their cost.

docs/guides/cost-measured-run.md and README.md: the request table, the unit
costs, the background share and the start of the server must be those of
scripts/bench/cost-runs/<run id>.json, the economics.json of the run that the
guide names.

It does not show that a formula is right: that is a matter of counted requests,
services/ravel-server/tests/cost_example_scaling.rs.

Exit codes: 0 clean, 1 a figure is missing or differs, 2 could not check (a
page, table, input or run file is missing or has another shape), 64 bad usage.
"""

import ast
import json
import operator
import os
import re
import sys
from fractions import Fraction

MODEL = "docs/guides/cost-model.md"
MEASURED = "docs/guides/cost-measured-run.md"
README = "README.md"
RUNS = "scripts/bench/cost-runs"

INPUTS = set("MTGLSPFQpg")
OPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
}


class CannotCheck(Exception):
    pass


def read(root, path):
    try:
        with open(os.path.join(root, path), encoding="utf-8") as f:
            return f.read()
    except OSError as e:
        raise CannotCheck(f"{path}: {e.strerror}") from e


def number(text):
    try:
        return Fraction(text.replace(",", "").replace("$", "").strip())
    except ValueError as e:
        raise CannotCheck(f"not a number: {text!r}") from e


def evaluate(formula, inputs):
    """A formula as the guide writes it: `8,640 x M x (2p + (P - 1) x g)`."""
    source = re.sub(r"(?<=\d),(?=\d{3})", "", formula)
    source = re.sub(r"\bx\b", "*", source)
    source = re.sub(r"(\d)([A-Za-z])", r"\1*\2", source)

    def value(node):
        if isinstance(node, ast.BinOp) and type(node.op) in OPS:
            return OPS[type(node.op)](value(node.left), value(node.right))
        if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
            return Fraction(str(node.value))
        if isinstance(node, ast.Name) and node.id in inputs:
            return inputs[node.id]
        raise CannotCheck(f"cannot evaluate `{formula}`")

    try:
        return value(ast.parse(source, mode="eval").body)
    except (SyntaxError, ZeroDivisionError) as e:
        raise CannotCheck(f"cannot evaluate `{formula}`: {e}") from e


def dollars(amount, places=2):
    """Rounded half up, as by hand."""
    units = int(amount * 10**places + Fraction(1, 2))
    return f"${units // 10**places}.{units % 10**places:0{places}d}"


def table(text, page, header):
    """The rows under the table whose header line starts with `header`."""
    lines = text.splitlines()
    at = [i for i, line in enumerate(lines) if line.startswith(header)]
    if len(at) != 1:
        raise CannotCheck(f"{page}: {len(at)} tables start with {header!r}, want 1")
    rows = []
    for line in lines[at[0] + 2 :]:
        if not line.startswith("|"):
            break
        rows.append([cell.strip() for cell in line.strip().strip("|").split("|")])
    if not rows:
        raise CannotCheck(f"{page}: the table {header!r} has no rows")
    return rows


def flat(text):
    return " ".join(text.split())


def section(text, page, start, end):
    i = text.find(start)
    j = text.find(end, i + 1)
    if i < 0 or j < 0:
        raise CannotCheck(f"{page}: no text from {start!r} to {end!r}")
    return flat(text[i:j])


def check_model(text, findings):
    example = text[text.find("## Worked example") :]
    inputs = {row[1]: number(row[2]) for row in table(example, MODEL, "| Input | Symbol |")}
    if set(inputs) != INPUTS:
        raise CannotCheck(f"{MODEL}: the inputs are {sorted(inputs)}, want {sorted(INPUTS)}")

    *rows, total = table(example, MODEL, "| Work | Per day | 30 days |")
    if total[0] != "**Sum**":
        raise CannotCheck(f"{MODEL}: the last row of the worked example is not the sum")
    formulas = {}
    for name, formula, *_ in rows:
        if not (formula.startswith("`") and formula.endswith("`")):
            raise CannotCheck(f"{MODEL}: the row {name!r} has no formula")
        formulas[name] = formula.strip("`")

    def month(name, **changed):
        if name not in formulas:
            raise CannotCheck(f"{MODEL}: the worked example has no row {name!r}")
        values = {**inputs, **{k: Fraction(v) for k, v in changed.items()}}
        return 30 * evaluate(formulas[name], values)

    for name, _, amount, *_ in rows:
        want = dollars(month(name))
        if amount != want:
            findings.append(f"{MODEL}: {name}: the formula gives {want}, the page has {amount}")
    want = f"**{dollars(sum(month(name) for name in formulas))}**"
    if total[2] != want:
        findings.append(f"{MODEL}: the sum is {want}, the page has {total[2]}")

    ingest, reconcile = "Ingest", "Admission reconcile"
    listings, queries = "Maintenance, listings of recent hours", "Queries, before they read data"
    scale = section(example, MODEL, "To scale it, change one input at a time:", "### Rows per object")
    for name, changed in (
        (ingest, {"S": 1}),
        (queries, {"S": 1}),
        (ingest, {"G": 3, "L": 10}),
        (reconcile, {"G": 3, "L": 10}),
        (listings, {"G": 3, "L": 10}),
    ):
        want = f"from {dollars(month(name))} to {dollars(month(name, **changed))}"
        if want not in scale:
            findings.append(f"{MODEL}: 'To scale it' does not have {want!r} ({name}, {changed})")

    for count, amount, *_ in table(example, MODEL, "| Rows per object | Dollars"):
        want = dollars(2 * inputs["p"] * 10**9 / number(count))
        if amount != want:
            findings.append(f"{MODEL}: {count} rows per object give {want}, the page has {amount}")
    return evaluate(formulas[queries], {**inputs, "Q": Fraction(1000)}), inputs


def check_savings(text, inputs, findings):
    last = None
    for name, formula, amount, *_ in table(text, MEASURED, "| Requests | Per day | 30 days |"):
        cost = 30 * evaluate(formula.strip("`"), inputs)
        if amount != dollars(cost):
            findings.append(f"{MEASURED}: {name}: the formula gives {dollars(cost)}, the page has {amount}")
        if last is not None and cost > last:
            findings.append(f"{MEASURED}: {name}: costs more than the row above it")
        last = cost


def check_measured(root, text, model, readme, query_formula, findings):
    runs = re.findall(r"figures below are from GitHub Actions run (\d+)", flat(text))
    if len(runs) != 1:
        raise CannotCheck(f"{MEASURED}: does not name one run as the source of its figures")
    path = f"{RUNS}/{runs[0]}.json"
    try:
        run = json.loads(read(root, path))
        tasks = {
            t["task"]: (t["attempts"], [sum(costs) for costs in t["request_nanodollars"]])
            for t in run["tasks"]
        }
        units, recorded = run["unit_costs"], run["recorded"]
        unit = {name: [Fraction(c[0]) / 10**9 for c in costs] for name, costs in units.items()}
        background = recorded["cost of the background tasks"]
        percent = recorded["background percent of all requests"]
        region_percent = recorded["region profile percent over the first"]
        start = [int(recorded[f"tier {t} attempts of the server before the first scrape"]) for t in (1, 2)]
        start_cost = recorded["their cost, a start of the server"]
    except (ValueError, KeyError, TypeError, IndexError) as e:
        raise CannotCheck(f"{path}: not the economics.json of a run: {e!r}") from e

    shown = {}
    for name, *cells in table(text, MEASURED, "| Task | PUT | LIST | GET |"):
        shown[name] = cells
    merged = {}
    for task, (attempts, costs) in tasks.items():
        row = "resolve and plan (40 queries)" if task in ("resolve", "plan") else task
        old = merged.get(row, ([0] * len(attempts), [0] * len(costs)))
        merged[row] = (
            [a + b for a, b in zip(old[0], attempts)],
            [a + b for a, b in zip(old[1], costs)],
        )
    for row, (attempts, costs) in merged.items():
        want = [f"{a:,}" for a in attempts] + [dollars(Fraction(c, 10**9), 9) for c in costs]
        if shown.pop(row, None) != want:
            findings.append(f"{MEASURED}: the row {row!r} of the request table is not {want}")
    for row in shown:
        findings.append(f"{MEASURED}: the request table has {row!r}, which the run has not")

    unit_rows = {row[0]: row[1:3] for row in table(text, MEASURED, "| Unit | Reference |")}
    for row, key in (
        ("per billion rows", "per_billion_rows"),
        ("per 1,000 queries", "per_thousand_queries"),
        ("per retained GiB-month", "per_gib_month"),
    ):
        want = [dollars(cost, 6) for cost in unit.get(key, [])]
        if unit_rows.get(row) != want:
            findings.append(f"{MEASURED}: the unit cost {row!r} is not {want}")

    page = flat(text)
    total = dollars(Fraction(tasks["all"][1][0], 10**9), 9)
    for want in (
        f"were {background} of the run's {total} at the reference prices, {float(percent):.0f} percent.",
        f"The region's total is {region_percent} percent above the reference total.",
        f"{start[0]:,} requests of the PUT and LIST class and {start[1]:,} of the GET class, {start_cost} at",
    ):
        if want not in page:
            findings.append(f"{MEASURED}: does not say {want!r}")

    measured = unit["per_thousand_queries"][0]
    if query_formula != measured:
        findings.append(
            f"{MODEL}: the query formula gives {dollars(query_formula, 6)} for 1,000 queries,"
            f" the run measured {dollars(measured, 6)}, at its own shard count"
        )
    want = f"the run's own {dollars(unit['per_billion_rows'][0])} includes"
    if want not in flat(model):
        findings.append(f"{MODEL}: 'Rows per object' does not say {want!r}")
    want = f"GitHub Actions run {runs[0]} "
    if want not in flat(readme):
        findings.append(f"{README}: does not cite the run of {MEASURED}, {runs[0]}")
    cost = [r for r in table(readme, README, "| Unit | Price |") if r[0].startswith("1,000 queries")]
    want = f"{dollars(measured, 3)}, measured"
    if len(cost) != 1 or cost[0][1] != want:
        findings.append(f"{README}: the price of 1,000 queries is not {want!r}")


def main(argv):
    if len(argv) > 2 or (len(argv) == 2 and argv[1].startswith("-")):
        print(__doc__, file=sys.stderr)
        return 64
    root = argv[1] if len(argv) == 2 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
    findings = []
    try:
        model = read(root, MODEL)
        query_formula, inputs = check_model(model, findings)
        measured = read(root, MEASURED)
        check_savings(measured, inputs, findings)
        check_measured(root, measured, model, read(root, README), query_formula, findings)
    except CannotCheck as e:
        print(f"check-cost-figures.py: could not check: {e}", file=sys.stderr)
        return 2
    except (ArithmeticError, AttributeError, LookupError, TypeError, ValueError) as e:
        # A page or run file of a shape that no check above names.
        print(f"check-cost-figures.py: could not check: {e!r}", file=sys.stderr)
        return 2
    for finding in findings:
        print(finding)
    if findings:
        return 1
    print("check-cost-figures.py: the cost guides' figures follow from their formulas and the run")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
