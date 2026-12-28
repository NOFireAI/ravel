#!/usr/bin/env python3
"""What CI skips when a change is prose alone, and the check that keeps it honest.

scripts/ci-prose-gate.tsv lists every script and job that ci.yml skips when the
`changes` job's `prose_only` output is true: the scripts of doc-scripts-suite,
compat-tests, and the gated steps of doc-scripts-rest. Each row names the
documents its files mention and the files it uses, so that a change to such a
document still runs it.

Usage:
  git diff --no-renames --name-status A B | check-ci-prose-gate.py --prose-only
      Prints `true` when the diff only adds or edits Markdown and SVG files that
      nothing in the list reads, else `false`. The changes job runs this.
  check-ci-prose-gate.py
      Checks the list against ci.yml and against the files it names.

--list FILE and --workflow FILE replace the two inputs, for the cases in
check-ci-prose-gate.test.sh.

A document counts as read when a listed file names it outside a comment line, or
when it lies in a directory that a row lists. A name with a wildcard or a
variable in its last part fails the check, unless the row lists it with a
leading `!` because the script never opens such a file. So does a variable, a
`..` or a `/` in front of a name that several documents share, when one of them
lies in a listed directory or at the root: the row says which one is meant with
`NAME=DOCUMENT`, as in `$KIT/README.md=bench/kit/README.md`, or lists `!NAME` when
the script never opens a tracked file of that name. The scan reads names, not
behaviour: a document reached through a directory walk, with no `.md` in the
script, has to be covered by listing the directory.

Exit codes: 0 answered or clean, 1 findings, 64 bad usage, 70 could not check
(the list or ci.yml is missing or does not have the expected shape).
"""

import argparse
import os
import re
import subprocess
import sys

DOC = re.compile(r"\.(md|svg)$")
# formal/ is excluded: the TLA+ lane runs for it in any case.
PROSE_LINE = re.compile(r"[AM]\t(?!formal/)[^\t]+\.(md|svg)")
MENTION = re.compile(r"[\w./${}*+-]*\.(?:md|svg)(?!\w)")
# A name that can point out of the directory of the file it is in: a variable,
# `..`, or what is left of "$DIR"/a.md.
ELSEWHERE = re.compile(r"[${}*]|^/|(^|/)\.\./")
COMMENT = re.compile(r"\s*(#|//)")
# In Rust a leading # opens an attribute, which can hold an include_str!.
RUST_COMMENT = re.compile(r"\s*//")
# os.path.join(HERE, "docs", "a.md") names docs/a.md.
JOINED = re.compile(r"""["']\s*,\s*["']""")

SKIP_IF = "needs.changes.outputs.prose_only != 'true'"
# The jobs that read prose_only, with the lines that decide when they run.
# Without `changes` in needs the output is always empty.
JOBS = {
    "doc-scripts-rest": {"needs": "changes", "if": "${{ !cancelled() }}"},
    "doc-scripts-suite": {"needs": "changes", "if": "${{ !cancelled() && " + SKIP_IF + " }}"},
    "compat-tests": {"needs": "changes", "if": "${{ !cancelled() && " + SKIP_IF + " }}"},
    "doc-scripts": {"needs": "[changes, doc-scripts-rest, doc-scripts-suite]", "if": "always()"},
}


class CannotCheck(Exception):
    pass


class Row:
    def __init__(self, step, documents, inputs, reason):
        self.step = step
        # What a name stands for, from the entries NAME=DOCUMENT.
        self.meant = dict(d.split("=", 1) for d in documents if "=" in d)
        self.documents = [d.split("=", 1)[-1] for d in documents]
        self.inputs = inputs
        self.reason = reason

    def reads(self, path):
        """Whether a change to this document has to run the row's step."""
        listed = self.documents + self.inputs
        return any(path == p or (p.endswith("/") and path.startswith(p)) for p in listed)

    def has_beside_it(self, path):
        """Whether the document lies in a directory the row lists."""
        return any(p.endswith("/") and path.startswith(p) for p in self.inputs)


def split_list(cell):
    return [] if cell == "-" else cell.split(",")


def read_rows(path):
    rows = []
    try:
        with open(path, encoding="utf-8") as f:
            lines = f.read().splitlines()
    except OSError as e:
        raise CannotCheck(f"cannot read {path}: {e.strerror}") from e
    for number, line in enumerate(lines, 1):
        if not line or line.startswith("#"):
            continue
        cells = line.split("\t")
        if len(cells) != 4 or not all(c.strip() for c in cells):
            raise CannotCheck(f"{path}:{number}: want four non-empty tab-separated columns")
        rows.append(Row(cells[0], split_list(cells[1]), split_list(cells[2]), cells[3]))
    if not rows:
        raise CannotCheck(f"{path} has no rows")
    return rows


def prose_only(rows, name_status):
    lines = name_status.splitlines()
    if not lines or not all(PROSE_LINE.fullmatch(line) for line in lines):
        return False
    paths = [line.split("\t")[1] for line in lines]
    return not any(row.reads(path) for row in rows for path in paths)


# --- the check ---------------------------------------------------------------


def job_blocks(workflow):
    """{job: its lines} of a workflow with two-space job keys."""
    jobs, current = {}, None
    for line in workflow.split("\njobs:\n", 1)[-1].splitlines():
        key = re.fullmatch(r"  ([\w-]+):", line)
        if key:
            current = jobs.setdefault(key.group(1), [])
        elif current is not None and not re.match(r"\s*#", line):
            current.append(line)
    return jobs


def job_field(lines, field):
    start = f"    {field}: "
    return next((x[len(start):] for x in lines if x.startswith(start)), None)


def steps(lines):
    """[(if, run)] of a job's steps; a missing one is the empty string."""
    out, blocks = [], []
    for line in lines:
        if line.startswith("      - "):
            blocks.append([])
        if blocks:
            blocks[-1].append("        " + line[8:])
    for block in blocks:
        text = "\n".join(block)
        condition = re.search(r"^        if: (.*)$", text, re.M)
        run = re.search(r"^        run: (.*(?:\n {9,}.*|\n$)*)", text, re.M)
        out.append((condition.group(1) if condition else "", run.group(1) if run else ""))
    return out


def scripts_in(run):
    return re.findall(r"(?<![\w./$}-])\.?[\w-]+(?:/[\w.-]+)*\.sh\b", run)


def skipped_scripts(jobs, findings):
    """Every script and job that ci.yml skips on prose_only."""
    for job, fields in JOBS.items():
        if job not in jobs:
            raise CannotCheck(f"ci.yml has no {job} job")
        for field, want in fields.items():
            got = job_field(jobs[job], field)
            if got != want:
                findings.append(f"ci.yml: {job} has `{field}: {got}`, want `{field}: {want}`")
    for job, lines in jobs.items():
        text = "\n".join(lines)
        if "prose_only" in text and job not in (*JOBS, "changes"):
            findings.append(f"ci.yml: job {job} reads prose_only; teach this check about it first")
    skipped = ["compat-tests"]
    for job in ("doc-scripts-suite", "compat-tests"):
        for _, run in steps(jobs[job]):
            skipped += scripts_in(run)
    gated = 0
    for condition, run in steps(jobs["doc-scripts-rest"]):
        if "prose_only" not in condition:
            continue
        gated += 1
        found = scripts_in(run)
        if condition != SKIP_IF or len(found) != 1 or "\n" in run:
            findings.append(f"ci.yml: gated step `{run}` wants `if: {SKIP_IF}` and one script on one line")
        skipped += found
    if not gated:
        raise CannotCheck("ci.yml: doc-scripts-rest has no step gated on prose_only")
    return skipped


def crates_built(lines):
    """The crate directories compat-tests selects."""
    text = "\n".join(run for _, run in steps(lines))
    names = re.findall(r"-p ([\w-]+)", text) + re.findall(r"crates/([\w-]+)/Cargo\.toml", text)
    if not names:
        raise CannotCheck("ci.yml: compat-tests selects no crate")
    return {f"crates/{name}/" for name in names}


def tracked_files():
    out = subprocess.run(["git", "ls-files", "-z"], capture_output=True, text=True, check=False)
    if out.returncode != 0 or not out.stdout:
        raise CannotCheck("git ls-files failed")
    return out.stdout.split("\0")[:-1]


def mentions(path):
    """(line number, name) of each Markdown or SVG name outside comment lines."""
    comment = RUST_COMMENT if path.endswith(".rs") else COMMENT
    with open(path, encoding="utf-8", errors="replace") as f:
        for number, line in enumerate(f, 1):
            if ".md" not in line and ".svg" not in line or comment.match(line):
                continue
            for name in MENTION.findall(JOINED.sub("/", line)):
                yield number, name


def documents_named(name, docs, row):
    """The tracked documents a mention can mean, or None when it cannot say."""
    if name in row.meant:
        return [row.meant[name]]
    parts = name.split("/")
    if re.search(r"[${}*]", parts[-1]) or DOC.fullmatch(parts[-1]):
        return None
    # What follows the last part that is a variable, `..` or empty.
    unknown = [i for i, part in enumerate(parts) if re.search(r"[${}*]|^\.{0,2}$", part)]
    tail = "/".join(parts[unknown[-1] + 1 :] if unknown else parts)
    found = [d for d in docs if d == tail or d.endswith("/" + tail)]
    if len(found) > 1:
        # A name several documents share: the one in the row's own directory,
        # else the one at the root, else any of them, so all have to be listed.
        near = any(row.has_beside_it(d) for d in found)
        if ELSEWHERE.search(name) and (near or tail in found):
            return None
        if near:
            return []
        return [d for d in found if d == tail] or found
    return found


def check(rows, workflow, files):
    findings = []
    jobs = job_blocks(workflow)
    skipped = skipped_scripts(jobs, findings)
    listed = [row.step for row in rows]
    for step in sorted(set(skipped) - set(listed)):
        findings.append(f"{step}: ci.yml skips it on prose_only and the list has no row for it")
    for step in sorted(set(listed) - set(skipped)):
        findings.append(f"{step}: listed, and ci.yml does not skip it on prose_only")
    for step in sorted({s for s in listed if listed.count(s) > 1}):
        findings.append(f"{step}: listed twice")

    docs = [f for f in files if DOC.search(f)]
    for row in rows:
        if row.step == "compat-tests":
            for crate in sorted(crates_built(jobs["compat-tests"]) - set(row.inputs)):
                findings.append(f"compat-tests: builds {crate}, which its row does not list as an input")
        for path in row.documents + row.inputs:
            if path.startswith("!"):
                continue
            if path not in files and not (path.endswith("/") and any(f.startswith(path) for f in files)):
                findings.append(f"{row.step}: lists {path}, which is not in the repository")
        own = [f for f in files if (f == row.step or row.reads(f)) and not DOC.search(f)]
        for path in own:
            for number, name in mentions(path) if os.path.isfile(path) else []:
                named = documents_named(name, docs, row)
                if named is None and "!" + name not in row.documents:
                    findings.append(
                        f"{path}:{number}: `{name}` does not say which document it is; run {row.step} always,"
                        f" list `{name}=DOCUMENT` to say which one it is,"
                        f" or list `!{name}` if the script never opens such a file"
                    )
                for doc in named or []:
                    if not row.reads(doc):
                        findings.append(f"{path}:{number}: names {doc}, which the row for {row.step} does not list")
    return findings


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    root = os.path.dirname(os.path.dirname(here))
    parser = argparse.ArgumentParser(add_help=True, allow_abbrev=False)
    parser.add_argument("--prose-only", action="store_true")
    parser.add_argument("--list", default=os.path.join(root, "scripts", "ci-prose-gate.tsv"))
    parser.add_argument("--workflow", default=os.path.join(root, ".github", "workflows", "ci.yml"))
    try:
        args = parser.parse_args()
    except SystemExit as e:
        return 64 if e.code else 0
    try:
        rows = read_rows(args.list)
        if args.prose_only:
            print("true" if prose_only(rows, sys.stdin.read()) else "false")
            return 0
        os.chdir(root)
        try:
            with open(args.workflow, encoding="utf-8") as f:
                workflow = f.read()
        except OSError as e:
            raise CannotCheck(f"cannot read {args.workflow}: {e.strerror}") from e
        findings = check(rows, workflow, tracked_files())
    except CannotCheck as e:
        print(f"check-ci-prose-gate.py: {e}", file=sys.stderr)
        return 70
    for finding in findings:
        print(finding)
    if findings:
        print(f"check-ci-prose-gate.py: {len(findings)} finding(s)", file=sys.stderr)
        return 1
    print(f"check-ci-prose-gate.py: clean ({len(rows)} rows)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
