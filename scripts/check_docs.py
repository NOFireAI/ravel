#!/usr/bin/env python3
"""Documentation gate for the Ravel repository (ADR-1040 decision 3).

Walks the repository, classifies every markdown file into a reader scope, and
applies a set of rules that hold the documentation to the architecture ADR-1040
decides. Python 3 standard library only, matching scripts/check_readme_commands.py:
CI's ``doc-scripts`` job installs no toolchain beyond the interpreter.

Every finding fails the gate. A baseline file (scripts/docs_lint_baseline.txt)
exists only while a newly added rule is being burned down: while it exists, a
finding it lists is a note rather than a failure, and --strict-baseline fails on
an entry that matches nothing, so the file shrinks to zero and is then deleted.
No baseline file is checked in today. See ADR-1040 D3.

Usage:
    python3 scripts/check_docs.py                    # gate: exit 1 on any finding
    python3 scripts/check_docs.py --update-baseline  # start a burn-down
    python3 scripts/check_docs.py --strict-baseline  # unused baseline entry fails

Exit codes: 0 clean, 1 findings (or unused baseline entries under
--strict-baseline), 2 the checker could not run (an unreadable file, a missing
source constant).
"""

import argparse
import collections
import fractions
import os
import re
import shlex
import sys
import xml.etree.ElementTree as ET

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

BASELINE_PATH = os.path.join(REPO_ROOT, "scripts", "docs_lint_baseline.txt")

# Directories that hold no repository documentation and would only slow the walk
# (or, for a vendored dependency, produce findings for code this repo does not own).
_PRUNE_DIRS = {".git", "node_modules", "target", ".venv", "__pycache__"}


class CheckError(Exception):
    """The checker cannot run: an unreadable file or a missing source constant."""


# --------------------------------------------------------------------------
# Scope classification
# --------------------------------------------------------------------------


# The pages a test renders from a clap command definition. Every other page
# under docs/reference/ is written by hand and held to the user-page rules.
GENERATED_PAGES = frozenset({
    "docs/reference/ravel-server-flags.md",
    "docs/reference/ravel-cli-flags.md",
})


def classify(rel):
    """Return the scope of a repo-relative (posix) markdown path, or None.

    A file that matches no scope is not checked by the prose rules; the global
    rules (ORPHAN, SVG, ADRINDEX, ADRLINK, PIN) reach it through their own file sets.
    """
    if rel == "CHANGELOG.md":
        # A changelog entry naming the decision or the issue behind a shipped
        # change is doing its job, so the tracker rule does not apply. Every
        # other rule does: a source path or a commit hash is still noise here.
        return "changelog"
    if rel.startswith("changelog.d/") and rel.endswith(".md") and rel.count("/") == 1:
        # A fragment is a CHANGELOG.md bullet waiting to be folded in, so it
        # is held to the same rules. The README here passes them too.
        return "changelog"
    if rel in ("README.md", "docs/README.md"):
        return "user"
    if rel.startswith("docs/guides/") and rel.endswith(".md"):
        return "user"
    if rel in GENERATED_PAGES:
        # Rendered from the clap definitions, so its prose is the code's
        # prose. The citation rules would demand editing doc comments to
        # satisfy a documentation gate, which is backwards: the page would
        # drift from the definition it is generated from at the next
        # regeneration. Everything else still applies, including provenance:
        # a source path or a commit hash has no business here either.
        return "generated"
    if rel.startswith("docs/reference/") and rel.endswith(".md"):
        # A hand-written reference page is read the way a guide is read.
        return "user"
    if rel.startswith("docs/adrs/") and rel.endswith(".md"):
        return "history"
    if rel.startswith("docs/internal/") and rel.endswith(".md"):
        return "internal"
    # docs/*.md (the specs) and any other documentation markdown under docs/ that
    # is not a user guide, a decision record, or internal material. docs/README.md
    # is carved out above as user. This catch-all is what puts docs/diagrams/README.md
    # (which carries the "Last verified" stamps) in a scope the provenance rule reaches.
    if rel.startswith("docs/") and rel.endswith(".md"):
        return "spec"
    return None


# --------------------------------------------------------------------------
# Markdown structure: fenced code blocks and headings
# --------------------------------------------------------------------------


def _fence_info(line):
    """Return (char, length, info) if `line` opens/closes a fence, else None."""
    stripped = line.lstrip()
    for char in ("`", "~"):
        if stripped.startswith(char * 3):
            run = len(stripped) - len(stripped.lstrip(char))
            info = stripped[run:].strip()
            return (char, run, info)
    return None


_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*?)\s*$")


def iter_prose_lines(lines):
    """Yield (lineno, text, current_heading) for every line outside a code fence.

    `current_heading` is the raw text of the most recent ATX heading, so a rule
    with a section-scoped exception (TRACKER's Background carve-out) can see it.
    Lines inside a fenced code block are not yielded: a rule that bans a phrase in
    prose must not fire on a code sample that legitimately contains it.
    """
    in_fence = False
    fence_char = None
    fence_len = 0
    current_heading = None
    for i, line in enumerate(lines, start=1):
        info = _fence_info(line)
        if in_fence:
            if info is not None:
                c, n, tail = info
                if c == fence_char and n >= fence_len and tail == "":
                    in_fence = False
            continue
        if info is not None:
            in_fence = True
            fence_char, fence_len, _ = info
            continue
        m = _HEADING_RE.match(line)
        if m:
            # Strip a trailing run of # (closed ATX heading) and surrounding space.
            current_heading = m.group(2).rstrip("#").strip()
        yield (i, line, current_heading)


def iter_code_blocks(lines):
    """Yield (info_string, [body lines]) for every fenced code block."""
    in_fence = False
    fence_char = None
    fence_len = 0
    info_string = ""
    body = []
    for line in lines:
        info = _fence_info(line)
        if in_fence:
            if info is not None:
                c, n, tail = info
                if c == fence_char and n >= fence_len and tail == "":
                    in_fence = False
                    yield (info_string, body)
                    body = []
                    continue
            body.append(line)
        elif info is not None:
            in_fence = True
            fence_char, fence_len, info_string = info
            body = []


# --------------------------------------------------------------------------
# GitHub heading-slug anchors
# --------------------------------------------------------------------------

_ANCHOR_TAG_RE = re.compile(r"<a\s+[^>]*?(?:id|name)\s*=\s*[\"']([^\"']+)[\"']", re.I)


_MD_LINK_IN_HEADING_RE = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")


def slugify(text):
    """GitHub's heading slug: lowercase, drop non-word chars, spaces to hyphens.

    GitHub slugs the rendered heading text, so a link inside a heading
    contributes its text and not its URL.
    """
    text = _MD_LINK_IN_HEADING_RE.sub(r"\1", text)
    s = text.strip().lower()
    kept = []
    for ch in s:
        if ch.isalnum() or ch in " -_":
            kept.append(ch)
        # everything else (backticks, punctuation, link brackets) is dropped
    s = "".join(kept)
    s = s.replace(" ", "-")
    return s


def anchors_for(lines):
    """Return the set of GitHub anchors a rendered markdown file exposes.

    Heading slugs (with the -1/-2 disambiguation for a repeated slug in document
    order) plus explicit <a id=...>/<a name=...> anchors. Headings inside a fenced
    code block do not count.
    """
    anchors = set()
    seen = collections.Counter()
    in_fence = False
    fence_char = None
    fence_len = 0
    for line in lines:
        info = _fence_info(line)
        if in_fence:
            if info is not None:
                c, n, tail = info
                if c == fence_char and n >= fence_len and tail == "":
                    in_fence = False
            continue
        if info is not None:
            in_fence = True
            fence_char, fence_len, _ = info
            continue
        for m in _ANCHOR_TAG_RE.finditer(line):
            anchors.add(m.group(1))
        hm = _HEADING_RE.match(line)
        if hm:
            slug = slugify(hm.group(2).rstrip("#"))
            if slug == "":
                continue
            count = seen[slug]
            seen[slug] += 1
            anchors.add(slug if count == 0 else f"{slug}-{count}")
    return anchors


# --------------------------------------------------------------------------
# Case-sensitive path existence
# --------------------------------------------------------------------------


def exists_cs(absp):
    """True if `absp` exists AND every path component matches on-disk case.

    os.path.exists is case-insensitive on macOS, so a link that differs from the
    real entry only in case passes locally and 404s on GitHub. Listing the parent
    and matching the entry exactly is what catches that.
    """
    absp = os.path.normpath(absp)
    try:
        rel = os.path.relpath(absp, REPO_ROOT)
    except ValueError:
        return os.path.exists(absp)
    if rel == ".":
        return True
    if rel.startswith(".."):
        return os.path.exists(absp)
    cur = REPO_ROOT
    for part in rel.split(os.sep):
        try:
            entries = os.listdir(cur)
        except OSError:
            return False
        if part not in entries:
            return False
        cur = os.path.join(cur, part)
    return True


# --------------------------------------------------------------------------
# Prose-rule patterns
# --------------------------------------------------------------------------

_LINK_RE = re.compile(r"(!?)\[[^\]]*\]\(\s*([^)\s]+)(?:\s+[\"'][^\"']*[\"'])?\s*\)")

# PROVENANCE (user, spec)
_SRC_LINE_REF_RE = re.compile(
    r"\b(?:crates|services)/[A-Za-z0-9_./-]+\.[a-z]+:\d+\b"
)
_COMMIT_HASH_RE = re.compile(r"\b[0-9a-fA-F]{7,40}\b")
_LAST_VERIFIED = "Last verified against the code"
# Agent or AI language. "Generated with" on its own is ordinary English (a
# fixture "generated with current timestamps"), so it counts only when a tool
# or an AI is named after it.
_AI_PHRASE_RE = re.compile(
    r"Generated with (?:Claude|Copilot|ChatGPT|Cursor|Codex|Gemini|an? AI\b)"
    r"|Co-Authored-By:"
    r"|\bAs an AI\b",
    re.I,
)

# TRACKER (user)
_ISSUE_HASH_RE = re.compile(r"(?<![\w#])#\d+\b")
_TRACKER_URL_RE = re.compile(r"github\.com/[^\s)]+/(?:issues|pull)/\d+")
_ADR_CITE_RE = re.compile(r"\bADR-\d{3,4}\b")
# A link to the decision-record INDEX (the directory or its README) is
# navigation, which the documentation index must do. A link to one record is
# a citation, which is what TRACKER rejects.
_ADR_INDEX_TARGET_RE = re.compile(r"(?:^|/)adrs(?:/(?:README\.md)?)?(?:#.*)?$", re.I)

# SRCPATH (user)
_SRCPATH_RE = re.compile(
    r"\b(?:crates|services)/[A-Za-z0-9_./-]+\.[a-z]{1,5}\b(?::\d+)?"
)

# SUPERLATIVE (user, spec)
_EM_DASH = "—"
_SUPERLATIVE_WORDS = [
    "seamless", "powerful", "blazing", "enterprise-grade", "comprehensive",
    "world-class", "cutting-edge", "game-changing", "best-in-class",
    "effortless", "painless", "rock-solid", "industry-leading", "simply",
]
_SUPERLATIVE_RE = re.compile(
    r"(?<![\w-])(" + "|".join(re.escape(w) for w in _SUPERLATIVE_WORDS) + r")(?![\w-])",
    re.I,
)

# TERM (user, spec): phrase-level (pattern, message) pairs, extended in one place.
TERM_RULES = [
    (re.compile(r"(?:query|gateway|maintain|ingest)\s+tier", re.I),
     "a process runs in a mode, not a tier; tier is the cache"),
    (re.compile(r"L1\s+part", re.I),
     "an L1 object is a segment; part is a catalog snapshot part"),
    (re.compile(r"declared\s+column", re.I),
     "use typed attribute column"),
    (re.compile(r"\bingester\b", re.I),
     "Ravel has no ingester; say gateway mode or shard actor"),
    (re.compile(r"exactly[- ]once", re.I),
     "Ravel does not offer exactly-once; describe the actual guarantee"),
    (re.compile(r"strongly\s+consistent", re.I),
     "name the scope of the consistency claim instead"),
    (re.compile(r"zero[- ]copy", re.I),
     "state the scope or drop the claim"),
    (re.compile(r"lock[- ]free", re.I),
     "state the scope or drop the claim"),
]
_ROBUST_RE = re.compile(r"\brobust\b", re.I)
_ROBUST_CONTEXT_RE = re.compile(r"median|MAD|estimator", re.I)
_SENTENCE_SPLIT_RE = re.compile(r"[.!?]")


def _robust_findings(text):
    """Yield the matched text for each 'robust' that reads as marketing.

    Silent when the same sentence already carries median/MAD/estimator before it,
    or when a parenthesized gloss follows the word.
    """
    for m in _ROBUST_RE.finditer(text):
        start, end = m.start(), m.end()
        # Sentence bounds within the line.
        prev = 0
        for sm in _SENTENCE_SPLIT_RE.finditer(text, 0, start):
            prev = sm.end()
        nxt = len(text)
        nm = _SENTENCE_SPLIT_RE.search(text, end)
        if nm:
            nxt = nm.start()
        before = text[prev:start]
        after = text[end:nxt]
        if _ROBUST_CONTEXT_RE.search(before):
            continue
        if after.lstrip().startswith("("):
            continue
        yield m.group(0)


# --------------------------------------------------------------------------
# Finding
# --------------------------------------------------------------------------

Finding = collections.namedtuple("Finding", ["path", "rule", "key"])


# --------------------------------------------------------------------------
# Per-file markdown analysis
# --------------------------------------------------------------------------


class Repo:
    """Holds the file inventory and the caches shared across rules."""

    def __init__(self):
        self.md_files = []      # repo-relative posix paths
        self.svg_files = []     # repo-relative posix paths, under docs/
        self._text_cache = {}
        self._anchor_cache = {}
        self.svg_referenced = set()   # svg rel paths referenced by some markdown
        self.svg_user_referenced = set()  # the subset a user page embeds
        self.adrlink_summary = ""     # set by check_adrlink, printed by run
        self.pin_summary = ""         # set by check_pin, printed by run
        self.link_graph = collections.defaultdict(set)  # md rel -> set(md rel reachable)

    def read(self, rel):
        if rel not in self._text_cache:
            try:
                with open(os.path.join(REPO_ROOT, rel), "r", encoding="utf-8") as fh:
                    self._text_cache[rel] = fh.read()
            except (OSError, UnicodeDecodeError) as exc:
                raise CheckError(f"cannot read {rel}: {exc}") from exc
        return self._text_cache[rel]

    def anchors(self, rel):
        if rel not in self._anchor_cache:
            self._anchor_cache[rel] = anchors_for(self.read(rel).split("\n"))
        return self._anchor_cache[rel]


def rel_of(absp):
    return os.path.relpath(absp, REPO_ROOT).replace(os.sep, "/")


def gather(repo):
    for dirpath, dirnames, filenames in os.walk(REPO_ROOT):
        dirnames[:] = [d for d in dirnames if d not in _PRUNE_DIRS]
        for name in filenames:
            absp = os.path.join(dirpath, name)
            rel = rel_of(absp)
            if name.endswith(".md"):
                repo.md_files.append(rel)
            elif name.endswith(".svg") and rel.startswith("docs/"):
                repo.svg_files.append(rel)
    repo.md_files.sort()
    repo.svg_files.sort()


_GENERATED_BEGIN = "<!-- BEGIN GENERATED"
_GENERATED_END = "<!-- END GENERATED"


def generated_block_lines(lines):
    """1-based line numbers inside a `<!-- BEGIN GENERATED ... -->` block.

    A generated block is a generator's text, not the page's: a citation inside
    it is fixed at the generator, and the block is regenerated as a unit. The
    markers themselves count as inside.
    """
    inside = False
    out = set()
    for i, line in enumerate(lines, start=1):
        if _GENERATED_BEGIN in line:
            inside = True
        if inside:
            out.add(i)
        if _GENERATED_END in line:
            inside = False
    return out


def analyze_markdown(rel, repo):
    """Run the per-file rules for one markdown file. Returns a list of Findings."""
    findings = []
    scope = classify(rel)
    text = repo.read(rel)
    lines = text.split("\n")
    src_dir = os.path.dirname(os.path.join(REPO_ROOT, rel))
    generated = generated_block_lines(lines)

    for lineno, line, heading in iter_prose_lines(lines):
        # ---- LINK / ANCHOR (all scopes) plus SVG reference + alt-text tracking.
        if scope is not None:
            for is_img, target in _LINK_RE.findall(line):
                _link_and_anchor(rel, src_dir, is_img, target, scope, repo, findings)

        # A pin marker is not shown to the reader, and its reason may name an
        # issue or a source constant.
        line = _PIN_COMMENT_RE.sub("", line)

        # Scope-gated prose rules. A generated table's vocabulary is the
        # code's vocabulary, held to the same posture as its citations: the
        # gate does not ask for a doc comment to be reworded to satisfy it.
        if scope in ("user", "spec", "generated", "changelog"):
            _provenance(rel, line, findings)
            _superlative(rel, line, findings)
        if scope in ("user", "spec", "changelog"):
            _term(rel, line, findings)
        if scope in ("user", "spec") and lineno not in generated:
            # An implementer contract cites the decision records that govern
            # it, so a spec page keeps its ADR citations. An issue or
            # pull-request number is repository archaeology on either page.
            _tracker(rel, line, heading, findings, adrs=(scope == "user"))
        if scope in ("user", "changelog"):
            _srcpath(rel, line, findings)

    if scope in ("user", "generated", "changelog"):
        findings.extend(_sqltable(rel, lines, repo))

    return findings


def _register_link(rel, absp, repo):
    """Record a markdown->markdown edge and an svg reference for the graph rules."""
    r = rel_of(absp)
    if r.endswith(".md"):
        repo.link_graph[rel].add(r)
    elif r.endswith(".svg") and r.startswith("docs/"):
        repo.svg_referenced.add(r)
        if classify(rel) == "user":
            repo.svg_user_referenced.add(r)


def _resolve(src_dir, target):
    if target.startswith("/"):
        return os.path.normpath(os.path.join(REPO_ROOT, target.lstrip("/")))
    return os.path.normpath(os.path.join(src_dir, target))


def _link_and_anchor(rel, src_dir, is_img, target, scope, repo, findings):
    lower = target.lower()
    if lower.startswith(("http://", "https://", "ftp://", "mailto:", "tel:")) or target.startswith("//"):
        return
    if target.startswith("#"):
        # Same-file anchor.
        frag = target[1:]
        if frag and frag not in repo.anchors(rel):
            findings.append(Finding(rel, "ANCHOR", target))
        return
    # Relative link, possibly with a fragment.
    path_part, _, frag = target.partition("#")
    if path_part == "":
        return
    absp = _resolve(src_dir, path_part)
    if not exists_cs(absp):
        findings.append(Finding(rel, "LINK", path_part))
        return
    # The target exists: record graph edges and check the fragment / alt text.
    _register_link(rel, absp, repo)
    if is_img == "!" and path_part.lower().endswith(".svg"):
        # Alt text is the [...] portion; re-derive it for this specific link.
        _check_svg_alt(rel, path_part, findings)
    if frag:
        trel = rel_of(absp)
        if trel.endswith(".md") and exists_cs(absp):
            if frag not in repo.anchors(trel):
                findings.append(Finding(rel, "ANCHOR", target))


# Alt-text needs the [alt] text, which _LINK_RE.findall discards; re-scan for images.
_IMG_RE = re.compile(r"!\[([^\]]*)\]\(\s*([^)\s]+)")


def _check_svg_alt(rel, path_part, findings):
    # Handled in a dedicated pass so we can read the alt text; see _svg_alt_pass.
    pass


def _svg_alt_pass(rel, repo, findings):
    """Every markdown image whose target is an .svg must carry non-empty alt text."""
    for line in repo.read(rel).split("\n"):
        for alt, target in _IMG_RE.findall(line):
            tpath = target.split("#", 1)[0]
            if tpath.lower().endswith(".svg") and alt.strip() == "":
                findings.append(Finding(rel, "SVG", target + " (empty alt text)"))


def _provenance(rel, line, findings):
    for m in _SRC_LINE_REF_RE.finditer(line):
        findings.append(Finding(rel, "PROVENANCE", m.group(0)))
    for m in _COMMIT_HASH_RE.finditer(line):
        tok = m.group(0)
        low = tok.lower()
        if any(c.isalpha() for c in low) and any(c.isdigit() for c in low):
            findings.append(Finding(rel, "PROVENANCE", low))
    idx = 0
    while True:
        j = line.find(_LAST_VERIFIED, idx)
        if j < 0:
            break
        findings.append(Finding(rel, "PROVENANCE", _LAST_VERIFIED))
        idx = j + len(_LAST_VERIFIED)
    for m in _AI_PHRASE_RE.finditer(line):
        findings.append(Finding(rel, "PROVENANCE", m.group(0)))


def _tracker(rel, line, heading, findings, adrs=True):
    if heading is not None and heading == "Background":
        return
    for m in _ISSUE_HASH_RE.finditer(line):
        findings.append(Finding(rel, "TRACKER", m.group(0)))
    for m in _TRACKER_URL_RE.finditer(line):
        findings.append(Finding(rel, "TRACKER", m.group(0)))
    if not adrs:
        return
    for m in _ADR_CITE_RE.finditer(line):
        findings.append(Finding(rel, "TRACKER", m.group(0)))
    for m in _LINK_RE.findall(line):
        target = m[1]
        low = target.lower()
        if low.startswith(("http://", "https://")):
            continue
        if "docs/adrs/" in low or re.search(r"(^|/)adrs/", low):
            if _ADR_INDEX_TARGET_RE.search(low):
                continue
            findings.append(Finding(rel, "TRACKER", target))


def _srcpath(rel, line, findings):
    for m in _SRCPATH_RE.finditer(line):
        tok = m.group(0)
        findings.append(Finding(rel, "SRCPATH", tok))


def _superlative(rel, line, findings):
    if _EM_DASH in line:
        for _ in range(line.count(_EM_DASH)):
            findings.append(Finding(rel, "SUPERLATIVE", "em-dash"))
    for m in _SUPERLATIVE_RE.finditer(line):
        findings.append(Finding(rel, "SUPERLATIVE", m.group(0).lower()))


def _term(rel, line, findings):
    for pattern, _msg in TERM_RULES:
        for m in pattern.finditer(line):
            findings.append(Finding(rel, "TERM", m.group(0).lower()))
    for matched in _robust_findings(line):
        findings.append(Finding(rel, "TERM", matched.lower()))


# --------------------------------------------------------------------------
# SQLTABLE
# --------------------------------------------------------------------------

_TABLE_CONST_RE = re.compile(r'pub\s+const\s+\w*TABLE\w*\s*:\s*&str\s*=\s*"([^"]+)"')
_FROM_RE = re.compile(r"\bFROM\s+([A-Za-z_][A-Za-z0-9_]*)", re.I)
_SQL_INFO_RE = re.compile(r"^(sql|postgresql|postgres)\b", re.I)
# FROM inside these functions names a field or a position, not a table:
# EXTRACT(minute FROM ts), SUBSTRING(s FROM 2), TRIM(BOTH x FROM s),
# OVERLAY(s PLACING t FROM 3). Blanked out before the table scan.
_FUNC_FROM_RE = re.compile(r"\b(?:EXTRACT|SUBSTRING|TRIM|OVERLAY)\s*\([^()]*\)", re.I)
# A common table expression is a legitimate FROM target inside its own
# statement: WITH recent AS (...) SELECT ... FROM recent.
_CTE_RE = re.compile(
    r"(?:\bWITH\b(?:\s+RECURSIVE\b)?|,)\s*([A-Za-z_][A-Za-z0-9_]*)\s+AS\s*\(", re.I
)
_SELECT_FROM_RE = re.compile(r"\bSELECT\b.*\bFROM\b", re.I)


def registered_tables():
    session = os.path.join(REPO_ROOT, "crates", "ravel-sql", "src", "session.rs")
    if not os.path.isfile(session):
        raise CheckError(f"cannot read SQL table source constants: {session} missing")
    with open(session, "r", encoding="utf-8") as fh:
        src = fh.read()
    names = set(_TABLE_CONST_RE.findall(src))
    if not names:
        raise CheckError(f"no *_TABLE string constants found in {session}")
    return names


def _sqltable(rel, lines, repo):
    findings = []
    tables = repo.sql_tables
    for info, body in iter_code_blocks(lines):
        is_sql = bool(_SQL_INFO_RE.match(info.strip()))
        is_shell = info.strip().lower() in ("sh", "bash", "shell", "console", "")
        if not (is_sql or is_shell):
            continue
        allowed = tables | set(_CTE_RE.findall("\n".join(body)))
        for bl in body:
            # In a shell example, require SELECT on the same line as FROM so an
            # English "from" or a Dockerfile FROM is never read as a table.
            if not is_sql and not _SELECT_FROM_RE.search(bl):
                continue
            scan = _FUNC_FROM_RE.sub(" ", bl)
            for name in _FROM_RE.findall(scan):
                if name not in allowed:
                    findings.append(Finding(rel, "SQLTABLE", name))
    return findings


# --------------------------------------------------------------------------
# FEATURE (README.md support matrix)
# --------------------------------------------------------------------------

_MATRIX_BEGIN = "<!-- BEGIN SUPPORT MATRIX -->"
_MATRIX_END = "<!-- END SUPPORT MATRIX -->"
_FEATURE_LINE_RE = re.compile(r"^\s*([A-Za-z0-9_-]+)\s*=")


def features_available():
    """Every feature name declared in a [features] section under crates/ or services/."""
    names = set()
    for top in ("crates", "services"):
        base = os.path.join(REPO_ROOT, top)
        if not os.path.isdir(base):
            continue
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = [d for d in dirnames if d not in _PRUNE_DIRS]
            if "Cargo.toml" not in filenames:
                continue
            with open(os.path.join(dirpath, "Cargo.toml"), "r", encoding="utf-8") as fh:
                in_features = False
                for line in fh:
                    stripped = line.strip()
                    if stripped.startswith("["):
                        in_features = stripped == "[features]"
                        continue
                    if in_features:
                        m = _FEATURE_LINE_RE.match(line)
                        if m:
                            names.add(m.group(1))
    return names


_TOML_STRING_RE = re.compile(r'"([^"]*)"|\'([^\']*)\'')


def _strip_toml_comment(line):
    in_quote = None
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if in_quote == '"' and ch == "\\":
            escaped = True
            continue
        if in_quote:
            if ch == in_quote:
                in_quote = None
        elif ch in ('"', "'"):
            in_quote = ch
        elif ch == "#":
            return line[:idx]
    return line


def _server_feature_implications():
    """Return {feature: [implied, ...]} from services/ravel-server/Cargo.toml."""
    manifest = os.path.join(REPO_ROOT, "services", "ravel-server", "Cargo.toml")
    if not os.path.isfile(manifest):
        return {}
    implications = {}
    in_features = False
    current_name = None
    buf = []
    bracket_depth = 0
    with open(manifest, "r", encoding="utf-8") as fh:
        for raw in fh:
            clean = _strip_toml_comment(raw).strip()
            if not clean:
                continue
            if current_name is None and clean.startswith("["):
                in_features = clean == "[features]"
                continue
            if not in_features:
                continue
            if current_name is None:
                m = _FEATURE_LINE_RE.match(clean)
                if not m:
                    continue
                current_name = m.group(1)
                rhs = clean.split("=", 1)[1]
            else:
                rhs = clean
            buf.append(rhs)
            bracket_depth += rhs.count("[") - rhs.count("]")
            if bracket_depth <= 0:
                joined = " ".join(buf)
                implications[current_name] = [
                    a or b for a, b in _TOML_STRING_RE.findall(joined)
                ]
                current_name = None
                buf = []
                bracket_depth = 0
    return implications


def _normalize_server_feature(tok):
    if tok.startswith("ravel-server/"):
        return tok[len("ravel-server/"):]
    return tok


def dockerfile_features():
    """Features enabled for ``cargo build -p ravel-server`` in ``Dockerfile``.

    Parses ``--features`` / ``-F`` from the ``ravel-server`` build command,
    strips any ``ravel-server/`` crate prefix, and expands transitive
    implications through ``services/ravel-server/Cargo.toml`` ``[features]``.
    """
    dockerfile = os.path.join(REPO_ROOT, "Dockerfile")
    if not os.path.isfile(dockerfile):
        raise CheckError(f"cannot read Dockerfile: {dockerfile} missing")

    logical_lines = []
    cur = ""
    with open(dockerfile, "r", encoding="utf-8") as fh:
        for raw in fh:
            stripped = raw.strip()
            if stripped.startswith("#"):
                continue
            if stripped.endswith("\\"):
                cur += stripped[:-1] + " "
            else:
                cur += stripped
                if cur:
                    logical_lines.append(cur)
                cur = ""
    if cur:
        logical_lines.append(cur)

    features = set()
    found_server_build = False
    for line in logical_lines:
        for subcmd in re.split(r"&&|;", line):
            cmd = subcmd.strip()
            if cmd.startswith("RUN "):
                cmd = cmd[4:].strip()
            if "cargo" not in cmd or "ravel-server" not in cmd:
                continue
            try:
                tokens = shlex.split(cmd)
            except ValueError:
                continue
            if len(tokens) < 2 or tokens[0] != "cargo" or tokens[1] != "build":
                continue
            is_server = False
            cmd_features = set()
            i = 2
            while i < len(tokens):
                tok = tokens[i]
                if tok in ("-p", "--package") and i + 1 < len(tokens):
                    if tokens[i + 1] == "ravel-server":
                        is_server = True
                    i += 2
                    continue
                if tok in ("-p=ravel-server", "--package=ravel-server"):
                    is_server = True
                elif tok in ("--features", "-F") and i + 1 < len(tokens):
                    cmd_features.update(
                        f for f in re.split(r"[,\s]+", tokens[i + 1]) if f
                    )
                    i += 2
                    continue
                elif tok.startswith("--features=") or tok.startswith("-F="):
                    val = tok.split("=", 1)[1]
                    cmd_features.update(f for f in re.split(r"[,\s]+", val) if f)
                i += 1
            if is_server:
                found_server_build = True
                features.update(cmd_features)

    if not found_server_build:
        raise CheckError(
            f"no 'cargo build ... -p ravel-server' command found in {dockerfile}"
        )

    expanded = {_normalize_server_feature(f) for f in features}
    implications = _server_feature_implications()
    queue = list(expanded)
    while queue:
        feat = queue.pop()
        for target in implications.get(feat, ()):
            norm = _normalize_server_feature(target)
            if norm in implications and norm not in expanded:
                expanded.add(norm)
                queue.append(norm)
    return expanded


def _split_row(row):
    cells = row.strip().strip("|").split("|")
    return [c.strip() for c in cells]


def check_feature(repo):
    findings = []
    rel = "README.md"
    if rel not in repo.md_files:
        return findings
    text = repo.read(rel)
    if _MATRIX_BEGIN not in text or _MATRIX_END not in text:
        return findings  # absent markers are not an error; a later wave adds them
    block = text.split(_MATRIX_BEGIN, 1)[1].split(_MATRIX_END, 1)[0]
    rows = [ln for ln in block.split("\n") if ln.strip().startswith("|")]
    if not rows:
        return findings
    header = _split_row(rows[0])
    pub_idx = None
    if "In published image" not in header:
        findings.append(Finding(rel, "FEATURE", "table missing 'In published image' column"))
    else:
        pub_idx = header.index("In published image")
    if "Feature gate" not in header:
        return findings
    gate_idx = header.index("Feature gate")
    available = features_available()
    published = dockerfile_features() if pub_idx is not None else None
    for row in rows[1:]:
        cells = _split_row(row)
        if all(set(c) <= set("-: ") for c in cells):
            continue  # the |---|---| separator row
        if gate_idx >= len(cells):
            continue
        value = cells[gate_idx].strip().strip("`")
        if value == "" or value.lower() == "feature gate":
            continue
        if value != "none" and value not in available:
            findings.append(Finding(rel, "FEATURE", value))
        if pub_idx is not None and pub_idx < len(cells):
            pub = cells[pub_idx].strip().strip("`").lower()
            if pub == "yes":
                if value != "none" and value not in published:
                    findings.append(
                        Finding(rel, "FEATURE", f"{value} (In published image=yes, absent from Dockerfile)")
                    )
            elif pub == "no":
                if value == "none" or value in published:
                    findings.append(
                        Finding(rel, "FEATURE", f"{value} (In published image=no, built in Dockerfile)")
                    )
            else:
                findings.append(
                    Finding(rel, "FEATURE", f"{value} (invalid 'In published image': {pub!r})")
                )
        elif pub_idx is not None:
            findings.append(
                Finding(rel, "FEATURE", f"{value} (missing 'In published image' cell)")
            )
    return findings


# --------------------------------------------------------------------------
# METRICS (services/ravel-server/src/metrics.rs <-> observability guide)
# --------------------------------------------------------------------------

METRICS_SOURCE_REL = os.path.join("services", "ravel-server", "src", "metrics.rs")
METRICS_DOC_REL = "docs/guides/observability.md"
_METRIC_LIT_RE = re.compile(r'"((?:ravel|query_metadata_cache)_[a-z0-9_]+)"')
_METRIC_DOC_RE = re.compile(r"\b(?:ravel|query_metadata_cache)_[a-z0-9_]+(?![a-z0-9_*:])")
_HISTOGRAM_SUFFIXES = ("_bucket", "_count", "_sum")


def _metric_family(name):
    for suffix in _HISTOGRAM_SUFFIXES:
        if name.endswith(suffix):
            return name[: -len(suffix)]
    return name


_CFG_TEST_ATTR_RE = re.compile(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]")


def _skip_rust_comment(src, i):
    """If `src[i:]` starts a `//` or nested `/* ... */` comment, return index after it."""
    n = len(src)
    if src.startswith("//", i):
        nl = src.find("\n", i + 2)
        return n if nl < 0 else nl
    if src.startswith("/*", i):
        depth = 1
        i += 2
        while i < n and depth > 0:
            if src.startswith("/*", i):
                depth += 1
                i += 2
            elif src.startswith("*/", i):
                depth -= 1
                i += 2
            else:
                i += 1
        return i
    return None


def _skip_rust_literal(src, i):
    """If `src[i:]` starts a string, raw string, or char literal, return index after it."""
    n = len(src)
    ch = src[i]
    # Raw string: r#*"..."#* (or br#*"..."#*, cr#*"..."#*)
    if ch in ("r", "b", "c"):
        prev_ok = i == 0 or not (src[i - 1].isalnum() or src[i - 1] == "_")
        if prev_ok:
            j = i + 1 if ch == "r" else (i + 2 if i + 1 < n and src[i + 1] == "r" else -1)
            if j > 0 and j < n:
                k = j
                while k < n and src[k] == "#":
                    k += 1
                if k < n and src[k] == '"':
                    hashes = "#" * (k - j)
                    end_delim = '"' + hashes
                    pos = src.find(end_delim, k + 1)
                    return n if pos < 0 else pos + len(end_delim)
    if ch == '"':
        i += 1
        while i < n:
            if src[i] == "\\":
                i += 2
            elif src[i] == '"':
                return i + 1
            else:
                i += 1
        return n
    if ch == "'":
        if i + 1 < n and src[i + 1] == "\\":
            i += 3
            while i < n and src[i] != "'" and src[i] != "\n":
                i += 1
            return i + 1 if i < n and src[i] == "'" else i
        if i + 2 < n and src[i + 2] == "'" and src[i + 1] != "\n":
            return i + 3
    return None


def _skip_cfg_test_item(src, i):
    """Skip from a `#[cfg(test)]` attribute to the end of its item (`;` or `{...}`)."""
    n = len(src)
    m = _CFG_TEST_ATTR_RE.match(src, i)
    i = m.end()
    paren_depth = 0
    bracket_depth = 0
    while i < n:
        nxt = _skip_rust_comment(src, i)
        if nxt is not None:
            i = nxt
            continue
        nxt = _skip_rust_literal(src, i)
        if nxt is not None:
            i = nxt
            continue
        ch = src[i]
        if ch == "(":
            paren_depth += 1
        elif ch == ")" and paren_depth > 0:
            paren_depth -= 1
        elif ch == "[":
            bracket_depth += 1
        elif ch == "]" and bracket_depth > 0:
            bracket_depth -= 1
        elif ch == ";" and paren_depth == 0 and bracket_depth == 0:
            return i + 1
        elif ch == "{" and paren_depth == 0 and bracket_depth == 0:
            brace_depth = 1
            i += 1
            while i < n and brace_depth > 0:
                nxt = _skip_rust_comment(src, i)
                if nxt is not None:
                    i = nxt
                    continue
                nxt = _skip_rust_literal(src, i)
                if nxt is not None:
                    i = nxt
                    continue
                if src[i] == "{":
                    brace_depth += 1
                elif src[i] == "}":
                    brace_depth -= 1
                i += 1
            return i
        i += 1
    return n


def _strip_cfg_test_and_comments(src):
    """Return `src` with comments and `#[cfg(test)]`-attributed items removed."""
    out = []
    i = 0
    n = len(src)
    while i < n:
        nxt = _skip_rust_comment(src, i)
        if nxt is not None:
            out.append(" ")
            i = nxt
            continue
        if src[i] == "#" and _CFG_TEST_ATTR_RE.match(src, i):
            out.append(" ")
            i = _skip_cfg_test_item(src, i)
            continue
        nxt = _skip_rust_literal(src, i)
        if nxt is not None:
            out.append(src[i:nxt])
            i = nxt
            continue
        out.append(src[i])
        i += 1
    return "".join(out)


def rendered_metrics():
    """Metric family names rendered by `services/ravel-server/src/metrics.rs`."""
    path = os.path.join(REPO_ROOT, METRICS_SOURCE_REL)
    if not os.path.isfile(path):
        raise CheckError(f"cannot read metrics renderer source: {path} missing")
    try:
        with open(path, "r", encoding="utf-8") as fh:
            src = fh.read()
    except (OSError, UnicodeDecodeError) as exc:
        raise CheckError(f"cannot read {METRICS_SOURCE_REL}: {exc}") from exc

    prod = _strip_cfg_test_and_comments(src)
    names = set()
    for match in _METRIC_LIT_RE.finditer(prod):
        tok = match.group(1)
        if tok.endswith("_"):
            continue
        names.add(_metric_family(tok))
    if not names:
        raise CheckError(f"no metric family names found in {path}")
    return names


def documented_metrics(text):
    """Metric family names documented in the observability guide."""
    names = set()
    for match in _METRIC_DOC_RE.finditer(text):
        tok = match.group(0)
        if tok.endswith("_"):
            continue
        names.add(_metric_family(tok))
    return names


def check_metrics(repo):
    findings = []
    metrics_path = os.path.join(REPO_ROOT, METRICS_SOURCE_REL)
    has_doc = METRICS_DOC_REL in repo.md_files
    has_src = os.path.isfile(metrics_path)
    if not has_doc and not has_src:
        return findings
    if not has_doc:
        raise CheckError(f"observability guide {METRICS_DOC_REL} is missing")

    rendered = rendered_metrics()
    documented = documented_metrics(repo.read(METRICS_DOC_REL))
    for name in sorted(rendered - documented):
        findings.append(Finding(METRICS_DOC_REL, "METRICS", f"{name} (undocumented)"))
    for name in sorted(documented - rendered):
        findings.append(Finding(METRICS_DOC_REL, "METRICS", f"{name} (not rendered)"))
    return findings


# --------------------------------------------------------------------------
# SVG validity
# --------------------------------------------------------------------------


def _localname(tag):
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def check_svg(rel):
    findings = []
    absp = os.path.join(REPO_ROOT, rel)
    try:
        with open(absp, "r", encoding="utf-8") as fh:
            raw = fh.read()
    except (OSError, UnicodeDecodeError) as exc:
        raise CheckError(f"cannot read {rel}: {exc}") from exc
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as exc:
        findings.append(Finding(rel, "SVG", f"{rel} (parse error: {exc})"))
        return findings

    root_attrs = {_localname(k): v for k, v in root.attrib.items()}
    if "viewBox" not in root_attrs:
        findings.append(Finding(rel, "SVG", f"{rel} (no viewBox)"))
    role = root_attrs.get("role", "")
    label = root_attrs.get("aria-label", "")
    if role != "img" or label.strip() == "":
        findings.append(Finding(rel, "SVG", f"{rel} (missing role=img/aria-label)"))

    for el in root.iter():
        name = _localname(el.tag)
        if name == "image":
            findings.append(Finding(rel, "SVG", f"{rel} (embeds raster <image>)"))
        for k, v in el.attrib.items():
            lk = _localname(k)
            if lk in ("href", "src") and not v.startswith("#"):
                findings.append(Finding(rel, "SVG", f"{rel} (external {lk}: {v})"))

    if "@import" in raw:
        findings.append(Finding(rel, "SVG", f"{rel} (@import)"))
    if re.search(r"url\(\s*['\"]?https?:", raw):
        findings.append(Finding(rel, "SVG", f"{rel} (url(http...))"))
    return findings


# --------------------------------------------------------------------------
# ORPHAN
# --------------------------------------------------------------------------


def check_orphan(repo):
    findings = []
    roots = [r for r in ("README.md", "docs/README.md") if r in repo.md_files]
    reachable = set(roots)
    queue = list(roots)
    while queue:
        cur = queue.pop()
        for nxt in repo.link_graph.get(cur, ()):
            if nxt not in reachable:
                reachable.add(nxt)
                queue.append(nxt)
    for rel in repo.md_files:
        if rel.startswith("docs/") and rel not in reachable:
            findings.append(Finding(rel, "ORPHAN", rel))
    return findings


# --------------------------------------------------------------------------
# ADRINDEX
# --------------------------------------------------------------------------

_ADR_FILE_RE = re.compile(r"^(\d{3,4})-.*\.md$")
_ADR_INDEX_LINK_RE = re.compile(r"\]\(\s*(\d{3,4}-[^)#\s]+\.md)\s*\)")


def check_adrindex(repo):
    findings = []
    index_rel = "docs/adrs/README.md"
    if index_rel not in repo.md_files:
        raise CheckError(f"decision-record index {index_rel} is missing")
    index_text = repo.read(index_rel)
    referenced = collections.Counter()
    referenced_files = []
    for m in _ADR_INDEX_LINK_RE.finditer(index_text):
        fname = m.group(1)
        num = fname.split("-", 1)[0]
        referenced[num] += 1
        referenced_files.append(fname)

    present = {}
    for rel in repo.md_files:
        if not rel.startswith("docs/adrs/"):
            continue
        base = rel.rsplit("/", 1)[-1]
        fm = _ADR_FILE_RE.match(base)
        if fm:
            present[fm.group(1)] = base

    for num in sorted(present):
        count = referenced[num]
        if count == 0:
            findings.append(Finding(index_rel, "ADRINDEX", num))
        elif count > 1:
            findings.append(Finding(index_rel, "ADRINDEX", f"{num} (listed {count} times)"))

    for fname in referenced_files:
        if not exists_cs(os.path.join(REPO_ROOT, "docs", "adrs", fname)):
            findings.append(Finding(index_rel, "ADRINDEX", f"{fname} (missing file)"))
    return findings


# --------------------------------------------------------------------------
# ADRLINK
# --------------------------------------------------------------------------

# The number of declared links the tree holds. Raise it when links are added;
# a drop below it means the rule stopped reading them.
ADRLINK_PAIR_FLOOR = 268

# ADR-2023's status cell is frozen by owner ruling (ADR-5696, frozen row
# amendment). Only the names of its Amended-by line are exempt.
ADRLINK_FROZEN_ROWS = frozenset({"2023"})

_ADR_INVERSE = {
    "Amends": "Amended-by",
    "Supersedes": "Superseded-by",
    "Amended-by": "Amends",
    "Superseded-by": "Supersedes",
}
_ADR_LINK_LINE_RE = re.compile(r"^(Amends|Supersedes|Amended-by|Superseded-by):(.*)$")
_ADR_ENTRY_RE = re.compile(r"ADR-(\d{3,4})(?:\s+\(((?:[^()]|\([^()]*\))+)\))?\s*(?:,\s*|$)")
_ADR_STATUS_RE = re.compile(r"^(?:-\s+)?Status:\s*([A-Za-z]+)")
_ADR_CELL_RE = re.compile(r"([A-Za-z]+)")
_ADR_DATE_RE = re.compile(r"(?<!\d)\d{4}-\d{2}-\d{2}(?!\d)")
_ADR_STATUS_WORDS = ("proposed", "accepted", "superseded")
_ADR_ROW_RE = re.compile(r"^\|\s*\[(\d{3,4})\]\(")
_ADR_CELL_SPLIT_RE = re.compile(r"(?<!\\)\|")
# A line that opens a new header field or list item, so that a field with no
# full stop does not run into the next one.
_ADR_FIELD_RE = re.compile(
    r"^(?:[-*]\s|(?:Status|Date|Epic|Issue|Refs|Builds on|Source|Reviewed revision)\b[^.]{0,3}:)")
_ADR_SENTENCE_END_RE = re.compile(r"[.!?][\"')*_]*(?=\s|$)")
# Up to five words may stand between the participle and "by": "superseded
# (2026-09-12) by", "superseded at first public release by".
_ADR_PROSE_LINK_RE = re.compile(
    r"\b(?:(amends)|(supersedes)|(amended)(?:\s+[^\s.;]+){0,5}?\s+by"
    r"|(superseded)(?:\s+[^\s.;]+){0,5}?\s+by)\b", re.I)
# A negation right before the verb, or right before "by", means the relation
# is denied. In "amended but not superseded by" the negation governs the second
# participle, so the amendment stands.
_ADR_NEGATED_RE = re.compile(
    r"\b(?:not|never|no longer|nor)(?:\s+(?:yet|been|being|itself|formally))*\s+$", re.I)
_ADR_NEGATED_GAP_RE = re.compile(r"\s(?:not|never)\s+by\s*$", re.I)
# A later object the sentence denies: ", not by ADR-0052", "but not ADR-0052".
_ADR_DENIED_OBJECT_RE = re.compile(r"\b(?:not|never|nor)(?:\s+by)?\s*\[?$", re.I)
# What stands between two members of one list of records.
_ADR_LIST_GAP_RE = re.compile(r"[\s,\]]*(?:(?:and|or)\s+)?\[?", re.I)
_ADR_PROSE_KINDS = ("Amends", "Supersedes", "Amended-by", "Superseded-by")
# Where the object of the verb ends inside its sentence.
_ADR_OBJECT_END_RE = re.compile(
    r"\bnothing\b|\bno ADR\b"
    r"|\band (?:adds|adopts|builds|changes|extends|leaves|takes|touches)\b", re.I)
_ADR_NUM_RE = re.compile(r"\bADR-(\d{3,4})\b")
_ADR_BARE_NUM_RE = re.compile(r"(?:\bADR-|(?<![\w#-]))(\d{4})(?![\w-])")
# A comma list of record numbers after "amended by" or "superseded by" in a
# status cell. Each number may be a link and may carry a parenthesised note.
_ADR_CELL_ITEM = r"\[?(?:ADR-)?\d{4}(?![\w-])(?:\]\([^()]*\))?(?:\s+\([^()]*\))?"
_ADR_CELL_NAMES_RE = re.compile(
    r"\b(amended|superseded)(?:\s+[^\s.;]+){0,5}?\s+by\s+"
    rf"({_ADR_CELL_ITEM}(?:(?:,\s*and|,|\s+and)\s+{_ADR_CELL_ITEM})*)", re.I)
_ADR_CELL_NUM_RE = re.compile(r"(?:^|,|\band)\s*\[?(?:ADR-)?(\d{4})(?![\w-])")


def adr_header(text):
    """The lines of a decision record before its first level-2 heading."""
    lines = []
    for line in text.split("\n"):
        if re.match(r"^##\s", line):
            break
        lines.append(line)
    return lines


def parse_adr_links(value):
    """Parse a structured line's value into [(number, scope or None)].

    Returns None when the value is not a list of entries to its end. A comma inside a
    parenthesised scope belongs to the scope.
    """
    value = value.strip()
    entries = []
    pos = 0
    while pos < len(value):
        m = _ADR_ENTRY_RE.match(value, pos)
        if m is None:
            return None
        entries.append((m.group(1), m.group(2)))
        pos = m.end()
    return entries if entries and not value.endswith(",") else None


def _adr_prose_blocks(header):
    """Join the header's wrapped prose lines, one string per paragraph or field."""
    blocks = [[]]
    for line in header:
        text = re.sub(r"^\s*(?:>\s?)*", "", line)
        if not text.strip() or _ADR_LINK_LINE_RE.match(line):
            blocks.append([])
            continue
        if _ADR_FIELD_RE.match(text):
            blocks.append([])
        blocks[-1].append(text.strip())
    return [" ".join(b) for b in blocks if b]


def _adr_verb_object(segment, num_re):
    """The ADR numbers that are the object of the verb `segment` follows."""
    stop = _ADR_OBJECT_END_RE.search(segment)
    if stop:
        segment = segment[:stop.start()]
    numbers = []
    depth = 0
    last = 0
    denied = False
    outer = []  # the denial in force outside each open parenthesis
    for m in re.finditer(r"[()]|" + num_re.pattern, segment):
        if m.group(0) == "(":
            depth += 1
            outer.append(denied)
        elif m.group(0) == ")":
            depth -= 1
            if depth < 0:
                break
            denied = outer.pop()
        else:
            # "amended by ADR-0051, not by ADR-0052 or ADR-0053" names one
            # amender: a denial holds for the rest of its list.
            gap = segment[last:m.start()]
            if _ADR_DENIED_OBJECT_RE.search(gap):
                denied = True
            elif not _ADR_LIST_GAP_RE.fullmatch(gap):
                denied = False
            if not denied and (depth == 0 or not numbers):
                numbers.append(m.group(1))
        last = m.end()
    return numbers


def _adr_negated(text, start, end):
    """Whether the relation verb at text[start:end] is denied, as in "not amended by"."""
    return bool(_ADR_NEGATED_RE.search(text[:start]) or _ADR_NEGATED_GAP_RE.search(text[start:end]))


def adr_prose_links(text, num_re=_ADR_NUM_RE):
    """Yield (kind, number) for each relation the prose in `text` states.

    The numbers of a verb are those that follow it in its sentence, up to the
    next such verb. Left out, because they are not what the verb governs: a
    number inside a parenthesis that follows an earlier number (that is its
    scope), anything after the parenthesis holding the verb closes, and
    anything after "nothing", "no ADR" or a second predicate ("and adopts").
    A denied verb ("not amended by") states no relation.
    """
    for sentence in _ADR_SENTENCE_END_RE.split(text):
        verbs = list(_ADR_PROSE_LINK_RE.finditer(sentence))
        for i, verb in enumerate(verbs):
            if _adr_negated(sentence, verb.start(), verb.end()):
                continue
            end = verbs[i + 1].start() if i + 1 < len(verbs) else len(sentence)
            for number in _adr_verb_object(sentence[verb.end():end], num_re):
                yield _ADR_PROSE_KINDS[verb.lastindex - 1], number


def adr_index_rows(text):
    """{number: (title cell, status cell)} for the decision-record index."""
    rows = {}
    for line in text.split("\n"):
        m = _ADR_ROW_RE.match(line)
        if m:
            cells = _ADR_CELL_SPLIT_RE.split(line.strip().strip("|"))
            rows[m.group(1)] = (cells[1] if len(cells) > 2 else "", cells[-1].strip())
    return rows


def _adr_cell_names(cell):
    """The (kind, number) pairs a status cell names after "amended by" or "superseded by"."""
    names = set()
    for m in _ADR_CELL_NAMES_RE.finditer(cell):
        if _adr_negated(cell, m.start(), m.start(2)):
            continue
        items = re.sub(r"\([^()]*\)", "", m.group(2))
        names.update((f"{m.group(1).capitalize()}-by", n)
                     for n in _ADR_CELL_NUM_RE.findall(items))
    return names


def _adr_first_date(text):
    m = _ADR_DATE_RE.search(text)
    return m.group(0) if m else None


def _check_adr_index_cell(num, header, links, cell, add):
    """Rules b and c for one record: its status line against its index cell."""
    status = next((m for m in map(_ADR_STATUS_RE.match, header) if m), None)
    if status is None or status.group(1).lower() not in _ADR_STATUS_WORDS:
        add("status line does not start with Proposed, Accepted or Superseded")
        return
    word, date = status.group(1).lower(), _adr_first_date(status.string)
    if word != "superseded":
        for other, scope in links["Superseded-by"].items():
            if scope is None:
                add(f"Superseded-by: ADR-{other} has no scope but the status is {word}")
    if cell is None:
        return  # ADRINDEX reports the missing row
    m = _ADR_CELL_RE.match(cell)
    if m is None or m.group(1).lower() != word:
        add(f"index status cell does not start with {word}")
    elif date and _adr_first_date(cell) != date:
        add(f"index status cell does not carry the date {date}")
    names = _adr_cell_names(cell)
    for kind in ("Amended-by", "Superseded-by"):
        if kind == "Amended-by" and num in ADRLINK_FROZEN_ROWS:
            continue
        for other in links[kind]:
            if (kind, other) not in names:
                add(f"index status cell does not name {other} ({kind})")


def check_adrlink(repo):
    """Hold declared ADR relations to both ends, the index and the prose.

    Sets repo.adrlink_summary, the line run() prints. A pair is one relation
    between two records, counted once however many of its ends declare it.
    """
    findings = []
    index_rel = "docs/adrs/README.md"
    rows = adr_index_rows(repo.read(index_rel))
    records = {}
    for rel in repo.md_files:
        m = _ADR_FILE_RE.match(rel.rsplit("/", 1)[-1])
        if m and rel == f"docs/adrs/{m.group(0)}":
            records[m.group(1)] = (rel, adr_header(repo.read(rel)))

    links = {}
    for num, (rel, header) in records.items():
        declared = links[num] = {kind: {} for kind in _ADR_INVERSE}
        amends_lines = 0
        for line in header:
            m = _ADR_LINK_LINE_RE.match(line)
            if m is None:
                continue
            kind, value = m.group(1), m.group(2)
            amends_lines += kind == "Amends"
            if kind == "Amends" and value.strip() == "none":
                continue
            entries = parse_adr_links(value)
            if entries is None:
                findings.append(Finding(rel, "ADRLINK", f"unreadable line: {line.strip()}"))
                continue
            declared[kind].update(entries)
        if amends_lines != 1:
            findings.append(Finding(rel, "ADRLINK", f"{amends_lines} Amends: lines, want 1"))

    pairs = set()
    for num, (rel, header) in records.items():
        def add(key, path=rel):
            findings.append(Finding(path, "ADRLINK", key))

        for kind, entries in links[num].items():
            inverse = _ADR_INVERSE[kind]
            for other, scope in entries.items():
                if kind in ("Amends", "Supersedes"):
                    pairs.add((kind, num, other))
                else:
                    pairs.add((inverse, other, num))
                if other not in records:
                    add(f"{kind}: ADR-{other} (no such record)")
                elif num not in links[other][inverse]:
                    add(f"missing {inverse}: ADR-{num}", records[other][0])
                elif kind == "Supersedes" and (scope is None) != (links[other][inverse][num] is None):
                    whole, part = (num, other) if scope is None else (other, num)
                    add(f"supersession of ADR-{other} is whole in ADR-{whole}, scoped in ADR-{part}")

        title, cell = rows.get(num, ("", None))
        _check_adr_index_cell(num, header, links[num], cell, add)

        stated = [(rel, link) for block in _adr_prose_blocks(header)
                  for link in adr_prose_links(block)]
        stated += [(index_rel, link) for link in adr_prose_links(title)]
        stated += [(index_rel, link) for link in adr_prose_links(cell or "", _ADR_BARE_NUM_RE)]
        for path, (kind, other) in sorted(set(stated)):
            if other != num and other not in links[num][kind]:
                add(f"ADR-{num} prose states {kind}: ADR-{other}, no structured line", path)

    if len(pairs) < ADRLINK_PAIR_FLOOR:
        findings.append(Finding(
            index_rel, "ADRLINK", f"{len(pairs)} pairs, below the floor of {ADRLINK_PAIR_FLOOR}"))
    repo.adrlink_summary = f"ADRLINK: {len(pairs)} pairs checked over {len(records)} files"
    return findings


# --------------------------------------------------------------------------
# PIN
# --------------------------------------------------------------------------

# The number of pin markers the tree holds. Raise it when pins are added; a
# drop below it means the rule stopped reading them.
PIN_FLOOR = 514

# The number of allow markers the tree holds, exactly. An allow skips the
# check, so adding one fails here until this number moves with it, where a
# reviewer sees it; removing one fails the same way, so the number cannot
# drift above the tree and let a later allow in unseen. None turns it off.
PIN_ALLOW_CEILING = 188

PIN_MANIFESTS = (
    "docs/reference/ravel-server-defaults.tsv",
    "docs/reference/ravel-cli-defaults.tsv",
    "docs/reference/ravel-operator-defaults.tsv",
    "docs/reference/ravel-mcp-defaults.tsv",
    "docs/reference/ravel-sql-defaults.tsv",
)
_PIN_DOCS = frozenset({
    "docs/consistency-model.md",
    "docs/ingest.md",
    "docs/catalog-and-mvcc.md",
    "docs/deletion-and-gc.md",
    "docs/query-engine.md",
    "docs/object-store-contract.md",
    "docs/reference/mcp.md",
})
_PIN_UNITS = ("ns", "bytes", "count", "ppm", "text")

# Words between "default" and its number, the number included.
_PIN_WORDS = 6

_COMMENT_RE = re.compile(r"<!--.*?-->", re.S)
_PIN_COMMENT_RE = re.compile(r"<!--\s*pin(?=[-:\s]).*?-->", re.S | re.I)
_PIN_MARKER_RE = re.compile(r"<!--[ \t]*(pin|pin-allow):[ \t]*([^\n]*?)[ \t]*-->")
_PIN_CODE_SPAN_RE = re.compile(r"(?<!`)`([^`]+)`(?!`)")
_PIN_LINK_TARGET_RE = re.compile(r"(?<=\])\([^()\s]*\)")

_PIN_DEFAULT_RE = re.compile(r"(?<![\w:.-])defaults?(?![\w-]|::|\()", re.I)
_PIN_NUMBER = r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?"
# A number, also one with a leading minus after a blank, a backtick or an
# opening parenthesis (`default -1`) or with no digit before its point
# (`default .5`).
_PIN_NUMBER_RE = re.compile(
    r"(?:(?<![\w.,#^/-])(?<!ADR )|(?<=[\s`(])-)(?:%s)|(?:(?<![\w.,#^/-])|(?<=[\s`(])-)\.\d+"
    % _PIN_NUMBER)
_PIN_DOTTED_RE = re.compile(r"\d+(?:\.\d+){2,}")
_PIN_SENTENCE_END_RE = re.compile(r"(?<!\be\.g)(?<!\bi\.e)(?<!\bvs)[.!?][\"')*_`]*(?=\s|$)")

_PIN_SECOND = 10 ** 9
_PIN_DURATIONS = {
    unit: scale
    for scale, units in (
        (1, "ns"), (10 ** 3, "us"), (10 ** 6, "ms"),
        (_PIN_SECOND, "s sec secs second seconds"),
        (60 * _PIN_SECOND, "m min minute minutes"),
        (3600 * _PIN_SECOND, "h hour hours"),
        (86400 * _PIN_SECOND, "d day days"))
    for unit in units.split()
}
_PIN_SIZES = {
    "byte": 1, "bytes": 1,
    "kB": 1000, "MB": 1000 ** 2, "GB": 1000 ** 3,
    "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3,
}
_PIN_SIZE_TWIN = {"kB": "KiB", "MB": "MiB", "GB": "GiB",
                  "KiB": "kB", "MiB": "MB", "GiB": "GB"}
_PIN_PPM = {"%": 10000, "percent": 10000, "ppm": 1}
_PIN_UNIT_RE = re.compile(
    r"(?:\s?|-)(%s)(?!\w)" % "|".join(
        sorted((*_PIN_DURATIONS, *_PIN_SIZES, *_PIN_PPM), key=len, reverse=True)))
_PIN_COMPOUND_RE = re.compile(
    r"\s?(%s)\s?(%s)(?![A-Za-z_])" % (
        _PIN_NUMBER, "|".join(sorted(_PIN_DURATIONS, key=len, reverse=True))))

# What an allow's reason starts with. A class is followed by a colon and what
# it names; "example value" may stand alone.
PIN_ALLOW_CLASSES = (
    "no manifest key", "derived", "not a default of this system", "no default",
    "historical", "disputed", "example value")
_PIN_ALLOW_REASON_RE = re.compile(
    r"(?:%s):\s*\S|example value$" % "|".join(map(re.escape, PIN_ALLOW_CLASSES)))

# The length one unit of a count key stands for, when its name ends in one.
_PIN_COUNT_SUFFIXES = (("hours", 3600 * _PIN_SECOND), ("days", 86400 * _PIN_SECOND))

# What a bare number means beside a flag whose name ends in a unit.
_PIN_FLAG_SUFFIXES = {
    "ns": (("-secs", _PIN_SECOND), ("-ms", 10 ** 6)),
    "bytes": (("-bytes", 1), ("-mb", 1000 ** 2), ("-mib", 1024 ** 2)),
}

# What may stand between a figure and its marker.
_PIN_GAP = r"[\s`*_)\]\"'.,;:]*"
_PIN_GAP_RE = re.compile(_PIN_GAP)
_PIN_GAP_COUNT_RE = re.compile(r"(?:[\s-]?[A-Za-z]+)?" + _PIN_GAP)
_PIN_GAP_RATE_RE = re.compile(r"(?:/s|\s+per\s+second)?" + _PIN_GAP)

PinFigure = collections.namedtuple("PinFigure", ["start", "end", "kind", "value", "unit", "number"])


def in_pin_scope(rel):
    return (rel.startswith("docs/guides/") and rel.endswith(".md")) or rel in _PIN_DOCS


def load_pin_manifest(rel):
    """Return (key -> (unit, value), error); the error is None on success."""
    try:
        with open(os.path.join(REPO_ROOT, rel), "r", encoding="utf-8") as fh:
            lines = fh.read().splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        return {}, f"cannot read the manifest: {type(exc).__name__}"
    if not lines or lines[0] != "key\tvalue\tunit\tsource":
        return {}, "the manifest header is not key, value, unit, source"
    out = {}
    for lineno, line in enumerate(lines[1:], start=2):
        cells = line.split("\t")
        if len(cells) != 4 or cells[2] not in _PIN_UNITS or cells[0] in out:
            return {}, f"line {lineno}: unreadable manifest row"
        key, value, unit, _ = cells
        if unit != "text":
            if not re.fullmatch(r"\d+", value):
                return {}, f"line {lineno}: {unit} value is not a whole number"
            value = int(value)
        out[key] = (unit, value)
    if not out:
        return {}, "the manifest has no rows"
    return out, None


def pin_figures(text):
    """Every figure in `text`, left to right, each with its unit."""
    out = []
    pos = 0
    while True:
        m = _PIN_NUMBER_RE.search(text, pos)
        if m is None:
            return out
        dotted = _PIN_DOTTED_RE.match(text, m.start())
        if dotted:
            pos = dotted.end()
            continue
        number = fractions.Fraction(m.group(0).replace(",", ""))
        end = m.end()
        um = _PIN_UNIT_RE.match(text, end)
        unit = um.group(1) if um else None
        if um is None:
            if re.match(r"\w", text[end:end + 1]):
                # 25h5m: the compound pattern has no word boundary after a unit.
                um = _PIN_COMPOUND_RE.match(text, m.start())
                unit = um.group(2) if um else None
            if um is None:
                if not re.match(r"\w", text[end:end + 1]):
                    out.append(PinFigure(m.start(), end, "bare", number, None, number))
                pos = end
                continue
        end = um.end()
        if unit in _PIN_DURATIONS:
            value = number * _PIN_DURATIONS[unit]
            scale = _PIN_DURATIONS[unit]
            while True:
                part = _PIN_COMPOUND_RE.match(text, end)
                if part is None or _PIN_DURATIONS[part.group(2)] >= scale:
                    break
                scale = _PIN_DURATIONS[part.group(2)]
                value += fractions.Fraction(part.group(1).replace(",", "")) * scale
                end = part.end()
            kind = "ns"
        elif unit in _PIN_SIZES:
            kind, value = "bytes", number * _PIN_SIZES[unit]
        else:
            kind, value = "ppm", number * _PIN_PPM[unit]
        out.append(PinFigure(m.start(), end, kind, value, unit, number))
        pos = end


def _pin_compare(key, unit, value, fig):
    """Return why `fig` does not state `value`, or None when it does."""
    want = f"the manifest has {value} {unit}"
    if unit == "count":
        if fig.kind == "ppm":
            return f"a percentage beside a count; {want}"
        if fig.kind == "bytes":
            return f"a figure in {fig.unit} beside a count; {want}"
        if fig.kind == "ns":
            # A count of hours or days may be written with its unit, in any
            # time unit that comes to the same length.
            scale = next((s for suffix, s in _PIN_COUNT_SUFFIXES
                          if key.lower().endswith(suffix)), None)
            if scale is None:
                return f"a figure in {fig.unit} beside a count; {want}"
            return None if fig.value == value * scale else (
                f"{fig.number} {fig.unit} is not the default; {want}")
        return None if fig.number == value else f"{fig.number} is not the default; {want}"
    got = fig.value
    if fig.kind == "bare":
        if unit == "ppm":
            got = fig.value if key.endswith("-ppm") else fig.value * 10 ** 6
        else:
            scale = next((s for suffix, s in _PIN_FLAG_SUFFIXES[unit]
                          if "--" in key and key.endswith(suffix)), None)
            if scale is None:
                return f"{fig.number} needs a unit; {want}"
            got = fig.value * scale
    elif fig.kind != unit:
        return f"a figure in {fig.unit} beside a key in {unit}; {want}"
    if got == value:
        return None
    twin = _PIN_SIZE_TWIN.get(fig.unit)
    hint = ""
    if twin and fig.number * _PIN_SIZES[twin] == value:
        hint = f"; {twin} was probably meant"
    return f"{got} {unit} is not the default; {want}{hint}"


class _PinBlock:
    """One paragraph or one table cell, with its markers blanked out of `text`."""

    def __init__(self, raw, line):
        self.line = line
        self.raw = raw
        self.markers = []  # (match, kind or None, body)
        for m in _PIN_COMMENT_RE.finditer(raw):
            parsed = _PIN_MARKER_RE.fullmatch(m.group(0))
            self.markers.append((m, *(parsed.groups() if parsed else (None, ""))))
        self.text = _COMMENT_RE.sub(self._blank, raw)

    @staticmethod
    def _blank(m):
        return re.sub(r"[^\n]", " ", m.group(0))

    def line_at(self, offset):
        return self.line + self.raw.count("\n", 0, offset)


def _check_pin_markers(block, manifest, add):
    """Check every marker of a block. Returns marker start -> its figure or None."""
    beside = {}
    figures = pin_figures(block.text)
    spans = [m for m in _PIN_CODE_SPAN_RE.finditer(block.raw)]
    for m, kind, body in block.markers:
        line = block.line_at(m.start())
        beside[m.start()] = None
        if any(s.start() < m.start() < s.end() for s in spans):
            add(line, "a marker inside a code span is shown to the reader")
            continue
        if kind is None:
            add(line, "unreadable marker, want 'pin: KEY' or 'pin-allow: REASON' on one line")
            continue
        if not body:
            add(line, f"{kind} without a {'key' if kind == 'pin' else 'reason'}")
            continue
        if kind == "pin-allow" and not _PIN_ALLOW_REASON_RE.match(body):
            add(line, "pin-allow reason starts with no known class, want one of: "
                + ", ".join(PIN_ALLOW_CLASSES))
            continue
        if kind == "pin-allow":
            continue
        if body not in manifest:
            add(line, f"unknown key {body}")
            continue
        unit, value = manifest[body]
        if unit == "text":
            before = [s for s in spans if s.end() <= m.start()]
            if not before:
                add(line, f"no code span before the pin of {body}")
            elif before[-1].group(1) != value:
                add(line, f"{body}: `{before[-1].group(1)}` is not the default; "
                          f"the manifest has `{value}`")
            continue
        gap = _PIN_GAP_RE
        if unit == "count":
            gap = _PIN_GAP_COUNT_RE
        elif unit == "bytes" and body.endswith("_per_second"):
            gap = _PIN_GAP_RATE_RE
        before = [f for f in figures if f.end <= m.start()]
        fig = before[-1] if before else None
        if fig is None or not gap.fullmatch(block.text, fig.end, m.start()):
            add(line, f"no readable figure beside the pin of {body}")
            continue
        beside[m.start()] = fig
        if block.line_at(fig.end - 1) != line:
            add(line, f"the figure for {body} is on another line")
            continue
        why = _pin_compare(body, unit, value, fig)
        if why:
            add(line, f"{body}: {why}")
    return beside


def pin_prose_matches(text):
    """Yield (default start, number start, sentence end) for each stated default.

    `text` is a paragraph with its markers blanked. Two "default" words before
    the same number are one match.
    """
    text = _PIN_LINK_TARGET_RE.sub(_PinBlock._blank, text)
    out = []
    ends = [m.end() for m in _PIN_SENTENCE_END_RE.finditer(text)] + [len(text)]
    for m in _PIN_DEFAULT_RE.finditer(text):
        end = next(e for e in ends if e >= m.end())
        words = 0
        for tok in re.finditer(r"\S+", text[m.end():end]):
            start = m.end() + tok.start()
            if not re.search(r"\w", tok.group(0)):
                continue
            words += 1
            if words > _PIN_WORDS:
                break
            num = _PIN_NUMBER_RE.search(text, start, start + len(tok.group(0)))
            if num is None or _PIN_DOTTED_RE.match(text, num.start()):
                continue
            if not out or out[-1][1] != num.start():
                out.append((m.start(), num.start(), end))
            break
    return out


def _check_pin_prose(block, beside, add):
    matches = pin_prose_matches(block.text)
    figures = pin_figures(block.text)
    for i, (_, number, end) in enumerate(matches):
        # A marker may stand after the full stop, with only blanks between.
        while end < len(block.text) and block.text[end].isspace():
            end += 1
        if i + 1 < len(matches):
            end = min(end, matches[i + 1][0])
        line = block.line_at(number)
        fig_end = next((f.end for f in figures if f.start == number), number + 1)
        for m, kind, body in block.markers:
            if not number < m.start() < end:
                continue
            if kind == "pin-allow" and block.line_at(m.start()) in (
                    line, block.line_at(fig_end - 1)):
                break
            fig = beside[m.start()]
            if kind == "pin" and fig is not None and fig.start == number:
                break
        else:
            shown = block.text[number:].split(None, 1)[0].strip("`*_()[].,;:")
            add(line, f"default {shown} has no pin or allow")


def pin_blocks(repo, rel):
    """Yield ("prose", block), ("row", cells, columns) or ("heading", line) for a page.

    `cells` is one block per table cell and `columns` the indexes of the
    Default columns, empty on a row that needs no marker. Fenced code and
    generated blocks are left out.
    """
    lines = repo.read(rel).split("\n")
    prose = [""] * len(lines)
    generated = generated_block_lines(lines)
    for lineno, line, _ in iter_prose_lines(lines):
        if lineno not in generated:
            prose[lineno - 1] = line
    text = _COMMENT_RE.sub(
        lambda m: m.group(0) if _PIN_COMMENT_RE.fullmatch(m.group(0)) else _PinBlock._blank(m),
        "\n".join(prose))
    lines = [re.sub(r"^\s*(?:>\s?)+", lambda m: " " * len(m.group(0)), l)
             for l in text.split("\n")]

    para, first, ordered = [], 0, None
    i = 0
    while i <= len(lines):
        line = lines[i] if i < len(lines) else ""
        stripped = line.strip()
        item = re.match(r"(\s*)(?:([-*+])|(\d+)[.)])\s", line)
        # Only an item numbered 1, or the sibling of an ordered item, ends a
        # paragraph: a wrapped line may start with a number and a full stop.
        starts_item = item is not None and (
            item.group(2) is not None or item.group(3) == "1"
            or (ordered is not None and len(item.group(1)) <= ordered))
        is_table = stripped.startswith("|")
        is_heading = _HEADING_RE.match(line) is not None
        if para and (not stripped or starts_item or is_table or is_heading):
            yield ("prose", _PinBlock("\n".join(para), first))
            para = []
        if is_heading and _PIN_COMMENT_RE.search(line):
            yield ("heading", i + 1)
        elif is_table:
            end = i
            while end < len(lines) and lines[end].strip().startswith("|"):
                end += 1
            rows = [_ADR_CELL_SPLIT_RE.split(r.strip().removesuffix("|"))[1:] for r in lines[i:end]]
            has_header = len(rows) > 1 and all(re.fullmatch(r"\s*:?-+:?\s*", c) for c in rows[1])
            columns = {n for n, c in enumerate(rows[0])
                       if has_header and re.fullmatch(r"\W*(?:[a-z]+\s+)?default\W*(?:\(.*\))?\W*", c, re.I)}
            for n, row in enumerate(rows):
                cells = [_PinBlock(cell, i + 1 + n) for cell in row]
                yield ("row", cells, columns if n > 1 else set())
            i = end
            continue
        elif stripped and not is_heading:
            if not para:
                first = i + 1
                ordered = len(item.group(1)) if starts_item and item.group(3) else None
            para.append(line)
        i += 1


def check_pin(repo):
    """Hold each default a document states to the generated manifests.

    Sets repo.pin_summary, the line run() prints. A finding names its line: one
    figure is one finding, so its key cannot be shared the way a tolerated
    phrase is.
    """
    findings = []
    manifest = {}
    for rel in PIN_MANIFESTS:
        rows, error = load_pin_manifest(rel)
        if error:
            findings.append(Finding(rel, "PIN", error))
        for key in rows.keys() & manifest.keys():
            findings.append(Finding(rel, "PIN", f"{key} is in more than one manifest"))
        manifest.update(rows)
    readable = not findings

    pins = allows = files = 0
    for rel in filter(in_pin_scope, repo.md_files):
        def add(line, key, path=rel):
            findings.append(Finding(path, "PIN", f"line {line}: {key}"))

        here = pins + allows
        for kind, item, *columns in pin_blocks(repo, rel):
            if kind == "heading":
                add(item, "a marker in a heading is not read")
                continue
            blocks = item if kind == "row" else [item]
            kinds = [[k for _, k, _ in block.markers] for block in blocks]
            pins += sum(k.count("pin") for k in kinds)
            allows += sum(k.count("pin-allow") for k in kinds)
            if not readable:
                continue
            for n, block in enumerate(blocks):
                beside = _check_pin_markers(block, manifest, add)
                # A cell outside the Default column is read as prose.
                if kind == "prose" or n not in columns[0]:
                    _check_pin_prose(block, beside, add)
            # A pin counts only in the Default cell; an allow covers the row.
            if columns and columns[0] and not any(
                    "pin-allow" in k or ("pin" in k and n in columns[0])
                    for n, k in enumerate(kinds)):
                add(blocks[0].line, "the row's default has no pin or allow")
        files += pins + allows > here
    if pins == 0:
        findings.append(Finding("scripts/check_docs.py", "PIN", "no pin was read"))
    elif pins < PIN_FLOOR:
        findings.append(Finding(
            "scripts/check_docs.py", "PIN", f"{pins} pins, below the floor of {PIN_FLOOR}"))
    if PIN_ALLOW_CEILING is not None and allows > PIN_ALLOW_CEILING:
        findings.append(Finding(
            "scripts/check_docs.py", "PIN",
            f"{allows} allows, above the ceiling of {PIN_ALLOW_CEILING}: pin the new "
            "figure, or raise PIN_ALLOW_CEILING in the same change"))
    elif PIN_ALLOW_CEILING is not None and allows < PIN_ALLOW_CEILING:
        findings.append(Finding(
            "scripts/check_docs.py", "PIN",
            f"{allows} allows, below the ceiling of {PIN_ALLOW_CEILING}: "
            f"lower PIN_ALLOW_CEILING to {allows}"))
    repo.pin_summary = f"PIN: {pins} pins checked, {allows} allowed, over {files} files"
    return findings


# --------------------------------------------------------------------------
# SVG reference check
# --------------------------------------------------------------------------


def check_svg_references(repo):
    findings = []
    for rel in repo.svg_files:
        if rel not in repo.svg_referenced:
            findings.append(Finding(rel, "SVG", f"{rel} (referenced by no markdown)"))
    return findings


def check_svg_citations(repo):
    """A diagram a user page embeds is read as part of that page, so its text
    and its aria-label carry no decision-record citation or issue number
    either. A diagram only a decision record embeds may cite the record."""
    findings = []
    for rel in sorted(repo.svg_user_referenced):
        absp = os.path.join(REPO_ROOT, rel)
        try:
            root = ET.parse(absp).getroot()
        except ET.ParseError:
            continue  # check_svg reports the parse error
        texts = [v for k, v in root.attrib.items() if _localname(k) == "aria-label"]
        for el in root.iter():
            texts.append(el.text or "")
            texts.append(el.tail or "")
        for text in texts:
            for pattern in (_ADR_CITE_RE, _ISSUE_HASH_RE):
                for m in pattern.finditer(text):
                    findings.append(Finding(rel, "SVG", f"{rel} (cites {m.group(0)})"))
    return findings


# --------------------------------------------------------------------------
# Driver
# --------------------------------------------------------------------------


def collect_findings(repo):
    findings = []
    repo.sql_tables = registered_tables()
    for rel in repo.md_files:
        findings.extend(analyze_markdown(rel, repo))
    # Alt-text pass needs the [alt] text the link regex discards.
    for rel in repo.md_files:
        if classify(rel) is not None:
            _svg_alt_pass(rel, repo, findings)
    for rel in repo.svg_files:
        findings.extend(check_svg(rel))
    findings.extend(check_svg_references(repo))
    findings.extend(check_svg_citations(repo))
    findings.extend(check_orphan(repo))
    findings.extend(check_adrindex(repo))
    findings.extend(check_adrlink(repo))
    findings.extend(check_pin(repo))
    findings.extend(check_feature(repo))
    findings.extend(check_metrics(repo))
    return findings


BASELINE_HEADER = [
    "# scripts/docs_lint_baseline.txt -- findings the docs gate tolerates today.",
    "#",
    "# Regenerate with: python3 scripts/check_docs.py --update-baseline",
    "#",
    "# Each line is one finding: <path>\\t<rule>\\t<key>. The key carries no line",
    "# number, so a finding keeps its identity when its text moves within a file.",
    "# Delete the entry as a finding is fixed; NEVER regenerate the file wholesale.",
    "# The line count is ADR-1040's epic progress measure and reaches zero before",
    "# the epic closes.",
]


def format_line(f):
    return f"{f.path}\t{f.rule}\t{f.key}"


def write_baseline(findings):
    lines = list(BASELINE_HEADER)
    for line in sorted(format_line(f) for f in findings):
        lines.append(line)
    os.makedirs(os.path.dirname(BASELINE_PATH), exist_ok=True)
    with open(BASELINE_PATH, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def load_baseline():
    if not os.path.isfile(BASELINE_PATH):
        return collections.Counter()
    counter = collections.Counter()
    with open(BASELINE_PATH, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.rstrip("\n")
            if line.startswith("#") or line.strip() == "":
                continue
            parts = line.split("\t")
            if len(parts) != 3:
                # A malformed entry baselines nothing, so its finding surfaces as
                # NEW below. Say why, rather than failing on a line that looks
                # baselined to the reader.
                print(f"check_docs: ignoring malformed baseline line: {line!r}", file=sys.stderr)
                continue
            counter[tuple(parts)] += 1
    return counter


def run(update_baseline=False, strict=False, out=sys.stdout):
    repo = Repo()
    gather(repo)
    findings = collect_findings(repo)
    out.write(repo.adrlink_summary + "\n")
    out.write(repo.pin_summary + "\n")

    if update_baseline:
        write_baseline(findings)
        by_rule = collections.Counter(f.rule for f in findings)
        out.write(f"wrote {BASELINE_PATH} with {len(findings)} findings\n")
        for rule in sorted(by_rule):
            out.write(f"  {rule}: {by_rule[rule]}\n")
        return 0

    baseline = load_baseline()
    current = collections.Counter(
        (f.path, f.rule, f.key) for f in findings
    )

    # Occurrence counts of an ALREADY-BASELINED (path, rule, key) are not
    # enforced: docs/guides/operations.md holds 147 decision citations, and
    # while this epic is in flight other pull requests keep adding to it. A
    # 148th `ADR-0055` arriving from elsewhere would otherwise fail this gate on
    # a branch that never touched the file.
    #
    # A key the file has not carried before is still NEW, so a genuinely new
    # defect fails even in a file full of tolerated debt: a second, different
    # vocabulary error is caught while another `ADR-0055` is not. Deleting a
    # key's entries as a task fixes them restores exact enforcement for that
    # key, which is what keeps the baseline a debt counter rather than a
    # blanket exemption.
    new = []
    for key, count in current.items():
        if key in baseline:
            continue
        for _ in range(count):
            new.append(key)
    unused = []
    for key, count in baseline.items():
        surplus = count - current.get(key, 0)
        for _ in range(max(0, surplus)):
            unused.append(key)

    for key in sorted(new):
        out.write(f"NEW  {key[0]}\t{key[1]}\t{key[2]}\n")
    if unused:
        for key in sorted(unused):
            level = "FAIL" if strict else "note"
            out.write(f"{level} unused baseline entry: {key[0]}\t{key[1]}\t{key[2]}\n")

    if new:
        out.write(f"\n{len(new)} finding(s) not in the baseline.\n")
        return 1
    if strict and unused:
        out.write(f"\n{len(unused)} unused baseline entr(y/ies) under --strict-baseline.\n")
        return 1
    if baseline:
        out.write("docs gate: clean against baseline.\n")
    else:
        out.write("docs gate: clean.\n")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--update-baseline", action="store_true",
                        help="rewrite the baseline from the current tree")
    parser.add_argument("--strict-baseline", action="store_true",
                        help="fail on a baseline entry that matches no finding")
    args = parser.parse_args(argv)
    try:
        return run(update_baseline=args.update_baseline, strict=args.strict_baseline)
    except CheckError as exc:
        print(f"check_docs: cannot run: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
