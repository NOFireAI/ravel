#!/usr/bin/env python3
"""Hermetic unit tests for scripts/check_docs.py.

No network and no repository walk: every test builds a throwaway repository under
a temporary directory (the way test_check_readme_commands.py builds its fixtures),
points check_docs at it, and asserts the rules. One test per rule identifier
proves the rule fires on a seeded violation and stays silent on clean input, plus
tests that pin the baseline's line-independent key and the --strict-baseline
behaviour.

Run: cd scripts && python3 -m unittest test_check_docs -v
"""

import io
import os
import shutil
import tempfile
import unittest

import check_docs

SESSION_RS = '''\
pub const SAMPLES_TABLE: &str = "samples";
pub const LOGS_TABLE: &str = "logs";
pub const SPANS_TABLE: &str = "spans";
'''

PIN_HEADER = "key\tvalue\tunit\tsource\n"
PIN_MANIFEST_FILES = {
    "docs/reference/ravel-server-defaults.tsv": PIN_HEADER + "".join(
        f"{row}\tx\n" for row in (
            "server:--shards\t4\tcount",
            "server:--wait\t300000000000\tns",
            "server:--tick-secs\t300000000000\tns",
            "server:--gate-ms\t250000000\tns",
            "server:--cache-max-bytes\t1073741824\tbytes",
            "server:--cache-mib\t67108864\tbytes",
            "server:--cpu-share\t375000\tppm",
            "server:--ratio-ppm\t10000\tppm",
            "server:--mode\tbuffered\ttext",
            "const:horizon\t90300000000000\tns",
            "const:encode_bytes_per_second\t100000000\tbytes")),
    "docs/reference/ravel-cli-defaults.tsv":
        PIN_HEADER + "cli:cluster status:--claim-hours\t72\tcount\tx\n",
    "docs/reference/ravel-operator-defaults.tsv":
        PIN_HEADER + "crd:spec.ingest.subsetSize\t2\tcount\tx\n",
    "docs/reference/ravel-mcp-defaults.tsv":
        PIN_HEADER + "const:mcp.max_response_bytes\t524288\tbytes\tx\n",
    "docs/reference/ravel-sql-defaults.tsv":
        PIN_HEADER + "const:sql.max_statement_complexity\t1000\tcount\tx\n",
}


def _rel_from_docs(path):
    return path[len("docs/"):]


class RepoCase(unittest.TestCase):
    """Base class: a temp repo with the mandatory scaffolding filled in."""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="docscheck-")
        self._saved_root = check_docs.REPO_ROOT
        self._saved_baseline = check_docs.BASELINE_PATH
        self._saved_floor = check_docs.ADRLINK_PAIR_FLOOR
        check_docs.ADRLINK_PAIR_FLOOR = 0  # a fixture tree holds few records
        self._saved_pin_floor = check_docs.PIN_FLOOR
        check_docs.PIN_FLOOR = 0
        self._saved_allow_ceiling = check_docs.PIN_ALLOW_CEILING
        check_docs.PIN_ALLOW_CEILING = None
        check_docs.REPO_ROOT = self.root
        check_docs.BASELINE_PATH = os.path.join(self.root, "scripts", "docs_lint_baseline.txt")

    def tearDown(self):
        check_docs.REPO_ROOT = self._saved_root
        check_docs.BASELINE_PATH = self._saved_baseline
        check_docs.ADRLINK_PAIR_FLOOR = self._saved_floor
        check_docs.PIN_FLOOR = self._saved_pin_floor
        check_docs.PIN_ALLOW_CEILING = self._saved_allow_ceiling
        shutil.rmtree(self.root, ignore_errors=True)

    def write(self, files):
        """Write `files` (relpath -> content), then fill missing scaffolding.

        Scaffolding: the SQL table source constants, a docs/README.md that links
        every provided docs markdown (so ORPHAN stays quiet unless a test drops
        that link), and a docs/adrs/README.md indexing every provided ADR file.
        """
        files = dict(files)
        files.setdefault("crates/ravel-sql/src/session.rs", SESSION_RS)

        docs_md = [
            p for p in files
            if p.startswith("docs/") and p.endswith(".md") and p != "docs/README.md"
        ]
        if "docs/README.md" not in files:
            links = ["# Docs index", ""]
            for p in sorted(docs_md):
                links.append(f"- [{p}]({_rel_from_docs(p)})")
            files["docs/README.md"] = "\n".join(links) + "\n"

        if "docs/adrs/README.md" not in files:
            adrs = sorted(
                p for p in files
                if p.startswith("docs/adrs/") and p.endswith(".md")
                and os.path.basename(p)[:4].isdigit()
            )
            rows = ["# Decision records", "", "| # | Title | Status |", "|---|---|---|"]
            for p in adrs:
                base = os.path.basename(p)
                rows.append(f"| [{base[:4]}]({base}) | t | Accepted |")
            files["docs/adrs/README.md"] = "\n".join(rows) + "\n"

        for rel, content in files.items():
            absp = os.path.join(self.root, rel)
            os.makedirs(os.path.dirname(absp), exist_ok=True)
            with open(absp, "w", encoding="utf-8") as fh:
                fh.write(content)

    def findings(self, files):
        self.write(files)
        repo = check_docs.Repo()
        check_docs.gather(repo)
        return check_docs.collect_findings(repo)

    def rules(self, findings, rule):
        return [f for f in findings if f.rule == rule]

    def gate(self, strict=False):
        out = io.StringIO()
        code = check_docs.run(strict=strict, out=out)
        return code, out.getvalue()

    def update_baseline(self):
        out = io.StringIO()
        return check_docs.run(update_baseline=True, out=out)


# --------------------------------------------------------------------------
# One test per rule identifier: fires on a violation, silent on clean input.
# --------------------------------------------------------------------------


class TestLink(RepoCase):
    def test_broken_link_fires(self):
        f = self.findings({"docs/guides/a.md": "See [x](nope.md).\n"})
        self.assertEqual([x.key for x in self.rules(f, "LINK")], ["nope.md"])

    def test_resolving_link_clean(self):
        f = self.findings({
            "docs/guides/a.md": "See [x](b.md).\n",
            "docs/guides/b.md": "# B\n",
        })
        self.assertEqual(self.rules(f, "LINK"), [])

    @staticmethod
    def _naive_case_insensitive_exists(absp):
        # What os.path.exists IS on a case-insensitive macOS filesystem: a
        # component matches an on-disk entry ignoring case. This is the naive
        # implementation the rule must beat; simulating it makes the demonstration
        # platform-independent (on Linux os.path.exists is already case-exact, so
        # it cannot show the bug).
        parent = os.path.dirname(absp)
        name = os.path.basename(absp)
        try:
            entries = os.listdir(parent)
        except OSError:
            return False
        return name.lower() in [e.lower() for e in entries]

    def test_case_sensitivity_beats_os_path_exists(self):
        # A real on-disk entry `Foo.md`, a link written as `foo.md`: identical on a
        # case-insensitive macOS filesystem, a 404 on GitHub.
        self.write({
            "docs/guides/Foo.md": "# Foo\n",
            "docs/guides/a.md": "See [x](Foo.md).\n",
        })
        good = os.path.join(self.root, "docs/guides/Foo.md")
        bad = os.path.join(self.root, "docs/guides/foo.md")
        self.assertTrue(check_docs.exists_cs(good))
        self.assertFalse(check_docs.exists_cs(bad))
        # The naive (case-insensitive) resolver ACCEPTS foo.md -- the bug. exists_cs
        # rejects it. This is the assertion that fails if exists_cs is replaced by a
        # case-insensitive check (on macOS, `return os.path.exists(absp)` is exactly
        # that; here we simulate it so the demonstration also holds on Linux).
        self.assertTrue(self._naive_case_insensitive_exists(bad))
        self.assertFalse(check_docs.exists_cs(bad))
        # And end to end: the wrong-case link is a LINK finding.
        f = self.findings({
            "docs/guides/Foo.md": "# Foo\n",
            "docs/guides/a.md": "See [x](foo.md).\n",
        })
        self.assertIn("foo.md", [x.key for x in self.rules(f, "LINK")])


class TestAnchor(RepoCase):
    def test_dead_anchor_fires(self):
        f = self.findings({"docs/guides/a.md": "# Hello\n\n[x](#nope)\n"})
        self.assertIn("#nope", [x.key for x in self.rules(f, "ANCHOR")])

    def test_live_anchor_clean(self):
        f = self.findings({"docs/guides/a.md": "# Hello World\n\n[x](#hello-world)\n"})
        self.assertEqual(self.rules(f, "ANCHOR"), [])

    def test_duplicate_heading_second_resolves_to_dash_one(self):
        anchors = check_docs.anchors_for(["## Repeat", "text", "## Repeat", "more"])
        # The second identical heading gets the -1 slug, in document order.
        self.assertIn("repeat", anchors)
        self.assertIn("repeat-1", anchors)
        self.assertNotIn("repeat-2", anchors)
        # And a link to #repeat-1 is clean while #repeat-2 is a dead anchor.
        body = "## Repeat\n\ntext\n\n## Repeat\n\n[a](#repeat-1)\n[b](#repeat-2)\n"
        f = self.findings({"docs/guides/a.md": body})
        keys = [x.key for x in self.rules(f, "ANCHOR")]
        self.assertIn("#repeat-2", keys)
        self.assertNotIn("#repeat-1", keys)


class TestProvenance(RepoCase):
    def test_commit_hash_and_stamp_fire(self):
        f = self.findings({
            "docs/guides/a.md": "At commit `cc5ef36d`.\nLast verified against the code: today.\n",
        })
        keys = [x.key for x in self.rules(f, "PROVENANCE")]
        self.assertIn("cc5ef36d", keys)
        self.assertIn("Last verified against the code", keys)

    def test_clean_prose_silent(self):
        f = self.findings({"docs/guides/a.md": "Ravel stores telemetry in objects.\n"})
        self.assertEqual(self.rules(f, "PROVENANCE"), [])


class TestTracker(RepoCase):
    def test_issue_and_adr_fire(self):
        f = self.findings({"docs/guides/a.md": "See #123 and ADR-0042 for details.\n"})
        keys = [x.key for x in self.rules(f, "TRACKER")]
        self.assertIn("#123", keys)
        self.assertIn("ADR-0042", keys)

    def test_background_heading_exempt(self):
        f = self.findings({
            "docs/guides/a.md": "# Guide\n\ntext\n\n## Background\n\nSee ADR-0042.\n",
        })
        self.assertEqual(self.rules(f, "TRACKER"), [])


class TestSrcpath(RepoCase):
    def test_source_path_fires(self):
        f = self.findings({"docs/guides/a.md": "Read crates/ravel-query/src/config.rs.\n"})
        self.assertIn("crates/ravel-query/src/config.rs",
                      [x.key for x in self.rules(f, "SRCPATH")])

    def test_no_source_path_clean(self):
        f = self.findings({"docs/guides/a.md": "Configure the query engine with flags.\n"})
        self.assertEqual(self.rules(f, "SRCPATH"), [])


class TestSuperlative(RepoCase):
    def test_word_and_em_dash_fire(self):
        f = self.findings({"docs/guides/a.md": "A blazing store — truly.\n"})
        keys = [x.key for x in self.rules(f, "SUPERLATIVE")]
        self.assertIn("blazing", keys)
        self.assertIn("em-dash", keys)

    def test_plain_prose_clean(self):
        f = self.findings({"docs/guides/a.md": "The store writes segments to object storage.\n"})
        self.assertEqual(self.rules(f, "SUPERLATIVE"), [])


class TestTerm(RepoCase):
    def test_declared_column_fires(self):
        f = self.findings({"docs/guides/a.md": "Promote a declared column for speed.\n"})
        self.assertIn("declared column", [x.key for x in self.rules(f, "TERM")])

    def test_robust_without_gloss_fires(self):
        f = self.findings({"docs/guides/a.md": "The system is robust under load.\n"})
        self.assertIn("robust", [x.key for x in self.rules(f, "TERM")])

    def test_robust_with_statistical_context_clean(self):
        # The word is correct here: the statistical sense, glossed or named.
        f = self.findings({
            "docs/guides/a.md":
                "A robust (median and scaled-MAD) estimator resists outliers.\n"
                "The MAD gives a robust spread.\n",
        })
        self.assertEqual(self.rules(f, "TERM"), [])

    def test_canonical_term_clean(self):
        f = self.findings({"docs/guides/a.md": "Promote a typed attribute column.\n"})
        self.assertEqual(self.rules(f, "TERM"), [])


class TestSvg(RepoCase):
    VALID = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10" '
             'role="img" aria-label="A diagram"><rect width="10" height="10"/></svg>\n')

    def test_invalid_svg_fires(self):
        bad = ('<svg xmlns="http://www.w3.org/2000/svg">'
               '<image href="http://x/y.png"/></svg>\n')
        f = self.findings({
            "docs/d.svg": bad,
            "docs/guides/a.md": "![a diagram](../d.svg)\n",
        })
        reasons = " ".join(x.key for x in self.rules(f, "SVG"))
        self.assertIn("no viewBox", reasons)
        self.assertIn("raster <image>", reasons)

    def test_valid_referenced_svg_clean(self):
        f = self.findings({
            "docs/d.svg": self.VALID,
            "docs/guides/a.md": "![a diagram](../d.svg)\n",
        })
        self.assertEqual(self.rules(f, "SVG"), [])

    def test_missing_alt_text_fires(self):
        f = self.findings({
            "docs/d.svg": self.VALID,
            "docs/guides/a.md": "![](../d.svg)\n",
        })
        self.assertTrue(any("empty alt text" in x.key for x in self.rules(f, "SVG")))

    CITING = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10" '
              'role="img" aria-label="A diagram (ADR-0007)">'
              '<text>see ADR-0042 and #123</text></svg>\n')

    def test_citation_in_a_user_page_diagram_fires(self):
        # A diagram a guide embeds is read as part of the guide, so its text
        # and its label are held to the guide's citation rule.
        f = self.findings({
            "docs/d.svg": self.CITING,
            "docs/guides/a.md": "![a diagram](../d.svg)\n",
        })
        keys = " ".join(x.key for x in self.rules(f, "SVG"))
        self.assertIn("cites ADR-0042", keys)
        self.assertIn("cites #123", keys)
        self.assertIn("cites ADR-0007", keys)

    def test_citation_in_a_record_only_diagram_is_silent(self):
        # A diagram that only a decision record embeds may name the record.
        f = self.findings({
            "docs/d.svg": self.CITING,
            "docs/adrs/0042-x.md": "# ADR\n\n![a diagram](../d.svg)\n",
        })
        self.assertEqual(self.rules(f, "SVG"), [])


class TestOrphan(RepoCase):
    def test_unreachable_page_fires(self):
        # docs/README.md links b.md and the ADR index; orphan.md is reachable
        # from nowhere.
        f = self.findings({
            "docs/README.md": "# Index\n\n- [b](b.md)\n- [adrs](adrs/README.md)\n",
            "docs/b.md": "# B\n",
            "docs/orphan.md": "# Orphan\n",
        })
        self.assertIn("docs/orphan.md", [x.key for x in self.rules(f, "ORPHAN")])

    def test_reachable_page_clean(self):
        f = self.findings({
            "docs/README.md": "# Index\n\n- [b](b.md)\n- [adrs](adrs/README.md)\n",
            "docs/b.md": "# B\n",
        })
        self.assertEqual(self.rules(f, "ORPHAN"), [])


class TestAdrindex(RepoCase):
    def test_unindexed_record_fires(self):
        f = self.findings({
            "docs/adrs/0001-a.md": "# A\n",
            "docs/adrs/0002-b.md": "# B\n",
            "docs/adrs/README.md":
                "# ADRs\n\n| # | Title | Status |\n|---|---|---|\n"
                "| [0001](0001-a.md) | a | Accepted |\n",
        })
        self.assertIn("0002", [x.key for x in self.rules(f, "ADRINDEX")])

    def test_fully_indexed_clean(self):
        f = self.findings({
            "docs/adrs/0001-a.md": "# A\n",
            "docs/adrs/README.md":
                "# ADRs\n\n| # | Title | Status |\n|---|---|---|\n"
                "| [0001](0001-a.md) | a | Accepted |\n",
        })
        self.assertEqual(self.rules(f, "ADRINDEX"), [])


class TestAdrLink(RepoCase):
    """Declared relations between decision records: both ends, the index cell,
    the prose, and the printed pair count."""

    INDEX = "docs/adrs/README.md"

    def tree(self, records, rows):
        """records: number -> header text; rows: number -> (title, status cell)."""
        files = {
            f"docs/adrs/{num}-x.md": f"# ADR-{num}: x\n\n{header}\n\n## Context\n\nText.\n"
            for num, header in records.items()
        }
        lines = ["# ADRs", "", "| # | Title | Status |", "|---|---|---|"]
        for num, (title, cell) in rows.items():
            lines.append(f"| [{num}]({num}-x.md) | {title} | {cell} |")
        files[self.INDEX] = "\n".join(lines) + "\n"
        return files

    def keys(self, records, rows=None):
        rows = rows or {num: ("t", "Accepted") for num in records}
        found = self.rules(self.findings(self.tree(records, rows)), "ADRLINK")
        return sorted((f.path[len("docs/adrs/"):][:4], f.key) for f in found)

    PLAIN = "Status: Accepted\n\nAmends: none"

    # a. symmetry

    def test_forward_line_without_the_line_back_fires(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN, "0002": "Status: Accepted\n\nAmends: ADR-0001"}),
            [("0001", "missing Amended-by: ADR-0002")])

    def test_line_back_without_the_forward_line_fires(self):
        self.assertEqual(
            self.keys(
                {"0001": self.PLAIN + "\nAmended-by: ADR-0002", "0002": self.PLAIN},
                {"0001": ("t", "Accepted; amended by 0002"), "0002": ("t", "Accepted")}),
            [("0002", "missing Amends: ADR-0001")])

    def test_supersedes_both_directions_fire(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN, "0002": self.PLAIN + "\nSupersedes: ADR-0001 (d1)"}),
            [("0001", "missing Superseded-by: ADR-0002")])
        self.assertEqual(
            self.keys(
                {"0001": self.PLAIN + "\nSuperseded-by: ADR-0002 (d1)", "0002": self.PLAIN},
                {"0001": ("t", "Accepted; superseded in part by 0002"),
                 "0002": ("t", "Accepted")}),
            [("0002", "missing Supersedes: ADR-0001")])

    def test_amends_is_not_satisfied_by_superseded_by(self):
        self.assertEqual(
            self.keys(
                {"0001": self.PLAIN + "\nSuperseded-by: ADR-0002 (d1)",
                 "0002": "Status: Accepted\n\nAmends: ADR-0001"},
                {"0001": ("t", "Accepted; superseded in part by 0002"),
                 "0002": ("t", "Accepted")}),
            [("0001", "missing Amended-by: ADR-0002"),
             ("0002", "missing Supersedes: ADR-0001")])

    def test_named_record_without_a_file_fires(self):
        self.assertEqual(
            self.keys({"0001": "Status: Accepted\n\nAmends: ADR-0099"}),
            [("0001", "Amends: ADR-0099 (no such record)")])

    # b. index cell

    def test_index_status_word_differs_fires(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN}, {"0001": ("t", "Proposed")}),
            [("0001", "index status cell does not start with accepted")])

    def test_index_missing_or_different_date_fires(self):
        header = {"0001": "Status: Accepted (2026-09-19). Issue #1.\n\nAmends: none"}
        want = [("0001", "index status cell does not carry the date 2026-09-19")]
        self.assertEqual(self.keys(header, {"0001": ("t", "Accepted")}), want)
        self.assertEqual(self.keys(header, {"0001": ("t", "Accepted (2026-09-20)")}), want)
        self.assertEqual(
            self.keys(header, {"0001": ("t", "Accepted (2026-09-19; not implemented)")}), [])

    def test_words_between_the_status_word_and_the_date_do_not_hide_it(self):
        between = "Status: Accepted (d4 missed; 2026-09-19)\n\nAmends: none"
        direct = "Status: Accepted (2026-09-19)\n\nAmends: none"
        want = [("0001", "index status cell does not carry the date 2026-09-19")]
        for header, cell, expected in (
                (between, "Accepted (2026-09-20)", want),
                (direct, "Accepted (d4 missed; 2026-09-20)", want),
                (between, "Accepted (d4 missed)", want),
                (between, "Accepted (2026-09-19; d4 missed)", []),
                (direct, "Accepted (d4 missed; 2026-09-19)", [])):
            with self.subTest(header=header, cell=cell):
                self.assertEqual(self.keys({"0001": header}, {"0001": ("t", cell)}), expected)

    def test_only_the_first_date_at_each_end_is_compared(self):
        header = {"0001": "Status: Accepted (2026-09-19); amended 2026-10-01\n\nAmends: none"}
        self.assertEqual(
            self.keys(header, {"0001": ("t", "Accepted (2026-09-19); built 2026-10-02")}), [])
        self.assertEqual(
            self.keys(header, {"0001": ("t", "Accepted (2026-10-01; decided 2026-09-19)")}),
            [("0001", "index status cell does not carry the date 2026-09-19")])

    def test_date_only_in_the_cell_is_silent(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN}, {"0001": ("t", "Accepted (2026-09-19)")}), [])

    def test_index_cell_without_the_amender_fires(self):
        records = {"0001": self.PLAIN + "\nAmended-by: ADR-0002, ADR-0003",
                   "0002": "Status: Accepted\n\nAmends: ADR-0001",
                   "0003": "Status: Accepted\n\nAmends: ADR-0001"}
        rest = {"0002": ("t", "Accepted"), "0003": ("t", "Accepted")}
        self.assertEqual(
            self.keys(records, {"0001": ("t", "Accepted; amended by 0003"), **rest}),
            [("0001", "index status cell does not name 0002 (Amended-by)")])
        # An issue number is not a record number.
        self.assertEqual(
            self.keys(records, {"0001": ("t", "Accepted (#0002); amended by 0003"), **rest}),
            [("0001", "index status cell does not name 0002 (Amended-by)")])

    def test_a_number_the_verb_does_not_govern_does_not_name_the_amender(self):
        records = {"0067": self.PLAIN + "\nAmended-by: ADR-0076, ADR-1642",
                   "0076": "Status: Accepted\n\nAmends: ADR-0067",
                   "1642": "Status: Accepted\n\nAmends: ADR-0067"}
        rest = {"0076": ("t", "Accepted"), "1642": ("t", "Accepted")}
        missing = [("0067", "index status cell does not name 0076 (Amended-by)"),
                   ("0067", "index status cell does not name 1642 (Amended-by)")]
        for cell, want in (
                ("Accepted; see 0076 and 1642", missing),
                ("Accepted; superseded in part by 0076, 1642", None),
                ("Accepted; amended by 1642; see 0076", missing[:1]),
                ("Accepted; amended by 0076, 1642", []),
                ("Accepted; amended by 0076 (2026-09-12), 1642 (2026-09-13)", [])):
            with self.subTest(cell=cell):
                got = self.keys(records, {"0067": ("t", cell), **rest})
                if want is None:  # the other verb also trips the prose check
                    self.assertEqual([k for k in got if k[0] == "0067"], missing)
                else:
                    self.assertEqual(got, want)

    NEGATED = ("not amended by 0002", "not yet amended by 0002", "never amended by 0002",
               "no longer amended by 0002", "amended but not by 0002")

    def test_a_negated_verb_in_the_cell_does_not_name_the_amender(self):
        records = {"0001": self.PLAIN + "\nAmended-by: ADR-0002",
                   "0002": "Status: Accepted\n\nAmends: ADR-0001"}
        want = [("0001", "index status cell does not name 0002 (Amended-by)")]
        for text in self.NEGATED:
            with self.subTest(text=text):
                self.assertEqual(
                    self.keys(records, {"0001": ("t", f"Accepted; {text}"),
                                        "0002": ("t", "Accepted")}), want)
        # A negation that governs something else leaves the name standing.
        self.assertEqual(
            self.keys(records, {"0001": ("t", "Accepted (not built); amended by 0002"),
                                "0002": ("t", "Accepted")}), [])

    def test_a_negated_verb_in_prose_states_no_relation(self):
        records = {"0001": self.PLAIN, "0002": self.PLAIN}
        for text in self.NEGATED:
            with self.subTest(text=text):
                self.assertEqual(
                    self.keys(records, {"0001": ("t", f"Accepted; {text}"),
                                        "0002": ("t", "Accepted")}), [])
        # A negation that governs a second participle leaves the first standing.
        self.assertEqual(
            self.keys({**records,
                       "0003": self.PLAIN + "\n\nAmended but not superseded by ADR-0001."}),
            [("0003", "ADR-0003 prose states Amended-by: ADR-0001, no structured line")])
        # The verb after the denied one still states its own.
        self.assertEqual(
            self.keys({**records, "0003": self.PLAIN + "\n\nNot amended by ADR-0001; amends ADR-0002."}),
            [("0003", "ADR-0003 prose states Amends: ADR-0002, no structured line")])

    def test_a_denied_object_after_a_stated_one_is_not_named(self):
        records = {"0001": self.PLAIN, "0002": self.PLAIN}
        want = [("0003", "ADR-0003 prose states Amended-by: ADR-0001, no structured line")]
        records["0004"] = self.PLAIN
        for tail in (", not by ADR-0002", " and never by ADR-0002", ", but not ADR-0002",
                     ", not by ADR-0002 or ADR-0004", ", not by ADR-0002, ADR-0004",
                     ", not by [ADR-0002](0002-x.md) or [ADR-0004](0004-x.md)"):
            with self.subTest(tail=tail):
                self.assertEqual(self.keys(
                    {**records, "0003": self.PLAIN + f"\n\nAmended by ADR-0001{tail}."}), want)
        # A denial inside a parenthesis ends with it.
        for text in ("Amended by ADR-0001 (not ADR-0002), ADR-0004.",
                     "Amended by ADR-0001 (the seal rule, not ADR-0002's cursor) and ADR-0004."):
            with self.subTest(text=text):
                self.assertEqual(
                    [k for _, k in self.keys({**records, "0003": self.PLAIN + "\n\n" + text})],
                    ["ADR-0003 prose states Amended-by: ADR-0001, no structured line",
                     "ADR-0003 prose states Amended-by: ADR-0004, no structured line"])
        # Without the denial both are named.
        self.assertEqual(len(self.keys(
            {**records, "0003": self.PLAIN + "\n\nAmended by ADR-0001 and ADR-0002."})), 2)

    def test_frozen_row_still_names_its_superseder(self):
        records = {"2023": self.PLAIN + "\nSuperseded-by: ADR-0002 (d1)",
                   "0002": self.PLAIN + "\nSupersedes: ADR-2023 (d1)"}
        self.assertEqual(
            self.keys(records),
            [("2023", "index status cell does not name 0002 (Superseded-by)")])

    def test_frozen_row_need_not_name_its_amenders_but_keeps_the_other_checks(self):
        records = {"2023": self.PLAIN + "\nAmended-by: ADR-0002",
                   "0002": "Status: Accepted\n\nAmends: ADR-2023"}
        self.assertEqual(self.keys(records), [])
        self.assertEqual(
            self.keys(records, {"2023": ("t", "Proposed"), "0002": ("t", "Accepted")}),
            [("2023", "index status cell does not start with accepted")])

    def test_lower_case_status_word_matches(self):
        self.assertEqual(self.keys({"0001": "Status: accepted\n\nAmends: none"}), [])

    # c. whole supersession

    def test_unscoped_superseded_by_needs_the_status_word(self):
        new = "Status: Accepted\n\nAmends: none\nSupersedes: ADR-0001"
        old = "\n\nAmends: none\nSuperseded-by: ADR-0002"
        self.assertEqual(
            self.keys({"0001": "Status: Accepted" + old, "0002": new},
                      {"0001": ("t", "Accepted; superseded in part by 0002"),
                       "0002": ("t", "Accepted")}),
            [("0001", "Superseded-by: ADR-0002 has no scope but the status is accepted")])
        self.assertEqual(
            self.keys({"0001": "Status: Superseded" + old, "0002": new},
                      {"0001": ("t", "Superseded by ADR-0002"), "0002": ("t", "Accepted")}),
            [])

    def test_supersession_whole_at_one_end_and_scoped_at_the_other_fires(self):
        for status, back, forward, whole, scoped in (
                ("Accepted", " (d1)", "", "0002", "0001"),
                ("Superseded", "", " (d1)", "0001", "0002")):
            with self.subTest(back=back, forward=forward):
                self.assertEqual(
                    self.keys(
                        {"0001": f"Status: {status}\n\nAmends: none\nSuperseded-by: ADR-0002{back}",
                         "0002": self.PLAIN + f"\nSupersedes: ADR-0001{forward}"},
                        {"0001": ("t", f"{status}; superseded by 0002"),
                         "0002": ("t", "Accepted")}),
                    [("0002", f"supersession of ADR-0001 is whole in ADR-{whole}, "
                              f"scoped in ADR-{scoped}")])

    def test_supersession_scopes_may_differ_in_words(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN + "\nSuperseded-by: ADR-0002 (section 1)",
                       "0002": self.PLAIN + "\nSupersedes: ADR-0001 (d1)"},
                      {"0001": ("t", "Accepted; superseded in part by 0002"),
                       "0002": ("t", "Accepted")}), [])

    def test_amendment_scope_at_one_end_only_is_allowed(self):
        for back, forward in ((" (d1)", ""), ("", " (d1)")):
            with self.subTest(back=back, forward=forward):
                self.assertEqual(
                    self.keys({"0001": self.PLAIN + f"\nAmended-by: ADR-0002{back}",
                               "0002": f"Status: Accepted\n\nAmends: ADR-0001{forward}"},
                              {"0001": ("t", "Accepted; amended by 0002"),
                               "0002": ("t", "Accepted")}), [])

    # d. stragglers

    def test_number_before_the_verb_is_not_read(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN,
                       "0002": self.PLAIN + "\n\nCompanion to ADR-0001; amends its subset."}), [])

    def test_prose_in_each_direction_without_a_line_fires(self):
        for prose, kind in (("Amends ADR-0001.", "Amends"),
                            ("It supersedes ADR-0001 decision 2.", "Supersedes"),
                            ("**Amended by ADR-0001 (x).**", "Amended-by"),
                            ("Superseded (2026-09-12) by [ADR-0001](y.md).", "Superseded-by")):
            with self.subTest(prose=prose):
                self.assertEqual(
                    self.keys({"0001": self.PLAIN, "0002": self.PLAIN + "\n\n" + prose}),
                    [("0002", f"ADR-0002 prose states {kind}: ADR-0001, no structured line")])

    def test_prose_wrapped_across_two_lines_is_seen(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN,
                       "0002": "Status: Accepted. Issue #2. Amends\nADR-0001 (d1).\n\nAmends: none"}),
            [("0002", "ADR-0002 prose states Amends: ADR-0001, no structured line")])

    def test_index_title_and_cell_prose_without_a_line_fire(self):
        records = {"0001": self.PLAIN, "0002": self.PLAIN}
        self.assertEqual(
            self.keys(records, {"0001": ("t", "Accepted"),
                                "0002": ("A thing. Amends ADR-0001", "Accepted")}),
            [("READ", "ADR-0002 prose states Amends: ADR-0001, no structured line")])
        self.assertEqual(
            self.keys(records, {"0001": ("t", "Accepted; amended by 0002"),
                                "0002": ("t", "Accepted")}),
            [("READ", "ADR-0001 prose states Amended-by: ADR-0002, no structured line")])

    def test_every_number_in_a_list_is_read(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN, "0003": self.PLAIN,
                       "0002": self.PLAIN + "\n\nAmends ADR-0001 (d1, d2) and ADR-0003 d4."}),
            [("0002", "ADR-0002 prose states Amends: ADR-0001, no structured line"),
             ("0002", "ADR-0002 prose states Amends: ADR-0003, no structured line")])

    def test_only_the_four_documented_verbs_are_read(self):
        # ADR-1040 and scripts/README.md name these verbs as the limit of the check.
        for prose in ("Replaces ADR-0001.", "Reverses ADR-0001.", "Amending ADR-0001's table.",
                      "Retires ADR-0001."):
            with self.subTest(prose=prose):
                self.assertEqual(
                    self.keys({"0001": self.PLAIN, "0002": self.PLAIN + "\n\n" + prose}), [])

    def test_numbers_the_verb_does_not_govern_are_silent(self):
        for prose in ("Supersedes nothing; extends ADR-0001.",
                      "It amends no ADR as it stands; d2 needs a change to ADR-0001.",
                      "A cap (amended for issue #9: amends itself) beside ADR-0001.",
                      "Builds on ADR-0001. Amends nothing."):
            with self.subTest(prose=prose):
                self.assertEqual(
                    self.keys({"0001": self.PLAIN, "0002": self.PLAIN + "\n\n" + prose}), [])

    def test_scope_and_second_predicate_do_not_add_a_relation(self):
        for prose in ("Amends ADR-0001 (the rule now gates the ADR-0003 fold).",
                      "Amends ADR-0001 (d2) and adopts ADR-0003 d7."):
            with self.subTest(prose=prose):
                self.assertEqual(
                    self.keys({"0001": self.PLAIN, "0002": self.PLAIN + "\n\n" + prose,
                               "0003": self.PLAIN}),
                    [("0002", "ADR-0002 prose states Amends: ADR-0001, no structured line")])

    def test_prose_below_the_header_is_not_read(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN,
                       "0002": self.PLAIN + "\n\n## Notes\n\nAmends ADR-0001."}), [])

    # e. exactly one Amends line

    def test_missing_and_repeated_amends_line_fire(self):
        self.assertEqual(self.keys({"0001": "Status: Accepted"}),
                         [("0001", "0 Amends: lines, want 1")])
        self.assertEqual(self.keys({"0001": self.PLAIN + "\nAmends: none"}),
                         [("0001", "2 Amends: lines, want 1")])

    def test_line_that_does_not_parse_fires(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN,
                       "0002": "Status: Accepted\n\nAmends: ADR-0001 decision 4"}),
            [("0002", "unreadable line: Amends: ADR-0001 decision 4")])

    def test_amends_none_with_an_amended_by_line_is_clean(self):
        self.assertEqual(
            self.keys({"0001": self.PLAIN + "\nAmended-by: ADR-0002",
                       "0002": "Status: Accepted\n\nAmends: ADR-0001"},
                      {"0001": ("t", "Accepted; amended by 0002"), "0002": ("t", "Accepted")}),
            [])

    def test_comma_in_a_scope_does_not_split_the_entry(self):
        self.assertEqual(
            check_docs.parse_adr_links(" ADR-0001 (d1, ADR-0009 (R1), d3), ADR-0002"),
            [("0001", "d1, ADR-0009 (R1), d3"), ("0002", None)])
        self.assertEqual(
            self.keys({"0001": self.PLAIN + "\nAmended-by: ADR-0002",
                       "0002": "Status: Accepted\n\nAmends: ADR-0001 (d1, d2, ADR-0009)"},
                      {"0001": ("t", "Accepted; amended by 0002"), "0002": ("t", "Accepted")}),
            [])

    # f. the count

    PAIRED = {"0001": PLAIN + "\nAmended-by: ADR-0002, ADR-0003",
              "0002": "Status: Accepted\n\nAmends: ADR-0001",
              "0003": "Status: Accepted\n\nAmends: ADR-0001",
              "0004": PLAIN}
    PAIRED_ROWS = {"0001": ("t", "Accepted; amended by 0002, 0003"), "0002": ("t", "Accepted"),
                   "0003": ("t", "Accepted"), "0004": ("t", "Accepted")}

    def test_count_line_is_printed_once_and_counts_pairs(self):
        self.write(self.tree(self.PAIRED, self.PAIRED_ROWS))
        _, out = self.gate()
        self.assertEqual([line for line in out.split("\n") if line.startswith("ADRLINK:")],
                         ["ADRLINK: 2 pairs checked over 4 files"])

    def test_count_below_the_floor_fires(self):
        check_docs.ADRLINK_PAIR_FLOOR = 2
        self.assertEqual(self.keys(self.PAIRED, self.PAIRED_ROWS), [])
        check_docs.ADRLINK_PAIR_FLOOR = 3
        self.assertEqual(self.keys(self.PAIRED, self.PAIRED_ROWS),
                         [("READ", "2 pairs, below the floor of 3")])


class TestPin(RepoCase):
    """Rule PIN: a stated default carries a pin that agrees, or an allow."""

    PAGE = "docs/guides/a.md"

    def pin(self, text, page=PAGE, **files):
        """The PIN finding keys of one page beside the fixture manifests."""
        found = self.findings({page: text, **PIN_MANIFEST_FILES, **files})
        return [f.key for f in self.rules(found, "PIN") if f.path != "scripts/check_docs.py"]

    def assertOne(self, keys, *needles):
        self.assertEqual(len(keys), 1, keys)
        for needle in needles:
            self.assertIn(needle, keys[0])

    # -- the figure beside a pin -------------------------------------------

    def test_right_figure_passes_and_wrong_figure_fails(self):
        self.assertEqual(self.pin("The default is 4 <!-- pin: server:--shards -->.\n"), [])
        self.assertOne(
            self.pin("# A\n\nThe default is 5 <!-- pin: server:--shards -->.\n"),
            "line 3:", "server:--shards", "5 is not the default", "4 count")

    def test_duration_is_compared_in_its_unit(self):
        mark = "<!-- pin: server:--wait -->"
        for good in ("5 min", "300 s", "5m", "300,000 ms", "4 min 60 s", "`5m`"):
            self.assertEqual(self.pin(f"It defaults to {good} {mark}.\n"), [], good)
        for bad in ("5 s", "300 ms", "300000000000 bytes", "300", "300000000000"):
            self.assertOne(self.pin(f"It defaults to {bad} {mark}.\n"), "server:--wait")

    def test_compound_duration(self):
        mark = "<!-- pin: const:horizon -->"
        for good in ("25 h 5 min", "25h5m", "90300 s"):
            self.assertEqual(self.pin(f"It defaults to {good} {mark}.\n"), [], good)
        self.assertOne(self.pin(f"It defaults to 25 h {mark}.\n"), "const:horizon")

    def test_decimal_size_against_a_binary_value_fails_with_the_hint(self):
        mark = "<!-- pin: server:--cache-max-bytes -->"
        for good in ("1 GiB", "1024 MiB", "1,073,741,824 bytes", "1073741824"):
            self.assertEqual(self.pin(f"It defaults to {good} {mark}.\n"), [], good)
        self.assertOne(
            self.pin(f"It defaults to 1 GB {mark}.\n"), "GiB was probably meant")
        # No hint when the other unit would not agree either.
        keys = self.pin(f"It defaults to 2 GB {mark}.\n")
        self.assertOne(keys, "server:--cache-max-bytes")
        self.assertNotIn("probably", keys[0])

    def test_bare_number_takes_the_unit_of_the_flag_name(self):
        for text in ("300 <!-- pin: server:--tick-secs -->",
                     "250 <!-- pin: server:--gate-ms -->",
                     "64 <!-- pin: server:--cache-mib -->"):
            self.assertEqual(self.pin(f"It defaults to {text}.\n"), [], text)
        self.assertOne(self.pin("It defaults to 5 <!-- pin: server:--tick-secs -->.\n"),
                       "server:--tick-secs")

    def test_share_as_fraction_percent_and_ppm(self):
        for text in ("0.375 <!-- pin: server:--cpu-share -->",
                     "37.5% <!-- pin: server:--cpu-share -->",
                     "37.5 percent <!-- pin: server:--cpu-share -->",
                     "10000 <!-- pin: server:--ratio-ppm -->",
                     "1% <!-- pin: server:--ratio-ppm -->"):
            self.assertEqual(self.pin(f"It defaults to {text}.\n"), [], text)
        self.assertOne(self.pin("It defaults to 0.5 <!-- pin: server:--cpu-share -->.\n"),
                       "server:--cpu-share")

    def test_count_may_have_one_word_after_it(self):
        self.assertEqual(
            self.pin("It defaults to 4 shards <!-- pin: server:--shards -->.\n"), [])
        self.assertIn("no readable figure", self.pin(
            "It defaults to 4 shards per tenant <!-- pin: server:--shards -->.\n")[0])
        self.assertIn("a percentage beside a count", self.pin(
            "It defaults to 4% <!-- pin: server:--shards -->.\n")[0])

    def test_count_takes_a_time_unit_and_refuses_a_size_unit(self):
        mark = "<!-- pin: cli:cluster status:--claim-hours -->"
        for good in ("72 hours", "72h", "3 days", "72"):
            self.assertEqual(self.pin(f"It defaults to {good} {mark}.\n"), [], good)
        for bad in ("72 MiB", "72 bytes", "72 GB"):
            self.assertOne(self.pin(f"It defaults to {bad} {mark}.\n"),
                           "beside a count", "72 count")

    def test_count_of_hours_checks_the_time_unit_beside_it(self):
        mark = "<!-- pin: cli:cluster status:--claim-hours -->"
        for bad in ("72 min", "72 s", "72 days", "71 hours"):
            self.assertOne(self.pin(f"It defaults to {bad} {mark}.\n"),
                           "is not the default", "72 count")
        # A count whose name gives no time unit takes none.
        self.assertOne(self.pin("It defaults to 4 hours <!-- pin: server:--shards -->.\n"),
                       "beside a count", "4 count")

    def test_negative_and_pointed_numbers_are_numbers(self):
        for text in ("The default is -1.\n", "The default is .5 of it.\n",
                     "The default is -.5 of it.\n", "The default is `-1`.\n",
                     "The default (-1) stands.\n"):
            self.assertOne(self.pin(text), "has no pin or allow")
        # A hyphen inside a word or a range is not a minus sign.
        self.assertOne(self.pin("The default is 4-way.\n"), "default 4-way has no pin")
        self.assertOne(
            self.pin("It defaults to -1 <!-- pin: server:--shards -->.\n"),
            "-1 is not the default")

    def test_rate_key_ignores_per_second(self):
        for rate in ("100 MB/s", "100 MB per second"):
            self.assertEqual(self.pin(
                f"It defaults to {rate} <!-- pin: const:encode_bytes_per_second -->.\n"), [])

    def test_text_key_is_the_nearest_code_span(self):
        mark = "<!-- pin: server:--mode -->"
        self.assertEqual(self.pin(f"With `--mode` the default is `buffered` {mark}.\n"), [])
        self.assertOne(self.pin(f"The default is `buffered`, set by `--mode` {mark}.\n"),
                       "`--mode` is not the default", "`buffered`")
        self.assertOne(self.pin(f"The default is buffered {mark}.\n"), "no code span")

    def test_key_with_a_space(self):
        self.assertEqual(self.pin(
            "It defaults to 72 <!-- pin: cli:cluster status:--claim-hours -->.\n"), [])

    def test_unknown_key_fails(self):
        self.assertOne(self.pin("| Flag |\n|---|\n| 4 <!-- pin: server:--gone --> |\n"),
                       "line 3:", "unknown key server:--gone")

    def test_marker_with_no_figure_fails(self):
        self.assertOne(self.pin("Sharding is on <!-- pin: server:--shards -->.\n"),
                       "no readable figure beside")
        self.assertOne(self.pin("4 is what `--shards` has <!-- pin: server:--shards -->.\n"),
                       "no readable figure beside")

    def test_figure_on_the_line_before_its_marker_fails(self):
        self.assertOne(self.pin("There are 4\n<!-- pin: server:--shards --> shards.\n"),
                       "is on another line")

    def test_unreadable_markers_fail(self):
        for text, want in (
                ("4 <!-- pin server:--shards -->", "unreadable marker"),
                ("4 <!-- pin:\nserver:--shards -->", "unreadable marker"),
                ("4 <!-- pin: -->", "pin without a key"),
                ("`4 <!-- pin: server:--shards -->`", "inside a code span"),
                ("# Four 4 <!-- pin: server:--shards -->", "in a heading")):
            self.assertIn(want, " / ".join(self.pin(text + "\n")), text)

    # -- tables --------------------------------------------------------------

    def test_default_row_needs_a_marker(self):
        head = "| Flag | Default | Meaning |\n|---|---|---|\n"
        self.assertOne(self.pin(
            head + "| `--shards` | 4 <!-- pin: server:--shards --> | a |\n| `--x` | off | b |\n"),
            "line 4:", "the row's default has no pin or allow")

    def test_pin_outside_the_default_cell_does_not_cover_the_row(self):
        head = "| Flag | Default (stock) | Meaning |\n|---|---|---|\n"
        self.assertOne(self.pin(
            head + "| `--x` | 9 | like 4 <!-- pin: server:--shards --> |\n"),
            "the row's default has no pin")
        self.assertEqual(self.pin(
            head + "| `--x` | 9 | m <!-- pin-allow: example value --> |\n"), [])

    def test_cell_outside_a_default_column_is_read_as_prose(self):
        head = "| Flag | Value |\n|---|---|\n"
        self.assertOne(self.pin(head + "| `--shards` | default 9 |\n"),
                       "line 3:", "default 9 has no pin or allow")
        self.assertEqual(self.pin(
            head + "| `--shards` | default 4 <!-- pin: server:--shards --> |\n"), [])
        self.assertEqual(self.pin(head + "| `--shards` | 9 |\n"), [])
        # Beside a Default column too, and the Default cell itself is not prose.
        head = "| Flag | Default | Meaning |\n|---|---|---|\n"
        pinned = "| `--shards` | 4 <!-- pin: server:--shards --> | "
        self.assertOne(self.pin(head + pinned + "the default is 9 |\n"),
                       "default 9 has no pin or allow")
        self.assertEqual(self.pin(head + pinned + "a default of some kind |\n"), [])

    def test_default_header_may_carry_one_word_before_it(self):
        row = "|---|---|\n| shards | 9 |\n"
        for header in ("Shipped default", "Server default", "default"):
            self.assertOne(self.pin(f"| Knob | {header} |\n{row}"),
                           "the row's default has no pin or allow")
        for header in ("Default value", "Defaults", "The shipped default"):
            self.assertEqual(self.pin(f"| Knob | {header} |\n{row}"), [], header)

    # -- prose ---------------------------------------------------------------

    def test_unpinned_prose_match_fails(self):
        self.assertOne(self.pin("# A\n\nThe default is 4 shards.\n"),
                       "line 3:", "default 4 has no pin or allow")

    def test_sentence_wrapped_between_default_and_its_number(self):
        self.assertOne(self.pin("The count of shards has the default\nof 4 today.\n"),
                       "line 2:", "default 4 has no pin or allow")

    def test_three_defaults_with_two_markers(self):
        mark = "<!-- pin: server:--shards -->"
        self.assertOne(self.pin(
            f"One defaults to 4 {mark}, one defaults to 9, one defaults to 4 {mark}.\n"),
            "default 9 has no pin or allow")

    def test_allow_on_a_later_default_does_not_cover_an_earlier_one(self):
        allow = "<!-- pin-allow: example value -->"
        self.assertOne(self.pin(
            f"One defaults to 9 and one defaults to 7 {allow}.\n"),
            "default 9 has no pin or allow")
        self.assertEqual(self.pin(
            f"One defaults to 9 {allow} and one defaults to 7 {allow}.\n"), [])

    def test_pin_beside_another_number_does_not_cover_the_match(self):
        self.assertOne(self.pin(
            "It defaults to 9 when there are 4 <!-- pin: server:--shards --> shards.\n"),
            "default 9 has no pin or allow")

    def test_marker_after_the_full_stop(self):
        self.assertEqual(self.pin("The default is 4. <!-- pin: server:--shards -->\n"), [])

    def test_word_distance(self):
        self.assertOne(self.pin("The default a b c d e 6.\n"), "default 6 has no")
        self.assertEqual(self.pin("The default a b c d e f 7.\n"), [])
        self.assertEqual(self.pin("This is the default. There are 7 shards.\n"), [])

    def test_references_and_versions_are_not_figures(self):
        for text in ("The default changed in #1655 here.",
                     "The default follows ADR-0076 here.",
                     "The default follows ADR 0076 here.",
                     "The default came with 1.29.3 here.",
                     "Pass `--default-shards 4` here."):
            self.assertEqual(self.pin(text + "\n"), [], text)

    def test_fenced_code_is_not_read(self):
        self.assertEqual(self.pin("```text\nThe default is 9.\n```\n"), [])

    # -- allows, counts, manifests, scope --------------------------------------

    def test_allow_needs_a_reason(self):
        self.assertEqual(self.pin("The default is 9 <!-- pin-allow: example value -->.\n"), [])
        self.assertIn("pin-allow without a reason", self.pin(
            "The default is 9 <!-- pin-allow: -->.\n")[0])

    def test_allow_reason_is_not_prose_for_the_other_rules(self):
        reason = "<!-- pin-allow: no manifest key: the flag of #5705 -->"
        found = self.findings({
            self.PAGE: f"The default is 9 {reason}.\n", **PIN_MANIFEST_FILES})
        self.assertEqual(self.rules(found, "TRACKER"), [])
        found = self.findings({
            self.PAGE: f"See #5705, default 9 {reason}.\n", **PIN_MANIFEST_FILES})
        self.assertEqual(len(self.rules(found, "TRACKER")), 1)

    def floor(self, text, floor):
        check_docs.PIN_FLOOR = floor
        found = self.findings({self.PAGE: text, **PIN_MANIFEST_FILES})
        return [f.key for f in self.rules(found, "PIN")]

    def test_zero_pins_fail(self):
        self.assertEqual(self.floor("The default is 9 <!-- pin-allow: example value -->.\n", 0),
                         ["no pin was read"])

    def test_floor(self):
        text = "The default is 4 <!-- pin: server:--shards -->.\n"
        self.assertEqual(self.floor(text, 1), [])
        self.assertEqual(self.floor(text, 2), ["1 pins, below the floor of 2"])

    def test_allow_ceiling(self):
        text = ("One default is 4 <!-- pin: server:--shards -->.\n\n"
                "One default is 9 <!-- pin-allow: example value -->.\n\n"
                "One default is 8 <!-- pin-allow: derived: cores -->.\n")
        check_docs.PIN_ALLOW_CEILING = 2
        self.assertEqual(self.floor(text, 1), [])
        check_docs.PIN_ALLOW_CEILING = 1
        keys = self.floor(text, 1)
        self.assertOne(keys, "2 allows, above the ceiling of 1", "PIN_ALLOW_CEILING")
        # A count below it fails too, or the number could drift above the tree.
        check_docs.PIN_ALLOW_CEILING = 3
        self.assertOne(self.floor(text, 1), "2 allows, below the ceiling of 3",
                       "lower PIN_ALLOW_CEILING to 2")

    def test_allow_reason_starts_with_a_known_class(self):
        for good in ("example value", "example value: a share an operator may set",
                     "derived: max(1, cores - 1)", "no manifest key: a::B",
                     "no default: the field is required", "historical: an earlier default",
                     "not a default of this system: ingress-nginx", "disputed: 4 and 8"):
            self.assertEqual(self.pin(f"The default is 9 <!-- pin-allow: {good} -->.\n"), [], good)
        for bad in ("x", "see the code", "derived", "derived:", "Derived: cores",
                    "example values", "operator CRD default, pinned by #5705"):
            self.assertOne(self.pin(f"The default is 9 <!-- pin-allow: {bad} -->.\n"),
                           "pin-allow reason starts with no known class")

    def test_missing_or_unreadable_manifest_fails(self):
        server, cli = check_docs.PIN_MANIFESTS[:2]
        page = {self.PAGE: "The default is 4 <!-- pin: server:--shards -->.\n"}
        found = self.findings({
            **page, **{k: v for k, v in PIN_MANIFEST_FILES.items() if k != cli}})
        self.assertEqual([(f.path, f.key) for f in self.rules(found, "PIN")],
                         [(cli, "cannot read the manifest: FileNotFoundError")])
        for body in ("", "key\tvalue\n", PIN_HEADER, PIN_HEADER + "a\tfour\tcount\tx\n",
                     PIN_HEADER + "a\t4\tparsecs\tx\n", PIN_HEADER + "a\t4\n",
                     PIN_MANIFEST_FILES[server]):
            found = self.findings({**page, **PIN_MANIFEST_FILES, cli: body})
            self.assertIn(cli, [f.path for f in self.rules(found, "PIN")], repr(body))

    def test_crd_key_is_read_from_the_operator_manifest(self):
        mark = "<!-- pin: crd:spec.ingest.subsetSize -->"
        self.assertEqual(self.pin(f"The default is 2 {mark}.\n"), [])
        self.assertOne(self.pin(f"The default is 3 {mark}.\n"),
                       "crd:spec.ingest.subsetSize: 3 is not the default")

    def test_missing_operator_manifest_fails(self):
        operator = "docs/reference/ravel-operator-defaults.tsv"
        mark = "<!-- pin: crd:spec.ingest.subsetSize -->"
        others = {k: v for k, v in PIN_MANIFEST_FILES.items() if k != operator}
        found = self.findings({self.PAGE: f"The default is 2 {mark}.\n", **others})
        self.assertEqual([(f.path, f.key) for f in self.rules(found, "PIN")],
                         [(operator, "cannot read the manifest: FileNotFoundError")])

    def test_optional_crate_manifests_are_read_and_required(self):
        for rel, key, good, bad in (
                ("docs/reference/ravel-mcp-defaults.tsv",
                 "const:mcp.max_response_bytes", "512 KiB", "256 KiB"),
                ("docs/reference/ravel-sql-defaults.tsv",
                 "const:sql.max_statement_complexity", "1,000", "1,024")):
            mark = f"<!-- pin: {key} -->"
            self.assertEqual(self.pin(f"The default is {good} {mark}.\n"), [], key)
            self.assertOne(self.pin(f"The default is {bad} {mark}.\n"), "is not the default")
            # self.pin leaves its files behind, so the missing one is removed.
            os.remove(os.path.join(self.root, rel))
            others = {k: v for k, v in PIN_MANIFEST_FILES.items() if k != rel}
            found = self.findings({self.PAGE: f"The default is {good} {mark}.\n", **others})
            self.assertEqual([(f.path, f.key) for f in self.rules(found, "PIN")],
                             [(rel, "cannot read the manifest: FileNotFoundError")])

    def test_out_of_scope_page_is_not_read(self):
        bad = "The default is 9, and 5 <!-- pin: server:--shards -->.\n"
        for page in ("docs/architecture.md", "docs/adrs/0001-a.md", "docs/internal/a.md"):
            self.assertEqual(self.pin(bad, page=page), [], page)
        for page in ("docs/guides/operations/a.md", "docs/ingest.md", "docs/reference/mcp.md"):
            self.assertNotEqual(self.pin(bad, page=page), [], page)

    def test_count_line_is_printed_once(self):
        self.write({
            self.PAGE: "The default is 4 <!-- pin: server:--shards -->, or default 9 "
                       "<!-- pin-allow: example value -->.\n",
            "docs/guides/b.md": "No figure.\n",
            **PIN_MANIFEST_FILES})
        _, out = self.gate()
        self.assertEqual([l for l in out.splitlines() if l.startswith("PIN:")],
                         ["PIN: 1 pins checked, 1 allowed, over 1 files"])


class TestSqltable(RepoCase):
    def test_unknown_table_fires(self):
        f = self.findings({
            "docs/guides/a.md": "```sql\nSELECT x FROM bogus_table\n```\n",
        })
        self.assertIn("bogus_table", [x.key for x in self.rules(f, "SQLTABLE")])

    def test_registered_table_clean(self):
        f = self.findings({
            "docs/guides/a.md": "```sql\nSELECT x FROM samples\n```\n",
        })
        self.assertEqual(self.rules(f, "SQLTABLE"), [])


class TestFeature(RepoCase):
    MATRIX = (
        "# Ravel\n\n"
        "<!-- BEGIN SUPPORT MATRIX -->\n"
        "| Capability | Feature gate | In published image |\n"
        "|---|---|---|\n"
        "| Metrics | none | yes |\n"
        "| Flight SQL | {gate} | no |\n"
        "<!-- END SUPPORT MATRIX -->\n"
    )

    def _cargo(self, features):
        body = "[package]\nname = \"foo\"\n\n[features]\n"
        for name in features:
            body += f"{name} = []\n"
        return body

    def _dockerfile(self, features):
        flag = f" --features {','.join(features)}" if features else ""
        return (
            "FROM rust:1.100.0-bookworm AS builder\n"
            f"RUN cargo build --release --locked -p ravel-server{flag} \\\n"
            "    && cargo build --release --locked -p ravel-cli\n"
        )

    def test_unknown_gate_fires(self):
        f = self.findings({
            "README.md": self.MATRIX.format(gate="flight-sql"),
            "crates/foo/Cargo.toml": self._cargo(["sql"]),
            "Dockerfile": self._dockerfile([]),
        })
        self.assertIn("flight-sql", [x.key for x in self.rules(f, "FEATURE")])

    def test_existing_gate_clean(self):
        f = self.findings({
            "README.md": self.MATRIX.format(gate="sql"),
            "crates/foo/Cargo.toml": self._cargo(["sql"]),
            "Dockerfile": self._dockerfile([]),
        })
        self.assertEqual(self.rules(f, "FEATURE"), [])

    def test_missing_published_image_column_fires(self):
        matrix = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate |\n"
            "|---|---|\n"
            "| Metrics | none |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        f = self.findings({"README.md": matrix})
        self.assertTrue(
            any("In published image" in x.key for x in self.rules(f, "FEATURE"))
        )

    def test_published_yes_absent_from_dockerfile_fires(self):
        matrix = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate | In published image |\n"
            "|---|---|---|\n"
            "| SQL | sql | yes |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        f = self.findings({
            "README.md": matrix,
            "crates/foo/Cargo.toml": self._cargo(["sql", "otap"]),
            "Dockerfile": self._dockerfile(["otap"]),
        })
        self.assertEqual(len(self.rules(f, "FEATURE")), 1)
        self.assertIn("sql", self.rules(f, "FEATURE")[0].key)

    def test_published_yes_present_in_dockerfile_clean(self):
        matrix = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate | In published image |\n"
            "|---|---|---|\n"
            "| Metrics | none | yes |\n"
            "| SQL | sql | yes |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        f = self.findings({
            "README.md": matrix,
            "crates/foo/Cargo.toml": self._cargo(["sql"]),
            "Dockerfile": self._dockerfile(["sql"]),
        })
        self.assertEqual(self.rules(f, "FEATURE"), [])

    def test_published_no_present_in_dockerfile_fires(self):
        f = self.findings({
            "README.md": self.MATRIX.format(gate="sql"),
            "crates/foo/Cargo.toml": self._cargo(["sql"]),
            "Dockerfile": self._dockerfile(["sql"]),
        })
        self.assertEqual(len(self.rules(f, "FEATURE")), 1)
        self.assertIn("sql", self.rules(f, "FEATURE")[0].key)

    def test_published_no_for_ungated_surface_fires(self):
        matrix = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate | In published image |\n"
            "|---|---|---|\n"
            "| Metrics | none | no |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        f = self.findings({
            "README.md": matrix,
            "Dockerfile": self._dockerfile([]),
        })
        self.assertEqual(len(self.rules(f, "FEATURE")), 1)
        self.assertIn("none", self.rules(f, "FEATURE")[0].key)

    def test_published_invalid_value_fires(self):
        matrix = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate | In published image |\n"
            "|---|---|---|\n"
            "| SQL | sql | maybe |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        f = self.findings({
            "README.md": matrix,
            "crates/foo/Cargo.toml": self._cargo(["sql"]),
            "Dockerfile": self._dockerfile(["sql"]),
        })
        self.assertEqual(len(self.rules(f, "FEATURE")), 1)
        self.assertIn("maybe", self.rules(f, "FEATURE")[0].key)

    def test_missing_dockerfile_raises(self):
        with self.assertRaises(check_docs.CheckError):
            self.findings({
                "README.md": self.MATRIX.format(gate="sql"),
                "crates/foo/Cargo.toml": self._cargo(["sql"]),
            })

    def test_missing_published_image_cell_fires(self):
        matrix = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate | In published image |\n"
            "|---|---|---|\n"
            "| SQL | sql |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        f = self.findings({
            "README.md": matrix,
            "crates/foo/Cargo.toml": self._cargo(["sql"]),
            "Dockerfile": self._dockerfile(["sql"]),
        })
        self.assertEqual(len(self.rules(f, "FEATURE")), 1)
        self.assertIn("missing 'In published image' cell", self.rules(f, "FEATURE")[0].key)

    def test_implied_feature_closure_honored(self):
        server_toml = (
            "[package]\nname = \"ravel-server\"\n\n"
            "[features]\n"
            "# Comment mentioning [dev-dependencies] should not end section\n"
            "sql = [\"dep:ravel-sql\"]\n"
            "flight-sql = [\"sql\", \"dep:arrow-flight\"]\n"
            "mcp = [\n"
            "    \"flight-sql\",\n"
            "    \"dep:ravel-mcp\",\n"
            "]\n"
            "esql = [\"sql\", \"dep:ravel-esql\"]\n"
        )
        matrix_yes = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate | In published image |\n"
            "|---|---|---|\n"
            "| SQL | sql | yes |\n"
            "| MCP | mcp | yes |\n"
            "| ES&vert;QL | esql | no |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        f = self.findings({
            "README.md": matrix_yes,
            "services/ravel-server/Cargo.toml": server_toml,
            "Dockerfile": self._dockerfile(["mcp"]),
        })
        self.assertEqual(self.rules(f, "FEATURE"), [])

        matrix_no = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate | In published image |\n"
            "|---|---|---|\n"
            "| SQL | sql | no |\n"
            "| MCP | mcp | yes |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        f_bad = self.findings({
            "README.md": matrix_no,
            "services/ravel-server/Cargo.toml": server_toml,
            "Dockerfile": self._dockerfile(["mcp"]),
        })
        self.assertEqual(len(self.rules(f_bad, "FEATURE")), 1)
        self.assertIn("sql", self.rules(f_bad, "FEATURE")[0].key)

    def test_crate_qualified_and_flag_variants_parsed(self):
        variants = [
            "RUN cargo build --package ravel-server -F ravel-server/sql,otap\n",
            "RUN cargo build -p=ravel-server --features=ravel-server/sql,otap\n",
            "RUN cargo build --package=ravel-server -F=ravel-server/sql,otap\n",
            (
                "RUN cargo build -p ravel-cli --features cli-only \\\n"
                "    && cargo build --package ravel-server --features=\"sql otap\"\n"
            ),
        ]
        matrix = (
            "# Ravel\n\n"
            "<!-- BEGIN SUPPORT MATRIX -->\n"
            "| Capability | Feature gate | In published image |\n"
            "|---|---|---|\n"
            "| SQL | sql | yes |\n"
            "| OTAP | otap | yes |\n"
            "| CLI | cli-only | no |\n"
            "<!-- END SUPPORT MATRIX -->\n"
        )
        for dockerfile in variants:
            f = self.findings({
                "README.md": matrix,
                "crates/foo/Cargo.toml": self._cargo(["sql", "otap", "cli-only"]),
                "Dockerfile": dockerfile,
            })
            self.assertEqual(self.rules(f, "FEATURE"), [], msg=dockerfile)


# --------------------------------------------------------------------------
# Baseline behaviour.
# --------------------------------------------------------------------------


class TestBaseline(RepoCase):
    VIOLATION = "docs/guides/a.md"

    def _seed(self, body):
        self.write({self.VIOLATION: body})

    def test_baselined_finding_does_not_fail(self):
        self._seed("Promote a declared column.\n")
        self.assertEqual(self.update_baseline(), 0)
        code, _ = self.gate()
        self.assertEqual(code, 0)

    def test_same_finding_at_different_line_still_passes(self):
        # THE line-key test. Baseline the violation, then move it down several
        # lines. A line-keyed baseline would now see a "new" finding and fail; a
        # text-keyed baseline stays green. The moved line is line 1 -> line 4.
        self._seed("Promote a declared column.\n")
        self.assertEqual(self.update_baseline(), 0)
        with open(os.path.join(self.root, self.VIOLATION), "w", encoding="utf-8") as fh:
            fh.write("intro\n\nmore\n\nPromote a declared column.\n")
        code, out = self.gate()
        self.assertEqual(code, 0, out)

    def test_new_finding_absent_from_baseline_fails(self):
        self._seed("Promote a declared column.\n")
        self.assertEqual(self.update_baseline(), 0)
        # Add a second, un-baselined violation in the same file.
        with open(os.path.join(self.root, self.VIOLATION), "w", encoding="utf-8") as fh:
            fh.write("Promote a declared column.\nRavel has no ingester here.\n")
        code, out = self.gate()
        self.assertEqual(code, 1)
        self.assertIn("ingester", out)

    def test_strict_baseline_fails_on_unused_entry_default_does_not(self):
        self._seed("Promote a declared column.\n")
        self.assertEqual(self.update_baseline(), 0)
        # Fix the finding: the baseline entry now matches nothing (unused).
        with open(os.path.join(self.root, self.VIOLATION), "w", encoding="utf-8") as fh:
            fh.write("Promote a typed attribute column.\n")
        code_default, _ = self.gate(strict=False)
        self.assertEqual(code_default, 0)
        code_strict, out = self.gate(strict=True)
        self.assertEqual(code_strict, 1)
        self.assertIn("unused", out)


class TestGeneratedScope(RepoCase):
    """The two flag tables are generated from the clap definitions, so their
    prose is the code's prose. TRACKER and SRCPATH would demand editing doc
    comments to satisfy a documentation gate, and the page would drift from
    the definition at the next regeneration. Every other rule still applies,
    and every other page under docs/reference/ is a hand-written user page."""

    REF = "docs/reference/ravel-server-flags.md"

    def test_scope_is_generated_not_user(self):
        self.assertEqual(check_docs.classify(self.REF), "generated")
        self.assertEqual(check_docs.classify("docs/reference/ravel-cli-flags.md"), "generated")

    def test_hand_written_reference_page_is_user(self):
        # Only the two named generated pages get the exemption; a hand-written
        # reference such as the HTTP API page is held to the user rules.
        self.assertEqual(check_docs.classify("docs/reference/http-api.md"), "user")
        f = self.findings({
            "docs/reference/http-api.md": "# Routes\n\nSee ADR-0044 and crates/x/src/y.rs.\n",
        })
        self.assertTrue(self.rules(f, "TRACKER"))
        self.assertTrue(self.rules(f, "SRCPATH"))

    def test_citations_and_source_paths_are_allowed(self):
        f = self.findings({
            self.REF: (
                "# Flags\n\n"
                "| `--adaptive-flush-delay` |  |  | Feeds the compactor "
                "(ADR-0067 decision 3); see crates/ravel-ingest/src/config.rs "
                "and issue #123 |\n"
            ),
        })
        self.assertEqual(self.rules(f, "TRACKER"), [])
        self.assertEqual(self.rules(f, "SRCPATH"), [])

    def test_the_same_text_in_a_guide_still_fires(self):
        # The exemption is scope-bound, not a hole in the rules.
        f = self.findings({
            "docs/guides/a.md": (
                "# G\n\nFeeds the compactor (ADR-0067 decision 3); see "
                "crates/ravel-ingest/src/config.rs and issue #123.\n"
            ),
        })
        self.assertTrue(self.rules(f, "TRACKER"))
        self.assertTrue(self.rules(f, "SRCPATH"))

    def test_other_rules_still_apply_to_generated(self):
        f = self.findings({
            self.REF: "# Flags\n\nA seamless corridor.\n\nSee [gone](nope.md).\n",
        })
        self.assertTrue(self.rules(f, "SUPERLATIVE"))
        self.assertTrue(self.rules(f, "LINK"))

    def test_terminology_is_exempt_on_generated_only(self):
        # The vocabulary in a generated table is the code's vocabulary, held
        # to the same posture as its citations. A guide is not exempt.
        f = self.findings({
            self.REF: "# Flags\n\n| `--x` |  |  | Promote a declared column. |\n",
            "docs/guides/a.md": "# G\n\nPromote a declared column.\n",
        })
        self.assertEqual([x.path for x in self.rules(f, "TERM")], ["docs/guides/a.md"])


class TestBaselineKeyTolerance(RepoCase):
    """An occurrence count of an already-baselined key is not enforced, so a
    concurrent pull request adding a 148th citation to a file with 147
    baselined ones cannot fail a branch that never touched it. A key the file
    has not carried before is still NEW."""

    def test_another_occurrence_of_a_baselined_key_passes(self):
        self.write({"docs/guides/a.md": "# A\n\nSee ADR-0001.\n"})
        self.assertEqual(self.update_baseline(), 0)
        # The same citation again, as a concurrent branch would add it.
        self.write({
            "docs/guides/a.md": "# A\n\nSee ADR-0001.\n\nAnd ADR-0001 again.\n",
        })
        code, out = self.gate()
        self.assertEqual(code, 0, out)

    def test_a_different_key_same_rule_still_fails(self):
        # This is the distinction: same rule, key the file never carried.
        self.write({"docs/guides/a.md": "# A\n\nSee ADR-0001.\n"})
        self.assertEqual(self.update_baseline(), 0)
        self.write({"docs/guides/a.md": "# A\n\nSee ADR-0001 and ADR-0002.\n"})
        code, out = self.gate()
        self.assertEqual(code, 1, out)
        self.assertIn("ADR-0002", out)
        self.assertNotIn("NEW  docs/guides/a.md\tTRACKER\tADR-0001", out)

    def test_a_baselined_key_does_not_leak_to_another_file(self):
        self.write({
            "docs/guides/a.md": "# A\n\nSee ADR-0001.\n",
            "docs/guides/b.md": "# B\n\nClean.\n",
        })
        self.assertEqual(self.update_baseline(), 0)
        self.write({
            "docs/guides/a.md": "# A\n\nSee ADR-0001.\n",
            "docs/guides/b.md": "# B\n\nSee ADR-0001.\n",
        })
        code, out = self.gate()
        self.assertEqual(code, 1, out)
        self.assertIn("docs/guides/b.md", out)


class TestProvenanceAiPhrase(RepoCase):
    """"Generated with" is ordinary English; only a named tool or AI after it
    is agent language. A fixture "generated with current timestamps" must not
    fail the gate, and "Generated with Claude Code" must."""

    def test_plain_generated_with_is_silent(self):
        f = self.findings({
            "docs/guides/a.md": "# A\n\nA fixture generated with current timestamps.\n",
        })
        self.assertEqual(self.rules(f, "PROVENANCE"), [])

    def test_named_tool_after_generated_with_fires(self):
        f = self.findings({
            "docs/guides/a.md": "# A\n\nGenerated with Claude Code.\n",
        })
        self.assertTrue(self.rules(f, "PROVENANCE"))

    def test_co_authored_by_fires(self):
        f = self.findings({"docs/guides/a.md": "# A\n\nCo-Authored-By: someone\n"})
        self.assertTrue(self.rules(f, "PROVENANCE"))


class TestSqlTableFunctionFromAndCte(RepoCase):
    """A FROM inside EXTRACT, SUBSTRING, TRIM or OVERLAY names a field, and a
    FROM naming a CTE defined in the same block names a legitimate table. Only
    a FROM naming nothing the session registers is a finding."""

    def test_extract_from_field_is_silent(self):
        f = self.findings({
            "docs/guides/a.md": "# A\n\n```sql\nSELECT EXTRACT(minute FROM ts) FROM samples\n```\n",
        })
        self.assertEqual(self.rules(f, "SQLTABLE"), [])

    def test_cte_name_is_silent(self):
        f = self.findings({
            "docs/guides/a.md": (
                "# A\n\n```sql\nWITH recent AS (SELECT * FROM samples)\n"
                "SELECT count(*) FROM recent\n```\n"
            ),
        })
        self.assertEqual(self.rules(f, "SQLTABLE"), [])

    def test_unregistered_table_still_fires(self):
        f = self.findings({
            "docs/guides/a.md": "# A\n\n```sql\nSELECT * FROM metrics LIMIT 5\n```\n",
        })
        self.assertIn("metrics", [x.key for x in self.rules(f, "SQLTABLE")])

    def test_shell_block_still_requires_select_on_the_line(self):
        f = self.findings({
            "docs/guides/a.md": "# A\n\n```sh\nFROM debian:bookworm\n```\n",
        })
        self.assertEqual(self.rules(f, "SQLTABLE"), [])


class TestSlugifyHeadingLink(RepoCase):
    """GitHub slugs the rendered heading text, so a link's URL is not part of
    the anchor."""

    def test_link_text_survives_url_does_not(self):
        self.assertEqual(check_docs.slugify("See [foo](bar.md) now"), "see-foo-now")

    def test_anchor_to_heading_with_link_resolves(self):
        f = self.findings({
            "docs/guides/bar.md": "# Bar\n",
            "docs/guides/a.md": "## See [foo](bar.md)\n\n[x](#see-foo)\n",
        })
        self.assertEqual(self.rules(f, "ANCHOR"), [])


class TestTrackerAdrIndexLink(RepoCase):
    """Linking the decision-record index is navigation the documentation index
    must do; linking one record is a citation."""

    def test_index_links_are_silent(self):
        f = self.findings({
            "docs/adrs/0001-x.md": "# One\n",
            "docs/README.md": "# Index\n\n[dir](adrs/) and [idx](adrs/README.md)\n",
        })
        self.assertEqual(self.rules(f, "TRACKER"), [])

    def test_record_link_still_fires(self):
        f = self.findings({
            "docs/adrs/0001-x.md": "# One\n",
            "docs/README.md": "# Index\n\n[one](adrs/0001-x.md)\n",
        })
        self.assertTrue(self.rules(f, "TRACKER"))


class TestTrackerSpecScope(RepoCase):
    """A spec page is an implementer contract: it cites the decision records
    that govern it, and an issue or pull-request number is still repository
    archaeology there. A generated block inside it is the generator's text."""

    def test_issue_number_fires_on_a_spec_page(self):
        self.assertEqual(check_docs.classify("docs/x.md"), "spec")
        f = self.findings({"docs/x.md": "# X\n\nSee issue #123.\n"})
        self.assertEqual([x.key for x in self.rules(f, "TRACKER")], ["#123"])

    def test_adr_citation_and_link_are_silent_on_a_spec_page(self):
        f = self.findings({
            "docs/adrs/0042-x.md": "# ADR\n",
            "docs/x.md": "# X\n\nSee ADR-0042 and [the record](adrs/0042-x.md).\n",
        })
        # The scaffolded docs/README.md links the record too, which is a
        # citation on a user page; only the spec page is under test here.
        on_spec = [x for x in self.rules(f, "TRACKER") if x.path == "docs/x.md"]
        self.assertEqual(on_spec, [])

    def test_generated_block_is_skipped_outside_it_is_not(self):
        f = self.findings({
            "docs/x.md": (
                "# X\n\n<!-- BEGIN GENERATED T -->\n| a | #123 |\n"
                "<!-- END GENERATED T -->\n\nSee #456.\n"
            ),
        })
        self.assertEqual([x.key for x in self.rules(f, "TRACKER")], ["#456"])


class TestNoBaselineFile(RepoCase):
    """With no baseline file every finding fails and the clean message says
    so, rather than claiming a baseline that does not exist."""

    def test_finding_fails_without_a_baseline(self):
        self.write({"docs/guides/a.md": "Promote a declared column.\n"})
        code, out = self.gate()
        self.assertEqual(code, 1)
        self.assertIn("declared column", out)

    def test_clean_message_names_no_baseline(self):
        # An explicit index: the scaffolded one does not link the ADR index
        # it also scaffolds, which would be an orphan finding of its own.
        self.write({
            "docs/guides/a.md": "# A\n\nThe default is 4 <!-- pin: server:--shards -->.\n",
            "docs/README.md": "# Index\n\n- [a](guides/a.md)\n- [records](adrs/README.md)\n",
            **PIN_MANIFEST_FILES,
        })
        code, out = self.gate()
        self.assertEqual(code, 0, out)
        self.assertIn("docs gate: clean.", out)
        self.assertNotIn("against baseline", out)


class TestChangelogScope(RepoCase):
    """CHANGELOG.md is exempt from the tracker rule and held to every other
    one: a changelog names the decision behind a change, and still must not
    carry a source path or a superlative."""

    def test_scope(self):
        self.assertEqual(check_docs.classify("CHANGELOG.md"), "changelog")

    def test_citations_allowed_rest_enforced(self):
        f = self.findings({
            "CHANGELOG.md": (
                "# Changelog\n\n- Typed statistics (ADR-0850, #123) in "
                "crates/x/src/y.rs, a seamless change.\n"
            ),
        })
        self.assertEqual(self.rules(f, "TRACKER"), [])
        self.assertTrue(self.rules(f, "SRCPATH"))
        self.assertTrue(self.rules(f, "SUPERLATIVE"))

    def test_fragment_scope(self):
        self.assertEqual(check_docs.classify("changelog.d/2323.changed.md"), "changelog")
        self.assertEqual(check_docs.classify("changelog.d/README.md"), "changelog")
        self.assertIsNone(check_docs.classify("changelog.d/sub/1.fixed.md"))

    def test_fragment_held_to_the_changelog_rules(self):
        f = self.findings({
            "changelog.d/123.added.md": (
                "- Typed statistics (ADR-0850, #123) in "
                "crates/x/src/y.rs, a seamless change.\n"
            ),
        })
        self.assertEqual(self.rules(f, "TRACKER"), [])
        self.assertEqual(
            [x.path for x in self.rules(f, "SRCPATH")], ["changelog.d/123.added.md"]
        )
        self.assertTrue(self.rules(f, "SUPERLATIVE"))


class TestMetricsCoverage(RepoCase):
    """Bidirectional metric coverage between services/ravel-server/src/metrics.rs
    and docs/guides/observability.md."""

    METRICS_RS = "services/ravel-server/src/metrics.rs"
    OBS_MD = "docs/guides/observability.md"

    def test_matching_metrics_and_histograms_clean(self):
        rs = (
            'fn render(out: &mut String) {\n'
            '    write_header(out, "ravel_cache_hits_total", "Hits.", "counter");\n'
            '    write_header(out, "ravel_query_stage_seconds", "Stages.", "histogram");\n'
            '    write_sample(out, "ravel_query_stage_seconds_bucket", &[], 0);\n'
            '    write_sample(out, "ravel_query_stage_seconds_count", &[], 0);\n'
            '    write_sample(out, "ravel_query_stage_seconds_sum", &[], 0);\n'
            '}\n'
        )
        md = (
            "# Observability\n\n"
            "### Read cache (`ravel_cache_*`)\n\n"
            "See [read cache](#read-cache-ravel_cache_) and `ravel_server::diag`.\n\n"
            "- `ravel_cache_hits_total`\n"
            "- `ravel_query_stage_seconds_bucket`\n"
        )
        f = self.findings({self.METRICS_RS: rs, self.OBS_MD: md})
        self.assertEqual(self.rules(f, "METRICS"), [])

    def test_undocumented_rendered_metric_fires(self):
        rs = (
            'fn render(out: &mut String) {\n'
            '    write_header(out, "ravel_cache_hits_total", "Hits.", "counter");\n'
            '    write_header(out, "ravel_cache_max_bytes", "Cap.", "gauge");\n'
            '}\n'
        )
        md = "# Observability\n\n- `ravel_cache_hits_total`\n"
        f = self.findings({self.METRICS_RS: rs, self.OBS_MD: md})
        self.assertEqual(
            [x.key for x in self.rules(f, "METRICS")],
            ["ravel_cache_max_bytes (undocumented)"],
        )

    def test_documented_unrendered_metric_fires(self):
        rs = 'fn render(out: &mut String) { write_header(out, "ravel_cache_hits_total", "H", "counter"); }\n'
        md = "# Observability\n\n- `ravel_cache_hits_total`\n- `ravel_cache_ghost_total`\n"
        f = self.findings({self.METRICS_RS: rs, self.OBS_MD: md})
        self.assertEqual(
            [x.key for x in self.rules(f, "METRICS")],
            ["ravel_cache_ghost_total (not rendered)"],
        )

    def test_test_module_and_comments_ignored_in_metrics_rs(self):
        rs = (
            '// "ravel_comment_only_total"\n'
            '/* nested /* "ravel_nested_block_total" */ comment */\n'
            'fn render(out: &mut String) {\n'
            '    write_header(out, "ravel_cache_hits_total", "Hits.", "counter"); // "ravel_trailing_total"\n'
            '}\n'
            '#[cfg(test)]\n'
            'mod tests {\n'
            '    const X: &str = "ravel_test_only_total";\n'
            '}\n'
        )
        md = (
            "# Observability\n\n"
            "- `ravel_cache_hits_total`\n"
            "- `ravel_test_only_total`\n"
            "- `ravel_trailing_total`\n"
            "- `ravel_nested_block_total`\n"
        )
        f = self.findings({self.METRICS_RS: rs, self.OBS_MD: md})
        self.assertEqual(
            [x.key for x in self.rules(f, "METRICS")],
            [
                "ravel_nested_block_total (not rendered)",
                "ravel_test_only_total (not rendered)",
                "ravel_trailing_total (not rendered)",
            ],
        )

    def test_production_fn_after_cfg_test_module_still_checked(self):
        rs = (
            'fn render(out: &mut String) {\n'
            '    write_header(out, "ravel_cache_hits_total", "Hits.", "counter");\n'
            '}\n'
            '#[cfg(test)]\n'
            '#[allow(clippy::expect_used)]\n'
            'pub(crate) mod scrape_test_support {\n'
            '    const BRACES: &str = "}";\n'
            '    const RAW: &str = r#"{ "ravel_test_ignored_total" }"#;\n'
            '    const CHAR_BRACE: char = \'}\';\n'
            '    fn helper() { let _ = "ravel_test_helper_total"; }\n'
            '}\n'
            'fn render_tail(out: &mut String) {\n'
            '    write_header(out, "ravel_tail_undocumented_total", "Tail.", "counter");\n'
            '}\n'
        )
        md = "# Observability\n\n- `ravel_cache_hits_total`\n"
        f = self.findings({self.METRICS_RS: rs, self.OBS_MD: md})
        self.assertEqual(
            [x.key for x in self.rules(f, "METRICS")],
            ["ravel_tail_undocumented_total (undocumented)"],
        )

    def test_missing_metrics_source_raises(self):
        with self.assertRaises(check_docs.CheckError):
            self.findings({self.OBS_MD: "# Observability\n\n- `ravel_cache_hits_total`\n"})

    def test_missing_observability_doc_raises(self):
        with self.assertRaises(check_docs.CheckError):
            self.findings({
                self.METRICS_RS: 'fn render(out: &mut String) { write_header(out, "ravel_cache_hits_total", "H", "counter"); }\n',
            })


if __name__ == "__main__":
    unittest.main()
