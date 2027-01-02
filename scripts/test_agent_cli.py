"""Unit tests for bin/agent-cli's parsing helpers (no network, no gh)."""

import contextlib
import importlib.machinery
import importlib.util
import io
import json
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

_PATH = pathlib.Path(__file__).resolve().parent.parent / "bin" / "agent-cli"
_LOADER = importlib.machinery.SourceFileLoader("agent_cli", str(_PATH))
_SPEC = importlib.util.spec_from_loader("agent_cli", _LOADER)
cli = importlib.util.module_from_spec(_SPEC)
_LOADER.exec_module(cli)

BOT = {"login": "claude-fleet[bot]"}
HUMAN = {"login": "pmoust"}


class DecodeConcat(unittest.TestCase):
    def test_paginated_arrays_are_joined_in_order(self):
        self.assertEqual(cli.decode_concat('[1,2]\n[3]\n[]'), [1, 2, 3])

    def test_a_single_object_is_returned_as_is(self):
        self.assertEqual(cli.decode_concat(' {"a": 1} '), {"a": 1})

    def test_empty_output_is_none(self):
        self.assertIsNone(cli.decode_concat("  \n"))


class ReadBodyArg(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir)
        self.file = os.path.join(self.dir, "r.md")
        pathlib.Path(self.file).write_text("Fixed in `abc`.\n")

    def test_at_file_reads_the_file(self):
        self.assertEqual(cli.read_body_arg("@" + self.file), "Fixed in `abc`.\n")

    def test_a_bare_path_to_an_existing_file_is_refused(self):
        for value in (self.file, self.file + "\n", "  " + self.file):
            with self.assertRaises(cli.CliError, msg=value) as ctx:
                cli.read_body_arg(value)
            self.assertEqual(ctx.exception.code, 64)
            self.assertIn("@" + self.file, str(ctx.exception))

    def test_text_is_returned_unchanged(self):
        missing = os.path.join(self.dir, "absent.md")
        for value in ("Fixed.", missing, f"see {self.file}", f"{self.file}\nmore"):
            self.assertEqual(cli.read_body_arg(value), value, msg=value)


class CiCounts(unittest.TestCase):
    def test_each_bucket_and_the_failing_names(self):
        rollup = [
            {"__typename": "CheckRun", "name": "a", "status": "COMPLETED", "conclusion": "SUCCESS"},
            {"__typename": "CheckRun", "name": "b", "status": "IN_PROGRESS", "conclusion": ""},
            {"__typename": "CheckRun", "name": "c", "status": "COMPLETED", "conclusion": "SKIPPED"},
            {"__typename": "CheckRun", "name": "d", "status": "COMPLETED", "conclusion": "FAILURE"},
            {"__typename": "CheckRun", "name": "e", "status": "COMPLETED", "conclusion": "CANCELLED"},
            {"__typename": "StatusContext", "context": "f", "state": "PENDING"},
            {"__typename": "StatusContext", "context": "g", "state": "SUCCESS"},
        ]
        counts, failing = cli.ci_counts(rollup)
        self.assertEqual(counts, {"pass": 2, "pending": 2, "fail": 2, "skip": 1})
        self.assertEqual(failing, ["d:failure", "e:cancelled"])


class Findings(unittest.TestCase):
    def comments(self):
        return [
            {"id": 1, "user": BOT, "commit_id": "H", "path": "a.rs", "line": 3,
             "body": "should_fix: the thing is wrong.\nFailure: ..."},
            {"id": 2, "user": BOT, "commit_id": "OLD", "path": "b.rs", "line": 9, "body": "nit: old"},
            {"id": 3, "user": HUMAN, "commit_id": "H", "in_reply_to_id": 1, "body": "fixed"},
            {"id": 4, "user": BOT, "commit_id": "H", "path": "c.rs", "line": 1, "body": "nit: tiny"},
            {"id": 5, "user": BOT, "commit_id": "H", "in_reply_to_id": 4, "body": "bot follow-up"},
            {"id": 6, "user": HUMAN, "commit_id": "H", "path": "d.rs", "line": 2, "body": "own note"},
        ]

    def test_head_only_bot_findings_with_replied_from_a_non_bot(self):
        rows = cli.classify_findings(self.comments(), "H")
        self.assertEqual([(r["id"], r["severity"], r["replied"]) for r in rows],
                         [(1, "should_fix", True), (4, "nit", False)])
        self.assertEqual(rows[0]["summary"], "the thing is wrong.")

    def test_a_finding_re_anchored_to_head_is_still_open_at_head(self):
        # GitHub moves commit_id to the new head when the commented line did
        # not change, which means the finding was not fixed by the push.
        moved = [{"id": 7, "user": BOT, "commit_id": "H", "original_commit_id": "OLD",
                  "path": "a.rs", "line": 1, "body": "should_fix: from the last round"},
                 {"id": 8, "user": BOT, "commit_id": "OLD", "original_commit_id": "OLD",
                  "path": "a.rs", "line": 2, "body": "should_fix: line changed since"}]
        self.assertEqual([(r["id"], r["commit"]) for r in cli.classify_findings(moved, "H")],
                         [(7, "OLD")])
        self.assertEqual([r["id"] for r in cli.classify_findings(moved, "H", all_commits=True)],
                         [7, 8])

    def test_all_commits_includes_older_findings(self):
        rows = cli.classify_findings(self.comments(), "H", all_commits=True)
        self.assertEqual([r["id"] for r in rows], [1, 2, 4])

    def test_review_body_verdict_and_bullets(self):
        body = ("Request changes: one should_fix.\n\nFindings:\n"
                "- should_fix, docs/x.md:12 — stale claim\n- nit, a.rs:3 - small\n")
        verdict, rows = cli.review_body_findings(body)
        self.assertEqual(verdict, "Request changes")
        self.assertEqual([(r["severity"], r["where"], r["summary"]) for r in rows],
                         [("should_fix", "docs/x.md:12", "stale claim"), ("nit", "a.rs:3", "small")])


class Severity(unittest.TestCase):
    def test_every_bot_and_skill_prefix_is_classified_and_anything_else_is_actionable(self):
        for word in ("blocking", "blocker", "major", "should_fix", "minor", "nit"):
            self.assertEqual(cli.severity(f"{word}: x"), word)
        self.assertEqual(cli.severity("looks fine to me"), "unclassified")
        self.assertEqual(cli.first_sentence("should_fix: should_fix: doubled prefix"), "doubled prefix")


OUTSIDE_BODY = """Request changes: two findings outside the diff.

Not checked:
- the TLA rows

Findings outside the diff:
- crates/ravel-sql/src/executor.rs:120 (major): the retry drops the error
  and the continuation line stays inside the block

- docs/ingest.md: the flush cadence paragraph contradicts the code

Findings outside the diff:
- services/x.rs:9 (blocking): a second block after a 422
Task 1234 on executor, model claude-opus-5.
- not a finding: this bullet follows a closing line
"""


class OutsideDiff(unittest.TestCase):
    def test_bullets_inside_every_block_and_none_outside(self):
        rows = cli.outside_diff_findings(OUTSIDE_BODY)
        self.assertEqual([(r["where"], r["severity"]) for r in rows],
                         [("crates/ravel-sql/src/executor.rs:120", "major"),
                          ("docs/ingest.md", "unclassified"),
                          ("services/x.rs:9", "blocking")])
        verdict, all_rows = cli.review_body_findings(OUTSIDE_BODY)
        self.assertEqual(verdict, "Request changes")
        self.assertEqual(sum(1 for r in all_rows if r["outside_diff"]), 3)

    def test_outside_diff_findings_are_summed_over_every_review_at_head(self):
        first = {"body": "Findings outside the diff:\n- a.rs:1 (major): one\n"}
        latest = {"body": "Approve: fine.\n\nFindings:\n- nit, b.rs:2 - small\n"}
        verdict, rows = cli.head_review_findings([first, latest])
        self.assertEqual(verdict, "Approve")
        self.assertEqual([(r["where"], r["outside_diff"]) for r in rows],
                         [("b.rs:2", False), ("a.rs:1", True)])

    def test_the_count_matches_the_shared_jq_filter(self):
        jq = shutil.which("jq")
        if not jq:
            self.skipTest("jq not installed")
        filt = pathlib.Path(__file__).resolve().parent / "lib" / "fleet-review-outside-diff.jq"
        bot = "claude-fleet[bot]"
        reviews = json.dumps([{"commit_id": "H", "user": {"login": bot}, "body": OUTSIDE_BODY}])
        out = subprocess.run([jq, "--arg", "sha", "H", "--arg", "bot", bot, "-f", str(filt)],
                             input=reviews, capture_output=True, text=True, check=True)
        self.assertEqual(int(out.stdout.strip()), len(cli.outside_diff_findings(OUTSIDE_BODY)))


class Checklist(unittest.TestCase):
    BODY = "- [ ] #1 T1: a\n- [x] #2 T2: b\n  - [ ] #3 T3: c\ntext\n"

    def test_counts(self):
        self.assertEqual(cli.checklist(self.BODY), (1, 2))

    def test_tick_only_matching_unticked_lines_and_keep_the_rest(self):
        body, changed = cli.tick_lines(self.BODY, ["#1 ", "#2 "])
        self.assertEqual(changed, 1)
        self.assertEqual(body, "- [x] #1 T1: a\n- [x] #2 T2: b\n  - [ ] #3 T3: c\ntext\n")

    def test_untick(self):
        body, changed = cli.tick_lines(self.BODY, ["#2 "], untick=True)
        self.assertEqual(changed, 1)
        self.assertIn("- [ ] #2 T2: b", body)


class EpicStatus(unittest.TestCase):
    def test_rows_are_parsed_and_the_header_ignored(self):
        text = ("== Epic #1: x [OPEN]\ntask  start  result  merge PR\n"
                "07502591-10b9-43ab-86f3-28801d32b0c2   yes    no      -\n"
                "226fb03d-7f85-443f-91ae-71bbbecb4f8c   yes    yes     #3538 MERGED\n")
        rows = cli.parse_epic_status(text)
        self.assertEqual([(r["task"][:8], r["result"], r["pr"]) for r in rows],
                         [("07502591", "no", "-"), ("226fb03d", "yes", "#3538 MERGED")])


class SpecLint(unittest.TestCase):
    def test_each_forbidden_character_is_located(self):
        hits = cli.lint_spec_text("ok\nrun `x` and $(y)\nend — here\n")
        self.assertEqual([(h["line"], h["col"], h["kind"], h["blocking"]) for h in hits],
                         [(2, 5, "backtick", True), (2, 7, "backtick", True),
                          (2, 13, "dollar-paren", True), (3, 5, "em-dash", False)])

    def test_a_clean_spec_has_no_hits(self):
        self.assertEqual(cli.lint_spec_text("plain text with $HOME and 'quotes'\n"), [])

    def _spec_lint(self, text):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / "spec.txt"
            p.write_text(text)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli.main(["spec-lint", str(p)])
        return rc, buf.getvalue()

    def test_spec_lint_refuses_what_dispatch_refuses(self):
        # FLIP: spec-lint checking characters only reports this spec clean
        # (rc 0), while dispatch refuses it for the missing head lines.
        rc, out = self._spec_lint("plain spec\ndisk_floor_gb: 10\n")
        self.assertEqual(rc, 1)
        self.assertIn("no gate_tier line", out)

    def test_spec_lint_passes_a_spec_with_both_head_lines(self):
        rc, _ = self._spec_lint("gate_tier: script-only\ndisk_floor_gb: 10\nplain spec\n")
        self.assertEqual(rc, 0)

    def test_spec_lint_reports_the_placeholder(self):
        # FLIP: a spec-lint that only checks the two head lines' own presence
        # and syntax reports this spec clean (rc 0), since gate_tier and
        # disk_floor_gb are both present and valid; only scanning the body for
        # the unfilled headroom placeholder catches the stale template line.
        rc, out = self._spec_lint(
            "gate_tier: script-only\ndisk_floor_gb: 10\n"
            "    scripts/guards/check-disk-headroom.sh .gate-logs <disk_floor_gb>\n")
        self.assertEqual(rc, 1)
        self.assertIn("line 3", out)
        self.assertIn("<disk_floor_gb>", out)

    def test_the_real_template_filled_in_passes(self):
        # FLIP: scanning every line for the placeholder refuses this, since
        # the template names it in prose and in the executor's below-floor
        # report format, which a filled spec keeps.
        skill = pathlib.Path(__file__).resolve().parent.parent / ".claude/skills/fleet-task-spec/SKILL.md"
        text = skill.read_text()
        start = text.index("## Template")
        body = text[text.index("```\n", start) + 4:]
        body = body[:body.index("\n```\n")]
        body = body.replace("gate_tier: <executor|merge|script-only>", "gate_tier: executor")
        body = body.replace("disk_floor_gb: <N>", "disk_floor_gb: 60")
        body = body.replace(".gate-logs <disk_floor_gb>", ".gate-logs 60")
        self.assertIn("<disk_floor_gb>", body, "the template no longer mentions the placeholder; "
                      "this case would no longer test the prose exemption")
        self.assertEqual(cli.spec_head_values(body), ("executor", 60))

    def test_headroom_floor_parsing(self):
        head = "gate_tier: executor\ndisk_floor_gb: 60\n"
        run = "    mkdir -p .gate-logs && scripts/guards/check-disk-headroom.sh .gate-logs {} && df -h\n"
        refused = {
            # FLIP: a leading-digit match accepts 60x and 60.5, which the
            # guard's integer test rejects on every host.
            "60x": "is not an integer", "60.5": "is not an integer",
            # FLIP: a digit-first match skips a quoted floor, which the shell
            # unquotes and runs as 5.
            '"5"': "floor 5 differs",
            "<N>": "is not an integer", "sixty": "is not an integer",
        }
        for arg, why in refused.items():
            with self.assertRaises(cli.CliError, msg=arg) as ctx:
                cli.spec_head_values(head + run.format(arg))
            self.assertIn(why, str(ctx.exception), arg)
        # FLIP: a per-line scan misses a floor moved to the next line.
        with self.assertRaises(cli.CliError) as ctx:
            cli.spec_head_values(head + "    scripts/guards/check-disk-headroom.sh .gate-logs \\\n      5\n")
        self.assertIn("floor 5 differs", str(ctx.exception))
        # FLIP: skipping every placeholder floor as already reported by the
        # one-line scan lets a wrapped one through.
        with self.assertRaises(cli.CliError) as ctx:
            cli.spec_head_values(head + "    scripts/guards/check-disk-headroom.sh .gate-logs \\\n"
                                 "      <disk_floor_gb>\n")
        self.assertIn("'<disk_floor_gb>' is not an integer", str(ctx.exception))
        # FLIP: splitting ${FLOOR} at its braces reports the floor as '$'.
        with self.assertRaises(cli.CliError) as ctx:
            cli.spec_head_values(head + run.format("${FLOOR}"))
        self.assertIn("'${FLOOR}' is not an integer", str(ctx.exception))
        # FLIP: treating the guard's default floor as acceptable passes this.
        with self.assertRaises(cli.CliError) as ctx:
            cli.spec_head_values(head + "    scripts/guards/check-disk-headroom.sh .gate-logs\n")
        self.assertIn("without a floor argument", str(ctx.exception))
        # Prose and comments that name the script are not invocations.
        # FLIP: matching any line holding the script name refuses both.
        ok = head + ("If scripts/guards/check-disk-headroom.sh exits 1, stop.\n"
                     "# scripts/guards/check-disk-headroom.sh .gate-logs 5  (old floor)\n")
        self.assertEqual(cli.spec_head_values(ok), ("executor", 60))
        self.assertEqual(cli.spec_head_values(head + run.format("60")), ("executor", 60))
        self.assertEqual(cli.spec_head_values(head + run.format("060")), ("executor", 60))
        # FLIP: counting only the first word or a word after && as a command
        # position lets these through with the placeholder or a wrong floor.
        for line, why in (
                ("    if ! scripts/guards/check-disk-headroom.sh .gate-logs <disk_floor_gb>; then exit 0; fi",
                 "unfilled <disk_floor_gb>"),
                ("    LC_ALL=C scripts/guards/check-disk-headroom.sh .gate-logs <disk_floor_gb>",
                 "unfilled <disk_floor_gb>"),
                ("    time scripts/guards/check-disk-headroom.sh .gate-logs 5", "floor 5 differs"),
                ("    { scripts/guards/check-disk-headroom.sh .gate-logs 5; }", "floor 5 differs")):
            with self.assertRaises(cli.CliError, msg=line) as ctx:
                cli.spec_head_values(head + line + "\n")
            self.assertIn(why, str(ctx.exception), line)
        # FLIP: parsing unindented prose as a command refuses wrapped prose
        # that starts with the script path; not splitting ) and skipping
        # redirections refuses a subshell or a 2>&1 before the arguments.
        ok = head + ("Before the build, run the guard below. The script\n"
                     "scripts/guards/check-disk-headroom.sh exits 1 when the volume is below the floor.\n"
                     "    (scripts/guards/check-disk-headroom.sh .gate-logs 60)\n"
                     "    scripts/guards/check-disk-headroom.sh 2>&1 .gate-logs 60\n")
        self.assertEqual(cli.spec_head_values(ok), ("executor", 60))


class AdrSections(unittest.TestCase):
    TEXT = ("# ADR-1\n\n## Decision\nbody\n```\n## not a heading\n```\n### Sub\nx\n"
            "## Amendment (2026-01-01): more\ny\n")

    def test_headings_skip_fenced_code_and_mark_amendments(self):
        heads = cli.adr_headings(self.TEXT)
        self.assertEqual([(h["line"], h["level"], h["amendment"]) for h in heads],
                         [(1, 1, False), (3, 2, False), (8, 3, False), (10, 2, True)])

    def test_status_needs_a_colon_and_a_bare_status_word_is_not_a_crash(self):
        self.assertEqual(cli.adr_status("# A\n\n- Status: Accepted\n"), "Accepted")
        self.assertEqual(cli.adr_status("# A\n\nstatus pending owner sign-off\n"), "")


    def test_a_section_runs_to_the_next_heading_of_its_level(self):
        hit, body = cli.section_text(self.TEXT, "decision")
        self.assertEqual(hit["line"], 3)
        self.assertTrue(body.startswith("## Decision"))
        self.assertIn("### Sub", body)
        self.assertNotIn("Amendment", body)


class FleetConfig(unittest.TestCase):
    def test_cp_env_accepts_the_export_form_like_the_orchestrator(self):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / "cp.env"
            p.write_text('export FLEET_PUBLIC_URL="https://cp.example/"\n  export FLEET_ENQUEUE_TOKEN=t\n')
            keep = {k: os.environ.pop(k, None) for k in ("FLEET_CP_URL", "FLEET_PUBLIC_URL",
                                                          "FLEET_ENQUEUE_TOKEN")}
            os.environ["RAVEL_FLEET_CP_ENV"] = str(p)
            try:
                self.assertEqual(cli.cp_config(), ("https://cp.example", "t"))
            finally:
                os.environ.pop("RAVEL_FLEET_CP_ENV", None)
                for k, v in keep.items():
                    if v is not None:
                        os.environ[k] = v

    def test_expired_is_terminal(self):
        self.assertIn("expired", cli.TERMINAL_TASK)


class Usage(unittest.TestCase):
    TABLE = [{"pattern": "\\bgh\\s+pr\\s+(view|checks|status)\\b", "subcommand": "pr N", "answers": ""},
             {"pattern": "(^|[;&|]\\s*)df\\s+-h\\b", "subcommand": "box", "answers": ""}]

    def record(self, ts, cmd):
        return json.dumps({"timestamp": ts, "message": {"content": [
            {"type": "tool_use", "name": "Bash", "input": {"command": cmd}}]}})

    def test_every_shared_pattern_compiles_in_python(self):
        table = json.loads((pathlib.Path(__file__).resolve().parents[1] / ".claude" / "guards"
                            / "agent-cli-nudges.json").read_text())["nudges"]
        for n in table:
            re.compile(n["pattern"])
        self.assertGreaterEqual(len(table), 10)

    def test_counts_agent_cli_and_raw_calls_after_since_per_session(self):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / "s1.jsonl"
            p.write_text("\n".join([
                self.record("2026-10-30T00:00:00Z", "gh pr view 1"),        # before since
                self.record("2026-11-02T00:00:00Z", "gh pr view 2 --json state"),
                self.record("2026-11-02T00:00:01Z", "cd /x && df -h ."),
                self.record("2026-11-02T00:00:02Z", "bin/agent-cli --json pr 2"),
                self.record("2026-11-02T00:00:03Z", "grep -rn 'df -h' docs/"),  # neither
                self.record("2026-11-02T00:00:04Z", "git commit -m 'use agent-cli first'"),  # a mention
                self.record("2026-11-02T00:00:05Z", "git commit -m 'run agent-cli pr first'"),  # quoted
                self.record("2026-11-02T00:00:06Z", "timeout 60 bin/agent-cli pr 3"),
                self.record("2026-11-02T00:00:07Z", "gh pr view 4; df -h ."),  # two raw lookups
                self.record("2026-11-02T00:00:08Z", "cd /x\n  S=1 bin/agent-cli pr 5\nbin/agent-cli box"),
                self.record("2026-11-02T00:00:09Z", "bin/agent-cli pr 6 && gh pr view 6"),  # both sides
                "not json",
            ]))
            (pathlib.Path(d) / "s2.jsonl").write_text(self.record("2026-11-03T00:00:00Z", "ls"))
            t = cli.count_usage(sorted(pathlib.Path(d).glob("*.jsonl")), "2026-11-01", self.TABLE,
                                cli.subcommand_names())
        self.assertIn("usage", cli.subcommand_names())
        self.assertEqual((t["sessions"], t["agent_cli"], t["raw"]), (2, 5, 5))
        self.assertEqual(t["raw_by_subcommand"], {"pr": 3, "box": 2})
        self.assertEqual(t["agent_cli_by_subcommand"], {"pr": 4, "box": 1})

    def test_transcript_dirs_include_worktree_sessions(self):
        dirs = cli.transcript_dirs()
        if not dirs:
            self.skipTest("no Claude Code transcripts for this repository on this machine")
        root = dirs[0].name.split("-wt-")[0]
        self.assertTrue(all(d.name.startswith(root) for d in dirs))


class CiBudgets(unittest.TestCase):
    def _fixture(self, d, exit_code, body='echo "args: $*"'):
        # A stub check-ci-job-budgets.sh standing in for the real guard
        # (issue #4037): echoes the argv it was called with, so the
        # assertions below can pin exactly what cmd_ci_budgets forwarded.
        root = pathlib.Path(d)
        guard_dir = root / "scripts" / "guards"
        guard_dir.mkdir(parents=True)
        guard = guard_dir / "check-ci-job-budgets.sh"
        guard.write_text(f"#!/usr/bin/env bash\n{body}\nexit {exit_code}\n")
        guard.chmod(0o755)
        env = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
                "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        subprocess.run(["git", "add", "-A"], cwd=root, check=True)
        subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=root, check=True,
                        env={**os.environ, **env})
        return root

    def _run_ci_budgets(self, root, argv):
        cwd_before = os.getcwd()
        os.chdir(root)
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf):
                rc = cli.main(argv)
        finally:
            os.chdir(cwd_before)
        return rc, buf.getvalue()

    def test_passes_through_exit_code_and_forwards_repo_runs_flags(self):
        with tempfile.TemporaryDirectory() as d:
            root = self._fixture(d, 1)
            rc, out = self._run_ci_budgets(
                root, ["--json", "ci-budgets", "--repo", "acme/widgets", "--runs", "10"])
        # FLIP: if cmd_ci_budgets dropped the --repo/--runs forwarding, or
        # swallowed the guard's exit code behind a fixed return of its own,
        # this would either miss the flags in detail below or report rc=0.
        self.assertEqual(rc, 1)
        detail = json.loads(out)["detail"]
        self.assertIn("--repo", detail)
        self.assertIn("acme/widgets", detail)
        self.assertIn("--runs", detail)
        self.assertIn("10", detail)

    def test_omits_repo_and_runs_flags_when_neither_is_given(self):
        with tempfile.TemporaryDirectory() as d:
            root = self._fixture(d, 0)
            rc, out = self._run_ci_budgets(root, ["--json", "ci-budgets"])
        # FLIP: a cmd_ci_budgets that always passed a default --repo/--runs
        # through to the script would fail this, pinning that the flags are
        # genuinely optional.
        self.assertEqual(rc, 0)
        detail = json.loads(out)["detail"]
        self.assertNotIn("--repo", detail)
        self.assertNotIn("--runs", detail)

    def test_reports_the_finding_lines_not_the_last_job_row(self):
        body = ("printf 'doc-scripts\\tp90=8m\\tcap=10\\n'\n"
                # The real guard's spelling (check-ci-job-budgets.sh, the cap
                # rule's echo), prefix included.
                "printf 'check-ci-job-budgets.sh: FINDING cap job=sql p90=40m cap=45m ratio=0.89 (threshold 0.7)\\n'\n"
                "printf 'lint\\tp90=3m\\tcap=20\\n'")
        with tempfile.TemporaryDirectory() as d:
            root = self._fixture(d, 1, body)
            rc, out = self._run_ci_budgets(root, ["--json", "ci-budgets"])
        # FLIP: reporting the guard's last output line, as the command first
        # did, would surface the clean lint row here and drop the finding.
        self.assertEqual(rc, 1)
        data = json.loads(out)
        self.assertIn("FINDING cap job=sql", data["detail"])
        self.assertNotIn("lint", data["detail"])
        self.assertEqual(len(data["findings"]), 1)


class WtRemove(unittest.TestCase):
    # Issue #4895: from a sibling worktree, wt rm NAME resolved NAME against
    # the working directory and named a path that was no worktree. Every call
    # here runs from store-wt-other, which holds a plain directory named short.
    def setUp(self):
        self._build()

    def _git(self, *args):
        env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}
        p = subprocess.run(["git", "-C", str(self.store), *args], env=env,
                           capture_output=True, text=True, check=True)
        return p.stdout

    def _build(self):
        tmp = tempfile.TemporaryDirectory(dir=os.path.realpath(tempfile.gettempdir()))
        self.addCleanup(tmp.cleanup)
        self.base = pathlib.Path(tmp.name)
        self.store = self.base / "store"
        self.store.mkdir()
        self._git("init", "-q")
        (self.store / "README").write_text("store\n")
        self._git("add", "README")
        self._git("commit", "-q", "-m", "init")
        self._add("store-wt-short")
        self._add("store-wt-veryshort")
        self._add("store-wt-branchy", "-b", "feature-x")
        self._add("store-wt-other")
        self.other = self.base / "store-wt-other"
        (self.other / "short").mkdir()
        self.all = {self._p(n) for n in ("store", "store-wt-short", "store-wt-veryshort",
                                         "store-wt-branchy", "store-wt-other")}

    def _add(self, name, *flags):
        self._git("worktree", "add", "-q", *(flags or ("--detach",)), str(self.base / name))

    def _p(self, name):
        return str(self.base / name)

    def _listed(self):
        return {line[len("worktree "):] for line in self._git("worktree", "list", "--porcelain").splitlines()
                if line.startswith("worktree ")}

    def _wt(self, *argv):
        cwd_before = os.getcwd()
        out, err = io.StringIO(), io.StringIO()
        os.chdir(self.other)
        try:
            with mock.patch.object(cli, "ROOT", self.store), \
                    contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = cli.main(list(argv))
        finally:
            os.chdir(cwd_before)
        return rc, out.getvalue(), err.getvalue()

    def test_a_short_name_from_a_sibling_worktree_removes_that_worktree(self):
        rc, out, err = self._wt("wt", "rm", "short")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self._listed(), self.all - {self._p("store-wt-short")})
        self.assertFalse((self.base / "store-wt-short").exists())
        self.assertTrue((self.other / "short").is_dir())

    def test_a_directory_name_and_a_branch_name_resolve(self):
        rc, _, err = self._wt("wt", "rm", "store-wt-veryshort")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self._listed(), self.all - {self._p("store-wt-veryshort")})
        rc, _, err = self._wt("wt", "rm", "feature-x")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self._listed(),
                         self.all - {self._p("store-wt-veryshort"), self._p("store-wt-branchy")})

    def test_a_path_still_resolves(self):
        for form in ("absolute", "relative"):
            with self.subTest(form=form):
                self._build()
                arg = self._p("store-wt-short") if form == "absolute" else "../store-wt-short"
                rc, out, err = self._wt("--json", "wt", "rm", arg)
                self.assertEqual(rc, 0, out + err)
                self.assertEqual(json.loads(out), {"removed": self._p("store-wt-short")})
                self.assertEqual(self._listed(), self.all - {self._p("store-wt-short")})
                self.assertFalse((self.base / "store-wt-short").exists())

    def test_an_unknown_name_is_refused_naming_what_it_tried(self):
        rc, out, _ = self._wt("--json", "wt", "rm", "nosuch")
        self.assertEqual(rc, 64)
        data = json.loads(out)
        self.assertEqual(data["code"], 64)
        self.assertIn(str(self.other / "nosuch"), data["error"])
        self.assertIn(self._p("store-wt-nosuch"), data["error"])
        self.assertIn("wt ls", data["error"])
        self.assertEqual(self._listed(), self.all)

    def test_two_matches_are_refused(self):
        self._add("store-wt-zz", "-b", "short")
        rc, _, err = self._wt("wt", "rm", "short")
        self.assertEqual(rc, 64, err)
        self.assertIn(self._p("store-wt-short"), err)
        self.assertIn(self._p("store-wt-zz"), err)
        self.assertEqual(self._listed(), self.all | {self._p("store-wt-zz")})
        self.assertTrue((self.base / "store-wt-short").is_dir())
        self.assertTrue((self.base / "store-wt-zz").is_dir())

    def test_the_primary_is_refused_by_any_name(self):
        for arg in ("store", str(self.store)):
            with self.subTest(arg=arg):
                rc, _, err = self._wt("wt", "rm", arg)
                self.assertEqual(rc, 1, err)
                self.assertIn("refusing to remove the primary checkout", err)
                self.assertEqual(self._listed(), self.all)

    def test_a_failed_remove_names_the_path_and_force_overrides_it(self):
        (self.base / "store-wt-short" / "untracked").write_text("x\n")
        rc, _, err = self._wt("wt", "rm", "short")
        self.assertEqual(rc, 2, err)
        self.assertIn(f"git worktree remove {self._p('store-wt-short')} failed rc=128: ", err)
        self.assertIn("--force", err)
        self.assertEqual(self._listed(), self.all)
        rc, _, err = self._wt("wt", "rm", "short", "--force")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self._listed(), self.all - {self._p("store-wt-short")})


TASK_ID = "0123abcd-4567-89ab-cdef-0123456789ab"
SPEC_HEAD = "gate_tier: script-only (no cargo build)\ndisk_floor_gb: 10\n"


def capture_main(argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = cli.main(argv)
    return rc, out.getvalue(), err.getvalue()


class Dispatch(unittest.TestCase):
    """cmd_dispatch with every remote step stubbed: the MCP call and fresh_main
    in-process, the intent script through run, and gh as a stub on PATH that
    serves the epic body from a file, so the real epic-orchestrator.sh writes
    the ledger line and nothing reaches GitHub or the fleet."""

    GH_STUB = """#!/usr/bin/env bash
printf '%s\\n' "$*" >> "${STUB_DIR}/gh.log"
case "$1 $2" in
  "issue view") cat "${STUB_DIR}/body.txt" ;;
  "issue edit")
    while [[ $# -gt 0 ]]; do
      [[ "$1" == "--body-file" ]] && cp "$2" "${STUB_DIR}/body.txt"
      shift
    done ;;
  *) echo "gh stub: unexpected call $*" >&2; exit 1 ;;
esac
"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = pathlib.Path(self.tmp.name)
        (self.dir / "bin").mkdir()
        gh = self.dir / "bin" / "gh"
        gh.write_text(self.GH_STUB)
        gh.chmod(0o755)
        (self.dir / "body.txt").write_text("Epic body\n")
        self.calls, self.mcp_calls = [], []
        real_run = cli.run

        def fake_run(cmd, cwd=None, env=None, stdin=None, check=False):
            self.calls.append(list(cmd))
            if cmd[0] == "scripts/epic-orchestrator.sh":
                return real_run(cmd, cwd=cwd, env=env, stdin=stdin, check=check)
            if cmd[:3] == ["gh", "issue", "view"]:
                return self.epic_answer
            if cmd[:2] == ["scripts/fleet-dispatch-intent.sh", "intent"]:
                return 0, "nonce-1\n", ""
            return 0, "", ""

        self.epic("2026-09-01T00:00:00Z", "Epic body\n")

        def fake_mcp(tool, arguments, timeout=300):
            self.mcp_calls.append((tool, arguments))
            return f"Dispatched task {TASK_ID}"

        saved = {"run": cli.run, "mcp_call": cli.mcp_call, "fresh_main": cli.fresh_main}
        cli.run, cli.mcp_call, cli.fresh_main = fake_run, fake_mcp, lambda: "a" * 40
        env = {"PATH": f"{self.dir / 'bin'}{os.pathsep}{os.environ['PATH']}",
               "STUB_DIR": str(self.dir), "RAVEL_EPIC_STATE_DIR": str(self.dir / "state")}
        saved_env = {k: os.environ.get(k) for k in list(env) + ["RAVEL_EPIC_NO_REMOTE"]}
        os.environ.update(env)
        os.environ.pop("RAVEL_EPIC_NO_REMOTE", None)

        def restore():
            for k, v in saved.items():
                setattr(cli, k, v)
            for k, v in saved_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            self.tmp.cleanup()

        self.addCleanup(restore)

    def dispatch(self, spec):
        path = self.dir / "spec.txt"
        path.write_text(spec)
        return capture_main(["dispatch", "--epic", "4034", "--ticket", "4043", "--spec", str(path)])

    def epic(self, created, body):
        self.epic_answer = (0, json.dumps({"createdAt": created, "body": body}), "")

    def test_dispatch_refuses_a_new_epic_without_a_measured_bottleneck(self):
        new = "2027-01-03T00:00:00Z"
        reduced = "Reduced by: decoding them in parallel\n"
        for body, missing in (("Epic body\n", ("Measured bottleneck", "Reduced by")),
                              ("Measured bottleneck: the catalog looks slow\n" + reduced,
                               ("Measured bottleneck",)),
                              ("Measured bottleneck: none\n", ("Measured bottleneck", "Reduced by")),
                              ("Measured bottleneck: none measured yet\n" + reduced,
                               ("Measured bottleneck",)),
                              ("Measured bottleneck: decode, see #4821 of 2026-12-30, v0.41.0\n" + reduced,
                               ("Measured bottleneck",)),
                              ("Measured bottleneck: catalog decode, 99.7 % of 47.7 s (#4821)\n",
                               ("Reduced by",)),
                              ("Measured bottleneck: decode, 99.7 %\nReduced by:\n", ("Reduced by",))):
            self.epic(new, body)
            rc, _, err = self.dispatch("Do the thing.\n" + SPEC_HEAD)
            # FLIP: a check for the first line's presence alone dispatches
            # every case but the first.
            self.assertEqual(rc, 2, body)
            named = err.split("An epic with no")[0]
            self.assertEqual(tuple(k for k in ("Measured bottleneck", "Reduced by") if k + ":" in named),
                             missing, body)
        self.assertEqual(self.mcp_calls, [])
        self.assertEqual({c[0] for c in self.calls}, {"gh"}, "refused before any other step")

    def test_dispatch_accepts_a_measured_an_exempt_and_an_older_epic(self):
        for created, body in (
                ("2027-01-03T00:00:00Z", "**Measured bottleneck:** decode, 99.7 % of 47.7 s (#4821)\n"
                                         "- **Reduced by:** decoding them in parallel\n"),
                ("2027-01-03T00:00:00Z", "**Measured bottleneck**: 1,842 GETs a query (#4821)\n"
                                         "**Reduced by**: one range read per part\n"),
                *(("2027-01-03T00:00:00Z", f"Measured bottleneck: decode, {figure}\nReduced by: less of it\n")
                  for figure in ("14.4M samples a part", "40 series", "3 round trips", "0.54x", "12 µs", "$31 a month",
                                 "40-50 %", "12-15 s")),
                ("2027-01-03T00:00:00Z", "Measured bottleneck: none, a documentation epic\n"),
                ("2027-01-02T23:59:59Z", "Epic body\n")):
            self.epic(created, body)
            self.mcp_calls.clear()
            rc, out, err = self.dispatch("Do the thing.\n" + SPEC_HEAD)
            # FLIP: a check without the date, the exemption or the bold form
            # refuses one of these.
            self.assertEqual(rc, 0, out + err)
            self.assertEqual(len(self.mcp_calls), 1)

    def test_dispatch_refuses_when_the_epic_cannot_be_read(self):
        for answer in ((1, "", "HTTP 502"), (0, "", "")):
            self.epic_answer = answer
            rc, _, err = self.dispatch("Do the thing.\n" + SPEC_HEAD)
            self.assertEqual(rc, 69, err)
        self.assertEqual(self.mcp_calls, [])

    def test_dispatch_refuses_spec_without_gate_tier(self):
        rc, _, err = self.dispatch("Do the thing.\ndisk_floor_gb: 10\n")
        # FLIP: a cmd_dispatch that lints and dispatches without reading the
        # head (the check removed, or run after the intent step) exits 0 here,
        # or 2 only after the intent script and the MCP stub were called.
        self.assertEqual(rc, 2)
        self.assertIn("no gate_tier line", err)
        self.assertNotIn("disk_floor_gb", err.split("(each")[0])
        self.assertEqual((self.calls, self.mcp_calls), ([], []))

    def test_dispatch_refuses_spec_without_disk_floor(self):
        rc, _, err = self.dispatch("Do the thing.\ngate_tier: executor\n")
        # FLIP: a check that requires gate_tier alone dispatches this spec.
        self.assertEqual(rc, 2)
        self.assertIn("no disk_floor_gb line", err)
        self.assertEqual((self.calls, self.mcp_calls), ([], []))

    def test_dispatch_refuses_a_value_outside_the_forms(self):
        for head, what in (("gate_tier: fast\ndisk_floor_gb: 10\n", "gate_tier fast"),
                           ("gate_tier: merge\ndisk_floor_gb: 0\n", "disk_floor_gb 0"),
                           ("gate_tier: merge\ndisk_floor_gb: 40GB\n", "disk_floor_gb 40GB"),
                           ("gate_tier: merge\ngate_tier: executor\ndisk_floor_gb: 4\n",
                            "gate_tier given twice")):
            rc, _, err = self.dispatch("Do the thing.\n" + head)
            # FLIP: a check for the key's presence alone accepts each of these.
            self.assertEqual(rc, 2, head)
            self.assertIn(what, err, head)
        self.assertEqual((self.calls, self.mcp_calls), ([], []))

    def test_dispatch_passes_both_floors_to_the_fleet(self):
        for head, want in (("gate_tier: script-only\ndisk_floor_gb: 10\n", (10, 0)),
                           ("gate_tier: executor\ndisk_floor_gb: 110\n", (110, 12)),
                           ("gate_tier: merge\ndisk_floor_gb: 200\n", (200, 12)),
                           ("gate_tier: executor\ndisk_floor_gb: 110\nmem_floor_gb: 20\n", (110, 20)),
                           ("gate_tier: executor\ndisk_floor_gb: 40\nmem_floor_gb: 0\n", (40, 0))):
            self.mcp_calls.clear()
            rc, out, err = self.dispatch("Do the thing.\n" + head)
            self.assertEqual(rc, 0, out + err)
            arguments = self.mcp_calls[0][1]
            # FLIP: arguments without the two keys raise here, and a memory
            # floor that is the same for every tier fails the first case.
            self.assertEqual((arguments["min_disk_gb"], arguments["min_mem_gb"]), want, head)

    def test_dispatch_refuses_a_malformed_memory_floor(self):
        for line in ("mem_floor_gb: 12GB\n", "mem_floor_gb:\n", "mem_floor_gb: 12\nmem_floor_gb: 20\n"):
            rc, _, err = self.dispatch("Do the thing.\n" + SPEC_HEAD + line)
            # FLIP: a reader that falls back to the default on a bad value
            # dispatches each of these.
            self.assertEqual(rc, 2, line)
            self.assertIn("mem_floor_gb", err, line)
        self.assertEqual((self.calls, self.mcp_calls), ([], []))

    def test_dispatch_records_tier_and_floor_in_the_ledger_line(self):
        rc, out, err = self.dispatch("Do the thing.\n" + SPEC_HEAD)
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(len(self.mcp_calls), 1)
        body = (self.dir / "body.txt").read_text()
        # FLIP: the record call without the tier and floor in its status value
        # writes "- #4043 task=<uuid> dispatched" and nothing after it.
        self.assertIn(f"- #4043 task={TASK_ID} dispatched tier=script-only floor=10 mem_floor=0\n", body)
        state = json.loads((self.dir / "state" / "4034.json").read_text())
        self.assertEqual([state["tasks"][TASK_ID][k] for k in ("tier", "floor", "mem_floor")],
                         ["script-only", "10", "0"])

    def test_dispatch_refuses_spec_with_unfilled_floor_placeholder(self):
        spec = ("Do the thing.\n" + SPEC_HEAD
                + "    mkdir -p .gate-logs && git check-ignore -q .gate-logs "
                  "&& scripts/guards/check-disk-headroom.sh .gate-logs <disk_floor_gb>\n")
        rc, _, err = self.dispatch(spec)
        # FLIP: a check that only reads the two head lines' own presence and
        # syntax dispatches this spec unchanged, since gate_tier and
        # disk_floor_gb are both present and valid; on the executor the
        # placeholder is shell redirection and the first command is a parse
        # error, which reads as below-floor instead of as this template bug.
        self.assertEqual(rc, 2)
        self.assertIn("<disk_floor_gb>", err)
        self.assertIn("placeholder", err)
        self.assertEqual((self.calls, self.mcp_calls), ([], []))

    def test_dispatch_refuses_headroom_floor_that_differs_from_declared(self):
        spec = ("Do the thing.\n" + SPEC_HEAD
                + "    mkdir -p .gate-logs && git check-ignore -q .gate-logs "
                  "&& scripts/guards/check-disk-headroom.sh .gate-logs 5\n")
        rc, _, err = self.dispatch(spec)
        # FLIP: a check that validates the headroom argument only as "a
        # positive integer" (the same rule disk_floor_gb's own line gets)
        # accepts this, since 5 passes that rule on its own; only comparing
        # it against the spec's declared disk_floor_gb (10) catches the
        # mismatch an author who edited one line and not the other leaves.
        self.assertEqual(rc, 2)
        self.assertIn("floor 5", err)
        self.assertIn("declared disk_floor_gb 10", err)
        self.assertEqual((self.calls, self.mcp_calls), ([], []))

    def test_dispatch_passes_headroom_floor_that_matches_declared(self):
        spec = ("Do the thing.\n" + SPEC_HEAD
                + "    mkdir -p .gate-logs && git check-ignore -q .gate-logs "
                  "&& scripts/guards/check-disk-headroom.sh .gate-logs 10\n")
        rc, out, err = self.dispatch(spec)
        # FLIP: a check that refuses any check-disk-headroom.sh invocation
        # outright, rather than only one whose floor argument differs from
        # the declared disk_floor_gb, would also refuse this filled-in,
        # matching spec.
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(len(self.mcp_calls), 1)


class DispatchRefResolution(unittest.TestCase):
    """cmd_dispatch --ref must resolve the commit from its own fetch
    destination, never from FETCH_HEAD (issue #4079): FETCH_HEAD is shared
    by every git command in the checkout, so a fetch that lands between the
    dispatch's own fetch and a `rev-parse FETCH_HEAD` resolves to whatever
    that other fetch named. Builds a real temporary origin with two
    branches and a real clone, and runs cmd_dispatch's git calls for real
    against that clone (cwd pinned there, regardless of the cwd the call
    receives) while stubbing the intent script, the orchestrator, and the
    MCP call so nothing is actually dispatched."""

    REF = "feature-a"
    OTHER_REF = "feature-b"

    GIT_ENV = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}

    def _run_git(self, cwd, *args, check=True):
        return subprocess.run(["git", *args], cwd=cwd, check=check,
                               capture_output=True, text=True,
                               env={**os.environ, **self.GIT_ENV})

    def _commit(self, cwd, name, content):
        (pathlib.Path(cwd) / name).write_text(content)
        self._run_git(cwd, "add", "-A")
        self._run_git(cwd, "commit", "-q", "-m", f"{name}={content}")
        return self._run_git(cwd, "rev-parse", "HEAD").stdout.strip()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = pathlib.Path(self.tmp.name)
        self.origin = str(root / "origin")
        self.clone_dir = str(root / "clone")
        self.pusher_dir = str(root / "pusher")

        os.makedirs(self.origin)
        self._run_git(self.origin, "init", "-q", "-b", "main")
        self.commit_main = self._commit(self.origin, "root.txt", "root")
        self._run_git(self.origin, "checkout", "-qb", self.REF)
        self.commit_a = self._commit(self.origin, "a.txt", "A1")
        self._run_git(self.origin, "checkout", "-qb", self.OTHER_REF, self.commit_main)
        self.commit_b = self._commit(self.origin, "b.txt", "B1")
        self._run_git(self.origin, "checkout", "-q", "main")

        self._run_git(str(root), "clone", "-q", self.origin, self.clone_dir)
        self._run_git(str(root), "clone", "-q", self.origin, self.pusher_dir)

        self.calls = []
        self.intent_calls = []
        self.mcp_calls = []
        self.dest_refs = []
        self.real_run = cli.run
        self.fetched_the_ref = False
        # Set per test: (cmd, real_run) -> (rc, out, err). Matched on *any*
        # "git fetch" naming self.REF, not on the new implementation's exact
        # refspec shape, so the hook also fires (and the race/failure it
        # injects actually lands) against the unfixed `git fetch -q origin
        # <ref>` plus `rev-parse FETCH_HEAD` form.
        self.on_ref_fetch = None

        def fake_run(cmd, cwd=None, env=None, stdin=None, check=False):
            self.calls.append(list(cmd))
            if cmd and cmd[0] == "git":
                if (self.on_ref_fetch is not None and cmd[:2] == ["git", "fetch"]
                        and any(self.REF in part for part in cmd[2:]) and not self.fetched_the_ref):
                    self.fetched_the_ref = True
                    dest_ref = None
                    for part in cmd[2:]:
                        if self.REF in part and ":" in part:
                            dest_ref = part.split(":", 1)[1]
                    self.dest_refs.append(dest_ref)
                    rc, out, err = self.on_ref_fetch(cmd, self.real_run)
                    if check and rc != 0:
                        raise cli.CliError(f"{' '.join(cmd[:3])} failed rc={rc}: "
                                           f"{(err or out).strip()}")
                    return rc, out, err
                return self.real_run(cmd, cwd=self.clone_dir, env=env, stdin=stdin, check=check)
            if cmd[:3] == ["gh", "issue", "view"]:
                return 0, json.dumps({"createdAt": "2026-09-01T00:00:00Z", "body": ""}), ""
            if cmd[0] == "scripts/epic-orchestrator.sh":
                return 0, "", ""
            if cmd[:2] == ["scripts/fleet-dispatch-intent.sh", "intent"]:
                self.intent_calls.append(list(cmd))
                return 0, "nonce-1\n", ""
            if cmd[:2] == ["scripts/fleet-dispatch-intent.sh", "record"]:
                return 0, "", ""
            return 0, "", ""

        def fake_mcp(tool, arguments, timeout=300):
            self.mcp_calls.append((tool, arguments))
            return f"Dispatched task {TASK_ID}"

        saved = {"run": cli.run, "mcp_call": cli.mcp_call, "fresh_main": cli.fresh_main}
        cli.run, cli.mcp_call, cli.fresh_main = fake_run, fake_mcp, lambda: "a" * 40

        def restore():
            for k, v in saved.items():
                setattr(cli, k, v)

        self.addCleanup(restore)

    def dispatch(self):
        self.fetched_the_ref = False
        path = pathlib.Path(self.tmp.name) / "spec.txt"
        path.write_text("Do the thing.\n" + SPEC_HEAD)
        return capture_main(["dispatch", "--epic", "4034", "--ticket", "4043",
                             "--spec", str(path), "--ref", self.REF])

    def dispatch_ref(self, ref, *extra):
        path = pathlib.Path(self.tmp.name) / "spec.txt"
        path.write_text("Do the thing.\n" + SPEC_HEAD)
        return capture_main(["dispatch", *extra, "--epic", "4034", "--ticket", "4043",
                             "--spec", str(path), "--ref", ref])

    def _ref_exists(self, ref):
        return subprocess.run(["git", "show-ref", "--verify", "--quiet", ref],
                              cwd=self.clone_dir).returncode == 0

    def test_bare_commit_id_notice_keeps_json_output_parseable(self):
        # A --ref that is a commit id names no remote ref, so the tip check
        # is skipped with a notice. Under --json stdout must stay one object.
        rc, out, err = self.dispatch_ref(self.commit_a, "--json")
        self.assertEqual(rc, 0, out + err)
        # FLIP: the notice printed to stdout puts a text line before the JSON
        # object, and json.loads raises.
        json.loads(out)
        self.assertIn("names no remote ref", err)
        self.assertEqual(self.mcp_calls[0][1]["ref"], self.commit_a)

    def test_same_named_tag_and_branch_compares_the_ref_fetch_resolved(self):
        # git fetch resolves a short name to refs/tags/<n> before
        # refs/heads/<n>; the tip check must read the same ref.
        self._run_git(self.origin, "tag", self.REF, self.commit_main)
        rc, out, err = self.dispatch_ref(self.REF)
        # FLIP: a tip check that prefers refs/heads/<n> compares the tag's
        # commit (what the fetch wrote) with the branch tip and refuses with 2.
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(self.mcp_calls[0][1]["ref"], self.commit_main)

    def test_resolves_from_its_own_destination_not_fetch_head(self):
        # Simulate a second session fetching feature-b in this same checkout
        # between our fetch and the moment the resolved commit is read: a
        # `rev-parse FETCH_HEAD` done at that point would read feature-b's
        # commit, not feature-a's.
        def race(cmd, real_run):
            rc, out, err = real_run(cmd, cwd=self.clone_dir, check=False)
            real_run(["git", "fetch", "-q", "origin", self.OTHER_REF],
                     cwd=self.clone_dir, check=True)
            return rc, out, err

        self.on_ref_fetch = race
        rc, out, err = self.dispatch()
        # FLIP: a resolve_dispatch_ref that reads `git rev-parse FETCH_HEAD`
        # after the fetch, instead of the destination ref this fetch just
        # wrote, resolves to commit_b here and fails this assertion.
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(len(self.mcp_calls), 1)
        self.assertEqual(self.mcp_calls[0][1]["ref"], self.commit_a)
        self.assertNotEqual(self.mcp_calls[0][1]["ref"], self.commit_b)

    def test_refuses_when_origin_tip_moved_past_the_resolved_commit(self):
        # A concurrent push lands on feature-a after our fetch resolved it,
        # before the tip check reads origin's current state.
        def advance(cmd, real_run):
            rc, out, err = real_run(cmd, cwd=self.clone_dir, check=False)
            self._run_git(self.pusher_dir, "checkout", "-qB", self.REF, f"origin/{self.REF}")
            new_sha = self._commit(self.pusher_dir, "a2.txt", "A2")
            self._run_git(self.pusher_dir, "push", "-q", "origin", self.REF)
            self.new_tip = new_sha
            return rc, out, err

        self.on_ref_fetch = advance
        rc, out, err = self.dispatch()
        # FLIP: a check that compares the resolved commit against anything
        # other than a freshly read remote tip (a cached value, the clone's
        # stale remote-tracking ref) never sees the race and dispatches the
        # now-stale commit_a.
        self.assertEqual(rc, 2, out + err)
        self.assertIn(self.commit_a, err)
        self.assertIn(self.new_tip, err)
        self.assertEqual((self.intent_calls, self.mcp_calls), ([], []))

    def test_destination_ref_is_unique_per_call_and_gone_after_each_run(self):
        def plain(cmd, real_run):
            return real_run(cmd, cwd=self.clone_dir, check=False)

        self.on_ref_fetch = plain
        rc, out, err = self.dispatch()
        self.assertEqual(rc, 0, out + err)
        first_dest = self.dest_refs[-1]
        # FLIP: a fix that fetches into one fixed shared destination (e.g.
        # "refs/agent-cli/dispatch") races two concurrent runs against each
        # other exactly as FETCH_HEAD did; a name containing this process's
        # own pid, and a second call drawing a different name, catch it.
        self.assertIsNotNone(first_dest, "fetch used no destination ref (reads FETCH_HEAD?)")
        self.assertIn(str(os.getpid()), first_dest)
        self.assertFalse(self._ref_exists(first_dest), "destination ref left behind after success")

        def advance(cmd, real_run):
            rc, out, err = real_run(cmd, cwd=self.clone_dir, check=False)
            self._run_git(self.pusher_dir, "checkout", "-qB", self.REF, f"origin/{self.REF}")
            self._commit(self.pusher_dir, "a3.txt", "A3")
            self._run_git(self.pusher_dir, "push", "-q", "origin", self.REF)
            return rc, out, err

        self.on_ref_fetch = advance
        rc, out, err = self.dispatch()
        self.assertEqual(rc, 2, out + err)
        second_dest = self.dest_refs[-1]
        self.assertIsNotNone(second_dest, "fetch used no destination ref (reads FETCH_HEAD?)")
        self.assertNotEqual(first_dest, second_dest)
        self.assertFalse(self._ref_exists(second_dest), "destination ref left behind after refusal")

    def test_does_not_fall_back_to_fetch_head_when_the_destination_fetch_fails(self):
        # Pre-seed FETCH_HEAD with feature-b's commit, then make the fetch
        # into our own destination fail outright (no ref ever created).
        def fail(cmd, real_run):
            real_run(["git", "fetch", "-q", "origin", self.OTHER_REF],
                     cwd=self.clone_dir, check=True)
            return 1, "", "simulated fetch failure"

        self.on_ref_fetch = fail
        rc, out, err = self.dispatch()
        # FLIP: a resolve_dispatch_ref that catches the fetch failure and
        # falls back to `git rev-parse FETCH_HEAD` resolves to commit_b
        # (pre-seeded above) and dispatches it with rc=0.
        self.assertEqual(rc, 2, out + err)
        self.assertEqual((self.intent_calls, self.mcp_calls), ([], []))


class Task(unittest.TestCase):
    """cmd_task against a stubbed cp_task: no control plane is reached."""

    def task(self, status, report, spec=None):
        t = {"status": status, "result": report, "result_ref": "", "results": {}}
        if spec is not None:
            t["spec"] = spec
        saved = cli.cp_task
        cli.cp_task = lambda task: t
        try:
            rc, out, _ = capture_main(["--json", "task", TASK_ID, "--full"])
            _, text, _ = capture_main(["task", TASK_ID])
        finally:
            cli.cp_task = saved
        return rc, json.loads(out), text

    def test_task_classifies_below_floor_report(self):
        report = ("Stopped at the headroom check.\n"
                  "EXECUTOR BELOW FLOOR: 12 GB of 40\nLinux x 7.0 x86_64\n16\n")
        for status in ("done", "failed"):
            rc, data, text = self.task(status, report)
            # FLIP: classifying by the control-plane status alone reports done
            # (and exit 0) or failed here.
            self.assertEqual(data["class"], "below-floor", status)
            self.assertIn("class=below-floor", text.splitlines()[0])
            self.assertEqual(rc, 1)
            self.assertFalse(data["claims_audit_missing"])
        rc, data, _ = self.task("done", "Quoted: the fixed EXECUTOR BELOW FLOOR: report.\n"
                                        "CLAIMS AUDIT: none\n")
        # FLIP: a substring match anywhere in the report, not at a line start,
        # calls this done task below-floor.
        self.assertEqual((data["class"], rc), ("done", 0))

    def test_task_flags_missing_claims_audit(self):
        report = "Implemented it. I ran the claims audit in my head.\nEXIT=0\n"
        rc, data, text = self.task("done", report)
        # FLIP: never flagging, or a case-insensitive substring search that
        # finds "claims audit" mid-line, leaves this false.
        self.assertTrue(data["claims_audit_missing"])
        self.assertIn("claims-audit-missing", text.splitlines()[0])
        self.assertEqual((data["class"], rc), ("done", 0))
        _, data, _ = self.task("done", report, spec="Steps.\nCLAIMS AUDIT, before the commit...\n")
        self.assertTrue(data["claims_audit_missing"])
        _, data, text = self.task("done", report, spec="Steps with no audit asked for.\n")
        # FLIP: ignoring a spec that is present flags this task, whose spec
        # never asked for an audit.
        self.assertFalse(data["claims_audit_missing"])
        self.assertNotIn("claims-audit-missing", text)
        _, data, _ = self.task("failed", report)
        self.assertFalse(data["claims_audit_missing"])

    def test_task_does_not_flag_a_report_with_claims_audit(self):
        for section in ("CLAIMS AUDIT: none written.", "## Claims audit", "claims audit:",
                        "### CLAIMS AUDIT"):
            _, data, text = self.task("done", f"Implemented it.\n{section}\n- a claim: a test\n")
            # FLIP: a match on the exact upper-case spelling, or one that
            # rejects a markdown heading, flags these.
            self.assertFalse(data["claims_audit_missing"], section)
            self.assertNotIn("claims-audit-missing", text)
            self.assertEqual(data["class"], "done")


class PrReview(unittest.TestCase):
    """cmd_pr_review against a stubbed run: no gh call is made."""

    def post(self, argv):
        bodies = []

        def fake_run(cmd, **_kw):
            bodies.append(pathlib.Path(cmd[cmd.index("--body-file") + 1]).read_text())
            return 0, "https://github.com/o/r/pull/1#issuecomment-1\n", ""

        with mock.patch.object(cli, "run", fake_run):
            rc, _, _ = capture_main(["pr-review", "1", *argv])
        self.assertEqual(rc, 0)
        self.assertEqual(len(bodies), 1)
        return bodies[0]

    def test_the_scope_word_follows_the_trigger(self):
        self.assertEqual(self.post([]), "@claude-fleet review\n")
        # FLIP: dropping the scope, or posting it anywhere but straight after
        # `review`, leaves the bot on the repository's setting.
        self.assertEqual(self.post(["--scope", "delta"]), "@claude-fleet review delta\n")
        self.assertEqual(self.post(["--scope", "full"]), "@claude-fleet review full\n")

    def test_an_unknown_scope_is_refused_before_posting(self):
        # The bot answers an unknown word with a confused reaction and no review.
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            cli.build_parser().parse_args(["pr-review", "1", "--scope", "diff"])


class Parser(unittest.TestCase):
    def test_json_before_or_after_the_subcommand_is_honoured(self):
        parser = cli.build_parser()
        self.assertTrue(parser.parse_args(["--json", "box"]).json)
        self.assertTrue(parser.parse_args(["box", "--json"]).json)
        self.assertFalse(parser.parse_args(["box"]).json)

    def test_a_missing_file_argument_is_a_usage_error_not_a_finding(self):
        self.assertEqual(cli.main(["spec-lint", "/nonexistent/agent-cli-spec.txt"]), 64)

    def test_every_subcommand_has_its_own_help(self):
        parser = cli.build_parser()
        sub = next(a for a in parser._actions if a.dest == "cmd")
        self.assertGreaterEqual(len(sub.choices), 20)
        for name, sp in sub.choices.items():
            self.assertTrue(sp.description, name)
            self.assertIn("--json", sp.format_help(), name)


if __name__ == "__main__":
    unittest.main()
