import json
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


SCRIPTS = Path(__file__).resolve().parents[1]
REPORT = SCRIPTS / "verify-go-contracts.py"
SCOPE = SCRIPTS / "ci-scope.py"
CONTRACTS = runpy.run_path(REPORT)
PREFIX = "github.com/miinhho/agent-board/internal/"


def execute(script, *args, cwd=None):
    return subprocess.run(
        [sys.executable, str(script), *map(str, args)],
        check=False,
        cwd=cwd,
        capture_output=True,
        text=True,
    )


def event(action, pkg, test=None, output=None):
    value = {"Action": action, "Package": PREFIX + pkg}
    if test is not None:
        value["Test"] = test
    if output is not None:
        value["Output"] = output
    return value


class ScopeTests(unittest.TestCase):
    def test_valid_path_sets(self):
        cases = (
            (b"", "false", "false", "false", []),
            (b"README.md\0docs/file with spaces.md\0", "false", "false", "false", []),
            (b"sdk/python/tests/test_sdk.py\0", "false", "true", "false", ["python"]),
            (b"internal/inbox/service.go\0", "true", "true", "true", ["go", "python", "rust", "typescript"]),
            (b"build/tool\xff\0", "true", "true", "true", ["go", "python", "rust", "typescript"]),
        )
        with TemporaryDirectory() as scratch:
            report = Path(scratch) / "paths"
            for content, core, sdk, opensandbox, languages in cases:
                with self.subTest(content=content):
                    report.write_bytes(content)
                    result = execute(SCOPE, "--paths", report)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(dict(line.split("=", 1) for line in result.stdout.splitlines()), {
                        "core": core, "sdk": sdk, "opensandbox": opensandbox, "languages": json.dumps(languages),
                    })

    def test_invalid_or_missing_input_does_not_emit_scope(self):
        with TemporaryDirectory() as scratch:
            truncated = Path(scratch) / "truncated"
            truncated.write_bytes(b"README.md\0sdk/python/client.py")
            cases = ([], ["--al"], ["--all", "--paths", truncated], ["--paths", Path(scratch) / "absent"], ["--paths", truncated])
            for args in cases:
                with self.subTest(args=args):
                    result = execute(SCOPE, *args)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, "")
            full = execute(SCOPE, "--all")
            self.assertEqual(full.returncode, 0, full.stderr)
            self.assertIn("opensandbox=true", full.stdout)


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.scratch = TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.root = Path(self.scratch.name)
        self.report = self.root / "report.jsonl"
        self.output = self.root / "artifact"

    def run_report(self, events, *args):
        self.report.write_text("".join(json.dumps(row) + "\n" for row in events), encoding="utf-8")
        return execute(REPORT, self.report, *args, cwd=self.root)

    def test_only_complete_passing_contracts_satisfy_the_gate(self):
        cases = sorted(CONTRACTS["required"]("mysql") | CONTRACTS["required"]("postgres") | CONTRACTS["MODELS"])
        leaf_rows = [event("pass", pkg, test) for pkg, test in cases]
        package_rows = [event("pass", pkg) for pkg in sorted({pkg for pkg, _ in cases})]
        complete = leaf_rows + package_rows
        self.assertEqual(self.run_report(complete).returncode, 0)
        for row in (
            event("pass", "app", "TestServerDatabaseRestartAfterLostAck/postgres/restart"),
            event("pass", "execution", "TestExecutionModel"),
            event("pass", "app"),
        ):
            with self.subTest(row=row):
                incomplete = [e for e in complete if e != row]
                self.assertNotEqual(self.run_report(incomplete).returncode, 0)
        backend_report = [row for row in complete if (row["Package"].removeprefix(PREFIX), row.get("Test")) not in CONTRACTS["MODELS"]]
        self.assertEqual(self.run_report(backend_report, "--database-only").returncode, 0)
        self.assertNotEqual(self.run_report(backend_report).returncode, 0)
        lost_wake = event("pass", "app", "TestServerDatabaseWaitpointAcrossRestart/mysql/redelivery")
        result = self.run_report([row for row in backend_report if row != lost_wake], "--database-only")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(lost_wake["Test"], result.stderr)
        result = self.run_report(complete + [event("skip", "inbox", "TestInboxServer/mysql/extra")])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("TestInboxServer/mysql/extra", result.stderr)
        result = self.run_report(complete + [event("fail", "gateway", "TestUnrelated")])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("TestUnrelated", result.stderr)

    def test_malformed_report_fails_with_location(self):
        self.report.write_text('{"Action":"run","Test":false}\n', encoding="utf-8")
        result = execute(REPORT, self.report)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("report.jsonl:1", result.stderr)

    def test_only_the_failing_models_diagnosed_file_is_collected(self):
        model = "TestRecurringScheduleModel"
        parent = self.root / "internal" / "execution" / "testdata" / "rapid" / model
        parent.mkdir(parents=True)
        passing = parent / (model + "-checked-in.fail")
        failing = parent / (model + "-current.fail")
        passing.write_bytes(b"old fixture")
        failing.write_bytes(b"current failure")
        def replay(path):
            return event("output", "execution", model, f'To reproduce, specify -run="{model}" -rapid.failfile="{path.relative_to(parent.parents[2]).as_posix()}"\n')
        unrelated = [event("run", "execution", model), replay(passing), event("pass", "execution", model), event("fail", "app", "TestUnrelated")]
        result = self.run_report(unrelated, "--collect-rapid", self.output)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "false")
        self.assertFalse(self.output.exists())
        result = self.run_report(unrelated + [event("run", "execution", model), replay(failing), event("fail", "execution", model)], "--collect-rapid", self.output)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "true")
        collected = list(self.output.rglob("*.fail"))
        self.assertEqual([path.relative_to(self.output) for path in collected], [failing.relative_to(self.root)])
        self.assertEqual(collected[0].read_bytes(), b"current failure")
