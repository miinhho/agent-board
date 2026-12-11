from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import runpy
from subprocess import CompletedProcess
import unittest


VERIFY = runpy.run_path(str(Path(__file__).resolve().parents[1] / "check-architecture.py"))["verify"]
WORKSPACE = "example.org/project/internal/workspace"
EXPECTED = {("execution", "internal/execution/runner.go", WORKSPACE)}


def warning(component, path, imported):
    return {
        "ComponentName": component,
        "FileRelativePath": path,
        "ResolvedImportName": imported,
    }


class ArchitectureTests(unittest.TestCase):
    def check(self, *, extra=(), removed=False, status=1, **diagnostics):
        warnings = [] if removed else [warning("execution", r"\internal\execution\runner.go", WORKSPACE)]
        report = {
            "ArchHasWarnings": bool(warnings or extra),
            "ArchWarningsDeps": [*warnings, *extra],
            "ArchWarningsNotMatched": [],
            "ArchWarningsDeepScan": [],
            "ExecutionWarnings": [],
            "OmittedCount": 0,
            **diagnostics,
        }
        parsed = {"Type": "models.Check", "Payload": report}
        with redirect_stderr(io.StringIO()) as stderr, redirect_stdout(io.StringIO()):
            code = VERIFY(CompletedProcess([], status, json.dumps(parsed), ""), EXPECTED)
        return code, stderr.getvalue()

    def test_current_exceptions_are_path_specific(self):
        self.assertEqual(self.check()[0], 0)
        code, stderr = self.check(extra=[warning("execution", "/internal/execution/another.go", WORKSPACE)])
        self.assertNotEqual(code, 0)
        self.assertIn("internal/execution/another.go: execution must not import", stderr)

    def test_repair_requires_removing_stale_exception(self):
        code, stderr = self.check(removed=True, status=0)
        self.assertNotEqual(code, 0)
        self.assertIn("runner.go: remove stale execution exception", stderr)

    def test_other_warnings_or_tool_failures_are_not_whitelisted(self):
        for kwargs in (
            {"ArchWarningsNotMatched": [{"FileRelativePath": "/internal/newpkg/new.go"}]},
            {"OmittedCount": 1},
            {"status": 2},
        ):
            with self.subTest(kwargs=kwargs):
                code, stderr = self.check(**kwargs)
                self.assertNotEqual(code, 0)
                self.assertIn("Architecture check failed", stderr)
