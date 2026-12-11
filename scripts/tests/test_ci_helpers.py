import json
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


SCRIPTS = Path(__file__).resolve().parents[1]
REPORT = SCRIPTS / "verify-go-contracts.py"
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
            event("pass", "gateway", "TestManagedMcpUpstreamUses/mysql"),
            event("pass", "execution", "TestExecutionModel"),
            event("pass", "app"),
        ):
            with self.subTest(row=row):
                incomplete = [e for e in complete if e != row]
                self.assertNotEqual(self.run_report(incomplete).returncode, 0)
        backend_report = [row for row in complete if (row["Package"].removeprefix(PREFIX), row.get("Test")) not in CONTRACTS["MODELS"]]
        self.assertEqual(self.run_report(backend_report, "--database-only").returncode, 0)
        self.assertNotEqual(self.run_report(backend_report).returncode, 0)
        for missing in (
            event("pass", "app", "TestServerDatabaseWaitpointAcrossRestart/mysql/redelivery"),
            event("pass", "gateway", "TestConfiguredGrantContext/mysql"),
            event("pass", "gateway", "TestConfiguredGrantContext/postgres"),
            event("pass", "gateway", "TestConfiguredGrantIndexUpgrade/mysql"),
            event("pass", "gateway", "TestConfiguredGrantIndexUpgrade/postgres"),
            event("pass", "gateway", "TestConfiguredGrantIndexCatalog/mysql"),
            event("pass", "inbox", "TestInboxExactPublicationDeliveries/mysql"),
            event("pass", "inbox", "TestInboxExactPublicationDeliveries/postgres"),
            event("pass", "inbox", "TestInboxPublicationIndexUpgradesExistingPostgres"),
        ):
            with self.subTest(missing=missing):
                result = self.run_report([row for row in backend_report if row != missing], "--database-only")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(missing["Test"], result.stderr)
        catalog = event("pass", "gateway", "TestConfiguredGrantIndexCatalog/mysql")
        skipped_catalog = [row for row in backend_report if row != catalog]
        skipped_catalog.append(event("skip", "gateway", catalog["Test"]))
        result = self.run_report(skipped_catalog, "--database-only")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(catalog["Test"], result.stderr)
        result = self.run_report(complete + [event("skip", "inbox", "TestInboxServer/mysql/extra")])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("TestInboxServer/mysql/extra", result.stderr)
        result = self.run_report(complete + [event("fail", "gateway", "TestUnrelated")])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("TestUnrelated", result.stderr)

    def test_mysql_explicit_tls_requires_native_proof_leaves(self):
        package = "platform/serverdb"
        root = "TestMySQLExplicitTLSFixture"
        leaves = [event("pass", pkg, test) for pkg, test in sorted(CONTRACTS["MYSQL_EXPLICIT_TLS"])]
        package_pass = event("pass", package)
        self.assertEqual(self.run_report(leaves + [package_pass], "--mysql-explicit-tls").returncode, 0)
        for leaf in ("trace_control", "mutual_tls", "plaintext_control", "plaintext_rejected"):
            with self.subTest(leaf=leaf):
                proof = f"{root}/{leaf}"
                missing = [row for row in leaves if row["Test"] != proof]
                result = self.run_report(missing + [event("skip", package, proof), package_pass], "--mysql-explicit-tls")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(proof, result.stderr)
        self.assertNotEqual(self.run_report([event("pass", package, root), package_pass], "--mysql-explicit-tls").returncode, 0)
        self.assertNotEqual(self.run_report(leaves, "--mysql-explicit-tls").returncode, 0)
        for extra in (
            event("pass", package),
            event("pass", package, f"{root}/password"),
            event("pass", package, f"{root}/unexpected"),
            event("skip", package, f"{root}/unexpected"),
        ):
            with self.subTest(extra=extra):
                result = self.run_report(leaves + [package_pass, extra], "--mysql-explicit-tls")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(extra.get("Test", package), result.stderr)

    def test_managed_task_runtime_requires_both_backend_restart_results(self):
        self.assert_required_backend_results("execution", "TestManagedTaskSelectionSurvivesServerRestart")

    def test_managed_attempt_lifecycle_requires_both_backends(self):
        self.assert_required_backend_results("workspace", "TestManagedAttemptWorkspaceLifecycle")

    def assert_required_backend_results(self, package, name):
        cases = CONTRACTS["required"]("mysql") | CONTRACTS["required"]("postgres")
        complete = [event("pass", pkg, test) for pkg, test in sorted(cases)]
        complete += [event("pass", pkg) for pkg in sorted({pkg for pkg, _ in cases})]
        complete.append(event("pass", package, name))
        self.assertEqual(self.run_report(complete, "--database-only").returncode, 0)
        pattern = execute(REPORT, "--database-pattern")
        self.assertEqual(pattern.returncode, 0)
        self.assertRegex(name, pattern.stdout.strip())
        for driver in ("mysql", "postgres"):
            leaf = f"{name}/{driver}"
            passed = event("pass", package, leaf)
            incomplete = [row for row in complete if row != passed]
            for state, report in (
                ("missing", incomplete),
                ("skipped", incomplete + [event("skip", package, leaf)]),
            ):
                with self.subTest(driver=driver, state=state):
                    result = self.run_report(report, "--database-only")
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(f"{package}.{leaf}", result.stderr)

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
