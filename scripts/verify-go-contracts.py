"""Check named behavioral evidence in a completed go test -json report."""

import argparse
import json
import re
import shutil
import sys
from pathlib import Path


PACKAGE_PREFIX = "github.com/miinhho/agent-board/internal/"
REPLAY = re.compile(r'To (?:try to )?reproduce, specify .* -rapid\.failfile="([^"]+)"')


# Require leaf results, not a passing parent whose database tests all skipped.
COMMON = {
    "app": [
        "TestServerDatabaseRestartAfterLostAck/{}/restart",
        "TestServerDatabaseWaitpointAcrossRestart/{}/park",
        "TestServerDatabaseWaitpointAcrossRestart/{}/restart",
        "TestServerDatabaseWaitpointAcrossRestart/{}/redelivery",
    ],
    "execution": [
        "TestServerStore/{}/lease_recovery",
        "TestServerStore/{}/buffered_wake_and_deadline_stop",
        "TestServerStore/{}/reservations_and_receipts",
        "TestServerStore/{}/cron",
        "TestServerStore/{}/busy_run",
        "TestServerStore/{}/locked_signal_lease",
        "TestServerStore/{}/locked_maintenance",
        "TestServerStore/{}/idle_locked_worker",
        "TestServerStore/{}/locked_signal_deadline",
        "TestServerStore/{}/wait_order",
        "TestServerLeaseClock/{}",
        "TestNamespaceWakeIsolation/{}",
        "TestExecutionRefusesLegacyServerSchema/{}",
        "TestServerLeaseClockRechecksLockedRows/{}",
        "TestManagedTaskSelectionSurvivesServerRestart/{}",
        "TestServerWorkloadAssignments/{}/restart_and_scope",
        "TestServerWorkloadAssignments/{}/interleaved_writes",
        "TestServerWorkloadAssignments/{}/namespace_gate",
        "TestServerWorkloadAssignments/{}/populated_cutover/unverified_sources",
        "TestServerWorkloadAssignments/{}/populated_cutover/source_recheck",
        "TestServerWorkloadAssignments/{}/populated_cutover/failed_backfill",
        "TestServerWorkloadAssignments/{}/populated_cutover/validated_restart",
    ],
    "gateway": [
        "TestServerRegistry/{}",
        "TestServerTaskAndPushRecovery/{}",
        "TestManagedMcpUpstreamUses/{}",
        "TestConfiguredGrantContext/{}",
        "TestConfiguredGrantIndexUpgrade/{}",
    ],
    "gateway/a2ahttp": ["TestOpaqueLookupKeys/{}"],
    "inbox": [
        "TestInboxServer/{}/routing",
        "TestInboxServer/{}/competing",
        "TestInboxServer/{}/reopen",
        "TestInboxServer/{}/rollback",
        "TestInboxExactPublicationDeliveries/{}",
    ],
    "platform/dbtest": ["TestIsolatedDatabase/{}"],
    "platform/schemainit": ["TestServerRefusalPreservesLegacySchema/{}"],
    "workspace": [
        "TestOwnerLifecycle/{}",
        "TestRejectedCreateCanRetryAcrossRestart/{}",
        "TestAmbiguousCreateReconcilesAcrossRestart/{}",
        "TestConcurrentCreateDoesNotResubmitMutation/{}",
        "TestCommandStopBeforeHandle/{}",
        "TestAttemptCommandFenceAndHandleSurviveRestart/{}",
        "TestManagedAttemptWorkspaceLifecycle/{}",
        "TestApprovedCommandExactResultAndPrivateFreshSandbox/{}",
        "TestServerStoreConcurrentOpenAndProviderSelection/{}",
        "TestWorkspaceOpaqueBindings/{}",
        "TestWorkspaceNamespaceIsolation/{}",
        "TestWorkspaceDiscovery/{}",
        "TestManagedCreatePolicyUpgradeAndRestart/{}",
        "TestManagedCreatePolicyEditDuringProviderCreate/{}",
        "TestManagedCreatePolicyConcurrentRevision/{}",
        "TestManagedCreatePolicyServerNamespaceGate/{}",
        "TestManagedCreatePolicyServerNamespaceGate/{}/committed_gate",
    ],
}
MODELS = {
    ("inbox", "TestInboxRapidOracle"),
    ("inbox", "TestInboxRapidScopedOracle"),
    ("execution", "TestExecutionModel"),
    ("execution", "TestExecutionModelReclaimsBufferedWait"),
    ("execution", "TestRecurringScheduleModel"),
    ("execution", "TestNamespaceReservationModel"),
}
MYSQL_TLS_PACKAGE = "platform/serverdb"
MYSQL_TLS_FIXTURE = "TestMySQLExplicitTLSFixture"
MYSQL_EXPLICIT_TLS = {
    (MYSQL_TLS_PACKAGE, f"{MYSQL_TLS_FIXTURE}/{case}")
    for case in (
        "trace_control", "password", "mutual_tls", "wrong_password", "wrong_ca", "wrong_name",
        "missing_client_cert", "wrong_client_cert", "plaintext_control", "plaintext_rejected",
    )
}


def required(engine):
    cases = {(package, test.format(engine)) for package, tests in COMMON.items() for test in tests}
    if engine == "mysql":
        cases.add(("gateway", "TestConfiguredGrantIndexCatalog/mysql"))
        cases.add(("inbox", "TestInboxServerMySQLRepeatedHour"))
        cases.add(("execution", "TestServerWorkloadAssignments/mysql/malformed_index/marker_absent"))
        cases.add(("execution", "TestServerWorkloadAssignments/mysql/malformed_index/marker_published"))
        cases.add(("platform/schemainit", "TestMySQLResumesAfterFirstCoreDDL"))
        cases.add(("platform/schemainit", "TestMySQLCancellationReleasesSessionLock"))
        cases.add(("workspace", "TestManagedCreatePolicyMySQLResumesDDL"))
        cases.add(("workspace", "TestManagedCreatePolicyMySQLRefusesWrongEngine"))
    else:
        cases.update({
            ("app", "TestLockedPostgresDatabaseFailsRoleStartupAndAllowsRetry/gateway"),
            ("app", "TestLockedPostgresDatabaseFailsRoleStartupAndAllowsRetry/workspace"),
            ("inbox", "TestInboxPublicationIndexUpgradesExistingPostgres"),
            ("platform/dbtest", "TestPostgresRejectsUnsupportedDatabaseEncodingBeforeMigration"),
            ("platform/dbtest", "TestPostgresUsesUTF8OnEveryConnection"),
            ("platform/schemainit", "TestPostgresInitialDDLIsAtomic"),
            ("workspace", "TestManagedCreatePolicyPostgresUpgradeRollsBack"),
        })
    return cases


def read_report(path):
    with path.open(encoding="utf-8") as report:
        for number, line in enumerate(report, 1):
            try:
                event = json.loads(line)
                if not isinstance(event, dict) or not isinstance(event.get("Action"), str):
                    raise ValueError("expected a Go test event with an Action")
                for field in ("Package", "Test", "Output"):
                    if field in event and not isinstance(event[field], str):
                        raise ValueError(f"invalid Go test event field: {field}")
                if "Test" in event and "Package" not in event:
                    raise ValueError("test event lacks a package name")
            except ValueError as exc:
                raise ValueError(f"{path}:{number}: {exc}") from exc
            yield event


def verify(events, *, database_only=False, mysql_tls_only=False):
    if mysql_tls_only:
        suites = {"MySQL explicit TLS": MYSQL_EXPLICIT_TLS}
    else:
        suites = {label: required(label) for label in ("mysql", "postgres")}
        if not database_only:
            suites["Rapid domain models"] = MODELS
    expected = set.union(*suites.values())
    remaining = expected.copy()
    skipped, failures = set(), set()
    invalid_native_results = set()
    packages = {pkg for pkg, _ in remaining}
    for event in events:
        pkg = event.get("Package", "").removeprefix(PACKAGE_PREFIX)
        action = event["Action"]
        test = event.get("Test")
        if action in {"fail", "build-fail"}:
            failures.add((pkg, test or "(package)"))
        if mysql_tls_only and pkg == MYSQL_TLS_PACKAGE:
            if test is None and action == "pass" and pkg not in packages:
                invalid_native_results.add(f"Duplicate successful package completion: {pkg}")
            if test and test.startswith(f"{MYSQL_TLS_FIXTURE}/") and action in {"pass", "skip", "fail"}:
                if (pkg, test) not in expected:
                    invalid_native_results.add(f"Unexpected native proof result: {pkg}.{test}")
                elif action == "pass" and (pkg, test) not in remaining:
                    invalid_native_results.add(f"Duplicate native proof pass: {pkg}.{test}")
        if test is None:
            if action == "pass":
                packages.discard(pkg)
            continue
        if action == "pass":
            remaining.discard((pkg, test))
        elif action == "skip" and ((pkg, test) in expected or {"mysql", "postgres"}.intersection(test.split("/"))):
            skipped.add((pkg, test))
    for label, cases in suites.items():
        print(f"{label}: {len(cases - remaining)}/{len(cases)} required contracts passed")
    for package, test in sorted(remaining | skipped):
        print(f"Missing passing result or skipped backend test: {package}.{test}", file=sys.stderr)
    for package, test in sorted(failures):
        print(f"Failed test or package: {package}.{test}", file=sys.stderr)
    for package in sorted(packages):
        print(f"Missing successful package completion: {package}", file=sys.stderr)
    for result in sorted(invalid_native_results):
        print(result, file=sys.stderr)
    return int(bool(remaining or skipped or failures or packages or invalid_native_results))


def collect_rapid(events, output, root):
    pending, files = {}, set()
    for event in events:
        package = event.get("Package", "").removeprefix(PACKAGE_PREFIX)
        test = event.get("Test", "")
        model = test.split("/", 1)[0]
        key = (package, test)
        if (package, model) not in MODELS:
            continue
        if event["Action"] == "output":
            match = REPLAY.search(event.get("Output", ""))
            if match:
                path = Path(match[1])
                parent = Path("testdata", "rapid", model)
                if path.parent == parent and path.suffix == ".fail":
                    pending.setdefault(key, set()).add(Path("internal", package) / path)
        elif event["Action"] == "fail":
            files.update(pending.pop(key, set()))
        elif event["Action"] in {"run", "pass", "skip"}:
            pending.pop(key, None)
    for path in sorted(files):
        source = (root / path).resolve()
        if not source.is_relative_to(root):
            raise ValueError(f"Rapid history outside checkout: {path}")
        destination = output / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination)
    print(str(bool(files)).lower())
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("report", type=Path, nargs="?")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--collect-rapid", type=Path, metavar="DIRECTORY")
    mode.add_argument("--database-only", action="store_true")
    mode.add_argument("--database-pattern", action="store_true")
    mode.add_argument("--mysql-explicit-tls", action="store_true")
    args = parser.parse_args()
    if args.database_pattern:
        if args.report is not None:
            parser.error("--database-pattern does not take a report")
        tests = {name.split("/", 1)[0] for _, name in required("mysql") | required("postgres")}
        print("^(" + "|".join(sorted(tests)) + ")$")
        return 0
    if args.report is None:
        parser.error("report is required")
    try:
        events = read_report(args.report)
        if args.collect_rapid is not None:
            return collect_rapid(events, args.collect_rapid, Path.cwd().resolve())
        return verify(events, database_only=args.database_only, mysql_tls_only=args.mysql_explicit_tls)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
