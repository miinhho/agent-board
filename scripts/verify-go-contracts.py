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
        "TestManagedInboxServerStores/{}/decision_fences/old_durable_pin",
        "TestManagedInboxServerStores/{}/decision_fences/valid_wrong_bearer",
        "TestManagedInboxServerStores/{}/decision_fences/authority_outage",
        "TestManagedInboxServerStores/{}/decision_fences/clear_before_claim_fence",
        "TestManagedInboxServerStores/{}/decision_fences/reassigned_while_claim_held",
        "TestManagedInboxServerStores/{}/decision_fences/owner_removed_while_claim_held",
        "TestManagedInboxServerStores/{}/decision_fences/owner_removed_on_malformed_claim",
        "TestManagedInboxServerStores/{}/decision_fences/stale_revision_during_receipt",
        "TestManagedInboxServerStores/{}/decision_fences/stale_revision_during_reject",
        "TestManagedInboxServerStores/{}/decision_fences/current_worker_rejects_malformed",
        "TestManagedInboxServerStores/{}/exact_scope",
        "TestManagedInboxServerStores/{}/redelivery",
        "TestManagedInboxServerStores/{}/original_claimant",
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


def verify(events, *, database_only=False):
    suites = {label: required(label) for label in ("mysql", "postgres")}
    if not database_only:
        suites["Rapid domain models"] = MODELS
    remaining = set.union(*suites.values())
    skipped, failures = set(), set()
    packages = {pkg for pkg, _ in remaining}
    for event in events:
        pkg = event.get("Package", "").removeprefix(PACKAGE_PREFIX)
        action = event["Action"]
        test = event.get("Test")
        if action in {"fail", "build-fail"}:
            failures.add((pkg, test or "(package)"))
        if test is None:
            if action == "pass":
                packages.discard(pkg)
            continue
        if action == "pass":
            remaining.discard((pkg, test))
        elif action == "skip" and {"mysql", "postgres"}.intersection(test.split("/")):
            skipped.add((pkg, test))
    for label, cases in suites.items():
        print(f"{label}: {len(cases - remaining)}/{len(cases)} required contracts passed")
    for package, test in sorted(remaining | skipped):
        print(f"Missing passing result or skipped backend test: {package}.{test}", file=sys.stderr)
    for package, test in sorted(failures):
        print(f"Failed test or package: {package}.{test}", file=sys.stderr)
    for package in sorted(packages):
        print(f"Missing successful package completion: {package}", file=sys.stderr)
    return int(bool(remaining or skipped or failures or packages))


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
        return verify(events, database_only=args.database_only)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
