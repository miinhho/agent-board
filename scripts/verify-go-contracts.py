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
    ],
    "execution": [
        "TestServerStore/{}/lease_recovery",
        "TestServerStore/{}/locked_signal_deadline",
        "TestServerStore/{}/wait_order",
        "TestServerLeaseClock/{}",
        "TestServerLeaseClockRechecksLockedRows/{}",
    ],
    "gateway": ["TestServerRegistry/{}", "TestServerTaskAndPushRecovery/{}"],
    "gateway/a2ahttp": ["TestOpaqueLookupKeys/{}"],
    "inbox": ["TestInboxServer/{}/routing", "TestInboxServer/{}/competing", "TestInboxServer/{}/reopen", "TestInboxServer/{}/rollback"],
    "workspace": ["TestAmbiguousCreateReconcilesAcrossRestart/{}", "TestCommandStopBeforeHandle/{}"],
}
MODELS = {
    ("inbox", "TestInboxRapidOracle"),
    ("execution", "TestExecutionModel"),
    ("execution", "TestRecurringScheduleModel"),
}


def required(engine):
    cases = {(package, test.format(engine)) for package, tests in COMMON.items() for test in tests}
    if engine == "mysql":
        cases.add(("inbox", "TestInboxServerMySQLRepeatedHour"))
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


def verify(events):
    suites = {label: required(label) for label in ("mysql", "postgres")}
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
    parser.add_argument("report", type=Path)
    parser.add_argument("--collect-rapid", type=Path, metavar="DIRECTORY")
    args = parser.parse_args()
    try:
        events = read_report(args.report)
        if args.collect_rapid is not None:
            return collect_rapid(events, args.collect_rapid, Path.cwd().resolve())
        return verify(events)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
