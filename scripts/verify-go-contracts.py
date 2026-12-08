"""Check named behavioral evidence in a completed go test -json report."""

import json
import sys


# Require leaf results, not a passing parent whose database tests all skipped.
COMMON = {
    "app": ["TestServerDatabaseRestartAfterLostAck/{}/restart"],
    "execution": ["TestServerStore/{}/lease_recovery", "TestServerStore/{}/locked_signal_deadline"],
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


def main():
    suites = {label: required(label) for label in ("mysql", "postgres")}
    suites["Rapid domain models"] = MODELS
    remaining = set.union(*suites.values())
    skipped = set()
    with open(sys.argv[1], encoding="utf-8") as report:
        for line in report:
            event = json.loads(line)
            if "Test" not in event:
                continue
            test = event["Test"]
            case = (event["Package"].removeprefix("github.com/miinhho/agent-board/internal/"), test)
            if event["Action"] == "pass":
                remaining.discard(case)
            elif event["Action"] == "skip" and {"mysql", "postgres"}.intersection(test.split("/")):
                skipped.add(case)
    for label, cases in suites.items():
        print(f"{label}: {len(cases - remaining)}/{len(cases)} required contracts passed")
    for package, test in sorted(remaining | skipped):
        print(f"Missing passing result or skipped backend test: {package}.{test}", file=sys.stderr)
    if remaining or skipped:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
