import json
import subprocess
import sys


PACKAGE = "github.com/miinhho/agent-board/internal/"
# Keep target rules strict. These imports are accepted only at their current
# locations; deleting one also requires retiring its exception.
EXISTING = {
    # Move the runner implementation to an adapter without changing its contract.
    ("execution", "internal/execution/workspace_runner.go", PACKAGE + "workspace"),
    # Separate command policy and routing from the implementations (#292).
    ("gateway", "internal/gateway/command_policy.go", PACKAGE + "workspace"),
    ("gateway", "internal/gateway/command_router.go", PACKAGE + "toolruntime"),
    ("gateway", "internal/gateway/command_router.go", PACKAGE + "workspace"),
    ("runtime", "internal/toolruntime/program.go", PACKAGE + "workspace"),
}


def verify(result, expected):
    try:
        parsed = json.loads(result.stdout)
        report = parsed["Payload"]
        warnings = report["ArchHasWarnings"]
        if (
            parsed["Type"] != "models.Check"
            or type(warnings) is not bool
            or result.returncode != int(warnings)
            or report["OmittedCount"] != 0
            or report["ExecutionWarnings"]
            or report["ArchWarningsNotMatched"]
            or report["ArchWarningsDeepScan"]
        ):
            raise ValueError("incomplete or unexpected architecture check")
        imports = {
            (
                violation["ComponentName"],
                violation["FileRelativePath"].replace("\\", "/").lstrip("/"),
                violation["ResolvedImportName"],
            )
            for violation in report["ArchWarningsDeps"]
        }
        if warnings != bool(imports):
            raise ValueError("architecture warning status does not match diagnostics")
    except (ValueError, KeyError, TypeError, AttributeError) as err:
        print(f"Architecture check failed: {err}", file=sys.stderr)
        print(result.stdout + result.stderr, file=sys.stderr, end="")
        return 1

    for component, file, imported in sorted(imports - expected):
        print(f"{file}: {component} must not import {imported}", file=sys.stderr)
    for component, file, imported in sorted(expected - imports):
        print(f"{file}: remove stale {component} exception for {imported}", file=sys.stderr)
    if imports != expected:
        return 1
    print(f"Architecture check passed ({len(imports)} tracked imports).")
    return 0


if __name__ == "__main__":
    result = subprocess.run(sys.argv[1:], capture_output=True, encoding="utf-8", check=False)
    sys.exit(verify(result, EXISTING))
