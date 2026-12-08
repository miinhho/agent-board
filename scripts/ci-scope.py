"""Read NUL-delimited changed paths; select jobs for the integrated gate."""

import json
import sys


LANGUAGES = ("go", "python", "rust", "typescript")
JOBS = {"core", "sdk", "cube", "opensandbox"}


def affected(path):
    if path.startswith("sdk/"):
        language = path.split("/", 2)[1]
        jobs = {"core", "sdk"} if path.endswith(".go") else {"sdk"}
        return jobs, {language} if language in LANGUAGES else set(LANGUAGES)
    if path in (".github/workflows/sdk.yml", "LICENSE"):
        return {"sdk"}, set(LANGUAGES)
    if path == ".github/workflows/cubesandbox.yml":
        return {"cube"}, set()
    if path in (".github/workflows/opensandbox.yml", "scripts/test-opensandbox.sh"):
        return {"opensandbox"}, set()
    if path.startswith("docs/") or path.endswith(".md") or path.startswith(".github/ISSUE_TEMPLATE/"):
        return set(), set()
    if path.startswith("internal/gateway/"):
        return {"core", "sdk"}, set(LANGUAGES)
    if path.startswith("scripts/db-test") or path in ("scripts/verify-go-contracts.py", "scripts/start-shard.sh", ".golangci.yml"):
        return {"core"}, set()
    # Shared service, Inbox, toolchain, API, planner or unrecognized changes:
    # run everything, including the two physical sandbox implementations.
    return JOBS, set(LANGUAGES)


def main():
    jobs, languages = set(), set()
    if sys.argv[1:] == ["--all"]:
        jobs, languages = JOBS, set(LANGUAGES)
    else:
        for path in sys.stdin.buffer.read().split(b"\0"):
            if path:
                selected, sdks = affected(path.decode("utf-8", "surrogateescape"))
                jobs.update(selected)
                languages.update(sdks)
    for job in sorted(JOBS):
        print(f"{job}={str(job in jobs).lower()}")
    print("languages=" + json.dumps(sorted(languages)))


if __name__ == "__main__":
    main()
