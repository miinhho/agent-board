"""Select integrated CI jobs from an explicit Git changed-path report."""

import argparse
import json
from pathlib import Path


LANGUAGES = ("go", "python", "rust", "typescript")
JOBS = {"core", "sdk", "opensandbox"}


def affected(path):
    if path.startswith("sdk/"):
        language = path.split("/", 2)[1]
        jobs = {"core", "sdk"} if path.endswith(".go") else {"sdk"}
        return jobs, {language} if language in LANGUAGES else set(LANGUAGES)
    if path in (".github/workflows/sdk.yml", "LICENSE"):
        return {"sdk"}, set(LANGUAGES)
    if path in (".github/workflows/opensandbox.yml", "scripts/test-opensandbox.sh"):
        return {"opensandbox"}, set()
    if path.startswith("docs/") or path.endswith(".md") or path.startswith(".github/ISSUE_TEMPLATE/"):
        return set(), set()
    if path.startswith("internal/gateway/"):
        return {"core", "sdk"}, set(LANGUAGES)
    if path.startswith("scripts/db-test") or path in ("scripts/verify-go-contracts.py", "scripts/start-shard.sh", ".golangci.yml"):
        return {"core"}, set()
    # Shared service, Inbox, toolchain, API, planner or unrecognized changes:
    # run everything, including the physical OpenSandbox deployment.
    return JOBS, set(LANGUAGES)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--all", action="store_true")
    source.add_argument("--paths", type=Path, help="file written by git diff --name-only -z")
    args = parser.parse_args()
    jobs, languages = set(), set()
    if args.all:
        jobs, languages = JOBS, set(LANGUAGES)
    else:
        try:
            raw = args.paths.read_bytes()
        except OSError as exc:
            parser.error(str(exc))
        if raw:
            if not raw.endswith(b"\0") or b"\0\0" in raw or raw.startswith(b"\0"):
                parser.error("expected a complete NUL-terminated Git path list")
            for path in raw[:-1].split(b"\0"):
                selected, sdks = affected(path.decode("utf-8", "surrogateescape"))
                jobs.update(selected)
                languages.update(sdks)
    for job in sorted(JOBS):
        print(f"{job}={str(job in jobs).lower()}")
    print("languages=" + json.dumps(sorted(languages)))


if __name__ == "__main__":
    main()
