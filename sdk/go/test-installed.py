"""Build the Go module ZIP and run its consumer tests against real services."""

import json
import os
import secrets
import shutil
import subprocess
import tempfile
import zipfile
from pathlib import Path


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
MODULE = "github.com/miinhho/agent-board"


def build_consumer(directory, env):
    version = "v0.0.0-sdk-" + secrets.token_hex(8)
    proxy = directory / "proxy"
    versions = proxy / MODULE / "@v"
    versions.mkdir(parents=True)
    (versions / f"{version}.info").write_text(
        json.dumps({"Version": version, "Time": "2000-01-01T00:00:00Z"}),
        encoding="utf-8",
    )
    shutil.copyfile(ROOT / "go.mod", versions / f"{version}.mod")
    tracked = subprocess.check_output(["git", "ls-files", "--cached", "-z"], cwd=ROOT)
    new_sdk_sources = subprocess.check_output(
        ["git", "ls-files", "--others", "--exclude-standard", "-z", "--", "sdk/go/*.go"],
        cwd=ROOT,
    )
    with zipfile.ZipFile(versions / f"{version}.zip", "w", zipfile.ZIP_DEFLATED) as archive:
        for raw_path in sorted(set((tracked + new_sdk_sources).split(b"\0")) - {b""}):
            path = Path(os.fsdecode(raw_path))
            if (ROOT / path).is_file():
                archive.write(ROOT / path, f"{MODULE}@{version}/{path.as_posix()}")

    consumer = directory / "consumer"
    consumer.mkdir()
    shutil.copyfile(HERE / "services_e2e_test.go", consumer / "services_e2e_test.go")
    (consumer / "go.mod").write_text(
        f"module sdk-smoke.invalid/consumer\n\ngo 1.26.0\n\nrequire {MODULE} {version}\n",
        encoding="utf-8",
    )
    fallback = subprocess.check_output(["go", "env", "GOPROXY"], env=env, text=True).strip()
    binary = consumer / ("sdk-consumer.test.exe" if os.name == "nt" else "sdk-consumer.test")
    subprocess.run(
        ["go", "test", "-c", "-mod=mod", "-tags=sdk_e2e", "-o", str(binary), "."],
        cwd=consumer,
        env={**env, "GOPROXY": f"{proxy.as_uri()},{fallback}", "GONOSUMDB": MODULE},
        check=True,
    )
    return binary


def main():
    env = {**os.environ, "GOWORK": "off"}
    with tempfile.TemporaryDirectory(prefix="agent-board-go-sdk-") as temp:
        binary = build_consumer(Path(temp), env)
        env["AGENT_BOARD_SDK_CONSUMER_COMMAND"] = json.dumps([str(binary), "-test.v"])
        subprocess.run(
            [
                "go",
                "test",
                "-v",
                "-count=1",
                "-run",
                "^TestInstalledSDKServices$",
                "./internal/app/integration",
            ],
            cwd=ROOT,
            env=env,
            check=True,
        )


if __name__ == "__main__":
    main()
